// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::TryStreamExt;
use lance_io::object_store::ObjectStore as LanceObjectStore;
use lance_table::format::{IndexMetadata, Manifest, Transaction as ManifestTransaction};
use lance_table::io::commit::{
    CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter,
};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use uuid::Uuid;

use super::super::invalid;
use crate::{Error, Result};

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub(super) struct SessionMarker {
    pub(super) base_version: u64,
    pub(super) branch: lance::dataset::refs::BranchIdentifier,
    pub(super) overwrite: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
pub(super) enum Entry {
    Part { key: Uuid, attempt: Uuid },
    Commit(Uuid),
    Abort(Uuid),
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
enum Decision {
    Release,
    Submit { first_version: u64 },
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
pub(super) enum Disposition {
    Committed { version: u64, transaction: Uuid },
    Aborted,
}

impl Disposition {
    pub(super) fn error(self) -> Error {
        match self {
            Self::Committed { version, .. } => {
                invalid(format!("staged write committed at version {version}"))
            }
            Self::Aborted => invalid("staged write has been aborted"),
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Terminal {
    session: SessionMarker,
    disposition: Disposition,
}

#[derive(Clone, Copy)]
pub(super) enum Tail {
    Open(u64),
    Preparing(Uuid),
    Submitting { claim: Uuid, first_version: u64 },
    Aborting,
    Finished(Disposition),
}

impl Tail {
    pub(super) fn closed_error(self) -> Error {
        match self {
            Self::Finished(disposition) => disposition.error(),
            Self::Aborting => invalid("staged write is being aborted"),
            _ => invalid(
                "staged write has been sealed for commit; check the table if its outcome is unknown",
            ),
        }
    }
}

pub(super) enum Registration {
    Recorded(u64),
    Closed(Tail),
}

/// Write-once session journal on storage with atomic create and consistent
/// reads and listings. A part and a finalizer contend for the same next slot.
/// A commit slot reserves the inputs, but requires a separate atomic decision
/// before it can submit a manifest. Any process can release a claim that has
/// yet to acquire that authority. After submission, only a durable rejection
/// receipt can reopen the journal. The terminal record is authoritative even
/// when an operation started before finalization recreates a deleted slot.
#[derive(Clone, Debug)]
pub(super) struct Journal {
    pub(super) store: Arc<dyn ObjectStore>,
    pub(super) prefix: Path,
}

impl Journal {
    pub(super) async fn start(&self, marker: SessionMarker) -> Result<()> {
        let stored = self
            .create(&self.prefix.clone().join("created"), marker.clone())
            .await?;
        if stored != marker {
            return Err(invalid("staged write id is already in use"));
        }
        Ok(())
    }

    pub(super) async fn marker(&self) -> Result<SessionMarker> {
        if let Some(terminal) = self.terminal().await? {
            return Ok(terminal.session);
        }
        if let Some(marker) = self.read(&self.prefix.clone().join("created")).await? {
            return Ok(marker);
        }
        // Cleanup may have removed the active marker between the two reads.
        self.terminal()
            .await?
            .map(|terminal| terminal.session)
            .ok_or_else(|| invalid("staged write_id was not found on this table and branch"))
    }

    pub(super) fn path(&self, directory: &str, name: impl ToString) -> Path {
        self.prefix.clone().join(directory).join(name.to_string())
    }

    fn entry_path(&self, slot: u64) -> Path {
        self.path("journal", format!("{slot:020}"))
    }

    fn terminal_path(&self) -> Path {
        self.prefix.clone().join("terminal")
    }

    async fn terminal(&self) -> Result<Option<Terminal>> {
        self.read(&self.terminal_path()).await
    }

    pub(super) async fn finish(
        &self,
        session: &SessionMarker,
        disposition: Disposition,
    ) -> Result<()> {
        let terminal = Terminal {
            session: session.clone(),
            disposition,
        };
        if self.create(&self.terminal_path(), terminal.clone()).await? != terminal {
            return Err(invalid("staged write has a different terminal outcome"));
        }
        Ok(())
    }

    pub(super) async fn entry(&self, slot: u64) -> Result<Entry> {
        self.read(&self.entry_path(slot))
            .await?
            .ok_or_else(|| invalid(format!("missing staged write journal slot {slot}")))
    }

    async fn active_tail(&self) -> Result<Tail> {
        let prefix = self.prefix.clone().join("journal");
        let mut entries = self.store.list(Some(&prefix));
        let mut last = None;
        while let Some(meta) = entries.try_next().await? {
            let slot = meta
                .location
                .filename()
                .and_then(|name| name.parse::<u64>().ok())
                .ok_or_else(|| invalid("invalid staged write journal slot"))?;
            last = last.max(Some(slot));
        }
        let Some(last) = last else {
            return Ok(Tail::Open(0));
        };
        self.after_entry(last, self.entry(last).await?).await
    }

    async fn after_entry(&self, slot: u64, entry: Entry) -> Result<Tail> {
        match entry {
            Entry::Part { .. } => Ok(Tail::Open(slot + 1)),
            Entry::Abort(_) => Ok(Tail::Aborting),
            Entry::Commit(claim) => match self.read(&self.path("decisions", claim)).await? {
                None => Ok(Tail::Preparing(claim)),
                Some(Decision::Release) => Ok(Tail::Open(slot + 1)),
                Some(Decision::Submit { first_version }) => {
                    if self.read::<bool>(&self.path("rejected", claim)).await? == Some(true) {
                        Ok(Tail::Open(slot + 1))
                    } else {
                        Ok(Tail::Submitting {
                            claim,
                            first_version,
                        })
                    }
                }
            },
        }
    }

    pub(super) async fn tail(&self) -> Result<Tail> {
        if let Some(terminal) = self.terminal().await? {
            return Ok(Tail::Finished(terminal.disposition));
        }
        let active = self.active_tail().await;
        // A terminal sweep may have removed entries while we listed/read them.
        match self.terminal().await? {
            Some(terminal) => Ok(Tail::Finished(terminal.disposition)),
            None => active,
        }
    }

    pub(super) async fn writable_tail(&self) -> Result<Tail> {
        loop {
            let tail = self.tail().await?;
            let Tail::Preparing(claim) = tail else {
                return Ok(tail);
            };
            // Release competes with submission. The missing decision by
            // itself is never authority to resume or clean up the session.
            self.decide(claim, Decision::Release).await?;
        }
    }

    pub(super) async fn register(&self, mut slot: u64, entry: Entry) -> Result<Registration> {
        loop {
            if let Some(terminal) = self.terminal().await? {
                return Ok(Registration::Closed(Tail::Finished(terminal.disposition)));
            }
            let path = self.entry_path(slot);
            let written = self.create(&path, entry).await;
            if let Some(terminal) = self.terminal().await? {
                // If the request arrived after the sweep, remove the recreated
                // slot. Cleanup never consults the journal after termination.
                self.delete(&path).await?;
                return Ok(Registration::Closed(Tail::Finished(terminal.disposition)));
            }
            if written? == entry {
                return Ok(Registration::Recorded(slot));
            }
            match self.writable_tail().await? {
                Tail::Open(next) => slot = next,
                closed => return Ok(Registration::Closed(closed)),
            }
        }
    }

    // Return the actual choice after a conflict or a lost acknowledgement. A
    // late request may recreate an old choice after cleanup, so check the
    // terminal record again before treating it as authorization.
    async fn decide(&self, claim: Uuid, decision: Decision) -> Result<Option<Decision>> {
        if self.terminal().await?.is_some() {
            return Ok(None);
        }
        let path = self.path("decisions", claim);
        let result = self.create(&path, decision).await;
        if self.terminal().await?.is_some() {
            self.delete(&path).await?;
            return Ok(None);
        }
        result.map(Some)
    }

    pub(super) async fn release(&self, claim: Uuid) -> Result<()> {
        if matches!(
            self.decide(claim, Decision::Release).await?,
            Some(Decision::Submit { .. })
        ) {
            // Only the submitting caller, after a proven rejection, may write
            // this receipt. A restarted process can act on it without making
            // assumptions about the previous caller or a missing manifest.
            let path = self.path("rejected", claim);
            if self.terminal().await?.is_none() {
                if let Err(first_error) = self.create(&path, true).await {
                    // The proof lives in memory until either write persists.
                    // Retry the same immutable receipt while we still have it.
                    if let Err(error) = self.create(&path, true).await {
                        log::warn!(
                            "First attempt to record staged write rejection failed: {first_error}"
                        );
                        return Err(error);
                    }
                }
                if self.terminal().await?.is_some() {
                    self.delete(&path).await?;
                }
            }
        }
        Ok(())
    }

    async fn read<T: DeserializeOwned>(&self, path: &Path) -> Result<Option<T>> {
        match self.store.get(path).await {
            Ok(found) => serde_json::from_slice(&found.bytes().await?)
                .map(Some)
                .map_err(metadata_error),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    async fn create<T: DeserializeOwned + Serialize>(&self, path: &Path, value: T) -> Result<T> {
        let payload = serde_json::to_vec(&value).map_err(metadata_error)?;
        match self
            .store
            .put_opts(path, payload.into(), PutMode::Create.into())
            .await
        {
            Ok(_) => Ok(value),
            Err(error) => match self.read(path).await {
                Ok(Some(stored)) => Ok(stored),
                Ok(None) => Err(error.into()),
                Err(read_error) => Err(Error::Other {
                    message: format!(
                        "could not verify staged write metadata at {path}: {read_error}"
                    ),
                    source: Some(Box::new(error)),
                }),
            },
        }
    }

    pub(super) async fn delete(&self, path: &Path) -> Result<()> {
        delete_if_present(&self.store, path).await
    }

    pub(super) async fn delete_metadata(&self) -> Result<()> {
        // Part records are removed only together with their payload disposition.
        // A late worker may create one while this metadata sweep is running.
        for directory in ["journal", "decisions", "rejected"] {
            let prefix = self.prefix.clone().join(directory);
            let paths: Vec<_> = self
                .store
                .list(Some(&prefix))
                .map_ok(|meta| meta.location)
                .try_collect()
                .await?;
            for path in paths {
                self.delete(&path).await?;
            }
        }
        self.delete(&self.prefix.clone().join("created")).await
    }
}

fn metadata_error(error: serde_json::Error) -> Error {
    Error::Runtime {
        message: format!("invalid staged write metadata: {error}"),
    }
}

pub(super) async fn delete_if_present(store: &Arc<dyn ObjectStore>, path: &Path) -> Result<()> {
    match store.delete(path).await {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Interpose only at manifest publication. Lance still prepares and rebases
/// the transaction, verifies write outcomes, and uses the dataset's original
/// commit handler. A schema or conflict error before this boundary can release
/// the claim even if the committing process disappears before writing a reply.
#[derive(Debug)]
pub(super) struct Publication {
    inner: Arc<dyn CommitHandler>,
    journal: Journal,
    claim: Uuid,
    forwarded: AtomicBool,
}

impl Publication {
    pub(super) fn new(inner: Arc<dyn CommitHandler>, journal: Journal, claim: Uuid) -> Self {
        Self {
            inner,
            journal,
            claim,
            forwarded: AtomicBool::new(false),
        }
    }

    pub(super) fn forwarded(&self) -> bool {
        self.forwarded.load(Ordering::Relaxed)
    }
}

#[async_trait::async_trait]
#[allow(clippy::too_many_arguments)]
impl CommitHandler for Publication {
    fn is_version_not_found_definitive(&self) -> bool {
        self.inner.is_version_not_found_definitive()
    }

    fn propagate_commit_error_after_success(&self) -> bool {
        // After positive manifest readback, Lance must report success even if
        // the underlying handler returned a conflict-shaped error.
        false
    }

    async fn resolve_latest_location(
        &self,
        base: &Path,
        store: &LanceObjectStore,
    ) -> lance::Result<ManifestLocation> {
        self.inner.resolve_latest_location(base, store).await
    }

    async fn resolve_version_location(
        &self,
        base: &Path,
        version: u64,
        store: &dyn ObjectStore,
    ) -> lance::Result<ManifestLocation> {
        self.inner
            .resolve_version_location(base, version, store)
            .await
    }

    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base: &Path,
        store: &LanceObjectStore,
        writer: ManifestWriter,
        scheme: ManifestNamingScheme,
        transaction: Option<ManifestTransaction>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        let decision = Decision::Submit {
            first_version: manifest.version,
        };
        match self.journal.decide(self.claim, decision).await {
            Ok(Some(Decision::Submit { .. })) => {}
            Ok(Some(Decision::Release) | None) => {
                return Err(
                    lance::Error::invalid_input("staged write commit claim was released").into(),
                );
            }
            Err(error) => return Err(lance::Error::wrapped(Box::new(error)).into()),
        }
        self.forwarded.store(true, Ordering::Relaxed);
        self.inner
            .commit(manifest, indices, base, store, writer, scheme, transaction)
            .await
    }
}
