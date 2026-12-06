// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Isolated hidden staging directory and atomic publication for local
//! [`super::listing::ListingDatabase::create_table`] operations.
//!
//! When creating a brand-new local table (named or plain-local explicit
//! `location`) whose target directory does not yet exist, LanceDB commits the
//! dataset inside a unique hidden `<parent>/.lancedb_staging_<rand>` directory
//! (which does not end in `.lance` and is therefore invisible to `table_names()`
//! and `list_tables()`), drops handles, and atomically publishes via
//! `std::fs::rename(staging_dir, final_dir)`.
//!
//! - On any failure (mid-stream error, late spill read error, Blob V2 sidecar
//!   error, post-EOF error, or future cancellation), the exclusive staging
//!   directory is removed only after Lance's in-flight `spawn_blocking` I/O
//!   completes, leaving zero visible `<name>.lance` stubs and zero leaked
//!   `.lancedb_staging_*` directories.
//! - If a concurrent writer creates `<final_dir>` before `rename` runs, the
//!   worker replays the committed staged dataset (preserving both legacy Blob
//!   v1 payloads via `BlobHandling::SomeBlobsBinary` and Blob V2 payloads via
//!   `BlobV2BatchRewritePlan` with `preserve_managed=false`) through a
//!   `ReplayCommitHandler` that enforces atomic `manifest.version == 1`
//!   create-only semantics and persistent cancellation, then reopens the final
//!   table with the normal commit handler so subsequent `add()` operations work.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::RecordBatch;
use arrow_schema::{Schema, SchemaRef};
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use lance::dataset::{
    BlobV2BatchRewritePlan, ReadParams, WriteMode, WriteParams, builder::DatasetBuilder,
};
use lance::io::{ObjectStore, RecordBatchStream};
use lance_core::datatypes::BlobHandling;
use lance_namespace::LanceNamespace;
use lance_table::format::{IndexMetadata, Manifest, Transaction};
use lance_table::io::commit::{
    CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter,
    PredecessorIdentity, commit_handler_from_url,
};
use object_store::ObjectStore as OSObjectStore;
use object_store::path::Path as ObjectPath;
use tempfile::TempDir;
use tokio::sync::watch;

use crate::arrow::{SendableRecordBatchStream, SimpleRecordBatchStream};
use crate::data::scannable::Scannable;
use crate::database::listing::LANCE_FILE_EXTENSION;
use crate::error::{Error, Result};
use crate::table::NativeTable;

#[cfg(test)]
pub mod test_hooks {
    use std::collections::HashMap;
    use std::sync::{LazyLock, Mutex};
    use tokio::sync::Notify;

    #[derive(Clone)]
    pub struct StagePauseHook {
        pub entered: std::sync::Arc<Notify>,
        pub release: std::sync::Arc<Notify>,
    }

    type HookMap = LazyLock<Mutex<HashMap<String, StagePauseHook>>>;

    static BEFORE_RENAME_HOOKS: HookMap = LazyLock::new(|| Mutex::new(HashMap::new()));
    static BEFORE_REPLAY_COMMIT_HOOKS: HookMap = LazyLock::new(|| Mutex::new(HashMap::new()));
    static AFTER_REPLAY_COMMIT_ENTERED_HOOKS: HookMap =
        LazyLock::new(|| Mutex::new(HashMap::new()));
    static WORKER_DONE_NOTIFIES: LazyLock<Mutex<HashMap<String, std::sync::Arc<Notify>>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    pub struct HookGuard {
        slot: &'static HookMap,
        table_name: String,
    }

    impl Drop for HookGuard {
        fn drop(&mut self) {
            self.slot.lock().unwrap().remove(&self.table_name);
        }
    }

    pub struct WorkerDoneGuard {
        table_name: String,
    }

    impl Drop for WorkerDoneGuard {
        fn drop(&mut self) {
            WORKER_DONE_NOTIFIES
                .lock()
                .unwrap()
                .remove(&self.table_name);
        }
    }

    pub fn arm_before_rename(table_name: &str, hook: StagePauseHook) -> HookGuard {
        BEFORE_RENAME_HOOKS
            .lock()
            .unwrap()
            .insert(table_name.to_string(), hook);
        HookGuard {
            slot: &BEFORE_RENAME_HOOKS,
            table_name: table_name.to_string(),
        }
    }

    pub fn arm_before_replay_commit(table_name: &str, hook: StagePauseHook) -> HookGuard {
        BEFORE_REPLAY_COMMIT_HOOKS
            .lock()
            .unwrap()
            .insert(table_name.to_string(), hook);
        HookGuard {
            slot: &BEFORE_REPLAY_COMMIT_HOOKS,
            table_name: table_name.to_string(),
        }
    }

    pub fn arm_during_replay_publishing(table_name: &str, hook: StagePauseHook) -> HookGuard {
        AFTER_REPLAY_COMMIT_ENTERED_HOOKS
            .lock()
            .unwrap()
            .insert(table_name.to_string(), hook);
        HookGuard {
            slot: &AFTER_REPLAY_COMMIT_ENTERED_HOOKS,
            table_name: table_name.to_string(),
        }
    }

    pub fn arm_worker_done(table_name: &str, notify: std::sync::Arc<Notify>) -> WorkerDoneGuard {
        WORKER_DONE_NOTIFIES
            .lock()
            .unwrap()
            .insert(table_name.to_string(), notify);
        WorkerDoneGuard {
            table_name: table_name.to_string(),
        }
    }

    pub(super) async fn pause_before_rename(table_name: &str) {
        let hook = BEFORE_RENAME_HOOKS.lock().unwrap().remove(table_name);
        if let Some(hook) = hook {
            hook.entered.notify_waiters();
            hook.release.notified().await;
        }
    }

    pub(super) async fn pause_before_replay_commit(table_name: &str) {
        let hook = BEFORE_REPLAY_COMMIT_HOOKS
            .lock()
            .unwrap()
            .remove(table_name);
        if let Some(hook) = hook {
            hook.entered.notify_waiters();
            hook.release.notified().await;
        }
    }

    pub(super) async fn pause_during_replay_publishing(table_name: &str) {
        let hook = AFTER_REPLAY_COMMIT_ENTERED_HOOKS
            .lock()
            .unwrap()
            .remove(table_name);
        if let Some(hook) = hook {
            hook.entered.notify_waiters();
            hook.release.notified().await;
        }
    }

    pub(super) fn notify_worker_done(table_name: &str) {
        if let Some(notify) = WORKER_DONE_NOTIFIES.lock().unwrap().get(table_name) {
            notify.notify_waiters();
        }
    }
}

#[derive(Debug)]
pub struct StageableLocalTarget {
    pub final_dir: PathBuf,
    pub parent_dir: PathBuf,
    pub final_table_uri: String,
    scheme_prefix: Option<String>,
}

impl StageableLocalTarget {
    fn staging_uri(&self, staging_path: &Path) -> Result<String> {
        let path_str = staging_path.to_str().ok_or_else(|| Error::InvalidInput {
            message: format!(
                "Staging path '{}' is not valid UTF-8",
                staging_path.display()
            ),
        })?;
        match &self.scheme_prefix {
            Some(prefix) => {
                // `prefix` ends with `://` (e.g. `file://` or `file+uring://`).
                // On Unix `path_str` starts with `/`, producing `file:///...`.
                // On Windows `path_str` like `C:\...` becomes `file:///C:/...`.
                let normalized = path_str.replace('\\', "/");
                if normalized.starts_with('/') {
                    Ok(format!("{prefix}{normalized}"))
                } else {
                    Ok(format!("{prefix}/{normalized}"))
                }
            }
            None => Ok(path_str.to_string()),
        }
    }
}

fn supported_local_scheme(scheme: &str) -> bool {
    matches!(scheme, "file" | "file+uring" | "file+direct")
}

fn parse_plain_local_uri(uri: &str) -> Option<(Option<String>, PathBuf)> {
    if uri.contains('?') {
        return None;
    }
    match url::Url::parse(uri) {
        Ok(url) if url.scheme().len() == 1 && cfg!(windows) => Some((None, PathBuf::from(uri))),
        Ok(url) => {
            let scheme = url.scheme();
            if !supported_local_scheme(scheme) {
                return None;
            }
            // Exclude UNC / remote host authorities (e.g. `file://server/share/...`).
            if url
                .host_str()
                .is_some_and(|h| !h.is_empty() && !h.eq_ignore_ascii_case("localhost"))
            {
                return None;
            }
            // Decode percent-encoded file path if any; avoid raw `url.path()` if invalid.
            let mut file_url = url.clone();
            let _ = file_url.set_scheme("file");
            let local_path = file_url.to_file_path().ok()?;
            Some((Some(format!("{scheme}://")), local_path))
        }
        Err(_) => {
            // Plain filesystem path (no URI scheme). Reject anything that looks like
            // an unknown URI scheme (`foo://`).
            if uri.contains("://") {
                return None;
            }
            Some((None, PathBuf::from(uri)))
        }
    }
}

fn scheme_prefix_from_db_uri(db_uri: &str) -> Option<String> {
    match url::Url::parse(db_uri) {
        Ok(url) if url.scheme().len() == 1 && cfg!(windows) => None,
        Ok(url) if supported_local_scheme(url.scheme()) => Some(format!("{}://", url.scheme())),
        _ => None,
    }
}

/// Checks whether a root-namespace `ListingDatabase::create_table` request is
/// eligible for isolated hidden staging directory + atomic `rename` publish.
///
/// Covers both managed named tables (`request.location.is_none()`) and plain
/// local explicit `location` tables (`request.location.is_some()`), returning
/// `Ok(None)` whenever the target directory already exists (e.g. existing table
/// for `Overwrite`/`ExistOk`/`Create`, or pre-existing orphan stub) or when
/// custom stores / commit handlers / multi-base params are configured.
#[allow(clippy::too_many_arguments)]
pub fn resolve_stageable_local_target(
    db_uri: &str,
    db_base_path: &ObjectPath,
    db_object_store: &ObjectStore,
    has_store_wrapper: bool,
    has_query_string: bool,
    table_name: &str,
    explicit_location: Option<&str>,
    final_table_uri: &str,
    write_params: &WriteParams,
) -> Result<Option<StageableLocalTarget>> {
    if has_store_wrapper || has_query_string {
        return Ok(None);
    }
    if write_params.commit_handler.is_some() {
        return Ok(None);
    }
    #[allow(deprecated)]
    if write_params
        .store_params
        .as_ref()
        .is_some_and(|p| p.object_store.is_some() || p.object_store_wrapper.is_some())
    {
        return Ok(None);
    }
    if write_params.initial_bases.is_some()
        || write_params.target_bases.is_some()
        || write_params.target_base_names_or_paths.is_some()
        || write_params.target_all_bases.unwrap_or(false)
    {
        return Ok(None);
    }

    let (scheme_prefix, final_dir) = if let Some(loc) = explicit_location {
        let Some((prefix, path)) = parse_plain_local_uri(loc) else {
            return Ok(None);
        };
        (prefix, path)
    } else {
        if !db_object_store.has_direct_local_paths() {
            return Ok(None);
        }
        let dir_name = format!("{table_name}.{LANCE_FILE_EXTENSION}");
        let full_path = db_base_path.clone().join(dir_name);
        let local_path = PathBuf::from(lance_io::local::to_local_path(&full_path));
        (scheme_prefix_from_db_uri(db_uri), local_path)
    };

    let Some(parent_dir) = final_dir.parent().map(Path::to_path_buf) else {
        return Ok(None);
    };
    if final_dir.file_name().is_none() || !parent_dir.try_exists().unwrap_or(false) {
        return Ok(None);
    }
    // If `<final_dir>` already exists before this call (existing committed table
    // or pre-existing uncommitted orphan stub), keep the existing direct path so
    // `Overwrite`, `ExistOk`, `Create -> TableAlreadyExists`, and orphan-create
    // semantics stay intact.
    if final_dir.try_exists().map_err(|e| Error::Other {
        message: format!(
            "Failed to inspect target table directory '{}': {}",
            final_dir.display(),
            e
        ),
        source: Some(e.into()),
    })? {
        return Ok(None);
    }

    Ok(Some(StageableLocalTarget {
        final_dir,
        parent_dir,
        final_table_uri: final_table_uri.to_string(),
        scheme_prefix,
    }))
}

/// Parses `local_fsync` using the exact rules of pinned `lance-io`
/// (`StorageOptions::local_bool`): case-insensitive key lookup preferring exact
/// lowercase `"local_fsync"`, trimmed ASCII-lowercase `"true"` / `"false"`.
pub fn parse_local_fsync(write_params: &WriteParams) -> Result<bool> {
    let Some(options) = write_params
        .store_params
        .as_ref()
        .and_then(|p| p.storage_options())
    else {
        return Ok(false);
    };
    let Some((_, value)) = options
        .iter()
        .filter(|(key, _)| key.eq_ignore_ascii_case("local_fsync"))
        .min_by_key(|(key, _)| (key.as_str() != "local_fsync", key.as_str()))
    else {
        return Ok(false);
    };
    match value.trim().to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(Error::InvalidInput {
            message: format!("storage option local_fsync must be `true` or `false`, got `{value}`"),
        }),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublishPhase {
    InProgress,
    Publishing,
    Cancelled,
}

/// Shared publish/cancellation state machine across both fast-path `rename` and
/// conflict-replay manifest commit.
///
/// `cancelled` is persisted independently of `phase` so a caller drop during
/// `Publishing` is never lost if the in-flight commit attempt hits a
/// `CommitConflict` and would otherwise retry.
#[derive(Debug)]
struct PublishGate {
    cancelled: AtomicBool,
    phase: std::sync::Mutex<PublishPhase>,
}

impl PublishGate {
    fn new() -> Self {
        Self {
            cancelled: AtomicBool::new(false),
            phase: std::sync::Mutex::new(PublishPhase::InProgress),
        }
    }

    fn mark_cancelled(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
        let mut phase = self.phase.lock().unwrap_or_else(|e| e.into_inner());
        if *phase == PublishPhase::InProgress {
            *phase = PublishPhase::Cancelled;
        }
    }

    fn try_begin_publish(&self) -> bool {
        let mut phase = self.phase.lock().unwrap_or_else(|e| e.into_inner());
        if self.cancelled.load(Ordering::SeqCst) || *phase == PublishPhase::Cancelled {
            *phase = PublishPhase::Cancelled;
            return false;
        }
        *phase = PublishPhase::Publishing;
        true
    }

    /// Reverts `Publishing -> InProgress` after a recoverable conflict (e.g.
    /// `rename` collision entering replay, or `CommitConflict` before retry),
    /// returning `false` if cancellation arrived while `Publishing` was active.
    fn end_publish_on_conflict(&self) -> bool {
        let mut phase = self.phase.lock().unwrap_or_else(|e| e.into_inner());
        if self.cancelled.load(Ordering::SeqCst) {
            *phase = PublishPhase::Cancelled;
            return false;
        }
        *phase = PublishPhase::InProgress;
        true
    }
}

struct CancelOnDrop {
    gate: Arc<PublishGate>,
    cancel_tx: watch::Sender<bool>,
    disarmed: bool,
}

impl CancelOnDrop {
    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if !self.disarmed {
            self.gate.mark_cancelled();
            let _ = self.cancel_tx.send(true);
        }
    }
}

fn cancelled_error() -> Error {
    Error::Runtime {
        message: "create_table was cancelled before publication".to_string(),
    }
}

struct CancellableScannable {
    inner: Option<Box<dyn Scannable>>,
    schema: SchemaRef,
    cancel_rx: watch::Receiver<bool>,
}

impl CancellableScannable {
    fn new(inner: Box<dyn Scannable>, cancel_rx: watch::Receiver<bool>) -> Self {
        let schema = inner.schema();
        Self {
            inner: Some(inner),
            schema,
            cancel_rx,
        }
    }
}

impl Scannable for CancellableScannable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn scan_as_stream(&mut self) -> SendableRecordBatchStream {
        let stream = self
            .inner
            .as_mut()
            .expect("CancellableScannable scanned once")
            .scan_as_stream();
        let cancel_rx = self.cancel_rx.clone();
        let schema = self.schema.clone();
        wrap_stream_with_cancel(stream, schema, cancel_rx)
    }
}

fn wrap_stream_with_cancel(
    stream: SendableRecordBatchStream,
    schema: SchemaRef,
    cancel_rx: watch::Receiver<bool>,
) -> SendableRecordBatchStream {
    let stream = futures::stream::unfold(
        (stream, cancel_rx, false),
        |(mut inner, mut cancel_rx, done)| async move {
            if done {
                return None;
            }
            if *cancel_rx.borrow() {
                return Some((Err(cancelled_error()), (inner, cancel_rx, true)));
            }
            enum PollOutcome {
                Cancelled,
                Item(Option<Result<RecordBatch>>),
            }
            let outcome = tokio::select! {
                biased;
                _ = cancel_rx.wait_for(|&c| c) => PollOutcome::Cancelled,
                next = inner.next() => PollOutcome::Item(next),
            };
            match outcome {
                PollOutcome::Cancelled => Some((Err(cancelled_error()), (inner, cancel_rx, true))),
                PollOutcome::Item(next) => next.map(|item| (item, (inner, cancel_rx, false))),
            }
        },
    );
    Box::pin(SimpleRecordBatchStream::new(stream, schema))
}

/// Commit handler wrapper used exclusively during conflict replay onto
/// `final_table_uri`.
///
/// - When `create_only == true` (`Create` / `ExistOk`), enforces that replay can
///   ONLY commit logical version 1 onto a target with zero existing manifests
///   (even across differing v1/v2 manifest naming schemes), rejecting any later
///   version with `DatasetAlreadyExists`.
/// - Shares `PublishGate` with `CancelOnDrop` so cancellation before commit or
///   during a conflicting attempt prevents any subsequent retry from publishing.
#[derive(Debug)]
struct ReplayCommitHandler {
    inner: Arc<dyn CommitHandler>,
    create_only: bool,
    gate: Arc<PublishGate>,
    #[cfg(test)]
    table_name: String,
}

impl ReplayCommitHandler {
    async fn pre_commit_check(
        &self,
        manifest: &Manifest,
        base_path: &ObjectPath,
        object_store: &ObjectStore,
    ) -> std::result::Result<(), CommitError> {
        #[cfg(test)]
        test_hooks::pause_before_replay_commit(&self.table_name).await;

        if self.create_only {
            if manifest.version != 1 {
                return Err(CommitError::OtherError(
                    lance::Error::dataset_already_exists(base_path.to_string()),
                ));
            }
            let mut manifests = self
                .inner
                .list_manifest_locations(base_path, object_store, false);
            if let Some(existing) = manifests.next().await {
                match existing {
                    Ok(_) => {
                        return Err(CommitError::OtherError(
                            lance::Error::dataset_already_exists(base_path.to_string()),
                        ));
                    }
                    Err(e) if !e.is_not_found() => return Err(CommitError::OtherError(e)),
                    Err(_) => {}
                }
            }
        }

        if !self.gate.try_begin_publish() {
            return Err(CommitError::OtherError(lance::Error::io(
                "create_table was cancelled before commit",
            )));
        }

        #[cfg(test)]
        test_hooks::pause_during_replay_publishing(&self.table_name).await;

        Ok(())
    }

    fn handle_commit_result(
        &self,
        res: std::result::Result<ManifestLocation, CommitError>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        match res {
            Ok(loc) => Ok(loc),
            Err(CommitError::CommitConflict) => {
                if !self.gate.end_publish_on_conflict() {
                    Err(CommitError::OtherError(lance::Error::io(
                        "create_table was cancelled during commit conflict",
                    )))
                } else {
                    Err(CommitError::CommitConflict)
                }
            }
            Err(other) => Err(other),
        }
    }
}

#[async_trait]
impl CommitHandler for ReplayCommitHandler {
    fn is_version_not_found_definitive(&self) -> bool {
        self.inner.is_version_not_found_definitive()
    }

    fn propagate_commit_error_after_success(&self) -> bool {
        self.inner.propagate_commit_error_after_success()
    }

    async fn resolve_latest_location(
        &self,
        base_path: &ObjectPath,
        object_store: &ObjectStore,
    ) -> lance_core::Result<ManifestLocation> {
        self.inner
            .resolve_latest_location(base_path, object_store)
            .await
    }

    async fn resolve_version_location(
        &self,
        base_path: &ObjectPath,
        version: u64,
        object_store: &dyn OSObjectStore,
    ) -> lance_core::Result<ManifestLocation> {
        self.inner
            .resolve_version_location(base_path, version, object_store)
            .await
    }

    async fn version_exists(
        &self,
        base_path: &ObjectPath,
        version: u64,
        object_store: &dyn OSObjectStore,
        naming_scheme: ManifestNamingScheme,
    ) -> lance_core::Result<bool> {
        self.inner
            .version_exists(base_path, version, object_store, naming_scheme)
            .await
    }

    async fn is_manifest_path_authoritative(
        &self,
        base_path: &ObjectPath,
        version: u64,
        path: &ObjectPath,
        object_store: &dyn OSObjectStore,
    ) -> lance_core::Result<bool> {
        self.inner
            .is_manifest_path_authoritative(base_path, version, path, object_store)
            .await
    }

    fn list_detached_manifest_locations<'a>(
        &self,
        base_path: &ObjectPath,
        object_store: &'a ObjectStore,
    ) -> BoxStream<'a, lance_core::Result<ManifestLocation>> {
        self.inner
            .list_detached_manifest_locations(base_path, object_store)
    }

    fn list_manifest_locations<'a>(
        &self,
        base_path: &ObjectPath,
        object_store: &'a ObjectStore,
        sorted_descending: bool,
    ) -> BoxStream<'a, lance_core::Result<ManifestLocation>> {
        self.inner
            .list_manifest_locations(base_path, object_store, sorted_descending)
    }

    fn list_manifest_locations_since<'a>(
        &self,
        base_path: &ObjectPath,
        object_store: &'a ObjectStore,
        since_version: u64,
    ) -> BoxStream<'a, lance_core::Result<ManifestLocation>> {
        self.inner
            .list_manifest_locations_since(base_path, object_store, since_version)
    }

    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base_path: &ObjectPath,
        object_store: &ObjectStore,
        manifest_writer: ManifestWriter,
        naming_scheme: ManifestNamingScheme,
        transaction: Option<Transaction>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        self.pre_commit_check(manifest, base_path, object_store)
            .await?;
        let res = self
            .inner
            .commit(
                manifest,
                indices,
                base_path,
                object_store,
                manifest_writer,
                naming_scheme,
                transaction,
            )
            .await;
        self.handle_commit_result(res)
    }

    async fn commit_with_transaction_id(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base_path: &ObjectPath,
        object_store: &ObjectStore,
        manifest_writer: ManifestWriter,
        naming_scheme: ManifestNamingScheme,
        transaction: Option<Transaction>,
        transaction_uuid: &str,
        read_version: u64,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        self.pre_commit_check(manifest, base_path, object_store)
            .await?;
        let res = self
            .inner
            .commit_with_transaction_id(
                manifest,
                indices,
                base_path,
                object_store,
                manifest_writer,
                naming_scheme,
                transaction,
                transaction_uuid,
                read_version,
            )
            .await;
        self.handle_commit_result(res)
    }

    fn supports_predecessor_condition(&self) -> bool {
        self.inner.supports_predecessor_condition()
    }

    async fn resolve_latest_identity(
        &self,
        base_path: &ObjectPath,
        object_store: &ObjectStore,
    ) -> lance_core::Result<Option<PredecessorIdentity>> {
        self.inner
            .resolve_latest_identity(base_path, object_store)
            .await
    }

    async fn resolve_identity(
        &self,
        base_path: &ObjectPath,
        object_store: &ObjectStore,
        version: u64,
    ) -> lance_core::Result<Option<PredecessorIdentity>> {
        self.inner
            .resolve_identity(base_path, object_store, version)
            .await
    }

    async fn forget_version(
        &self,
        base_path: &ObjectPath,
        version: u64,
        identity: &str,
    ) -> lance_core::Result<()> {
        self.inner
            .forget_version(base_path, version, identity)
            .await
    }

    async fn delete(&self, base_path: &ObjectPath) -> lance_core::Result<()> {
        self.inner.delete(base_path).await
    }
}

fn effective_read_params(
    write_params: &WriteParams,
    session: &Arc<lance::session::Session>,
) -> ReadParams {
    let mut read_params = ReadParams::default();
    if let Some(store_params) = &write_params.store_params {
        read_params.store_options = Some(store_params.clone());
    }
    read_params.session(session.clone());
    read_params
}

/// Builds a replay stream from the committed staged dataset, preserving legacy
/// Blob v1 payload bytes (`BlobHandling::SomeBlobsBinary`) and materializing
/// Blob V2 payloads (`BlobV2BatchRewritePlan` with `preserve_managed=false`) so
/// the target owns all blob payloads independently after `staging_dir` drops.
async fn build_staged_replay_stream(
    staging_uri: &str,
    read_params: ReadParams,
    cancel_rx: watch::Receiver<bool>,
) -> Result<SendableRecordBatchStream> {
    let staged_ds = Arc::new(
        DatasetBuilder::from_uri(staging_uri)
            .with_read_params(read_params)
            .load()
            .await?,
    );

    let lance_schema = staged_ds.schema();
    let table_metadata = lance_schema.metadata.clone();
    let has_blob_v2 = lance_schema
        .fields_pre_order()
        .any(|field| field.is_blob_v2());
    let legacy_blob_ids: HashSet<u32> = lance_schema
        .fields_pre_order()
        .filter(|field| field.is_blob() && !field.is_blob_v2())
        .map(|field| field.id as u32)
        .collect();

    let mut scanner = staged_ds.scan();
    if !legacy_blob_ids.is_empty() {
        scanner.blob_handling(BlobHandling::SomeBlobsBinary(legacy_blob_ids));
    }
    if has_blob_v2 {
        scanner.with_row_address();
    }

    let raw_stream = scanner.try_into_stream().await?;
    let scan_schema = raw_stream.schema();

    if has_blob_v2 {
        let rewrite = Arc::new(BlobV2BatchRewritePlan::try_new(
            lance_schema,
            scan_schema.as_ref(),
            false,
            false,
        )?);
        let orig_arrow_schema = Schema::from(lance_schema);
        let fields = rewrite
            .output_schema()
            .fields()
            .iter()
            .enumerate()
            .map(|(i, rewritten_field)| {
                if let Some(orig_field) = orig_arrow_schema.fields().get(i) {
                    let mut f = rewritten_field.as_ref().clone();
                    if f.metadata().is_empty() && !orig_field.metadata().is_empty() {
                        f.set_metadata(orig_field.metadata().clone());
                    }
                    Arc::new(f)
                } else {
                    rewritten_field.clone()
                }
            })
            .collect::<Vec<_>>();
        let output_schema = Arc::new(Schema::new_with_metadata(fields, table_metadata));
        let ds_for_map = staged_ds.clone();
        let out_schema_for_map = output_schema.clone();
        let mapped = raw_stream.map_err(Error::from).and_then(move |batch| {
            let ds = ds_for_map.clone();
            let rewrite = rewrite.clone();
            let schema = out_schema_for_map.clone();
            async move {
                let rewritten = rewrite.transform_batch(&ds, batch).await?;
                Ok(RecordBatch::try_new(schema, rewritten.columns().to_vec())?)
            }
        });
        let stream: SendableRecordBatchStream =
            Box::pin(SimpleRecordBatchStream::new(mapped, output_schema.clone()));
        Ok(wrap_stream_with_cancel(stream, output_schema, cancel_rx))
    } else {
        // Restore exact table metadata and field metadata (including legacy
        // `lance-encoding:blob` field metadata so Blob v1 columns write back as blobs).
        let orig_arrow_schema = Schema::from(lance_schema);
        let fields = scan_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, scan_field)| {
                if let Some(orig_field) = orig_arrow_schema.fields().get(i) {
                    let mut f = scan_field.as_ref().clone();
                    f.set_metadata(orig_field.metadata().clone());
                    Arc::new(f)
                } else {
                    scan_field.clone()
                }
            })
            .collect::<Vec<_>>();
        let output_schema = Arc::new(Schema::new_with_metadata(fields, table_metadata));
        let out_schema_for_map = output_schema.clone();
        let mapped = raw_stream.map_err(Error::from).and_then(move |batch| {
            let schema = out_schema_for_map.clone();
            std::future::ready(
                RecordBatch::try_new(schema, batch.columns().to_vec()).map_err(Error::from),
            )
        });
        let stream: SendableRecordBatchStream =
            Box::pin(SimpleRecordBatchStream::new(mapped, output_schema.clone()));
        Ok(wrap_stream_with_cancel(stream, output_schema, cancel_rx))
    }
}

/// Executes a staged local `Create` inside a cancellation-safe spawned worker
/// that owns `staging_dir: TempDir` until all Lance I/O settles.
#[allow(clippy::too_many_arguments)]
pub async fn execute_staged_local_create(
    target: StageableLocalTarget,
    table_name: String,
    data: Box<dyn Scannable>,
    create_only: bool,
    write_params: WriteParams,
    session: Arc<lance::session::Session>,
    read_consistency_interval: Option<std::time::Duration>,
    namespace_client: Option<Arc<dyn LanceNamespace>>,
) -> Result<NativeTable> {
    let local_fsync = parse_local_fsync(&write_params)?;

    let staging_dir: TempDir = tempfile::Builder::new()
        .prefix(".lancedb_staging_")
        .tempdir_in(&target.parent_dir)
        .map_err(|e| Error::Other {
            message: format!(
                "Failed to create staging directory in '{}': {}",
                target.parent_dir.display(),
                e
            ),
            source: Some(e.into()),
        })?;
    let staging_uri = target.staging_uri(staging_dir.path())?;

    let gate = Arc::new(PublishGate::new());
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let mut cancel_guard = CancelOnDrop {
        gate: gate.clone(),
        cancel_tx,
        disarmed: false,
    };

    let cancellable_data = CancellableScannable::new(data, cancel_rx.clone());

    // Spawn worker owning `staging_dir` so even if the outer future is dropped
    // mid-`spawn_blocking(create_dir_all)`, the worker waits for in-flight Lance
    // I/O to return before `staging_dir` is dropped and deleted.
    let worker = tokio::spawn(async move {
        #[cfg(test)]
        let notify_table_name = table_name.clone();
        let result = run_staged_worker(
            staging_dir,
            staging_uri,
            target,
            table_name,
            cancellable_data,
            create_only,
            local_fsync,
            write_params,
            session,
            read_consistency_interval,
            namespace_client,
            gate,
            cancel_rx,
        )
        .await;
        #[cfg(test)]
        test_hooks::notify_worker_done(&notify_table_name);
        result
    });

    let res = worker.await.map_err(|e| Error::Runtime {
        message: format!("Staged create_table worker failed: {e}"),
    })?;
    cancel_guard.disarm();
    res
}

#[allow(clippy::too_many_arguments)]
async fn run_staged_worker(
    staging_dir: TempDir,
    staging_uri: String,
    target: StageableLocalTarget,
    table_name: String,
    cancellable_data: CancellableScannable,
    create_only: bool,
    local_fsync: bool,
    write_params: WriteParams,
    session: Arc<lance::session::Session>,
    read_consistency_interval: Option<std::time::Duration>,
    namespace_client: Option<Arc<dyn LanceNamespace>>,
    gate: Arc<PublishGate>,
    cancel_rx: watch::Receiver<bool>,
) -> Result<NativeTable> {
    let mut staging_write_params = write_params.clone();
    staging_write_params.mode = WriteMode::Create;

    let staged_table = NativeTable::create(
        &staging_uri,
        &table_name,
        Vec::new(),
        Box::new(cancellable_data) as Box<dyn Scannable>,
        None,
        Some(staging_write_params),
        read_consistency_interval,
        namespace_client.clone(),
        HashSet::new(),
    )
    .await?;

    // Release any table handles before renaming the directory (required on Windows).
    drop(staged_table);

    #[cfg(test)]
    test_hooks::pause_before_rename(&table_name).await;

    if !gate.try_begin_publish() {
        return Err(cancelled_error());
    }

    let src = staging_dir.path().to_path_buf();
    let dst = target.final_dir.clone();
    let rename_res = tokio::task::spawn_blocking(move || std::fs::rename(&src, &dst))
        .await
        .map_err(|e| Error::Runtime {
            message: format!("Failed to join rename task: {e}"),
        })?;

    match rename_res {
        Ok(()) => {
            // Table directory is now published at `target.final_dir`; disarm `TempDir`
            // immediately so it can NEVER delete the published table on subsequent error.
            let _ = staging_dir.keep();

            #[cfg(unix)]
            if local_fsync {
                let parent = target.parent_dir.clone();
                let sync_res = tokio::task::spawn_blocking(move || {
                    std::fs::File::open(&parent).and_then(|dir| dir.sync_all())
                })
                .await
                .map_err(|e| Error::Runtime {
                    message: format!(
                        "Table '{}' was published at '{}' and is now visible, but joining \
                         parent directory fsync task failed: {}",
                        table_name, target.final_table_uri, e
                    ),
                })?;
                if let Err(err) = sync_res {
                    return Err(Error::Runtime {
                        message: format!(
                            "Table '{}' was published at '{}' and is now visible, but parent \
                             directory durability (local_fsync) was not confirmed: {}",
                            table_name, target.final_table_uri, err
                        ),
                    });
                }
            }

            let read_params = effective_read_params(&write_params, &session);
            NativeTable::open_with_params(
                &target.final_table_uri,
                &table_name,
                Vec::new(),
                None,
                Some(read_params),
                read_consistency_interval,
                namespace_client,
                HashSet::new(),
                None,
            )
            .await
            .map_err(|err| Error::Runtime {
                message: format!(
                    "Table '{}' was published at '{}' and is now visible, but reopening it \
                     failed: {}",
                    table_name, target.final_table_uri, err
                ),
            })
        }
        Err(rename_err) => {
            // If `<final_dir>` does not exist, this is a genuine I/O failure.
            if !target.final_dir.try_exists().unwrap_or(false) {
                return Err(Error::Other {
                    message: format!(
                        "Failed to publish staged table '{}' to '{}': {}",
                        table_name,
                        target.final_dir.display(),
                        rename_err
                    ),
                    source: Some(rename_err.into()),
                });
            }

            // Concurrent writer created `<final_dir>` while we were staging.
            // Revert `Publishing -> InProgress` unless cancellation arrived.
            if !gate.end_publish_on_conflict() {
                return Err(cancelled_error());
            }

            let read_params = effective_read_params(&write_params, &session);
            let replay_stream =
                build_staged_replay_stream(&staging_uri, read_params.clone(), cancel_rx).await?;

            let inner_handler =
                commit_handler_from_url(&target.final_table_uri, &write_params.store_params)
                    .await?;
            let replay_handler: Arc<dyn CommitHandler> = Arc::new(ReplayCommitHandler {
                inner: inner_handler,
                create_only,
                gate: gate.clone(),
                #[cfg(test)]
                table_name: table_name.clone(),
            });

            let mut replay_write_params = write_params;
            replay_write_params.commit_handler = Some(replay_handler);
            replay_write_params.mode = if create_only {
                WriteMode::Create
            } else {
                WriteMode::Overwrite
            };

            let replay_table = NativeTable::create(
                &target.final_table_uri,
                &table_name,
                Vec::new(),
                Box::new(replay_stream) as Box<dyn Scannable>,
                None,
                Some(replay_write_params),
                read_consistency_interval,
                namespace_client.clone(),
                HashSet::new(),
            )
            .await?;

            // Drop `replay_table` (which holds `ReplayCommitHandler` in `TableState`)
            // and reopen with the normal commit handler so subsequent `add()` / writes
            // on the returned handle commit v2+ cleanly.
            drop(replay_table);

            let reopened = NativeTable::open_with_params(
                &target.final_table_uri,
                &table_name,
                Vec::new(),
                None,
                Some(read_params),
                read_consistency_interval,
                namespace_client,
                HashSet::new(),
                None,
            )
            .await?;

            // `staging_dir` drops here, removing `.lancedb_staging_*`.
            drop(staging_dir);
            Ok(reopened)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::time::Duration;

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int32Type;
    use arrow_array::{Int32Array, LargeBinaryArray};
    use arrow_schema::{DataType, Field};
    use lance::io::{ObjectStoreParams, StorageOptionsAccessor};
    use lance_arrow::BLOB_META_KEY;
    use lance_file::version::LanceFileVersion;
    use lance_namespace::models::ListTablesRequest;
    use serial_test::serial;
    use tokio::sync::Notify;

    use super::*;
    use crate::connect;
    use crate::database::{CreateTableMode, CreateTableRequest, TableNamesRequest};
    use crate::query::ExecutableQuery;
    use crate::table::WriteOptions;

    fn int_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]))
    }

    fn int_batch(vals: Vec<i32>) -> RecordBatch {
        RecordBatch::try_new(int_schema(), vec![Arc::new(Int32Array::from(vals))]).unwrap()
    }

    fn list_dir_names(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    fn count_staging_dirs(dir: &Path) -> usize {
        list_dir_names(dir)
            .into_iter()
            .filter(|n| n.starts_with(".lancedb_staging_"))
            .count()
    }

    struct FailingAfterFirstBatch {
        first: Option<RecordBatch>,
        schema: SchemaRef,
    }

    impl FailingAfterFirstBatch {
        fn new(batch: RecordBatch) -> Self {
            let schema = batch.schema();
            Self {
                first: Some(batch),
                schema,
            }
        }
    }

    impl Scannable for FailingAfterFirstBatch {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn scan_as_stream(&mut self) -> SendableRecordBatchStream {
            let first = self.first.take().unwrap();
            let schema = self.schema.clone();
            let stream = futures::stream::iter(vec![
                Ok(first),
                Err(Error::Runtime {
                    message: "injected second-batch failure".to_string(),
                }),
            ]);
            Box::pin(SimpleRecordBatchStream::new(stream, schema))
        }
    }

    struct PendingScannable {
        schema: SchemaRef,
    }

    impl Scannable for PendingScannable {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn scan_as_stream(&mut self) -> SendableRecordBatchStream {
            let schema = self.schema.clone();
            Box::pin(SimpleRecordBatchStream::new(
                futures::stream::pending(),
                schema,
            ))
        }
    }

    async fn read_ids(table: &crate::Table) -> Vec<i32> {
        let batches: Vec<RecordBatch> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        batches
            .iter()
            .flat_map(|b| b["id"].as_primitive::<Int32Type>().values().to_vec())
            .collect()
    }

    #[tokio::test]
    #[serial]
    async fn test_staged_create_and_overwrite_midstream_failure_leaves_zero_ghost_tables() {
        // 1. LocalFS `Create` and `Overwrite` (new table)
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        for (name, mode) in [
            ("failed_create", CreateTableMode::Create),
            ("failed_overwrite_new", CreateTableMode::Overwrite),
        ] {
            let err = db
                .database()
                .create_table(CreateTableRequest {
                    name: name.to_string(),
                    namespace_path: vec![],
                    data: Box::new(FailingAfterFirstBatch::new(int_batch(vec![1, 2, 3]))),
                    mode,
                    write_options: Default::default(),
                    location: None,
                    namespace_client: None,
                })
                .await
                .unwrap_err();
            assert!(err.to_string().contains("injected second-batch failure"));
        }

        #[allow(deprecated)]
        let names = db
            .database()
            .table_names(TableNamesRequest::default())
            .await
            .unwrap();
        assert!(
            names.is_empty(),
            "expected no visible tables, got {names:?}"
        );
        let listed = db
            .database()
            .list_tables(ListTablesRequest::default())
            .await
            .unwrap();
        assert!(listed.tables.is_empty());
        assert!(matches!(
            db.open_table("failed_create").execute().await,
            Err(Error::TableNotFound { .. })
        ));
        assert_eq!(list_dir_names(dir.path()), Vec::<String>::new());

        // 2. InMemory `memory://` also leaves zero ghost tables on stream error
        let mem_uri = format!("memory:///failed-create-{}", uuid::Uuid::new_v4());
        let mem_db = connect(&mem_uri).execute().await.unwrap();
        let err = mem_db
            .database()
            .create_table(CreateTableRequest {
                name: "mem_fail".to_string(),
                namespace_path: vec![],
                data: Box::new(FailingAfterFirstBatch::new(int_batch(vec![1, 2]))),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("injected second-batch failure"));
        #[allow(deprecated)]
        let mem_names = mem_db
            .database()
            .table_names(TableNamesRequest::default())
            .await
            .unwrap();
        assert!(mem_names.is_empty());
    }

    #[tokio::test]
    #[serial]
    async fn test_failed_overwrite_on_existing_table_preserves_v1_intact() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let created = db
            .create_table("existing", int_batch(vec![10, 20, 30]))
            .execute()
            .await
            .unwrap();
        assert_eq!(read_ids(&created).await, vec![10, 20, 30]);

        let err = db
            .database()
            .create_table(CreateTableRequest {
                name: "existing".to_string(),
                namespace_path: vec![],
                data: Box::new(FailingAfterFirstBatch::new(int_batch(vec![99]))),
                mode: CreateTableMode::Overwrite,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("injected second-batch failure"));

        let reopened = db.open_table("existing").execute().await.unwrap();
        assert_eq!(read_ids(&reopened).await, vec![10, 20, 30]);
        assert_eq!(count_staging_dirs(dir.path()), 0);
    }

    #[tokio::test]
    #[serial]
    async fn test_concurrent_uncommitted_dir_collision_replays_succeeds_and_supports_v2_add() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let _hook = test_hooks::arm_before_rename(
            "race_tbl",
            test_hooks::StagePauseHook {
                entered: entered.clone(),
                release: release.clone(),
            },
        );

        let db_clone = db.clone();
        let named_task = tokio::spawn(async move {
            db_clone
                .create_table("race_tbl", int_batch(vec![1, 2, 3]))
                .execute()
                .await
        });

        // Wait until named create finished staging and paused right before `rename`.
        tokio::time::timeout(Duration::from_secs(10), entered.notified())
            .await
            .expect("timed out waiting for before_rename");

        // Simulate an explicit-location writer creating `race_tbl.lance/data/` then failing
        // without ever committing a manifest (making `rename` fail with ENOTEMPTY).
        let orphan_data_dir = dir.path().join("race_tbl.lance").join("data");
        std::fs::create_dir_all(&orphan_data_dir).unwrap();
        std::fs::write(orphan_data_dir.join("uncommitted.lance"), b"partial").unwrap();

        // Release named create -> rename sees ENOTEMPTY, replays into `race_tbl.lance`,
        // commits v1 cleanly, and reopens with normal handler!
        release.notify_waiters();
        let table = named_task.await.unwrap().unwrap();
        assert_eq!(table.version().await.unwrap(), 1);
        assert_eq!(read_ids(&table).await, vec![1, 2, 3]);
        assert_eq!(count_staging_dirs(dir.path()), 0);

        // R5 #1 verification: returned handle must NOT retain `ReplayCommitHandler(create_only)`,
        // so an immediate `add()` must commit v2 cleanly!
        table.add(int_batch(vec![4, 5])).execute().await.unwrap();
        assert_eq!(table.version().await.unwrap(), 2);
        assert_eq!(read_ids(&table).await, vec![1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    #[serial]
    async fn test_replay_never_overwrites_v1_winner_for_create_or_exist_ok() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let rename_entered = Arc::new(Notify::new());
        let rename_release = Arc::new(Notify::new());
        let commit_entered = Arc::new(Notify::new());
        let commit_release = Arc::new(Notify::new());
        let _h1 = test_hooks::arm_before_rename(
            "winner_tbl",
            test_hooks::StagePauseHook {
                entered: rename_entered.clone(),
                release: rename_release.clone(),
            },
        );
        let _h2 = test_hooks::arm_before_replay_commit(
            "winner_tbl",
            test_hooks::StagePauseHook {
                entered: commit_entered.clone(),
                release: commit_release.clone(),
            },
        );

        let db_clone = db.clone();
        let replay_task = tokio::spawn(async move {
            db_clone
                .create_table("winner_tbl", int_batch(vec![100, 200]))
                .execute()
                .await
        });

        tokio::time::timeout(Duration::from_secs(10), rename_entered.notified())
            .await
            .unwrap();

        // Create uncommitted `winner_tbl.lance/data/` so `rename` triggers replay and
        // replay passes `validate_write` with no manifest yet!
        std::fs::create_dir_all(dir.path().join("winner_tbl.lance").join("data")).unwrap();
        rename_release.notify_waiters();

        // Wait until replay passed `validate_write` and paused right before commit.
        tokio::time::timeout(Duration::from_secs(10), commit_entered.notified())
            .await
            .unwrap();

        // Now another writer commits v1 directly onto `winner_tbl.lance`!
        let winner_uri = dir.path().join("winner_tbl.lance");
        let winner_batch = int_batch(vec![7, 8, 9]);
        let winner_schema = winner_batch.schema();
        NativeTable::create(
            winner_uri.to_str().unwrap(),
            "winner_tbl",
            vec![],
            arrow_array::RecordBatchIterator::new(vec![Ok(winner_batch)], winner_schema),
            None,
            None,
            None,
            None,
            HashSet::new(),
        )
        .await
        .unwrap();

        // Release replay -> `ReplayCommitHandler` MUST reject instead of committing v2!
        commit_release.notify_waiters();
        let err = replay_task.await.unwrap().unwrap_err();
        assert!(
            matches!(err, Error::TableAlreadyExists { .. }),
            "expected TableAlreadyExists, got {err:?}"
        );

        let opened = db.open_table("winner_tbl").execute().await.unwrap();
        assert_eq!(opened.version().await.unwrap(), 1);
        assert_eq!(read_ids(&opened).await, vec![7, 8, 9]);
        assert_eq!(count_staging_dirs(dir.path()), 0);

        // Verify `ExistOk` on the same race opens the winner and validates schema!
        let mismatch_schema = Arc::new(Schema::new(vec![Field::new(
            "other",
            DataType::Int32,
            false,
        )]));
        let mismatch_batch =
            RecordBatch::try_new(mismatch_schema, vec![Arc::new(Int32Array::from(vec![1]))])
                .unwrap();
        let exist_ok_err = db
            .create_table("winner_tbl", mismatch_batch)
            .mode(CreateTableMode::exist_ok(|req| req))
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(exist_ok_err, Error::Schema { .. }),
            "expected schema mismatch on ExistOk, got {exist_ok_err:?}"
        );
    }

    #[tokio::test]
    #[serial]
    async fn test_concurrent_named_and_explicit_location_mixed_v2_manifest_paths() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let explicit_loc = dir.path().join("mixed_tbl.lance");

        let wp_v2 = WriteParams {
            enable_v2_manifest_paths: true,
            ..Default::default()
        };
        let wp_v1 = WriteParams {
            enable_v2_manifest_paths: false,
            ..Default::default()
        };

        let left = db.database().create_table(CreateTableRequest {
            name: "mixed_tbl".to_string(),
            namespace_path: vec![],
            data: Box::new(int_batch(vec![1, 2])),
            mode: CreateTableMode::Create,
            write_options: WriteOptions {
                lance_write_params: Some(wp_v2),
            },
            location: None,
            namespace_client: None,
        });
        let right = db.database().create_table(CreateTableRequest {
            name: "mixed_tbl".to_string(),
            namespace_path: vec![],
            data: Box::new(int_batch(vec![3, 4])),
            mode: CreateTableMode::Create,
            write_options: WriteOptions {
                lance_write_params: Some(wp_v1),
            },
            location: Some(explicit_loc.to_str().unwrap().to_string()),
            namespace_client: None,
        });

        let (r1, r2) = tokio::join!(left, right);
        let results = [r1, r2];
        assert_eq!(
            results.iter().filter(|r| r.is_ok()).count(),
            1,
            "expected exactly 1 winner, got {results:?}"
        );
        assert_eq!(
            results
                .iter()
                .filter(|r| matches!(r, Err(Error::TableAlreadyExists { .. })))
                .count(),
            1,
            "expected exactly 1 TableAlreadyExists, got {results:?}"
        );

        // Must have exactly 1 manifest in `_versions/` (zero mixed-naming corruption!)
        let versions_dir = explicit_loc.join("_versions");
        let manifests: Vec<String> = list_dir_names(&versions_dir)
            .into_iter()
            .filter(|n| n.ends_with(".manifest"))
            .collect();
        assert_eq!(
            manifests.len(),
            1,
            "expected single v1 manifest, found {manifests:?}"
        );
        let reopened = db.open_table("mixed_tbl").execute().await.unwrap();
        let ids = read_ids(&reopened).await;
        assert!(
            ids == vec![1, 2] || ids == vec![3, 4],
            "unexpected ids {ids:?}"
        );
        assert_eq!(count_staging_dirs(dir.path()), 0);
    }

    #[tokio::test]
    #[serial]
    async fn test_cancellation_before_subscribe_before_rename_and_before_replay_commit() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        // (a) Cancel immediately on a permanently pending stream (even before first subscribe)
        {
            let done = Arc::new(Notify::new());
            let _done_guard = test_hooks::arm_worker_done("cancel_pending", done.clone());
            let fut = db.database().create_table(CreateTableRequest {
                name: "cancel_pending".to_string(),
                namespace_path: vec![],
                data: Box::new(PendingScannable {
                    schema: int_schema(),
                }),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
            });
            let _ = tokio::time::timeout(Duration::from_millis(25), fut).await;
            tokio::time::timeout(Duration::from_secs(5), done.notified())
                .await
                .expect("pending worker did not settle after cancel");
            assert_eq!(count_staging_dirs(dir.path()), 0);
            assert!(!dir.path().join("cancel_pending.lance").exists());
        }

        // (b) Cancel right before `rename`
        {
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let done = Arc::new(Notify::new());
            let _h = test_hooks::arm_before_rename(
                "cancel_rename",
                test_hooks::StagePauseHook {
                    entered: entered.clone(),
                    release: release.clone(),
                },
            );
            let _done_guard = test_hooks::arm_worker_done("cancel_rename", done.clone());

            let db_clone = db.clone();
            let handle = tokio::spawn(async move {
                db_clone
                    .create_table("cancel_rename", int_batch(vec![1, 2]))
                    .execute()
                    .await
            });
            tokio::time::timeout(Duration::from_secs(5), entered.notified())
                .await
                .unwrap();
            handle.abort();
            let _ = handle.await;
            release.notify_waiters();
            tokio::time::timeout(Duration::from_secs(5), done.notified())
                .await
                .unwrap();
            assert_eq!(count_staging_dirs(dir.path()), 0);
            assert!(!dir.path().join("cancel_rename.lance").exists());
        }

        // (c) Cancel right before replay `commit`
        {
            let rename_entered = Arc::new(Notify::new());
            let rename_release = Arc::new(Notify::new());
            let commit_entered = Arc::new(Notify::new());
            let commit_release = Arc::new(Notify::new());
            let done = Arc::new(Notify::new());
            let _h1 = test_hooks::arm_before_rename(
                "cancel_replay",
                test_hooks::StagePauseHook {
                    entered: rename_entered.clone(),
                    release: rename_release.clone(),
                },
            );
            let _h2 = test_hooks::arm_before_replay_commit(
                "cancel_replay",
                test_hooks::StagePauseHook {
                    entered: commit_entered.clone(),
                    release: commit_release.clone(),
                },
            );
            let _done_guard = test_hooks::arm_worker_done("cancel_replay", done.clone());

            let db_clone = db.clone();
            let handle = tokio::spawn(async move {
                db_clone
                    .create_table("cancel_replay", int_batch(vec![1, 2]))
                    .execute()
                    .await
            });
            tokio::time::timeout(Duration::from_secs(5), rename_entered.notified())
                .await
                .unwrap();
            std::fs::create_dir_all(dir.path().join("cancel_replay.lance").join("data")).unwrap();
            rename_release.notify_waiters();
            tokio::time::timeout(Duration::from_secs(5), commit_entered.notified())
                .await
                .unwrap();

            handle.abort();
            let _ = handle.await;
            commit_release.notify_waiters();
            tokio::time::timeout(Duration::from_secs(5), done.notified())
                .await
                .unwrap();
            assert_eq!(count_staging_dirs(dir.path()), 0);
            assert!(matches!(
                db.open_table("cancel_replay").execute().await,
                Err(Error::TableNotFound { .. })
            ));
        }

        // (d) R5 #2: Cancel during `Publishing` followed by `CommitConflict` on `Overwrite`
        // replay must NOT retry and overwrite a competing append!
        {
            let rename_entered = Arc::new(Notify::new());
            let rename_release = Arc::new(Notify::new());
            let pub_entered = Arc::new(Notify::new());
            let pub_release = Arc::new(Notify::new());
            let done = Arc::new(Notify::new());
            let _h1 = test_hooks::arm_before_rename(
                "cancel_conflict",
                test_hooks::StagePauseHook {
                    entered: rename_entered.clone(),
                    release: rename_release.clone(),
                },
            );
            let _h2 = test_hooks::arm_during_replay_publishing(
                "cancel_conflict",
                test_hooks::StagePauseHook {
                    entered: pub_entered.clone(),
                    release: pub_release.clone(),
                },
            );
            let _done_guard = test_hooks::arm_worker_done("cancel_conflict", done.clone());

            let db_clone = db.clone();
            let handle = tokio::spawn(async move {
                db_clone
                    .create_table("cancel_conflict", int_batch(vec![999]))
                    .mode(CreateTableMode::Overwrite)
                    .execute()
                    .await
            });
            tokio::time::timeout(Duration::from_secs(5), rename_entered.notified())
                .await
                .unwrap();

            // Another writer commits v1 before rename runs so Overwrite enters replay targeting v2.
            let target_uri = dir.path().join("cancel_conflict.lance");
            let v1_batch = int_batch(vec![1]);
            let v1_schema = v1_batch.schema();
            let v1 = NativeTable::create(
                target_uri.to_str().unwrap(),
                "cancel_conflict",
                vec![],
                arrow_array::RecordBatchIterator::new(vec![Ok(v1_batch)], v1_schema),
                None,
                None,
                None,
                None,
                HashSet::new(),
            )
            .await
            .unwrap();
            drop(v1);
            rename_release.notify_waiters();

            // Wait until Overwrite replay entered `Publishing` (trying to commit v2).
            tokio::time::timeout(Duration::from_secs(5), pub_entered.notified())
                .await
                .unwrap();

            // Caller drops/cancels while worker is in `Publishing`!
            handle.abort();
            let _ = handle.await;

            // Competing append commits v2 while replay is paused, guaranteeing `CommitConflict`.
            let tbl = db.open_table("cancel_conflict").execute().await.unwrap();
            tbl.add(int_batch(vec![2])).execute().await.unwrap();
            assert_eq!(tbl.version().await.unwrap(), 2);

            // Release replay -> gets `CommitConflict`, sees persistent `cancelled == true`,
            // aborts instead of retrying as v3!
            pub_release.notify_waiters();
            tokio::time::timeout(Duration::from_secs(5), done.notified())
                .await
                .unwrap();

            let final_tbl = db.open_table("cancel_conflict").execute().await.unwrap();
            assert_eq!(
                final_tbl.version().await.unwrap(),
                2,
                "cancelled Overwrite replay must not retry after CommitConflict"
            );
            assert_eq!(read_ids(&final_tbl).await, vec![1, 2]);
            assert_eq!(count_staging_dirs(dir.path()), 0);
        }
    }

    #[tokio::test]
    #[serial]
    async fn test_concurrent_replay_preserves_legacy_blob_v1_and_blob_v2_payloads() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let blob_field = Field::new("payload", DataType::LargeBinary, true).with_metadata(
            HashMap::from([(BLOB_META_KEY.to_string(), "true".to_string())]),
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            blob_field,
        ]));
        let b0 = vec![0xABu8; 4096];
        let b1 = vec![0xCDu8; 8192];
        let make_blob_batch = || {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![1, 2])),
                    Arc::new(LargeBinaryArray::from(vec![
                        Some(b0.as_slice()),
                        Some(b1.as_slice()),
                    ])),
                ],
            )
            .unwrap()
        };

        for (table_name, version) in [
            ("blob_v1_replay", LanceFileVersion::V2_1),
            ("blob_v2_replay", LanceFileVersion::V2_2),
        ] {
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let _h = test_hooks::arm_before_rename(
                table_name,
                test_hooks::StagePauseHook {
                    entered: entered.clone(),
                    release: release.clone(),
                },
            );

            let wp = WriteParams {
                data_storage_version: Some(version),
                ..Default::default()
            };
            let db_clone = db.clone();
            let batch = make_blob_batch();
            let name_owned = table_name.to_string();
            let task = tokio::spawn(async move {
                db_clone
                    .create_table(&name_owned, batch)
                    .mode(CreateTableMode::Overwrite)
                    .write_options(WriteOptions {
                        lance_write_params: Some(wp),
                    })
                    .execute()
                    .await
            });

            tokio::time::timeout(Duration::from_secs(10), entered.notified())
                .await
                .unwrap();

            // Force `rename` collision via an uncommitted `<table_name>.lance/data/` dir.
            std::fs::create_dir_all(dir.path().join(format!("{table_name}.lance")).join("data"))
                .unwrap();
            release.notify_waiters();

            let table = task.await.unwrap().unwrap();
            assert_eq!(count_staging_dirs(dir.path()), 0);

            // Read back exact blob payload bytes from final table via Lance `take_blobs_by_indices`
            // AFTER staging dir has been completely deleted!
            let ds = table.as_native().unwrap().dataset.get().await.unwrap();
            let blobs = ds.take_blobs_by_indices(&[0, 1], "payload").await.unwrap();
            let read0 = blobs[0].as_ref().unwrap().read().await.unwrap();
            let read1 = blobs[1].as_ref().unwrap().read().await.unwrap();
            assert_eq!(
                read0.as_ref(),
                b0.as_slice(),
                "{table_name}: blob 0 mismatch"
            );
            assert_eq!(
                read1.as_ref(),
                b1.as_slice(),
                "{table_name}: blob 1 mismatch"
            );
        }
    }

    #[tokio::test]
    #[serial]
    async fn test_local_fsync_parsing_parity_and_staged_create() {
        let make_wp = |pairs: &[(&str, &str)]| {
            let map: HashMap<String, String> = pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect();
            WriteParams {
                store_params: Some(ObjectStoreParams {
                    storage_options_accessor: Some(Arc::new(
                        StorageOptionsAccessor::with_static_options(map),
                    )),
                    ..Default::default()
                }),
                ..Default::default()
            }
        };

        assert!(!parse_local_fsync(&WriteParams::default()).unwrap());
        assert!(parse_local_fsync(&make_wp(&[("LOCAL_FSYNC", " TRUE ")])).unwrap());
        assert!(!parse_local_fsync(&make_wp(&[("local_fsync", " false ")])).unwrap());
        // Exact lowercase key takes precedence over differently-cased key (matches lance-io).
        assert!(
            !parse_local_fsync(&make_wp(&[
                ("LOCAL_FSYNC", "true"),
                ("local_fsync", "false"),
            ]))
            .unwrap()
        );
        assert!(matches!(
            parse_local_fsync(&make_wp(&[("local_fsync", "yes")])),
            Err(Error::InvalidInput { .. })
        ));

        // End-to-end staged create with request-level `LOCAL_FSYNC = " TRUE "`.
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = db
            .create_table("durable_tbl", int_batch(vec![42, 43]))
            .write_options(WriteOptions {
                lance_write_params: Some(make_wp(&[("LOCAL_FSYNC", " TRUE ")])),
            })
            .execute()
            .await
            .unwrap();
        assert_eq!(read_ids(&table).await, vec![42, 43]);
        assert_eq!(count_staging_dirs(dir.path()), 0);
    }
}
