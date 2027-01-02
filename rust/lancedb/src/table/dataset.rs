// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use chrono::{DateTime, Utc};
use lance::{Dataset, dataset::refs};
use lance_table::io::manifest::read_manifest;
use serde::{Deserialize, Serialize};
use tokio::sync::OnceCell;

use super::version_as_of;
use crate::database::read_freshness::TableFreshness;
#[cfg(feature = "test-fixtures")]
use crate::table::datafusion::insert::commit_hook;
use crate::table::merge::lsm::ShardWriterCache;
use crate::{Error, error::Result, utils::background_cache::BackgroundCache};

/// A wrapper around a [Dataset] that provides consistency checks.
///
/// This can be cloned cheaply. Callers get an [`Arc<Dataset>`] from [`get()`](Self::get)
/// and call [`update()`](Self::update) after writes to store the new version.
#[derive(Debug, Clone)]
pub struct DatasetConsistencyWrapper {
    state: Arc<Mutex<DatasetState>>,
    consistency: ConsistencyMode,
    /// The single RTE `ShardWriter` for this dataset, co-located so it is
    /// cached for the session and shares the dataset's lifecycle. A dataset
    /// writes to one shard at a time. Shared by `Arc` across clones.
    shard_writer: Arc<ShardWriterCache>,
    /// The read-freshness baseline of a namespace table, which
    /// [`update()`](Self::update) raises. `None` for every other table.
    freshness: Option<TableFreshness>,
}

/// The current dataset and whether it is pinned to a specific version.
#[derive(Debug, Clone)]
struct DatasetState {
    dataset: Arc<Dataset>,
    /// The handle's branch, independent of the branch of a pinned snapshot.
    tracking_branch: Option<String>,
    /// Capture the identity before time travel replaces the dataset that holds
    /// it. Snapshot copies share the identity, even while reading other branches.
    tracking_branch_identifier: Arc<OnceCell<refs::BranchIdentifier>>,
    /// `Some(version)` = pinned to a specific version (time travel),
    /// `None` = tracking latest.
    pinned_version: Option<u64>,
    /// Whether the pin is an internal query snapshot rather than user-visible
    /// time travel. Query snapshots remain read-only but preserve RTE read
    /// semantics.
    query_snapshot: bool,
}

impl DatasetState {
    fn pin(&mut self, dataset: Dataset) {
        self.pinned_version = Some(dataset.version().version);
        self.dataset = Arc::new(dataset);
        self.query_snapshot = false;
    }
}

#[derive(Debug, Clone)]
enum ConsistencyMode {
    /// Only update table state when explicitly asked.
    Lazy,
    /// Always check for a new version on every read.
    Strong,
    /// Periodically check for new version in the background. If the table is being
    /// regularly accessed, refresh will happen in the background. If the table is idle for a while,
    /// the next access will trigger a refresh before returning the dataset.
    ///
    /// read_consistency_interval = TTL
    /// refresh_window = min(3s, TTL/4)
    ///
    /// | t < TTL - refresh_window | t < TTL                           | t >= TTL            |
    /// |  Return value            | Background refresh & return value |  synchronous refresh |
    Eventual(BackgroundCache<Arc<Dataset>, Error>),
}

impl DatasetConsistencyWrapper {
    /// Create a new wrapper in the latest version mode.
    pub fn new_latest(dataset: Dataset, read_consistency_interval: Option<Duration>) -> Self {
        let tracking_branch = dataset.manifest().branch.clone();
        let dataset = Arc::new(dataset);
        let consistency = match read_consistency_interval {
            Some(d) if d == Duration::ZERO => ConsistencyMode::Strong,
            Some(d) => {
                let refresh_window = std::cmp::min(std::time::Duration::from_secs(3), d / 4);
                let cache = BackgroundCache::new(d, refresh_window);
                cache.seed(dataset.clone());
                ConsistencyMode::Eventual(cache)
            }
            None => ConsistencyMode::Lazy,
        };
        Self {
            state: Arc::new(Mutex::new(DatasetState {
                dataset,
                tracking_branch,
                tracking_branch_identifier: Arc::new(OnceCell::new()),
                pinned_version: None,
                query_snapshot: false,
            })),
            consistency,
            shard_writer: Arc::new(ShardWriterCache::default()),
            freshness: None,
        }
    }

    /// Attach the read-freshness baseline that [`update()`](Self::update) raises.
    pub(crate) fn with_freshness(mut self, freshness: Option<TableFreshness>) -> Self {
        self.freshness = freshness;
        self
    }

    /// Create a new wrapper pinned to the dataset's current version.
    ///
    /// `dataset` must already be checked out at the desired version; this pins
    /// to `dataset.version()` without re-resolving. The wrapper is read-only
    /// (time-travel) until [`as_latest`](Self::as_latest) re-attaches it to the
    /// latest version.
    pub fn new_time_travel(dataset: Dataset, read_consistency_interval: Option<Duration>) -> Self {
        let version = dataset.version().version;
        let wrapper = Self::new_latest(dataset, read_consistency_interval);
        wrapper
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pinned_version = Some(version);
        wrapper
    }

    /// Pin an independent handle to the visible snapshot, retaining the branch
    /// that `as_latest` will reattach to.
    pub async fn new_snapshot(&self, read_consistency_interval: Option<Duration>) -> Result<Self> {
        self.get().await?;
        let state = self.state.lock()?.clone();
        let wrapper =
            Self::new_time_travel(state.dataset.as_ref().clone(), read_consistency_interval)
                .with_freshness(self.freshness.clone());
        {
            let mut snapshot_state = wrapper.state.lock()?;
            snapshot_state.tracking_branch = state.tracking_branch;
            snapshot_state.tracking_branch_identifier = state.tracking_branch_identifier;
        }
        Ok(wrapper)
    }

    /// Create an independent read-only wrapper pinned to the current dataset
    /// while retaining this wrapper's live RTE read context.
    pub async fn new_query_snapshot(&self) -> Result<Self> {
        // Apply the configured consistency policy before taking the snapshot.
        let before = self.state.lock()?.dataset.clone();
        let refreshed = self.get().await?;

        let (dataset, tracking_branch, tracking_branch_identifier, query_snapshot) = {
            let state = self.state.lock()?;
            // A strong refresh can return a lower version that it does not store,
            // such as a table restored from an older copy. Use it only if nothing
            // replaced the stored dataset meanwhile: every checkout does, and its
            // pin must match.
            let use_refreshed = matches!(self.consistency, ConsistencyMode::Strong)
                && state.pinned_version.is_none()
                && Arc::ptr_eq(&state.dataset, &before);
            // Preserve user time travel so the RTE safety guard still sees
            // it. Latest and already-internal snapshots remain internal pins.
            (
                if use_refreshed {
                    refreshed
                } else {
                    state.dataset.clone()
                },
                state.tracking_branch.clone(),
                state.tracking_branch_identifier.clone(),
                state.query_snapshot || state.pinned_version.is_none(),
            )
        };
        let version = dataset.version().version;
        Ok(Self {
            state: Arc::new(Mutex::new(DatasetState {
                dataset,
                tracking_branch,
                tracking_branch_identifier,
                pinned_version: Some(version),
                query_snapshot,
            })),
            consistency: ConsistencyMode::Lazy,
            shard_writer: self.shard_writer.clone(),
            freshness: self.freshness.clone(),
        })
    }

    /// Whether every [`get()`](Self::get) checks storage for a new version.
    ///
    /// A read with several steps should then run them all on one
    /// [`new_query_snapshot()`](Self::new_query_snapshot). This does no I/O.
    #[doc(hidden)]
    pub fn checks_version_on_read(&self) -> bool {
        matches!(self.consistency, ConsistencyMode::Strong)
            && self
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pinned_version
                .is_none()
    }

    /// The RTE `ShardWriter` cache co-located with this dataset.
    pub(crate) fn shard_writer(&self) -> &Arc<ShardWriterCache> {
        &self.shard_writer
    }

    /// Get the current dataset.
    ///
    /// Behavior depends on the consistency mode:
    /// - **Lazy** (`None`): returns the cached dataset immediately.
    /// - **Strong** (`Some(ZERO)`): checks for a new version before returning.
    /// - **Eventual** (`Some(d)` where `d > 0`): returns a cached value immediately
    ///   while refreshing in the background when the TTL expires.
    ///
    /// If pinned to a specific version (time travel), always returns the
    /// pinned dataset regardless of consistency mode.
    pub async fn get(&self) -> Result<Arc<Dataset>> {
        {
            let state = self.state.lock()?;
            if state.pinned_version.is_some() {
                return Ok(state.dataset.clone());
            }
        }

        match &self.consistency {
            ConsistencyMode::Eventual(bg_cache) => {
                if let Some(dataset) = bg_cache.try_get() {
                    return Ok(dataset);
                }
                let state = self.state.clone();
                bg_cache
                    .get(move || refresh_latest(state))
                    .await
                    .map_err(unwrap_shared_error)
            }
            ConsistencyMode::Strong => refresh_latest(self.state.clone()).await,
            ConsistencyMode::Lazy => {
                let state = self.state.lock()?;
                Ok(state.dataset.clone())
            }
        }
    }

    /// The dataset this handle holds now, without a check for a newer version.
    pub(crate) fn cached(&self) -> Result<Arc<Dataset>> {
        Ok(self.state.lock()?.dataset.clone())
    }

    /// Store a new dataset version after a write operation.
    ///
    /// Only stores the dataset if its version is at least as new as the current one.
    /// Same-version updates are accepted for operations like manifest path migration
    /// that modify the dataset without creating a new version.
    /// If the wrapper has since transitioned to time-travel mode (e.g. via a
    /// concurrent [`as_time_travel`](Self::as_time_travel) call), the update
    /// is silently ignored — the write already committed to storage.
    ///
    /// On a namespace table this also raises the read-freshness baseline. With
    /// `connect_namespace` the next read sends it and so asks the server for a
    /// snapshot at least as new as this write. Every write that hands its new
    /// version to this handle ends here, including one whose caller stopped
    /// waiting.
    pub fn update(&self, dataset: Dataset) {
        // Raise the baseline before the version is stored and the cache is
        // invalidated, so every refresh that can follow carries it. The commit
        // landed whatever this handle tracks, so this comes before the checks.
        if let Some(freshness) = &self.freshness {
            freshness.bump();
        }
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.pinned_version.is_some() || dataset.manifest().branch != state.tracking_branch {
            // A concurrent checkout beat us here. The write succeeded in
            // storage, but must not replace a pin or another branch's pointer.
            return;
        }
        if dataset.manifest().version >= state.dataset.manifest().version {
            state.dataset = Arc::new(dataset);
        }
        drop(state);
        if let ConsistencyMode::Eventual(bg_cache) = &self.consistency {
            bg_cache.invalidate();
        }
    }

    /// Run `commit` and store the dataset it returns, even if the caller stops
    /// waiting.
    ///
    /// Both steps run in a task the caller's future does not own. Dropping that
    /// future leaves the task running, so a commit that lands still reaches this
    /// handle. Without this, the handle keeps the old version until the next
    /// write or [`reload`](Self::reload).
    ///
    /// Pass only the commit. Work that scans or writes data belongs before this
    /// call, where a cancelled caller stops it. Errors and panics reach a caller
    /// that is still waiting.
    pub(crate) async fn commit_and_update<T: Send + 'static>(
        &self,
        commit: impl Future<Output = Result<(Dataset, T)>> + Send + 'static,
    ) -> Result<T> {
        let wrapper = self.clone();
        let task = tokio::spawn(async move {
            let (dataset, output) = commit.await?;
            #[cfg(feature = "test-fixtures")]
            let uri = dataset.uri().to_string();
            #[cfg(feature = "test-fixtures")]
            commit_hook::commit_before_update(&uri).await;
            wrapper.update(dataset);
            #[cfg(feature = "test-fixtures")]
            commit_hook::after_commit(&uri).await;
            Ok::<_, Error>(output)
        });
        match task.await {
            Ok(result) => result,
            Err(error) => match error.try_into_panic() {
                Ok(panic) => std::panic::resume_unwind(panic),
                Err(error) => Err(lance::Error::from(error).into()),
            },
        }
    }

    /// Checkout a branch and track its HEAD for new versions.
    pub async fn as_branch(&self, branch: impl Into<String>) -> Result<()> {
        let branch = branch.into();
        let dataset = { self.state.lock()?.dataset.clone() };
        let new_dataset = dataset.checkout_branch(&branch).await?;

        let mut state = self.state.lock()?;
        state.tracking_branch = new_dataset.manifest().branch.clone();
        state.tracking_branch_identifier = Arc::new(OnceCell::new());
        state.dataset = Arc::new(new_dataset);
        state.pinned_version = None;
        state.query_snapshot = false;
        drop(state);
        if let ConsistencyMode::Eventual(bg_cache) = &self.consistency {
            bg_cache.invalidate();
        }
        Ok(())
    }

    /// Check that the dataset is in a mutable mode (Latest).
    pub fn ensure_mutable(&self) -> Result<()> {
        let state = self.state.lock()?;
        if state.pinned_version.is_some() {
            Err(read_only_error())
        } else {
            Ok(())
        }
    }

    /// Check that the dataset is mutable and still tracks `expected_branch`.
    pub fn ensure_mutable_on_branch(&self, expected_branch: Option<&str>) -> Result<()> {
        let state = self.state.lock()?;
        if state.pinned_version.is_some() {
            return Err(read_only_error());
        }
        if state.tracking_branch.as_deref() != expected_branch {
            return Err(branch_switched_error(
                expected_branch,
                state.tracking_branch.as_deref(),
            ));
        }
        Ok(())
    }

    /// Capture a writable dataset and its branch together, after applying the
    /// normal consistency policy. A checkout after this sample cannot retarget it.
    #[doc(hidden)]
    pub async fn writable_dataset(&self) -> Result<Arc<Dataset>> {
        self.ensure_mutable()?;
        let refreshed = self.get().await?;
        let state = self.state.lock()?;
        if state.pinned_version.is_some() {
            return Err(read_only_error());
        }
        if refreshed.manifest().branch == state.tracking_branch {
            Ok(refreshed)
        } else {
            Ok(state.dataset.clone())
        }
    }

    /// Capture a writable dataset and fail if the handle switched branches
    /// since `expected_branch` was sampled.
    #[doc(hidden)]
    pub async fn writable_dataset_on_branch(
        &self,
        expected_branch: Option<&str>,
    ) -> Result<Arc<Dataset>> {
        self.ensure_mutable_on_branch(expected_branch)?;
        let refreshed = self.get().await?;
        let state = self.state.lock()?;
        if state.pinned_version.is_some() {
            return Err(read_only_error());
        }
        if state.tracking_branch.as_deref() != expected_branch {
            return Err(branch_switched_error(
                expected_branch,
                state.tracking_branch.as_deref(),
            ));
        }
        if refreshed.manifest().branch.as_deref() == expected_branch {
            Ok(refreshed)
        } else {
            Ok(state.dataset.clone())
        }
    }

    /// The branch of the visible snapshot, or `None` for `main`.
    pub fn current_branch(&self) -> Option<String> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .dataset
            .manifest()
            .branch
            .clone()
    }

    /// The branch to reattach to after time travel, or `None` for `main`.
    #[doc(hidden)]
    pub fn tracking_branch(&self) -> Option<String> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .tracking_branch
            .clone()
    }

    /// Retain the original branch identity in serialized handle state.
    #[doc(hidden)]
    pub async fn tracking_branch_identifier(&self) -> Result<refs::BranchIdentifier> {
        let state = self.state.lock()?.clone();
        Ok(state
            .tracking_branch_identifier
            .get_or_try_init(|| state.dataset.branch_identifier())
            .await?
            .clone())
    }

    /// Restore the original identity after reopening a serialized handle.
    /// A foreign snapshot can still be read, but reattachment and restore must
    /// validate against this identity rather than the newly opened branch.
    #[doc(hidden)]
    pub fn set_tracking_branch(&self, tracking_branch: Option<String>) -> Result<()> {
        self.state.lock()?.tracking_branch = tracking_branch;
        Ok(())
    }

    #[doc(hidden)]
    pub async fn set_tracking_branch_identifier(
        &self,
        identifier: refs::BranchIdentifier,
    ) -> Result<()> {
        let state = self.state.lock()?.clone();
        if state.pinned_version.is_none()
            || state.dataset.manifest().branch == state.tracking_branch
        {
            // Do not expose a writable replacement branch, or read replacement
            // data at the same version as an original same-branch snapshot.
            validate_branch_identity(&state.dataset, &identifier).await?;
        }
        self.state.lock()?.tracking_branch_identifier =
            Arc::new(OnceCell::new_with(Some(identifier)));
        Ok(())
    }

    /// Validate restore against the handle's branch before any commit is made.
    pub(crate) async fn restore_target(&self) -> Result<Arc<Dataset>> {
        let state = self.state.lock()?.clone();
        if state.pinned_version.is_none() || state.query_snapshot {
            return Err(Error::InvalidInput {
                message: "you must run checkout before running restore".to_string(),
            });
        }
        if state.dataset.manifest().branch != state.tracking_branch {
            return Err(Error::InvalidInput {
                message: format!(
                    "cannot restore a snapshot on branch '{}' with a handle scoped to branch '{}'; open a handle on the snapshot's branch before restoring",
                    state.dataset.manifest().branch.as_deref().unwrap_or("main"),
                    state.tracking_branch.as_deref().unwrap_or("main"),
                ),
            });
        }
        let identifier = state
            .tracking_branch_identifier
            .get_or_try_init(|| state.dataset.branch_identifier())
            .await?;
        validate_branch_identity(&state.dataset, identifier).await?;
        Ok(state.dataset)
    }

    /// Returns the version, if in time travel mode, or None otherwise.
    pub fn time_travel_version(&self) -> Option<u64> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        (!state.query_snapshot)
            .then_some(state.pinned_version)
            .flatten()
    }

    /// Capture the outgoing namespace selectors and their snapshot identity
    /// from one dataset-state sample, so a namespace request dispatched
    /// by branch name and pinned version can reject a table or branch
    /// replacement that lands while the request is in flight.
    ///
    /// The dataset `Arc`, branch, and pinned version are cloned under a
    /// single state lock; the guard's identifier is then derived from
    /// that cloned dataset alone, never re-sampled from mutable handle
    /// state. A concurrent checkout therefore cannot tear the selectors
    /// from their identity: the returned triple always describes one
    /// snapshot. Sampling selectors and identity through separate calls
    /// would let a checkout land between them, pairing one snapshot's
    /// selectors with another snapshot's (or no) guard.
    ///
    /// `pinned_version` overrides the handle's pinned version for
    /// callers that resolved one snapshot version for a multi-request
    /// operation (hybrid legs); the branch and guard still come from
    /// the single sample above, so the forwarded branch and its
    /// identity stay bound together.
    ///
    /// The returned guard retains the captured [`Arc<Dataset>`] and
    /// [`SnapshotGuardIdentifier`] through completion of the request;
    /// callers validate it after the response arrives and before
    /// exposing rows or a scalar count. Capturing re-reads storage via
    /// `branch_identifier`, so an already-recreated branch fails here,
    /// before dispatch. On main the guard identifies the pinned version's
    /// commit, since dropping and creating the table starts its versions
    /// over. The guard is `None` for live reads, which forward no
    /// version and read the branch's latest.
    pub async fn capture_snapshot_selectors(
        &self,
        pinned_version: Option<u64>,
    ) -> Result<(Option<String>, Option<u64>, Option<SnapshotBranchGuard>)> {
        let (dataset, branch, version) = {
            let state = self.state.lock()?;
            let version = pinned_version.or_else(|| {
                (!state.query_snapshot)
                    .then_some(state.pinned_version)
                    .flatten()
            });
            (
                state.dataset.clone(),
                state.dataset.manifest().branch.clone(),
                version,
            )
        };
        let guard = match version {
            Some(version) => SnapshotBranchGuard::capture(&dataset, version).await?,
            None => None,
        };
        Ok((branch, version, guard))
    }

    /// Capture one pinned snapshot for a multi-request operation or a
    /// count: branch, resolved version, snapshot guard, and the sampled
    /// dataset itself, all from one state sample.
    ///
    /// Unlike [`capture_snapshot_selectors`](Self::capture_snapshot_selectors),
    /// the returned version is always set. With `refresh`, a
    /// live handle first resolves its branch's latest version from
    /// storage, so the snapshot is fresh rather than the cached
    /// dataset (counts use this, matching what an unversioned
    /// namespace request would read at dispatch); without it, a live
    /// handle captures its currently resolved version (the hybrid
    /// pin, matching the handle's snapshot semantics). A pinned
    /// handle keeps its pinned version either way. The sampled
    /// dataset travels with the capture so callers can derive
    /// snapshot-bound facts (such as the count fallback's bounded
    /// column) from the exact schema the forwarded version executes
    /// against, instead of reading schema separately from mutable
    /// handle state. Retaining the capture across requests binds them
    /// to one snapshot even if the originating handle is checked out
    /// in between.
    pub async fn capture_pinned_snapshot(&self, refresh: bool) -> Result<PinnedSnapshotCapture> {
        let is_pinned = { self.state.lock()?.pinned_version.is_some() };
        if refresh && !is_pinned {
            // Resolve the branch's latest version from storage so a
            // live capture is fresh, matching what an unversioned
            // namespace request would read at dispatch.
            refresh_latest(self.state.clone()).await?;
        }
        let (dataset, branch, is_pinned) = {
            let state = self.state.lock()?;
            (
                state.dataset.clone(),
                state.dataset.manifest().branch.clone(),
                state.pinned_version.is_some() && !state.query_snapshot,
            )
        };
        let version = dataset.version().version;
        // A live handle on main has no version that the caller chose.
        let guard = if branch.is_some() || is_pinned {
            SnapshotBranchGuard::capture(&dataset, version).await?
        } else {
            None
        };
        Ok(PinnedSnapshotCapture {
            branch,
            version,
            guard,
            dataset,
        })
    }

    /// Validate a previously captured snapshot identity against fresh
    /// storage state, independent of this handle's current snapshot.
    ///
    /// This is the post-response half of
    /// [`capture_snapshot_selectors`](Self::capture_snapshot_selectors)
    /// for callers that carry the captured `(branch, identifier)` pair
    /// across a language boundary: the comparison reads the current
    /// identifier of the branch, or of the pinned version's commit on
    /// main, from storage and errors when it differs from the captured
    /// one, so a replacement during the request is rejected instead of
    /// exposing replacement data.
    pub async fn validate_snapshot_branch_guard(
        &self,
        branch: &str,
        identifier: &SnapshotGuardIdentifier,
    ) -> Result<()> {
        let dataset = { self.state.lock()?.dataset.clone() };
        identifier.validate(&dataset, branch).await
    }

    /// The (branch, pinned version) selectors of the visible snapshot,
    /// sampled under one lock so a concurrent checkout on a shared clone
    /// cannot tear the pair. `branch` is the snapshot manifest's branch
    /// (`None` = main); `version` follows `time_travel_version` semantics.
    ///
    /// Namespace dispatch must use
    /// [`capture_snapshot_selectors`](Self::capture_snapshot_selectors)
    /// instead, so the selectors and their snapshot identity come from
    /// the same sample; this pair alone carries no identity.
    pub fn snapshot_selectors(&self) -> (Option<String>, Option<u64>) {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let version = (!state.query_snapshot)
            .then_some(state.pinned_version)
            .flatten();
        (state.dataset.manifest().branch.clone(), version)
    }

    /// Convert into a wrapper in latest version mode.
    pub async fn as_latest(&self) -> Result<()> {
        let (dataset, tracking_branch, tracking_branch_identifier) = {
            let state = self.state.lock()?;
            if state.pinned_version.is_none() {
                return Ok(());
            }
            (
                state.dataset.clone(),
                state.tracking_branch.clone(),
                state.tracking_branch_identifier.clone(),
            )
        };

        let identifier = tracking_branch_identifier
            .get_or_try_init(|| dataset.branch_identifier())
            .await?;
        let new_dataset = dataset
            .checkout_version(refs::Ref::Version(tracking_branch.clone(), None))
            .await?;
        validate_branch_identity(&new_dataset, identifier).await?;

        let mut state = self.state.lock()?;
        if state.pinned_version.is_some()
            && Arc::ptr_eq(
                &state.tracking_branch_identifier,
                &tracking_branch_identifier,
            )
        {
            state.dataset = Arc::new(new_dataset);
            state.pinned_version = None;
            state.query_snapshot = false;
        }
        drop(state);
        if let ConsistencyMode::Eventual(bg_cache) = &self.consistency {
            bg_cache.invalidate();
        }
        Ok(())
    }

    /// Pin to a snapshot without changing the handle's tracking branch.
    /// Numeric versions resolve on the visible snapshot's branch; tags and
    /// explicit branch/version references can select another branch for reading.
    pub async fn as_time_travel(&self, target_version: impl Into<refs::Ref>) -> Result<()> {
        let target_ref = target_version.into();

        let (should_checkout, dataset, tracking_branch_identifier) = {
            let state = self.state.lock()?;
            let should = match state.pinned_version {
                None => true,
                Some(version) => match &target_ref {
                    refs::Ref::Version(branch, Some(target_ver)) => {
                        version != *target_ver
                            || branch.as_deref() != state.dataset.manifest().branch.as_deref()
                    }
                    refs::Ref::Version(_, None) => true,
                    refs::Ref::VersionNumber(target_ver) => version != *target_ver,
                    refs::Ref::Tag(_) => true,
                },
            };
            (
                should,
                state.dataset.clone(),
                state.tracking_branch_identifier.clone(),
            )
        };

        if !should_checkout {
            return Ok(());
        }

        // Once the visible snapshot leaves this branch, its Dataset can no
        // longer detect reuse of the original name. Retain that identity first.
        tracking_branch_identifier
            .get_or_try_init(|| dataset.branch_identifier())
            .await?;
        let new_dataset = dataset.checkout_version(target_ref).await?;
        self.state.lock()?.pin(new_dataset);
        Ok(())
    }

    pub(super) async fn as_of(&self, timestamp: DateTime<Utc>) -> Result<()> {
        loop {
            let dataset = self.state.lock()?.dataset.clone();
            let version = version_as_of(dataset.versions().await?, timestamp)?;
            let snapshot = dataset.checkout_version(version).await?;

            let mut state = self.state.lock()?;
            // A tag may have moved this handle to another branch during the lookup.
            if state.dataset.manifest().branch == dataset.manifest().branch {
                state.pin(snapshot);
                return Ok(());
            }
        }
    }

    pub async fn reload(&self) -> Result<()> {
        let (dataset, pinned_version) = {
            let state = self.state.lock()?;
            (state.dataset.clone(), state.pinned_version)
        };

        match pinned_version {
            None => {
                refresh_latest(self.state.clone()).await?;
                if let ConsistencyMode::Eventual(bg_cache) = &self.consistency {
                    bg_cache.invalidate();
                }
            }
            Some(version) => {
                if dataset.version().version == version {
                    return Ok(());
                }

                let new_dataset = dataset.checkout_version(version).await?;

                let mut state = self.state.lock()?;
                if state.pinned_version == Some(version) {
                    state.dataset = Arc::new(new_dataset);
                }
            }
        }

        Ok(())
    }
}

/// One pinned snapshot captured for namespace dispatch: the selectors
/// to forward, the snapshot guard to validate after each response, and
/// the sampled dataset whose schema the forwarded version executes
/// against.
///
/// See [`DatasetConsistencyWrapper::capture_pinned_snapshot`].
#[derive(Debug, Clone)]
pub struct PinnedSnapshotCapture {
    branch: Option<String>,
    version: u64,
    guard: Option<SnapshotBranchGuard>,
    dataset: Arc<Dataset>,
}

impl PinnedSnapshotCapture {
    /// The captured branch (`None` selects main server-side).
    pub fn branch(&self) -> Option<&str> {
        self.branch.as_deref()
    }

    /// The captured snapshot version to forward.
    pub fn version(&self) -> u64 {
        self.version
    }

    /// The snapshot guard captured with the selectors, if any.
    pub fn guard(&self) -> Option<&SnapshotBranchGuard> {
        self.guard.as_ref()
    }

    /// The sampled dataset; its schema is the executed snapshot's.
    pub fn dataset(&self) -> &Arc<Dataset> {
        &self.dataset
    }

    /// The bounded fallback count column for this snapshot's schema,
    /// or `None` when the schema has no narrow scalar column.
    pub fn bounded_count_column(&self) -> Option<String> {
        let arrow_schema = arrow_schema::Schema::from(self.dataset.schema());
        bounded_count_column(&arrow_schema)
    }
}

/// The narrowest bounded column to project for a QueryTable count
/// fallback, so the response scales with a fixed-width scalar instead of
/// user payloads. Only fixed-width scalars of at most 32 bytes qualify:
/// variable-width types (binary, text, lists, structs) and embedding
/// vectors scale with payload width, so a schema without a bounded
/// column returns `None` and the fallback projects the `_rowid`
/// system column instead of transferring payloads.
///
/// Callers must pass the schema of the snapshot the count request
/// actually executes against (see
/// [`DatasetConsistencyWrapper::capture_pinned_snapshot`]); a schema
/// sampled separately can describe a different snapshot after schema
/// evolution or a concurrent checkout, voiding the width bound.
pub fn bounded_count_column(schema: &arrow_schema::Schema) -> Option<String> {
    fn width(data_type: &arrow_schema::DataType) -> Option<u64> {
        use arrow_schema::DataType;
        match data_type {
            DataType::Boolean | DataType::Int8 | DataType::UInt8 => Some(1),
            DataType::Int16 | DataType::UInt16 | DataType::Float16 => Some(2),
            DataType::Int32 | DataType::UInt32 | DataType::Float32 | DataType::Date32 => Some(4),
            DataType::Time32(_) => Some(4),
            DataType::Int64
            | DataType::UInt64
            | DataType::Float64
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Time64(_)
            | DataType::Duration(_) => Some(8),
            DataType::Decimal128(_, _) => Some(16),
            DataType::Decimal256(_, _) => Some(32),
            DataType::FixedSizeBinary(n) if (1..=32).contains(n) => Some(*n as u64),
            _ => None,
        }
    }
    schema
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(index, field)| width(field.data_type()).map(|w| (w, index, field)))
        .min_by_key(|(w, index, _)| (*w, *index))
        .map(|(_, _, field)| field.name().clone())
}

/// The captured identity of a pinned snapshot, retained across a namespace
/// request so that rows or a scalar count of a table or branch that replaced
/// it are rejected before they are exposed.
///
/// See [`DatasetConsistencyWrapper::capture_snapshot_selectors`].
#[derive(Debug, Clone)]
pub struct SnapshotBranchGuard {
    dataset: Arc<Dataset>,
    branch: String,
    identifier: SnapshotGuardIdentifier,
}

/// What tells a pinned snapshot from the same version of a replacement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SnapshotGuardIdentifier {
    /// A branch has an identifier of its own.
    Branch(refs::BranchIdentifier),
    /// Main has none, so this is the commit of the pinned version.
    Main {
        version: u64,
        commit: String,
        /// The generation of the manifest file, if the object store has one.
        e_tag: Option<String>,
    },
}

impl SnapshotBranchGuard {
    /// The guarded branch name.
    pub fn branch(&self) -> &str {
        &self.branch
    }

    /// The identifier captured before dispatch.
    pub fn identifier(&self) -> &SnapshotGuardIdentifier {
        &self.identifier
    }

    /// Guard `version`, which `dataset` has checked out. `None` if a caller
    /// overrides the version of a handle on main with one it did not open.
    async fn capture(dataset: &Arc<Dataset>, version: u64) -> Result<Option<Self>> {
        let (branch, identifier) = match &dataset.manifest().branch {
            Some(branch) => {
                let identifier = dataset.branch_identifier().await?;
                (branch.clone(), SnapshotGuardIdentifier::Branch(identifier))
            }
            None if dataset.version().version == version => {
                let identifier = SnapshotGuardIdentifier::Main {
                    version,
                    commit: commit_of(dataset.manifest()),
                    e_tag: dataset.manifest_location().e_tag.clone(),
                };
                (refs::MAIN_BRANCH.to_string(), identifier)
            }
            None => return Ok(None),
        };
        Ok(Some(Self {
            dataset: dataset.clone(),
            branch,
            identifier,
        }))
    }

    /// Re-read the current identifier from storage and error
    /// clearly when it differs from the captured identifier.
    ///
    /// The comparison is against the captured identifier, not against
    /// any mutable current-handle state, so a checkout or refresh of
    /// the originating handle during the request cannot mask a
    /// replacement. A branch deleted outright surfaces the storage
    /// lookup's not-found error.
    pub async fn validate(&self) -> Result<()> {
        self.identifier.validate(&self.dataset, &self.branch).await
    }
}

impl SnapshotGuardIdentifier {
    async fn validate(&self, dataset: &Dataset, branch: &str) -> Result<()> {
        match self {
            Self::Branch(identifier) => {
                validate_captured_branch_identity(dataset, branch, identifier).await
            }
            Self::Main {
                version,
                commit,
                e_tag,
            } => validate_captured_commit(dataset, *version, commit, e_tag.as_deref()).await,
        }
    }
}

/// Identifies the commit that wrote `manifest`: the transaction file has a
/// UUID in its name. Older manifests may have only a timestamp.
fn commit_of(manifest: &lance_table::format::Manifest) -> String {
    let transaction = manifest.transaction_file.as_deref().unwrap_or_default();
    format!("{transaction}@{}", manifest.timestamp_nanos)
}

/// Check that `version` of main in storage is still the one `commit` wrote.
///
/// This does not use the manifest cache, which could still have the old one.
async fn validate_captured_commit(
    dataset: &Dataset,
    version: u64,
    commit: &str,
    e_tag: Option<&str>,
) -> Result<()> {
    let main = dataset.branch_location().find_main()?;
    let storage = dataset.storage(None).await?;
    let current = async {
        let location = dataset
            .commit_handler()
            .resolve_version_location(&main.path, version, &storage)
            .await?;
        if e_tag.is_some() && location.e_tag.as_deref() == e_tag {
            return Ok(true);
        }
        let manifest = read_manifest(&storage, &location.path, location.size).await?;
        Ok::<_, lance::Error>(commit_of(&manifest) == commit)
    };
    let reason = match current.await {
        Ok(true) => return Ok(()),
        Ok(false) => {
            "is not the snapshot that this table handle checked out: the table was dropped or \
             created again"
        }
        Err(error) if error.is_not_found() => {
            "no longer exists: it was cleaned up, or the table was dropped"
        }
        Err(error) => return Err(error.into()),
    };
    Err(Error::SnapshotVerification {
        message: format!(
            "version {version} {reason}. Open the table again, and rebuild permutations and \
             datasets that read it"
        ),
    })
}

async fn validate_captured_branch_identity(
    dataset: &Dataset,
    branch: &str,
    expected: &refs::BranchIdentifier,
) -> Result<()> {
    let current = dataset.branches().get(branch).await?.identifier;
    if &current != expected {
        return Err(lance::Error::RefNotFound {
            message: format!("branch {branch} was deleted and recreated"),
        }
        .into());
    }
    Ok(())
}

async fn validate_branch_identity(
    dataset: &Dataset,
    expected: &refs::BranchIdentifier,
) -> Result<()> {
    if &dataset.branch_identifier().await? != expected {
        return Err(lance::Error::RefNotFound {
            message: format!(
                "branch {} was deleted and recreated",
                dataset.manifest().branch.as_deref().unwrap_or("main")
            ),
        }
        .into());
    }
    Ok(())
}

fn read_only_error() -> Error {
    Error::InvalidInput {
        message: "table cannot be modified when a specific version is checked out".into(),
    }
}

fn branch_switched_error(expected: Option<&str>, actual: Option<&str>) -> Error {
    Error::InvalidInput {
        message: format!(
            "table handle switched from branch '{}' to '{}' while mutation was in progress; \
             retry on a dedicated handle",
            expected.unwrap_or("main"),
            actual.unwrap_or("main"),
        ),
    }
}

async fn refresh_latest(state: Arc<Mutex<DatasetState>>) -> Result<Arc<Dataset>> {
    let dataset = { state.lock()?.dataset.clone() };

    let mut ds = (*dataset).clone();
    ds.checkout_latest().await?;
    let new_arc = Arc::new(ds);

    {
        let mut state = state.lock()?;
        let (stored, latest) = (state.dataset.manifest(), new_arc.manifest());
        // A table that was dropped and created again starts over at version 1, but
        // is committed later. An outdated listing gives an earlier commit.
        let recreated =
            latest.timestamp() > stored.timestamp() && Arc::ptr_eq(&state.dataset, &dataset);
        if state.pinned_version.is_none()
            && latest.branch == state.tracking_branch
            && (latest.version >= stored.version || recreated)
        {
            state.dataset = new_arc.clone();
        }
    }

    Ok(new_arc)
}

fn unwrap_shared_error(arc: Arc<Error>) -> Error {
    match Arc::try_unwrap(arc) {
        Ok(err) => err,
        Err(arc) => Error::Runtime {
            message: arc.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    use lance::{
        dataset::{WriteMode, WriteParams},
        io::StorageParams,
    };

    use super::*;

    use lance_io::assert_io_eq;
    use lance_io::utils::tracking_store::IOTracker;

    use crate::{connect, table::WriteOptions, utils::background_cache::clock};

    async fn create_test_dataset(uri: &str) -> Dataset {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema),
            uri,
            Some(WriteParams::default()),
        )
        .await
        .unwrap()
    }

    async fn append_to_dataset(uri: &str) -> Dataset {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![4, 5, 6]))],
        )
        .unwrap();
        Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema),
            uri,
            Some(WriteParams {
                mode: WriteMode::Append,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn test_get_returns_dataset() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds = create_test_dataset(uri).await;
        let version = ds.version().version;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);
        let ds1 = wrapper.get().await.unwrap();
        let ds2 = wrapper.get().await.unwrap();

        assert_eq!(ds1.version().version, version);
        assert_eq!(ds2.version().version, version);

        // Arc<Dataset> is independent — not borrowing from wrapper
        drop(wrapper);
        assert_eq!(ds1.version().version, version);
    }

    #[tokio::test]
    async fn test_update_stores_newer_version() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds_v1 = create_test_dataset(uri).await;
        assert_eq!(ds_v1.version().version, 1);

        let wrapper = DatasetConsistencyWrapper::new_latest(ds_v1, None);

        let ds_v2 = append_to_dataset(uri).await;
        assert_eq!(ds_v2.version().version, 2);

        wrapper.update(ds_v2);

        let ds = wrapper.get().await.unwrap();
        assert_eq!(ds.version().version, 2);
    }

    #[tokio::test]
    async fn test_update_raises_the_read_freshness_baseline() {
        use crate::database::read_freshness::FreshnessBaselines;

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds_v1 = create_test_dataset(uri).await;
        let baselines = FreshnessBaselines::default();
        let wrapper = DatasetConsistencyWrapper::new_latest(ds_v1, None)
            .with_freshness(Some(TableFreshness::new(baselines.clone(), "t".into())));
        let raised = || baselines.lock().unwrap().contains_key("t");
        assert!(!raised());

        wrapper.update(append_to_dataset(uri).await);
        assert!(raised());

        // A caller that stops waiting: the commit still lands in the task, and
        // the baseline has to rise with it.
        baselines.lock().unwrap().clear();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let commit_uri = uri.to_string();
        let write = wrapper.commit_and_update(async move {
            started_tx.send(()).unwrap();
            release_rx.await.unwrap();
            Ok((append_to_dataset(&commit_uri).await, ()))
        });
        tokio::select! {
            biased;
            _ = write => panic!("the commit is held, so the write cannot finish"),
            _ = started_rx => {}
        }
        assert!(!raised());
        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(30), async {
            while wrapper.get().await.unwrap().version().version < 3 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the commit of the dropped write reaches the handle");
        assert!(raised());
    }

    #[tokio::test]
    async fn test_update_ignores_older_version() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds_v1 = create_test_dataset(uri).await;
        let ds_v2 = append_to_dataset(uri).await;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds_v2, None);
        wrapper.update(ds_v1);

        let ds = wrapper.get().await.unwrap();
        assert_eq!(ds.version().version, 2);
    }

    #[tokio::test]
    async fn test_ensure_mutable_allows_latest() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds = create_test_dataset(uri).await;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);
        assert!(wrapper.ensure_mutable().is_ok());
    }

    #[tokio::test]
    async fn test_ensure_mutable_rejects_time_travel() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds = create_test_dataset(uri).await;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);
        wrapper.as_time_travel(1u64).await.unwrap();

        assert!(wrapper.ensure_mutable().is_err());
    }

    #[tokio::test]
    async fn test_time_travel_version() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds = create_test_dataset(uri).await;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);
        assert_eq!(wrapper.time_travel_version(), None);

        wrapper.as_time_travel(1u64).await.unwrap();
        assert_eq!(wrapper.time_travel_version(), Some(1));
    }

    async fn guard_of_version_1(uri: &str) -> SnapshotBranchGuard {
        let ds = create_test_dataset(uri).await;
        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);
        wrapper.as_time_travel(1u64).await.unwrap();
        let (_, version, guard) = wrapper.capture_snapshot_selectors(None).await.unwrap();
        assert_eq!(version, Some(1));
        guard.unwrap()
    }

    async fn snapshot_error(guard: &SnapshotBranchGuard) -> String {
        match guard.validate().await {
            Err(Error::SnapshotVerification { message }) => message,
            other => panic!("expected a snapshot verification error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_guard_reports_a_recreated_table() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let guard = guard_of_version_1(uri).await;
        guard.validate().await.unwrap();

        std::fs::remove_dir_all(uri).unwrap();
        create_test_dataset(uri).await;
        let message = snapshot_error(&guard).await;
        assert!(message.contains("dropped or created again"), "{message}");
        assert!(!message.contains("no longer exists"), "{message}");
    }

    #[tokio::test]
    async fn test_guard_does_not_report_a_cleaned_up_version_as_recreated() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let guard = guard_of_version_1(uri).await;
        let latest = append_to_dataset(uri).await;
        guard.validate().await.unwrap();

        latest
            .cleanup_old_versions(chrono::Duration::zero(), Some(true), None)
            .await
            .unwrap();
        let message = snapshot_error(&guard).await;
        assert!(message.contains("no longer exists"), "{message}");
        assert!(message.contains("cleaned up"), "{message}");
        assert!(!message.contains("created again"), "{message}");
    }

    #[tokio::test]
    async fn test_query_snapshot_samples_dataset_and_pin_together() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds = create_test_dataset(uri).await;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);
        wrapper.as_time_travel(1u64).await.unwrap();
        let stale_time_travel_dataset = wrapper.get().await.unwrap();

        append_to_dataset(uri).await;
        wrapper.as_latest().await.unwrap();

        let snapshot = wrapper.new_query_snapshot().await.unwrap();
        let snapshot_dataset = snapshot.get().await.unwrap();
        assert_eq!(snapshot_dataset.version().version, 2);
        assert_ne!(
            snapshot_dataset.version().version,
            stale_time_travel_dataset.version().version
        );
        assert_eq!(snapshot.time_travel_version(), None);
    }

    #[tokio::test]
    async fn test_query_snapshot_reads_table_recreated_at_lower_version() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        create_test_dataset(uri).await;
        let ds = append_to_dataset(uri).await;
        assert_eq!(ds.version().version, 2);
        let wrapper = DatasetConsistencyWrapper::new_latest(ds, Some(Duration::ZERO));

        std::fs::remove_dir_all(uri).unwrap();
        create_test_dataset(uri).await;

        let snapshot = wrapper.new_query_snapshot().await.unwrap();
        let dataset = snapshot.get().await.unwrap();
        assert_eq!(dataset.version().version, 1);
        let rows = dataset.scan().try_into_batch().await.unwrap();
        assert_eq!(rows.num_rows(), 3);
    }

    #[tokio::test]
    async fn test_refresh_stores_recreated_table_but_not_an_older_version() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        create_test_dataset(uri).await;
        let ds = append_to_dataset(uri).await;
        let wrapper = DatasetConsistencyWrapper::new_latest(ds.clone(), None);

        // Without the manifest of version 2, a refresh finds version 1.
        let manifest = ds.manifest_location().path.filename().unwrap();
        std::fs::remove_file(dir.path().join("_versions").join(manifest)).unwrap();
        wrapper.reload().await.unwrap();
        assert_eq!(wrapper.get().await.unwrap().version().version, 2);

        std::fs::remove_dir_all(uri).unwrap();
        create_test_dataset(uri).await;
        let capture = wrapper.capture_pinned_snapshot(true).await.unwrap();
        assert_eq!(capture.version(), 1);
        assert_eq!(wrapper.get().await.unwrap().version().version, 1);
    }

    #[test]
    fn test_query_snapshot_uses_dataset_stored_during_refresh() {
        // The refresh reads files on the only blocking thread, so it cannot
        // finish while the test holds that thread.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let uri = dir.path().to_str().unwrap();
            create_test_dataset(uri).await;
            let ds = append_to_dataset(uri).await;
            let wrapper = DatasetConsistencyWrapper::new_latest(ds.clone(), Some(Duration::ZERO));
            std::fs::remove_dir_all(uri).unwrap();
            create_test_dataset(uri).await;

            let (release, held) = std::sync::mpsc::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || held.recv());
            let mut snapshot = std::pin::pin!(wrapper.new_query_snapshot());
            assert!(futures::poll!(&mut snapshot).is_pending());
            // Replace the stored dataset, as a checkout does.
            wrapper.update(ds);
            release.send(()).unwrap();
            blocker.await.unwrap().unwrap();

            let snapshot = snapshot.await.unwrap();
            assert_eq!(snapshot.get().await.unwrap().version().version, 2);
        });
    }

    #[tokio::test]
    async fn test_as_latest_from_time_travel() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds = create_test_dataset(uri).await;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);
        wrapper.as_time_travel(1u64).await.unwrap();
        assert!(wrapper.ensure_mutable().is_err());

        wrapper.as_latest().await.unwrap();
        assert!(wrapper.ensure_mutable().is_ok());
        assert_eq!(wrapper.time_travel_version(), None);
    }

    #[tokio::test]
    async fn test_lazy_consistency_never_refreshes() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds = create_test_dataset(uri).await;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);
        let v1 = wrapper.get().await.unwrap().version().version;

        // External write
        append_to_dataset(uri).await;

        // Lazy consistency should not pick up external write
        let v_after = wrapper.get().await.unwrap().version().version;
        assert_eq!(v1, v_after);
    }

    #[tokio::test]
    async fn test_strong_consistency_always_refreshes() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds = create_test_dataset(uri).await;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds, Some(Duration::ZERO));
        let v1 = wrapper.get().await.unwrap().version().version;

        // External write
        append_to_dataset(uri).await;

        // Strong consistency should pick up external write
        let v_after = wrapper.get().await.unwrap().version().version;
        assert_eq!(v_after, v1 + 1);
    }

    #[tokio::test]
    async fn test_eventual_consistency_background_refresh() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds = create_test_dataset(uri).await;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds, Some(Duration::from_millis(200)));

        // Freeze `cached_at` on the mock clock so a slow external write below can't
        // expire the TTL before the explicit advance_by() does (flake on loaded CI).
        clock::pin();

        // Populate the cache
        let v1 = wrapper.get().await.unwrap().version().version;
        assert_eq!(v1, 1);

        // External write
        append_to_dataset(uri).await;

        // Should return cached value immediately (within TTL), regardless of how
        // long the external write above took on a slow CI runner.
        let v_cached = wrapper.get().await.unwrap().version().version;
        assert_eq!(v_cached, 1);

        // Advance the mock clock past the TTL so the next get() triggers a refresh.
        clock::advance_by(Duration::from_millis(300));
        let v_after = wrapper.get().await.unwrap().version().version;
        assert_eq!(v_after, 2);
    }

    #[tokio::test]
    async fn test_eventual_consistency_update_invalidates_cache() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds_v1 = create_test_dataset(uri).await;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds_v1, Some(Duration::from_secs(60)));

        // Simulate a write that produces v2
        let ds_v2 = append_to_dataset(uri).await;
        wrapper.update(ds_v2);

        // get() should return v2 immediately (update invalidated the bg_cache,
        // and the mutex state was updated)
        let v = wrapper.get().await.unwrap().version().version;
        assert_eq!(v, 2);
    }

    #[tokio::test]
    async fn test_iops_open_strong_consistency() {
        let db = connect("memory://")
            .read_consistency_interval(Duration::ZERO)
            .execute()
            .await
            .expect("Failed to connect to database");
        let io_stats = IOTracker::default();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

        let table = db
            .create_empty_table("test", schema)
            .write_options(WriteOptions {
                lance_write_params: Some(WriteParams {
                    store_params: Some(lance::io::StorageParams {
                        backend_wrappers: vec![Arc::new(io_stats.clone())],
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            })
            .execute()
            .await
            .unwrap();

        io_stats.incremental_stats();

        // We should only need 1 read IOP to check the schema: looking for the
        // latest version.
        table.schema().await.unwrap();
        let stats = io_stats.incremental_stats();
        assert_io_eq!(stats, read_iops, 1);
    }

    /// Regression test: a write that races with as_time_travel() must not panic.
    ///
    /// Sequence: ensure_mutable() passes → as_time_travel() completes → write
    /// calls update().  Previously the assert!() in update() would fire.
    #[tokio::test]
    async fn test_update_after_concurrent_time_travel_does_not_panic() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds_v1 = create_test_dataset(uri).await;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds_v1, None);

        // Simulate: as_time_travel() completes just before the write's update().
        wrapper.as_time_travel(1u64).await.unwrap();
        assert_eq!(wrapper.time_travel_version(), Some(1));

        // The write already committed to storage; now it calls update().
        // This must not panic, and the wrapper must stay pinned.
        let ds_v2 = append_to_dataset(uri).await;
        wrapper.update(ds_v2);

        let ds = wrapper.get().await.unwrap();
        assert_eq!(ds.version().version, 1);
    }

    /// Regression test: before the fix, the reload fast-path (no version change)
    /// did not reset `last_consistency_check`, causing a list call on every
    /// subsequent query once the interval expired.
    #[tokio::test]
    async fn test_reload_resets_consistency_timer() {
        let db = connect("memory://")
            .read_consistency_interval(Duration::from_secs(1))
            .execute()
            .await
            .unwrap();
        let io_stats = IOTracker::default();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let table = db
            .create_empty_table("test", schema)
            .write_options(WriteOptions {
                lance_write_params: Some(WriteParams {
                    store_params: Some(StorageParams {
                        backend_wrappers: vec![Arc::new(io_stats.clone())],
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            })
            .execute()
            .await
            .unwrap();

        let start = Instant::now();
        io_stats.incremental_stats(); // reset

        // Step 1: within interval — no list
        table.schema().await.unwrap();
        let s = io_stats.incremental_stats();
        assert_io_eq!(s, read_iops, 0, "step 1, elapsed={:?}", start.elapsed());

        // Step 2: still within interval — no list
        table.schema().await.unwrap();
        let s = io_stats.incremental_stats();
        assert_io_eq!(s, read_iops, 0, "step 2, elapsed={:?}", start.elapsed());

        // Step 3: sleep past the 1s boundary
        tokio::time::sleep(Duration::from_secs(1)).await;

        // Step 4: interval expired — exactly 1 list, timer resets
        table.schema().await.unwrap();
        let s = io_stats.incremental_stats();
        assert_io_eq!(s, read_iops, 1, "step 4, elapsed={:?}", start.elapsed());

        // Step 5: 10 more calls — timer just reset, no lists (THIS is the regression test).
        for _ in 0..10 {
            table.schema().await.unwrap();
        }
        let s = io_stats.incremental_stats();
        assert_io_eq!(s, read_iops, 0, "step 5, elapsed={:?}", start.elapsed());
    }

    /// Helper: poison the mutex inside a DatasetConsistencyWrapper.
    fn poison_state(wrapper: &DatasetConsistencyWrapper) {
        let state = wrapper.state.clone();
        let handle = std::thread::spawn(move || {
            let _guard = state.lock().unwrap();
            panic!("intentional panic to poison mutex");
        });
        let _ = handle.join(); // join collects the panic
        assert!(wrapper.state.lock().is_err(), "mutex should be poisoned");
    }

    #[tokio::test]
    async fn test_get_returns_error_on_poisoned_lock() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds = create_test_dataset(uri).await;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);
        poison_state(&wrapper);

        // get() should return Err, not panic
        let result = wrapper.get().await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_ensure_mutable_returns_error_on_poisoned_lock() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds = create_test_dataset(uri).await;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);
        poison_state(&wrapper);

        let result = wrapper.ensure_mutable();
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_update_recovers_from_poisoned_lock() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds = create_test_dataset(uri).await;
        let ds_v2 = append_to_dataset(uri).await;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);
        poison_state(&wrapper);

        // update() returns (), should not panic
        wrapper.update(ds_v2);
    }

    #[tokio::test]
    async fn test_time_travel_version_recovers_from_poisoned_lock() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds = create_test_dataset(uri).await;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);
        poison_state(&wrapper);

        // Should not panic, returns whatever was in the mutex
        let _version = wrapper.time_travel_version();
    }

    #[tokio::test]
    async fn test_as_latest_returns_error_on_poisoned_lock() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds = create_test_dataset(uri).await;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);
        poison_state(&wrapper);

        let result = wrapper.as_latest().await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_as_time_travel_returns_error_on_poisoned_lock() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds = create_test_dataset(uri).await;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);
        poison_state(&wrapper);

        let result = wrapper.as_time_travel(1u64).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_reload_returns_error_on_poisoned_lock() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds = create_test_dataset(uri).await;

        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);
        poison_state(&wrapper);

        let result = wrapper.reload().await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_as_branch_is_writable_and_tracked() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();

        // v1 on main, then shallow-clone a branch off it
        let mut ds = create_test_dataset(uri).await;
        let v1 = ds.version().version;
        ds.create_branch("exp", v1, None).await.unwrap();

        // wrapper starts on main: latest, writable, no branch
        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);
        assert_eq!(wrapper.current_branch(), None);

        // switch to the branch
        wrapper.as_branch("exp").await.unwrap();
        assert_eq!(wrapper.current_branch().as_deref(), Some("exp"));

        // a branch is writable (unlike a pinned/time-travel checkout)
        wrapper.ensure_mutable().unwrap();
        assert_eq!(wrapper.time_travel_version(), None);

        // get() returns the branch dataset
        let on_branch = wrapper.get().await.unwrap();
        assert_eq!(on_branch.manifest().branch.as_deref(), Some("exp"));

        // Cross-branch snapshots keep the branch selected by as_branch,
        // including when an internal query snapshot is taken.
        wrapper.as_time_travel(("main", v1)).await.unwrap();
        assert_eq!(wrapper.current_branch(), None);
        let snapshot = wrapper.new_query_snapshot().await.unwrap();
        assert!(snapshot.restore_target().await.is_err());
        snapshot.as_latest().await.unwrap();
        assert_eq!(snapshot.current_branch().as_deref(), Some("exp"));
        wrapper.as_latest().await.unwrap();
        assert_eq!(wrapper.current_branch().as_deref(), Some("exp"));

        // Internal query snapshots must retain the original identity, too.
        wrapper.as_time_travel(("main", v1)).await.unwrap();
        let snapshot = wrapper.new_query_snapshot().await.unwrap();
        let mut main = wrapper.get().await.unwrap().as_ref().clone();
        main.delete_branch("exp").await.unwrap();
        main.create_branch("exp", v1, None).await.unwrap();
        assert!(snapshot.as_latest().await.is_err());
        assert!(wrapper.as_latest().await.is_err());
    }

    #[tokio::test]
    async fn test_writable_dataset_on_branch_rejects_branch_switch() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();

        let mut ds = create_test_dataset(uri).await;
        let v1 = ds.version().version;
        ds.create_branch("exp", v1, None).await.unwrap();

        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);
        assert_eq!(
            wrapper
                .writable_dataset_on_branch(None)
                .await
                .unwrap()
                .manifest()
                .branch,
            None
        );

        wrapper.as_branch("exp").await.unwrap();
        let err = wrapper.writable_dataset_on_branch(None).await.unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("branch") && message.contains("exp")),
            "{err:?}"
        );
        assert_eq!(
            wrapper
                .writable_dataset_on_branch(Some("exp"))
                .await
                .unwrap()
                .manifest()
                .branch
                .as_deref(),
            Some("exp")
        );
    }

    /// The selectors and guard of one capture always describe the same
    /// snapshot, even while another task checks out back and forth.
    /// Sampling them separately could pair `exp` selectors with main's
    /// missing guard (or the reverse) and let a branch replacement
    /// through; the atomic capture must never produce either tear.
    #[tokio::test]
    async fn test_capture_snapshot_selectors_never_tears_under_concurrent_checkout() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();

        let mut ds = create_test_dataset(uri).await;
        let v1 = ds.version().version;
        ds.create_branch("exp", v1, None).await.unwrap();

        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);
        wrapper.as_time_travel(("exp", v1)).await.unwrap();

        let toggling = wrapper.clone();
        let toggle = tokio::spawn(async move {
            for _ in 0..50 {
                toggling.as_time_travel(("main", v1)).await.unwrap();
                toggling.as_time_travel(("exp", v1)).await.unwrap();
            }
        });

        for _ in 0..50 {
            let (branch, version, guard) = wrapper.capture_snapshot_selectors(None).await.unwrap();
            assert_eq!(version, Some(v1));
            match branch.as_deref() {
                Some("exp") => {
                    let guard = guard.expect("pinned exp capture must carry its guard");
                    assert_eq!(guard.branch(), "exp");
                    guard.validate().await.unwrap();
                }
                None => {
                    let guard = guard.expect("pinned main capture must carry its guard");
                    assert_eq!(guard.branch(), "main");
                    guard.validate().await.unwrap();
                }
                other => panic!("unexpected branch {other:?}"),
            }
        }
        toggle.await.unwrap();

        // A capture taken before a checkout keeps its own identity:
        // replacing the branch afterwards fails the captured guard even
        // though the handle no longer points at the branch.
        wrapper.as_time_travel(("exp", v1)).await.unwrap();
        let (branch, version, guard) = wrapper.capture_snapshot_selectors(None).await.unwrap();
        assert_eq!(branch.as_deref(), Some("exp"));
        assert_eq!(version, Some(v1));
        let guard = guard.unwrap();
        wrapper.as_time_travel(("main", v1)).await.unwrap();
        guard.validate().await.unwrap();
        let mut main = wrapper.get().await.unwrap().as_ref().clone();
        main.delete_branch("exp").await.unwrap();
        main.create_branch("exp", v1, None).await.unwrap();
        let err = guard.validate().await.unwrap_err().to_string();
        assert!(err.contains("deleted and recreated"), "{err}");
    }

    /// A pinned capture resolves a live handle to the branch's latest
    /// version from storage (not the cached dataset) and retains the
    /// sampled dataset, so facts derived from its schema describe the
    /// snapshot the forwarded version executes against. A pinned
    /// handle keeps its version.
    #[tokio::test]
    async fn test_capture_pinned_snapshot_resolves_fresh_and_retains_dataset() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let ds = create_test_dataset(uri).await;
        let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);

        // External commit the cached dataset has not seen. Without a
        // refresh the capture keeps the resolved (cached) version;
        // with one it resolves the branch's latest from storage.
        append_to_dataset(uri).await;
        let capture = wrapper.capture_pinned_snapshot(false).await.unwrap();
        assert_eq!(capture.version(), 1);
        let capture = wrapper.capture_pinned_snapshot(true).await.unwrap();
        assert_eq!(capture.version(), 2);
        assert_eq!(capture.dataset().version().version, 2);
        assert_eq!(capture.branch(), None);
        assert!(capture.guard().is_none());

        wrapper.as_time_travel(1u64).await.unwrap();
        let capture = wrapper.capture_pinned_snapshot(true).await.unwrap();
        assert_eq!(capture.version(), 1);
        assert_eq!(capture.dataset().version().version, 1);
    }
}
