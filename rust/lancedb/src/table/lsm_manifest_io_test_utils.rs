// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Int32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use lance::dataset::ReadParams;
use lance::dataset::mem_wal::{DatasetMemWalExt, WriterOptions};
use lance::io::{BackendWrapper, StorageParams};
use lance_index::mem_wal::MemWalIndexDetails;
use lance_io::storage::Path as ObjectPath;
use lance_io::storage::{
    self, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PaginatedListOptions, PaginatedListResult, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, RenameOptions, StorageBackend,
};
use tokio::sync::{Barrier, Notify};
use uuid::Uuid;

use crate::table::RTEWriteSpec;
use crate::{Connection, Table, connect};

#[derive(Debug, Clone)]
pub(super) struct PauseHandle {
    arrived: Arc<Notify>,
    release: Arc<Notify>,
    fail_on_release: Arc<AtomicBool>,
}

impl PauseHandle {
    fn new() -> Self {
        Self {
            arrived: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
            fail_on_release: Arc::new(AtomicBool::new(false)),
        }
    }

    pub(super) async fn wait_arrived(&self) {
        self.arrived.notified().await;
    }

    pub(super) fn release(&self) {
        self.release.notify_one();
    }

    pub(super) fn release_with_error(&self) {
        self.fail_on_release.store(true, Ordering::SeqCst);
        self.release.notify_one();
    }

    async fn pause(&self) -> bool {
        self.arrived.notify_one();
        self.release.notified().await;
        self.fail_on_release.load(Ordering::SeqCst)
    }
}

#[derive(Debug)]
pub(super) struct ManifestIoTracker {
    mem_wal_dir: String,
    delay: Duration,
    manifest_reads: AtomicUsize,
    manifest_heads: AtomicUsize,
    manifest_body_reads: AtomicUsize,
    wal_reads: AtomicUsize,
    shard_manifest_heads: Mutex<HashMap<Uuid, usize>>,
    shard_manifest_body_reads: Mutex<HashMap<Uuid, usize>>,
    shard_wal_reads: Mutex<HashMap<Uuid, usize>>,
    in_flight_shards: Mutex<HashMap<Uuid, usize>>,
    peak_in_flight_shards: AtomicUsize,
    fail_shards: Mutex<HashMap<Uuid, Duration>>,
    fail_shard_body_reads: Mutex<HashMap<Uuid, Duration>>,
    pause_heads: Mutex<HashMap<Uuid, VecDeque<PauseHandle>>>,
    pause_body_reads: Mutex<HashMap<Uuid, VecDeque<PauseHandle>>>,
    pause_wal_reads: Mutex<HashMap<Uuid, VecDeque<PauseHandle>>>,
    pause_wal_puts: Mutex<HashMap<Uuid, VecDeque<PauseHandle>>>,
    fail_writes: AtomicBool,
    shard_listing_barrier: Mutex<Option<Arc<Barrier>>>,
}

impl ManifestIoTracker {
    pub(super) fn new(mem_wal_dir: String, delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            mem_wal_dir,
            delay,
            manifest_reads: AtomicUsize::new(0),
            manifest_heads: AtomicUsize::new(0),
            manifest_body_reads: AtomicUsize::new(0),
            wal_reads: AtomicUsize::new(0),
            shard_manifest_heads: Mutex::new(HashMap::new()),
            shard_manifest_body_reads: Mutex::new(HashMap::new()),
            shard_wal_reads: Mutex::new(HashMap::new()),
            in_flight_shards: Mutex::new(HashMap::new()),
            peak_in_flight_shards: AtomicUsize::new(0),
            fail_shards: Mutex::new(HashMap::new()),
            fail_shard_body_reads: Mutex::new(HashMap::new()),
            pause_heads: Mutex::new(HashMap::new()),
            pause_body_reads: Mutex::new(HashMap::new()),
            pause_wal_reads: Mutex::new(HashMap::new()),
            pause_wal_puts: Mutex::new(HashMap::new()),
            fail_writes: AtomicBool::new(false),
            shard_listing_barrier: Mutex::new(None),
        })
    }

    pub(super) fn reset(&self) {
        self.manifest_reads.store(0, Ordering::SeqCst);
        self.manifest_heads.store(0, Ordering::SeqCst);
        self.manifest_body_reads.store(0, Ordering::SeqCst);
        self.wal_reads.store(0, Ordering::SeqCst);
        self.shard_manifest_heads.lock().unwrap().clear();
        self.shard_manifest_body_reads.lock().unwrap().clear();
        self.shard_wal_reads.lock().unwrap().clear();
        self.peak_in_flight_shards.store(0, Ordering::SeqCst);
        self.in_flight_shards.lock().unwrap().clear();
    }

    pub(super) fn manifest_reads(&self) -> usize {
        self.manifest_reads.load(Ordering::SeqCst)
    }

    pub(super) fn manifest_heads(&self) -> usize {
        self.manifest_heads.load(Ordering::SeqCst)
    }

    pub(super) fn manifest_body_reads(&self) -> usize {
        self.manifest_body_reads.load(Ordering::SeqCst)
    }

    pub(super) fn wal_reads(&self) -> usize {
        self.wal_reads.load(Ordering::SeqCst)
    }

    pub(super) fn manifest_heads_for(&self, shard_id: Uuid) -> usize {
        self.shard_manifest_heads
            .lock()
            .unwrap()
            .get(&shard_id)
            .copied()
            .unwrap_or(0)
    }

    pub(super) fn manifest_body_reads_for(&self, shard_id: Uuid) -> usize {
        self.shard_manifest_body_reads
            .lock()
            .unwrap()
            .get(&shard_id)
            .copied()
            .unwrap_or(0)
    }

    pub(super) fn wal_reads_for(&self, shard_id: Uuid) -> usize {
        self.shard_wal_reads
            .lock()
            .unwrap()
            .get(&shard_id)
            .copied()
            .unwrap_or(0)
    }

    pub(super) fn peak_in_flight_shards(&self) -> usize {
        self.peak_in_flight_shards.load(Ordering::SeqCst)
    }

    pub(super) fn fail_shard_after(&self, shard_id: Uuid, delay: Duration) {
        self.fail_shards.lock().unwrap().insert(shard_id, delay);
    }

    pub(super) fn fail_shard_body_reads_after(&self, shard_id: Uuid, delay: Duration) {
        self.fail_shard_body_reads
            .lock()
            .unwrap()
            .insert(shard_id, delay);
    }

    pub(super) fn clear_fail_shard(&self, shard_id: Uuid) {
        self.fail_shards.lock().unwrap().remove(&shard_id);
        self.fail_shard_body_reads.lock().unwrap().remove(&shard_id);
    }

    pub(super) fn pause_next_shard_head(&self, shard_id: Uuid) -> PauseHandle {
        let handle = PauseHandle::new();
        self.pause_heads
            .lock()
            .unwrap()
            .entry(shard_id)
            .or_default()
            .push_back(handle.clone());
        handle
    }

    pub(super) fn pause_next_shard_body_read(&self, shard_id: Uuid) -> PauseHandle {
        let handle = PauseHandle::new();
        self.pause_body_reads
            .lock()
            .unwrap()
            .entry(shard_id)
            .or_default()
            .push_back(handle.clone());
        handle
    }

    pub(super) fn pause_next_wal_read(&self, shard_id: Uuid) -> PauseHandle {
        let handle = PauseHandle::new();
        self.pause_wal_reads
            .lock()
            .unwrap()
            .entry(shard_id)
            .or_default()
            .push_back(handle.clone());
        handle
    }

    pub(super) fn pause_next_wal_put(&self, shard_id: Uuid) -> PauseHandle {
        let handle = PauseHandle::new();
        self.pause_wal_puts
            .lock()
            .unwrap()
            .entry(shard_id)
            .or_default()
            .push_back(handle.clone());
        handle
    }

    pub(super) fn fail_writes(&self, fail: bool) {
        self.fail_writes.store(fail, Ordering::SeqCst);
    }

    /// Hold the next listing of the shards: it waits on `barrier` once when it
    /// starts and once before it returns.
    pub(super) fn hold_shard_listing(&self, barrier: Arc<Barrier>) {
        *self.shard_listing_barrier.lock().unwrap() = Some(barrier);
    }

    fn record_manifest_head(&self, shard_id: Uuid) {
        self.manifest_reads.fetch_add(1, Ordering::SeqCst);
        self.manifest_heads.fetch_add(1, Ordering::SeqCst);
        *self
            .shard_manifest_heads
            .lock()
            .unwrap()
            .entry(shard_id)
            .or_insert(0) += 1;
    }

    fn record_manifest_body_read(&self, shard_id: Uuid) {
        self.manifest_reads.fetch_add(1, Ordering::SeqCst);
        self.manifest_body_reads.fetch_add(1, Ordering::SeqCst);
        *self
            .shard_manifest_body_reads
            .lock()
            .unwrap()
            .entry(shard_id)
            .or_insert(0) += 1;
    }

    fn record_wal_read(&self, shard_id: Uuid) {
        self.wal_reads.fetch_add(1, Ordering::SeqCst);
        *self
            .shard_wal_reads
            .lock()
            .unwrap()
            .entry(shard_id)
            .or_insert(0) += 1;
    }

    fn take_pause(
        map: &Mutex<HashMap<Uuid, VecDeque<PauseHandle>>>,
        shard_id: Uuid,
    ) -> Option<PauseHandle> {
        let mut locked = map.lock().unwrap();
        let queue = locked.get_mut(&shard_id)?;
        let handle = queue.pop_front();
        if queue.is_empty() {
            locked.remove(&shard_id);
        }
        handle
    }

    fn check_write(&self) -> storage::Result<()> {
        if self.fail_writes.load(Ordering::SeqCst) {
            return Err(storage::Error::Generic {
                store: "test",
                source: "injected write failure".into(),
            });
        }
        Ok(())
    }

    fn fail_delay(&self, shard_id: Uuid, is_head: bool) -> Option<Duration> {
        if let Some(delay) = self.fail_shards.lock().unwrap().get(&shard_id).copied() {
            return Some(delay);
        }
        if !is_head {
            return self
                .fail_shard_body_reads
                .lock()
                .unwrap()
                .get(&shard_id)
                .copied();
        }
        None
    }

    fn enter_shard(self: &Arc<Self>, shard_id: Uuid) -> InFlightGuard {
        let mut map = self.in_flight_shards.lock().unwrap();
        *map.entry(shard_id).or_insert(0) += 1;
        self.peak_in_flight_shards
            .fetch_max(map.len(), Ordering::SeqCst);
        InFlightGuard {
            tracker: self.clone(),
            shard_id,
        }
    }
}

struct InFlightGuard {
    tracker: Arc<ManifestIoTracker>,
    shard_id: Uuid,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        let mut map = self.tracker.in_flight_shards.lock().unwrap();
        if let Some(count) = map.get_mut(&self.shard_id) {
            *count -= 1;
            if *count == 0 {
                map.remove(&self.shard_id);
            }
        }
    }
}

fn shard_subdir_id(path: &ObjectPath, mem_wal_dir: &str, expected_subdir: &str) -> Option<Uuid> {
    let parts: Vec<&str> = path.as_ref().split('/').collect();
    let idx = parts.iter().position(|part| *part == mem_wal_dir)?;
    let shard_part = parts.get(idx + 1)?;
    let dir_part = parts.get(idx + 2)?;
    if *dir_part != expected_subdir {
        return None;
    }
    Uuid::parse_str(shard_part).ok()
}

fn manifest_shard_id(path: &ObjectPath, mem_wal_dir: &str) -> Option<Uuid> {
    shard_subdir_id(path, mem_wal_dir, "manifest")
}

fn wal_shard_id(path: &ObjectPath, mem_wal_dir: &str) -> Option<Uuid> {
    shard_subdir_id(path, mem_wal_dir, "wal")
}

fn manifest_io_error(shard_id: Uuid) -> storage::Error {
    storage::Error::Generic {
        store: "test",
        source: format!("injected manifest failure for shard {shard_id}").into(),
    }
}

#[derive(Debug)]
struct ManifestIoWrapper(Arc<ManifestIoTracker>);

impl BackendWrapper for ManifestIoWrapper {
    fn wrap(&self, _prefix: &str, inner: Arc<dyn StorageBackend>) -> Arc<dyn StorageBackend> {
        Arc::new(ManifestIoStore {
            inner,
            tracker: self.0.clone(),
        })
    }
}

#[derive(Debug)]
struct ManifestIoStore {
    inner: Arc<dyn StorageBackend>,
    tracker: Arc<ManifestIoTracker>,
}

impl fmt::Display for ManifestIoStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("mem_wal manifest tracking store")
    }
}

impl ManifestIoStore {
    async fn observe_read(
        &self,
        path: &ObjectPath,
        is_head: bool,
    ) -> storage::Result<Option<InFlightGuard>> {
        if let Some(shard_id) = wal_shard_id(path, &self.tracker.mem_wal_dir) {
            self.tracker.record_wal_read(shard_id);
            if let Some(handle) =
                ManifestIoTracker::take_pause(&self.tracker.pause_wal_reads, shard_id)
                && handle.pause().await
            {
                return Err(storage::Error::Generic {
                    store: "test",
                    source: format!("injected paused WAL read failure for shard {shard_id}").into(),
                });
            }
        }
        let guard = if let Some(shard_id) = manifest_shard_id(path, &self.tracker.mem_wal_dir) {
            if is_head {
                self.tracker.record_manifest_head(shard_id);
            } else {
                self.tracker.record_manifest_body_read(shard_id);
            }
            let guard = self.tracker.enter_shard(shard_id);
            let pause = if is_head {
                ManifestIoTracker::take_pause(&self.tracker.pause_heads, shard_id)
            } else {
                ManifestIoTracker::take_pause(&self.tracker.pause_body_reads, shard_id)
            };
            if let Some(handle) = pause
                && handle.pause().await
            {
                return Err(manifest_io_error(shard_id));
            }
            if let Some(fail_delay) = self.tracker.fail_delay(shard_id, is_head) {
                if !fail_delay.is_zero() {
                    tokio::time::sleep(fail_delay).await;
                }
                return Err(manifest_io_error(shard_id));
            }
            if !self.tracker.delay.is_zero() {
                tokio::time::sleep(self.tracker.delay).await;
            }
            Some(guard)
        } else {
            None
        };
        Ok(guard)
    }

    fn observe_listing(
        &self,
        prefix: Option<&ObjectPath>,
        inner: BoxStream<'static, storage::Result<ObjectMeta>>,
    ) -> BoxStream<'static, storage::Result<ObjectMeta>> {
        if let Some(shard_id) = prefix.and_then(|p| wal_shard_id(p, &self.tracker.mem_wal_dir)) {
            self.tracker.record_wal_read(shard_id);
            if let Some(handle) =
                ManifestIoTracker::take_pause(&self.tracker.pause_wal_reads, shard_id)
            {
                return stream::once(async move {
                    if handle.pause().await {
                        return stream::once(async move {
                            Err(storage::Error::Generic {
                                store: "test",
                                source: format!(
                                    "injected paused WAL listing failure for shard {shard_id}"
                                )
                                .into(),
                            })
                        })
                        .boxed();
                    }
                    inner
                })
                .flatten()
                .boxed();
            }
        }
        let Some(shard_id) = prefix.and_then(|p| manifest_shard_id(p, &self.tracker.mem_wal_dir))
        else {
            return inner;
        };
        self.tracker.record_manifest_body_read(shard_id);
        let tracker = self.tracker.clone();
        let pause = ManifestIoTracker::take_pause(&tracker.pause_body_reads, shard_id);
        if let Some(fail_delay) = tracker.fail_delay(shard_id, false) {
            return stream::once(async move {
                let _guard = tracker.enter_shard(shard_id);
                if let Some(handle) = pause {
                    let _ = handle.pause().await;
                }
                if !fail_delay.is_zero() {
                    tokio::time::sleep(fail_delay).await;
                }
                Err(manifest_io_error(shard_id))
            })
            .boxed();
        }
        let delay = tracker.delay;
        stream::once(async move {
            let guard = tracker.enter_shard(shard_id);
            if let Some(handle) = pause
                && handle.pause().await
            {
                return (
                    guard,
                    stream::once(async move { Err(manifest_io_error(shard_id)) }).boxed(),
                );
            }
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            (guard, inner)
        })
        .flat_map(|(guard, inner)| {
            inner.map(move |item| {
                let _keep_alive = &guard;
                item
            })
        })
        .boxed()
    }
}

#[async_trait::async_trait]
impl StorageBackend for ManifestIoStore {
    async fn put_opts(
        &self,
        path: &ObjectPath,
        payload: PutPayload,
        options: PutOptions,
    ) -> storage::Result<PutResult> {
        if let Some(shard_id) = wal_shard_id(path, &self.tracker.mem_wal_dir)
            && let Some(handle) =
                ManifestIoTracker::take_pause(&self.tracker.pause_wal_puts, shard_id)
            && handle.pause().await
        {
            return Err(storage::Error::Generic {
                store: "test",
                source: "injected paused WAL write failure".into(),
            });
        }
        self.tracker.check_write()?;
        self.inner.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &ObjectPath,
        options: PutMultipartOptions,
    ) -> storage::Result<Box<dyn MultipartUpload>> {
        self.tracker.check_write()?;
        self.inner.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &ObjectPath, options: GetOptions) -> storage::Result<GetResult> {
        let _guard = self.observe_read(path, options.head).await?;
        self.inner.get_opts(path, options).await
    }

    async fn get_ranges(
        &self,
        path: &ObjectPath,
        ranges: &[std::ops::Range<u64>],
    ) -> storage::Result<Vec<bytes::Bytes>> {
        let _guard = self.observe_read(path, false).await?;
        self.inner.get_ranges(path, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, storage::Result<ObjectPath>>,
    ) -> BoxStream<'static, storage::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, storage::Result<ObjectMeta>> {
        self.observe_listing(prefix, self.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&ObjectPath>,
        offset: &ObjectPath,
    ) -> BoxStream<'static, storage::Result<ObjectMeta>> {
        self.observe_listing(prefix, self.inner.list_with_offset(prefix, offset))
    }

    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        options: PaginatedListOptions,
    ) -> storage::Result<PaginatedListResult> {
        self.inner.list_paginated(prefix, options).await
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> storage::Result<ListResult> {
        if let Some(shard_id) = prefix.and_then(|p| wal_shard_id(p, &self.tracker.mem_wal_dir)) {
            self.tracker.record_wal_read(shard_id);
            if let Some(handle) =
                ManifestIoTracker::take_pause(&self.tracker.pause_wal_reads, shard_id)
                && handle.pause().await
            {
                return Err(storage::Error::Generic {
                    store: "test",
                    source: format!("injected paused WAL listing failure for shard {shard_id}")
                        .into(),
                });
            }
        }
        if let Some(shard_id) = prefix.and_then(|p| manifest_shard_id(p, &self.tracker.mem_wal_dir))
        {
            self.tracker.record_manifest_body_read(shard_id);
        }
        if prefix.and_then(|p| p.filename()) == Some(self.tracker.mem_wal_dir.as_str()) {
            let barrier = self.tracker.shard_listing_barrier.lock().unwrap().take();
            if let Some(barrier) = barrier {
                barrier.wait().await;
                barrier.wait().await;
            }
        }
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> storage::Result<()> {
        self.tracker.check_write()?;
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: RenameOptions,
    ) -> storage::Result<()> {
        self.tracker.check_write()?;
        self.inner.rename_opts(from, to, options).await
    }
}

pub(super) fn id_value_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("value", DataType::Int32, false),
    ]))
}

pub(super) fn id_value_batch(
    schema: Arc<ArrowSchema>,
    ids: Vec<i32>,
    values: Vec<i32>,
) -> RecordBatch {
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(Int32Array::from(values)),
        ],
    )
    .unwrap()
}

pub(super) async fn open_table_with_tracker(
    db: &Connection,
    tracker: Arc<ManifestIoTracker>,
    io_parallelism: Option<usize>,
) -> Table {
    let wrapper: Arc<dyn BackendWrapper> = Arc::new(ManifestIoWrapper(tracker));
    db.open_table("items")
        .lance_read_params(ReadParams {
            store_params: Some(StorageParams {
                backend_wrappers: vec![wrapper],
                io_parallelism,
                ..Default::default()
            }),
            ..Default::default()
        })
        .execute()
        .await
        .unwrap()
}

pub(super) async fn seed_bucketed_rte_table(
    shard_count: u128,
) -> (tempfile::TempDir, Connection, MemWalIndexDetails, Vec<Uuid>) {
    let dir = tempfile::tempdir().unwrap();
    let db = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let schema = id_value_schema();
    let table = db
        .create_table("items", id_value_batch(schema, vec![0], vec![0]))
        .execute()
        .await
        .unwrap();
    table.set_unenforced_primary_key(["id"]).await.unwrap();
    table
        .enable_rte(RTEWriteSpec::bucket("id", 4))
        .await
        .unwrap();

    let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
    let details = dataset.mem_wal_index_details().await.unwrap().unwrap();
    let lance_arrow_schema = Arc::new(ArrowSchema::from(dataset.schema()));

    let shard_ids: Vec<Uuid> = (1..=shard_count).map(Uuid::from_u128).collect();
    for (idx, &shard_id) in shard_ids.iter().enumerate() {
        // Keep the required WAL timer and close each writer to drain buffered writes.
        let writer = dataset
            .mem_wal_writer_builder(shard_id)
            .with_options(WriterOptions {
                durable_write: Some(false),
                ..Default::default()
            })
            .open()
            .await
            .unwrap();
        writer
            .put(vec![id_value_batch(
                lance_arrow_schema.clone(),
                vec![idx as i32 + 1],
                vec![(idx as i32 + 1) * 10],
            )])
            .await
            .unwrap();
        writer.close().await.unwrap();
    }

    (dir, db, details, shard_ids)
}
