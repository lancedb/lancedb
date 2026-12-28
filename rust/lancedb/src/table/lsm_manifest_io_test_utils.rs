// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;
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
use tokio::sync::Barrier;
use uuid::Uuid;

use crate::table::RTEWriteSpec;
use crate::{Connection, Table, connect};

#[derive(Debug)]
pub(super) struct ManifestIoTracker {
    mem_wal_dir: String,
    delay: Duration,
    manifest_reads: AtomicUsize,
    in_flight_shards: Mutex<HashMap<Uuid, usize>>,
    peak_in_flight_shards: AtomicUsize,
    fail_shards: Mutex<HashMap<Uuid, Duration>>,
    fail_writes: AtomicBool,
    shard_listing_barrier: Mutex<Option<Arc<Barrier>>>,
}

impl ManifestIoTracker {
    pub(super) fn new(mem_wal_dir: String, delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            mem_wal_dir,
            delay,
            manifest_reads: AtomicUsize::new(0),
            in_flight_shards: Mutex::new(HashMap::new()),
            peak_in_flight_shards: AtomicUsize::new(0),
            fail_shards: Mutex::new(HashMap::new()),
            fail_writes: AtomicBool::new(false),
            shard_listing_barrier: Mutex::new(None),
        })
    }

    pub(super) fn reset(&self) {
        self.manifest_reads.store(0, Ordering::SeqCst);
        self.peak_in_flight_shards.store(0, Ordering::SeqCst);
        self.in_flight_shards.lock().unwrap().clear();
    }

    pub(super) fn manifest_reads(&self) -> usize {
        self.manifest_reads.load(Ordering::SeqCst)
    }

    pub(super) fn peak_in_flight_shards(&self) -> usize {
        self.peak_in_flight_shards.load(Ordering::SeqCst)
    }

    pub(super) fn fail_shard_after(&self, shard_id: Uuid, delay: Duration) {
        self.fail_shards.lock().unwrap().insert(shard_id, delay);
    }

    pub(super) fn fail_writes(&self, fail: bool) {
        self.fail_writes.store(fail, Ordering::SeqCst);
    }

    /// Hold the next listing of the shards: it waits on `barrier` once when it
    /// starts and once before it returns.
    pub(super) fn hold_shard_listing(&self, barrier: Arc<Barrier>) {
        *self.shard_listing_barrier.lock().unwrap() = Some(barrier);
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

    fn fail_delay(&self, shard_id: Uuid) -> Option<Duration> {
        self.fail_shards.lock().unwrap().get(&shard_id).copied()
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

fn manifest_shard_id(path: &ObjectPath, mem_wal_dir: &str) -> Option<Uuid> {
    let parts: Vec<&str> = path.as_ref().split('/').collect();
    let idx = parts.iter().position(|part| *part == mem_wal_dir)?;
    let shard_part = parts.get(idx + 1)?;
    let dir_part = parts.get(idx + 2)?;
    if *dir_part != "manifest" {
        return None;
    }
    Uuid::parse_str(shard_part).ok()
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
    async fn observe_read(&self, path: &ObjectPath) -> storage::Result<Option<InFlightGuard>> {
        let guard = if let Some(shard_id) = manifest_shard_id(path, &self.tracker.mem_wal_dir) {
            self.tracker.manifest_reads.fetch_add(1, Ordering::SeqCst);
            let guard = self.tracker.enter_shard(shard_id);
            if let Some(fail_delay) = self.tracker.fail_delay(shard_id) {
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
        let Some(shard_id) = prefix.and_then(|p| manifest_shard_id(p, &self.tracker.mem_wal_dir))
        else {
            return inner;
        };
        self.tracker.manifest_reads.fetch_add(1, Ordering::SeqCst);
        let tracker = self.tracker.clone();
        if let Some(fail_delay) = tracker.fail_delay(shard_id) {
            return stream::once(async move {
                let _guard = tracker.enter_shard(shard_id);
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
        let _guard = self.observe_read(path).await?;
        self.inner.get_opts(path, options).await
    }

    async fn get_ranges(
        &self,
        path: &ObjectPath,
        ranges: &[std::ops::Range<u64>],
    ) -> storage::Result<Vec<bytes::Bytes>> {
        let _guard = self.observe_read(path).await?;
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
        if prefix
            .and_then(|p| manifest_shard_id(p, &self.tracker.mem_wal_dir))
            .is_some()
        {
            self.tracker.manifest_reads.fetch_add(1, Ordering::SeqCst);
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
