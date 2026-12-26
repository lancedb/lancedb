// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::fmt;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arrow_array::types::Int8Type;
use arrow_array::{
    Array, DictionaryArray, Int64Array, RecordBatch, RecordBatchIterator, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use futures::stream::BoxStream;
use lance::dataset::ReadParams;
use lance::index::DatasetIndexExt;
use lance::io::{BackendWrapper, StorageParams};
use lance_arrow::RecordBatchExt;
use lance_io::storage::Path as ObjectPath;
use lance_io::storage::{
    self, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PaginatedListOptions, PaginatedListResult, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, RenameOptions, StorageBackend,
};
use lancedb::Table;
use lancedb::index::Index;
use lancedb::query::{ExecutableQuery, Query, QueryBase, Select};
use lancedb::table::{MetadataUpdate, RTEWriteSpec};
use tokio::sync::Notify;

#[derive(Debug, Default)]
struct FaultController {
    fail_gen_puts: AtomicBool,
    flush_failed: Notify,
    manifest_commits: AtomicUsize,
}

impl FaultController {
    fn set_fail_gen_puts(&self, fail: bool) {
        self.fail_gen_puts.store(fail, Ordering::SeqCst);
    }

    fn should_fail(&self, path: &ObjectPath) -> bool {
        self.fail_gen_puts.load(Ordering::SeqCst)
            && path.as_ref().contains("_mem_wal/")
            && path.as_ref().contains("_gen_")
    }

    async fn wait_flush_failed(&self) {
        self.flush_failed.notified().await;
    }

    fn manifest_commits(&self) -> usize {
        self.manifest_commits.load(Ordering::SeqCst)
    }
}

fn injected_flush_error() -> storage::Error {
    storage::Error::Generic {
        store: "test",
        source: "injected sstable flush failure".into(),
    }
}

#[derive(Debug)]
struct FaultWrapper(Arc<FaultController>);

impl BackendWrapper for FaultWrapper {
    fn wrap(&self, _prefix: &str, inner: Arc<dyn StorageBackend>) -> Arc<dyn StorageBackend> {
        Arc::new(FaultStore {
            inner,
            controller: self.0.clone(),
        })
    }
}

#[derive(Debug)]
struct FaultStore {
    inner: Arc<dyn StorageBackend>,
    controller: Arc<FaultController>,
}

impl fmt::Display for FaultStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("mem_wal generation flush fault injection store")
    }
}

#[async_trait::async_trait]
impl StorageBackend for FaultStore {
    async fn put_opts(
        &self,
        path: &ObjectPath,
        payload: PutPayload,
        options: PutOptions,
    ) -> storage::Result<PutResult> {
        if self.controller.should_fail(path) {
            self.controller.flush_failed.notify_one();
            return Err(injected_flush_error());
        }
        self.inner.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &ObjectPath,
        options: PutMultipartOptions,
    ) -> storage::Result<Box<dyn MultipartUpload>> {
        if self.controller.should_fail(path) {
            self.controller.flush_failed.notify_one();
            return Err(injected_flush_error());
        }
        self.inner.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &ObjectPath, options: GetOptions) -> storage::Result<GetResult> {
        self.inner.get_opts(path, options).await
    }

    async fn get_ranges(
        &self,
        path: &ObjectPath,
        ranges: &[std::ops::Range<u64>],
    ) -> storage::Result<Vec<bytes::Bytes>> {
        self.inner.get_ranges(path, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, storage::Result<ObjectPath>>,
    ) -> BoxStream<'static, storage::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, storage::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&ObjectPath>,
        offset: &ObjectPath,
    ) -> BoxStream<'static, storage::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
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
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> storage::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: RenameOptions,
    ) -> storage::Result<()> {
        self.inner.rename_opts(from, to, options).await?;
        if to.as_ref().contains("_mem_wal/")
            && to.as_ref().contains("/manifest/")
            && to.as_ref().ends_with(".binpb")
        {
            self.controller
                .manifest_commits
                .fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }
}

async fn open_fault_table(
    db: &lancedb::Connection,
    name: &str,
    controller: Arc<FaultController>,
) -> lancedb::Result<Table> {
    let wrapper: Arc<dyn BackendWrapper> = Arc::new(FaultWrapper(controller));
    db.open_table(name)
        .lance_read_params(ReadParams {
            store_params: Some(StorageParams {
                backend_wrappers: vec![wrapper],
                ..Default::default()
            }),
            ..Default::default()
        })
        .execute()
        .await
}

fn text_batch(rows: &[(i64, &str, i64)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("text", DataType::Utf8, true),
        Field::new("val", DataType::Int64, true),
    ]));
    let ids: Vec<i64> = rows.iter().map(|(id, _, _)| *id).collect();
    let texts: Vec<&str> = rows.iter().map(|(_, text, _)| *text).collect();
    let vals: Vec<i64> = rows.iter().map(|(_, _, val)| *val).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(texts)),
            Arc::new(Int64Array::from(vals)),
        ],
    )
    .unwrap()
}

fn with_dictionary_column(batch: RecordBatch) -> RecordBatch {
    let values: DictionaryArray<Int8Type> = vec!["a"; batch.num_rows()].into_iter().collect();
    batch
        .try_with_column(
            Field::new("cat", values.data_type().clone(), true),
            Arc::new(values),
        )
        .unwrap()
}

async fn upsert(table: &Table, rows: &[(i64, &str, i64)]) -> lancedb::Result<()> {
    let batch = text_batch(rows);
    let schema = batch.schema();
    let mut merge = table.merge_insert(&["id"]);
    merge
        .use_rte(true)
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    merge
        .execute(Box::new(RecordBatchIterator::new([Ok(batch)], schema)))
        .await?;
    Ok(())
}

async fn collect_ids(query: Query) -> lancedb::Result<Vec<i64>> {
    let batches: Vec<RecordBatch> = query
        .select(Select::columns(&["id"]))
        .execute()
        .await?
        .try_collect()
        .await?;
    let mut ids = Vec::new();
    for batch in batches {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        ids.extend_from_slice(column.values());
    }
    ids.sort_unstable();
    Ok(ids)
}

fn count_files_recursive(dir: &Path) -> usize {
    if !dir.exists() {
        return 0;
    }
    let mut count = 0;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(current) = stack.pop() {
        for entry in fs::read_dir(&current).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                count += 1;
            }
        }
    }
    count
}

async fn flushed_generation_indices(table_dir: &Path) -> Vec<(u64, Vec<String>, usize)> {
    let mut generations = Vec::new();
    for table_entry in fs::read_dir(table_dir).unwrap() {
        let mem_wal_dir = table_entry.unwrap().path();
        let Some(name) = mem_wal_dir.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !mem_wal_dir.is_dir() || !name.ends_with("_mem_wal") {
            continue;
        }
        for shard_entry in fs::read_dir(&mem_wal_dir).unwrap() {
            let shard_dir = shard_entry.unwrap().path();
            if !shard_dir.is_dir() {
                continue;
            }
            for gen_entry in fs::read_dir(&shard_dir).unwrap() {
                let gen_dir = gen_entry.unwrap().path();
                let Some(gen_name) = gen_dir.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                if !gen_dir.is_dir() {
                    continue;
                }
                let Some((_, num_str)) = gen_name.rsplit_once("_gen_") else {
                    continue;
                };
                let Ok(gen_num) = num_str.parse::<u64>() else {
                    continue;
                };
                let dataset = lance::Dataset::open(gen_dir.to_str().unwrap())
                    .await
                    .unwrap();
                let mut index_names: Vec<String> = dataset
                    .load_indices()
                    .await
                    .unwrap()
                    .iter()
                    .map(|idx| idx.name.clone())
                    .collect();
                index_names.sort();
                let index_files = count_files_recursive(&gen_dir.join("_indices"));
                generations.push((gen_num, index_names, index_files));
            }
        }
    }
    generations.sort_by_key(|(gen_num, _, _)| *gen_num);
    generations
}

#[tokio::test]
async fn drop_index_stops_open_rte_writer_from_building_dropped_fts_index() -> lancedb::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = lancedb::connect(dir.path().to_str().unwrap())
        .execute()
        .await?;
    let table = db
        .create_table("rte_drop_fts", text_batch(&[(1, "seed row", 10)]))
        .execute()
        .await?;
    table.set_unenforced_primary_key(["id"]).await?;
    table
        .create_index(&["text"], Index::FTS(Default::default()))
        .execute()
        .await?;
    let fts_name = table.list_indices().await?[0].name.clone();
    table.enable_rte(RTEWriteSpec::unsharded()).await?;

    upsert(&table, &[(2, "alpha beta", 20)]).await?;
    table.drop_index(&fts_name).await?;
    upsert(&table, &[(3, "gamma delta", 30)]).await?;
    table.close_rte_writers().await?;

    assert!(table.list_indices().await?.is_empty());
    assert_eq!(
        collect_ids(table.query().use_rte(true)).await?,
        vec![1, 2, 3]
    );

    let generations = flushed_generation_indices(&dir.path().join("rte_drop_fts.lance")).await;
    assert_eq!(
        generations.len(),
        2,
        "expected gen_1 and gen_2: {generations:?}"
    );
    assert_eq!(generations[0].0, 1);
    assert_eq!(generations[0].1, vec![fts_name]);
    assert!(generations[0].2 > 0);
    assert_eq!(generations[1].0, 2);
    assert!(
        generations[1].1.is_empty(),
        "gen_2 should have no indexes: {generations:?}"
    );
    assert_eq!(
        generations[1].2, 0,
        "gen_2 should write no index files: {generations:?}"
    );
    Ok(())
}

/// The first write reads its table state, then waits for its input. An index
/// dropped meanwhile must not come back with the writer that write opens.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_index_during_first_rte_write_is_not_built_later() -> lancedb::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = lancedb::connect(dir.path().to_str().unwrap())
        .execute()
        .await?;
    let table = db
        .create_table(
            "rte_drop_race",
            with_dictionary_column(text_batch(&[(1, "seed row", 10)])),
        )
        .execute()
        .await?;
    table.set_unenforced_primary_key(["id"]).await?;
    table
        .create_index(&["text"], Index::FTS(Default::default()))
        .execute()
        .await?;
    let fts_name = table.list_indices().await?[0].name.clone();
    table.enable_rte(RTEWriteSpec::unsharded()).await?;

    let (reading, input_is_read) = tokio::sync::oneshot::channel();
    let (resume, resumed) = std::sync::mpsc::channel::<()>();
    let batch = with_dictionary_column(text_batch(&[(2, "alpha beta", 20)]));
    let schema = batch.schema();
    let mut reading = Some(reading);
    let input = std::iter::once(batch).map(move |batch| {
        let _ = reading.take().unwrap().send(());
        resumed.recv().unwrap();
        Ok(batch)
    });
    let first_write = tokio::spawn({
        let table = table.clone();
        async move {
            let mut merge = table.merge_insert(&["id"]);
            merge
                .use_rte(true)
                .when_matched_update_all(None)
                .when_not_matched_insert_all();
            merge
                .execute(Box::new(RecordBatchIterator::new(input, schema)))
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(60), async {
        input_is_read.await.unwrap();
        // A commit by another handle makes `drop_index` read the manifest again,
        // which has no dictionary values.
        let other = db.open_table("rte_drop_race").execute().await?;
        other
            .update_config(MetadataUpdate::new().set("key", "value"))
            .await?;
        table.drop_index(&fts_name).await?;
        resume.send(()).unwrap();
        first_write.await.unwrap()
    })
    .await
    .expect("drop_index and the first write should both finish")?;
    table.close_rte_writers().await?;

    assert_eq!(collect_ids(table.query().use_rte(true)).await?, vec![1, 2]);
    let generations = flushed_generation_indices(&dir.path().join("rte_drop_race.lance")).await;
    assert_eq!(generations, vec![(1, vec![], 0)]);
    Ok(())
}

#[tokio::test]
async fn drop_index_keeps_surviving_maintained_index_in_same_generation_slot() -> lancedb::Result<()>
{
    let dir = tempfile::tempdir().unwrap();
    let db = lancedb::connect(dir.path().to_str().unwrap())
        .execute()
        .await?;
    let table = db
        .create_table("rte_drop_keep", text_batch(&[(1, "seed row", 10)]))
        .execute()
        .await?;
    table.set_unenforced_primary_key(["id"]).await?;
    table
        .create_index(&["text"], Index::FTS(Default::default()))
        .execute()
        .await?;
    let fts_name = table.list_indices().await?[0].name.clone();
    table.enable_rte(RTEWriteSpec::unsharded()).await?;

    // Row 2 opens the writer and occupies gen_1 with only the FTS index.
    upsert(&table, &[(2, "alpha beta", 20)]).await?;
    // Creating a BTree index flushes gen_1 and starts an empty gen_2 carrying both.
    table
        .create_index(&["val"], Index::BTree(Default::default()))
        .execute()
        .await?;
    let btree_name = table
        .list_indices()
        .await?
        .into_iter()
        .find(|idx| idx.name != fts_name)
        .unwrap()
        .name;

    // Dropping FTS while gen_2 is empty should replace gen_2's config in place.
    table.drop_index(&fts_name).await?;
    upsert(&table, &[(3, "gamma delta", 30)]).await?;
    table.close_rte_writers().await?;

    let remaining: Vec<String> = table
        .list_indices()
        .await?
        .into_iter()
        .map(|idx| idx.name)
        .collect();
    assert_eq!(remaining, vec![btree_name.clone()]);
    assert_eq!(
        collect_ids(table.query().use_rte(true).only_if("val = 30")).await?,
        vec![3]
    );

    let generations = flushed_generation_indices(&dir.path().join("rte_drop_keep.lance")).await;
    assert_eq!(
        generations.len(),
        2,
        "expected gen_1 and gen_2: {generations:?}"
    );
    assert_eq!(generations[0].0, 1);
    assert_eq!(generations[0].1, vec![fts_name]);
    assert!(generations[0].2 > 0);
    assert_eq!(generations[1].0, 2);
    assert_eq!(generations[1].1, vec![btree_name]);
    assert!(generations[1].2 > 0);
    Ok(())
}

#[tokio::test]
async fn drop_index_refreshes_open_rte_writer_with_explicit_maintained_indexes()
-> lancedb::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = lancedb::connect(dir.path().to_str().unwrap())
        .execute()
        .await?;
    let table = db
        .create_table("rte_drop_explicit", text_batch(&[(1, "seed row", 10)]))
        .execute()
        .await?;
    table.set_unenforced_primary_key(["id"]).await?;
    table
        .create_index(&["text"], Index::FTS(Default::default()))
        .execute()
        .await?;
    let fts_name = table.list_indices().await?[0].name.clone();
    table
        .enable_rte(RTEWriteSpec::unsharded().with_maintained_indexes(vec![fts_name.clone()]))
        .await?;

    upsert(&table, &[(2, "alpha beta", 20)]).await?;
    table.drop_index(&fts_name).await?;
    upsert(&table, &[(3, "gamma delta", 30)]).await?;
    table.close_rte_writers().await?;

    assert!(table.list_indices().await?.is_empty());
    assert_eq!(
        collect_ids(table.query().use_rte(true)).await?,
        vec![1, 2, 3]
    );

    let generations = flushed_generation_indices(&dir.path().join("rte_drop_explicit.lance")).await;
    assert_eq!(
        generations.len(),
        2,
        "expected gen_1 and gen_2: {generations:?}"
    );
    assert_eq!(generations[0].0, 1);
    assert_eq!(generations[0].1, vec![fts_name]);
    assert!(generations[0].2 > 0);
    assert_eq!(generations[1].0, 2);
    assert!(
        generations[1].1.is_empty(),
        "gen_2 should have no indexes: {generations:?}"
    );
    assert_eq!(
        generations[1].2, 0,
        "gen_2 should write no index files: {generations:?}"
    );
    Ok(())
}

#[tokio::test]
async fn drop_index_does_not_freeze_when_index_is_unmaintained_or_non_rte() -> lancedb::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = lancedb::connect(dir.path().to_str().unwrap())
        .execute()
        .await?;

    // Non-RTE table.
    let plain = db
        .create_table("plain_drop", text_batch(&[(1, "seed row", 10)]))
        .execute()
        .await?;
    plain
        .create_index(&["text"], Index::FTS(Default::default()))
        .execute()
        .await?;
    let plain_fts = plain.list_indices().await?[0].name.clone();
    plain.drop_index(&plain_fts).await?;
    assert!(plain.list_indices().await?.is_empty());

    // RTE table maintaining no indexes.
    let table = db
        .create_table("rte_drop_unmaintained", text_batch(&[(1, "seed row", 10)]))
        .execute()
        .await?;
    table.set_unenforced_primary_key(["id"]).await?;
    table
        .create_index(&["text"], Index::FTS(Default::default()))
        .execute()
        .await?;
    let fts_name = table.list_indices().await?[0].name.clone();
    table
        .enable_rte(RTEWriteSpec::unsharded().with_maintained_indexes(Vec::new()))
        .await?;

    upsert(&table, &[(2, "alpha beta", 20)]).await?;
    table.drop_index(&fts_name).await?;
    upsert(&table, &[(3, "gamma delta", 30)]).await?;
    table.close_rte_writers().await?;

    assert!(table.list_indices().await?.is_empty());
    assert_eq!(
        collect_ids(table.query().use_rte(true)).await?,
        vec![1, 2, 3]
    );

    let generations =
        flushed_generation_indices(&dir.path().join("rte_drop_unmaintained.lance")).await;
    assert_eq!(
        generations.len(),
        1,
        "dropping an unmaintained index must not freeze gen_1: {generations:?}"
    );
    assert_eq!(generations[0].0, 1);
    assert!(generations[0].1.is_empty());
    assert_eq!(generations[0].2, 0);
    Ok(())
}

#[tokio::test]
async fn drop_index_returns_without_waiting_when_flush_retries() -> lancedb::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = lancedb::connect(dir.path().to_str().unwrap())
        .execute()
        .await?;
    let seeded = db
        .create_table("rte_drop_retry", text_batch(&[(1, "seed row", 10)]))
        .execute()
        .await?;
    seeded.set_unenforced_primary_key(["id"]).await?;
    seeded
        .create_index(&["text"], Index::FTS(Default::default()))
        .execute()
        .await?;
    let fts_name = seeded.list_indices().await?[0].name.clone();
    seeded.enable_rte(RTEWriteSpec::unsharded()).await?;

    let controller = Arc::new(FaultController::default());
    let table = open_fault_table(&db, "rte_drop_retry", controller.clone()).await?;
    upsert(&table, &[(2, "alpha beta", 20)]).await?;

    controller.set_fail_gen_puts(true);
    tokio::time::timeout(Duration::from_secs(5), table.drop_index(&fts_name))
        .await
        .expect("drop_index must not block while flush retries")?;
    tokio::time::timeout(Duration::from_secs(3), controller.wait_flush_failed())
        .await
        .expect("drop_index should trigger a background flush of gen_1");

    // Allow gen_1 to finish flushing before closing so gen_2 is written cleanly.
    let commits_before = controller.manifest_commits();
    controller.set_fail_gen_puts(false);
    let deadline = Instant::now() + Duration::from_secs(5);
    while controller.manifest_commits() <= commits_before {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for gen_1 flush to commit after clearing fault"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    upsert(&table, &[(3, "gamma delta", 30)]).await?;
    table.close_rte_writers().await?;

    assert!(table.list_indices().await?.is_empty());
    assert_eq!(
        collect_ids(table.query().use_rte(true)).await?,
        vec![1, 2, 3]
    );

    let generations = flushed_generation_indices(&dir.path().join("rte_drop_retry.lance")).await;
    assert_eq!(
        generations.len(),
        2,
        "expected gen_1 and gen_2: {generations:?}"
    );
    assert_eq!(generations[0].0, 1);
    assert_eq!(generations[0].1, vec![fts_name]);
    assert!(generations[0].2 > 0);
    assert_eq!(generations[1].0, 2);
    assert!(
        generations[1].1.is_empty(),
        "gen_2 should have no indexes: {generations:?}"
    );
    assert_eq!(
        generations[1].2, 0,
        "gen_2 should write no index files: {generations:?}"
    );
    Ok(())
}

#[tokio::test]
async fn create_index_releases_writer_lock_so_close_rte_writers_cancels_flush()
-> lancedb::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = lancedb::connect(dir.path().to_str().unwrap())
        .execute()
        .await?;
    let seeded = db
        .create_table("rte_create_close", text_batch(&[(1, "seed row", 10)]))
        .execute()
        .await?;
    seeded.set_unenforced_primary_key(["id"]).await?;
    seeded
        .create_index(&["text"], Index::FTS(Default::default()))
        .execute()
        .await?;
    seeded.enable_rte(RTEWriteSpec::unsharded()).await?;

    let controller = Arc::new(FaultController::default());
    let table = open_fault_table(&db, "rte_create_close", controller.clone()).await?;
    upsert(&table, &[(2, "alpha beta", 20)]).await?;

    controller.set_fail_gen_puts(true);
    let create_table = table.clone();
    let create_task = tokio::spawn(async move {
        create_table
            .create_index(&["val"], Index::BTree(Default::default()))
            .execute()
            .await
    });

    tokio::time::timeout(Duration::from_secs(10), controller.wait_flush_failed())
        .await
        .expect("create_index should trigger a background flush of gen_1");

    let close_res = tokio::time::timeout(Duration::from_secs(5), table.close_rte_writers())
        .await
        .expect("close_rte_writers must not deadlock behind create_index flush wait");
    assert!(
        close_res.is_err(),
        "expected close_rte_writers to surface the cancelled flush error"
    );

    tokio::time::timeout(Duration::from_secs(5), create_task)
        .await
        .expect("create_index must finish after close_rte_writers cancels flush")
        .unwrap()?;
    Ok(())
}
