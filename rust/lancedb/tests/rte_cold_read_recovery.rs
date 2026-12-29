// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! End-to-end tests for Embedded LanceDB RTE cold-start read-only WAL recovery
//! (lancedb/lancedb#7051 / OSS-4156).

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::sync::Arc;

use arrow_array::{
    FixedSizeListArray, Float32Array, Int32Array, RecordBatch, RecordBatchIterator, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use lance::dataset::mem_wal::DatasetMemWalExt;
use lance_arrow::FixedSizeListArrayExt;
use lance_index::scalar::FullTextSearchQuery;
use lancedb::connect;
use lancedb::index::Index;
use lancedb::index::scalar::FtsIndexBuilder;
use lancedb::index::vector::IvfFlatIndexBuilder;
use lancedb::query::{ExecutableQuery, QueryBase};
use lancedb::table::RTEWriteSpec;

const CHILD_MODE_ENV: &str = "LANCEDB_TEST_RTE_SIGKILL_CHILD_MODE";
const CHILD_DB_ENV: &str = "LANCEDB_TEST_RTE_SIGKILL_DB_DIR";

fn id_text_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("text", DataType::Utf8, true),
    ]))
}

fn id_text_batch(rows: &[(i32, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        id_text_schema(),
        vec![
            Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
        ],
    )
    .unwrap()
}

fn id_vec_text_schema(dim: i32) -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new(
            "vector",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), dim),
            true,
        ),
        Field::new("text", DataType::Utf8, true),
    ]))
}

fn id_vec_text_batch(dim: i32, rows: &[(i32, Vec<f32>, &str)]) -> RecordBatch {
    let flat: Vec<f32> = rows.iter().flat_map(|r| r.1.iter().copied()).collect();
    let vec_arr = FixedSizeListArray::try_new_from_values(Float32Array::from(flat), dim).unwrap();
    RecordBatch::try_new(
        id_vec_text_schema(dim),
        vec![
            Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(vec_arr),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
        ],
    )
    .unwrap()
}

async fn collect_id_text(batches: Vec<RecordBatch>) -> BTreeMap<i32, String> {
    let mut map = BTreeMap::new();
    for batch in batches {
        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let texts = batch
            .column_by_name("text")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            let prev = map.insert(ids.value(i), texts.value(i).to_string());
            assert!(prev.is_none(), "duplicate id {}", ids.value(i));
        }
    }
    map
}

/// Child helper invoked via `Command::new(current_exe())` for true multi-process
/// `SIGKILL` crash testing.
#[tokio::test]
async fn rte_sigkill_child_helper() {
    let Ok(mode) = std::env::var(CHILD_MODE_ENV) else {
        return;
    };
    let db_dir = std::env::var(CHILD_DB_ENV).expect("db dir env");
    let db = connect(&db_dir).execute().await.unwrap();

    match mode.as_str() {
        "insert_before_kill" => {
            // RTE table with durable unflushed merge_insert.
            let table = db.open_table("rte_crash").execute().await.unwrap();
            let mut merge = table.merge_insert(&[]);
            merge
                .when_matched_update_all(None)
                .when_not_matched_insert_all();
            merge
                .execute(Box::new(RecordBatchIterator::new(
                    vec![Ok(id_text_batch(&[(2, "unflushed_durable")]))],
                    id_text_schema(),
                )))
                .await
                .unwrap();

            // Flushed RTE control table.
            let flushed = db.open_table("rte_flushed").execute().await.unwrap();
            let mut merge_f = flushed.merge_insert(&[]);
            merge_f
                .when_matched_update_all(None)
                .when_not_matched_insert_all();
            merge_f
                .execute(Box::new(RecordBatchIterator::new(
                    vec![Ok(id_text_batch(&[(2, "flushed_ok")]))],
                    id_text_schema(),
                )))
                .await
                .unwrap();
            flushed.close_rte_writers().await.unwrap();

            // Signal parent that durable writes succeeded, then park until SIGKILL.
            println!("CHILD_READY");
            std::thread::sleep(std::time::Duration::from_secs(60));
        }
        "delete_before_kill" => {
            let table = db.open_table("rte_delete_crash").execute().await.unwrap();
            table.delete("id = 1").await.unwrap();
            // Update row 2 so it no longer matches `text = 'keep'` (tests filtered query!).
            let mut merge = table.merge_insert(&[]);
            merge
                .when_matched_update_all(None)
                .when_not_matched_insert_all();
            merge
                .execute(Box::new(RecordBatchIterator::new(
                    vec![Ok(id_text_batch(&[(2, "dropped_by_filter")]))],
                    id_text_schema(),
                )))
                .await
                .unwrap();
            println!("CHILD_READY");
            std::thread::sleep(std::time::Duration::from_secs(60));
        }
        other => panic!("unknown child mode: {other}"),
    }
}

fn spawn_and_sigkill_child(mode: &str, db_dir: &str) {
    let exe = std::env::current_exe().unwrap();
    let mut child = Command::new(exe)
        .args(["--exact", "rte_sigkill_child_helper", "--nocapture"])
        .env(CHILD_MODE_ENV, mode)
        .env(CHILD_DB_ENV, db_dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn child process");

    let stdout = child.stdout.take().unwrap();
    let reader = BufReader::new(stdout);
    let mut ready = false;
    for line in reader.lines() {
        let line = line.unwrap();
        if line.trim() == "CHILD_READY" {
            ready = true;
            break;
        }
    }
    assert!(ready, "child process exited before printing CHILD_READY");

    // Hard-kill child process before its RTE ShardWriter can close/flush!
    child.kill().expect("SIGKILL child process");
    let _ = child.wait();
}

#[tokio::test]
async fn sigkill_first_cold_read_sees_acknowledged_unflushed_rows_and_controls() {
    let dir = tempfile::tempdir().unwrap();
    let db_dir = dir.path().to_str().unwrap();
    let db = connect(db_dir).execute().await.unwrap();

    // 1. Create RTE crash table, flushed RTE control table, and ordinary control table.
    let rte_crash = db
        .create_table("rte_crash", id_text_batch(&[(1, "base")]))
        .execute()
        .await
        .unwrap();
    rte_crash.set_unenforced_primary_key(["id"]).await.unwrap();
    rte_crash
        .enable_rte(RTEWriteSpec::unsharded())
        .await
        .unwrap();

    let rte_flushed = db
        .create_table("rte_flushed", id_text_batch(&[(1, "base")]))
        .execute()
        .await
        .unwrap();
    rte_flushed
        .set_unenforced_primary_key(["id"])
        .await
        .unwrap();
    rte_flushed
        .enable_rte(RTEWriteSpec::unsharded())
        .await
        .unwrap();

    let ordinary = db
        .create_table("ordinary", id_text_batch(&[(1, "ordinary_row")]))
        .execute()
        .await
        .unwrap();
    assert_eq!(ordinary.count_rows(None).await.unwrap(), 1);
    drop(rte_crash);
    drop(rte_flushed);
    drop(ordinary);
    drop(db);

    // 2. Child process performs durable merge_insert and gets SIGKILL'd before flush.
    spawn_and_sigkill_child("insert_before_kill", db_dir);

    // 3. Fresh handle FIRST query() and count_rows() MUST immediately see row 2!
    let fresh_db = connect(db_dir).execute().await.unwrap();
    let fresh_crash = fresh_db.open_table("rte_crash").execute().await.unwrap();
    assert_eq!(
        fresh_crash.count_rows(None).await.unwrap(),
        2,
        "first cold count_rows must include acknowledged unflushed WAL row"
    );
    let batches: Vec<RecordBatch> = fresh_crash
        .query()
        .execute()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let rows = collect_id_text(batches).await;
    assert_eq!(
        rows,
        BTreeMap::from([
            (1, "base".to_string()),
            (2, "unflushed_durable".to_string()),
        ])
    );

    // Control tables behave identically.
    let fresh_flushed = fresh_db.open_table("rte_flushed").execute().await.unwrap();
    assert_eq!(fresh_flushed.count_rows(None).await.unwrap(), 2);
    let fresh_ord = fresh_db.open_table("ordinary").execute().await.unwrap();
    assert_eq!(fresh_ord.count_rows(None).await.unwrap(), 1);
}

#[tokio::test]
async fn sigkill_cold_read_respects_durable_deletes_and_filtered_updates() {
    let dir = tempfile::tempdir().unwrap();
    let db_dir = dir.path().to_str().unwrap();
    let db = connect(db_dir).execute().await.unwrap();

    let table = db
        .create_table(
            "rte_delete_crash",
            id_text_batch(&[(1, "keep"), (2, "keep"), (3, "keep")]),
        )
        .execute()
        .await
        .unwrap();
    table.set_unenforced_primary_key(["id"]).await.unwrap();
    table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
    drop(table);
    drop(db);

    // Child deletes id=1 and updates id=2 -> "dropped_by_filter", then gets SIGKILL'd.
    spawn_and_sigkill_child("delete_before_kill", db_dir);

    let fresh_db = connect(db_dir).execute().await.unwrap();
    let fresh = fresh_db
        .open_table("rte_delete_crash")
        .execute()
        .await
        .unwrap();

    // Unfiltered count & scan: id=1 omitted, id=2 updated, id=3 intact.
    assert_eq!(fresh.count_rows(None).await.unwrap(), 2);
    let all_batches: Vec<RecordBatch> = fresh
        .query()
        .execute()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        collect_id_text(all_batches).await,
        BTreeMap::from([
            (2, "dropped_by_filter".to_string()),
            (3, "keep".to_string()),
        ])
    );

    // Filtered query `text = 'keep'`: old base version of id=2 MUST NOT leak!
    let filtered_batches: Vec<RecordBatch> = fresh
        .query()
        .only_if("text = 'keep'")
        .execute()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        collect_id_text(filtered_batches).await,
        BTreeMap::from([(3, "keep".to_string())])
    );

    // Cold delete() regression reports exact num_deleted_rows.
    let del_res = fresh.delete("id = 3").await.unwrap();
    assert_eq!(del_res.num_deleted_rows, 1);
    assert_eq!(fresh.count_rows(None).await.unwrap(), 1);
    fresh.close_rte_writers().await.unwrap();
}

#[tokio::test]
async fn cold_read_tombstone_suppresses_fts_and_vector_hits_and_lagging_index_catchup() {
    let dir = tempfile::tempdir().unwrap();
    let db_dir = dir.path().to_str().unwrap();
    let db = connect(db_dir).execute().await.unwrap();
    let dim = 4;

    // Seed base rows with distinct vectors and unique single-token FTS terms.
    let mut base_rows = vec![
        (1, vec![1.0, 0.0, 0.0, 0.0], "zephyralpha"),
        (2, vec![0.0, 1.0, 0.0, 0.0], "cobaltbeta"),
    ];
    for i in 3..=20 {
        base_rows.push((i, vec![0.0, 0.0, 1.0, i as f32 * 0.01], "background filler"));
    }
    let table = db
        .create_table("indexed_rte", id_vec_text_batch(dim, &base_rows))
        .execute()
        .await
        .unwrap();
    table.set_unenforced_primary_key(["id"]).await.unwrap();
    table
        .create_index(&["text"], Index::FTS(FtsIndexBuilder::default()))
        .execute()
        .await
        .unwrap();
    table
        .create_index(
            &["vector"],
            Index::IvfFlat(IvfFlatIndexBuilder::default().num_partitions(2)),
        )
        .execute()
        .await
        .unwrap();
    table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

    // Flush generation 1 into SSTable containing row 30 (simulating a flushed
    // generation that base indexes have NOT caught up to yet).
    {
        let writer_handle = db.open_table("indexed_rte").execute().await.unwrap();
        let mut merge = writer_handle.merge_insert(&[]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        merge
            .execute(Box::new(RecordBatchIterator::new(
                vec![Ok(id_vec_text_batch(
                    dim,
                    &[(30, vec![0.0, 0.0, 0.0, 1.0], "auroragamma")],
                ))],
                id_vec_text_schema(dim),
            )))
            .await
            .unwrap();
        writer_handle.close_rte_writers().await.unwrap();
    }

    // Writer handle writes unflushed durable rows + tombstone suppressing id=1
    // (stays open -> unfenced peer writer!).
    let live_writer = db.open_table("indexed_rte").execute().await.unwrap();
    live_writer.delete("id = 1").await.unwrap();
    let mut merge = live_writer.merge_insert(&[]);
    merge
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    merge
        .execute(Box::new(RecordBatchIterator::new(
            vec![Ok(id_vec_text_batch(
                dim,
                &[(40, vec![1.0, 0.0, 0.0, 0.0], "novadelta")],
            ))],
            id_vec_text_schema(dim),
        )))
        .await
        .unwrap();

    // Fresh cold reader handle (no cached writer!).
    let cold_reader = db.open_table("indexed_rte").execute().await.unwrap();

    // 1. FTS search for deleted row 1's token MUST return 0 hits (tombstone suppresses base hit!).
    let fts_deleted: Vec<RecordBatch> = cold_reader
        .query()
        .full_text_search(
            FullTextSearchQuery::new("zephyralpha".to_string())
                .with_column("text".to_string())
                .unwrap(),
        )
        .execute()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let fts_deleted_rows: usize = fts_deleted.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(
        fts_deleted_rows, 0,
        "unflushed tombstone must suppress base FTS hit"
    );

    // 2. FTS search finds BOTH unflushed WAL row (40) AND lagging-index flushed SSTable row (30).
    for (token, expected_id) in [("novadelta", 40), ("auroragamma", 30)] {
        let batches: Vec<RecordBatch> = cold_reader
            .query()
            .full_text_search(
                FullTextSearchQuery::new(token.to_string())
                    .with_column("text".to_string())
                    .unwrap(),
            )
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let ids: Vec<i32> = batches
            .iter()
            .flat_map(|b| {
                let col = b
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                (0..col.len()).map(|i| col.value(i)).collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(
            ids,
            vec![expected_id],
            "FTS token {token} must return id {expected_id}"
        );
    }

    // 3. Vector ANN search near [1, 0, 0, 0] MUST return unflushed row 40 and MUST NOT
    //    return tombstoned base row 1!
    let ann_batches: Vec<RecordBatch> = cold_reader
        .vector_search(&[1.0_f32, 0.0, 0.0, 0.0])
        .unwrap()
        .limit(5)
        .execute()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let ann_ids: Vec<i32> = ann_batches
        .iter()
        .flat_map(|b| {
            let col = b
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            (0..col.len()).map(|i| col.value(i)).collect::<Vec<_>>()
        })
        .collect();
    assert!(
        !ann_ids.contains(&1),
        "tombstoned row 1 must not appear in ANN search"
    );
    assert!(
        ann_ids.contains(&40),
        "unflushed WAL row 40 must appear in ANN search"
    );

    // 4. Vector ANN search near [0, 0, 0, 1] MUST still find SSTable row 30!
    let sst_ann: Vec<RecordBatch> = cold_reader
        .vector_search(&[0.0_f32, 0.0, 0.0, 1.0])
        .unwrap()
        .limit(3)
        .execute()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let sst_ann_ids: Vec<i32> = sst_ann
        .iter()
        .flat_map(|b| {
            let col = b
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            (0..col.len()).map(|i| col.value(i)).collect::<Vec<_>>()
        })
        .collect();
    assert!(
        sst_ann_ids.contains(&30),
        "flushed SSTable row 30 must appear in ANN search"
    );

    // 5. Live peer writer MUST remain unfenced, accept another write, and close cleanly!
    let mut merge2 = live_writer.merge_insert(&[]);
    merge2
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    merge2
        .execute(Box::new(RecordBatchIterator::new(
            vec![Ok(id_vec_text_batch(
                dim,
                &[(41, vec![0.0, 0.5, 0.5, 0.0], "after_cold_read")],
            ))],
            id_vec_text_schema(dim),
        )))
        .await
        .unwrap();
    live_writer.close_rte_writers().await.unwrap();
    assert_eq!(cold_reader.count_rows(None).await.unwrap(), 22);
}

#[tokio::test]
async fn cold_read_preserves_wal_only_mode() {
    let dir = tempfile::tempdir().unwrap();
    let db_dir = dir.path().to_str().unwrap();
    let db = connect(db_dir).execute().await.unwrap();

    let table = db
        .create_table("wal_only_tbl", id_text_batch(&[(1, "base")]))
        .execute()
        .await
        .unwrap();
    table.set_unenforced_primary_key(["id"]).await.unwrap();

    // Initialize WAL-only MemWAL (`enable_memtable = false`).
    let mut ds = lance::Dataset::open(&format!("{db_dir}/wal_only_tbl.lance"))
        .await
        .unwrap();
    ds.initialize_mem_wal()
        .unsharded()
        .writer_defaults(lance::dataset::mem_wal::WriterOptions {
            enable_memtable: Some(false),
            ..Default::default()
        })
        .execute()
        .await
        .unwrap();

    let fresh = db.open_table("wal_only_tbl").execute().await.unwrap();
    assert_eq!(fresh.count_rows(None).await.unwrap(), 1);
}

#[tokio::test]
async fn cold_read_legacy_unversioned_writer_config_defaults_recovers_cleanly() {
    use lance::dataset::CommitBuilder;
    use lance::dataset::transaction::{Operation, Transaction};
    use lance::index::DatasetIndexExt;
    use lance_index::mem_wal::MEM_WAL_INDEX_NAME;
    use lance_table::system_index::mem_wal::new_mem_wal_index_meta;

    let dir = tempfile::tempdir().unwrap();
    let db_dir = dir.path().to_str().unwrap();
    let db = connect(db_dir).execute().await.unwrap();

    let table = db
        .create_table("legacy_cfg_tbl", id_text_batch(&[(1, "base")]))
        .execute()
        .await
        .unwrap();
    table.set_unenforced_primary_key(["id"]).await.unwrap();

    // Initialize MemWAL and rewrite its persisted MemWalIndexDetails with
    // genuinely unversioned `writer_config_defaults` (NO `lance:writer_defaults_version`
    // key) so this fixture truly tests legacy pre-versioning metadata!
    let mut ds = lance::Dataset::open(&format!("{db_dir}/legacy_cfg_tbl.lance"))
        .await
        .unwrap();
    ds.initialize_mem_wal().unsharded().execute().await.unwrap();

    let old_meta = ds
        .load_indices_by_name(MEM_WAL_INDEX_NAME)
        .await
        .unwrap()
        .into_iter()
        .next()
        .expect("MemWAL index metadata must exist");
    let mut legacy_details = ds.mem_wal_index_details().await.unwrap().unwrap();
    legacy_details.writer_config_defaults.clear();
    legacy_details
        .writer_config_defaults
        .insert("durable_write".to_string(), "true".to_string());
    legacy_details
        .writer_config_defaults
        .insert("max_memtable_batches".to_string(), "64".to_string());
    legacy_details
        .writer_config_defaults
        .insert("max_memtable_rows".to_string(), "100".to_string());
    assert!(
        !legacy_details
            .writer_config_defaults
            .contains_key("lance:writer_defaults_version")
    );

    let read_version = ds.manifest.version;
    let updated_meta = new_mem_wal_index_meta(read_version, legacy_details).unwrap();
    let tx = Transaction::new(
        read_version,
        Operation::CreateIndex {
            new_indices: vec![updated_meta],
            removed_indices: vec![old_meta],
        },
        None,
    );
    let ds = CommitBuilder::new(Arc::new(ds)).execute(tx).await.unwrap();
    let persisted_defaults = ds
        .mem_wal_index_details()
        .await
        .unwrap()
        .unwrap()
        .writer_config_defaults;
    assert!(
        !persisted_defaults.contains_key("lance:writer_defaults_version"),
        "persisted fixture must remain genuinely unversioned"
    );
    assert_eq!(
        persisted_defaults
            .get("max_memtable_batches")
            .map(String::as_str),
        Some("64")
    );

    let writer_handle = db.open_table("legacy_cfg_tbl").execute().await.unwrap();
    for (id, text) in [(2, "unflushed_legacy_1"), (3, "unflushed_legacy_2")] {
        let mut merge = writer_handle.merge_insert(&[]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        merge
            .execute(Box::new(RecordBatchIterator::new(
                vec![Ok(id_text_batch(&[(id, text)]))],
                id_text_schema(),
            )))
            .await
            .unwrap();
    }

    let cold_reader = db.open_table("legacy_cfg_tbl").execute().await.unwrap();
    assert_eq!(cold_reader.count_rows(None).await.unwrap(), 3);
    let batches: Vec<RecordBatch> = cold_reader
        .query()
        .execute()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        collect_id_text(batches).await,
        BTreeMap::from([
            (1, "base".to_string()),
            (2, "unflushed_legacy_1".to_string()),
            (3, "unflushed_legacy_2".to_string()),
        ])
    );

    // Also prove the unversioned `max_unflushed_memtable_bytes` key is actually
    // enforced by LanceDB's cold-read recovery (rather than ignored when
    // `lance:writer_defaults_version` is absent).
    let ds = lance::Dataset::open(&format!("{db_dir}/legacy_cfg_tbl.lance"))
        .await
        .unwrap();
    let prev_meta = ds
        .load_indices_by_name(MEM_WAL_INDEX_NAME)
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    let mut tight_details = ds.mem_wal_index_details().await.unwrap().unwrap();
    tight_details
        .writer_config_defaults
        .insert("max_unflushed_memtable_bytes".to_string(), "1".to_string());
    assert!(
        !tight_details
            .writer_config_defaults
            .contains_key("lance:writer_defaults_version")
    );
    let v = ds.manifest.version;
    let tight_meta = new_mem_wal_index_meta(v, tight_details).unwrap();
    let tx_tight = Transaction::new(
        v,
        Operation::CreateIndex {
            new_indices: vec![tight_meta],
            removed_indices: vec![prev_meta],
        },
        None,
    );
    let _ = CommitBuilder::new(Arc::new(ds))
        .execute(tx_tight)
        .await
        .unwrap();

    let tight_reader = db.open_table("legacy_cfg_tbl").execute().await.unwrap();
    let err = match tight_reader.query().execute().await {
        Err(err) => err,
        Ok(stream) => stream
            .try_collect::<Vec<RecordBatch>>()
            .await
            .expect_err("unversioned max_unflushed_memtable_bytes=1 must be enforced on cold read"),
    };
    assert!(
        err.to_string().contains("max_resident_bytes"),
        "expected memory ceiling error from unversioned defaults, got {err}"
    );
    writer_handle.close_rte_writers().await.unwrap();
}

async fn upsert_id_text(table: &lancedb::Table, rows: &[(i32, &str)]) {
    let mut merge = table.merge_insert(&[]);
    merge
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    merge
        .execute(Box::new(RecordBatchIterator::new(
            vec![Ok(id_text_batch(rows))],
            id_text_schema(),
        )))
        .await
        .unwrap();
}

/// Gatekeeper reproducer from lancedb#7691: on a multi-shard bucketed RTE table,
/// after a peer handle takes over `first`'s cached shard and appends an unflushed
/// row, queries on `first` must observe all acknowledged rows (4 == 4) while
/// `first` remains write-fenced and `second` stays live.
#[tokio::test]
async fn cached_writer_multi_shard_after_peer_takeover() {
    use lance::dataset::mem_wal::evaluate_sharding_spec;

    let dir = tempfile::tempdir().unwrap();
    let db = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let first = db
        .create_table("items", id_text_batch(&[(0, "base")]))
        .execute()
        .await
        .unwrap();
    first.set_unenforced_primary_key(["id"]).await.unwrap();
    first
        .enable_rte(RTEWriteSpec::bucket("id", 4))
        .await
        .unwrap();

    let ds = lance::Dataset::open(&format!("{}/items.lance", dir.path().display()))
        .await
        .unwrap();
    let details = ds.mem_wal_index_details().await.unwrap().unwrap();
    let bucket = |id: i32| {
        let routed = evaluate_sharding_spec(
            &id_text_batch(&[(id, "probe")]),
            &details.sharding_specs[0],
            ds.schema(),
        )
        .unwrap();
        routed
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0)
    };
    let other_key = (2..100).find(|id| bucket(*id) != bucket(1)).unwrap();
    let successor_key = (2..100).find(|id| bucket(*id) == bucket(1)).unwrap();
    let fenced_write_key = (successor_key + 1..200)
        .find(|id| bucket(*id) == bucket(1))
        .unwrap();

    upsert_id_text(&first, &[(1, "first_row")]).await;

    let other = db.open_table("items").execute().await.unwrap();
    upsert_id_text(&other, &[(other_key, "other_shard")]).await;
    other.close_rte_writers().await.unwrap();

    let second = db.open_table("items").execute().await.unwrap();
    upsert_id_text(&second, &[(successor_key, "successor_row")]).await;

    assert_eq!(second.count_rows(None).await.unwrap(), 4);
    let fresh = db.open_table("items").execute().await.unwrap();
    assert_eq!(fresh.count_rows(None).await.unwrap(), 4);

    // Original handle with a fenced cached ShardWriter must see all 4 rows
    // on both its first and subsequent queries.
    assert_eq!(first.count_rows(None).await.unwrap(), 4);
    let batches: Vec<RecordBatch> = first
        .query()
        .execute()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        collect_id_text(batches).await,
        BTreeMap::from([
            (0, "base".to_string()),
            (1, "first_row".to_string()),
            (other_key, "other_shard".to_string()),
            (successor_key, "successor_row".to_string()),
        ])
    );

    // `first` must remain write-fenced rather than silently stealing the epoch back.
    let mut fenced_merge = first.merge_insert(&[]);
    fenced_merge
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    fenced_merge
        .execute(Box::new(RecordBatchIterator::new(
            vec![Ok(id_text_batch(&[(fenced_write_key, "must_fail")]))],
            id_text_schema(),
        )))
        .await
        .expect_err("fenced original handle must reject writes");

    // `second` must still own the shard and accept another write cleanly.
    upsert_id_text(&second, &[(fenced_write_key, "second_still_live")]).await;
    assert_eq!(first.count_rows(None).await.unwrap(), 5);
    second.close_rte_writers().await.unwrap();
}

/// Single-shard fast path analog of `cached_writer_multi_shard_after_peer_takeover`.
#[tokio::test]
async fn cached_writer_single_shard_after_peer_takeover() {
    let dir = tempfile::tempdir().unwrap();
    let db = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let first = db
        .create_table("items", id_text_batch(&[(1, "base"), (2, "base2")]))
        .execute()
        .await
        .unwrap();
    first.set_unenforced_primary_key(["id"]).await.unwrap();
    first.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

    upsert_id_text(&first, &[(3, "from_first")]).await;

    let second = db.open_table("items").execute().await.unwrap();
    upsert_id_text(&second, &[(4, "from_second")]).await;

    assert_eq!(second.count_rows(None).await.unwrap(), 4);
    assert_eq!(first.count_rows(None).await.unwrap(), 4);
    let batches: Vec<RecordBatch> = first
        .query()
        .execute()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        collect_id_text(batches).await,
        BTreeMap::from([
            (1, "base".to_string()),
            (2, "base2".to_string()),
            (3, "from_first".to_string()),
            (4, "from_second".to_string()),
        ])
    );

    // `first` remains write-fenced and `second` remains live.
    let mut fenced_merge = first.merge_insert(&[]);
    fenced_merge
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    fenced_merge
        .execute(Box::new(RecordBatchIterator::new(
            vec![Ok(id_text_batch(&[(5, "must_fail")]))],
            id_text_schema(),
        )))
        .await
        .expect_err("fenced original handle must reject writes");

    upsert_id_text(&second, &[(5, "second_still_live")]).await;
    assert_eq!(first.count_rows(None).await.unwrap(), 5);
    second.close_rte_writers().await.unwrap();
}
