// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::time::Duration;

use arrow_array::{RecordBatch, RecordBatchIterator};
use futures::TryStreamExt;
use lance::dataset::mem_wal::DatasetMemWalExt;
use lance_index::mem_wal::{
    CompactedSsTable, IndexCatchupProgress, MemWalIndexDetails, mem_wal_dir_name,
};
use uuid::Uuid;

use super::{ShardSnapshot, build_read_context, exclusion_watermarks};
use crate::connect;
use crate::query::ExecutableQuery;
use crate::table::RTEWriteSpec;
use crate::table::lsm_manifest_io_test_utils::{
    ManifestIoTracker, id_value_batch, id_value_schema, open_table_with_tracker,
    seed_bucketed_rte_table,
};

type ShardSummary = (Uuid, u32, u64, Vec<(u64, String)>);

fn snapshot_summary(snapshots: &[ShardSnapshot]) -> Vec<ShardSummary> {
    snapshots
        .iter()
        .map(|s| {
            (
                s.shard_id,
                s.spec_id,
                s.current_generation,
                s.sstables
                    .iter()
                    .map(|t| (t.generation, t.path.clone()))
                    .collect(),
            )
        })
        .collect()
}

#[test]
fn exclusion_watermark_preserves_first_duplicate_catchup_entry() {
    let shard = Uuid::from_u128(7);
    let details = MemWalIndexDetails {
        compacted_sstables: vec![CompactedSsTable::new(shard, 10)],
        index_catchup: vec![
            IndexCatchupProgress::new("dup_idx".to_string(), vec![CompactedSsTable::new(shard, 2)]),
            IndexCatchupProgress::new("dup_idx".to_string(), vec![CompactedSsTable::new(shard, 9)]),
            IndexCatchupProgress::new(
                "other_idx".to_string(),
                vec![CompactedSsTable::new(shard, 4)],
            ),
        ],
        maintained_indexes: vec!["dup_idx".to_string(), "other_idx".to_string()],
        ..Default::default()
    };

    assert_eq!(
        exclusion_watermarks(&details, &["dup_idx".to_string()]).get(&shard),
        Some(&2)
    );
    assert_eq!(
        exclusion_watermarks(&details, &["dup_idx".to_string(), "other_idx".to_string()])
            .get(&shard),
        Some(&2)
    );
    assert_eq!(
        exclusion_watermarks(&details, &["other_idx".to_string()]).get(&shard),
        Some(&4)
    );
    assert_eq!(
        exclusion_watermarks(&details, &["missing_idx".to_string()]).get(&shard),
        Some(&0)
    );
}

#[tokio::test]
async fn single_writer_rte_query_skips_active_shard_manifest_disk_read() {
    let dir = tempfile::tempdir().unwrap();
    let db = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let schema = id_value_schema();
    let table = db
        .create_table("items", id_value_batch(schema.clone(), vec![1], vec![10]))
        .execute()
        .await
        .unwrap();
    table.set_unenforced_primary_key(["id"]).await.unwrap();
    table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

    let dir_id = table
        .as_native()
        .unwrap()
        .dataset
        .get()
        .await
        .unwrap()
        .mem_wal_index_details()
        .await
        .unwrap()
        .unwrap()
        .dir_id;
    let tracker = ManifestIoTracker::new(mem_wal_dir_name(&dir_id), Duration::ZERO);
    let table = open_table_with_tracker(&db, tracker.clone(), None).await;

    let mut merge = table.merge_insert(&[]);
    merge
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    merge
        .execute(Box::new(RecordBatchIterator::new(
            vec![Ok(id_value_batch(schema.clone(), vec![2], vec![20]))],
            schema,
        )))
        .await
        .unwrap();

    let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
    let details = dataset.mem_wal_index_details().await.unwrap().unwrap();
    assert_eq!(
        dataset.list_mem_wal_latest_shard_ids().await.unwrap().len(),
        1
    );

    tracker.reset();
    let (live_snapshots, live_mem) =
        build_read_context(table.as_native().unwrap(), &dataset, &details, &[])
            .await
            .unwrap();
    assert_eq!(tracker.manifest_heads(), 1);
    assert_eq!(tracker.manifest_body_reads(), 0);
    assert_eq!(tracker.wal_reads(), 0);
    assert_eq!(live_snapshots.len(), 1);
    assert_eq!(live_mem.len(), 1);

    // Public query path also avoids reading the active shard manifest body or WAL from storage,
    // issuing only a single HEAD freshness probe on manifest(v + 1).
    tracker.reset();
    let batches: Vec<RecordBatch> = table
        .query()
        .execute()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total_rows, 2);
    assert_eq!(tracker.manifest_heads(), 1);
    assert_eq!(tracker.manifest_body_reads(), 0);
    assert_eq!(tracker.wal_reads(), 0);

    // Closing the cached writer forces the next read context to load from storage.
    table.close_rte_writers().await.unwrap();
    tracker.reset();
    let (disk_snapshots, disk_mem) =
        build_read_context(table.as_native().unwrap(), &dataset, &details, &[])
            .await
            .unwrap();
    assert!(tracker.manifest_body_reads() >= 1);
    assert!(disk_mem.is_empty());
    assert_eq!(disk_snapshots.len(), 1);
    assert_eq!(disk_snapshots[0].shard_id, live_snapshots[0].shard_id);
    assert_eq!(disk_snapshots[0].spec_id, live_snapshots[0].spec_id);
}

#[tokio::test]
async fn multi_shard_build_read_context_parity_and_bounded_concurrency() {
    let (_dir, db, details, _shard_ids) = seed_bucketed_rte_table(6).await;

    let seq_tracker = ManifestIoTracker::new(mem_wal_dir_name(&details.dir_id), Duration::ZERO);
    let seq_table = open_table_with_tracker(&db, seq_tracker, Some(1)).await;
    let seq_native = seq_table.as_native().unwrap();
    let seq_ds = seq_native.dataset.get().await.unwrap();
    let (seq_snapshots, seq_mem) = build_read_context(seq_native, &seq_ds, &details, &[])
        .await
        .unwrap();
    assert!(seq_mem.is_empty());
    assert_eq!(seq_snapshots.len(), 6);

    let par_tracker =
        ManifestIoTracker::new(mem_wal_dir_name(&details.dir_id), Duration::from_millis(25));
    let par_table = open_table_with_tracker(&db, par_tracker.clone(), Some(2)).await;
    let par_native = par_table.as_native().unwrap();
    let par_ds = par_native.dataset.get().await.unwrap();
    assert_eq!(par_ds.storage(None).await.unwrap().io_parallelism(), 2);

    par_tracker.reset();
    let (par_snapshots, par_mem) = build_read_context(par_native, &par_ds, &details, &[])
        .await
        .unwrap();
    assert!(par_mem.is_empty());
    assert_eq!(
        snapshot_summary(&par_snapshots),
        snapshot_summary(&seq_snapshots)
    );
    assert!(
        par_tracker.peak_in_flight_shards() <= 2,
        "peak in-flight shards {} exceeded io_parallelism 2",
        par_tracker.peak_in_flight_shards()
    );
    assert!(
        par_tracker.peak_in_flight_shards() >= 2,
        "expected concurrent manifest reads across shards, got peak {}",
        par_tracker.peak_in_flight_shards()
    );
}

#[tokio::test]
async fn multi_shard_query_samples_writer_after_other_manifest_reads() {
    let (_dir, db, details, _) = seed_bucketed_rte_table(2).await;
    let tracker =
        ManifestIoTracker::new(mem_wal_dir_name(&details.dir_id), Duration::from_millis(10));
    let table = open_table_with_tracker(&db, tracker.clone(), Some(2)).await;
    let mut merge = table.merge_insert(&[]);
    merge
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    let schema = id_value_schema();
    merge
        .execute(Box::new(RecordBatchIterator::new(
            vec![Ok(id_value_batch(schema.clone(), vec![3], vec![30]))],
            schema,
        )))
        .await
        .unwrap();

    let native = table.as_native().unwrap();
    let ds = native.dataset.get().await.unwrap();
    let ids = ds.list_mem_wal_latest_shard_ids().await.unwrap();
    assert_eq!(ids.len(), 3);
    tracker.reset();
    let mut read = Box::pin(build_read_context(native, &ds, &details, &[]));
    // Pause the query at the first manifest request, then flush the live writer.
    std::future::poll_fn(|cx| {
        assert!(read.as_mut().poll(cx).is_pending());
        if tracker.manifest_reads() > 0 {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;
    table.close_rte_writers().await.unwrap();
    let (snapshots, mem) = read.await.unwrap();
    assert!(mem.is_empty(), "query retained a closed writer");
    assert_eq!(
        snapshots.iter().map(|s| s.shard_id).collect::<Vec<_>>(),
        ids
    );
    assert!(snapshots.iter().all(|s| !s.sstables.is_empty()));
}

#[tokio::test]
async fn multi_shard_query_handles_cached_shard_switch_from_a_to_b() {
    let (_dir, db, details, _) = seed_bucketed_rte_table(2).await;
    let tracker =
        ManifestIoTracker::new(mem_wal_dir_name(&details.dir_id), Duration::from_millis(20));
    let table = open_table_with_tracker(&db, tracker.clone(), Some(2)).await;
    let schema = id_value_schema();

    // Open cached writer for Shard A (via id=3) and write a durable row + delete
    // any base row routed to Shard A (e.g., find a base row id in {0, 1} routed to A
    // or insert id=4 then delete id=4 in Shard A, plus insert id=3 -> 30).
    let mut merge = table.merge_insert(&[]);
    merge
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    merge
        .execute(Box::new(RecordBatchIterator::new(
            vec![Ok(id_value_batch(schema.clone(), vec![3], vec![30]))],
            schema.clone(),
        )))
        .await
        .unwrap();

    let native = table.as_native().unwrap();
    let ds = native.dataset.get().await.unwrap();
    let shard_a = native
        .dataset
        .shard_writer()
        .cached_shard_id(&details.dir_id)
        .await
        .expect("shard A writer must be cached");

    // Pick a key that routes to a DIFFERENT shard B, and also a second key
    // routed to shard A that we insert into base or delete via shard A's writer
    // so we verify tombstones in A are preserved across the A->B switch.
    let route_to_shard = |candidate: i32| {
        let probe_batch = id_value_batch(schema.clone(), vec![candidate], vec![candidate]);
        let routed = lance::dataset::mem_wal::evaluate_sharding_spec(
            &probe_batch,
            &details.sharding_specs[0],
            ds.schema(),
        )
        .unwrap();
        let derived = arrow_array::cast::as_primitive_array::<arrow_array::types::Int32Type>(
            routed.column(0).as_ref(),
        )
        .value(0);
        crate::table::merge::lsm::bucket_shard_id(u32::try_from(derived).unwrap())
    };
    let mut deleted_base_key_a = None;
    for candidate in 4..100i32 {
        if route_to_shard(candidate) == shard_a {
            deleted_base_key_a = Some(candidate);
            break;
        }
    }
    if let Some(del_key) = deleted_base_key_a {
        // Seed `del_key` in shard A then tombstone it so we verify the tombstone
        // survives the cached shard switch from A to B.
        let mut seed_del = table.merge_insert(&[]);
        seed_del
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        seed_del
            .execute(Box::new(RecordBatchIterator::new(
                vec![Ok(id_value_batch(schema.clone(), vec![del_key], vec![777]))],
                schema.clone(),
            )))
            .await
            .unwrap();
        table.delete(&format!("id = {del_key}")).await.unwrap();
    }

    let shard_ids = ds.list_mem_wal_latest_shard_ids().await.unwrap();
    assert_eq!(shard_ids.len(), 3);
    let (key_b, shard_b) = (100..200i32)
        .map(|candidate| (candidate, route_to_shard(candidate)))
        .find(|(_, target)| *target != shard_a)
        .expect("must find key routing to shard B != shard A");

    // Start `build_read_context` which skips cached `shard_a` and starts reading
    // the other shards from storage.
    tracker.reset();
    let mut read = Box::pin(build_read_context(native, &ds, &details, &[]));
    std::future::poll_fn(|cx| {
        assert!(read.as_mut().poll(cx).is_pending());
        if tracker.manifest_reads() > 0 {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;

    // While storage recovery is in flight: close shard A (flushing it) and open
    // shard B as the new cached writer!
    table.close_rte_writers().await.unwrap();
    let mut merge_b = table.merge_insert(&[]);
    merge_b
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    merge_b
        .execute(Box::new(RecordBatchIterator::new(
            vec![Ok(id_value_batch(schema.clone(), vec![key_b], vec![999]))],
            schema,
        )))
        .await
        .unwrap();
    assert_eq!(
        native
            .dataset
            .shard_writer()
            .cached_shard_id(&details.dir_id)
            .await,
        Some(shard_b)
    );

    // Query MUST recover skipped shard A via ID-specific fallback AND overlay shard B!
    let (snapshots, mem) = read.await.unwrap();
    assert!(
        snapshots.iter().any(|s| s.shard_id == shard_a),
        "skipped shard A must be recovered after cached writer switched to shard B"
    );
    assert!(
        snapshots.iter().any(|s| s.shard_id == shard_b),
        "new cached shard B must be present"
    );
    assert!(mem.contains_key(&shard_b));

    // Scan the assembled `(snapshots, mem)` via `LsmScanner` to verify rows from
    // shard A (id=3 -> 30) and shard B (key_b -> 999) are both present and the
    // deleted row in shard A is omitted.
    let mut scanner = lance::dataset::mem_wal::LsmScanner::new(
        std::sync::Arc::new(ds.as_ref().clone()),
        snapshots,
        vec!["id".into()],
    )
    .with_mem_wal_dir_id(&details.dir_id);
    for (sid, mems) in mem {
        scanner = scanner.with_in_memory_memtables(sid, mems);
    }
    let batches: Vec<RecordBatch> = scanner
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut rows = std::collections::BTreeMap::new();
    for batch in batches {
        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap();
        let vals = batch
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            rows.insert(ids.value(i), vals.value(i));
        }
    }
    assert_eq!(rows.get(&3), Some(&30), "shard A row 3 must be present");
    assert_eq!(rows.get(&key_b), Some(&999), "shard B row must be present");
    if let Some(del_key) = deleted_base_key_a {
        assert!(
            !rows.contains_key(&del_key),
            "tombstoned row {del_key} in shard A must remain suppressed"
        );
    }
}

#[tokio::test]
async fn build_read_context_respects_lagging_index_exclusion_watermark() {
    use lance_index::mem_wal::{CompactedSsTable, IndexCatchupProgress};

    let (_dir, db, details, _) = seed_bucketed_rte_table(1).await;
    let table = db.open_table("items").execute().await.unwrap();
    let native = table.as_native().unwrap();
    let ds = native.dataset.get().await.unwrap();
    let shard_id = ds.list_mem_wal_latest_shard_ids().await.unwrap()[0];

    let mut lagging_details = details.clone();
    lagging_details.compacted_sstables = vec![CompactedSsTable::new(shard_id, 1)];
    lagging_details.index_catchup = vec![IndexCatchupProgress::new(
        "fts_idx".to_string(),
        vec![CompactedSsTable::new(shard_id, 0)],
    )];
    lagging_details.maintained_indexes = vec!["fts_idx".to_string()];

    // Plain scan excludes compacted generation 1.
    let (plain_snaps, _) = build_read_context(native, &ds, &lagging_details, &[])
        .await
        .unwrap();
    assert!(
        plain_snaps[0].sstables.is_empty(),
        "plain scan should exclude compacted gen 1"
    );

    // Lagging FTS index (caught up to 0 < compacted 1) MUST retain gen 1 SSTable!
    let (fts_snaps, _) =
        build_read_context(native, &ds, &lagging_details, &["fts_idx".to_string()])
            .await
            .unwrap();
    assert!(
        fts_snaps[0].sstables.iter().any(|s| s.generation == 1),
        "lagging index must retain un-indexed gen 1 SSTable in ShardSnapshot"
    );
}

#[tokio::test]
async fn skipped_shard_fallback_subtracts_slot_inclusive_budget() {
    use lance::dataset::mem_wal::ReadOnlyRecoveryOptions;

    let dir = tempfile::tempdir().unwrap();
    let db = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let schema = id_value_schema();
    let table = db
        .create_table("items", id_value_batch(schema.clone(), vec![0], vec![0]))
        .execute()
        .await
        .unwrap();
    table.set_unenforced_primary_key(["id"]).await.unwrap();
    table
        .enable_rte(RTEWriteSpec::bucket("id", 4))
        .await
        .unwrap();

    // Find two keys routing to two distinct shards (shard A and shard B).
    let ds = table.as_native().unwrap().dataset.get().await.unwrap();
    let details = ds.mem_wal_index_details().await.unwrap().unwrap();
    let route_key = |id: i32| {
        let batch = id_value_batch(schema.clone(), vec![id], vec![id]);
        let routed = lance::dataset::mem_wal::evaluate_sharding_spec(
            &batch,
            &details.sharding_specs[0],
            ds.schema(),
        )
        .unwrap();
        let derived = arrow_array::cast::as_primitive_array::<arrow_array::types::Int32Type>(
            routed.column(0).as_ref(),
        )
        .value(0);
        crate::table::merge::lsm::bucket_shard_id(u32::try_from(derived).unwrap())
    };
    let key_a = 1;
    let shard_a = route_key(key_a);
    let (key_b, shard_b) = (2..50)
        .map(|k| (k, route_key(k)))
        .find(|(_, s)| *s != shard_a)
        .unwrap();

    // Write an unflushed durable row to shard B using a separate table handle
    // (keeping its writer open so its WAL entry stays unflushed on disk!).
    let table_b = db.open_table("items").execute().await.unwrap();
    let mut merge_b = table_b.merge_insert(&[]);
    merge_b
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    merge_b
        .execute(Box::new(RecordBatchIterator::new(
            vec![Ok(id_value_batch(schema.clone(), vec![key_b], vec![200]))],
            schema.clone(),
        )))
        .await
        .unwrap();

    // Open tracker-wrapped table handle that writes an unflushed durable row to
    // shard A (caching shard A in its ShardWriterCache).
    let tracker =
        ManifestIoTracker::new(mem_wal_dir_name(&details.dir_id), Duration::from_millis(20));
    let table_a = open_table_with_tracker(&db, tracker.clone(), Some(1)).await;
    let mut merge_a = table_a.merge_insert(&[]);
    merge_a
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    merge_a
        .execute(Box::new(RecordBatchIterator::new(
            vec![Ok(id_value_batch(schema.clone(), vec![key_a], vec![100]))],
            schema,
        )))
        .await
        .unwrap();

    let native_a = table_a.as_native().unwrap();
    let ds_a = native_a.dataset.get().await.unwrap();

    // Measure exact slot-inclusive vs slot-omitted bytes for shards A and B under
    // `max_memtable_batches = 2048` (so slots_bytes is large and clearly distinguishes
    // slot-inclusive vs slot-omitted accounting!).
    let batches_cap = 2048usize;
    let probe_opts = ReadOnlyRecoveryOptions::default().with_writer_options(
        lance::dataset::mem_wal::WriterOptions {
            max_memtable_batches: Some(batches_cap),
            ..Default::default()
        },
    );
    let rec_a = ds_a
        .recover_mem_wal_shard_read_only(shard_a, probe_opts.clone())
        .await
        .unwrap()
        .unwrap();
    let rec_b = ds_a
        .recover_mem_wal_shard_read_only(shard_b, probe_opts)
        .await
        .unwrap()
        .unwrap();
    let a_full = rec_a.resident_bytes();
    let b_full = rec_b.resident_bytes();
    let b_without_slots = rec_b.in_memory.as_ref().unwrap().active.resident_bytes();
    assert!(b_full > b_without_slots, "slots_bytes must be non-zero");

    // Choose `table_budget` strictly inside the window:
    //   `b_without_slots + a_full <= table_budget < b_full + a_full`
    // If `build_read_context` omitted slots_bytes from `used_bytes`, `table_budget - b_without_slots >= a_full`
    // would ADMIT skipped shard A; with complete slot-inclusive accounting,
    // `table_budget - b_full < a_full` REJECTS skipped shard A!
    let table_budget = b_full + a_full - 1;
    assert!(table_budget >= b_without_slots + a_full);

    let mut tight_details = details.clone();
    tight_details
        .writer_config_defaults
        .insert("max_memtable_batches".to_string(), batches_cap.to_string());
    tight_details.writer_config_defaults.insert(
        "max_unflushed_memtable_bytes".to_string(),
        table_budget.to_string(),
    );

    // Start `build_read_context` (skips cached shard A, recovers shard B from storage),
    // then evict shard A from cache WITHOUT closing/flushing (pausing between cache
    // removal and flush completion so shard A still has unflushed WAL rows on disk!).
    tracker.reset();
    let mut read = Box::pin(build_read_context(native_a, &ds_a, &tight_details, &[]));
    std::future::poll_fn(|cx| {
        assert!(read.as_mut().poll(cx).is_pending());
        if tracker.manifest_reads() > 0 {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;

    let (evicted_id, evicted_writer) = native_a
        .dataset
        .shard_writer()
        .evict_slot_without_closing()
        .await
        .expect("shard A must be cached");
    assert_eq!(evicted_id, shard_a);

    let err = read
        .await
        .err()
        .expect("slot-inclusive fallback budget must reject skipped shard A");
    assert!(
        err.to_string().contains("max_resident_bytes"),
        "expected memory ceiling error, got {err}"
    );

    evicted_writer.close().await.unwrap();
    table_b.close_rte_writers().await.unwrap();
}

#[tokio::test]
async fn build_read_context_preserves_check_replaced_error() {
    use crate::table::NewColumnTransform;

    let dir = tempfile::tempdir().unwrap();
    let db = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let schema = id_value_schema();
    let table = db
        .create_table("items", id_value_batch(schema.clone(), vec![1], vec![10]))
        .execute()
        .await
        .unwrap();
    table.set_unenforced_primary_key(["id"]).await.unwrap();
    table
        .enable_rte(RTEWriteSpec::bucket("id", 4))
        .await
        .unwrap();

    let details = table
        .as_native()
        .unwrap()
        .dataset
        .get()
        .await
        .unwrap()
        .mem_wal_index_details()
        .await
        .unwrap()
        .unwrap();
    let tracker = ManifestIoTracker::new(mem_wal_dir_name(&details.dir_id), Duration::ZERO);
    let tracked = open_table_with_tracker(&db, tracker.clone(), None).await;

    // Open cached writer on tracked handle.
    let mut merge = tracked.merge_insert(&[]);
    merge
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    merge
        .execute(Box::new(RecordBatchIterator::new(
            vec![Ok(id_value_batch(schema.clone(), vec![2], vec![20]))],
            schema,
        )))
        .await
        .unwrap();

    // Evolve schema so the cached writer is outdated, then inject write failure so
    // replacing the writer fails after closing the old entry.
    tracked
        .add_columns()
        .transform(NewColumnTransform::AllNulls(std::sync::Arc::new(
            arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "extra",
                arrow_schema::DataType::Int32,
                true,
            )]),
        )))
        .execute()
        .await
        .unwrap();
    tracker.fail_writes(true);
    let evolved_schema = tracked.schema().await.unwrap();
    let evolved_batch = RecordBatch::try_new(
        evolved_schema.clone(),
        vec![
            std::sync::Arc::new(arrow_array::Int32Array::from(vec![2])),
            std::sync::Arc::new(arrow_array::Int32Array::from(vec![30])),
            std::sync::Arc::new(arrow_array::Int32Array::from(vec![0])),
        ],
    )
    .unwrap();
    let mut merge2 = tracked.merge_insert(&[]);
    merge2
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    let _ = merge2
        .execute(Box::new(RecordBatchIterator::new(
            vec![Ok(evolved_batch)],
            evolved_schema,
        )))
        .await
        .expect_err("reopen must fail while writes are failing");
    tracker.fail_writes(false);

    // `build_read_context` MUST still surface the `check_replaced` error!
    let native = tracked.as_native().unwrap();
    let ds = native.dataset.get().await.unwrap();
    let err = build_read_context(native, &ds, &details, &[])
        .await
        .err()
        .expect("build_read_context must preserve check_replaced error");
    assert!(
        err.to_string().contains("could not be reopened"),
        "expected check_replaced error, got {err}"
    );
}

#[tokio::test]
async fn multi_shard_live_writer_skips_storage_replay_for_own_shard() {
    let (_dir, db, details, _) = seed_bucketed_rte_table(2).await;
    let tracker = ManifestIoTracker::new(mem_wal_dir_name(&details.dir_id), Duration::ZERO);
    let table = open_table_with_tracker(&db, tracker.clone(), Some(2)).await;
    let schema = id_value_schema();

    // Open a live writer on a 3rd shard (total 3 shards).
    let mut merge = table.merge_insert(&[]);
    merge
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    merge
        .execute(Box::new(RecordBatchIterator::new(
            vec![Ok(id_value_batch(schema.clone(), vec![3], vec![30]))],
            schema,
        )))
        .await
        .unwrap();

    let native = table.as_native().unwrap();
    let ds = native.dataset.get().await.unwrap();
    let own_shard = native
        .dataset
        .shard_writer()
        .cached_shard_id(&details.dir_id)
        .await
        .unwrap();

    // Inject a failure on `own_shard` manifest body/list reads while allowing the
    // single HEAD freshness probe to succeed — if `build_read_context` tried to
    // recover `own_shard` from storage instead of skipping it, this would fail!
    tracker.reset();
    tracker.fail_shard_body_reads_after(own_shard, Duration::ZERO);
    let (snapshots, mem) = build_read_context(native, &ds, &details, &[])
        .await
        .unwrap();
    assert_eq!(snapshots.len(), 3);
    assert!(mem.contains_key(&own_shard));
    assert_eq!(tracker.manifest_heads_for(own_shard), 1);
    assert_eq!(tracker.manifest_body_reads_for(own_shard), 0);
    assert_eq!(tracker.wal_reads_for(own_shard), 0);
}

#[tokio::test]
async fn build_read_context_applies_unversioned_writer_config_defaults_geometry() {
    let dir = tempfile::tempdir().unwrap();
    let db = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let schema = id_value_schema();
    let table = db
        .create_table(
            "unversioned_geom",
            id_value_batch(schema.clone(), vec![1], vec![10]),
        )
        .execute()
        .await
        .unwrap();
    table.set_unenforced_primary_key(["id"]).await.unwrap();
    table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

    // Write one unflushed durable WAL entry via `table` without closing its writer.
    let mut merge = table.merge_insert(&[]);
    merge
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    merge
        .execute(Box::new(RecordBatchIterator::new(
            vec![Ok(id_value_batch(schema.clone(), vec![2], vec![20]))],
            schema,
        )))
        .await
        .unwrap();

    // Open a cold reader handle and construct genuinely unversioned
    // `writer_config_defaults` (NO `lance:writer_defaults_version` key) with
    // custom `max_memtable_batches = 64` (distinct from ShardWriterConfig::default() = 1000).
    let cold_table = db.open_table("unversioned_geom").execute().await.unwrap();
    let native = cold_table.as_native().unwrap();
    let ds = native.dataset.get().await.unwrap();
    let mut details = ds.mem_wal_index_details().await.unwrap().unwrap();
    details
        .writer_config_defaults
        .remove("lance:writer_defaults_version");
    details
        .writer_config_defaults
        .insert("max_memtable_batches".to_string(), "64".to_string());
    assert!(
        !details
            .writer_config_defaults
            .contains_key("lance:writer_defaults_version")
    );

    let (_snapshots, mem_map) = build_read_context(native, &ds, &details, &[])
        .await
        .unwrap();
    let recovered = mem_map
        .values()
        .next()
        .expect("cold reader must recover unflushed WAL rows");
    assert_eq!(
        recovered.active.batch_store.capacity(),
        64,
        "unversioned max_memtable_batches=64 must govern recovered BatchStore capacity"
    );
    assert_eq!(recovered.active.batch_store.len(), 1);

    // Also verify unversioned `max_unflushed_memtable_bytes = 1` is enforced.
    let mut tight_details = details.clone();
    tight_details
        .writer_config_defaults
        .insert("max_unflushed_memtable_bytes".to_string(), "1".to_string());
    let err = build_read_context(native, &ds, &tight_details, &[])
        .await
        .err()
        .expect("unversioned max_unflushed_memtable_bytes=1 must fail closed");
    assert!(
        err.to_string().contains("max_resident_bytes"),
        "expected memory ceiling error, got {err}"
    );

    table.close_rte_writers().await.unwrap();
}

async fn upsert_id_value(
    table: &crate::Table,
    schema: std::sync::Arc<arrow_schema::Schema>,
    ids: Vec<i32>,
    values: Vec<i32>,
) -> crate::Result<()> {
    let mut merge = table.merge_insert(&[]);
    merge
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    merge
        .execute(Box::new(RecordBatchIterator::new(
            vec![Ok(id_value_batch(schema.clone(), ids, values))],
            schema,
        )))
        .await?;
    Ok(())
}

async fn query_id_values(
    table: &crate::Table,
) -> crate::Result<std::collections::BTreeMap<i32, i32>> {
    let batches: Vec<RecordBatch> = table.query().execute().await?.try_collect().await?;
    let mut rows = std::collections::BTreeMap::new();
    for batch in batches {
        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap();
        let vals = batch
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            rows.insert(ids.value(i), vals.value(i));
        }
    }
    Ok(rows)
}

async fn setup_tracked_unsharded_table(
    defaults: &[(&str, &str)],
) -> (
    tempfile::TempDir,
    crate::Connection,
    crate::Table,
    std::sync::Arc<ManifestIoTracker>,
    MemWalIndexDetails,
) {
    let dir = tempfile::tempdir().unwrap();
    let db = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let schema = id_value_schema();
    let setup = db
        .create_table("items", id_value_batch(schema, vec![1], vec![10]))
        .execute()
        .await
        .unwrap();
    setup.set_unenforced_primary_key(["id"]).await.unwrap();
    let mut spec = RTEWriteSpec::unsharded();
    if !defaults.is_empty() {
        spec = spec.with_writer_config_defaults(
            defaults
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string())),
        );
    }
    setup.enable_rte(spec).await.unwrap();
    let details = setup
        .as_native()
        .unwrap()
        .dataset
        .get()
        .await
        .unwrap()
        .mem_wal_index_details()
        .await
        .unwrap()
        .unwrap();
    let tracker = ManifestIoTracker::new(mem_wal_dir_name(&details.dir_id), Duration::ZERO);
    let first = open_table_with_tracker(&db, tracker.clone(), None).await;
    (dir, db, first, tracker, details)
}

#[tokio::test]
async fn cached_writer_transient_head_error_fails_closed() {
    let (_dir, _db, first, tracker, details) = setup_tracked_unsharded_table(&[]).await;
    let schema = id_value_schema();
    upsert_id_value(&first, schema, vec![2], vec![20])
        .await
        .unwrap();

    let native = first.as_native().unwrap();
    let ds = native.dataset.get().await.unwrap();
    let own_shard = native
        .dataset
        .shard_writer()
        .cached_shard_id(&details.dir_id)
        .await
        .unwrap();

    tracker.fail_shard_after(own_shard, Duration::ZERO);
    let err = build_read_context(native, &ds, &details, &[])
        .await
        .err()
        .expect("transient HEAD failure must fail closed");
    assert!(
        err.to_string().contains("failed to verify RTE shard"),
        "expected freshness verification error, got: {err}"
    );
}

#[tokio::test]
async fn cached_writer_concurrent_own_flush_stays_live() {
    let (_dir, _db, first, tracker, details) = setup_tracked_unsharded_table(&[]).await;
    let schema = id_value_schema();
    upsert_id_value(&first, schema.clone(), vec![2], vec![20])
        .await
        .unwrap();

    let own_shard = first
        .as_native()
        .unwrap()
        .dataset
        .shard_writer()
        .cached_shard_id(&details.dir_id)
        .await
        .unwrap();

    // Pause the freshness HEAD probe after memtables + manifest `v` are captured,
    // then force our own writer to flush generation 1 -> manifest `v + 1` at the same epoch.
    let head_pause = tracker.pause_next_shard_head(own_shard);
    let read_task = {
        let first = first.clone();
        let details = details.clone();
        tokio::spawn(async move {
            let native = first.as_native().unwrap();
            let ds = native.dataset.get().await.unwrap();
            build_read_context(native, &ds, &details, &[]).await
        })
    };
    head_pause.wait_arrived().await;
    first
        .as_native()
        .unwrap()
        .dataset
        .shard_writer()
        .force_freeze_active_for_test()
        .await;
    head_pause.release();

    let (snapshots, mem) = read_task.await.unwrap().unwrap();
    assert_eq!(snapshots.len(), 1);
    assert!(
        mem.contains_key(&own_shard),
        "own-writer flush must keep cached writer live after check_fenced disambiguation"
    );
    assert_eq!(
        first
            .as_native()
            .unwrap()
            .dataset
            .shard_writer()
            .cached_shard_id(&details.dir_id)
            .await,
        Some(own_shard),
        "own-writer flush must not latch peer_fenced"
    );

    // Subsequent writes and queries on `first` must continue working.
    upsert_id_value(&first, schema, vec![3], vec![30])
        .await
        .unwrap();
    let rows = query_id_values(&first).await.unwrap();
    assert_eq!(rows.get(&1), Some(&10));
    assert_eq!(rows.get(&2), Some(&20));
    assert_eq!(rows.get(&3), Some(&30));
    assert_eq!(rows.len(), 3);
}

#[tokio::test]
async fn cached_writer_aged_freshness_probe_detects_takeover_past_pruned_version() {
    let (dir, db, first, tracker, details) = setup_tracked_unsharded_table(&[]).await;
    let schema = id_value_schema();
    upsert_id_value(&first, schema.clone(), vec![2], vec![20])
        .await
        .unwrap();

    let own_shard = first
        .as_native()
        .unwrap()
        .dataset
        .shard_writer()
        .cached_shard_id(&details.dir_id)
        .await
        .unwrap();
    let first_manifest_version = first
        .as_native()
        .unwrap()
        .dataset
        .shard_writer()
        .read_snapshot(&details.dir_id)
        .await
        .unwrap()
        .unwrap()
        .1
        .unwrap()
        .version;

    // Peer claims epoch (`v + 1`), writes row 3, and closes (flushing `v + 2`).
    let second = db.open_table("items").execute().await.unwrap();
    upsert_id_value(&second, schema, vec![3], vec![30])
        .await
        .unwrap();
    second.close_rte_writers().await.unwrap();

    // Physically delete manifest `v + 1` on disk to simulate post-24h manifest pruning.
    let manifest_dir = dir
        .path()
        .join("items.lance")
        .join(mem_wal_dir_name(&details.dir_id))
        .join(own_shard.to_string())
        .join("manifest");
    let pruned_path = manifest_dir.join(lance::dataset::mem_wal::util::manifest_filename(
        first_manifest_version + 1,
    ));
    let latest_path = manifest_dir.join(lance::dataset::mem_wal::util::manifest_filename(
        first_manifest_version + 2,
    ));
    assert!(
        pruned_path.exists(),
        "expected peer claim manifest at {}",
        pruned_path.display()
    );
    assert!(
        latest_path.exists(),
        "expected peer flush manifest at {}",
        latest_path.display()
    );
    std::fs::remove_file(&pruned_path).unwrap();

    // Expire the freshness probe window so `first` bypasses `stat(v + 1)` (which would
    // return NotFound for the deleted manifest and serve stale data!) and calls
    // `writer.check_fenced()` directly.
    first
        .as_native()
        .unwrap()
        .dataset
        .shard_writer()
        .expire_freshness_probe_for_test()
        .await;
    tracker.reset();
    let rows = query_id_values(&first).await.unwrap();
    assert!(
        tracker.manifest_body_reads_for(own_shard) >= 1,
        "expired freshness probe must run check_fenced and storage recovery"
    );
    assert_eq!(rows.get(&1), Some(&10));
    assert_eq!(rows.get(&2), Some(&20));
    assert_eq!(rows.get(&3), Some(&30));
    assert_eq!(rows.len(), 3);
}

#[tokio::test]
async fn cached_writer_read_after_failed_fenced_write_recovers_from_storage() {
    let (_dir, db, first, tracker, details) = setup_tracked_unsharded_table(&[]).await;
    let schema = id_value_schema();
    upsert_id_value(&first, schema.clone(), vec![2], vec![20])
        .await
        .unwrap();

    let second = db.open_table("items").execute().await.unwrap();
    upsert_id_value(&second, schema.clone(), vec![3], vec![30])
        .await
        .unwrap();

    // Ordinary write on `first` must still fail with peer fencing.
    let write_err = upsert_id_value(&first, schema, vec![4], vec![40])
        .await
        .expect_err("fenced writer put must fail");
    assert!(
        write_err.to_string().contains("fenced") || write_err.to_string().contains("epoch"),
        "expected fence error, got: {write_err}"
    );

    // Query on `first` must recover from storage and observe peer's row 3.
    let rows = query_id_values(&first).await.unwrap();
    assert_eq!(rows.get(&1), Some(&10));
    assert_eq!(rows.get(&2), Some(&20));
    assert_eq!(rows.get(&3), Some(&30));
    assert_eq!(rows.len(), 3);

    // Once `peer_fenced` is latched, `read_snapshot` must return None with zero
    // manifest I/O (skipping any redundant freshness HEAD probe) while queries still recover.
    tracker.reset();
    let snap = first
        .as_native()
        .unwrap()
        .dataset
        .shard_writer()
        .read_snapshot(&details.dir_id)
        .await
        .unwrap();
    assert!(snap.is_none());
    assert_eq!(tracker.manifest_reads(), 0);
    let rows_again = query_id_values(&first).await.unwrap();
    assert_eq!(rows_again, rows);
}

#[tokio::test]
async fn cached_writer_non_durable_insert_and_delete_fail_closed_on_peer_takeover() {
    // (A) Unpersisted non-durable insert taken over before WAL flush fails closed.
    {
        let (_dir, db, first, _tracker, _details) = setup_tracked_unsharded_table(&[
            ("durable_write", "false"),
            ("max_wal_flush_interval_ms", "60000"),
        ])
        .await;
        let schema = id_value_schema();
        upsert_id_value(&first, schema.clone(), vec![2], vec![20])
            .await
            .unwrap();

        let second = db.open_table("items").execute().await.unwrap();
        upsert_id_value(&second, schema.clone(), vec![3], vec![30])
            .await
            .unwrap();
        second.close_rte_writers().await.unwrap();

        let err = query_id_values(&first)
            .await
            .expect_err("unpersisted non-durable insert must fail closed on peer takeover");
        assert!(
            err.to_string().contains("not yet WAL-persisted"),
            "expected durability error, got: {err}"
        );

        // Latched `peer_fenced` must also reject subsequent non-durable writes.
        let write_err = upsert_id_value(&first, schema, vec![4], vec![40])
            .await
            .expect_err("subsequent non-durable write after peer_fenced latch must fail");
        assert!(
            write_err.to_string().contains("fenced") || write_err.to_string().contains("epoch"),
            "expected fence error on subsequent write, got: {write_err}"
        );

        // Closing cached writers discards unpersisted local state and allows storage reads.
        let _ = first.close_rte_writers().await;
        let rows = query_id_values(&first).await.unwrap();
        assert_eq!(rows.get(&1), Some(&10));
        assert_eq!(rows.get(&3), Some(&30));
        assert!(!rows.contains_key(&2));
    }

    // (B) Unpersisted non-durable delete tombstone taken over before WAL flush fails closed
    // instead of silently resurrecting the deleted row from storage.
    {
        let (_dir, db, first, _tracker, _details) = setup_tracked_unsharded_table(&[
            ("durable_write", "false"),
            ("max_wal_flush_interval_ms", "60000"),
        ])
        .await;
        let schema = id_value_schema();
        first.delete("id = 1").await.unwrap();

        let second = db.open_table("items").execute().await.unwrap();
        upsert_id_value(&second, schema, vec![3], vec![30])
            .await
            .unwrap();

        let err = query_id_values(&first)
            .await
            .expect_err("unpersisted non-durable delete must fail closed on peer takeover");
        assert!(
            err.to_string().contains("not yet WAL-persisted"),
            "expected durability error on unpersisted delete, got: {err}"
        );

        let del_err = first
            .delete("id = 3")
            .await
            .expect_err("subsequent non-durable delete after peer_fenced latch must fail");
        assert!(
            del_err.to_string().contains("fenced")
                || del_err.to_string().contains("epoch")
                || del_err.to_string().contains("not yet WAL-persisted"),
            "expected fence/durability error on subsequent delete, got: {del_err}"
        );
    }

    // (C) Non-durable write that HAS flushed to WAL before peer takeover recovers cleanly.
    {
        let (_dir, db, first, _tracker, _details) = setup_tracked_unsharded_table(&[
            ("durable_write", "false"),
            ("max_wal_flush_interval_ms", "60000"),
        ])
        .await;
        let schema = id_value_schema();
        upsert_id_value(&first, schema.clone(), vec![2], vec![20])
            .await
            .unwrap();
        first
            .as_native()
            .unwrap()
            .dataset
            .shard_writer()
            .force_freeze_active_for_test()
            .await;

        let second = db.open_table("items").execute().await.unwrap();
        upsert_id_value(&second, schema, vec![3], vec![30])
            .await
            .unwrap();
        second.close_rte_writers().await.unwrap();

        let rows = query_id_values(&first).await.unwrap();
        assert_eq!(rows.get(&1), Some(&10));
        assert_eq!(rows.get(&2), Some(&20));
        assert_eq!(rows.get(&3), Some(&30));
        assert_eq!(rows.len(), 3);
    }
}

#[tokio::test]
async fn cached_writer_two_reader_non_durable_takeover_cannot_skip_durability_check() {
    let dir = tempfile::tempdir().unwrap();
    let db = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let schema = id_value_schema();
    let setup = db
        .create_table("items", id_value_batch(schema.clone(), vec![0], vec![0]))
        .execute()
        .await
        .unwrap();
    setup.set_unenforced_primary_key(["id"]).await.unwrap();
    setup
        .enable_rte(RTEWriteSpec::bucket("id", 4).with_writer_config_defaults([
            ("durable_write", "false"),
            ("max_wal_flush_interval_ms", "60000"),
        ]))
        .await
        .unwrap();

    let ds0 = setup.as_native().unwrap().dataset.get().await.unwrap();
    let details = ds0.mem_wal_index_details().await.unwrap().unwrap();
    let route_key = |id: i32| {
        let batch = id_value_batch(schema.clone(), vec![id], vec![id]);
        let routed = lance::dataset::mem_wal::evaluate_sharding_spec(
            &batch,
            &details.sharding_specs[0],
            ds0.schema(),
        )
        .unwrap();
        let derived = arrow_array::cast::as_primitive_array::<arrow_array::types::Int32Type>(
            routed.column(0).as_ref(),
        )
        .value(0);
        crate::table::merge::lsm::bucket_shard_id(u32::try_from(derived).unwrap())
    };
    let key_a = 1;
    let shard_a = route_key(key_a);
    let (key_b, shard_b) = (2..50)
        .map(|k| (k, route_key(k)))
        .find(|(_, s)| *s != shard_a)
        .unwrap();

    // Seed shard B durably via a separate handle and close it.
    let seeder = db.open_table("items").execute().await.unwrap();
    upsert_id_value(&seeder, schema.clone(), vec![key_b], vec![200])
        .await
        .unwrap();
    seeder.close_rte_writers().await.unwrap();

    // Open tracked `first` handle and buffer an unpersisted non-durable write in shard A.
    let tracker = ManifestIoTracker::new(mem_wal_dir_name(&details.dir_id), Duration::ZERO);
    let first = open_table_with_tracker(&db, tracker.clone(), Some(2)).await;
    upsert_id_value(&first, schema.clone(), vec![key_a], vec![100])
        .await
        .unwrap();

    // Reader A skips shard A in Step 1 (`peer_fenced == false`) and pauses while reading shard B.
    let shard_b_pause = tracker.pause_next_shard_body_read(shard_b);
    let reader_a = {
        let first = first.clone();
        let details = details.clone();
        tokio::spawn(async move {
            let native = first.as_native().unwrap();
            let ds = native.dataset.get().await.unwrap();
            build_read_context(native, &ds, &details, &[]).await
        })
    };
    shard_b_pause.wait_arrived().await;

    // Peer takes over shard A.
    let second = db.open_table("items").execute().await.unwrap();
    upsert_id_value(&second, schema, vec![key_a], vec![101])
        .await
        .unwrap();

    // Reader B runs while Reader A is paused: latches `peer_fenced` and fails closed.
    let native_first = first.as_native().unwrap();
    let ds_first = native_first.dataset.get().await.unwrap();
    let err_b = build_read_context(native_first, &ds_first, &details, &[])
        .await
        .err()
        .expect("Reader B must fail closed on unpersisted batch");
    assert!(
        err_b.to_string().contains("not yet WAL-persisted"),
        "expected durability error from Reader B, got: {err_b}"
    );

    // Reader C enters AFTER `peer_fenced` is latched: unified `select_live_shard_for_read`
    // must fail closed BEFORE any storage recovery begins!
    tracker.reset();
    let err_c = build_read_context(native_first, &ds_first, &details, &[])
        .await
        .err()
        .expect("Reader C must fail closed before recovering shard A from storage");
    assert!(
        err_c.to_string().contains("not yet WAL-persisted"),
        "expected durability error from Reader C, got: {err_c}"
    );
    assert_eq!(
        tracker.manifest_reads(),
        0,
        "Reader C must fail pre-recovery without reading manifests"
    );

    // Release Reader A: it must ALSO fail closed at Step 4, never returning a stale snapshot.
    shard_b_pause.release();
    let err_a = reader_a
        .await
        .unwrap()
        .err()
        .expect("Reader A must fail closed after peer_fenced latched");
    assert!(
        err_a.to_string().contains("not yet WAL-persisted"),
        "expected durability error from Reader A, got: {err_a}"
    );
}

#[tokio::test]
async fn cached_writer_persistence_failure_not_masked_by_peer_takeover() {
    // (a) Sequential PersistenceFailure followed by peer takeover stays failed on repeated reads & writes.
    {
        let (_dir, db, first, tracker, _details) = setup_tracked_unsharded_table(&[
            ("durable_write", "true"),
            ("max_wal_persist_retries", "0"),
        ])
        .await;
        let schema = id_value_schema();
        upsert_id_value(&first, schema.clone(), vec![2], vec![20])
            .await
            .unwrap();

        tracker.fail_writes(true);
        let write_err = upsert_id_value(&first, schema.clone(), vec![3], vec![30])
            .await
            .expect_err("write failure with 0 retries must latch PersistenceFailure");
        assert!(
            write_err.to_string().contains("WAL persistence failed"),
            "expected PersistenceFailure, got: {write_err}"
        );
        tracker.fail_writes(false);

        let second = db.open_table("items").execute().await.unwrap();
        upsert_id_value(&second, schema.clone(), vec![4], vec![40])
            .await
            .unwrap();

        for attempt in 1..=2 {
            let err = query_id_values(&first)
                .await
                .expect_err("query must surface PersistenceFailure even after peer takeover");
            assert!(
                err.to_string().contains("WAL persistence failed"),
                "attempt {attempt}: expected PersistenceFailure, got: {err}"
            );
        }
        let next_write_err = upsert_id_value(&first, schema, vec![5], vec![50])
            .await
            .expect_err("subsequent write must still surface PersistenceFailure");
        assert!(
            next_write_err
                .to_string()
                .contains("WAL persistence failed"),
            "expected PersistenceFailure on subsequent write, got: {next_write_err}"
        );
    }

    // (b) Deterministic HEAD -> Ok -> check_fenced() barrier: PersistenceFailure latched
    // while HEAD is in flight must not be masked by concurrent peer takeover.
    {
        let (_dir, db, first, tracker, details) = setup_tracked_unsharded_table(&[
            ("durable_write", "true"),
            ("max_wal_persist_retries", "0"),
        ])
        .await;
        let schema = id_value_schema();
        upsert_id_value(&first, schema.clone(), vec![2], vec![20])
            .await
            .unwrap();
        let own_shard = first
            .as_native()
            .unwrap()
            .dataset
            .shard_writer()
            .cached_shard_id(&details.dir_id)
            .await
            .unwrap();

        let head_pause = tracker.pause_next_shard_head(own_shard);
        let read_task = {
            let first = first.clone();
            let details = details.clone();
            tokio::spawn(async move {
                let native = first.as_native().unwrap();
                let ds = native.dataset.get().await.unwrap();
                build_read_context(native, &ds, &details, &[]).await
            })
        };
        head_pause.wait_arrived().await;

        // Latch PersistenceFailure BEFORE peer takeover and confirm it latched before release.
        tracker.fail_writes(true);
        let write_err = upsert_id_value(&first, schema.clone(), vec![3], vec![30])
            .await
            .expect_err("must latch PersistenceFailure before releasing HEAD");
        assert!(
            write_err.to_string().contains("WAL persistence failed"),
            "expected PersistenceFailure, got: {write_err}"
        );
        tracker.fail_writes(false);

        let second = db.open_table("items").execute().await.unwrap();
        upsert_id_value(&second, schema, vec![4], vec![40])
            .await
            .unwrap();

        head_pause.release();
        let read_err = read_task
            .await
            .unwrap()
            .err()
            .expect("HEAD -> Ok -> check_fenced path must surface PersistenceFailure");
        assert!(
            read_err.to_string().contains("WAL persistence failed"),
            "expected PersistenceFailure on HEAD -> Ok path, got: {read_err}"
        );
    }

    // (c) Mandatory Gate-2 check: Deterministic HEAD -> NotFound barrier (NO peer takeover).
    // Final poison check before returning `Live` must catch PersistenceFailure latched during HEAD.
    {
        let (_dir, _db, first, tracker, details) = setup_tracked_unsharded_table(&[
            ("durable_write", "true"),
            ("max_wal_persist_retries", "0"),
        ])
        .await;
        let schema = id_value_schema();
        upsert_id_value(&first, schema.clone(), vec![2], vec![20])
            .await
            .unwrap();
        let own_shard = first
            .as_native()
            .unwrap()
            .dataset
            .shard_writer()
            .cached_shard_id(&details.dir_id)
            .await
            .unwrap();

        let head_pause = tracker.pause_next_shard_head(own_shard);
        let read_task = {
            let first = first.clone();
            let details = details.clone();
            tokio::spawn(async move {
                let native = first.as_native().unwrap();
                let ds = native.dataset.get().await.unwrap();
                build_read_context(native, &ds, &details, &[]).await
            })
        };
        head_pause.wait_arrived().await;

        // Latch PersistenceFailure and confirm it is latched BEFORE releasing HEAD -> NotFound.
        tracker.fail_writes(true);
        let write_err = upsert_id_value(&first, schema, vec![3], vec![30])
            .await
            .expect_err("must latch PersistenceFailure before releasing HEAD");
        assert!(
            write_err.to_string().contains("WAL persistence failed"),
            "expected PersistenceFailure, got: {write_err}"
        );
        tracker.fail_writes(false);

        head_pause.release();
        let read_err = read_task
            .await
            .unwrap()
            .err()
            .expect("HEAD -> NotFound path must fail closed on concurrent PersistenceFailure");
        assert!(
            read_err.to_string().contains("WAL persistence failed"),
            "expected PersistenceFailure on HEAD -> NotFound path, got: {read_err}"
        );
    }

    // (d) Mandatory Gate-2 check: Deterministic Step 5 multi-shard fallback recovery barrier.
    // PersistenceFailure latched AFTER validate_peer_fallback succeeds and WHILE Step 5
    // recovers the skipped shard must be caught by `check_post_recovery_poison`.
    {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = id_value_schema();
        let setup = db
            .create_table("items", id_value_batch(schema.clone(), vec![0], vec![0]))
            .execute()
            .await
            .unwrap();
        setup.set_unenforced_primary_key(["id"]).await.unwrap();
        setup
            .enable_rte(RTEWriteSpec::bucket("id", 4).with_writer_config_defaults([
                ("durable_write", "true"),
                ("max_wal_persist_retries", "0"),
            ]))
            .await
            .unwrap();

        let ds0 = setup.as_native().unwrap().dataset.get().await.unwrap();
        let details = ds0.mem_wal_index_details().await.unwrap().unwrap();
        let route_key = |id: i32| {
            let batch = id_value_batch(schema.clone(), vec![id], vec![id]);
            let routed = lance::dataset::mem_wal::evaluate_sharding_spec(
                &batch,
                &details.sharding_specs[0],
                ds0.schema(),
            )
            .unwrap();
            let derived = arrow_array::cast::as_primitive_array::<arrow_array::types::Int32Type>(
                routed.column(0).as_ref(),
            )
            .value(0);
            crate::table::merge::lsm::bucket_shard_id(u32::try_from(derived).unwrap())
        };
        let key_a = 1;
        let shard_a = route_key(key_a);
        let (key_b, _shard_b) = (2..50)
            .map(|k| (k, route_key(k)))
            .find(|(_, s)| *s != shard_a)
            .unwrap();

        // Seed shard B so build_read_context enters the multi-shard path.
        let seeder = db.open_table("items").execute().await.unwrap();
        upsert_id_value(&seeder, schema.clone(), vec![key_b], vec![200])
            .await
            .unwrap();
        seeder.close_rte_writers().await.unwrap();

        let tracker = ManifestIoTracker::new(mem_wal_dir_name(&details.dir_id), Duration::ZERO);
        let first = open_table_with_tracker(&db, tracker.clone(), Some(2)).await;
        upsert_id_value(&first, schema.clone(), vec![key_a], vec![100])
            .await
            .unwrap();

        // Start a write on `first` and pause its WAL PUT before peer takeover.
        let wal_put_pause = tracker.pause_next_wal_put(shard_a);
        let bg_write = {
            let first = first.clone();
            let schema = schema.clone();
            tokio::spawn(
                async move { upsert_id_value(&first, schema, vec![key_a], vec![101]).await },
            )
        };
        wal_put_pause.wait_arrived().await;

        // Peer claims epoch on shard A and writes a durable WAL row.
        let second = db.open_table("items").execute().await.unwrap();
        upsert_id_value(&second, schema, vec![key_a], vec![102])
            .await
            .unwrap();

        // Pause Step 5 read-only WAL replay of skipped `shard_a` (strictly after Step 4's
        // `validate_peer_fallback` has already returned `Ok(())`).
        let step5_pause = tracker.pause_next_wal_read(shard_a);
        let read_task = {
            let first = first.clone();
            let details = details.clone();
            tokio::spawn(async move {
                let native = first.as_native().unwrap();
                let ds = native.dataset.get().await.unwrap();
                build_read_context(native, &ds, &details, &[]).await
            })
        };
        step5_pause.wait_arrived().await;

        // Fail manifest reads momentarily so `bg_write`'s failed WAL PUT cannot resolve
        // a peer epoch and latches terminal `PersistenceFailure` instead.
        tracker.fail_shard_after(shard_a, Duration::ZERO);
        wal_put_pause.release_with_error();
        let bg_err = bg_write
            .await
            .unwrap()
            .expect_err("paused WAL PUT must fail and latch PersistenceFailure");
        assert!(
            bg_err.to_string().contains("WAL persistence failed"),
            "expected PersistenceFailure before releasing Step 5, got: {bg_err}"
        );

        // Clear manifest failures so Step 5 storage recovery itself completes cleanly;
        // `check_post_recovery_poison` must then catch the latched PersistenceFailure.
        tracker.clear_fail_shard(shard_a);
        step5_pause.release();
        let read_err = read_task
            .await
            .unwrap()
            .err()
            .expect("Step 5 recovery must fail closed via check_post_recovery_poison");
        assert!(
            read_err.to_string().contains("WAL persistence failed"),
            "expected PersistenceFailure after Step 5 recovery, got: {read_err}"
        );
    }

    // (e) Unpersisted non-durable batch + PersistenceFailure: PersistenceFailure takes precedence.
    {
        let (_dir, db, first, tracker, details) = setup_tracked_unsharded_table(&[
            ("durable_write", "false"),
            ("max_wal_flush_interval_ms", "20"),
            ("max_wal_persist_retries", "0"),
        ])
        .await;
        let schema = id_value_schema();
        upsert_id_value(&first, schema.clone(), vec![2], vec![20])
            .await
            .unwrap();
        // Force a flush so row 2 is durable, then deterministically pause row 3's
        // background WAL PUT so row 3 acknowledges cleanly before failing its PUT.
        first
            .as_native()
            .unwrap()
            .dataset
            .shard_writer()
            .force_freeze_active_for_test()
            .await;
        let own_shard = first
            .as_native()
            .unwrap()
            .dataset
            .shard_writer()
            .cached_shard_id(&details.dir_id)
            .await
            .unwrap();

        let wal_put_pause = tracker.pause_next_wal_put(own_shard);
        upsert_id_value(&first, schema.clone(), vec![3], vec![30])
            .await
            .unwrap();
        wal_put_pause.wait_arrived().await;
        wal_put_pause.release_with_error();

        // Wait deterministically until the background WAL flusher latches PersistenceFailure.
        // Poll with a read: a write would replace the stopped writer.
        let mut latched = false;
        for _ in 0..100 {
            if let Err(e) = query_id_values(&first).await
                && e.to_string().contains("WAL persistence failed")
            {
                latched = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            latched,
            "expected background WAL flusher to latch PersistenceFailure"
        );

        let second = db.open_table("items").execute().await.unwrap();
        upsert_id_value(&second, schema, vec![4], vec![40])
            .await
            .unwrap();

        let err = query_id_values(&first)
            .await
            .expect_err("PersistenceFailure must take precedence over unpersisted batch error");
        assert!(
            err.to_string().contains("WAL persistence failed"),
            "expected PersistenceFailure precedence, got: {err}"
        );
    }
}

#[tokio::test]
async fn cached_writer_rejected_non_durable_write_does_not_block_concurrent_reads() {
    let (_dir, db, first, tracker, details) = setup_tracked_unsharded_table(&[
        ("durable_write", "false"),
        ("max_wal_flush_interval_ms", "60000"),
    ])
    .await;
    let schema = id_value_schema();
    upsert_id_value(&first, schema.clone(), vec![2], vec![20])
        .await
        .unwrap();
    // Flush all local batches so storage fallback is valid after peer takeover.
    first
        .as_native()
        .unwrap()
        .dataset
        .shard_writer()
        .force_freeze_active_for_test()
        .await;
    let own_shard = first
        .as_native()
        .unwrap()
        .dataset
        .shard_writer()
        .cached_shard_id(&details.dir_id)
        .await
        .unwrap();

    let second = db.open_table("items").execute().await.unwrap();
    upsert_id_value(&second, schema.clone(), vec![3], vec![30])
        .await
        .unwrap();
    second.close_rte_writers().await.unwrap();

    // First read latches `peer_fenced` and recovers all 3 rows.
    let initial_rows = query_id_values(&first).await.unwrap();
    assert_eq!(initial_rows.len(), 3);

    // Pause the rejected write's `writer.check_fenced()` manifest refresh on storage.
    let reject_pause = tracker.pause_next_shard_body_read(own_shard);
    let rejected_write = {
        let first = first.clone();
        let schema = schema.clone();
        tokio::spawn(async move { upsert_id_value(&first, schema, vec![4], vec![40]).await })
    };
    reject_pause.wait_arrived().await;

    // Concurrent read MUST succeed while the rejected write awaits its fence check.
    let concurrent_rows = query_id_values(&first).await.unwrap();
    assert_eq!(concurrent_rows.get(&1), Some(&10));
    assert_eq!(concurrent_rows.get(&2), Some(&20));
    assert_eq!(concurrent_rows.get(&3), Some(&30));
    assert_eq!(concurrent_rows.len(), 3);

    reject_pause.release();
    let write_err = rejected_write
        .await
        .unwrap()
        .expect_err("rejected non-durable write must still fail with peer fencing");
    assert!(
        write_err.to_string().contains("fenced") || write_err.to_string().contains("epoch"),
        "expected fence error on rejected write, got: {write_err}"
    );
}

#[tokio::test]
async fn cached_writer_wal_only_non_durable_writes_succeed() {
    let (_dir, db, first, _tracker, details) = setup_tracked_unsharded_table(&[
        ("enable_memtable", "false"),
        ("durable_write", "false"),
        ("max_wal_flush_interval_ms", "60000"),
    ])
    .await;
    let schema = id_value_schema();

    // Write succeeds without touching `memtable_stats()` or `active_memtable_ref()`.
    upsert_id_value(&first, schema.clone(), vec![2], vec![20])
        .await
        .unwrap();
    first.close_rte_writers().await.unwrap();

    // Reopen WAL-only writer, let peer take over, and ensure read fallback succeeds cleanly
    // without triggering `InvalidInput` from memtable-only APIs.
    upsert_id_value(&first, schema.clone(), vec![3], vec![30])
        .await
        .unwrap();
    let second = db.open_table("items").execute().await.unwrap();
    upsert_id_value(&second, schema.clone(), vec![4], vec![40])
        .await
        .unwrap();
    second.close_rte_writers().await.unwrap();

    // WAL-only mode skips live memtable snapshots in `build_read_context`, so queries
    // complete cleanly and the WAL-only write path succeeds without touching memtable APIs.
    let rows = query_id_values(&first).await.unwrap();
    assert_eq!(rows.get(&1), Some(&10));
    assert!(
        first
            .as_native()
            .unwrap()
            .dataset
            .shard_writer()
            .cached_shard_id(&details.dir_id)
            .await
            .is_some()
    );
    // Closing `first` flushes its buffered WAL entry and surfaces peer fencing cleanly.
    let close_err = first
        .close_rte_writers()
        .await
        .expect_err("closing fenced WAL-only writer with buffered write must report fence");
    assert!(
        close_err.to_string().contains("fenced") || close_err.to_string().contains("epoch"),
        "expected fence error on WAL-only close, got: {close_err}"
    );
}

#[tokio::test]
async fn cached_writer_schema_replacement_after_peer_latch_reopens() {
    use crate::table::NewColumnTransform;

    let (_dir, db, first, _tracker, details) = setup_tracked_unsharded_table(&[]).await;
    let schema = id_value_schema();
    upsert_id_value(&first, schema.clone(), vec![2], vec![20])
        .await
        .unwrap();

    // Peer takes over and `first` latches `peer_fenced` via read.
    let second = db.open_table("items").execute().await.unwrap();
    upsert_id_value(&second, schema, vec![3], vec![30])
        .await
        .unwrap();
    let rows = query_id_values(&first).await.unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(
        first
            .as_native()
            .unwrap()
            .dataset
            .shard_writer()
            .cached_shard_id(&details.dir_id)
            .await,
        None,
        "peer_fenced writer must report None from cached_shard_id"
    );

    // Evolve schema on `first`; replacement closes the old fenced entry and installs a fresh one.
    first
        .add_columns()
        .transform(NewColumnTransform::AllNulls(std::sync::Arc::new(
            arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "extra",
                arrow_schema::DataType::Int32,
                true,
            )]),
        )))
        .execute()
        .await
        .unwrap();
    let evolved_schema = first.schema().await.unwrap();
    let make_evolved = |id: i32, val: i32, extra: i32| {
        RecordBatch::try_new(
            evolved_schema.clone(),
            vec![
                std::sync::Arc::new(arrow_array::Int32Array::from(vec![id])),
                std::sync::Arc::new(arrow_array::Int32Array::from(vec![val])),
                std::sync::Arc::new(arrow_array::Int32Array::from(vec![extra])),
            ],
        )
        .unwrap()
    };

    // Replacement closes the old writer (which may return the prior fence error) after installing
    // the fresh writer in the slot; ensure a fresh writer is active and accepts writes.
    let mut merge = first.merge_insert(&[]);
    merge
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    let first_attempt = merge
        .execute(Box::new(RecordBatchIterator::new(
            vec![Ok(make_evolved(4, 40, 1))],
            evolved_schema.clone(),
        )))
        .await;
    if first_attempt.is_err() {
        let mut retry = first.merge_insert(&[]);
        retry
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        retry
            .execute(Box::new(RecordBatchIterator::new(
                vec![Ok(make_evolved(4, 40, 1))],
                evolved_schema,
            )))
            .await
            .unwrap();
    }

    assert!(
        first
            .as_native()
            .unwrap()
            .dataset
            .shard_writer()
            .cached_shard_id(&details.dir_id)
            .await
            .is_some(),
        "reopened writer after schema evolution must be live and un-fenced"
    );
    let final_rows = query_id_values(&first).await.unwrap();
    assert_eq!(final_rows.get(&1), Some(&10));
    assert_eq!(final_rows.get(&2), Some(&20));
    assert_eq!(final_rows.get(&3), Some(&30));
    assert_eq!(final_rows.get(&4), Some(&40));
    assert_eq!(final_rows.len(), 4);
}
