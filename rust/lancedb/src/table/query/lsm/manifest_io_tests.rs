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

pub type ShardSummary = (Uuid, u32, u64, Vec<(u64, String)>);

pub fn snapshot_summary(snapshots: &[ShardSnapshot]) -> Vec<ShardSummary> {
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
pub fn exclusion_watermark_preserves_first_duplicate_catchup_entry() {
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
    assert_eq!(tracker.manifest_reads(), 0);
    assert_eq!(live_snapshots.len(), 1);
    assert_eq!(live_mem.len(), 1);

    // Public query path also avoids reading the active shard manifest from storage.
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
    assert_eq!(tracker.manifest_reads(), 0);

    // Closing the cached writer forces the next read context to load from storage.
    table.close_rte_writers().await.unwrap();
    tracker.reset();
    let (disk_snapshots, disk_mem) =
        build_read_context(table.as_native().unwrap(), &dataset, &details, &[])
            .await
            .unwrap();
    assert!(tracker.manifest_reads() >= 1);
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
