// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::time::Duration;

use lance_index::mem_wal::{CompactedSsTable, mem_wal_dir_name};

use super::ensure_mem_wal_merged;
use crate::error::Error;
use crate::table::lsm_manifest_io_test_utils::{
    ManifestIoTracker, open_table_with_tracker, seed_bucketed_rte_table,
};

#[tokio::test]
async fn ensure_mem_wal_merged_first_occurrence_concurrency_and_error_order() {
    let (_dir, db, base_details, shard_ids) = seed_bucketed_rte_table(4).await;
    let tracker = ManifestIoTracker::new(
        mem_wal_dir_name(&base_details.dir_id),
        Duration::from_millis(25),
    );
    let table = open_table_with_tracker(&db, tracker.clone(), Some(2)).await;
    let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
    assert_eq!(
        dataset.object_store(None).await.unwrap().io_parallelism(),
        2
    );

    // Public `table.disable_rte()` rejects unmerged shards with sorted diagnostics.
    tracker.reset();
    let public_err = table.disable_rte().await.unwrap_err();
    let public_msg = match public_err {
        Error::InvalidInput { message } => message,
        other => panic!("expected InvalidInput from disable_rte, got {other:?}"),
    };
    let mut last_pos = 0;
    for shard_id in &shard_ids {
        let needle = format!("shard {shard_id}: 1 SSTable(s) not merged");
        let pos = public_msg
            .find(&needle)
            .unwrap_or_else(|| panic!("missing {needle} in disable_rte error: {public_msg}"));
        assert!(
            pos >= last_pos,
            "expected sorted shard order in disable_rte error: {public_msg}"
        );
        last_pos = pos;
    }

    // First occurrence = 1 (merged) wins over trailing duplicate = 0.
    let mut merged_details = base_details.clone();
    merged_details.compacted_sstables = shard_ids
        .iter()
        .flat_map(|&shard_id| {
            [
                CompactedSsTable::new(shard_id, 1),
                CompactedSsTable::new(shard_id, 0),
            ]
        })
        .collect();
    tracker.reset();
    ensure_mem_wal_merged(&dataset, &merged_details)
        .await
        .unwrap();
    assert!(
        tracker.peak_in_flight_shards() <= 2,
        "peak in-flight shards {} exceeded io_parallelism 2",
        tracker.peak_in_flight_shards()
    );
    assert!(
        tracker.peak_in_flight_shards() >= 2,
        "expected concurrent shard checks, got peak {}",
        tracker.peak_in_flight_shards()
    );

    // First occurrence = 0 (unmerged) wins over trailing duplicate = 1, and
    // pending shard diagnostics stay in sorted shard ID order.
    let (s0, s1, s3) = (shard_ids[0], shard_ids[1], shard_ids[3]);
    let mut unmerged_details = base_details.clone();
    unmerged_details.compacted_sstables = shard_ids
        .iter()
        .flat_map(|&shard_id| {
            if shard_id == s1 || shard_id == s3 {
                [
                    CompactedSsTable::new(shard_id, 0),
                    CompactedSsTable::new(shard_id, 1),
                ]
            } else {
                [
                    CompactedSsTable::new(shard_id, 1),
                    CompactedSsTable::new(shard_id, 1),
                ]
            }
        })
        .collect();
    let err = ensure_mem_wal_merged(&dataset, &unmerged_details)
        .await
        .unwrap_err();
    let msg = match err {
        Error::InvalidInput { message } => message,
        other => panic!("expected InvalidInput, got {other:?}"),
    };
    let pos_s1 = msg
        .find(&format!("shard {s1}: 1 SSTable(s) not merged"))
        .unwrap_or_else(|| panic!("missing shard {s1} in message: {msg}"));
    let pos_s3 = msg
        .find(&format!("shard {s3}: 1 SSTable(s) not merged"))
        .unwrap_or_else(|| panic!("missing shard {s3} in message: {msg}"));
    assert!(pos_s1 < pos_s3, "expected sorted shard order in: {msg}");

    // Race two shards in the same initial concurrency window (s0, s1 with
    // io_parallelism = 2): s1 fails immediately while s0 fails after 40ms.
    // `.buffered(2)` must surface s0 deterministically rather than s1.
    tracker.fail_shard_after(s0, Duration::from_millis(40));
    tracker.fail_shard_after(s1, Duration::ZERO);
    let err = ensure_mem_wal_merged(&dataset, &merged_details)
        .await
        .unwrap_err();
    let err_msg = err.to_string();
    assert!(
        err_msg.contains(&s0.to_string()),
        "expected first failing shard {s0}, got: {err_msg}"
    );
    assert!(
        !err_msg.contains(&s1.to_string()),
        "expected deterministic first-shard error for {s0}, not {s1}: {err_msg}"
    );
}
