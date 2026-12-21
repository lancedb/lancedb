// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Pending partition writes must stop on cancellation or failure.

#![cfg(feature = "test-fixtures")]

use std::sync::atomic::Ordering;
use std::time::Duration;

use arrow_array::record_batch;
use lancedb::connect;
use lancedb::table::datafusion::insert::commit_hook::{self, CommitHook};
use tokio::time::timeout;

#[rstest::rstest]
#[case::cancel(false)]
#[case::partition_error(true)]
#[tokio::test]
async fn add_aborts_pending_partitions(#[case] fail: bool) {
    let name = if fail {
        "partition_error"
    } else {
        "cancel_add"
    };
    let db = connect("memory://").execute().await.unwrap();
    let batch = record_batch!(("id", Int64, [1, 2])).unwrap();
    let table = db
        .create_empty_table(name, batch.schema())
        .execute()
        .await
        .unwrap();
    let uri = table.uri().await.unwrap();
    let hook = CommitHook::new();
    // Both partitions park until we cancel the add or let partition 0 fail.
    hook.fail_partition.store(0, Ordering::SeqCst);
    let first = hook.partition_dropped_signal(0);
    let sibling = hook.partition_dropped_signal(1);
    commit_hook::install(&uri, hook.clone());

    let mut add = Box::pin(table.add(batch).write_parallelism(2).execute());
    let limit = Duration::from_secs(5);
    tokio::select! {
        result = &mut add => panic!("add finished before both partitions blocked: {result:?}"),
        started = timeout(limit, hook.partition_started.acquire_many(2)) => {
            started.expect("partitions did not start").unwrap().forget();
        }
    }
    if fail {
        hook.failing_gate.add_permits(1);
        let error = timeout(limit, add)
            .await
            .expect("add did not return")
            .unwrap_err();
        assert!(
            error.to_string().contains("intentional partition failure"),
            "{error}"
        );
        assert!(
            sibling.try_acquire().is_ok(),
            "the sibling partition must be dropped before add returns"
        );
    } else {
        drop(add);
        timeout(limit, async {
            first.acquire().await.unwrap().forget();
            sibling.acquire().await.unwrap().forget();
        })
        .await
        .expect("cancelled add left partition writes running");
    }
    commit_hook::clear(&uri);
    assert_eq!(table.count_rows(None).await.unwrap(), 0);
    assert_eq!(table.version().await.unwrap(), 1);
}
