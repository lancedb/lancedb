// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! A write that loses to another handle's earlier commit reports a retryable
//! conflict. It leaves the handle where it was, so the error has to say how to
//! move it.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use arrow_schema::DataType;
use lance::dataset::NewColumnTransform;

use crate::table::ColumnAlteration;
use crate::table::optimize::{CompactionOptions, OptimizeAction};
use crate::{Error, Result, Table, connect};

pub fn rows(ids: [i32; 3]) -> RecordBatch {
    let column = Arc::new(Int32Array::from(ids.to_vec())) as ArrayRef;
    RecordBatch::try_from_iter_with_nullable(["id", "a"].map(|name| (name, column.clone(), true)))
        .unwrap()
}

/// Two handles with default consistency on a table of two fragments, both at
/// version 2.
async fn two_handles() -> (tempfile::TempDir, Table, Table) {
    let dir = tempfile::tempdir().unwrap();
    let conn = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let table = conn
        .create_table("t", rows([0, 1, 2]))
        .execute()
        .await
        .unwrap();
    table.add(rows([3, 4, 5])).execute().await.unwrap();
    let other = conn.open_table("t").execute().await.unwrap();
    (dir, table, other)
}

/// The write lost to version 3 and `table` still reads version 2.
async fn assert_stale<T: std::fmt::Debug>(table: &Table, result: Result<T>) {
    let error = result.unwrap_err();
    assert!(
        matches!(
            &error,
            Error::Lance { source } if matches!(
                source.find_root(),
                lance::Error::RetryableCommitConflict { version: 3, .. }
            )
        ),
        "{error:?}"
    );
    let message = error.to_string();
    assert!(message.contains("checkout_latest()"), "{message}");
    assert!(message.contains("checkoutLatest()"), "{message}");
    assert!(
        message.contains("compute again any input that you read from the table"),
        "{message}"
    );
    assert_eq!(table.version().await.unwrap(), 2);
    assert_eq!(table.count_rows(None).await.unwrap(), 6);
}

async fn compact(table: &Table) -> Result<()> {
    table
        .optimize(OptimizeAction::Compact {
            options: CompactionOptions::default(),
            remap_options: None,
        })
        .await
        .map(|_| ())
}

async fn add_doubled(table: &Table) -> Result<()> {
    table
        .add_columns()
        .transform(NewColumnTransform::SqlExpressions(vec![(
            "doubled".to_string(),
            "id * 2".to_string(),
        )]))
        .execute()
        .await
        .map(|_| ())
}

/// Appends rebase over most commits, but not over a cast: the new files hold
/// the column's old field id.
#[tokio::test]
async fn test_add_conflicts_until_checkout_latest() {
    let (_dir, table, other) = two_handles().await;
    other
        .alter_columns(&[ColumnAlteration::new("a".to_string()).cast_to(DataType::Int64)])
        .await
        .unwrap();

    for _ in 0..2 {
        assert_stale(&table, table.add(rows([6, 7, 8])).execute().await).await;
    }
    table.checkout_latest().await.unwrap();
    table.add(rows([6, 7, 8])).execute().await.unwrap();

    assert_eq!(table.count_rows(None).await.unwrap(), 9);
}

#[tokio::test]
async fn test_add_columns_conflicts_until_checkout_latest() {
    let (_dir, table, other) = two_handles().await;
    other.add(rows([6, 7, 8])).execute().await.unwrap();

    for _ in 0..2 {
        assert_stale(&table, add_doubled(&table).await).await;
    }
    table.checkout_latest().await.unwrap();
    add_doubled(&table).await.unwrap();

    let filled = table.count_rows(Some("doubled = id * 2".to_string())).await;
    assert_eq!(filled.unwrap(), 9);
}

#[tokio::test]
async fn test_compact_conflicts_until_checkout_latest() {
    let (_dir, table, other) = two_handles().await;
    other.delete("id = 1").await.unwrap();

    for _ in 0..2 {
        assert_stale(&table, compact(&table).await).await;
    }
    table.checkout_latest().await.unwrap();
    compact(&table).await.unwrap();

    assert_eq!(table.count_rows(None).await.unwrap(), 5);
}
