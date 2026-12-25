// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! A write that loses to another handle's earlier commit reports a retryable
//! conflict. With default consistency nothing else refreshes the handle, so
//! the retry only works if the conflict itself did.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, Int32Array, RecordBatch, RecordBatchIterator};
use arrow_schema::{DataType, Field, Schema};
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use lance::dataset::NewColumnTransform;

use crate::index::Index;
use crate::index::scalar::BTreeIndexBuilder;
use crate::table::ColumnAlteration;
use crate::table::optimize::{CompactionOptions, OptimizeAction};
use crate::{Error, Result, Table, connect};

fn rows(ids: [i32; 3]) -> RecordBatch {
    let column = Arc::new(Int32Array::from(ids.to_vec())) as ArrayRef;
    RecordBatch::try_from_iter_with_nullable(
        ["id", "a", "b"].map(|name| (name, column.clone(), true)),
    )
    .unwrap()
}

/// Two handles with default consistency on a table of two fragments, both at
/// version 2.
async fn two_handles() -> (tempfile::TempDir, Table, Table) {
    two_handles_with(None).await
}

async fn two_handles_with(
    read_consistency_interval: Option<Duration>,
) -> (tempfile::TempDir, Table, Table) {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = connect(dir.path().to_str().unwrap());
    if let Some(interval) = read_consistency_interval {
        conn = conn.read_consistency_interval(interval);
    }
    let conn = conn.execute().await.unwrap();
    let table = conn
        .create_table("t", rows([0, 1, 2]))
        .execute()
        .await
        .unwrap();
    table.add(rows([3, 4, 5])).execute().await.unwrap();
    let other = conn.open_table("t").execute().await.unwrap();
    assert_eq!(table.version().await.unwrap(), 2);
    assert_eq!(other.version().await.unwrap(), 2);
    (dir, table, other)
}

/// The version of the commit that a retryable conflict lost to.
#[track_caller]
fn conflict_version<T: std::fmt::Debug>(result: Result<T>) -> u64 {
    let error = result.unwrap_err();
    if let Error::Lance { source } = &error
        && let lance::Error::RetryableCommitConflict { version, .. } = source.find_root()
    {
        return *version;
    }
    panic!("expected a retryable commit conflict, got {error:?}");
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

async fn index_id(table: &Table) -> Result<()> {
    table
        .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
        .execute()
        .await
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

async fn column_names(table: &Table) -> Vec<String> {
    let schema = table.schema().await.unwrap();
    schema.fields().iter().map(|f| f.name().clone()).collect()
}

#[tokio::test]
async fn test_retry_compact_after_conflict() {
    let (_dir, table, other) = two_handles().await;
    other.delete("id = 1").await.unwrap();

    assert_eq!(conflict_version(compact(&table).await), 3);
    compact(&table).await.unwrap();

    let dataset = table.dataset().unwrap().get().await.unwrap();
    assert_eq!(dataset.count_fragments(), 1);
    assert_eq!(table.count_rows(None).await.unwrap(), 5);
}

#[tokio::test]
async fn test_retry_optimize_indices_after_conflict() {
    let (_dir, table, other) = two_handles().await;
    index_id(&table).await.unwrap();
    table.add(rows([6, 7, 8])).execute().await.unwrap();
    other.checkout_latest().await.unwrap();
    other
        .optimize(OptimizeAction::Index(Default::default()))
        .await
        .unwrap();
    // Leaves work for the retry.
    other.add(rows([9, 10, 11])).execute().await.unwrap();

    let optimize = || table.optimize(OptimizeAction::Index(Default::default()));
    conflict_version(optimize().await);
    optimize().await.unwrap();

    let stats = table.index_stats("id_idx").await.unwrap().unwrap();
    assert_eq!(stats.num_indexed_rows, 12);
    assert_eq!(stats.num_unindexed_rows, 0);
}

#[tokio::test]
async fn test_retry_create_index_after_conflict() {
    let (_dir, table, other) = two_handles().await;
    compact(&other).await.unwrap();

    conflict_version(index_id(&table).await);
    index_id(&table).await.unwrap();

    let stats = table.index_stats("id_idx").await.unwrap().unwrap();
    assert_eq!(stats.num_indexed_rows, 6);
}

#[tokio::test]
async fn test_retry_drop_index_after_conflict() {
    let (_dir, table, other) = two_handles().await;
    index_id(&table).await.unwrap();
    other.checkout_latest().await.unwrap();
    // Rebuilding the index replaces the segment that `table` knows.
    index_id(&other).await.unwrap();

    conflict_version(table.drop_index("id_idx").await);
    table.drop_index("id_idx").await.unwrap();

    assert!(table.list_indices().await.unwrap().is_empty());
}

#[tokio::test]
async fn test_retry_add_columns_after_conflict() {
    let (_dir, table, other) = two_handles().await;
    other.add(rows([6, 7, 8])).execute().await.unwrap();

    assert_eq!(conflict_version(add_doubled(&table).await), 3);
    add_doubled(&table).await.unwrap();

    // The rows the other handle added get values too.
    let filled = table.count_rows(Some("doubled = id * 2".to_string())).await;
    assert_eq!(filled.unwrap(), 9);
}

#[tokio::test]
async fn test_retry_alter_columns_after_conflict() {
    // A rename only commits metadata; a cast rewrites the column first.
    for alteration in [
        ColumnAlteration::new("a".to_string()).rename("renamed".to_string()),
        ColumnAlteration::new("a".to_string()).cast_to(DataType::Int64),
    ] {
        let (_dir, table, other) = two_handles().await;
        add_doubled(&other).await.unwrap();

        let alterations = [alteration];
        conflict_version(table.alter_columns(&alterations).await);
        table.alter_columns(&alterations).await.unwrap();

        let names = column_names(&table).await;
        assert!(names.contains(&"doubled".to_string()), "{names:?}");
    }
}

#[tokio::test]
async fn test_retry_drop_columns_after_conflict() {
    let (_dir, table, other) = two_handles().await;
    other.drop_columns(&["a"]).await.unwrap();

    conflict_version(table.drop_columns(&["b"]).await);
    table.drop_columns(&["b"]).await.unwrap();

    assert_eq!(column_names(&table).await, ["id"]);
}

/// Appends rebase over most commits, but not over a cast: the new files hold
/// the column's old field id.
#[tokio::test]
async fn test_retry_add_after_conflict() {
    let (_dir, table, other) = two_handles().await;
    other
        .alter_columns(&[ColumnAlteration::new("a".to_string()).cast_to(DataType::Int64)])
        .await
        .unwrap();

    conflict_version(table.add(rows([6, 7, 8])).execute().await);
    table.add(rows([6, 7, 8])).execute().await.unwrap();

    let written = table.count_rows(Some("a >= 6".to_string())).await.unwrap();
    assert_eq!(written, 3);
}

#[tokio::test]
async fn test_retry_merge_after_conflict() {
    let (_dir, table, other) = two_handles().await;
    other.add(rows([6, 7, 8])).execute().await.unwrap();

    let mut native = table.as_native().unwrap().clone();
    let batch = RecordBatch::try_from_iter_with_nullable(["id", "c"].map(|name| {
        let column = Arc::new(Int32Array::from_iter_values(0..9)) as ArrayRef;
        (name, column, true)
    }))
    .unwrap();
    let reader = || RecordBatchIterator::new([Ok(batch.clone())], batch.schema());
    assert_eq!(
        conflict_version(native.merge(reader(), "id", "id").await),
        3
    );
    native.merge(reader(), "id", "id").await.unwrap();

    let filled = table.count_rows(Some("c = id".to_string())).await.unwrap();
    assert_eq!(filled, 9);
}

/// A handle with a read consistency interval also caches its version, until the
/// interval ends.
#[tokio::test]
async fn test_retry_within_the_read_consistency_interval() {
    let (_dir, table, other) = two_handles_with(Some(Duration::from_secs(3600))).await;
    other.add(rows([6, 7, 8])).execute().await.unwrap();

    assert_eq!(conflict_version(add_doubled(&table).await), 3);
    add_doubled(&table).await.unwrap();

    assert_eq!(table.count_rows(None).await.unwrap(), 9);
}

#[tokio::test]
#[cfg_attr(
    not(feature = "experimental-functions"),
    ignore = "requires experimental-functions"
)]
async fn test_retry_refresh_column_after_conflict() {
    let (_dir, table, other) = two_handles().await;
    table
        .add_columns()
        .computed("doubled", "id * 2")
        .execute()
        .await
        .unwrap();
    other.checkout_latest().await.unwrap();
    compact(&other).await.unwrap();

    conflict_version(table.refresh_column("doubled").await);
    let refreshed = table.refresh_column("doubled").await.unwrap();
    assert_eq!(refreshed.rows_filled, 6);
}

/// Every conflict moves the handle, so a writer that commits between the
/// failure and the retry costs one more retry and no more.
#[tokio::test]
async fn test_retry_after_another_commit_conflicts_with_that_commit() {
    let (_dir, table, other) = two_handles().await;
    other.add(rows([6, 7, 8])).execute().await.unwrap();
    assert_eq!(conflict_version(add_doubled(&table).await), 3);

    other.add(rows([9, 10, 11])).execute().await.unwrap();
    assert_eq!(conflict_version(add_doubled(&table).await), 4);

    add_doubled(&table).await.unwrap();
    assert_eq!(table.version().await.unwrap(), 5);
    assert_eq!(table.count_rows(None).await.unwrap(), 12);
}

#[tokio::test]
async fn test_retry_on_a_branch_stays_on_the_branch() {
    let (_dir, main, _) = two_handles().await;
    let table = main.create_branch("exp", 2u64).await.unwrap();
    let other = main.checkout_branch("exp", None).await.unwrap();
    other.add(rows([6, 7, 8])).execute().await.unwrap();
    // Newer than the branch, so a reload that followed main would show it.
    main.delete("id >= 0").await.unwrap();

    conflict_version(add_doubled(&table).await);
    add_doubled(&table).await.unwrap();

    assert_eq!(table.current_branch().as_deref(), Some("exp"));
    assert_eq!(table.count_rows(None).await.unwrap(), 9);
    main.checkout_latest().await.unwrap();
    assert_eq!(column_names(&main).await, ["id", "a", "b"]);
}

/// A checkout that lands while the write runs wins over the reload.
#[tokio::test]
async fn test_conflict_does_not_move_a_pinned_handle() {
    let (_dir, table, other) = two_handles().await;
    other.add(rows([6, 7, 8])).execute().await.unwrap();

    let schema = Arc::new(Schema::new(vec![Field::new("c", DataType::Int32, true)]));
    let values = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int32Array::from_iter_values(0..6))],
    )
    .unwrap();
    let pinned = table.clone();
    let stream = futures::stream::once(async move {
        pinned.checkout(1).await.unwrap();
        Ok(values)
    });
    let result = table
        .add_columns()
        .transform(NewColumnTransform::Stream(Box::pin(
            RecordBatchStreamAdapter::new(schema, stream),
        )))
        .execute()
        .await;

    assert_eq!(conflict_version(result), 3);
    assert_eq!(table.version().await.unwrap(), 1);
    let error = compact(&table).await.unwrap_err();
    assert!(
        matches!(&error, Error::InvalidInput { message } if message.contains("checked out")),
        "{error:?}"
    );
}
