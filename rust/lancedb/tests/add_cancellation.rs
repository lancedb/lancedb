// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Cancelling or failing an `add` must not let the remaining write tasks run to
//! completion in the background.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use lancedb::connect;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn batch(start: i64, rows: i64) -> RecordBatch {
    let ids: Vec<i64> = (start..start + rows).collect();
    RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(ids))]).unwrap()
}

fn empty_batch() -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![Arc::new(Int64Array::from(Vec::<i64>::new()))],
    )
    .unwrap()
}

async fn fresh_table(name: &str) -> lancedb::Table {
    let db = connect("memory://").execute().await.unwrap();
    db.create_table(name, empty_batch())
        .execute()
        .await
        .unwrap()
}

/// Sleeps before every batch so a cancel can land while partitions are writing.
struct SlowReader {
    schema: SchemaRef,
    remaining: usize,
    next_start: i64,
    delay: Duration,
}

impl Iterator for SlowReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        std::thread::sleep(self.delay);
        self.remaining -= 1;
        let batch = batch(self.next_start, 10_000);
        self.next_start += 10_000;
        Some(Ok(batch))
    }
}

impl RecordBatchReader for SlowReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

/// Yields `good_batches` batches, then reports an error.
struct FailingReader {
    schema: SchemaRef,
    remaining: usize,
    next_start: i64,
}

impl Iterator for FailingReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return Some(Err(ArrowError::ExternalError(Box::new(
                std::io::Error::other("intentional reader error"),
            ))));
        }
        self.remaining -= 1;
        let batch = batch(self.next_start, 10_000);
        self.next_start += 10_000;
        Some(Ok(batch))
    }
}

impl RecordBatchReader for FailingReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_aborts_pending_partition_writes() {
    let table = fresh_table("cancel_add").await;
    let reader = SlowReader {
        schema: schema(),
        remaining: 4,
        next_start: 0,
        delay: Duration::from_millis(50),
    };
    let table_for_task = table.clone();
    let task = tokio::spawn(async move {
        table_for_task
            .add(Box::new(reader) as Box<dyn RecordBatchReader + Send>)
            .write_parallelism(2)
            .execute()
            .await
    });

    tokio::time::sleep(Duration::from_millis(120)).await;
    task.abort();
    let _ = task.await;

    // Give detached tasks time to finish and commit if they were not aborted.
    tokio::time::sleep(Duration::from_millis(800)).await;

    assert_eq!(
        table.count_rows(None).await.unwrap(),
        0,
        "a cancelled add must not commit rows in the background"
    );
    assert_eq!(
        table.version().await.unwrap(),
        1,
        "a cancelled add must not create a new version"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partition_error_aborts_the_other_partitions() {
    let table = fresh_table("partition_error").await;

    let reader = FailingReader {
        schema: schema(),
        remaining: 4,
        next_start: 0,
    };
    let result = table
        .add(Box::new(reader) as Box<dyn RecordBatchReader + Send>)
        .write_parallelism(2)
        .execute()
        .await;

    assert!(result.is_err(), "a failed partition must fail the add");
    assert_eq!(
        table.count_rows(None).await.unwrap(),
        0,
        "a failed add must not commit the partitions that succeeded"
    );
    assert_eq!(table.version().await.unwrap(), 1);
}
