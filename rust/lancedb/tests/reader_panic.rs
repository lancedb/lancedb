// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! A panic inside a `RecordBatchReader` must fail the write instead of
//! looking like a clean end of stream.

use std::sync::Arc;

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

/// Yields one batch, then panics.
struct PanicReader {
    schema: SchemaRef,
    first: Option<RecordBatch>,
}

impl Iterator for PanicReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.first.take() {
            Some(batch) => Some(Ok(batch)),
            None => panic!("intentional reader panic"),
        }
    }
}

impl RecordBatchReader for PanicReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reader_panic_fails_the_write() {
    let table = fresh_table("reader_panic").await;

    let reader = PanicReader {
        schema: schema(),
        first: Some(batch(0, 100)),
    };
    let result = table
        .add(Box::new(reader) as Box<dyn RecordBatchReader + Send>)
        .execute()
        .await;

    assert!(
        result.is_err(),
        "a panicking reader must not be reported as a successful write"
    );
    assert_eq!(
        table.count_rows(None).await.unwrap(),
        0,
        "the partial input must not be committed"
    );
    assert_eq!(table.version().await.unwrap(), 1, "no new version expected");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reader_panic_fails_merge_insert() {
    let table = fresh_table("reader_panic_merge").await;

    let reader = PanicReader {
        schema: schema(),
        first: Some(batch(0, 100)),
    };
    let mut merge = table.merge_insert(&["id"]);
    merge.when_not_matched_insert_all();
    let result = merge
        .execute(Box::new(reader) as Box<dyn RecordBatchReader + Send>)
        .await;

    assert!(
        result.is_err(),
        "merge_insert shares the same reader bridge and must fail too"
    );
    assert_eq!(table.count_rows(None).await.unwrap(), 0);
    assert_eq!(table.version().await.unwrap(), 1);
}
