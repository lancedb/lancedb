// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! `write_parallelism` is a resource knob: each partition owns writer state and
//! buffers, so the value must be bounded.

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use lancedb::connect;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn batch(rows: i64) -> RecordBatch {
    let ids: Vec<i64> = (0..rows).collect();
    RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(ids))]).unwrap()
}

async fn fresh_table(name: &str) -> lancedb::Table {
    let db = connect("memory://").execute().await.unwrap();
    db.create_table(name, batch(0)).execute().await.unwrap()
}

#[tokio::test]
async fn zero_parallelism_is_rejected() {
    let table = fresh_table("parallelism_zero").await;
    let error = table
        .add(batch(10))
        .write_parallelism(0)
        .execute()
        .await
        .expect_err("zero partitions cannot write anything");

    let message = error.to_string();
    assert!(
        message.contains("write_parallelism must be between 1 and"),
        "the error must name the accepted range, got: {message}"
    );
}

#[tokio::test]
async fn oversized_parallelism_is_rejected() {
    let table = fresh_table("parallelism_oversized").await;
    let error = table
        .add(batch(10))
        .write_parallelism(256)
        .execute()
        .await
        .expect_err("an unbounded partition count is a resource-exhaustion entry point");

    let message = error.to_string();
    assert!(
        message.contains("write_parallelism must be between 1 and"),
        "the error must name the accepted range, got: {message}"
    );
    assert_eq!(
        table.count_rows(None).await.unwrap(),
        0,
        "a rejected configuration must not write anything"
    );
}
