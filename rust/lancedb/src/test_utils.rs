// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

pub mod connection;
pub mod datagen;
pub mod embeddings;

use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, RecordBatch};

use crate::ipc::{batches_to_ipc_file, ipc_file_to_batches};

/// 1.6 MB in 16 batches of 100 columns, read back from Arrow IPC as the
/// Node.js client sends them: all columns of a batch share one allocation.
pub fn wide_ipc_batches() -> Vec<RecordBatch> {
    let batch = RecordBatch::try_from_iter((0..100_i32).map(|i| {
        let column: ArrayRef = Arc::new(Float64Array::from(vec![f64::from(i); 128]));
        (format!("c{i}"), column)
    }))
    .unwrap();
    let file = batches_to_ipc_file(&vec![batch; 16]).unwrap();
    ipc_file_to_batches(file)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[derive(Debug)]
pub struct TestCustomError;

impl std::fmt::Display for TestCustomError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "TestCustomError occurred")
    }
}

impl std::error::Error for TestCustomError {}
