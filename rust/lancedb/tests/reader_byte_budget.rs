// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! The blocking-reader bridge must bound buffered bytes, not just the number of
//! queued batches.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arrow_array::{Float64Array, RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use futures::StreamExt;
use lancedb::data::scannable::{RecordBatchReaderScannable, Scannable};

/// Yields the same (cheaply cloned) batch `remaining` times and counts how many
/// it has produced.
struct BigReader {
    schema: SchemaRef,
    remaining: usize,
    produced: Arc<AtomicUsize>,
    template: RecordBatch,
}

impl Iterator for BigReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        self.produced.fetch_add(1, Ordering::SeqCst);
        Some(Ok(self.template.clone()))
    }
}

impl RecordBatchReader for BigReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reader_buffer_is_bounded_by_bytes() {
    // ~40 MiB per batch: two of them exceed the 64 MiB budget, so the byte
    // budget (not the batch-count cap of 2) is what bounds the producer.
    let rows = 5_000_000usize;
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Float64, false)]));
    let template = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Float64Array::from(vec![1.0; rows]))],
    )
    .unwrap();

    let produced = Arc::new(AtomicUsize::new(0));
    let reader: Box<dyn RecordBatchReader + Send> = Box::new(BigReader {
        schema,
        remaining: 12,
        produced: produced.clone(),
        template,
    });
    let mut scannable = RecordBatchReaderScannable::new(reader);
    let mut stream = scannable.scan_as_stream();

    let mut consumed = 0usize;
    let mut max_gap = 0usize;
    while let Some(item) = stream.next().await {
        item.unwrap();
        consumed += 1;
        max_gap = max_gap.max(produced.load(Ordering::SeqCst).saturating_sub(consumed));
        // Slow consumer: give the producer a chance to run ahead.
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert_eq!(consumed, 12, "every batch must be delivered");
    assert_eq!(produced.load(Ordering::SeqCst), 12);
    // With 40 MiB batches and a 64 MiB budget only one batch can sit in the
    // bridge, so the producer may be at most one batch ahead of the consumer
    // (plus the one it is handing over). A count-only cap of 2 allows 3.
    assert!(
        max_gap <= 2,
        "the byte budget did not bound the producer: gap {max_gap}"
    );
}
