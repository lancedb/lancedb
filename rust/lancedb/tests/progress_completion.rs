// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Progress must report completion only after every writer has stopped, and the
//! terminal event must stay terminal.

use std::sync::{Arc, Mutex};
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

async fn fresh_table(name: &str) -> lancedb::Table {
    let db = connect("memory://").execute().await.unwrap();
    db.create_table(name, batch(0, 0)).execute().await.unwrap()
}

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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn done_is_emitted_once_after_the_last_writer() {
    let table = fresh_table("progress_done").await;
    let reader = SlowReader {
        schema: schema(),
        remaining: 12,
        next_start: 0,
        delay: Duration::from_millis(100),
    };

    let events: Arc<Mutex<Vec<(usize, bool, usize)>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = events.clone();
    let table_for_task = table.clone();
    let task = tokio::spawn(async move {
        table_for_task
            .add(Box::new(reader) as Box<dyn RecordBatchReader + Send>)
            .write_parallelism(2)
            .progress(move |progress| {
                sink.lock().unwrap().push((
                    progress.output_rows(),
                    progress.done(),
                    progress.active_tasks(),
                ));
            })
            .execute()
            .await
    });

    // Cancel while writers are still active.
    tokio::time::sleep(Duration::from_millis(300)).await;
    task.abort();
    let _ = task.await;

    // Let every writer drain and the terminal callback fire.
    tokio::time::sleep(Duration::from_secs(3)).await;

    let seen = events.lock().unwrap().clone();
    assert!(
        !seen.iter().any(|(_, done, active)| *done && *active > 0),
        "done must not be reported while writers are still active: {seen:?}"
    );

    let done_events = seen.iter().filter(|(_, done, _)| *done).count();
    assert_eq!(
        done_events, 1,
        "the terminal callback must fire exactly once: {seen:?}"
    );
    assert!(
        seen.last().map(|(_, done, _)| *done).unwrap_or(false),
        "done must be the last progress event: {seen:?}"
    );
    assert_eq!(
        seen.last()
            .map(|(_, _, active)| *active)
            .unwrap_or(usize::MAX),
        0,
        "the terminal event must report no active writers"
    );
}
