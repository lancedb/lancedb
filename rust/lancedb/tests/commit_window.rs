// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Commit-window semantics.
//!
//! A write that is cancelled while its commit is in flight cannot be reported
//! as "nothing happened": if the commit reached storage, the write happened.
//! These tests pin both ends of that window.
//!
//! Requires `--features test-fixtures`, which compiles the commit barrier used
//! to stop a write exactly at the commit boundary.

#![cfg(feature = "test-fixtures")]

use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use futures::FutureExt;
use futures::future::BoxFuture;
use lancedb::table::datafusion::insert::commit_hook::{self, CommitHook};
use lancedb::table::{ColumnAlteration, FieldMetadataUpdate, MetadataUpdate, NewColumnTransform};
use lancedb::{Table, connect};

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

/// Cancel right after the commit returned: the data is durable, so the caller
/// sees a cancellation but the write must nevertheless be visible.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_after_commit_keeps_the_write_visible() {
    let table = fresh_table("cancel_after_commit").await;
    let base_version = table.version().await.unwrap();
    let table_uri = table.uri().await.unwrap();

    let hook = CommitHook::new();
    commit_hook::install(&table_uri, hook.clone());

    let reader = SlowReader {
        schema: schema(),
        remaining: 4,
        next_start: 0,
        delay: Duration::from_millis(20),
    };
    let table_for_task = table.clone();
    let task = tokio::spawn(async move {
        table_for_task
            .add(Box::new(reader) as Box<dyn RecordBatchReader + Send>)
            .write_parallelism(2)
            .execute()
            .await
    });

    hook.before_reached.acquire().await.unwrap().forget();
    hook.before_gate.add_permits(1);
    hook.commit_before_update_gate.add_permits(1);
    hook.after_reached.acquire().await.unwrap().forget();
    task.abort();
    let _ = task.await;
    commit_hook::clear(&table_uri);
    hook.after_gate.add_permits(1);

    tokio::time::sleep(Duration::from_millis(500)).await;

    assert_eq!(
        table.count_rows(None).await.unwrap(),
        40_000,
        "a commit that reached storage must be visible"
    );
    assert_eq!(
        table.version().await.unwrap(),
        base_version + 1,
        "the version must advance exactly once"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancellation_defers_progress_completion_until_commit_update_finishes() {
    let table = fresh_table("progress_commit_window").await;
    let table_uri = table.uri().await.unwrap();
    let hook = CommitHook::new();
    commit_hook::install(&table_uri, hook.clone());
    let partition_zero_dropped = hook.partition_dropped_signal(0);
    let partition_one_dropped = hook.partition_dropped_signal(1);

    let (done, mut events) = tokio::sync::mpsc::unbounded_channel();
    let table_for_task = table.clone();
    let task = tokio::spawn(async move {
        table_for_task
            .add(batch(0, 10_000))
            .progress(move |progress| {
                if progress.done() {
                    done.send(progress.active_tasks()).unwrap();
                }
            })
            .write_parallelism(2)
            .execute()
            .await
    });

    hook.before_gate.add_permits(1);
    tokio::time::timeout(
        Duration::from_secs(5),
        hook.commit_before_update_reached.acquire(),
    )
    .await
    .expect("commit did not reach the update window")
    .unwrap()
    .forget();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(5), async {
        partition_zero_dropped.acquire().await.unwrap().forget();
        partition_one_dropped.acquire().await.unwrap().forget();
    })
    .await
    .expect("partition tasks did not drop after cancellation");
    assert!(
        matches!(
            events.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ),
        "cancellation must not emit done while commit update is blocked"
    );
    hook.after_gate.add_permits(1);
    hook.commit_before_update_gate.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), async {
        assert_eq!(events.recv().await, Some(0));
        assert_eq!(table.version().await.unwrap(), 2);
        assert_eq!(events.recv().await, None, "duplicate terminal callback");
    })
    .await
    .expect("progress callback did not finish");
    commit_hook::clear(&table_uri);
}

/// Cancel between the commit and the handle update.
///
/// The commit task is detached from the caller's future, so the table handle
/// the caller holds must converge to the committed state instead of staying at
/// the previous version.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_between_commit_and_update_converges() {
    let dir = std::env::temp_dir().join(format!("lancedb-commit-window-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let uri = dir.to_string_lossy().to_string();

    let db = connect(&uri).execute().await.unwrap();
    let table = db
        .create_table("commit_window", empty_batch())
        .execute()
        .await
        .unwrap();
    let base_version = table.version().await.unwrap();
    let table_uri = table.uri().await.unwrap();

    let hook = CommitHook::new();
    commit_hook::install(&table_uri, hook.clone());

    let reader = SlowReader {
        schema: schema(),
        remaining: 4,
        next_start: 0,
        delay: Duration::from_millis(20),
    };
    let table_for_task = table.clone();
    let task = tokio::spawn(async move {
        table_for_task
            .add(Box::new(reader) as Box<dyn RecordBatchReader + Send>)
            .write_parallelism(2)
            .execute()
            .await
    });

    hook.before_reached.acquire().await.unwrap().forget();
    hook.before_gate.add_permits(1);
    hook.commit_before_update_reached
        .acquire()
        .await
        .unwrap()
        .forget();
    task.abort();
    let _ = task.await;
    commit_hook::clear(&table_uri);
    hook.commit_before_update_gate.add_permits(1);

    tokio::time::sleep(Duration::from_millis(800)).await;

    assert_eq!(
        table.count_rows(None).await.unwrap(),
        40_000,
        "the commit must be visible through the caller's handle"
    );
    assert_eq!(table.version().await.unwrap(), base_version + 1);

    // An independent handle must observe the same state on storage.
    let db2 = connect(&uri).execute().await.unwrap();
    let fresh = db2.open_table("commit_window").execute().await.unwrap();
    assert_eq!(fresh.count_rows(None).await.unwrap(), 40_000);
    assert_eq!(fresh.version().await.unwrap(), base_version + 1);

    let _ = std::fs::remove_dir_all(&dir);
}

// The handle can move after a commit but before add returns its receipt.
#[rstest::rstest]
#[case::concurrent_append(false)]
#[case::concurrent_checkout(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn append_reports_its_own_commit_version(#[case] pin: bool) {
    let table = fresh_table(if pin { "receipt_pin" } else { "receipt_append" }).await;
    let base = table.version().await.unwrap();
    let uri = table.uri().await.unwrap();
    let hook = CommitHook::new();
    hook.before_gate.add_permits(1);
    hook.commit_before_update_gate.add_permits(1);
    commit_hook::install(&uri, hook.clone());

    let first_writer = table.clone();
    let first = tokio::spawn(async move { first_writer.add(batch(11, 1)).execute().await });
    tokio::time::timeout(Duration::from_secs(15), hook.after_reached.acquire())
        .await
        .expect("first append did not commit")
        .unwrap()
        .forget();
    commit_hook::clear(&uri);
    if pin {
        table.checkout(base).await.unwrap();
    } else {
        let second = table.add(batch(22, 1)).execute().await.unwrap();
        assert_eq!(second.version, base + 2);
    }
    hook.after_gate.add_permits(1);

    let receipt = first.await.unwrap().unwrap();
    assert_eq!(receipt.version, base + 1);
    assert_eq!(
        table.version().await.unwrap(),
        if pin { base } else { base + 2 }
    );
    table.checkout(receipt.version).await.unwrap();
    assert_eq!(table.count_rows(None).await.unwrap(), 1);
    assert_eq!(
        table.count_rows(Some("id = 11".to_owned())).await.unwrap(),
        1
    );
}

/// One write for each way to reach a covered commit. The table and schema
/// metadata updates take the same path as `Config`.
#[derive(Debug, Clone, Copy)]
enum Write {
    Config,
    FieldMetadata,
    PrimaryKey,
    AddNullColumn,
    AddMixedColumns,
    RenameColumn,
    DropColumn,
}

/// The future that runs `write` on `table`. It starts when it is first polled.
fn prepare(table: Table, write: Write) -> BoxFuture<'static, lancedb::Result<()>> {
    let note = Schema::new(vec![Field::new("note", DataType::Utf8, true)]);
    let note = NewColumnTransform::AllNulls(Arc::new(note));
    match write {
        Write::Config => async move {
            let owner = MetadataUpdate::new().set("owner", "search");
            table.update_config(owner).await.map(drop)
        }
        .boxed(),
        Write::PrimaryKey => async move { table.set_unenforced_primary_key(["id"]).await }.boxed(),
        Write::FieldMetadata => async move {
            let unit = FieldMetadataUpdate::new("value").set("unit", "ms");
            table.update_field_metadata(&[unit]).await.map(drop)
        }
        .boxed(),
        Write::AddNullColumn => {
            let add = table.add_columns().transform(note);
            async move { add.execute().await.map(drop) }.boxed()
        }
        Write::AddMixedColumns => {
            let doubled = vec![("doubled".to_string(), "id * 2".to_string())];
            let add = table
                .add_columns()
                .transform(NewColumnTransform::SqlExpressions(doubled))
                .transform(note);
            async move { add.execute().await.map(drop) }.boxed()
        }
        Write::RenameColumn => async move {
            let rename = ColumnAlteration::new("value".into()).rename("score".into());
            table.alter_columns(&[rename]).await.map(drop)
        }
        .boxed(),
        Write::DropColumn => async move { table.drop_columns(&["value"]).await.map(drop) }.boxed(),
    }
}

/// Cancel each write between its commit and the handle update, then check that
/// the handle still reaches the version a new handle sees.
#[rstest::rstest]
#[case::config(Write::Config)]
#[case::field_metadata(Write::FieldMetadata)]
#[case::primary_key(Write::PrimaryKey)]
#[case::add_null_column(Write::AddNullColumn)]
#[case::add_mixed_columns(Write::AddMixedColumns)]
#[case::rename_column(Write::RenameColumn)]
#[case::drop_column(Write::DropColumn)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_write_updates_handle(#[case] write: Write) {
    let dir = tempfile::tempdir().unwrap();
    let db = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let ids = Arc::new(Int64Array::from_iter_values(0..10));
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]);
    let rows = RecordBatch::try_new(Arc::new(schema), vec![ids.clone(), ids]).unwrap();
    let table = db
        .create_table("cancelled_write", rows)
        .execute()
        .await
        .unwrap();
    let base = table.version().await.unwrap();
    let uri = table.uri().await.unwrap();
    let hook = CommitHook::new();
    commit_hook::install(&uri, hook.clone());
    let limit = Duration::from_secs(15);

    let mut task = tokio::spawn(prepare(table.clone(), write));
    tokio::time::timeout(limit, async {
        tokio::select! {
            reached = hook.commit_before_update_reached.acquire() => reached.unwrap().forget(),
            result = &mut task => panic!("the write ended before the update window: {result:?}"),
        }
    })
    .await
    .expect("the write did not reach the update window");
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());

    hook.commit_before_update_gate.add_permits(1);
    // If the update was cancelled too, this times out and the last assertion
    // reports the stale version.
    let _ = tokio::time::timeout(limit, hook.after_reached.acquire()).await;
    hook.after_gate.add_permits(1);
    commit_hook::clear(&uri);

    let fresh = db.open_table("cancelled_write").execute().await.unwrap();
    let committed = fresh.version().await.unwrap();
    assert!(committed > base, "the write must have committed");
    assert_eq!(
        table.version().await.unwrap(),
        committed,
        "the handle must reach the version its own write committed"
    );
}
