// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{
    Int32Array, RecordBatch, StringArray, StructArray, cast::AsArray, record_batch,
    types::Int32Type,
};
use arrow_schema::{DataType, Field, Fields, Schema};
use futures::{TryStreamExt, stream};
use lancedb::arrow::{SendableRecordBatchStream, SimpleRecordBatchStream};
use lancedb::query::ExecutableQuery;
use lancedb::table::AddDataMode;
use lancedb::{Table, connect};
use tempfile::TempDir;

fn row(id: i32) -> RecordBatch {
    record_batch!(("id", Int32, [id])).unwrap()
}

async fn new_table() -> (TempDir, Table) {
    let dir = tempfile::tempdir().unwrap();
    let db = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let table = db.create_table("items", row(1)).execute().await.unwrap();
    (dir, table)
}

async fn reopen(dir: &TempDir) -> Table {
    let db = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    db.open_table("items").execute().await.unwrap()
}

fn data_files(dir: &Path) -> HashSet<PathBuf> {
    std::fs::read_dir(dir.join("items.lance").join("data"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_file() && path.extension().is_some_and(|ext| ext == "lance"))
        .collect()
}

async fn ids(table: &Table) -> Vec<i32> {
    let batches: Vec<RecordBatch> = table
        .query()
        .execute()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut ids: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<Int32Type>()
                .values()
                .iter()
                .copied()
        })
        .collect();
    ids.sort_unstable();
    ids
}

#[tokio::test]
async fn staged_append_is_resumable_and_rebases_with_one_version() {
    let (dir, driver) = new_table().await;
    let id = driver
        .begin_write(AddDataMode::Append)
        .await
        .unwrap()
        .id()
        .to_owned();
    let worker_table = reopen(&dir).await;
    let write = worker_table.open_write(&id).await.unwrap();
    let data = record_batch!(("id", Int16, [2])).unwrap();
    for _ in 0..2 {
        write
            .add(data.clone())
            .idempotency_key("partition-a")
            .execute()
            .await
            .unwrap();
    }
    drop(write);
    reopen(&dir)
        .await
        .open_write(&id)
        .await
        .unwrap()
        .add(row(3))
        .execute()
        .await
        .unwrap();
    assert_eq!(ids(&reopen(&dir).await).await, [1]);
    assert_eq!(driver.add(row(4)).execute().await.unwrap().version, 2);

    let committer = reopen(&dir).await;
    let result = committer
        .open_write(&id)
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    assert_eq!(result.version, 3);
    assert_eq!(ids(&committer).await, [1, 2, 3, 4]);
    assert_eq!(committer.list_versions().await.unwrap().len(), 3);
    assert_eq!(data_files(dir.path()).len(), 4);
}

#[tokio::test]
async fn staged_overwrite_validates_parts_and_publishes_only_at_commit() {
    let (dir, table) = new_table().await;
    let write = table.begin_write(AddDataMode::Overwrite).await.unwrap();
    let first = record_batch!(("text", Utf8, ["a"])).unwrap();
    write.add(first.clone()).execute().await.unwrap();
    write
        .add(row(2))
        .idempotency_key("b")
        .execute()
        .await
        .unwrap();
    assert_eq!(ids(&reopen(&dir).await).await, [1]);
    let err = write.commit().await.unwrap_err();
    assert!(err.to_string().contains("identical schemas"), "{err}");
    write
        .add(record_batch!(("text", Utf8, ["b"])).unwrap())
        .idempotency_key("b")
        .execute()
        .await
        .unwrap();
    assert_eq!(write.commit().await.unwrap().version, 2);
    assert_eq!(table.schema().await.unwrap(), first.schema());
    assert_eq!(table.count_rows(None).await.unwrap(), 2);

    let conflict = table.begin_write(AddDataMode::Overwrite).await.unwrap();
    conflict.add(row(9)).execute().await.unwrap();
    table.add(first).execute().await.unwrap();
    let err = conflict.commit().await.unwrap_err();
    assert!(
        err.to_string().contains("advanced from version 2 to 3"),
        "{err}"
    );
    conflict.abort().await.unwrap();
    assert_eq!(table.version().await.unwrap(), 3);
}

#[rstest::rstest]
#[case::schema("other", "label", "nested")]
#[case::field("keep-✓", "other", "nested")]
#[case::nested_field("keep-✓", "label", "other")]
#[tokio::test]
async fn staged_overwrite_round_trips_metadata_across_reopened_handles(
    #[case] schema_value: &str,
    #[case] field_value: &str,
    #[case] nested_value: &str,
) {
    let batch = |id, schema_value: &str, field_value: &str, nested_value: &str| {
        let children = Fields::from(vec![
            Field::new("label", DataType::Utf8, true)
                .with_metadata(HashMap::from([("child".into(), nested_value.into())])),
        ]);
        let info = StructArray::new(
            children.clone(),
            vec![Arc::new(StringArray::from(vec!["item"]))],
            None,
        );
        let schema = Schema::new_with_metadata(
            vec![
                Field::new("id", DataType::Int32, true),
                Field::new("info", DataType::Struct(children), true)
                    .with_metadata(HashMap::from([("field".into(), field_value.into())])),
            ],
            HashMap::from([
                ("application".into(), schema_value.into()),
                ("embedding_functions".into(), "[]".into()),
                (
                    "lancedb::column_definitions".into(),
                    r#"[{"kind":"Physical"},{"kind":"Physical"}]"#.into(),
                ),
            ]),
        );
        RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(Int32Array::from(vec![id])), Arc::new(info)],
        )
        .unwrap()
    };

    let (dir, table) = new_table().await;
    let original = batch(1, "original", "label", "nested");
    table
        .add(original.clone())
        .mode(AddDataMode::Overwrite)
        .execute()
        .await
        .unwrap();
    assert_eq!(
        reopen(&dir).await.schema().await.unwrap(),
        original.schema()
    );

    let first = batch(2, "keep-✓", "label", "nested");
    let id = table
        .begin_write(AddDataMode::Overwrite)
        .await
        .unwrap()
        .id()
        .to_owned();
    reopen(&dir)
        .await
        .open_write(&id)
        .await
        .unwrap()
        .add(first.clone())
        .execute()
        .await
        .unwrap();
    let worker = reopen(&dir).await.open_write(&id).await.unwrap();
    worker
        .add(batch(3, schema_value, field_value, nested_value))
        .idempotency_key("second-part")
        .execute()
        .await
        .unwrap();
    let committer = reopen(&dir).await.open_write(&id).await.unwrap();
    let error = committer.commit().await.unwrap_err();
    assert!(error.to_string().contains("identical schemas"), "{error}");
    let before_commit = reopen(&dir).await;
    assert_eq!(before_commit.version().await.unwrap(), 2);
    assert_eq!(ids(&before_commit).await, [1]);
    assert_eq!(before_commit.schema().await.unwrap(), original.schema());

    worker
        .add(batch(4, "keep-✓", "label", "nested"))
        .idempotency_key("second-part")
        .execute()
        .await
        .unwrap();
    assert_eq!(committer.commit().await.unwrap().version, 3);
    let reopened = reopen(&dir).await;
    assert_eq!(reopened.schema().await.unwrap(), first.schema());
    assert_eq!(ids(&reopened).await, [2, 4]);
}

#[tokio::test]
async fn staged_write_validates_scope_empty_input_and_checked_out_handles() {
    let (dir, main) = new_table().await;
    let branch = main.create_branch("dev", 1_u64).await.unwrap();
    let write = branch.begin_write(AddDataMode::Append).await.unwrap();
    let err = main.open_write(write.id()).await.unwrap_err();
    assert!(err.to_string().contains("this table and branch"), "{err}");
    let db = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let other = db.create_table("other", row(1)).execute().await.unwrap();
    assert!(
        other
            .open_write(write.id())
            .await
            .unwrap_err()
            .to_string()
            .contains("this table and branch")
    );
    assert!(
        main.open_write("invalid")
            .await
            .unwrap_err()
            .to_string()
            .contains("invalid staged write_id")
    );

    let worker = reopen(&dir)
        .await
        .checkout_branch("dev", None)
        .await
        .unwrap();
    let worker_write = worker.open_write(write.id()).await.unwrap();
    worker_write
        .add(RecordBatch::new_empty(row(1).schema()))
        .execute()
        .await
        .unwrap();
    assert!(
        worker_write
            .commit()
            .await
            .unwrap_err()
            .to_string()
            .contains("no staged rows")
    );
    assert!(
        worker_write
            .add(row(2))
            .idempotency_key("")
            .execute()
            .await
            .unwrap_err()
            .to_string()
            .contains("must be nonempty")
    );

    let version = worker.version().await.unwrap();
    worker.checkout(version).await.unwrap();
    for error in [
        worker.begin_write(AddDataMode::Append).await.unwrap_err(),
        worker.open_write(write.id()).await.unwrap_err(),
        worker_write.add(row(2)).execute().await.unwrap_err(),
        worker_write.commit().await.unwrap_err(),
        worker_write.abort().await.unwrap_err(),
    ] {
        assert!(
            error
                .to_string()
                .contains("specific version is checked out"),
            "{error}"
        );
    }
    write.add(row(3)).execute().await.unwrap();
    assert_eq!(write.commit().await.unwrap().version, version + 1);
    assert_eq!(ids(&branch).await, [1, 3]);
    assert_eq!(ids(&main).await, [1]);
}

#[rstest::rstest]
#[case(AddDataMode::Append)]
#[case(AddDataMode::Overwrite)]
#[tokio::test]
async fn staged_abort_deletes_data_and_can_recover_from_a_storage_error(#[case] mode: AddDataMode) {
    let (dir, table) = new_table().await;
    let initial = data_files(dir.path());
    let write = table.begin_write(mode).await.unwrap();
    write.add(row(2)).execute().await.unwrap();
    let after_stage = data_files(dir.path());
    let part = after_stage.difference(&initial).next().unwrap();
    let backup = dir.path().join("staged-data-backup");
    std::fs::rename(part, &backup).unwrap();
    let err = write.commit().await.unwrap_err();
    assert!(
        matches!(
            err,
            lancedb::Error::ObjectStore {
                source: lance_io::storage::Error::NotFound { .. }
            }
        ),
        "{err}"
    );
    assert_eq!(table.version().await.unwrap(), 1);

    // Deleting a directory as an object fails. The durable abort seal and its
    // transaction references must survive until another process can retry.
    std::fs::create_dir(part).unwrap();
    let err = write.abort().await.unwrap_err();
    assert!(matches!(err, lancedb::Error::ObjectStore { .. }), "{err}");
    std::fs::remove_dir(part).unwrap();
    std::fs::rename(&backup, part).unwrap();
    let reopened = reopen(&dir).await.open_write(write.id()).await.unwrap();
    reopened.abort().await.unwrap();
    reopened.abort().await.unwrap();
    assert_eq!(data_files(dir.path()), initial);
    assert_eq!(ids(&reopen(&dir).await).await, [1]);
    assert!(
        reopened
            .commit()
            .await
            .unwrap_err()
            .to_string()
            .contains("aborted")
    );
}

#[rstest::rstest]
#[case(true)]
#[case(false)]
#[tokio::test]
async fn staged_add_that_loses_finalization_discards_its_attempt(#[case] commit: bool) {
    let (dir, table) = new_table().await;
    let write = table.begin_write(AddDataMode::Append).await.unwrap();
    write.add(row(2)).execute().await.unwrap();

    let worker = reopen(&dir).await.open_write(write.id()).await.unwrap();
    let (started, ready) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    let late_part = stream::once(async move {
        started.send(()).unwrap();
        resumed.await.unwrap();
        Ok(row(3))
    });
    let input: SendableRecordBatchStream =
        Box::pin(SimpleRecordBatchStream::new(late_part, row(3).schema()));
    let adding = tokio::spawn(worker.add(input).execute());
    ready.await.unwrap();
    if commit {
        assert_eq!(write.commit().await.unwrap().version, 2);
        assert!(
            write
                .abort()
                .await
                .unwrap_err()
                .to_string()
                .contains("committed at version 2")
        );
    } else {
        write.abort().await.unwrap();
    }
    resume.send(()).unwrap();
    let err = adding.await.unwrap().unwrap_err();
    let (expected_error, expected_ids) = if commit {
        ("committed at version 2", vec![1, 2])
    } else {
        ("aborted", vec![1])
    };
    assert!(err.to_string().contains(expected_error), "{err}");
    assert_eq!(data_files(dir.path()).len(), expected_ids.len());
    assert_eq!(ids(&reopen(&dir).await).await, expected_ids);
}

#[tokio::test]
async fn staged_commit_and_abort_cannot_both_win() {
    let (dir, table) = new_table().await;
    let write = table.begin_write(AddDataMode::Append).await.unwrap();
    write.add(row(2)).execute().await.unwrap();
    let other = reopen(&dir).await.open_write(write.id()).await.unwrap();
    let (commit, abort) = tokio::join!(write.commit(), other.abort());
    match (commit, abort) {
        (Ok(result), Err(err)) => {
            assert_eq!(result.version, 2);
            let message = err.to_string();
            assert!(
                message.contains("committed at version 2") || message.contains("sealed for commit"),
                "{err}"
            );
            assert_eq!(ids(&reopen(&dir).await).await, [1, 2]);
        }
        (Err(err), Ok(())) => {
            let message = err.to_string();
            assert!(
                message.contains("abort") || message.contains("claim was released"),
                "{err}"
            );
            assert_eq!(ids(&reopen(&dir).await).await, [1]);
        }
        results => panic!("expected exactly one finalizer to succeed: {results:?}"),
    }
}
