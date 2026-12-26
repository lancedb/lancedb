// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use arrow_array::{RecordBatch, record_batch};
use futures::stream::BoxStream;
use lance::io::BackendWrapper;
use lance_io::storage::{
    self, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PaginatedListOptions, PaginatedListResult, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, RenameOptions, StorageBackend,
};
use tokio::sync::Notify;

use super::*;
use crate::table::BaseTable;
use crate::{Table, connect};

#[derive(Clone, Copy, Debug)]
pub enum Reply {
    FailBeforeWrite,
    LoseAfterWrite,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    Journal,
    Decision,
    Rejection,
    Terminal,
    Manifest,
}

impl Target {
    fn matches(self, path: &Path) -> bool {
        let directory = path.as_ref().rsplit('/').nth(1);
        match self {
            Self::Journal => directory == Some("journal"),
            Self::Decision => directory == Some("decisions"),
            Self::Rejection => directory == Some("rejected"),
            Self::Terminal => path.filename() == Some("terminal"),
            Self::Manifest => {
                directory == Some("_versions")
                    && path
                        .filename()
                        .is_some_and(|filename| filename.ends_with(".manifest"))
            }
        }
    }
}

#[derive(Debug, Default)]
pub struct Gate {
    reached: Notify,
    resume: Notify,
    persisted: AtomicBool,
}

#[derive(Debug, Default)]
pub struct Faults {
    next_put: Mutex<Option<(Target, Reply, usize)>>,
    delete_journal: AtomicBool,
    next_pause: Mutex<Option<(Target, Arc<Gate>)>>,
    lose_manifest_reply: AtomicBool,
    unreadable_manifest: Mutex<Option<Path>>,
}

impl Faults {
    fn gate(&self, target: Target) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        *self.next_pause.lock().unwrap() = Some((target, gate.clone()));
        gate
    }

    fn fail_put(&self, target: Target, reply: Reply, attempts: usize) {
        *self.next_put.lock().unwrap() = Some((target, reply, attempts));
    }

    async fn pause(&self, path: &Path) -> Option<Arc<Gate>> {
        let gate = {
            let mut pause = self.next_pause.lock().unwrap();
            if pause
                .as_ref()
                .is_some_and(|(target, _)| target.matches(path))
            {
                pause.take().map(|(_, gate)| gate)
            } else {
                None
            }
        };
        if let Some(gate) = &gate {
            gate.reached.notify_one();
            gate.resume.notified().await;
        }
        gate
    }
}

#[derive(Debug)]
pub struct FaultWrapper(Arc<Faults>);

impl BackendWrapper for FaultWrapper {
    fn wrap(&self, _prefix: &str, inner: Arc<dyn StorageBackend>) -> Arc<dyn StorageBackend> {
        Arc::new(FaultStore {
            inner,
            faults: self.0.clone(),
        })
    }
}

#[derive(Debug)]
pub struct FaultStore {
    inner: Arc<dyn StorageBackend>,
    faults: Arc<Faults>,
}

impl fmt::Display for FaultStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("staged write fault store")
    }
}

pub fn io_fault(message: &'static str) -> storage::Error {
    storage::Error::Generic {
        store: "test",
        source: message.into(),
    }
}

impl FaultStore {
    fn finish_manifest_request(&self, path: &Path) -> storage::Result<()> {
        if Target::Manifest.matches(path)
            && self
                .faults
                .lose_manifest_reply
                .swap(false, Ordering::SeqCst)
        {
            *self.faults.unreadable_manifest.lock().unwrap() = Some(path.clone());
            return Err(io_fault("injected lost manifest publication response"));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl StorageBackend for FaultStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> storage::Result<PutResult> {
        let fault = {
            let mut next = self.faults.next_put.lock().unwrap();
            match next.as_mut() {
                Some((target, reply, attempts)) if target.matches(path) => {
                    let reply = *reply;
                    *attempts -= 1;
                    if *attempts == 0 {
                        next.take();
                    }
                    Some(reply)
                }
                _ => None,
            }
        };
        if matches!(fault, Some(Reply::FailBeforeWrite)) {
            return Err(io_fault("injected write failure before persistence"));
        }
        let gate = self.faults.pause(path).await;
        let result = self.inner.put_opts(path, payload, options).await?;
        if let Some(gate) = gate {
            gate.persisted.store(true, Ordering::SeqCst);
        }
        if matches!(fault, Some(Reply::LoseAfterWrite)) {
            return Err(io_fault("injected lost write reply after persistence"));
        }
        self.finish_manifest_request(path)?;
        Ok(result)
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> storage::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> storage::Result<GetResult> {
        if self.faults.unreadable_manifest.lock().unwrap().as_ref() == Some(path) {
            return Err(io_fault("injected unavailable manifest readback"));
        }
        self.inner.get_opts(path, options).await
    }

    async fn get_ranges(
        &self,
        path: &Path,
        ranges: &[std::ops::Range<u64>],
    ) -> storage::Result<Vec<bytes::Bytes>> {
        if self.faults.unreadable_manifest.lock().unwrap().as_ref() == Some(path) {
            return Err(io_fault("injected unavailable manifest readback"));
        }
        self.inner.get_ranges(path, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, storage::Result<Path>>,
    ) -> BoxStream<'static, storage::Result<Path>> {
        let faults = self.faults.clone();
        self.inner.delete_stream(
            locations
                .map(move |location| {
                    let location = location?;
                    if Target::Journal.matches(&location)
                        && faults.delete_journal.swap(false, Ordering::SeqCst)
                    {
                        return Err(io_fault("injected journal cleanup failure"));
                    }
                    Ok(location)
                })
                .boxed(),
        )
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, storage::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, storage::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        options: PaginatedListOptions,
    ) -> storage::Result<PaginatedListResult> {
        self.inner.list_paginated(prefix, options).await
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> storage::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> storage::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> storage::Result<()> {
        self.faults.pause(to).await;
        self.inner.rename_opts(from, to, options).await?;
        self.finish_manifest_request(to)
    }
}

pub fn row(id: i32) -> RecordBatch {
    record_batch!(("id", Int32, [id])).unwrap()
}

async fn open(dir: &tempfile::TempDir, faults: Option<Arc<Faults>>) -> Table {
    let path = dir.path().join("items.lance");
    let wrapper = faults.map(|faults| Arc::new(FaultWrapper(faults)) as Arc<dyn BackendWrapper>);
    let table = NativeTable::open_with_params(
        path.to_str().unwrap(),
        "items",
        Vec::new(),
        wrapper,
        None,
        None,
        None,
        HashSet::new(),
        None,
    )
    .await
    .unwrap();
    Table::from(Arc::new(table) as Arc<dyn BaseTable>)
}

async fn fixture() -> (tempfile::TempDir, Table, Arc<Faults>) {
    let dir = tempfile::tempdir().unwrap();
    let db = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    db.create_table("items", row(1)).execute().await.unwrap();
    let faults = Arc::new(Faults::default());
    let table = open(&dir, Some(faults.clone())).await;
    (dir, table, faults)
}

async fn metadata(dir: &tempfile::TempDir, id: &str) -> Vec<String> {
    let table = open(dir, None).await;
    let dataset = table.dataset().unwrap().get().await.unwrap();
    let parsed = id.parse().unwrap();
    let journal = open_journal(&dataset, &parsed).await.unwrap();
    let mut paths: Vec<_> = journal
        .store
        .list_objects(Some(&journal.prefix))
        .map_ok(|meta| {
            meta.location
                .as_ref()
                .strip_prefix(journal.prefix.as_ref())
                .unwrap()
                .to_owned()
        })
        .try_collect()
        .await
        .unwrap();
    paths.sort();
    paths
}

pub fn data_files(dir: &tempfile::TempDir) -> BTreeSet<std::path::PathBuf> {
    std::fs::read_dir(dir.path().join("items.lance/data"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "lance")
        })
        .collect()
}

async fn wait(gate: &Gate) {
    tokio::time::timeout(Duration::from_secs(10), gate.reached.notified())
        .await
        .unwrap();
}

#[rstest::rstest]
#[case::empty_before(false, Reply::FailBeforeWrite)]
#[case::schema_after(true, Reply::LoseAfterWrite)]
#[tokio::test]
async fn prepare_release_recovers_after_a_storage_fault(
    #[case] bad_schema: bool,
    #[case] reply: Reply,
) {
    let (dir, table, faults) = fixture().await;
    let write = table.begin_write(AddDataMode::Overwrite).await.unwrap();
    let id = write.id().to_owned();
    if bad_schema {
        write.add(row(2)).execute().await.unwrap();
        write
            .add(record_batch!(("text", Utf8, ["x"])).unwrap())
            .execute()
            .await
            .unwrap();
    }
    faults.fail_put(Target::Decision, reply, 1);
    let error = write.commit().await.unwrap_err();
    match reply {
        Reply::FailBeforeWrite => match error {
            Error::Other {
                message,
                source: Some(source),
            } => {
                assert!(message.contains("no staged rows"), "{message}");
                assert!(
                    message.contains("could not persist its release"),
                    "{message}"
                );
                assert!(
                    source.to_string().contains("before persistence"),
                    "{source}"
                );
            }
            other => panic!("expected the failed release write, got {other:?}"),
        },
        Reply::LoseAfterWrite => {
            assert!(matches!(error, Error::InvalidInput { .. }));
            assert!(error.to_string().contains("identical schemas"), "{error}");
        }
    }
    assert!(faults.next_put.lock().unwrap().is_none());
    drop(write);
    drop(table);
    let reopened = open(&dir, None).await.open_write(&id).await.unwrap();
    if bad_schema {
        reopened.abort().await.unwrap();
        assert_eq!(open(&dir, None).await.version().await.unwrap(), 1);
    } else {
        reopened.add(row(2)).execute().await.unwrap();
        assert_eq!(reopened.commit().await.unwrap().version, 2);
    }
    assert_eq!(metadata(&dir, &id).await, ["/terminal"]);
}

#[rstest::rstest]
#[case::one_failed_write(Reply::FailBeforeWrite, 1)]
#[case::one_lost_reply(Reply::LoseAfterWrite, 1)]
#[case::rejection_could_not_be_recorded(Reply::FailBeforeWrite, 2)]
#[tokio::test]
async fn rejection_receipt_controls_recovery_after_submission(
    #[case] reply: Reply,
    #[case] failures: usize,
) {
    let (dir, table, faults) = fixture().await;
    let write = table.begin_write(AddDataMode::Overwrite).await.unwrap();
    write.add(row(2)).execute().await.unwrap();
    let id = write.id().to_owned();
    let gate = faults.gate(Target::Manifest);
    faults.fail_put(Target::Rejection, reply, failures);
    let committing = tokio::spawn(async move { write.commit().await });
    wait(&gate).await;
    let competing = open(&dir, None).await;
    assert_eq!(competing.add(row(3)).execute().await.unwrap().version, 2);
    gate.resume.notify_one();
    let error = committing.await.unwrap().unwrap_err();
    assert!(faults.next_put.lock().unwrap().is_none());
    let reopened = open(&dir, None).await.open_write(&id).await.unwrap();
    let files = metadata(&dir, &id).await;
    if failures == 1 {
        assert!(
            matches!(error, Error::Lance { ref source }
            if matches!(source.find_root(), lance::Error::CommitConflict { .. })),
            "{error:?}"
        );
        assert!(files.iter().any(|path| path.starts_with("/rejected/")));
        reopened.abort().await.unwrap();
        assert_eq!(metadata(&dir, &id).await, ["/terminal"]);
    } else {
        assert!(
            error.to_string().contains("could not persist its release"),
            "{error}"
        );
        assert!(files.iter().all(|path| !path.starts_with("/rejected/")));
        for error in [
            reopened.commit().await.unwrap_err(),
            reopened.abort().await.unwrap_err(),
        ] {
            assert!(error.to_string().contains("sealed for commit"), "{error}");
        }
        assert_eq!(metadata(&dir, &id).await, files);
    }
    let reader = open(&dir, None).await;
    assert_eq!(reader.version().await.unwrap(), 2);
    assert_eq!(reader.count_rows(None).await.unwrap(), 2);
}

#[tokio::test]
async fn unknown_publication_refuses_replay_and_abort_until_lance_proves_success() {
    let (dir, table, faults) = fixture().await;
    let write = table.begin_write(AddDataMode::Append).await.unwrap();
    write.add(row(2)).execute().await.unwrap();
    let id = write.id().to_owned();
    let gate = faults.gate(Target::Manifest);
    faults.lose_manifest_reply.store(true, Ordering::SeqCst);
    let committing = tokio::spawn(async move { write.commit().await });
    wait(&gate).await;
    let other = open(&dir, None).await;
    let reopened = other.open_write(&id).await.unwrap();
    assert_eq!(other.version().await.unwrap(), 1);
    for error in [
        reopened.abort().await.unwrap_err(),
        reopened.commit().await.unwrap_err(),
    ] {
        assert!(error.to_string().contains("sealed for commit"), "{error}");
    }
    gate.resume.notify_one();
    let error = committing.await.unwrap().unwrap_err();
    assert!(
        error.to_string().contains("commit outcome unknown"),
        "{error}"
    );
    assert!(
        matches!(error, Error::Other { source: Some(ref source), .. }
        if source.downcast_ref::<lance::Error>().is_some_and(lance::Error::is_commit_status_unknown)),
        "{error:?}"
    );
    assert!(
        metadata(&dir, &id)
            .await
            .iter()
            .all(|path| !path.starts_with("/rejected/"))
    );
    assert!(
        reopened
            .abort()
            .await
            .unwrap_err()
            .to_string()
            .contains("sealed for commit")
    );
    assert_eq!(reopened.commit().await.unwrap().version, 2);
    assert_eq!(metadata(&dir, &id).await, ["/terminal"]);
    let reader = open(&dir, None).await;
    assert_eq!(reader.version().await.unwrap(), 2);
    assert_eq!(reader.count_rows(None).await.unwrap(), 2);
}

#[rstest::rstest]
#[case::late_worker(Target::Journal)]
#[case::late_publisher(Target::Decision)]
#[tokio::test]
async fn a_late_create_cannot_reopen_a_finished_session(#[case] target: Target) {
    let (dir, table, faults) = fixture().await;
    let initial = data_files(&dir);
    let write = table.begin_write(AddDataMode::Append).await.unwrap();
    write.add(row(2)).execute().await.unwrap();
    let with_first_part = data_files(&dir);
    let id = write.id().to_owned();
    let gate = faults.gate(target);
    let late = tokio::spawn(async move {
        if target == Target::Journal {
            write.add(row(3)).execute().await.unwrap_err()
        } else {
            write.commit().await.unwrap_err()
        }
    });
    wait(&gate).await;
    let reopened = open(&dir, None).await.open_write(&id).await.unwrap();
    let (version, rows, expected_files, message) = if target == Target::Journal {
        (
            reopened.commit().await.unwrap().version,
            2,
            with_first_part,
            "committed at version 2",
        )
    } else {
        reopened.abort().await.unwrap();
        (1, 1, initial, "aborted")
    };
    assert_eq!(metadata(&dir, &id).await, ["/terminal"]);
    gate.resume.notify_one();
    let error = late.await.unwrap();
    assert!(
        gate.persisted.load(Ordering::SeqCst),
        "the late create must actually recreate its slot"
    );
    assert!(error.to_string().contains(message), "{error}");
    assert_eq!(metadata(&dir, &id).await, ["/terminal"]);
    assert!(reopened.add(row(4)).execute().await.is_err());
    assert_eq!(data_files(&dir), expected_files);
    let reader = open(&dir, None).await;
    assert_eq!(reader.version().await.unwrap(), version);
    assert_eq!(reader.count_rows(None).await.unwrap(), rows);
}

#[rstest::rstest]
#[case::lost_terminal(true)]
#[case::partial_metadata_cleanup(false)]
#[tokio::test]
async fn committed_cleanup_retries_without_publishing_again(#[case] fail_terminal: bool) {
    let (dir, table, faults) = fixture().await;
    let mut expected_files = data_files(&dir);
    let write = table.begin_write(AddDataMode::Append).await.unwrap();
    let id = write.id().to_owned();
    write
        .add(row(2))
        .idempotency_key("same-task")
        .execute()
        .await
        .unwrap();
    let old_attempt = data_files(&dir);
    write
        .add(row(3))
        .idempotency_key("same-task")
        .execute()
        .await
        .unwrap();
    let new_attempt = data_files(&dir);
    expected_files.extend(new_attempt.difference(&old_attempt).cloned());
    if fail_terminal {
        faults.fail_put(Target::Terminal, Reply::FailBeforeWrite, 1);
    } else {
        faults.delete_journal.store(true, Ordering::SeqCst);
    }
    assert_eq!(write.commit().await.unwrap().version, 2);
    assert!(metadata(&dir, &id).await.len() > 1);
    assert!(faults.next_put.lock().unwrap().is_none());
    assert!(!faults.delete_journal.load(Ordering::SeqCst));
    let reopened = open(&dir, None).await.open_write(&id).await.unwrap();
    assert_eq!(reopened.commit().await.unwrap().version, 2);
    assert_eq!(metadata(&dir, &id).await, ["/terminal"]);
    assert_eq!(data_files(&dir), expected_files);
    let reader = open(&dir, None).await;
    assert_eq!(reader.version().await.unwrap(), 2);
    assert_eq!(reader.count_rows(None).await.unwrap(), 2);
}
