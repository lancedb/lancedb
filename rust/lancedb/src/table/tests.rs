// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::io::{ObjectStoreParams, WrappingObjectStore};
use lance_core::datatypes::LANCE_UNENFORCED_PRIMARY_KEY_POSITION;
use lance_io::object_store::{StorageOptionsAccessor, StorageOptionsProvider};
use lance_namespace::LanceNamespace;
use lance_namespace::models::{
    DescribeTableRequest, DescribeTableResponse, ListTableVersionsRequest,
    ListTableVersionsResponse, TableVersion,
};
use tempfile::tempdir;

use super::*;
use crate::connect;
use crate::connection::ConnectBuilder;
use crate::function::FunctionErrorsRequest;
use crate::index::Index;
use crate::query::QueryExecutionOptions;
use crate::query::Select;
use crate::query::{ExecutableQuery, QueryBase};
use crate::test_utils::connection::new_test_connection;

#[tokio::test]
async fn test_open() {
    let tmp_dir = tempdir().unwrap();
    let dataset_path = tmp_dir.path().join("test.lance");

    let batch = make_test_batches();
    let reader = RecordBatchIterator::new(vec![Ok(batch.clone())], batch.schema());
    Dataset::write(reader, dataset_path.to_str().unwrap(), None)
        .await
        .unwrap();

    let table = NativeTable::open(dataset_path.to_str().unwrap())
        .await
        .unwrap();

    assert_eq!(table.name, "test")
}

#[derive(Debug)]
struct OpenTableNamespace {
    table_name: &'static str,
    describes: Mutex<VecDeque<(bool, HashMap<String, String>)>>,
    latest_version: Option<TableVersion>,
}

#[async_trait::async_trait]
impl LanceNamespace for OpenTableNamespace {
    fn namespace_id(&self) -> String {
        format!("test-{}", self.table_name)
    }

    async fn describe_table(
        &self,
        request: DescribeTableRequest,
    ) -> lance_core::Result<DescribeTableResponse> {
        assert_eq!(request.id, Some(vec![self.table_name.into()]));
        let (vend_credentials, storage_options) = self
            .describes
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected describe_table request");
        assert_eq!(request.vend_credentials.unwrap_or(false), vend_credentials);
        Ok(DescribeTableResponse {
            storage_options: Some(storage_options),
            managed_versioning: Some(self.latest_version.is_some()),
            ..Default::default()
        })
    }

    async fn list_table_versions(
        &self,
        request: ListTableVersionsRequest,
    ) -> lance_core::Result<ListTableVersionsResponse> {
        assert_eq!(request.id, Some(vec![self.table_name.into()]));
        Ok(ListTableVersionsResponse {
            versions: vec![self.latest_version.clone().unwrap()],
            ..Default::default()
        })
    }
}

#[derive(Debug)]
struct ExplicitStorageOptionsProvider;

#[async_trait::async_trait]
impl StorageOptionsProvider for ExplicitStorageOptionsProvider {
    async fn fetch_storage_options(&self) -> lance_core::Result<Option<HashMap<String, String>>> {
        Ok(Some(HashMap::from([("token".into(), "explicit".into())])))
    }

    fn provider_id(&self) -> String {
        "test-explicit-provider".into()
    }
}

#[rstest::rstest]
#[case::discover(false)]
#[case::known(true)]
#[tokio::test]
async fn listing_versioned_open_refreshes_namespace_storage_options(
    #[case] managed_versioning_known: bool,
) {
    let uri = format!("shared-memory://{}", uuid::Uuid::new_v4());
    let db = connect(&uri)
        .storage_option("connection_only", "keep")
        .execute()
        .await
        .unwrap();
    let batch = make_test_batches();
    let source_table = db
        .create_table("events", batch.clone())
        .execute()
        .await
        .unwrap();
    let retained = source_table.version().await.unwrap();
    source_table.add(batch.clone()).execute().await.unwrap();

    let current = HashMap::from([
        ("token".into(), "current".into()),
        ("expires_at_millis".into(), "4102444800000".into()),
    ]);
    let mut open = db
        .open_table("events")
        .storage_option("token", "caller")
        .storage_option("table_only", "keep")
        .version(retained);
    if managed_versioning_known {
        open = open.managed_versioning(false);
    }
    let namespace = Arc::new(OpenTableNamespace {
        table_name: "events",
        describes: Mutex::new(VecDeque::from([
            (
                true,
                HashMap::from([
                    ("token".into(), "expired".into()),
                    ("expires_at_millis".into(), "1".into()),
                    ("expired_only".into(), "remove".into()),
                ]),
            ),
            (true, current.clone()),
        ])),
        latest_version: None,
    });
    let table = open.namespace_client(namespace).execute().await.unwrap();

    assert_eq!(table.version().await.unwrap(), retained);
    assert_eq!(table.count_rows(None).await.unwrap(), batch.num_rows());
    assert_eq!(table.storage_options().await.unwrap()["token"], "expired");
    let expected = HashMap::from([
        ("connection_only".into(), "keep".into()),
        ("table_only".into(), "keep".into()),
    ])
    .into_iter()
    .chain(current)
    .collect();
    assert_eq!(
        table.latest_storage_options().await.unwrap(),
        Some(expected)
    );
}

#[tokio::test]
async fn listing_clone_keeps_namespace_and_connection_storage_options() {
    let uri = format!("shared-memory://{}", uuid::Uuid::new_v4());
    let db = connect(&uri)
        .storage_option("connection_only", "keep")
        .storage_option("token", "connection")
        .execute()
        .await
        .unwrap();
    let batch = make_test_batches();
    db.create_table("source", batch.clone())
        .execute()
        .await
        .unwrap();
    let source_uri = format!("{uri}/source.lance");
    let namespace = Arc::new(OpenTableNamespace {
        table_name: "cloned",
        describes: Mutex::new(VecDeque::from([(
            true,
            HashMap::from([("token".into(), "namespace".into())]),
        )])),
        latest_version: None,
    });
    let cloned = db
        .clone_table("cloned", &source_uri)
        .namespace_client(namespace)
        .execute()
        .await
        .unwrap();

    assert_eq!(cloned.count_rows(None).await.unwrap(), batch.num_rows());
    assert_eq!(
        cloned.latest_storage_options().await.unwrap(),
        Some(HashMap::from([
            ("connection_only".into(), "keep".into()),
            ("token".into(), "namespace".into()),
        ])),
    );
}

#[tokio::test]
async fn native_table_open_with_base_store_params_authorizes_external_base() {
    #[derive(Debug)]
    struct RecordingStoreWrapper {
        wrapped_prefixes: Arc<Mutex<Vec<String>>>,
    }

    impl WrappingObjectStore for RecordingStoreWrapper {
        fn wrap(
            &self,
            store_prefix: &str,
            original: Arc<dyn object_store::ObjectStore>,
        ) -> Arc<dyn object_store::ObjectStore> {
            self.wrapped_prefixes
                .lock()
                .unwrap()
                .push(store_prefix.to_string());
            original
        }

        fn wrap_paginated(
            &self,
            _store_prefix: &str,
            original: Arc<dyn object_store::list::PaginatedListStore>,
        ) -> Option<Arc<dyn object_store::list::PaginatedListStore>> {
            Some(original)
        }
    }

    let source_root = format!("shared-memory://native-base-src-{}", uuid::Uuid::new_v4());
    let target_dir = tempdir().unwrap();
    let source_db = connect(&source_root).execute().await.unwrap();
    let batch = make_test_batches();
    let expected_rows = batch.num_rows();
    let source_table = source_db
        .create_table("source", batch)
        .execute()
        .await
        .unwrap();
    let source_uri = source_table.uri().await.unwrap();
    let target_uri = target_dir
        .path()
        .join("cloned.lance")
        .to_str()
        .unwrap()
        .to_string();

    let mut source_ds = DatasetBuilder::from_uri(&source_uri).load().await.unwrap();
    let source_version = source_ds.version().version;
    source_ds
        .shallow_clone(
            &target_uri,
            lance::dataset::refs::Ref::Version(None, Some(source_version)),
            None,
        )
        .await
        .unwrap();

    let open_err = NativeTable::open_with_params(
        &target_uri,
        "cloned",
        vec![],
        None,
        None,
        None,
        None,
        HashSet::new(),
        None,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(open_err, Error::InvalidInput { ref message } if message.contains("base_store_params")),
        "expected missing base_store_params error, got {open_err:?}"
    );

    let open_ver_err =
        NativeTable::open_at_version(&target_uri, "cloned", 1, ReadParams::default())
            .await
            .unwrap_err();
    assert!(
        matches!(open_ver_err, Error::InvalidInput { ref message } if message.contains("base_store_params")),
        "expected missing base_store_params error, got {open_ver_err:?}"
    );

    let wrapped_prefixes = Arc::new(Mutex::new(Vec::new()));
    let wrapper: Arc<dyn WrappingObjectStore> = Arc::new(RecordingStoreWrapper {
        wrapped_prefixes: wrapped_prefixes.clone(),
    });
    let grants = HashMap::from([(source_uri.clone(), ObjectStoreParams::default())]);
    let table = NativeTable::open_with_base_store_params(
        &target_uri,
        "cloned",
        vec![],
        Some(wrapper),
        None,
        None,
        None,
        HashSet::new(),
        None,
        grants.clone(),
    )
    .await
    .unwrap();
    let scanned_batches: Vec<_> = table
        .query(
            &AnyQuery::Query(Default::default()),
            QueryExecutionOptions::default(),
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let scanned_rows: usize = scanned_batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(scanned_rows, expected_rows);
    let prefixes = wrapped_prefixes.lock().unwrap().clone();
    assert!(
        prefixes.iter().any(|prefix| prefix.starts_with("file"))
            && prefixes
                .iter()
                .any(|prefix| prefix.starts_with("shared-memory")),
        "write_store_wrapper must wrap both the table store and authorized external base store: {prefixes:?}"
    );

    let snapshot = NativeTable::open_at_version_with_base_store_params(
        &target_uri,
        "cloned",
        1,
        ReadParams::default(),
        grants,
    )
    .await
    .unwrap();
    let snapshot_batches: Vec<_> = snapshot
        .query(
            &AnyQuery::Query(Default::default()),
            QueryExecutionOptions::default(),
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let snapshot_rows: usize = snapshot_batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(snapshot_rows, expected_rows);
}

#[rstest::rstest]
#[case::native(false)]
#[case::namespace(true)]
#[tokio::test]
async fn open_table_validates_branch_names_and_preserves_nested_branches(
    #[case] use_namespace: bool,
) {
    let dir = tempdir().unwrap();
    let db = if use_namespace {
        let mut props = HashMap::new();
        props.insert("root".to_string(), dir.path().to_str().unwrap().to_string());
        crate::connect_namespace("dir", props)
            .execute()
            .await
            .unwrap()
    } else {
        connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap()
    };
    let target = db
        .create_table("target", make_test_batches())
        .execute()
        .await
        .unwrap();
    let expected_rows = target.count_rows(None).await.unwrap();
    let v1 = target.version().await.unwrap();
    target.create_branch("team/exp", v1).await.unwrap();
    target
        .add_bases(vec![lance_table::format::BasePath::new(
            0,
            "s3://other-authority/media".to_string(),
            None,
            false,
        )])
        .await
        .unwrap();
    db.create_table("sibling", make_test_batches())
        .execute()
        .await
        .unwrap();

    // Valid nested branch opens directly even after main adds a cross-authority base.
    let nested = db
        .open_table("target")
        .branch("team/exp")
        .execute()
        .await
        .unwrap();
    assert_eq!(nested.count_rows(None).await.unwrap(), expected_rows);

    // Malformed / traversal branch names are rejected before opening any path.
    for bad_branch in ["../../sibling.lance", "/leading", "a//b", "a/./b", "x.lock"] {
        let err = db
            .open_table("target")
            .branch(bad_branch)
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                Error::Lance {
                    source: lance::Error::InvalidRef { .. }
                }
            ),
            "expected InvalidRef for branch {bad_branch:?}, got: {err:?}"
        );
    }
}

#[rstest::rstest]
#[case::discover(false)]
#[case::known(true)]
#[tokio::test]
async fn listing_managed_open_preserves_the_explicit_storage_options_provider(
    #[case] managed_versioning_known: bool,
) {
    let dir = tempdir().unwrap();
    let db = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let batch = make_test_batches();
    let source_table = db
        .create_table("events", batch.clone())
        .execute()
        .await
        .unwrap();
    let dataset = source_table
        .as_native()
        .unwrap()
        .dataset
        .get()
        .await
        .unwrap();
    let retained = dataset.version().version;
    let manifest_path = dataset.manifest_location().path.to_string();
    source_table.add(batch.clone()).execute().await.unwrap();

    let describes = if managed_versioning_known {
        VecDeque::new()
    } else {
        VecDeque::from([(false, HashMap::from([("token".into(), "namespace".into())]))])
    };
    let namespace = Arc::new(OpenTableNamespace {
        table_name: "events",
        describes: Mutex::new(describes),
        latest_version: Some(TableVersion::new(retained as i64, manifest_path)),
    });
    let mut open = db
        .open_table("events")
        .namespace_client(namespace)
        .storage_options_provider(Arc::new(ExplicitStorageOptionsProvider));
    if managed_versioning_known {
        open = open.managed_versioning(true);
    }
    let table = open.execute().await.unwrap();

    assert_eq!(table.version().await.unwrap(), retained);
    assert_eq!(table.count_rows(None).await.unwrap(), batch.num_rows());
    assert_eq!(
        table.latest_storage_options().await.unwrap(),
        Some(HashMap::from([("token".into(), "explicit".into())])),
    );
}

#[tokio::test]
async fn opens_a_retained_native_version_with_an_unreadable_latest_manifest() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("events.lance");
    let uri = path.to_str().unwrap();
    let batch = make_test_batches();
    let rows = batch.num_rows();
    let mut dataset = Dataset::write(
        RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
        uri,
        None,
    )
    .await
    .unwrap();
    let retained = dataset.version().version;
    dataset
        .append(
            RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
            None,
        )
        .await
        .unwrap();
    assert_eq!(dataset.count_rows(None).await.unwrap(), rows * 2);
    let latest = dataset.manifest_location().path.filename().unwrap();
    std::fs::write(path.join("_versions").join(latest), b"unreadable manifest").unwrap();
    assert!(NativeTable::open(uri).await.is_err());

    let params = ReadParams {
        store_options: Some(ObjectStoreParams {
            storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_provider(
                Arc::new(ExplicitStorageOptionsProvider),
            ))),
            ..Default::default()
        }),
        ..Default::default()
    };
    let pinned = NativeTable::open_at_version(uri, "events", retained, params)
        .await
        .unwrap();
    assert_eq!(pinned.version().await.unwrap(), retained);
    assert_eq!(pinned.count_rows(None).await.unwrap(), rows);
    assert_eq!(
        pinned.latest_storage_options().await.unwrap(),
        Some(HashMap::from([("token".into(), "explicit".into())])),
    );
    assert!(pinned.dataset.ensure_mutable().is_err());
}

/// The per-row error store is a server feature; a LanceDB Embedded table says so
/// rather than answering with an empty listing.
#[tokio::test]
async fn test_function_errors_are_remote_only() {
    let tmp_dir = tempdir().unwrap();
    let conn = connect(tmp_dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let batch = make_test_batches();
    let table = conn
        .create_table("t", batch.clone())
        .execute()
        .await
        .unwrap();
    let err = table
        .function_errors(FunctionErrorsRequest::new())
        .await
        .unwrap_err();
    assert!(
        matches!(&err, Error::NotSupported { message } if message.contains("LanceDB Enterprise")),
        "{err:?}"
    );
}

#[tokio::test]
async fn test_open_not_found() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();
    let table = NativeTable::open(uri).await;
    assert!(matches!(table.unwrap_err(), Error::TableNotFound { .. }));
}

#[tokio::test]
async fn test_open_not_found_missing_lance_dir() {
    let tmp_dir = tempdir().unwrap();
    let dataset_path = tmp_dir.path().join("test.lance");

    let err = NativeTable::open(dataset_path.to_str().unwrap())
        .await
        .unwrap_err();
    assert!(
        matches!(&err, Error::TableNotFound { name, .. } if name == "test"),
        "got {err:?}"
    );
}

#[tokio::test]
async fn test_open_not_found_when_empty_directory_exists() {
    let tmp_dir = tempdir().unwrap();
    let dataset_path = tmp_dir.path().join("test.lance");
    std::fs::create_dir(&dataset_path).unwrap();

    let err = NativeTable::open(dataset_path.to_str().unwrap())
        .await
        .unwrap_err();
    assert!(
        matches!(&err, Error::TableNotFound { name, .. } if name == "test"),
        "got {err:?}"
    );
}

#[tokio::test]
async fn test_open_not_found_when_only_uncommitted_storage_exists() {
    let tmp_dir = tempdir().unwrap();
    let dataset_path = tmp_dir.path().join("test.lance");
    let data_dir = dataset_path.join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::write(data_dir.join("orphan.lance"), b"uncommitted").unwrap();

    let err = NativeTable::open(dataset_path.to_str().unwrap())
        .await
        .unwrap_err();
    assert!(
        matches!(&err, Error::TableNotFound { name, .. } if name == "test"),
        "got {err:?}"
    );
}

/// Listing databases discover physical `*.lance` entries. That snapshot is not an
/// authoritative table-existence check: only a committed manifest makes a table
/// openable, and the entry could also be concurrently created or dropped.
#[tokio::test]
async fn test_table_names_may_include_uncommitted_storage() {
    let tmp_dir = tempdir().unwrap();
    let db = connect(tmp_dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();

    std::fs::create_dir(tmp_dir.path().join("test.lance")).unwrap();

    assert_eq!(
        db.table_names().execute().await.unwrap(),
        vec!["test".to_string()]
    );
    let err = db.open_table("test").execute().await.unwrap_err();
    assert!(
        matches!(&err, Error::TableNotFound { name, .. } if name == "test"),
        "physical storage without a committed manifest is not a table: {err:?}"
    );
}

#[derive(Debug)]
struct ParentListGuardStore {
    inner: Arc<dyn object_store::ObjectStore>,
    parent: object_store::path::Path,
    parent_list_calls: Arc<AtomicUsize>,
}

impl std::fmt::Display for ParentListGuardStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ParentListGuardStore")
    }
}

#[async_trait::async_trait]
#[deny(clippy::missing_trait_methods)]
impl object_store::ObjectStore for ParentListGuardStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &object_store::path::Path,
        ranges: &[std::ops::Range<u64>],
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        if prefix == Some(&self.parent) {
            self.parent_list_calls.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&object_store::path::Path>,
        offset: &object_store::path::Path,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        if prefix == Some(&self.parent) {
            self.parent_list_calls.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        if prefix == Some(&self.parent) {
            self.parent_list_calls.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

#[derive(Debug)]
struct ParentListGuardWrapper {
    parent_list_calls: Arc<AtomicUsize>,
}

impl WrappingObjectStore for ParentListGuardWrapper {
    fn wrap(
        &self,
        _store_prefix: &str,
        inner: Arc<dyn object_store::ObjectStore>,
    ) -> Arc<dyn object_store::ObjectStore> {
        Arc::new(ParentListGuardStore {
            inner,
            parent: object_store::path::Path::from("database"),
            parent_list_calls: self.parent_list_calls.clone(),
        })
    }

    fn wrap_paginated(
        &self,
        _store_prefix: &str,
        _original: Arc<dyn object_store::list::PaginatedListStore>,
    ) -> Option<Arc<dyn object_store::list::PaginatedListStore>> {
        None
    }
}

#[tokio::test]
async fn test_open_missing_never_lists_database_parent() {
    let parent_list_calls = Arc::new(AtomicUsize::new(0));
    let params = ReadParams {
        store_options: Some(ObjectStoreParams {
            object_store_wrapper: Some(Arc::new(ParentListGuardWrapper {
                parent_list_calls: parent_list_calls.clone(),
            })),
            ..Default::default()
        }),
        ..Default::default()
    };

    let err = NativeTable::open_with_params(
        "memory:///database/missing.lance",
        "missing",
        Vec::new(),
        None,
        Some(params),
        None,
        None,
        HashSet::new(),
        None,
    )
    .await
    .unwrap_err();

    assert!(
        matches!(&err, Error::TableNotFound { name, .. } if name == "missing"),
        "got {err:?}"
    );
    assert_eq!(
        parent_list_calls.load(Ordering::Relaxed),
        0,
        "opening one missing table must not enumerate sibling tables"
    );
}

#[test]
#[cfg(not(windows))]
fn test_object_store_path() {
    use std::path::Path as StdPath;
    let p = StdPath::new("s3://bucket/path/to/file");
    let c = p.join("subfile");
    assert_eq!(c.to_str().unwrap(), "s3://bucket/path/to/file/subfile");
}

#[tokio::test]
async fn test_count_rows() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();

    let batch = make_test_batches();
    let reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
        vec![Ok(batch.clone())],
        batch.schema(),
    ));
    let table = NativeTable::create(
        uri,
        "test",
        vec![],
        reader,
        None,
        None,
        None,
        None,
        HashSet::new(),
    )
    .await
    .unwrap();

    assert_eq!(table.count_rows(None).await.unwrap(), 10);
    assert_eq!(
        table
            .count_rows(Some(Filter::Sql("i >= 5".to_string())))
            .await
            .unwrap(),
        5
    );
}

#[derive(Default, Debug)]
struct NoOpCacheWrapper {
    called: AtomicBool,
}

impl NoOpCacheWrapper {
    fn called(&self) -> bool {
        self.called.load(Ordering::Relaxed)
    }
}

impl WrappingObjectStore for NoOpCacheWrapper {
    fn wrap(
        &self,
        _store_prefix: &str,
        original: Arc<dyn object_store::ObjectStore>,
    ) -> Arc<dyn object_store::ObjectStore> {
        self.called.store(true, Ordering::Relaxed);
        original
    }

    fn wrap_paginated(
        &self,
        _store_prefix: &str,
        original: Arc<dyn object_store::list::PaginatedListStore>,
    ) -> Option<Arc<dyn object_store::list::PaginatedListStore>> {
        Some(original)
    }
}

#[tokio::test]
async fn test_open_table_options() {
    let tmp_dir = tempdir().unwrap();
    let dataset_path = tmp_dir.path().join("test.lance");
    let uri = dataset_path.to_str().unwrap();
    let conn = connect(uri).execute().await.unwrap();

    let batches = make_test_batches();

    conn.create_table("my_table", batches)
        .execute()
        .await
        .unwrap();

    let wrapper = Arc::new(NoOpCacheWrapper::default());

    let object_store_params = ObjectStoreParams {
        object_store_wrapper: Some(wrapper.clone()),
        ..Default::default()
    };
    let param = ReadParams {
        store_options: Some(object_store_params),
        ..Default::default()
    };
    assert!(!wrapper.called());
    conn.open_table("my_table")
        .lance_read_params(param)
        .execute()
        .await
        .unwrap();
    assert!(wrapper.called());
}

fn make_test_batches() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from_iter_values(0..10))]).unwrap()
}

#[rstest::rstest]
#[case(None)]
#[case(Some(Duration::ZERO))]
#[case(Some(Duration::from_secs(60)))]
#[tokio::test]
async fn test_checkout_tag_preserves_handle_branch(#[case] interval: Option<Duration>) {
    let tmp_dir = tempdir().unwrap();
    let mut builder = ConnectBuilder::new(tmp_dir.path().to_str().unwrap());
    if let Some(interval) = interval {
        builder = builder.read_consistency_interval(interval);
    }
    let conn = builder.execute().await.unwrap();
    let main = conn
        .create_table("my_table", sample_rows(vec![0]))
        .execute()
        .await
        .unwrap();
    let exp = main.create_branch("exp", 1u64).await.unwrap();
    let other = main.create_branch("other", 1u64).await.unwrap();
    let handles = [
        (&main, "main", 100),
        (&exp, "exp", 10),
        (&other, "other", 20),
    ];
    for (handle, tag, row) in handles {
        handle.add(sample_rows(vec![row])).execute().await.unwrap();
        // Equal version numbers must still resolve to each branch's own data.
        assert_eq!(handle.version().await.unwrap(), 2);
        handle.tags().await.unwrap().create(tag, 2).await.unwrap();
    }

    for (handle, own_branch, own_row) in handles {
        for (_, foreign_branch, foreign_row) in handles {
            if foreign_branch == own_branch {
                continue;
            }
            handle.checkout_tag(foreign_branch).await.unwrap();
            assert_eq!(handle.version().await.unwrap(), 2);
            assert_eq!(
                handle.current_branch().as_deref(),
                (foreign_branch != "main").then_some(foreign_branch)
            );
            assert_eq!(handle.count_rows(None).await.unwrap(), 2);
            assert_eq!(
                handle
                    .count_rows(Some(format!("i = {foreign_row}")))
                    .await
                    .unwrap(),
                1
            );
            assert!(handle.add(sample_rows(vec![999])).execute().await.is_err());
            let err = handle.restore().await.unwrap_err();
            assert!(matches!(err, Error::InvalidInput { .. }), "{err}");
            assert_eq!(
                handle
                    .count_rows(Some(format!("i = {foreign_row}")))
                    .await
                    .unwrap(),
                1
            );
            // A snapshot copy must retain the handle's branch, too.
            let snapshot = handle.checkout_current().await.unwrap();
            assert!(snapshot.restore().await.is_err());
            snapshot.checkout_latest().await.unwrap();
            assert_eq!(
                snapshot.current_branch().as_deref(),
                (own_branch != "main").then_some(own_branch)
            );
            // Numeric time travel still reads the visible snapshot's branch.
            handle.checkout(2).await.unwrap();
            assert_eq!(
                handle
                    .count_rows(Some(format!("i = {foreign_row}")))
                    .await
                    .unwrap(),
                1
            );
            // Explicit branch/version references must resolve the branch
            // even when both snapshots have the same version number.
            handle
                .dataset()
                .unwrap()
                .as_time_travel((own_branch, 2u64))
                .await
                .unwrap();
            assert_eq!(
                handle
                    .count_rows(Some(format!("i = {own_row}")))
                    .await
                    .unwrap(),
                1
            );
            handle.checkout_tag(foreign_branch).await.unwrap();
            handle.dataset().unwrap().reload().await.unwrap();
            assert_eq!(
                handle
                    .count_rows(Some(format!("i = {foreign_row}")))
                    .await
                    .unwrap(),
                1
            );
            handle.checkout_latest().await.unwrap();
            assert_eq!(
                handle.current_branch().as_deref(),
                (own_branch != "main").then_some(own_branch)
            );
        }
    }

    // Rejected restores must not commit to either the source or destination.
    for (_, branch, row) in handles {
        let fresh = conn
            .open_table("my_table")
            .branch(branch)
            .execute()
            .await
            .unwrap();
        assert_eq!(fresh.version().await.unwrap(), 2);
        assert_eq!(fresh.count_rows(None).await.unwrap(), 2);
        assert_eq!(
            fresh.count_rows(Some(format!("i = {row}"))).await.unwrap(),
            1
        );
    }
    for (handle, _, row) in handles {
        handle
            .add(sample_rows(vec![row + 1]))
            .execute()
            .await
            .unwrap();
    }
    for (handle, branch, row) in handles {
        let fresh = conn
            .open_table("my_table")
            .branch(branch)
            .execute()
            .await
            .unwrap();
        assert_eq!(fresh.version().await.unwrap(), 3);
        assert_eq!(fresh.count_rows(None).await.unwrap(), 3);
        for (_, _, candidate) in handles {
            assert_eq!(
                fresh
                    .count_rows(Some(format!("i = {}", candidate + 1)))
                    .await
                    .unwrap(),
                usize::from(candidate == row)
            );
        }
        handle.checkout_tag(branch).await.unwrap();
        handle.restore().await.unwrap();
    }
    // Same-branch restores must publish only on the handle's own branch.
    for (_, branch, row) in handles {
        let fresh = conn
            .open_table("my_table")
            .branch(branch)
            .execute()
            .await
            .unwrap();
        assert_eq!(fresh.version().await.unwrap(), 4);
        assert_eq!(fresh.count_rows(None).await.unwrap(), 2);
        assert_eq!(
            fresh.count_rows(Some(format!("i = {row}"))).await.unwrap(),
            1
        );
    }
}

#[rstest::rstest]
#[case(None)]
#[case(Some(Duration::ZERO))]
#[case(Some(Duration::from_secs(60)))]
#[tokio::test]
async fn test_branch_identity_after_foreign_snapshot(
    #[case] interval: Option<Duration>,
    #[values(false, true)] restore: bool,
    #[values(false, true)] snapshot_copy: bool,
) {
    let tmp_dir = tempdir().unwrap();
    let mut builder = ConnectBuilder::new(tmp_dir.path().to_str().unwrap());
    if let Some(interval) = interval {
        builder = builder.read_consistency_interval(interval);
    }
    let conn = builder.execute().await.unwrap();
    let main = conn
        .create_table("my_table", sample_rows(vec![0]))
        .execute()
        .await
        .unwrap();
    let stale = main.create_branch("exp", 1u64).await.unwrap();
    stale.add(sample_rows(vec![10])).execute().await.unwrap();
    let ordinary_pin = stale.checkout_current().await.unwrap();
    main.add(sample_rows(vec![100])).execute().await.unwrap();
    main.tags()
        .await
        .unwrap()
        .create("main-tip", 2)
        .await
        .unwrap();

    stale.checkout_tag("main-tip").await.unwrap();
    let stale = if snapshot_copy {
        stale.checkout_current().await.unwrap()
    } else {
        stale
    };
    // Reusing a name must not let the old handle attach or commit to the
    // replacement, even after its visible snapshot left the original branch.
    main.delete_branch("exp").await.unwrap();
    let replacement = main.create_branch("exp", 1u64).await.unwrap();
    replacement
        .add(sample_rows(vec![20]))
        .execute()
        .await
        .unwrap();
    replacement
        .tags()
        .await
        .unwrap()
        .create("replacement", 1)
        .await
        .unwrap();

    let err = if restore {
        // This tag resolves to the original branch name, but a different
        // BranchIdentifier. Merely comparing branch names cannot catch it.
        stale.checkout_tag("replacement").await.unwrap();
        stale.restore().await.unwrap_err()
    } else {
        stale.checkout_latest().await.unwrap_err()
    };
    assert!(err.to_string().contains("deleted and recreated"), "{err}");
    assert_eq!(stale.version().await.unwrap(), if restore { 1 } else { 2 });
    assert!(stale.add(sample_rows(vec![999])).execute().await.is_err());
    assert!(ordinary_pin.checkout_latest().await.is_err());

    // Neither rejection may publish a new version or change either tip.
    for (branch, expected_row) in [("main", 100), ("exp", 20)] {
        let fresh = conn
            .open_table("my_table")
            .branch(branch)
            .execute()
            .await
            .unwrap();
        assert_eq!(fresh.version().await.unwrap(), 2);
        assert_eq!(fresh.count_rows(None).await.unwrap(), 2);
        for row in [0, 10, 20, 100, 999] {
            assert_eq!(
                fresh.count_rows(Some(format!("i = {row}"))).await.unwrap(),
                usize::from(row == 0 || row == expected_row),
                "unexpected contents on {branch} for row {row}"
            );
        }
    }
}

#[tokio::test]
async fn test_branches() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();

    let conn = ConnectBuilder::new(uri)
        .read_consistency_interval(Duration::from_secs(0))
        .execute()
        .await
        .unwrap();

    // main: one row at v1
    let table = conn
        .create_table("my_table", some_sample_data())
        .execute()
        .await
        .unwrap();
    assert_eq!(table.count_rows(None).await.unwrap(), 1);
    assert_eq!(table.current_branch(), None);
    let main_version = table.version().await.unwrap();

    // branch off main's current version; it starts with main's data
    let branch = table.create_branch("exp", main_version).await.unwrap();
    assert_eq!(branch.current_branch().as_deref(), Some("exp"));
    assert_eq!(branch.count_rows(None).await.unwrap(), 1);

    // writes on the branch are isolated from main
    branch.add(some_sample_data()).execute().await.unwrap();
    assert_eq!(branch.count_rows(None).await.unwrap(), 2);
    assert_eq!(
        table.count_rows(None).await.unwrap(),
        1,
        "main must be untouched by branch writes"
    );

    // the branch shows up in the listing
    let branches = table.list_branches().await.unwrap();
    assert!(branches.contains_key("exp"));

    // checking out the branch from the main handle sees the branch's latest data
    let checked_out = table.checkout_branch("exp", None).await.unwrap();
    assert_eq!(checked_out.current_branch().as_deref(), Some("exp"));
    assert_eq!(checked_out.count_rows(None).await.unwrap(), 2);

    // open_table(...).branch(...) opens directly onto the branch
    let opened = conn
        .open_table("my_table")
        .branch("exp")
        .execute()
        .await
        .unwrap();
    assert_eq!(opened.current_branch().as_deref(), Some("exp"));
    assert_eq!(opened.count_rows(None).await.unwrap(), 2);

    // delete removes it from the listing
    table.delete_branch("exp").await.unwrap();
    let branches = table.list_branches().await.unwrap();
    assert!(!branches.contains_key("exp"));
}

#[tokio::test]
async fn test_branch_version_checkout() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();

    let conn = ConnectBuilder::new(uri)
        .read_consistency_interval(Duration::from_secs(0))
        .execute()
        .await
        .unwrap();

    // main: a single fork-point row (i = 0)
    let table = conn
        .create_table("my_table", sample_rows(vec![0]))
        .execute()
        .await
        .unwrap();
    let fork_point = table.version().await.unwrap();

    // Fork "exp", then advance exp AND main independently past the fork so
    // they diverge while sharing version numbers.
    let branch = table.create_branch("exp", fork_point).await.unwrap();
    let exp_fork = branch.version().await.unwrap(); // exp's shallow-clone version
    branch.add(sample_rows(vec![1])).execute().await.unwrap(); // exp: {0, 1}
    let exp_v2 = branch.version().await.unwrap();
    let exp_v2_time = branch
        .list_versions()
        .await
        .unwrap()
        .last()
        .unwrap()
        .timestamp;
    branch.add(sample_rows(vec![2])).execute().await.unwrap(); // exp HEAD: {0, 1, 2}

    // main's own commit reaches the SAME version number with different data
    table
        .add(sample_rows(vec![100, 101, 102]))
        .execute()
        .await
        .unwrap(); // main HEAD: {0, 100, 101, 102}
    let main_v2 = table.version().await.unwrap();
    assert_eq!(
        exp_v2, main_v2,
        "branch and main must share the version number for this test to mean anything"
    );

    // Open exp at the shared version. The data must be exp's, not main's:
    // count alone cannot prove this (main@v2 differs), so assert provenance
    // by content.
    let pinned = conn
        .open_table("my_table")
        .branch("exp")
        .version(exp_v2)
        .execute()
        .await
        .unwrap();
    assert_eq!(pinned.current_branch().as_deref(), Some("exp"));
    // isolated from exp's HEAD (3 rows) and from main@v2 (4 rows)
    assert_eq!(pinned.count_rows(None).await.unwrap(), 2);
    // exp's post-fork row is visible; main's divergent rows are not
    assert_eq!(
        pinned.count_rows(Some("i = 1".to_string())).await.unwrap(),
        1
    );
    assert_eq!(
        pinned
            .count_rows(Some("i = 100".to_string()))
            .await
            .unwrap(),
        0
    );

    // the same coordinate is reachable directly via checkout_branch(name, version)
    let pinned_direct = table.checkout_branch("exp", Some(exp_v2)).await.unwrap();
    assert_eq!(pinned_direct.current_branch().as_deref(), Some("exp"));
    assert_eq!(pinned_direct.count_rows(None).await.unwrap(), 2);

    branch.checkout_as_of(exp_v2_time).await.unwrap();
    assert_eq!(branch.current_branch().as_deref(), Some("exp"));
    assert_eq!(branch.version().await.unwrap(), exp_v2);
    assert_eq!(branch.count_rows(None).await.unwrap(), 2);

    // the HEADs are unaffected
    let head = conn
        .open_table("my_table")
        .branch("exp")
        .execute()
        .await
        .unwrap();
    assert_eq!(head.count_rows(None).await.unwrap(), 3);
    assert_eq!(table.count_rows(None).await.unwrap(), 4);

    // a pinned version is a detached head: writes are rejected
    assert!(pinned.add(sample_rows(vec![9])).execute().await.is_err());
    let exp_head = head.version().await.unwrap();
    for pinned_table in [&pinned, &pinned_direct] {
        let mut merge = pinned_table.merge_insert(&["i"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let err = merge.execute(sample_rows(vec![300])).await.unwrap_err();
        assert!(matches!(err, Error::InvalidInput { message }
            if message == "table cannot be modified when a specific version is checked out"));
        assert_eq!(pinned_table.version().await.unwrap(), exp_v2);
        assert_eq!(pinned_table.count_rows(None).await.unwrap(), 2);
    }
    assert_eq!(head.version().await.unwrap(), exp_head);
    assert_eq!(head.count_rows(None).await.unwrap(), 3);
    assert_eq!(table.version().await.unwrap(), main_v2);
    assert_eq!(table.count_rows(None).await.unwrap(), 4);

    // version-only (no branch) time-travels main itself: its fork-point
    // version holds only main's first row, and the shared version number
    // resolves to main's data, not the branch's ("opens main at the version")
    let old_main = conn
        .open_table("my_table")
        .version(fork_point)
        .execute()
        .await
        .unwrap();
    assert_eq!(old_main.current_branch(), None);
    assert_eq!(old_main.count_rows(None).await.unwrap(), 1);
    let shared_on_main = conn
        .open_table("my_table")
        .version(exp_v2)
        .execute()
        .await
        .unwrap();
    assert_eq!(shared_on_main.current_branch(), None);
    assert_eq!(shared_on_main.count_rows(None).await.unwrap(), 4);

    // a nonexistent version is rejected
    assert!(
        conn.open_table("my_table")
            .version(9999)
            .execute()
            .await
            .is_err()
    );

    // a nonexistent version on a branch is rejected too: this resolves on
    // the branch's path, a distinct miss from the main lookup above
    assert!(
        conn.open_table("my_table")
            .branch("exp")
            .version(9999)
            .execute()
            .await
            .is_err()
    );

    // opening the branch at its fork point (the shallow-clone manifest)
    // shows just the cloned state: main's fork-point row
    let exp_at_fork = conn
        .open_table("my_table")
        .branch("exp")
        .version(exp_fork)
        .execute()
        .await
        .unwrap();
    assert_eq!(exp_at_fork.current_branch().as_deref(), Some("exp"));
    assert_eq!(exp_at_fork.count_rows(None).await.unwrap(), 1);

    // checkout_latest re-attaches the pinned handle to the BRANCH's HEAD
    // (writable again), not main's HEAD, and not staying pinned
    pinned.checkout_latest().await.unwrap();
    assert_eq!(pinned.current_branch().as_deref(), Some("exp"));
    assert_eq!(pinned.count_rows(None).await.unwrap(), 3); // exp HEAD, not main's 4
    pinned.add(sample_rows(vec![3])).execute().await.unwrap();
    assert_eq!(pinned.count_rows(None).await.unwrap(), 4); // writable again
}

#[test]
fn test_branch_version_checkout_during_timestamp_lookup() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let dir = tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = db
            .create_table("items", sample_rows(vec![0]))
            .execute()
            .await
            .unwrap();
        let branch = table.create_branch("exp", 1u64).await.unwrap();
        table.add(sample_rows(vec![1])).execute().await.unwrap();
        let cutoff = table
            .list_versions()
            .await
            .unwrap()
            .pop()
            .unwrap()
            .timestamp;
        // At the cutoff main was at v2 and exp was at v1.
        table.add(sample_rows(vec![4])).execute().await.unwrap();
        branch.add(sample_rows(vec![2])).execute().await.unwrap();
        branch.add(sample_rows(vec![3])).execute().await.unwrap();
        branch
            .tags()
            .await
            .unwrap()
            .create("exp-head", 3)
            .await
            .unwrap();

        // Hold the filesystem worker so the first poll snapshots main and
        // suspends in its version lookup. Keep that future unpolled while
        // the tag checkout changes the same handle's branch.
        let (entered, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel::<()>();
        let worker = tokio::task::spawn_blocking(move || {
            entered.send(()).unwrap();
            let _ = wait.recv();
        });
        ready.await.unwrap();
        let mut checkout = std::pin::pin!(table.checkout_as_of(cutoff));
        assert!(futures::poll!(checkout.as_mut()).is_pending());
        drop(release);
        worker.await.unwrap();
        table.checkout_tag("exp-head").await.unwrap();
        checkout.await.unwrap();

        assert_eq!(table.current_branch().as_deref(), Some("exp"));
        assert_eq!(table.version().await.unwrap(), 1);
        assert_eq!(table.count_rows(None).await.unwrap(), 1);
    });
}

#[tokio::test]
async fn test_branch_version_two_branches() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();
    let conn = ConnectBuilder::new(uri)
        .read_consistency_interval(Duration::from_secs(0))
        .execute()
        .await
        .unwrap();

    let table = conn
        .create_table("my_table", sample_rows(vec![0]))
        .execute()
        .await
        .unwrap();
    let fork_point = table.version().await.unwrap();

    // two branches off the same point, each advanced once so they reach the
    // SAME version number with divergent data
    let exp1 = table.create_branch("exp1", fork_point).await.unwrap();
    let exp2 = table.create_branch("exp2", fork_point).await.unwrap();
    exp1.add(sample_rows(vec![10])).execute().await.unwrap();
    exp2.add(sample_rows(vec![20])).execute().await.unwrap();
    let v1 = exp1.version().await.unwrap();
    let v2 = exp2.version().await.unwrap();
    assert_eq!(v1, v2, "both branches must reach the same version number");

    // that shared version number resolves to each branch's own data
    let at1 = table.checkout_branch("exp1", Some(v1)).await.unwrap();
    assert_eq!(at1.count_rows(Some("i = 10".to_string())).await.unwrap(), 1);
    assert_eq!(at1.count_rows(Some("i = 20".to_string())).await.unwrap(), 0);
    let at2 = table.checkout_branch("exp2", Some(v2)).await.unwrap();
    assert_eq!(at2.count_rows(Some("i = 20".to_string())).await.unwrap(), 1);
    assert_eq!(at2.count_rows(Some("i = 10".to_string())).await.unwrap(), 0);
}

#[tokio::test]
async fn test_create_branch_from_tag_on_branch_with_same_version_as_main() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();
    let conn = ConnectBuilder::new(uri)
        .read_consistency_interval(Duration::from_secs(0))
        .execute()
        .await
        .unwrap();

    let table = conn
        .create_table("my_table", sample_rows(vec![0]))
        .execute()
        .await
        .unwrap();
    let fork_point = table.version().await.unwrap();

    // Advance exp and main to the same version number with different rows.
    let exp = table.create_branch("exp", fork_point).await.unwrap();
    exp.add(sample_rows(vec![10])).execute().await.unwrap();
    let exp_version = exp.version().await.unwrap();
    table.add(sample_rows(vec![100])).execute().await.unwrap();
    assert_eq!(exp_version, table.version().await.unwrap());

    // Tag exp at that shared version number. The tag must keep exp's branch
    // identity, so forking from it sees exp's snapshot rather than main's
    // version with the same number.
    let mut tags = exp.tags().await.unwrap();
    tags.create("exp-v2", exp_version).await.unwrap();

    let from_tag = table
        .create_branch(
            "from-tag",
            lance::dataset::refs::Ref::Tag("exp-v2".to_string()),
        )
        .await
        .unwrap();
    assert_eq!(from_tag.current_branch().as_deref(), Some("from-tag"));
    assert_eq!(
        from_tag
            .count_rows(Some("i = 10".to_string()))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        from_tag
            .count_rows(Some("i = 100".to_string()))
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn test_branch_name_validation() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();
    let conn = ConnectBuilder::new(uri).execute().await.unwrap();
    let table = conn
        .create_table("my_table", some_sample_data())
        .execute()
        .await
        .unwrap();

    // every entry point rejects an empty name instead of passing it down
    assert!(matches!(
        table.create_branch("", 1u64).await,
        Err(Error::InvalidInput { .. })
    ));
    assert!(matches!(
        table.checkout_branch("", None).await,
        Err(Error::InvalidInput { .. })
    ));
    assert!(matches!(
        table.delete_branch("").await,
        Err(Error::InvalidInput { .. })
    ));
    // an empty source branch is rejected too
    assert!(matches!(
        table
            .create_branch(
                "ok",
                lance::dataset::refs::Ref::Version(Some(String::new()), None)
            )
            .await,
        Err(Error::InvalidInput { .. })
    ));
}

#[tokio::test]
async fn test_branch_handle_tracks_concurrent_writes() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();

    // interval = 0 so every read checks storage for new commits
    let conn = ConnectBuilder::new(uri)
        .read_consistency_interval(Duration::from_secs(0))
        .execute()
        .await
        .unwrap();
    let table = conn
        .create_table("my_table", some_sample_data())
        .execute()
        .await
        .unwrap();
    let v1 = table.version().await.unwrap();

    // two independent handles on the same branch
    let writer = table.create_branch("exp", v1).await.unwrap();
    let reader = conn
        .open_table("my_table")
        .branch("exp")
        .execute()
        .await
        .unwrap();
    assert_eq!(reader.count_rows(None).await.unwrap(), 1);

    // a concurrent write on the branch is visible to the other handle, which
    // tracks the branch's HEAD (not main's)
    writer.add(some_sample_data()).execute().await.unwrap();
    assert_eq!(reader.count_rows(None).await.unwrap(), 2);
    // main is untouched
    assert_eq!(table.count_rows(None).await.unwrap(), 1);
}

#[tokio::test]
async fn test_branch_handle_without_consistency_interval_is_pinned() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();

    // default interval (None): handles do not auto-refresh
    let conn = ConnectBuilder::new(uri).execute().await.unwrap();
    let table = conn
        .create_table("my_table", some_sample_data())
        .execute()
        .await
        .unwrap();
    let v1 = table.version().await.unwrap();

    let writer = table.create_branch("exp", v1).await.unwrap();
    let reader = conn
        .open_table("my_table")
        .branch("exp")
        .execute()
        .await
        .unwrap();
    assert_eq!(reader.count_rows(None).await.unwrap(), 1);

    // without a consistency interval the reader stays on the version it
    // opened, exactly like a main-branch handle...
    writer.add(some_sample_data()).execute().await.unwrap();
    assert_eq!(reader.count_rows(None).await.unwrap(), 1);

    // ...until it explicitly refreshes
    reader.checkout_latest().await.unwrap();
    assert_eq!(reader.count_rows(None).await.unwrap(), 2);
}

#[tokio::test]
async fn test_dynamic_select() {
    let tc = new_test_connection().await.unwrap();
    let db = tc.connection;

    let table = db
        .create_table("test", some_sample_data())
        .execute()
        .await
        .unwrap();

    let query = table.query().select(Select::dynamic(&[("i_alias", "i")]));

    let result = query.execute().await;
    let batches = result
        .expect("should have result")
        .try_collect::<Vec<_>>()
        .await
        .unwrap();

    for batch in batches {
        assert!(batch.column_by_name("i_alias").is_some());
    }
}

#[tokio::test]
async fn test_list_indices_after_another_client_adds_indexed_column() {
    let tc = new_test_connection().await.unwrap();
    let client = tc.reconnect(Duration::ZERO).await.unwrap();
    let table = client
        .create_table(
            "test",
            arrow_array::record_batch!(("w", Int32, [1])).unwrap(),
        )
        .execute()
        .await
        .unwrap();
    table
        .create_index(&["w"], Index::Auto)
        .name("w__btree".into())
        .execute()
        .await
        .unwrap();
    let indices = table.list_indices().await.unwrap();
    assert_eq!(indices.len(), 1);
    assert_eq!(indices[0].columns, ["w"]);

    let version = table.version().await.unwrap();
    let other_client = tc.reconnect(Duration::ZERO).await.unwrap();
    let historical = other_client.open_table("test").execute().await.unwrap();
    historical.checkout(version).await.unwrap();
    historical.schema().await.unwrap();

    let writer = other_client.open_table("test").execute().await.unwrap();
    writer
        .add_columns()
        .transform(NewColumnTransform::SqlExpressions(vec![(
            "i".into(),
            "CAST(NULL AS BIGINT)".into(),
        )]))
        .execute()
        .await
        .unwrap();
    writer
        .create_index(&["i"], Index::Auto)
        .name("i__btree".into())
        .execute()
        .await
        .unwrap();

    let fresh_client = tc.reconnect(Duration::ZERO).await.unwrap();
    let fresh = fresh_client.open_table("test").execute().await.unwrap();
    let fresh_indices = fresh.list_indices().await.unwrap();
    assert_eq!(fresh_indices.len(), 2);
    assert!(fresh_indices.iter().any(|index| index.columns == ["i"]));
    assert!(table.index_stats("i__btree").await.unwrap().is_some());

    let historical_indices = historical.list_indices().await.unwrap();
    assert_eq!(historical_indices.len(), 1);
    assert_eq!(historical_indices[0].columns, ["w"]);
    assert_eq!(historical.version().await.unwrap(), version);

    let indices = table.list_indices().await.unwrap();
    assert_eq!(indices.len(), 2);
    assert!(indices.iter().any(|index| index.columns == ["i"]));
    assert!(indices.iter().any(|index| index.columns == ["w"]));
}

fn some_sample_data() -> Box<dyn arrow_array::RecordBatchReader + Send> {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)])),
        vec![Arc::new(Int32Array::from(vec![1]))],
    )
    .unwrap();
    let schema = batch.schema().clone();
    let batch = Ok(batch);

    Box::new(RecordBatchIterator::new(vec![batch], schema))
}

/// A single-batch reader holding the given `i` (Int32) values. Lets a test
/// write distinguishable rows so it can assert data provenance, not row count.
fn sample_rows(values: Vec<i32>) -> Box<dyn arrow_array::RecordBatchReader + Send> {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)])),
        vec![Arc::new(Int32Array::from(values))],
    )
    .unwrap();
    let schema = batch.schema().clone();

    Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema))
}

#[tokio::test]
async fn test_read_consistency_interval() {
    use crate::utils::background_cache::clock;

    let intervals = vec![
        None,
        Some(0),
        Some(100), // 100 ms
    ];

    for interval in intervals {
        let data = some_sample_data();

        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let conn1 = ConnectBuilder::new(uri).execute().await.unwrap();
        let table1 = conn1
            .create_empty_table("my_table", RecordBatchReader::schema(&data))
            .execute()
            .await
            .unwrap();

        let mut conn2 = ConnectBuilder::new(uri);
        if let Some(interval) = interval {
            conn2 = conn2.read_consistency_interval(std::time::Duration::from_millis(interval));
        }
        let conn2 = conn2.execute().await.unwrap();
        let table2 = conn2.open_table("my_table").execute().await.unwrap();

        // Freeze the consistency clock now that `table2` has seeded its cache, so the
        // interval only elapses when this test advances it. Otherwise the write and
        // count_rows calls below race the real 100ms interval, which a loaded CI
        // runner loses. Must come after open_table: creating the cache clears the mock.
        clock::pin();

        assert_eq!(table1.count_rows(None).await.unwrap(), 0);
        assert_eq!(table2.count_rows(None).await.unwrap(), 0);

        table1.add(data).execute().await.unwrap();
        assert_eq!(table1.count_rows(None).await.unwrap(), 1);

        match interval {
            None => {
                assert_eq!(table2.count_rows(None).await.unwrap(), 0);
                table2.checkout_latest().await.unwrap();
                assert_eq!(table2.count_rows(None).await.unwrap(), 1);
            }
            Some(0) => {
                assert_eq!(table2.count_rows(None).await.unwrap(), 1);
            }
            Some(100) => {
                assert_eq!(table2.count_rows(None).await.unwrap(), 0);
                clock::advance_by(Duration::from_millis(100));
                assert_eq!(table2.count_rows(None).await.unwrap(), 1);
            }
            _ => unreachable!(),
        }
    }
}

#[tokio::test]
async fn test_time_travel_write() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();

    let conn = ConnectBuilder::new(uri)
        .read_consistency_interval(Duration::from_secs(0))
        .execute()
        .await
        .unwrap();
    let table = conn
        .create_table("my_table", some_sample_data())
        .execute()
        .await
        .unwrap();
    let version = table.version().await.unwrap();
    table.add(some_sample_data()).execute().await.unwrap();
    let latest_version = table.version().await.unwrap();
    let opened = conn
        .open_table("my_table")
        .version(version)
        .execute()
        .await
        .unwrap();
    table.checkout(version).await.unwrap();
    assert!(table.add(some_sample_data()).execute().await.is_err());
    for pinned_table in [&table, &opened] {
        let mut merge = pinned_table.merge_insert(&["i"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let err = merge.execute(sample_rows(vec![300])).await.unwrap_err();
        assert!(matches!(err, Error::InvalidInput { message }
            if message == "table cannot be modified when a specific version is checked out"));
        assert_eq!(pinned_table.version().await.unwrap(), version);
        assert_eq!(pinned_table.count_rows(None).await.unwrap(), 1);
    }

    table.checkout_latest().await.unwrap();
    assert_eq!(table.version().await.unwrap(), latest_version);
    assert_eq!(table.count_rows(None).await.unwrap(), 2);
    let mut merge = table.merge_insert(&["i"]);
    merge.when_not_matched_insert_all();
    let result = merge.execute(sample_rows(vec![300])).await.unwrap();
    assert_eq!(result.num_inserted_rows, 1);
    assert_eq!(table.count_rows(None).await.unwrap(), 3);
}

#[tokio::test]
async fn test_update_dataset_config() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();

    let conn = ConnectBuilder::new(uri)
        .read_consistency_interval(Duration::from_secs(0))
        .execute()
        .await
        .unwrap();

    let table = conn
        .create_table("my_table", some_sample_data())
        .execute()
        .await
        .unwrap();
    let native_tbl = table.as_native().unwrap();

    let manifest = native_tbl.manifest().await.unwrap();
    let base_config_len = manifest.config.len();

    native_tbl
        .update_config(vec![("test_key1".to_string(), "test_val1".to_string())])
        .await
        .unwrap();

    let manifest = native_tbl.manifest().await.unwrap();
    assert_eq!(manifest.config.len(), 1 + base_config_len);
    assert_eq!(
        manifest.config.get("test_key1"),
        Some(&"test_val1".to_string())
    );

    native_tbl
        .update_config(vec![("test_key2".to_string(), "test_val2".to_string())])
        .await
        .unwrap();
    let manifest = native_tbl.manifest().await.unwrap();
    assert_eq!(manifest.config.len(), 2 + base_config_len);
    assert_eq!(
        manifest.config.get("test_key1"),
        Some(&"test_val1".to_string())
    );
    assert_eq!(
        manifest.config.get("test_key2"),
        Some(&"test_val2".to_string())
    );

    native_tbl
        .update_config(vec![(
            "test_key2".to_string(),
            "test_val2_update".to_string(),
        )])
        .await
        .unwrap();
    let manifest = native_tbl.manifest().await.unwrap();
    assert_eq!(manifest.config.len(), 2 + base_config_len);
    assert_eq!(
        manifest.config.get("test_key1"),
        Some(&"test_val1".to_string())
    );
    assert_eq!(
        manifest.config.get("test_key2"),
        Some(&"test_val2_update".to_string())
    );

    native_tbl.delete_config_keys(&["test_key1"]).await.unwrap();
    let manifest = native_tbl.manifest().await.unwrap();
    assert_eq!(manifest.config.len(), 1 + base_config_len);
    assert_eq!(
        manifest.config.get("test_key2"),
        Some(&"test_val2_update".to_string())
    );
}

#[tokio::test]
async fn test_schema_metadata_config() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();

    let conn = ConnectBuilder::new(uri)
        .read_consistency_interval(Duration::from_secs(0))
        .execute()
        .await
        .unwrap();
    let table = conn
        .create_table("my_table", some_sample_data())
        .execute()
        .await
        .unwrap();

    let native_tbl = table.as_native().unwrap();
    let schema = native_tbl.schema().await.unwrap();
    let metadata = schema.metadata();
    assert_eq!(metadata.len(), 0);

    native_tbl
        .replace_schema_metadata(vec![("test_key1".to_string(), "test_val1".to_string())])
        .await
        .unwrap();

    let schema = native_tbl.schema().await.unwrap();
    let metadata = schema.metadata();
    assert_eq!(metadata.len(), 1);
    assert_eq!(metadata.get("test_key1"), Some(&"test_val1".to_string()));

    native_tbl
        .replace_schema_metadata(vec![
            ("test_key1".to_string(), "test_val1_update".to_string()),
            ("test_key2".to_string(), "test_val2".to_string()),
        ])
        .await
        .unwrap();
    let schema = native_tbl.schema().await.unwrap();
    let metadata = schema.metadata();
    assert_eq!(metadata.len(), 2);
    assert_eq!(
        metadata.get("test_key1"),
        Some(&"test_val1_update".to_string())
    );
    assert_eq!(metadata.get("test_key2"), Some(&"test_val2".to_string()));

    native_tbl
        .replace_schema_metadata(vec![(
            "test_key2".to_string(),
            "test_val2_update".to_string(),
        )])
        .await
        .unwrap();
    let schema = native_tbl.schema().await.unwrap();
    let metadata = schema.metadata();
    assert_eq!(
        metadata.get("test_key2"),
        Some(&"test_val2_update".to_string())
    );
}

#[tokio::test]
pub async fn test_field_metadata_update() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();

    let conn = ConnectBuilder::new(uri)
        .read_consistency_interval(Duration::from_secs(0))
        .execute()
        .await
        .unwrap();
    let table = conn
        .create_table("my_table", some_sample_data())
        .execute()
        .await
        .unwrap();

    let native_tbl = table.as_native().unwrap();
    let schema = native_tbl.manifest().await.unwrap().schema;

    let field = schema.field("i").unwrap();
    assert_eq!(field.metadata.len(), 0);

    native_tbl
        .replace_schema_metadata(vec![(
            "test_key2".to_string(),
            "test_val2_update".to_string(),
        )])
        .await
        .unwrap();

    let schema = native_tbl.schema().await.unwrap();
    let metadata = schema.metadata();
    assert_eq!(metadata.len(), 1);
    assert_eq!(
        metadata.get("test_key2"),
        Some(&"test_val2_update".to_string())
    );

    native_tbl
        .update_field_metadata(&[
            FieldMetadataUpdate::new("i").set("test_field_key1", "test_field_val1")
        ])
        .await
        .unwrap();

    let schema = native_tbl.manifest().await.unwrap().schema;
    let field = schema.field("i").unwrap();
    assert_eq!(field.metadata.len(), 1);
    assert_eq!(
        field.metadata.get("test_field_key1"),
        Some(&"test_field_val1".to_string())
    );
}

#[tokio::test]
async fn test_table_metadata_config_and_schema_metadata() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();

    let conn = ConnectBuilder::new(uri)
        .read_consistency_interval(Duration::from_secs(0))
        .execute()
        .await
        .unwrap();
    let table = conn
        .create_table("my_table", some_sample_data())
        .execute()
        .await
        .unwrap();

    assert!(table.metadata().await.unwrap().is_empty());
    assert!(table.schema_metadata().await.unwrap().is_empty());

    // Table metadata: set, merge, remove, replace
    let updated = table
        .update_metadata(
            MetadataUpdate::new()
                .set("owner", "ml")
                .set("env", "staging"),
        )
        .await
        .unwrap();
    assert_eq!(updated.get("owner"), Some(&"ml".to_string()));
    assert_eq!(updated.get("env"), Some(&"staging".to_string()));
    assert_eq!(table.metadata().await.unwrap(), updated);

    let updated = table
        .update_metadata(MetadataUpdate::new().set("env", "prod").remove("owner"))
        .await
        .unwrap();
    assert_eq!(updated.get("owner"), None);
    assert_eq!(updated.get("env"), Some(&"prod".to_string()));

    let updated = table
        .update_metadata(MetadataUpdate::new().set("fresh", "true").replace())
        .await
        .unwrap();
    assert_eq!(updated.len(), 1);
    assert_eq!(updated.get("fresh"), Some(&"true".to_string()));

    // Schema metadata: set, remove, replace
    let updated_schema = table
        .update_schema_metadata(MetadataUpdate::new().set("k1", "v1").set("k2", "v2"))
        .await
        .unwrap();
    assert_eq!(updated_schema, table.schema_metadata().await.unwrap());
    let base: &dyn BaseTable = table.base_table().as_ref();
    assert_eq!(base.schema_metadata().await.unwrap(), updated_schema);
    let updated_schema = table
        .update_schema_metadata(MetadataUpdate::new().remove("k1"))
        .await
        .unwrap();
    assert_eq!(updated_schema.get("k1"), None);
    assert_eq!(updated_schema.get("k2"), Some(&"v2".to_string()));

    // Table config: set, remove
    let base_config = table.config().await.unwrap();
    let updated_cfg = table
        .update_config(MetadataUpdate::new().set("custom_key", "custom_val"))
        .await
        .unwrap();
    assert_eq!(updated_cfg.len(), base_config.len() + 1);
    assert_eq!(
        updated_cfg.get("custom_key"),
        Some(&"custom_val".to_string())
    );
    let updated_cfg = table
        .update_config(MetadataUpdate::new().remove("custom_key"))
        .await
        .unwrap();
    assert_eq!(updated_cfg, base_config);
}

#[tokio::test]
async fn test_table_metadata_update_preserves_function_bindings() {
    let table = computed_columns::test_support::bound_table().await;
    let key = computed_columns::FUNCTION_BINDINGS_META_KEY;
    let initial = table.schema_metadata().await.unwrap();

    table
        .update_schema_metadata(MetadataUpdate::new().set("old", "value"))
        .await
        .unwrap();
    for update in [
        MetadataUpdate::new().remove(key),
        MetadataUpdate::new().set(key, "invalid").replace(),
    ] {
        let error = table.update_schema_metadata(update).await.unwrap_err();
        assert!(matches!(error, Error::InvalidInput { .. }));
    }

    let updated = table
        .update_schema_metadata(MetadataUpdate::new().set("current", "value").replace())
        .await
        .unwrap();
    assert_eq!(updated[key], initial[key]);
    assert_eq!(updated["current"], "value");
    assert!(!updated.contains_key("old"));
    assert_eq!(table.schema_metadata().await.unwrap(), updated);
}

#[tokio::test]
async fn test_set_unenforced_primary_key() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("score", DataType::Float64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
            Arc::new(arrow_array::Float64Array::from(vec![1.0, 2.0, 3.0])),
        ],
    )
    .unwrap();
    let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
        Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone()));

    let conn = ConnectBuilder::new(uri)
        .read_consistency_interval(Duration::from_secs(0))
        .execute()
        .await
        .unwrap();
    let table = conn.create_table("t", reader).execute().await.unwrap();

    // Reject empty input.
    let err = table
        .set_unenforced_primary_key(Vec::<&str>::new())
        .await
        .expect_err("empty input should be rejected");
    assert!(matches!(err, Error::InvalidInput { .. }), "got {:?}", err);

    // Reject compound (multi-column) input.
    let err = table
        .set_unenforced_primary_key(["id", "name"])
        .await
        .expect_err("compound primary key should be rejected");
    assert!(matches!(err, Error::InvalidInput { .. }), "got {:?}", err);

    // Reject unknown column.
    let err = table
        .set_unenforced_primary_key(["nonexistent"])
        .await
        .expect_err("nonexistent column should be rejected");
    assert!(matches!(err, Error::InvalidInput { .. }), "got {:?}", err);

    // Reject unsupported dtype (Float64).
    let err = table
        .set_unenforced_primary_key(["score"])
        .await
        .expect_err("Float64 should be rejected");
    assert!(matches!(err, Error::InvalidInput { .. }), "got {:?}", err);

    // None of the rejected calls set a primary key.
    let lance_schema = table.as_native().unwrap().manifest().await.unwrap().schema;
    assert!(lance_schema.unenforced_primary_key().is_empty());

    // Happy path: set the primary key to "id".
    table.set_unenforced_primary_key(["id"]).await.unwrap();
    let lance_schema = table.as_native().unwrap().manifest().await.unwrap().schema;
    let pk = lance_schema.unenforced_primary_key();
    assert_eq!(pk.len(), 1);
    assert_eq!(pk[0].name, "id");
    // Position metadata is 1-indexed.
    assert_eq!(
        pk[0].metadata.get(LANCE_UNENFORCED_PRIMARY_KEY_POSITION),
        Some(&"1".to_string())
    );

    // The primary key is immutable: re-setting it is rejected, whether to
    // the same column or a different one.
    let err = table
        .set_unenforced_primary_key(["id"])
        .await
        .expect_err("re-setting the same primary key should be rejected");
    assert!(matches!(err, Error::InvalidInput { .. }), "got {:?}", err);
    let err = table
        .set_unenforced_primary_key(["name"])
        .await
        .expect_err("changing the primary key should be rejected");
    assert!(matches!(err, Error::InvalidInput { .. }), "got {:?}", err);

    // The primary key is unchanged after the rejected calls.
    let lance_schema = table.as_native().unwrap().manifest().await.unwrap().schema;
    let pk = lance_schema.unenforced_primary_key();
    assert_eq!(pk.len(), 1);
    assert_eq!(pk[0].name, "id");
}

#[tokio::test]
async fn test_set_unenforced_primary_key_commits_only_key_metadata() {
    use lance::dataset::transaction::Operation;
    use lance_core::datatypes::{
        LANCE_UNENFORCED_PRIMARY_KEY, LANCE_UNENFORCED_PRIMARY_KEY_POSITION,
    };

    let tmp_dir = tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false)
            .with_metadata(HashMap::from([("app.caption".into(), "Identifier".into())])),
    ]));
    let conn = ConnectBuilder::new(tmp_dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let table = conn
        .create_empty_table("t", schema)
        .execute()
        .await
        .unwrap();

    table.set_unenforced_primary_key(["id"]).await.unwrap();

    let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
    let field = dataset.schema().field("id").unwrap();
    assert_eq!(field.metadata["app.caption"], "Identifier");
    assert_eq!(field.metadata[LANCE_UNENFORCED_PRIMARY_KEY_POSITION], "1");
    let transaction = dataset.read_transaction().await.unwrap().unwrap();
    let Operation::UpdateConfig {
        field_metadata_updates,
        ..
    } = transaction.operation
    else {
        panic!("expected a field metadata update");
    };
    assert_eq!(field_metadata_updates.len(), 1);
    let edit = &field_metadata_updates[&field.id];
    assert!(
        !edit.replace,
        "primary-key metadata must be a key-level edit"
    );
    let entries = edit
        .update_entries
        .iter()
        .map(|entry| (entry.key.as_str(), entry.value.as_deref()))
        .collect::<HashMap<_, _>>();
    assert_eq!(
        entries,
        HashMap::from([
            (LANCE_UNENFORCED_PRIMARY_KEY, None),
            (LANCE_UNENFORCED_PRIMARY_KEY_POSITION, Some("1")),
        ])
    );
}

#[tokio::test]
async fn test_set_unenforced_primary_key_concurrent() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3]))],
    )
    .unwrap();
    let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
        Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone()));

    // A long read-consistency interval keeps each handle pinned to the
    // version it opened, so the second handle commits against a stale
    // base — the same situation as two processes racing.
    let conn = ConnectBuilder::new(uri)
        .read_consistency_interval(Duration::from_secs(3600))
        .execute()
        .await
        .unwrap();
    conn.create_table("t", reader).execute().await.unwrap();

    let table_a = conn.open_table("t").execute().await.unwrap();
    let table_b = conn.open_table("t").execute().await.unwrap();

    // Handle A sets the primary key first.
    table_a.set_unenforced_primary_key(["id"]).await.unwrap();

    // Handle B committed against a stale base that had no primary key, so
    // its own up-front check did not see A's key. The commit itself must
    // still fail rather than silently overriding A's primary key. (The
    // cross-process race on a *different* column is caught by the Lance
    // commit layer.)
    let err = table_b
        .set_unenforced_primary_key(["id"])
        .await
        .expect_err("concurrent primary key commit on a stale base should fail");
    assert!(
        !matches!(err, Error::InvalidInput { .. }),
        "expected a commit-time conflict, not an up-front input error: {:?}",
        err
    );

    // The committed primary key is exactly what A set — no corruption.
    let fresh = conn.open_table("t").execute().await.unwrap();
    let lance_schema = fresh.as_native().unwrap().manifest().await.unwrap().schema;
    let pk = lance_schema.unenforced_primary_key();
    assert_eq!(pk.len(), 1);
    assert_eq!(pk[0].name, "id");
}

#[tokio::test]
async fn test_enable_rte() {
    use arrow_array::StringArray;
    use lance::dataset::mem_wal::DatasetMemWalExt;

    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
        ],
    )
    .unwrap();
    let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
        Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone()));

    let conn = ConnectBuilder::new(uri)
        .read_consistency_interval(Duration::from_secs(0))
        .execute()
        .await
        .unwrap();
    let table = conn.create_table("t", reader).execute().await.unwrap();
    table.set_unenforced_primary_key(["id"]).await.unwrap();

    // Reject num_buckets out of range.
    for bad in [0u32, 1025] {
        let err = table
            .enable_rte(RTEWriteSpec::bucket("id", bad))
            .await
            .expect_err("should reject");
        assert!(matches!(err, Error::InvalidInput { .. }), "got {:?}", err);
    }

    // Happy path: install spec; verify RTE details record it.
    table
        .enable_rte(RTEWriteSpec::bucket("id", 4))
        .await
        .unwrap();

    let native_tbl = table.as_native().unwrap();
    let dataset = native_tbl.dataset.get().await.unwrap();
    let details = dataset
        .mem_wal_index_details()
        .await
        .unwrap()
        .expect("MemWAL index should be initialized");
    assert_eq!(details.num_shards, 4);
    assert_eq!(details.sharding_specs.len(), 1);
    let installed = &details.sharding_specs[0];
    assert_eq!(installed.fields.len(), 1);
    let f = &installed.fields[0];
    assert_eq!(f.transform.as_deref(), Some("bucket"));
    assert_eq!(
        f.parameters.get("num_buckets").map(String::as_str),
        Some("4")
    );
    // Bucket parameters must hold only `num_buckets`.
    assert_eq!(f.parameters.len(), 1);

    // Mutation rejected.
    let err = table
        .enable_rte(RTEWriteSpec::bucket("id", 8))
        .await
        .expect_err("mutation should be rejected");
    assert!(matches!(err, Error::InvalidInput { .. }), "got {:?}", err);
}

/// A spec is refused on a table without an unenforced primary key, for every
/// sharding mode, and a refused spec leaves nothing installed.
#[tokio::test]
async fn test_enable_rte_requires_primary_key() {
    use lance::dataset::mem_wal::DatasetMemWalExt;

    let tmp_dir = tempdir().unwrap();
    let conn = ConnectBuilder::new(tmp_dir.path().to_str().unwrap())
        .read_consistency_interval(Duration::from_secs(0))
        .execute()
        .await
        .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(arrow_array::Int64Array::from(vec![1, 2]))],
    )
    .unwrap();
    let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
        Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema));
    let table = conn.create_table("t", reader).execute().await.unwrap();
    let installed = |table: &Table| {
        let table = table.clone();
        async move {
            let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
            dataset.mem_wal_index_details().await.unwrap().is_some()
        }
    };

    for spec in [
        RTEWriteSpec::unsharded(),
        RTEWriteSpec::bucket("id", 4),
        RTEWriteSpec::identity("id"),
    ] {
        let err = table.enable_rte(spec).await.unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("primary key")),
            "got {err:?}"
        );
        assert!(!installed(&table).await);
    }

    table.set_unenforced_primary_key(["id"]).await.unwrap();
    table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
    assert!(installed(&table).await);
}

#[tokio::test]
async fn test_enable_rte_unsharded() {
    use lance::dataset::mem_wal::DatasetMemWalExt;

    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(arrow_array::Int64Array::from(vec![1]))],
    )
    .unwrap();
    let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
        Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone()));
    let conn = ConnectBuilder::new(uri)
        .read_consistency_interval(Duration::from_secs(0))
        .execute()
        .await
        .unwrap();
    let table = conn.create_table("t", reader).execute().await.unwrap();
    table.set_unenforced_primary_key(["id"]).await.unwrap();

    table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

    let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
    let details = dataset
        .mem_wal_index_details()
        .await
        .unwrap()
        .expect("MemWAL index should be initialized");
    assert_eq!(details.num_shards, 1);
    assert_eq!(details.sharding_specs.len(), 1);
    let f = &details.sharding_specs[0].fields[0];
    assert_eq!(f.transform.as_deref(), Some("unsharded"));
    assert!(f.source_ids.is_empty());
}

#[tokio::test]
async fn test_enable_rte_identity() {
    use lance::dataset::mem_wal::DatasetMemWalExt;

    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
        ],
    )
    .unwrap();
    let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
        Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone()));
    let conn = ConnectBuilder::new(uri)
        .read_consistency_interval(Duration::from_secs(0))
        .execute()
        .await
        .unwrap();
    let table = conn.create_table("t", reader).execute().await.unwrap();
    table.set_unenforced_primary_key(["id"]).await.unwrap();

    table
        .enable_rte(
            RTEWriteSpec::identity("region")
                .with_writer_config_defaults([("durable_write", "false")]),
        )
        .await
        .unwrap();

    let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
    let details = dataset
        .mem_wal_index_details()
        .await
        .unwrap()
        .expect("MemWAL index should be initialized");
    // Identity sharding records an open-ended shard count.
    assert_eq!(details.num_shards, 0);
    assert_eq!(details.sharding_specs.len(), 1);
    let f = &details.sharding_specs[0].fields[0];
    assert_eq!(f.transform.as_deref(), Some("identity"));
    // Writer config defaults round-trip into the MemWAL index.
    assert_eq!(
        details
            .writer_config_defaults
            .get("durable_write")
            .map(String::as_str),
        Some("false")
    );
}

#[tokio::test]
async fn test_disable_rte() {
    use lance::dataset::mem_wal::DatasetMemWalExt;

    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(arrow_array::Int64Array::from(vec![1]))],
    )
    .unwrap();
    let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
        Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone()));
    let conn = ConnectBuilder::new(uri)
        .read_consistency_interval(Duration::from_secs(0))
        .execute()
        .await
        .unwrap();
    let table = conn.create_table("t", reader).execute().await.unwrap();
    table.set_unenforced_primary_key(["id"]).await.unwrap();

    // unset errors when no spec is set.
    table.disable_rte().await.unwrap_err();

    // Install a spec, then unset it.
    table
        .enable_rte(RTEWriteSpec::bucket("id", 4))
        .await
        .unwrap();
    {
        let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
        assert!(dataset.mem_wal_index_details().await.unwrap().is_some());
    }

    table.disable_rte().await.unwrap();
    {
        let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
        assert!(dataset.mem_wal_index_details().await.unwrap().is_none());
    }

    // A second unset errors; a fresh spec can still be installed afterwards.
    table.disable_rte().await.unwrap_err();
    table
        .enable_rte(RTEWriteSpec::bucket("id", 8))
        .await
        .unwrap();
    {
        let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
        assert!(dataset.mem_wal_index_details().await.unwrap().is_some());
    }
}

#[tokio::test]
async fn test_get_rte_spec() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
        ],
    )
    .unwrap();
    let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
        Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone()));
    let conn = ConnectBuilder::new(uri)
        .read_consistency_interval(Duration::from_secs(0))
        .execute()
        .await
        .unwrap();
    let table = conn.create_table("t", reader).execute().await.unwrap();
    table.set_unenforced_primary_key(["id"]).await.unwrap();

    // No spec installed yet.
    assert_eq!(table.get_rte_spec().await.unwrap(), None);

    // A real scalar index is needed to name it as a maintained index.
    table
        .create_index(&["id"], Index::Auto)
        .execute()
        .await
        .unwrap();
    let idx_name = table.list_indices().await.unwrap()[0].name.clone();

    // Bucket spec round-trips exactly, including the routing column (recovered
    // from its field id), maintained indexes, and writer config defaults.
    let spec = RTEWriteSpec::bucket("id", 4)
        .with_maintained_indexes(vec![idx_name.clone()])
        .with_writer_config_defaults([
            ("durable_write", "false"),
            ("compaction_mode", "by_reference"),
            ("custom_option", "keep"),
            ("lance:custom_option", "keep"),
        ]);
    table.enable_rte(spec.clone()).await.unwrap();
    assert_eq!(table.get_rte_spec().await.unwrap(), Some(spec.clone()));
    let reopened = conn.open_table("t").execute().await.unwrap();
    assert_eq!(reopened.get_rte_spec().await.unwrap(), Some(spec));

    // After unset, no spec is reported.
    table.disable_rte().await.unwrap();
    assert_eq!(table.get_rte_spec().await.unwrap(), None);

    // Identity sharding round-trips (column recovered from the schema).
    // A spec left at its default round-trips as the default: what is stored
    // is the intent to maintain everything, not the set it resolves to now.
    let spec = RTEWriteSpec::identity("region");
    table.enable_rte(spec.clone()).await.unwrap();
    assert_eq!(table.get_rte_spec().await.unwrap(), Some(spec));
    table.disable_rte().await.unwrap();

    // Unsharded round-trips (no routing column).
    let spec = RTEWriteSpec::unsharded();
    table.enable_rte(spec.clone()).await.unwrap();
    assert_eq!(table.get_rte_spec().await.unwrap(), Some(spec));
}

/// The maintained set defaults to every index on the table. A named index
/// the memtable cannot build fails the install, because the caller asked
/// for it; an unnamed one is skipped, because it arrived by existing.
#[tokio::test]
async fn test_enable_rte_infers_maintained_indexes() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
        ],
    )
    .unwrap();
    let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
        Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone()));
    let conn = ConnectBuilder::new(uri)
        .read_consistency_interval(Duration::from_secs(0))
        .execute()
        .await
        .unwrap();
    let table = conn.create_table("t", reader).execute().await.unwrap();
    table.set_unenforced_primary_key(["id"]).await.unwrap();

    table
        .create_index(&["id"], Index::BTree(Default::default()))
        .name("id_btree".to_string())
        .execute()
        .await
        .unwrap();
    table
        .create_index(&["tag"], Index::Bitmap(Default::default()))
        .name("tag_bitmap".to_string())
        .execute()
        .await
        .unwrap();

    // Explicitly naming the bitmap index fails before anything commits.
    let err = table
        .enable_rte(
            RTEWriteSpec::unsharded().with_maintained_indexes(vec!["tag_bitmap".to_string()]),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::InvalidInput { ref message } if message.contains("tag_bitmap")),
        "expected the bitmap index to be rejected, got {err:?}"
    );
    assert_eq!(table.get_rte_spec().await.unwrap(), None);

    // The default names nothing, so the bitmap is skipped rather than
    // refusing the table: it is maintained by existing, not by being asked
    // for. The intent is what is stored, not the set it resolves to today.
    table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
    assert_eq!(
        table
            .get_rte_spec()
            .await
            .unwrap()
            .unwrap()
            .maintained_indexes(),
        None,
        "an unnamed set is stored as the intent to maintain everything"
    );

    // Narrowing to a named subset: unset first, since an installed spec
    // cannot be set over.
    table.disable_rte().await.unwrap();
    table
        .enable_rte(RTEWriteSpec::unsharded().with_maintained_indexes(vec!["id_btree".to_string()]))
        .await
        .unwrap();
    assert_eq!(
        table
            .get_rte_spec()
            .await
            .unwrap()
            .unwrap()
            .maintained_indexes(),
        Some(["id_btree".to_string()].as_slice())
    );

    // Opting out entirely is distinct from the default.
    table.disable_rte().await.unwrap();
    table
        .enable_rte(RTEWriteSpec::unsharded().with_maintained_indexes(Vec::new()))
        .await
        .unwrap();
    assert_eq!(
        table
            .get_rte_spec()
            .await
            .unwrap()
            .unwrap()
            .maintained_indexes(),
        Some([].as_slice())
    );

    // An installed spec is never set over, whatever the new one asks for,
    // and the refused call leaves it alone.
    let err = table
        .enable_rte(RTEWriteSpec::bucket("id", 4))
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::InvalidInput { ref message }
            if message.contains("already set")),
        "expected the repeat to be refused, got {err:?}"
    );
    assert_eq!(
        table
            .get_rte_spec()
            .await
            .unwrap()
            .unwrap()
            .maintained_indexes(),
        Some([].as_slice()),
        "a refused call changes nothing"
    );
}
