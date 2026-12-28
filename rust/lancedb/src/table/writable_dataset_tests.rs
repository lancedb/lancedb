// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator, record_batch};
use arrow_schema::{DataType, Field, Schema};
use lance::dataset::NewColumnTransform;

use crate::Table;
use crate::connect;
use crate::database::namespace::LanceNamespaceDatabase;
use crate::expr::{col, lit};
use crate::index::Index;
use crate::index::scalar::BTreeIndexBuilder;
use crate::table::optimize::{CompactionOptions, OptimizeAction};
use crate::table::schema_evolution::{FieldMetadataUpdate, MetadataUpdate};
use crate::table::{ColumnAlteration, RTEWriteSpec};

#[derive(Debug)]
pub struct CheckoutOnListVersionsNamespace {
    inner: Arc<dyn lance_namespace::LanceNamespace>,
    checkout_armed: Arc<AtomicBool>,
    handle: Arc<tokio::sync::Mutex<Option<Table>>>,
    switch_branch: Option<&'static str>,
}

#[async_trait::async_trait]
impl lance_namespace::LanceNamespace for CheckoutOnListVersionsNamespace {
    fn namespace_id(&self) -> String {
        self.inner.namespace_id()
    }

    async fn describe_table(
        &self,
        request: lance_namespace::models::DescribeTableRequest,
    ) -> lance_core::Result<lance_namespace::models::DescribeTableResponse> {
        self.inner.describe_table(request).await
    }

    async fn declare_table(
        &self,
        request: lance_namespace::models::DeclareTableRequest,
    ) -> lance_core::Result<lance_namespace::models::DeclareTableResponse> {
        self.inner.declare_table(request).await
    }

    async fn create_table(
        &self,
        request: lance_namespace::models::CreateTableRequest,
        request_data: bytes::Bytes,
    ) -> lance_core::Result<lance_namespace::models::CreateTableResponse> {
        self.inner.create_table(request, request_data).await
    }

    async fn create_table_version(
        &self,
        request: lance_namespace::models::CreateTableVersionRequest,
    ) -> lance_core::Result<lance_namespace::models::CreateTableVersionResponse> {
        self.inner.create_table_version(request).await
    }

    async fn describe_table_version(
        &self,
        request: lance_namespace::models::DescribeTableVersionRequest,
    ) -> lance_core::Result<lance_namespace::models::DescribeTableVersionResponse> {
        self.inner.describe_table_version(request).await
    }

    async fn list_table_versions(
        &self,
        request: lance_namespace::models::ListTableVersionsRequest,
    ) -> lance_core::Result<lance_namespace::models::ListTableVersionsResponse> {
        let response = self.inner.list_table_versions(request).await?;
        if self.checkout_armed.swap(false, Ordering::AcqRel)
            && let Some(handle) = self.handle.lock().await.take()
        {
            if let Some(branch) = self.switch_branch {
                handle
                    .dataset()
                    .unwrap()
                    .as_branch(branch)
                    .await
                    .map_err(|e| lance_core::Error::io(e.to_string()))?;
            } else {
                handle
                    .checkout(1)
                    .await
                    .map_err(|e| lance_core::Error::io(e.to_string()))?;
            }
        }
        Ok(response)
    }
}

async fn setup_checkout_race_table() -> (
    tempfile::TempDir,
    Table,
    Table,
    Arc<AtomicBool>,
    Arc<tokio::sync::Mutex<Option<Table>>>,
) {
    setup_race_table(None).await
}

async fn setup_race_table(
    switch_branch: Option<&'static str>,
) -> (
    tempfile::TempDir,
    Table,
    Table,
    Arc<AtomicBool>,
    Arc<tokio::sync::Mutex<Option<Table>>>,
) {
    let dir = tempfile::tempdir().unwrap();
    let inner = Arc::new(
        lance_namespace_impls::DirectoryNamespaceBuilder::new(dir.path().to_str().unwrap())
            .table_version_tracking_enabled(true)
            .build()
            .await
            .unwrap(),
    );
    let direct_db = LanceNamespaceDatabase::from_namespace_client(
        inner.clone(),
        "dir".into(),
        HashMap::new(),
        HashMap::new(),
        Some(Duration::ZERO),
        None,
        HashSet::new(),
    );
    let direct_conn = crate::Connection::new(
        Arc::new(direct_db),
        Arc::new(crate::embeddings::MemoryRegistry::new()),
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("val", DataType::Int32, true),
    ]));
    let make_batch = |ids: std::ops::Range<i32>| {
        let len = ids.len();
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from_iter_values(ids)),
                Arc::new(Int32Array::from(vec![0; len])),
            ],
        )
        .unwrap()
    };
    let other = direct_conn
        .create_table("t", make_batch(0..100))
        .execute()
        .await
        .unwrap();
    other.add(make_batch(100..200)).execute().await.unwrap();
    assert_eq!(other.version().await.unwrap(), 2);

    let checkout_armed = Arc::new(AtomicBool::new(false));
    let handle_slot = Arc::new(tokio::sync::Mutex::new(None));
    let race_ns = Arc::new(CheckoutOnListVersionsNamespace {
        inner,
        checkout_armed: checkout_armed.clone(),
        handle: handle_slot.clone(),
        switch_branch,
    });
    let race_db = LanceNamespaceDatabase::from_namespace_client(
        race_ns,
        "dir".into(),
        HashMap::new(),
        HashMap::new(),
        Some(Duration::ZERO),
        None,
        HashSet::new(),
    );
    let race_conn = crate::Connection::new(
        Arc::new(race_db),
        Arc::new(crate::embeddings::MemoryRegistry::new()),
    );
    let table = race_conn.open_table("t").execute().await.unwrap();
    assert_eq!(table.version().await.unwrap(), 2);
    *handle_slot.lock().await = Some(table.clone());
    (dir, table, other, checkout_armed, handle_slot)
}

pub fn assert_checked_out_error(err: crate::Error) {
    assert!(
        matches!(&err, crate::Error::InvalidInput { message } if message.contains("checked out")),
        "{err:?}"
    );
}

#[tokio::test]
async fn test_delete_sql_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    checkout_armed.store(true, Ordering::Release);
    let err = table.delete("id >= 100").await.unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(table.version().await.unwrap(), 1);
    assert_eq!(other.version().await.unwrap(), 2);
    assert_eq!(other.count_rows(None).await.unwrap(), 200);
}

#[tokio::test]
async fn test_delete_expr_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    let expr = col("id").gt_eq(lit(100));
    checkout_armed.store(true, Ordering::Release);
    let err = table.delete(&expr).await.unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(table.version().await.unwrap(), 1);
    assert_eq!(other.version().await.unwrap(), 2);
    assert_eq!(other.count_rows(None).await.unwrap(), 200);
}

#[tokio::test]
async fn test_update_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    checkout_armed.store(true, Ordering::Release);
    let err = table
        .update()
        .only_if("id >= 100")
        .column("val", "999")
        .execute()
        .await
        .unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(table.version().await.unwrap(), 1);
    assert_eq!(other.version().await.unwrap(), 2);
    assert_eq!(
        other
            .count_rows(Some("val = 999".to_string()))
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn test_merge_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    let mut native = table.as_native().unwrap().clone();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("extra", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![0, 1])),
            Arc::new(Int32Array::from(vec![10, 20])),
        ],
    )
    .unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    checkout_armed.store(true, Ordering::Release);
    let err = native.merge(reader, "id", "id").await.unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(table.version().await.unwrap(), 1);
    assert_eq!(other.version().await.unwrap(), 2);
}

#[tokio::test]
async fn test_merge_insert_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("val", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![0, 200])),
            Arc::new(Int32Array::from(vec![7, 8])),
        ],
    )
    .unwrap();
    let mut builder = table.merge_insert(&["id"]);
    builder
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    checkout_armed.store(true, Ordering::Release);
    let err = builder
        .execute(Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema)))
        .await
        .unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(table.version().await.unwrap(), 1);
    assert_eq!(other.version().await.unwrap(), 2);
    assert_eq!(other.count_rows(None).await.unwrap(), 200);
}

#[tokio::test]
async fn test_lsm_merge_insert_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    other.set_unenforced_primary_key(["id"]).await.unwrap();
    other.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
    assert_eq!(table.version().await.unwrap(), 4);

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("val", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![0, 200])),
            Arc::new(Int32Array::from(vec![7, 8])),
        ],
    )
    .unwrap();
    let mut builder = table.merge_insert(&["id"]);
    builder
        .when_matched_update_all(None)
        .when_not_matched_insert_all();
    checkout_armed.store(true, Ordering::Release);
    let err = builder
        .execute(Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema)))
        .await
        .unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(table.version().await.unwrap(), 1);
    assert_eq!(other.count_rows(None).await.unwrap(), 200);
    assert_eq!(
        other.count_rows(Some("val = 7".to_string())).await.unwrap(),
        0
    );
}

#[tokio::test]
async fn test_enable_rte_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    other.set_unenforced_primary_key(["id"]).await.unwrap();
    assert_eq!(table.version().await.unwrap(), 3);

    checkout_armed.store(true, Ordering::Release);
    let err = table
        .enable_rte(RTEWriteSpec::unsharded())
        .await
        .unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(table.version().await.unwrap(), 1);
    assert!(other.get_rte_spec().await.unwrap().is_none());
}

#[tokio::test]
async fn test_disable_rte_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    other.set_unenforced_primary_key(["id"]).await.unwrap();
    other.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
    assert_eq!(table.version().await.unwrap(), 4);

    checkout_armed.store(true, Ordering::Release);
    let err = table.disable_rte().await.unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(table.version().await.unwrap(), 1);
    assert!(other.get_rte_spec().await.unwrap().is_some());
}

#[tokio::test]
async fn test_update_metadata_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    checkout_armed.store(true, Ordering::Release);
    let err = table
        .update_metadata(MetadataUpdate::new().set("k", "v"))
        .await
        .unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(other.version().await.unwrap(), 2);
}

#[tokio::test]
async fn test_update_config_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    checkout_armed.store(true, Ordering::Release);
    let err = table
        .update_config(MetadataUpdate::new().set("lance.test", "1"))
        .await
        .unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(other.version().await.unwrap(), 2);
}

#[tokio::test]
async fn test_update_schema_metadata_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    checkout_armed.store(true, Ordering::Release);
    let err = table
        .update_schema_metadata(MetadataUpdate::new().set("k", "v"))
        .await
        .unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(other.version().await.unwrap(), 2);
}

#[tokio::test]
async fn test_native_update_config_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    checkout_armed.store(true, Ordering::Release);
    let err = table
        .as_native()
        .unwrap()
        .update_config([("lance.test".to_string(), "1".to_string())])
        .await
        .unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(other.version().await.unwrap(), 2);
}

#[tokio::test]
async fn test_add_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("val", DataType::Int32, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![200, 201])),
            Arc::new(Int32Array::from(vec![1, 2])),
        ],
    )
    .unwrap();
    checkout_armed.store(true, Ordering::Release);
    let err = table.add(batch).execute().await.unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(other.version().await.unwrap(), 2);
}

#[tokio::test]
async fn test_drop_index_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    other
        .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
        .name("id_idx".to_string())
        .execute()
        .await
        .unwrap();
    assert_eq!(table.version().await.unwrap(), 3);
    checkout_armed.store(true, Ordering::Release);
    let err = table.drop_index("id_idx").await.unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(other.version().await.unwrap(), 3);
    assert!(
        other
            .list_indices()
            .await
            .unwrap()
            .iter()
            .any(|idx| idx.name == "id_idx")
    );
}

#[tokio::test]
async fn test_optimize_compact_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    checkout_armed.store(true, Ordering::Release);
    let err = table
        .optimize(OptimizeAction::Compact {
            options: CompactionOptions::default(),
            remap_options: None,
        })
        .await
        .unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(other.version().await.unwrap(), 2);
}

#[tokio::test]
async fn test_optimize_prune_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    checkout_armed.store(true, Ordering::Release);
    let err = table
        .optimize(OptimizeAction::Prune {
            older_than: Some(chrono::Duration::zero()),
            delete_unverified: Some(false),
            error_if_tagged_old_versions: None,
        })
        .await
        .unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(other.version().await.unwrap(), 2);
}

#[tokio::test]
async fn test_optimize_index_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    checkout_armed.store(true, Ordering::Release);
    let err = table
        .optimize(OptimizeAction::Index(Default::default()))
        .await
        .unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(other.version().await.unwrap(), 2);
}

#[tokio::test]
async fn test_add_columns_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    checkout_armed.store(true, Ordering::Release);
    let err = table
        .add_columns()
        .transform(NewColumnTransform::SqlExpressions(vec![(
            "extra".to_string(),
            "id + 1".to_string(),
        )]))
        .execute()
        .await
        .unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(other.version().await.unwrap(), 2);
}

#[tokio::test]
async fn test_add_mixed_columns_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    checkout_armed.store(true, Ordering::Release);
    let err = table
        .add_columns()
        .transform(NewColumnTransform::SqlExpressions(vec![(
            "extra".to_string(),
            "id + 1".to_string(),
        )]))
        .transform(NewColumnTransform::AllNulls(Arc::new(Schema::new(vec![
            Field::new("opt", DataType::Int32, true),
        ]))))
        .execute()
        .await
        .unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(other.version().await.unwrap(), 2);
}

#[tokio::test]
async fn test_alter_columns_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    checkout_armed.store(true, Ordering::Release);
    let err = table
        .alter_columns(&[ColumnAlteration::new("val".to_string()).rename("val2".to_string())])
        .await
        .unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(other.version().await.unwrap(), 2);
}

#[tokio::test]
async fn test_drop_columns_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    checkout_armed.store(true, Ordering::Release);
    let err = table.drop_columns(&["val"]).await.unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(other.version().await.unwrap(), 2);
}

#[tokio::test]
async fn test_update_field_metadata_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    checkout_armed.store(true, Ordering::Release);
    let err = table
        .update_field_metadata(&[FieldMetadataUpdate::new("val").set("k", "v")])
        .await
        .unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(other.version().await.unwrap(), 2);
}

#[tokio::test]
async fn test_primary_key_rejects_concurrent_checkout_during_refresh() {
    let (_dir, table, other, checkout_armed, handle_slot) = setup_checkout_race_table().await;
    checkout_armed.store(true, Ordering::Release);
    let err = table.set_unenforced_primary_key(["id"]).await.unwrap_err();
    assert!(handle_slot.lock().await.is_none());
    assert_checked_out_error(err);
    assert_eq!(other.version().await.unwrap(), 2);
}

#[rstest::rstest]
#[tokio::test]
async fn test_writable_dataset_and_writes_after_drop_and_recreate(
    #[values(true, false)] checks_every_read: bool,
) {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut conn1 = connect(uri);
    if checks_every_read {
        conn1 = conn1.read_consistency_interval(Duration::ZERO);
    }
    let conn1 = conn1.execute().await.unwrap();
    let conn2 = connect(uri)
        .read_consistency_interval(Duration::ZERO)
        .execute()
        .await
        .unwrap();

    let v1 = record_batch!(("id", Int32, [0, 1, 2]), ("val", Int32, [0, 0, 0])).unwrap();
    let t1 = conn1.create_table("t", v1).execute().await.unwrap();
    let v2 = record_batch!(("id", Int32, [3, 4, 5]), ("val", Int32, [0, 0, 0])).unwrap();
    t1.add(v2).execute().await.unwrap();
    let v3 = record_batch!(("id", Int32, [6, 7, 8]), ("val", Int32, [0, 0, 0])).unwrap();
    t1.add(v3).execute().await.unwrap();
    assert_eq!(t1.version().await.unwrap(), 3);

    conn2.drop_table("t", &[]).await.unwrap();
    let recreated = record_batch!(("id", Int32, [10, 20, 30]), ("val", Int32, [1, 2, 3])).unwrap();
    conn2.create_table("t", recreated).execute().await.unwrap();

    if !checks_every_read {
        t1.checkout_latest().await.unwrap();
    }
    let dataset = t1.dataset().unwrap();
    let writable = dataset.writable_dataset().await.unwrap();
    assert_eq!(writable.version().version, 1);
    let snapshot = dataset.new_snapshot(None).await.unwrap();
    assert_eq!(snapshot.get().await.unwrap().version().version, 1);

    t1.delete("id = 10").await.unwrap();
    t1.update()
        .only_if("id = 20")
        .column("val", "200")
        .execute()
        .await
        .unwrap();

    let verify = conn2.open_table("t").execute().await.unwrap();
    assert_eq!(verify.count_rows(None).await.unwrap(), 2);
    assert_eq!(
        verify
            .count_rows(Some("id = 10".to_string()))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        verify
            .count_rows(Some("id = 20 AND val = 200".to_string()))
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn test_merge_insert_rejects_concurrent_as_branch_during_prepare_source() {
    use crate::query::ExecutableQuery;
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int32Type;
    use futures::StreamExt;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let conn = connect(uri).execute().await.unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("val", DataType::Int32, true),
    ]));
    let batch = |id: Vec<i32>, val: Vec<i32>| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(id)),
                Arc::new(Int32Array::from(val)),
            ],
        )
        .unwrap()
    };
    let table = conn
        .create_table("t", batch(vec![1, 2], vec![10, 20]))
        .execute()
        .await
        .unwrap();
    let exp = table.create_branch("exp", 1u64).await.unwrap();
    let update_batch = batch(vec![1], vec![99]);
    let switch_handle = table.clone();
    let stream: crate::arrow::SendableRecordBatchStream =
        Box::pin(crate::arrow::SimpleRecordBatchStream {
            schema,
            stream: futures::stream::once(async move {
                switch_handle
                    .dataset()
                    .unwrap()
                    .as_branch("exp")
                    .await
                    .unwrap();
                Ok(update_batch)
            }),
        });

    let mut merge = table.merge_insert(&["id"]);
    merge.when_matched_update_all(None);
    let err = merge.execute(stream).await.unwrap_err();
    assert!(
        matches!(&err, crate::Error::InvalidInput { message } if message.contains("branch") && message.contains("exp")),
        "{err:?}"
    );

    let main_check = conn.open_table("t").execute().await.unwrap();
    for handle in [main_check, exp] {
        let mut s = handle.query().execute().await.unwrap();
        let mut id1_val = None;
        while let Some(batch) = s.next().await {
            let batch = batch.unwrap();
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int32Type>();
            let vals = batch
                .column_by_name("val")
                .unwrap()
                .as_primitive::<Int32Type>();
            for i in 0..batch.num_rows() {
                if ids.value(i) == 1 {
                    id1_val = Some(vals.value(i));
                }
            }
        }
        assert_eq!(id1_val, Some(10));
    }
}

#[tokio::test]
#[cfg_attr(
    not(feature = "experimental-functions"),
    ignore = "requires experimental-functions"
)]
async fn test_refresh_column_async_rejects_concurrent_as_branch_before_job_runs() {
    use crate::query::ExecutableQuery;
    use arrow_array::Array;
    use futures::StreamExt;

    let (_dir, table, other, checkout_armed, handle_slot) = setup_race_table(Some("exp")).await;
    other
        .add_columns()
        .computed("doubled", "val * 2")
        .execute()
        .await
        .unwrap();
    other
        .create_branch("exp", other.version().await.unwrap())
        .await
        .unwrap();
    // Sync the wrapped handle to the schema with the declared computed column.
    table.checkout_latest().await.unwrap();

    let job = table.refresh_column_async("doubled").await.unwrap();
    checkout_armed.store(true, Ordering::Release);
    let err = match job.wait().await.unwrap_err() {
        crate::Error::JobFailed { failure, .. } => failure.source.expect("local job failure"),
        other => panic!("expected JobFailed, got {other:?}"),
    };
    assert!(handle_slot.lock().await.is_none());
    assert!(
        matches!(err.as_ref(), crate::Error::InvalidInput { message } if message.contains("branch") && message.contains("exp")),
        "{err:?}"
    );

    let exp_check = other.checkout_branch("exp", None).await.unwrap();
    let mut s = exp_check.query().execute().await.unwrap();
    let mut total_rows = 0usize;
    while let Some(batch) = s.next().await {
        let batch = batch.unwrap();
        let doubled = batch.column_by_name("doubled").unwrap();
        for i in 0..batch.num_rows() {
            assert!(doubled.is_null(i));
            total_rows += 1;
        }
    }
    assert_eq!(total_rows, 200);
}
