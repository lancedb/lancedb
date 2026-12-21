// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! RTE (MemWAL) tombstone delete path.
//!
//! When a table has an [`RTEWriteSpec`](crate::table::RTEWriteSpec) installed,
//! [`execute_lsm_delete`] parses the primary-key predicate into a key batch and
//! delegates shard routing, live-row counting, and tombstone appends to
//! [`crate::table::merge::lsm::execute_lsm_delete`].

mod pk_predicate;

use arrow_schema::Schema as ArrowSchema;
use lance::Dataset;
use lance_index::mem_wal::MemWalIndexDetails;

use super::DeleteResult;
use crate::table::{NativeTable, Predicate};
use crate::{Error, Result};

/// Execute a delete against an Embedded RTE table by writing tombstones to the
/// MemWAL shard writer.
pub async fn execute_lsm_delete(
    table: &NativeTable,
    dataset: &Dataset,
    details: MemWalIndexDetails,
    predicate: Predicate<'_>,
) -> Result<DeleteResult> {
    let pk_columns: Vec<String> = dataset
        .schema()
        .unenforced_primary_key()
        .iter()
        .map(|f| f.name.clone())
        .collect();
    if pk_columns.is_empty() {
        return Err(Error::Runtime {
            message: "delete: table has an RTE write spec but no unenforced primary key"
                .to_string(),
        });
    }
    if details
        .writer_config_defaults
        .get("enable_memtable")
        .is_some_and(|v| v == "false")
    {
        return Err(Error::InvalidInput {
            message:
                "delete: RTE delete is only supported in memtable mode (enable_memtable = true)"
                    .to_string(),
        });
    }
    let arrow_schema = ArrowSchema::from(dataset.schema());
    let key_batch = pk_predicate::parse_pk_predicate(predicate, &arrow_schema, &pk_columns)?;
    let pk_filter = pk_predicate::build_pk_filter_expr(&pk_columns, &key_batch)?;
    crate::table::merge::lsm::execute_lsm_delete(
        table,
        dataset,
        details,
        &pk_columns,
        key_batch,
        pk_filter,
    )
    .await
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::{
        Array, FixedSizeListArray, Float32Array, Int32Array, RecordBatch, RecordBatchIterator,
        StringArray, StructArray,
    };
    use arrow_schema::{DataType, Field, Fields, Schema};
    use futures::TryStreamExt;
    use lance_core::datatypes::LANCE_UNENFORCED_PRIMARY_KEY_POSITION;
    use lance_index::scalar::FullTextSearchQuery;

    use super::super::DeleteResult;
    use crate::expr::{col, is_in, lit};
    use crate::index::Index;
    use crate::index::vector::IvfFlatIndexBuilder;
    use crate::query::{ExecutableQuery, QueryBase};
    use crate::table::RTEWriteSpec;
    use crate::{Error, Table, connect};

    fn kv_batch(ids: &[i32], values: &[i32]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("v", DataType::Int32, false),
            ])),
            vec![
                Arc::new(Int32Array::from(ids.to_vec())),
                Arc::new(Int32Array::from(values.to_vec())),
            ],
        )
        .unwrap()
    }

    fn region_batch_with_composite_pk(rows_in: &[(i32, &str, i32)]) -> RecordBatch {
        let pk1 = HashMap::from([(
            LANCE_UNENFORCED_PRIMARY_KEY_POSITION.to_string(),
            "1".to_string(),
        )]);
        let pk2 = HashMap::from([(
            LANCE_UNENFORCED_PRIMARY_KEY_POSITION.to_string(),
            "2".to_string(),
        )]);
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false).with_metadata(pk1),
                Field::new("region", DataType::Utf8, false).with_metadata(pk2),
                Field::new("v", DataType::Int32, false),
            ])),
            vec![
                Arc::new(Int32Array::from_iter_values(rows_in.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter_values(rows_in.iter().map(|r| r.1))),
                Arc::new(Int32Array::from_iter_values(rows_in.iter().map(|r| r.2))),
            ],
        )
        .unwrap()
    }

    fn region_batch(rows_in: &[(i32, &str, i32)]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("region", DataType::Utf8, false),
                Field::new("v", DataType::Int32, false),
            ])),
            vec![
                Arc::new(Int32Array::from_iter_values(rows_in.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter_values(rows_in.iter().map(|r| r.1))),
                Arc::new(Int32Array::from_iter_values(rows_in.iter().map(|r| r.2))),
            ],
        )
        .unwrap()
    }

    fn indexed_rows(ids: &[i32], category_of: impl Fn(i32) -> &'static str) -> RecordBatch {
        let flat = ids
            .iter()
            .flat_map(|id| [*id as f32, 0.0, 0.0, 0.0])
            .collect::<Vec<_>>();
        let vector_values = FixedSizeListArray::try_new(
            Arc::new(Field::new("item", DataType::Float32, true)),
            4,
            Arc::new(Float32Array::from(flat)),
            None,
        )
        .unwrap();
        let categories: Vec<&str> = ids.iter().copied().map(category_of).collect();
        let texts: Vec<String> = ids.iter().map(|id| format!("row{id}")).collect();
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("category", DataType::Utf8, false),
                Field::new("text", DataType::Utf8, false),
                Field::new("vector", vector_values.data_type().clone(), false),
            ])),
            vec![
                Arc::new(Int32Array::from(ids.to_vec())),
                Arc::new(StringArray::from(categories)),
                Arc::new(StringArray::from(texts)),
                Arc::new(vector_values),
            ],
        )
        .unwrap()
    }

    async fn upsert(table: &Table, batch: RecordBatch) {
        let schema = batch.schema();
        let mut merge = table.merge_insert(&[]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        merge
            .execute(Box::new(RecordBatchIterator::new([Ok(batch)], schema)))
            .await
            .unwrap();
    }

    async fn collect_ids(stream: crate::arrow::SendableRecordBatchStream) -> Vec<i32> {
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        let mut values = Vec::new();
        for batch in batches {
            let column = batch.column_by_name("id").unwrap();
            let array = column.as_any().downcast_ref::<Int32Array>().unwrap();
            values.extend(array.values().iter().copied());
        }
        values.sort_unstable();
        values
    }

    async fn rte_ids(table: &Table) -> Vec<i32> {
        collect_ids(table.query().use_rte(true).execute().await.unwrap()).await
    }

    async fn rte_id_regions(table: &Table) -> Vec<(i32, String)> {
        let batches = table
            .query()
            .use_rte(true)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let mut out = Vec::new();
        for batch in batches {
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let regions = batch
                .column_by_name("region")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                out.push((ids.value(row), regions.value(row).to_string()));
            }
        }
        out.sort();
        out
    }

    async fn add_index(table: &Table, column: &str, index: Index, name: &str) {
        table
            .create_index(&[column], index)
            .name(name.to_string())
            .execute()
            .await
            .unwrap();
    }

    async fn filtered(table: &Table, predicate: &str) -> Vec<i32> {
        let query = table.query().only_if(predicate).limit(100);
        collect_ids(query.execute().await.unwrap()).await
    }

    async fn matched(table: &Table, text: &str) -> Vec<i32> {
        let query = FullTextSearchQuery::new(text.into())
            .with_column("text".into())
            .unwrap();
        let search = table.query().full_text_search(query).limit(100);
        collect_ids(search.execute().await.unwrap()).await
    }

    async fn nearest(table: &Table, id: i32) -> Vec<i32> {
        let vector = vec![id as f32, 0.0, 0.0, 0.0];
        let query = table.query().nearest_to(vector).unwrap().limit(1);
        collect_ids(query.execute().await.unwrap()).await
    }

    #[tokio::test]
    async fn rte_delete_base_active_updated_and_reinsert() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("rte_del", kv_batch(&[1, 2, 3], &[10, 20, 30]))
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        // 3 updates base row 3; 4, 5, 6, 7 live only in the active memtable.
        upsert(&table, kv_batch(&[3, 4, 5], &[300, 40, 50])).await;
        upsert(&table, kv_batch(&[6, 7], &[60, 70])).await;
        assert_eq!(rte_ids(&table).await, vec![1, 2, 3, 4, 5, 6, 7]);

        // Base-only row.
        let r = table.delete("id = 1").await.unwrap();
        assert_eq!(
            r,
            DeleteResult {
                num_deleted_rows: 1,
                version: 0
            }
        );
        assert_eq!(rte_ids(&table).await, vec![2, 3, 4, 5, 6, 7]);

        // Active-memtable-only row.
        let r = table.delete("id = 4").await.unwrap();
        assert_eq!(
            r,
            DeleteResult {
                num_deleted_rows: 1,
                version: 0
            }
        );
        assert_eq!(rte_ids(&table).await, vec![2, 3, 5, 6, 7]);

        // Row present in both base and active memtable (updated).
        let r = table.delete("id = 3").await.unwrap();
        assert_eq!(
            r,
            DeleteResult {
                num_deleted_rows: 1,
                version: 0
            }
        );
        assert_eq!(rte_ids(&table).await, vec![2, 5, 6, 7]);

        // Mixed base + active memtable + missing key.
        let r = table.delete("id IN (2, 5, 7, 999)").await.unwrap();
        assert_eq!(
            r,
            DeleteResult {
                num_deleted_rows: 3,
                version: 0
            }
        );
        assert_eq!(rte_ids(&table).await, vec![6]);

        // Already-deleted key reports 0.
        let r = table.delete("id = 4").await.unwrap();
        assert_eq!(
            r,
            DeleteResult {
                num_deleted_rows: 0,
                version: 0
            }
        );
        assert_eq!(rte_ids(&table).await, vec![6]);

        // Duplicate key in IN list counts once.
        let r = table.delete("id IN (6, 6)").await.unwrap();
        assert_eq!(
            r,
            DeleteResult {
                num_deleted_rows: 1,
                version: 0
            }
        );
        assert!(rte_ids(&table).await.is_empty());

        // Re-inserting deleted keys makes them visible again, and they can be deleted again.
        upsert(&table, kv_batch(&[3, 4], &[3000, 4000])).await;
        assert_eq!(rte_ids(&table).await, vec![3, 4]);
        let r = table.delete("id = 3").await.unwrap();
        assert_eq!(
            r,
            DeleteResult {
                num_deleted_rows: 1,
                version: 0
            }
        );
        assert_eq!(rte_ids(&table).await, vec![4]);
    }

    #[tokio::test]
    async fn rte_delete_persists_across_close_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let conn = connect(uri).execute().await.unwrap();
        let table = conn
            .create_table("rte_reopen", kv_batch(&[1, 2, 3], &[10, 20, 30]))
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        upsert(&table, kv_batch(&[4, 5], &[40, 50])).await;
        table.close_rte_writers().await.unwrap();

        // Reopen: writer must replay / read flushed SSTables before counting & tombstoning.
        let conn2 = connect(uri).execute().await.unwrap();
        let table2 = conn2.open_table("rte_reopen").execute().await.unwrap();
        assert_eq!(rte_ids(&table2).await, vec![1, 2, 3, 4, 5]);

        let r = table2.delete("id IN (2, 4)").await.unwrap();
        assert_eq!(
            r,
            DeleteResult {
                num_deleted_rows: 2,
                version: 0
            }
        );
        assert_eq!(rte_ids(&table2).await, vec![1, 3, 5]);
        table2.close_rte_writers().await.unwrap();

        // Reopen again: tombstones stay durable and hide both base (2) and RTE (4) rows.
        let conn3 = connect(uri).execute().await.unwrap();
        let table3 = conn3.open_table("rte_reopen").execute().await.unwrap();
        assert_eq!(rte_ids(&table3).await, vec![1, 3, 5]);
    }

    #[tokio::test]
    async fn rte_delete_expr_and_composite_pk() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        // Single-PK Expr deletes (i64 literal against i32 PK column).
        let single = conn
            .create_table("rte_expr_single", kv_batch(&[1, 2, 3], &[10, 20, 30]))
            .execute()
            .await
            .unwrap();
        single.set_unenforced_primary_key(["id"]).await.unwrap();
        single.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        upsert(&single, kv_batch(&[4, 5], &[40, 50])).await;

        let r = single.delete(&col("id").eq(lit(4_i64))).await.unwrap();
        assert_eq!(r.num_deleted_rows, 1);
        let r = single
            .delete(&is_in(col("id"), vec![lit(1_i64), lit(5_i64)]))
            .await
            .unwrap();
        assert_eq!(r.num_deleted_rows, 2);
        assert_eq!(rte_ids(&single).await, vec![2, 3]);

        // Composite-PK SQL tuple IN, SQL AND, and DataFusion Expr AND.
        let comp = conn
            .create_table(
                "rte_composite",
                region_batch_with_composite_pk(&[(1, "us", 10), (2, "us", 20)]),
            )
            .execute()
            .await
            .unwrap();
        comp.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        upsert(&comp, region_batch(&[(3, "eu", 30), (4, "eu", 40)])).await;

        let r = comp
            .delete("(id, region) IN ((1, 'us'), (4, 'eu'))")
            .await
            .unwrap();
        assert_eq!(r.num_deleted_rows, 2);
        assert_eq!(
            rte_id_regions(&comp).await,
            vec![(2, "us".to_string()), (3, "eu".to_string())]
        );

        let r = comp.delete("region = 'us' AND id = 2").await.unwrap();
        assert_eq!(r.num_deleted_rows, 1);

        let expr = col("id").eq(lit(3_i64)).and(col("region").eq(lit("eu")));
        let r = comp.delete(&expr).await.unwrap();
        assert_eq!(r.num_deleted_rows, 1);
        assert!(rte_id_regions(&comp).await.is_empty());
    }

    #[tokio::test]
    async fn rte_delete_rejects_non_pk_predicates() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("rte_reject", kv_batch(&[1, 2, 3], &[10, 20, 30]))
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        upsert(&table, kv_batch(&[4], &[40])).await;

        for pred in [
            "id > 1",
            "v = 10",
            "id = 1 OR id = 2",
            "true",
            "id NOT IN (1)",
        ] {
            let err = table.delete(pred).await.unwrap_err();
            assert!(
                matches!(err, Error::InvalidInput { .. }),
                "expected InvalidInput for `{pred}`, got {err:?}"
            );
        }
        // Nothing was deleted.
        assert_eq!(rte_ids(&table).await, vec![1, 2, 3, 4]);
    }

    #[tokio::test]
    async fn rte_delete_sharded_bucket_and_identity() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        // Bucket sharding: single-shard delete works, cross-bucket is rejected.
        let bucket = conn
            .create_table("rte_bucket", kv_batch(&[1, 2, 3, 4], &[1, 2, 3, 4]))
            .execute()
            .await
            .unwrap();
        bucket.set_unenforced_primary_key(["id"]).await.unwrap();
        bucket
            .enable_rte(RTEWriteSpec::bucket("id", 8))
            .await
            .unwrap();

        let r = bucket.delete("id = 1").await.unwrap();
        assert_eq!(r.num_deleted_rows, 1);
        assert_eq!(rte_ids(&bucket).await, vec![2, 3, 4]);

        // Cross-bucket delete in a single call is rejected.
        let err = bucket.delete("id IN (1, 2, 3, 4)").await.unwrap_err();
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.starts_with("delete:")),
            "expected delete single-bucket error, got {err:?}"
        );

        // Identity sharding where sharding column is NOT in the PK is rejected cleanly.
        let id_non_pk = conn
            .create_table("rte_id_non_pk", region_batch(&[(1, "us", 10)]))
            .execute()
            .await
            .unwrap();
        id_non_pk.set_unenforced_primary_key(["id"]).await.unwrap();
        id_non_pk
            .enable_rte(RTEWriteSpec::identity("region"))
            .await
            .unwrap();
        let err = id_non_pk.delete("id = 1").await.unwrap_err();
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.contains("not part of the primary key")),
            "expected sharding-column-not-in-pk error, got {err:?}"
        );

        // Identity sharding where sharding column IS part of composite PK.
        let id_pk = conn
            .create_table(
                "rte_id_pk",
                region_batch_with_composite_pk(&[(1, "us", 10), (2, "us", 20), (3, "eu", 30)]),
            )
            .execute()
            .await
            .unwrap();
        id_pk
            .enable_rte(RTEWriteSpec::identity("region"))
            .await
            .unwrap();

        // Cross-shard delete rejected.
        let err = id_pk
            .delete("(id, region) IN ((1, 'us'), (3, 'eu'))")
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }));

        // Same-shard delete succeeds.
        let r = id_pk
            .delete("(id, region) IN ((1, 'us'), (2, 'us'))")
            .await
            .unwrap();
        assert_eq!(r.num_deleted_rows, 2);

        // Switching shards without closing writers is rejected.
        let err = id_pk.delete("id = 3 AND region = 'eu'").await.unwrap_err();
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.contains("close_rte_writers")),
            "expected close_rte_writers error, got {err:?}"
        );

        // Closing writers allows deleting from the other shard.
        id_pk.close_rte_writers().await.unwrap();
        let r = id_pk.delete("id = 3 AND region = 'eu'").await.unwrap();
        assert_eq!(r.num_deleted_rows, 1);
        assert!(rte_id_regions(&id_pk).await.is_empty());
    }

    #[tokio::test]
    async fn rte_delete_rejects_wal_only_mode() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("rte_wal_only", kv_batch(&[1, 2], &[10, 20]))
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        let spec = RTEWriteSpec::unsharded().with_writer_config_defaults(HashMap::from([(
            "enable_memtable".to_string(),
            "false".to_string(),
        )]));
        table.enable_rte(spec).await.unwrap();

        let err = table.delete("id = 1").await.unwrap_err();
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.contains("memtable mode")),
            "expected memtable-mode error, got {err:?}"
        );
    }

    #[tokio::test]
    async fn rte_delete_hides_rows_in_vector_and_fts_search() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let base_ids: Vec<i32> = (0..8).collect();
        let table = conn
            .create_table("rte_indexed_delete", indexed_rows(&base_ids, |_| "base"))
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        let ivf = Index::IvfFlat(IvfFlatIndexBuilder::default().num_partitions(1));
        add_index(&table, "vector", ivf, "vector_idx").await;
        add_index(&table, "text", Index::FTS(Default::default()), "text_idx").await;
        add_index(&table, "id", Index::BTree(Default::default()), "id_idx").await;
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        // Add fresh rows via RTE.
        upsert(&table, indexed_rows(&[10, 11], |_| "fresh")).await;
        assert_eq!(matched(&table, "row0").await, vec![0]);
        assert_eq!(matched(&table, "row10").await, vec![10]);
        assert_eq!(nearest(&table, 0).await, vec![0]);
        assert_eq!(nearest(&table, 10).await, vec![10]);

        // Delete one base row (0) and one fresh RTE row (10).
        let r = table.delete("id IN (0, 10)").await.unwrap();
        assert_eq!(
            r,
            DeleteResult {
                num_deleted_rows: 2,
                version: 0
            }
        );

        // Both base and fresh rows are hidden across FTS, vector, and filtered scans.
        assert!(matched(&table, "row0").await.is_empty());
        assert!(matched(&table, "row10").await.is_empty());
        assert_eq!(matched(&table, "row11").await, vec![11]);
        assert_ne!(nearest(&table, 0).await, vec![0]);
        assert_ne!(nearest(&table, 10).await, vec![10]);
        assert_eq!(nearest(&table, 11).await, vec![11]);
        assert_eq!(filtered(&table, "category = 'fresh'").await, vec![11]);
    }

    #[tokio::test]
    async fn rte_delete_rejects_nested_struct_non_pk() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let meta_fields = Fields::from(vec![Field::new("id", DataType::Int32, false)]);
        let metadata = StructArray::try_new(
            meta_fields.clone(),
            vec![Arc::new(Int32Array::from(vec![99, 1]))],
            None,
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("metadata", DataType::Struct(meta_fields), false),
            ])),
            vec![Arc::new(Int32Array::from(vec![1, 2])), Arc::new(metadata)],
        )
        .unwrap();
        let table = conn
            .create_table("rte_nested_reject", batch)
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        let err = table.delete("metadata.id = 1").await.unwrap_err();
        assert!(
            matches!(err, Error::InvalidInput { .. }),
            "expected InvalidInput for nested struct field, got {err:?}"
        );
        // Neither row 1 nor row 2 was deleted.
        assert_eq!(rte_ids(&table).await, vec![1, 2]);
    }

    #[tokio::test]
    async fn rte_delete_large_composite_pk_batch() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let pk1 = HashMap::from([(
            LANCE_UNENFORCED_PRIMARY_KEY_POSITION.to_string(),
            "1".to_string(),
        )]);
        let pk2 = HashMap::from([(
            LANCE_UNENFORCED_PRIMARY_KEY_POSITION.to_string(),
            "2".to_string(),
        )]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false).with_metadata(pk1),
            Field::new("region", DataType::Int32, false).with_metadata(pk2),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![0, 100, 4095, 5000])),
                Arc::new(Int32Array::from(vec![0, 100, 4095, 5000])),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("rte_large_comp", batch)
            .execute()
            .await
            .unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        let tuples = (0..4096)
            .map(|i| format!("({i}, {i})"))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!("(id, region) IN ({tuples})");
        let res = table.delete(sql.as_str()).await.unwrap();
        assert_eq!(
            res,
            DeleteResult {
                num_deleted_rows: 3,
                version: 0
            }
        );
        assert_eq!(rte_ids(&table).await, vec![5000]);
    }

    #[tokio::test]
    async fn rte_delete_concurrent_exact_count() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("rte_concurrent", kv_batch(&[1, 2], &[10, 20]))
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        let results = futures::future::join_all((0..16).map(|_| table.delete("id = 1"))).await;
        let removed: u64 = results
            .into_iter()
            .map(|r| r.unwrap().num_deleted_rows)
            .sum();
        assert_eq!(removed, 1);
        assert_eq!(rte_ids(&table).await, vec![2]);
    }

    #[tokio::test]
    async fn rte_delete_concurrent_with_merge_insert_is_linearizable() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("rte_del_vs_upsert", kv_batch(&[0], &[0]))
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        // Warm the shard writer so both ops race on the same cached ShardWriterEntry.
        upsert(&table, kv_batch(&[0], &[1])).await;

        for id in 1..=32 {
            let pred = format!("id = {id}");
            let (del_res, ()) = tokio::join!(
                table.delete(pred.as_str()),
                upsert(&table, kv_batch(&[id], &[id]))
            );
            let removed = del_res.unwrap().num_deleted_rows;
            let visible = collect_ids(
                table
                    .query()
                    .use_rte(true)
                    .only_if(pred.as_str())
                    .execute()
                    .await
                    .unwrap(),
            )
            .await;
            // Only the two serial orders are valid:
            // - delete first -> removed == 0 and upsert's row is visible
            // - upsert first -> removed == 1 and tombstone hides the row
            match removed {
                0 => assert_eq!(
                    visible,
                    vec![id],
                    "delete reported 0 removed for id={id}, so concurrent upsert must remain visible"
                ),
                1 => assert!(
                    visible.is_empty(),
                    "delete reported 1 removed for id={id}, so row must be hidden"
                ),
                other => panic!("unexpected num_deleted_rows={other} for id={id}"),
            }
        }
    }
}
