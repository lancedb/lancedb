// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! RTE (MemWAL) tombstone delete path.
//!
//! When a table has an [`RTEWriteSpec`](crate::table::RTEWriteSpec) installed,
//! [`execute_lsm_delete`] parses the primary-key predicate into a key batch and
//! delegates shard routing, live-row counting, and tombstone appends to
//! [`crate::table::merge::lsm::execute_lsm_delete`].

pub mod pk_predicate;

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
        Array, BinaryArray, FixedSizeListArray, Float32Array, Int32Array, RecordBatch,
        RecordBatchIterator, StringArray, StructArray,
    };
    use arrow_schema::{DataType, Field, Fields, Schema};
    use datafusion_common::ScalarValue;
    use futures::TryStreamExt;
    use lance_core::datatypes::LANCE_UNENFORCED_PRIMARY_KEY_POSITION;
    use lance_index::scalar::FullTextSearchQuery;

    use crate::expr::{col, is_in, lit};
    use crate::index::Index;
    use crate::index::vector::IvfFlatIndexBuilder;
    use crate::query::{ExecutableQuery, QueryBase};
    use crate::table::RTEWriteSpec;
    use crate::{Connection, Error, Table, connect};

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

    fn region_batch(rows: &[(i32, &str, i32)], composite_pk: bool) -> RecordBatch {
        let pk = |pos: &str| {
            HashMap::from([(
                LANCE_UNENFORCED_PRIMARY_KEY_POSITION.to_string(),
                pos.to_string(),
            )])
        };
        let mut id_field = Field::new("id", DataType::Int32, false);
        let mut region_field = Field::new("region", DataType::Utf8, false);
        if composite_pk {
            id_field = id_field.with_metadata(pk("1"));
            region_field = region_field.with_metadata(pk("2"));
        }
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                id_field,
                region_field,
                Field::new("v", DataType::Int32, false),
            ])),
            vec![
                Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.2))),
            ],
        )
        .unwrap()
    }

    async fn open_rte_table(
        conn: &Connection,
        name: &str,
        batch: RecordBatch,
        pk: Option<&str>,
        spec: RTEWriteSpec,
    ) -> Table {
        let table = conn.create_table(name, batch).execute().await.unwrap();
        if let Some(pk) = pk {
            table.set_unenforced_primary_key([pk]).await.unwrap();
        }
        table.enable_rte(spec).await.unwrap();
        table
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
        let mut values: Vec<i32> = batches
            .iter()
            .flat_map(|b| {
                b.column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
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

    #[tokio::test]
    async fn rte_delete_lifecycle_rejections_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let conn = connect(uri).execute().await.unwrap();
        let table = open_rte_table(
            &conn,
            "rte_del",
            kv_batch(&[1, 2, 3], &[10, 20, 30]),
            Some("id"),
            RTEWriteSpec::unsharded(),
        )
        .await;

        // 3 updates base row 3; 4..=7 live only in the active memtable.
        upsert(&table, kv_batch(&[3, 4, 5], &[300, 40, 50])).await;
        upsert(&table, kv_batch(&[6, 7], &[60, 70])).await;

        // Non-PK predicates are rejected and leave all rows untouched.
        for pred in [
            "id > 1",
            "v = 10",
            "id = 1 OR id = 2",
            "true",
            "id NOT IN (1)",
        ] {
            assert!(matches!(
                table.delete(pred).await.unwrap_err(),
                Error::InvalidInput { .. }
            ));
        }
        assert_eq!(rte_ids(&table).await, vec![1, 2, 3, 4, 5, 6, 7]);

        // Base-only (1), active-only (4), updated (3), mixed + missing (2, 5, 7, 999),
        // already-deleted (4), and duplicate IN keys (6, 6).
        for (pred, expected_deleted, expected_remaining) in [
            ("id = 1", 1, vec![2, 3, 4, 5, 6, 7]),
            ("id = 4", 1, vec![2, 3, 5, 6, 7]),
            ("id = 3", 1, vec![2, 5, 6, 7]),
            ("id IN (2, 5, 7, 999)", 3, vec![6]),
            ("id = 4", 0, vec![6]),
            ("id IN (6, 6)", 1, vec![]),
        ] {
            let r = table.delete(pred).await.unwrap();
            assert_eq!((r.num_deleted_rows, r.version), (expected_deleted, 0));
            assert_eq!(rte_ids(&table).await, expected_remaining);
        }

        // Re-inserting deleted keys makes them visible again; close & reopen preserves tombstones.
        upsert(&table, kv_batch(&[3, 4, 5], &[3000, 4000, 5000])).await;
        table.close_rte_writers().await.unwrap();

        let reopened = connect(uri)
            .execute()
            .await
            .unwrap()
            .open_table("rte_del")
            .execute()
            .await
            .unwrap();
        assert_eq!(rte_ids(&reopened).await, vec![3, 4, 5]);
        let r = reopened.delete("id IN (3, 4)").await.unwrap();
        assert_eq!((r.num_deleted_rows, r.version), (2, 0));
        reopened.close_rte_writers().await.unwrap();

        let reopened2 = connect(uri)
            .execute()
            .await
            .unwrap()
            .open_table("rte_del")
            .execute()
            .await
            .unwrap();
        assert_eq!(rte_ids(&reopened2).await, vec![5]);
    }

    #[tokio::test]
    async fn rte_delete_expr_composite_nested_and_large_batch() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        // Single-PK DataFusion Expr (i64 literal coerced into i32 PK column).
        let single = open_rte_table(
            &conn,
            "single",
            kv_batch(&[1, 2, 3], &[10, 20, 30]),
            Some("id"),
            RTEWriteSpec::unsharded(),
        )
        .await;
        upsert(&single, kv_batch(&[4, 5], &[40, 50])).await;
        assert_eq!(
            single
                .delete(&col("id").eq(lit(4_i64)))
                .await
                .unwrap()
                .num_deleted_rows,
            1
        );
        assert_eq!(
            single
                .delete(&is_in(col("id"), vec![lit(1_i64), lit(5_i64)]))
                .await
                .unwrap()
                .num_deleted_rows,
            2
        );
        assert_eq!(rte_ids(&single).await, vec![2, 3]);

        // Nested struct field `metadata.id = 1` must be rejected and not delete top-level `id = 1`.
        let meta_fields = Fields::from(vec![Field::new("id", DataType::Int32, false)]);
        let nested_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("metadata", DataType::Struct(meta_fields.clone()), false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(
                    StructArray::try_new(
                        meta_fields,
                        vec![Arc::new(Int32Array::from(vec![99, 1]))],
                        None,
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();
        let nested = open_rte_table(
            &conn,
            "nested",
            nested_batch,
            Some("id"),
            RTEWriteSpec::unsharded(),
        )
        .await;
        assert!(matches!(
            nested.delete("metadata.id = 1").await.unwrap_err(),
            Error::InvalidInput { .. }
        ));
        assert_eq!(rte_ids(&nested).await, vec![1, 2]);

        // Composite-PK SQL tuple IN, SQL AND, and DataFusion Expr AND.
        let comp = open_rte_table(
            &conn,
            "comp",
            region_batch(&[(1, "us", 10), (2, "us", 20)], true),
            None,
            RTEWriteSpec::unsharded(),
        )
        .await;
        upsert(&comp, region_batch(&[(3, "eu", 30), (4, "eu", 40)], false)).await;
        assert_eq!(
            comp.delete("(id, region) IN ((1, 'us'), (4, 'eu'))")
                .await
                .unwrap()
                .num_deleted_rows,
            2
        );
        assert_eq!(
            comp.delete("region = 'us' AND id = 2")
                .await
                .unwrap()
                .num_deleted_rows,
            1
        );
        let expr = col("id").eq(lit(3_i64)).and(col("region").eq(lit("eu")));
        assert_eq!(comp.delete(&expr).await.unwrap().num_deleted_rows, 1);
        assert!(rte_id_regions(&comp).await.is_empty());

        // Large 4,096-key composite-PK delete stays balanced (no stack overflow).
        let pk = |pos: &str| {
            HashMap::from([(
                LANCE_UNENFORCED_PRIMARY_KEY_POSITION.to_string(),
                pos.to_string(),
            )])
        };
        let large_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false).with_metadata(pk("1")),
                Field::new("region", DataType::Int32, false).with_metadata(pk("2")),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![0, 100, 4095, 5000])),
                Arc::new(Int32Array::from(vec![0, 100, 4095, 5000])),
            ],
        )
        .unwrap();
        let large =
            open_rte_table(&conn, "large", large_batch, None, RTEWriteSpec::unsharded()).await;
        let tuples = (0..4096)
            .map(|i| format!("({i}, {i})"))
            .collect::<Vec<_>>()
            .join(",");
        let res = large
            .delete(format!("(id, region) IN ({tuples})").as_str())
            .await
            .unwrap();
        assert_eq!((res.num_deleted_rows, res.version), (3, 0));
        assert_eq!(rte_ids(&large).await, vec![5000]);
    }

    #[tokio::test]
    async fn rte_delete_with_binary_primary_key() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let conn = connect(uri).execute().await.unwrap();
        for dtype in [DataType::Binary, DataType::LargeBinary] {
            let rows = |ids: &[i32]| {
                let keys = BinaryArray::from_iter_values(ids.iter().map(|id| [0xff, *id as u8]));
                RecordBatch::try_new(
                    Arc::new(Schema::new(vec![
                        Field::new("k", dtype.clone(), false),
                        Field::new("id", DataType::Int32, false),
                    ])),
                    vec![
                        arrow_cast::cast(&keys, &dtype).unwrap(),
                        Arc::new(Int32Array::from(ids.to_vec())),
                    ],
                )
                .unwrap()
            };
            let name = format!("binary_{dtype}");
            let table = open_rte_table(
                &conn,
                &name,
                rows(&[1, 2, 3]),
                Some("k"),
                RTEWriteSpec::unsharded(),
            )
            .await;
            // 3 updates a base row; 4..=6 live only in the active memtable.
            upsert(&table, rows(&[3, 4, 5, 6])).await;

            let deleted = table.delete("k IN (X'FF01', X'FF04', X'FF99')").await;
            assert_eq!(deleted.unwrap().num_deleted_rows, 2);
            assert_eq!(rte_ids(&table).await, vec![2, 3, 5, 6]);

            let key = |id: u8| lit(ScalarValue::Binary(Some(vec![0xff, id])));
            let deleted = table.delete(&is_in(col("k"), vec![key(3), key(5)])).await;
            assert_eq!(deleted.unwrap().num_deleted_rows, 2);
            assert_eq!(rte_ids(&table).await, vec![2, 6]);

            table.close_rte_writers().await.unwrap();
            let reopened = conn.open_table(&name).execute().await.unwrap();
            assert_eq!(rte_ids(&reopened).await, vec![2, 6]);
        }
    }

    #[tokio::test]
    async fn rte_delete_sharding_and_wal_only() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        // Bucket sharding: single-shard succeeds, cross-bucket rejected.
        let bucket = open_rte_table(
            &conn,
            "bucket",
            kv_batch(&[1, 2, 3, 4], &[1, 2, 3, 4]),
            Some("id"),
            RTEWriteSpec::bucket("id", 8),
        )
        .await;
        assert_eq!(bucket.delete("id = 1").await.unwrap().num_deleted_rows, 1);
        assert_eq!(rte_ids(&bucket).await, vec![2, 3, 4]);
        assert!(matches!(
            bucket.delete("id IN (1, 2, 3, 4)").await.unwrap_err(),
            Error::InvalidInput { ref message } if message.starts_with("delete:")
        ));

        // Identity sharding where sharding column is not in the PK is rejected.
        let id_non_pk = open_rte_table(
            &conn,
            "id_non_pk",
            region_batch(&[(1, "us", 10)], false),
            Some("id"),
            RTEWriteSpec::identity("region"),
        )
        .await;
        assert!(matches!(
            id_non_pk.delete("id = 1").await.unwrap_err(),
            Error::InvalidInput { ref message } if message.contains("not part of the primary key")
        ));

        // Identity sharding on a composite PK column: cross-shard & shard-switch rules.
        let id_pk = open_rte_table(
            &conn,
            "id_pk",
            region_batch(&[(1, "us", 10), (2, "us", 20), (3, "eu", 30)], true),
            None,
            RTEWriteSpec::identity("region"),
        )
        .await;
        assert!(matches!(
            id_pk
                .delete("(id, region) IN ((1, 'us'), (3, 'eu'))")
                .await
                .unwrap_err(),
            Error::InvalidInput { .. }
        ));
        assert_eq!(
            id_pk
                .delete("(id, region) IN ((1, 'us'), (2, 'us'))")
                .await
                .unwrap()
                .num_deleted_rows,
            2
        );
        assert!(matches!(
            id_pk.delete("id = 3 AND region = 'eu'").await.unwrap_err(),
            Error::InvalidInput { ref message } if message.contains("close_rte_writers")
        ));
        id_pk.close_rte_writers().await.unwrap();
        assert_eq!(
            id_pk
                .delete("id = 3 AND region = 'eu'")
                .await
                .unwrap()
                .num_deleted_rows,
            1
        );
        assert!(rte_id_regions(&id_pk).await.is_empty());

        // WAL-only mode (`enable_memtable = false`) rejects deletes.
        let wal_only = open_rte_table(
            &conn,
            "wal_only",
            kv_batch(&[1, 2], &[10, 20]),
            Some("id"),
            RTEWriteSpec::unsharded().with_writer_config_defaults(HashMap::from([(
                "enable_memtable".to_string(),
                "false".to_string(),
            )])),
        )
        .await;
        assert!(matches!(
            wal_only.delete("id = 1").await.unwrap_err(),
            Error::InvalidInput { ref message } if message.contains("memtable mode")
        ));
    }

    #[tokio::test]
    async fn rte_delete_hides_rows_in_vector_and_fts_search() {
        let make_rows = |ids: &[i32], cat: &'static str| {
            let flat: Vec<f32> = ids
                .iter()
                .flat_map(|id| [*id as f32, 0.0, 0.0, 0.0])
                .collect();
            let vectors = FixedSizeListArray::try_new(
                Arc::new(Field::new("item", DataType::Float32, true)),
                4,
                Arc::new(Float32Array::from(flat)),
                None,
            )
            .unwrap();
            let texts: Vec<String> = ids.iter().map(|id| format!("row{id}")).collect();
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("category", DataType::Utf8, false),
                    Field::new("text", DataType::Utf8, false),
                    Field::new("vector", vectors.data_type().clone(), false),
                ])),
                vec![
                    Arc::new(Int32Array::from(ids.to_vec())),
                    Arc::new(StringArray::from(vec![cat; ids.len()])),
                    Arc::new(StringArray::from(texts)),
                    Arc::new(vectors),
                ],
            )
            .unwrap()
        };

        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let base_ids: Vec<i32> = (0..8).collect();
        let table = conn
            .create_table("indexed", make_rows(&base_ids, "base"))
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        let ivf = Index::IvfFlat(IvfFlatIndexBuilder::default().num_partitions(1));
        for (col_name, idx) in [
            ("vector", ivf),
            ("text", Index::FTS(Default::default())),
            ("id", Index::BTree(Default::default())),
        ] {
            table
                .create_index(&[col_name], idx)
                .execute()
                .await
                .unwrap();
        }
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        upsert(&table, make_rows(&[10, 11], "fresh")).await;

        let fts = |q: &str| {
            let t = table.clone();
            let q = FullTextSearchQuery::new(q.into())
                .with_column("text".into())
                .unwrap();
            async move {
                collect_ids(
                    t.query()
                        .full_text_search(q)
                        .limit(100)
                        .execute()
                        .await
                        .unwrap(),
                )
                .await
            }
        };
        let nn = |id: i32| {
            let t = table.clone();
            async move {
                collect_ids(
                    t.query()
                        .nearest_to(vec![id as f32, 0.0, 0.0, 0.0])
                        .unwrap()
                        .limit(1)
                        .execute()
                        .await
                        .unwrap(),
                )
                .await
            }
        };

        let r = table.delete("id IN (0, 10)").await.unwrap();
        assert_eq!((r.num_deleted_rows, r.version), (2, 0));

        assert!(fts("row0").await.is_empty());
        assert!(fts("row10").await.is_empty());
        assert_eq!(fts("row11").await, vec![11]);
        assert_ne!(nn(0).await, vec![0]);
        assert_ne!(nn(10).await, vec![10]);
        assert_eq!(nn(11).await, vec![11]);
        assert_eq!(
            collect_ids(
                table
                    .query()
                    .only_if("category = 'fresh'")
                    .execute()
                    .await
                    .unwrap()
            )
            .await,
            vec![11]
        );
    }

    #[tokio::test]
    async fn rte_delete_concurrency() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = open_rte_table(
            &conn,
            "concurrent",
            kv_batch(&[0, 1], &[0, 10]),
            Some("id"),
            RTEWriteSpec::unsharded(),
        )
        .await;

        // 16 overlapping deletes of the same live row sum to exactly 1.
        let results = futures::future::join_all((0..16).map(|_| table.delete("id = 1"))).await;
        let removed: u64 = results
            .into_iter()
            .map(|r| r.unwrap().num_deleted_rows)
            .sum();
        assert_eq!(removed, 1);

        // Concurrent delete vs. merge_insert on absent keys only produces linearizable outcomes.
        for id in 2..=17 {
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
            match removed {
                0 => assert_eq!(visible, vec![id]),
                1 => assert!(visible.is_empty()),
                other => panic!("unexpected num_deleted_rows={other} for id={id}"),
            }
        }
    }
}
