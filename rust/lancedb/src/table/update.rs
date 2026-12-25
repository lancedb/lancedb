// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use lance::dataset::UpdateBuilder as LanceUpdateBuilder;
use serde::{Deserialize, Serialize};

use super::{BaseTable, NativeTable};
use crate::Error;
use crate::Result;

/// The result of an update operation
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct UpdateResult {
    #[serde(default, alias = "updated_rows")]
    pub rows_updated: u64,
    /// The commit version associated with the operation.
    #[serde(default)]
    pub version: u64,
}

/// A builder for configuring a [`crate::table::Table::update`] operation
#[derive(Debug, Clone)]
pub struct UpdateBuilder {
    parent: Arc<dyn BaseTable>,
    pub(crate) filter: Option<String>,
    pub(crate) columns: Vec<(String, String)>,
    pub(crate) retries: Option<u8>,
}

impl UpdateBuilder {
    pub(crate) fn new(parent: Arc<dyn BaseTable>) -> Self {
        Self {
            parent,
            filter: None,
            columns: Vec::new(),
            retries: None,
        }
    }

    /// Override the remote retry budget for this call. `0` disables retries.
    /// Ambiguous write results are never replayed. Ignored by embedded tables.
    pub fn retries(mut self, retries: u8) -> Self {
        self.retries = Some(retries);
        self
    }

    /// Limits the update operation to rows matching the given filter
    ///
    /// If a row does not match the filter then it will be left unchanged.
    pub fn only_if(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// Specifies a column to update
    ///
    /// This method may be called multiple times to update multiple columns
    ///
    /// The `update_expr` should be an SQL expression explaining how to calculate
    /// the new value for the column.  The expression will be evaluated against the
    /// previous row's value.
    pub fn column(
        mut self,
        column_name: impl Into<String>,
        update_expr: impl Into<String>,
    ) -> Self {
        self.columns.push((column_name.into(), update_expr.into()));
        self
    }

    /// Executes the update operation.
    ///
    /// Returns [`Error::InvalidInput`] if no columns are specified. Fails if this
    /// handle is checked out to a specific version, including when a concurrent
    /// checkout lands before the update captures its snapshot. The error is
    /// [`Error::InvalidInput`] on Embedded and [`Error::NotSupported`] on Enterprise.
    pub async fn execute(mut self) -> Result<UpdateResult> {
        if self.columns.is_empty() {
            Err(Error::InvalidInput {
                message: "at least one column must be specified in an update operation".to_string(),
            })
        } else {
            self.canonicalize_filter()?;
            self.parent.clone().update(self).await
        }
    }

    pub(crate) fn canonicalize_filter(&mut self) -> Result<()> {
        self.filter = self
            .filter
            .take()
            .map(|predicate| crate::expr::canonicalize_sql_predicate(&predicate))
            .transpose()?;
        Ok(())
    }
}

/// Internal implementation of the update logic
pub(crate) async fn execute_update(
    table: &NativeTable,
    mut update: UpdateBuilder,
) -> Result<UpdateResult> {
    update.canonicalize_filter()?;
    // 1. Capture one writable snapshot of the dataset
    let dataset = table.dataset.writable_dataset().await?;
    crate::materialized_view::ensure_not_a_view(&table.name, &dataset.schema().metadata, "update")?;
    super::computed_columns::ensure_not_written(
        &arrow_schema::Schema::from(dataset.schema()),
        update.columns.iter().map(|(name, _)| name.as_str()),
    )?;
    super::merge::lsm::ensure_no_unmerged_rows_for_update(table, &dataset).await?;

    // 2. Initialize the Lance Core builder
    let mut builder = LanceUpdateBuilder::new(dataset);

    // 3. Apply the filter (WHERE clause)
    if let Some(predicate) = update.filter {
        builder = builder.update_where(&predicate)?;
    }

    // 4. Apply the columns (SET clause)
    let written_columns = update
        .columns
        .iter()
        .map(|(column, _)| column.clone())
        .collect::<Vec<_>>();
    for (column, value) in update.columns {
        builder = builder.set(column, &value)?;
    }

    // 5. Execute the operation (Write new files)
    let operation = builder.build()?;
    let res = operation.execute().await?;
    let mut new_dataset = res.new_dataset.as_ref().clone();
    if res.rows_updated > 0
        && let Err(error) = super::freshness::preserve_function_freshness(
            &mut new_dataset,
            super::freshness::FunctionWrite::Update {
                columns: &written_columns,
            },
        )
        .await
    {
        log::warn!("update committed but Function freshness could not be preserved: {error}");
    }

    // 6. Update the table's view of the latest version
    let version = new_dataset.version().version;
    table.dataset.update(new_dataset);

    Ok(UpdateResult {
        rows_updated: res.rows_updated,
        version,
    })
}

#[cfg(test)]
mod tests {
    use crate::connect;
    use crate::connection::NamespaceClientPushdownOperation;
    use crate::query::QueryBase;
    use crate::query::{ExecutableQuery, Select};
    use crate::table::RTEWriteSpec;
    use crate::{Connection, Error, Table, connect_namespace};
    use arrow_array::{
        Array, BooleanArray, Date32Array, FixedSizeListArray, Float32Array, Float64Array,
        Int32Array, Int64Array, LargeStringArray, RecordBatch, RecordBatchIterator, StringArray,
        TimestampMillisecondArray, TimestampNanosecondArray, UInt32Array, record_batch,
    };
    use arrow_data::ArrayDataBuilder;
    use arrow_schema::{ArrowError, DataType, Field, Schema, TimeUnit};
    use futures::TryStreamExt;
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    #[tokio::test]
    async fn test_update_all_types() {
        let conn = connect("memory://")
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("int32", DataType::Int32, false),
            Field::new("int64", DataType::Int64, false),
            Field::new("uint32", DataType::UInt32, false),
            Field::new("string", DataType::Utf8, false),
            Field::new("large_string", DataType::LargeUtf8, false),
            Field::new("float32", DataType::Float32, false),
            Field::new("float64", DataType::Float64, false),
            Field::new("bool", DataType::Boolean, false),
            Field::new("date32", DataType::Date32, false),
            Field::new(
                "timestamp_ns",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                false,
            ),
            Field::new(
                "timestamp_ms",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(
                "vec_f32",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
                false,
            ),
            Field::new(
                "vec_f64",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float64, true)), 2),
                false,
            ),
        ]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from_iter_values(0..10)),
                Arc::new(Int64Array::from_iter_values(0..10)),
                Arc::new(UInt32Array::from_iter_values(0..10)),
                Arc::new(StringArray::from_iter_values(vec![
                    "a", "b", "c", "d", "e", "f", "g", "h", "i", "j",
                ])),
                Arc::new(LargeStringArray::from_iter_values(vec![
                    "a", "b", "c", "d", "e", "f", "g", "h", "i", "j",
                ])),
                Arc::new(Float32Array::from_iter_values((0..10).map(|i| i as f32))),
                Arc::new(Float64Array::from_iter_values((0..10).map(|i| i as f64))),
                Arc::new(Into::<BooleanArray>::into(vec![
                    true, false, true, false, true, false, true, false, true, false,
                ])),
                Arc::new(Date32Array::from_iter_values(0..10)),
                Arc::new(TimestampNanosecondArray::from_iter_values(0..10)),
                Arc::new(TimestampMillisecondArray::from_iter_values(0..10)),
                Arc::new(
                    create_fixed_size_list(
                        Float32Array::from_iter_values((0..20).map(|i| i as f32)),
                        2,
                    )
                    .unwrap(),
                ),
                Arc::new(
                    create_fixed_size_list(
                        Float64Array::from_iter_values((0..20).map(|i| i as f64)),
                        2,
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();

        let table = conn
            .create_table("my_table", batch)
            .execute()
            .await
            .unwrap();

        // check it can do update for each type
        let updates: Vec<(&str, &str)> = vec![
            ("string", "'foo'"),
            ("large_string", "'large_foo'"),
            ("int32", "1"),
            ("int64", "1"),
            ("uint32", "1"),
            ("float32", "1.0"),
            ("float64", "1.0"),
            ("bool", "true"),
            ("date32", "1"),
            ("timestamp_ns", "1"),
            ("timestamp_ms", "1"),
            ("vec_f32", "[1.0, 1.0]"),
            ("vec_f64", "[1.0, 1.0]"),
        ];

        let mut update_op = table.update();
        for (column, value) in updates {
            update_op = update_op.column(column, value);
        }
        update_op.execute().await.unwrap();

        let mut batches = table
            .query()
            .select(Select::columns(&[
                "string",
                "large_string",
                "int32",
                "int64",
                "uint32",
                "float32",
                "float64",
                "bool",
                "date32",
                "timestamp_ns",
                "timestamp_ms",
                "vec_f32",
                "vec_f64",
            ]))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let batch = batches.pop().unwrap();

        macro_rules! assert_column {
            ($column:expr, $array_type:ty, $expected:expr) => {
                let array = $column
                    .as_any()
                    .downcast_ref::<$array_type>()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>();
                for v in array {
                    assert_eq!(v, Some($expected));
                }
            };
        }

        assert_column!(batch.column(0), StringArray, "foo");
        assert_column!(batch.column(1), LargeStringArray, "large_foo");
        assert_column!(batch.column(2), Int32Array, 1);
        assert_column!(batch.column(3), Int64Array, 1);
        assert_column!(batch.column(4), UInt32Array, 1);
        assert_column!(batch.column(5), Float32Array, 1.0);
        assert_column!(batch.column(6), Float64Array, 1.0);
        assert_column!(batch.column(7), BooleanArray, true);
        assert_column!(batch.column(8), Date32Array, 1);
        assert_column!(batch.column(9), TimestampNanosecondArray, 1);
        assert_column!(batch.column(10), TimestampMillisecondArray, 1);

        let array = batch
            .column(11)
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>();
        for v in array {
            let v = v.unwrap();
            let f32array = v.as_any().downcast_ref::<Float32Array>().unwrap();
            for v in f32array {
                assert_eq!(v, Some(1.0));
            }
        }

        let array = batch
            .column(12)
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>();
        for v in array {
            let v = v.unwrap();
            let f64array = v.as_any().downcast_ref::<Float64Array>().unwrap();
            for v in f64array {
                assert_eq!(v, Some(1.0));
            }
        }
    }
    ///Two helper functions
    fn create_fixed_size_list<T: Array>(
        values: T,
        list_size: i32,
    ) -> Result<FixedSizeListArray, ArrowError> {
        let list_type = DataType::FixedSizeList(
            Arc::new(Field::new("item", values.data_type().clone(), true)),
            list_size,
        );
        let data = ArrayDataBuilder::new(list_type)
            .len(values.len() / list_size as usize)
            .add_child_data(values.into_data())
            .build()
            .unwrap();

        Ok(FixedSizeListArray::from(data))
    }

    fn make_test_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)]));
        RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from_iter_values(0..10))],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn test_update_with_predicate() {
        let conn = connect("memory://")
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();

        let batch = record_batch!(
            ("id", Int32, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
            (
                "name",
                Utf8,
                ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"]
            )
        )
        .unwrap();

        let table = conn
            .create_table("my_table", batch)
            .execute()
            .await
            .unwrap();

        table
            .update()
            .only_if("id > 5")
            .column("name", "'foo'")
            .execute()
            .await
            .unwrap();

        let mut batches = table
            .query()
            .select(Select::columns(&["id", "name"]))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        while let Some(batch) = batches.pop() {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>();
            let names = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>();
            for (i, name) in names.iter().enumerate() {
                let id = ids[i].unwrap();
                let name = name.unwrap();
                if id > 5 {
                    assert_eq!(name, "foo");
                } else {
                    assert_eq!(name, &format!("{}", (b'a' + id as u8) as char));
                }
            }
        }
    }

    #[tokio::test]
    async fn test_update_via_expr() {
        let conn = connect("memory://")
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();
        let tbl = conn
            .create_table("my_table", make_test_batch())
            .execute()
            .await
            .unwrap();
        assert_eq!(1, tbl.count_rows(Some("i == 0".to_string())).await.unwrap());
        tbl.update().column("i", "i+1").execute().await.unwrap();
        assert_eq!(0, tbl.count_rows(Some("i == 0".to_string())).await.unwrap());
    }

    #[tokio::test]
    async fn update_allows_function_inputs_but_protects_outputs() {
        let table = crate::table::computed_columns::test_support::bound_table().await;
        let result = table
            .update()
            .column("title", "'changed'")
            .execute()
            .await
            .unwrap();
        assert_eq!(result.rows_updated, 1);
        assert_eq!(
            table
                .count_rows(Some("title = 'changed' AND search_text = 'a b'".into()))
                .await
                .unwrap(),
            1
        );
        for column in ["search_text", "search_token_count"] {
            let version = table.version().await.unwrap();
            let err = table
                .update()
                .column("title", "'must not commit'")
                .column(column, "NULL")
                .execute()
                .await
                .unwrap_err();
            assert!(
                matches!(&err, crate::Error::InvalidInput { message }
                if message.contains("is computed") && message.contains("cannot be written directly")),
                "{column}: {err:?}"
            );
            assert_eq!(table.version().await.unwrap(), version);
        }
    }

    /// `id` is not nullable, as a primary key requires.
    fn rte_batch(ids: &[i32], values: &[i32]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("v", DataType::Int32, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids.to_vec())),
                Arc::new(Int32Array::from(values.to_vec())),
            ],
        )
        .unwrap()
    }

    async fn rte_table(dir: &tempfile::TempDir, spec: RTEWriteSpec) -> Table {
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        rte_table_in(&conn, spec).await
    }

    async fn rte_table_in(conn: &Connection, spec: RTEWriteSpec) -> Table {
        let batch = rte_batch(&[1, 2], &[10, 20]);
        let table = conn.create_table("t", batch).execute().await.unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(spec).await.unwrap();
        table
    }

    async fn rte_upsert(table: &Table, batch: RecordBatch) {
        let mut merge = table.merge_insert(&[]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let schema = batch.schema();
        merge
            .execute(Box::new(RecordBatchIterator::new([Ok(batch)], schema)))
            .await
            .unwrap();
    }

    async fn id_values(table: &Table) -> Vec<(i32, i32)> {
        let batches = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let column = |batch: &RecordBatch, name: &str| {
            batch[name]
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .to_vec()
        };
        let mut rows = batches
            .iter()
            .flat_map(|batch| column(batch, "id").into_iter().zip(column(batch, "v")))
            .collect::<Vec<_>>();
        rows.sort_unstable();
        rows
    }

    /// Every update is refused, whichever tier the matching rows are in, and
    /// neither the rows nor the base version change.
    async fn assert_update_rejected(table: &Table) {
        let version = table.version().await.unwrap();
        for filter in [Some("id = 1"), Some("id = 2"), Some("id = 3"), None] {
            let mut update = table.update().column("v", "0");
            if let Some(filter) = filter {
                update = update.only_if(filter);
            }
            let err = update.execute().await.unwrap_err();
            assert!(
                matches!(&err, Error::InvalidInput { message } if message.contains("merge_insert")),
                "{filter:?}: {err:?}"
            );
        }
        assert_eq!(table.version().await.unwrap(), version);
        assert_eq!(id_values(table).await, vec![(1, 10), (2, 21), (3, 31)]);
    }

    #[tokio::test]
    async fn test_update_rejected_with_unmerged_rte_rows() {
        let dir = tempfile::tempdir().unwrap();
        let table = rte_table(&dir, RTEWriteSpec::unsharded()).await;
        let fresh = rte_batch(&[2, 3], &[21, 31]);
        rte_upsert(&table, fresh).await;
        assert_update_rejected(&table).await;

        // The rows are still unmerged once the writer is gone.
        table.close_rte_writers().await.unwrap();
        assert_update_rejected(&table).await;
        let reopened = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap()
            .open_table("t")
            .execute()
            .await
            .unwrap();
        assert_update_rejected(&reopened).await;
    }

    /// With `durable_write` off, the rows are in this process's memtable only.
    #[tokio::test]
    async fn test_update_rejected_with_rte_rows_not_in_wal() {
        let dir = tempfile::tempdir().unwrap();
        let spec = RTEWriteSpec::unsharded().with_writer_config_defaults([
            ("durable_write", "false"),
            ("max_wal_flush_interval_ms", "60000"),
        ]);
        let table = rte_table(&dir, spec).await;
        let fresh = rte_batch(&[2, 3], &[21, 31]);
        rte_upsert(&table, fresh).await;
        assert_update_rejected(&table).await;
    }

    /// `UpdateTable` pushdown hands the update to the namespace, which also
    /// rewrites the base table only.
    #[tokio::test]
    async fn test_namespace_update_rejected_with_unmerged_rte_rows() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap().to_string();
        let conn = connect_namespace("dir", HashMap::from([("root".to_string(), root)]))
            .pushdown_operation(NamespaceClientPushdownOperation::UpdateTable)
            .execute()
            .await
            .unwrap();
        let table = rte_table_in(&conn, RTEWriteSpec::unsharded()).await;

        // Nothing has been written through the RTE yet.
        let update = table.update().only_if("id = 1").column("v", "10");
        assert_eq!(update.execute().await.unwrap().rows_updated, 1);

        rte_upsert(&table, rte_batch(&[2, 3], &[21, 31])).await;
        assert_update_rejected(&table).await;

        table.close_rte_writers().await.unwrap();
        assert_update_rejected(&table).await;
        let reopened = conn.open_table("t").execute().await.unwrap();
        assert_update_rejected(&reopened).await;
    }

    #[tokio::test]
    async fn test_update_with_rte_enabled_and_no_rte_rows() {
        let dir = tempfile::tempdir().unwrap();
        let table = rte_table(&dir, RTEWriteSpec::unsharded()).await;
        let result = table
            .update()
            .only_if("id = 1")
            .column("v", "v + 1")
            .execute()
            .await
            .unwrap();
        assert_eq!(result.rows_updated, 1);
        assert_eq!(id_values(&table).await, vec![(1, 11), (2, 20)]);
    }
}
