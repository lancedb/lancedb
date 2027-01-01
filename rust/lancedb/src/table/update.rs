// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use lance::dataset::UpdateBuilder as LanceUpdateBuilder;
use serde::{Deserialize, Serialize};

use super::definition::embedding_columns;
use super::{BaseTable, NativeTable, computed_columns};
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
    ///
    /// Also fails on Embedded if the update would leave a stale embedding. See
    /// [`Table::update`](crate::table::Table::update).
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
    let schema = Arc::new(Schema::from(dataset.schema()));
    computed_columns::ensure_not_written(
        &schema,
        update.columns.iter().map(|(name, _)| name.as_str()),
    )?;
    ensure_no_stale_embeddings(&schema, &update.columns)?;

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

/// Reject an update that changes an embedding source column but keeps a vector
/// computed from its old value.
pub(super) fn ensure_no_stale_embeddings(
    schema: &SchemaRef,
    columns: &[(String, String)],
) -> Result<()> {
    for embedding in embedding_columns(schema)? {
        let source = &embedding.source_column;
        let vector = &embedding.vector_column;
        // A change of one field also changes the value of its whole column.
        let updates_source = columns
            .iter()
            .any(|(path, _)| computed_columns::root(path) == *source);
        let updates_vector = columns.iter().any(|(path, _)| {
            computed_columns::whole_column(path).is_ok_and(|column| column.as_ref() == Some(vector))
        });
        // Older versions could drop the vector column and keep its definition.
        let has_vector = schema.column_with_name(vector).is_some();
        if updates_source && !updates_vector && has_vector {
            return Err(Error::InvalidInput {
                message: format!(
                    "Updating embedding source column '{source}' requires updating vector column \
                     '{vector}' in the same call, because update does not compute embeddings"
                ),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::connect;
    use crate::query::QueryBase;
    use crate::query::{ExecutableQuery, Select};
    use arrow_array::{
        Array, BooleanArray, Date32Array, FixedSizeListArray, Float32Array, Float64Array,
        Int32Array, Int64Array, LargeStringArray, RecordBatch, StringArray, StructArray,
        TimestampMillisecondArray, TimestampNanosecondArray, UInt32Array, record_batch,
    };
    use arrow_data::ArrayDataBuilder;
    use arrow_schema::{ArrowError, DataType, Field, Schema, TimeUnit};
    use futures::TryStreamExt;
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

    /// The embedding of `text` into `vector`, as each SDK stores it.
    const PYTHON_EMBEDDING: (&str, &str) = (
        "embedding_functions",
        r#"[{"name": "test", "source_column": "text", "vector_column": "vector", "model": {}}]"#,
    );
    const TYPESCRIPT_EMBEDDING: (&str, &str) = (
        "embedding_functions",
        r#"[{"name": "test", "sourceColumn": "text", "vectorColumn": "vector", "model": {}}]"#,
    );
    const RUST_EMBEDDING: (&str, &str) = (
        "lancedb::column_definitions",
        r#"[{"kind": "Physical"}, {"kind": {"Embedding": {"source_column": "text", "dest_column": "vector", "embedding_name": "test"}}}]"#,
    );

    #[rstest::rstest]
    #[tokio::test]
    async fn update_rejects_embedding_source_without_its_vector(
        #[values(PYTHON_EMBEDDING, TYPESCRIPT_EMBEDDING, RUST_EMBEDDING)] embedding: (&str, &str),
        #[values("text", "`text`")] source: &str,
    ) {
        let table = create_docs_table(&[embedding]).await;

        let update = table.update().only_if("id = 1").column(source, "'a dog'");

        assert_stale_embedding(&table, update, "text", "vector").await;
    }

    #[rstest::rstest]
    #[case("info", "named_struct('title', 'dogs')")]
    #[case("info.title", "'dogs'")]
    #[case("`info`.`title`", "'dogs'")]
    #[tokio::test]
    async fn update_rejects_struct_embedding_source_without_its_vector(
        #[case] source: &str,
        #[case] value: &str,
    ) {
        let embedding = PYTHON_EMBEDDING.1.replace("text", "info");
        let table = create_docs_table(&[(PYTHON_EMBEDDING.0, &embedding)]).await;

        let update = table.update().column(source, value);

        assert_stale_embedding(&table, update, "info", "vector").await;
    }

    #[tokio::test]
    async fn update_requires_every_vector_of_an_embedding_source() {
        // No destination means `<source>_embedding`.
        let default_vector = RUST_EMBEDDING.1.replace(r#""vector""#, "null");
        let table =
            create_docs_table(&[PYTHON_EMBEDDING, (RUST_EMBEDDING.0, &default_vector)]).await;

        let update = table
            .update()
            .column("text", "'a dog'")
            .column("vector", "[0.0, 1.0]");

        assert_stale_embedding(&table, update.clone(), "text", "text_embedding").await;
        let result = update
            .column("`text_embedding`", "[0.0, 1.0]")
            .execute()
            .await
            .unwrap();
        assert_eq!(result.rows_updated, 2);
    }

    /// A part of a struct vector column leaves its other fields stale.
    #[tokio::test]
    async fn update_requires_the_whole_vector_column() {
        let embedding = PYTHON_EMBEDDING.1.replace(r#""vector""#, r#""embedding""#);
        let table = create_docs_table(&[(PYTHON_EMBEDDING.0, &embedding)]).await;
        let update = table.update().column("text", "'a dog'");

        let partial = update.clone().column("embedding.model", "'v2'");

        assert_stale_embedding(&table, partial, "text", "embedding").await;
        let result = update
            .column(
                "embedding",
                "named_struct('dense', [0.0, 1.0], 'model', 'v2')",
            )
            .execute()
            .await;
        assert_eq!(result.unwrap().rows_updated, 2);
    }

    #[rstest::rstest]
    #[case::vector_only("vector", "[0.0, 1.0]")]
    #[case::unrelated_column("id", "id + 1")]
    #[case::unrelated_field("info.title", "'dogs'")]
    #[tokio::test]
    async fn update_allows_columns_that_no_embedding_reads(
        #[values(PYTHON_EMBEDDING, RUST_EMBEDDING)] embedding: (&str, &str),
        #[case] column: &str,
        #[case] value: &str,
    ) {
        let table = create_docs_table(&[embedding]).await;

        let result = table.update().column(column, value).execute().await;

        assert_eq!(result.unwrap().rows_updated, 2);
    }

    #[rstest::rstest]
    // Old Python tables can store an empty object for no embeddings.
    #[case::no_embeddings("{}")]
    // Older versions could drop the vector column and keep its definition.
    #[case::dropped_vector(
        r#"[{"name": "test", "source_column": "text", "vector_column": "dropped", "model": {}}]"#
    )]
    #[tokio::test]
    async fn update_allows_source_when_no_vector_can_be_stale(#[case] metadata: &str) {
        let table = create_docs_table(&[(PYTHON_EMBEDDING.0, metadata)]).await;

        let result = table.update().column("text", "'a dog'").execute().await;

        assert_eq!(result.unwrap().rows_updated, 2);
    }

    #[rstest::rstest]
    #[case(PYTHON_EMBEDDING.0, "Invalid embedding_functions metadata")]
    #[case(RUST_EMBEDDING.0, "Failed to deserialize column definitions")]
    #[tokio::test]
    async fn update_rejects_unreadable_embedding_metadata(
        #[case] key: &str,
        #[case] expected: &str,
    ) {
        let table = create_docs_table(&[(key, "not json")]).await;
        let version = table.version().await.unwrap();

        let result = table.update().column("text", "'a dog'").execute().await;

        let message = result.unwrap_err().to_string();
        assert!(message.contains(expected), "{message}");
        assert_eq!(table.version().await.unwrap(), version);
    }

    /// The handle may have read its schema before another writer added the
    /// embedding, so the check must read the version that the update changes.
    #[tokio::test]
    async fn update_checks_embeddings_of_the_version_it_changes() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .read_consistency_interval(Duration::ZERO)
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("docs", docs_batch(&[]))
            .execute()
            .await
            .unwrap();
        let update = table.update().column("text", "'a dog'");
        assert!(table.schema().await.unwrap().metadata().is_empty());

        let replacement = conn
            .create_table("docs", docs_batch(&[RUST_EMBEDDING]))
            .mode(crate::database::CreateTableMode::Overwrite)
            .execute()
            .await
            .unwrap();
        let version = replacement.version().await.unwrap();

        // Any read of `table` before this call would refresh the handle.
        let err = update.execute().await.unwrap_err();

        assert!(err.to_string().contains("vector column 'vector'"), "{err}");
        assert_eq!(replacement.version().await.unwrap(), version);
    }

    async fn assert_stale_embedding(
        table: &crate::Table,
        update: super::UpdateBuilder,
        source: &str,
        vector: &str,
    ) {
        let version = table.version().await.unwrap();
        let err = update.execute().await.unwrap_err();
        let crate::Error::InvalidInput { message } = &err else {
            panic!("expected an invalid input error, got {err:?}");
        };
        assert!(
            message.contains(&format!("source column '{source}'"))
                && message.contains(&format!("vector column '{vector}'")),
            "{message}"
        );
        assert_eq!(table.version().await.unwrap(), version);
    }

    async fn create_docs_table(metadata: &[(&str, &str)]) -> crate::Table {
        connect("memory://")
            .execute()
            .await
            .unwrap()
            .create_table("docs", docs_batch(metadata))
            .execute()
            .await
            .unwrap()
    }

    fn docs_batch(metadata: &[(&str, &str)]) -> RecordBatch {
        let vectors = || {
            let values = Float32Array::from(vec![1.0, 0.0, 1.0, 0.0]);
            Arc::new(create_fixed_size_list(values, 2).unwrap())
        };
        let texts = |value| Arc::new(StringArray::from(vec![value, value])) as Arc<dyn Array>;
        let structs = |fields: Vec<(&str, Arc<dyn Array>)>| {
            Arc::new(StructArray::try_from(fields).unwrap()) as Arc<dyn Array>
        };
        let columns: Vec<(&str, Arc<dyn Array>)> = vec![
            ("id", Arc::new(Int32Array::from(vec![1, 2]))),
            ("text", texts("a cat")),
            ("info", structs(vec![("title", texts("cats"))])),
            ("vector", vectors()),
            ("text_embedding", vectors()),
            (
                "embedding",
                structs(vec![("dense", vectors()), ("model", texts("v1"))]),
            ),
        ];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let metadata = metadata
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        let schema = batch.schema().as_ref().clone().with_metadata(metadata);
        batch.with_schema(Arc::new(schema)).unwrap()
    }
}
