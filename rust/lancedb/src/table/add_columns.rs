// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Builder for adding columns to a table.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::Schema;
use lance::dataset::NewColumnTransform;

use super::computed_columns::ComputedColumnOptions;
use super::schema_evolution::AddColumnsResult;
use super::{BaseTable, NativeTableExt};
use crate::function::FunctionApplication;
use crate::{Error, Result};

pub(crate) type SchemaMetadataUpdate =
    Box<dyn FnOnce(&Schema) -> Result<HashMap<String, String>> + Send + Sync>;

/// Adds columns to a table. See [`Table::add_columns`](super::Table::add_columns).
pub struct AddColumnsBuilder {
    parent: Arc<dyn BaseTable>,
    transform: Option<NewColumnTransform>,
    computed: Vec<(String, String)>,
    functions: Vec<(FunctionApplication, Option<String>)>,
    read_columns: Option<Vec<String>>,
    schema_metadata: Option<SchemaMetadataUpdate>,
    options: Option<ComputedColumnOptions>,
}

impl std::fmt::Debug for AddColumnsBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AddColumnsBuilder")
            .field("parent", &self.parent)
            .field("has_transform", &self.transform.is_some())
            .field("computed", &self.computed)
            .field("function_count", &self.functions.len())
            .field("read_columns", &self.read_columns)
            .field(
                "has_schema_metadata_update",
                &self.schema_metadata.is_some(),
            )
            .finish()
    }
}

impl AddColumnsBuilder {
    pub(crate) fn new(parent: Arc<dyn BaseTable>) -> Self {
        Self {
            parent,
            transform: None,
            computed: Vec::new(),
            functions: Vec::new(),
            read_columns: None,
            schema_metadata: None,
            options: None,
        }
    }

    /// Set how the new columns' values are produced.
    pub fn transform(mut self, transform: NewColumnTransform) -> Self {
        self.transform = Some(transform);
        self
    }

    /// Add a column defined by `expression`, evaluated by a later refresh
    /// rather than by this commit. Its type and inputs are derived from the
    /// expression.
    ///
    /// The column is committed with no values, so declaring one costs the same
    /// on an empty table as on a large one. Rows get values from
    /// [`Table::refresh_column`](super::Table::refresh_column), which fills
    /// every fragment that has none -- including fragments appended since the
    /// last refresh.
    ///
    /// A refresh also recomputes the rows of a fragment whose inputs changed
    /// since it was computed (see [`freshness`](super::freshness)), so a
    /// mutated input is reflected by the next refresh. An input cannot be
    /// renamed, retyped or dropped while a declaration reads it, since the
    /// expression names it.
    ///
    /// LanceDB Embedded declaration and refresh require the `experimental-functions`
    /// Cargo feature. LanceDB Enterprise operations do not require this feature.
    ///
    /// In LanceDB Enterprise the expression is planned by the
    /// server, and the refresh runs as a server job -- see
    /// [`Table::refresh_column_async`](super::Table::refresh_column_async).
    ///
    /// ```
    /// # use lancedb::Table;
    /// # async fn declare(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// table
    ///     .add_columns()
    ///     .computed("doubled", "x * 2")
    ///     .execute()
    ///     .await?;
    /// let filled = table.refresh_column("doubled").await?;
    /// println!("filled {} rows", filled.rows_filled);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// In LanceDB Embedded, an expression can also call functions registered
    /// on a DataFusion `SessionContext` attached to the connection's Lance
    /// session. They are not stored with the table, so attach them on every
    /// connection that opens it.
    ///
    /// ```no_run
    /// # use std::sync::Arc;
    /// # use datafusion::execution::context::SessionContext;
    /// # use datafusion::logical_expr::ScalarUDF;
    /// # async fn declare(my_udf: ScalarUDF) -> Result<(), Box<dyn std::error::Error>> {
    /// let functions = SessionContext::new();
    /// functions.register_udf(my_udf);
    /// let session = lance::session::Session::default().with_datafusion_session(functions);
    /// let db = lancedb::connect("data/db")
    ///     .session(Arc::new(session))
    ///     .execute()
    ///     .await?;
    /// let table = db.open_table("t").execute().await?;
    /// table.add_columns().computed("y", "my_udf(x)").execute().await?;
    /// table.refresh_column("y").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn computed(mut self, name: impl Into<String>, expression: impl Into<String>) -> Self {
        self.computed.push((name.into(), expression.into()));
        self
    }

    /// Declare every field of a named-struct Function result as one atomic
    /// binding. Result-field aliases come from
    /// [`FunctionApplication::columns`](crate::function::FunctionApplication::columns).
    ///
    /// ```
    /// # use lancedb::Table;
    /// # use lancedb::function::FunctionApplication;
    /// # async fn declare(table: &Table, application: FunctionApplication) -> lancedb::Result<()> {
    /// table.add_columns().function(application).execute().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn function(mut self, application: FunctionApplication) -> Self {
        self.functions = vec![(application, None)];
        self
    }

    /// Declare a scalar or entire named-struct Function result as one table
    /// column. The physical column starts all-null and is materialized by the
    /// remote Function refresh path.
    ///
    /// ```
    /// # use lancedb::Table;
    /// # use lancedb::function::FunctionApplication;
    /// # async fn declare(table: &Table, application: FunctionApplication) -> lancedb::Result<()> {
    /// table
    ///     .add_columns()
    ///     .function_as("embedding", application)
    ///     .execute()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn function_as(
        mut self,
        name: impl Into<String>,
        application: FunctionApplication,
    ) -> Self {
        self.functions = vec![(application, Some(name.into()))];
        self
    }

    /// Declare several registered Function bindings in one Enterprise schema commit.
    /// Pass a destination name for a scalar or whole struct result. Use `None`
    /// to expand a named struct into its ordered fields. Inputs may reference
    /// other outputs in this declaration, regardless of their order.
    pub fn function_bindings(
        mut self,
        bindings: impl IntoIterator<Item = (FunctionApplication, Option<String>)>,
    ) -> Self {
        self.functions = bindings.into_iter().collect();
        self
    }

    /// Limit which existing columns a [`NewColumnTransform::BatchUDF`] mapper
    /// receives. Every other transform, and a computed column, determines what
    /// it reads, so setting this alongside one is an error rather than a silent
    /// no-op.
    pub fn read_columns(mut self, columns: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.read_columns = Some(columns.into_iter().map(Into::into).collect());
        self
    }

    /// Derive schema metadata entries from the same snapshot used to backfill
    /// the new columns. Returned entries replace the corresponding keys in
    /// the commit that adds the columns. Applies only to a
    /// [`transform`](Self::transform) on a LanceDB Embedded table.
    pub fn schema_metadata(
        mut self,
        update: impl FnOnce(&Schema) -> Result<HashMap<String, String>> + Send + Sync + 'static,
    ) -> Self {
        self.schema_metadata = Some(Box::new(update));
        self
    }

    /// Configure automatic refresh for every output declared in this call.
    /// Settings are stored with the declaration. They require computed or
    /// Function columns. LanceDB Embedded persists enabled and interval settings
    /// without starting a scheduler; an automatic resource budget requires an
    /// Enterprise registered Function and rejects SQL-expression columns.
    ///
    /// ```
    /// # use lancedb::{Table, table::computed_columns::ComputedColumnOptions};
    /// # async fn declare(table: &Table) -> lancedb::Result<()> {
    /// table.add_columns().computed("doubled", "x * 2")
    ///     .computed_options(ComputedColumnOptions {
    ///     gpu_class: Default::default(),
    ///     gpu_count: Default::default(),
    ///         auto_refresh_enabled: true,
    ///         auto_refresh_interval_seconds: Some(300),
    ///         total_cpu_millis: None,
    ///         total_memory_bytes: None,
    ///         total_gpu_count: None,
    ///     }).execute().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn computed_options(mut self, options: ComputedColumnOptions) -> Self {
        self.options = Some(options);
        self
    }

    /// Add the columns.
    pub async fn execute(self) -> Result<AddColumnsResult> {
        let Self {
            parent,
            transform,
            computed,
            functions,
            read_columns,
            schema_metadata,
            options,
        } = self;
        if schema_metadata.is_some() && transform.is_none() {
            return Err(Error::InvalidInput {
                message: "schema_metadata applies only to a transform".into(),
            });
        }
        if let Some(options) = &options {
            options.validate()?;
            if computed.is_empty() && functions.is_empty() {
                return Err(Error::InvalidInput {
                    message: "automatic refresh options require computed or Function columns"
                        .into(),
                });
            }
            if options.has_resource_defaults() && functions.is_empty() {
                return Err(Error::InvalidInput {
                    message: "total_* resources require a registered Function declaration".into(),
                });
            }
        }
        let options = options.unwrap_or_default();

        let declaration_count =
            usize::from(!computed.is_empty()) + usize::from(!functions.is_empty());
        if transform.is_some() && declaration_count != 0 || declaration_count > 1 {
            return Err(Error::InvalidInput {
                message: "add_columns cannot mix transforms, SQL computed columns, and a Function application; they cannot be added atomically in one call"
                    .into(),
            });
        }

        match (transform, computed.is_empty(), functions.as_slice()) {
            (None, true, []) => Err(Error::InvalidInput {
                message: "add_columns requires a transform or a computed column".into(),
            }),
            (Some(transform), true, []) => {
                if read_columns.is_some() && !matches!(transform, NewColumnTransform::BatchUDF(_)) {
                    return Err(Error::InvalidInput {
                        message: "read_columns applies only to a BatchUDF transform; \
                                  every other transform determines what it reads"
                            .into(),
                    });
                }
                if schema_metadata.is_none() {
                    return parent.add_columns(transform, read_columns).await;
                }
                let native = parent.as_native().ok_or_else(|| Error::NotSupported {
                    message: "adding columns with schema metadata is not supported in \
                              LanceDB Enterprise"
                        .into(),
                })?;
                native
                    .add_columns_with_schema_metadata(transform, read_columns, schema_metadata)
                    .await
            }
            (None, false, []) => {
                if read_columns.is_some() {
                    return Err(Error::InvalidInput {
                        message: "read_columns applies only to a BatchUDF transform; \
                                  a computed column's inputs come from its expression"
                            .into(),
                    });
                }
                parent.add_computed_columns(&computed, options).await
            }
            (None, true, bindings) => {
                if read_columns.is_some() {
                    return Err(Error::InvalidInput {
                        message: "read_columns does not apply to a Function application; its inputs are already bound"
                            .into(),
                    });
                }
                match bindings {
                    [(application, name)] => {
                        parent
                            .add_function_columns(application, name.as_deref(), options)
                            .await
                    }
                    _ => parent.add_function_bindings(bindings, options).await,
                }
            }
            _ => unreachable!("mixed add_columns modes were rejected above"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::ComputedColumnOptions;
    use crate::table::computed_columns::AUTO_REFRESH_INTERVAL_META_KEY;

    use arrow_array::{Int32Array, RecordBatch, record_batch};
    use arrow_schema::{DataType, Field, Schema};
    use lance::dataset::{BatchUDF, NewColumnTransform};

    use crate::connect;
    use crate::{Error, Table};

    async fn table_with_two_columns(name: &str) -> Table {
        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(("x", Int32, [1, 2, 3]), ("y", Int32, [10, 20, 30])).unwrap();
        conn.create_table(name, batch).execute().await.unwrap()
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn computed_options_commit_with_declaration() {
        let table = table_with_two_columns("options").await;
        let version = table.version().await.unwrap();
        let options = ComputedColumnOptions {
            gpu_class: Default::default(),
            gpu_count: Default::default(),
            auto_refresh_enabled: false,
            auto_refresh_interval_seconds: Some(300),
            total_cpu_millis: None,
            total_memory_bytes: None,
            total_gpu_count: None,
        };
        let result = table
            .add_columns()
            .computed("doubled", "x * 2")
            .computed_options(options.clone())
            .execute()
            .await
            .unwrap();
        assert_eq!(result.version, version + 1);
        let schema = table.schema().await.unwrap();
        assert_eq!(
            ComputedColumnOptions::from_metadata(
                schema.field_with_name("doubled").unwrap().metadata()
            )
            .unwrap(),
            options
        );
        for interval in [0, u64::MAX] {
            let invalid = ComputedColumnOptions {
                auto_refresh_interval_seconds: Some(interval),
                ..options.clone()
            };
            assert!(
                table
                    .add_columns()
                    .computed("bad", "x")
                    .computed_options(invalid)
                    .execute()
                    .await
                    .is_err()
            );
        }
        assert!(
            table
                .add_columns()
                .transform(NewColumnTransform::SqlExpressions(vec![(
                    "once".into(),
                    "x".into()
                )]))
                .computed_options(options.clone())
                .execute()
                .await
                .is_err()
        );
        assert!(
            table
                .schema()
                .await
                .unwrap()
                .field_with_name("bad")
                .is_err()
        );
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn omitted_refresh_interval_stays_unset() {
        let table = table_with_two_columns("server_interval").await;
        let version = table.version().await.unwrap();
        let result = table
            .add_columns()
            .computed("doubled", "x * 2")
            .execute()
            .await
            .unwrap();
        assert_eq!(result.version, version + 1);
        let schema = table.schema().await.unwrap();
        let metadata = schema.field_with_name("doubled").unwrap().metadata();
        assert!(!metadata.contains_key(AUTO_REFRESH_INTERVAL_META_KEY));
        assert_eq!(
            ComputedColumnOptions::from_metadata(metadata).unwrap(),
            ComputedColumnOptions::default()
        );
        assert!(
            serde_json::to_value(ComputedColumnOptions::default())
                .unwrap()
                .get("auto_refresh_interval_seconds")
                .is_none()
        );
    }

    #[tokio::test]
    async fn auto_refresh_resource_budget_requires_a_function() {
        let table = table_with_two_columns("budget_expression").await;
        let err = table
            .add_columns()
            .computed("doubled", "x * 2")
            .computed_options(ComputedColumnOptions {
                gpu_class: Default::default(),
                gpu_count: Default::default(),
                auto_refresh_enabled: true,
                auto_refresh_interval_seconds: None,
                total_cpu_millis: Some(1000),
                total_memory_bytes: Some(1024),
                total_gpu_count: Some(0),
            })
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("registered Function")),
            "{err:?}"
        );
        assert!(
            table
                .schema()
                .await
                .unwrap()
                .field_with_name("doubled")
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_requires_a_transform() {
        let table = table_with_two_columns("no_transform").await;
        let err = table.add_columns().execute().await.unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }));
    }

    #[tokio::test]
    async fn test_read_columns_with_sql_expressions_is_rejected() {
        let table = table_with_two_columns("read_cols_sql").await;
        let err = table
            .add_columns()
            .transform(NewColumnTransform::SqlExpressions(vec![(
                "doubled".into(),
                "x * 2".into(),
            )]))
            .read_columns(["x"])
            .execute()
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }));

        let schema = table.schema().await.unwrap();
        assert!(
            schema.field_with_name("doubled").is_err(),
            "a rejected call must not commit"
        );
    }

    #[tokio::test]
    async fn test_mixing_transform_and_computed_is_rejected() {
        let table = table_with_two_columns("mixed_add").await;
        let err = table
            .add_columns()
            .transform(NewColumnTransform::SqlExpressions(vec![(
                "eager".into(),
                "x * 2".into(),
            )]))
            .computed("lazy", "x * 3")
            .execute()
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }));

        let schema = table.schema().await.unwrap();
        assert!(schema.field_with_name("eager").is_err());
        assert!(schema.field_with_name("lazy").is_err());
    }

    #[tokio::test]
    async fn test_read_columns_with_computed_is_rejected() {
        let table = table_with_two_columns("read_cols_computed").await;
        let err = table
            .add_columns()
            .computed("doubled", "x * 2")
            .read_columns(["x"])
            .execute()
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }));
        assert!(
            table
                .schema()
                .await
                .unwrap()
                .field_with_name("doubled")
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_read_columns_limits_what_a_batch_udf_sees() {
        let table = table_with_two_columns("read_cols_udf").await;

        let output_schema = Arc::new(Schema::new(vec![Field::new("sum", DataType::Int32, true)]));
        let mapper_schema = output_schema.clone();
        let udf = BatchUDF {
            mapper: Box::new(move |batch: &RecordBatch| {
                assert!(batch.column_by_name("x").is_some());
                assert!(batch.column_by_name("y").is_none(), "y was not requested");
                let x = batch["x"].as_any().downcast_ref::<Int32Array>().unwrap();
                let doubled: Int32Array = x.iter().map(|v| v.map(|v| v * 2)).collect();
                Ok(RecordBatch::try_new(
                    mapper_schema.clone(),
                    vec![Arc::new(doubled)],
                )?)
            }),
            output_schema,
            result_checkpoint: None,
        };

        table
            .add_columns()
            .transform(NewColumnTransform::BatchUDF(udf))
            .read_columns(["x"])
            .execute()
            .await
            .unwrap();

        let schema = table.schema().await.unwrap();
        assert!(schema.field_with_name("sum").is_ok());
    }

    #[tokio::test]
    async fn test_schema_metadata_commits_with_a_batch_udf() {
        let table = table_with_two_columns("udf_schema_metadata").await;
        let second_fragment = record_batch!(("x", Int32, [4]), ("y", Int32, [40])).unwrap();
        table.add(second_fragment).execute().await.unwrap();
        table
            .as_native()
            .unwrap()
            .replace_schema_metadata([
                ("embedding_functions".to_string(), "old".to_string()),
                ("custom".to_string(), "kept".to_string()),
            ])
            .await
            .unwrap();
        let version = table.version().await.unwrap();

        let output_schema = Arc::new(Schema::new(vec![Field::new(
            "doubled",
            DataType::Int32,
            true,
        )]));
        let mapper_schema = output_schema.clone();
        let udf = BatchUDF {
            mapper: Box::new(move |batch: &RecordBatch| {
                let x = batch["x"].as_any().downcast_ref::<Int32Array>().unwrap();
                let doubled: Int32Array = x.iter().map(|v| v.map(|v| v * 2)).collect();
                Ok(RecordBatch::try_new(
                    mapper_schema.clone(),
                    vec![Arc::new(doubled)],
                )?)
            }),
            output_schema,
            result_checkpoint: None,
        };
        let result = table
            .add_columns()
            .transform(NewColumnTransform::BatchUDF(udf))
            .read_columns(["x"])
            .schema_metadata(|schema| {
                let old = &schema.metadata["embedding_functions"];
                Ok([("embedding_functions".to_string(), format!("{old}+new"))].into())
            })
            .execute()
            .await
            .unwrap();

        assert_eq!(result.version, version + 1);
        let schema = table.schema().await.unwrap();
        assert!(schema.field_with_name("doubled").is_ok());
        assert_eq!(schema.metadata["embedding_functions"], "old+new");
        assert_eq!(schema.metadata["custom"], "kept");
        assert_eq!(
            table
                .count_rows(Some("doubled = x * 2".into()))
                .await
                .unwrap(),
            4
        );
    }
}
