// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Builder for adding columns to a table.

use std::sync::Arc;

use lance::dataset::NewColumnTransform;

use super::BaseTable;
use super::computed_columns::ComputedColumnOptions;
use super::schema_evolution::AddColumnsResult;
use crate::function::FunctionApplication;
use crate::{Error, Result};

/// Adds columns to a table. See [`Table::add_columns`](super::Table::add_columns).
pub struct AddColumnsBuilder {
    parent: Arc<dyn BaseTable>,
    transform: Option<NewColumnTransform>,
    computed: Vec<(String, String)>,
    functions: Vec<(FunctionApplication, Option<String>)>,
    read_columns: Option<Vec<String>>,
    options: Option<ComputedColumnOptions>,
    output_group: bool,
}

impl std::fmt::Debug for AddColumnsBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AddColumnsBuilder")
            .field("parent", &self.parent)
            .field("has_transform", &self.transform.is_some())
            .field("computed", &self.computed)
            .field("function_count", &self.functions.len())
            .field("read_columns", &self.read_columns)
            .field("output_group", &self.output_group)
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
            options: None,
            output_group: false,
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

    /// Declare the [`computed`](Self::computed) columns of this call as one
    /// output group, such as the fields of one struct-returning call: each
    /// carries the same [`OUTPUT_GROUP_META_KEY`](super::computed_columns::OUTPUT_GROUP_META_KEY),
    /// and refreshing any of them fills all of them in one commit. Requires
    /// at least two columns, none reading another.
    ///
    /// Members are stored as kind [`SQL_OUTPUT_KIND`](super::computed_columns::SQL_OUTPUT_KIND),
    /// which older lancedb versions refuse to refresh. Declaring a group needs
    /// a LanceDB Embedded build with `experimental-functions`; LanceDB
    /// Enterprise returns `NotSupported` for now.
    ///
    /// ```no_run
    /// # use lancedb::Table;
    /// # async fn declare(table: &Table) -> lancedb::Result<()> {
    /// let call = "named_struct('total', price * qty, 'label', upper(name))";
    /// table
    ///     .add_columns()
    ///     .computed("total", format!("{call}['total']"))
    ///     .computed("label", format!("{call}['label']"))
    ///     .output_group()
    ///     .execute()
    ///     .await?;
    /// // Fills `total` and `label` in one commit.
    /// table.refresh_column("total").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn output_group(mut self) -> Self {
        self.output_group = true;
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
            options,
            output_group,
        } = self;
        if output_group && (computed.len() < 2 || !functions.is_empty() || transform.is_some()) {
            return Err(Error::InvalidInput {
                message: "an output group takes two or more SQL computed columns".into(),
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
                parent.add_columns(transform, read_columns).await
            }
            (None, false, []) => {
                if read_columns.is_some() {
                    return Err(Error::InvalidInput {
                        message: "read_columns applies only to a BatchUDF transform; \
                                  a computed column's inputs come from its expression"
                            .into(),
                    });
                }
                if output_group {
                    parent.add_computed_output_group(&computed, options).await
                } else {
                    parent.add_computed_columns(&computed, options).await
                }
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
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn an_output_group_shares_one_id_per_declaration() {
        use crate::table::computed_columns::OUTPUT_GROUP_META_KEY;
        use crate::table::{ColumnAlteration, FieldMetadataUpdate};

        let table = table_with_two_columns("output_group").await;
        let call = "named_struct('a', x + 1, 'b', y * 2)";
        for (a, b) in [("a1", "b1"), ("a2", "b2")] {
            table
                .add_columns()
                .computed(a, format!("{call}['a']"))
                .computed(b, format!("{call}['b']"))
                .output_group()
                .execute()
                .await
                .unwrap();
        }
        table
            .add_columns()
            .computed("plain", "x")
            .execute()
            .await
            .unwrap();
        let schema = table.schema().await.unwrap();
        let group = |name: &str| {
            schema
                .field_with_name(name)
                .unwrap()
                .metadata()
                .get(OUTPUT_GROUP_META_KEY)
                .cloned()
        };
        assert!(group("a1").is_some());
        assert_eq!(group("a1"), group("b1"));
        assert_eq!(group("a2"), group("b2"));
        assert_ne!(group("a1"), group("a2"));
        assert_eq!(group("plain"), None);
        let declared = crate::table::computed_columns::computed_columns(&schema);
        let declared_group = |name: &str| {
            declared
                .iter()
                .find(|c| c.name == name)
                .unwrap()
                .output_group
                .clone()
        };
        assert_eq!(declared_group("b1"), group("b1"));
        // Versions that cannot refresh a group together refuse its kind.
        assert_eq!(
            schema
                .field_with_name("a1")
                .unwrap()
                .metadata()
                .get(crate::table::computed_columns::KIND_META_KEY)
                .map(String::as_str),
            Some(crate::table::computed_columns::SQL_OUTPUT_KIND)
        );
        assert_eq!(declared_group("plain"), None);

        // The id is part of the declaration: it cannot be added, moved or
        // stripped, and a rename carries it.
        for update in [
            FieldMetadataUpdate::new("a1").set(OUTPUT_GROUP_META_KEY, "other"),
            FieldMetadataUpdate::new("plain").set(OUTPUT_GROUP_META_KEY, group("a1").unwrap()),
        ] {
            let err = table.update_field_metadata(&[update]).await.unwrap_err();
            assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");
        }
        table
            .alter_columns(&[ColumnAlteration::new("b1".into()).rename("renamed".into())])
            .await
            .unwrap();
        let schema = table.schema().await.unwrap();
        assert_eq!(
            schema
                .field_with_name("renamed")
                .unwrap()
                .metadata()
                .get(OUTPUT_GROUP_META_KEY),
            group("a1").as_ref()
        );

        let err = table
            .add_columns()
            .computed("alone", "x")
            .output_group()
            .execute()
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");

        // One snapshot fills every member, so none may read another.
        let err = table
            .add_columns()
            .computed("first", "x + 1")
            .computed("second", "first * 2")
            .output_group()
            .execute()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("same output group"), "{err}");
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
}
