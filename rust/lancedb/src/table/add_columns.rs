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

/// Several kinds of new columns for one commit. See
/// [`BaseTable::add_mixed_columns`].
pub struct MixedColumns {
    pub transforms: Vec<NewColumnTransform>,
    /// Columns the [`NewColumnTransform::BatchUDF`] mapper receives.
    pub read_columns: Option<Vec<String>>,
    pub computed: Vec<(String, String)>,
    pub functions: Vec<(FunctionApplication, Option<String>)>,
    /// Applies to `computed` and `functions`.
    pub options: ComputedColumnOptions,
}

/// Adds columns to a table. See [`Table::add_columns`](super::Table::add_columns).
pub struct AddColumnsBuilder {
    parent: Arc<dyn BaseTable>,
    transforms: Vec<NewColumnTransform>,
    computed: Vec<(String, String)>,
    functions: Vec<(FunctionApplication, Option<String>)>,
    read_columns: Option<Vec<String>>,
    schema_metadata: Option<SchemaMetadataUpdate>,
    options: Option<ComputedColumnOptions>,
    output_group: bool,
}

impl std::fmt::Debug for AddColumnsBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AddColumnsBuilder")
            .field("parent", &self.parent)
            .field("transform_count", &self.transforms.len())
            .field("computed", &self.computed)
            .field("function_count", &self.functions.len())
            .field("read_columns", &self.read_columns)
            .field(
                "has_schema_metadata_update",
                &self.schema_metadata.is_some(),
            )
            .field("output_group", &self.output_group)
            .finish()
    }
}

impl AddColumnsBuilder {
    pub(crate) fn new(parent: Arc<dyn BaseTable>) -> Self {
        Self {
            parent,
            transforms: Vec::new(),
            computed: Vec::new(),
            functions: Vec::new(),
            read_columns: None,
            schema_metadata: None,
            options: None,
            output_group: false,
        }
    }

    /// Add columns whose values `transform` produces.
    ///
    /// Each call adds a transform, and a call may also declare
    /// [`computed`](Self::computed) columns: LanceDB Embedded commits all of
    /// them in one version, or none. At most one transform may compute values;
    /// the rest must be [`NewColumnTransform::AllNulls`]. A `Stream` or
    /// `Reader` transform cannot be combined with other columns. A transform's
    /// expressions are planned against the table as it is before the call, so
    /// they cannot read a column the same call adds. A second call does not
    /// replace the first transform: start a new builder to change it.
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use arrow_schema::{DataType, Field, Schema};
    /// # use lance::dataset::NewColumnTransform;
    /// # use lancedb::Table;
    /// # async fn add(table: &Table) -> lancedb::Result<()> {
    /// let empty = Schema::new(vec![Field::new("note", DataType::Utf8, true)]);
    /// table
    ///     .add_columns()
    ///     .transform(NewColumnTransform::SqlExpressions(vec![(
    ///         "doubled".into(),
    ///         "x * 2".into(),
    ///     )]))
    ///     .transform(NewColumnTransform::AllNulls(Arc::new(empty)))
    ///     .execute()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn transform(mut self, transform: NewColumnTransform) -> Self {
        self.transforms.push(transform);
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
    /// the commit that adds the columns. Applies only to a single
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
            mut transforms,
            computed,
            functions,
            read_columns,
            schema_metadata,
            options,
            output_group,
        } = self;
        if schema_metadata.is_some()
            && (transforms.len() != 1 || !computed.is_empty() || !functions.is_empty())
        {
            return Err(Error::InvalidInput {
                message: "schema_metadata applies only to a single transform".into(),
            });
        }
        if output_group && (computed.len() < 2 || !functions.is_empty() || !transforms.is_empty()) {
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

        let kinds = transforms.len()
            + usize::from(!computed.is_empty())
            + usize::from(!functions.is_empty());
        if kinds > 1 {
            let has_udf = transforms
                .iter()
                .any(|transform| matches!(transform, NewColumnTransform::BatchUDF(_)));
            if read_columns.is_some() && !has_udf {
                return Err(Error::InvalidInput {
                    message: "read_columns applies only to a BatchUDF transform".into(),
                });
            }
            return parent
                .add_mixed_columns(MixedColumns {
                    transforms,
                    read_columns,
                    computed,
                    functions,
                    options,
                })
                .await;
        }

        match (transforms.pop(), computed.is_empty(), functions.as_slice()) {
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
            _ => unreachable!("mixed add_columns calls returned above"),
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

    use futures::TryStreamExt;
    use rstest::rstest;

    use crate::connect;
    use crate::query::{ExecutableQuery, QueryBase, Select};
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

    fn doubled_udf() -> NewColumnTransform {
        let output_schema = Arc::new(Schema::new(vec![Field::new(
            "eager",
            DataType::Int32,
            true,
        )]));
        let mapper_schema = output_schema.clone();
        NewColumnTransform::BatchUDF(BatchUDF {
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
        })
    }

    fn doubled_sql() -> NewColumnTransform {
        NewColumnTransform::SqlExpressions(vec![("eager".into(), "x * 2".into())])
    }

    fn blank_column() -> NewColumnTransform {
        let field = Field::new("blank", DataType::Utf8, true)
            .with_metadata([("note".to_string(), "kept".to_string())].into());
        NewColumnTransform::AllNulls(Arc::new(Schema::new(vec![field])))
    }

    /// `eager` and `blank` over every row of `table`, ordered by `x`.
    async fn eager_and_blank(table: &Table) -> (Vec<Option<i32>>, usize) {
        let batches = table
            .query()
            .select(Select::columns(&["x", "eager", "blank"]))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let mut rows = Vec::new();
        let mut blank_nulls = 0;
        for batch in &batches {
            let x = batch["x"].as_any().downcast_ref::<Int32Array>().unwrap();
            let eager = batch["eager"]
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            rows.extend(x.iter().zip(eager.iter()));
            blank_nulls += batch["blank"].null_count();
        }
        rows.sort();
        (
            rows.into_iter().map(|(_, eager)| eager).collect(),
            blank_nulls,
        )
    }

    #[rstest]
    #[tokio::test]
    async fn mixed_kinds_commit_in_one_version(
        #[values(doubled_sql(), doubled_udf())] eager: NewColumnTransform,
        #[values(0, 1, 2)] fragments: usize,
    ) {
        let table = table_with_two_columns("mixed").await;
        match fragments {
            0 => {
                table.delete("true").await.unwrap();
                table.optimize(Default::default()).await.unwrap();
            }
            2 => {
                let more = record_batch!(("x", Int32, [4]), ("y", Int32, [40])).unwrap();
                table.add(more).execute().await.unwrap();
            }
            _ => {}
        }
        let version = table.version().await.unwrap();
        let result = table
            .add_columns()
            .transform(eager)
            .transform(blank_column())
            .execute()
            .await
            .unwrap();
        assert_eq!(result.version, version + 1);
        assert_eq!(table.version().await.unwrap(), version + 1);
        let schema = table.schema().await.unwrap();
        assert_eq!(
            schema.field_with_name("blank").unwrap().metadata()["note"],
            "kept"
        );

        let expected: Vec<_> = [2, 4, 6, 8].into_iter().map(Some).collect();
        let rows = [0, 3, 4][fragments];
        assert_eq!(
            eager_and_blank(&table).await,
            (expected[..rows].to_vec(), rows)
        );
        // Rows appended later still read through both columns.
        table
            .add(record_batch!(("x", Int32, [9]), ("y", Int32, [90])).unwrap())
            .execute()
            .await
            .unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), rows + 1);
    }

    #[rstest]
    #[case::invalid_expression(
        NewColumnTransform::SqlExpressions(vec![("eager".into(), "missing + 1".into())]),
        blank_column()
    )]
    #[case::two_computing_transforms(doubled_sql(), doubled_udf())]
    #[case::existing_column(
        doubled_sql(),
        NewColumnTransform::AllNulls(Arc::new(Schema::new(vec![Field::new("y", DataType::Int32, true)])))
    )]
    #[case::non_nullable_all_null(
        doubled_sql(),
        NewColumnTransform::AllNulls(Arc::new(Schema::new(vec![Field::new("blank", DataType::Utf8, false)])))
    )]
    #[tokio::test]
    async fn a_failed_mixed_call_adds_nothing(
        #[case] first: NewColumnTransform,
        #[case] second: NewColumnTransform,
        #[values(false, true)] empty: bool,
    ) {
        let table = table_with_two_columns("mixed_failure").await;
        if empty {
            table.delete("true").await.unwrap();
            table.optimize(Default::default()).await.unwrap();
        }
        let version = table.version().await.unwrap();
        let before = table.schema().await.unwrap();
        table
            .add_columns()
            .transform(first)
            .transform(second)
            .execute()
            .await
            .unwrap_err();
        assert_eq!(table.version().await.unwrap(), version);
        assert_eq!(table.schema().await.unwrap(), before);
    }

    #[tokio::test]
    async fn a_failure_on_a_later_fragment_removes_staged_files() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let batch = record_batch!(("x", Int32, [1, 2, 3]), ("y", Int32, [10, 20, 30])).unwrap();
        let table = conn.create_table("staged", batch).execute().await.unwrap();
        let more = record_batch!(("x", Int32, [4]), ("y", Int32, [40])).unwrap();
        table.add(more).execute().await.unwrap();
        let data_files = || {
            walkdir::WalkDir::new(dir.path())
                .into_iter()
                .filter_map(|entry| entry.ok())
                .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "lance"))
                .count()
        };
        let (files, version) = (data_files(), table.version().await.unwrap());
        let before = table.schema().await.unwrap();

        let NewColumnTransform::BatchUDF(doubled) = doubled_udf() else {
            unreachable!()
        };
        let fails_on_second_fragment = NewColumnTransform::BatchUDF(BatchUDF {
            mapper: Box::new(move |batch: &RecordBatch| {
                let x = batch["x"].as_any().downcast_ref::<Int32Array>().unwrap();
                if x.iter().any(|v| v == Some(4)) {
                    return Err(lance::Error::invalid_input("no value for 4"));
                }
                (doubled.mapper)(batch)
            }),
            output_schema: doubled.output_schema,
            result_checkpoint: None,
        });
        table
            .add_columns()
            .transform(fails_on_second_fragment)
            .transform(blank_column())
            .execute()
            .await
            .unwrap_err();
        assert_eq!(data_files(), files);
        assert_eq!(table.version().await.unwrap(), version);
        assert_eq!(table.schema().await.unwrap(), before);
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn a_transform_and_a_computed_column_commit_together() {
        let table = table_with_two_columns("mixed_computed").await;
        let version = table.version().await.unwrap();
        table
            .add_columns()
            .transform(doubled_sql())
            .transform(blank_column())
            .computed("lazy", "x * 3")
            .execute()
            .await
            .unwrap();
        assert_eq!(table.version().await.unwrap(), version + 1);
        assert_eq!(table.refresh_column("lazy").await.unwrap().rows_filled, 3);
        let expected: Vec<_> = [2, 4, 6].into_iter().map(Some).collect();
        assert_eq!(eager_and_blank(&table).await, (expected, 3));

        // An invalid declaration leaves the transform's columns out too.
        let version = table.version().await.unwrap();
        table
            .add_columns()
            .transform(NewColumnTransform::SqlExpressions(vec![(
                "eager2".into(),
                "x * 2".into(),
            )]))
            .computed("lazy2", "missing * 3")
            .execute()
            .await
            .unwrap_err();
        assert_eq!(table.version().await.unwrap(), version);
        assert!(
            table
                .schema()
                .await
                .unwrap()
                .field_with_name("eager2")
                .is_err()
        );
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
    async fn mixed_transforms_reject_schema_metadata() {
        let table = table_with_two_columns("mixed_schema_metadata").await;
        let version = table.version().await.unwrap();
        let error = table
            .add_columns()
            .transform(doubled_udf())
            .transform(blank_column())
            .schema_metadata(|_| Ok([("custom".into(), "value".into())].into()))
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(error, crate::Error::InvalidInput { message } if message.contains("schema_metadata"))
        );
        assert_eq!(table.version().await.unwrap(), version);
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
