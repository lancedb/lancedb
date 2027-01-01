// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Schema evolution operations for LanceDB tables.
//!
//! This module provides functionality to modify the schema of existing tables:
//! - [`add_columns`](execute_add_columns): Add new columns using SQL expressions
//! - [`alter_columns`](execute_alter_columns): Rename columns, change types, or modify nullability
//! - [`drop_columns`](execute_drop_columns): Remove columns from the table

use arrow_array::RecordBatch;
use arrow_schema::{Field as ArrowField, Schema as ArrowSchema, SchemaRef};
use lance::dataset::transaction::{Operation, Transaction, UpdateMap, UpdateMapEntry};
use lance::dataset::{BatchUDF, ColumnAlteration, CommitBuilder, Dataset, NewColumnTransform};
use lance_datafusion::planner::Planner;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::add_columns::MixedColumns;
use super::computed_columns;
use super::{ColumnKind, NativeTable, TableDefinition};
use crate::{Error, Result};

/// The result of an add columns operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct AddColumnsResult {
    // The commit version associated with the operation.
    // A version of `0` indicates compatibility with legacy servers that do not return
    /// a commit version.
    #[serde(default)]
    pub version: u64,
}

/// The result of an alter columns operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct AlterColumnsResult {
    // The commit version associated with the operation.
    // A version of `0` indicates compatibility with legacy servers that do not return
    /// a commit version.
    #[serde(default)]
    pub version: u64,
}

/// The result of a drop columns operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct DropColumnsResult {
    // The commit version associated with the operation.
    // A version of `0` indicates compatibility with legacy servers that do not return
    /// a commit version.
    #[serde(default)]
    pub version: u64,
}

/// A single field's metadata update, addressed by dot-path.
///
/// Merges into the field's existing metadata by default. Use [`Self::remove`] to
/// delete a key, or [`Self::replace`] to swap the field's entire metadata map.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize)]
pub struct FieldMetadataUpdate {
    /// Dot-separated path to the field (e.g. `"embedding"` or `"address.zip"`).
    pub path: String,
    /// Keys to set (`Some`) or delete (`None`). See
    /// [`Table::update_field_metadata`](crate::Table::update_field_metadata) for
    /// the conventional `lancedb:*` keys.
    pub metadata: HashMap<String, Option<String>>,
    /// If `true`, replace the field's entire metadata map instead of merging.
    pub replace: bool,
}

impl FieldMetadataUpdate {
    pub fn new(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            metadata: HashMap::new(),
            replace: false,
        }
    }

    pub fn set(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.metadata.insert(key.into(), Some(value.into()));
        self
    }

    pub fn remove(mut self, key: impl Into<String>) -> Self {
        self.metadata.insert(key.into(), None);
        self
    }

    pub fn replace(mut self) -> Self {
        self.replace = true;
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct UpdateFieldMetadataResult {
    /// The commit version associated with the operation.
    #[serde(default)]
    pub version: u64,
}

/// Update to apply to a table's metadata, config, or schema metadata map.
///
/// Updates merge into the existing map by default. Use [`Self::remove`] to
/// delete a key, or [`Self::replace`] to replace the entire map.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize)]
pub struct MetadataUpdate {
    /// Keys to set (`Some`) or delete (`None`).
    pub metadata: HashMap<String, Option<String>>,
    /// If `true`, replace the entire map instead of merging.
    pub replace: bool,
}

impl MetadataUpdate {
    /// Create an empty metadata update.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set `key` to `value`.
    pub fn set(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.metadata.insert(key.into(), Some(value.into()));
        self
    }

    /// Remove `key` from the map.
    pub fn remove(mut self, key: impl Into<String>) -> Self {
        self.metadata.insert(key.into(), None);
        self
    }

    /// Replace the entire map with the entries in this update instead of merging.
    pub fn replace(mut self) -> Self {
        self.replace = true;
        self
    }
}

/// Internal implementation of the add columns logic.
///
/// Adds new columns to the table using the provided transforms.
pub(crate) async fn execute_add_columns(
    table: &NativeTable,
    transforms: NewColumnTransform,
    read_columns: Option<Vec<String>>,
) -> Result<AddColumnsResult> {
    let dataset = table.dataset.writable_dataset().await?;
    crate::materialized_view::ensure_not_a_view(
        &table.name,
        &dataset.schema().metadata,
        "add columns to",
    )?;
    computed_columns::ensure_not_function_bound(
        &ArrowSchema::from(dataset.schema()),
        "schema evolution",
        new_column_names(&transforms),
    )?;
    // Declarations are admitted only through [`execute_declare`].
    match &transforms {
        NewColumnTransform::AllNulls(schema) => {
            computed_columns::ensure_no_foreign_declarations(schema.fields())?
        }
        NewColumnTransform::BatchUDF(udf) => {
            computed_columns::ensure_no_foreign_declarations(udf.output_schema.fields())?
        }
        NewColumnTransform::Reader(reader) => {
            computed_columns::ensure_no_foreign_declarations(reader.schema().fields())?
        }
        NewColumnTransform::Stream(stream) => {
            computed_columns::ensure_no_foreign_declarations(stream.schema().fields())?
        }
        _ => {}
    }
    commit_add_columns_on(table, (*dataset).clone(), transforms, read_columns).await
}

#[cfg(test)]
tokio::task_local! {
    /// Test hook fired after `plan_declare` validates RTE absence on its pinned
    /// snapshot and before `commit_add_columns_on` executes `Operation::Merge`.
    /// First barrier signals validation completed; second releases the commit.
    pub(crate) static BEFORE_DECLARE_COMMIT_HOOK: (Arc<tokio::sync::Barrier>, Arc<tokio::sync::Barrier>);

    /// Test hook fired inside `plan_declare` right before `reload()` +
    /// `writable_dataset_on_branch(...)` to inject concurrent checkout races.
    pub(crate) static BEFORE_DECLARE_RELOAD_HOOK: (Arc<tokio::sync::Barrier>, Arc<tokio::sync::Barrier>);
}

/// Declare validated computed columns, as one output group when `group` is
/// set.
pub(crate) async fn execute_declare(
    table: &NativeTable,
    columns: &[(String, String)],
    options: computed_columns::ComputedColumnOptions,
    group: Option<&str>,
) -> Result<AddColumnsResult> {
    let initial = table.dataset.writable_dataset().await?;
    let expected_branch = initial.manifest().branch.clone();
    let (dataset, schema) =
        plan_declare(table, expected_branch.as_deref(), columns, options, group).await?;
    #[cfg(test)]
    if let Ok((entered, proceed)) =
        BEFORE_DECLARE_COMMIT_HOOK.try_with(|(e, p)| (Arc::clone(e), Arc::clone(p)))
    {
        entered.wait().await;
        proceed.wait().await;
    }
    commit_add_columns_on(
        table,
        (*dataset).clone(),
        NewColumnTransform::AllNulls(Arc::new(schema)),
        None,
    )
    .await
}

/// Validate computed declarations against a single latest writable snapshot
/// and return that exact snapshot alongside the all-null fields.
///
/// Committing on the returned snapshot ensures a concurrent `enable_rte`
/// cannot sneak in between validation and commit without triggering Lance's
/// `Operation::Merge` vs `CreateIndex(__lance_mem_wal)` conflict check.
async fn plan_declare(
    table: &NativeTable,
    expected_branch: Option<&str>,
    columns: &[(String, String)],
    options: computed_columns::ComputedColumnOptions,
    group: Option<&str>,
) -> Result<(Arc<lance::Dataset>, ArrowSchema)> {
    use lance::dataset::mem_wal::DatasetMemWalExt;

    crate::require_experimental_functions()?;
    table.dataset.ensure_mutable_on_branch(expected_branch)?;

    #[cfg(test)]
    if let Ok((entered, proceed)) =
        BEFORE_DECLARE_RELOAD_HOOK.try_with(|(e, p)| (Arc::clone(e), Arc::clone(p)))
    {
        entered.wait().await;
        proceed.wait().await;
    }

    // An RTE write spec keeps visible rows in tiers refresh cannot reach;
    // checked against one latest committed snapshot that the caller also
    // commits against.
    table.bump_freshness();
    table.dataset.reload().await?;
    let dataset = table
        .dataset
        .writable_dataset_on_branch(expected_branch)
        .await?;
    let table_schema = Arc::new(ArrowSchema::from(dataset.schema()));
    computed_columns::ensure_not_function_bound(
        table_schema.as_ref(),
        "schema evolution",
        columns.iter().map(|(name, _)| name),
    )?;
    // Unset drops the MemWAL index, so the spec alone stops describing a table
    // whose SSTables still hold rows. The shard directories outlive it and are
    // the durable evidence.
    let retained_sstables = !dataset.list_mem_wal_latest_shard_ids().await?.is_empty();
    let has_rte = dataset.mem_wal_index_details().await?.is_some();
    if retained_sstables || has_rte {
        return Err(Error::NotSupported {
            message: "computed columns are not supported on a table with an LSM write \
                      spec: rows in un-compacted tiers are invisible to refresh"
                .into(),
        });
    }
    let session = dataset.session();
    let transform = computed_columns::declare(table_schema, columns, session.datafusion_session())?;
    let NewColumnTransform::AllNulls(schema) = transform else {
        unreachable!("declarations are all-null")
    };
    let mut schema = options.apply_to_schema(&schema)?;
    if let Some(group) = group {
        schema = computed_columns::with_output_group(&schema, group)?;
    }
    Ok((dataset, schema))
}

/// Add several kinds of columns in one commit: at most one transform that
/// computes values, plus all-null fields and computed declarations.
pub(crate) async fn execute_add_mixed(
    table: &NativeTable,
    columns: MixedColumns,
) -> Result<AddColumnsResult> {
    let MixedColumns {
        transforms,
        read_columns,
        computed,
        functions,
        options,
    } = columns;
    if !functions.is_empty() {
        return Err(Error::NotSupported {
            message: crate::docs::DocLink::Functions
                .append_to("Function columns are supported only in LanceDB Enterprise"),
        });
    }
    let mut dataset = table.dataset.writable_dataset().await?;
    let expected_branch = dataset.manifest().branch.clone();
    crate::materialized_view::ensure_not_a_view(
        &table.name,
        &dataset.schema().metadata,
        "add columns to",
    )?;

    let mut nulls = Vec::<Arc<ArrowField>>::new();
    if !computed.is_empty() {
        let (declared_dataset, declared) =
            plan_declare(table, expected_branch.as_deref(), &computed, options, None).await?;
        nulls.extend(declared.fields().iter().cloned());
        dataset = declared_dataset;
        crate::materialized_view::ensure_not_a_view(
            &table.name,
            &dataset.schema().metadata,
            "add columns to",
        )?;
    }
    let mut evaluated = None;
    for transform in transforms {
        match transform {
            NewColumnTransform::AllNulls(schema) => {
                computed_columns::ensure_no_foreign_declarations(schema.fields())?;
                nulls.extend(schema.fields().iter().cloned());
            }
            NewColumnTransform::Stream(_) | NewColumnTransform::Reader(_) => {
                return Err(Error::InvalidInput {
                    message: "a Stream or Reader transform cannot share an add_columns call \
                              with other columns"
                        .into(),
                });
            }
            transform => {
                if let NewColumnTransform::BatchUDF(udf) = &transform {
                    computed_columns::ensure_no_foreign_declarations(udf.output_schema.fields())?;
                }
                if evaluated.replace(transform).is_some() {
                    return Err(Error::InvalidInput {
                        message: "add_columns takes at most one transform that computes values"
                            .into(),
                    });
                }
            }
        }
    }

    let mut dataset = (*dataset).clone();
    let mut names = nulls
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    names.extend(evaluated.iter().flat_map(new_column_names));
    computed_columns::ensure_not_function_bound(
        &ArrowSchema::from(dataset.schema()),
        "schema evolution",
        &names,
    )?;
    let mut seen = HashSet::new();
    for name in &names {
        if dataset
            .schema()
            .fields
            .iter()
            .any(|field| &field.name == name)
        {
            return Err(Error::InvalidInput {
                message: format!("column '{name}' already exists in the table"),
            });
        }
        if !seen.insert(name) {
            return Err(Error::InvalidInput {
                message: format!("column '{name}' is added more than once"),
            });
        }
    }
    // Lance checks this for an AllNulls transform, which an empty table skips.
    if let Some(field) = nulls.iter().find(|field| !field.is_nullable()) {
        return Err(Error::InvalidInput {
            message: format!("all-null column '{}' must be nullable", field.name()),
        });
    }
    let null_schema = Arc::new(ArrowSchema::new(nulls));
    let Some(evaluated) = evaluated else {
        return commit_add_columns_on(
            table,
            dataset,
            NewColumnTransform::AllNulls(null_schema),
            None,
        )
        .await;
    };

    let fragments = dataset.get_fragments();
    if fragments.is_empty() {
        // With no rows to compute, one Lance transform carries every field
        // and its mapper never runs.
        let mut fields = match &evaluated {
            NewColumnTransform::SqlExpressions(expressions) => {
                sql_output_fields(&dataset, expressions)?
            }
            NewColumnTransform::BatchUDF(udf) => udf.output_schema.fields().to_vec(),
            _ => unreachable!("only SQL and UDF transforms compute values here"),
        };
        fields.extend(null_schema.fields().iter().cloned());
        let udf = BatchUDF {
            mapper: Box::new(|_| Err(lance::Error::internal("the table has no rows to map"))),
            output_schema: Arc::new(ArrowSchema::new(fields)),
            result_checkpoint: None,
        };
        return table
            .dataset
            .commit_and_update(async move {
                dataset
                    .add_columns(NewColumnTransform::BatchUDF(udf), None, None)
                    .await?;
                let version = dataset.version().version;
                Ok::<_, Error>((dataset, AddColumnsResult { version }))
            })
            .await;
    }

    // Lance validates the all-null fields; a metadata-only stage writes no files.
    if !null_schema.fields().is_empty() {
        let _ = fragments[0]
            .add_columns_with_cleanup(
                NewColumnTransform::AllNulls(null_schema.clone()),
                None,
                None,
            )
            .await?;
    }
    let per_fragment = repeatable(evaluated);
    let mut cleanups = Vec::with_capacity(fragments.len());
    let mut staged = Vec::with_capacity(fragments.len());
    let schema = async {
        let mut schema = None;
        for fragment in &fragments {
            let result = fragment
                .add_columns_with_cleanup(per_fragment(), read_columns.clone(), None)
                .await?;
            cleanups.push(result.cleanup);
            staged.push(result.fragment);
            schema = Some(result.schema);
        }
        // Every stage assigns the computed fields the same ids; the all-null
        // fields take the ids after them.
        let mut schema = schema
            .expect("at least one fragment was staged")
            .merge(null_schema.as_ref())?;
        schema.try_set_field_id(Some(dataset.manifest.max_field_id()))?;
        Ok::<_, lance::Error>(schema)
    }
    .await;
    let schema = match schema {
        Ok(schema) => schema,
        Err(error) => {
            for cleanup in cleanups {
                cleanup.cleanup().await;
            }
            return Err(error.into());
        }
    };
    let preserves_nullability = schema
        .fields
        .iter()
        .filter(|field| seen.contains(&field.name))
        .all(|field| field.nullable);
    let transaction = Transaction::new(
        dataset.manifest.version,
        Operation::Merge {
            fragments: staged,
            schema,
            preserves_nullability,
        },
        None,
    );
    // A failed commit may still have landed, so its files are left for cleanup
    // by dataset garbage collection, as lance's own add_columns does.
    table
        .dataset
        .commit_and_update(async move {
            let dataset = CommitBuilder::new(Arc::new(dataset))
                .execute(transaction)
                .await?;
            let version = dataset.version().version;
            Ok::<_, Error>((dataset, AddColumnsResult { version }))
        })
        .await
}

/// The fields `expressions` produce, typed by the planner lance's
/// `SqlExpressions` transform uses.
fn sql_output_fields(
    dataset: &Dataset,
    expressions: &[(String, String)],
) -> Result<Vec<Arc<ArrowField>>> {
    let schema = Arc::new(ArrowSchema::from(dataset.schema()));
    let planner = Planner::new(schema.clone());
    expressions
        .iter()
        .map(|(name, expression)| {
            let expr = planner.optimize_expr(planner.parse_expr(expression)?)?;
            let expr = planner.create_physical_expr(&expr)?;
            Ok(Arc::new(ArrowField::new(
                name,
                expr.data_type(&schema)?,
                expr.nullable(&schema)?,
            )))
        })
        .collect()
}

type Mapper = dyn Fn(&RecordBatch) -> lance::Result<RecordBatch> + Send + Sync;

/// Hand out `transform` once per fragment. Takes a SQL or UDF transform.
fn repeatable(transform: NewColumnTransform) -> Box<dyn Fn() -> NewColumnTransform + Send + Sync> {
    match transform {
        NewColumnTransform::SqlExpressions(expressions) => {
            Box::new(move || NewColumnTransform::SqlExpressions(expressions.clone()))
        }
        NewColumnTransform::BatchUDF(udf) => {
            let mapper: Arc<Mapper> = Arc::from(udf.mapper);
            Box::new(move || {
                let mapper = mapper.clone();
                NewColumnTransform::BatchUDF(BatchUDF {
                    mapper: Box::new(move |batch| mapper(batch)),
                    output_schema: udf.output_schema.clone(),
                    result_checkpoint: udf.result_checkpoint.clone(),
                })
            })
        }
        _ => unreachable!("only SQL and UDF transforms are staged per fragment"),
    }
}

/// The top-level columns `transforms` adds.
pub(crate) fn new_column_names(transforms: &NewColumnTransform) -> Vec<String> {
    let names = |schema: &ArrowSchema| {
        schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>()
    };
    match transforms {
        NewColumnTransform::SqlExpressions(expressions) => {
            expressions.iter().map(|(name, _)| name.clone()).collect()
        }
        NewColumnTransform::AllNulls(schema) => names(schema),
        NewColumnTransform::BatchUDF(udf) => names(&udf.output_schema),
        NewColumnTransform::Stream(stream) => names(&stream.schema()),
        NewColumnTransform::Reader(reader) => names(&reader.schema()),
    }
}

#[cfg(test)]
pub(crate) async fn commit_add_columns(
    table: &NativeTable,
    transforms: NewColumnTransform,
    read_columns: Option<Vec<String>>,
) -> Result<AddColumnsResult> {
    let dataset = (*table.dataset.writable_dataset().await?).clone();
    commit_add_columns_on(table, dataset, transforms, read_columns).await
}

async fn commit_add_columns_on(
    table: &NativeTable,
    mut dataset: Dataset,
    transforms: NewColumnTransform,
    read_columns: Option<Vec<String>>,
) -> Result<AddColumnsResult> {
    // Null columns change only the manifest. Any other transform computes data
    // before it commits, and that work must stop with the caller.
    let only_commits = matches!(transforms, NewColumnTransform::AllNulls(_));
    let commit = async move {
        dataset.add_columns(transforms, read_columns, None).await?;
        let version = dataset.version().version;
        Ok::<_, Error>((dataset, AddColumnsResult { version }))
    };
    if only_commits {
        return table.dataset.commit_and_update(commit).await;
    }
    let (dataset, result) = commit.await?;
    table.dataset.update(dataset);
    Ok(result)
}

/// Native and SDK embedding configurations refer to top-level columns by name.
/// Lance's schema evolution preserves this metadata, so reject operations that
/// would leave those names dangling without loading an embedding function.
fn ensure_not_embedding_column<'a>(
    schema: &SchemaRef,
    operation: &str,
    paths: impl IntoIterator<Item = &'a str>,
) -> Result<()> {
    #[derive(Deserialize)]
    struct EmbeddingColumns {
        #[serde(alias = "sourceColumn")]
        source_column: String,
        #[serde(alias = "vectorColumn", alias = "dest_column", alias = "destColumn")]
        vector_column: String,
    }
    let mut embeddings: Vec<EmbeddingColumns> = match schema.metadata.get("embedding_functions") {
        Some(raw) => serde_json::from_str(raw).map_err(|error| Error::InvalidInput {
            message: format!("Invalid embedding_functions metadata: {error}"),
        })?,
        None => Vec::new(),
    };
    let definition = TableDefinition::try_from_rich_schema(schema.clone())?;
    embeddings.extend(
        definition
            .column_definitions
            .into_iter()
            .filter_map(|column| {
                let ColumnKind::Embedding(embedding) = column.kind else {
                    return None;
                };
                let vector_column = embedding
                    .dest_column
                    .unwrap_or_else(|| format!("{}_embedding", embedding.source_column));
                Some(EmbeddingColumns {
                    source_column: embedding.source_column,
                    vector_column,
                })
            }),
    );
    for path in paths {
        // Use Lance's path grammar so quoting or a nested path cannot bypass
        // the check. Altering a child also changes the embedding's input.
        let column = computed_columns::field_root(path)?;
        if embeddings
            .iter()
            .any(|embedding| embedding.source_column == column || embedding.vector_column == column)
        {
            return Err(Error::InvalidInput {
                message: format!(
                    "Cannot {operation} column '{path}' because it is used by an embedding function"
                ),
            });
        }
    }
    Ok(())
}

/// Internal implementation of the alter columns logic.
///
/// Alters existing columns in the table (rename, change type, or modify nullability).
pub(crate) async fn execute_alter_columns(
    table: &NativeTable,
    alterations: &[ColumnAlteration],
) -> Result<AlterColumnsResult> {
    let mut dataset = (*table.dataset.writable_dataset().await?).clone();
    let schema = std::sync::Arc::new(ArrowSchema::from(dataset.schema()));
    ensure_only_computed_columns_of_a_view(
        table,
        &dataset,
        &schema,
        "alter columns of",
        alterations
            .iter()
            .map(|alteration| alteration.path.as_str()),
    )?;
    // A Function binding stores its columns' exact fields, nullability
    // included, so every alteration of one counts, and a rename's target too.
    computed_columns::ensure_not_function_bound(
        schema.as_ref(),
        "schema evolution",
        alterations.iter().flat_map(|alteration| {
            std::iter::once(alteration.path.as_str()).chain(alteration.rename.as_deref())
        }),
    )?;
    ensure_not_embedding_column(
        &schema,
        "rename",
        alterations
            .iter()
            .filter(|alteration| alteration.rename.is_some())
            .map(|alteration| alteration.path.as_str()),
    )?;
    // Nullability is not part of what an expression resolves against, so only
    // a rename or a retype can invalidate a binding.
    let rebinding = alterations
        .iter()
        .filter(|alteration| alteration.rename.is_some() || alteration.data_type.is_some())
        .map(|alteration| alteration.path.as_str())
        .collect::<Vec<_>>();
    computed_columns::ensure_not_an_input(
        &schema,
        &rebinding,
        dataset.session().datafusion_session(),
    )?;
    let retyped = alterations
        .iter()
        .filter(|alteration| alteration.data_type.is_some())
        .map(|alteration| alteration.path.as_str())
        .collect::<Vec<_>>();
    computed_columns::ensure_not_retyped(schema.as_ref(), &retyped)?;
    // A cast rewrites data and `nullable: false` can scan for nulls. That work
    // must stop with the caller; the other changes only commit.
    let only_commits = alterations
        .iter()
        .all(|alteration| alteration.data_type.is_none() && alteration.nullable != Some(false));
    // `ColumnAlteration` is not `Clone`.
    let alterations = alterations
        .iter()
        .map(|alteration| ColumnAlteration {
            path: alteration.path.clone(),
            rename: alteration.rename.clone(),
            nullable: alteration.nullable,
            data_type: alteration.data_type.clone(),
        })
        .collect::<Vec<_>>();
    let commit = async move {
        dataset.alter_columns(&alterations).await?;
        let version = dataset.version().version;
        Ok::<_, Error>((dataset, AlterColumnsResult { version }))
    };
    if only_commits {
        return table.dataset.commit_and_update(commit).await;
    }
    let (dataset, result) = commit.await?;
    table.dataset.update(dataset);
    Ok(result)
}

/// Internal implementation of the drop columns logic.
///
/// Removes columns from the table.
pub(crate) async fn execute_drop_columns(
    table: &NativeTable,
    columns: &[&str],
) -> Result<DropColumnsResult> {
    let dataset = (*table.dataset.writable_dataset().await?).clone();
    let schema = std::sync::Arc::new(ArrowSchema::from(dataset.schema()));
    ensure_only_computed_columns_of_a_view(
        table,
        &dataset,
        &schema,
        "drop columns of",
        columns.iter().copied(),
    )?;
    let unbinding = computed_columns::plan_function_unbinding(schema.as_ref(), columns)?;

    let mut names = columns.iter().map(|c| c.to_string()).collect::<Vec<_>>();
    names.extend(unbinding.assignment_columns.iter().cloned());
    let dropped = names.iter().map(String::as_str).collect::<Vec<_>>();
    ensure_not_embedding_column(&schema, "drop", dropped.iter().copied())?;
    computed_columns::ensure_not_bound_by(&unbinding.retained, "schema evolution", &dropped)?;
    computed_columns::ensure_not_an_input_of(
        &schema,
        &dropped,
        &dropped,
        dataset.session().datafusion_session(),
    )?;

    if !unbinding.is_noop() {
        // The retirement commits before the projection, so the whole
        // projection has to be known valid against this revision first --
        // otherwise the binding is gone and the columns are not. Lance plans
        // it rather than this repeating the rules: dropping a struct's last
        // child removes the struct, and data files that disagree on metadata
        // semantics are refused, neither of which an approximation here would
        // get right.
        dataset.plan_drop_columns(&dropped)?;
    }
    drop(dropped);
    table
        .dataset
        .commit_and_update(async move {
            let mut dataset = if unbinding.is_noop() {
                dataset
            } else {
                commit_function_unbinding(dataset, &unbinding).await?
            };
            let dropped = names.iter().map(String::as_str).collect::<Vec<_>>();
            dataset.drop_columns(&dropped).await?;
            let version = dataset.version().version;
            Ok::<_, Error>((dataset, DropColumnsResult { version }))
        })
        .await
}

/// A view's stored columns are the definition's output, which refresh checks
/// against the view's schema; only its computed columns may be altered or
/// dropped.
fn ensure_only_computed_columns_of_a_view<'a>(
    table: &NativeTable,
    dataset: &Dataset,
    schema: &ArrowSchema,
    operation: &str,
    paths: impl IntoIterator<Item = &'a str>,
) -> Result<()> {
    let metadata = &dataset.schema().metadata;
    if !metadata.contains_key(crate::materialized_view::DEFINITION_META_KEY) {
        return Ok(());
    }
    let computed = computed_columns::computed_columns(schema);
    for path in paths {
        let is_computed = computed_columns::whole_column(path)?
            .is_some_and(|name| computed.iter().any(|column| column.name == name));
        if !is_computed {
            return crate::materialized_view::ensure_not_a_view(&table.name, metadata, operation);
        }
    }
    Ok(())
}

/// Retire the bindings a drop covers, in the commit before it.
///
/// A binding lives in three places -- the schema-metadata envelope, each
/// output's `computed_column.*` field metadata, and the columns themselves --
/// and readers cross-check the first two, so a state with one of them removed
/// is a table that refuses every write. Clearing both metadata halves in one
/// `UpdateConfig` leaves the outputs as ordinary columns holding their last
/// values: valid on its own, and the drop that follows is then an ordinary
/// drop. Interrupted in between, the columns are still there to be dropped
/// again.
///
/// Not folded into the drop's own `Operation::Project`, though it carries a
/// schema: the transaction proto records `Project` as fields alone, so the
/// metadata edit would survive only in this writer's memory.
async fn commit_function_unbinding(
    dataset: Dataset,
    unbinding: &computed_columns::FunctionUnbinding,
) -> Result<Dataset> {
    let bindings = UpdateMap {
        update_entries: vec![UpdateMapEntry {
            key: computed_columns::FUNCTION_BINDINGS_META_KEY.to_string(),
            value: unbinding.bindings_metadata.clone(),
        }],
        replace: false,
    };
    let mut field_metadata_updates = HashMap::new();
    for column in &unbinding.cleared_columns {
        let field = dataset
            .schema()
            .field(column)
            .ok_or_else(|| Error::InvalidInput {
                message: format!("Function output '{column}' does not exist in the table"),
            })?;
        let cleared = field
            .metadata
            .keys()
            .filter(|key| computed_columns::is_declaration_key(key))
            .map(|key| UpdateMapEntry {
                key: key.clone(),
                value: None,
            })
            .collect::<Vec<_>>();
        field_metadata_updates.insert(
            field.id,
            UpdateMap {
                update_entries: cleared,
                replace: false,
            },
        );
    }
    let transaction = Transaction::new(
        dataset.manifest.version,
        Operation::UpdateConfig {
            config_updates: None,
            table_metadata_updates: None,
            schema_metadata_updates: Some(bindings),
            field_metadata_updates,
        },
        None,
    );
    Ok(CommitBuilder::new(std::sync::Arc::new(dataset))
        .execute(transaction)
        .await?)
}

/// Internal implementation of the update field metadata logic.
///
/// Merges or replaces per-field metadata, addressing fields by dot-path.
pub(crate) async fn execute_update_field_metadata(
    table: &NativeTable,
    updates: &[FieldMetadataUpdate],
) -> Result<UpdateFieldMetadataResult> {
    let mut dataset = (*table.dataset.writable_dataset().await?).clone();

    // A declaration is validated as a whole at declare time; editing its keys
    // here would bypass that, fabricate one on a plain column, or move a
    // binding out from under a refresh. A replace on a declared column would
    // silently erase it.
    let schema = ArrowSchema::from(dataset.schema());
    computed_columns::ensure_not_function_bound(
        &schema,
        "field metadata update",
        updates.iter().map(|update| update.path.as_str()),
    )?;
    let declared: Vec<String> = computed_columns::computed_columns(&schema)
        .into_iter()
        .map(|declaration| declaration.name)
        .collect();
    for update in updates {
        if update
            .metadata
            .keys()
            .any(|key| computed_columns::is_declaration_key(key))
        {
            return Err(Error::InvalidInput {
                message: format!(
                    "metadata keys of a computed-column declaration cannot be edited \
                     (path '{}'); drop the column and declare it again",
                    update.path
                ),
            });
        }
        if update.replace
            && declared
                .iter()
                .any(|name| *name == computed_columns::root(&update.path))
        {
            return Err(Error::InvalidInput {
                message: format!(
                    "replacing all metadata of computed column '{}' would erase its \
                     declaration; drop the column and declare it again",
                    update.path
                ),
            });
        }
    }

    let updates = updates.to_vec();
    table
        .dataset
        .commit_and_update(async move {
            let mut builder = dataset.update_field_metadata();
            for update in &updates {
                let entries = update.metadata.iter().map(|(k, v)| (k.clone(), v.clone()));
                builder = if update.replace {
                    builder.replace(&update.path, entries)?
                } else {
                    builder.update(&update.path, entries)?
                };
            }
            builder.await?;
            let version = dataset.version().version;
            Ok::<_, Error>((dataset, UpdateFieldMetadataResult { version }))
        })
        .await
}

#[cfg(test)]
mod tests {
    use arrow_array::{Int32Array, StringArray, record_batch};
    use arrow_schema::DataType;
    use futures::TryStreamExt;
    use lance::dataset::ColumnAlteration;

    use super::FieldMetadataUpdate;
    use crate::connect;
    use crate::function::FunctionBinding;
    use crate::query::{ExecutableQuery, QueryBase, Select};
    use crate::table::NewColumnTransform;
    use crate::table::computed_columns::test_support::{
        bound_table, stamp_bindings, text_features_binding,
    };
    use crate::table::computed_columns::{
        FUNCTION_BINDINGS_META_KEY, ensure_supported_function_metadata, function_bindings,
        is_declaration_key,
    };
    use crate::{Error, Table};
    use std::collections::HashMap;

    fn metadata_update(path: &str) -> FieldMetadataUpdate {
        FieldMetadataUpdate {
            path: path.into(),
            metadata: HashMap::from([("unit".to_string(), Some("label".to_string()))]),
            replace: false,
        }
    }

    /// Columns no binding uses evolve as on any table, and the binding is
    /// still valid afterwards, which is what every later write checks.
    #[tokio::test]
    async fn test_schema_evolution_leaves_unbound_columns_free_on_a_bound_table() {
        let table = bound_table().await;
        table
            .add_columns()
            .transform(NewColumnTransform::SqlExpressions(vec![(
                "eager".into(),
                "1".into(),
            )]))
            .execute()
            .await
            .unwrap();
        if cfg!(feature = "experimental-functions") {
            table
                .add_columns()
                .computed("derived", "spare * 2")
                .execute()
                .await
                .unwrap();
        }
        table
            .update_field_metadata(&[metadata_update("eager")])
            .await
            .unwrap();
        table
            .alter_columns(&[ColumnAlteration::new("eager".into()).rename("moved".into())])
            .await
            .unwrap();
        table.drop_columns(&["moved"]).await.unwrap();

        let schema = table.schema().await.unwrap();
        ensure_supported_function_metadata(&schema).unwrap();
        assert_eq!(function_bindings(&schema).unwrap().len(), 1);
        assert_eq!(
            schema.field_with_name("derived").is_ok(),
            cfg!(feature = "experimental-functions")
        );
        assert!(schema.field_with_name("moved").is_err());
    }

    fn bound(err: Error) {
        assert!(
            matches!(&err, Error::InvalidInput { message }
                if message.contains("a Function binding reads or writes it")),
            "{err:?}"
        );
    }

    fn incomplete_group(err: Error) {
        assert!(
            matches!(&err, Error::InvalidInput { message }
                if message.contains("must drop every output of its binding")),
            "{err:?}"
        );
    }

    async fn bindings_of(table: &Table) -> Vec<FunctionBinding> {
        function_bindings(table.schema().await.unwrap().as_ref()).unwrap()
    }

    /// Every schema-evolution door refuses a column a binding reads or
    /// writes, including a rename onto one.
    #[tokio::test]
    async fn test_schema_evolution_refuses_the_columns_a_function_binding_uses() {
        let table = bound_table().await;
        let version = table.version().await.unwrap();
        for column in ["title", "body", "search_text", "search_token_count"] {
            // A lone drop of an output is refused too, but for its siblings
            // rather than for the binding; see the retirement tests below.
            let err = table.drop_columns(&[column]).await.unwrap_err();
            if column.starts_with("search_") {
                incomplete_group(err);
            } else {
                bound(err);
            }
            bound(
                table
                    .alter_columns(&[ColumnAlteration::new(column.into()).rename("moved".into())])
                    .await
                    .unwrap_err(),
            );
            bound(
                table
                    .alter_columns(&[ColumnAlteration::new(column.into()).set_nullable(false)])
                    .await
                    .unwrap_err(),
            );
            bound(
                table
                    .update_field_metadata(&[metadata_update(column)])
                    .await
                    .unwrap_err(),
            );
            bound(
                table
                    .add_columns()
                    .transform(NewColumnTransform::SqlExpressions(vec![(
                        column.into(),
                        "1".into(),
                    )]))
                    .execute()
                    .await
                    .unwrap_err(),
            );
            if cfg!(feature = "experimental-functions") {
                bound(
                    table
                        .add_columns()
                        .computed(column, "1")
                        .execute()
                        .await
                        .unwrap_err(),
                );
            }
        }
        bound(
            table
                .alter_columns(&[ColumnAlteration::new("spare".into()).rename("title".into())])
                .await
                .unwrap_err(),
        );
        assert_eq!(table.version().await.unwrap(), version);
    }

    /// Lance resolves a quoted spelling to the same field as the bare one,
    /// so the guard compares identities, not text.
    #[tokio::test]
    async fn quoted_function_output_path_is_still_refused() {
        let table = bound_table().await;
        let version = table.version().await.unwrap();
        for path in ["`title`", "`search_text`", "`title`.nested"] {
            let err = table.drop_columns(&[path]).await.unwrap_err();
            if path == "`search_text`" {
                incomplete_group(err);
            } else {
                bound(err);
            }
            bound(
                table
                    .alter_columns(&[ColumnAlteration::new(path.into()).set_nullable(false)])
                    .await
                    .unwrap_err(),
            );
            bound(
                table
                    .update_field_metadata(&[metadata_update(path)])
                    .await
                    .unwrap_err(),
            );
        }
        bound(
            table
                .alter_columns(&[ColumnAlteration::new("spare".into()).rename("`title`".into())])
                .await
                .unwrap_err(),
        );
        assert_eq!(table.version().await.unwrap(), version);
    }

    // Add Columns Tests

    #[tokio::test]
    async fn test_add_columns_with_sql_expression() {
        let conn = connect("memory://").execute().await.unwrap();

        let batch = record_batch!(("id", Int32, [1, 2, 3, 4, 5])).unwrap();

        let table = conn
            .create_table("test_add_columns", batch)
            .execute()
            .await
            .unwrap();

        let initial_version = table.version().await.unwrap();

        // Add a computed column
        let result = table
            .add_columns()
            .transform(NewColumnTransform::SqlExpressions(vec![(
                "doubled".into(),
                "id * 2".into(),
            )]))
            .execute()
            .await
            .unwrap();

        // Version should increment
        assert!(result.version > initial_version);

        // Verify the new column exists with correct values
        let batches = table
            .query()
            .select(Select::columns(&["id", "doubled"]))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let batch = &batches[0];
        let ids: Vec<i32> = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .iter()
            .map(|v| v.unwrap())
            .collect();
        let doubled: Vec<i32> = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .iter()
            .map(|v| v.unwrap())
            .collect();

        for (id, d) in ids.iter().zip(doubled.iter()) {
            assert_eq!(*d, id * 2);
        }
    }

    #[tokio::test]
    async fn test_add_multiple_columns() {
        let conn = connect("memory://").execute().await.unwrap();

        let batch = record_batch!(("x", Int32, [10, 20, 30])).unwrap();

        let table = conn
            .create_table("test_add_multi_columns", batch)
            .execute()
            .await
            .unwrap();

        // Add multiple columns at once
        table
            .add_columns()
            .transform(NewColumnTransform::SqlExpressions(vec![
                ("y".into(), "x + 1".into()),
                ("z".into(), "x * x".into()),
            ]))
            .execute()
            .await
            .unwrap();

        // Verify schema has all columns
        let schema = table.schema().await.unwrap();
        assert_eq!(schema.fields().len(), 3);
        assert!(schema.field_with_name("x").is_ok());
        assert!(schema.field_with_name("y").is_ok());
        assert!(schema.field_with_name("z").is_ok());
    }

    #[tokio::test]
    async fn test_add_column_with_constant_expression() {
        let conn = connect("memory://").execute().await.unwrap();

        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();

        let table = conn
            .create_table("test_add_const_column", batch)
            .execute()
            .await
            .unwrap();

        // Add a column with a constant value
        table
            .add_columns()
            .transform(NewColumnTransform::SqlExpressions(vec![(
                "constant".into(),
                "42".into(),
            )]))
            .execute()
            .await
            .unwrap();

        let schema = table.schema().await.unwrap();
        assert!(schema.field_with_name("constant").is_ok());

        // Verify all values are 42
        let batches = table
            .query()
            .select(Select::columns(&["constant"]))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let batch = &batches[0];
        let values = batch["constant"]
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap()
            .values();
        assert!(values.iter().all(|&v| v == 42));
    }

    // Alter Columns Tests

    #[rstest::rstest]
    #[case("source_column", "vector_column", "text")]
    #[case("sourceColumn", "vectorColumn", "text")]
    #[case("source_column", "vector_column", "text with space")]
    #[tokio::test]
    async fn test_schema_evolution_preserves_embedding_bindings(
        #[case] source_key: &str,
        #[case] vector_key: &str,
        #[case] source_column: &str,
    ) {
        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(
            ("id", Int32, [1]),
            (source_column, Utf8, ["hello"]),
            ("vector", Int32, [1])
        )
        .unwrap();
        let metadata = serde_json::json!([{
            "name": "test",
            (source_key): source_column,
            (vector_key): "vector",
            "model": {},
        }]);
        let schema = batch
            .schema()
            .as_ref()
            .clone()
            .with_metadata(HashMap::from([(
                "embedding_functions".to_string(),
                metadata.to_string(),
            )]));
        let batch = batch.with_schema(std::sync::Arc::new(schema)).unwrap();
        let table = conn
            .create_table("test", batch.clone())
            .execute()
            .await
            .unwrap();
        let schema = table.schema().await.unwrap();
        let version = table.version().await.unwrap();

        for path in [format!("`{source_column}`"), "vector".to_string()] {
            let err = table
                .alter_columns(&[
                    ColumnAlteration::new("id".into()).rename("new_id".into()),
                    ColumnAlteration::new(path.clone()).rename("renamed".into()),
                ])
                .await
                .unwrap_err();
            assert!(matches!(err, Error::InvalidInput { .. }), "got {err:?}");
            assert!(err.to_string().contains("used by an embedding function"));

            let err = table.drop_columns(&["id", &path]).await.unwrap_err();
            assert!(matches!(err, Error::InvalidInput { .. }), "got {err:?}");
            assert!(err.to_string().contains("used by an embedding function"));
            assert_eq!(table.schema().await.unwrap(), schema);
            assert_eq!(table.version().await.unwrap(), version);
        }

        let reopened = conn.open_table("test").execute().await.unwrap();
        assert_eq!(reopened.schema().await.unwrap(), schema);
        reopened.add(batch).execute().await.unwrap();
        assert_eq!(reopened.count_rows(None).await.unwrap(), 2);

        // Nullability and operations on unrelated columns remain supported.
        reopened
            .alter_columns(&[ColumnAlteration::new("vector".into()).set_nullable(true)])
            .await
            .unwrap();
        reopened
            .alter_columns(&[ColumnAlteration::new("id".into()).rename("new_id".into())])
            .await
            .unwrap();
        reopened.drop_columns(&["new_id"]).await.unwrap();
        assert_eq!(
            reopened.schema().await.unwrap().metadata(),
            schema.metadata()
        );
    }

    /// Old Python tables can store an empty object for no embeddings.
    #[tokio::test]
    async fn test_schema_evolution_accepts_empty_object_embedding_metadata() {
        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(("id", Int32, [1]), ("text", Utf8, ["hello"])).unwrap();
        let schema = batch
            .schema()
            .as_ref()
            .clone()
            .with_metadata(HashMap::from([(
                "embedding_functions".to_string(),
                "{}".to_string(),
            )]));
        let batch = batch.with_schema(std::sync::Arc::new(schema)).unwrap();
        let table = conn.create_table("test", batch).execute().await.unwrap();

        table
            .alter_columns(&[ColumnAlteration::new("text".into()).rename("title".into())])
            .await
            .unwrap();
        table.drop_columns(&["title"]).await.unwrap();

        assert_eq!(table.schema().await.unwrap().fields().len(), 1);
    }

    #[tokio::test]
    async fn test_alter_columns_rejects_missing_changes() {
        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        let table = conn.create_table("test", batch).execute().await.unwrap();
        let initial_version = table.version().await.unwrap();
        let initial_schema = table.schema().await.unwrap();

        for alterations in [
            vec![ColumnAlteration::new("id".into())],
            vec![
                ColumnAlteration::new("id".into()).rename("new_id".into()),
                ColumnAlteration::new("id".into()),
            ],
        ] {
            let err = table.alter_columns(&alterations).await.unwrap_err();
            assert!(matches!(err, Error::InvalidInput { .. }), "got {err:?}");
            assert!(err.to_string().contains("path 'id'"));
            assert_eq!(table.version().await.unwrap(), initial_version);
            assert_eq!(table.schema().await.unwrap(), initial_schema);
        }
    }

    #[tokio::test]
    async fn test_alter_column_rename() {
        let conn = connect("memory://").execute().await.unwrap();

        let batch = record_batch!(("old_name", Int32, [1, 2, 3])).unwrap();

        let table = conn
            .create_table("test_alter_rename", batch)
            .execute()
            .await
            .unwrap();

        let initial_version = table.version().await.unwrap();

        // Rename the column
        let result = table
            .alter_columns(&[ColumnAlteration::new("old_name".into()).rename("new_name".into())])
            .await
            .unwrap();

        // Version should increment
        assert!(result.version > initial_version);

        // Verify rename
        let schema = table.schema().await.unwrap();
        assert!(schema.field_with_name("old_name").is_err());
        assert!(schema.field_with_name("new_name").is_ok());
    }

    #[tokio::test]
    async fn test_alter_column_set_nullable() {
        use arrow_array::RecordBatch;
        use arrow_schema::{Field, Schema};
        use std::sync::Arc;

        let conn = connect("memory://").execute().await.unwrap();

        // Create a schema with a non-nullable field
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int32,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();

        let table = conn
            .create_table("test_alter_nullable", batch)
            .execute()
            .await
            .unwrap();

        // Initially non-nullable
        let schema = table.schema().await.unwrap();
        assert!(!schema.field_with_name("value").unwrap().is_nullable());

        // Make it nullable
        table
            .alter_columns(&[ColumnAlteration::new("value".into()).set_nullable(true)])
            .await
            .unwrap();

        // Verify it's now nullable
        let schema = table.schema().await.unwrap();
        assert!(schema.field_with_name("value").unwrap().is_nullable());
    }

    #[tokio::test]
    async fn test_alter_column_cast_type() {
        let conn = connect("memory://").execute().await.unwrap();

        let batch = record_batch!(("num", Int32, [1, 2, 3])).unwrap();

        let table = conn
            .create_table("test_cast_type", batch)
            .execute()
            .await
            .unwrap();

        // Cast Int32 to Int64 (a supported cast)
        table
            .alter_columns(&[ColumnAlteration::new("num".into()).cast_to(DataType::Int64)])
            .await
            .unwrap();

        // Verify type changed
        let schema = table.schema().await.unwrap();
        assert_eq!(
            schema.field_with_name("num").unwrap().data_type(),
            &DataType::Int64
        );

        // Query the data and verify the returned type is correct
        let batches = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let batch = &batches[0];
        let values = batch["num"]
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap()
            .values();
        assert_eq!(values.as_ref(), &[1i64, 2, 3]);
    }

    #[tokio::test]
    async fn test_alter_column_invalid_cast_fails() {
        let conn = connect("memory://").execute().await.unwrap();

        let batch = record_batch!(("num", Int32, [1, 2, 3])).unwrap();

        let table = conn
            .create_table("test_invalid_cast", batch)
            .execute()
            .await
            .unwrap();

        // Casting Int32 to Float64 is not supported
        let result = table
            .alter_columns(&[ColumnAlteration::new("num".into()).cast_to(DataType::Float64)])
            .await;
        let err = result.unwrap_err();
        assert!(
            err.to_string().contains("cast"),
            "Expected error message to contain 'cast', got: {}",
            err
        );
    }

    #[tokio::test]
    async fn test_alter_multiple_columns() {
        let conn = connect("memory://").execute().await.unwrap();

        let batch = record_batch!(("a", Int32, [1, 2, 3]), ("b", Int32, [4, 5, 6])).unwrap();

        let table = conn
            .create_table("test_alter_multi", batch)
            .execute()
            .await
            .unwrap();

        // Alter multiple columns at once
        table
            .alter_columns(&[
                ColumnAlteration::new("a".into()).rename("alpha".into()),
                ColumnAlteration::new("b".into()).set_nullable(true),
            ])
            .await
            .unwrap();

        let schema = table.schema().await.unwrap();
        assert!(schema.field_with_name("alpha").is_ok());
        assert!(schema.field_with_name("a").is_err());
        assert!(schema.field_with_name("b").unwrap().is_nullable());
    }

    // Drop Columns Tests

    #[tokio::test]
    async fn test_drop_single_column() {
        let conn = connect("memory://").execute().await.unwrap();

        let batch =
            record_batch!(("keep", Int32, [1, 2, 3]), ("remove", Int32, [4, 5, 6])).unwrap();

        let table = conn
            .create_table("test_drop_single", batch)
            .execute()
            .await
            .unwrap();

        let initial_version = table.version().await.unwrap();

        // Drop a column
        let result = table.drop_columns(&["remove"]).await.unwrap();

        // Version should increment
        assert!(result.version > initial_version);

        // Verify column was dropped
        let schema = table.schema().await.unwrap();
        assert_eq!(schema.fields().len(), 1);
        assert!(schema.field_with_name("keep").is_ok());
        assert!(schema.field_with_name("remove").is_err());
    }

    #[tokio::test]
    async fn test_drop_multiple_columns() {
        let conn = connect("memory://").execute().await.unwrap();

        let batch = record_batch!(
            ("a", Int32, [1, 2]),
            ("b", Int32, [3, 4]),
            ("c", Int32, [5, 6]),
            ("d", Int32, [7, 8])
        )
        .unwrap();

        let table = conn
            .create_table("test_drop_multi", batch)
            .execute()
            .await
            .unwrap();

        // Drop multiple columns
        table.drop_columns(&["b", "d"]).await.unwrap();

        // Verify only a and c remain
        let schema = table.schema().await.unwrap();
        assert_eq!(schema.fields().len(), 2);
        assert!(schema.field_with_name("a").is_ok());
        assert!(schema.field_with_name("c").is_ok());
        assert!(schema.field_with_name("b").is_err());
        assert!(schema.field_with_name("d").is_err());
    }

    #[tokio::test]
    async fn test_drop_column_preserves_data() {
        let conn = connect("memory://").execute().await.unwrap();

        let batch = record_batch!(
            ("id", Int32, [1, 2, 3]),
            ("name", Utf8, ["a", "b", "c"]),
            ("extra", Int32, [10, 20, 30])
        )
        .unwrap();

        let table = conn
            .create_table("test_drop_preserves", batch)
            .execute()
            .await
            .unwrap();

        // Drop the extra column
        table.drop_columns(&["extra"]).await.unwrap();

        // Verify remaining data is intact
        let batches = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let batch = &batches[0];
        assert_eq!(batch.num_columns(), 2);
        assert_eq!(batch.num_rows(), 3);

        let ids: Vec<i32> = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .iter()
            .map(|v| v.unwrap())
            .collect();
        assert_eq!(ids, vec![1, 2, 3]);

        let names: Vec<&str> = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .map(|v| v.unwrap())
            .collect();
        assert_eq!(names, vec!["a", "b", "c"]);
    }

    // Error Case Tests

    #[tokio::test]
    async fn test_drop_nonexistent_column_fails() {
        let conn = connect("memory://").execute().await.unwrap();

        let batch = record_batch!(("existing", Int32, [1, 2, 3])).unwrap();

        let table = conn
            .create_table("test_drop_nonexistent", batch)
            .execute()
            .await
            .unwrap();

        // Try to drop a column that doesn't exist
        let result = table.drop_columns(&["nonexistent"]).await;
        let err = result.unwrap_err();
        assert!(
            err.to_string().contains("nonexistent"),
            "Expected error message to contain column name 'nonexistent', got: {}",
            err
        );
    }

    #[tokio::test]
    async fn test_alter_nonexistent_column_fails() {
        let conn = connect("memory://").execute().await.unwrap();

        let batch = record_batch!(("existing", Int32, [1, 2, 3])).unwrap();

        let table = conn
            .create_table("test_alter_nonexistent", batch)
            .execute()
            .await
            .unwrap();

        // Try to alter a column that doesn't exist
        let result = table
            .alter_columns(&[ColumnAlteration::new("nonexistent".into()).rename("new".into())])
            .await;
        let err = result.unwrap_err();
        assert!(
            err.to_string().contains("nonexistent"),
            "Expected error message to contain column name 'nonexistent', got: {}",
            err
        );
    }

    // Version Tracking Tests

    #[tokio::test]
    async fn test_schema_operations_increment_version() {
        let conn = connect("memory://").execute().await.unwrap();

        let batch = record_batch!(("a", Int32, [1, 2, 3]), ("b", Int32, [4, 5, 6])).unwrap();
        let table = conn
            .create_table("test_version_increment", batch)
            .execute()
            .await
            .unwrap();

        let v1 = table.version().await.unwrap();

        // Add column increments version
        let add_result = table
            .add_columns()
            .transform(NewColumnTransform::SqlExpressions(vec![(
                "c".into(),
                "a + b".into(),
            )]))
            .execute()
            .await
            .unwrap();
        assert!(add_result.version > v1);
        let v2 = table.version().await.unwrap();
        assert_eq!(add_result.version, v2);

        // Alter column increments version
        let alter_result = table
            .alter_columns(&[ColumnAlteration::new("c".into()).rename("sum".into())])
            .await
            .unwrap();
        assert!(alter_result.version > v2);
        let v3 = table.version().await.unwrap();
        assert_eq!(alter_result.version, v3);

        // Drop column increments version
        let drop_result = table.drop_columns(&["b"]).await.unwrap();
        assert!(drop_result.version > v3);
        let v4 = table.version().await.unwrap();
        assert_eq!(drop_result.version, v4);
    }

    // Retiring a Function binding by dropping its outputs (ENT-2669).

    /// The whole output set goes, and the binding with it: no envelope, no
    /// declaration markers, and the inputs it held are ordinary again.
    #[tokio::test]
    async fn dropping_every_output_retires_the_binding() {
        let table = bound_table().await;
        table
            .drop_columns(&["search_text", "search_token_count"])
            .await
            .unwrap();

        let schema = table.schema().await.unwrap();
        assert!(schema.field_with_name("search_text").is_err());
        assert!(schema.field_with_name("search_token_count").is_err());
        assert!(!schema.metadata().contains_key(FUNCTION_BINDINGS_META_KEY));
        assert!(bindings_of(&table).await.is_empty());

        // What the binding used to protect is now ordinary schema.
        table.drop_columns(&["title"]).await.unwrap();
        table
            .update_field_metadata(&[metadata_update("body")])
            .await
            .unwrap();
        ensure_supported_function_metadata(&table.schema().await.unwrap()).unwrap();
    }

    /// One output of a multi-output binding cannot go alone: its siblings are
    /// written by the same refresh in the same commit.
    #[tokio::test]
    async fn dropping_part_of_an_output_group_names_the_missing_siblings() {
        let table = bound_table().await;
        let version = table.version().await.unwrap();
        for (named, missing) in [
            ("search_text", "search_token_count"),
            ("search_token_count", "search_text"),
        ] {
            let err = table.drop_columns(&[named]).await.unwrap_err();
            let Error::InvalidInput { message } = &err else {
                panic!("{err:?}");
            };
            assert!(
                message.contains("must drop every output of its binding")
                    && message.contains(missing),
                "{message}"
            );
        }
        assert_eq!(table.version().await.unwrap(), version);
        assert_eq!(bindings_of(&table).await.len(), 1);
    }

    /// An input is protected by the binding, not by its own name, so it drops
    /// in the request that retires the binding reading it.
    #[tokio::test]
    async fn an_input_drops_with_the_binding_that_reads_it() {
        let table = bound_table().await;
        bound(table.drop_columns(&["title"]).await.unwrap_err());

        table
            .drop_columns(&["title", "body", "search_text", "search_token_count"])
            .await
            .unwrap();
        let schema = table.schema().await.unwrap();
        assert_eq!(schema.fields().len(), 1);
        assert!(schema.field_with_name("spare").is_ok());
        assert!(bindings_of(&table).await.is_empty());
    }

    /// Lance resolves a quoted spelling to the same field, so it retires the
    /// same binding rather than slipping past the group rule.
    #[tokio::test]
    async fn a_quoted_output_spelling_retires_the_same_binding() {
        let table = bound_table().await;
        incomplete_group(table.drop_columns(&["`search_text`"]).await.unwrap_err());
        table
            .drop_columns(&["`search_text`", "`search_token_count`"])
            .await
            .unwrap();
        assert!(bindings_of(&table).await.is_empty());
    }

    /// The unbind lands before the drop, and on its own: at that version the
    /// outputs are still there as plain columns, with no binding and no
    /// declaration metadata left pointing at one. A crash in between leaves
    /// that state, which every later write must accept.
    #[tokio::test]
    async fn the_unbind_commit_leaves_a_valid_table_before_the_drop() {
        let table = bound_table().await;
        let before = table.version().await.unwrap();
        table
            .drop_columns(&["search_text", "search_token_count"])
            .await
            .unwrap();
        assert_eq!(table.version().await.unwrap(), before + 2);

        table.checkout(before + 1).await.unwrap();
        let schema = table.schema().await.unwrap();
        assert!(!schema.metadata().contains_key(FUNCTION_BINDINGS_META_KEY));
        for column in ["search_text", "search_token_count"] {
            let field = schema.field_with_name(column).unwrap();
            assert!(
                !field.metadata().keys().any(|key| is_declaration_key(key)),
                "{column}: {:?}",
                field.metadata()
            );
        }
        ensure_supported_function_metadata(&schema).unwrap();
        assert!(function_bindings(&schema).unwrap().is_empty());
    }

    /// A table carrying two bindings retires only the one whose outputs the
    /// drop names; the other keeps its envelope entry and its protection.
    #[tokio::test]
    async fn retiring_one_binding_leaves_the_others_standing() {
        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(
            ("title", Utf8, ["a"]),
            ("body", Utf8, ["b"]),
            ("search_text", Utf8, ["a b"]),
            ("search_token_count", Int64, [2]),
            ("search_text_2", Utf8, ["a b"]),
            ("search_token_count_2", Int64, [2])
        )
        .unwrap();
        let table = conn.create_table("two", batch).execute().await.unwrap();
        stamp_bindings(
            &table,
            &[text_features_binding(""), text_features_binding("_2")],
        )
        .await;

        table
            .drop_columns(&["search_text", "search_token_count"])
            .await
            .unwrap();
        let remaining = bindings_of(&table).await;
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].binding_id(), "fb_01K3TEXT_2");
        // The survivor still protects the inputs it shared with the retired one.
        bound(table.drop_columns(&["title"]).await.unwrap_err());
        // And its own outputs are still a group.
        incomplete_group(table.drop_columns(&["search_text_2"]).await.unwrap_err());
    }

    /// A multi-output binding also owns a hidden `__function_assignment_*`
    /// column, which the caller never names. Retiring the binding has to take
    /// it: leaving it behind orphans a column nothing can fill or explain.
    #[tokio::test]
    async fn retiring_a_binding_drops_its_assignment_column() {
        const ASSIGNMENT: &str = "__function_assignment_fb_01K3TEXT";

        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(
            ("title", Utf8, ["a"]),
            ("body", Utf8, ["b"]),
            ("search_text", Utf8, ["a b"]),
            ("search_token_count", Int64, [2]),
            (ASSIGNMENT, Boolean, [Some(true)]),
            ("spare", Int32, [1])
        )
        .unwrap();
        let table = conn
            .create_table("assigned", batch)
            .execute()
            .await
            .unwrap();

        let raw = include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
        )
        .replace(
            r#""future_binding""#,
            &format!(
                r#""assignment": {{"output_name": "{ASSIGNMENT}", "output_field_id": -1}}, "future_binding""#
            ),
        )
        // The assignment column is a physical sibling, so it belongs to the
        // binding's output schema too -- the server writes it that way.
        .replace(
            r#"{"name": "search_token_count", "nullable": true, "type": {"type": "int64"}}"#,
            &format!(
                r#"{{"name": "search_token_count", "nullable": true, "type": {{"type": "int64"}}}}, {{"name": "{ASSIGNMENT}", "nullable": true, "type": {{"type": "bool"}}}}"#
            ),
        );
        let binding = FunctionBinding::from_json(&raw).unwrap();
        assert!(binding.assignment().is_some(), "fixture must carry one");
        stamp_bindings(&table, std::slice::from_ref(&binding)).await;

        // The assignment column is the binding's, so it is protected too...
        bound(table.drop_columns(&[ASSIGNMENT]).await.unwrap_err());

        // ...and goes with the outputs without the caller naming it.
        table
            .drop_columns(&["search_text", "search_token_count"])
            .await
            .unwrap();
        let schema = table.schema().await.unwrap();
        assert!(
            schema.field_with_name(ASSIGNMENT).is_err(),
            "the assignment column outlived its binding: {:?}",
            schema.fields().iter().map(|f| f.name()).collect::<Vec<_>>()
        );
        assert!(bindings_of(&table).await.is_empty());
        ensure_supported_function_metadata(&schema).unwrap();
    }

    /// An input error must not cost the binding. The retirement commits
    /// first, so a projection that could never succeed is refused before it,
    /// leaving the table exactly as it was.
    #[rstest::rstest]
    #[case::unknown_column(
        &["search_text", "search_token_count", "nope"],
        "does not exist"
    )]
    #[case::every_column(
        &["title", "body", "search_text", "search_token_count", "spare"],
        "Cannot drop all columns"
    )]
    #[case::every_column_quoted(
        &["`title`", "`body`", "`search_text`", "`search_token_count`", "`spare`"],
        "Cannot drop all columns"
    )]
    #[tokio::test]
    async fn an_invalid_drop_leaves_the_binding_in_place(
        #[case] columns: &[&str],
        #[case] expected: &str,
    ) {
        let table = bound_table().await;
        let version = table.version().await.unwrap();

        let err = table.drop_columns(columns).await.unwrap_err();
        let Error::InvalidInput { message } = &err else {
            panic!("{err:?}");
        };
        assert!(message.contains(expected), "{message}");

        // Read durable state, not this handle: the error path never calls
        // `dataset.update`, so the cached handle would report the old version
        // even if the unbind had committed.
        table.checkout_latest().await.unwrap();
        assert_eq!(table.version().await.unwrap(), version);
        let schema = table.schema().await.unwrap();
        assert!(schema.metadata().contains_key(FUNCTION_BINDINGS_META_KEY));
        assert_eq!(bindings_of(&table).await.len(), 1);
        for column in ["search_text", "search_token_count"] {
            assert!(
                schema
                    .field_with_name(column)
                    .unwrap()
                    .metadata()
                    .keys()
                    .any(|key| is_declaration_key(key)),
                "{column} lost its declaration metadata"
            );
        }
        ensure_supported_function_metadata(&schema).unwrap();
    }

    #[tokio::test]
    async fn test_update_field_metadata() {
        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(
            ("id", Int32, [1, 2, 3]),
            ("category", Utf8, ["A", "B", "C"])
        )
        .unwrap();
        let table = conn
            .create_table("test_update_field_metadata", batch)
            .execute()
            .await
            .unwrap();

        // Set metadata on a field.
        table
            .update_field_metadata(&[FieldMetadataUpdate::new("category")
                .set("unit", "label")
                .set("pii", "false")])
            .await
            .unwrap();
        let schema = table.schema().await.unwrap();
        let field = schema.field_with_name("category").unwrap();
        assert_eq!(
            field.metadata().get("unit").map(String::as_str),
            Some("label")
        );

        // Merge: add a key, delete one, keep the rest.
        table
            .update_field_metadata(&[FieldMetadataUpdate::new("category")
                .set("source", "import")
                .remove("pii")])
            .await
            .unwrap();
        let schema = table.schema().await.unwrap();
        let md = schema.field_with_name("category").unwrap().metadata();
        assert_eq!(md.get("unit").map(String::as_str), Some("label")); // preserved
        assert_eq!(md.get("source").map(String::as_str), Some("import")); // added
        assert!(!md.contains_key("pii")); // deleted
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn quoted_path_renames_computed_column() {
        let conn = connect("memory://").execute().await.unwrap();
        let table = conn
            .create_table(
                "quoted_computed_rename",
                record_batch!(("x", Int32, [1, 2])).unwrap(),
            )
            .execute()
            .await
            .unwrap();
        table
            .add_columns()
            .computed("doubled", "x * 2")
            .computed("my col", "x + 1")
            .execute()
            .await
            .unwrap();

        table
            .alter_columns(&[
                ColumnAlteration::new("`doubled`".into()).rename("twice".into()),
                ColumnAlteration::new("`my col`".into()).rename("my_col".into()),
            ])
            .await
            .unwrap();

        let schema = table.schema().await.unwrap();
        assert!(schema.field_with_name("twice").is_ok());
        assert!(schema.field_with_name("my_col").is_ok());
        assert!(schema.field_with_name("doubled").is_err());
        assert!(schema.field_with_name("my col").is_err());

        // Refreshing the renamed columns still works.
        assert_eq!(table.refresh_column("twice").await.unwrap().rows_filled, 2);
        assert_eq!(table.refresh_column("my_col").await.unwrap().rows_filled, 2);

        // A quoted path into a nested child of a struct computed column is
        // still refused, and renaming a column read by a downstream computed
        // column via a quoted path is still refused.
        table
            .add_columns()
            .computed("wrapped", "named_struct('v', x)")
            .computed("downstream", "twice + 1")
            .execute()
            .await
            .unwrap();
        let nested_err = table
            .alter_columns(&[ColumnAlteration::new("`wrapped`.v".into()).rename("w".into())])
            .await
            .unwrap_err();
        assert!(
            matches!(&nested_err, Error::InvalidInput { message }
                if message.contains("is part of computed column 'wrapped'")),
            "{nested_err:?}"
        );
        let input_err = table
            .alter_columns(&[ColumnAlteration::new("`twice`".into()).rename("thrice".into())])
            .await
            .unwrap_err();
        assert!(
            matches!(&input_err, Error::InvalidInput { message }
                if message.contains("is read by computed column 'downstream'")),
            "{input_err:?}"
        );
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn quoted_path_alters_and_drops_computed_column_of_a_view() {
        let conn = connect("memory://").execute().await.unwrap();
        conn.create_table("src", record_batch!(("x", Int32, [1, 2])).unwrap())
            .execute()
            .await
            .unwrap();
        let view = conn
            .create_materialized_view("v", "src")
            .execute()
            .await
            .unwrap();
        view.table()
            .add_columns()
            .computed("my col", "x * 2")
            .computed("wrapped", "named_struct('v', x)")
            .execute()
            .await
            .unwrap();

        view.table()
            .alter_columns(&[ColumnAlteration::new("`my col`".into()).rename("my_col".into())])
            .await
            .unwrap();
        view.table().drop_columns(&["`my_col`"]).await.unwrap();

        // A quoted stored view column and a quoted nested child of a computed
        // column remain refused.
        assert!(matches!(
            view.table().drop_columns(&["`x`"]).await,
            Err(Error::NotSupported { .. })
        ));
        assert!(matches!(
            view.table()
                .alter_columns(&[ColumnAlteration::new("`wrapped`.v".into()).rename("w".into())])
                .await,
            Err(Error::NotSupported { .. })
        ));

        let schema = view.table().schema().await.unwrap();
        assert!(schema.field_with_name("my col").is_err());
        assert!(schema.field_with_name("my_col").is_err());
        assert!(schema.field_with_name("x").is_ok());
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn declare_computed_columns_rejects_checked_out_table_without_unpinning() {
        let conn = connect("memory://").execute().await.unwrap();
        let table = conn
            .create_table("t", record_batch!(("x", Int32, [1, 2])).unwrap())
            .execute()
            .await
            .unwrap();
        let v1 = table.version().await.unwrap();
        table
            .add(record_batch!(("x", Int32, [3, 4])).unwrap())
            .execute()
            .await
            .unwrap();
        let v2 = table.version().await.unwrap();
        assert!(v2 > v1);

        table.checkout(v1).await.unwrap();
        assert_eq!(table.version().await.unwrap(), v1);

        let err = table
            .add_columns()
            .computed("doubled", "x * 2")
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("specific version is checked out")),
            "expected time-travel mutability error, got {err:?}"
        );
        // Handle must remain pinned at v1 and must not have committed a new version.
        assert_eq!(table.version().await.unwrap(), v1);
        assert!(
            table
                .schema()
                .await
                .unwrap()
                .field_with_name("doubled")
                .is_err()
        );

        table.checkout_latest().await.unwrap();
        assert_eq!(table.version().await.unwrap(), v2);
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
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn concurrent_checkout_before_declare_reload_is_preserved_and_blocks_declare() {
        use super::BEFORE_DECLARE_RELOAD_HOOK;
        use arrow_array::{Int32Array, Int64Array, RecordBatch};
        use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
        use std::sync::Arc;
        use tokio::sync::Barrier;

        let dir = tempfile::tempdir().unwrap();
        let db = crate::connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("x", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int64Array::from(vec![10, 20])),
            ],
        )
        .unwrap();
        let table = db
            .create_table("declare_reload_race", batch)
            .execute()
            .await
            .unwrap();
        let v1 = table.version().await.unwrap();
        let feature = table.create_branch("feature", v1).await.unwrap();
        let feature_v = feature.version().await.unwrap();
        feature
            .tags()
            .await
            .unwrap()
            .create("feature-tag", feature_v)
            .await
            .unwrap();

        let entered = Arc::new(Barrier::new(2));
        let proceed = Arc::new(Barrier::new(2));
        let declare_table = table.clone();
        let declare_task = tokio::spawn({
            let entered = Arc::clone(&entered);
            let proceed = Arc::clone(&proceed);
            async move {
                BEFORE_DECLARE_RELOAD_HOOK
                    .scope((entered, proceed), async move {
                        declare_table
                            .add_columns()
                            .computed("doubled", "x * 2")
                            .execute()
                            .await
                    })
                    .await
            }
        });

        // Pin the shared handle to `feature-tag` between `ensure_mutable_on_branch`
        // and `reload()`.
        entered.wait().await;
        table.checkout_tag("feature-tag").await.unwrap();
        proceed.wait().await;

        let err = declare_task.await.unwrap().unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("specific version is checked out") || message.contains("switched from branch")),
            "concurrent checkout_tag must block declare instead of being unpinned, got {err:?}"
        );

        // Shared handle must remain pinned to `feature-tag` (read-only).
        let still_pinned = table
            .add_columns()
            .computed("doubled", "x * 2")
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(&still_pinned, Error::InvalidInput { message } if message.contains("specific version is checked out")),
            "plan_declare must not unpin checkout_tag, got {still_pinned:?}"
        );

        // Neither main nor feature should have received the declared column.
        let main_reopened = db
            .open_table("declare_reload_race")
            .execute()
            .await
            .unwrap();
        assert!(
            main_reopened
                .schema()
                .await
                .unwrap()
                .field_with_name("doubled")
                .is_err()
        );
        let feature_reopened = main_reopened
            .checkout_branch("feature", None)
            .await
            .unwrap();
        assert!(
            feature_reopened
                .schema()
                .await
                .unwrap()
                .field_with_name("doubled")
                .is_err()
        );
    }
}
