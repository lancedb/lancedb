// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Materialized views.
//!
//! A materialized view is a table whose contents are defined by a query over
//! one source table and maintained by refresh rather than by writes. Creation
//! commits an empty table carrying the defining query in schema metadata; a
//! query this version cannot maintain reads back as unrefreshable, not as a
//! plain table. Queries, indexes and search work on the view unchanged;
//! writes to its rows or stored columns are refused.
//!
//! Local creation and refresh require the `experimental-functions` Cargo
//! feature. Opening, reading, listing and dropping existing views, remote
//! client operations, and shared server commit primitives remain available
//! without it.

mod grouped;
pub use grouped::IVF_PARTITION;
mod query;
pub mod refresh;

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field as ArrowField, FieldRef, Schema as ArrowSchema, SchemaRef};
use datafusion_common::ScalarValue;
use lance_datafusion::planner::Planner;
use serde::{Deserialize, Serialize};

use crate::connection::Connection;
use crate::database::{CreateTableRequest, Database, OpenTableRequest};
use crate::embeddings::EmbeddingDefinition;
use crate::function::FunctionBinding;
use crate::job::Job;
use crate::listing::{Listing, ListingOptions};
use crate::table::Table;
use crate::table::computed_columns::{
    FUNCTION_BINDINGS_META_KEY, computed_column_from_field, computed_columns,
    ensure_declarations_are_planned, function_bindings_metadata,
};
use crate::table::{ColumnDefinition, ColumnKind};
use crate::{Error, Result};

pub use refresh::{RefreshMaterializedViewResult, RefreshMode};

/// Schema metadata key holding the view definition; see [`DEFINITION_FORMAT`].
pub const DEFINITION_META_KEY: &str = "mv.definition";

/// How many views may stand between a view and a plain table.
const MAX_SOURCE_DEPTH: usize = 32;

/// Field metadata namespace for declarations about schema structure, such as
/// an unenforced primary key.
const SCHEMA_DECLARATION_META_PREFIX: &str = "lance-schema:";

/// A field's identity in its own schema, which is not the view's.
const LANCE_FIELD_ID_KEY: &str = "lance:field_id";

/// Schema metadata key holding embedding-function configuration. It describes
/// columns rather than storage, so a view carries it through.
const EMBEDDING_FUNCTIONS_META_KEY: &str = "embedding_functions";

/// Schema metadata key holding lancedb's own column definitions, one per
/// field in schema order. It marks which columns an embedding function
/// produces, which is what lets a query embed its own text.
const COLUMN_DEFINITIONS_META_KEY: &str = "lancedb::column_definitions";

/// The newest layout this version reads under [`DEFINITION_META_KEY`]:
/// `{"format": N, "query": "<SQL>"}`, the query as
/// [`MaterializedViewDefinition::to_sql`] renders it. Format 2 identifies a
/// query with `GROUP BY`, and format 1 an ordinary query. A reader refuses a newer format rather than
/// guess at it. The layout also carries `"kind": "query"`, which readers
/// older than the format number report as an unrefreshable view instead of
/// failing to read the metadata.
pub const DEFINITION_FORMAT: u64 = 2;

/// The format `definition` is written in; see [`DEFINITION_FORMAT`].
fn format_of(definition: &MaterializedViewDefinition) -> u64 {
    if definition.is_grouped() { 2 } else { 1 }
}

/// Legacy `kind` tag of the structured layout written before
/// [`DEFINITION_FORMAT`] existed; still read, never written.
pub const SELECT_KIND: &str = "select";

/// Legacy `kind` tag of the structured layout over a namespaced source;
/// still read, never written.
pub const NAMESPACED_SELECT_KIND: &str = "namespaced_select";

/// Which view outputs each source column is projected to directly. A column
/// may be projected more than once, so each carries every name the view gives
/// it, in projection order.
type Lineage = HashMap<String, Vec<String>>;

/// One projected output column of a view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewProjection {
    /// Name of the column in the view.
    pub output: String,
    /// SQL expression over the source table that computes it.
    pub expression: String,
}

impl ViewProjection {
    /// `SELECT *`: every source column, expanded when the view is planned.
    /// A definition selecting it holds this projection alone.
    ///
    /// ```
    /// use lancedb::materialized_view::{MaterializedViewDefinition, ViewProjection};
    ///
    /// let definition = MaterializedViewDefinition::from_sql("SELECT * FROM docs")?;
    /// assert_eq!(definition.projections, [ViewProjection::star()]);
    /// assert!(definition.selects_star());
    /// # Ok::<(), lancedb::Error>(())
    /// ```
    pub fn star() -> Self {
        Self {
            output: "*".to_string(),
            expression: "*".to_string(),
        }
    }
}

/// A `FROM` item computed per source row: each source row yields one view
/// row per element, and projections read the element as `alias`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewLateral {
    /// Where the elements come from.
    pub source: LateralSource,
    /// The name the element is read through.
    pub alias: String,
}

/// What a [`ViewLateral`] expands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LateralSource {
    /// `UNNEST(column)`: a list column of the source table.
    Unnest {
        /// The list column.
        column: String,
    },
    /// `name(args)`: a Function in `FROM` position, returning rows. Local
    /// databases do not execute table functions during refresh.
    Function {
        /// The Function's name.
        name: String,
        /// Its arguments, as SQL expressions over the source table.
        args: Vec<String>,
    },
}

/// The engine's form of a [`ViewLateral`]: the list column it unnests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ViewUnnest {
    pub column: String,
    pub alias: String,
}

/// The list column refresh unnests for `definition`. `None` when the query
/// has no lateral item.
pub(crate) fn physical_unnest(
    definition: &MaterializedViewDefinition,
) -> Result<Option<ViewUnnest>> {
    let Some(lateral) = &definition.lateral else {
        return Ok(None);
    };
    let column = match &lateral.source {
        LateralSource::Unnest { column } => column.clone(),
        LateralSource::Function { name, .. } => {
            return Err(Error::NotSupported {
                message: format!(
                    "'{name}' in FROM position is a Function; views over Function rows are \
                     supported only in LanceDB Enterprise"
                ),
            });
        }
    };
    Ok(Some(ViewUnnest {
        column,
        alias: lateral.alias.clone(),
    }))
}

/// The query that defines a materialized view, in the relational shape
/// refresh maintains. Stored as SQL; see [`MaterializedViewDefinition::from_sql`]
/// for the shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaterializedViewDefinition {
    /// Name of the source table, in the same database as the view.
    pub source_table: String,
    /// Namespace path holding the source table; empty is the root namespace.
    pub source_namespace: Vec<String>,
    /// The `FROM` item computed per source row, if any.
    pub lateral: Option<ViewLateral>,
    /// The projected output columns, in view schema order;
    /// [`ViewProjection::star`] alone selects every source column. Empty is
    /// a declaration that projects nothing yet, which
    /// [`PreparedDeclaration::input_column`] can still add to.
    pub projections: Vec<ViewProjection>,
    /// SQL predicate selecting the rows the view holds.
    pub filter: Option<String>,
    /// `GROUP BY` expressions. A grouped view holds one row per group and is
    /// recomputed in full whenever its source changes.
    pub group_by: Vec<String>,
    /// Cap on the number of rows the view holds, in materialization order.
    pub limit: Option<u64>,
}

impl MaterializedViewDefinition {
    /// Parse the defining query:
    ///
    /// ```sql
    /// SELECT <column | expr AS name | *>, ...
    /// FROM [ns.]table [, function(args) AS alias | , UNNEST(column) AS alias]
    /// [WHERE predicate] [GROUP BY expr, ...] [LIMIT n]
    /// ```
    ///
    /// A Function in `FROM` position yields one row per element it returns;
    /// `CROSS JOIN [LATERAL]` spells the same relation. Any other clause is
    /// refused: this engine cannot maintain it, and a definition it does not
    /// fully understand must not be materialized.
    ///
    /// ```
    /// use lancedb::materialized_view::MaterializedViewDefinition;
    ///
    /// let definition = MaterializedViewDefinition::from_sql(
    ///     "select id, c.text from docs cross join lateral chunk(body) as c",
    /// )?;
    /// assert_eq!(definition.to_sql(), "SELECT id, c.text FROM docs, chunk(body) AS c");
    /// # Ok::<(), lancedb::Error>(())
    /// ```
    pub fn from_sql(sql: &str) -> Result<Self> {
        query::parse(sql)
    }

    /// The defining query in its canonical spelling, which is what is
    /// stored and what [`Self::from_sql`] reads back equal.
    pub fn to_sql(&self) -> String {
        query::render(self)
    }

    /// The definition in its stored layout (see [`DEFINITION_FORMAT`]), as
    /// the language bindings hand it across.
    pub fn to_json(&self) -> Result<String> {
        definition_to_metadata(self)
    }

    /// Whether the query has a `GROUP BY`.
    pub fn is_grouped(&self) -> bool {
        !self.group_by.is_empty()
    }

    /// Whether the query is `SELECT *`.
    pub fn selects_star(&self) -> bool {
        matches!(self.projections.as_slice(), [p] if *p == ViewProjection::star())
    }
}

/// A view definition as read back from schema metadata. Non-exhaustive so
/// a later outcome is additive.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum StoredDefinition {
    /// A query this version can maintain.
    Query(MaterializedViewDefinition),
    /// Written by a newer version, reported so a caller can tell an
    /// unrefreshable view apart from a plain table. `format` is the tag as
    /// found: a format number, or a legacy `kind`.
    Newer {
        /// The format tag as stored.
        format: String,
    },
}

/// The backend-independent metadata needed to open a materialized view.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaterializedViewInfo {
    /// The defining SQL as stored.
    pub definition_sql: String,
    /// The definition parsed into the local refresh grammar, when supported.
    pub parsed_definition: Option<MaterializedViewDefinition>,
}

/// The backend-independent request used to create a remote materialized view.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq)]
pub struct CreateMaterializedViewRequest {
    /// Preserve an existing materialized view without refreshing it.
    pub exist_ok: bool,
    /// Name of the new view.
    pub name: String,
    /// Namespace in which to create the view.
    pub namespace_path: Vec<String>,
    /// Defining SELECT query.
    pub query: String,
    /// Whether to skip the initial population job.
    pub with_no_data: bool,
    /// Whether the server should refresh the view automatically.
    pub auto_refresh_enabled: Option<bool>,
    /// Refresh interval in seconds. When absent, the server determines when to refresh.
    pub auto_refresh_interval_seconds: Option<f64>,
    pub total_cpu_millis: Option<u64>,
    pub total_memory_bytes: Option<u64>,
    pub total_gpu_count: Option<u32>,
    pub gpu_class: Option<String>,
    pub gpu_count: Option<u32>,
}

/// Prefix of the internal columns holding source columns a computed column
/// reads without the view projecting them; see
/// [`PreparedDeclaration::input_column`].
pub const INPUT_COLUMN_PREFIX: &str = "__input_";

/// The internal view column holding a copy of `source_column`; a nested
/// path's separators become `__`, since a top-level name cannot hold `.`.
pub fn input_column_name(source_column: &str) -> String {
    format!("{INPUT_COLUMN_PREFIX}{}", source_column.replace('.', "__"))
}

/// The structured layout written before [`DEFINITION_FORMAT`]. Read only;
/// refresh rewrites such a view in the current layout.
#[derive(Deserialize)]
struct LegacyDefinition {
    source_table: String,
    #[serde(default)]
    source_namespace: Vec<String>,
    projections: Vec<ViewProjection>,
    #[serde(default)]
    filter: Option<String>,
    #[serde(default)]
    limit: Option<u64>,
}

/// Serialize `definition` into the layout stored under
/// [`DEFINITION_META_KEY`].
pub(crate) fn definition_to_metadata(definition: &MaterializedViewDefinition) -> Result<String> {
    Ok(definition_metadata_from_sql_with_format(
        &definition.to_sql(),
        format_of(definition),
    ))
}

/// The format a raw SQL definition needs when serialized: if it parses as a
/// [`MaterializedViewDefinition`], use [`format_of`]; broader queries outside
/// the local grammar stay at format 1.
fn format_of_sql(sql: &str) -> u64 {
    MaterializedViewDefinition::from_sql(sql)
        .map(|definition| format_of(&definition))
        .unwrap_or(1)
}

/// Serialize an arbitrary SQL definition into the materialized-view metadata
/// envelope. Sophon uses this for SQL queries that are broader than the local
/// refresh engine's supported shape.
pub fn definition_metadata_from_sql(sql: &str) -> String {
    definition_metadata_from_sql_with_format(sql, format_of_sql(sql))
}

/// Serialize an arbitrary SQL definition together with the resolution
/// defaults needed to plan unqualified identifiers on a later refresh.
pub fn definition_metadata_from_sql_with_defaults(
    sql: &str,
    default_database: &str,
    default_namespace_path: &[String],
) -> String {
    serde_json::json!({
        "kind": "query",
        "format": format_of_sql(sql),
        "query": sql,
        "default_database": default_database,
        "default_namespace_path": default_namespace_path,
    })
    .to_string()
}

fn definition_metadata_from_sql_with_format(sql: &str, format: u64) -> String {
    serde_json::json!({
        "kind": "query",
        "format": format,
        "query": sql,
    })
    .to_string()
}

/// Return the defining SQL stored in [`DEFINITION_META_KEY`], without
/// requiring the local refresh parser to understand it.
pub fn read_definition_sql(metadata: &HashMap<String, String>) -> Result<Option<String>> {
    Ok(read_definition_sql_with_defaults(metadata)?.map(|definition| definition.query))
}

/// A stored SQL definition and the optional name-resolution defaults recorded
/// by a remote SQL engine.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct MaterializedViewSqlDefinition {
    /// The SQL query that defines the materialized view.
    pub query: String,
    /// The database used to resolve unqualified references when the view was created.
    #[serde(default)]
    pub default_database: Option<String>,
    /// The namespace used to resolve unqualified references when the view was created.
    #[serde(default)]
    pub default_namespace_path: Option<Vec<String>>,
}

/// Read the SQL definition and its optional resolution defaults from
/// [`DEFINITION_META_KEY`].
pub fn read_definition_sql_with_defaults(
    metadata: &HashMap<String, String>,
) -> Result<Option<MaterializedViewSqlDefinition>> {
    let Some(raw) = metadata.get(DEFINITION_META_KEY) else {
        return Ok(None);
    };
    serde_json::from_str(raw)
        .map(Some)
        .map_err(|e| Error::Runtime {
            message: format!("unreadable materialized view definition: {e}"),
        })
}

/// Read a view definition off a schema metadata map, if it carries one.
/// `Ok(None)` for a plain table; a definition that does not parse is an
/// error, because treating a view as plain would let it be rewritten.
pub fn read_definition(metadata: &HashMap<String, String>) -> Result<Option<StoredDefinition>> {
    let Some(raw) = metadata.get(DEFINITION_META_KEY) else {
        return Ok(None);
    };
    let unreadable = |e: &dyn std::fmt::Display| Error::Runtime {
        message: format!("unreadable materialized view definition: {e}"),
    };
    let value: serde_json::Value = serde_json::from_str(raw).map_err(|e| unreadable(&e))?;
    if let Some(format) = value.get("format") {
        let Some(format) = format.as_u64() else {
            return Err(unreadable(&format!("format tag {format} is not a number")));
        };
        if format > DEFINITION_FORMAT {
            return Ok(Some(StoredDefinition::Newer {
                format: format.to_string(),
            }));
        }
        let Some(sql) = value.get("query").and_then(|q| q.as_str()) else {
            return Err(unreadable(&"missing query"));
        };
        let definition = MaterializedViewDefinition::from_sql(sql).map_err(|e| unreadable(&e))?;
        // No correct writer tags a query below the format its shape needs.
        if format < format_of(&definition) {
            return Err(unreadable(&format!(
                "format {format} cannot carry this query; it needs {}",
                format_of(&definition)
            )));
        }
        return Ok(Some(StoredDefinition::Query(definition)));
    }
    let kind = value
        .get("kind")
        .and_then(|k| k.as_str())
        .ok_or_else(|| unreadable(&"missing format tag"))?
        .to_string();
    if kind != SELECT_KIND && kind != NAMESPACED_SELECT_KIND {
        return Ok(Some(StoredDefinition::Newer {
            format: format!("kind '{kind}'"),
        }));
    }
    let legacy: LegacyDefinition = serde_json::from_value(value).map_err(|e| unreadable(&e))?;
    // No correct writer produced a tag that disagrees with the definition.
    if (kind == SELECT_KIND) != legacy.source_namespace.is_empty() {
        return Err(unreadable(&format!(
            "kind '{kind}' does not match its source namespace {:?}",
            legacy.source_namespace
        )));
    }
    Ok(Some(StoredDefinition::Query(MaterializedViewDefinition {
        source_table: legacy.source_table,
        source_namespace: legacy.source_namespace,
        lateral: None,
        projections: legacy.projections,
        filter: legacy.filter,
        group_by: Vec::new(),
        limit: legacy.limit,
    })))
}

/// Refuse a user write to `name` when it is a materialized view, whose rows
/// only refresh writes. Any stored definition counts, even one this version
/// cannot read.
pub(crate) fn ensure_not_a_view(
    name: &str,
    metadata: &HashMap<String, String>,
    operation: &str,
) -> Result<()> {
    if metadata.contains_key(DEFINITION_META_KEY) {
        return Err(Error::NotSupported {
            message: format!(
                "cannot {operation} '{name}': it is a materialized view, which only refresh writes"
            ),
        });
    }
    Ok(())
}

pub(crate) fn materialized_view_info_from_metadata(
    name: &str,
    metadata: &HashMap<String, String>,
) -> Result<MaterializedViewInfo> {
    match read_definition(metadata)? {
        Some(StoredDefinition::Query(definition)) => Ok(MaterializedViewInfo {
            definition_sql: definition.to_sql(),
            parsed_definition: Some(definition),
        }),
        Some(StoredDefinition::Newer { format }) => Err(Error::NotSupported {
            message: format!(
                "materialized view '{name}' is stored in format {format}, which this version \
                 of lancedb cannot refresh"
            ),
        }),
        None => Err(Error::NotAMaterializedView {
            name: name.to_string(),
        }),
    }
}

/// Resolve a definition against the source schema into the view's projected
/// fields, with `inputs` filled in and every expression in its canonical
/// spelling. Everything statically checkable is checked here rather than at
/// refresh time. Empty `projections` selects every column as the schema
/// stands now.
#[derive(Debug)]
pub(crate) struct Planned {
    /// The definition with every expression in its canonical spelling and
    /// `SELECT *` expanded.
    pub definition: MaterializedViewDefinition,
    /// The view's projected fields, in order.
    pub fields: Vec<ArrowField>,
    pub lineage: Lineage,
    /// Source columns the query reads; a read through the unnest alias is
    /// recorded as the list column present in the source schema.
    pub inputs: Vec<String>,
}

pub(crate) fn plan(
    source_schema: SchemaRef,
    definition: &MaterializedViewDefinition,
) -> Result<Planned> {
    let filter = definition
        .filter
        .as_deref()
        .map(query::canonical_expr)
        .transpose()
        .map_err(|err| match err {
            Error::InvalidInput { message } => Error::InvalidInput {
                message: format!("invalid view filter: {message}"),
            },
            err => err,
        })?;
    if definition.is_grouped() {
        return grouped::plan(source_schema, definition, filter);
    }
    // Projections are typed against the source, or for an unnested view
    // against the source with the list column replaced by its element
    // under the alias, where `c.chunk` is an ordinary nested path.
    let unnest = physical_unnest(definition)?;
    let source_schema = match &unnest {
        None => source_schema,
        Some(unnest) => {
            // A scan limit counts source rows, not the elements they expand to.
            if definition.limit.is_some() {
                return Err(Error::InvalidInput {
                    message: "LIMIT is not supported together with UNNEST".to_string(),
                });
            }
            flattened_schema(&source_schema, unnest)?
        }
    };
    let projections: Vec<(String, String)> = if definition.selects_star() {
        source_schema
            .fields()
            .iter()
            .map(|f| (f.name().clone(), query::ident_sql(f.name())))
            .collect()
    } else {
        definition
            .projections
            .iter()
            .map(|p| {
                let expression =
                    query::canonical_expr(&p.expression).map_err(|e| Error::InvalidExpression {
                        column: p.output.clone(),
                        message: e.to_string(),
                    })?;
                Ok((p.output.clone(), expression))
            })
            .collect::<Result<_>>()?
    };
    let limit = definition.limit;

    // A scan takes the cap as i64. Rejecting it here keeps creation and
    // refresh from disagreeing about whether a view is valid.
    if let Some(limit) = limit
        && i64::try_from(limit).is_err()
    {
        return Err(Error::InvalidInput {
            message: format!("view limit {limit} exceeds the maximum of {}", i64::MAX),
        });
    }

    let planner = Planner::new(source_schema.clone());
    let mut fields = Vec::with_capacity(projections.len());
    let mut inputs = Vec::new();
    let mut declared: Vec<&str> = Vec::with_capacity(projections.len());
    let mut lineage: Lineage = HashMap::new();

    for (output, expression) in &projections {
        if declared.contains(&output.as_str()) {
            return Err(Error::ColumnAlreadyExists {
                name: output.clone(),
            });
        }
        let parsed = planner
            .parse_expr(expression)
            .map_err(|e| Error::InvalidExpression {
                column: output.clone(),
                message: e.to_string(),
            })?;
        let expr = planner
            .optimize_expr(parsed)
            .map_err(|e| Error::InvalidExpression {
                column: output.clone(),
                message: e.to_string(),
            })?;
        let expr_inputs =
            resolve_inputs(&source_schema, &expr, |message| Error::InvalidExpression {
                column: output.clone(),
                message,
            })?;

        // Physical expressions address columns by position, so the planner
        // that types the expression is built on the projected schema.
        let read_schema = project_schema(&source_schema, &expr_inputs);
        let physical = Planner::new(read_schema.clone())
            .create_physical_expr(&expr)
            .map_err(|e| Error::InvalidExpression {
                column: output.clone(),
                message: e.to_string(),
            })?;
        let data_type =
            physical
                .data_type(read_schema.as_ref())
                .map_err(|e| Error::InvalidExpression {
                    column: output.clone(),
                    message: e.to_string(),
                })?;

        // A projected column keeps its nullability; a computed value is
        // nullable whatever the evaluator reports for a given batch.
        let nullable = match projected_path(&expr).as_deref() {
            Some([column]) => source_schema
                .field_with_name(column)
                .map(|f| f.is_nullable())
                .unwrap_or(true),
            _ => true,
        };
        let mut field = ArrowField::new(output, data_type, nullable);
        // Identity projections keep descriptive field metadata (blob markers);
        // computed values carry none. Structural declarations never come along.
        if let Some(source_field) = projected_field(&expr, &source_schema) {
            field = field.with_metadata(source_field.metadata().clone());
        }
        if let Some(path) = projected_path(&expr)
            && let [column] = path.as_slice()
        {
            lineage
                .entry(column.clone())
                .or_default()
                .push(output.clone());
        }
        fields.push(without_declarations(&field));
        inputs.extend(expr_inputs);
        declared.push(output);
    }

    if let Some(filter) = filter.as_deref() {
        inputs.extend(plan_filter(&source_schema, filter)?);
    }

    let definition = MaterializedViewDefinition {
        source_table: definition.source_table.clone(),
        source_namespace: definition.source_namespace.clone(),
        lateral: definition.lateral.clone(),
        projections: projections
            .into_iter()
            .map(|(output, expression)| ViewProjection { output, expression })
            .collect(),
        filter,
        group_by: Vec::new(),
        limit,
    };
    let mut inputs: Vec<String> = inputs
        .iter()
        .map(|input| recorded_input(unnest.as_ref(), input))
        .collect();
    inputs.sort();
    inputs.dedup();
    Ok(Planned {
        definition,
        fields,
        lineage,
        inputs,
    })
}

/// Check that `filter` is a boolean predicate over `source_schema`, returning
/// the columns it reads.
pub(crate) fn plan_filter(source_schema: &SchemaRef, filter: &str) -> Result<Vec<String>> {
    let expr = Planner::new(source_schema.clone())
        .parse_filter(filter)
        .map_err(|e| Error::InvalidInput {
            message: format!("invalid view filter: {e}"),
        })?;
    let filter_inputs = resolve_inputs(source_schema, &expr, |message| Error::InvalidInput {
        message: format!("invalid view filter: {message}"),
    })?;
    // A committed filter has to be usable as a predicate.
    let read_schema = project_schema(source_schema, &filter_inputs);
    let data_type = Planner::new(read_schema.clone())
        .create_physical_expr(&expr)
        .map_err(|e| Error::InvalidInput {
            message: format!("invalid view filter: {e}"),
        })?
        .data_type(read_schema.as_ref())
        .map_err(|e| Error::InvalidInput {
            message: format!("invalid view filter: {e}"),
        })?;
    if data_type != DataType::Boolean {
        return Err(Error::InvalidInput {
            message: format!("view filter must be a boolean predicate, not {data_type}"),
        });
    }
    Ok(filter_inputs)
}

/// The schema a projection over an unnested view is planned against: the
/// source's, with the list column replaced by its element type under the
/// alias.
pub(crate) fn flattened_schema(
    source_schema: &ArrowSchema,
    unnest: &ViewUnnest,
) -> Result<SchemaRef> {
    let field = source_schema
        .field_with_name(&unnest.column)
        .map_err(|_| Error::InvalidInput {
            message: format!(
                "UNNEST column '{}' is not a column of the source",
                unnest.column
            ),
        })?;
    let (DataType::List(element) | DataType::LargeList(element)) = field.data_type() else {
        return Err(Error::InvalidInput {
            message: format!(
                "UNNEST column '{}' is {}, not a list",
                unnest.column,
                field.data_type()
            ),
        });
    };
    if source_schema.field_with_name(&unnest.alias).is_ok() {
        return Err(Error::InvalidInput {
            message: format!(
                "UNNEST alias '{}' collides with a source column",
                unnest.alias
            ),
        });
    }
    let fields: Vec<ArrowField> = source_schema
        .fields()
        .iter()
        .map(|f| {
            if f.name() == &unnest.column {
                ArrowField::new(&unnest.alias, element.data_type().clone(), true)
            } else {
                f.as_ref().clone()
            }
        })
        .collect();
    Ok(Arc::new(ArrowSchema::new(fields)))
}

/// The root of a possibly-dotted column path: `metadata.age` -> `metadata`.
fn root(path: &str) -> &str {
    path.split('.').next().unwrap_or(path)
}

/// The field a dotted `path` names, walking struct children.
fn field_at_path(schema: &ArrowSchema, path: &str) -> Option<ArrowField> {
    let mut parts = path.split('.');
    let mut field = schema.field_with_name(parts.next()?).ok()?.clone();
    for part in parts {
        let DataType::Struct(children) = field.data_type() else {
            return None;
        };
        field = children.iter().find(|f| f.name() == part)?.as_ref().clone();
    }
    Some(field)
}

/// The source column recorded as read for `path`: for an unnested view a
/// read through the alias is a read of the list column.
fn recorded_input(unnest: Option<&ViewUnnest>, path: &str) -> String {
    match unnest {
        Some(unnest) if root(path) == unnest.alias => unnest.column.clone(),
        _ => path.to_string(),
    }
}

/// The columns `expr` reads, kept as the planner reports them (a nested
/// reference stays a dotted path) but resolved by root field.
/// Embedding configuration rewritten for the view: entries whose columns the
/// view projects directly are kept under the view's names; the rest describe
/// a table that does not exist and are dropped.
fn embedding_config_for_view(raw: &str, lineage: &Lineage) -> Option<String> {
    // Every representation the writers use: the Python bindings name the
    // destination `vector_column`, the Rust definition `dest_column`, and the
    // Node bindings spell both halves in camelCase.
    const SOURCE_KEYS: [&str; 2] = ["source_column", "sourceColumn"];
    const DEST_KEYS: [&str; 4] = ["vector_column", "dest_column", "vectorColumn", "destColumn"];

    let entries: Vec<serde_json::Value> = serde_json::from_str(raw).ok()?;
    let mut kept = Vec::new();
    for entry in &entries {
        let Some(object) = entry.as_object() else {
            continue;
        };
        let named = |keys: &[&str]| {
            let key = keys.iter().find(|key| object.contains_key(**key))?;
            let outputs = lineage.get(object.get(*key)?.as_str()?)?;
            Some(((*key).to_string(), outputs))
        };
        let (Some((source_key, sources)), Some((dest_key, dests))) =
            (named(&SOURCE_KEYS), named(&DEST_KEYS))
        else {
            continue;
        };
        // A projection may give one source column several names, and every
        // pairing of the two is a real relationship in the view.
        for source in sources {
            for dest in dests {
                let mut object = object.clone();
                object.insert(source_key.clone(), source.clone().into());
                object.insert(dest_key.clone(), dest.clone().into());
                kept.push(serde_json::Value::Object(object));
            }
        }
    }
    (!kept.is_empty()).then(|| serde_json::Value::Array(kept).to_string())
}

/// Lancedb's column definitions rewritten for the view: positional, one per
/// view field. Directly projected embedding columns keep their definition
/// under the view's names; everything else is physical. `None` = no key.
fn column_definitions_for_view(
    raw: &str,
    source_schema: &ArrowSchema,
    view_fields: &[ArrowField],
    lineage: &Lineage,
) -> Option<String> {
    let source_definitions: Vec<ColumnDefinition> = serde_json::from_str(raw).ok()?;
    // The definition sits on the column the function writes, so the source
    // schema's field name at that position is the embedding's destination.
    let embeddings: HashMap<&str, &EmbeddingDefinition> = source_schema
        .fields()
        .iter()
        .zip(&source_definitions)
        .filter_map(|(field, definition)| match &definition.kind {
            ColumnKind::Embedding(embedding) => Some((field.name().as_str(), embedding)),
            ColumnKind::Physical => None,
        })
        .collect();
    let sources: HashMap<&str, &str> = lineage
        .iter()
        .flat_map(|(source, outputs)| outputs.iter().map(move |o| (o.as_str(), source.as_str())))
        .collect();

    let mut kept = false;
    let definitions: Vec<ColumnDefinition> = view_fields
        .iter()
        .map(|field| {
            let kind = embedding_for_output(field.name(), &embeddings, &sources, lineage)
                .map(|embedding| {
                    kept = true;
                    ColumnKind::Embedding(embedding)
                })
                .unwrap_or(ColumnKind::Physical);
            ColumnDefinition { kind }
        })
        .collect();
    kept.then(|| serde_json::to_string(&definitions).ok())?
}

/// The embedding `output` inherits, renamed to the view's columns. `None`
/// unless the view projects both the function's input and its output
/// directly: anything else advertises a column the view cannot recompute.
fn embedding_for_output(
    output: &str,
    embeddings: &HashMap<&str, &EmbeddingDefinition>,
    sources: &HashMap<&str, &str>,
    lineage: &Lineage,
) -> Option<EmbeddingDefinition> {
    let embedding = embeddings.get(sources.get(output)?)?;
    // The input may be projected several times; the first name the view gives
    // it is the one this column is defined against.
    let input = lineage.get(&embedding.source_column)?.first()?;
    Some(EmbeddingDefinition {
        source_column: input.clone(),
        dest_column: Some(output.to_string()),
        embedding_name: embedding.embedding_name.clone(),
    })
}

/// The source field a projection reads directly, if it reads one: a bare
/// column, or a path of struct field accesses over one. Anything computed
/// produces a new value and has no source field.
fn projected_field<'a>(
    expr: &datafusion_expr::Expr,
    schema: &'a ArrowSchema,
) -> Option<&'a ArrowField> {
    let path = projected_path(expr)?;
    let mut segments = path.iter();
    let mut field = schema.field_with_name(segments.next()?).ok()?;
    for segment in segments {
        let DataType::Struct(children) = field.data_type() else {
            return None;
        };
        field = children.iter().find(|c| c.name() == segment)?;
    }
    Some(field)
}

/// The dotted path a projection reads directly, root first.
fn projected_path(expr: &datafusion_expr::Expr) -> Option<Vec<String>> {
    let mut path = Vec::new();
    let mut node = expr;
    loop {
        match node {
            datafusion_expr::Expr::Column(column) => {
                path.push(column.name.clone());
                break;
            }
            // `a.b` parses to get_field(a, "b"), nested for deeper paths.
            datafusion_expr::Expr::ScalarFunction(call) if call.func.name() == "get_field" => {
                let [
                    inner,
                    datafusion_expr::Expr::Literal(ScalarValue::Utf8(Some(name)), _),
                ] = call.args.as_slice()
                else {
                    return None;
                };
                path.push(name.clone());
                node = inner;
            }
            _ => return None,
        }
    }

    path.reverse();
    Some(path)
}

/// `field` without the metadata that declares how a column is written, at
/// every depth; descriptive metadata (blob markers) stays. A view is written
/// by refresh alone, and its always-nullable fields contradict declarations.
fn is_declaration(key: &str) -> bool {
    key.starts_with(SCHEMA_DECLARATION_META_PREFIX)
        || key == LANCE_FIELD_ID_KEY
        || crate::table::computed_columns::is_declaration_key(key)
}

pub(crate) fn without_declarations(field: &ArrowField) -> ArrowField {
    let metadata: HashMap<String, String> = field
        .metadata()
        .iter()
        .filter(|(key, _)| !is_declaration(key))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    let strip = |child: &FieldRef| Arc::new(without_declarations(child));
    // Every Arrow variant that carries a field carries that field's metadata
    // with it, so all of them are descended.
    let data_type = match field.data_type() {
        DataType::Struct(children) => DataType::Struct(children.iter().map(strip).collect()),
        DataType::List(child) => DataType::List(strip(child)),
        DataType::ListView(child) => DataType::ListView(strip(child)),
        DataType::LargeList(child) => DataType::LargeList(strip(child)),
        DataType::LargeListView(child) => DataType::LargeListView(strip(child)),
        DataType::Map(entries, sorted) => DataType::Map(strip(entries), *sorted),
        DataType::FixedSizeList(child, len) => DataType::FixedSizeList(strip(child), *len),
        DataType::Union(variants, mode) => DataType::Union(
            variants
                .iter()
                .map(|(id, child)| (id, strip(child)))
                .collect(),
            *mode,
        ),
        DataType::RunEndEncoded(run_ends, values) => {
            DataType::RunEndEncoded(strip(run_ends), strip(values))
        }
        other => other.clone(),
    };
    ArrowField::new(field.name(), data_type, field.is_nullable()).with_metadata(metadata)
}

fn resolve_inputs(
    schema: &ArrowSchema,
    expr: &datafusion_expr::Expr,
    error: impl Fn(String) -> Error,
) -> Result<Vec<String>> {
    let mut inputs = Planner::column_names_in_expr(expr);
    inputs.sort();
    inputs.dedup();
    for input in &inputs {
        if schema.field_with_name(root(input)).is_err() {
            return Err(error(format!("unknown column '{input}'")));
        }
    }
    Ok(inputs)
}

/// Project the root fields of `columns`, deduplicated, in schema order.
fn project_schema(schema: &ArrowSchema, columns: &[String]) -> SchemaRef {
    let roots: std::collections::HashSet<&str> = columns.iter().map(|c| root(c)).collect();
    let fields: Vec<ArrowField> = schema
        .fields()
        .iter()
        .filter(|f| roots.contains(f.name().as_str()))
        .map(|f| f.as_ref().clone())
        .collect();
    Arc::new(ArrowSchema::new(fields))
}

/// A validated view declaration, ready to become a table: the projected
/// fields with the definition stamped in metadata.
/// Produced only by [`prepare_declaration`].
#[derive(Clone)]
pub struct PreparedDeclaration {
    schema: SchemaRef,
    definition: MaterializedViewDefinition,
    /// The source schema and the projection lineage, for placing a computed
    /// column's inputs; `internal_inputs` counts the projections
    /// [`PreparedDeclaration::input_column`] added after the declared ones.
    source_schema: SchemaRef,
    lineage: Lineage,
    internal_inputs: usize,
    /// The source's own database: the only place
    /// [`PreparedDeclaration::create`] will put the view, because refresh
    /// resolves the recorded source coordinate through the view's database.
    database: Arc<dyn Database>,
}

impl std::fmt::Debug for PreparedDeclaration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedDeclaration")
            .field("definition", &self.definition)
            .finish_non_exhaustive()
    }
}

impl PreparedDeclaration {
    /// The query the declaration records.
    pub fn definition(&self) -> &MaterializedViewDefinition {
        &self.definition
    }

    /// The schema the view will have: the declared columns in order, any
    /// internal projections added by [`PreparedDeclaration::input_column`].
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The view column that holds `source_column` for a computed column to
    /// read: the column the view projects it to, if any, otherwise an
    /// internal projection added here, named by [`input_column_name`].
    /// The name gets a numeric suffix when another source column already produced it.
    pub fn input_column(&mut self, source_column: &str) -> Result<String> {
        // A grouped view's rows are groups; no source row carries a value into one.
        if self.definition.is_grouped() {
            return Err(Error::InvalidInput {
                message: format!(
                    "a computed column on a grouped view cannot read source column \
                     '{source_column}'; declare it on a view over the grouped view"
                ),
            });
        }
        if let Some(output) = self.lineage.get(source_column).and_then(|o| o.first()) {
            return Ok(output.clone());
        }
        let mut name = input_column_name(source_column);
        let field = field_at_path(&self.source_schema, source_column).ok_or_else(|| {
            Error::InvalidInput {
                message: format!("the source has no column '{source_column}' to read"),
            }
        })?;
        if self.schema.field_with_name(&name).is_ok() {
            for n in 2_u64.. {
                let candidate = format!("{name}_{n}");
                if self.schema.field_with_name(&candidate).is_err() {
                    name = candidate;
                    break;
                }
            }
        }
        let mut fields: Vec<ArrowField> = self
            .schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        let mut field = without_declarations(&field.with_name(name.clone()));
        // Match plan(): only top-level column projections preserve source
        // nullability; nested field access is always nullable.
        if source_column.contains('.') {
            field = field.with_nullable(true);
        }
        fields.push(field);
        self.definition.projections.push(ViewProjection {
            output: name.clone(),
            expression: source_column
                .split('.')
                .map(query::ident_sql)
                .collect::<Vec<_>>()
                .join("."),
        });
        self.lineage
            .entry(source_column.to_string())
            .or_default()
            .push(name.clone());
        self.internal_inputs += 1;
        let mut metadata = self.schema.metadata().clone();
        rewrite_column_definitions(&mut metadata, self.schema.as_ref(), &fields)?;
        metadata.insert(
            DEFINITION_META_KEY.to_string(),
            definition_to_metadata(&self.definition)?,
        );
        self.schema = Arc::new(ArrowSchema::new_with_metadata(fields, metadata));
        Ok(name)
    }

    /// Add computed columns, each at its position among the declared
    /// columns, with the bindings any of them name.
    ///
    /// Refresh never computes such a column: every row it writes carries
    /// NULL there, and the declaration's owner fills it, `refresh_column`
    /// for a SQL declaration. A commit that fills only computed columns is
    /// the one commit on a view refresh does not treat as drift. Declarations
    /// are validated over the assembled schema, and read only columns the
    /// view holds (see [`PreparedDeclaration::input_column`]).
    ///
    /// `session` holds the DataFusion functions a declaration may call, as
    /// for [`AddColumnsBuilder::computed`](crate::table::AddColumnsBuilder::computed);
    /// `None` plans against Lance's built-in functions only.
    ///
    /// ```no_run
    /// # #![recursion_limit = "256"]
    /// # use std::collections::HashMap;
    /// # use arrow_schema::{DataType, Field};
    /// # use lancedb::materialized_view::prepare_declaration;
    /// # use lancedb::table::computed_columns::{
    /// #     COMPUTED_COLUMN_META_KEY, EXPRESSION_META_KEY, INPUTS_META_KEY, KIND_META_KEY, SQL_KIND,
    /// # };
    /// # async fn declare(source: &lancedb::Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let mut prepared = prepare_declaration(
    ///     source,
    ///     Some(&[("id".into(), "id".into())]),
    ///     None,
    ///     None,
    /// )
    /// .await?;
    /// // `text` is not projected; the view holds it internally for the column to read.
    /// let text = prepared.input_column("text")?;
    /// let length = Field::new("length", DataType::Int32, true).with_metadata(HashMap::from([
    ///     (COMPUTED_COLUMN_META_KEY.into(), "true".into()),
    ///     (KIND_META_KEY.into(), SQL_KIND.into()),
    ///     (EXPRESSION_META_KEY.into(), format!("length({text})")),
    ///     (INPUTS_META_KEY.into(), format!("[\"{text}\"]")),
    /// ]));
    /// let view = prepared
    ///     .with_computed_columns(vec![(1, length)], &[], None)?
    ///     .create("lengths")
    ///     .await?;
    /// view.refresh().execute().await?; // rows land with `length` NULL
    /// view.table().refresh_column("length").await?; // filled
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_computed_columns(
        mut self,
        columns: Vec<(usize, ArrowField)>,
        bindings: &[FunctionBinding],
        session: Option<&datafusion::execution::context::SessionContext>,
    ) -> Result<Self> {
        let invalid = |message: String| Error::InvalidInput { message };
        if columns.is_empty() {
            return Err(invalid("at least one computed column is needed".into()));
        }
        if !computed_columns(&self.schema).is_empty() {
            return Err(invalid(
                "computed columns were already declared on this view".into(),
            ));
        }
        if self.definition.projections.is_empty() {
            return Err(invalid(
                "a view of computed columns alone must read at least one source column".into(),
            ));
        }
        let visible_count = self.visible_count();
        let mut fields = Vec::with_capacity(self.schema.fields().len() + columns.len());
        fields.extend(self.schema.fields().iter().map(|f| f.as_ref().clone()));
        let mut columns = columns;
        columns.sort_by_key(|(position, _)| *position);
        for (inserted, (position, field)) in columns.into_iter().enumerate() {
            let name = field.name().as_str();
            if name.starts_with(INPUT_COLUMN_PREFIX) {
                return Err(invalid(format!("view column name '{name}' is reserved")));
            }
            if fields.iter().any(|f| f.name() == name) {
                return Err(Error::ColumnAlreadyExists {
                    name: name.to_string(),
                });
            }
            if !field.is_nullable() {
                return Err(invalid(format!(
                    "computed column '{name}' must be nullable until a refresh fills it"
                )));
            }
            if computed_column_from_field(&field).is_none() {
                return Err(invalid(format!(
                    "column '{name}' does not carry a computed-column declaration"
                )));
            }
            let limit = visible_count + inserted;
            if position > limit {
                return Err(invalid(format!(
                    "computed column '{name}' is placed at {position}, past the view's {limit} columns"
                )));
            }
            // Positions index the select list, which counts the computed
            // columns already inserted before this one.
            fields.insert(position, field);
        }
        let mut metadata = self.schema.metadata().clone();
        if !bindings.is_empty() {
            metadata.insert(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                function_bindings_metadata(bindings)?,
            );
        }
        rewrite_column_definitions(&mut metadata, self.schema.as_ref(), &fields)?;
        let schema = ArrowSchema::new_with_metadata(fields, metadata);
        ensure_declarations_are_planned(&schema, session)?;
        self.schema = Arc::new(schema);
        Ok(self)
    }

    /// Columns the declaration lists: everything before the internal
    /// projections.
    fn visible_count(&self) -> usize {
        self.definition.projections.len() - self.internal_inputs
            + computed_columns(&self.schema).len()
    }

    /// Create the view table and verify it, consuming the declaration.
    ///
    /// The view goes at the root of the source's own database, where refresh
    /// resolves the recorded source coordinate.
    pub async fn create(self, name: &str) -> Result<MaterializedView> {
        self.create_in(&[], name).await
    }

    /// Create the view in `namespace_path`, empty for the root namespace.
    /// Otherwise [`PreparedDeclaration::create`].
    pub async fn create_in(
        self,
        namespace_path: &[String],
        name: &str,
    ) -> Result<MaterializedView> {
        crate::require_experimental_functions()?;
        if self.definition.projections.is_empty() {
            return Err(Error::InvalidInput {
                message: "a materialized view must project at least one column".into(),
            });
        }
        ensure_no_source_cycle(&self.database, namespace_path, name, &self.definition).await?;
        let empty: Vec<std::result::Result<arrow_array::RecordBatch, arrow_schema::ArrowError>> =
            vec![];
        let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
            Box::new(arrow_array::RecordBatchIterator::new(empty, self.schema));
        let mut request = CreateTableRequest::new(
            name.to_string(),
            Box::new(crate::data::scannable::RecordBatchReaderScannable::new(
                reader,
            )),
        );
        request.namespace_path = namespace_path.to_vec();
        let table = self.database.clone().create_table(request).await?;
        let table = Table::new(table, self.database);
        Ok(MaterializedView {
            table,
            definition_sql: self.definition.to_sql(),
            parsed_definition: Some(self.definition),
        })
    }
}

/// Refuse to create `name` when following its source through each view's
/// stored definition leads back to `name`: with no plain table beneath it,
/// such a view would only ever refresh from itself. The walk follows the
/// coordinates the views already record, so it opens one table per level.
async fn ensure_no_source_cycle(
    database: &Arc<dyn Database>,
    namespace_path: &[String],
    name: &str,
    definition: &MaterializedViewDefinition,
) -> Result<()> {
    let mut path = vec![name.to_string()];
    let mut next = (
        definition.source_namespace.clone(),
        definition.source_table.clone(),
    );
    for _ in 0..MAX_SOURCE_DEPTH {
        let (namespace, source) = next;
        path.push(source.clone());
        if namespace == namespace_path && source == name {
            return Err(Error::InvalidInput {
                message: format!(
                    "materialized view '{name}' would read itself: {}",
                    path.join(" -> ")
                ),
            });
        }
        let table = match database
            .open_table(OpenTableRequest {
                name: source,
                namespace_path: namespace,
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: None,
                managed_versioning: None,
            })
            .await
        {
            Ok(table) => table,
            // A missing source ends the chain, so it cannot lead back here.
            Err(Error::TableNotFound { .. }) => return Ok(()),
            Err(e) => return Err(e),
        };
        let schema = table.schema().await?;
        // Only a definition this version reads can be followed.
        match read_definition(schema.metadata()) {
            Ok(Some(StoredDefinition::Query(upstream))) => {
                next = (upstream.source_namespace, upstream.source_table);
            }
            _ => return Ok(()),
        }
    }
    Err(Error::InvalidInput {
        message: format!(
            "materialized view '{name}' would nest deeper than {MAX_SOURCE_DEPTH} views"
        ),
    })
}

/// Column definitions are positional over the view schema: carry each
/// field's entry to its place in `fields`, physical for a field that had none.
fn rewrite_column_definitions(
    metadata: &mut HashMap<String, String>,
    previous: &ArrowSchema,
    fields: &[ArrowField],
) -> Result<()> {
    let Some(raw) = metadata.get(COLUMN_DEFINITIONS_META_KEY).cloned() else {
        return Ok(());
    };
    let definitions: Vec<ColumnDefinition> =
        serde_json::from_str(&raw).map_err(|e| Error::Runtime {
            message: format!("unreadable column definitions on the view: {e}"),
        })?;
    let by_name: HashMap<&str, &ColumnDefinition> = previous
        .fields()
        .iter()
        .zip(&definitions)
        .map(|(field, definition)| (field.name().as_str(), definition))
        .collect();
    let rewritten: Vec<ColumnDefinition> = fields
        .iter()
        .map(|field| {
            by_name
                .get(field.name().as_str())
                .map(|d| (*d).clone())
                .unwrap_or(ColumnDefinition {
                    kind: ColumnKind::Physical,
                })
        })
        .collect();
    metadata.insert(
        COLUMN_DEFINITIONS_META_KEY.to_string(),
        serde_json::to_string(&rewritten).map_err(|e| Error::Runtime {
            message: format!("failed to serialize column definitions: {e}"),
        })?,
    );
    Ok(())
}

/// Validate a view declaration over `source`: `projections` as
/// `(name, SQL expression)` pairs, `None` selecting every source column.
/// See [`MaterializedViewDefinition::from_sql`] for the query shape;
/// [`prepare_definition`] takes a parsed query directly.
pub async fn prepare_declaration(
    source: &Table,
    projections: Option<&[(String, String)]>,
    filter: Option<&str>,
    limit: Option<u64>,
) -> Result<PreparedDeclaration> {
    let definition = MaterializedViewDefinition {
        source_table: source.name().to_string(),
        source_namespace: source.namespace().to_vec(),
        lateral: None,
        projections: match projections {
            None => vec![ViewProjection::star()],
            Some(projections) => projections
                .iter()
                .map(|(output, expression)| ViewProjection {
                    output: output.clone(),
                    expression: expression.clone(),
                })
                .collect(),
        },
        filter: filter.map(str::to_string),
        group_by: Vec::new(),
        limit,
    };
    prepare_definition(source, definition).await
}

/// Validate `definition` over `source`, the table it names. The declaration
/// is planned against the source as refresh will reach it, and the result
/// creates the view with [`PreparedDeclaration::create`]. A query calling a
/// Function in `FROM` position is not supported by local refresh.
///
/// ```
/// # #![recursion_limit = "256"]
/// use lancedb::materialized_view::{MaterializedViewDefinition, prepare_definition};
///
/// # async fn declare(events: &lancedb::Table) -> Result<(), Box<dyn std::error::Error>> {
/// let definition = MaterializedViewDefinition::from_sql(
///     "SELECT id, t.tag AS tag FROM events, UNNEST(tags) AS t WHERE id > 0",
/// )?;
/// let view = prepare_definition(events, definition)
///     .await?
///     .create("event_tags")
///     .await?;
/// view.refresh().execute().await?;
/// # Ok(())
/// # }
/// ```
///
/// A grouped view holds one row per group and is recomputed in full on
/// every refresh after a source change:
///
/// ```
/// # #![recursion_limit = "256"]
/// use lancedb::materialized_view::{MaterializedViewDefinition, prepare_definition};
///
/// # async fn declare(events: &lancedb::Table) -> Result<(), Box<dyn std::error::Error>> {
/// let definition = MaterializedViewDefinition::from_sql(
///     "SELECT kind, count(*) AS n, array_agg(id) AS ids FROM events GROUP BY kind",
/// )?;
/// let view = prepare_definition(events, definition)
///     .await?
///     .create("events_by_kind")
///     .await?;
/// view.refresh().execute().await?;
/// # Ok(())
/// # }
/// ```
pub async fn prepare_definition(
    source: &Table,
    definition: MaterializedViewDefinition,
) -> Result<PreparedDeclaration> {
    if definition.source_table != source.name() || definition.source_namespace != source.namespace()
    {
        return Err(Error::InvalidInput {
            message: format!(
                "the query reads '{}' in namespace {:?}, but the source handle is '{}' in {:?}",
                definition.source_table,
                definition.source_namespace,
                source.name(),
                source.namespace()
            ),
        });
    }
    prepare_with(source, definition).await
}

async fn prepare_with(
    source: &Table,
    definition: MaterializedViewDefinition,
) -> Result<PreparedDeclaration> {
    let Some(caller_native) = source.as_native() else {
        return Err(Error::NotSupported {
            message: "this operation is only supported on LanceDB Embedded".into(),
        });
    };
    let source_namespace = source.namespace().to_vec();
    let database = source
        .database_opt()
        .ok_or_else(|| Error::InvalidInput {
            message: "the source was not opened through a database connection".into(),
        })?
        .clone();

    // Canonicalize: resolve the recorded coordinate exactly the way a
    // refresh will, and plan from what it reaches. A handle that does not
    // resolve back to itself must not be declared under this name.
    let resolved = database
        .open_table(OpenTableRequest {
            name: source.name().to_string(),
            namespace_path: source_namespace.clone(),
            index_cache_size: None,
            lance_read_params: None,
            location: None,
            namespace_client: None,
            managed_versioning: None,
        })
        .await?;
    let resolved = Table::new(resolved, database.clone());
    let Some(native) = resolved.as_native() else {
        return Err(Error::NotSupported {
            message: "this operation is only supported on LanceDB Embedded".into(),
        });
    };
    let caller_uri = caller_native.dataset.get().await?.uri().to_string();
    let resolved_uri = native.dataset.get().await?.uri().to_string();
    if caller_uri != resolved_uri {
        return Err(Error::InvalidInput {
            message: format!(
                "the source handle does not resolve to itself through its \
                 database: '{}' resolves to '{resolved_uri}', but the handle \
                 reads '{caller_uri}'",
                source.name()
            ),
        });
    }
    refresh::ensure_no_mem_wal(
        native.dataset.get().await?.as_ref(),
        "source table",
        resolved.name(),
    )
    .await?;
    // The internal-input prefix belongs to the declaration alone; the
    // replan at refresh sees those projections and must accept them.
    if let Some(reserved) = definition
        .projections
        .iter()
        .find(|p| p.output.starts_with(INPUT_COLUMN_PREFIX))
    {
        return Err(Error::InvalidInput {
            message: format!("view column name '{}' is reserved", reserved.output),
        });
    }
    let source_schema = resolved.schema().await?;
    let source_metadata = source_schema.metadata().clone();
    let Planned {
        definition,
        fields,
        lineage,
        ..
    } = plan(source_schema.clone(), &definition)?;
    if definition.is_grouped() {
        grouped::check(native.dataset.get().await?.as_ref(), &definition).await?;
    }
    // What later projections (`input_column`) are planned against: for an
    // unnested view the flattened schema, where the alias is a column.
    let planning_schema = match physical_unnest(&definition)? {
        None => source_schema.clone(),
        Some(unnest) => flattened_schema(&source_schema, &unnest)?,
    };
    // Only column-describing metadata comes along: structural declarations
    // describe how a table is written, and a view is written by refresh alone.
    let mut metadata: HashMap<String, String> = HashMap::new();
    if let Some(raw) = source_metadata.get(EMBEDDING_FUNCTIONS_META_KEY)
        && let Some(rewritten) = embedding_config_for_view(raw, &lineage)
    {
        metadata.insert(EMBEDDING_FUNCTIONS_META_KEY.to_string(), rewritten);
    }
    if let Some(raw) = source_metadata.get(COLUMN_DEFINITIONS_META_KEY)
        && let Some(rewritten) = column_definitions_for_view(raw, &source_schema, &fields, &lineage)
    {
        metadata.insert(COLUMN_DEFINITIONS_META_KEY.to_string(), rewritten);
    }
    metadata.insert(
        DEFINITION_META_KEY.to_string(),
        definition_to_metadata(&definition)?,
    );
    Ok(PreparedDeclaration {
        schema: Arc::new(ArrowSchema::new_with_metadata(fields, metadata)),
        definition,
        source_schema: planning_schema,
        lineage,
        internal_inputs: 0,
        database,
    })
}

/// Builds a materialized view. Created by
/// [`Connection::create_materialized_view`] or
/// [`Connection::create_materialized_view_from_query`].
pub struct CreateMaterializedViewBuilder {
    connection: Connection,
    name: String,
    namespace: Vec<String>,
    input: MaterializedViewInput,
    source_namespace: Vec<String>,
    projections: Option<Vec<(String, String)>>,
    filter: Option<String>,
    limit: Option<u64>,
    with_no_data: bool,
    exist_ok: bool,
    auto_refresh_enabled: Option<bool>,
    auto_refresh_interval_seconds: Option<f64>,
    total_cpu_millis: Option<u64>,
    total_memory_bytes: Option<u64>,
    total_gpu_count: Option<u32>,
    gpu_class: Option<String>,
    gpu_count: Option<u32>,
}

enum MaterializedViewInput {
    Source(String),
    Query(String),
}

fn source_sql_identifier(
    namespace_path: &[String],
    source: &str,
    namespace_in_schema_position: bool,
) -> String {
    fn quote(name: &str) -> String {
        format!("\"{}\"", name.replace('"', "\"\""))
    }

    let namespace = if namespace_in_schema_position && !namespace_path.is_empty() {
        vec![namespace_path.join("$")]
    } else {
        namespace_path.to_vec()
    };
    let mut parts = namespace.iter().map(|part| quote(part)).collect::<Vec<_>>();
    parts.push(quote(source));
    parts.join(".")
}

impl CreateMaterializedViewBuilder {
    fn new(connection: Connection, name: String, input: MaterializedViewInput) -> Self {
        Self {
            connection,
            name,
            namespace: Vec::new(),
            input,
            source_namespace: Vec::new(),
            projections: None,
            filter: None,
            limit: None,
            with_no_data: false,
            exist_ok: false,
            auto_refresh_enabled: None,
            auto_refresh_interval_seconds: None,
            total_cpu_millis: None,
            total_memory_bytes: None,
            total_gpu_count: None,
            gpu_class: None,
            gpu_count: None,
        }
    }

    /// The namespace to create the view in. Defaults to the root namespace.
    pub fn namespace(mut self, namespace_path: Vec<String>) -> Self {
        self.namespace = namespace_path;
        self
    }

    /// The namespace holding the source table; recorded in the definition
    /// for refresh to resolve. Defaults to the root namespace.
    pub fn source_namespace(mut self, namespace_path: Vec<String>) -> Self {
        self.source_namespace = namespace_path;
        self
    }

    /// The view's columns, as `(name, SQL expression)` pairs. Not calling
    /// this selects every source column, expanded at creation time.
    pub fn select(
        mut self,
        columns: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        self.projections = Some(
            columns
                .into_iter()
                .map(|(output, expression)| (output.into(), expression.into()))
                .collect(),
        );
        self
    }

    /// Only source rows matching the SQL predicate appear in the view.
    pub fn only_if(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// Cap the view at `limit` rows, in materialization order.
    pub fn limit(mut self, limit: u64) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Create only the definition and empty backing table. By default create
    /// also waits for the initial refresh so the returned view is populated.
    pub fn with_no_data(mut self, with_no_data: bool) -> Self {
        self.with_no_data = with_no_data;
        self
    }

    /// Preserve an existing view's definition, data and refresh settings.
    /// Defaults to false. A skipped creation does not refresh the view.
    ///
    /// ```no_run
    /// # #![recursion_limit = "256"]
    /// # async fn example(db: &lancedb::Connection) -> lancedb::Result<()> {
    /// db.create_materialized_view("saved", "source").exist_ok(true).execute().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn exist_ok(mut self, exist_ok: bool) -> Self {
        self.exist_ok = exist_ok;
        self
    }

    async fn existing_view(&self) -> Result<Option<MaterializedView>> {
        match self
            .connection
            .open_table(&self.name)
            .namespace(self.namespace.clone())
            .execute()
            .await
        {
            Ok(table) => MaterializedView::from_table(table).await.map(Some),
            Err(Error::TableNotFound { .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Enable or disable automatic refresh in LanceDB Enterprise.
    /// When omitted, the server determines whether automatic refresh is enabled.
    /// LanceDB Embedded does not support automatic refresh.
    pub fn auto_refresh_enabled(mut self, enabled: bool) -> Self {
        self.auto_refresh_enabled = Some(enabled);
        self
    }

    /// Set a positive, finite refresh interval in seconds in LanceDB Enterprise.
    /// When omitted, the server determines when to refresh.
    ///
    /// ```no_run
    /// # #![recursion_limit = "256"]
    /// # async fn example(db: &lancedb::Connection) -> lancedb::Result<()> {
    /// db.create_materialized_view("recent_orders", "orders")
    ///     .auto_refresh_enabled(true)
    ///     .auto_refresh_interval_seconds(300.0)
    ///     .execute().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn auto_refresh_interval_seconds(mut self, seconds: f64) -> Self {
        self.auto_refresh_interval_seconds = Some(seconds);
        self
    }

    fn query(&self) -> Result<String> {
        if let MaterializedViewInput::Query(query) = &self.input {
            if !self.source_namespace.is_empty()
                || self.projections.is_some()
                || self.filter.is_some()
                || self.limit.is_some()
            {
                return Err(Error::InvalidInput {
                    message: "a defining query cannot be combined with source_namespace, select, only_if or limit".into(),
                });
            }
            return Ok(query.clone());
        }
        let MaterializedViewInput::Source(source) = &self.input else {
            unreachable!()
        };
        fn quote(name: &str) -> String {
            format!("\"{}\"", name.replace('"', "\"\""))
        }

        let projection =
            if let Some(projections) = self.projections.as_ref().filter(|p| !p.is_empty()) {
                projections
                    .iter()
                    .map(|(output, expression)| format!("{expression} AS {}", quote(output)))
                    .collect::<Vec<_>>()
                    .join(", ")
            } else {
                "*".to_string()
            };
        let source = source_sql_identifier(
            &self.source_namespace,
            source,
            self.connection.uri().starts_with("db://"),
        );
        let mut query = format!("SELECT {projection} FROM {source}");
        if let Some(filter) = &self.filter {
            query.push_str(" WHERE ");
            query.push_str(filter);
        }
        if let Some(limit) = self.limit {
            query.push_str(&format!(" LIMIT {limit}"));
        }
        Ok(query)
    }

    /// Set the default total cpu millis budget for this materialized view.
    pub fn total_cpu_millis(mut self, value: u64) -> Self {
        self.total_cpu_millis = Some(value);
        self
    }

    /// Set the default total memory bytes budget for this materialized view.
    pub fn total_memory_bytes(mut self, value: u64) -> Self {
        self.total_memory_bytes = Some(value);
        self
    }

    /// Set the default total gpu count budget for this materialized view.
    pub fn total_gpu_count(mut self, value: u32) -> Self {
        self.total_gpu_count = Some(value);
        self
    }

    /// Set the default GPU pool for initial population and later refreshes.
    pub fn gpu_class(mut self, class: impl Into<String>) -> Self {
        self.gpu_class = Some(class.into());
        self
    }

    /// Set the default positive GPU count for each worker.
    pub fn gpu_count(mut self, count: u32) -> Self {
        self.gpu_count = Some(count);
        self
    }

    /// Submit creation and initial population, returning a [`Job`] that
    /// settles when the view is ready. Remote creation submits SQL; the handle's
    /// [`Job::job_type`] is `"query"` and its ID identifies that query.
    pub async fn execute_async(self) -> Result<Job> {
        if self.connection.uri().starts_with("db://") {
            return self
                .connection
                .database()
                .create_materialized_view_async(CreateMaterializedViewRequest {
                    exist_ok: self.exist_ok,
                    name: self.name.clone(),
                    namespace_path: self.namespace.clone(),
                    query: self.query()?,
                    with_no_data: self.with_no_data,
                    auto_refresh_enabled: self.auto_refresh_enabled,
                    auto_refresh_interval_seconds: self.auto_refresh_interval_seconds,
                    total_cpu_millis: self.total_cpu_millis,
                    total_memory_bytes: self.total_memory_bytes,
                    total_gpu_count: self.total_gpu_count,
                    gpu_class: self.gpu_class.clone(),
                    gpu_count: self.gpu_count,
                })
                .await;
        }
        crate::require_experimental_functions()?;
        Ok(Job::spawned(tokio::spawn(async move {
            self.execute_native().await.map(|_| ())
        })))
    }

    /// Create and populate the view, waiting until it is ready.
    pub async fn execute(self) -> Result<MaterializedView> {
        if !self.connection.uri().starts_with("db://") {
            return self.execute_native().await;
        }
        let connection = self.connection.clone();
        let name = self.name.clone();
        let namespace = self.namespace.clone();
        self.execute_async().await?.wait().await?;
        let table = connection
            .open_table(name)
            .namespace(namespace)
            .execute()
            .await?;
        MaterializedView::from_table(table).await
    }

    async fn execute_native(self) -> Result<MaterializedView> {
        crate::require_experimental_functions()?;
        if self.exist_ok
            && let Some(view) = self.existing_view().await?
        {
            return Ok(view);
        }
        if self.auto_refresh_enabled == Some(true)
            || self.auto_refresh_interval_seconds.is_some()
            || self.total_cpu_millis.is_some()
            || self.total_memory_bytes.is_some()
            || self.total_gpu_count.is_some()
            || self.gpu_class.is_some()
            || self.gpu_count.is_some()
        {
            return Err(Error::NotSupported {
                message: "automatic materialized-view refresh requires LanceDB Enterprise"
                    .to_string(),
            });
        }
        let prepared = match &self.input {
            MaterializedViewInput::Source(name) => {
                let source = self
                    .connection
                    .open_table(name)
                    .namespace(self.source_namespace.clone())
                    .execute()
                    .await?;
                prepare_declaration(
                    &source,
                    self.projections.as_deref().filter(|p| !p.is_empty()),
                    self.filter.as_deref(),
                    self.limit,
                )
                .await?
            }
            MaterializedViewInput::Query(_) => {
                let definition = MaterializedViewDefinition::from_sql(&self.query()?)?;
                let source = self
                    .connection
                    .open_table(&definition.source_table)
                    .namespace(definition.source_namespace.clone())
                    .execute()
                    .await?;
                prepare_definition(&source, definition).await?
            }
        };
        let view = match prepared.create_in(&self.namespace, &self.name).await {
            Ok(view) => view,
            Err(Error::TableAlreadyExists { .. }) if self.exist_ok => {
                return self.existing_view().await?.ok_or_else(|| Error::Runtime {
                    message: "materialized view disappeared after concurrent creation".into(),
                });
            }
            Err(error) => return Err(error),
        };
        if !self.with_no_data {
            view.refresh().execute().await?;
        }
        Ok(view)
    }
}

/// A handle on a materialized view: the view table plus its defining SQL.
#[derive(Debug, Clone)]
pub struct MaterializedView {
    table: Table,
    definition_sql: String,
    parsed_definition: Option<MaterializedViewDefinition>,
}

impl MaterializedView {
    /// Interpret `table` as a materialized view: [`Error::NotAMaterializedView`]
    /// for a plain table. A remote definition broader than the local refresh
    /// grammar remains available through [`Self::definition_sql`].
    pub async fn from_table(table: Table) -> Result<Self> {
        let info = table.base_table().materialized_view_info().await?;
        Ok(Self {
            table,
            definition_sql: info.definition_sql,
            parsed_definition: info.parsed_definition,
        })
    }

    /// The view, as the table it is. Queries, indexes and search all apply;
    /// writes such as `add`, `update`, `delete` and `merge_insert` do not.
    pub fn table(&self) -> &Table {
        &self.table
    }

    /// The view's table name.
    pub fn name(&self) -> &str {
        self.table.name()
    }

    /// The query parsed into the local refresh grammar.
    ///
    /// LanceDB Enterprise may store SQL broader than the local grammar; use
    /// [`Self::definition_sql`] when the original SQL is sufficient.
    pub fn definition(&self) -> Result<&MaterializedViewDefinition> {
        self.parsed_definition
            .as_ref()
            .ok_or_else(|| Error::NotSupported {
                message:
                    "this materialized-view definition is supported only by the remote SQL engine"
                        .to_string(),
            })
    }

    /// The complete SQL query that defines the view.
    pub fn definition_sql(&self) -> &str {
        &self.definition_sql
    }

    /// Recompute the view from its source.
    ///
    /// Local refreshes rebuild the view from the selected source version.
    /// Remote refreshes let the server select a mode unless
    /// [`RefreshMaterializedViewBuilder::full`] requests a rebuild. Their
    /// result leaves unavailable refresh metrics as `None`.
    ///
    /// ```no_run
    /// # #![recursion_limit = "256"]
    /// # use lancedb::materialized_view::MaterializedView;
    /// # async fn refresh(view: &MaterializedView) -> Result<(), Box<dyn std::error::Error>> {
    /// let result = view.refresh().execute().await?;
    /// println!("{:?}: {:?} rows", result.mode, result.rows_written);
    /// # Ok(())
    /// # }
    /// ```
    pub fn refresh(&self) -> RefreshMaterializedViewBuilder {
        RefreshMaterializedViewBuilder {
            view: self.clone(),
            source_version: None,
            full: false,
            options: Default::default(),
        }
    }
}

/// Per-execution resource caps and GPU placement for Enterprise MV refreshes.
///
/// CPU is in millicores (1000 = one core), memory is bytes, and GPUs are a
/// simultaneous cap across the refresh. Each omitted resource inherits the
/// view defaults, then Function defaults, then deployment defaults.
/// Embedded refreshes reject these options.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RefreshMaterializedViewOptions {
    pub total_cpu_millis: Option<u64>,
    pub total_memory_bytes: Option<u64>,
    pub total_gpu_count: Option<u32>,
    pub gpu_class: Option<String>,
    pub gpu_count: Option<u32>,
}

impl RefreshMaterializedViewOptions {
    pub(crate) fn is_empty(&self) -> bool {
        self.total_cpu_millis.is_none()
            && self.total_memory_bytes.is_none()
            && self.total_gpu_count.is_none()
            && self.gpu_class.is_none()
            && self.gpu_count.is_none()
    }

    pub(crate) fn validate(&self) -> Result<()> {
        let invalid = |message: &str| Error::InvalidInput {
            message: message.into(),
        };
        if self.total_cpu_millis == Some(0) || self.total_memory_bytes == Some(0) {
            return Err(invalid(
                "total_cpu_millis and total_memory_bytes must be positive integers",
            ));
        }
        if let Some(class) = &self.gpu_class {
            crate::function::validate_gpu_class_name(class)?;
            if self.total_gpu_count == Some(0) {
                return Err(invalid("gpu_class requires a positive GPU budget"));
            }
        }
        if self.gpu_count == Some(0) {
            return Err(invalid("gpu_count must be positive"));
        }
        if self
            .gpu_count
            .zip(self.total_gpu_count)
            .is_some_and(|(per_worker, total)| per_worker > total)
        {
            return Err(invalid("total_gpu_count cannot fit one Function worker"));
        }
        Ok(())
    }

    #[cfg(feature = "remote")]
    pub(crate) fn sql_clause(&self, full: bool) -> Result<String> {
        self.validate()?;
        let mut values = Vec::new();
        if full {
            values.push("full = true".to_string());
        }
        if let Some(cpu) = self.total_cpu_millis {
            values.push(format!("total_cpu_millis = {cpu}"));
        }
        if let Some(memory) = self.total_memory_bytes {
            values.push(format!("total_memory_bytes = {memory}"));
        }
        if let Some(gpu) = self.total_gpu_count {
            values.push(format!("total_gpu_count = {gpu}"));
        }
        if let Some(class) = &self.gpu_class {
            values.push(format!("gpu_class = '{class}'"));
        }
        if let Some(count) = self.gpu_count {
            values.push(format!("gpu_count = {count}"));
        }
        Ok(if values.is_empty() {
            String::new()
        } else {
            format!(" WITH ({})", values.join(", "))
        })
    }
}

/// Builds a refresh. Created by [`MaterializedView::refresh`].
pub struct RefreshMaterializedViewBuilder {
    view: MaterializedView,
    source_version: Option<u64>,
    full: bool,
    options: RefreshMaterializedViewOptions,
}

impl RefreshMaterializedViewBuilder {
    /// Override total CPU capacity in millicores for this refresh.
    pub fn total_cpu_millis(mut self, total_cpu_millis: u64) -> Self {
        self.options.total_cpu_millis = Some(total_cpu_millis);
        self
    }

    /// Override total memory in bytes for this refresh.
    pub fn total_memory_bytes(mut self, total_memory_bytes: u64) -> Self {
        self.options.total_memory_bytes = Some(total_memory_bytes);
        self
    }

    /// Cap concurrent GPUs for this refresh. Zero is CPU-only.
    pub fn total_gpu_count(mut self, total_gpu_count: u32) -> Self {
        self.options.total_gpu_count = Some(total_gpu_count);
        self
    }

    /// Select an operator-configured GPU class for this execution only.
    /// Set the positive number of GPUs allocated to each worker.
    pub fn gpu_count(mut self, count: u32) -> Self {
        self.options.gpu_count = Some(count);
        self
    }

    pub fn gpu_class(mut self, gpu_class: impl Into<String>) -> Self {
        self.options.gpu_class = Some(gpu_class.into());
        self
    }

    /// Force a complete rebuild instead of letting the server choose
    /// the refresh mode. Defaults to `false`. LanceDB Embedded views always rebuild.
    ///
    /// ```no_run
    /// # #![recursion_limit = "256"]
    /// # use lancedb::materialized_view::MaterializedView;
    /// # async fn refresh(view: &MaterializedView) -> lancedb::Result<()> {
    /// view.refresh().full(true).execute().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn full(mut self, full: bool) -> Self {
        self.full = full;
        self
    }

    /// Refresh a local view to this source table version instead of the latest.
    /// Remote SQL refreshes do not support source-version pinning.
    pub fn source_version(mut self, version: u64) -> Self {
        self.source_version = Some(version);
        self
    }

    /// Submit the refresh and return a job that settles with its result.
    pub async fn execute_async(self) -> Result<Job<RefreshMaterializedViewResult>> {
        self.options.validate()?;
        if self.view.table.as_native().is_none() {
            return self
                .view
                .table
                .base_table()
                .refresh_materialized_view_async_with_options(
                    self.source_version,
                    self.full,
                    self.options,
                )
                .await;
        }
        if !self.options.is_empty() {
            return Err(Error::NotSupported { message: "resource budgets and GPU placement require an Enterprise materialized-view refresh".into() });
        }
        crate::require_experimental_functions()?;
        Ok(Job::spawned(tokio::spawn(async move {
            refresh::execute_refresh(&self.view.table, self.source_version).await
        })))
    }

    /// Refresh the view, waiting for the job to finish.
    pub async fn execute(self) -> Result<RefreshMaterializedViewResult> {
        self.options.validate()?;
        if self.view.table.as_native().is_some() && !self.options.is_empty() {
            return Err(Error::NotSupported { message: "resource budgets and GPU placement require an Enterprise materialized-view refresh".into() });
        }
        if self.view.table.as_native().is_some() {
            return refresh::execute_refresh(&self.view.table, self.source_version).await;
        }
        self.execute_async().await?.wait().await
    }
}

impl Connection {
    /// Define a materialized view named `name` over `source`.
    ///
    /// The definition is recorded in schema metadata and the initial refresh
    /// is completed before this method returns. Use
    /// [`CreateMaterializedViewBuilder::with_no_data`] to skip population.
    ///
    /// ```no_run
    /// # #![recursion_limit = "256"]
    /// # use lancedb::Connection;
    /// # async fn create(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    /// let view = conn
    ///     .create_materialized_view("loud_adults", "people")
    ///     .select([("name", "upper(name)"), ("age", "age")])
    ///     .only_if("age >= 18")
    ///     .execute()
    ///     .await?;
    /// assert_eq!(view.table().count_rows(None).await?, 1);
    /// # Ok(())
    /// # }
    /// ```
    pub fn create_materialized_view(
        &self,
        name: impl Into<String>,
        source: impl Into<String>,
    ) -> CreateMaterializedViewBuilder {
        CreateMaterializedViewBuilder::new(
            self.clone(),
            name.into(),
            MaterializedViewInput::Source(source.into()),
        )
    }

    /// Define a materialized view using a complete SQL query.
    ///
    /// Embedded connections parse the query with
    /// [`MaterializedViewDefinition::from_sql`]. Remote connections send the
    /// query to the server, which determines the supported SQL syntax.
    /// Put projections, predicates and limits in the query rather than using
    /// the builder's source-specific methods.
    ///
    /// ```no_run
    /// # #![recursion_limit = "256"]
    /// # async fn create(db: &lancedb::Connection) -> lancedb::Result<()> {
    /// let view = db.create_materialized_view_from_query(
    ///     "events_by_kind",
    ///     "SELECT kind, count(*) AS n FROM events GROUP BY kind",
    /// ).execute().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn create_materialized_view_from_query(
        &self,
        name: impl Into<String>,
        query: impl Into<String>,
    ) -> CreateMaterializedViewBuilder {
        CreateMaterializedViewBuilder::new(
            self.clone(),
            name.into(),
            MaterializedViewInput::Query(query.into()),
        )
    }

    /// Open the materialized view named `name`.
    pub async fn open_materialized_view(
        &self,
        name: impl Into<String>,
    ) -> Result<MaterializedView> {
        let table = self.open_table(name).execute().await?;
        MaterializedView::from_table(table).await
    }

    /// The names of materialized views in the root namespace.
    ///
    /// Results are fetched lazily, one page at a time. See [`Listing`]
    /// for cached-result and continuation-token semantics. Errors terminate iteration.
    ///
    /// ```
    /// # async fn example(connection: &lancedb::Connection) -> lancedb::Result<()> {
    /// use futures::TryStreamExt;
    /// let mut items = connection.list_materialized_views(Default::default());
    /// while let Some(item) = items.try_next().await? {
    ///     println!("{item:?}");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn list_materialized_views(&self, options: ListingOptions) -> Listing<String> {
        let database = self.database().clone();
        Listing::new(options, move |options| {
            let database = database.clone();
            async move { database.list_materialized_views(&[], options).await }
        })
    }

    /// Drop a materialized view.
    ///
    /// The view may become unavailable before its physical data is removed.
    /// Remote drops wait for the SQL command to remove the catalog binding;
    /// physical cleanup proceeds in the background.
    pub async fn drop_materialized_view(
        &self,
        name: impl AsRef<str>,
        namespace_path: &[String],
    ) -> Result<()> {
        let name = name.as_ref();
        if self.uri().starts_with("db://") {
            return self
                .database()
                .drop_materialized_view_async(name, namespace_path)
                .await?
                .wait()
                .await;
        }
        let table = self
            .open_table(name)
            .namespace(namespace_path.to_vec())
            .execute()
            .await?;
        MaterializedView::from_table(table).await?;
        self.drop_table(name, namespace_path).await
    }

    /// Start dropping a materialized view and return its job.
    ///
    /// This validates that the named resource is a materialized view rather
    /// than an ordinary table. In LanceDB Enterprise the job has type `query`
    /// and its ID identifies the SQL query. Waiting completes once the catalog
    /// binding is removed; physical cleanup continues in the background.
    ///
    /// ```no_run
    /// # use lancedb::Connection;
    /// # async fn drop_view(conn: &Connection) -> lancedb::Result<()> {
    /// let job = conn.drop_materialized_view_async("daily_sales", &[]).await?;
    /// job.wait().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn drop_materialized_view_async(
        &self,
        name: impl AsRef<str>,
        namespace_path: &[String],
    ) -> Result<Job> {
        let name = name.as_ref();
        if self.uri().starts_with("db://") {
            return self
                .database()
                .drop_materialized_view_async(name, namespace_path)
                .await;
        }
        let table = self
            .open_table(name)
            .namespace(namespace_path.to_vec())
            .execute()
            .await?;
        MaterializedView::from_table(table).await?;
        self.drop_table_async(name, namespace_path).await
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{FixedSizeListArray, Float32Array, Int32Array, RecordBatch, record_batch};
    use futures::TryStreamExt;
    use lance_arrow::FixedSizeListArrayExt;

    use super::*;
    use crate::connect;
    use crate::index::vector::IvfFlatIndexBuilder;
    use crate::index::{Index, IndexType};
    use crate::query::{ExecutableQuery, QueryBase};

    /// A source of `rows` 4-d vectors. Hand-rolled rather than `record_batch!`
    /// because the macro has no fixed-size-list form.
    async fn db_with_vectors(rows: i32) -> (Connection, Table) {
        const DIM: i32 = 4;
        let vectors = FixedSizeListArray::try_new_from_values(
            Float32Array::from((0..rows * DIM).map(|v| v as f32).collect::<Vec<_>>()),
            DIM,
        )
        .unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, true),
            ArrowField::new(
                "vec",
                DataType::FixedSizeList(
                    Arc::new(ArrowField::new("item", DataType::Float32, true)),
                    DIM,
                ),
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from_iter_values(0..rows)),
                Arc::new(vectors),
            ],
        )
        .unwrap();
        let conn = connect("memory://").execute().await.unwrap();
        let table = conn
            .create_table("src", vec![batch])
            .execute()
            .await
            .unwrap();
        (conn, table)
    }

    #[test]
    fn remote_source_namespace_uses_one_sql_schema_position() {
        let namespace = vec!["analytics".to_string(), "daily".to_string()];
        assert_eq!(
            source_sql_identifier(&namespace, "source", true),
            "\"analytics$daily\".\"source\""
        );
        assert_eq!(
            source_sql_identifier(&namespace, "source", false),
            "\"analytics\".\"daily\".\"source\""
        );
    }

    #[tokio::test]
    async fn query_builder_rejects_source_clauses() {
        let conn = connect("memory://").execute().await.unwrap();
        let builder = || conn.create_materialized_view_from_query("mv", "SELECT * FROM src");
        for invalid in [
            builder().select([("x", "x")]),
            builder().select(Vec::<(String, String)>::new()),
            builder().only_if("x > 0"),
            builder().limit(0),
            builder().source_namespace(vec!["ns".into()]),
        ] {
            assert!(matches!(invalid.query(), Err(Error::InvalidInput { .. })));
        }
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn create_from_query_supports_grouping_and_background_population() {
        let conn = connect("memory://").execute().await.unwrap();
        conn.create_table(
            "src",
            record_batch!(("kind", Utf8, ["a", "a", "b"])).unwrap(),
        )
        .execute()
        .await
        .unwrap();
        let query = "SELECT kind, count(*) AS n FROM src GROUP BY kind";
        let view = conn
            .create_materialized_view_from_query("groups", query)
            .with_no_data(true)
            .execute()
            .await
            .unwrap();
        assert_eq!(view.definition_sql(), query);
        assert_eq!(view.table().count_rows(None).await.unwrap(), 0);
        view.refresh().execute().await.unwrap();
        assert_eq!(view.table().count_rows(None).await.unwrap(), 2);
        conn.create_materialized_view_from_query("background", query)
            .execute_async()
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(
            conn.open_materialized_view("background")
                .await
                .unwrap()
                .table()
                .count_rows(None)
                .await
                .unwrap(),
            2
        );
    }

    #[test]
    fn sql_definition_defaults_share_one_metadata_value() {
        let metadata = HashMap::from([(
            DEFINITION_META_KEY.to_string(),
            definition_metadata_from_sql_with_defaults(
                "SELECT * FROM source",
                "db",
                &["analytics".to_string()],
            ),
        )]);

        let definition = read_definition_sql_with_defaults(&metadata)
            .unwrap()
            .unwrap();
        assert_eq!(definition.query, "SELECT * FROM source");
        assert_eq!(definition.default_database.as_deref(), Some("db"));
        assert_eq!(
            definition.default_namespace_path,
            Some(vec!["analytics".to_string()])
        );
    }

    #[test]
    fn sql_definition_metadata_uses_format_for_grouped_queries() {
        let grouped_sql = "SELECT k, count(x) AS n FROM source GROUP BY k";
        let expected = MaterializedViewDefinition::from_sql(grouped_sql).unwrap();

        let plain_raw = definition_metadata_from_sql(grouped_sql);
        let plain_meta = HashMap::from([(DEFINITION_META_KEY.to_string(), plain_raw.clone())]);
        assert_eq!(
            read_definition(&plain_meta).unwrap(),
            Some(StoredDefinition::Query(expected.clone()))
        );
        let plain_json: serde_json::Value = serde_json::from_str(&plain_raw).unwrap();
        assert_eq!(plain_json["format"], 2);

        let defaults_raw = definition_metadata_from_sql_with_defaults(
            grouped_sql,
            "db",
            &["analytics".to_string()],
        );
        let defaults_meta =
            HashMap::from([(DEFINITION_META_KEY.to_string(), defaults_raw.clone())]);
        assert_eq!(
            read_definition(&defaults_meta).unwrap(),
            Some(StoredDefinition::Query(expected))
        );
        let defaults_json: serde_json::Value = serde_json::from_str(&defaults_raw).unwrap();
        assert_eq!(defaults_json["format"], 2);

        // Ordinary queries and SQL outside the local grammar stay at format 1.
        let simple_json: serde_json::Value =
            serde_json::from_str(&definition_metadata_from_sql("SELECT x FROM source")).unwrap();
        assert_eq!(simple_json["format"], 1);
        let remote_sql = "SELECT a.x, b.y FROM a JOIN b ON a.id = b.id";
        let remote_json: serde_json::Value =
            serde_json::from_str(&definition_metadata_from_sql(remote_sql)).unwrap();
        assert_eq!(remote_json["format"], 1);
        let remote_defaults_json: serde_json::Value = serde_json::from_str(
            &definition_metadata_from_sql_with_defaults(remote_sql, "db", &[]),
        )
        .unwrap();
        assert_eq!(remote_defaults_json["format"], 1);
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn refresh_always_rebuilds_without_source_row_ids() {
        let conn = connect("memory://").execute().await.unwrap();
        let source = conn
            .create_table("src", record_batch!(("x", Int32, [1, 2])).unwrap())
            .execute()
            .await
            .unwrap();
        let view = conn
            .create_materialized_view("copy", "src")
            .execute()
            .await
            .unwrap();

        assert!(matches!(
            view.refresh().total_gpu_count(0).execute().await,
            Err(Error::NotSupported { .. })
        ));
        assert!(matches!(
            view.refresh().gpu_class("h100").execute_async().await,
            Err(Error::NotSupported { .. })
        ));

        assert_eq!(view.table().count_rows(None).await.unwrap(), 2);
        assert!(
            view.table()
                .schema()
                .await
                .unwrap()
                .field_with_name("__source_row_id")
                .is_err()
        );

        source
            .add(record_batch!(("x", Int32, [3])).unwrap())
            .execute()
            .await
            .unwrap();
        let refreshed = view.refresh().full(true).execute().await.unwrap();
        assert_eq!(refreshed.mode, Some(RefreshMode::Rebuild));
        assert_eq!(refreshed.rows_written, Some(3));
        assert_eq!(
            refreshed.source_version,
            Some(source.version().await.unwrap())
        );
        assert_eq!(view.table().count_rows(None).await.unwrap(), 3);

        let unchanged = view.refresh().execute().await.unwrap();
        assert_eq!(unchanged.mode, Some(RefreshMode::Rebuild));
        assert_eq!(unchanged.rows_written, Some(3));

        source.delete("true").await.unwrap();
        let emptied = view.refresh().execute().await.unwrap();
        assert_eq!(emptied.mode, Some(RefreshMode::Rebuild));
        assert_eq!(emptied.rows_written, Some(0));
        assert_eq!(view.table().count_rows(None).await.unwrap(), 0);
    }

    fn reader(batch: RecordBatch) -> Box<dyn arrow_array::RecordBatchReader + Send> {
        let schema = batch.schema();
        Box::new(arrow_array::RecordBatchIterator::new(
            vec![Ok(batch)],
            schema,
        ))
    }

    fn assert_refused<T: std::fmt::Debug>(result: Result<T>, operation: &str) {
        match result {
            Err(Error::NotSupported { message }) => assert!(
                message.contains("is a materialized view, which only refresh writes"),
                "{operation}: {message}"
            ),
            other => panic!("{operation} on a view was not refused: {other:?}"),
        }
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn a_view_cannot_lead_back_to_itself() {
        let conn = connect("memory://").execute().await.unwrap();
        let rows = || record_batch!(("x", Int32, [1, 2])).unwrap();
        conn.create_table("src", rows()).execute().await.unwrap();
        conn.create_materialized_view("m", "src")
            .execute()
            .await
            .unwrap();
        conn.create_materialized_view("m2", "m")
            .execute()
            .await
            .unwrap();
        conn.drop_table("src", &[]).await.unwrap();

        let err = conn
            .create_materialized_view("src", "m2")
            .execute()
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("materialized view 'src' would read itself: src -> m2 -> m -> src"),
            "{err}"
        );
        assert!(conn.open_table("src").execute().await.is_err());

        // Back under a plain table, the same chain is fine to extend.
        conn.create_table("src", rows()).execute().await.unwrap();
        conn.create_materialized_view("m3", "m2")
            .execute()
            .await
            .unwrap();
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn direct_writes_to_a_view_are_refused() {
        use arrow_schema::Schema;
        use datafusion::prelude::SessionContext;
        use lance::dataset::{ColumnAlteration, NewColumnTransform};

        use crate::table::AddDataMode;
        use crate::table::datafusion::BaseTableAdapter;

        let conn = connect("memory://").execute().await.unwrap();
        let source = conn
            .create_table("src", record_batch!(("x", Int32, [1, 2])).unwrap())
            .execute()
            .await
            .unwrap();
        let view = conn
            .create_materialized_view("m", "src")
            .execute()
            .await
            .unwrap();
        let downstream = conn
            .create_materialized_view("m2", "m")
            .execute()
            .await
            .unwrap();
        let table = view.table();
        let row = || record_batch!(("x", Int32, [99])).unwrap();

        assert_refused(table.add(row()).execute().await, "add");
        assert_refused(
            table
                .add(row())
                .mode(AddDataMode::Overwrite)
                .execute()
                .await,
            "overwrite",
        );
        assert_refused(
            table.update().column("x", "x + 1").execute().await,
            "update",
        );
        assert_refused(table.delete("x = 1").await, "delete");
        let mut merge = table.merge_insert(&["x"]);
        merge.when_not_matched_insert_all();
        assert_refused(merge.execute(reader(row())).await, "merge_insert");
        assert_refused(
            table
                .add_columns()
                .transform(NewColumnTransform::SqlExpressions(vec![(
                    "y".into(),
                    "x * 2".into(),
                )]))
                .execute()
                .await,
            "add_columns",
        );
        assert_refused(
            table
                .add_columns()
                .transform(NewColumnTransform::AllNulls(Arc::new(Schema::new(vec![
                    ArrowField::new("y", DataType::Int32, true),
                ]))))
                .execute()
                .await,
            "add_columns (nulls)",
        );
        assert_refused(
            table
                .alter_columns(&[ColumnAlteration::new("x".into()).rename("z".into())])
                .await,
            "alter_columns",
        );
        assert_refused(table.drop_columns(&["x"]).await, "drop_columns");
        assert_refused(
            table.set_unenforced_primary_key(["x"]).await,
            "set_unenforced_primary_key",
        );
        assert_refused(
            table
                .update_field_metadata(&[crate::table::FieldMetadataUpdate::new("x").set("k", "v")])
                .await,
            "update_field_metadata",
        );
        assert_refused(
            table
                .update_metadata(crate::table::MetadataUpdate::new().set("k", "v"))
                .await,
            "update_metadata",
        );
        assert_refused(
            table
                .update_config(crate::table::MetadataUpdate::new().set("k", "v"))
                .await,
            "update_config",
        );
        assert_refused(
            table
                .update_schema_metadata(crate::table::MetadataUpdate::new().set("k", "v"))
                .await,
            "update_schema_metadata",
        );
        let native = table.as_native().unwrap();
        assert_refused(
            native
                .update_config([("k".to_string(), "v".to_string())])
                .await,
            "native update_config",
        );
        assert_refused(
            native.delete_config_keys(&["k"]).await,
            "native delete_config_keys",
        );
        assert_refused(
            native
                .replace_schema_metadata([("k".to_string(), "v".to_string())])
                .await,
            "native replace_schema_metadata",
        );
        #[allow(deprecated)]
        assert_refused(
            native
                .replace_field_metadata([(0, HashMap::from([("k".to_string(), "v".to_string())]))])
                .await,
            "native replace_field_metadata",
        );
        let initial_version = table.version().await.unwrap();
        table.checkout(initial_version).await.unwrap();
        assert_refused(table.restore().await, "restore");
        table.checkout_latest().await.unwrap();
        assert!(
            table
                .schema()
                .await
                .unwrap()
                .metadata()
                .contains_key(DEFINITION_META_KEY)
        );
        assert_refused(
            downstream.table().add(row()).execute().await,
            "add to a chained view",
        );

        let ctx = SessionContext::new();
        let adapter = BaseTableAdapter::try_new(table.base_table().clone())
            .await
            .unwrap();
        ctx.register_table("m", Arc::new(adapter)).unwrap();
        let insert = match ctx.sql("INSERT INTO m VALUES (99)").await {
            Ok(frame) => frame.collect().await.map(|_| ()),
            Err(error) => Err(error),
        };
        let message = insert.unwrap_err().to_string();
        assert!(message.contains("is a materialized view"), "{message}");

        assert_eq!(table.count_rows(None).await.unwrap(), 2);
        assert_eq!(table.schema().await.unwrap().fields().len(), 1);

        // Refresh, chained, is the writer.
        source.add(row()).execute().await.unwrap();
        assert_eq!(
            view.refresh().execute().await.unwrap().rows_written,
            Some(3)
        );
        assert_eq!(
            downstream.refresh().execute().await.unwrap().rows_written,
            Some(3)
        );
        assert_eq!(
            downstream
                .table()
                .count_rows(Some("x = 99".into()))
                .await
                .unwrap(),
            1
        );

        // The source is a plain table and still takes every write.
        source
            .update()
            .column("x", "x + 1")
            .execute()
            .await
            .unwrap();
        source.delete("x = 2").await.unwrap();
        let mut merge = source.merge_insert(&["x"]);
        merge.when_not_matched_insert_all();
        merge
            .execute(reader(record_batch!(("x", Int32, [7])).unwrap()))
            .await
            .unwrap();
        source
            .add_columns()
            .transform(NewColumnTransform::SqlExpressions(vec![(
                "y".into(),
                "x * 2".into(),
            )]))
            .execute()
            .await
            .unwrap();
        source.drop_columns(&["y"]).await.unwrap();
        assert_eq!(
            view.refresh().execute().await.unwrap().rows_written,
            Some(3)
        );
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn indexes_and_optimize_still_apply_to_a_view() {
        use crate::index::Index;
        use crate::table::{CompactionOptions, OptimizeAction};

        let conn = connect("memory://").execute().await.unwrap();
        let source = conn
            .create_table("src", record_batch!(("x", Int32, [1, 2, 3])).unwrap())
            .execute()
            .await
            .unwrap();
        let view = conn
            .create_materialized_view("m", "src")
            .execute()
            .await
            .unwrap();
        view.table()
            .create_index(&["x"], Index::Auto)
            .execute()
            .await
            .unwrap();
        assert_eq!(view.table().list_indices().await.unwrap().len(), 1);
        view.table()
            .optimize(OptimizeAction::Compact {
                options: CompactionOptions::default(),
                remap_options: None,
            })
            .await
            .unwrap();
        view.table().optimize(OptimizeAction::All).await.unwrap();

        source
            .add(record_batch!(("x", Int32, [4])).unwrap())
            .execute()
            .await
            .unwrap();
        assert_eq!(
            view.refresh().execute().await.unwrap().rows_written,
            Some(4)
        );
        view.table().optimize(OptimizeAction::All).await.unwrap();
        assert_eq!(
            view.table().count_rows(Some("x > 2".into())).await.unwrap(),
            2
        );
    }

    /// The fragment-swap rebuild replaces every fragment the vector index was
    /// trained over. Its definition must survive, and search must still answer
    /// over the replacement rows before maintenance indexes them again.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_rebuild_retains_vector_index() {
        let (conn, source) = db_with_vectors(256).await;
        let view = conn
            .create_materialized_view("vecs", "src")
            .select([("id", "id"), ("vec", "vec")])
            .execute()
            .await
            .unwrap();
        view.table()
            .create_index(
                &["vec"],
                Index::IvfFlat(
                    IvfFlatIndexBuilder::default()
                        .num_partitions(1)
                        .sample_rate(1)
                        .max_iterations(1),
                ),
            )
            .execute()
            .await
            .unwrap();

        let indices = view.table().list_indices().await.unwrap();
        assert_eq!(indices.len(), 1);
        let index_name = indices[0].name.clone();
        assert_eq!(indices[0].index_type, IndexType::IvfFlat);
        assert_eq!(indices[0].columns, vec!["vec".to_string()]);
        let stats = view
            .table()
            .index_stats(&index_name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stats.num_unindexed_rows, 0);

        source
            .update()
            .column("id", "id + 1000")
            .execute()
            .await
            .unwrap();
        let result = view.refresh().execute().await.unwrap();
        assert_eq!(result.mode, Some(RefreshMode::Rebuild));
        assert_eq!(result.rows_written, Some(256));

        let indices = view.table().list_indices().await.unwrap();
        assert_eq!(indices.len(), 1, "the rebuild dropped the vector index");
        assert_eq!(indices[0].name, index_name);
        assert_eq!(indices[0].index_type, IndexType::IvfFlat);
        assert_eq!(indices[0].columns, vec!["vec".to_string()]);

        // The definition survives, but the retained index covers none of the
        // replacement rows until it is rebuilt.
        let stats = view
            .table()
            .index_stats(&index_name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stats.num_unindexed_rows, 256);

        let batches = view
            .table()
            .query()
            .nearest_to(vec![0.0f32; 4])
            .unwrap()
            .limit(5)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let mut ids = Vec::new();
        for batch in &batches {
            ids.extend(
                batch["id"]
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied(),
            );
        }
        assert_eq!(ids, vec![1000, 1001, 1002, 1003, 1004]);
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn computed_columns_of_a_view_are_still_filled_and_dropped() {
        use crate::table::computed_columns::{
            COMPUTED_COLUMN_META_KEY, EXPRESSION_META_KEY, INPUTS_META_KEY, KIND_META_KEY, SQL_KIND,
        };

        let conn = connect("memory://").execute().await.unwrap();
        let source = conn
            .create_table("src", record_batch!(("x", Int32, [1, 2])).unwrap())
            .execute()
            .await
            .unwrap();
        let prepared = prepare_declaration(&source, Some(&[("x".into(), "x".into())]), None, None)
            .await
            .unwrap();
        let doubled =
            ArrowField::new("doubled", DataType::Int32, true).with_metadata(HashMap::from([
                (COMPUTED_COLUMN_META_KEY.into(), "true".into()),
                (KIND_META_KEY.into(), SQL_KIND.into()),
                (EXPRESSION_META_KEY.into(), "x * 2".into()),
                (INPUTS_META_KEY.into(), "[\"x\"]".into()),
            ]));
        let view = prepared
            .with_computed_columns(vec![(1, doubled)], &[], None)
            .unwrap()
            .create("m")
            .await
            .unwrap();
        view.refresh().execute().await.unwrap();
        view.table().refresh_column("doubled").await.unwrap();
        assert_eq!(
            view.table()
                .count_rows(Some("doubled = x * 2".into()))
                .await
                .unwrap(),
            2
        );
        assert_refused(
            view.table().drop_columns(&["x", "doubled"]).await,
            "drop_columns of a stored and a computed column",
        );
        view.table().drop_columns(&["doubled"]).await.unwrap();
        view.refresh().execute().await.unwrap();
        assert_eq!(view.table().count_rows(None).await.unwrap(), 2);
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn view_with_chained_sql_computed_columns_still_refreshes() {
        let conn = connect("memory://").execute().await.unwrap();
        let source = conn
            .create_table("src", record_batch!(("x", Int32, [1, 2])).unwrap())
            .execute()
            .await
            .unwrap();
        let view = conn
            .create_materialized_view("m", "src")
            .execute()
            .await
            .unwrap();
        view.table()
            .add_columns()
            .computed("a", "x + 1")
            .computed("b", "a * 10")
            .execute()
            .await
            .unwrap();

        view.table().refresh_column("a").await.unwrap();
        view.table().refresh_column("b").await.unwrap();
        assert_eq!(
            view.table()
                .count_rows(Some("b = (x + 1) * 10".into()))
                .await
                .unwrap(),
            2
        );

        // Source updates and view rebuilds with NULL placeholders for both
        // computed columns; subsequent ordered column refreshes refill them.
        source
            .add(record_batch!(("x", Int32, [3])).unwrap())
            .execute()
            .await
            .unwrap();
        view.refresh().execute().await.unwrap();
        assert_eq!(view.table().count_rows(None).await.unwrap(), 3);
        assert_eq!(
            view.table()
                .count_rows(Some("a IS NULL AND b IS NULL".into()))
                .await
                .unwrap(),
            3
        );

        view.table().refresh_column("a").await.unwrap();
        view.table().refresh_column("b").await.unwrap();
        assert_eq!(
            view.table()
                .count_rows(Some("b = (x + 1) * 10".into()))
                .await
                .unwrap(),
            3
        );
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn create_rejects_zero_projection_declaration() {
        let conn = connect("memory://").execute().await.unwrap();
        let source = conn
            .create_table("src", record_batch!(("x", Int32, [1, 2])).unwrap())
            .execute()
            .await
            .unwrap();

        let prepared = prepare_declaration(&source, Some(&[]), None, None)
            .await
            .unwrap();
        let err = prepared.create("empty_mv").await.unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("at least one")),
            "{err:?}"
        );
        // No poisoned table was committed, so listing views stays healthy.
        let views: Vec<String> = conn
            .list_materialized_views(Default::default())
            .try_collect()
            .await
            .unwrap();
        assert!(views.is_empty());

        // Starting from `Some(&[])` and adding a projection via `input_column` still works.
        let mut prepared = prepare_declaration(&source, Some(&[]), None, None)
            .await
            .unwrap();
        prepared.input_column("x").unwrap();
        let view = prepared.create("from_input_column").await.unwrap();
        view.refresh().execute().await.unwrap();
        let views: Vec<String> = conn
            .list_materialized_views(Default::default())
            .try_collect()
            .await
            .unwrap();
        assert_eq!(views, vec!["from_input_column".to_string()]);
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn input_column_nested_non_nullable_leaf_refreshes() {
        use arrow_array::{Int32Array, RecordBatch, StructArray};
        use arrow_buffer::NullBuffer;
        use arrow_schema::Fields;

        let conn = connect("memory://").execute().await.unwrap();
        let meta_fields = Fields::from(vec![ArrowField::new("age", DataType::Int32, false)]);
        let opt_meta_fields = Fields::from(vec![ArrowField::new("score", DataType::Int32, false)]);
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("code", DataType::Int32, false),
            ArrowField::new("meta", DataType::Struct(meta_fields.clone()), false),
            ArrowField::new("opt_meta", DataType::Struct(opt_meta_fields.clone()), true),
        ]));
        let meta = StructArray::try_new(
            meta_fields,
            vec![Arc::new(Int32Array::from(vec![10, 20]))],
            None,
        )
        .unwrap();
        let opt_meta = StructArray::try_new(
            opt_meta_fields,
            vec![Arc::new(Int32Array::from(vec![100, 200]))],
            Some(NullBuffer::from(vec![true, false])),
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![7, 8])),
                Arc::new(meta),
                Arc::new(opt_meta),
            ],
        )
        .unwrap();
        let source = conn.create_table("src", batch).execute().await.unwrap();

        let mut prepared =
            prepare_declaration(&source, Some(&[("id".into(), "id".into())]), None, None)
                .await
                .unwrap();
        let code_col = prepared.input_column("code").unwrap();
        let age_col = prepared.input_column("meta.age").unwrap();
        let score_col = prepared.input_column("opt_meta.score").unwrap();
        assert!(
            !prepared
                .schema()
                .field_with_name(&code_col)
                .unwrap()
                .is_nullable(),
            "top-level non-nullable input_column should preserve non-nullability"
        );
        assert!(
            prepared
                .schema()
                .field_with_name(&age_col)
                .unwrap()
                .is_nullable(),
            "nested input_column projection must match plan()'s nullable schema"
        );
        assert!(
            prepared
                .schema()
                .field_with_name(&score_col)
                .unwrap()
                .is_nullable(),
            "nested input_column under nullable struct must be nullable"
        );
        let view = prepared.create("v").await.unwrap();
        view.refresh().execute().await.unwrap();
        assert_eq!(view.table().count_rows(None).await.unwrap(), 2);
        assert_eq!(
            view.table()
                .count_rows(Some(format!("{age_col} = 20")))
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            view.table()
                .count_rows(Some(format!("{score_col} IS NULL")))
                .await
                .unwrap(),
            1
        );
    }

    async fn db_with_colliding_input_column_names() -> (Connection, Table) {
        use arrow_array::StructArray;
        use arrow_schema::Fields;

        let conn = connect("memory://").execute().await.unwrap();
        let a_fields = Fields::from(vec![ArrowField::new("b", DataType::Int32, false)]);
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("a", DataType::Struct(a_fields.clone()), false),
            ArrowField::new("a__b", DataType::Int32, false),
        ]));
        let a = StructArray::try_new(
            a_fields,
            vec![Arc::new(Int32Array::from(vec![10, 20]))],
            None,
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(a),
                Arc::new(Int32Array::from(vec![100, 200])),
            ],
        )
        .unwrap();
        let source = conn.create_table("src", batch).execute().await.unwrap();
        (conn, source)
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn input_column_disambiguates_nested_then_top_level() {
        let (_conn, source) = db_with_colliding_input_column_names().await;
        let mut prepared =
            prepare_declaration(&source, Some(&[("id".into(), "id".into())]), None, None)
                .await
                .unwrap();

        let nested = prepared.input_column("a.b").unwrap();
        let top_level = prepared.input_column("a__b").unwrap();
        assert_eq!(nested, "__input_a__b");
        assert_eq!(top_level, "__input_a__b_2");

        let view = prepared.create("v").await.unwrap();
        view.refresh().execute().await.unwrap();
        assert_eq!(
            view.table()
                .count_rows(Some(format!("{nested} = 10 AND {top_level} = 100")))
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            view.table()
                .count_rows(Some(format!("{nested} = 20 AND {top_level} = 200")))
                .await
                .unwrap(),
            1
        );
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn input_column_disambiguates_top_level_then_nested() {
        let (_conn, source) = db_with_colliding_input_column_names().await;
        let mut prepared =
            prepare_declaration(&source, Some(&[("id".into(), "id".into())]), None, None)
                .await
                .unwrap();

        let top_level = prepared.input_column("a__b").unwrap();
        let nested = prepared.input_column("a.b").unwrap();
        assert_eq!(top_level, "__input_a__b");
        assert_eq!(nested, "__input_a__b_2");

        let view = prepared.create("v").await.unwrap();
        view.refresh().execute().await.unwrap();
        assert_eq!(
            view.table()
                .count_rows(Some(format!("{top_level} = 100 AND {nested} = 10")))
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            view.table()
                .count_rows(Some(format!("{top_level} = 200 AND {nested} = 20")))
                .await
                .unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn input_column_reuses_existing_projection() {
        let (_conn, source) = db_with_colliding_input_column_names().await;
        let mut prepared =
            prepare_declaration(&source, Some(&[("id".into(), "id".into())]), None, None)
                .await
                .unwrap();

        let first = prepared.input_column("a.b").unwrap();
        let field_count = prepared.schema().fields().len();
        let repeated = prepared.input_column("a.b").unwrap();

        assert_eq!(repeated, first);
        assert_eq!(prepared.schema().fields().len(), field_count);
    }

    #[test]
    fn plan_unnest_list_and_large_list() {
        let definition = MaterializedViewDefinition::from_sql(
            "SELECT id, x AS value FROM src, UNNEST(items) AS x",
        )
        .unwrap();
        let item = Arc::new(ArrowField::new("item", DataType::Int32, true));
        for dtype in [DataType::List(item.clone()), DataType::LargeList(item)] {
            let schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", DataType::Int32, false),
                ArrowField::new("items", dtype, true),
            ]));
            let planned = plan(schema, &definition).unwrap();
            assert_eq!(planned.fields[0].data_type(), &DataType::Int32);
            assert_eq!(planned.fields[1].data_type(), &DataType::Int32);
        }
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn create_and_refresh_unnest_large_list() {
        use arrow_array::{Array, Int32Array, LargeListArray};
        use futures::TryStreamExt;

        let conn = connect("memory://").execute().await.unwrap();
        let items = Arc::new(LargeListArray::from_iter_primitive::<
            arrow_array::types::Int32Type,
            _,
            _,
        >(vec![
            Some(vec![Some(10), Some(20)]),
            None,
            Some(vec![Some(30)]),
        ]));
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("items", items.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![1, 2, 3])), items],
        )
        .unwrap();
        conn.create_table("src", batch).execute().await.unwrap();

        let view = conn
            .create_materialized_view_from_query(
                "m",
                "SELECT id, x AS value FROM src, UNNEST(items) AS x",
            )
            .execute()
            .await
            .unwrap();
        view.refresh().execute().await.unwrap();

        let batches: Vec<RecordBatch> = view
            .table()
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let ids: Vec<i32> = batches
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
        let values: Vec<i32> = batches
            .iter()
            .flat_map(|b| {
                b.column_by_name("value")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(ids, vec![1, 1, 3]);
        assert_eq!(values, vec![10, 20, 30]);
    }
}
