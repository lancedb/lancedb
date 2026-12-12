// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! LanceDB Table APIs

use crate::blob::{BlobDescriptor, BlobFile};
use arrow_array::{LargeBinaryArray, RecordBatch, RecordBatchReader};
use arrow_schema::{Schema, SchemaRef};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use datafusion_execution::TaskContext;
use datafusion_expr::Expr;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::display::DisplayableExecutionPlan;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
pub use lance::dataset::ColumnAlteration;
pub use lance::dataset::NewColumnTransform;
pub use lance::dataset::ReadParams;
pub use lance::dataset::Version;
use lance::dataset::WriteMode;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::cleanup::RemovalStats;
pub use lance::dataset::mem_wal::MemIndexRegistry;
/// The traits a memtable index plugin implements; see [`MemIndexRegistry`].
pub use lance::dataset::mem_wal::index as mem_index;
use lance::dataset::{InsertBuilder, WriteParams};
use lance::index::DatasetIndexExt;
use lance::index::scalar::load_segment_params;
use lance::io::{ObjectStoreParams, WrappingObjectStore};
use lance_datafusion::utils::StreamingWriteSource;
use lance_index::IndexCriteria;
use lance_io::object_store::{
    LanceNamespaceStorageOptionsProvider, StorageOptionsAccessor, StorageOptionsProvider,
};
pub use query::AnyQuery;

use lance::io::commit::namespace_manifest::LanceNamespaceExternalManifestStore;
use lance_index::scalar::InvertedIndexParams;
use lance_index::scalar::inverted::query::collect_query_tokens;
use lance_namespace::LanceNamespace;
use lance_namespace::error::NamespaceError;
use lance_namespace::models::DescribeTableRequest;
use lance_table::format::{BasePath, Manifest};
use lance_table::io::commit::ManifestNamingScheme;
use lance_table::io::commit::external_manifest::ExternalManifestCommitHandler;
use serde::{Deserialize, Serialize};
pub type TableOverrides = serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::format;
use std::path::Path;
use std::sync::Arc;

use crate::connection::{
    BaseScopedOnlyStorageOptionsProvider, LayeredStorageOptionsProvider,
    NamespaceClientPushdownOperation,
};

use crate::DistanceType;
use crate::blob::BlobRangeRequest;
use crate::data::scannable::{PeekedScannable, Scannable, estimate_write_partitions};
use crate::database::Database;
use crate::database::read_freshness::TableFreshness;
use crate::docs::DocLink;
use crate::embeddings::{EmbeddingDefinition, EmbeddingRegistry, MemoryRegistry};
use crate::error::{Error, Result};
use crate::function::FunctionErrorsRequest;
use crate::index::IndexStatistics;
use crate::index::{Index, IndexBuilder};
use crate::index::{IndexConfig, IndexStatisticsImpl, IndexType};
use crate::job::Job;
use crate::query::{IntoQueryVector, Query, QueryExecutionOptions, TakeQuery, VectorQuery};
use crate::table::datafusion::insert::InsertExec;
use crate::utils::{
    PatchReadParam, PatchStoreParam, PatchWriteParam, public_fts_field_path_by_id,
    resolve_arrow_field_path,
};

use self::dataset::DatasetConsistencyWrapper;
use self::merge::MergeInsertBuilder;

pub mod add_columns;
mod add_data;
pub mod checkpoint;
pub mod cherry_pick;
pub mod computed_columns;
mod create_index;
pub mod datafusion;
pub(crate) mod dataset;
pub mod delete;
pub mod delta;
pub mod freshness;
pub mod function_column_status;
pub mod merge;
mod namespace_pushdown;
pub mod optimize;
mod staged_write;
pub use optimize::CompactionResult;
mod cleanup;
pub use cleanup::{CleanupOptions, CleanupPlan, CleanupResult};
mod prewarm;
pub use prewarm::{PrewarmDataOptions, PrewarmDataPlan, PrewarmDataResult, PrewarmPruningSummary};
pub(crate) mod primary_key;
pub mod query;
pub mod refresh;
pub mod rte_stats;
pub mod schema_evolution;
pub mod update;
pub mod write_progress;
use crate::index::waiter::wait_for_index;
pub use add_columns::AddColumnsBuilder;
#[cfg(feature = "remote")]
pub(crate) use add_data::PreprocessingOutput;
pub use add_data::{AddDataBuilder, AddDataMode, AddResult, NaNVectorBehavior};
pub use cherry_pick::{
    BranchDiff, CherryPickError, CherryPickErrorCode, CherryPickPreview, CherryPickResult,
    CherryPickStatus, ColumnChange, ColumnSummary, IndexSummary, RowCountSummary,
};
pub use chrono::Duration;
pub use computed_columns::{
    ComputedColumn, ComputedColumnKind, computed_column_from_field, computed_columns,
};
pub use delete::DeleteResult;
pub use delta::{DeltaRef, TableDelta};
pub use function_column_status::{
    FunctionColumnAutoRefreshBlockedReason, FunctionColumnAutoRefreshState,
    FunctionColumnAutoRefreshStatus, FunctionColumnLastRefreshJob, FunctionColumnStatus,
    FunctionColumnVersionStatus,
};
use futures::future::join_all;
pub use lance::dataset::refs::{BranchContents, Ref, TagContents, Tags as LanceTags};
pub use lance::dataset::scanner::DatasetRecordBatchStream;
pub use lance_index::optimize::OptimizeOptions;
pub use optimize::{
    CompactionMode, CompactionOptions, CompactionOverrides, IndexRemapMode, OptimizeAction,
    OptimizeStats,
};
pub use refresh::{
    FunctionRefreshPlanningConfig, FunctionRefreshPodResources, FunctionWorkerResourceBudget,
    RefreshColumnOptions, RefreshColumnResult,
};
pub use rte_stats::{MemtableStats, RTEStats, SsTableStats, TableShardStats};
pub use schema_evolution::{
    AddColumnsResult, AlterColumnsResult, DropColumnsResult, FieldMetadataUpdate,
    UpdateFieldMetadataResult,
};
use serde_with::skip_serializing_none;
#[doc(hidden)]
pub use staged_write::StagedWriteId;
pub use staged_write::{StagedAddBuilder, StagedWrite};
pub use update::{UpdateBuilder, UpdateResult};

/// Walk a boxed error chain to find the innermost `NamespaceError`.
///
/// Callers like `DatasetBuilder::from_namespace` re-wrap their inner namespace error
/// inside a fresh `lance::Error::Namespace`, so a single downcast at the top level
/// won't find it. This walks `.source()` to unwrap arbitrarily nested layers.
fn find_namespace_error<'a>(
    err: &'a (dyn std::error::Error + 'static),
) -> Option<&'a NamespaceError> {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = current {
        if let Some(ns_err) = e.downcast_ref::<NamespaceError>() {
            return Some(ns_err);
        }
        current = e.source();
    }
    None
}

/// Map a `lance::Error` coming from a `lance-namespace` call into a `lancedb::Error`,
/// preserving the fine-grained namespace error code (e.g. `TableNotFound`,
/// `TableAlreadyExists`). Errors that aren't recognized namespace error variants fall
/// through to a generic runtime error rather than `TableNotFound`/`TableAlreadyExists`.
pub(crate) fn map_namespace_lance_error(err: lance::Error, table_name: &str) -> Error {
    if let Some(code) = find_namespace_error(&err).map(NamespaceError::code) {
        match code {
            lance_namespace::error::ErrorCode::TableNotFound => {
                return Error::TableNotFound {
                    name: table_name.to_string(),
                    source: Box::new(err),
                };
            }
            lance_namespace::error::ErrorCode::TableAlreadyExists => {
                return Error::TableAlreadyExists {
                    name: table_name.to_string(),
                };
            }
            _ => {}
        }
    }
    match err {
        lance::Error::Namespace { source, .. } => Error::Runtime {
            message: format!("Namespace error: {}", source),
        },
        other => other.into(),
    }
}

/// Defines the type of column
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ColumnKind {
    /// Columns populated by data from the user (this is the most common case)
    Physical,
    /// Columns populated by applying an embedding function to the input
    Embedding(EmbeddingDefinition),
}

/// Defines a column in a table
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnDefinition {
    /// The source of the column data
    pub kind: ColumnKind,
}

#[derive(Debug, Clone)]
pub struct TableDefinition {
    pub column_definitions: Vec<ColumnDefinition>,
    pub schema: SchemaRef,
}

impl TableDefinition {
    pub fn new(schema: SchemaRef, column_definitions: Vec<ColumnDefinition>) -> Self {
        Self {
            column_definitions,
            schema,
        }
    }

    pub fn new_from_schema(schema: SchemaRef) -> Self {
        let column_definitions = schema
            .fields()
            .iter()
            .map(|_| ColumnDefinition {
                kind: ColumnKind::Physical,
            })
            .collect();
        Self::new(schema, column_definitions)
    }

    pub fn try_from_rich_schema(schema: SchemaRef) -> Result<Self> {
        let column_definitions = schema.metadata.get("lancedb::column_definitions");
        if let Some(column_definitions) = column_definitions {
            let column_definitions: Vec<ColumnDefinition> =
                serde_json::from_str(column_definitions).map_err(|e| Error::Runtime {
                    message: format!("Failed to deserialize column definitions: {}", e),
                })?;
            Ok(Self::new(schema, column_definitions))
        } else {
            let column_definitions = schema
                .fields()
                .iter()
                .map(|_| ColumnDefinition {
                    kind: ColumnKind::Physical,
                })
                .collect();
            Ok(Self::new(schema, column_definitions))
        }
    }

    pub fn into_rich_schema(self) -> SchemaRef {
        // We have full control over the structure of column definitions.  This should
        // not fail, except for a bug
        let lancedb_metadata = serde_json::to_string(&self.column_definitions).unwrap();
        let mut schema_with_metadata = (*self.schema).clone();
        schema_with_metadata
            .metadata
            .insert("lancedb::column_definitions".to_string(), lancedb_metadata);
        Arc::new(schema_with_metadata)
    }
}

/// Describes what happens when a vector either contains NaN or
/// does not have enough values
#[derive(Clone, Debug, Default)]
#[allow(dead_code)] // https://github.com/lancedb/lancedb/issues/992
enum BadVectorHandling {
    /// An error is returned
    #[default]
    Error,
    /// The offending row is dropped
    Drop,
    /// The invalid/missing items are replaced by fill_value
    Fill(f32),
    /// The invalid items are replaced by NULL
    None,
}

/// Options to use when writing data
#[derive(Clone, Debug, Default)]
pub struct WriteOptions {
    // Coming soon: https://github.com/lancedb/lancedb/issues/992
    // /// What behavior to take if the data contains invalid vectors
    // pub on_bad_vectors: BadVectorHandling,
    /// Advanced parameters that can be used to customize table creation
    ///
    /// Overlapping `OpenTableBuilder` options (e.g. [AddDataBuilder::mode]) will take
    /// precedence over their counterparts in `WriteOptions` (e.g. [WriteParams::mode]).
    ///
    /// In LanceDB Enterprise, `add` returns [`Error::NotSupported`] when
    /// `max_rows_per_file`, `max_rows_per_group`, or `max_bytes_per_file` is
    /// non-default, because the remote insert protocol only transmits the write mode.
    pub lance_write_params: Option<WriteParams>,
}

/// Filters that can be used to limit the rows returned by a query
pub enum Filter {
    /// A SQL filter string
    Sql(String),
    /// A Datafusion logical expression
    Datafusion(Expr),
}

/// A predicate for filtering rows in delete operations.
///
/// Accepts either a SQL string or a DataFusion [`Expr`]. Use the [`From`]
/// implementations to convert from `&str` or `&Expr` automatically.
/// See [`Table::delete`] for usage examples.
pub enum Predicate<'a> {
    /// A SQL predicate string
    String(&'a str),
    /// A DataFusion logical expression
    Expr(&'a Expr),
}

impl<'a> From<&'a str> for Predicate<'a> {
    fn from(s: &'a str) -> Self {
        Predicate::String(s)
    }
}

impl<'a> From<&'a String> for Predicate<'a> {
    fn from(s: &'a String) -> Self {
        Predicate::String(s.as_str())
    }
}

impl<'a> From<&'a Expr> for Predicate<'a> {
    fn from(e: &'a Expr) -> Self {
        Predicate::Expr(e)
    }
}

#[async_trait]
pub trait Tags: Send + Sync {
    /// List the tags of the table.
    async fn list(&self) -> Result<HashMap<String, TagContents>>;

    /// Get the version of the table referenced by a tag.
    async fn get_version(&self, tag: &str) -> Result<u64>;

    /// Create a new tag for the given version of the table.
    async fn create(&mut self, tag: &str, version: u64) -> Result<()>;

    /// Delete a tag from the table.
    async fn delete(&mut self, tag: &str) -> Result<()>;

    /// Update an existing tag to point to a new version of the table.
    async fn update(&mut self, tag: &str, version: u64) -> Result<()>;
}

pub use self::merge::MergeResult;

/// Specification enabling the realtime engine (RTE), which routes
/// `merge_insert` through Lance's MemWAL LSM-style write path.
///
/// Construct via [`RTEWriteSpec::bucket`], [`RTEWriteSpec::identity`], or
/// [`RTEWriteSpec::unsharded`], then optionally chain
/// [`RTEWriteSpec::with_maintained_indexes`] (indexes the RTE keeps up to
/// date) and [`RTEWriteSpec::with_writer_config_defaults`] (default
/// `ShardWriter` configuration recorded in the MemWAL index).
///
/// A fresh spec maintains every index on the table, including ones created
/// after it is installed.
///
/// Install a spec with [`Table::enable_rte`] and remove it with
/// [`Table::disable_rte`]. The actual `merge_insert` dispatch
/// onto the RTE writer is a follow-up.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RTEWriteSpec {
    /// Hash-bucket sharding by a scalar column.
    ///
    /// `column` must be a non-nested column with a supported scalar type.
    /// `num_buckets` must be in `[1, 1024]`.
    /// Iceberg-compatible Murmur3-x86-32 (seed 0) is used so each row's
    /// `bucket(column, num_buckets)` value is stable across processes.
    Bucket {
        column: String,
        num_buckets: u32,
        /// Indexes the RTE maintains in-memory as rows are appended.
        ///
        /// `None` means every index the table has, including ones created
        /// later. `Some([])` maintains nothing.
        maintained_indexes: Option<Vec<String>>,
        /// Default `ShardWriter` configuration recorded in the MemWAL index.
        writer_config_defaults: HashMap<String, String>,
    },
    /// Identity sharding — shard by the raw value of `column`.
    ///
    /// Use this when the data is already partitioned by `column`; each
    /// distinct value of `column` becomes its own shard.
    Identity {
        column: String,
        /// Indexes the RTE maintains in-memory as rows are appended.
        ///
        /// `None` means every index the table has, including ones created
        /// later. `Some([])` maintains nothing.
        maintained_indexes: Option<Vec<String>>,
        /// Default `ShardWriter` configuration recorded in the MemWAL index.
        writer_config_defaults: HashMap<String, String>,
    },
    /// No sharding — every `merge_insert` call writes to a single RTE shard.
    Unsharded {
        /// Indexes the RTE maintains in-memory as rows are appended.
        ///
        /// `None` means every index the table has, including ones created
        /// later. `Some([])` maintains nothing.
        maintained_indexes: Option<Vec<String>>,
        /// Default `ShardWriter` configuration recorded in the MemWAL index.
        writer_config_defaults: HashMap<String, String>,
    },
}

/// A check [`Table::enable_rte_with_precondition`] runs on the version the
/// RTE write spec is installed on.
pub type RtePrecondition = Arc<dyn Fn(&lance::Dataset) -> Result<()> + Send + Sync>;

impl RTEWriteSpec {
    /// Construct a hash-bucket sharding spec maintaining every index on the table.
    pub fn bucket(column: impl Into<String>, num_buckets: u32) -> Self {
        Self::Bucket {
            column: column.into(),
            num_buckets,
            maintained_indexes: None,
            writer_config_defaults: HashMap::new(),
        }
    }

    /// Construct an identity-sharding spec (shard by the raw value of
    /// `column`) maintaining every index on the table.
    ///
    /// `column` must be a deterministic function of the unenforced primary
    /// key: every row with a given primary key must always produce the same
    /// `column` value. RTE dedups upserts by primary key but tracks
    /// SSTables per shard, so if the same key is written with two
    /// different `column` values its versions land in different shards and a
    /// stale value can win. Typically `column` is the primary key itself, or
    /// a stable attribute of it (e.g. a tenant id).
    pub fn identity(column: impl Into<String>) -> Self {
        Self::Identity {
            column: column.into(),
            maintained_indexes: None,
            writer_config_defaults: HashMap::new(),
        }
    }

    /// Construct an unsharded spec maintaining every index on the table.
    pub fn unsharded() -> Self {
        Self::Unsharded {
            maintained_indexes: None,
            writer_config_defaults: HashMap::new(),
        }
    }

    /// Set which indexes the RTE maintains.
    ///
    /// `None` (the default) is every index on the table, re-read as the table
    /// changes, so an index created later is maintained too; one of a kind the
    /// RTE cannot mirror is skipped rather than failing the table. A list is
    /// verbatim: each name must already exist and be maintainable, and an empty
    /// list maintains nothing. The maintainable kinds are Lance's built-ins plus
    /// any added with [`NativeTable::set_mem_index_registry`].
    ///
    /// ```
    /// # use lancedb::table::RTEWriteSpec;
    /// // Every index the table has, now and later:
    /// RTEWriteSpec::unsharded().with_maintained_indexes(None);
    /// // Exactly these:
    /// RTEWriteSpec::unsharded().with_maintained_indexes(vec!["id_idx".to_string()]);
    /// // None at all:
    /// RTEWriteSpec::unsharded().with_maintained_indexes(Vec::new());
    /// ```
    pub fn with_maintained_indexes(mut self, indexes: impl Into<Option<Vec<String>>>) -> Self {
        let indexes = indexes.into();
        match &mut self {
            Self::Bucket {
                maintained_indexes, ..
            }
            | Self::Identity {
                maintained_indexes, ..
            }
            | Self::Unsharded {
                maintained_indexes, ..
            } => *maintained_indexes = indexes,
        }
        self
    }

    /// Replace the default `ShardWriter` configuration recorded in the RTE
    /// index, so every writer starts from the same defaults. Keys are
    /// `ShardWriter` config field names (`Duration` knobs use a `_ms` suffix);
    /// values are their string encodings.
    pub fn with_writer_config_defaults<I, K, V>(mut self, defaults: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let m: HashMap<String, String> = defaults
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect();
        match &mut self {
            Self::Bucket {
                writer_config_defaults,
                ..
            }
            | Self::Identity {
                writer_config_defaults,
                ..
            }
            | Self::Unsharded {
                writer_config_defaults,
                ..
            } => *writer_config_defaults = m,
        }
        self
    }

    /// Borrow the list of index names this spec asks RTE to maintain, or
    /// `None` when it asks for every index on the table.
    pub fn maintained_indexes(&self) -> Option<&[String]> {
        match self {
            Self::Bucket {
                maintained_indexes, ..
            }
            | Self::Identity {
                maintained_indexes, ..
            }
            | Self::Unsharded {
                maintained_indexes, ..
            } => maintained_indexes.as_deref(),
        }
    }

    /// Borrow the default `ShardWriter` configuration recorded by this spec.
    pub fn writer_config_defaults(&self) -> &HashMap<String, String> {
        match self {
            Self::Bucket {
                writer_config_defaults,
                ..
            }
            | Self::Identity {
                writer_config_defaults,
                ..
            }
            | Self::Unsharded {
                writer_config_defaults,
                ..
            } => writer_config_defaults,
        }
    }
}

/// A token produced by the tokenizer configured on a full-text search index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FtsToken {
    /// The token text after the index tokenizer has applied its filters.
    pub text: String,
    /// The token position used by full-text query matching.
    pub position: u32,
}

/// Tokenize a full-text search query using an explicit FTS tokenizer configuration.
///
/// This does not require a table or FTS index. Use
/// [`crate::index::scalar::FtsIndexBuilder`] to supply the same tokenizer
/// options used when creating an FTS index.
/// The first use of a supported Jieba or Lindera tokenizer installs its default
/// dictionary. Set `LANCE_LANGUAGE_MODEL_HOME` to use your own model files.
pub fn tokenize(query: &str, params: &InvertedIndexParams) -> Result<Vec<FtsToken>> {
    if let Some(model) = crate::index::tokenizer_model::Model::for_params(params)? {
        model.ensure()?;
    }
    tokenize_with_params(query, params)
}

fn tokenize_with_params(query: &str, params: &InvertedIndexParams) -> Result<Vec<FtsToken>> {
    let mut tokenizer = params.build().map_err(|err| Error::InvalidInput {
        message: format!("Failed to build tokenizer: {}", err),
    })?;
    let tokens = collect_query_tokens(query, &mut tokenizer);
    Ok((0..tokens.len())
        .map(|idx| FtsToken {
            text: tokens.get_token(idx).to_string(),
            position: tokens.position(idx),
        })
        .collect())
}

fn version_as_of(versions: Vec<Version>, timestamp: DateTime<Utc>) -> Result<u64> {
    versions
        .into_iter()
        .filter(|v| v.timestamp <= timestamp)
        .map(|v| v.version)
        .max()
        .ok_or_else(|| Error::InvalidInput {
            message: format!("No table version is available at or before {timestamp}"),
        })
}

/// A trait for anything "table-like".  This is used for both native tables (which target
/// Lance datasets) and remote tables (which target LanceDB Enterprise)
///
/// This trait is still EXPERIMENTAL and subject to change in the future
#[async_trait]
pub trait BaseTable: std::fmt::Display + std::fmt::Debug + Send + Sync {
    /// Get a reference to std::any::Any
    fn as_any(&self) -> &dyn std::any::Any;
    /// Get the name of the table.
    fn name(&self) -> &str;
    /// Get the namespace of the table.
    fn namespace(&self) -> &[String];
    /// Get the id of the table
    ///
    /// This is the namespace of the table concatenated with the name
    /// separated by $
    fn id(&self) -> &str;
    /// Get the arrow [Schema] of the table.
    async fn schema(&self) -> Result<SchemaRef>;
    /// Read this table's materialized-view definition.
    #[doc(hidden)]
    async fn materialized_view_info(
        &self,
    ) -> Result<crate::materialized_view::MaterializedViewInfo> {
        let schema = self.schema().await?;
        crate::materialized_view::materialized_view_info_from_metadata(
            self.name(),
            schema.metadata(),
        )
    }
    /// Submit a materialized-view refresh.
    #[doc(hidden)]
    async fn refresh_materialized_view_async(
        &self,
        _source_version: Option<u64>,
        _full: bool,
    ) -> Result<Job<crate::materialized_view::RefreshMaterializedViewResult>> {
        Err(Error::NotSupported {
            message: DocLink::MaterializedViews
                .append_to("remote materialized-view refresh is not supported on this table type"),
        })
    }
    /// Submit an Enterprise refresh with aggregate resource caps and GPU placement.
    #[doc(hidden)]
    async fn refresh_materialized_view_async_with_options(
        &self,
        source_version: Option<u64>,
        full: bool,
        options: crate::materialized_view::RefreshMaterializedViewOptions,
    ) -> Result<Job<crate::materialized_view::RefreshMaterializedViewResult>> {
        options.validate()?;
        if !options.is_empty() {
            return Err(Error::NotSupported {
                message:
                    "this table cannot enforce materialized-view resource budgets or GPU placement"
                        .into(),
            });
        }
        self.refresh_materialized_view_async(source_version, full)
            .await
    }
    /// Create a read-only handle pinned to the table's current active revision.
    ///
    /// The returned handle is independent from later refreshes or checkouts on
    /// this handle.  This is used by bindings that must prepare client-side
    /// query state from the same revision that the query will execute against.
    #[doc(hidden)]
    async fn query_snapshot(&self) -> Result<Arc<dyn BaseTable>>;
    /// Count the number of rows in this table.
    async fn count_rows(&self, filter: Option<Filter>) -> Result<usize>;
    /// Create a physical plan for the query.
    async fn create_plan(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
    ) -> Result<Arc<dyn ExecutionPlan>>;
    /// Execute a query and return the results as a stream of RecordBatches.
    async fn query(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
    ) -> Result<DatasetRecordBatchStream>;
    /// Execute a query and publish final metadata (including cursor pagination
    /// tokens and optional `total_hits`) at clean stream EOF.
    #[doc(hidden)]
    async fn query_with_metadata(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
        fields: crate::query::MetadataRequest,
    ) -> Result<crate::query::QueryResult> {
        if query.base().pagination.is_some() {
            return Err(Error::pagination_unsupported(
                "this table does not support cursor pagination",
            ));
        }
        if fields.total_hits != crate::query::TrackTotalHits::Off {
            return Err(Error::metadata_unsupported(
                "this table does not support total_hits",
            ));
        }
        Ok(crate::query::QueryResult::from_batches(
            self.query(query, options).await?.into(),
        ))
    }
    /// Resolve the output schema of a cursor-paginated query against the snapshot
    /// pinned by its page token (or current snapshot on page 1) without executing
    /// an unpaginated scan.
    #[doc(hidden)]
    async fn paginated_output_schema(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
    ) -> Result<SchemaRef> {
        options.validate_scan_memory_bounds()?;
        options.reject_scan_memory_bounds_for(
            "LanceDB Enterprise (remote) tables; scan memory bounds apply only to local Embedded scans",
        )?;
        let _ = crate::query::validate_pagination_request(query)?;
        Err(Error::pagination_unsupported(
            "output_schema() is not supported for cursor-paginated queries on this table; \
            inspect page.schema from execute_page() or result.schema() from execute_with_metadata()",
        ))
    }
    /// Explain the plan for a query.
    async fn explain_plan(&self, query: &AnyQuery, verbose: bool) -> Result<String> {
        self.explain_plan_with_options(query, verbose, Default::default())
            .await
    }
    /// Explain the plan for a query using the given execution options.
    async fn explain_plan_with_options(
        &self,
        query: &AnyQuery,
        verbose: bool,
        options: QueryExecutionOptions,
    ) -> Result<String> {
        let plan = self.create_plan(query, options).await?;
        let display = DisplayableExecutionPlan::new(plan.as_ref());

        Ok(format!("{}", display.indent(verbose)))
    }
    async fn analyze_plan(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
    ) -> Result<String>;
    /// Whether [`BaseTable::analyze_plan`] is provided by a remote service.
    ///
    /// Client-side query wrappers use this to preserve backend metrics and
    /// distributed-analysis options instead of replacing them with a local plan.
    #[doc(hidden)]
    fn analyze_plan_is_remote(&self) -> bool {
        false
    }

    /// Add new records to the table.
    async fn add(&self, add: AddDataBuilder) -> Result<AddResult>;
    #[doc(hidden)]
    async fn begin_staged_write(&self, _mode: AddDataMode) -> Result<StagedWriteId> {
        Err(staged_write::unsupported())
    }
    #[doc(hidden)]
    async fn open_staged_write(&self, _id: &StagedWriteId) -> Result<()> {
        Err(staged_write::unsupported())
    }
    #[doc(hidden)]
    async fn staged_write_schema(&self, _id: &StagedWriteId) -> Result<SchemaRef> {
        Err(staged_write::unsupported())
    }
    #[doc(hidden)]
    async fn stage_add(
        &self,
        _id: &StagedWriteId,
        _add: AddDataBuilder,
        _key: uuid::Uuid,
    ) -> Result<()> {
        Err(staged_write::unsupported())
    }
    #[doc(hidden)]
    async fn commit_staged_write(&self, _id: &StagedWriteId) -> Result<AddResult> {
        Err(staged_write::unsupported())
    }
    #[doc(hidden)]
    async fn abort_staged_write(&self, _id: &StagedWriteId) -> Result<()> {
        Err(staged_write::unsupported())
    }
    /// Delete rows from the table matching the given [`Predicate`].
    async fn delete(&self, predicate: Predicate<'_>) -> Result<DeleteResult>;
    /// Update rows in the table.
    async fn update(&self, update: UpdateBuilder) -> Result<UpdateResult>;
    /// Create an index on the provided column(s).
    async fn create_index(&self, index: IndexBuilder) -> Result<()>;

    /// Starts index creation, returning a handle to the resulting job.
    async fn create_index_async(&self, index: IndexBuilder) -> Result<Job>;
    /// List the indices on the table.
    async fn list_indices(&self) -> Result<Vec<IndexConfig>>;
    /// Drop an index from the table.
    async fn drop_index(&self, name: &str) -> Result<()>;
    /// Prewarm an index in the table.
    async fn prewarm_index(&self, name: &str) -> Result<()>;
    /// Prewarm data for the table.
    ///
    /// Currently only supported in LanceDB Enterprise.
    /// If `columns` is `None`, all columns are prewarmed.
    async fn prewarm_data(&self, columns: Option<Vec<String>>) -> Result<()>;

    /// Submit a data-cache prewarm and return its durable job handle.
    async fn prewarm_data_async(
        &self,
        _options: PrewarmDataOptions,
    ) -> Result<Job<PrewarmDataResult>> {
        Err(Error::NotSupported {
            message: "data prewarm jobs are only supported on remote tables".into(),
        })
    }
    /// Preview data-cache prewarm without submitting a warming job.
    async fn explain_prewarm_data(&self, _options: PrewarmDataOptions) -> Result<PrewarmDataPlan> {
        Err(Error::NotSupported {
            message: "data prewarm previews are only supported on remote tables".into(),
        })
    }

    /// Get statistics about the index.
    async fn index_stats(&self, index_name: &str) -> Result<Option<IndexStatistics>>;
    /// Merge insert new records into the table.
    async fn merge_insert(
        &self,
        params: MergeInsertBuilder,
        new_data: Box<dyn Scannable>,
    ) -> Result<MergeResult>;
    /// Set the unenforced primary key for the table to a single column.
    ///
    /// "Unenforced" means LanceDB does not check uniqueness on writes; the
    /// column is recorded in the schema as the primary key for use by
    /// features such as `merge_insert`. Only single-column primary keys are
    /// supported, and the key cannot be changed once set.
    ///
    /// The default implementation returns `NotSupported`; table types
    /// backed by a Lance dataset override it.
    async fn set_unenforced_primary_key(&self, _columns: &[&str]) -> Result<()> {
        Err(Error::NotSupported {
            message: "set_unenforced_primary_key is not supported on this table type".into(),
        })
    }
    /// Install an [`RTEWriteSpec`] on this table.
    ///
    /// The spec selects Lance's MemWAL LSM-style write path for future
    /// `merge_insert` calls.
    ///
    /// The default implementation returns `NotSupported`. Implementations
    /// that support the RTE write path must override this.
    async fn enable_rte(&self, _spec: RTEWriteSpec) -> Result<()> {
        Err(Error::NotSupported {
            message: "enable_rte is not supported on this table type".into(),
        })
    }
    /// Install an [`RTEWriteSpec`] if `check` passes on the version it is
    /// installed on; see [`Table::enable_rte_with_precondition`].
    ///
    /// The default implementation returns `NotSupported`.
    async fn enable_rte_with_precondition(
        &self,
        _spec: RTEWriteSpec,
        _check: RtePrecondition,
    ) -> Result<()> {
        Err(Error::NotSupported {
            message: "enable_rte_with_precondition is not supported on this table type".into(),
        })
    }
    /// Remove the [`RTEWriteSpec`] from this table.
    ///
    /// This is a no-op if no spec is currently set.
    ///
    /// The default implementation returns `NotSupported`. Implementations
    /// that support the RTE write path must override this.
    async fn disable_rte(&self) -> Result<()> {
        Err(Error::NotSupported {
            message: "disable_rte is not supported on this table type".into(),
        })
    }
    /// Read the [`RTEWriteSpec`] currently installed on this table, returning
    /// `None` when the RTE write path is not enabled.
    ///
    /// The default implementation returns `NotSupported`. Implementations that
    /// support the RTE write path must override this.
    async fn get_rte_spec(&self) -> Result<Option<RTEWriteSpec>> {
        Err(Error::NotSupported {
            message: "get_rte_spec is not supported on this table type".into(),
        })
    }
    /// Read Enterprise table overrides.
    ///
    /// The default implementation returns `NotSupported`; Enterprise remote
    /// tables override it.
    async fn get_table_overrides(&self) -> Result<TableOverrides> {
        Err(Error::NotSupported {
            message: "get_table_overrides is supported only on remote Enterprise tables".into(),
        })
    }
    /// Merge Enterprise table overrides into the currently stored object.
    ///
    /// The default implementation returns `NotSupported`; Enterprise remote
    /// tables override it.
    async fn update_table_overrides(&self, _overrides: TableOverrides) -> Result<TableOverrides> {
        Err(Error::NotSupported {
            message: "update_table_overrides is supported only on remote Enterprise tables".into(),
        })
    }
    /// Clear Enterprise table overrides.
    ///
    /// The default implementation returns `NotSupported`; Enterprise remote
    /// tables override it.
    async fn reset_table_overrides(&self) -> Result<TableOverrides> {
        Err(Error::NotSupported {
            message: "reset_table_overrides is supported only on remote Enterprise tables".into(),
        })
    }

    /// Whether a hybrid query on this table has already been told it cannot
    /// join its legs on `_rowid`.
    ///
    /// WAL-PK-FUSION: delete this and `note_hybrid_pk_fusion`.
    ///
    /// Learned, never probed: hybrid optimistically asks for `_rowid` and only
    /// an RTE table refuses, so paying a round trip up front would tax every
    /// table to discover something almost none of them need. Synchronous and
    /// free by construction — an implementation may only answer from what a
    /// previous query already learned.
    ///
    /// The default is `false`, which keeps a table type that never refuses on
    /// the `_rowid` path forever.
    fn hybrid_pk_fusion_learned(&self) -> bool {
        false
    }

    /// Record that this table refused `_rowid`, so later hybrid queries skip
    /// straight to the primary-key fusion instead of paying the refusal again.
    ///
    /// Implementations should expire this the way they expire other table
    /// metadata: a spec can be removed, after which `_rowid` works again and
    /// the only cost of being late to notice is a base-only read that is still
    /// correct.
    fn note_hybrid_pk_fusion(&self) {}

    /// Freeze every table shard's active memtable into an SSTable.
    ///
    /// The default implementation returns `NotSupported`.
    async fn flush_rte(&self) -> Result<()> {
        Err(Error::NotSupported {
            message: "flush_rte is not supported on this table type".into(),
        })
    }
    /// Trigger a background SSTable compaction pass per table shard.
    ///
    /// The default implementation returns `NotSupported`.
    async fn compact_rte(&self) -> Result<()> {
        Err(Error::NotSupported {
            message: "compact_rte is not supported on this table type".into(),
        })
    }
    /// Read live RTE state, or `None` when the RTE write path is not
    /// enabled for this table.
    ///
    /// The default implementation returns `NotSupported`.
    async fn get_rte_stats(&self, _include_sstable_rows: bool) -> Result<Option<RTEStats>> {
        Err(Error::NotSupported {
            message: "get_rte_stats is not supported on this table type".into(),
        })
    }
    /// Drain and close any cached RTE shard writers for this table.
    ///
    /// The default implementation is a no-op; table types that maintain
    /// RTE shard writers override it.
    async fn close_rte_writers(&self) -> Result<()> {
        Ok(())
    }
    /// Names of the blob v1 and v2 columns in this table, in declaration order.
    async fn blob_columns(&self) -> Result<Vec<String>> {
        Err(Error::NotSupported {
            message: "blob_columns is not supported on this table type".into(),
        })
    }
    /// Register additional storage bases for this table.
    async fn add_bases(&self, _bases: Vec<BasePath>) -> Result<()> {
        Err(Error::NotSupported {
            message: "Registering table bases is only supported in LanceDB Embedded".into(),
        })
    }

    /// List registered storage bases for the current checkout.
    async fn list_bases(&self) -> Result<Vec<BasePath>> {
        Err(Error::NotSupported {
            message: "Listing table bases is only supported in LanceDB Embedded".into(),
        })
    }

    /// Bind a remote payload reader to an identity from its producing query.
    async fn query_snapshot_with_identity(
        &self,
        _version: u64,
        _identity: &str,
    ) -> Result<Arc<dyn BaseTable>> {
        Err(Error::NotSupported {
            message: "query snapshot identities are not supported on this table type".into(),
        })
    }
    /// Materialize blob bytes for the given row ids. See [`Table::fetch_blobs`].
    async fn fetch_blobs(&self, _column: &str, _row_ids: &[u64]) -> Result<LargeBinaryArray> {
        Err(Error::NotSupported {
            message: "fetch_blobs is not supported on this table type".into(),
        })
    }
    /// Materialize blob-local ranges. See [`Table::fetch_blob_ranges`].
    async fn fetch_blob_ranges(
        &self,
        _column: &str,
        _requests: &[BlobRangeRequest],
    ) -> Result<LargeBinaryArray> {
        Err(Error::NotSupported {
            message: "fetch_blob_ranges is not supported on this table type".into(),
        })
    }
    /// Open lazy blob handles for the given row ids. See [`Table::fetch_blob_files`].
    async fn fetch_blob_files(
        &self,
        _column: &str,
        _row_ids: &[u64],
    ) -> Result<Vec<Option<BlobFile>>> {
        Err(Error::NotSupported {
            message: "fetch_blob_files is not supported on this table type".into(),
        })
    }
    /// Open lazy blob handles by row offset. See [`Table::take_blob_files`].
    async fn take_blob_files(
        &self,
        _column: &str,
        _offsets: &[u64],
    ) -> Result<Vec<Option<BlobFile>>> {
        Err(Error::NotSupported {
            message: "take_blob_files is not supported on this table type".into(),
        })
    }
    /// Open a descriptor at its pinned source version. See [`Table::open_blob_file`].
    async fn open_blob_file(&self, _descriptor: &BlobDescriptor) -> Result<BlobFile> {
        Err(Error::NotSupported {
            message: "open_blob_file is not supported on this table type".into(),
        })
    }
    /// Gets the table tag manager.
    async fn tags(&self) -> Result<Box<dyn Tags + '_>>;
    /// Optimize the dataset.
    async fn optimize(&self, action: OptimizeAction) -> Result<OptimizeStats>;
    /// Submit Enterprise version cleanup and retain its durable job and outcome.
    async fn cleanup_async(&self, _options: CleanupOptions) -> Result<Job<CleanupResult>> {
        Err(Error::NotSupported {
            message: "durable cleanup jobs are only supported on remote tables".into(),
        })
    }

    async fn explain_cleanup(&self, _options: CleanupOptions) -> Result<CleanupPlan> {
        Err(Error::NotSupported {
            message: "cleanup previews require LanceDB Enterprise".into(),
        })
    }

    /// Submit remote compaction and retain its durable job and actual outcome.
    async fn compact_async(
        &self,
        _options: optimize::CompactionOverrides,
    ) -> Result<Job<CompactionResult>> {
        Err(Error::NotSupported {
            message: "compaction jobs are only supported on remote tables".into(),
        })
    }
    /// Compact with optional fields, preserving remote policy inheritance.
    async fn compact(&self, options: optimize::CompactionOverrides) -> Result<OptimizeStats> {
        self.optimize(OptimizeAction::Compact {
            options: options.into_options(),
            remap_options: None,
        })
        .await
    }
    /// Add columns to the table.
    async fn add_columns(
        &self,
        transforms: NewColumnTransform,
        read_columns: Option<Vec<String>>,
    ) -> Result<AddColumnsResult>;
    /// Declare computed columns, each defined by a SQL expression.
    ///
    /// Where the declaration is planned depends on the backend: a LanceDB Embedded
    /// table validates and types the expression itself, while a LanceDB Enterprise
    /// table sends the expression for the server to plan.
    async fn add_computed_columns(
        &self,
        _columns: &[(String, String)],
        _options: computed_columns::ComputedColumnOptions,
    ) -> Result<AddColumnsResult> {
        Err(Error::NotSupported {
            message: "computed columns are not supported on this table type".into(),
        })
    }
    /// Declare SQL computed columns sharing one
    /// [`OUTPUT_GROUP_META_KEY`](computed_columns::OUTPUT_GROUP_META_KEY).
    async fn add_computed_output_group(
        &self,
        _columns: &[(String, String)],
        _options: computed_columns::ComputedColumnOptions,
    ) -> Result<AddColumnsResult> {
        Err(Error::NotSupported {
            message: "computed output groups are not supported on this table type".into(),
        })
    }
    /// Declare one immutable registered-Function binding.
    async fn add_function_columns(
        &self,
        _application: &crate::function::FunctionApplication,
        _output_name: Option<&str>,
        _options: computed_columns::ComputedColumnOptions,
    ) -> Result<AddColumnsResult> {
        Err(Error::NotSupported {
            message: DocLink::Functions
                .append_to("Function columns are supported only in LanceDB Enterprise"),
        })
    }
    /// Declare multiple immutable registered-Function bindings in one schema commit.
    async fn add_function_bindings(
        &self,
        _bindings: &[(crate::function::FunctionApplication, Option<String>)],
        _options: computed_columns::ComputedColumnOptions,
    ) -> Result<AddColumnsResult> {
        Err(Error::NotSupported {
            message: DocLink::Functions
                .append_to("Batch Function declarations require LanceDB Enterprise support"),
        })
    }
    /// Fill a computed column's unfilled rows and recompute those whose
    /// inputs changed.
    ///
    /// The default returns `NotSupported`; Lance-backed tables override it.
    async fn refresh_column(&self, _column: &str) -> Result<RefreshColumnResult> {
        Err(Error::NotSupported {
            message: "this operation is only supported on LanceDB Embedded".into(),
        })
    }
    /// Refresh with options. A local refresh ignores the Function batch size
    /// and GPU placement and rejects every other option.
    async fn refresh_column_with_options(
        &self,
        column: &str,
        options: RefreshColumnOptions,
    ) -> Result<RefreshColumnResult> {
        options.validate()?;
        if let Some(name) = options.enterprise_only_option() {
            return Err(Error::NotSupported {
                message: format!("{name} requires a LanceDB Enterprise refresh"),
            });
        }
        self.refresh_column(column).await
    }
    /// Fill a computed column's unfilled rows and recompute those whose
    /// inputs changed, returning a [`Job`] tracking the operation.
    async fn refresh_column_async(
        &self,
        _column: &str,
    ) -> Result<Job<crate::function::RefreshColumnResult>> {
        Err(Error::NotSupported {
            message: "this operation is only supported on LanceDB Embedded".into(),
        })
    }
    /// Start a refresh job with options.
    async fn refresh_column_async_with_options(
        &self,
        column: &str,
        options: RefreshColumnOptions,
    ) -> Result<Job<crate::function::RefreshColumnResult>> {
        options.validate()?;
        if let Some(name) = options.enterprise_only_option() {
            return Err(Error::NotSupported {
                message: format!("{name} requires a LanceDB Enterprise refresh"),
            });
        }
        self.refresh_column_async(column).await
    }
    /// Resume a failed Function refresh on this table and branch.
    async fn resume_refresh(
        &self,
        _job_id: &str,
    ) -> Result<Job<crate::function::RefreshColumnResult>> {
        Err(Error::NotSupported {
            message: "resuming a Function refresh requires LanceDB Enterprise".into(),
        })
    }
    /// The per-row errors Function refreshes recorded on this table; see
    /// [`Table::function_errors`]. The default returns `NotSupported`.
    async fn function_errors(
        &self,
        _request: &crate::function::FunctionErrorsRequest,
    ) -> Result<crate::function::FunctionErrors> {
        Err(Error::NotSupported {
            message: DocLink::FunctionErrors
                .append_to("per-row Function errors are recorded only in LanceDB Enterprise"),
        })
    }
    /// Change the quarantine state of current failed rows.
    async fn quarantine_function_errors(
        &self,
        _column: &str,
        _options: &crate::function::FunctionQuarantineOptions,
    ) -> Result<u64> {
        Err(Error::NotSupported {
            message: "Function quarantine requires LanceDB Enterprise".into(),
        })
    }

    /// Read per-row producing Function versions from LanceDB Enterprise.
    async fn function_provenance(
        &self,
        _column: &str,
        _options: &crate::function::FunctionProvenanceOptions,
    ) -> Result<crate::function::FunctionProvenance> {
        Err(Error::NotSupported {
            message: "Function provenance requires LanceDB Enterprise".into(),
        })
    }

    /// Exact four-way freshness status for Function-backed output columns.
    ///
    /// `column` filters to one user-visible output; `None` returns every
    /// Function output. The default returns `NotSupported`.
    async fn function_column_statuses(
        &self,
        _column: Option<&str>,
    ) -> Result<Vec<FunctionColumnStatus>> {
        Err(Error::NotSupported {
            message: DocLink::Functions
                .append_to("exact Function column status is supported only in LanceDB Enterprise"),
        })
    }
    /// Alter columns in the table.
    async fn alter_columns(&self, alterations: &[ColumnAlteration]) -> Result<AlterColumnsResult>;
    /// Drop columns from the table.
    async fn drop_columns(&self, columns: &[&str]) -> Result<DropColumnsResult>;
    /// Get the version of the table.
    async fn version(&self) -> Result<u64>;
    /// Compare two persisted versions on this table's current branch.
    ///
    /// The default implementation returns [`Error::NotSupported`]; table types
    /// without a local Lance dataset, such as remote tables, cannot stream row
    /// changes.
    async fn delta(
        &self,
        _from_version: DeltaRef,
        _to_version: Option<DeltaRef>,
    ) -> Result<TableDelta> {
        Err(Error::NotSupported {
            message: "table.delta is only supported on LanceDB Embedded tables".into(),
        })
    }
    /// Return a new table handle pinned to the exact revision currently visible.
    async fn checkout_current(&self) -> Result<Arc<dyn BaseTable>> {
        Err(Error::NotSupported {
            message: "checkout_current is not supported on this table type".into(),
        })
    }
    /// Checkout a specific version of the table.
    async fn checkout(&self, version: u64) -> Result<()>;
    /// Checkout the highest retained version whose backend-reported commit time is at
    /// or before the timestamp.
    /// Backends with a mutable branch must resolve and pin on the same branch.
    async fn checkout_as_of(&self, timestamp: DateTime<Utc>) -> Result<()> {
        let version = version_as_of(self.list_versions().await?, timestamp)?;
        self.checkout(version).await
    }
    /// Checkout a table version referenced by a tag.
    /// Tags provide a human-readable way to reference specific versions of the table.
    async fn checkout_tag(&self, tag: &str) -> Result<()>;
    /// Checkout the latest version of the table.
    async fn checkout_latest(&self) -> Result<()>;
    /// Advance a latest handle to the current snapshot before a polling read.
    ///
    /// Pinned version, tag, and snapshot handles must remain unchanged. This
    /// lets a freshness wait observe publications that arrive after it starts
    /// without changing an explicit time-travel selection.
    #[doc(hidden)]
    async fn checkout_latest_if_latest(&self) -> Result<()> {
        Ok(())
    }
    /// Return an independent handle pinned to the version currently selected.
    ///
    /// Backends that can advance between requests should override this for
    /// multi-request operations that need snapshot consistency. Backends whose
    /// existing handles already provide the desired behavior return `None`.
    async fn snapshot_at_current_version(&self) -> Result<Option<Arc<dyn BaseTable>>> {
        Ok(None)
    }
    /// Whether repeated identical scans return rows in the same order.
    ///
    /// Callers that assign meaning to a row's position must order the results
    /// themselves when this is false.  Defaults to false so a table type opts in.
    fn scan_order_is_deterministic(&self) -> bool {
        false
    }
    /// Restore the table to the currently checked out version.
    async fn restore(&self) -> Result<()>;
    /// List the versions of the table.
    async fn list_versions(&self) -> Result<Vec<Version>>;
    /// Create a new branch from `from` and return a handle scoped to it.
    async fn create_branch(
        &self,
        name: &str,
        from: lance::dataset::refs::Ref,
    ) -> Result<Arc<dyn BaseTable>>;
    /// Check out an existing branch and return a handle scoped to it.
    async fn checkout_branch(&self, name: &str) -> Result<Arc<dyn BaseTable>>;
    /// Check out an existing branch at an optional version, returning a handle.
    ///
    /// `None` tracks the branch's latest; `Some(v)` pins it to that version
    /// (read-only). The default implementation composes [`Self::checkout_branch`]
    /// and [`Self::checkout`]; implementations may override it to resolve the
    /// `(branch, version)` coordinate in a single manifest read.
    async fn checkout_branch_version(
        &self,
        name: &str,
        version: Option<u64>,
    ) -> Result<Arc<dyn BaseTable>> {
        let branch = self.checkout_branch(name).await?;
        if let Some(version) = version {
            branch.checkout(version).await?;
        }
        Ok(branch)
    }
    /// List the branches of the table.
    async fn list_branches(&self) -> Result<HashMap<String, BranchContents>>;
    /// Delete a branch.
    async fn delete_branch(&self, name: &str) -> Result<()>;
    /// Diff a branch against main. Remote only.
    async fn diff_branch(&self, _from_branch: &str) -> Result<BranchDiff> {
        Err(Error::NotSupported {
            message: DocLink::BranchDiff
                .append_to("Branch diffs are only supported on Enterprise tables."),
        })
    }
    /// Cherry-pick a branch onto main, or dry-run. Remote only.
    /// HTTP 409 still returns [`Ok`] with [`CherryPickStatus::Failed`].
    async fn cherry_pick(&self, _from_branch: &str, _dry_run: bool) -> Result<CherryPickResult> {
        Err(Error::NotSupported {
            message: DocLink::BranchCherryPick
                .append_to("Cherry-picking branches is only supported on Enterprise tables."),
        })
    }
    /// The branch of the visible snapshot, or `None` for `main`.
    /// During Embedded tag time travel this can differ from the original branch
    /// that `checkout_latest` returns to.
    fn current_branch(&self) -> Option<String>;
    /// Get the table definition.
    async fn table_definition(&self) -> Result<TableDefinition>;
    /// Get the table URI (storage location)
    async fn uri(&self) -> Result<String>;
    /// Get the storage options used when opening this table, if any.
    #[deprecated(since = "0.25.0", note = "Use initial_storage_options() instead")]
    async fn storage_options(&self) -> Option<HashMap<String, String>>;
    /// Get the initial storage options that were passed in when opening this table.
    ///
    /// For dynamically refreshed options (e.g., credential vending), use [`Self::latest_storage_options`].
    async fn initial_storage_options(&self) -> Option<HashMap<String, String>>;
    /// Get the latest storage options, refreshing from provider if configured.
    ///
    /// Returns `Ok(Some(options))` if storage options are available (static or refreshed),
    /// `Ok(None)` if no storage options were configured, or `Err(...)` if refresh failed.
    async fn latest_storage_options(&self) -> Result<Option<HashMap<String, String>>>;
    /// Get explicit static per-base storage options currently bound on this handle.
    ///
    /// Non-exportable Rust-only object store wrappers or dynamic credential
    /// providers on a base binding are not serialized into the returned map.
    async fn base_storage_options(&self) -> Result<HashMap<String, HashMap<String, String>>> {
        Ok(HashMap::new())
    }
    /// Return the authoritative `(base_id -> base_path)` mapping from the current manifest.
    #[doc(hidden)]
    async fn manifest_base_paths(&self) -> Result<HashMap<u32, String>> {
        Ok(HashMap::new())
    }
    /// Poll until the columns are fully indexed. Will return Error::Timeout if the columns
    /// are not fully indexed within the timeout.
    async fn wait_for_index(
        &self,
        index_names: &[&str],
        timeout: std::time::Duration,
    ) -> Result<()>;
    /// Get statistics on the table
    async fn stats(&self) -> Result<TableStatistics>;
    /// Create an ExecutionPlan for inserting data into the table.
    ///
    /// This is used by the DataFusion TableProvider implementation to support
    /// INSERT INTO statements.
    async fn create_insert_exec(
        &self,
        _input: Arc<dyn datafusion_physical_plan::ExecutionPlan>,
        _write_params: WriteParams,
    ) -> Result<Arc<dyn datafusion_physical_plan::ExecutionPlan>> {
        Err(Error::NotSupported {
            message: "create_insert_exec not implemented".to_string(),
        })
    }
    /// Update per-field metadata. Merges into existing metadata by default;
    /// [`FieldMetadataUpdate::remove`] deletes a key and
    /// [`FieldMetadataUpdate::replace`] swaps the field's whole map.
    ///
    /// The default returns `NotSupported`; Lance-backed and LanceDB Enterprise tables override it.
    async fn update_field_metadata(
        &self,
        _updates: &[FieldMetadataUpdate],
    ) -> Result<UpdateFieldMetadataResult> {
        Err(Error::NotSupported {
            message: "update_field_metadata is not supported on this table type".into(),
        })
    }
}

/// A Table is a collection of strong typed Rows.
///
/// The type of the each row is defined in Apache Arrow [Schema].
#[derive(Clone, Debug)]
pub struct Table {
    inner: Arc<dyn BaseTable>,
    database: Option<Arc<dyn Database>>,
    embedding_registry: Arc<dyn EmbeddingRegistry>,
    source_collect_threshold_bytes: usize,
}

#[cfg(all(test, feature = "remote"))]
mod test_utils {
    use super::*;

    impl Table {
        pub fn new_with_handler<T>(
            name: impl Into<String>,
            handler: impl Fn(reqwest::Request) -> http::Response<T> + Clone + Send + Sync + 'static,
        ) -> Self
        where
            T: Into<reqwest::Body>,
        {
            let inner = Arc::new(crate::remote::table::RemoteTable::new_mock(
                name.into(),
                handler.clone(),
                None,
            ));
            let database = Arc::new(crate::remote::db::RemoteDatabase::new_mock(handler));
            Self {
                inner,
                database: Some(database),
                // Registry is unused.
                embedding_registry: Arc::new(MemoryRegistry::new()),
                source_collect_threshold_bytes:
                    crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
            }
        }

        pub fn new_with_handler_and_interval<T>(
            name: impl Into<String>,
            handler: impl Fn(reqwest::Request) -> http::Response<T> + Clone + Send + Sync + 'static,
            read_consistency_interval: Option<std::time::Duration>,
        ) -> Self
        where
            T: Into<reqwest::Body>,
        {
            let inner = Arc::new(
                crate::remote::table::RemoteTable::new_mock_with_consistency_interval(
                    name.into(),
                    handler.clone(),
                    read_consistency_interval,
                ),
            );
            let database = Arc::new(crate::remote::db::RemoteDatabase::new_mock(handler));
            Self {
                inner,
                database: Some(database),
                // Registry is unused.
                embedding_registry: Arc::new(MemoryRegistry::new()),
                source_collect_threshold_bytes:
                    crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
            }
        }

        pub fn new_with_handler_version<T>(
            name: impl Into<String>,
            version: semver::Version,
            handler: impl Fn(reqwest::Request) -> http::Response<T> + Clone + Send + Sync + 'static,
        ) -> Self
        where
            T: Into<reqwest::Body>,
        {
            let inner = Arc::new(crate::remote::table::RemoteTable::new_mock(
                name.into(),
                handler.clone(),
                Some(version),
            ));
            let database = Arc::new(crate::remote::db::RemoteDatabase::new_mock(handler));
            Self {
                inner,
                database: Some(database),
                // Registry is unused.
                embedding_registry: Arc::new(MemoryRegistry::new()),
                source_collect_threshold_bytes:
                    crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
            }
        }

        pub fn new_with_handler_and_config<T>(
            name: impl Into<String>,
            handler: impl Fn(reqwest::Request) -> http::Response<T> + Clone + Send + Sync + 'static,
            config: crate::remote::ClientConfig,
        ) -> Self
        where
            T: Into<reqwest::Body>,
        {
            let inner = Arc::new(crate::remote::table::RemoteTable::new_mock_with_config(
                name.into(),
                handler.clone(),
                config.clone(),
            ));
            let database = Arc::new(crate::remote::db::RemoteDatabase::new_mock_with_config(
                handler, config,
            ));
            Self {
                inner,
                database: Some(database),
                // Registry is unused.
                embedding_registry: Arc::new(MemoryRegistry::new()),
                source_collect_threshold_bytes:
                    crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
            }
        }

        pub fn new_with_handler_version_and_config<T>(
            name: impl Into<String>,
            version: semver::Version,
            handler: impl Fn(reqwest::Request) -> http::Response<T> + Clone + Send + Sync + 'static,
            config: crate::remote::ClientConfig,
        ) -> Self
        where
            T: Into<reqwest::Body>,
        {
            let inner = Arc::new(
                crate::remote::table::RemoteTable::new_mock_with_version_and_config(
                    name.into(),
                    handler.clone(),
                    Some(version),
                    config.clone(),
                ),
            );
            let database = Arc::new(crate::remote::db::RemoteDatabase::new_mock_with_config(
                handler, config,
            ));
            Self {
                inner,
                database: Some(database),
                // Registry is unused.
                embedding_registry: Arc::new(MemoryRegistry::new()),
                source_collect_threshold_bytes:
                    crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
            }
        }
    }
}

impl std::fmt::Display for Table {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.inner)
    }
}

impl From<Arc<dyn BaseTable>> for Table {
    fn from(inner: Arc<dyn BaseTable>) -> Self {
        Self {
            inner,
            database: None,
            embedding_registry: Arc::new(MemoryRegistry::new()),
            source_collect_threshold_bytes:
                crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
        }
    }
}

impl Table {
    pub fn new(inner: Arc<dyn BaseTable>, database: Arc<dyn Database>) -> Self {
        Self {
            inner,
            database: Some(database),
            embedding_registry: Arc::new(MemoryRegistry::new()),
            source_collect_threshold_bytes:
                crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
        }
    }

    pub fn base_table(&self) -> &Arc<dyn BaseTable> {
        &self.inner
    }

    pub fn database(&self) -> &Arc<dyn Database> {
        self.database.as_ref().unwrap()
    }

    /// The database this handle was opened through, when it was.
    pub fn database_opt(&self) -> Option<&Arc<dyn Database>> {
        self.database.as_ref()
    }

    pub fn embedding_registry(&self) -> &Arc<dyn EmbeddingRegistry> {
        &self.embedding_registry
    }

    pub(crate) fn new_with_embedding_registry(
        inner: Arc<dyn BaseTable>,
        database: Arc<dyn Database>,
        embedding_registry: Arc<dyn EmbeddingRegistry>,
    ) -> Self {
        Self {
            inner,
            database: Some(database),
            embedding_registry,
            source_collect_threshold_bytes:
                crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
        }
    }

    pub(crate) fn with_source_collect_threshold_bytes(mut self, bytes: usize) -> Self {
        self.source_collect_threshold_bytes = bytes;
        self
    }

    /// The default non-rescannable merge source collection threshold in bytes for this table.
    pub fn source_collect_threshold_bytes(&self) -> usize {
        self.source_collect_threshold_bytes
    }

    /// Cast as [`NativeTable`], or return None it if is not a [`NativeTable`].
    ///
    /// Warning: This function will be removed soon (features exclusive to NativeTable
    ///          will be added to Table)
    pub fn as_native(&self) -> Option<&NativeTable> {
        self.inner.as_native()
    }

    /// Get the name of the table.
    pub fn name(&self) -> &str {
        self.inner.name()
    }

    /// Get the namespace of the table.
    pub fn namespace(&self) -> &[String] {
        self.inner.namespace()
    }

    /// Get the ID of the table (namespace + name joined by '$').
    pub fn id(&self) -> &str {
        self.inner.id()
    }

    /// Get the dataset of the table if it is a native table
    ///
    /// Returns None otherwise
    pub fn dataset(&self) -> Option<&dataset::DatasetConsistencyWrapper> {
        self.inner.as_native().map(|t| &t.dataset)
    }

    /// Get the arrow [Schema] of the table.
    pub async fn schema(&self) -> Result<SchemaRef> {
        self.inner.schema().await
    }

    /// Create a read-only handle pinned to the current active revision.
    #[doc(hidden)]
    pub async fn query_snapshot(&self) -> Result<Self> {
        Ok(Self {
            inner: self.inner.query_snapshot().await?,
            database: self.database.clone(),
            embedding_registry: self.embedding_registry.clone(),
            source_collect_threshold_bytes: self.source_collect_threshold_bytes,
        })
    }

    /// Create an independent remote handle constrained by a query response.
    #[doc(hidden)]
    pub async fn query_snapshot_with_identity(&self, version: u64, identity: &str) -> Result<Self> {
        Ok(Self {
            inner: self
                .inner
                .query_snapshot_with_identity(version, identity)
                .await?,
            database: self.database.clone(),
            embedding_registry: self.embedding_registry.clone(),
            source_collect_threshold_bytes: self.source_collect_threshold_bytes,
        })
    }

    /// Count the number of rows in this dataset.
    ///
    /// # Arguments
    ///
    /// * `filter` if present, only count rows matching the filter
    pub async fn count_rows(&self, filter: Option<String>) -> Result<usize> {
        let filter = filter
            .map(|predicate| crate::expr::canonicalize_sql_predicate(&predicate).map(Filter::Sql))
            .transpose()?;
        self.inner.count_rows(filter).await
    }

    /// Names of the row-addressable blob v1 and v2 columns, in declaration order.
    ///
    /// Blobs nested in structs use dotted paths (e.g. `info.blob`). Blobs
    /// inside lists are omitted because row ids cannot identify their elements.
    /// Returns [`Error::NotSupported`] on table types without blob support.
    pub async fn blob_columns(&self) -> Result<Vec<String>> {
        self.inner.blob_columns().await
    }

    /// Register additional storage bases on the latest version of an Embedded table.
    ///
    /// Use a non-root base to register a prefix for external blob URIs. Each
    /// base must have a nonempty path. Lance assigns an ID when the input
    /// base's ID is zero. Passing no bases is a no-op on an Embedded table.
    ///
    /// ```
    /// # use lancedb::{BasePath, Result, Table};
    /// # async fn register(table: &Table) -> Result<()> {
    /// let base = BasePath::new(0, "s3://bucket/media/".into(), None, false);
    /// table.add_bases(vec![base]).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn add_bases(&self, bases: Vec<BasePath>) -> Result<()> {
        self.inner.add_bases(bases).await
    }

    /// List the storage bases registered in the current checkout of an Embedded table.
    ///
    /// The result includes the IDs stored in the current version's manifest.
    /// Ordering is unspecified.
    ///
    /// ```
    /// # use lancedb::{Result, Table};
    /// # async fn list(table: &Table) -> Result<()> {
    /// for base in table.list_bases().await? {
    ///     println!("{}: {}", base.id, base.path);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn list_bases(&self) -> Result<Vec<BasePath>> {
        self.inner.list_bases().await
    }

    /// Materialize blob bytes for the given row ids.
    ///
    /// Native tables support both legacy blob v1 and blob v2 columns.
    /// Output matches `row_ids` in length and order. Null blobs are null;
    /// valid empty blobs contain empty byte strings. LanceDB Enterprise limits individual
    /// requests to 1024 row ids and 64 MiB of blob bytes; the client
    /// splits requests and reads a single larger blob through the Range route.
    /// This method still materializes all bytes in memory, so prefer
    /// [`Self::fetch_blob_files`] for large selections.
    ///
    /// `_rowid` values stay valid after compaction when the table has stable
    /// row ids. One missing or deleted row id rejects the whole request; no
    /// partial results are returned.
    ///
    /// ```
    /// use arrow_array::UInt64Array;
    /// use futures::TryStreamExt;
    /// use lancedb::query::{ExecutableQuery, QueryBase};
    ///
    /// # use lancedb::Table;
    /// # async fn materialize(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let mut stream = table.query().with_row_id().limit(10).execute().await?;
    /// while let Some(batch) = stream.try_next().await? {
    ///     let row_ids = batch
    ///         .column_by_name("_rowid")
    ///         .unwrap()
    ///         .as_any()
    ///         .downcast_ref::<UInt64Array>()
    ///         .unwrap();
    ///     let images = table.fetch_blobs("image", row_ids.values()).await?;
    ///     let _ = images;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// On LanceDB Enterprise clusters that enable direct Blob reads, eligible
    /// Blob V2 values of at least 32 MiB may use short-lived object-store URLs.
    /// Smaller values go through LanceDB. Direct reads also require
    /// network access to the object store, including endpoint routing, DNS,
    /// TLS trust, and egress rules.
    /// Blobs inside lists cannot be fetched by row id. Returns
    /// [`Error::InvalidInput`] for those paths, when the column does not exist,
    /// or when it is not a blob column. Returns [`Error::NotSupported`] on
    /// table types without blob support.
    pub async fn fetch_blobs(
        &self,
        column: impl AsRef<str>,
        row_ids: &[u64],
    ) -> Result<LargeBinaryArray> {
        self.inner.fetch_blobs(column.as_ref(), row_ids).await
    }

    /// Materialize row-specific ranges from a blob column.
    ///
    /// Native tables support both legacy blob v1 and blob v2 columns.
    /// Each request contains a row id and a blob-local offset and length.
    /// Requests may be duplicated or reordered, including multiple
    /// ranges for the same blob. The output has the same length and order as
    /// the requests. Null blobs produce null output slots; empty ranges on
    /// non-null blobs produce empty byte strings.
    /// LanceDB Enterprise uses the batched endpoint when the server advertises
    /// support, splitting calls at 1024 ranges and 64 MiB of requested bytes.
    /// Individual larger ranges are partitioned and reassembled into one result.
    /// Older servers use descriptor queries and [`Self::fetch_blob_files`] range
    /// reads. Both protocols read one exact branch and version without changing
    /// this handle's checkout. The final materialized output still occupies memory.
    /// Errors from an advertised endpoint propagate without switching protocols.
    ///
    /// `_rowid` values stay valid after compaction when the table has stable
    /// row ids. One missing or deleted row id rejects the whole request; no
    /// partial results are returned.
    ///
    /// ```
    /// use lancedb::blob::BlobRangeRequest;
    ///
    /// # use lancedb::Table;
    /// # async fn read_ranges(table: &Table, row_id: u64) -> Result<(), Box<dyn std::error::Error>> {
    /// let ranges = table
    ///     .fetch_blob_ranges(
    ///         "image",
    ///         [
    ///             BlobRangeRequest::new(row_id, 0, 1024),
    ///             BlobRangeRequest::new(row_id, 4096, 1024),
    ///         ],
    ///     )
    ///     .await?;
    /// # let _ = ranges;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// On LanceDB Enterprise clusters that enable direct Blob reads, eligible
    /// Blob V2 ranges of at least 32 MiB may use short-lived object-store URLs.
    /// Smaller ranges go through LanceDB. Direct reads also require
    /// network access to the object store, including endpoint routing, DNS,
    /// TLS trust, and egress rules.
    /// Returns an error when a range is invalid, a requested row id does not
    /// exist, or the column is not a blob column. Returns
    /// [`Error::NotSupported`] on table types without blob support.
    pub async fn fetch_blob_ranges(
        &self,
        column: impl AsRef<str>,
        requests: impl IntoIterator<Item = BlobRangeRequest>,
    ) -> Result<LargeBinaryArray> {
        let mut ranges = Vec::new();
        for request in requests {
            ranges.try_reserve(1).map_err(|error| Error::InvalidInput {
                message: format!("cannot allocate blob range requests: {error}"),
            })?;
            ranges.push(request);
        }
        self.inner.fetch_blob_ranges(column.as_ref(), &ranges).await
    }

    /// Open lazy [`BlobFile`] handles for the given row ids.
    ///
    /// Native tables support both legacy blob v1 and blob v2 columns.
    /// Same length and order as `row_ids`. Null rows are `None`. Bytes are not
    /// read from disk until a call to [`BlobFile::read`].
    /// Remote blob requests share a connection-wide concurrency limit. Set
    /// `ClientConfig::blob_request_concurrency` or the
    /// `LANCE_CLIENT_BLOB_REQUEST_CONCURRENCY` environment variable to tune it.
    ///
    /// On LanceDB Enterprise clusters that enable direct Blob reads, eligible
    /// Blob V2 reads of at least 32 MiB may use short-lived object-store URLs.
    /// Smaller reads go through LanceDB. Direct reads also require
    /// network access to the object store, including endpoint routing, DNS,
    /// TLS trust, and egress rules.
    /// `_rowid` values stay valid after compaction when the table has stable
    /// row ids. One missing or deleted row id rejects the whole request; no
    /// partial handles are returned.
    ///
    /// ```
    /// # use lancedb::Table;
    /// # async fn lazy_read(table: &Table, row_ids: &[u64]) -> Result<(), Box<dyn std::error::Error>> {
    /// let handles = table.fetch_blob_files("image", row_ids).await?;
    /// if let Some(Some(first)) = handles.first() {
    ///     let bytes = first.read().await?;
    ///     println!("first blob is {} bytes", bytes.len());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn fetch_blob_files(
        &self,
        column: impl AsRef<str>,
        row_ids: &[u64],
    ) -> Result<Vec<Option<BlobFile>>> {
        self.inner.fetch_blob_files(column.as_ref(), row_ids).await
    }

    /// Open seekable Blob handles by zero-based position among the visible snapshot's rows.
    ///
    /// Results follow `offsets` in order, with independent cursors for duplicates.
    /// NULL values return `None`, and valid empty values return a zero-length handle.
    /// An out-of-range offset rejects the whole batch. An empty slice returns no handles.
    /// Offsets can change across versions. The returned files stay bound to the
    /// snapshot selected at opening, and that snapshot must remain available for reads.
    ///
    /// LanceDB Embedded supports Blob v1 and v2. LanceDB Enterprise requires
    /// Blob v2 on a native table and a gateway that verifies query snapshots.
    /// Realtime/MemWAL tables do not support this operation. When Enterprise
    /// direct Blob reads are enabled, eligible ranges at or above the client's
    /// threshold can use them. The client threshold defaults to 32 MiB.
    ///
    /// ```
    /// # use lancedb::Table;
    /// # async fn read_header(table: &Table) -> lancedb::Result<()> {
    /// let files = table.take_blob_files("video", &[5, 1, 5]).await?;
    /// for file in files.into_iter().flatten() {
    ///     let _header = file.read_range(0..file.size().min(4096)).await?;
    ///     file.close().await?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn take_blob_files(
        &self,
        column: impl AsRef<str>,
        offsets: &[u64],
    ) -> Result<Vec<Option<BlobFile>>> {
        self.inner.take_blob_files(column.as_ref(), offsets).await
    }

    /// Open a seekable file from a SQL `blob_descriptor` result.
    ///
    /// The descriptor carries its table version, branch, column and row identity.
    /// Opening does not materialize the payload or change this table's checkout.
    /// On Enterprise clusters that enable direct Blob reads, eligible Blob V2
    /// ranges of at least 32 MiB may use a short-lived object-store URL.
    /// Direct reads require network access to the object-store endpoint.
    /// Smaller ranges go through the authenticated LanceDB byte-range endpoint.
    ///
    /// ```
    /// use lancedb::{Table, blob::BlobDescriptor};
    ///
    /// # async fn read_header(videos: &Table, descriptor: &BlobDescriptor) -> lancedb::Result<()> {
    /// let video = videos.open_blob_file(descriptor).await?;
    /// let header = video.read_range(0..video.size().min(4096)).await?;
    /// video.close().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn open_blob_file(&self, descriptor: &BlobDescriptor) -> Result<BlobFile> {
        self.inner.open_blob_file(descriptor).await
    }

    /// Insert new records into this Table
    ///
    /// # Arguments
    ///
    /// * `data` data to be added to the Table
    /// * `options` options to control how data is added
    pub fn add<T: Scannable + 'static>(&self, data: T) -> AddDataBuilder {
        AddDataBuilder::new(
            self.inner.clone(),
            Box::new(data),
            Some(self.embedding_registry.clone()),
        )
    }

    /// Begin a write that publishes only when [`StagedWrite::commit`] is called.
    ///
    /// Workers and the committing process can open the same table and branch
    /// and use the returned ID. The table must be writable. Enterprise requires
    /// a server with multipart write support.
    ///
    /// ```
    /// use lancedb::{Table, table::AddDataMode};
    ///
    /// # async fn example(table: &Table, worker_table: &Table) -> lancedb::Result<()> {
    /// let write = table.begin_write(AddDataMode::Append).await?;
    /// let worker = worker_table.open_write(write.id()).await?;
    /// let batch = arrow_array::record_batch!(("id", Int32, [1, 2, 3])).unwrap();
    /// worker.add(batch).idempotency_key("task-1").execute().await?;
    /// let version = write.commit().await?.version;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn begin_write(&self, mode: AddDataMode) -> Result<StagedWrite> {
        let id = self.inner.begin_staged_write(mode).await?;
        Ok(StagedWrite::new(
            id,
            self.inner.clone(),
            self.embedding_registry.clone(),
        ))
    }

    /// Reopen a staged write on its original writable table and branch.
    pub async fn open_write(&self, write_id: impl AsRef<str>) -> Result<StagedWrite> {
        let id = write_id.as_ref().parse()?;
        self.inner.open_staged_write(&id).await?;
        Ok(StagedWrite::new(
            id,
            self.inner.clone(),
            self.embedding_registry.clone(),
        ))
    }

    /// Update existing records in the Table
    ///
    /// An update operation can be used to adjust existing values.  Use the
    /// returned builder to specify which columns to update.  The new value
    /// can be a literal value (e.g. replacing nulls with some default value)
    /// or an expression applied to the old value (e.g. incrementing a value)
    ///
    /// An optional condition can be specified (e.g. "only update if the old
    /// value is 0")
    ///
    /// Note: if your condition is something like "some_id_column == 7" and
    /// you are updating many rows (with different ids) then you will get
    /// better performance with a single [`merge_insert`] call instead of
    /// repeatedly calling this method.
    pub fn update(&self) -> UpdateBuilder {
        UpdateBuilder::new(self.inner.clone())
    }

    /// Delete the rows from table that match the predicate.
    ///
    /// # Arguments
    /// - `predicate` - A SQL string (`&str`) or DataFusion expression (`&Expr`)
    ///   that selects the rows to delete.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use std::sync::Arc;
    /// # use arrow_array::{FixedSizeListArray, types::Float32Type, RecordBatch,
    /// #   RecordBatchIterator, Int32Array};
    /// # use arrow_schema::{Schema, Field, DataType};
    /// use datafusion_expr::{col, lit};
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// let tmpdir = tempfile::tempdir().unwrap();
    /// let db = lancedb::connect(tmpdir.path().to_str().unwrap())
    ///     .execute()
    ///     .await
    ///     .unwrap();
    /// let schema = Arc::new(Schema::new(vec![
    ///     Field::new("id", DataType::Int32, false),
    ///     Field::new("vector", DataType::FixedSizeList(
    ///         Arc::new(Field::new("item", DataType::Float32, true)), 128), true),
    /// ]));
    /// let data = RecordBatch::try_new(
    ///     schema.clone(),
    ///     vec![
    ///         Arc::new(Int32Array::from_iter_values(0..10)),
    ///         Arc::new(
    ///             FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
    ///                 (0..10).map(|_| Some(vec![Some(1.0); 128])),
    ///                 128,
    ///             ),
    ///         ),
    ///     ],
    /// )
    /// .unwrap();
    /// let tbl = db
    ///     .create_table("delete_test", data)
    ///     .execute()
    ///     .await
    ///     .unwrap();
    ///
    /// // Using a SQL string:
    /// tbl.delete("id > 5").await.unwrap();
    ///
    /// // Using a DataFusion expression:
    /// let expr = col("id").lt(lit(4));
    /// tbl.delete(&expr).await.unwrap();
    /// # });
    /// ```
    pub async fn delete(&self, predicate: impl Into<Predicate<'_>>) -> Result<DeleteResult> {
        match predicate.into() {
            Predicate::String(predicate) => {
                let predicate = crate::expr::canonicalize_sql_predicate(predicate)?;
                self.inner.delete(Predicate::String(&predicate)).await
            }
            predicate @ Predicate::Expr(_) => self.inner.delete(predicate).await,
        }
    }

    /// Create an index on the provided column(s).
    ///
    /// Indices are used to speed up searches and are often needed when the size of the table
    /// becomes large (the exact size depends on many factors but somewhere between 100K rows
    /// and 1M rows is a good rule of thumb)
    ///
    /// There are a variety of indices available.  They are described more in
    /// [`crate::index::Index`].  The simplest thing to do is to use `index::Index::Auto` which
    /// selects `IvfPq` for vector columns and `BTree` for scalar columns supported by Lance's
    /// BTree index, including numeric, temporal, string, and binary columns.
    ///
    /// Once an index is created it will remain until the data is overwritten (e.g. an
    /// add operation with mode overwrite) or the indexed column is dropped.
    ///
    /// Indices are not automatically updated with new data.  If you add new data to the
    /// table then the index will not include the new rows.  However, a table search will
    /// still consider the unindexed rows.  Searches will issue both an indexed search (on
    /// the data covered by the index) and a flat search (on the unindexed data) and the
    /// results will be combined.
    ///
    /// If there is enough unindexed data then the flat search will become slow and the index
    /// should be optimized.  Optimizing an index will add any unindexed data to the existing
    /// index without rerunning the full index creation process.  For more details see
    /// [Table::optimize].
    ///
    /// Note: Multi-column (composite) indices are not currently supported.  However, they will
    /// be supported in the future and the API is designed to be compatible with them.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use std::sync::Arc;
    /// # use arrow_array::{FixedSizeListArray, types::Float32Type, RecordBatch,
    /// #   RecordBatchIterator, Int32Array};
    /// # use arrow_schema::{Schema, Field, DataType};
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// use lancedb::index::Index;
    /// let tmpdir = tempfile::tempdir().unwrap();
    /// let db = lancedb::connect(tmpdir.path().to_str().unwrap())
    ///     .execute()
    ///     .await
    ///     .unwrap();
    /// # let tbl = db.open_table("idx_test").execute().await.unwrap();
    /// // Create IVF PQ index on the "vector" column by default.
    /// tbl.create_index(&["vector"], Index::Auto)
    ///    .execute()
    ///    .await
    ///    .unwrap();
    /// // Create a BTree index on the "id" column.
    /// tbl.create_index(&["id"], Index::Auto)
    ///     .execute()
    ///     .await
    ///     .unwrap();
    /// // Create a LabelList index on the "tags" column.
    /// tbl.create_index(&["tags"], Index::LabelList(Default::default()))
    ///     .execute()
    ///     .await
    ///     .unwrap();
    /// # });
    /// ```
    pub fn create_index(&self, columns: &[impl AsRef<str>], index: Index) -> IndexBuilder {
        IndexBuilder::new(
            self.inner.clone(),
            columns
                .iter()
                .map(|val| val.as_ref().to_string())
                .collect::<Vec<_>>(),
            index,
        )
    }

    /// See [Table::create_index]
    /// In LanceDB Enterprise, this allows an optional wait_timeout to poll until asynchronous indexing is complete
    pub fn create_index_with_timeout(
        &self,
        columns: &[impl AsRef<str>],
        index: Index,
        wait_timeout: Option<std::time::Duration>,
    ) -> IndexBuilder {
        let mut builder = IndexBuilder::new(
            self.inner.clone(),
            columns
                .iter()
                .map(|val| val.as_ref().to_string())
                .collect::<Vec<_>>(),
            index,
        );
        if let Some(timeout) = wait_timeout {
            builder = builder.wait_timeout(timeout);
        }
        builder
    }

    /// Create a builder for a merge insert operation
    ///
    /// This operation can add rows, update rows, and remove rows all in a single
    /// transaction. It is a very generic tool that can be used to create
    /// behaviors like "insert if not exists", "update or insert (i.e. upsert)",
    /// or even replace a portion of existing data with new data (e.g. replace
    /// all data where month="january")
    ///
    /// The merge insert operation works by combining new data from a
    /// **source table** with existing data in a **target table** by using a
    /// join.  There are three categories of records.
    ///
    /// "Matched" records are records that exist in both the source table and
    /// the target table. "Not matched" records exist only in the source table
    /// (e.g. these are new data) "Not matched by source" records exist only
    /// in the target table (this is old data)
    ///
    /// The builder returned by this method can be used to customize what
    /// should happen for each category of data.
    ///
    /// Please note that the data may appear to be reordered as part of this
    /// operation.  This is because updated rows will be deleted from the
    /// dataset and then reinserted at the end with the new values.
    ///
    /// # Arguments
    ///
    /// * `on` One or more columns to join on.  This is how records from the
    ///   source table and target table are matched.  Typically this is some
    ///   kind of key or id column.  Several columns match on the composite
    ///   key: a source row updates a target row only when it agrees on every
    ///   one of them.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use std::sync::Arc;
    /// # use arrow_array::{FixedSizeListArray, types::Float32Type, RecordBatch,
    /// #   RecordBatchIterator, Int32Array};
    /// # use arrow_schema::{Schema, Field, DataType};
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// let tmpdir = tempfile::tempdir().unwrap();
    /// let db = lancedb::connect(tmpdir.path().to_str().unwrap())
    ///     .execute()
    ///     .await
    ///     .unwrap();
    /// # let tbl = db.open_table("idx_test").execute().await.unwrap();
    /// # let schema = Arc::new(Schema::new(vec![
    /// #  Field::new("id", DataType::Int32, false),
    /// #  Field::new("vector", DataType::FixedSizeList(
    /// #    Arc::new(Field::new("item", DataType::Float32, true)), 128), true),
    /// # ]));
    /// let new_data = RecordBatchIterator::new(
    ///     vec![RecordBatch::try_new(
    ///         schema.clone(),
    ///         vec![
    ///             Arc::new(Int32Array::from_iter_values(0..10)),
    ///             Arc::new(
    ///                 FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
    ///                     (0..10).map(|_| Some(vec![Some(1.0); 128])),
    ///                     128,
    ///                 ),
    ///             ),
    ///         ],
    ///     )
    ///     .unwrap()]
    ///     .into_iter()
    ///     .map(Ok),
    ///     schema.clone(),
    /// );
    /// // Perform an upsert operation
    /// let mut merge_insert = tbl.merge_insert(&["id"]);
    /// merge_insert
    ///     .when_matched_update_all(None)
    ///     .when_not_matched_insert_all();
    /// merge_insert.execute(Box::new(new_data)).await.unwrap();
    /// # });
    /// ```
    pub fn merge_insert(&self, on: &[&str]) -> MergeInsertBuilder {
        MergeInsertBuilder::new(
            self.inner.clone(),
            on.iter().map(|s| s.to_string()).collect(),
        )
        .with_default_source_collect_threshold_bytes(self.source_collect_threshold_bytes)
    }

    /// Create a [`Query`] Builder.
    ///
    /// Queries allow you to search your existing data.  By default the query will
    /// return all the data in the table.  The builder
    /// returned by this method can be used to control the query using filtering,
    /// vector similarity, sorting, and more.
    ///
    /// An ordinary unfiltered base-only scan of a fixed table version in
    /// Embedded returns manifest order: fragments in manifest order, then rows
    /// in fragment order. RTE tables scan the LSM by default; use
    /// `use_rte(false)` for the base table guarantee. Compaction, updates, and
    /// newer versions can change that order. Use [`Query::scan_in_order`] to
    /// require it explicitly and fail on paths that cannot uphold it.
    ///
    /// Note: By default, all columns are returned.  For best performance, you should
    /// only fetch the columns you need.  See [`Query::select_with_projection`] for
    /// more details.
    ///
    /// When appropriate, various indices and statistics will be used to accelerate
    /// the query.
    ///
    /// # Examples
    ///
    /// ## Vector search
    ///
    /// This example will find the 10 rows whose value in the "vector" column are
    /// closest to the query vector [1.0, 2.0, 3.0].  If an index has been created
    /// on the "vector" column then this will perform an ANN search.
    ///
    /// The [`Query::refine_factor`] and [`Query::nprobes`] methods are used to
    /// control the recall / latency tradeoff of the search.
    ///
    /// ```no_run
    /// # use arrow_array::RecordBatch;
    /// # use futures::TryStreamExt;
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// # let conn = lancedb::connect("/tmp").execute().await.unwrap();
    /// # let tbl = conn.open_table("tbl").execute().await.unwrap();
    /// use crate::lancedb::Table;
    /// use crate::lancedb::query::ExecutableQuery;
    /// let stream = tbl
    ///     .query()
    ///     .nearest_to(&[1.0, 2.0, 3.0])
    ///     .unwrap()
    ///     .refine_factor(5)
    ///     .nprobes(10)
    ///     .unwrap()
    ///     .execute()
    ///     .await
    ///     .unwrap();
    /// let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    /// # });
    /// ```
    ///
    /// ## SQL-style filter
    ///
    /// This query will return up to 1000 rows whose value in the `id` column
    /// is greater than 5.  LanceDb supports a broad set of filtering functions.
    ///
    /// ```no_run
    /// # use arrow_array::RecordBatch;
    /// # use futures::TryStreamExt;
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// # let conn = lancedb::connect("/tmp").execute().await.unwrap();
    /// # let tbl = conn.open_table("tbl").execute().await.unwrap();
    /// use crate::lancedb::Table;
    /// use crate::lancedb::query::{ExecutableQuery, QueryBase};
    /// let stream = tbl
    ///     .query()
    ///     .only_if("id > 5")
    ///     .limit(1000)
    ///     .execute()
    ///     .await
    ///     .unwrap();
    /// let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    /// # });
    /// ```
    ///
    /// ## Full scan
    ///
    /// This query returns everything in the table. On an Embedded table, an
    /// ordinary unfiltered base-only scan of a fixed version returns manifest
    /// order. RTE tables scan the LSM by default and need `use_rte(false)` for
    /// base manifest order.
    ///
    /// ```no_run
    /// # use arrow_array::RecordBatch;
    /// # use futures::TryStreamExt;
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// # let conn = lancedb::connect("/tmp").execute().await.unwrap();
    /// # let tbl = conn.open_table("tbl").execute().await.unwrap();
    /// use crate::lancedb::Table;
    /// use crate::lancedb::query::ExecutableQuery;
    /// let stream = tbl.query().execute().await.unwrap();
    /// let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    /// # });
    /// ```
    pub fn query(&self) -> Query {
        Query::new(self.inner.clone()).with_database(self.database.clone())
    }

    /// Extract rows from the dataset using dataset offsets.
    ///
    /// Dataset offsets are 0-indexed and relative to the current version of the table.
    /// They are not stable.  A row with an offset of N may have a different offset in a
    /// different version of the table (e.g. if an earlier row is deleted).
    ///
    /// Offsets are useful for sampling as the set of all valid offsets is easily
    /// known in advance to be [0, len(table)).
    ///
    /// No guarantees are made regarding the order in which results are returned.
    /// Repeated offsets produce repeated rows, which makes this method suitable for
    /// sampling with replacement.
    ///
    /// Parameters
    /// ----------
    /// offsets: list[int]
    ///     The offsets to take.
    ///
    /// Returns
    /// -------
    /// pa.RecordBatch
    ///     A record batch containing the rows at the given offsets.
    pub fn take_offsets(&self, offsets: Vec<u64>) -> TakeQuery {
        TakeQuery::from_offsets(self.inner.clone(), offsets)
    }

    /// Extract rows from the dataset using row ids.
    ///
    /// Row ids are not stable and are relative to the current version of the table.
    /// They can change due to compaction and updates.
    ///
    /// Even so, row ids are more stable than offsets and can be useful in some situations.
    ///
    /// There is an ongoing effort to make row ids stable which is tracked at
    /// https://github.com/lancedb/lancedb/issues/1120
    ///
    /// Results follow the requested row-id order, including repeated IDs. Missing or
    /// deleted IDs are omitted. An explicit nonempty [`QueryBase::order_by`] overrides
    /// the requested order. Limits and offsets apply after restoring occurrences.
    /// These guarantees also apply to remote tables.
    ///
    /// ```rust
    /// use lancedb::query::ExecutableQuery;
    /// # async fn example(table: &lancedb::Table, first: u64, second: u64) -> lancedb::Result<()> {
    /// // If both IDs exist, return second, first, then second again.
    /// let rows = table.take_row_ids(vec![second, first, second]).execute().await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Parameters
    /// ----------
    /// row_ids: list[int]
    ///     The row ids to take.
    ///
    pub fn take_row_ids(&self, row_ids: Vec<u64>) -> TakeQuery {
        TakeQuery::from_row_ids(self.inner.clone(), row_ids)
    }

    /// Search the table with a given query vector.
    ///
    /// This is a convenience method for preparing a vector query and
    /// is the same thing as calling `nearest_to` on the builder returned
    /// by `query`.  See [`Query::nearest_to`] for more details.
    pub fn vector_search(&self, query: impl IntoQueryVector) -> Result<VectorQuery> {
        self.query().nearest_to(query)
    }

    /// Optimize the on-disk data and indices for better performance.
    ///
    /// Modeled after ``VACUUM`` in PostgreSQL.
    ///
    /// Optimization is discussed in more detail in the [OptimizeAction] documentation
    /// and covers three operations:
    ///
    ///  * Compaction: Merges small files into larger ones
    ///  * Prune: Removes old versions of the dataset
    ///  * Index: Optimizes the indices, adding new data to existing indices
    ///
    /// The frequency an application should call optimize is based on the frequency of
    /// data modifications.  If data is frequently added, deleted, or updated then
    /// optimize should be run frequently.  A good rule of thumb is to run optimize if
    /// you have added or modified 100,000 or more records or run more than 20 data
    /// modification operations.
    ///
    /// # LanceDB Enterprise (remote tables)
    ///
    /// [`OptimizeAction::Compact`] supports per-job `target_rows_per_fragment`,
    /// `max_source_rows`, `io_buffer_size`, and `batch_size`, with no custom
    /// `remap_options`. Other non-default options, `All`, `Prune`, and `Index` return
    /// [`crate::Error::NotSupported`]. See [`OptimizeAction::Compact`] for
    /// what a remote call submits and what it does and does not wait for.
    pub async fn optimize(&self, action: OptimizeAction) -> Result<OptimizeStats> {
        self.inner.optimize(action).await
    }

    /// Compact data files with optional tuning fields. On remote tables,
    /// omitted fields inherit table tuning, then deployment/built-in defaults.
    /// Returns after job submission; remote statistics are placeholders.
    ///
    /// ```
    /// use lancedb::{Table, table::optimize::CompactionOverrides};
    /// # async fn compact(table: &Table) -> lancedb::Result<()> {
    /// table.compact(CompactionOverrides {
    ///     io_buffer_size: Some(64 * 1024 * 1024),
    ///     ..Default::default()
    /// }).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn compact(&self, options: optimize::CompactionOverrides) -> Result<OptimizeStats> {
        self.inner.compact(options).await
    }

    /// Submit remote compaction and return its durable job after acceptance.
    ///
    /// Uses SQL `OPTIMIZE ... REWRITE DATA` with the table handle's namespace
    /// and branch. The four fields of [`optimize::CompactionOverrides`] retain
    /// server defaults when omitted. Requires a compatible remote SQL server
    /// and table Ownership plus database/namespace Usage under Standard authorization.
    /// Historical-version and local handles are unsupported.
    ///
    /// Unlike [`Self::optimize`], waiting on this handle waits for compaction
    /// itself and returns actual [`CompactionResult`] values. Status, progress,
    /// events, and cancellation use the generic HTTP job APIs. A timeout or
    /// dropping the handle does not cancel work. Missing result payloads are
    /// errors, never placeholder zero statistics. An older worker may omit
    /// file counts, represented as `None`. Reopen with
    /// `connection.open_job(id).await?.into_typed::<CompactionResult>()?`.
    ///
    /// ```no_run
    /// # async fn compact(table: &lancedb::Table) -> lancedb::Result<()> {
    /// let job = table.compact_async(Default::default()).await?;
    /// let result = job.wait().await?;
    /// println!("Committed {} rows", result.rows_succeeded);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn compact_async(
        &self,
        options: optimize::CompactionOverrides,
    ) -> Result<Job<CompactionResult>> {
        self.inner.compact_async(options).await
    }

    /// Submit durable version cleanup through SQL VACUUM and return after acceptance.
    ///
    /// Retention resolves invocation > selected table/branch > deployment. Requires
    /// Ownership and parent Usage. Local and historical handles are unsupported.
    /// Operators must disable/drain automatic cleanup and prevent other cleanup,
    /// tag/branch publication and restore until completion, including direct clients.
    /// The server does not enforce that coordination. Preview is available without deletion.
    /// Wait, cancel and reopen reuse the shared Job APIs; timeout does not cancel,
    /// and cancellation cannot undo deletion or prove storage I/O has stopped.
    ///
    /// ```
    /// # async fn example(table: &lancedb::Table) -> lancedb::Result<()> {
    /// let job = table.cleanup_async(lancedb::table::CleanupOptions::new()
    ///     .min_age_seconds(604800)).await?;
    /// let result = job.wait().await?;
    /// println!("{:?}", result.old_versions);
    /// # Ok(()) }
    /// ```
    pub async fn cleanup_async(&self, options: CleanupOptions) -> Result<Job<CleanupResult>> {
        self.inner.cleanup_async(options).await
    }

    /// Explain Enterprise version cleanup without deleting files or submitting a job.
    /// Requires the same ownership and retention options as [`Self::cleanup_async`].
    /// Counts are observational estimates, not a reservation for later execution.
    pub async fn explain_cleanup(&self, options: CleanupOptions) -> Result<CleanupPlan> {
        self.inner.explain_cleanup(options).await
    }

    /// Language-binding entry point retaining optional compaction fields.
    #[doc(hidden)]
    pub async fn optimize_full_with_overrides(
        &self,
        options: optimize::CompactionOverrides,
        older_than: Option<chrono::Duration>,
        before_timestamp: Option<chrono::DateTime<chrono::Utc>>,
        delete_unverified: Option<bool>,
    ) -> Result<OptimizeStats> {
        if self.as_native().is_some() {
            return self
                .optimize_full(
                    options.into_options(),
                    older_than,
                    before_timestamp,
                    delete_unverified,
                )
                .await;
        }
        if older_than.is_some() || before_timestamp.is_some() || delete_unverified == Some(true) {
            return Err(Error::NotSupported { message: "pruning is not supported in LanceDB Enterprise; omit pruning options to run compaction only".into() });
        }
        let stats = self.compact(options).await?;
        Ok(OptimizeStats {
            compaction: stats.compaction,
            prune: Some(RemovalStats::default()),
        })
    }

    /// Prune versions committed before an absolute timestamp.
    ///
    /// This is an internal entry point for language bindings whose public API
    /// accepts an absolute cleanup cutoff.
    #[doc(hidden)]
    pub async fn optimize_prune_before(
        &self,
        before_timestamp: chrono::DateTime<chrono::Utc>,
        delete_unverified: Option<bool>,
        error_if_tagged_old_versions: Option<bool>,
    ) -> Result<OptimizeStats> {
        let native = self.as_native().ok_or_else(|| Error::NotSupported {
            message: "optimize is not supported in LanceDB Enterprise.".into(),
        })?;
        let prune = optimize::cleanup_old_versions_before(
            native,
            before_timestamp,
            delete_unverified,
            error_if_tagged_old_versions,
        )
        .await?;
        Ok(OptimizeStats {
            compaction: None,
            prune: Some(prune),
        })
    }

    /// Run the maintenance cycle used by language bindings' `optimize()`
    /// convenience method: compact, then -- on a local table -- prune and
    /// optimize indices.
    ///
    /// This is an internal entry point for language bindings. On a remote
    /// table (LanceDB Enterprise) only [`OptimizeAction::Compact`] with its
    /// supported per-job options is supported. A caller asking for anything pruning-related
    /// (`older_than`, `before_timestamp`, or `delete_unverified: Some(true)`)
    /// gets `NotSupported` before anything is submitted, the same way
    /// unsupported `CompactionOptions` are rejected -- rather than a
    /// success that silently reports zero bytes pruned when nothing was
    /// pruned at all. A plain call with none of those set only compacts:
    /// `Prune` and `Index` are skipped here rather than attempted and
    /// failed, since by this point the compaction job has already been
    /// durably submitted and a caller retrying on that failure would
    /// resubmit it. The returned prune stats are zeroed in that case. See
    /// [`OptimizeAction::Compact`] for what the submission does and does not
    /// wait for.
    #[doc(hidden)]
    pub async fn optimize_full(
        &self,
        compaction_options: CompactionOptions,
        older_than: Option<chrono::Duration>,
        before_timestamp: Option<chrono::DateTime<chrono::Utc>>,
        delete_unverified: Option<bool>,
    ) -> Result<OptimizeStats> {
        let is_remote = self.as_native().is_none();
        if is_remote
            && (older_than.is_some()
                || before_timestamp.is_some()
                || delete_unverified == Some(true))
        {
            return Err(Error::NotSupported {
                message: "pruning (older_than, before_timestamp, or \
                          delete_unverified) is not supported in LanceDB \
                          Enterprise; omit those options to run compaction \
                          only."
                    .into(),
            });
        }
        let compaction = self
            .optimize(OptimizeAction::Compact {
                options: compaction_options,
                remap_options: None,
            })
            .await?
            .compaction;
        if is_remote {
            return Ok(OptimizeStats {
                compaction,
                prune: Some(RemovalStats::default()),
            });
        }
        let prune = if let Some(before_timestamp) = before_timestamp {
            self.optimize_prune_before(before_timestamp, delete_unverified, None)
                .await?
                .prune
        } else {
            self.optimize(OptimizeAction::Prune {
                older_than,
                delete_unverified,
                error_if_tagged_old_versions: None,
            })
            .await?
            .prune
        };
        self.optimize(OptimizeAction::Index(OptimizeOptions::default()))
            .await?;
        Ok(OptimizeStats { compaction, prune })
    }

    /// Add new columns to the table, providing values to fill in.
    pub fn add_columns(&self) -> AddColumnsBuilder {
        AddColumnsBuilder::new(self.inner.clone())
    }

    /// Fill the fragments of a computed column that hold no values yet.
    ///
    /// Declared with
    /// [`AddColumnsBuilder::computed`](add_columns::AddColumnsBuilder::computed),
    /// a column starts empty and gets its values here. Fragments appended
    /// since the last refresh are filled by the next one, and fragments whose
    /// inputs changed since they were computed are recomputed (see
    /// [`freshness`](crate::table::freshness)); everything else is left as
    /// it is.
    ///
    /// LanceDB Embedded only: in LanceDB Enterprise a refresh runs as a server job, through
    /// [`Table::refresh_column_async`].
    ///
    /// ```
    /// # use lancedb::Table;
    /// # async fn refresh(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let result = table.refresh_column("doubled").await?;
    /// println!("filled {} rows at version {}", result.rows_filled, result.version);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn refresh_column(&self, column: impl AsRef<str>) -> Result<RefreshColumnResult> {
        self.inner.refresh_column(column.as_ref()).await
    }

    /// Like [`Table::refresh_column`], with explicit refresh options.
    ///
    /// [`RefreshColumnOptions::batch_size()`] caps rows per Function call in
    /// LanceDB Enterprise and must be greater than zero when set.
    /// [`RefreshColumnOptions::publication_interval_rows()`] sets an opt-in
    /// row-count publication threshold for completed Function outputs; unset
    /// keeps whole-fragment publication.
    /// [`RefreshColumnOptions::total_memory_bytes()`] sets the aggregate CPU,
    /// memory, and GPU budget for a Function refresh.
    /// [`RefreshColumnOptions::gpu_class()`] selects a GPU pool and
    /// [`RefreshColumnOptions::total_gpu_count()`] sets the aggregate GPU budget
    /// without changing the deployment's CPU and memory defaults.
    /// Batch-size and GPU options have no effect on expression-backed columns
    /// in LanceDB Embedded; a resource budget and publication threshold are
    /// rejected there.
    /// Remote refreshes require
    /// [`Table::refresh_column_async_with_options`].
    ///
    /// ```
    /// # use lancedb::{Table, table::RefreshColumnOptions};
    /// # async fn refresh(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let result = table.refresh_column_with_options(
    ///     "doubled", RefreshColumnOptions::default(),
    /// ).await?;
    /// println!("filled {} rows", result.rows_filled);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn refresh_column_with_options(
        &self,
        column: impl AsRef<str>,
        options: RefreshColumnOptions,
    ) -> Result<RefreshColumnResult> {
        self.inner
            .refresh_column_with_options(column.as_ref(), options)
            .await
    }

    /// Like [`Table::refresh_column`], but returns a [`Job`] tracking the
    /// operation instead of blocking until it completes.
    ///
    /// The job may already be complete when returned, and callers must not
    /// assume the column is filled until [`Job::wait`] returns. A successful
    /// wait returns the durable [`crate::function::RefreshColumnResult`] for
    /// both expression-backed and Function-backed columns. Invalid input
    /// -- an unknown column, or one that is not computed -- is reported by
    /// this call rather than by the job. In LanceDB Embedded the job runs as an
    /// in-process task; in LanceDB Enterprise it is the server's
    /// backfill job.
    ///
    /// ```
    /// # use lancedb::Table;
    /// # async fn refresh_in_background(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let job = table.refresh_column_async("doubled").await?;
    /// println!("refresh running: {:?}", job.status().await?);
    /// let result = job.wait().await?;
    /// println!("assigned {} rows", result.rows_assigned);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn refresh_column_async(
        &self,
        column: impl AsRef<str>,
    ) -> Result<Job<crate::function::RefreshColumnResult>> {
        self.inner.refresh_column_async(column.as_ref()).await
    }

    /// Resume a failed Function refresh on this table and its current branch.
    /// Returns the successor attempt. Its result includes the published table version.
    ///
    /// ```
    /// # use lancedb::Table;
    /// # async fn resume(table: &Table, failed_job_id: &str) -> lancedb::Result<()> {
    /// let job = table.resume_refresh(failed_job_id).await?;
    /// let result = job.wait().await?;
    /// println!("assigned {} rows", result.rows_assigned);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn resume_refresh(
        &self,
        job_id: impl AsRef<str>,
    ) -> Result<Job<crate::function::RefreshColumnResult>> {
        self.inner.resume_refresh(job_id.as_ref()).await
    }

    /// Like [`Table::refresh_column_async`], with explicit refresh options.
    ///
    /// Set [`RefreshColumnOptions::batch_size()`] to cap the rows each remote
    /// Function call receives, for example to keep slow Functions within the
    /// executor's per-call deadline. Set
    /// [`RefreshColumnOptions::publication_interval_rows()`] to publish
    /// completed Function outputs at a row-count threshold; unset keeps
    /// whole-fragment publication. Set
    /// [`RefreshColumnOptions::total_memory_bytes()`] to pass a complete aggregate
    /// CPU, memory, and GPU budget for a Function refresh. The standalone
    /// [`RefreshColumnOptions::total_gpu_count()`] shorthand and
    /// [`RefreshColumnOptions::gpu_class()`] placement remain available; a
    /// resource budget cannot be combined with the gpu-count shorthand. Unset
    /// values use the Function and server defaults; invalid counts and malformed
    /// class names are rejected before submitting a job. Embedded expression
    /// refreshes ignore the batch-size and GPU options, and reject resource
    /// budgets, publication thresholds, and other Enterprise-only options.
    ///
    /// Native failed-row retry and upgrades require Enterprise workflow version
    /// 1 or later. The SDK checks the server capability before submitting them.
    /// An upgrade targets an existing immutable version of the same Function.
    ///
    /// ```
    /// # use lancedb::{Table, table::RefreshColumnOptions};
    /// use lancedb::function::FunctionRecompute;
    /// # async fn retry_and_upgrade(table: &Table) -> lancedb::Result<()> {
    /// let retry = table.refresh_column_async_with_options(
    ///     "embedding",
    ///     RefreshColumnOptions::default()
    ///         .retry_errors(true)
    ///         .retry_error_type("ValueError"),
    /// ).await?;
    /// retry.wait().await?;
    /// let upgrade = table.refresh_column_async_with_options(
    ///     "embedding",
    ///     RefreshColumnOptions::default().upgrade("2", FunctionRecompute::Failed),
    /// ).await?;
    /// upgrade.wait().await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// ```
    /// # use lancedb::{Table, table::RefreshColumnOptions};
    /// # async fn refresh(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let job = table.refresh_column_async_with_options(
    ///     "quality",
    ///     RefreshColumnOptions::default()
    ///         .batch_size(8)
    ///         .gpu_class("a10g")
    ///         .total_gpu_count(2),
    /// ).await?;
    /// let result = job.wait().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn refresh_column_async_with_options(
        &self,
        column: impl AsRef<str>,
        options: RefreshColumnOptions,
    ) -> Result<Job<crate::function::RefreshColumnResult>> {
        self.inner
            .refresh_column_async_with_options(column.as_ref(), options)
            .await
    }

    /// Return exact freshness status for all Function-backed output columns.
    ///
    /// The server evaluates all counts at one table version. Clients never
    /// derive counts by joining schema, Job, and error listings. A handle
    /// pinned with `checkout` sends that exact version, while a latest handle
    /// keeps the existing read-freshness headers.
    pub async fn function_column_statuses(
        &self,
        column: Option<&str>,
    ) -> Result<Vec<FunctionColumnStatus>> {
        let statuses = self.inner.function_column_statuses(column).await?;
        function_column_status::validate_statuses(&statuses)?;
        Ok(statuses)
    }

    /// Return exact freshness status for one Function-backed output column.
    pub async fn function_column_status(&self, column: &str) -> Result<FunctionColumnStatus> {
        let mut statuses = self.function_column_statuses(Some(column)).await?;
        if statuses.len() != 1 || statuses[0].column != column {
            return Err(Error::ColumnNotFound {
                name: column.to_string(),
            });
        }
        Ok(statuses.remove(0))
    }

    /// Poll until a Function output has no stale or never-computed rows.
    ///
    /// Failed rows do not keep the call pending. A typed
    /// `function_column_status_finalization_pending` response is retried with
    /// bounded exponential backoff; every other error is returned immediately.
    /// Latest handles checkout the current snapshot before each poll so they
    /// observe publications that happened after the wait started. Pinned
    /// handles keep their explicit version.
    pub async fn wait_for_function_column(
        &self,
        column: &str,
        timeout: Option<std::time::Duration>,
    ) -> Result<FunctionColumnStatus> {
        let started = std::time::Instant::now();
        let mut delay = std::time::Duration::from_millis(250);
        loop {
            self.inner.checkout_latest_if_latest().await?;
            let result = self.function_column_status(column).await;
            match result {
                Ok(status) if status.stale == 0 && status.never_computed == 0 => return Ok(status),
                Ok(_) => {}
                Err(error) if function_column_status::is_finalization_pending(&error) => {}
                Err(error) => return Err(error),
            }

            let sleep_for = match timeout {
                Some(timeout) => {
                    let remaining = timeout.saturating_sub(started.elapsed());
                    if remaining.is_zero() {
                        return Err(Error::Timeout {
                            message: format!(
                                "Function column '{column}' did not become fresh before timeout"
                            ),
                        });
                    }
                    delay.min(remaining)
                }
                None => delay,
            };
            tokio::time::sleep(sleep_for).await;
            delay = std::cmp::min(delay * 2, std::time::Duration::from_secs(1));
        }
    }

    /// The per-row errors Function refreshes recorded on this table: the
    /// rows a refresh skipped under its skip policy, with the failing input
    /// and the error, plus a summary for any fragment whose detail was
    /// capped. Filter by job or column through the request; a listing that
    /// hit its limit reports [`FunctionErrors::truncated`].
    ///
    /// A record carries a stable `row_id` when the refresh source used stable
    /// row IDs. Prefer it over the physical `row_address` for retries:
    /// compaction and rewrite can change the address.
    /// With Enterprise workflow version 1, the default lists current failures;
    /// [`FunctionErrorsRequest::history`] selects retained historical attempts.
    /// Earlier servers retain their existing default behavior.
    ///
    /// LanceDB Enterprise only, and the caller needs read access
    /// to the table, since a message carries the value that failed.
    ///
    /// ```
    /// # use lancedb::Table;
    /// use lancedb::function::FunctionErrorsRequest;
    ///
    /// # async fn list_errors(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let errors = table
    ///     .function_errors(FunctionErrorsRequest::new().column("embedding"))
    ///     .await?;
    /// for record in &errors.records {
    ///     println!("{}: {}", record.error_type, record.error_message);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn function_errors(
        &self,
        request: FunctionErrorsRequest,
    ) -> Result<crate::function::FunctionErrors> {
        self.inner.function_errors(&request).await
    }

    /// Quarantine current failures, or release them with `quarantined=false`.
    /// Normal and automatic Function refreshes skip quarantined rows.
    /// Requires Enterprise workflow version 1 or later.
    ///
    /// ```
    /// # use lancedb::Table;
    /// use lancedb::function::FunctionQuarantineOptions;
    /// # async fn quarantine(table: &Table) -> lancedb::Result<()> {
    /// let count = table.quarantine_function_errors(
    ///     "embedding",
    ///     FunctionQuarantineOptions {
    ///         after_attempts: Some(3),
    ///         ..Default::default()
    ///     },
    /// ).await?;
    /// println!("quarantined {count} rows");
    /// # Ok(())
    /// # }
    /// ```
    pub async fn quarantine_function_errors(
        &self,
        column: &str,
        options: crate::function::FunctionQuarantineOptions,
    ) -> Result<u64> {
        self.inner
            .quarantine_function_errors(column, &options)
            .await
    }

    /// Read the producing Function version and job for each returned row.
    /// Inspect `truncated` before treating this as a complete snapshot.
    /// Requires Enterprise workflow version 1 or later.
    ///
    /// ```
    /// # use lancedb::Table;
    /// use lancedb::function::FunctionProvenanceOptions;
    /// # async fn provenance(table: &Table) -> lancedb::Result<()> {
    /// let values = table.function_provenance(
    ///     "embedding", FunctionProvenanceOptions::default(),
    /// ).await?;
    /// if !values.truncated {
    ///     for value in values.records {
    ///         println!("{:?}: {}", value.row_id, value.function_version);
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn function_provenance(
        &self,
        column: &str,
        options: crate::function::FunctionProvenanceOptions,
    ) -> Result<crate::function::FunctionProvenance> {
        self.inner.function_provenance(column, &options).await
    }

    /// Change a column's name, data type, or nullability.
    ///
    /// Each alteration must specify at least one of `rename`, `data_type`, or
    /// `nullable`. Returns [`Error::InvalidInput`] before applying any changes
    /// if an alteration does not specify any of these fields.
    ///
    /// Local tables reject renaming source or vector columns referenced by
    /// [`EmbeddingDefinition`] or `embedding_functions` schema metadata to
    /// preserve the embedding binding.
    pub async fn alter_columns(
        &self,
        alterations: &[ColumnAlteration],
    ) -> Result<AlterColumnsResult> {
        for alteration in alterations {
            if alteration.rename.is_none()
                && alteration.nullable.is_none()
                && alteration.data_type.is_none()
            {
                return Err(Error::InvalidInput {
                    message: format!(
                        "One of rename, nullable or data_type must be specified for path '{}'",
                        alteration.path
                    ),
                });
            }
        }
        self.inner.alter_columns(alterations).await
    }

    /// Update per-field (column) metadata.
    ///
    /// Each [`FieldMetadataUpdate`] is merged into the field's existing metadata
    /// by default; use [`FieldMetadataUpdate::remove`] to delete a key, or
    /// [`FieldMetadataUpdate::replace`] to swap the field's entire metadata map.
    ///
    /// The following keys are treated specially, by convention, and should be
    /// used when appropriate:
    ///
    /// - `lancedb:description`: for a human-readable description of a field.
    /// - `lancedb:tag:<name>`: for a user-defined key-value tag, where the suffix
    ///   names the tag category; e.g. `lancedb:tag:model: "clip"`.
    /// - `lancedb:status`: for status options (`production`, `candidate`,
    ///   `deprecated`, `archived`) to designate the current life cycle state of
    ///   this column.
    pub async fn update_field_metadata(
        &self,
        updates: &[FieldMetadataUpdate],
    ) -> Result<UpdateFieldMetadataResult> {
        self.inner.update_field_metadata(updates).await
    }

    /// Remove columns from the table.
    ///
    /// Local tables reject dropping source or vector columns referenced by
    /// [`EmbeddingDefinition`] or `embedding_functions` schema metadata to
    /// preserve the embedding binding.
    pub async fn drop_columns(&self, columns: &[&str]) -> Result<DropColumnsResult> {
        self.inner.drop_columns(columns).await
    }

    /// Set the unenforced primary key for this table to a single column.
    ///
    /// "Unenforced" means LanceDB does not check uniqueness on writes; the
    /// column is recorded in the schema as the primary key so that features
    /// such as `merge_insert` can use it.
    ///
    /// Only single-column primary keys are supported, and the key cannot be
    /// changed once set — calling this on a table that already has an
    /// unenforced primary key fails. `columns` is an iterable for binding
    /// ergonomics but must yield exactly one column:
    ///
    /// - `table.set_unenforced_primary_key(["id"])`
    pub async fn set_unenforced_primary_key<I, S>(&self, columns: I) -> Result<()>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let owned: Vec<String> = columns.into_iter().map(Into::into).collect();
        let borrowed: Vec<&str> = owned.iter().map(String::as_str).collect();
        self.inner.set_unenforced_primary_key(&borrowed).await
    }

    /// Install an [`RTEWriteSpec`] on this table, selecting Lance's MemWAL
    /// LSM-style write path for future `merge_insert` calls.
    ///
    /// [`RTEWriteSpec`] chooses one of three sharding strategies:
    ///
    /// - [`RTEWriteSpec::bucket`] — hash-bucket writes by a scalar column.
    /// - [`RTEWriteSpec::identity`] — shard by the raw value of a scalar column.
    /// - [`RTEWriteSpec::unsharded`] — route every write to a single shard.
    ///
    /// Every spec requires the table to declare an unenforced primary key
    /// ([`Table::set_unenforced_primary_key`]); otherwise this fails.
    ///
    /// A table carries one spec: this fails while one is installed, since the
    /// SSTables already written were homed under it.
    /// [`Table::disable_rte`] removes one.
    ///
    /// # Example
    ///
    /// ```
    /// # use lancedb::table::{RTEWriteSpec, Table};
    /// # async fn example(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// table
    ///     .enable_rte(
    ///         RTEWriteSpec::bucket("id", 16).with_maintained_indexes(vec!["id_idx".to_string()]),
    ///     )
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn enable_rte(&self, spec: RTEWriteSpec) -> Result<()> {
        self.inner.enable_rte(spec).await
    }

    /// [`Table::enable_rte`], refused unless `check` passes on the version the
    /// spec is installed on.
    ///
    /// `check` runs on the latest version, after `enable_rte`'s own validations
    /// and before the install commits on that version. If Lance rejects the
    /// install for a commit that landed in between (a retryable conflict, such
    /// as a `CompositeOperation`), the latest version is checked out and
    /// `check` runs again, a bounded number of times. Commits Lance rebases
    /// the install over, such as `UpdateConfig` and `UpdateBases`, are not
    /// re-checked: write the state `check` reads as a `CompositeOperation`.
    pub async fn enable_rte_with_precondition(
        &self,
        spec: RTEWriteSpec,
        check: RtePrecondition,
    ) -> Result<()> {
        self.inner.enable_rte_with_precondition(spec, check).await
    }

    /// Remove the [`RTEWriteSpec`] from this table, reverting to the standard
    /// `merge_insert` write path.
    ///
    /// Errors if no spec is currently set, or if the RTE still holds rows that
    /// have not been merged into the base table, since removing it would drop
    /// them.
    pub async fn disable_rte(&self) -> Result<()> {
        self.inner.disable_rte().await
    }

    /// Read the [`RTEWriteSpec`] currently installed on this table.
    ///
    /// `Ok(None)` means the RTE write path is not enabled at all — no spec has
    /// been set, or one was removed with [`Table::disable_rte`]. That
    /// is a different answer from a spec whose
    /// [`RTEWriteSpec::maintained_indexes`] is `None`, which is an installed
    /// spec selecting indexes automatically.
    ///
    /// The spec read back is the one that was installed, selection included:
    /// `None` maintains every supported index the table has now or gains
    /// later, `[]` maintains none, and a non-empty list maintains exactly
    /// those. All three round-trip.
    ///
    /// # Example
    ///
    /// ```
    /// # use lancedb::table::Table;
    /// # async fn example(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// if let Some(spec) = table.get_rte_spec().await? {
    ///     println!("RTE write path enabled: {:?}", spec);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn get_rte_spec(&self) -> Result<Option<RTEWriteSpec>> {
        self.inner.get_rte_spec().await
    }

    /// Read Enterprise table overrides for this table.
    ///
    /// Table overrides configure Enterprise-managed background behavior such as
    /// automatic compaction, cleanup, and reindex execution. Local tables return
    /// `NotSupported` because they do not have an Enterprise background planner
    /// consuming these overrides.
    pub async fn get_table_overrides(&self) -> Result<TableOverrides> {
        self.inner.get_table_overrides().await
    }

    /// Merge Enterprise table overrides into the current stored overrides.
    ///
    /// Fetches the current overrides, recursively merges nested objects locally,
    /// then sends the complete replacement using REST PUT. Other values replace
    /// existing values; unrelated fields from the read snapshot are preserved.
    /// This read-modify-write is not atomic: concurrent edits can be overwritten,
    /// even to unrelated fields. Coordinate writers when concurrent edits must
    /// be preserved. An empty update only reads and returns the current overrides.
    ///
    /// Unlike this SDK method, CLI `set` and REST PUT replace the overrides object
    /// without merging. Use [`Self::reset_table_overrides`] to clear all overrides.
    /// Supported only on remote Enterprise tables.
    pub async fn update_table_overrides(
        &self,
        overrides: TableOverrides,
    ) -> Result<TableOverrides> {
        self.inner.update_table_overrides(overrides).await
    }

    /// Clear Enterprise table overrides for this table.
    pub async fn reset_table_overrides(&self) -> Result<TableOverrides> {
        self.inner.reset_table_overrides().await
    }

    /// Converge this table's RTE write path into its base table.
    ///
    /// One `flush` to freeze every memtable into an SSTable, then compaction triggers
    /// until every generation that existed at that moment has reached base.
    /// The loop runs client-side, reading progress from `get_rte_stats`, so
    /// there is no held socket and nothing to reconcile if you drop this
    /// future partway through.
    ///
    /// **Best-effort.** Generations created *after* the opening flush are
    /// deliberately not waited on — that is what lets this terminate on a
    /// table taking writes. Idempotent and safe on a cadence: an
    /// already-converged table costs two round trips and triggers nothing.
    ///
    /// **No deadline, and the caller owns that.** It returns when the target
    /// SSTables are gone, propagates a terminal server fault, and
    /// otherwise waits however long the server takes. A slow table and a
    /// stuck one are the same picture from here: the compactor pool is shared
    /// across every table on the node, so a checkpoint queued behind
    /// unrelated work is indistinguishable from one that is merging. Wrap
    /// this in `tokio::time::timeout` for a wall-clock bound; abandoning it
    /// partway costs nothing.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use lancedb::Table;
    /// # async fn example(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let before = table.get_rte_stats(false).await?;
    /// table.checkpoint_rte().await?;
    /// let after = table.get_rte_stats(false).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn checkpoint_rte(&self) -> Result<()> {
        checkpoint::checkpoint_rte(self).await
    }

    /// Freeze every table shard's active memtable into an SSTable without touching the
    /// base table.
    ///
    /// Independently useful: flushing makes memtable rows readable from an SSTable at
    /// a lower per-query cost. On a node that has not claimed this table it
    /// claims it and replays the WAL log first — reporting "nothing to flush"
    /// without replaying would lie about durable data.
    pub async fn flush_rte(&self) -> Result<()> {
        self.inner.flush_rte().await
    }

    /// Run one bounded SSTable compaction pass per table shard, reporting what
    /// it merged and what is left.
    ///
    /// One pass, not convergence: that bounds each request's cost and gives a
    /// caller driving its own cadence a progress signal per round trip.
    pub async fn compact_rte(&self) -> Result<()> {
        self.inner.compact_rte().await
    }

    /// Read live per-table-shard RTE state.
    ///
    /// Answers "how far behind is my fresh tier", "which table shard is hot", and
    /// "why is my fresh-tier vector search brute-force". Mutates no table
    /// state, though on a node that has not claimed this table it claims it,
    /// exactly as a read would.
    ///
    /// `include_sstable_rows` reports a row count per SSTable. Off by
    /// default: each count opens an uncached Lance dataset, and
    /// `checkpoint_rte` polls this needing only generation numbers.
    ///
    /// `Ok(None)` only when the RTE write path is not enabled, matching
    /// [`Table::get_rte_spec`]. Stats is fresh-tier only, so with the
    /// WAL off there is no manifest to report and a struct of zeros would
    /// read as measurements.
    ///
    /// Do not build a checkpoint's termination on this: the completion
    /// predicate lives in the `flush` and `compact` responses.
    pub async fn get_rte_stats(&self, include_sstable_rows: bool) -> Result<Option<RTEStats>> {
        self.inner.get_rte_stats(include_sstable_rows).await
    }

    /// Drain and close any cached RTE shard writers held for this table.
    ///
    /// When an [`RTEWriteSpec`] is installed, `merge_insert` opens RTE shard
    /// writers and caches them for reuse across calls. This closes them,
    /// flushing pending data; writers reopen lazily on the next `merge_insert`.
    /// It is a no-op when no writers are cached.
    pub async fn close_rte_writers(&self) -> Result<()> {
        self.inner.close_rte_writers().await
    }

    /// Retrieve the version of the table
    ///
    /// LanceDb supports versioning.  Every operation that modifies the table increases
    /// version.  As long as a version hasn't been deleted you can `[Self::checkout]` that
    /// version to view the data at that point.  In addition, you can `[Self::restore]` the
    /// version to replace the current table with a previous version.
    pub async fn version(&self) -> Result<u64> {
        self.inner.version().await
    }

    /// Compare two persisted versions of this table on its current branch.
    ///
    /// `from_version` is exclusive and `to_version` is inclusive. Both accept
    /// a version number (starting at 1) or a tag on the current branch.
    /// Omitting `to_version` uses the version this handle currently sees,
    /// including a time-travel [`Self::checkout`]. The endpoints are resolved
    /// once when this method is called, so moving a tag or advancing the table
    /// later does not change the delta, and the table's own checkout state is
    /// left untouched.
    ///
    /// The returned [`TableDelta`] streams the rows inserted, updated,
    /// upserted, or deleted between the endpoints. Those row-level readers
    /// require stable row ids at both endpoints; create the table with
    /// `storage_options={"new_table_enable_stable_row_ids": "true"}` to enable
    /// them. [`TableDelta::list_transactions`] works without stable row ids.
    /// Equal valid versions produce empty streams with the same schemas.
    ///
    /// Reversed ranges, version 0, missing versions or tags, and tags from a
    /// different branch are rejected. A row-level range that contains a
    /// `Restore`, or whose transaction history is incomplete, is rejected
    /// because the restored snapshot can retain older row-version metadata that
    /// the delta readers would omit; recompute the checkpoint with a full
    /// rescan and reinitialize it at the end version. Remote tables return
    /// [`Error::NotSupported`].
    ///
    /// ```no_run
    /// # use lancedb::table::DeltaRef;
    /// # async fn example(table: &lancedb::Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let delta = table.delta(1u64, Some(DeltaRef::Version(table.version().await?))).await?;
    /// let _inserted = delta.inserted_rows().await?;
    /// let transactions = delta.list_transactions().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn delta(
        &self,
        from_version: impl Into<DeltaRef>,
        to_version: Option<DeltaRef>,
    ) -> Result<TableDelta> {
        self.inner.delta(from_version.into(), to_version).await
    }

    /// Return a new table handle pinned to the exact revision currently visible.
    ///
    /// This is used when asynchronous preparation must remain consistent with
    /// the revision used for a later read.
    #[doc(hidden)]
    pub async fn checkout_current(&self) -> Result<Self> {
        let inner = self.inner.checkout_current().await?;
        Ok(Self {
            inner,
            database: self.database.clone(),
            embedding_registry: self.embedding_registry.clone(),
            source_collect_threshold_bytes: self.source_collect_threshold_bytes,
        })
    }

    /// Checks out a specific version of the Table
    ///
    /// Any read operation on the table will now access the data at the checked out version.
    /// As a consequence, calling this method will disable any read consistency interval
    /// that was previously set.
    ///
    /// This is a read-only operation that turns the table into a sort of "view"
    /// or "detached head".  Other table instances will not be affected.  To make the change
    /// permanent you can use the `[Self::restore]` method.
    ///
    /// Any operation that modifies the table will fail while the table is in a checked
    /// out state.
    ///
    /// To return the table to a normal state use `[Self::checkout_latest]`
    pub async fn checkout(&self, version: u64) -> Result<()> {
        self.inner.checkout(version).await
    }

    /// Pin this table to the highest retained version on its branch whose commit time
    /// is at or before `timestamp`. The lookup uses the commit times reported by the
    /// backend in the branch's version history and returns an error if none qualifies.
    /// Use [`Self::checkout_latest`] to resume reading the latest version.
    ///
    /// Some Enterprise servers report commit times in whole milliseconds. A commit
    /// later in the cutoff millisecond can qualify. To read the same snapshot again,
    /// record both [`Self::current_branch`] and [`Self::version`] after checkout
    /// and reopen that branch at the recorded version.
    ///
    /// ```
    /// use chrono::{DateTime, Utc};
    /// use lancedb::Table;
    ///
    /// # async fn read_as_of(table: &Table, cutoff: DateTime<Utc>) -> lancedb::Result<()> {
    /// table.checkout_as_of(cutoff).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn checkout_as_of(&self, timestamp: DateTime<Utc>) -> Result<()> {
        self.inner.checkout_as_of(timestamp).await
    }

    /// Checks out a specific version of the Table by tag
    ///
    /// On Enterprise tables, the tag must belong to this handle's branch. Use
    /// [`Self::checkout_branch`] to obtain a handle for another branch first.
    /// A failed Enterprise tag checkout leaves the handle unchanged.
    ///
    /// Any read operation on the table will now access the data at the version referenced by the tag.
    /// As a consequence, calling this method will disable any read consistency interval
    /// that was previously set.
    ///
    /// On Embedded tables, a tag can select a read-only snapshot on another branch.
    /// [`Self::checkout_latest`] returns to the handle's original branch. Restoring
    /// a snapshot from another branch is rejected before writing; open that branch
    /// with [`Self::checkout_branch`] before restoring its tag.
    ///
    /// This is a read-only operation that turns the table into a sort of "view"
    /// or "detached head".  Other table instances will not be affected.  To make the change
    /// permanent you can use the `[Self::restore]` method.
    ///
    /// Any operation that modifies the table will fail while the table is in a checked
    /// out state.
    ///
    /// To return the table to a normal state use `[Self::checkout_latest]`
    pub async fn checkout_tag(&self, tag: &str) -> Result<()> {
        self.inner.checkout_tag(tag).await
    }

    /// Ensures the table is pointing at the latest version
    ///
    /// This can be used to manually update a table when the read_consistency_interval is None
    /// It can also be used to undo a `[Self::checkout]` operation
    pub async fn checkout_latest(&self) -> Result<()> {
        self.inner.checkout_latest().await
    }

    /// Restore the table to the currently checked out version
    ///
    /// Embedded tables reject a snapshot on another branch before writing. Open
    /// that branch with [`Self::checkout_branch`] before restoring its tag.
    ///
    /// This operation will fail if checkout has not been called previously
    ///
    /// This operation will overwrite the latest version of the table with a
    /// previous version.  Any changes made since the checked out version will
    /// no longer be visible.
    ///
    /// Once the operation concludes the table will no longer be in a checked
    /// out state and the read_consistency_interval, if any, will apply.
    pub async fn restore(&self) -> Result<()> {
        self.inner.restore().await
    }

    /// List all the versions of the table
    pub async fn list_versions(&self) -> Result<Vec<Version>> {
        self.inner.list_versions().await
    }

    /// Run the index maintenance stage of [`Self::optimize`].
    ///
    /// See [`OptimizeOptions`] for selecting indices, merging segments, and retraining.
    /// LanceDB Enterprise returns [`Error::NotSupported`] for this action.
    ///
    /// ```
    /// use lancedb::{Table, table::OptimizeOptions};
    /// # async fn update_index(table: &Table) -> lancedb::Result<()> {
    /// let mut options = OptimizeOptions::default();
    /// options.index_names = Some(vec!["id_idx".into()]);
    /// table.optimize_indices(options).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn optimize_indices(&self, options: OptimizeOptions) -> Result<()> {
        self.optimize(OptimizeAction::Index(options)).await?;
        Ok(())
    }

    /// List all indices that have been created with [`Self::create_index`].
    ///
    /// On older remote servers, indices named `.`, `..` or the empty string are
    /// omitted because their statistics cannot be requested safely. Enriched
    /// listings include these entries without requesting their statistics.
    pub async fn list_indices(&self) -> Result<Vec<IndexConfig>> {
        self.inner.list_indices().await
    }

    /// Tokenize a full-text search query using the tokenizer configured on an FTS index.
    ///
    /// This runs on the client and downloads supported Jieba and Lindera dictionaries
    /// on first use. For an Enterprise index, the client dictionary must match the
    /// server's dictionary. Set `LANCE_LANGUAGE_MODEL_HOME` to use preinstalled
    /// model files and disable downloads.
    pub async fn tokenize(&self, query: &str, index_name: &str) -> Result<Vec<FtsToken>> {
        let indices = self.inner.list_indices().await?;
        let matches = indices
            .iter()
            .filter(|idx| idx.name == index_name)
            .collect::<Vec<_>>();
        let index = match matches.as_slice() {
            [index] => *index,
            [] => {
                return Err(Error::InvalidInput {
                    message: format!("No index named '{}'", index_name),
                });
            }
            _ => {
                return Err(Error::InvalidInput {
                    message: format!("Index name '{}' is ambiguous", index_name),
                });
            }
        };
        if index.index_type != IndexType::FTS {
            return Err(Error::InvalidInput {
                message: format!("Index '{}' is not a full text search index", index_name),
            });
        }
        self.tokenize_with_index(query, index, index_name).await
    }

    /// Tokenize a full-text search query using the tokenizer configured on the
    /// FTS index for a column.
    ///
    /// The column must have exactly one FTS index. See [`Self::tokenize`] for
    /// client dictionary setup and Enterprise requirements.
    pub async fn tokenize_with_column(&self, query: &str, column: &str) -> Result<Vec<FtsToken>> {
        let schema = self.inner.schema().await?;
        let (column, _) = resolve_arrow_field_path(schema.as_ref(), column)?;
        let indices = self.inner.list_indices().await?;
        let matches = indices
            .iter()
            .filter(|idx| {
                idx.index_type == IndexType::FTS
                    && idx.columns.len() == 1
                    && idx.columns[0] == column
            })
            .collect::<Vec<_>>();
        let index = match matches.as_slice() {
            [index] => *index,
            [] => {
                return Err(Error::InvalidInput {
                    message: format!("Column '{}' does not have a full text search index", column),
                });
            }
            _ => {
                return Err(Error::InvalidInput {
                    message: format!(
                        "Column '{}' has multiple full text search indexes; tokenization by column is ambiguous",
                        column
                    ),
                });
            }
        };
        self.tokenize(query, &index.name).await
    }

    async fn tokenize_with_index(
        &self,
        query: &str,
        index: &IndexConfig,
        index_name: &str,
    ) -> Result<Vec<FtsToken>> {
        let selector_description = format!("index name '{}'", index_name);
        let details = index
            .index_details
            .as_deref()
            .ok_or_else(|| Error::InvalidInput {
                message: format!(
                    "Full text search index '{}' for {} does not include tokenizer details",
                    index.name, selector_description
                ),
            })?;
        let params = serde_json::from_str::<InvertedIndexParams>(details).map_err(|err| {
            Error::InvalidInput {
                message: format!(
                    "Failed to parse tokenizer details for full text search index '{}' for {}: {}",
                    index.name, selector_description, err
                ),
            }
        })?;
        let tokenizer = lance_index::pbold::InvertedIndexDetails::try_from(&params)?
            .base_tokenizer
            .unwrap_or_default();
        if let Some(model) = crate::index::tokenizer_model::Model::for_name(&tokenizer) {
            model.ensure_async().await?;
        }
        tokenize_with_params(query, &params).map_err(|err| match err {
            Error::InvalidInput { message } => {
                let mut message = format!(
                    "{} for full text search index '{}' for {}",
                    message, index.name, selector_description
                );
                if tokenizer == "jieba"
                    || tokenizer.starts_with("jieba/")
                    || tokenizer.starts_with("lindera/")
                {
                    message.push_str(&format!(
                        ". tokenize() runs on the client: the '{}' tokenizer is rebuilt \
                         in this process from the index metadata, so its model files must \
                         be available under LANCE_LANGUAGE_MODEL_HOME and, for Enterprise \
                         tables, match the files the server uses",
                        tokenizer
                    ));
                }
                Error::InvalidInput { message }
            }
            err => err,
        })
    }

    /// Get the table URI (storage location)
    ///
    /// Returns the full storage location of the table (e.g., S3/GCS path).
    /// In LanceDB Enterprise, this fetches the location from the server via describe.
    pub async fn uri(&self) -> Result<String> {
        self.inner.uri().await
    }

    /// Get the storage options used when opening this table, if any.
    ///
    /// Warning: This is an internal API and the return value is subject to change.
    #[deprecated(since = "0.25.0", note = "Use initial_storage_options() instead")]
    pub async fn storage_options(&self) -> Option<HashMap<String, String>> {
        #[allow(deprecated)]
        self.inner.storage_options().await
    }

    /// Get the initial storage options that were passed in when opening this table.
    ///
    /// For dynamically refreshed options (e.g., credential vending), use [`Self::latest_storage_options`].
    ///
    /// Warning: This is an internal API and the return value is subject to change.
    pub async fn initial_storage_options(&self) -> Option<HashMap<String, String>> {
        self.inner.initial_storage_options().await
    }

    /// Get the latest storage options, refreshing from provider if configured.
    ///
    /// This method is useful for credential vending scenarios where storage options
    /// may be refreshed dynamically. If no dynamic provider is configured, this
    /// returns the initial static options.
    ///
    /// Warning: This is an internal API and the return value is subject to change.
    pub async fn latest_storage_options(&self) -> Result<Option<HashMap<String, String>>> {
        self.inner.latest_storage_options().await
    }

    /// Get explicit static per-base storage options currently bound on this handle.
    ///
    /// Non-exportable Rust-only object store wrappers or dynamic credential
    /// providers on a base binding are not serialized into the returned map.
    ///
    /// Warning: This is an internal API and the return value is subject to change.
    pub async fn base_storage_options(&self) -> Result<HashMap<String, HashMap<String, String>>> {
        self.inner.base_storage_options().await
    }

    /// Return the authoritative `(base_id -> base_path)` mapping from the current manifest.
    #[doc(hidden)]
    pub async fn manifest_base_paths(&self) -> Result<HashMap<u32, String>> {
        self.inner.manifest_base_paths().await
    }

    /// Get statistics about an index.
    /// Returns None if the index does not exist.
    /// Remote tables reject empty names, `.` and `..` to prevent URL normalization.
    pub async fn index_stats(
        &self,
        index_name: impl AsRef<str>,
    ) -> Result<Option<IndexStatistics>> {
        self.inner.index_stats(index_name.as_ref()).await
    }

    /// Drop an index from the table.
    ///
    /// Remote tables reject empty names, `.` and `..` to prevent URL normalization.
    /// Legacy indices named `.` or `..` can still be dropped through a native
    /// connection with direct access to the dataset. On managed remote tables,
    /// these indices require server-side cleanup. Other existing and generated
    /// names remain addressable.
    ///
    /// This does not delete the index from disk, it just removes it from the table.
    /// To delete the index, run [`Self::optimize()`] after dropping the index.
    ///
    /// Use [`Self::list_indices()`] to find the names of the indices.
    pub async fn drop_index(&self, name: &str) -> Result<()> {
        self.inner.drop_index(name).await
    }

    /// Prewarm an index in the table.
    ///
    /// This is a hint to the database that the index will be accessed in the
    /// future and should be loaded into memory if possible.  This can reduce
    /// cold-start latency for subsequent queries.
    ///
    /// This call initiates prewarming and returns once the request is accepted.
    /// It is idempotent and safe to call from multiple clients concurrently.
    ///
    /// It is generally wasteful to call this if the index does not fit into the
    /// available cache.  Not all index types support prewarming; unsupported
    /// indices will silently ignore the request.
    ///
    /// Use [`Self::list_indices()`] to find the names of the indices.
    /// Remote tables reject empty names, `.` and `..` to prevent URL normalization.
    pub async fn prewarm_index(&self, name: &str) -> Result<()> {
        self.inner.prewarm_index(name).await
    }

    /// Prewarm data for the table.
    ///
    /// This is a hint to the database that the given columns will be accessed in
    /// the future and the database should prefetch the data if possible.  This
    /// can reduce cold-start latency for subsequent queries.  Currently only
    /// supported in LanceDB Enterprise.
    ///
    /// This call initiates prewarming and returns once the request is accepted.
    /// Remote tables use SQL PREWARM and require Flight SQL connectivity.
    /// Use [`Self::prewarm_data_async`] to retain the durable job handle.
    /// Repeated submissions can create distinct jobs; warming cached data is safe.
    ///
    /// This operation has a large upfront cost but can speed up future queries
    /// that need to fetch the given columns.  Large columns such as embeddings
    /// or binary data may not be practical to prewarm.  This feature is intended
    /// for workloads that issue many queries against the same columns.
    ///
    /// If `columns` is `None`, all columns are prewarmed.
    pub async fn prewarm_data(&self, columns: Option<Vec<String>>) -> Result<()> {
        self.inner.prewarm_data(columns).await
    }

    /// Submit a durable data-cache prewarm job through SQL and return when accepted.
    ///
    /// The handle tracks the warming job, rather than the SQL submission. Use
    /// [`Job::wait`] to wait for warming to finish, or save [`Job::id`] and
    /// reopen it through [`crate::Connection::open_job`]. A wait timeout or
    /// dropping the handle does not cancel the job. Waiting returns the reported
    /// [`PrewarmDataResult`]; unavailable measurements remain `None`.
    ///
    /// Requires a compatible remote server with SQL PREWARM support and Flight
    /// SQL connectivity. Under Standard authorization, submission requires
    /// Select on the table and Usage on its database and namespace hierarchy.
    /// Status and waiting use the generic HTTP job APIs; events and cancellation
    /// retain their separate privileges. Unsupported servers are not retried
    /// through REST or with requested settings removed. Local tables are unsupported.
    /// Historical-version checkouts are unsupported; use `checkout_latest()` first.
    /// After [`Job::refresh`], the pinned source version is in [`Job::spec`].
    ///
    /// ```no_run
    /// # async fn warm(table: &lancedb::Table) -> lancedb::Result<()> {
    /// use lancedb::table::PrewarmDataOptions;
    /// let job = table.prewarm_data_async(PrewarmDataOptions::new()
    ///     .columns(["video"])
    ///     .filter("quality > 0.7")
    ///     .concurrency(4)).await?;
    /// job.wait().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn prewarm_data_async(
        &self,
        options: PrewarmDataOptions,
    ) -> Result<Job<PrewarmDataResult>> {
        self.inner.prewarm_data_async(options).await
    }

    /// Preview data-cache prewarm using the same options as [`Self::prewarm_data_async`].
    ///
    /// Requires LanceDB Enterprise with structured SQL PREWARM previews and
    /// SELECT permission plus database/namespace usage. Reads metadata without
    /// submitting a warming job. A later submission plans its own snapshot.
    /// Historical-version and Embedded handles are unsupported.
    ///
    /// ```no_run
    /// # async fn preview(table: &lancedb::Table) -> lancedb::Result<()> {
    /// use lancedb::table::PrewarmDataOptions;
    /// let plan = table.explain_prewarm_data(PrewarmDataOptions::new()
    ///     .columns(["video"]).filter("quality > 0.7")).await?;
    /// println!("version={}, selected={}", plan.table_version, plan.pruning.selected_fragments);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn explain_prewarm_data(
        &self,
        options: PrewarmDataOptions,
    ) -> Result<PrewarmDataPlan> {
        self.inner.explain_prewarm_data(options).await
    }

    /// Poll until the columns are fully indexed. Will return Error::Timeout if the columns
    /// are not fully indexed within the timeout.
    pub async fn wait_for_index(
        &self,
        index_names: &[&str],
        timeout: std::time::Duration,
    ) -> Result<()> {
        self.inner.wait_for_index(index_names, timeout).await
    }

    /// Get the tags manager.
    pub async fn tags(&self) -> Result<Box<dyn Tags + '_>> {
        self.inner.tags().await
    }

    /// Create a new branch from `from` (a version, tag, or branch)
    pub async fn create_branch(
        &self,
        name: &str,
        from: impl Into<lance::dataset::refs::Ref>,
    ) -> Result<Self> {
        let inner = self.inner.create_branch(name, from.into()).await?;
        Ok(Self {
            inner,
            database: self.database.clone(),
            embedding_registry: self.embedding_registry.clone(),
            source_collect_threshold_bytes: self.source_collect_threshold_bytes,
        })
    }

    /// Check out an existing branch and return a handle scoped to it.
    ///
    /// With `version` set, the returned handle is pinned to that version of the
    /// branch: a read-only, detached view (as with [`Self::checkout`]). With
    /// `version` as `None` it tracks the branch's latest and stays writable.
    ///
    /// ```
    /// # use lancedb::Table;
    /// # async fn f(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let exp_at_v3 = table.checkout_branch("exp", Some(3)).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn checkout_branch(&self, name: &str, version: Option<u64>) -> Result<Self> {
        let inner = self.inner.checkout_branch_version(name, version).await?;
        Ok(Self {
            inner,
            database: self.database.clone(),
            embedding_registry: self.embedding_registry.clone(),
            source_collect_threshold_bytes: self.source_collect_threshold_bytes,
        })
    }

    /// List the branches of the table.
    pub async fn list_branches(&self) -> Result<HashMap<String, BranchContents>> {
        self.inner.list_branches().await
    }

    /// Delete a branch.
    pub async fn delete_branch(&self, name: &str) -> Result<()> {
        self.inner.delete_branch(name).await
    }

    /// Diff a branch against main. Remote only.
    pub async fn diff_branch(&self, from_branch: &str) -> Result<BranchDiff> {
        self.inner.diff_branch(from_branch).await
    }

    /// Cherry-pick a branch onto main, or dry-run. Remote only.
    /// HTTP 409 still returns [`Ok`] with [`CherryPickStatus::Failed`].
    pub async fn cherry_pick(&self, from_branch: &str, dry_run: bool) -> Result<CherryPickResult> {
        self.inner.cherry_pick(from_branch, dry_run).await
    }

    /// The branch of the visible snapshot, or `None` for `main`.
    /// During Embedded tag time travel this can differ from the original branch
    /// that `checkout_latest` returns to.
    pub fn current_branch(&self) -> Option<String> {
        self.inner.current_branch()
    }

    /// Retrieve table and fragment statistics.
    ///
    /// In LanceDB Enterprise, statistics for a checked-out version require
    /// server support for versioned table statistics. Older servers return
    /// statistics for the latest version of the selected branch.
    pub async fn stats(&self) -> Result<TableStatistics> {
        self.inner.stats().await
    }
}

pub struct NativeTags {
    dataset: dataset::DatasetConsistencyWrapper,
}
#[async_trait]
impl Tags for NativeTags {
    async fn list(&self) -> Result<HashMap<String, TagContents>> {
        let dataset = self.dataset.get().await?;
        Ok(dataset.tags().list().await?)
    }

    async fn get_version(&self, tag: &str) -> Result<u64> {
        let dataset = self.dataset.get().await?;
        Ok(dataset.tags().get_version(tag).await?)
    }

    async fn create(&mut self, tag: &str, version: u64) -> Result<()> {
        let dataset = self.dataset.get().await?;
        dataset.tags().create(tag, version).await?;
        Ok(())
    }

    async fn delete(&mut self, tag: &str) -> Result<()> {
        let dataset = self.dataset.get().await?;
        dataset.tags().delete(tag).await?;
        Ok(())
    }

    async fn update(&mut self, tag: &str, version: u64) -> Result<()> {
        let dataset = self.dataset.get().await?;
        dataset.tags().update(tag, version).await?;
        Ok(())
    }
}

pub trait NativeTableExt {
    /// Cast as [`NativeTable`], or return None it if is not a [`NativeTable`].
    fn as_native(&self) -> Option<&NativeTable>;
}

impl NativeTableExt for Arc<dyn BaseTable> {
    fn as_native(&self) -> Option<&NativeTable> {
        self.as_any().downcast_ref::<NativeTable>()
    }
}

/// A table in a LanceDB database.
#[derive(Clone)]
pub struct NativeTable {
    name: String,
    namespace: Vec<String>,
    id: String,
    uri: String,
    pub(crate) dataset: dataset::DatasetConsistencyWrapper,
    // This comes from the connection options. We store here so we can pass down
    // to the dataset when we recreate it (for example, in checkout_latest).
    read_consistency_interval: Option<std::time::Duration>,
    // Optional namespace client for namespace operations (e.g., managed versioning).
    // pub(crate) so query.rs can access the field for server-side query execution.
    pub(crate) namespace_client: Option<Arc<dyn LanceNamespace>>,
    // Operations to push down to the namespace server.
    // pub(crate) so query.rs can access the field for server-side query execution.
    pub(crate) pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
    // Read-freshness baseline; `Some` only for namespace-backed tables.
    freshness: Option<TableFreshness>,
    // Memtable index kinds this handle's LSM writes maintain, shared with its
    // clones and branch handles.
    mem_index_registry: Arc<std::sync::RwLock<MemIndexRegistry>>,
}

impl std::fmt::Debug for NativeTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeTable")
            .field("name", &self.name)
            .field("namespace", &self.namespace)
            .field("id", &self.id)
            .field("uri", &self.uri)
            .field("read_consistency_interval", &self.read_consistency_interval)
            .field("namespace_client", &self.namespace_client)
            .field("pushdown_operations", &self.pushdown_operations)
            .finish()
    }
}

impl std::fmt::Display for NativeTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "NativeTable({}, uri={}, read_consistency_interval={})",
            self.name,
            self.uri,
            match self.read_consistency_interval {
                None => {
                    "None".to_string()
                }
                Some(duration) => {
                    format!("{}s", duration.as_secs_f64())
                }
            }
        )
    }
}

impl NativeTable {
    /// Opens an existing Table
    ///
    /// # Arguments
    ///
    /// * `uri` - The uri to a [NativeTable]
    /// * `name` - The table name
    ///
    /// # Returns
    ///
    /// * A [NativeTable] object.
    pub async fn open(uri: &str) -> Result<Self> {
        let name = Self::get_table_name(uri)?;
        Self::open_with_params(
            uri,
            &name,
            vec![],
            None,
            None,
            None,
            None,
            HashSet::new(),
            None,
        )
        .await
    }

    /// Open a native table at a retained version of the dataset at `uri`.
    ///
    /// The version is selected during the dataset open. The returned handle is
    /// read-only until it checks out the latest version. `params` supplies the
    /// session, storage options, and commit handler for the dataset.
    ///
    /// ```
    /// use lancedb::table::{BaseTable, NativeTable};
    ///
    /// async fn count_snapshot(uri: &str, version: u64) -> lancedb::Result<usize> {
    ///     let table = NativeTable::open_at_version(uri, "events", version, Default::default()).await?;
    ///     let rows = table.count_rows(None).await?;
    ///     table.checkout_latest().await?;
    ///     Ok(rows)
    /// }
    /// ```
    pub async fn open_at_version(
        uri: &str,
        name: &str,
        version: u64,
        params: ReadParams,
    ) -> Result<Self> {
        Self::open_at_version_with_base_store_params(uri, name, version, params, HashMap::new())
            .await
    }

    /// Open a native table at a retained version with explicit external base grants.
    ///
    /// ```
    /// use std::collections::HashMap;
    /// use lance_io::object_store::ObjectStoreParams;
    /// use lancedb::table::{BaseTable, NativeTable};
    ///
    /// # async fn count_snapshot(
    /// #     uri: &str,
    /// #     version: u64,
    /// #     base_uri: String,
    /// # ) -> lancedb::Result<usize> {
    /// let base_store_params = HashMap::from([(base_uri, ObjectStoreParams::default())]);
    /// let table = NativeTable::open_at_version_with_base_store_params(
    ///     uri,
    ///     "events",
    ///     version,
    ///     Default::default(),
    ///     base_store_params,
    /// )
    /// .await?;
    /// table.count_rows(None).await
    /// # }
    /// ```
    pub async fn open_at_version_with_base_store_params(
        uri: &str,
        name: &str,
        version: u64,
        params: ReadParams,
        base_store_params: HashMap<String, ObjectStoreParams>,
    ) -> Result<Self> {
        Self::open_native(
            uri,
            name,
            Vec::new(),
            None,
            Some(params),
            None,
            None,
            HashSet::new(),
            None,
            None,
            Some(version),
            base_store_params,
        )
        .await
    }

    /// Opens an existing Table
    ///
    /// # Arguments
    ///
    /// * `uri` - The physical URI of the table
    /// * `name` The Table name
    /// * `params` The [ReadParams] to use when opening the table
    /// * `namespace_client` - Optional namespace client for storage options and managed commits.
    ///   An explicit storage options provider in `params` takes precedence.
    /// * `pushdown_operations` - Operations to push down to the namespace server
    /// * `managed_versioning` - Whether managed versioning is enabled. If None and namespace_client
    ///   is provided, the value will be fetched via describe_table.
    ///
    /// # Returns
    ///
    /// * A [NativeTable] object.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_with_params(
        uri: &str,
        name: &str,
        namespace: Vec<String>,
        write_store_wrapper: Option<Arc<dyn WrappingObjectStore>>,
        params: Option<ReadParams>,
        read_consistency_interval: Option<std::time::Duration>,
        namespace_client: Option<Arc<dyn LanceNamespace>>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
        managed_versioning: Option<bool>,
    ) -> Result<Self> {
        Self::open_with_base_store_params(
            uri,
            name,
            namespace,
            write_store_wrapper,
            params,
            read_consistency_interval,
            namespace_client,
            pushdown_operations,
            managed_versioning,
            HashMap::new(),
        )
        .await
    }

    /// Opens an existing Table with explicit external base grants.
    ///
    /// ```
    /// use std::collections::{HashMap, HashSet};
    /// use lance_io::object_store::ObjectStoreParams;
    /// use lancedb::table::{BaseTable, NativeTable};
    ///
    /// # async fn open_clone(uri: &str, source_uri: String) -> lancedb::Result<usize> {
    /// let base_store_params = HashMap::from([(source_uri, ObjectStoreParams::default())]);
    /// let table = NativeTable::open_with_base_store_params(
    ///     uri,
    ///     "cloned",
    ///     Vec::new(),
    ///     None,
    ///     None,
    ///     None,
    ///     None,
    ///     HashSet::new(),
    ///     None,
    ///     base_store_params,
    /// )
    /// .await?;
    /// table.count_rows(None).await
    /// # }
    /// ```
    #[allow(clippy::too_many_arguments)]
    pub async fn open_with_base_store_params(
        uri: &str,
        name: &str,
        namespace: Vec<String>,
        write_store_wrapper: Option<Arc<dyn WrappingObjectStore>>,
        params: Option<ReadParams>,
        read_consistency_interval: Option<std::time::Duration>,
        namespace_client: Option<Arc<dyn LanceNamespace>>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
        managed_versioning: Option<bool>,
        base_store_params: HashMap<String, ObjectStoreParams>,
    ) -> Result<Self> {
        Self::open_native(
            uri,
            name,
            namespace,
            write_store_wrapper,
            params,
            read_consistency_interval,
            namespace_client,
            pushdown_operations,
            managed_versioning,
            None,
            None,
            base_store_params,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn open_at_snapshot_with_base_store_params(
        uri: &str,
        name: &str,
        namespace: Vec<String>,
        write_store_wrapper: Option<Arc<dyn WrappingObjectStore>>,
        params: Option<ReadParams>,
        read_consistency_interval: Option<std::time::Duration>,
        namespace_client: Option<Arc<dyn LanceNamespace>>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
        managed_versioning: Option<bool>,
        branch: Option<&str>,
        version: Option<u64>,
        base_store_params: HashMap<String, ObjectStoreParams>,
    ) -> Result<Self> {
        Self::open_native(
            uri,
            name,
            namespace,
            write_store_wrapper,
            params,
            read_consistency_interval,
            namespace_client,
            pushdown_operations,
            managed_versioning,
            branch,
            version,
            base_store_params,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn open_native(
        uri: &str,
        name: &str,
        namespace: Vec<String>,
        write_store_wrapper: Option<Arc<dyn WrappingObjectStore>>,
        params: Option<ReadParams>,
        read_consistency_interval: Option<std::time::Duration>,
        namespace_client: Option<Arc<dyn LanceNamespace>>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
        managed_versioning: Option<bool>,
        branch: Option<&str>,
        version: Option<u64>,
        base_store_params: HashMap<String, ObjectStoreParams>,
    ) -> Result<Self> {
        let params = params.unwrap_or_default();
        let mut params = match write_store_wrapper.clone() {
            Some(wrapper) => params.patch_with_store_wrapper(wrapper)?,
            None => params,
        };
        let caller_base_scoped_options = params
            .store_options
            .as_ref()
            .and_then(ObjectStoreParams::storage_options)
            .cloned();
        let mut namespace_base_scoped_options = None;
        let mut namespace_refresh_provider: Option<Arc<dyn StorageOptionsProvider>> = None;

        if let Some(namespace_client) = &namespace_client {
            let mut table_id = namespace.clone();
            table_id.push(name.to_string());
            let explicit_provider = params
                .store_options
                .as_ref()
                .and_then(|options| options.storage_options_accessor.as_deref())
                .is_some_and(StorageOptionsAccessor::has_provider);

            // Vending needs a seed even when managed versioning is known.
            // Share the describe response when both are needed.
            let (managed_versioning, initial_namespace_options) = match managed_versioning {
                Some(value) if explicit_provider => (value, None),
                _ => {
                    let response = namespace_client
                        .describe_table(DescribeTableRequest {
                            id: Some(table_id.clone()),
                            vend_credentials: (!explicit_provider).then_some(true),
                            ..Default::default()
                        })
                        .await
                        .map_err(|e| Error::Runtime {
                            message: format!("Failed to describe table via namespace client: {e}"),
                        })?;
                    (
                        managed_versioning
                            .or(response.managed_versioning)
                            .unwrap_or(false),
                        response.storage_options,
                    )
                }
            };

            if managed_versioning {
                let external_store = LanceNamespaceExternalManifestStore::for_table_uri(
                    namespace_client.clone(),
                    table_id.clone(),
                    uri,
                )?;
                params.commit_handler = Some(Arc::new(ExternalManifestCommitHandler {
                    external_manifest_store: Arc::new(external_store),
                }));
            }
            if !explicit_provider {
                namespace_base_scoped_options = initial_namespace_options.clone();
                namespace_refresh_provider =
                    Some(Arc::new(LanceNamespaceStorageOptionsProvider::new(
                        namespace_client.clone(),
                        table_id.clone(),
                    )));
                let store_options = params.store_options.get_or_insert_with(Default::default);
                let caller_options = store_options.storage_options().cloned().unwrap_or_default();
                store_options.storage_options_accessor =
                    Some(LayeredStorageOptionsProvider::namespace_accessor(
                        namespace_client.clone(),
                        table_id,
                        caller_options,
                        initial_namespace_options,
                    ));
            }
        }

        let caller_grants = (!base_store_params.is_empty()).then(|| base_store_params.clone());
        if let Some(branch) = branch {
            Self::validate_branch_name(branch, "branch name")?;
        }
        let build_dataset = |grants: HashMap<String, ObjectStoreParams>,
                             snapshot_version: Option<u64>|
         -> Result<DatasetBuilder> {
            let mut builder = DatasetBuilder::from_uri(uri).with_read_params(params.clone());
            for (base_path, store_params) in grants {
                let store_params = match write_store_wrapper.clone() {
                    Some(wrapper) => Some(store_params)
                        .patch_with_store_wrapper(wrapper)?
                        .expect("patching Some(ObjectStoreParams) returns Some"),
                    None => store_params,
                };
                builder = builder.with_base_store_params(base_path, store_params);
            }
            if let Some(branch) = branch {
                builder = builder.with_branch(branch, snapshot_version);
            } else if let Some(snapshot_version) = snapshot_version {
                builder = builder.with_version(snapshot_version);
            }
            Ok(builder)
        };

        let mut dataset = match build_dataset(base_store_params, version)?.load().await {
            Ok(dataset) => dataset,
            Err(e @ lance::Error::DatasetNotFound { .. }) => {
                // The manifest load is the existence check. A physical prefix may be
                // from a concurrent or abandoned create, so it cannot refine this error.
                return Err(Error::TableNotFound {
                    name: name.to_string(),
                    source: Box::new(e),
                });
            }
            Err(e) => return Err(e.into()),
        };
        if let Some(caller_grants) = caller_grants {
            dataset = Self::reconfigure_manifest_base_store_params(
                dataset,
                &caller_grants,
                caller_base_scoped_options.as_ref(),
                namespace_base_scoped_options.as_ref(),
                namespace_refresh_provider,
                write_store_wrapper.clone(),
                build_dataset,
            )
            .await?;
        }

        let dataset = if version.is_some() {
            DatasetConsistencyWrapper::new_time_travel(dataset, read_consistency_interval)
        } else {
            crate::docs::check_table_maintenance_warnings(&dataset, uri).await;
            DatasetConsistencyWrapper::new_latest(dataset, read_consistency_interval)
        };
        let id = Self::build_id(&namespace, name);

        Ok(Self {
            name: name.to_string(),
            namespace,
            id,
            uri: uri.to_string(),
            dataset,
            read_consistency_interval,
            namespace_client,
            pushdown_operations,
            freshness: None,
            mem_index_registry: Default::default(),
        })
    }

    /// Wrap an already-opened Lance [`Dataset`] as a [`NativeTable`] while
    /// preserving its resolved snapshot and per-base store bindings.
    pub(crate) async fn from_dataset(
        dataset: lance::Dataset,
        name: &str,
        namespace: Vec<String>,
        read_consistency_interval: Option<std::time::Duration>,
        namespace_client: Option<Arc<dyn LanceNamespace>>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
    ) -> Self {
        let uri = dataset.uri().to_string();
        crate::docs::check_table_maintenance_warnings(&dataset, &uri).await;
        let dataset = DatasetConsistencyWrapper::new_latest(dataset, read_consistency_interval);
        let id = Self::build_id(&namespace, name);
        Self {
            name: name.to_string(),
            namespace,
            id,
            uri,
            dataset,
            read_consistency_interval,
            namespace_client,
            pushdown_operations,
            freshness: None,
            mem_index_registry: Default::default(),
        }
    }

    /// Maintain the memtable index kinds in `registry` when this table writes
    /// through its [`RTEWriteSpec`], and accept them when
    /// [`RTEWriteSpec::with_maintained_indexes`] names one.
    ///
    /// The registry belongs to this handle, its clones and its branch handles,
    /// and is not stored with the table: a handle opened separately starts from
    /// Lance's built-ins. Set it before the handle's first LSM write; writers
    /// already open keep the registry they were opened with. LanceDB Embedded only,
    /// reached through [`Table::as_native`].
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use lancedb::Table;
    /// # use lancedb::table::{RTEWriteSpec, MemIndexRegistry, mem_index::MemIndexPlugin};
    /// # async fn example(
    /// #     table: &Table,
    /// #     plugin: Arc<dyn MemIndexPlugin>,
    /// # ) -> Result<(), Box<dyn std::error::Error>> {
    /// let registry = MemIndexRegistry::default().with_plugin(plugin)?;
    /// if let Some(native) = table.as_native() {
    ///     native.set_mem_index_registry(registry);
    /// }
    /// let spec = RTEWriteSpec::unsharded().with_maintained_indexes(vec!["region_bitmap".to_string()]);
    /// table.enable_rte(spec).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn set_mem_index_registry(&self, registry: MemIndexRegistry) {
        *self
            .mem_index_registry
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = registry;
    }

    pub(crate) fn mem_index_registry(&self) -> MemIndexRegistry {
        self.mem_index_registry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Set the namespace client for server-side query execution.
    ///
    /// When set, queries will be executed on the namespace server instead of locally.
    pub fn with_namespace_client(mut self, namespace_client: Arc<dyn LanceNamespace>) -> Self {
        self.namespace_client = Some(namespace_client);
        self
    }

    /// Attach the read-freshness baseline handle (namespace connections only).
    pub(crate) fn with_freshness(mut self, freshness: TableFreshness) -> Self {
        self.freshness = Some(freshness);
        self
    }

    /// Build a sibling `NativeTable` with the same identity but a different
    /// (independent) dataset wrapper — used to hand out branch-scoped handles.
    fn with_dataset(&self, dataset: dataset::DatasetConsistencyWrapper) -> Self {
        Self {
            name: self.name.clone(),
            namespace: self.namespace.clone(),
            id: self.id.clone(),
            uri: self.uri.clone(),
            dataset,
            read_consistency_interval: self.read_consistency_interval,
            namespace_client: self.namespace_client.clone(),
            pushdown_operations: self.pushdown_operations.clone(),
            freshness: self.freshness.clone(),
            mem_index_registry: self.mem_index_registry.clone(),
        }
    }

    /// Bump the read-freshness baseline; no-op for non-namespace tables.
    fn bump_freshness(&self) {
        if let Some(freshness) = &self.freshness {
            freshness.bump();
        }
    }

    fn validate_branch_name(name: &str, field: &str) -> Result<()> {
        if name.is_empty() {
            return Err(Error::InvalidInput {
                message: format!("{field} must be a non-empty string"),
            });
        }
        Ok(())
    }

    /// Canonicalize local namespace table locations to a normalized local path
    /// without a trailing separator so `create_from_namespace` (`declare_table`)
    /// and `open_from_namespace` (`describe_table`) agree on `Dataset::uri()` and
    /// `SnapshotIdentity`, while preserving branch suffixes (e.g. `.../tree/<branch>`).
    pub(crate) fn canonicalize_namespace_table_uri(uri: &str) -> String {
        fn normalize_local_path(path: &std::path::Path) -> Option<String> {
            let normalized: std::path::PathBuf = path.components().collect();
            normalized.to_str().map(str::to_owned)
        }

        match url::Url::parse(uri) {
            Ok(url)
                if url.scheme() == "file" && url.query().is_none() && url.fragment().is_none() =>
            {
                url.to_file_path()
                    .ok()
                    .and_then(|path| {
                        path.to_str()
                            .and_then(|s| lance_io::object_store::uri_to_url(s).ok())
                            .and_then(|u| u.to_file_path().ok())
                            .or(Some(path))
                    })
                    .and_then(|path| normalize_local_path(&path))
                    .unwrap_or_else(|| uri.to_string())
            }
            Ok(url) if url.scheme().len() == 1 && cfg!(windows) => {
                lance_io::object_store::uri_to_url(uri)
                    .ok()
                    .and_then(|u| u.to_file_path().ok())
                    .and_then(|path| normalize_local_path(&path))
                    .unwrap_or_else(|| uri.to_string())
            }
            Ok(_) => uri.to_string(),
            Err(_) => lance_io::object_store::uri_to_url(uri)
                .ok()
                .and_then(|u| u.to_file_path().ok())
                .and_then(|path| normalize_local_path(&path))
                .unwrap_or_else(|| uri.to_string()),
        }
    }

    /// Opens an existing Table using a namespace client.
    ///
    /// This method uses `DatasetBuilder::from_namespace` to open the table, which
    /// automatically fetches the table location and storage options from the namespace.
    /// This eliminates the need to pre-fetch and merge storage options before opening.
    ///
    /// # Arguments
    ///
    /// * `namespace_client` - The namespace client to use for fetching table metadata
    /// * `name` - The table name
    /// * `namespace` - The namespace path (e.g., vec!["parent", "child"])
    /// * `write_store_wrapper` - Optional wrapper for the object store on write path
    /// * `params` - Optional read parameters
    /// * `read_consistency_interval` - Optional interval for read consistency
    /// * `pushdown_operations` - Operations to push down to the namespace server.
    ///   When `QueryTable` is included, queries will be executed on the namespace server.
    /// * `session` - Optional session for object stores and caching
    ///
    /// # Returns
    ///
    /// * A [NativeTable] object.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_from_namespace(
        namespace_client: Arc<dyn LanceNamespace>,
        name: &str,
        namespace: Vec<String>,
        write_store_wrapper: Option<Arc<dyn WrappingObjectStore>>,
        params: Option<ReadParams>,
        read_consistency_interval: Option<std::time::Duration>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
        session: Option<Arc<lance::session::Session>>,
    ) -> Result<Self> {
        Self::open_from_namespace_with_base_store_params(
            namespace_client,
            name,
            namespace,
            write_store_wrapper,
            params,
            read_consistency_interval,
            pushdown_operations,
            session,
            HashMap::new(),
        )
        .await
    }

    /// Opens a table from a Lance namespace with explicit external base grants.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_from_namespace_with_base_store_params(
        namespace_client: Arc<dyn LanceNamespace>,
        name: &str,
        namespace: Vec<String>,
        write_store_wrapper: Option<Arc<dyn WrappingObjectStore>>,
        params: Option<ReadParams>,
        read_consistency_interval: Option<std::time::Duration>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
        session: Option<Arc<lance::session::Session>>,
        base_store_params: HashMap<String, ObjectStoreParams>,
    ) -> Result<Self> {
        Self::open_from_namespace_at_snapshot_with_base_store_params(
            namespace_client,
            name,
            namespace,
            write_store_wrapper,
            params,
            read_consistency_interval,
            pushdown_operations,
            session,
            None,
            None,
            base_store_params,
        )
        .await
    }

    /// Opens a table from a Lance namespace directly at an optional `(branch, version)`
    /// snapshot with explicit external base grants.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn open_from_namespace_at_snapshot_with_base_store_params(
        namespace_client: Arc<dyn LanceNamespace>,
        name: &str,
        namespace: Vec<String>,
        write_store_wrapper: Option<Arc<dyn WrappingObjectStore>>,
        params: Option<ReadParams>,
        read_consistency_interval: Option<std::time::Duration>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
        session: Option<Arc<lance::session::Session>>,
        branch: Option<&str>,
        version: Option<u64>,
        base_store_params: HashMap<String, ObjectStoreParams>,
    ) -> Result<Self> {
        let mut params = params.unwrap_or_default();

        // Set the session in read params
        if let Some(sess) = session {
            params.session(sess);
        }

        // patch the params if we have a write store wrapper
        let mut params = match write_store_wrapper.clone() {
            Some(wrapper) => params.patch_with_store_wrapper(wrapper)?,
            None => params,
        };

        // Build table_id from namespace + name
        let mut table_id = namespace.clone();
        table_id.push(name.to_string());

        // Fetch table location, storage options, and managed versioning from
        // the namespace, then canonicalize local file locations so
        // `open_from_namespace` and `create_from_namespace` agree on
        // `dataset.uri()` and `SnapshotIdentity`.
        let response = namespace_client
            .describe_table(DescribeTableRequest {
                id: Some(table_id.clone()),
                vend_credentials: Some(true),
                ..Default::default()
            })
            .await
            .map_err(|e| {
                map_namespace_lance_error(lance::Error::namespace_source(Box::new(e)), name)
            })?;

        let raw_location = response.location.ok_or_else(|| {
            map_namespace_lance_error(
                lance::Error::namespace_source(Box::new(std::io::Error::other(
                    "Table location not found in namespace response",
                ))),
                name,
            )
        })?;
        let table_uri = Self::canonicalize_namespace_table_uri(&raw_location);

        let managed_store_active =
            response.managed_versioning == Some(true) && params.commit_handler.is_none();
        let managed_commit_handler: Option<Arc<dyn lance_table::io::commit::CommitHandler>> =
            if managed_store_active {
                #[allow(deprecated)]
                let table_root = match params
                    .store_options
                    .as_ref()
                    .and_then(|opts| opts.object_store.as_ref())
                {
                    Some((_, url)) => object_store::path::Path::from(url.path()),
                    None => {
                        let registry = params
                            .session
                            .as_ref()
                            .map(|s| s.store_registry())
                            .unwrap_or_default();
                        lance_io::object_store::ObjectStore::extract_path_from_uri(
                            registry, &table_uri,
                        )?
                    }
                };
                let external_store = LanceNamespaceExternalManifestStore::new(
                    namespace_client.clone(),
                    table_id.clone(),
                    table_root,
                );
                Some(Arc::new(ExternalManifestCommitHandler {
                    external_manifest_store: Arc::new(external_store),
                }))
            } else {
                None
            };

        let namespace_storage_options = response.storage_options;
        let namespace_base_scoped_options = namespace_storage_options.clone();
        let caller_base_scoped_options = params
            .store_options
            .as_ref()
            .and_then(ObjectStoreParams::storage_options)
            .cloned();

        // Preserve an explicit caller provider/accessor; otherwise layer static
        // caller options onto the live namespace provider so refresh keeps
        // working and namespace values retain precedence over caller options.
        let store_options = match params.store_options.take() {
            Some(mut store_options) => {
                if let Some(accessor) = store_options.get_accessor() {
                    if let Some(provider) = accessor.provider().cloned() {
                        if let Some(ns_opts) = namespace_storage_options.filter(|o| !o.is_empty()) {
                            let mut merged = accessor
                                .initial_storage_options()
                                .cloned()
                                .unwrap_or_default();
                            merged.extend(ns_opts);
                            store_options.storage_options_accessor = Some(Arc::new(
                                StorageOptionsAccessor::with_initial_and_provider(merged, provider),
                            ));
                        }
                    } else {
                        let caller_options = accessor
                            .initial_storage_options()
                            .cloned()
                            .unwrap_or_default();
                        store_options.storage_options_accessor =
                            Some(LayeredStorageOptionsProvider::namespace_accessor(
                                namespace_client.clone(),
                                table_id.clone(),
                                caller_options,
                                namespace_storage_options,
                            ));
                    }
                } else if let Some(ns_opts) = namespace_storage_options {
                    store_options.storage_options_accessor =
                        Some(LayeredStorageOptionsProvider::namespace_accessor(
                            namespace_client.clone(),
                            table_id.clone(),
                            HashMap::new(),
                            Some(ns_opts),
                        ));
                }
                Some(store_options)
            }
            None => namespace_storage_options.map(|ns_opts| ObjectStoreParams {
                storage_options_accessor: Some(LayeredStorageOptionsProvider::namespace_accessor(
                    namespace_client.clone(),
                    table_id.clone(),
                    HashMap::new(),
                    Some(ns_opts),
                )),
                ..Default::default()
            }),
        };
        let caller_grants = (!base_store_params.is_empty()).then(|| base_store_params.clone());
        if let Some(branch) = branch {
            Self::validate_branch_name(branch, "branch name")?;
        }
        let build_dataset = |grants: HashMap<String, ObjectStoreParams>,
                             snapshot_version: Option<u64>|
         -> Result<DatasetBuilder> {
            let mut builder = DatasetBuilder::from_uri(&table_uri);
            if let Some(commit_handler) = managed_commit_handler.clone() {
                builder = builder.with_commit_handler(commit_handler);
            }
            if let Some(store_options) = store_options.clone() {
                builder = builder.with_store_params(store_options);
            }
            for (base_path, store_params) in grants {
                let store_params = match write_store_wrapper.clone() {
                    Some(wrapper) => Some(store_params)
                        .patch_with_store_wrapper(wrapper)?
                        .expect("patching Some(ObjectStoreParams) returns Some"),
                    None => store_params,
                };
                builder = builder.with_base_store_params(base_path, store_params);
            }
            if let Some(branch) = branch {
                builder = builder.with_branch(branch, snapshot_version);
            } else if let Some(snapshot_version) = snapshot_version {
                builder = builder.with_version(snapshot_version);
            }
            Ok(builder.with_read_params(params.clone()))
        };

        let mut dataset = build_dataset(base_store_params, version)?
            .load()
            .await
            .map_err(|e| match e {
                lance::Error::DatasetNotFound { .. } => Error::TableNotFound {
                    name: name.to_string(),
                    source: Box::new(e),
                },
                e => e.into(),
            })?;

        if let Some(caller_grants) = caller_grants {
            let namespace_refresh_provider: Arc<dyn StorageOptionsProvider> = Arc::new(
                LanceNamespaceStorageOptionsProvider::new(namespace_client.clone(), table_id),
            );
            dataset = Self::reconfigure_manifest_base_store_params(
                dataset,
                &caller_grants,
                caller_base_scoped_options.as_ref(),
                namespace_base_scoped_options.as_ref(),
                Some(namespace_refresh_provider),
                write_store_wrapper.clone(),
                build_dataset,
            )
            .await?;
        }

        if branch.is_none()
            && managed_store_active
            && let Some(resolved_branch) = dataset.manifest().branch.as_deref()
        {
            return Err(lance::Error::internal(format!(
                "open of branch 'main' resolved a manifest belonging to branch '{resolved_branch}'"
            ))
            .into());
        }

        // Retain the catalog-resolved table root URI (matching listing opens and
        // checkout_branch), rather than dataset.uri() which carries `/tree/<branch>`.
        let uri = table_uri;
        let dataset = if version.is_some() {
            DatasetConsistencyWrapper::new_time_travel(dataset, read_consistency_interval)
        } else {
            DatasetConsistencyWrapper::new_latest(dataset, read_consistency_interval)
        };
        let id = Self::build_id(&namespace, name);

        let stored_namespace_client = (!pushdown_operations.is_empty()).then_some(namespace_client);

        Ok(Self {
            name: name.to_string(),
            namespace,
            id,
            uri,
            dataset,
            read_consistency_interval,
            namespace_client: stored_namespace_client,
            pushdown_operations,
            freshness: None,
            mem_index_registry: Default::default(),
        })
    }

    /// Resolve `base_<id>.*` storage options onto bare exact-path caller grants
    /// and canonicalize exact-grant URI spellings to the verified manifest's
    /// authoritative `(id, path)` entries.
    ///
    /// - Explicit caller grants (any parent prefix grant, any non-empty static
    ///   options, or any credential provider) keep their options/provider
    ///   authoritative and untouched.
    /// - When a caller exact grant differs from the manifest `base.path` only
    ///   in normalized URI spelling (e.g. trailing slash), replaces the caller
    ///   key with `base.path` via a clean reload so Lance's exact string lookup
    ///   in `store_params_for_base` never misses and falls back to primary
    ///   store options, and `matching_base_params` sees no duplicate prefix.
    /// - When a namespace provider vended `base_<id>.*`, attaches a live
    ///   [`StorageOptionsAccessor::scoped_to_base`] backed by
    ///   [`BaseScopedOnlyStorageOptionsProvider`] so expired per-base
    ///   credentials refresh from the namespace without ever falling back to
    ///   primary-store or sibling-base credentials.
    async fn reconfigure_manifest_base_store_params<F>(
        dataset: lance::Dataset,
        caller_grants: &HashMap<String, ObjectStoreParams>,
        caller_base_scoped_options: Option<&HashMap<String, String>>,
        namespace_base_scoped_options: Option<&HashMap<String, String>>,
        namespace_refresh_provider: Option<Arc<dyn StorageOptionsProvider>>,
        write_store_wrapper: Option<Arc<dyn WrappingObjectStore>>,
        build_dataset: F,
    ) -> Result<lance::Dataset>
    where
        F: FnOnce(HashMap<String, ObjectStoreParams>, Option<u64>) -> Result<DatasetBuilder>,
    {
        let caller_scoped_all = caller_base_scoped_options
            .map(BaseScopedOnlyStorageOptionsProvider::filter_base_scoped)
            .unwrap_or_default();
        let ns_scoped_all = namespace_base_scoped_options
            .map(BaseScopedOnlyStorageOptionsProvider::filter_base_scoped)
            .unwrap_or_default();

        let base_only_parent = (!ns_scoped_all.is_empty())
            .then(|| {
                namespace_refresh_provider.map(|provider| {
                    BaseScopedOnlyStorageOptionsProvider::parent_accessor(
                        caller_scoped_all.clone(),
                        &ns_scoped_all,
                        provider,
                    )
                })
            })
            .flatten();

        let extract_scoped = |opts: &HashMap<String, String>, target_id: u32| {
            opts.iter()
                .filter_map(|(key, value)| {
                    let (id, name) = lance_io::object_store::parse_base_scoped_key(key)?;
                    (id == target_id).then(|| (name.to_owned(), value.clone()))
                })
                .collect::<HashMap<String, String>>()
        };

        let mut updates: Vec<(String, String, ObjectStoreParams)> = Vec::new();
        for base in dataset.manifest().base_paths.values() {
            // Rank candidates with Lance's exact `matching_base_params` specificity
            // tuple `(components, prefix == &base.path)` so an exact string key
            // always beats an equivalent trailing-slash spelling deterministically,
            // and equal-specificity ambiguity errors are preserved.
            let mut best: Option<((usize, bool), &String, &ObjectStoreParams)> = None;
            let mut ambiguous = false;
            for (prefix, grant_params) in caller_grants {
                let Some(components) = lance_io::object_store::storage_prefix_match(
                    prefix,
                    &base.path,
                    grant_params.storage_options(),
                )
                .ok()
                .flatten() else {
                    continue;
                };
                let specificity = (components, prefix == &base.path);
                match best {
                    Some((best_specificity, _, _)) if best_specificity > specificity => {}
                    Some((best_specificity, _, _)) if best_specificity == specificity => {
                        ambiguous = true;
                    }
                    _ => {
                        best = Some((specificity, prefix, grant_params));
                        ambiguous = false;
                    }
                }
            }
            if ambiguous {
                return Err(Error::InvalidInput {
                    message: format!(
                        "Multiple equally specific base_store_params bindings match {}",
                        base.path
                    ),
                });
            }
            let Some((_, matched_prefix, grant_params)) = best else {
                continue;
            };
            // Determine whether the selected grant refers to the exact same normalized
            // location as `base.path` only after Lance's specificity selection.
            let is_exact = matched_prefix == &base.path
                || lance_io::object_store::normalized_storage_location(
                    matched_prefix,
                    grant_params.storage_options(),
                )
                .ok()
                .zip(
                    lance_io::object_store::normalized_storage_location(
                        &base.path,
                        grant_params.storage_options(),
                    )
                    .ok(),
                )
                .is_some_and(|(a, b)| a == b);
            if !is_exact {
                continue;
            }

            let has_explicit_opts = grant_params
                .storage_options()
                .is_some_and(|opts| !opts.is_empty());
            let has_provider = grant_params
                .get_accessor()
                .is_some_and(|accessor| accessor.provider().is_some());
            let ns_scoped = extract_scoped(&ns_scoped_all, base.id);
            let caller_scoped = extract_scoped(&caller_scoped_all, base.id);
            let needs_rebind = !has_explicit_opts
                && !has_provider
                && (!ns_scoped.is_empty() || !caller_scoped.is_empty());
            let needs_key_rename = matched_prefix != &base.path;
            if !needs_rebind && !needs_key_rename {
                continue;
            }

            let updated = if needs_rebind {
                let accessor = if !ns_scoped.is_empty()
                    && let Some(parent) = &base_only_parent
                {
                    parent.scoped_to_base(Some(base.id))
                } else {
                    let mut merged = caller_scoped;
                    merged.extend(ns_scoped);
                    Arc::new(StorageOptionsAccessor::with_static_options(merged))
                };
                let mut updated = grant_params.clone();
                updated.storage_options_accessor = Some(accessor);
                updated
            } else {
                // Preserve explicit caller options/provider (or bare default
                // params) intact; only canonicalize the map key to `base.path`.
                grant_params.clone()
            };

            updates.push((matched_prefix.clone(), base.path.clone(), updated));
        }

        if updates.is_empty() {
            return Ok(dataset);
        }

        // Fast path: every updated grant already uses the manifest's exact string key.
        if updates
            .iter()
            .all(|(matched_prefix, base_path, _)| matched_prefix == base_path)
        {
            let mut refreshed_bases = HashMap::with_capacity(updates.len());
            for (_, base_path, updated) in updates {
                let updated = match write_store_wrapper.clone() {
                    Some(wrapper) => Some(updated)
                        .patch_with_store_wrapper(wrapper)?
                        .expect("patching Some(ObjectStoreParams) returns Some"),
                    None => updated,
                };
                refreshed_bases.insert(base_path, updated);
            }
            return Ok(dataset
                .reconfigure(lance::dataset::DatasetRuntimeConfig {
                    base_store_params: refreshed_bases,
                    ..Default::default()
                })
                .await?);
        }

        // Spelling-canonicalization path: `Dataset::reconfigure` only extends
        // `base_store_params`, so inserting `base.path` alongside a trailing-slash
        // variant would trigger duplicate-specificity ambiguity in
        // `matching_base_params`. Reload the exact snapshot already resolved by
        // the first open (`dataset.version().version`) on the original table root
        // so concurrent head advances cannot swap the manifest underneath these
        // bindings.
        let resolved_version = dataset.version().version;
        let mut canonical_grants = caller_grants.clone();
        for (matched_prefix, _, _) in &updates {
            canonical_grants.remove(matched_prefix);
        }
        for (_, base_path, updated) in updates {
            canonical_grants.insert(base_path, updated);
        }
        Ok(build_dataset(canonical_grants, Some(resolved_version))?
            .load()
            .await?)
    }

    fn get_table_name(uri: &str) -> Result<String> {
        let path = Path::new(uri);
        let name = path
            .file_stem()
            .ok_or(Error::TableNotFound {
                name: uri.to_string(),
                source: format!("Could not extract table name from URI: '{}'", uri).into(),
            })?
            .to_str()
            .ok_or(Error::InvalidTableName {
                name: uri.to_string(),
                reason: "Table name is not valid URL".to_string(),
            })?;
        Ok(name.to_string())
    }

    fn build_id(namespace: &[String], name: &str) -> String {
        if namespace.is_empty() {
            name.to_string()
        } else {
            let mut parts = namespace.to_vec();
            parts.push(name.to_string());
            parts.join("$")
        }
    }

    /// Returns whether this native table has an installed RTE / MemWAL write spec.
    ///
    /// When `version` is `Some(v)`, checks that exact dataset version so callers
    /// validating an already-opened snapshot cannot race with concurrent `enable_rte`.
    #[doc(hidden)]
    pub async fn has_rte_spec(&self, version: Option<u64>) -> Result<bool> {
        use lance::dataset::mem_wal::DatasetMemWalExt;
        let dataset = self.dataset.get().await?;
        let checked = match version {
            Some(v) if dataset.version().version != v => {
                Arc::new(dataset.checkout_version(v).await?)
            }
            _ => dataset,
        };
        Ok(checked.mem_wal_index_details().await?.is_some())
    }

    fn map_create_insert_error(name: &str, err: lance::Error) -> Error {
        if matches!(err, lance::Error::DatasetAlreadyExists { .. }) {
            return Error::TableAlreadyExists {
                name: name.to_string(),
            };
        }
        // In Lance v16.0.0-beta.11+, when a local CommitHandler returns
        // `CommitError::OtherError(DatasetAlreadyExists)` after another writer
        // committed version 1 under the opposite manifest naming scheme (V1 vs V2),
        // `verify_commit_outcome` sees a scheme mismatch and wraps the handler's
        // `DatasetAlreadyExists` inside `CommitStatusUnknownError`. Unwrap only
        // when the underlying source is explicitly `DatasetAlreadyExists` so
        // genuinely ambiguous I/O failures remain `CommitStatusUnknownError`.
        if err.is_commit_status_unknown() {
            let mut source: Option<&(dyn std::error::Error + 'static)> =
                std::error::Error::source(&err);
            while let Some(cur) = source {
                if let Some(lance_err) = cur.downcast_ref::<lance::Error>()
                    && matches!(lance_err, lance::Error::DatasetAlreadyExists { .. })
                {
                    return Error::TableAlreadyExists {
                        name: name.to_string(),
                    };
                }
                source = cur.source();
            }
        }
        err.into()
    }

    /// Creates a new Table
    ///
    /// # Arguments
    ///
    /// * `uri` - The URI to the table. When namespace is not empty, the caller must
    ///   provide an explicit URI (location) rather than deriving it from the table name.
    /// * `name` The Table name
    /// * `namespace` - The namespace path. When non-empty, an explicit URI must be provided.
    /// * `batches` RecordBatch to be saved in the database.
    /// * `params` - Write parameters.
    /// * `namespace_client` - Optional namespace client for namespace operations
    /// * `pushdown_operations` - Operations to push down to the namespace server
    ///
    /// # Returns
    ///
    /// * A [TableImpl] object.
    #[allow(clippy::too_many_arguments)]
    pub async fn create(
        uri: &str,
        name: &str,
        namespace: Vec<String>,
        batches: impl StreamingWriteSource,
        write_store_wrapper: Option<Arc<dyn WrappingObjectStore>>,
        params: Option<WriteParams>,
        read_consistency_interval: Option<std::time::Duration>,
        namespace_client: Option<Arc<dyn LanceNamespace>>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
    ) -> Result<Self> {
        let session = params.as_ref().and_then(|p| p.session.as_deref());
        let batches = computed_columns::admit_create_source(
            batches,
            session.and_then(lance::session::Session::datafusion_session),
        )?;
        // Default params uses format v1.
        let params = params.unwrap_or(WriteParams {
            ..Default::default()
        });
        // patch the params if we have a write store wrapper
        let mut params = match write_store_wrapper.clone() {
            Some(wrapper) => params.patch_with_store_wrapper(wrapper)?,
            None => params,
        };
        if write_store_wrapper.is_none() {
            crate::database::listing_staging::maybe_attach_atomic_initial_version_commit_handler(
                uri,
                &mut params,
            )
            .await?;
        }

        let insert_builder = InsertBuilder::new(uri).with_params(&params);
        let dataset = insert_builder
            .execute_stream(batches)
            .await
            .map_err(|e| Self::map_create_insert_error(name, e))?;

        let id = Self::build_id(&namespace, name);

        Ok(Self {
            name: name.to_string(),
            namespace,
            id,
            uri: uri.to_string(),
            dataset: DatasetConsistencyWrapper::new_latest(dataset, read_consistency_interval),
            read_consistency_interval,
            namespace_client,
            pushdown_operations,
            freshness: None,
            mem_index_registry: Default::default(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create_empty(
        uri: &str,
        name: &str,
        namespace: Vec<String>,
        schema: SchemaRef,
        write_store_wrapper: Option<Arc<dyn WrappingObjectStore>>,
        params: Option<WriteParams>,
        read_consistency_interval: Option<std::time::Duration>,
        namespace_client: Option<Arc<dyn LanceNamespace>>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
    ) -> Result<Self> {
        let data: Box<dyn Scannable> = Box::new(RecordBatch::new_empty(schema));
        Self::create(
            uri,
            name,
            namespace,
            data,
            write_store_wrapper,
            params,
            read_consistency_interval,
            namespace_client,
            pushdown_operations,
        )
        .await
    }

    /// Creates a new Table using a namespace client for storage options.
    ///
    /// This method sets up a `StorageOptionsProvider` from the namespace client,
    /// enabling automatic credential refresh for cloud storage. The namespace
    /// is used for:
    /// 1. Setting up storage options provider for credential vending
    /// 2. Optionally enabling server-side query execution
    ///
    /// # Arguments
    ///
    /// * `namespace_client` - The namespace client to use for storage options
    /// * `uri` - The URI to the table (obtained from create_empty_table response)
    /// * `name` - The table name
    /// * `namespace` - The namespace path (e.g., vec!["parent", "child"])
    /// * `batches` - RecordBatch to be saved in the database
    /// * `write_store_wrapper` - Optional wrapper for the object store on write path
    /// * `params` - Optional write parameters
    /// * `read_consistency_interval` - Optional interval for read consistency
    /// * `pushdown_operations` - Operations to push down to the namespace server
    ///
    /// # Returns
    ///
    /// * A [NativeTable] object.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_from_namespace(
        namespace_client: Arc<dyn LanceNamespace>,
        uri: &str,
        name: &str,
        namespace: Vec<String>,
        batches: impl StreamingWriteSource,
        write_store_wrapper: Option<Arc<dyn WrappingObjectStore>>,
        params: Option<WriteParams>,
        read_consistency_interval: Option<std::time::Duration>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
        session: Option<Arc<lance::session::Session>>,
    ) -> Result<Self> {
        let batches = computed_columns::admit_create_source(
            batches,
            session
                .as_deref()
                .and_then(lance::session::Session::datafusion_session),
        )?;
        // Build table_id from namespace + name for the storage options provider
        let mut table_id = namespace.clone();
        table_id.push(name.to_string());

        // Set up storage options provider from namespace
        let namespace_provider: Arc<dyn StorageOptionsProvider> = Arc::new(
            LanceNamespaceStorageOptionsProvider::new(namespace_client.clone(), table_id),
        );

        // Start with provided params or defaults
        let mut params = params.unwrap_or_default();

        // Set the session in write params
        if let Some(sess) = session {
            params.session = Some(sess);
        }

        // Ensure store_params exists and preserve an already-layered provider
        // from create_table, or attach the namespace provider to the caller's
        // initial options for other callers.
        let store_params = params
            .store_params
            .get_or_insert_with(ObjectStoreParams::default);
        let accessor = match store_params.storage_options_accessor.take() {
            Some(existing)
                if existing.provider().is_some()
                    && existing.initial_storage_options().is_some() =>
            {
                existing
            }
            Some(existing) => {
                let options = existing
                    .initial_storage_options()
                    .cloned()
                    .unwrap_or_default();
                let provider: Arc<dyn StorageOptionsProvider> = Arc::new(
                    LayeredStorageOptionsProvider::new(options.clone(), namespace_provider),
                );
                if options.is_empty() {
                    Arc::new(StorageOptionsAccessor::with_provider(provider))
                } else {
                    Arc::new(StorageOptionsAccessor::with_initial_and_provider(
                        options, provider,
                    ))
                }
            }
            None => Arc::new(StorageOptionsAccessor::with_provider(Arc::new(
                LayeredStorageOptionsProvider::new(HashMap::new(), namespace_provider),
            ))),
        };
        store_params.storage_options_accessor = Some(accessor);

        // Patch the params if we have a write store wrapper
        let mut params = match write_store_wrapper.clone() {
            Some(wrapper) => params.patch_with_store_wrapper(wrapper)?,
            None => params,
        };
        let uri = Self::canonicalize_namespace_table_uri(uri);
        if write_store_wrapper.is_none() {
            let staging_uri = url::Url::from_file_path(&uri)
                .map(|u| u.to_string())
                .unwrap_or_else(|_| uri.clone());
            crate::database::listing_staging::maybe_attach_atomic_initial_version_commit_handler(
                &staging_uri,
                &mut params,
            )
            .await?;
        }

        let insert_builder = InsertBuilder::new(&uri).with_params(&params);
        let dataset = insert_builder
            .execute_stream(batches)
            .await
            .map_err(|e| Self::map_create_insert_error(name, e))?;

        let id = Self::build_id(&namespace, name);

        let stored_namespace_client = (!pushdown_operations.is_empty()).then_some(namespace_client);

        Ok(Self {
            name: name.to_string(),
            namespace,
            id,
            uri,
            dataset: DatasetConsistencyWrapper::new_latest(dataset, read_consistency_interval),
            read_consistency_interval,
            namespace_client: stored_namespace_client,
            pushdown_operations,
            freshness: None,
            mem_index_registry: Default::default(),
        })
    }

    /// Refuse `operation` when this table is a materialized view.
    pub(crate) async fn ensure_not_a_view(&self, operation: &str) -> Result<()> {
        let dataset = self.dataset.get().await?;
        crate::materialized_view::ensure_not_a_view(
            &self.name,
            &dataset.schema().metadata,
            operation,
        )
    }

    /// Merge new data into this table.
    pub async fn merge(
        &mut self,
        batches: impl RecordBatchReader + Send + 'static,
        left_on: &str,
        right_on: &str,
    ) -> Result<()> {
        self.dataset.ensure_mutable()?;
        self.ensure_not_a_view("merge into").await?;
        let mut dataset = (*self.dataset.get().await?).clone();
        dataset.merge(batches, left_on, right_on).await?;
        self.dataset.update(dataset);
        Ok(())
    }

    // TODO: why are these individual methods and not some single "get_stats" method?
    pub async fn count_fragments(&self) -> Result<usize> {
        Ok(self.dataset.get().await?.count_fragments())
    }

    pub async fn count_deleted_rows(&self) -> Result<usize> {
        Ok(self.dataset.get().await?.count_deleted_rows().await?)
    }

    pub async fn num_small_files(&self, max_rows_per_group: usize) -> Result<usize> {
        Ok(self
            .dataset
            .get()
            .await?
            .num_small_files(max_rows_per_group)
            .await)
    }
    /// Check whether the table uses V2 manifest paths.
    ///
    /// See [Self::migrate_manifest_paths_v2] and [ManifestNamingScheme] for
    /// more information.
    pub async fn uses_v2_manifest_paths(&self) -> Result<bool> {
        let dataset = self.dataset.get().await?;
        Ok(dataset.manifest_location().naming_scheme == ManifestNamingScheme::V2)
    }

    /// Migrate the table to use the new manifest path scheme.
    ///
    /// This function will rename all V1 manifests to V2 manifest paths.
    /// These paths provide more efficient opening of datasets with many versions
    /// on object stores.
    ///
    /// This function is idempotent, and can be run multiple times without
    /// changing the state of the object store.
    ///
    /// However, it should not be run while other concurrent operations are happening.
    /// And it should also run until completion before resuming other operations.
    ///
    /// You can use [Self::uses_v2_manifest_paths] to check if the table is already
    /// using V2 manifest paths.
    pub async fn migrate_manifest_paths_v2(&self) -> Result<()> {
        self.dataset.ensure_mutable()?;
        let mut dataset = (*self.dataset.get().await?).clone();
        dataset.migrate_manifest_paths_v2().await?;
        self.dataset.update(dataset);
        Ok(())
    }

    /// Get the table manifest
    pub async fn manifest(&self) -> Result<Manifest> {
        let dataset = self.dataset.get().await?;
        Ok(dataset.manifest().clone())
    }

    /// Update key-value pairs in config.
    pub async fn update_config(
        &self,
        upsert_values: impl IntoIterator<Item = (String, String)>,
    ) -> Result<()> {
        self.dataset.ensure_mutable()?;
        let mut dataset = (*self.dataset.get().await?).clone();
        dataset.update_config(upsert_values).await?;
        self.dataset.update(dataset);
        Ok(())
    }

    /// Delete keys from the config
    pub async fn delete_config_keys(&self, delete_keys: &[&str]) -> Result<()> {
        self.dataset.ensure_mutable()?;
        let mut dataset = (*self.dataset.get().await?).clone();
        // TODO: update this when we implement metadata APIs
        #[allow(deprecated)]
        dataset.delete_config_keys(delete_keys).await?;
        self.dataset.update(dataset);
        Ok(())
    }

    /// Update schema metadata
    pub async fn replace_schema_metadata(
        &self,
        upsert_values: impl IntoIterator<Item = (String, String)>,
    ) -> Result<()> {
        self.dataset.ensure_mutable()?;
        let mut dataset = (*self.dataset.get().await?).clone();
        // TODO: update this when we implement metadata APIs
        #[allow(deprecated)]
        dataset.replace_schema_metadata(upsert_values).await?;
        self.dataset.update(dataset);
        Ok(())
    }

    /// Update field metadata
    ///
    /// # Arguments:
    /// * `new_values` - An iterator of tuples where the first element is the
    ///   field id and the second element is a hashmap of metadata key-value
    ///   pairs.
    ///
    #[deprecated(since = "0.33.1", note = "Use `update_field_metadata` instead")]
    pub async fn replace_field_metadata(
        &self,
        new_values: impl IntoIterator<Item = (u32, HashMap<String, String>)>,
    ) -> Result<()> {
        self.dataset.ensure_mutable()?;
        let mut dataset = (*self.dataset.get().await?).clone();
        dataset.replace_field_metadata(new_values).await?;
        self.dataset.update(dataset);
        Ok(())
    }
}

fn validate_embedded_add(table_schema: &Schema, add: &AddDataBuilder) -> Result<()> {
    computed_columns::ensure_supported_function_metadata(table_schema)?;
    let input_schema = add.data.schema();
    computed_columns::ensure_not_written(
        table_schema,
        input_schema
            .fields()
            .iter()
            .map(|field| field.name().as_str()),
    )?;
    if matches!(add.mode, AddDataMode::Overwrite) {
        computed_columns::ensure_no_foreign_declarations(input_schema.fields())?;
    }
    Ok(())
}

#[async_trait::async_trait]
impl BaseTable for NativeTable {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    /// Lance scans fragments in order at one dataset version (`Scanner::ordered`
    /// defaults to true, and we never clear it), so repeated scans of a local
    /// handle agree. A main/latest handle that may push its query to a namespace
    /// server does not: the QueryTable request carries no order.
    fn scan_order_is_deterministic(&self) -> bool {
        let may_push_down_namespace_query = self.namespace_client.is_some()
            && self
                .pushdown_operations
                .contains(&NamespaceClientPushdownOperation::QueryTable)
            && self.dataset.current_branch().is_none()
            && self.dataset.time_travel_version().is_none();
        !may_push_down_namespace_query
    }

    fn name(&self) -> &str {
        self.name.as_str()
    }

    fn namespace(&self) -> &[String] {
        &self.namespace
    }

    fn id(&self) -> &str {
        &self.id
    }

    async fn query_snapshot(&self) -> Result<Arc<dyn BaseTable>> {
        let snapshot = self.dataset.new_query_snapshot().await?;
        let mut table = self.with_dataset(snapshot);
        // QueryTable requests do not carry a revision. A pinned snapshot must
        // execute locally until the namespace API can accept that revision.
        table
            .pushdown_operations
            .remove(&NamespaceClientPushdownOperation::QueryTable);
        Ok(Arc::new(table))
    }

    async fn version(&self) -> Result<u64> {
        Ok(self.dataset.get().await?.version().version)
    }

    async fn delta(
        &self,
        from_version: DeltaRef,
        to_version: Option<DeltaRef>,
    ) -> Result<TableDelta> {
        let visible = self.dataset.get().await?;
        TableDelta::from_visible_snapshot(&visible, from_version, to_version).await
    }

    async fn checkout_current(&self) -> Result<Arc<dyn BaseTable>> {
        let dataset = self
            .dataset
            .new_snapshot(self.read_consistency_interval)
            .await?;
        Ok(Arc::new(Self {
            dataset,
            ..self.clone()
        }))
    }

    async fn snapshot_at_current_version(&self) -> Result<Option<Arc<dyn BaseTable>>> {
        // A native handle can advance between requests when read consistency
        // refreshes, and a namespace-backed handle can answer a query from a
        // different snapshot than the local count/version. Hand the caller an
        // independent time-travel handle so one build sees one dataset.
        Ok(Some(self.checkout_current().await?))
    }

    async fn checkout(&self, version: u64) -> Result<()> {
        self.dataset.as_time_travel(version).await
    }

    async fn checkout_as_of(&self, timestamp: DateTime<Utc>) -> Result<()> {
        self.dataset.as_of(timestamp).await
    }

    async fn checkout_tag(&self, tag: &str) -> Result<()> {
        self.dataset.as_time_travel(tag).await
    }

    async fn checkout_latest(&self) -> Result<()> {
        // Bump before resolving "latest" so that request carries the floor.
        self.bump_freshness();
        self.dataset.as_latest().await?;
        self.dataset.reload().await
    }

    async fn create_branch(
        &self,
        name: &str,
        from: lance::dataset::refs::Ref,
    ) -> Result<Arc<dyn BaseTable>> {
        Self::validate_branch_name(name, "branch name")?;
        if let lance::dataset::refs::Ref::Version(Some(from_branch), _) = &from {
            Self::validate_branch_name(from_branch, "from_ref")?;
        }
        let mut ds = (*self.dataset.get().await?).clone();
        let branch_ds = ds.create_branch(name, from, None).await?;
        let dataset = dataset::DatasetConsistencyWrapper::new_latest(
            branch_ds,
            self.read_consistency_interval,
        );
        Ok(Arc::new(self.with_dataset(dataset)))
    }

    async fn checkout_branch(&self, name: &str) -> Result<Arc<dyn BaseTable>> {
        Self::validate_branch_name(name, "branch name")?;
        let branch_ds = self.dataset.get().await?.checkout_branch(name).await?;
        let dataset = dataset::DatasetConsistencyWrapper::new_latest(
            branch_ds,
            self.read_consistency_interval,
        );
        Ok(Arc::new(self.with_dataset(dataset)))
    }

    async fn checkout_branch_version(
        &self,
        name: &str,
        version: Option<u64>,
    ) -> Result<Arc<dyn BaseTable>> {
        let Some(version) = version else {
            return self.checkout_branch(name).await;
        };
        Self::validate_branch_name(name, "branch name")?;
        // Resolve (branch, version) in a single manifest read.
        let branch_ds = self
            .dataset
            .get()
            .await?
            .checkout_version((name, version))
            .await?;
        let dataset = dataset::DatasetConsistencyWrapper::new_time_travel(
            branch_ds,
            self.read_consistency_interval,
        );
        Ok(Arc::new(self.with_dataset(dataset)))
    }

    async fn list_branches(&self) -> Result<HashMap<String, BranchContents>> {
        Ok(self.dataset.get().await?.list_branches().await?)
    }

    async fn delete_branch(&self, name: &str) -> Result<()> {
        Self::validate_branch_name(name, "branch name")?;
        let mut ds = (*self.dataset.get().await?).clone();
        ds.delete_branch(name).await?;
        Ok(())
    }

    fn current_branch(&self) -> Option<String> {
        self.dataset.current_branch()
    }

    async fn list_versions(&self) -> Result<Vec<Version>> {
        Ok(self.dataset.get().await?.versions().await?)
    }

    async fn restore(&self) -> Result<()> {
        // Restore is the only write allowed in time travel mode. Validate the
        // snapshot's branch before Lance can publish any restore transaction.
        let mut dataset = self.dataset.restore_target().await?.as_ref().clone();
        dataset.restore().await?;
        // Restore moves "latest", so bump before resolving it (as RemoteTable does).
        self.bump_freshness();
        self.dataset.as_latest().await?;
        Ok(())
    }

    async fn schema(&self) -> Result<SchemaRef> {
        let lance_schema = self.dataset.get().await?.schema().clone();
        Ok(Arc::new(Schema::from(&lance_schema)))
    }

    async fn table_definition(&self) -> Result<TableDefinition> {
        let schema = self.schema().await?;
        TableDefinition::try_from_rich_schema(schema)
    }

    async fn count_rows(&self, filter: Option<Filter>) -> Result<usize> {
        let dataset = self.dataset.get().await?;
        match filter {
            None => Ok(dataset.count_rows(None).await?),
            Some(Filter::Sql(sql)) => {
                let sql = crate::expr::canonicalize_sql_predicate(&sql)?;
                Ok(dataset.count_rows(Some(sql)).await?)
            }
            Some(Filter::Datafusion(_)) => Err(Error::NotSupported {
                message: "Datafusion filters are not yet supported".to_string(),
            }),
        }
    }

    async fn begin_staged_write(&self, mode: AddDataMode) -> Result<StagedWriteId> {
        staged_write::native::NativeStagedWrite::begin(self, mode).await
    }

    async fn open_staged_write(&self, id: &StagedWriteId) -> Result<()> {
        staged_write::native::NativeStagedWrite::open(self, id).await?;
        Ok(())
    }

    async fn staged_write_schema(&self, id: &StagedWriteId) -> Result<SchemaRef> {
        staged_write::native::NativeStagedWrite::open(self, id)
            .await?
            .schema()
            .await
    }

    async fn stage_add(
        &self,
        id: &StagedWriteId,
        add: AddDataBuilder,
        key: uuid::Uuid,
    ) -> Result<()> {
        staged_write::native::NativeStagedWrite::open(self, id)
            .await?
            .add(self, add, key)
            .await
    }

    async fn commit_staged_write(&self, id: &StagedWriteId) -> Result<AddResult> {
        staged_write::native::NativeStagedWrite::open(self, id)
            .await?
            .commit(self)
            .await
    }

    async fn abort_staged_write(&self, id: &StagedWriteId) -> Result<()> {
        staged_write::native::NativeStagedWrite::open(self, id)
            .await?
            .abort()
            .await
    }

    async fn add(&self, mut add: AddDataBuilder) -> Result<AddResult> {
        if let Some(client) =
            self.namespace_for_pushdown(NamespaceClientPushdownOperation::InsertIntoTable)
        {
            return self.namespace_insert(client.as_ref(), add).await;
        }
        let table_def = self.table_definition().await?;

        self.dataset.ensure_mutable()?;
        let ds_wrapper = self.dataset.clone();
        let ds = self.dataset.get().await?;
        crate::materialized_view::ensure_not_a_view(&self.name, &ds.schema().metadata, "add to")?;

        let table_schema = Schema::from(&ds.schema().clone());
        validate_embedded_add(&table_schema, &add)?;

        let num_partitions = if let Some(parallelism) = add.write_parallelism {
            parallelism
        } else {
            // Peek at the first batch to estimate a good partition count for
            // write parallelism.
            let mut peeked = PeekedScannable::new(add.data);
            let n = if let Some(first_batch) = peeked.peek().await {
                let max_partitions = lance_core::utils::tokio::get_num_compute_intensive_cpus();
                estimate_write_partitions(
                    first_batch.get_array_memory_size(),
                    first_batch.num_rows(),
                    peeked.num_rows(),
                    max_partitions,
                )
            } else {
                1
            };
            add.data = Box::new(peeked);
            n
        };

        let output = add.into_plan(&table_schema, &table_def)?;

        let mut lance_params = output
            .write_options
            .lance_write_params
            .unwrap_or(WriteParams {
                mode: match output.mode {
                    AddDataMode::Append => WriteMode::Append,
                    AddDataMode::Overwrite => WriteMode::Overwrite,
                },
                ..Default::default()
            });
        if output.allow_external_blob_outside_bases {
            lance_params.allow_external_blob_outside_bases = true;
        }

        // Repartition for write parallelism if beneficial.
        let plan = if num_partitions > 1 {
            Arc::new(
                datafusion_physical_plan::repartition::RepartitionExec::try_new(
                    output.plan,
                    datafusion_physical_plan::Partitioning::RoundRobinBatch(num_partitions),
                )?,
            ) as Arc<dyn ExecutionPlan>
        } else {
            output.plan
        };

        let insert_exec = Arc::new(InsertExec::new_with_tracker(
            ds_wrapper.clone(),
            ds,
            plan,
            lance_params,
            output.tracker.clone(),
        ));

        let tracker_for_tasks = output.tracker.clone();
        if let Some(ref t) = tracker_for_tasks {
            t.set_total_tasks(num_partitions);
        }
        let _finish = write_progress::FinishOnDrop(output.tracker);

        // Execute all partitions in parallel.
        let task_ctx = Arc::new(TaskContext::default());
        let handles = FuturesUnordered::new();
        for partition in 0..num_partitions {
            let exec = insert_exec.clone();
            let ctx = task_ctx.clone();
            let tracker = tracker_for_tasks.clone();
            // Register the partition before it is scheduled: a partition that is
            // queued but never polled still counts as an unfinished writer, so
            // completion cannot fire while it is pending.
            let guard = tracker.as_ref().map(|t| t.track_task());
            handles.push(tokio::spawn(async move {
                let _guard = guard;
                let mut stream = exec
                    .execute(partition, ctx)
                    .map_err(|e| -> Error { e.into() })?;
                while let Some(batch) = stream.next().await {
                    batch.map_err(|e| -> Error { e.into() })?;
                }
                Ok::<_, Error>(())
            }));
        }
        for handle in handles {
            handle.await.map_err(|e| Error::Runtime {
                message: format!("Insert task panicked: {}", e),
            })??;
        }

        let version = ds_wrapper.get().await?.manifest().version;
        self.bump_freshness();
        Ok(AddResult { version })
    }

    async fn create_index(&self, opts: IndexBuilder) -> Result<()> {
        if let Some(client) =
            self.namespace_for_pushdown(NamespaceClientPushdownOperation::CreateTableIndex)
        {
            let (dataset, request) = self.prepare_namespace_index(&opts).await?;
            return self
                .namespace_create_index(client.as_ref(), &dataset, request)
                .await;
        }
        let Some(prepared) = self.prepare_index(&opts).await? else {
            return Ok(());
        };
        self.build_index(opts, prepared).await
    }

    async fn create_index_async(&self, opts: IndexBuilder) -> Result<Job> {
        if let Some(client) =
            self.namespace_for_pushdown(NamespaceClientPushdownOperation::CreateTableIndex)
        {
            let (dataset, request) = self.prepare_namespace_index(&opts).await?;
            let table = self.clone();
            return Ok(Job::spawned(tokio::spawn(async move {
                table
                    .namespace_create_index(client.as_ref(), &dataset, request)
                    .await
            })));
        }
        // Prepare before spawning so bad input is reported by this call rather
        // than only by the job.
        let Some(prepared) = self.prepare_index(&opts).await? else {
            return Ok(Job::new_done());
        };
        let table = self.clone();
        Ok(Job::spawned(tokio::spawn(async move {
            table.build_index(opts, prepared).await
        })))
    }

    async fn drop_index(&self, index_name: &str) -> Result<()> {
        self.dataset.ensure_mutable()?;
        let mut dataset = (*self.dataset.get().await?).clone();
        dataset.drop_index(index_name).await?;
        self.dataset.update(dataset);
        Ok(())
    }

    async fn prewarm_index(&self, index_name: &str) -> Result<()> {
        let dataset = self.dataset.get().await?;
        Ok(dataset.prewarm_index(index_name).await?)
    }

    async fn prewarm_data(&self, _columns: Option<Vec<String>>) -> Result<()> {
        Err(Error::NotSupported {
            message: DocLink::PrewarmData
                .append_to("prewarm_data is currently only supported in LanceDB Enterprise."),
        })
    }

    async fn update(&self, update: UpdateBuilder) -> Result<UpdateResult> {
        if let Some(client) =
            self.namespace_for_pushdown(NamespaceClientPushdownOperation::UpdateTable)
        {
            return self.namespace_update(client.as_ref(), update).await;
        }
        // Delegate to the submodule implementation
        let result = update::execute_update(self, update).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn create_plan(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        query::create_plan(self, query, options).await
    }

    async fn query(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
    ) -> Result<DatasetRecordBatchStream> {
        query::execute_query(self, query, options).await
    }

    async fn query_with_metadata(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
        fields: crate::query::MetadataRequest,
    ) -> Result<crate::query::QueryResult> {
        match query {
            AnyQuery::Query(request) => {
                query::execute_with_metadata(self, request, options, fields).await
            }
            AnyQuery::VectorQuery(_) => {
                if query.base().pagination.is_some() {
                    let _ = crate::query::validate_pagination_request(query)?;
                    return Err(Error::pagination_unsupported(
                        "vector and hybrid search cursor pagination is not supported",
                    ));
                }
                if fields.total_hits != crate::query::TrackTotalHits::Off {
                    return Err(Error::metadata_unsupported(
                        "this query does not support total_hits",
                    ));
                }
                Ok(crate::query::QueryResult::from_batches(
                    query::execute_query(self, query, options).await?.into(),
                ))
            }
        }
    }

    async fn paginated_output_schema(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
    ) -> Result<SchemaRef> {
        query::paginated_output_schema(self, query, options).await
    }

    async fn analyze_plan(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
    ) -> Result<String> {
        query::analyze_query_plan(self, query, options).await
    }

    async fn merge_insert(
        &self,
        params: MergeInsertBuilder,
        new_data: Box<dyn Scannable>,
    ) -> Result<MergeResult> {
        if let Some(client) =
            self.namespace_for_pushdown(NamespaceClientPushdownOperation::MergeInsertIntoTable)
        {
            return self
                .namespace_merge_insert(client.as_ref(), params, new_data)
                .await;
        }
        self.dataset.ensure_mutable()?;
        let source_schema = new_data.schema();
        self.ensure_not_a_view("merge insert into").await?;
        computed_columns::ensure_not_written(
            &Schema::from(self.dataset.get().await?.schema()),
            source_schema.fields().iter().map(|f| f.name().as_str()),
        )?;
        let result = merge::execute_merge_insert(self, params, new_data).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn set_unenforced_primary_key(&self, columns: &[&str]) -> Result<()> {
        primary_key::set_unenforced_primary_key(self, columns).await
    }

    async fn enable_rte(&self, spec: RTEWriteSpec) -> Result<()> {
        merge::lsm::enable_rte(self, spec, None).await
    }

    async fn enable_rte_with_precondition(
        &self,
        spec: RTEWriteSpec,
        check: RtePrecondition,
    ) -> Result<()> {
        merge::lsm::enable_rte(self, spec, Some(check)).await
    }

    async fn disable_rte(&self) -> Result<()> {
        merge::lsm::disable_rte(self).await
    }

    async fn get_rte_spec(&self) -> Result<Option<RTEWriteSpec>> {
        merge::lsm::get_rte_spec(self).await
    }

    async fn close_rte_writers(&self) -> Result<()> {
        merge::lsm::close_rte_writers(self).await
    }

    async fn blob_columns(&self) -> Result<Vec<String>> {
        let schema = self.schema().await?;
        Ok(crate::blob::blob_column_names(schema.as_ref()))
    }

    async fn add_bases(&self, bases: Vec<BasePath>) -> Result<()> {
        if bases.is_empty() {
            return self.dataset.ensure_mutable();
        }
        if bases.iter().any(|base| base.path.is_empty()) {
            return Err(Error::InvalidInput {
                message: "Storage base path must not be empty".into(),
            });
        }
        let dataset = self.dataset.writable_dataset().await?;
        let updated = dataset.add_bases(bases, None).await?;
        self.dataset.update(updated);
        Ok(())
    }

    async fn list_bases(&self) -> Result<Vec<BasePath>> {
        let dataset = self.dataset.get().await?;
        Ok(dataset.manifest().base_paths.values().cloned().collect())
    }

    async fn fetch_blobs(&self, column: &str, row_ids: &[u64]) -> Result<LargeBinaryArray> {
        let dataset = self.dataset.get().await?;
        crate::blob::take_blobs_aligned(&dataset, column, row_ids).await
    }

    async fn fetch_blob_ranges(
        &self,
        column: &str,
        requests: &[BlobRangeRequest],
    ) -> Result<LargeBinaryArray> {
        let dataset = self.dataset.get().await?;
        crate::blob::take_blob_ranges_aligned(&dataset, column, requests).await
    }

    async fn fetch_blob_files(
        &self,
        column: &str,
        row_ids: &[u64],
    ) -> Result<Vec<Option<BlobFile>>> {
        let dataset = self.dataset.get().await?;
        crate::blob::take_blob_files_aligned(&dataset, column, row_ids).await
    }

    async fn take_blob_files(
        &self,
        column: &str,
        offsets: &[u64],
    ) -> Result<Vec<Option<BlobFile>>> {
        if offsets.is_empty() {
            return Ok(Vec::new());
        }
        let dataset = self.dataset.get().await?;
        crate::blob::take_blob_files_by_offsets(&dataset, column, offsets).await
    }

    async fn open_blob_file(&self, descriptor: &BlobDescriptor) -> Result<BlobFile> {
        let dataset = self.dataset.get().await?;
        crate::blob::open_native_blob_file(&dataset, descriptor).await
    }

    /// Delete rows from the table
    async fn delete(&self, predicate: Predicate<'_>) -> Result<DeleteResult> {
        if let Some(client) =
            self.namespace_for_pushdown(NamespaceClientPushdownOperation::DeleteFromTable)
        {
            return self.namespace_delete(client.as_ref(), predicate).await;
        }
        let result = delete::execute_delete(self, predicate).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn tags(&self) -> Result<Box<dyn Tags + '_>> {
        Ok(Box::new(NativeTags {
            dataset: self.dataset.clone(),
        }))
    }

    async fn optimize(&self, action: OptimizeAction) -> Result<OptimizeStats> {
        // Delegate to the submodule implementation
        optimize::execute_optimize(self, action).await
    }

    async fn add_columns(
        &self,
        transforms: NewColumnTransform,
        read_columns: Option<Vec<String>>,
    ) -> Result<AddColumnsResult> {
        let result = schema_evolution::execute_add_columns(self, transforms, read_columns).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn add_computed_columns(
        &self,
        columns: &[(String, String)],
        options: computed_columns::ComputedColumnOptions,
    ) -> Result<AddColumnsResult> {
        let result = schema_evolution::execute_declare(self, columns, options, None).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn add_computed_output_group(
        &self,
        columns: &[(String, String)],
        options: computed_columns::ComputedColumnOptions,
    ) -> Result<AddColumnsResult> {
        let group = uuid::Uuid::new_v4().to_string();
        let result =
            schema_evolution::execute_declare(self, columns, options, Some(&group)).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn refresh_column(&self, column: &str) -> Result<RefreshColumnResult> {
        let result = refresh::execute_refresh_column(self, column).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn refresh_column_async(
        &self,
        column: &str,
    ) -> Result<Job<crate::function::RefreshColumnResult>> {
        refresh::execute_refresh_column_async(self, column).await
    }

    async fn alter_columns(&self, alterations: &[ColumnAlteration]) -> Result<AlterColumnsResult> {
        let result = schema_evolution::execute_alter_columns(self, alterations).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn update_field_metadata(
        &self,
        updates: &[FieldMetadataUpdate],
    ) -> Result<UpdateFieldMetadataResult> {
        let result = schema_evolution::execute_update_field_metadata(self, updates).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn drop_columns(&self, columns: &[&str]) -> Result<DropColumnsResult> {
        let result = schema_evolution::execute_drop_columns(self, columns).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn list_indices(&self) -> Result<Vec<IndexConfig>> {
        let dataset = self.dataset.get().await?;
        let total_rows = dataset.count_rows(None).await? as u64;
        let descriptions = dataset.describe_indices(None).await?;
        let mut indices: Vec<IndexConfig> = descriptions
            .iter()
            .filter_map(|idx_desc| {
                let index_type = crate::index::IndexType::from_description(idx_desc.as_ref());
                if index_type == crate::index::IndexType::Unknown {
                    // Internal or future index types that this version doesn't recognize
                    // (e.g. Lance's internal FragReuseIndex) are silently excluded from
                    // the user-visible index listing.
                    log::debug!(
                        "Skipping unrecognized index '{}' (type '{}') in list_indices",
                        idx_desc.name(),
                        idx_desc.index_type(),
                    );
                    return None;
                }

                let field_ids = idx_desc.field_ids();
                let mut columns = Vec::with_capacity(field_ids.len());
                for field_id in field_ids {
                    let field_path = match if index_type == crate::index::IndexType::FTS {
                        public_fts_field_path_by_id(dataset.schema(), *field_id as i32)
                    } else {
                        dataset
                            .schema()
                            .field_path(*field_id as i32)
                            .map_err(Into::into)
                    } {
                        Ok(field_path) => field_path,
                        Err(e) => {
                            log::warn!(
                                "Failed to resolve field path for index {} field id {}: {}",
                                idx_desc.name(),
                                field_id,
                                e
                            );
                            return None;
                        }
                    };
                    columns.push(field_path);
                }

                let segments = idx_desc.segments();
                let index_uuid = segments.first().map(|seg| seg.uuid.to_string());
                let created_at = segments.iter().filter_map(|seg| seg.created_at).min();
                let index_version = segments.first().map(|seg| seg.index_version);
                let num_indexed_rows = idx_desc.rows_indexed();

                Some(IndexConfig {
                    name: idx_desc.name().to_string(),
                    index_type,
                    columns,
                    index_uuid,
                    type_url: Some(idx_desc.type_url().to_string()),
                    created_at,
                    num_indexed_rows: Some(num_indexed_rows),
                    num_unindexed_rows: Some(total_rows.saturating_sub(num_indexed_rows)),
                    size_bytes: idx_desc.total_size_bytes(),
                    num_segments: Some(segments.len() as u32),
                    index_version,
                    index_details: idx_desc.details().ok(),
                })
            })
            .collect();

        for index in indices
            .iter_mut()
            .filter(|index| index.index_type == crate::index::IndexType::FTS)
        {
            let Some(description) = descriptions
                .iter()
                .find(|description| description.name() == index.name)
            else {
                continue;
            };
            let segments = description.segments();
            let Some(segment) = segments.first() else {
                continue;
            };
            // The listing itself only needs the manifest. Missing index files must
            // not hide every other index, or callers cannot find the one to repair.
            let params = match load_segment_params(&dataset, segment).await {
                Ok(params) => params,
                Err(err) => {
                    log::warn!(
                        "Failed to read full text search configuration for index '{}': {}",
                        index.name,
                        err
                    );
                    index.index_details = None;
                    continue;
                }
            };
            let details = serde_json::to_string(&params).map_err(|source| Error::Other {
                message: format!(
                    "Failed to serialize full text search configuration for index '{}'",
                    index.name
                ),
                source: Some(Box::new(source)),
            })?;
            index.index_details = Some(details);
        }
        Ok(indices)
    }

    async fn uri(&self) -> Result<String> {
        Ok(self.uri.clone())
    }

    async fn storage_options(&self) -> Option<HashMap<String, String>> {
        self.initial_storage_options().await
    }

    async fn initial_storage_options(&self) -> Option<HashMap<String, String>> {
        self.dataset
            .get()
            .await
            .ok()
            .and_then(|dataset| dataset.initial_storage_options().cloned())
    }

    async fn latest_storage_options(&self) -> Result<Option<HashMap<String, String>>> {
        let dataset = self.dataset.get().await?;
        Ok(dataset.latest_storage_options().await?.map(|o| o.0))
    }

    async fn base_storage_options(&self) -> Result<HashMap<String, HashMap<String, String>>> {
        let dataset = self.dataset.get().await?;
        Ok(dataset.base_storage_options())
    }

    async fn manifest_base_paths(&self) -> Result<HashMap<u32, String>> {
        let dataset = self.dataset.get().await?;
        Ok(dataset
            .manifest()
            .base_paths
            .values()
            .map(|base| (base.id, base.path.clone()))
            .collect())
    }

    async fn index_stats(&self, index_name: &str) -> Result<Option<IndexStatistics>> {
        // describe_indices() reads only manifest-level metadata (no index file I/O).
        // VectorIndexDetails in the manifest carries distance_type for indices written
        // by recent Lance versions. For older datasets that didn't write those details
        // we fall back to index_statistics() for vector index types.
        let dataset = self.dataset.get().await?;

        let mut descriptions = dataset
            .describe_indices(Some(IndexCriteria::default().with_name(index_name)))
            .await?;
        let Some(description) = descriptions.pop() else {
            return Ok(None);
        };

        let index_type = crate::index::IndexType::from_description(description.as_ref());

        let is_vector = matches!(
            index_type,
            crate::index::IndexType::IvfFlat
                | crate::index::IndexType::IvfSq
                | crate::index::IndexType::IvfPq
                | crate::index::IndexType::IvfRq
                | crate::index::IndexType::IvfHnswPq
                | crate::index::IndexType::IvfHnswSq
                | crate::index::IndexType::IvfHnswFlat
        );

        // details() serializes VectorIndexDetails to JSON with an uppercase "metric_type"
        // field (e.g. "L2", "COSINE"). Parse it with a case-insensitive match.
        let distance_type = description.details().ok().and_then(|json| {
            #[derive(serde::Deserialize)]
            struct Details {
                metric_type: Option<String>,
            }
            serde_json::from_str::<Details>(&json)
                .ok()
                .and_then(|d| d.metric_type)
                .and_then(|m| match m.to_uppercase().as_str() {
                    "L2" => Some(DistanceType::L2),
                    "COSINE" => Some(DistanceType::Cosine),
                    "DOT" => Some(DistanceType::Dot),
                    "HAMMING" => Some(DistanceType::Hamming),
                    _ => None,
                })
        });

        // Older Lance datasets didn't write VectorIndexDetails, so distance_type won't
        // be in the manifest. Fall back to index_statistics() only in that case.
        if is_vector && distance_type.is_none() {
            let stats = dataset.index_statistics(index_name).await?;
            let mut stats: IndexStatisticsImpl =
                serde_json::from_str(&stats).map_err(|e| Error::InvalidInput {
                    message: format!("error deserializing index statistics: {}", e),
                })?;
            let first_index = stats.indices.pop().ok_or_else(|| Error::InvalidInput {
                message: "index statistics is empty".to_string(),
            })?;
            return Ok(Some(IndexStatistics {
                num_indexed_rows: stats.num_indexed_rows,
                num_unindexed_rows: stats.num_unindexed_rows,
                index_type,
                distance_type: first_index.metric_type,
                num_indices: stats.num_indices,
            }));
        }

        let num_indexed_rows = description.rows_indexed() as usize;
        let total_rows = dataset.count_rows(None).await?;
        let num_unindexed_rows = total_rows.saturating_sub(num_indexed_rows);
        Ok(Some(IndexStatistics {
            num_indexed_rows,
            num_unindexed_rows,
            index_type,
            distance_type,
            num_indices: Some(description.metadata().len() as u32),
        }))
    }

    /// Poll until the columns are fully indexed. Will return Error::Timeout if the columns
    /// are not fully indexed within the timeout.
    async fn wait_for_index(
        &self,
        index_names: &[&str],
        timeout: std::time::Duration,
    ) -> Result<()> {
        wait_for_index(self, index_names, timeout).await
    }

    async fn stats(&self) -> Result<TableStatistics> {
        let num_rows = self.count_rows(None).await?;
        let num_indices = self.list_indices().await?.len();
        let ds = self.dataset.get().await?;
        let num_deleted_rows = Some(ds.count_deleted_rows().await?);
        // Sizes come from the manifest. Summing per-field `bytes_on_disk` instead
        // would open every data file to read its column metadata, which costs one
        // IO per fragment and reports 0 for legacy v1 storage.
        //
        // The manifest summary covers only the fragments' base data files, so
        // overlay files (recorded on each fragment) and index files (recorded in
        // the manifest's index section) are added separately.
        let mut total_bytes = ds.manifest().summary().total_files_size as usize;
        for frag in ds.manifest().fragments.iter() {
            for overlay in &frag.overlays {
                if let Some(size) = overlay.data_file.file_size_bytes.get() {
                    total_bytes += size.get() as usize;
                }
            }
        }
        for index in ds.load_indices().await?.iter() {
            total_bytes += index.total_size_bytes().unwrap_or(0) as usize;
        }

        let frags = ds.get_fragments();
        let mut sorted_sizes = join_all(
            frags
                .iter()
                .map(|frag| async move { frag.physical_rows().await.unwrap_or(0) }),
        )
        .await;
        sorted_sizes.sort();

        let small_frag_threshold = crate::docs::SMALL_FRAGMENT_ROW_THRESHOLD;
        let num_fragments = sorted_sizes.len();
        let num_small_fragments = sorted_sizes
            .iter()
            .filter(|&&size| size < small_frag_threshold)
            .count();

        let p25 = *sorted_sizes.get(num_fragments / 4).unwrap_or(&0);
        let p50 = *sorted_sizes.get(num_fragments / 2).unwrap_or(&0);
        let p75 = *sorted_sizes.get(num_fragments * 3 / 4).unwrap_or(&0);
        let p99 = *sorted_sizes.get(num_fragments * 99 / 100).unwrap_or(&0);
        let min = sorted_sizes.first().copied().unwrap_or(0);
        let max = sorted_sizes.last().copied().unwrap_or(0);
        let mean = sorted_sizes
            .iter()
            .copied()
            .sum::<usize>()
            .checked_div(num_fragments)
            .unwrap_or(0);

        let frag_stats = FragmentStatistics {
            num_fragments,
            num_small_fragments,
            lengths: FragmentSummaryStats {
                min,
                max,
                mean,
                p25,
                p50,
                p75,
                p99,
            },
        };
        let stats = TableStatistics {
            total_bytes,
            num_rows,
            num_deleted_rows,
            num_indices,
            fragment_stats: frag_stats,
        };
        Ok(stats)
    }

    async fn create_insert_exec(
        &self,
        input: Arc<dyn datafusion_physical_plan::ExecutionPlan>,
        write_params: WriteParams,
    ) -> Result<Arc<dyn datafusion_physical_plan::ExecutionPlan>> {
        let ds = self.dataset.get().await?;
        crate::materialized_view::ensure_not_a_view(
            &self.name,
            &ds.schema().metadata,
            "insert into",
        )?;
        let dataset = Arc::new((*ds).clone());
        Ok(Arc::new(datafusion::insert::InsertExec::new(
            self.dataset.clone(),
            dataset,
            input,
            write_params,
        )))
    }
}

#[skip_serializing_none]
#[derive(Debug, Deserialize, PartialEq)]
pub struct TableStatistics {
    /// The total size, in bytes, of the table's data files, index files, and
    /// overlay files
    ///
    /// Read from the manifest, so this excludes deletion files and manifests,
    /// and it excludes any file whose size the manifest does not record
    /// (tables and indices written before writers persisted file sizes).
    pub total_bytes: usize,

    /// The number of rows in the table
    pub num_rows: usize,

    /// The number of rows marked as deleted across all fragments of the table
    ///
    /// Deleted rows are only marked in deletion files and still occupy space on
    /// disk until the table is compacted, so a large value here is a good
    /// indication that [`Table::optimize`] should be called.
    ///
    /// These rows are not included in [`Self::num_rows`]. Fragments in which
    /// every row was deleted are dropped outright rather than kept with a
    /// deletion file, so their rows are not counted here either.
    ///
    /// `None` means the backend did not report a deletion count.
    #[serde(default)]
    pub num_deleted_rows: Option<usize>,

    /// The number of indices in the table
    pub num_indices: usize,

    /// Statistics on table fragments
    pub fragment_stats: FragmentStatistics,
}

#[skip_serializing_none]
#[derive(Debug, Deserialize, PartialEq)]
pub struct FragmentStatistics {
    /// The number of fragments in the table
    pub num_fragments: usize,

    /// The number of uncompacted fragments in the table
    pub num_small_fragments: usize,

    /// Statistics on the number of rows in the table fragments
    pub lengths: FragmentSummaryStats,
    // todo: add size statistics
    // /// Statistics on the number of bytes in the table fragments
    // sizes: FragmentStats,
}

#[skip_serializing_none]
#[derive(Debug, Deserialize, PartialEq)]
pub struct FragmentSummaryStats {
    pub min: usize,
    pub max: usize,
    pub mean: usize,
    pub p25: usize,
    pub p50: usize,
    pub p75: usize,
    pub p99: usize,
}

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use arrow_array::{
        Int32Array, RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray,
    };
    use arrow_schema::{DataType, Field, Schema};
    use futures::TryStreamExt;
    use lance::Dataset;
    use lance::io::{ObjectStoreParams, WrappingObjectStore};
    use lance_core::datatypes::LANCE_UNENFORCED_PRIMARY_KEY_POSITION;
    use lance_namespace::models::{
        DescribeTableResponse, ListTableVersionsRequest, ListTableVersionsResponse, TableVersion,
    };
    use tempfile::tempdir;

    use super::*;
    use lance_io::assert_io_lt;

    use crate::connect;
    use crate::connection::ConnectBuilder;
    use crate::query::Select;
    use crate::query::{ExecutableQuery, QueryBase};
    use crate::test_utils::connection::new_test_connection;

    #[test]
    fn test_tokenize_uses_explicit_simple_tokenizer() {
        let params =
            crate::index::scalar::FtsIndexBuilder::default().base_tokenizer("simple".to_string());
        let tokens = crate::tokenize("Running in cafés", &params).unwrap();

        assert_eq!(
            tokens,
            vec![
                FtsToken {
                    text: "run".to_string(),
                    position: 0,
                },
                FtsToken {
                    text: "cafe".to_string(),
                    position: 2,
                },
            ]
        );
    }

    #[tokio::test]
    async fn test_open() {
        let tmp_dir = tempdir().unwrap();
        let dataset_path = tmp_dir.path().join("test.lance");

        let batch = make_test_batches();
        let reader = RecordBatchIterator::new(vec![Ok(batch.clone())], batch.schema());
        Dataset::write(reader, dataset_path.to_str().unwrap(), None)
            .await
            .unwrap();

        let table = NativeTable::open(dataset_path.to_str().unwrap())
            .await
            .unwrap();

        assert_eq!(table.name, "test")
    }

    #[derive(Debug)]
    struct OpenTableNamespace {
        table_name: &'static str,
        describes: Mutex<VecDeque<(bool, HashMap<String, String>)>>,
        latest_version: Option<TableVersion>,
    }

    #[async_trait::async_trait]
    impl LanceNamespace for OpenTableNamespace {
        fn namespace_id(&self) -> String {
            format!("test-{}", self.table_name)
        }

        async fn describe_table(
            &self,
            request: DescribeTableRequest,
        ) -> lance_core::Result<DescribeTableResponse> {
            assert_eq!(request.id, Some(vec![self.table_name.into()]));
            let (vend_credentials, storage_options) = self
                .describes
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected describe_table request");
            assert_eq!(request.vend_credentials.unwrap_or(false), vend_credentials);
            Ok(DescribeTableResponse {
                storage_options: Some(storage_options),
                managed_versioning: Some(self.latest_version.is_some()),
                ..Default::default()
            })
        }

        async fn list_table_versions(
            &self,
            request: ListTableVersionsRequest,
        ) -> lance_core::Result<ListTableVersionsResponse> {
            assert_eq!(request.id, Some(vec![self.table_name.into()]));
            Ok(ListTableVersionsResponse {
                versions: vec![self.latest_version.clone().unwrap()],
                ..Default::default()
            })
        }
    }

    #[derive(Debug)]
    struct ExplicitStorageOptionsProvider;

    #[async_trait::async_trait]
    impl StorageOptionsProvider for ExplicitStorageOptionsProvider {
        async fn fetch_storage_options(
            &self,
        ) -> lance_core::Result<Option<HashMap<String, String>>> {
            Ok(Some(HashMap::from([("token".into(), "explicit".into())])))
        }

        fn provider_id(&self) -> String {
            "test-explicit-provider".into()
        }
    }

    #[rstest::rstest]
    #[case::discover(false)]
    #[case::known(true)]
    #[tokio::test]
    async fn listing_versioned_open_refreshes_namespace_storage_options(
        #[case] managed_versioning_known: bool,
    ) {
        let uri = format!("shared-memory://{}", uuid::Uuid::new_v4());
        let db = connect(&uri)
            .storage_option("connection_only", "keep")
            .execute()
            .await
            .unwrap();
        let batch = make_test_batches();
        let source_table = db
            .create_table("events", batch.clone())
            .execute()
            .await
            .unwrap();
        let retained = source_table.version().await.unwrap();
        source_table.add(batch.clone()).execute().await.unwrap();

        let current = HashMap::from([
            ("token".into(), "current".into()),
            ("expires_at_millis".into(), "4102444800000".into()),
        ]);
        let mut open = db
            .open_table("events")
            .storage_option("token", "caller")
            .storage_option("table_only", "keep")
            .version(retained);
        if managed_versioning_known {
            open = open.managed_versioning(false);
        }
        let namespace = Arc::new(OpenTableNamespace {
            table_name: "events",
            describes: Mutex::new(VecDeque::from([
                (
                    true,
                    HashMap::from([
                        ("token".into(), "expired".into()),
                        ("expires_at_millis".into(), "1".into()),
                        ("expired_only".into(), "remove".into()),
                    ]),
                ),
                (true, current.clone()),
            ])),
            latest_version: None,
        });
        let table = open.namespace_client(namespace).execute().await.unwrap();

        assert_eq!(table.version().await.unwrap(), retained);
        assert_eq!(table.count_rows(None).await.unwrap(), batch.num_rows());
        assert_eq!(table.storage_options().await.unwrap()["token"], "expired");
        let expected = HashMap::from([
            ("connection_only".into(), "keep".into()),
            ("table_only".into(), "keep".into()),
        ])
        .into_iter()
        .chain(current)
        .collect();
        assert_eq!(
            table.latest_storage_options().await.unwrap(),
            Some(expected)
        );
    }

    #[tokio::test]
    async fn listing_clone_keeps_namespace_and_connection_storage_options() {
        let uri = format!("shared-memory://{}", uuid::Uuid::new_v4());
        let db = connect(&uri)
            .storage_option("connection_only", "keep")
            .storage_option("token", "connection")
            .execute()
            .await
            .unwrap();
        let batch = make_test_batches();
        db.create_table("source", batch.clone())
            .execute()
            .await
            .unwrap();
        let source_uri = format!("{uri}/source.lance");
        let namespace = Arc::new(OpenTableNamespace {
            table_name: "cloned",
            describes: Mutex::new(VecDeque::from([(
                true,
                HashMap::from([("token".into(), "namespace".into())]),
            )])),
            latest_version: None,
        });
        let cloned = db
            .clone_table("cloned", &source_uri)
            .namespace_client(namespace)
            .execute()
            .await
            .unwrap();

        assert_eq!(cloned.count_rows(None).await.unwrap(), batch.num_rows());
        assert_eq!(
            cloned.latest_storage_options().await.unwrap(),
            Some(HashMap::from([
                ("connection_only".into(), "keep".into()),
                ("token".into(), "namespace".into()),
            ])),
        );
    }

    #[tokio::test]
    async fn native_table_open_with_base_store_params_authorizes_external_base() {
        #[derive(Debug)]
        struct RecordingStoreWrapper {
            wrapped_prefixes: Arc<Mutex<Vec<String>>>,
        }

        impl WrappingObjectStore for RecordingStoreWrapper {
            fn wrap(
                &self,
                store_prefix: &str,
                original: Arc<dyn object_store::ObjectStore>,
            ) -> Arc<dyn object_store::ObjectStore> {
                self.wrapped_prefixes
                    .lock()
                    .unwrap()
                    .push(store_prefix.to_string());
                original
            }

            fn wrap_paginated(
                &self,
                _store_prefix: &str,
                original: Arc<dyn object_store::list::PaginatedListStore>,
            ) -> Option<Arc<dyn object_store::list::PaginatedListStore>> {
                Some(original)
            }
        }

        let source_root = format!("shared-memory://native-base-src-{}", uuid::Uuid::new_v4());
        let target_dir = tempdir().unwrap();
        let source_db = connect(&source_root).execute().await.unwrap();
        let batch = make_test_batches();
        let expected_rows = batch.num_rows();
        let source_table = source_db
            .create_table("source", batch)
            .execute()
            .await
            .unwrap();
        let source_uri = source_table.uri().await.unwrap();
        let target_uri = target_dir
            .path()
            .join("cloned.lance")
            .to_str()
            .unwrap()
            .to_string();

        let mut source_ds = DatasetBuilder::from_uri(&source_uri).load().await.unwrap();
        let source_version = source_ds.version().version;
        source_ds
            .shallow_clone(
                &target_uri,
                lance::dataset::refs::Ref::Version(None, Some(source_version)),
                None,
            )
            .await
            .unwrap();

        let open_err = NativeTable::open_with_params(
            &target_uri,
            "cloned",
            vec![],
            None,
            None,
            None,
            None,
            HashSet::new(),
            None,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(open_err, Error::InvalidInput { ref message } if message.contains("base_store_params")),
            "expected missing base_store_params error, got {open_err:?}"
        );

        let open_ver_err =
            NativeTable::open_at_version(&target_uri, "cloned", 1, ReadParams::default())
                .await
                .unwrap_err();
        assert!(
            matches!(open_ver_err, Error::InvalidInput { ref message } if message.contains("base_store_params")),
            "expected missing base_store_params error, got {open_ver_err:?}"
        );

        let wrapped_prefixes = Arc::new(Mutex::new(Vec::new()));
        let wrapper: Arc<dyn WrappingObjectStore> = Arc::new(RecordingStoreWrapper {
            wrapped_prefixes: wrapped_prefixes.clone(),
        });
        let grants = HashMap::from([(source_uri.clone(), ObjectStoreParams::default())]);
        let table = NativeTable::open_with_base_store_params(
            &target_uri,
            "cloned",
            vec![],
            Some(wrapper),
            None,
            None,
            None,
            HashSet::new(),
            None,
            grants.clone(),
        )
        .await
        .unwrap();
        let scanned_batches: Vec<_> = table
            .query(
                &AnyQuery::Query(Default::default()),
                QueryExecutionOptions::default(),
            )
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let scanned_rows: usize = scanned_batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(scanned_rows, expected_rows);
        let prefixes = wrapped_prefixes.lock().unwrap().clone();
        assert!(
            prefixes.iter().any(|prefix| prefix.starts_with("file"))
                && prefixes
                    .iter()
                    .any(|prefix| prefix.starts_with("shared-memory")),
            "write_store_wrapper must wrap both the table store and authorized external base store: {prefixes:?}"
        );

        let snapshot = NativeTable::open_at_version_with_base_store_params(
            &target_uri,
            "cloned",
            1,
            ReadParams::default(),
            grants,
        )
        .await
        .unwrap();
        let snapshot_batches: Vec<_> = snapshot
            .query(
                &AnyQuery::Query(Default::default()),
                QueryExecutionOptions::default(),
            )
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let snapshot_rows: usize = snapshot_batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(snapshot_rows, expected_rows);
    }

    #[rstest::rstest]
    #[case::discover(false)]
    #[case::known(true)]
    #[tokio::test]
    async fn listing_managed_open_preserves_the_explicit_storage_options_provider(
        #[case] managed_versioning_known: bool,
    ) {
        let dir = tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let batch = make_test_batches();
        let source_table = db
            .create_table("events", batch.clone())
            .execute()
            .await
            .unwrap();
        let dataset = source_table
            .as_native()
            .unwrap()
            .dataset
            .get()
            .await
            .unwrap();
        let retained = dataset.version().version;
        let manifest_path = dataset.manifest_location().path.to_string();
        source_table.add(batch.clone()).execute().await.unwrap();

        let describes = if managed_versioning_known {
            VecDeque::new()
        } else {
            VecDeque::from([(false, HashMap::from([("token".into(), "namespace".into())]))])
        };
        let namespace = Arc::new(OpenTableNamespace {
            table_name: "events",
            describes: Mutex::new(describes),
            latest_version: Some(TableVersion::new(retained as i64, manifest_path)),
        });
        let mut open = db
            .open_table("events")
            .namespace_client(namespace)
            .storage_options_provider(Arc::new(ExplicitStorageOptionsProvider));
        if managed_versioning_known {
            open = open.managed_versioning(true);
        }
        let table = open.execute().await.unwrap();

        assert_eq!(table.version().await.unwrap(), retained);
        assert_eq!(table.count_rows(None).await.unwrap(), batch.num_rows());
        assert_eq!(
            table.latest_storage_options().await.unwrap(),
            Some(HashMap::from([("token".into(), "explicit".into())])),
        );
    }

    #[tokio::test]
    async fn opens_a_retained_native_version_with_an_unreadable_latest_manifest() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("events.lance");
        let uri = path.to_str().unwrap();
        let batch = make_test_batches();
        let rows = batch.num_rows();
        let mut dataset = Dataset::write(
            RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
            uri,
            None,
        )
        .await
        .unwrap();
        let retained = dataset.version().version;
        dataset
            .append(
                RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
                None,
            )
            .await
            .unwrap();
        assert_eq!(dataset.count_rows(None).await.unwrap(), rows * 2);
        let latest = dataset.manifest_location().path.filename().unwrap();
        std::fs::write(path.join("_versions").join(latest), b"unreadable manifest").unwrap();
        assert!(NativeTable::open(uri).await.is_err());

        let params = ReadParams {
            store_options: Some(ObjectStoreParams {
                storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_provider(
                    Arc::new(ExplicitStorageOptionsProvider),
                ))),
                ..Default::default()
            }),
            ..Default::default()
        };
        let pinned = NativeTable::open_at_version(uri, "events", retained, params)
            .await
            .unwrap();
        assert_eq!(pinned.version().await.unwrap(), retained);
        assert_eq!(pinned.count_rows(None).await.unwrap(), rows);
        assert_eq!(
            pinned.latest_storage_options().await.unwrap(),
            Some(HashMap::from([("token".into(), "explicit".into())])),
        );
        assert!(pinned.dataset.ensure_mutable().is_err());
    }

    /// The per-row error store is a server feature; a LanceDB Embedded table says so
    /// rather than answering with an empty listing.
    #[tokio::test]
    async fn test_function_errors_are_remote_only() {
        let tmp_dir = tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let batch = make_test_batches();
        let table = conn
            .create_table("t", batch.clone())
            .execute()
            .await
            .unwrap();
        let err = table
            .function_errors(FunctionErrorsRequest::new())
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::NotSupported { message } if message.contains("LanceDB Enterprise")),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn test_open_not_found() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let table = NativeTable::open(uri).await;
        assert!(matches!(table.unwrap_err(), Error::TableNotFound { .. }));
    }

    #[tokio::test]
    async fn test_open_not_found_missing_lance_dir() {
        let tmp_dir = tempdir().unwrap();
        let dataset_path = tmp_dir.path().join("test.lance");

        let err = NativeTable::open(dataset_path.to_str().unwrap())
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::TableNotFound { name, .. } if name == "test"),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn test_open_not_found_when_empty_directory_exists() {
        let tmp_dir = tempdir().unwrap();
        let dataset_path = tmp_dir.path().join("test.lance");
        std::fs::create_dir(&dataset_path).unwrap();

        let err = NativeTable::open(dataset_path.to_str().unwrap())
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::TableNotFound { name, .. } if name == "test"),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn test_open_not_found_when_only_uncommitted_storage_exists() {
        let tmp_dir = tempdir().unwrap();
        let dataset_path = tmp_dir.path().join("test.lance");
        let data_dir = dataset_path.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        std::fs::write(data_dir.join("orphan.lance"), b"uncommitted").unwrap();

        let err = NativeTable::open(dataset_path.to_str().unwrap())
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::TableNotFound { name, .. } if name == "test"),
            "got {err:?}"
        );
    }

    /// Listing databases discover physical `*.lance` entries. That snapshot is not an
    /// authoritative table-existence check: only a committed manifest makes a table
    /// openable, and the entry could also be concurrently created or dropped.
    #[tokio::test]
    async fn test_table_names_may_include_uncommitted_storage() {
        let tmp_dir = tempdir().unwrap();
        let db = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        std::fs::create_dir(tmp_dir.path().join("test.lance")).unwrap();

        assert_eq!(
            db.table_names().execute().await.unwrap(),
            vec!["test".to_string()]
        );
        let err = db.open_table("test").execute().await.unwrap_err();
        assert!(
            matches!(&err, Error::TableNotFound { name, .. } if name == "test"),
            "physical storage without a committed manifest is not a table: {err:?}"
        );
    }

    #[derive(Debug)]
    struct ParentListGuardStore {
        inner: Arc<dyn object_store::ObjectStore>,
        parent: object_store::path::Path,
        parent_list_calls: Arc<AtomicUsize>,
    }

    impl std::fmt::Display for ParentListGuardStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("ParentListGuardStore")
        }
    }

    #[async_trait::async_trait]
    #[deny(clippy::missing_trait_methods)]
    impl object_store::ObjectStore for ParentListGuardStore {
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn get_ranges(
            &self,
            location: &object_store::path::Path,
            ranges: &[std::ops::Range<u64>],
        ) -> object_store::Result<Vec<bytes::Bytes>> {
            self.inner.get_ranges(location, ranges).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            if prefix == Some(&self.parent) {
                self.parent_list_calls.fetch_add(1, Ordering::Relaxed);
            }
            self.inner.list(prefix)
        }

        fn list_with_offset(
            &self,
            prefix: Option<&object_store::path::Path>,
            offset: &object_store::path::Path,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            if prefix == Some(&self.parent) {
                self.parent_list_calls.fetch_add(1, Ordering::Relaxed);
            }
            self.inner.list_with_offset(prefix, offset)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            if prefix == Some(&self.parent) {
                self.parent_list_calls.fetch_add(1, Ordering::Relaxed);
            }
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }

        async fn rename_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::RenameOptions,
        ) -> object_store::Result<()> {
            self.inner.rename_opts(from, to, options).await
        }
    }

    #[derive(Debug)]
    struct ParentListGuardWrapper {
        parent_list_calls: Arc<AtomicUsize>,
    }

    impl WrappingObjectStore for ParentListGuardWrapper {
        fn wrap(
            &self,
            _store_prefix: &str,
            inner: Arc<dyn object_store::ObjectStore>,
        ) -> Arc<dyn object_store::ObjectStore> {
            Arc::new(ParentListGuardStore {
                inner,
                parent: object_store::path::Path::from("database"),
                parent_list_calls: self.parent_list_calls.clone(),
            })
        }

        fn wrap_paginated(
            &self,
            _store_prefix: &str,
            _original: Arc<dyn object_store::list::PaginatedListStore>,
        ) -> Option<Arc<dyn object_store::list::PaginatedListStore>> {
            None
        }
    }

    #[tokio::test]
    async fn test_open_missing_never_lists_database_parent() {
        let parent_list_calls = Arc::new(AtomicUsize::new(0));
        let params = ReadParams {
            store_options: Some(ObjectStoreParams {
                object_store_wrapper: Some(Arc::new(ParentListGuardWrapper {
                    parent_list_calls: parent_list_calls.clone(),
                })),
                ..Default::default()
            }),
            ..Default::default()
        };

        let err = NativeTable::open_with_params(
            "memory:///database/missing.lance",
            "missing",
            Vec::new(),
            None,
            Some(params),
            None,
            None,
            HashSet::new(),
            None,
        )
        .await
        .unwrap_err();

        assert!(
            matches!(&err, Error::TableNotFound { name, .. } if name == "missing"),
            "got {err:?}"
        );
        assert_eq!(
            parent_list_calls.load(Ordering::Relaxed),
            0,
            "opening one missing table must not enumerate sibling tables"
        );
    }

    #[test]
    #[cfg(not(windows))]
    fn test_object_store_path() {
        use std::path::Path as StdPath;
        let p = StdPath::new("s3://bucket/path/to/file");
        let c = p.join("subfile");
        assert_eq!(c.to_str().unwrap(), "s3://bucket/path/to/file/subfile");
    }

    #[tokio::test]
    async fn test_count_rows() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let batch = make_test_batches();
        let reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            vec![Ok(batch.clone())],
            batch.schema(),
        ));
        let table = NativeTable::create(
            uri,
            "test",
            vec![],
            reader,
            None,
            None,
            None,
            None,
            HashSet::new(),
        )
        .await
        .unwrap();

        assert_eq!(table.count_rows(None).await.unwrap(), 10);
        assert_eq!(
            table
                .count_rows(Some(Filter::Sql("i >= 5".to_string())))
                .await
                .unwrap(),
            5
        );
    }

    #[derive(Default, Debug)]
    struct NoOpCacheWrapper {
        called: AtomicBool,
    }

    impl NoOpCacheWrapper {
        fn called(&self) -> bool {
            self.called.load(Ordering::Relaxed)
        }
    }

    impl WrappingObjectStore for NoOpCacheWrapper {
        fn wrap(
            &self,
            _store_prefix: &str,
            original: Arc<dyn object_store::ObjectStore>,
        ) -> Arc<dyn object_store::ObjectStore> {
            self.called.store(true, Ordering::Relaxed);
            original
        }

        fn wrap_paginated(
            &self,
            _store_prefix: &str,
            original: Arc<dyn object_store::list::PaginatedListStore>,
        ) -> Option<Arc<dyn object_store::list::PaginatedListStore>> {
            Some(original)
        }
    }

    #[tokio::test]
    async fn test_open_table_options() {
        let tmp_dir = tempdir().unwrap();
        let dataset_path = tmp_dir.path().join("test.lance");
        let uri = dataset_path.to_str().unwrap();
        let conn = connect(uri).execute().await.unwrap();

        let batches = make_test_batches();

        conn.create_table("my_table", batches)
            .execute()
            .await
            .unwrap();

        let wrapper = Arc::new(NoOpCacheWrapper::default());

        let object_store_params = ObjectStoreParams {
            object_store_wrapper: Some(wrapper.clone()),
            ..Default::default()
        };
        let param = ReadParams {
            store_options: Some(object_store_params),
            ..Default::default()
        };
        assert!(!wrapper.called());
        conn.open_table("my_table")
            .lance_read_params(param)
            .execute()
            .await
            .unwrap();
        assert!(wrapper.called());
    }

    fn make_test_batches() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from_iter_values(0..10))]).unwrap()
    }

    #[tokio::test]
    async fn test_tags() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("my_table", some_sample_data())
            .execute()
            .await
            .unwrap();
        assert_eq!(table.version().await.unwrap(), 1);
        table.add(some_sample_data()).execute().await.unwrap();
        assert_eq!(table.version().await.unwrap(), 2);
        let mut tags_manager = table.tags().await.unwrap();
        let tags = tags_manager.list().await.unwrap();
        assert!(tags.is_empty(), "Tags should be empty initially");
        let tag1 = "tag1";
        tags_manager.create(tag1, 1).await.unwrap();
        assert_eq!(tags_manager.get_version(tag1).await.unwrap(), 1);
        let tags = tags_manager.list().await.unwrap();
        assert_eq!(tags.len(), 1);
        assert!(tags.contains_key(tag1));
        assert_eq!(tags.get(tag1).unwrap().version, 1);
        tags_manager.create("tag2", 2).await.unwrap();
        assert_eq!(tags_manager.get_version("tag2").await.unwrap(), 2);
        let tags = tags_manager.list().await.unwrap();
        assert_eq!(tags.len(), 2);
        assert!(tags.contains_key(tag1));
        assert_eq!(tags.get(tag1).unwrap().version, 1);
        assert!(tags.contains_key("tag2"));
        assert_eq!(tags.get("tag2").unwrap().version, 2);
        // Test update and delete
        table.add(some_sample_data()).execute().await.unwrap();
        tags_manager.update(tag1, 3).await.unwrap();
        assert_eq!(tags_manager.get_version(tag1).await.unwrap(), 3);
        tags_manager.delete("tag2").await.unwrap();
        let tags = tags_manager.list().await.unwrap();
        assert_eq!(tags.len(), 1);
        assert!(tags.contains_key(tag1));
        assert_eq!(tags.get(tag1).unwrap().version, 3);
        // Test checkout tag
        table.add(some_sample_data()).execute().await.unwrap();
        assert_eq!(table.version().await.unwrap(), 4);
        table.checkout_tag(tag1).await.unwrap();
        assert_eq!(table.version().await.unwrap(), 3);
        table.checkout_latest().await.unwrap();
        assert_eq!(table.version().await.unwrap(), 4);
    }

    #[rstest::rstest]
    #[case(None)]
    #[case(Some(Duration::ZERO))]
    #[case(Some(Duration::from_secs(60)))]
    #[tokio::test]
    async fn test_checkout_tag_preserves_handle_branch(#[case] interval: Option<Duration>) {
        let tmp_dir = tempdir().unwrap();
        let mut builder = ConnectBuilder::new(tmp_dir.path().to_str().unwrap());
        if let Some(interval) = interval {
            builder = builder.read_consistency_interval(interval);
        }
        let conn = builder.execute().await.unwrap();
        let main = conn
            .create_table("my_table", sample_rows(vec![0]))
            .execute()
            .await
            .unwrap();
        let exp = main.create_branch("exp", 1u64).await.unwrap();
        let other = main.create_branch("other", 1u64).await.unwrap();
        let handles = [
            (&main, "main", 100),
            (&exp, "exp", 10),
            (&other, "other", 20),
        ];
        for (handle, tag, row) in handles {
            handle.add(sample_rows(vec![row])).execute().await.unwrap();
            // Equal version numbers must still resolve to each branch's own data.
            assert_eq!(handle.version().await.unwrap(), 2);
            handle.tags().await.unwrap().create(tag, 2).await.unwrap();
        }

        for (handle, own_branch, own_row) in handles {
            for (_, foreign_branch, foreign_row) in handles {
                if foreign_branch == own_branch {
                    continue;
                }
                handle.checkout_tag(foreign_branch).await.unwrap();
                assert_eq!(handle.version().await.unwrap(), 2);
                assert_eq!(
                    handle.current_branch().as_deref(),
                    (foreign_branch != "main").then_some(foreign_branch)
                );
                assert_eq!(handle.count_rows(None).await.unwrap(), 2);
                assert_eq!(
                    handle
                        .count_rows(Some(format!("i = {foreign_row}")))
                        .await
                        .unwrap(),
                    1
                );
                assert!(handle.add(sample_rows(vec![999])).execute().await.is_err());
                let err = handle.restore().await.unwrap_err();
                assert!(matches!(err, Error::InvalidInput { .. }), "{err}");
                assert_eq!(
                    handle
                        .count_rows(Some(format!("i = {foreign_row}")))
                        .await
                        .unwrap(),
                    1
                );
                // A snapshot copy must retain the handle's branch, too.
                let snapshot = handle.checkout_current().await.unwrap();
                assert!(snapshot.restore().await.is_err());
                snapshot.checkout_latest().await.unwrap();
                assert_eq!(
                    snapshot.current_branch().as_deref(),
                    (own_branch != "main").then_some(own_branch)
                );
                // Numeric time travel still reads the visible snapshot's branch.
                handle.checkout(2).await.unwrap();
                assert_eq!(
                    handle
                        .count_rows(Some(format!("i = {foreign_row}")))
                        .await
                        .unwrap(),
                    1
                );
                // Explicit branch/version references must resolve the branch
                // even when both snapshots have the same version number.
                handle
                    .dataset()
                    .unwrap()
                    .as_time_travel((own_branch, 2u64))
                    .await
                    .unwrap();
                assert_eq!(
                    handle
                        .count_rows(Some(format!("i = {own_row}")))
                        .await
                        .unwrap(),
                    1
                );
                handle.checkout_tag(foreign_branch).await.unwrap();
                handle.dataset().unwrap().reload().await.unwrap();
                assert_eq!(
                    handle
                        .count_rows(Some(format!("i = {foreign_row}")))
                        .await
                        .unwrap(),
                    1
                );
                handle.checkout_latest().await.unwrap();
                assert_eq!(
                    handle.current_branch().as_deref(),
                    (own_branch != "main").then_some(own_branch)
                );
            }
        }

        // Rejected restores must not commit to either the source or destination.
        for (_, branch, row) in handles {
            let fresh = conn
                .open_table("my_table")
                .branch(branch)
                .execute()
                .await
                .unwrap();
            assert_eq!(fresh.version().await.unwrap(), 2);
            assert_eq!(fresh.count_rows(None).await.unwrap(), 2);
            assert_eq!(
                fresh.count_rows(Some(format!("i = {row}"))).await.unwrap(),
                1
            );
        }
        for (handle, _, row) in handles {
            handle
                .add(sample_rows(vec![row + 1]))
                .execute()
                .await
                .unwrap();
        }
        for (handle, branch, row) in handles {
            let fresh = conn
                .open_table("my_table")
                .branch(branch)
                .execute()
                .await
                .unwrap();
            assert_eq!(fresh.version().await.unwrap(), 3);
            assert_eq!(fresh.count_rows(None).await.unwrap(), 3);
            for (_, _, candidate) in handles {
                assert_eq!(
                    fresh
                        .count_rows(Some(format!("i = {}", candidate + 1)))
                        .await
                        .unwrap(),
                    usize::from(candidate == row)
                );
            }
            handle.checkout_tag(branch).await.unwrap();
            handle.restore().await.unwrap();
        }
        // Same-branch restores must publish only on the handle's own branch.
        for (_, branch, row) in handles {
            let fresh = conn
                .open_table("my_table")
                .branch(branch)
                .execute()
                .await
                .unwrap();
            assert_eq!(fresh.version().await.unwrap(), 4);
            assert_eq!(fresh.count_rows(None).await.unwrap(), 2);
            assert_eq!(
                fresh.count_rows(Some(format!("i = {row}"))).await.unwrap(),
                1
            );
        }
    }

    #[rstest::rstest]
    #[case(None)]
    #[case(Some(Duration::ZERO))]
    #[case(Some(Duration::from_secs(60)))]
    #[tokio::test]
    async fn test_branch_identity_after_foreign_snapshot(
        #[case] interval: Option<Duration>,
        #[values(false, true)] restore: bool,
        #[values(false, true)] snapshot_copy: bool,
    ) {
        let tmp_dir = tempdir().unwrap();
        let mut builder = ConnectBuilder::new(tmp_dir.path().to_str().unwrap());
        if let Some(interval) = interval {
            builder = builder.read_consistency_interval(interval);
        }
        let conn = builder.execute().await.unwrap();
        let main = conn
            .create_table("my_table", sample_rows(vec![0]))
            .execute()
            .await
            .unwrap();
        let stale = main.create_branch("exp", 1u64).await.unwrap();
        stale.add(sample_rows(vec![10])).execute().await.unwrap();
        let ordinary_pin = stale.checkout_current().await.unwrap();
        main.add(sample_rows(vec![100])).execute().await.unwrap();
        main.tags()
            .await
            .unwrap()
            .create("main-tip", 2)
            .await
            .unwrap();

        stale.checkout_tag("main-tip").await.unwrap();
        let stale = if snapshot_copy {
            stale.checkout_current().await.unwrap()
        } else {
            stale
        };
        // Reusing a name must not let the old handle attach or commit to the
        // replacement, even after its visible snapshot left the original branch.
        main.delete_branch("exp").await.unwrap();
        let replacement = main.create_branch("exp", 1u64).await.unwrap();
        replacement
            .add(sample_rows(vec![20]))
            .execute()
            .await
            .unwrap();
        replacement
            .tags()
            .await
            .unwrap()
            .create("replacement", 1)
            .await
            .unwrap();

        let err = if restore {
            // This tag resolves to the original branch name, but a different
            // BranchIdentifier. Merely comparing branch names cannot catch it.
            stale.checkout_tag("replacement").await.unwrap();
            stale.restore().await.unwrap_err()
        } else {
            stale.checkout_latest().await.unwrap_err()
        };
        assert!(err.to_string().contains("deleted and recreated"), "{err}");
        assert_eq!(stale.version().await.unwrap(), if restore { 1 } else { 2 });
        assert!(stale.add(sample_rows(vec![999])).execute().await.is_err());
        assert!(ordinary_pin.checkout_latest().await.is_err());

        // Neither rejection may publish a new version or change either tip.
        for (branch, expected_row) in [("main", 100), ("exp", 20)] {
            let fresh = conn
                .open_table("my_table")
                .branch(branch)
                .execute()
                .await
                .unwrap();
            assert_eq!(fresh.version().await.unwrap(), 2);
            assert_eq!(fresh.count_rows(None).await.unwrap(), 2);
            for row in [0, 10, 20, 100, 999] {
                assert_eq!(
                    fresh.count_rows(Some(format!("i = {row}"))).await.unwrap(),
                    usize::from(row == 0 || row == expected_row),
                    "unexpected contents on {branch} for row {row}"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_branches() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();

        // main: one row at v1
        let table = conn
            .create_table("my_table", some_sample_data())
            .execute()
            .await
            .unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 1);
        assert_eq!(table.current_branch(), None);
        let main_version = table.version().await.unwrap();

        // branch off main's current version; it starts with main's data
        let branch = table.create_branch("exp", main_version).await.unwrap();
        assert_eq!(branch.current_branch().as_deref(), Some("exp"));
        assert_eq!(branch.count_rows(None).await.unwrap(), 1);

        // writes on the branch are isolated from main
        branch.add(some_sample_data()).execute().await.unwrap();
        assert_eq!(branch.count_rows(None).await.unwrap(), 2);
        assert_eq!(
            table.count_rows(None).await.unwrap(),
            1,
            "main must be untouched by branch writes"
        );

        // the branch shows up in the listing
        let branches = table.list_branches().await.unwrap();
        assert!(branches.contains_key("exp"));

        // checking out the branch from the main handle sees the branch's latest data
        let checked_out = table.checkout_branch("exp", None).await.unwrap();
        assert_eq!(checked_out.current_branch().as_deref(), Some("exp"));
        assert_eq!(checked_out.count_rows(None).await.unwrap(), 2);

        // open_table(...).branch(...) opens directly onto the branch
        let opened = conn
            .open_table("my_table")
            .branch("exp")
            .execute()
            .await
            .unwrap();
        assert_eq!(opened.current_branch().as_deref(), Some("exp"));
        assert_eq!(opened.count_rows(None).await.unwrap(), 2);

        // delete removes it from the listing
        table.delete_branch("exp").await.unwrap();
        let branches = table.list_branches().await.unwrap();
        assert!(!branches.contains_key("exp"));
    }

    #[tokio::test]
    async fn test_branch_version_checkout() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();

        // main: a single fork-point row (i = 0)
        let table = conn
            .create_table("my_table", sample_rows(vec![0]))
            .execute()
            .await
            .unwrap();
        let fork_point = table.version().await.unwrap();

        // Fork "exp", then advance exp AND main independently past the fork so
        // they diverge while sharing version numbers.
        let branch = table.create_branch("exp", fork_point).await.unwrap();
        let exp_fork = branch.version().await.unwrap(); // exp's shallow-clone version
        branch.add(sample_rows(vec![1])).execute().await.unwrap(); // exp: {0, 1}
        let exp_v2 = branch.version().await.unwrap();
        let exp_v2_time = branch
            .list_versions()
            .await
            .unwrap()
            .last()
            .unwrap()
            .timestamp;
        branch.add(sample_rows(vec![2])).execute().await.unwrap(); // exp HEAD: {0, 1, 2}

        // main's own commit reaches the SAME version number with different data
        table
            .add(sample_rows(vec![100, 101, 102]))
            .execute()
            .await
            .unwrap(); // main HEAD: {0, 100, 101, 102}
        let main_v2 = table.version().await.unwrap();
        assert_eq!(
            exp_v2, main_v2,
            "branch and main must share the version number for this test to mean anything"
        );

        // Open exp at the shared version. The data must be exp's, not main's:
        // count alone cannot prove this (main@v2 differs), so assert provenance
        // by content.
        let pinned = conn
            .open_table("my_table")
            .branch("exp")
            .version(exp_v2)
            .execute()
            .await
            .unwrap();
        assert_eq!(pinned.current_branch().as_deref(), Some("exp"));
        // isolated from exp's HEAD (3 rows) and from main@v2 (4 rows)
        assert_eq!(pinned.count_rows(None).await.unwrap(), 2);
        // exp's post-fork row is visible; main's divergent rows are not
        assert_eq!(
            pinned.count_rows(Some("i = 1".to_string())).await.unwrap(),
            1
        );
        assert_eq!(
            pinned
                .count_rows(Some("i = 100".to_string()))
                .await
                .unwrap(),
            0
        );

        // the same coordinate is reachable directly via checkout_branch(name, version)
        let pinned_direct = table.checkout_branch("exp", Some(exp_v2)).await.unwrap();
        assert_eq!(pinned_direct.current_branch().as_deref(), Some("exp"));
        assert_eq!(pinned_direct.count_rows(None).await.unwrap(), 2);

        branch.checkout_as_of(exp_v2_time).await.unwrap();
        assert_eq!(branch.current_branch().as_deref(), Some("exp"));
        assert_eq!(branch.version().await.unwrap(), exp_v2);
        assert_eq!(branch.count_rows(None).await.unwrap(), 2);

        // the HEADs are unaffected
        let head = conn
            .open_table("my_table")
            .branch("exp")
            .execute()
            .await
            .unwrap();
        assert_eq!(head.count_rows(None).await.unwrap(), 3);
        assert_eq!(table.count_rows(None).await.unwrap(), 4);

        // a pinned version is a detached head: writes are rejected
        assert!(pinned.add(sample_rows(vec![9])).execute().await.is_err());
        let exp_head = head.version().await.unwrap();
        for pinned_table in [&pinned, &pinned_direct] {
            let mut merge = pinned_table.merge_insert(&["i"]);
            merge
                .when_matched_update_all(None)
                .when_not_matched_insert_all();
            let err = merge.execute(sample_rows(vec![300])).await.unwrap_err();
            assert!(matches!(err, Error::InvalidInput { message }
                if message == "table cannot be modified when a specific version is checked out"));
            assert_eq!(pinned_table.version().await.unwrap(), exp_v2);
            assert_eq!(pinned_table.count_rows(None).await.unwrap(), 2);
        }
        assert_eq!(head.version().await.unwrap(), exp_head);
        assert_eq!(head.count_rows(None).await.unwrap(), 3);
        assert_eq!(table.version().await.unwrap(), main_v2);
        assert_eq!(table.count_rows(None).await.unwrap(), 4);

        // version-only (no branch) time-travels main itself: its fork-point
        // version holds only main's first row, and the shared version number
        // resolves to main's data, not the branch's ("opens main at the version")
        let old_main = conn
            .open_table("my_table")
            .version(fork_point)
            .execute()
            .await
            .unwrap();
        assert_eq!(old_main.current_branch(), None);
        assert_eq!(old_main.count_rows(None).await.unwrap(), 1);
        let shared_on_main = conn
            .open_table("my_table")
            .version(exp_v2)
            .execute()
            .await
            .unwrap();
        assert_eq!(shared_on_main.current_branch(), None);
        assert_eq!(shared_on_main.count_rows(None).await.unwrap(), 4);

        // a nonexistent version is rejected
        assert!(
            conn.open_table("my_table")
                .version(9999)
                .execute()
                .await
                .is_err()
        );

        // a nonexistent version on a branch is rejected too: this resolves on
        // the branch's path, a distinct miss from the main lookup above
        assert!(
            conn.open_table("my_table")
                .branch("exp")
                .version(9999)
                .execute()
                .await
                .is_err()
        );

        // opening the branch at its fork point (the shallow-clone manifest)
        // shows just the cloned state: main's fork-point row
        let exp_at_fork = conn
            .open_table("my_table")
            .branch("exp")
            .version(exp_fork)
            .execute()
            .await
            .unwrap();
        assert_eq!(exp_at_fork.current_branch().as_deref(), Some("exp"));
        assert_eq!(exp_at_fork.count_rows(None).await.unwrap(), 1);

        // checkout_latest re-attaches the pinned handle to the BRANCH's HEAD
        // (writable again), not main's HEAD, and not staying pinned
        pinned.checkout_latest().await.unwrap();
        assert_eq!(pinned.current_branch().as_deref(), Some("exp"));
        assert_eq!(pinned.count_rows(None).await.unwrap(), 3); // exp HEAD, not main's 4
        pinned.add(sample_rows(vec![3])).execute().await.unwrap();
        assert_eq!(pinned.count_rows(None).await.unwrap(), 4); // writable again
    }

    #[test]
    fn test_branch_version_checkout_during_timestamp_lookup() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempdir().unwrap();
            let db = connect(dir.path().to_str().unwrap())
                .execute()
                .await
                .unwrap();
            let table = db
                .create_table("items", sample_rows(vec![0]))
                .execute()
                .await
                .unwrap();
            let branch = table.create_branch("exp", 1u64).await.unwrap();
            table.add(sample_rows(vec![1])).execute().await.unwrap();
            let cutoff = table
                .list_versions()
                .await
                .unwrap()
                .pop()
                .unwrap()
                .timestamp;
            // At the cutoff main was at v2 and exp was at v1.
            table.add(sample_rows(vec![4])).execute().await.unwrap();
            branch.add(sample_rows(vec![2])).execute().await.unwrap();
            branch.add(sample_rows(vec![3])).execute().await.unwrap();
            branch
                .tags()
                .await
                .unwrap()
                .create("exp-head", 3)
                .await
                .unwrap();

            // Hold the filesystem worker so the first poll snapshots main and
            // suspends in its version lookup. Keep that future unpolled while
            // the tag checkout changes the same handle's branch.
            let (entered, ready) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel::<()>();
            let worker = tokio::task::spawn_blocking(move || {
                entered.send(()).unwrap();
                let _ = wait.recv();
            });
            ready.await.unwrap();
            let mut checkout = std::pin::pin!(table.checkout_as_of(cutoff));
            assert!(futures::poll!(checkout.as_mut()).is_pending());
            drop(release);
            worker.await.unwrap();
            table.checkout_tag("exp-head").await.unwrap();
            checkout.await.unwrap();

            assert_eq!(table.current_branch().as_deref(), Some("exp"));
            assert_eq!(table.version().await.unwrap(), 1);
            assert_eq!(table.count_rows(None).await.unwrap(), 1);
        });
    }

    #[tokio::test]
    async fn test_branch_version_two_branches() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();

        let table = conn
            .create_table("my_table", sample_rows(vec![0]))
            .execute()
            .await
            .unwrap();
        let fork_point = table.version().await.unwrap();

        // two branches off the same point, each advanced once so they reach the
        // SAME version number with divergent data
        let exp1 = table.create_branch("exp1", fork_point).await.unwrap();
        let exp2 = table.create_branch("exp2", fork_point).await.unwrap();
        exp1.add(sample_rows(vec![10])).execute().await.unwrap();
        exp2.add(sample_rows(vec![20])).execute().await.unwrap();
        let v1 = exp1.version().await.unwrap();
        let v2 = exp2.version().await.unwrap();
        assert_eq!(v1, v2, "both branches must reach the same version number");

        // that shared version number resolves to each branch's own data
        let at1 = table.checkout_branch("exp1", Some(v1)).await.unwrap();
        assert_eq!(at1.count_rows(Some("i = 10".to_string())).await.unwrap(), 1);
        assert_eq!(at1.count_rows(Some("i = 20".to_string())).await.unwrap(), 0);
        let at2 = table.checkout_branch("exp2", Some(v2)).await.unwrap();
        assert_eq!(at2.count_rows(Some("i = 20".to_string())).await.unwrap(), 1);
        assert_eq!(at2.count_rows(Some("i = 10".to_string())).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn test_create_branch_from_tag_on_branch_with_same_version_as_main() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();

        let table = conn
            .create_table("my_table", sample_rows(vec![0]))
            .execute()
            .await
            .unwrap();
        let fork_point = table.version().await.unwrap();

        // Advance exp and main to the same version number with different rows.
        let exp = table.create_branch("exp", fork_point).await.unwrap();
        exp.add(sample_rows(vec![10])).execute().await.unwrap();
        let exp_version = exp.version().await.unwrap();
        table.add(sample_rows(vec![100])).execute().await.unwrap();
        assert_eq!(exp_version, table.version().await.unwrap());

        // Tag exp at that shared version number. The tag must keep exp's branch
        // identity, so forking from it sees exp's snapshot rather than main's
        // version with the same number.
        let mut tags = exp.tags().await.unwrap();
        tags.create("exp-v2", exp_version).await.unwrap();

        let from_tag = table
            .create_branch(
                "from-tag",
                lance::dataset::refs::Ref::Tag("exp-v2".to_string()),
            )
            .await
            .unwrap();
        assert_eq!(from_tag.current_branch().as_deref(), Some("from-tag"));
        assert_eq!(
            from_tag
                .count_rows(Some("i = 10".to_string()))
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            from_tag
                .count_rows(Some("i = 100".to_string()))
                .await
                .unwrap(),
            0
        );
    }

    #[tokio::test]
    async fn test_branch_name_validation() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let conn = ConnectBuilder::new(uri).execute().await.unwrap();
        let table = conn
            .create_table("my_table", some_sample_data())
            .execute()
            .await
            .unwrap();

        // every entry point rejects an empty name instead of passing it down
        assert!(matches!(
            table.create_branch("", 1u64).await,
            Err(Error::InvalidInput { .. })
        ));
        assert!(matches!(
            table.checkout_branch("", None).await,
            Err(Error::InvalidInput { .. })
        ));
        assert!(matches!(
            table.delete_branch("").await,
            Err(Error::InvalidInput { .. })
        ));
        // an empty source branch is rejected too
        assert!(matches!(
            table
                .create_branch(
                    "ok",
                    lance::dataset::refs::Ref::Version(Some(String::new()), None)
                )
                .await,
            Err(Error::InvalidInput { .. })
        ));
    }

    #[tokio::test]
    async fn test_branch_handle_tracks_concurrent_writes() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        // interval = 0 so every read checks storage for new commits
        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("my_table", some_sample_data())
            .execute()
            .await
            .unwrap();
        let v1 = table.version().await.unwrap();

        // two independent handles on the same branch
        let writer = table.create_branch("exp", v1).await.unwrap();
        let reader = conn
            .open_table("my_table")
            .branch("exp")
            .execute()
            .await
            .unwrap();
        assert_eq!(reader.count_rows(None).await.unwrap(), 1);

        // a concurrent write on the branch is visible to the other handle, which
        // tracks the branch's HEAD (not main's)
        writer.add(some_sample_data()).execute().await.unwrap();
        assert_eq!(reader.count_rows(None).await.unwrap(), 2);
        // main is untouched
        assert_eq!(table.count_rows(None).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn test_branch_handle_without_consistency_interval_is_pinned() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        // default interval (None): handles do not auto-refresh
        let conn = ConnectBuilder::new(uri).execute().await.unwrap();
        let table = conn
            .create_table("my_table", some_sample_data())
            .execute()
            .await
            .unwrap();
        let v1 = table.version().await.unwrap();

        let writer = table.create_branch("exp", v1).await.unwrap();
        let reader = conn
            .open_table("my_table")
            .branch("exp")
            .execute()
            .await
            .unwrap();
        assert_eq!(reader.count_rows(None).await.unwrap(), 1);

        // without a consistency interval the reader stays on the version it
        // opened, exactly like a main-branch handle...
        writer.add(some_sample_data()).execute().await.unwrap();
        assert_eq!(reader.count_rows(None).await.unwrap(), 1);

        // ...until it explicitly refreshes
        reader.checkout_latest().await.unwrap();
        assert_eq!(reader.count_rows(None).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn test_dynamic_select() {
        let tc = new_test_connection().await.unwrap();
        let db = tc.connection;

        let table = db
            .create_table("test", some_sample_data())
            .execute()
            .await
            .unwrap();

        let query = table.query().select(Select::dynamic(&[("i_alias", "i")]));

        let result = query.execute().await;
        let batches = result
            .expect("should have result")
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        for batch in batches {
            assert!(batch.column_by_name("i_alias").is_some());
        }
    }

    #[tokio::test]
    async fn test_list_indices_after_another_client_adds_indexed_column() {
        let tc = new_test_connection().await.unwrap();
        let client = tc.reconnect(Duration::ZERO).await.unwrap();
        let table = client
            .create_table(
                "test",
                arrow_array::record_batch!(("w", Int32, [1])).unwrap(),
            )
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["w"], Index::Auto)
            .name("w__btree".into())
            .execute()
            .await
            .unwrap();
        let indices = table.list_indices().await.unwrap();
        assert_eq!(indices.len(), 1);
        assert_eq!(indices[0].columns, ["w"]);

        let version = table.version().await.unwrap();
        let other_client = tc.reconnect(Duration::ZERO).await.unwrap();
        let historical = other_client.open_table("test").execute().await.unwrap();
        historical.checkout(version).await.unwrap();
        historical.schema().await.unwrap();

        let writer = other_client.open_table("test").execute().await.unwrap();
        writer
            .add_columns()
            .transform(NewColumnTransform::SqlExpressions(vec![(
                "i".into(),
                "CAST(NULL AS BIGINT)".into(),
            )]))
            .execute()
            .await
            .unwrap();
        writer
            .create_index(&["i"], Index::Auto)
            .name("i__btree".into())
            .execute()
            .await
            .unwrap();

        let fresh_client = tc.reconnect(Duration::ZERO).await.unwrap();
        let fresh = fresh_client.open_table("test").execute().await.unwrap();
        let fresh_indices = fresh.list_indices().await.unwrap();
        assert_eq!(fresh_indices.len(), 2);
        assert!(fresh_indices.iter().any(|index| index.columns == ["i"]));
        assert!(table.index_stats("i__btree").await.unwrap().is_some());

        let historical_indices = historical.list_indices().await.unwrap();
        assert_eq!(historical_indices.len(), 1);
        assert_eq!(historical_indices[0].columns, ["w"]);
        assert_eq!(historical.version().await.unwrap(), version);

        let indices = table.list_indices().await.unwrap();
        assert_eq!(indices.len(), 2);
        assert!(indices.iter().any(|index| index.columns == ["i"]));
        assert!(indices.iter().any(|index| index.columns == ["w"]));
    }

    fn some_sample_data() -> Box<dyn arrow_array::RecordBatchReader + Send> {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();
        let schema = batch.schema().clone();
        let batch = Ok(batch);

        Box::new(RecordBatchIterator::new(vec![batch], schema))
    }

    /// A single-batch reader holding the given `i` (Int32) values. Lets a test
    /// write distinguishable rows so it can assert data provenance, not row count.
    fn sample_rows(values: Vec<i32>) -> Box<dyn arrow_array::RecordBatchReader + Send> {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(values))],
        )
        .unwrap();
        let schema = batch.schema().clone();

        Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema))
    }

    #[tokio::test]
    async fn test_read_consistency_interval() {
        use crate::utils::background_cache::clock;

        let intervals = vec![
            None,
            Some(0),
            Some(100), // 100 ms
        ];

        for interval in intervals {
            let data = some_sample_data();

            let tmp_dir = tempdir().unwrap();
            let uri = tmp_dir.path().to_str().unwrap();

            let conn1 = ConnectBuilder::new(uri).execute().await.unwrap();
            let table1 = conn1
                .create_empty_table("my_table", RecordBatchReader::schema(&data))
                .execute()
                .await
                .unwrap();

            let mut conn2 = ConnectBuilder::new(uri);
            if let Some(interval) = interval {
                conn2 = conn2.read_consistency_interval(std::time::Duration::from_millis(interval));
            }
            let conn2 = conn2.execute().await.unwrap();
            let table2 = conn2.open_table("my_table").execute().await.unwrap();

            // Freeze the consistency clock now that `table2` has seeded its cache, so the
            // interval only elapses when this test advances it. Otherwise the write and
            // count_rows calls below race the real 100ms interval, which a loaded CI
            // runner loses. Must come after open_table: creating the cache clears the mock.
            clock::pin();

            assert_eq!(table1.count_rows(None).await.unwrap(), 0);
            assert_eq!(table2.count_rows(None).await.unwrap(), 0);

            table1.add(data).execute().await.unwrap();
            assert_eq!(table1.count_rows(None).await.unwrap(), 1);

            match interval {
                None => {
                    assert_eq!(table2.count_rows(None).await.unwrap(), 0);
                    table2.checkout_latest().await.unwrap();
                    assert_eq!(table2.count_rows(None).await.unwrap(), 1);
                }
                Some(0) => {
                    assert_eq!(table2.count_rows(None).await.unwrap(), 1);
                }
                Some(100) => {
                    assert_eq!(table2.count_rows(None).await.unwrap(), 0);
                    clock::advance_by(Duration::from_millis(100));
                    assert_eq!(table2.count_rows(None).await.unwrap(), 1);
                }
                _ => unreachable!(),
            }
        }
    }

    #[tokio::test]
    async fn test_time_travel_write() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("my_table", some_sample_data())
            .execute()
            .await
            .unwrap();
        let version = table.version().await.unwrap();
        table.add(some_sample_data()).execute().await.unwrap();
        let latest_version = table.version().await.unwrap();
        let opened = conn
            .open_table("my_table")
            .version(version)
            .execute()
            .await
            .unwrap();
        table.checkout(version).await.unwrap();
        assert!(table.add(some_sample_data()).execute().await.is_err());
        for pinned_table in [&table, &opened] {
            let mut merge = pinned_table.merge_insert(&["i"]);
            merge
                .when_matched_update_all(None)
                .when_not_matched_insert_all();
            let err = merge.execute(sample_rows(vec![300])).await.unwrap_err();
            assert!(matches!(err, Error::InvalidInput { message }
                if message == "table cannot be modified when a specific version is checked out"));
            assert_eq!(pinned_table.version().await.unwrap(), version);
            assert_eq!(pinned_table.count_rows(None).await.unwrap(), 1);
        }

        table.checkout_latest().await.unwrap();
        assert_eq!(table.version().await.unwrap(), latest_version);
        assert_eq!(table.count_rows(None).await.unwrap(), 2);
        let mut merge = table.merge_insert(&["i"]);
        merge.when_not_matched_insert_all();
        let result = merge.execute(sample_rows(vec![300])).await.unwrap();
        assert_eq!(result.num_inserted_rows, 1);
        assert_eq!(table.count_rows(None).await.unwrap(), 3);
    }

    #[tokio::test]
    async fn test_update_dataset_config() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();

        let table = conn
            .create_table("my_table", some_sample_data())
            .execute()
            .await
            .unwrap();
        let native_tbl = table.as_native().unwrap();

        let manifest = native_tbl.manifest().await.unwrap();
        let base_config_len = manifest.config.len();

        native_tbl
            .update_config(vec![("test_key1".to_string(), "test_val1".to_string())])
            .await
            .unwrap();

        let manifest = native_tbl.manifest().await.unwrap();
        assert_eq!(manifest.config.len(), 1 + base_config_len);
        assert_eq!(
            manifest.config.get("test_key1"),
            Some(&"test_val1".to_string())
        );

        native_tbl
            .update_config(vec![("test_key2".to_string(), "test_val2".to_string())])
            .await
            .unwrap();
        let manifest = native_tbl.manifest().await.unwrap();
        assert_eq!(manifest.config.len(), 2 + base_config_len);
        assert_eq!(
            manifest.config.get("test_key1"),
            Some(&"test_val1".to_string())
        );
        assert_eq!(
            manifest.config.get("test_key2"),
            Some(&"test_val2".to_string())
        );

        native_tbl
            .update_config(vec![(
                "test_key2".to_string(),
                "test_val2_update".to_string(),
            )])
            .await
            .unwrap();
        let manifest = native_tbl.manifest().await.unwrap();
        assert_eq!(manifest.config.len(), 2 + base_config_len);
        assert_eq!(
            manifest.config.get("test_key1"),
            Some(&"test_val1".to_string())
        );
        assert_eq!(
            manifest.config.get("test_key2"),
            Some(&"test_val2_update".to_string())
        );

        native_tbl.delete_config_keys(&["test_key1"]).await.unwrap();
        let manifest = native_tbl.manifest().await.unwrap();
        assert_eq!(manifest.config.len(), 1 + base_config_len);
        assert_eq!(
            manifest.config.get("test_key2"),
            Some(&"test_val2_update".to_string())
        );
    }

    #[tokio::test]
    async fn test_schema_metadata_config() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("my_table", some_sample_data())
            .execute()
            .await
            .unwrap();

        let native_tbl = table.as_native().unwrap();
        let schema = native_tbl.schema().await.unwrap();
        let metadata = schema.metadata();
        assert_eq!(metadata.len(), 0);

        native_tbl
            .replace_schema_metadata(vec![("test_key1".to_string(), "test_val1".to_string())])
            .await
            .unwrap();

        let schema = native_tbl.schema().await.unwrap();
        let metadata = schema.metadata();
        assert_eq!(metadata.len(), 1);
        assert_eq!(metadata.get("test_key1"), Some(&"test_val1".to_string()));

        native_tbl
            .replace_schema_metadata(vec![
                ("test_key1".to_string(), "test_val1_update".to_string()),
                ("test_key2".to_string(), "test_val2".to_string()),
            ])
            .await
            .unwrap();
        let schema = native_tbl.schema().await.unwrap();
        let metadata = schema.metadata();
        assert_eq!(metadata.len(), 2);
        assert_eq!(
            metadata.get("test_key1"),
            Some(&"test_val1_update".to_string())
        );
        assert_eq!(metadata.get("test_key2"), Some(&"test_val2".to_string()));

        native_tbl
            .replace_schema_metadata(vec![(
                "test_key2".to_string(),
                "test_val2_update".to_string(),
            )])
            .await
            .unwrap();
        let schema = native_tbl.schema().await.unwrap();
        let metadata = schema.metadata();
        assert_eq!(
            metadata.get("test_key2"),
            Some(&"test_val2_update".to_string())
        );
    }

    #[tokio::test]
    pub async fn test_field_metadata_update() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("my_table", some_sample_data())
            .execute()
            .await
            .unwrap();

        let native_tbl = table.as_native().unwrap();
        let schema = native_tbl.manifest().await.unwrap().schema;

        let field = schema.field("i").unwrap();
        assert_eq!(field.metadata.len(), 0);

        native_tbl
            .replace_schema_metadata(vec![(
                "test_key2".to_string(),
                "test_val2_update".to_string(),
            )])
            .await
            .unwrap();

        let schema = native_tbl.schema().await.unwrap();
        let metadata = schema.metadata();
        assert_eq!(metadata.len(), 1);
        assert_eq!(
            metadata.get("test_key2"),
            Some(&"test_val2_update".to_string())
        );

        native_tbl
            .update_field_metadata(&[
                FieldMetadataUpdate::new("i").set("test_field_key1", "test_field_val1")
            ])
            .await
            .unwrap();

        let schema = native_tbl.manifest().await.unwrap().schema;
        let field = schema.field("i").unwrap();
        assert_eq!(field.metadata.len(), 1);
        assert_eq!(
            field.metadata.get("test_field_key1"),
            Some(&"test_field_val1".to_string())
        );
    }

    #[tokio::test]
    async fn test_set_unenforced_primary_key() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
                Arc::new(arrow_array::Float64Array::from(vec![1.0, 2.0, 3.0])),
            ],
        )
        .unwrap();
        let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone()));

        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();
        let table = conn.create_table("t", reader).execute().await.unwrap();

        // Reject empty input.
        let err = table
            .set_unenforced_primary_key(Vec::<&str>::new())
            .await
            .expect_err("empty input should be rejected");
        assert!(matches!(err, Error::InvalidInput { .. }), "got {:?}", err);

        // Reject compound (multi-column) input.
        let err = table
            .set_unenforced_primary_key(["id", "name"])
            .await
            .expect_err("compound primary key should be rejected");
        assert!(matches!(err, Error::InvalidInput { .. }), "got {:?}", err);

        // Reject unknown column.
        let err = table
            .set_unenforced_primary_key(["nonexistent"])
            .await
            .expect_err("nonexistent column should be rejected");
        assert!(matches!(err, Error::InvalidInput { .. }), "got {:?}", err);

        // Reject unsupported dtype (Float64).
        let err = table
            .set_unenforced_primary_key(["score"])
            .await
            .expect_err("Float64 should be rejected");
        assert!(matches!(err, Error::InvalidInput { .. }), "got {:?}", err);

        // None of the rejected calls set a primary key.
        let lance_schema = table.as_native().unwrap().manifest().await.unwrap().schema;
        assert!(lance_schema.unenforced_primary_key().is_empty());

        // Happy path: set the primary key to "id".
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        let lance_schema = table.as_native().unwrap().manifest().await.unwrap().schema;
        let pk = lance_schema.unenforced_primary_key();
        assert_eq!(pk.len(), 1);
        assert_eq!(pk[0].name, "id");
        // Position metadata is 1-indexed.
        assert_eq!(
            pk[0].metadata.get(LANCE_UNENFORCED_PRIMARY_KEY_POSITION),
            Some(&"1".to_string())
        );

        // The primary key is immutable: re-setting it is rejected, whether to
        // the same column or a different one.
        let err = table
            .set_unenforced_primary_key(["id"])
            .await
            .expect_err("re-setting the same primary key should be rejected");
        assert!(matches!(err, Error::InvalidInput { .. }), "got {:?}", err);
        let err = table
            .set_unenforced_primary_key(["name"])
            .await
            .expect_err("changing the primary key should be rejected");
        assert!(matches!(err, Error::InvalidInput { .. }), "got {:?}", err);

        // The primary key is unchanged after the rejected calls.
        let lance_schema = table.as_native().unwrap().manifest().await.unwrap().schema;
        let pk = lance_schema.unenforced_primary_key();
        assert_eq!(pk.len(), 1);
        assert_eq!(pk[0].name, "id");
    }

    #[tokio::test]
    async fn test_set_unenforced_primary_key_concurrent() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone()));

        // A long read-consistency interval keeps each handle pinned to the
        // version it opened, so the second handle commits against a stale
        // base — the same situation as two processes racing.
        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(3600))
            .execute()
            .await
            .unwrap();
        conn.create_table("t", reader).execute().await.unwrap();

        let table_a = conn.open_table("t").execute().await.unwrap();
        let table_b = conn.open_table("t").execute().await.unwrap();

        // Handle A sets the primary key first.
        table_a.set_unenforced_primary_key(["id"]).await.unwrap();

        // Handle B committed against a stale base that had no primary key, so
        // its own up-front check did not see A's key. The commit itself must
        // still fail rather than silently overriding A's primary key. (The
        // cross-process race on a *different* column is caught by the Lance
        // commit layer.)
        let err = table_b
            .set_unenforced_primary_key(["id"])
            .await
            .expect_err("concurrent primary key commit on a stale base should fail");
        assert!(
            !matches!(err, Error::InvalidInput { .. }),
            "expected a commit-time conflict, not an up-front input error: {:?}",
            err
        );

        // The committed primary key is exactly what A set — no corruption.
        let fresh = conn.open_table("t").execute().await.unwrap();
        let lance_schema = fresh.as_native().unwrap().manifest().await.unwrap().schema;
        let pk = lance_schema.unenforced_primary_key();
        assert_eq!(pk.len(), 1);
        assert_eq!(pk[0].name, "id");
    }

    #[tokio::test]
    async fn test_enable_rte() {
        use arrow_array::StringArray;
        use lance::dataset::mem_wal::DatasetMemWalExt;

        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
        )
        .unwrap();
        let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone()));

        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();
        let table = conn.create_table("t", reader).execute().await.unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();

        // Reject num_buckets out of range.
        for bad in [0u32, 1025] {
            let err = table
                .enable_rte(RTEWriteSpec::bucket("id", bad))
                .await
                .expect_err("should reject");
            assert!(matches!(err, Error::InvalidInput { .. }), "got {:?}", err);
        }

        // Happy path: install spec; verify RTE details record it.
        table
            .enable_rte(RTEWriteSpec::bucket("id", 4))
            .await
            .unwrap();

        let native_tbl = table.as_native().unwrap();
        let dataset = native_tbl.dataset.get().await.unwrap();
        let details = dataset
            .mem_wal_index_details()
            .await
            .unwrap()
            .expect("MemWAL index should be initialized");
        assert_eq!(details.num_shards, 4);
        assert_eq!(details.sharding_specs.len(), 1);
        let installed = &details.sharding_specs[0];
        assert_eq!(installed.fields.len(), 1);
        let f = &installed.fields[0];
        assert_eq!(f.transform.as_deref(), Some("bucket"));
        assert_eq!(
            f.parameters.get("num_buckets").map(String::as_str),
            Some("4")
        );
        // Bucket parameters must hold only `num_buckets`.
        assert_eq!(f.parameters.len(), 1);

        // Mutation rejected.
        let err = table
            .enable_rte(RTEWriteSpec::bucket("id", 8))
            .await
            .expect_err("mutation should be rejected");
        assert!(matches!(err, Error::InvalidInput { .. }), "got {:?}", err);
    }

    /// A spec is refused on a table without an unenforced primary key, for every
    /// sharding mode, and a refused spec leaves nothing installed.
    #[tokio::test]
    async fn test_enable_rte_requires_primary_key() {
        use lance::dataset::mem_wal::DatasetMemWalExt;

        let tmp_dir = tempdir().unwrap();
        let conn = ConnectBuilder::new(tmp_dir.path().to_str().unwrap())
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow_array::Int64Array::from(vec![1, 2]))],
        )
        .unwrap();
        let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema));
        let table = conn.create_table("t", reader).execute().await.unwrap();
        let installed = |table: &Table| {
            let table = table.clone();
            async move {
                let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
                dataset.mem_wal_index_details().await.unwrap().is_some()
            }
        };

        for spec in [
            RTEWriteSpec::unsharded(),
            RTEWriteSpec::bucket("id", 4),
            RTEWriteSpec::identity("id"),
        ] {
            let err = table.enable_rte(spec).await.unwrap_err();
            assert!(
                matches!(&err, Error::InvalidInput { message } if message.contains("primary key")),
                "got {err:?}"
            );
            assert!(!installed(&table).await);
        }

        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        assert!(installed(&table).await);
    }

    /// Config key the precondition tests refuse an install over.
    const FORBIDDEN_KEY: &str = "forbidden";

    /// A table with an unenforced primary key.
    async fn rte_ready_table(uri: &str) -> Table {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow_array::Int64Array::from(vec![1, 2]))],
        )
        .unwrap();
        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();
        let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema));
        let table = conn.create_table("t", reader).execute().await.unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table
    }

    async fn mem_wal_installed(table: &Table) -> bool {
        use lance::dataset::mem_wal::DatasetMemWalExt;
        table.checkout_latest().await.unwrap();
        let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
        dataset.mem_wal_index_details().await.unwrap().is_some()
    }

    /// Commit [`FORBIDDEN_KEY`] from a handle separate from the table's, as a
    /// `CompositeOperation` or a legacy `UpdateConfig`.
    fn commit_forbidden_key(dataset: &Dataset, composite: bool) {
        use lance::dataset::CommitBuilder;
        use lance::dataset::transaction::{Operation, Transaction, UpdateMap};
        use lance_table::transaction::action::{
            Action, CompositeOperation, ConfigUpdate, UserStep,
        };
        let mut dataset = dataset.clone();
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async move {
                if composite {
                    let update = ConfigUpdate::default().with_config(UpdateMap {
                        update_entries: vec![
                            (FORBIDDEN_KEY.to_string(), Some("1".to_string())).into(),
                        ],
                        replace: false,
                    });
                    let transaction = Transaction::new_from_version(
                        dataset.version().version,
                        Operation::CompositeOperation(CompositeOperation::new(vec![
                            UserStep::new("forbid", vec![Action::ConfigUpdate(update)]),
                        ])),
                    );
                    CommitBuilder::new(Arc::new(dataset))
                        .with_experimental_composite_operations(true)
                        .execute(transaction)
                        .await
                        .unwrap();
                } else {
                    dataset
                        .update_config([(FORBIDDEN_KEY.to_string(), "1".to_string())])
                        .await
                        .unwrap();
                }
            })
        });
    }

    /// A precondition refusing [`FORBIDDEN_KEY`] that counts its calls and, on
    /// its first call only, commits the key after passing.
    fn racing_precondition(calls: Arc<AtomicUsize>, race: Option<bool>) -> RtePrecondition {
        Arc::new(move |dataset: &Dataset| {
            if dataset.config().contains_key(FORBIDDEN_KEY) {
                return Err(Error::InvalidInput {
                    message: "forbidden key present".into(),
                });
            }
            if calls.fetch_add(1, Ordering::SeqCst) == 0
                && let Some(composite) = race
            {
                commit_forbidden_key(dataset, composite);
            }
            Ok(())
        })
    }

    #[tokio::test]
    async fn test_enable_rte_precondition_refuses() {
        let tmp_dir = tempdir().unwrap();
        let table = rte_ready_table(tmp_dir.path().to_str().unwrap()).await;
        table
            .as_native()
            .unwrap()
            .update_config([(FORBIDDEN_KEY.to_string(), "1".to_string())])
            .await
            .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let err = table
            .enable_rte_with_precondition(
                RTEWriteSpec::unsharded(),
                racing_precondition(calls, None),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "got {err:?}");
        assert!(!mem_wal_installed(&table).await);
    }

    /// A `CompositeOperation` landing between the check and the install makes
    /// Lance reject the install; the retry's check sees the key and refuses.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_enable_rte_precondition_rechecks_after_conflict() {
        let tmp_dir = tempdir().unwrap();
        let table = rte_ready_table(tmp_dir.path().to_str().unwrap()).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let err = table
            .enable_rte_with_precondition(
                RTEWriteSpec::unsharded(),
                racing_precondition(calls.clone(), Some(true)),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("forbidden")),
            "got {err:?}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(!mem_wal_installed(&table).await);
    }

    /// Negative control: a check made before plain `enable_rte` does not
    /// cover a commit landing before its checkout, so the install lands.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_enable_rte_check_before_call_misses_race() {
        let tmp_dir = tempdir().unwrap();
        let table = rte_ready_table(tmp_dir.path().to_str().unwrap()).await;
        let check = racing_precondition(Arc::new(AtomicUsize::new(0)), Some(true));
        let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
        check(&dataset).unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        assert!(mem_wal_installed(&table).await);
        let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
        assert!(dataset.config().contains_key(FORBIDDEN_KEY));
    }

    /// Lance rebases the install over a legacy `UpdateConfig`, so the check is
    /// not re-run and the install lands over the key.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_enable_rte_precondition_not_rechecked_over_update_config() {
        let tmp_dir = tempdir().unwrap();
        let table = rte_ready_table(tmp_dir.path().to_str().unwrap()).await;
        let calls = Arc::new(AtomicUsize::new(0));
        table
            .enable_rte_with_precondition(
                RTEWriteSpec::unsharded(),
                racing_precondition(calls.clone(), Some(false)),
            )
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(mem_wal_installed(&table).await);
        let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
        assert!(dataset.config().contains_key(FORBIDDEN_KEY));
    }

    #[tokio::test]
    async fn test_enable_rte_unsharded() {
        use lance::dataset::mem_wal::DatasetMemWalExt;

        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow_array::Int64Array::from(vec![1]))],
        )
        .unwrap();
        let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone()));
        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();
        let table = conn.create_table("t", reader).execute().await.unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();

        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
        let details = dataset
            .mem_wal_index_details()
            .await
            .unwrap()
            .expect("MemWAL index should be initialized");
        assert_eq!(details.num_shards, 1);
        assert_eq!(details.sharding_specs.len(), 1);
        let f = &details.sharding_specs[0].fields[0];
        assert_eq!(f.transform.as_deref(), Some("unsharded"));
        assert!(f.source_ids.is_empty());
    }

    #[tokio::test]
    async fn test_enable_rte_identity() {
        use lance::dataset::mem_wal::DatasetMemWalExt;

        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
        )
        .unwrap();
        let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone()));
        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();
        let table = conn.create_table("t", reader).execute().await.unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();

        table
            .enable_rte(
                RTEWriteSpec::identity("region")
                    .with_writer_config_defaults([("durable_write", "false")]),
            )
            .await
            .unwrap();

        let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
        let details = dataset
            .mem_wal_index_details()
            .await
            .unwrap()
            .expect("MemWAL index should be initialized");
        // Identity sharding records an open-ended shard count.
        assert_eq!(details.num_shards, 0);
        assert_eq!(details.sharding_specs.len(), 1);
        let f = &details.sharding_specs[0].fields[0];
        assert_eq!(f.transform.as_deref(), Some("identity"));
        // Writer config defaults round-trip into the MemWAL index.
        assert_eq!(
            details
                .writer_config_defaults
                .get("durable_write")
                .map(String::as_str),
            Some("false")
        );
    }

    #[tokio::test]
    async fn test_disable_rte() {
        use lance::dataset::mem_wal::DatasetMemWalExt;

        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow_array::Int64Array::from(vec![1]))],
        )
        .unwrap();
        let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone()));
        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();
        let table = conn.create_table("t", reader).execute().await.unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();

        // unset errors when no spec is set.
        table.disable_rte().await.unwrap_err();

        // Install a spec, then unset it.
        table
            .enable_rte(RTEWriteSpec::bucket("id", 4))
            .await
            .unwrap();
        {
            let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
            assert!(dataset.mem_wal_index_details().await.unwrap().is_some());
        }

        table.disable_rte().await.unwrap();
        {
            let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
            assert!(dataset.mem_wal_index_details().await.unwrap().is_none());
        }

        // A second unset errors; a fresh spec can still be installed afterwards.
        table.disable_rte().await.unwrap_err();
        table
            .enable_rte(RTEWriteSpec::bucket("id", 8))
            .await
            .unwrap();
        {
            let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
            assert!(dataset.mem_wal_index_details().await.unwrap().is_some());
        }
    }

    #[tokio::test]
    async fn test_get_rte_spec() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
        )
        .unwrap();
        let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone()));
        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();
        let table = conn.create_table("t", reader).execute().await.unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();

        // No spec installed yet.
        assert_eq!(table.get_rte_spec().await.unwrap(), None);

        // A real scalar index is needed to name it as a maintained index.
        table
            .create_index(&["id"], Index::Auto)
            .execute()
            .await
            .unwrap();
        let idx_name = table.list_indices().await.unwrap()[0].name.clone();

        // Bucket spec round-trips exactly, including the routing column (recovered
        // from its field id), maintained indexes, and writer config defaults.
        let spec = RTEWriteSpec::bucket("id", 4)
            .with_maintained_indexes(vec![idx_name.clone()])
            .with_writer_config_defaults([("durable_write", "false")]);
        table.enable_rte(spec.clone()).await.unwrap();
        assert_eq!(table.get_rte_spec().await.unwrap(), Some(spec));

        // After unset, no spec is reported.
        table.disable_rte().await.unwrap();
        assert_eq!(table.get_rte_spec().await.unwrap(), None);

        // Identity sharding round-trips (column recovered from the schema).
        // A spec left at its default round-trips as the default: what is stored
        // is the intent to maintain everything, not the set it resolves to now.
        let spec = RTEWriteSpec::identity("region");
        table.enable_rte(spec.clone()).await.unwrap();
        assert_eq!(table.get_rte_spec().await.unwrap(), Some(spec));
        table.disable_rte().await.unwrap();

        // Unsharded round-trips (no routing column).
        let spec = RTEWriteSpec::unsharded();
        table.enable_rte(spec.clone()).await.unwrap();
        assert_eq!(table.get_rte_spec().await.unwrap(), Some(spec));
    }

    /// The maintained set defaults to every index on the table. A named index
    /// the memtable cannot build fails the install, because the caller asked
    /// for it; an unnamed one is skipped, because it arrived by existing.
    #[tokio::test]
    async fn test_enable_rte_infers_maintained_indexes() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tag", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
        )
        .unwrap();
        let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone()));
        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();
        let table = conn.create_table("t", reader).execute().await.unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();

        table
            .create_index(&["id"], Index::BTree(Default::default()))
            .name("id_btree".to_string())
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["tag"], Index::Bitmap(Default::default()))
            .name("tag_bitmap".to_string())
            .execute()
            .await
            .unwrap();

        // Explicitly naming the bitmap index fails before anything commits.
        let err = table
            .enable_rte(
                RTEWriteSpec::unsharded().with_maintained_indexes(vec!["tag_bitmap".to_string()]),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.contains("tag_bitmap")),
            "expected the bitmap index to be rejected, got {err:?}"
        );
        assert_eq!(table.get_rte_spec().await.unwrap(), None);

        // The default names nothing, so the bitmap is skipped rather than
        // refusing the table: it is maintained by existing, not by being asked
        // for. The intent is what is stored, not the set it resolves to today.
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        assert_eq!(
            table
                .get_rte_spec()
                .await
                .unwrap()
                .unwrap()
                .maintained_indexes(),
            None,
            "an unnamed set is stored as the intent to maintain everything"
        );

        // Narrowing to a named subset: unset first, since an installed spec
        // cannot be set over.
        table.disable_rte().await.unwrap();
        table
            .enable_rte(
                RTEWriteSpec::unsharded().with_maintained_indexes(vec!["id_btree".to_string()]),
            )
            .await
            .unwrap();
        assert_eq!(
            table
                .get_rte_spec()
                .await
                .unwrap()
                .unwrap()
                .maintained_indexes(),
            Some(["id_btree".to_string()].as_slice())
        );

        // Opting out entirely is distinct from the default.
        table.disable_rte().await.unwrap();
        table
            .enable_rte(RTEWriteSpec::unsharded().with_maintained_indexes(Vec::new()))
            .await
            .unwrap();
        assert_eq!(
            table
                .get_rte_spec()
                .await
                .unwrap()
                .unwrap()
                .maintained_indexes(),
            Some([].as_slice())
        );

        // An installed spec is never set over, whatever the new one asks for,
        // and the refused call leaves it alone.
        let err = table
            .enable_rte(RTEWriteSpec::bucket("id", 4))
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::InvalidInput { ref message }
                if message.contains("already set")),
            "expected the repeat to be refused, got {err:?}"
        );
        assert_eq!(
            table
                .get_rte_spec()
                .await
                .unwrap()
                .unwrap()
                .maintained_indexes(),
            Some([].as_slice()),
            "a refused call changes nothing"
        );
    }

    #[tokio::test]
    pub async fn test_stats() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let conn = ConnectBuilder::new(uri).execute().await.unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("foo", DataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from_iter_values(0..100)),
                Arc::new(Int32Array::from_iter_values(0..100)),
            ],
        )
        .unwrap();

        let table = conn
            .create_table("test_stats", batch.clone())
            .execute()
            .await
            .unwrap();
        for _ in 0..10 {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from_iter_values(0..15)),
                    Arc::new(Int32Array::from_iter_values(0..15)),
                ],
            )
            .unwrap();
            table.add(batch.clone()).execute().await.unwrap();
        }

        let empty_table = conn
            .create_table("test_stats_empty", RecordBatch::new_empty(batch.schema()))
            .execute()
            .await
            .unwrap();

        let res = table.stats().await.unwrap();
        println!("{:#?}", res);
        // `total_bytes` is the full on-disk size of the 11 data files (this table
        // has no index or overlay files), so it is well above the 2000 bytes of
        // column data these 250 int32 pairs hold: each file carries its own footer
        // and metadata.
        assert_eq!(
            res,
            TableStatistics {
                num_rows: 250,
                num_deleted_rows: Some(0),
                num_indices: 0,
                total_bytes: 8969,
                fragment_stats: FragmentStatistics {
                    num_fragments: 11,
                    num_small_fragments: 11,
                    lengths: FragmentSummaryStats {
                        min: 15,
                        max: 100,
                        mean: 22,
                        p25: 15,
                        p50: 15,
                        p75: 15,
                        p99: 100,
                    },
                },
            }
        );
        let res = empty_table.stats().await.unwrap();
        println!("{:#?}", res);
        assert_eq!(
            res,
            TableStatistics {
                num_rows: 0,
                num_deleted_rows: Some(0),
                num_indices: 0,
                total_bytes: 0,
                fragment_stats: FragmentStatistics {
                    num_fragments: 0,
                    num_small_fragments: 0,
                    lengths: FragmentSummaryStats {
                        min: 0,
                        max: 0,
                        mean: 0,
                        p25: 0,
                        p50: 0,
                        p75: 0,
                        p99: 0,
                    },
                },
            }
        )
    }

    /// `total_bytes` counts more than the base data files: index files and
    /// overlay files recorded in the manifest are included too.
    #[tokio::test]
    pub async fn test_stats_includes_index_and_overlay_files() {
        use lance::dataset::WriteDestination;
        use lance::dataset::transaction::{DataOverlayGroup, Operation};
        use lance_file::version::stable_file_version;
        use lance_file::writer::FileWriterOptions;
        use lance_io::utils::CachedFileSize;
        use lance_table::format::DataFile;
        use lance_table::format::overlay::{DataOverlayFile, OverlayCoverage};
        use roaring::RoaringBitmap;

        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("foo", DataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from_iter_values(0..100)),
                Arc::new(Int32Array::from_iter_values(0..100)),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("test_stats_extra_files", batch)
            .execute()
            .await
            .unwrap();

        let data_only = table.stats().await.unwrap().total_bytes;
        assert!(data_only > 0);

        // A scalar index adds index files whose sizes are recorded in the
        // manifest's index section.
        table
            .create_index(&["id"], Index::Auto)
            .execute()
            .await
            .unwrap();
        let with_index = table.stats().await.unwrap().total_bytes;
        let dataset = {
            let native = table.as_native().unwrap();
            (*native.dataset.get().await.unwrap()).clone()
        };
        let index_bytes: usize = dataset
            .load_indices()
            .await
            .unwrap()
            .iter()
            .map(|idx| idx.total_size_bytes().unwrap_or(0) as usize)
            .sum();
        assert!(index_bytes > 0);
        assert_eq!(with_index, data_only + index_bytes);

        // Release builds reject unstable overlay datasets unless explicitly opted in.
        if !lance_table::feature_flags::can_read_dataset(
            lance_table::feature_flags::FLAG_UNSTABLE_DATA_OVERLAY_FILES,
        ) {
            return;
        }

        // Commit an overlay file supplying new `foo` values for the first three
        // rows of fragment 0. There is no high-level API that writes overlays
        // yet, so write the overlay's data file and commit the `DataOverlay`
        // operation by hand.
        let read_version = dataset.version().version;
        let fragment_id = dataset.get_fragments()[0].id() as u64;
        let foo_field_id = dataset.schema().field("foo").unwrap().id;
        let overlay_schema = dataset.schema().project_by_ids(&[foo_field_id], true);
        let file_version = stable_file_version();

        let filename = "overlay.lance".to_string();
        let store = dataset.object_store(None).await.unwrap();
        let path = dataset.data_dir().child(filename.clone());
        let obj_writer = store.create(&path).await.unwrap();
        let mut writer = lance_file::versions::create_writer(
            file_version,
            obj_writer,
            overlay_schema,
            FileWriterOptions::default(),
        )
        .unwrap();
        writer
            .write_column(0, Arc::new(Int32Array::from(vec![1000, 1001, 1002])) as _)
            .await
            .unwrap();
        let summary = writer.finish().await.unwrap();
        let overlay_bytes = summary.size_bytes as usize;
        assert!(overlay_bytes > 0);

        let mut data_file = DataFile::new_unstarted(filename, file_version);
        data_file.fields = writer
            .field_id_to_column_indices()
            .iter()
            .map(|(field_id, _)| *field_id as i32)
            .collect::<Vec<_>>()
            .into();
        data_file.column_indices = writer
            .field_id_to_column_indices()
            .iter()
            .map(|(_, column_index)| *column_index as i32)
            .collect::<Vec<_>>()
            .into();
        data_file.file_size_bytes = CachedFileSize::new(summary.size_bytes);

        let overlay = DataOverlayFile {
            data_file,
            coverage: OverlayCoverage::dense(RoaringBitmap::from_iter(0..3)),
            committed_version: 0,
        };
        Dataset::commit(
            WriteDestination::Dataset(Arc::new(dataset)),
            Operation::DataOverlay {
                groups: vec![DataOverlayGroup {
                    fragment_id,
                    overlays: vec![overlay],
                }],
            },
            Some(read_version),
            None,
            None,
            Arc::new(Default::default()),
            false,
        )
        .await
        .unwrap();

        table.checkout_latest().await.unwrap();
        let with_overlay = table.stats().await.unwrap().total_bytes;
        assert_eq!(with_overlay, with_index + overlay_bytes);
    }

    /// `stats()` must stay manifest-only. Summing per-field `bytes_on_disk`
    /// instead opens every data file, so cost would grow with fragment count.
    #[tokio::test]
    pub async fn test_stats_does_not_read_data_files() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let conn = ConnectBuilder::new(uri).execute().await.unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from_iter_values(0..10))],
        )
        .unwrap();

        conn.create_table("test_stats_io", batch.clone())
            .execute()
            .await
            .unwrap();
        let table = conn.open_table("test_stats_io").execute().await.unwrap();
        const NUM_APPENDS: usize = 20;
        for _ in 0..NUM_APPENDS {
            table.add(batch.clone()).execute().await.unwrap();
        }

        // Reopen, then count against the store's own tracker so the counters cover
        // `stats()` alone and not the writes above.
        let table = conn.open_table("test_stats_io").execute().await.unwrap();
        let io_tracker = {
            let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
            dataset
                .object_store(None)
                .await
                .unwrap()
                .io_tracker()
                .clone()
        };
        io_tracker.incremental_stats();

        let stats = table.stats().await.unwrap();
        let io_stats = io_tracker.incremental_stats();

        assert_eq!(stats.fragment_stats.num_fragments, NUM_APPENDS + 1);
        assert!(stats.total_bytes > 0);
        // Reading the fragments' data files would take at least one IOP each.
        assert_io_lt!(
            io_stats,
            read_iops,
            stats.fragment_stats.num_fragments as u64,
            "stats() should not read the fragments' data files"
        );
    }

    #[tokio::test]
    pub async fn test_stats_num_deleted_rows() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let conn = ConnectBuilder::new(uri).execute().await.unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = |ids: Vec<i32>| {
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(ids))]).unwrap()
        };

        let table = conn
            .create_table("test_stats_deletions", batch(vec![0, 1]))
            .execute()
            .await
            .unwrap();
        // A second fragment, holding only rows that the delete below removes.
        table.add(batch(vec![1])).execute().await.unwrap();
        table.add(batch(vec![1, 2, 3])).execute().await.unwrap();

        let res = table.stats().await.unwrap();
        assert_eq!(res.num_deleted_rows, Some(0));
        assert_eq!(res.fragment_stats.num_fragments, 3);

        table.delete("id = 1").await.unwrap();

        let res = table.stats().await.unwrap();
        // 6 rows are inserted over 3 fragments
        // 3 rows with id = 1 are deleted (one in each fragment), and that empties the 2nd
        // fragment, which is dropped outright rather than kept with a deletion
        // file, so only the row marked in the surviving fragment are counted.
        assert_eq!(res.num_deleted_rows, Some(2));
        assert_eq!(res.num_rows, 3);
        assert_eq!(res.fragment_stats.num_fragments, 2);
        // The marked row is are physically there, so it counts towards the
        // 3rd fragment length even though it is excluded from num_rows.
        assert_eq!(res.fragment_stats.lengths.max, 3);

        // Compaction materializes the deletions.
        table
            .optimize(OptimizeAction::Compact {
                options: CompactionOptions {
                    target_rows_per_fragment: 1000,
                    ..Default::default()
                },
                remap_options: None,
            })
            .await
            .unwrap();

        let res = table.stats().await.unwrap();
        assert_eq!(res.num_deleted_rows, Some(0));
        assert_eq!(res.num_rows, 3);
    }
}
