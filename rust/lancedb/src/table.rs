// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! LanceDB Table APIs

use arrow_schema::SchemaRef;
use chrono::{DateTime, Utc};
pub use lance::dataset::ColumnAlteration;
pub use lance::dataset::NewColumnTransform;
pub use lance::dataset::ReadParams;
pub use lance::dataset::Version;
pub use lance::dataset::VersionTransaction;
pub use lance::dataset::mem_wal::MemIndexRegistry;
/// The traits a memtable index plugin implements; see [`MemIndexRegistry`].
pub use lance::dataset::mem_wal::index as mem_index;
pub use lance::dataset::transaction::Transaction;
pub use query::AnyQuery;

use lance_namespace::error::NamespaceError;
pub type TableOverrides = serde_json::Value;
use std::collections::HashMap;
use std::format;
use std::sync::Arc;

use crate::data::scannable::Scannable;
use crate::database::Database;
use crate::embeddings::{EmbeddingRegistry, MemoryRegistry};
use crate::error::{Error, Result};
use crate::query::{IntoQueryVector, Query, TakeQuery, VectorQuery};

use self::merge::MergeInsertBuilder;

pub mod add_columns;
mod add_data;
mod base;
mod blob;
pub mod checkpoint;
pub mod cherry_pick;
pub mod computed_columns;
mod create_index;
pub mod datafusion;
pub(crate) mod dataset;
mod definition;
pub mod delete;
pub mod delta;
pub mod freshness;
pub mod function_column_status;
pub mod function_provenance;
mod functions;
mod index;
mod maintenance;
pub mod merge;
mod namespace_pushdown;
mod native;
pub mod optimize;
mod options;
mod staged_write;
mod stats;
pub use optimize::CompactionResult;
mod cleanup;
pub use cleanup::{CleanupOptions, CleanupPlan, CleanupResult};
mod count;
pub use count::CountRowsOptions;
mod prewarm;
pub use prewarm::{PrewarmDataOptions, PrewarmDataPlan, PrewarmDataResult, PrewarmPruningSummary};
pub(crate) mod primary_key;
pub mod query;
pub(crate) mod read_params;
pub mod refresh;
mod rte;
pub mod rte_stats;
pub mod schema_evolution;
mod tags;
pub(crate) mod take_ranges;
mod tokenize;
pub mod update;
mod versions;
pub mod write_progress;
pub use add_columns::AddColumnsBuilder;
#[allow(deprecated)]
pub use add_data::NaNVectorBehavior;
#[cfg(feature = "remote")]
pub(crate) use add_data::PreprocessingOutput;
pub use add_data::{
    AddDataBuilder, AddDataMode, AddResult, BadVectorDimensionHandling, BadVectorValueHandling,
};
pub use base::BaseTable;
pub use cherry_pick::{
    BranchDiff, CherryPickError, CherryPickErrorCode, CherryPickPreview, CherryPickResult,
    CherryPickStatus, ColumnChange, ColumnSummary, IndexSummary, RowCountSummary,
};
pub use chrono::Duration;
pub use computed_columns::{
    ComputedColumn, ComputedColumnKind, computed_column_from_field, computed_columns,
};
pub use definition::{ColumnDefinition, ColumnKind, TableDefinition};
pub use delete::DeleteResult;
pub use delta::{DeltaRef, DeltaScanOptions, TableDelta};
pub use function_column_status::{
    FunctionColumnAutoRefreshBlockedReason, FunctionColumnAutoRefreshState,
    FunctionColumnAutoRefreshStatus, FunctionColumnLastRefreshJob, FunctionColumnStatus,
    FunctionColumnVersionStatus,
};
pub use lance::dataset::refs::{BranchContents, Ref, TagContents, Tags as LanceTags};
pub use lance::dataset::scanner::DatasetRecordBatchStream;
pub use lance_index::optimize::OptimizeOptions;
pub(crate) use native::validate_embedded_add;
pub use native::{NativeTable, NativeTableExt};
pub use optimize::{
    CompactionMode, CompactionOptions, CompactionOverrides, IndexRemapMode, OptimizeAction,
    OptimizeStats,
};
pub use options::{Filter, Predicate, WriteOptions};
pub use refresh::{
    FunctionRefreshPlanningConfig, FunctionRefreshPodResources, FunctionWorkerResourceBudget,
    RefreshColumnOptions, RefreshColumnResult,
};
pub use rte::RTEWriteSpec;
pub use rte_stats::{MemtableStats, RTEStats, SsTableStats, TableShardStats};
pub use schema_evolution::{
    AddColumnsResult, AlterColumnsResult, DropColumnsResult, FieldMetadataUpdate, MetadataUpdate,
    UpdateFieldMetadataResult,
};
#[doc(hidden)]
pub use staged_write::StagedWriteId;
pub use staged_write::{StagedAddBuilder, StagedWrite};
pub use stats::{FragmentStatistics, FragmentSummaryStats, TableStatistics};
pub use tags::{NativeTags, Tags};
#[doc(hidden)]
pub use take_ranges::TakeRangesRequest;
pub use tokenize::{FtsToken, tokenize};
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

pub use self::merge::MergeResult;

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

/// A Table is a collection of strong typed Rows.
///
/// The type of the each row is defined in Apache Arrow [arrow_schema::Schema].
///
/// # Cancellation
///
/// If you drop the future of a write before it completes, the outcome of the
/// write is unknown. An in-flight commit can still succeed after you read an
/// unchanged table version.
///
/// In LanceDB Embedded, this handle still moves to the new version when one of
/// these writes commits after you dropped its future:
///
/// - [`Table::add`]
/// - [`Table::add_columns`] with null columns, computed columns, or several kinds
///   of columns in one call
/// - [`Table::alter_columns`] that only renames columns or makes them nullable
/// - [`Table::drop_columns`] and [`Table::set_unenforced_primary_key`]
/// - [`Table::update_metadata`], [`Table::update_config`],
///   [`Table::update_schema_metadata`] and [`Table::update_field_metadata`]
///
/// A background task does this, so the Tokio runtime must stay alive until the
/// commit completes. For a table from [`connect_namespace`](crate::connect_namespace),
/// the task also raises the freshness timestamp sent with later reads, so the
/// namespace server is asked for a snapshot at least as new as that commit. A
/// table opened through your own namespace client sends no such timestamp, so a
/// server that caches table versions can still answer with an older one.
///
/// Call [`Table::checkout_latest`] to see what was committed after you cancel:
///
/// - any other write
/// - any write in LanceDB Enterprise
/// - any write that a namespace server executes, see
///   [`NamespaceClientPushdownOperation`](crate::connection::NamespaceClientPushdownOperation)
#[derive(Clone, Debug)]
pub struct Table {
    inner: Arc<dyn BaseTable>,
    database: Option<Arc<dyn Database>>,
    embedding_registry: Arc<dyn EmbeddingRegistry>,
    source_collect_threshold_bytes: usize,
}

#[cfg(test)]
mod lsm_manifest_io_test_utils;
#[cfg(all(test, feature = "remote"))]
mod test_utils;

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

    /// Get the arrow [arrow_schema::Schema] of the table.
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
    /// On an Embedded RTE table, the count includes the rows that are not in
    /// the base table yet, like a query does. A handle that is checked out to
    /// a version counts the base table at that version.
    ///
    /// On a namespace connection with QueryTable pushdown, the count
    /// runs on the namespace server: it uses the scalar
    /// `count_table_rows` operation on the selected snapshot, falling
    /// back to a bounded QueryTable count projecting only the
    /// narrowest fixed-width scalar column (at most 32 bytes) when
    /// the server does not implement the scalar operation, so the
    /// fallback response does not scale with payload width. When the
    /// schema has no eligible bounded column (for example only a
    /// binary payload or an embedding vector), the fallback projects
    /// the `_rowid` system column instead, whose fixed 8-byte width
    /// is independent of user column types, so the count still
    /// succeeds without transferring payloads. Authorization
    /// failures never fall back: they propagate.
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

    /// Count rows like [`Self::count_rows`], planning the filter with `options`.
    ///
    /// The options control whether the filter uses scalar indexes, as
    /// [`crate::query::QueryBase::use_scalar_index`] and
    /// [`crate::query::QueryBase::ignored_scalar_indices`] do for a query. The
    /// count is the same either way. A name in
    /// [`CountRowsOptions::ignored_scalar_indices`] that is not an index of the
    /// table is an error. An Embedded count with `use_scalar_index(false)` or
    /// a non-empty [`CountRowsOptions::ignored_scalar_indices`] runs locally
    /// rather than on a namespace server, and the RTE count of an Embedded RTE
    /// table ignores the options, as an RTE query does.
    ///
    /// Enterprise tables send the options with the request. A LanceDB
    /// Enterprise server that does not support them ignores them, uses every
    /// eligible scalar index and does not check the names.
    ///
    /// ```
    /// use lancedb::table::CountRowsOptions;
    ///
    /// # use lancedb::Table;
    /// # async fn count(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let count = table
    ///     .count_rows_with_options(
    ///         Some("ts < 1700000000".to_string()),
    ///         CountRowsOptions::new().use_scalar_index(false),
    ///     )
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn count_rows_with_options(
        &self,
        filter: Option<String>,
        options: CountRowsOptions,
    ) -> Result<usize> {
        let filter = filter
            .map(|predicate| crate::expr::canonicalize_sql_predicate(&predicate).map(Filter::Sql))
            .transpose()?;
        self.inner.count_rows_with_options(filter, options).await
    }

    /// Count published base rows for a reader that works against one snapshot.
    ///
    /// `options` apply to the filter the same way they apply to
    /// [`Self::count_rows_with_options`].
    pub(crate) async fn count_base_rows(
        &self,
        filter: Option<String>,
        options: CountRowsOptions,
    ) -> Result<usize> {
        use lance::dataset::mem_wal::DatasetMemWalExt;

        // Enterprise must explicitly bypass the WAL on the count endpoint, as on
        // the accompanying scan.
        #[cfg(feature = "remote")]
        {
            use crate::remote::table::RemoteTable;

            if let Some(table) = self.inner.as_any().downcast_ref::<RemoteTable>() {
                return table
                    .count_rows_with_rte(filter.map(Filter::Sql), Some(false), &options)
                    .await;
            }
            #[cfg(test)]
            if let Some(table) = self
                .inner
                .as_any()
                .downcast_ref::<RemoteTable<crate::remote::client::test_utils::MockSender>>()
            {
                return table
                    .count_rows_with_rte(filter.map(Filter::Sql), Some(false), &options)
                    .await;
            }
        }
        if let Some(native) = self.as_native()
            && !options.is_default()
        {
            let dataset = native.dataset.get().await?;
            let filter = filter
                .map(|predicate| crate::expr::canonicalize_sql_predicate(&predicate))
                .transpose()?;
            return native::count_dataset_rows(&dataset, filter.as_deref(), &options).await;
        }
        // `count_rows` on an RTE table includes the rows that are not in the
        // base table yet, so count the base dataset itself.
        if let Some(native) = self.as_native() {
            let dataset = native.dataset.get().await?;
            if dataset.mem_wal_index_details().await?.is_some() {
                let filter = filter
                    .map(|predicate| crate::expr::canonicalize_sql_predicate(&predicate))
                    .transpose()?;
                return Ok(dataset.count_rows(filter).await?);
            }
        }
        self.count_rows(filter).await
    }

    /// Insert new records into this Table
    ///
    /// # Arguments
    ///
    /// * `data` data to be added to the Table
    /// * `options` options to control how data is added
    ///
    /// # Cancellation
    ///
    /// If you drop the future returned by `execute()` before it completes,
    /// the outcome of the write is unknown. An in-flight commit can still
    /// succeed after you read an unchanged table version. `Table::add` has
    /// no idempotency key, so retrying an append can duplicate rows.
    ///
    /// For staged writes, see [`Table::begin_write`] and the retry guidance
    /// in [`StagedWrite::commit`].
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
    /// On a table with an [`RTEWriteSpec`] installed, deletes write tombstone
    /// rows to the RTE tier so both base and fresh rows are hidden on
    /// RTE-enabled reads. Only primary-key predicates (`pk = v`, `pk IN (...)`,
    /// `(pk1, ...) IN ((...), ...)`, or `pk1 = v1 AND ...`) on integer, UTF-8,
    /// or boolean primary keys, and on Embedded also binary ones such as
    /// `pk = X'0A1B'`, are accepted (memtable mode required; for
    /// sharded specs the sharding column must belong to the primary key). On
    /// Embedded, `DeleteResult::version` is `0` (no base commit is produced)
    /// and `num_deleted_rows` counts the live rows removed.
    ///
    /// Fails if this handle is checked out to a specific version, including when a
    /// concurrent checkout lands before the delete captures its snapshot. The error
    /// is [`Error::InvalidInput`] on Embedded and [`Error::NotSupported`] on Enterprise.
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
    /// Registered embeddings are computed automatically for destination vector
    /// columns omitted from the source input when their source column is
    /// present. Safe schema conversions (such as lossless numeric widening,
    /// string/binary normalization, JSON/blob coercion, and list-to-vector
    /// casting) run automatically, and NaN or null vector elements are
    /// rejected unless overridden with [`MergeInsertBuilder::on_bad_vector_values`]
    /// or [`MergeInsertBuilder::keep_bad_vector_values`].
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
            Some(self.embedding_registry.clone()),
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

    /// Add new columns to the table, providing values to fill in.
    pub fn add_columns(&self) -> AddColumnsBuilder {
        AddColumnsBuilder::new(self.inner.clone())
    }

    /// Change a column's name, data type, or nullability.
    ///
    /// Each alteration must specify at least one of `rename`, `data_type`, or
    /// `nullable`. Returns [`Error::InvalidInput`] before applying any changes
    /// if an alteration does not specify any of these fields.
    ///
    /// Local tables reject renaming source or vector columns referenced by
    /// [`EmbeddingDefinition`](crate::embeddings::EmbeddingDefinition) or
    /// `embedding_functions` schema metadata to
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

    /// Get the table's custom metadata map (stored in the Lance manifest).
    ///
    /// Unlike [`Table::config`] (which stores table-level settings such as
    /// `lance.auto_cleanup.interval`) and [`Table::schema_metadata`] (which
    /// returns metadata attached to the Arrow schema), this map holds
    /// user-defined table-level key-value metadata.
    pub async fn metadata(&self) -> Result<HashMap<String, String>> {
        self.inner.metadata().await
    }

    /// Get the table's configuration map (table-level Lance settings).
    pub async fn config(&self) -> Result<HashMap<String, String>> {
        self.inner.config().await
    }

    /// Get the table's Arrow schema metadata map.
    pub async fn schema_metadata(&self) -> Result<HashMap<String, String>> {
        self.inner.schema_metadata().await
    }

    /// Update the table's custom metadata map and return the updated map.
    ///
    /// Distinguishes table-level custom metadata from table configuration
    /// ([`Table::update_config`]) and Arrow schema metadata
    /// ([`Table::update_schema_metadata`]). By default, updates merge with
    /// existing entries; use [`MetadataUpdate::remove`] to delete keys or
    /// [`MetadataUpdate::replace`] to replace the entire map.
    ///
    /// # Example
    ///
    /// ```
    /// # use lancedb::{Table, table::MetadataUpdate};
    /// # async fn manage_metadata(table: &Table) -> lancedb::Result<()> {
    /// // Merge new keys while removing an obsolete one; returns the resulting map
    /// let meta = table
    ///     .update_metadata(MetadataUpdate::new().set("owner", "ml").remove("legacy"))
    ///     .await?;
    /// assert_eq!(meta.get("owner").map(String::as_str), Some("ml"));
    ///
    /// // Replace the custom metadata map without changing table configuration.
    /// let meta = table
    ///     .update_metadata(MetadataUpdate::new().set("owner", "ml").replace())
    ///     .await?;
    /// assert_eq!(meta.len(), 1);
    ///
    /// // Set the cleanup interval in commits.
    /// let cfg = table
    ///     .update_config(MetadataUpdate::new().set("lance.auto_cleanup.interval", "20"))
    ///     .await?;
    /// assert_eq!(cfg.get("lance.auto_cleanup.interval").map(String::as_str), Some("20"));
    ///
    /// // Update Arrow schema metadata independently of table metadata and config
    /// let schema_meta = table
    ///     .update_schema_metadata(MetadataUpdate::new().set("schema_rev", "2"))
    ///     .await?;
    /// let _ = schema_meta;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn update_metadata(&self, update: MetadataUpdate) -> Result<HashMap<String, String>> {
        self.inner.update_metadata(update).await
    }

    /// Update the table's configuration map and return the updated map.
    pub async fn update_config(&self, update: MetadataUpdate) -> Result<HashMap<String, String>> {
        self.inner.update_config(update).await
    }

    /// Update the table's Arrow schema metadata map and return the updated map.
    ///
    /// Reserved LanceDB schema metadata keys cannot be edited or removed.
    /// [`MetadataUpdate::replace`] replaces custom entries and preserves reserved keys.
    /// To preserve the `embedding_functions` entry used by Python and TypeScript
    /// for automatic embedding discovery, merge your changes without
    /// `replace()` or include that entry in the replacement map.
    pub async fn update_schema_metadata(
        &self,
        update: MetadataUpdate,
    ) -> Result<HashMap<String, String>> {
        self.inner.update_schema_metadata(update).await
    }

    /// Remove columns from the table.
    ///
    /// Local tables reject dropping source or vector columns referenced by
    /// [`EmbeddingDefinition`](crate::embeddings::EmbeddingDefinition) or
    /// `embedding_functions` schema metadata to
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

    /// Retrieve table and fragment statistics.
    ///
    /// In LanceDB Enterprise, statistics for a checked-out version require
    /// server support for versioned table statistics. Older servers return
    /// statistics for the latest version of the selected branch.
    pub async fn stats(&self) -> Result<TableStatistics> {
        self.inner.stats().await
    }
}

#[cfg(test)]
#[allow(deprecated)]
mod tests;

#[cfg(test)]
mod commit_conflict_tests;

#[cfg(test)]
mod writable_dataset_tests;
