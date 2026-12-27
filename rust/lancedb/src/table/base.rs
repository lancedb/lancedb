// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::LargeBinaryArray;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::display::DisplayableExecutionPlan;
use lance::dataset::refs::BranchContents;
use lance::dataset::scanner::DatasetRecordBatchStream;
use lance::dataset::{
    ColumnAlteration, NewColumnTransform, Version, VersionTransaction, WriteParams,
};
use lance_table::format::BasePath;

use crate::arrow::SendableRecordBatchStream;
use crate::blob::{BlobDescriptor, BlobFile, BlobRangeRequest};
use crate::data::scannable::Scannable;
use crate::docs::DocLink;
use crate::error::{Error, Result};
use crate::index::{IndexBuilder, IndexConfig, IndexStatistics};
use crate::job::Job;
use crate::query::QueryExecutionOptions;

use super::add_data::{AddDataBuilder, AddDataMode, AddResult};
use super::cherry_pick::{BranchDiff, CherryPickResult};
use super::cleanup::{CleanupOptions, CleanupPlan, CleanupResult};
use super::definition::TableDefinition;
use super::delete::DeleteResult;
use super::delta::{DeltaRef, TableDelta};
use super::function_column_status::FunctionColumnStatus;
use super::merge::{MergeInsertBuilder, MergeResult};
use super::optimize::{CompactionResult, OptimizeAction, OptimizeStats};
use super::prewarm::{PrewarmDataOptions, PrewarmDataPlan, PrewarmDataResult};
use super::query::AnyQuery;
use super::refresh::{RefreshColumnOptions, RefreshColumnResult};
use super::rte::RTEWriteSpec;
use super::rte_stats::RTEStats;
use super::schema_evolution::{
    AddColumnsResult, AlterColumnsResult, DropColumnsResult, FieldMetadataUpdate, MetadataUpdate,
    UpdateFieldMetadataResult,
};
use super::snapshot::SnapshotId;
use super::staged_write::StagedWriteId;
use super::stats::TableStatistics;
use super::tags::Tags;
use super::take_ranges::TakeRangesRequest;
use super::update::{UpdateBuilder, UpdateResult};
use super::{
    Filter, Predicate, TableOverrides, add_columns, computed_columns, optimize, staged_write,
    version_as_of,
};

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
    /// Get the arrow [arrow_schema::Schema] of the table.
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

    /// Read contiguous ranges of row offsets from one version of the table.
    ///
    /// Internal and experimental; see [`TakeRangesRequest`] for the contract.
    #[doc(hidden)]
    async fn take_ranges(&self, _request: TakeRangesRequest) -> Result<SendableRecordBatchStream> {
        Err(Error::NotSupported {
            message: "reads of row ranges are not supported on this table type".into(),
        })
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
    /// Materialize blob bytes for the given row ids. See [`super::Table::fetch_blobs`].
    async fn fetch_blobs(&self, _column: &str, _row_ids: &[u64]) -> Result<LargeBinaryArray> {
        Err(Error::NotSupported {
            message: "fetch_blobs is not supported on this table type".into(),
        })
    }
    /// Materialize blob-local ranges. See [`super::Table::fetch_blob_ranges`].
    async fn fetch_blob_ranges(
        &self,
        _column: &str,
        _requests: &[BlobRangeRequest],
    ) -> Result<LargeBinaryArray> {
        Err(Error::NotSupported {
            message: "fetch_blob_ranges is not supported on this table type".into(),
        })
    }
    /// Open lazy blob handles for the given row ids. See [`super::Table::fetch_blob_files`].
    async fn fetch_blob_files(
        &self,
        _column: &str,
        _row_ids: &[u64],
    ) -> Result<Vec<Option<BlobFile>>> {
        Err(Error::NotSupported {
            message: "fetch_blob_files is not supported on this table type".into(),
        })
    }
    /// Open lazy blob handles by row offset. See [`super::Table::take_blob_files`].
    async fn take_blob_files(
        &self,
        _column: &str,
        _offsets: &[u64],
    ) -> Result<Vec<Option<BlobFile>>> {
        Err(Error::NotSupported {
            message: "take_blob_files is not supported on this table type".into(),
        })
    }
    /// Open a descriptor at its pinned source version. See [`super::Table::open_blob_file`].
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
    /// Add several kinds of columns in one commit.
    async fn add_mixed_columns(
        &self,
        _columns: add_columns::MixedColumns,
    ) -> Result<AddColumnsResult> {
        Err(Error::NotSupported {
            message: "this table type cannot add several kinds of columns in one \
                      add_columns call; add each kind in its own call"
                .into(),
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
    async fn refresh_columns(&self, _columns: &[String]) -> Result<Job> {
        Err(Error::NotSupported {
            message: DocLink::Functions
                .append_to("Batch Function refresh requires LanceDB Enterprise support"),
        })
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
    /// [`super::Table::function_errors`]. The default returns `NotSupported`.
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
    /// Read the transaction that produced one persisted version on this
    /// table's current branch.
    ///
    /// The default implementation returns [`Error::NotSupported`]; table types
    /// without a local Lance dataset, such as remote tables, cannot read
    /// transaction files.
    async fn version_transaction(&self, _version: u64) -> Result<VersionTransaction> {
        Err(Error::NotSupported {
            message: "table.version_transaction is only supported on LanceDB Embedded tables"
                .into(),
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
    /// The version this handle is checked out to, or `None` if it follows the
    /// latest version, so its reads are not tied to one snapshot.
    #[doc(hidden)]
    async fn checked_out_version(&self) -> Result<Option<u64>> {
        Ok(None)
    }
    /// Like [`Self::snapshot_at_current_version`], but every read of the returned
    /// handle fails if it reaches another table, such as one created under the
    /// same name after this one was dropped. If `strict`, a read also fails if
    /// the server does not say which snapshot it read.
    ///
    /// Pin before counting rows or planning any read, because positions planned
    /// against one table mean nothing in its replacement. If
    /// [`Self::snapshot_id`] of the returned handle is `None`, the table cannot
    /// identify its commits and the handle is pinned by version number only.
    #[doc(hidden)]
    async fn identified_snapshot(&self, _strict: bool) -> Result<Option<Arc<dyn BaseTable>>> {
        self.snapshot_at_current_version().await
    }
    /// The commit this pinned handle reads, if its reads are tied to one.
    #[doc(hidden)]
    async fn snapshot_id(&self) -> Result<Option<SnapshotId>> {
        Ok(None)
    }
    /// Tie this handle, which is pinned to `version`, to the commit recorded by
    /// an earlier [`Self::identified_snapshot`], maybe in another process.
    ///
    /// Fails now or on the first read if the version is from another commit, or,
    /// if `strict`, if that cannot be verified: the server does not say which
    /// commit it read, or `id` was found by the other kind of access (directly, or
    /// through a server). If not `strict`, those are pinned by version only.
    #[doc(hidden)]
    async fn require_snapshot(
        &self,
        _version: u64,
        _id: &SnapshotId,
        _strict: bool,
    ) -> Result<Arc<dyn BaseTable>> {
        Err(Error::NotSupported {
            message: "this table type cannot verify which snapshot it reads".into(),
        })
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
    /// HTTP 409 still returns [`Ok`] with [`super::cherry_pick::CherryPickStatus::Failed`].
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
    /// Retrieve the table's custom metadata map.
    async fn metadata(&self) -> Result<HashMap<String, String>> {
        Err(Error::NotSupported {
            message: "metadata is not supported on this table type".into(),
        })
    }
    /// Retrieve the table's configuration map.
    async fn config(&self) -> Result<HashMap<String, String>> {
        Err(Error::NotSupported {
            message: "config is not supported on this table type".into(),
        })
    }
    /// Retrieve the metadata attached to the table's Arrow schema.
    async fn schema_metadata(&self) -> Result<HashMap<String, String>> {
        Ok(self.schema().await?.metadata().clone())
    }
    /// Update the table's custom metadata map.
    async fn update_metadata(&self, _update: MetadataUpdate) -> Result<HashMap<String, String>> {
        Err(Error::NotSupported {
            message: "update_metadata is not supported on this table type".into(),
        })
    }
    /// Update the table's configuration map.
    async fn update_config(&self, _update: MetadataUpdate) -> Result<HashMap<String, String>> {
        Err(Error::NotSupported {
            message: "update_config is not supported on this table type".into(),
        })
    }
    /// Update the table's schema metadata map.
    async fn update_schema_metadata(
        &self,
        _update: MetadataUpdate,
    ) -> Result<HashMap<String, String>> {
        Err(Error::NotSupported {
            message: "update_schema_metadata is not supported on this table type".into(),
        })
    }
}
