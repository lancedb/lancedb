// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashSet;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Fields, Schema as ArrowSchema};
use datafusion_catalog::TableProvider;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, TableReference};
use datafusion_execution::runtime_env::RuntimeEnv;
use datafusion_expr::Expr;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use futures::{StreamExt, TryStreamExt};
use lance::dataset::{
    MergeInsertBuilder as LanceMergeInsertBuilder,
    MergeInsertWriteMode as LanceMergeInsertWriteMode, WhenMatched, WhenNotMatchedBySource,
    WriteParams,
};
use lance_core::datatypes::{NullabilityComparison, Schema as LanceSchema, SchemaCompareOptions};
use lance_core::{ROW_ADDR_FIELD, ROW_ID_FIELD};
use lance_datafusion::logical_expr::resolve_expr;
use lance_datafusion::planner::Planner;
use lance_datafusion::utils::StreamingWriteSource;
use serde::{Deserialize, Serialize};

use crate::data::scannable::{IntoScannable, Scannable};
use crate::error::{Error, Result};

use super::{BaseTable, NativeTable};

pub(crate) mod lsm;

pub const DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES: usize = 64 * 1024 * 1024;

enum PreparedMergeSource {
    Provider(Arc<dyn TableProvider>),
    Batches(Vec<RecordBatch>),
    Stream(datafusion_execution::SendableRecordBatchStream),
}

#[derive(Debug)]
struct MergeCastProvider {
    inner: Arc<dyn TableProvider>,
    table_schema: arrow_schema::SchemaRef,
    output_schema: arrow_schema::SchemaRef,
}

impl MergeCastProvider {
    fn try_new(
        inner: Arc<dyn TableProvider>,
        table_schema: arrow_schema::SchemaRef,
    ) -> Result<Self> {
        let source_schema = inner.schema();
        validate_merge_source_fields(source_schema.fields(), table_schema.fields(), "")?;
        let empty = Arc::new(datafusion_physical_plan::empty::EmptyExec::new(
            source_schema,
        ));
        let output_schema =
            super::datafusion::cast::cast_to_table_schema(empty, &table_schema)?.schema();
        Ok(Self {
            inner,
            table_schema,
            output_schema,
        })
    }
}

#[async_trait::async_trait]
impl TableProvider for MergeCastProvider {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.output_schema.clone()
    }

    fn table_type(&self) -> datafusion_expr::TableType {
        self.inner.table_type()
    }

    async fn scan(
        &self,
        state: &dyn datafusion_catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[datafusion_expr::Expr],
        limit: Option<usize>,
    ) -> datafusion_common::Result<Arc<dyn datafusion_physical_plan::ExecutionPlan>> {
        let plan = self.inner.scan(state, None, filters, limit).await?;
        let plan = super::datafusion::cast::cast_to_table_schema(plan, &self.table_schema)
            .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
        super::datafusion::scannable_exec::apply_projection(plan, projection)
    }
}

fn wrap_prepared_source_with_cast(
    prepared: PreparedMergeSource,
    table_schema: arrow_schema::SchemaRef,
) -> Result<PreparedMergeSource> {
    match prepared {
        PreparedMergeSource::Provider(provider) => Ok(PreparedMergeSource::Provider(Arc::new(
            MergeCastProvider::try_new(provider, table_schema)?,
        ))),
        PreparedMergeSource::Batches(batches) => {
            let provider = Arc::new(super::datafusion::scannable_exec::ScannableProvider::new(
                Box::new(batches),
            ));
            Ok(PreparedMergeSource::Provider(Arc::new(
                MergeCastProvider::try_new(provider, table_schema)?,
            )))
        }
        PreparedMergeSource::Stream(stream) => {
            let plan = Arc::new(lance_datafusion::exec::OneShotExec::new(stream));
            let plan = super::datafusion::cast::cast_to_table_schema(plan, &table_schema)?;
            Ok(PreparedMergeSource::Stream(
                datafusion_physical_plan::execute_stream(
                    plan,
                    Arc::new(datafusion_execution::TaskContext::default()),
                )?,
            ))
        }
    }
}

async fn prepare_merge_source(
    mut source: Box<dyn Scannable>,
    threshold_bytes: usize,
) -> Result<PreparedMergeSource> {
    if source.rescannable() {
        return Ok(PreparedMergeSource::Provider(Arc::new(
            super::datafusion::scannable_exec::ScannableProvider::new(source),
        )));
    }

    let schema = source.schema();
    let mut stream = source.scan_as_stream();
    let mut prefix = Vec::new();
    let mut bytes = 0usize;
    while let Some(batch) = stream.try_next().await? {
        bytes = bytes.saturating_add(batch.get_array_memory_size());
        prefix.push(batch);
        if bytes > threshold_bytes {
            let remaining = stream.map(|batch| {
                batch.map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))
            });
            let chained = futures::stream::iter(
                prefix
                    .into_iter()
                    .map(Ok::<RecordBatch, datafusion_common::DataFusionError>),
            )
            .chain(remaining);
            let stream = Box::pin(RecordBatchStreamAdapter::new(schema, chained));
            return Ok(PreparedMergeSource::Stream(stream));
        }
    }
    let mut batches = prefix;
    if batches.is_empty() {
        // Lance's batch provider needs a schema-bearing batch for an empty source.
        batches.push(RecordBatch::new_empty(schema));
    }
    Ok(PreparedMergeSource::Batches(batches))
}

async fn run_with_deadline<F, T, E>(deadline: Option<tokio::time::Instant>, future: F) -> Result<T>
where
    F: std::future::Future<Output = std::result::Result<T, E>>,
    Error: From<E>,
{
    match deadline {
        Some(deadline) => match tokio::time::timeout_at(deadline, future).await {
            Ok(result) => result.map_err(Error::from),
            Err(_) => Err(Error::Runtime {
                message: "merge insert timed out".to_string(),
            }),
        },
        None => future.await.map_err(Error::from),
    }
}

async fn execute_prepared_merge_source(
    job: lance::dataset::MergeInsertJob,
    prepared: PreparedMergeSource,
    _native_conflict_retries_enabled: bool,
) -> lance::Result<(Arc<lance::Dataset>, lance::dataset::MergeStats)> {
    match prepared {
        PreparedMergeSource::Provider(provider) => job.execute_provider(provider).await,
        PreparedMergeSource::Batches(batches) => job.execute_batches(batches).await,
        PreparedMergeSource::Stream(stream) => job.execute(stream).await,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct MergeResult {
    // The commit version associated with the operation.
    // A version of `0` indicates compatibility with legacy servers that do not return
    /// a commit version.
    #[serde(default)]
    pub version: u64,
    /// Number of inserted rows (for user statistics)
    #[serde(default)]
    pub num_inserted_rows: u64,
    /// Number of updated rows (for user statistics)
    #[serde(default)]
    pub num_updated_rows: u64,
    /// Number of deleted rows (for user statistics)
    /// Note: This is different from internal references to 'deleted_rows', since we technically "delete" updated rows during processing.
    /// However those rows are not shared with the user.
    #[serde(default)]
    pub num_deleted_rows: u64,
    /// Number of attempts performed during the merge operation.
    /// This includes the initial attempt plus any retries due to transaction conflicts.
    /// A value of 1 means the operation succeeded on the first try. A value of
    /// 0 means the number of attempts is unavailable, as with namespace pushdown.
    #[serde(default)]
    pub num_attempts: u32,
    /// Total number of rows written.
    ///
    /// On the standard `merge_insert` path this equals
    /// `num_inserted_rows + num_updated_rows`. On the RTE write path the
    /// insert/update breakdown is not known until compaction; in that mode
    /// `num_inserted_rows`, `num_updated_rows`, `num_deleted_rows`, `version`
    /// and `num_attempts` are all `0` and this field holds the total number of
    /// rows written through the shard writer.
    #[serde(default)]
    pub num_rows: u64,
}

#[derive(Debug, Clone)]
pub enum MergeFilter {
    Sql(String),
    Expr(datafusion_expr::Expr),
}

/// Controls how a merge insert writes matched rows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MergeInsertWriteMode {
    /// Let the engine choose the write strategy.
    #[default]
    Auto,
    /// Write complete rows into new fragments.
    RewriteRows,
    /// Patch columns in place for a supported matched partial update, preserving
    /// existing scalar-index coverage on the join keys.
    RewriteColumns,
}

impl FromStr for MergeInsertWriteMode {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "auto" => Ok(Self::Auto),
            "rewrite_rows" => Ok(Self::RewriteRows),
            "rewrite_columns" => Ok(Self::RewriteColumns),
            _ => Err(Error::InvalidInput {
                message: format!(
                    "Invalid merge write mode '{value}'. Expected auto, rewrite_rows, or rewrite_columns"
                ),
            }),
        }
    }
}

impl From<MergeInsertWriteMode> for LanceMergeInsertWriteMode {
    fn from(mode: MergeInsertWriteMode) -> Self {
        match mode {
            MergeInsertWriteMode::Auto => Self::Auto,
            MergeInsertWriteMode::RewriteRows => Self::RewriteRows,
            MergeInsertWriteMode::RewriteColumns => Self::RewriteColumns,
        }
    }
}

/// A builder used to create and run a merge insert operation
///
/// See [`super::Table::merge_insert`] for more context
#[derive(Debug, Clone)]
pub struct MergeInsertBuilder {
    table: Arc<dyn BaseTable>,
    pub(crate) on: Vec<String>,
    pub(crate) when_matched_update_all: bool,
    pub(crate) when_matched_update_all_filt: Option<MergeFilter>,
    pub(crate) when_not_matched_insert_all: bool,
    pub(crate) when_not_matched_by_source_delete: bool,
    pub(crate) when_not_matched_by_source_delete_filt: Option<MergeFilter>,
    pub(crate) timeout: Option<Duration>,
    pub(crate) retries: Option<u8>,
    pub(crate) use_index: bool,
    pub(crate) write_mode: Option<MergeInsertWriteMode>,
    pub(crate) use_rte: Option<bool>,
    pub(crate) validate_single_shard: bool,
    pub(crate) source_collect_threshold_bytes: usize,
    // An explicit threshold can have the same value as the connection default.
    source_collect_threshold_overridden: bool,
    pub(crate) allow_external_blob_outside_bases: bool,
    pub(crate) runtime_env: Option<Arc<RuntimeEnv>>,
}

impl MergeInsertBuilder {
    pub(super) fn new(table: Arc<dyn BaseTable>, on: Vec<String>) -> Self {
        Self {
            table,
            on,
            when_matched_update_all: false,
            when_matched_update_all_filt: None,
            when_not_matched_insert_all: false,
            when_not_matched_by_source_delete: false,
            when_not_matched_by_source_delete_filt: None,
            timeout: None,
            retries: None,
            use_index: true,
            write_mode: None,
            use_rte: None,
            validate_single_shard: true,
            source_collect_threshold_bytes: DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
            source_collect_threshold_overridden: false,
            allow_external_blob_outside_bases: false,
            runtime_env: None,
        }
    }

    pub(super) fn with_default_source_collect_threshold_bytes(mut self, bytes: usize) -> Self {
        self.source_collect_threshold_bytes = bytes;
        self
    }

    /// Override the remote transport retry budget for this operation. `0`
    /// disables retries. Ambiguous write results are never replayed. This is
    /// independent of local transaction conflict retries.
    pub fn retries(&mut self, retries: u8) -> &mut Self {
        self.retries = Some(retries);
        self
    }

    /// Rows that exist in both the source table (new data) and
    /// the target table (old data) will be updated, replacing
    /// the old row with the corresponding matching row.
    ///
    /// If there are multiple matches then the behavior is undefined.
    /// Currently this causes multiple copies of the row to be created
    /// but that behavior is subject to change.
    ///
    /// An optional condition may be specified.  If it is, then only
    /// matched rows that satisfy the condition will be updated.  Any
    /// rows that do not satisfy the condition will be left as they
    /// are.  Failing to satisfy the condition does not cause a
    /// "matched row" to become a "not matched" row.
    ///
    /// The condition should be an SQL string.  Use the prefix
    /// target. to refer to rows in the target table (old data)
    /// and the prefix source. to refer to rows in the source
    /// table (new data).
    ///
    /// For example, "target.last_update < source.last_update"
    pub fn when_matched_update_all(&mut self, condition: Option<String>) -> &mut Self {
        self.when_matched_update_all = true;
        self.when_matched_update_all_filt = condition.map(MergeFilter::Sql);
        self
    }

    /// Similar to [`Self::when_matched_update_all`] but accepts a DataFusion logical expression directly.
    ///
    /// Literals are coerced to the compared column's type, including `target` /
    /// `source` qualifiers and nested struct fields. This matches the SQL form of
    /// the same condition: on a `Float32` column, `target.c > 0.3` does not match a
    /// stored `0.3`. To keep an explicit `Float64` comparison, cast the column
    /// first, for example `cast(col("target.c"), DataType::Float64).gt(lit(0.3))`.
    pub fn when_matched_update_all_expr(&mut self, condition: datafusion_expr::Expr) -> &mut Self {
        self.when_matched_update_all = true;
        self.when_matched_update_all_filt = Some(MergeFilter::Expr(condition));
        self
    }

    /// Rows that exist only in the source table (new data) should
    /// be inserted into the target table.
    pub fn when_not_matched_insert_all(&mut self) -> &mut Self {
        self.when_not_matched_insert_all = true;
        self
    }

    /// Rows that exist only in the target table (old data) will be
    /// deleted.  An optional condition can be provided to limit what
    /// data is deleted.
    ///
    /// # Arguments
    ///
    /// * `condition` - If None then all such rows will be deleted.
    ///   Otherwise the condition will be used as an SQL filter to
    ///   limit what rows are deleted.
    pub fn when_not_matched_by_source_delete(&mut self, filter: Option<String>) -> &mut Self {
        self.when_not_matched_by_source_delete = true;
        self.when_not_matched_by_source_delete_filt = filter.map(MergeFilter::Sql);
        self
    }

    /// Similar to [`Self::when_not_matched_by_source_delete`] but accepts a DataFusion logical expression directly.
    ///
    /// Timestamp literals are compared as in [`QueryBase::only_if_expr`](crate::query::QueryBase::only_if_expr).
    pub fn when_not_matched_by_source_delete_expr(
        &mut self,
        filter: datafusion_expr::Expr,
    ) -> &mut Self {
        self.when_not_matched_by_source_delete = true;
        self.when_not_matched_by_source_delete_filt = Some(MergeFilter::Expr(filter));
        self
    }

    /// Maximum time to run the operation before cancelling it.
    ///
    /// By default, there is a 30-second timeout that is only enforced after the
    /// first attempt. This is to prevent spending too long retrying to resolve
    /// conflicts. For example, if a write attempt takes 20 seconds and fails,
    /// the second attempt will be cancelled after 10 seconds, hitting the
    /// 30-second timeout. However, a write that takes one hour and succeeds on the
    /// first attempt will not be cancelled.
    ///
    /// When this is set, the timeout is enforced on all attempts, including the first.
    pub fn timeout(&mut self, timeout: Duration) -> &mut Self {
        self.timeout = Some(timeout);
        self
    }

    /// Allow the join to use scalar indexes on its keys when the operation and
    /// available indexes support it. Defaults to `true`. With `false`, the join
    /// can require scanning the entire target. See [`Self::write_mode`] to
    /// control how the affected rows are written.
    pub fn use_index(&mut self, use_index: bool) -> &mut Self {
        self.use_index = use_index;
        self
    }

    /// Choose how affected rows are written. Defaults to [`MergeInsertWriteMode::Auto`].
    ///
    /// [`MergeInsertWriteMode::RewriteColumns`] requires a matched partial update
    /// with a source that supplies a non-key column and omits a target column
    /// or, in LanceDB Embedded, fields within a struct. It rejects insert and
    /// delete arms and sources containing blob columns.
    /// It preserves existing scalar-index coverage on the join keys. Indexes on
    /// modified payload columns can lose coverage and require maintenance.
    ///
    /// Explicit row and column rewrites require a server that supports write modes
    /// in LanceDB Enterprise and are unavailable through RTE or Lance Namespace
    /// merge pushdown.
    /// For partial updates with `RewriteRows`, supplied columns must match
    /// the target types, including nested field nullability.
    ///
    /// ```no_run
    /// use arrow_array::RecordBatch;
    /// use lancedb::{Result, Table, table::merge::MergeInsertWriteMode};
    ///
    /// async fn patch(table: &Table, updates: RecordBatch) -> Result<()> {
    ///     let mut merge = table.merge_insert(&["id"]);
    ///     merge
    ///         .when_matched_update_all(None)
    ///         .write_mode(MergeInsertWriteMode::RewriteColumns);
    ///     merge.execute(vec![updates]).await?;
    ///     Ok(())
    /// }
    /// ```
    pub fn write_mode(&mut self, mode: MergeInsertWriteMode) -> &mut Self {
        self.write_mode = Some(mode);
        self
    }

    /// Control RTE routing for this `merge_insert`.
    ///
    /// By default (unset), a `merge_insert` on a table with an
    /// [`RTEWriteSpec`](super::RTEWriteSpec) installed is routed through Lance's
    /// RTE shard writer; a table without one uses the standard path.
    ///
    /// - `use_rte(true)` forces RTE routing and errors if the table has no
    ///   RTE write spec.
    /// - `use_rte(false)` forces the standard write path even when a spec is set.
    pub fn use_rte(&mut self, enable: bool) -> &mut Self {
        self.use_rte = Some(enable);
        self
    }

    /// Controls how an LSM `merge_insert` checks that its input targets a
    /// single shard.
    ///
    /// When a table has an RTE write spec, every row in a `merge_insert` call
    /// must route to the same shard. When `true` (the default), every row is
    /// inspected to verify this. When `false`, only the first row is inspected
    /// and the shard it routes to is used for the whole input — a faster path
    /// for callers that have already pre-sharded their input.
    ///
    /// Has no effect on tables without an RTE write spec.
    pub fn validate_single_shard(&mut self, validate_single_shard: bool) -> &mut Self {
        self.validate_single_shard = validate_single_shard;
        self
    }

    /// Set the collection threshold in bytes for a source that can only be read once.
    ///
    /// LanceDB buffers whole batches outside the memory pool set with
    /// [`Self::runtime_env`]. Once their combined size exceeds `bytes`, LanceDB
    /// streams the buffered batches and the remaining input to Lance.
    pub fn source_collect_threshold_bytes(&mut self, bytes: usize) -> &mut Self {
        self.source_collect_threshold_bytes = bytes;
        self.source_collect_threshold_overridden = true;
        self
    }

    fn effective_source_collect_threshold_bytes(&self) -> usize {
        if self.runtime_env.is_some() && !self.source_collect_threshold_overridden {
            0
        } else {
            self.source_collect_threshold_bytes
        }
    }

    /// Store blob URIs that sit outside registered blob bases.
    ///
    /// The row keeps a reference, so the object has to stay readable.
    /// [`crate::table::Table::fetch_blobs`] reads from that location.
    /// Defaults to `false`. LanceDB Embedded only.
    ///
    /// Has no effect on writes routed through an RTE write spec, which already
    /// store these URIs without it.
    pub fn allow_external_blob_outside_bases(&mut self, allow: bool) -> &mut Self {
        self.allow_external_blob_outside_bases = allow;
        self
    }

    /// Run an Embedded merge on the caller's DataFusion `RuntimeEnv`.
    ///
    /// Lance uses the runtime's memory pool for DataFusion reservations and its
    /// disk manager for spill and replay files across conflict retries. By
    /// default, Lance configures these resources for each merge.
    ///
    /// With a caller-supplied runtime, LanceDB ignores the connection's collection
    /// threshold and streams one-shot sources to Lance. Lance stages these
    /// streams on disk for retries, even for small inputs. To buffer small inputs
    /// in memory outside the pool, set [`Self::source_collect_threshold_bytes`]
    /// on this merge. Lance also keeps some Arrow buffers outside the pool.
    ///
    /// Source replay and scalar index joins require a disk manager that provides
    /// local file paths. A spill the disk manager refuses normally fails the merge.
    ///
    /// Enterprise tables and namespace pushdown reject this option. Writes
    /// routed through an [`RTEWriteSpec`](super::RTEWriteSpec) ignore it.
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use arrow_array::RecordBatch;
    /// # use datafusion_execution::runtime_env::RuntimeEnv;
    /// # use lancedb::Table;
    /// # async fn merge(
    /// #     table: &Table,
    /// #     runtime: Arc<RuntimeEnv>,
    /// #     data: RecordBatch,
    /// # ) -> lancedb::Result<()> {
    /// let mut merge = table.merge_insert(&["id"]);
    /// merge
    ///     .when_matched_update_all(None)
    ///     .when_not_matched_insert_all()
    ///     .runtime_env(runtime);
    /// merge.execute(data).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn runtime_env(&mut self, runtime: Arc<RuntimeEnv>) -> &mut Self {
        self.runtime_env = Some(runtime);
        self
    }

    /// Executes the merge insert operation
    ///
    /// Returns version and statistics about the merge operation including the number of rows
    /// inserted, updated, and deleted.
    pub async fn execute(mut self, new_data: impl IntoScannable) -> Result<MergeResult> {
        self.canonicalize_filters()?;
        self.table
            .clone()
            .merge_insert(self, new_data.into_scannable())
            .await
    }

    pub(crate) fn canonicalize_filters(&mut self) -> Result<()> {
        self.when_matched_update_all_filt =
            canonicalize_merge_filter(self.when_matched_update_all_filt.take())?;
        self.when_not_matched_by_source_delete_filt =
            canonicalize_merge_filter(self.when_not_matched_by_source_delete_filt.take())?;
        Ok(())
    }

    /// The source columns a matched row writes: every column but the join
    /// keys, which a match leaves equal. Function inputs stay writable; the
    /// merge records their changed signatures so the next refresh recomputes
    /// the affected rows. Computed outputs and assignment columns remain
    /// protected by the direct-write guard. An insert-only merge writes none;
    /// its new rows get Function outputs from the next refresh.
    pub(crate) fn matched_source_columns(&self, source: &Fields) -> Vec<String> {
        if !self.when_matched_update_all {
            return Vec::new();
        }
        source
            .iter()
            .filter(|field| !self.on.iter().any(|key| key == field.name()))
            .map(|field| field.name().clone())
            .collect()
    }
}

const MERGE_TARGET_ROOT: &str = "__lancedb_merge_target";
const MERGE_SOURCE_ROOT: &str = "__lancedb_merge_source";
const MERGE_COLUMN_PLACEHOLDER_PREFIX: &str = "__lancedb_merge_col_";

fn column_ident_path(column: &Column) -> Vec<String> {
    let mut path = Vec::new();
    match &column.relation {
        None => {}
        Some(TableReference::Bare { table }) => path.push(table.to_string()),
        Some(TableReference::Partial { schema, table }) => {
            path.push(schema.to_string());
            path.push(table.to_string());
        }
        Some(TableReference::Full {
            catalog,
            schema,
            table,
        }) => {
            path.push(catalog.to_string());
            path.push(schema.to_string());
            path.push(table.to_string());
        }
    }
    path.push(column.name.clone());
    path
}

fn schema_field_type(schema: &ArrowSchema, path: &[String]) -> Option<DataType> {
    // `Column::name` is already decoded. Looking it up through the Arrow
    // field-path API would parse the segment again and strip literal backticks.
    let (first, rest) = path.split_first()?;
    let mut field = schema.fields().iter().find(|field| field.name() == first)?;
    for name in rest {
        let DataType::Struct(children) = field.data_type() else {
            return None;
        };
        field = children.iter().find(|child| child.name() == name)?;
    }
    Some(field.data_type().clone())
}

fn prepared_merge_source_schema(prepared: &PreparedMergeSource) -> arrow_schema::SchemaRef {
    match prepared {
        PreparedMergeSource::Provider(provider) => provider.schema(),
        PreparedMergeSource::Batches(batches) => batches
            .first()
            .map(RecordBatch::schema)
            .unwrap_or_else(|| Arc::new(ArrowSchema::empty())),
        PreparedMergeSource::Stream(stream) => stream.schema(),
    }
}

fn classify_merge_column_path(
    path: &[String],
    target_schema: &ArrowSchema,
    source_schema: &ArrowSchema,
    target_only_unqualified: bool,
) -> Option<(&'static str, Vec<String>)> {
    if path.is_empty() {
        return None;
    }
    if path.len() >= 2 && (path[0] == "target" || path[0] == "source") {
        let schema = if path[0] == "target" {
            target_schema
        } else {
            source_schema
        };
        let fields = path[1..].to_vec();
        schema_field_type(schema, &fields)?;
        let root = if path[0] == "target" {
            MERGE_TARGET_ROOT
        } else {
            MERGE_SOURCE_ROOT
        };
        return Some((root, fields));
    }

    // Delete-by-source predicates are evaluated on target rows only, so an
    // unqualified name uses the target schema even when the source type differs.
    if target_only_unqualified {
        schema_field_type(target_schema, path)?;
        return Some((MERGE_TARGET_ROOT, path.to_vec()));
    }

    let target_type = schema_field_type(target_schema, path);
    let source_type = schema_field_type(source_schema, path);
    match (target_type, source_type) {
        (Some(_), None) => Some((MERGE_TARGET_ROOT, path.to_vec())),
        (None, Some(_)) => Some((MERGE_SOURCE_ROOT, path.to_vec())),
        (Some(target_type), Some(source_type)) if target_type == source_type => {
            Some((MERGE_TARGET_ROOT, path.to_vec()))
        }
        _ => None,
    }
}

fn merge_column_type(
    column: &Column,
    target_schema: &ArrowSchema,
    source_schema: &ArrowSchema,
    target_only_unqualified: bool,
) -> Option<DataType> {
    let (root, fields) = classify_merge_column_path(
        &column_ident_path(column),
        target_schema,
        source_schema,
        target_only_unqualified,
    )?;
    let schema = if root == MERGE_TARGET_ROOT {
        target_schema
    } else {
        source_schema
    };
    schema_field_type(schema, &fields)
}

fn next_merge_placeholder(originals: &[(String, Expr)], used_names: &[String]) -> String {
    let mut index = 0;
    loop {
        let name = format!("{MERGE_COLUMN_PLACEHOLDER_PREFIX}{index}");
        if !used_names.iter().any(|used| used == &name)
            && !originals.iter().any(|(existing, _)| existing == &name)
        {
            return name;
        }
        index += 1;
    }
}

fn restore_merge_placeholders(expr: Expr, originals: &[(String, Expr)]) -> Result<Expr> {
    Ok(expr
        .transform(|node| match node {
            Expr::Column(column) if column.relation.is_none() => {
                if let Some((_, original)) = originals.iter().find(|(name, _)| name == &column.name)
                {
                    Ok(Transformed::yes(original.clone()))
                } else {
                    Ok(Transformed::no(Expr::Column(column)))
                }
            }
            other => Ok(Transformed::no(other)),
        })?
        .data)
}

/// Resolve a merge condition against the target and source schemas.
///
/// Merge expressions qualify columns with `target` / `source` and may name nested
/// struct fields as `target.s.c`. Lance's `resolve_column_type` looks up only
/// [`Column::name`], so resolving against the table schema would coerce a nested
/// `s.c` literal with an unrelated top-level `c`. Each distinct original column
/// is rewritten to a unique placeholder with that field's type, resolved, then
/// restored. Resolver rewrites such as operand swaps stay intact, and distinct
/// forms such as `target.s.c` and `get_field(s, "c")` never collide.
fn resolve_merge_filter_node(
    expr: &Expr,
    target_schema: &ArrowSchema,
    source_schema: &ArrowSchema,
    target_only_unqualified: bool,
) -> Result<Expr> {
    let mut originals = Vec::new();
    let mut fields = Vec::new();
    let mut used_names = Vec::new();
    let mut unresolved = false;
    let _ = expr.apply(|node| match node {
        Expr::Column(column) => {
            used_names.push(column.name.clone());
            if originals
                .iter()
                .any(|(_, original)| original == &Expr::Column(column.clone()))
            {
                return Ok(TreeNodeRecursion::Continue);
            }
            let Some(data_type) = merge_column_type(
                column,
                target_schema,
                source_schema,
                target_only_unqualified,
            ) else {
                unresolved = true;
                return Ok(TreeNodeRecursion::Stop);
            };
            let name = next_merge_placeholder(&originals, &used_names);
            fields.push(Field::new(&name, data_type, true));
            originals.push((name, Expr::Column(column.clone())));
            Ok(TreeNodeRecursion::Continue)
        }
        Expr::OuterReferenceColumn(_, _) => {
            unresolved = true;
            Ok(TreeNodeRecursion::Stop)
        }
        _ => Ok(TreeNodeRecursion::Continue),
    });
    if unresolved {
        return Ok(expr.clone());
    }

    let rewritten = expr.clone().transform(|node| match node {
        Expr::Column(column) => {
            let original = Expr::Column(column.clone());
            if let Some((name, _)) = originals
                .iter()
                .find(|(_, candidate)| candidate == &original)
            {
                Ok(Transformed::yes(Expr::Column(Column::new_unqualified(
                    name.clone(),
                ))))
            } else {
                Ok(Transformed::no(original))
            }
        }
        other => Ok(Transformed::no(other)),
    })?;

    let resolve_schema = ArrowSchema::new(fields);
    let Ok(resolved) = resolve_expr(&rewritten.data, &resolve_schema) else {
        return Ok(expr.clone());
    };
    // Check for leaked placeholders before restoring original names. A user
    // column may itself be named `__lancedb_merge_col_0`.
    if resolved.column_refs().iter().any(|column| {
        column.relation.is_none()
            && column.name.starts_with(MERGE_COLUMN_PLACEHOLDER_PREFIX)
            && !originals.iter().any(|(name, _)| name == &column.name)
    }) {
        return Ok(expr.clone());
    }
    restore_merge_placeholders(resolved, &originals)
}

fn resolve_merge_filter_expr(
    expr: &Expr,
    target_schema: &ArrowSchema,
    source_schema: &ArrowSchema,
    target_only_unqualified: bool,
) -> Result<Expr> {
    expr.clone()
        .transform_down(|node| match &node {
            Expr::Not(_)
            | Expr::IsTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsNotTrue(_)
            | Expr::IsNotFalse(_)
            | Expr::BinaryExpr(datafusion_expr::BinaryExpr {
                op: datafusion_expr::Operator::And | datafusion_expr::Operator::Or,
                ..
            }) => Ok(Transformed::no(node)),
            _ => {
                let resolved = resolve_merge_filter_node(
                    &node,
                    target_schema,
                    source_schema,
                    target_only_unqualified,
                )
                .map_err(|err| datafusion_common::DataFusionError::External(Box::new(err)))?;
                Ok(Transformed::new(resolved, true, TreeNodeRecursion::Jump))
            }
        })
        .map(|transformed| transformed.data)
        .map_err(|err| crate::Error::InvalidInput {
            message: format!("failed to resolve merge filter: {err}"),
        })
}

fn canonicalize_merge_filter(filter: Option<MergeFilter>) -> Result<Option<MergeFilter>> {
    filter
        .map(|filter| match filter {
            MergeFilter::Sql(predicate) => {
                crate::expr::canonicalize_sql_predicate(&predicate).map(MergeFilter::Sql)
            }
            filter @ MergeFilter::Expr(_) => Ok(filter),
        })
        .transpose()
}

// The JSON projection iterates target fields, so reject unknown source fields
// before it can erase them. Missing and reordered fields remain valid merge
// inputs; type compatibility is still checked by the cast and Lance writer.
pub(crate) fn validate_merge_source_fields(
    input: &Fields,
    target: &Fields,
    parent: &str,
) -> Result<()> {
    validate_merge_source_fields_inner(input, target, parent, false)
}

fn validate_merge_source_fields_inner(
    input: &Fields,
    target: &Fields,
    parent: &str,
    require_complete: bool,
) -> Result<()> {
    let mut names = HashSet::with_capacity(input.len());
    for field in input {
        let path = if parent.is_empty() {
            field.name().clone()
        } else {
            format!("{parent}.{}", field.name())
        };
        if !names.insert(field.name()) {
            return Err(Error::InvalidInput {
                message: format!("merge source field '{path}' is specified more than once"),
            });
        }
        let target_field = target
            .iter()
            .find(|candidate| candidate.name() == field.name())
            .ok_or_else(|| Error::InvalidInput {
                message: format!("merge source field '{path}' is not present in the table schema"),
            })?;
        if !crate::blob::is_blob(target_field) {
            validate_merge_source_type(
                field.data_type(),
                target_field.data_type(),
                &path,
                require_complete,
            )?;
        }
    }
    if require_complete
        && target
            .iter()
            .any(|target_field| !names.contains(target_field.name()))
    {
        return Err(Error::InvalidInput {
            message: format!("merge source partially supplies list field '{parent}'"),
        });
    }
    Ok(())
}

fn validate_merge_source_type(
    input: &DataType,
    target: &DataType,
    path: &str,
    require_complete: bool,
) -> Result<()> {
    match (input, target) {
        (DataType::Struct(input), DataType::Struct(target)) => {
            validate_merge_source_fields_inner(input, target, path, require_complete)
        }
        (
            DataType::List(input)
            | DataType::LargeList(input)
            | DataType::FixedSizeList(input, _)
            | DataType::ListView(input)
            | DataType::LargeListView(input),
            DataType::List(target)
            | DataType::LargeList(target)
            | DataType::FixedSizeList(target, _)
            | DataType::ListView(target)
            | DataType::LargeListView(target),
        ) => {
            // Collection items carry extension metadata just like named fields.
            // Blob coercion, rather than struct validation, checks range narrowing.
            if crate::blob::is_blob(target) {
                Ok(())
            } else {
                validate_merge_source_type(input.data_type(), target.data_type(), path, true)
            }
        }
        (DataType::Map(input, _), DataType::Map(target, _)) => {
            if crate::blob::is_blob(target) {
                Ok(())
            } else {
                validate_merge_source_type(
                    input.data_type(),
                    target.data_type(),
                    path,
                    require_complete,
                )
            }
        }
        (DataType::Dictionary(_, input), _) => {
            validate_merge_source_type(input, target, path, require_complete)
        }
        (_, DataType::Dictionary(_, target)) => {
            validate_merge_source_type(input, target, path, require_complete)
        }
        _ => Ok(()),
    }
}

fn validate_row_rewrite_source(source: &arrow_schema::Schema, target: &LanceSchema) -> Result<()> {
    let source = LanceSchema::try_from(source)?;
    let full_schema_options = SchemaCompareOptions {
        compare_metadata: false,
        compare_nullability: NullabilityComparison::Ignore,
        ignore_field_order: true,
        ..Default::default()
    };
    if source.compare_with_options(target, &full_schema_options) {
        return Ok(());
    }
    // The row-rewrite planner requires exact data types for a subset of columns.
    for field in &source.fields {
        if target
            .fields
            .iter()
            .find(|target| target.name == field.name)
            .is_none_or(|target| field.data_type() != target.data_type())
        {
            return Err(Error::InvalidInput {
                message: format!(
                    "rewrite_rows requires the target data type for column '{}' in a partial source",
                    field.name
                ),
            });
        }
    }
    Ok(())
}

/// Resolve and optimize a delete condition, as `WhenNotMatchedBySource::delete_if`
/// does for SQL. Merge insert itself only runs DataFusion's simplifier, which
/// cuts a timestamp literal to the column's unit.
fn resolve_delete_expr(expr: &Expr, schema: &LanceSchema) -> Result<Expr> {
    // The planner's schema has no table names. Lance adds `target` back.
    let unqualified = expr.clone().transform(|node| match node {
        Expr::Column(column) if column.relation == Some(TableReference::bare("target")) => Ok(
            Transformed::yes(Expr::Column(Column::new_unqualified(column.name))),
        ),
        node => Ok(Transformed::no(node)),
    })?;
    let resolved = crate::expr::resolve_filter_expr(&unqualified.data, schema)?;
    // Unlike the SQL form, an expression can also read the row id and address.
    let mut fields = arrow_schema::Schema::from(schema).fields().to_vec();
    fields.extend([&ROW_ID_FIELD, &ROW_ADDR_FIELD].map(|field| Arc::new((**field).clone())));
    let planner = Planner::new(Arc::new(arrow_schema::Schema::new(fields)));
    // Leave a condition the planner rejects, such as one on `source`, to Lance.
    Ok(planner.optimize_expr(resolved.clone()).unwrap_or(resolved))
}

/// Internal implementation of the merge insert logic
///
/// This logic was moved from NativeTable::merge_insert to keep table.rs clean.
pub(crate) async fn execute_merge_insert(
    table: &NativeTable,
    dataset: Arc<lance::Dataset>,
    mut params: MergeInsertBuilder,
    new_data: Box<dyn Scannable>,
) -> Result<MergeResult> {
    params.canonicalize_filters()?;
    let schema = Arc::new(arrow_schema::Schema::from(dataset.schema()));
    let matched_columns = params.matched_source_columns(new_data.schema().fields());
    super::computed_columns::ensure_not_written(
        schema.as_ref(),
        matched_columns.iter().map(String::as_str),
    )?;
    match lsm::lsm_dispatch_decision(&dataset, &params).await? {
        lsm::LsmDispatch::Lsm(plan) => {
            if params.write_mode.unwrap_or_default() != MergeInsertWriteMode::Auto {
                return Err(Error::InvalidInput {
                    message: "Explicit merge write modes require the base-table write path".into(),
                });
            }
            validate_merge_source_fields(new_data.schema().fields(), schema.fields(), "")?;
            // Preserve the existing LSM source preprocessing and execution path.
            let source = if crate::blob::has_blob_columns(&schema)
                || schema
                    .fields()
                    .iter()
                    .any(|field| lance_arrow::json::has_json_fields(field))
            {
                let plan = Arc::new(super::datafusion::scannable_exec::ScannableExec::new(
                    new_data, None,
                ));
                let plan = super::datafusion::cast::cast_to_table_schema(plan, &schema)?;
                datafusion_physical_plan::execute_stream(
                    plan,
                    Arc::new(datafusion_execution::TaskContext::default()),
                )?
            } else {
                new_data.into_stream()
            };
            let future = lsm::execute_lsm_merge_insert(
                table,
                &dataset,
                plan,
                params.validate_single_shard,
                source,
            );
            return match params.timeout {
                Some(timeout) => match tokio::time::timeout(timeout, future).await {
                    Ok(result) => result,
                    Err(_) => Err(Error::Runtime {
                        message: "merge insert timed out".to_string(),
                    }),
                },
                None => future.await,
            };
        }
        lsm::LsmDispatch::Standard => {}
    }

    let source_schema = new_data.schema();
    if params.write_mode == Some(MergeInsertWriteMode::RewriteRows)
        && (params.when_matched_update_all || params.when_not_matched_insert_all)
    {
        validate_row_rewrite_source(&source_schema, dataset.schema())?;
    }
    let needs_cast = crate::blob::has_blob_columns(&schema)
        || schema
            .fields()
            .iter()
            .any(|field| lance_arrow::json::has_json_fields(field));
    if needs_cast {
        validate_merge_source_fields(source_schema.fields(), schema.fields(), "")?;
    }
    let deadline = params
        .timeout
        .and_then(|timeout| tokio::time::Instant::now().checked_add(timeout));
    let prepared = run_with_deadline(
        deadline,
        prepare_merge_source(new_data, params.effective_source_collect_threshold_bytes()),
    )
    .await?;
    let prepared = if needs_cast {
        wrap_prepared_source_with_cast(prepared, schema.clone())?
    } else {
        prepared
    };

    let expected_branch = dataset.manifest().branch.clone();
    let dataset = table
        .dataset
        .writable_dataset_on_branch(expected_branch.as_deref())
        .await?;
    let target_schema = ArrowSchema::from(dataset.schema());
    let prepared_source_schema = prepared_merge_source_schema(&prepared);
    let on = params.on.clone();
    let mut builder = LanceMergeInsertBuilder::try_new(dataset.clone(), params.on)?;
    match (
        params.when_matched_update_all,
        params.when_matched_update_all_filt,
    ) {
        (false, _) => builder.when_matched(WhenMatched::DoNothing),
        (true, None) => builder.when_matched(WhenMatched::UpdateAll),
        (true, Some(MergeFilter::Sql(filt))) => {
            builder.when_matched(WhenMatched::update_if(&dataset, &filt)?)
        }
        (true, Some(MergeFilter::Expr(expr))) => {
            builder.when_matched(WhenMatched::update_if_expr(resolve_merge_filter_expr(
                &expr,
                &target_schema,
                prepared_source_schema.as_ref(),
                false,
            )?))
        }
    };
    if params.when_not_matched_insert_all {
        builder.when_not_matched(lance::dataset::WhenNotMatched::InsertAll);
    } else {
        builder.when_not_matched(lance::dataset::WhenNotMatched::DoNothing);
    }
    if params.when_not_matched_by_source_delete {
        let behavior = match params.when_not_matched_by_source_delete_filt {
            Some(MergeFilter::Sql(filter)) => {
                WhenNotMatchedBySource::delete_if(dataset.as_ref(), &filter)?
            }
            Some(MergeFilter::Expr(expr)) => {
                WhenNotMatchedBySource::DeleteIf(resolve_delete_expr(&expr, dataset.schema())?)
            }
            None => WhenNotMatchedBySource::Delete,
        };
        builder.when_not_matched_by_source(behavior);
    } else {
        builder.when_not_matched_by_source(WhenNotMatchedBySource::Keep);
    }
    builder.use_index(params.use_index);
    if let Some(mode) = params.write_mode {
        builder.write_mode(mode.into());
    }
    builder.with_params(&WriteParams {
        allow_external_blob_outside_bases: params.allow_external_blob_outside_bases,
        ..Default::default()
    });
    if let Some(runtime) = params.runtime_env {
        builder.with_runtime_env(runtime);
    }

    let mut job = builder;
    let remaining_timeout =
        deadline.map(|deadline| deadline.saturating_duration_since(tokio::time::Instant::now()));
    if let Some(remaining) = remaining_timeout {
        if remaining.is_zero() {
            return Err(Error::Runtime {
                message: "merge insert timed out".to_string(),
            });
        }
        job.retry_timeout(remaining);
    }
    // `params.retries` only configures remote HTTP transport retries; native
    // Lance conflict retries are governed by the Lance builder's conflict retry
    // budget and `retry_timeout`.
    let native_conflict_retries_enabled =
        !matches!(params.timeout, Some(timeout) if timeout.is_zero());
    if !native_conflict_retries_enabled {
        job.conflict_retries(0);
    }
    let job = job.try_build()?;
    let execute = execute_prepared_merge_source(job, prepared, native_conflict_retries_enabled);
    let (new_dataset, stats) = run_with_deadline(deadline, execute).await?;
    let mut new_dataset = new_dataset.as_ref().clone();
    if let Err(error) = super::freshness::preserve_function_freshness(
        &mut new_dataset,
        super::freshness::FunctionWrite::Merge {
            source_schema: &source_schema,
            on: &on,
            num_inserted_rows: stats.num_inserted_rows,
        },
    )
    .await
    {
        log::warn!("merge committed but Function freshness could not be preserved: {error}");
    }
    let version = new_dataset.manifest().version;
    table.dataset.update(new_dataset);
    Ok(MergeResult {
        version,
        num_updated_rows: stats.num_updated_rows,
        num_inserted_rows: stats.num_inserted_rows,
        num_deleted_rows: stats.num_deleted_rows,
        num_attempts: stats.num_attempts,
        num_rows: stats.num_inserted_rows + stats.num_updated_rows,
    })
}

#[cfg(test)]
mod tests {
    use arrow_array::builder::FixedSizeBinaryBuilder;
    use arrow_array::{
        Array, ArrayRef, FixedSizeListArray, Int32Array, Int64Array, ListArray, NullArray,
        RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray, StructArray,
        TimestampSecondArray, UInt32Array, UInt64Array, record_batch,
    };
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::{DataType, Field, Schema};
    use datafusion_execution::memory_pool::MemoryConsumer;
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;
    use lance::dataset::transaction::Operation;
    use std::sync::Arc;

    use crate::connect;
    use crate::index::Index;
    use crate::query::ExecutableQuery;
    use crate::table::merge::MergeInsertWriteMode;

    #[tokio::test]
    async fn rewrite_rows_rejects_partial_sources_with_different_nested_nullability() {
        let row = |nullable, value| {
            let values = StructArray::from(vec![(
                Arc::new(Field::new("value", DataType::Int64, nullable)),
                Arc::new(Int64Array::from(vec![value])) as ArrayRef,
            )]);
            let items = ListArray::new(
                Arc::new(Field::new("item", values.data_type().clone(), true)),
                OffsetBuffer::new(vec![0, 1].into()),
                Arc::new(values),
                None,
            );
            RecordBatch::try_from_iter([
                ("id", Arc::new(Int32Array::from(vec![1])) as ArrayRef),
                ("items", Arc::new(items)),
                ("label", Arc::new(StringArray::from(vec!["keep"]))),
            ])
            .unwrap()
        };
        let conn = connect("memory://").execute().await.unwrap();
        let table = conn
            .create_table("items", row(true, 1))
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["id"], Index::BTree(Default::default()))
            .execute()
            .await
            .unwrap();
        let version = table.version().await.unwrap();
        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .write_mode(MergeInsertWriteMode::RewriteRows);

        let source = row(false, 2).project(&[0, 1]).unwrap();
        let error = merge.clone().execute(vec![source]).await.unwrap_err();
        assert!(
            matches!(&error, crate::Error::InvalidInput { message } if message.contains("column 'items'")),
            "{error}"
        );
        assert_eq!(table.version().await.unwrap(), version);

        let source = row(true, 2).project(&[0, 1]).unwrap();
        assert_eq!(
            merge.execute(vec![source]).await.unwrap().num_updated_rows,
            1
        );
        let dataset = table.dataset().unwrap().get().await.unwrap();
        let transaction = dataset.read_transaction().await.unwrap().unwrap();
        assert!(
            matches!(transaction.operation, Operation::Update { fields_modified, .. } if fields_modified.is_empty())
        );
    }

    #[rstest::rstest]
    #[case(None)]
    #[case(Some("struct"))]
    #[case(Some("list"))]
    #[case(Some("large_list"))]
    #[case(Some("fixed_size_list"))]
    #[case(Some("map"))]
    #[tokio::test]
    async fn merge_json_rejects_ambiguous_source_fields(
        #[case] nested: Option<&str>,
        #[values(false, true)] duplicate: bool,
    ) {
        let mut target = vec![
            Field::new("id", DataType::Int32, false),
            lance_arrow::json::json_field("payload", true),
        ];
        let mut input = vec![
            Field::new("id", DataType::Int32, false),
            Field::new("payload", DataType::Utf8, true),
        ];
        let mut columns: Vec<Arc<dyn arrow_array::Array>> = vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(StringArray::from(vec![r#"{"x":1}"#])),
        ];
        if let Some(nested) = nested {
            let wrap = |children: Vec<Field>| {
                let structure = DataType::Struct(children.into());
                let item = Arc::new(Field::new("item", structure.clone(), true));
                match nested {
                    "struct" => structure,
                    "list" => DataType::List(item),
                    "large_list" => DataType::LargeList(item),
                    "fixed_size_list" => DataType::FixedSizeList(item, 2),
                    "map" => DataType::Map(
                        Arc::new(Field::new(
                            "entries",
                            DataType::Struct(
                                vec![
                                    Field::new("key", DataType::Utf8, false),
                                    Field::new("value", structure, true),
                                ]
                                .into(),
                            ),
                            false,
                        )),
                        false,
                    ),
                    _ => unreachable!(),
                }
            };
            let known = Field::new("value", DataType::Int32, true);
            let unexpected = if duplicate { "value" } else { "extra" };
            let target_type = wrap(vec![known.clone()]);
            let input_type = wrap(vec![known, Field::new(unexpected, DataType::Int32, true)]);
            columns.push(arrow_array::new_null_array(&input_type, 1));
            target.push(Field::new("details", target_type, true));
            input.push(Field::new("details", input_type, true));
        } else {
            let unexpected = if duplicate { "id" } else { "extra" };
            input.push(Field::new(unexpected, DataType::Int32, true));
            columns.push(Arc::new(Int32Array::from(vec![99])));
        }
        let db = connect("memory://").execute().await.unwrap();
        let table = db
            .create_empty_table("ambiguous_json", Arc::new(Schema::new(target)))
            .execute()
            .await
            .unwrap();
        let version = table.version().await.unwrap();
        let schema = Arc::new(Schema::new(input));
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        let mut merge = table.merge_insert(&["id"]);
        merge.when_not_matched_insert_all();
        let error = merge
            .execute(Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema)))
            .await
            .expect_err("JSON alignment must not drop source fields");
        let expected = if duplicate {
            "more than once"
        } else {
            "not present"
        };
        assert!(error.to_string().contains(expected), "{error}");
        assert_eq!(table.version().await.unwrap(), version);
        assert_eq!(table.count_rows(None).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn merge_json_preserves_empty_extension_metadata() {
        use crate::query::{ExecutableQuery, QueryBase, Select};
        use futures::TryStreamExt;
        let mut stored_json = lance_arrow::json::json_field("payload", true);
        let mut metadata = stored_json.metadata().clone();
        metadata.insert(lance_arrow::ARROW_EXT_META_KEY.into(), String::new());
        stored_json = stored_json.with_metadata(metadata);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            stored_json,
        ]));
        let db = connect("memory://").execute().await.unwrap();
        let table = db
            .create_empty_table("json_merge_metadata", schema)
            .execute()
            .await
            .unwrap();
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("payload", DataType::Utf8, true).with_metadata(
                std::collections::HashMap::from([(
                    lance_arrow::ARROW_EXT_NAME_KEY.into(),
                    lance_arrow::json::ARROW_JSON_EXT_NAME.into(),
                )]),
            ),
        ]));
        let seed = RecordBatch::try_new(
            input_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(StringArray::from(vec![r#"{"old":true}"#])),
            ],
        )
        .unwrap();
        table.add(seed).execute().await.unwrap();
        let batch = RecordBatch::try_new(
            input_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![
                    r#"{"updated":true}"#,
                    r#"{"inserted":true}"#,
                ])),
            ],
        )
        .unwrap();
        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let result = merge
            .execute(Box::new(RecordBatchIterator::new(
                vec![Ok(batch)],
                input_schema,
            )))
            .await
            .unwrap();
        assert_eq!(result.num_updated_rows, 1);
        assert_eq!(result.num_inserted_rows, 1);
        let output = table
            .query()
            .select(Select::columns(&["payload"]))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let values = output
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .iter()
            })
            .flatten()
            .collect::<Vec<_>>();
        assert_eq!(values.len(), 2);
        assert!(
            values
                .iter()
                .any(|v| serde_json::from_str::<serde_json::Value>(v).unwrap()["updated"] == true)
        );
        assert!(
            values
                .iter()
                .any(|v| serde_json::from_str::<serde_json::Value>(v).unwrap()["inserted"] == true)
        );
    }

    fn merge_insert_test_batches(offset: i32, age: i32) -> Box<dyn RecordBatchReader + Send> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("i", DataType::Int32, false),
            Field::new("age", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from_iter_values(offset..(offset + 10))),
                Arc::new(Int32Array::from_iter_values(std::iter::repeat_n(age, 10))),
            ],
        )
        .unwrap();
        Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema))
    }

    fn fixed_size_binary_merge_batch(
        id_range: std::ops::Range<u64>,
        price: u64,
    ) -> Box<dyn RecordBatchReader + Send> {
        let ids = id_range.collect::<Vec<_>>();
        let mut id_builder = FixedSizeBinaryBuilder::new(16);
        for id in &ids {
            let mut bytes = [0; 16];
            bytes[..8].copy_from_slice(&id.to_le_bytes());
            id_builder.append_value(bytes).unwrap();
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::FixedSizeBinary(16), false),
            Field::new("id_as_int", DataType::UInt64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("market", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(id_builder.finish()),
                Arc::new(UInt64Array::from_iter_values(ids.iter().copied())),
                Arc::new(StringArray::from_iter_values(
                    ids.iter().map(|id| format!("name{id}")),
                )),
                Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                    format!("market_{price}"),
                    ids.len(),
                ))),
            ],
        )
        .unwrap();
        Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema))
    }

    #[tokio::test]
    async fn test_merge_insert() {
        let conn = connect("memory://").execute().await.unwrap();

        // Create a dataset with i=0..10
        let batches = merge_insert_test_batches(0, 0);
        let table = conn
            .create_table("my_table", batches)
            .execute()
            .await
            .unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 10);

        // Create new data with i=5..15
        let new_batches = merge_insert_test_batches(5, 1);

        // Perform a "insert if not exists"
        let mut merge_insert_builder = table.merge_insert(&["i"]);
        merge_insert_builder.when_not_matched_insert_all();
        let result = merge_insert_builder.execute(new_batches).await.unwrap();
        // Only 5 rows should actually be inserted
        assert_eq!(table.count_rows(None).await.unwrap(), 15);
        assert_eq!(result.num_inserted_rows, 5);
        assert_eq!(result.num_updated_rows, 0);
        assert_eq!(result.num_deleted_rows, 0);
        assert_eq!(result.num_attempts, 1);

        // Create new data with i=15..25 (no id matches)
        let new_batches = merge_insert_test_batches(15, 2);
        // Perform a "bulk update" (should not affect anything)
        let mut merge_insert_builder = table.merge_insert(&["i"]);
        merge_insert_builder.when_matched_update_all(None);
        merge_insert_builder.execute(new_batches).await.unwrap();
        // No new rows should have been inserted
        assert_eq!(table.count_rows(None).await.unwrap(), 15);
        assert_eq!(
            table.count_rows(Some("age = 2".to_string())).await.unwrap(),
            0
        );

        // Conditional update that only replaces the age=0 data
        let new_batches = merge_insert_test_batches(5, 3);
        let mut merge_insert_builder = table.merge_insert(&["i"]);
        merge_insert_builder.when_matched_update_all(Some("target.age = 0".to_string()));
        merge_insert_builder.execute(new_batches).await.unwrap();
        assert_eq!(
            table.count_rows(Some("age = 3".to_string())).await.unwrap(),
            5
        );
    }

    #[tokio::test]
    async fn test_merge_insert_fixed_size_binary_non_nullable() {
        // Regression test for #2869: an unrelated FixedSizeBinary column used to corrupt the
        // outer join that implements when_not_matched_by_source_delete.
        let conn = connect("memory://").execute().await.unwrap();
        let table = conn
            .create_table(
                "fixed_size_binary_merge",
                fixed_size_binary_merge_batch(0..256, 100),
            )
            .execute()
            .await
            .unwrap();

        let mut merge_insert = table.merge_insert(&["id_as_int"]);
        merge_insert
            .when_matched_update_all(None)
            .when_not_matched_insert_all()
            .when_not_matched_by_source_delete(None);
        let result = merge_insert
            .execute(fixed_size_binary_merge_batch(100..356, 200))
            .await
            .unwrap();

        assert_eq!(result.num_updated_rows, 156);
        assert_eq!(result.num_inserted_rows, 100);
        assert_eq!(result.num_deleted_rows, 100);
        assert_eq!(table.count_rows(None).await.unwrap(), 256);
    }

    #[tokio::test]
    async fn test_merge_insert_use_index() {
        let conn = connect("memory://").execute().await.unwrap();

        // Create a dataset with i=0..10
        let batches = merge_insert_test_batches(0, 0);
        let table = conn
            .create_table("my_table", batches)
            .execute()
            .await
            .unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 10);

        // Test use_index=true (default behavior)
        let new_batches = merge_insert_test_batches(5, 1);
        let mut merge_insert_builder = table.merge_insert(&["i"]);
        merge_insert_builder.when_not_matched_insert_all();
        merge_insert_builder.use_index(true);
        merge_insert_builder.execute(new_batches).await.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 15);

        // Test use_index=false (force table scan)
        let new_batches = merge_insert_test_batches(15, 2);
        let mut merge_insert_builder = table.merge_insert(&["i"]);
        merge_insert_builder.when_not_matched_insert_all();
        merge_insert_builder.use_index(false);
        merge_insert_builder.execute(new_batches).await.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 25);
    }

    #[tokio::test]
    async fn test_merge_insert_expr() {
        use datafusion_expr::{col, lit};

        let conn = connect("memory://").execute().await.unwrap();

        // Create a dataset with i=0..10
        let batches = merge_insert_test_batches(0, 0);
        let table = conn
            .create_table("my_table_expr", batches)
            .execute()
            .await
            .unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 10);

        // Conditional update that only replaces the age=0 data
        let new_batches = merge_insert_test_batches(5, 3);
        let mut merge_insert_builder = table.merge_insert(&["i"]);
        // use expression: target.age = 0
        let expr = col("target.age").eq(lit(0));
        merge_insert_builder.when_matched_update_all_expr(expr);
        merge_insert_builder.execute(new_batches).await.unwrap();
        assert_eq!(
            table.count_rows(Some("age = 3".to_string())).await.unwrap(),
            5
        );

        // Delete with expression
        // Create new batches with i=10..20 (so target rows i=0..9 are not matched by source)
        let new_batches = merge_insert_test_batches(10, 0); // won't insert or update since we don't enable matched/unmatched actions
        let mut merge_insert_builder = table.merge_insert(&["i"]);
        // delete if target.age = 3
        let delete_expr = col("target.age").eq(lit(3));
        merge_insert_builder.when_not_matched_by_source_delete_expr(delete_expr);
        let result = merge_insert_builder.execute(new_batches).await.unwrap();
        assert_eq!(result.num_deleted_rows, 5);
        assert_eq!(table.count_rows(None).await.unwrap(), 5);
    }

    #[tokio::test]
    async fn test_merge_insert_delete_expr_on_float32() {
        use crate::expr::{col, lit};

        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(("id", Int32, [0, 1, 2]), ("c", Float32, [0.1, 0.3, 0.9]));
        let table = conn
            .create_table("t", batch.unwrap())
            .execute()
            .await
            .unwrap();

        let source = record_batch!(("id", Int32, [0]), ("c", Float32, [0.1])).unwrap();
        let mut merge_insert_builder = table.merge_insert(&["id"]);
        merge_insert_builder.when_not_matched_by_source_delete_expr(col("c").gt(lit(0.3)));
        let result = merge_insert_builder.execute(source).await.unwrap();
        assert_eq!(result.num_deleted_rows, 1);
    }

    #[tokio::test]
    async fn test_merge_insert_delete_expr_on_timestamps() {
        use datafusion_common::ScalarValue;
        use datafusion_expr::{col, lit};

        let batch = |ids: Vec<i32>, seconds: Vec<i64>| {
            let columns: [(&str, arrow_array::ArrayRef); 2] = [
                ("id", Arc::new(Int32Array::from(ids))),
                ("ts", Arc::new(TimestampSecondArray::from(seconds))),
            ];
            RecordBatch::try_from_iter(columns).unwrap()
        };
        let conn = connect("memory://").execute().await.unwrap();
        for (name, column) in [("plain", "ts"), ("qualified", "target.ts")] {
            let target = batch(vec![1, 2, 3], vec![9, 10, 11]);
            let table = conn.create_table(name, target).execute().await.unwrap();
            let value = lit(ScalarValue::TimestampMillisecond(Some(10_500), None));
            for (filter, deleted) in [
                (col(column).eq(value.clone()), 0),
                // The row id is not in the schema of the table.
                (
                    col(column)
                        .eq(value.clone())
                        .and(col("_rowid").gt_eq(lit(0_u64))),
                    0,
                ),
                (col(column).lt(value), 2),
            ] {
                let mut merge = table.merge_insert(&["id"]);
                merge.when_not_matched_by_source_delete_expr(filter);
                let result = merge.execute(batch(vec![0], vec![0])).await.unwrap();
                assert_eq!(result.num_deleted_rows, deleted, "{name}");
            }
        }
    }

    #[tokio::test]
    async fn delete_expr_keeps_coercion_when_sibling_predicate_cannot_resolve() {
        use datafusion_expr::{col, lit};
        use std::ops::Not;

        let conn = connect("memory://").execute().await.unwrap();
        let target = record_batch!(
            ("id", Int32, [0, 1, 2]),
            ("c", Float32, [0.3, 0.3, 0.9]),
            ("d", Int32, [1, 1, 1])
        )
        .unwrap();
        let source =
            record_batch!(("id", Int32, [9]), ("c", Float32, [0.0]), ("d", Int32, [0])).unwrap();

        for (name, expr) in [
            ("and", col("c").gt(lit(0.3_f64)).and(col("d").eq(lit("1")))),
            ("or", col("c").gt(lit(0.3_f64)).or(col("d").eq(lit(99)))),
            ("not", col("c").gt(lit(0.3_f64)).not()),
            ("is_true", col("c").gt(lit(0.3_f64)).is_true()),
            ("is_false", col("c").lt_eq(lit(0.3_f64)).is_false()),
        ] {
            let table = conn
                .create_table(format!("mixed_delete_{name}"), target.clone())
                .execute()
                .await
                .unwrap();
            let mut merge = table.merge_insert(&["id"]);
            merge.when_not_matched_by_source_delete_expr(expr);
            let result = merge.execute(source.clone()).await.unwrap();
            let expected = if name == "not" { 2 } else { 1 };
            assert_eq!(result.num_deleted_rows, expected, "{name}");
        }
    }

    #[tokio::test]
    async fn delete_expr_resolves_user_column_named_like_placeholder() {
        use datafusion_expr::{col, lit};

        let conn = connect("memory://").execute().await.unwrap();
        let target = record_batch!(
            ("id", Int32, [0, 1, 2]),
            ("__lancedb_merge_col_0", Float32, [0.1, 0.3, 0.9])
        )
        .unwrap();
        let table = conn
            .create_table("placeholder_name", target)
            .execute()
            .await
            .unwrap();
        let source = record_batch!(
            ("id", Int32, [9]),
            ("__lancedb_merge_col_0", Float32, [0.0])
        )
        .unwrap();
        let mut merge = table.merge_insert(&["id"]);
        merge.when_not_matched_by_source_delete_expr(col("__lancedb_merge_col_0").gt(lit(0.3_f64)));
        let result = merge.execute(source).await.unwrap();
        assert_eq!(result.num_deleted_rows, 1);
    }

    #[tokio::test]
    async fn delete_expr_resolves_unqualified_column_against_target_schema() {
        use arrow_array::Float64Array;
        use datafusion_expr::{col, lit};

        let conn = connect("memory://").execute().await.unwrap();
        let target =
            record_batch!(("id", Int32, [0, 1, 2]), ("c", Float32, [0.1, 0.3, 0.9])).unwrap();
        let table = conn
            .create_table("target_float32", target)
            .execute()
            .await
            .unwrap();
        let source_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("c", DataType::Float64, false),
        ]));
        let source = RecordBatch::try_new(
            source_schema,
            vec![
                Arc::new(Int32Array::from(vec![9])),
                Arc::new(Float64Array::from(vec![0.0])),
            ],
        )
        .unwrap();
        let mut merge = table.merge_insert(&["id"]);
        merge.when_not_matched_by_source_delete_expr(col("c").gt(lit(0.3_f64)));
        let result = merge.execute(source).await.unwrap();
        assert_eq!(result.num_deleted_rows, 1);
    }

    #[tokio::test]
    async fn delete_expr_keeps_exact_int64_comparison() {
        use arrow_array::Int64Array;
        use datafusion_expr::{col, lit};

        let conn = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("c", DataType::Int64, false),
        ]));
        let target = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int64Array::from(vec![
                    9_007_199_254_740_992_i64,
                    9_007_199_254_740_993_i64,
                ])),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("int64_delete", target)
            .execute()
            .await
            .unwrap();

        let source = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![3])),
                Arc::new(Int64Array::from(vec![0_i64])),
            ],
        )
        .unwrap();
        let mut merge = table.merge_insert(&["id"]);
        merge.when_not_matched_by_source_delete_expr(lit(9_007_199_254_740_992_f64).eq(col("c")));
        let result = merge.execute(source).await.unwrap();
        assert_eq!(result.num_deleted_rows, 1);
        assert_eq!(table.count_rows(None).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn merge_expr_keeps_resolver_rewrites() {
        use datafusion_expr::{BinaryExpr, Expr, Operator, col, lit, when};

        let conn = connect("memory://").execute().await.unwrap();
        let target =
            record_batch!(("id", Int32, [0, 1, 2]), ("c", Float32, [0.1, 0.3, 0.9])).unwrap();
        let source = record_batch!(("id", Int32, [0]), ("c", Float32, [0.1])).unwrap();

        let delete_cases: Vec<(&str, Expr, u64)> = vec![
            ("swapped", lit(0.3).lt(col("c")), 1),
            ("between", col("c").between(lit(0.0), lit(0.3)), 1),
            ("in_list", col("c").in_list(vec![lit(0.3)], false), 1),
            (
                "case",
                when(lit(0.3).eq(col("c")), lit(true))
                    .otherwise(lit(false))
                    .unwrap(),
                1,
            ),
            (
                "distinct",
                Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(col("c")),
                    Operator::IsNotDistinctFrom,
                    Box::new(lit(0.3)),
                )),
                1,
            ),
        ];
        for (name, expr, expected) in delete_cases {
            let table = conn
                .create_table(format!("rewrite_delete_{name}"), target.clone())
                .execute()
                .await
                .unwrap();
            let mut merge = table.merge_insert(&["id"]);
            merge.when_not_matched_by_source_delete_expr(expr);
            let result = merge.execute(source.clone()).await.unwrap();
            assert_eq!(result.num_deleted_rows, expected, "delete {name}");
        }

        let update_source =
            record_batch!(("id", Int32, [0, 1, 2]), ("c", Float32, [1.0, 2.0, 3.0])).unwrap();
        let update_cases: Vec<(&str, Expr, u64)> = vec![
            ("swapped", lit(0.3).lt(col("target.c")), 1),
            ("between", col("target.c").between(lit(0.0), lit(0.3)), 2),
            ("in_list", col("target.c").in_list(vec![lit(0.3)], false), 1),
            (
                "case",
                when(lit(0.3).eq(col("target.c")), lit(true))
                    .otherwise(lit(false))
                    .unwrap(),
                1,
            ),
            (
                "distinct",
                Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(col("target.c")),
                    Operator::IsNotDistinctFrom,
                    Box::new(lit(0.3)),
                )),
                1,
            ),
        ];
        for (name, expr, expected) in update_cases {
            let table = conn
                .create_table(format!("rewrite_update_{name}"), target.clone())
                .execute()
                .await
                .unwrap();
            let mut merge = table.merge_insert(&["id"]);
            merge.when_matched_update_all_expr(expr);
            let result = merge.execute(update_source.clone()).await.unwrap();
            assert_eq!(result.num_updated_rows, expected, "update {name}");
        }
    }

    #[tokio::test]
    async fn test_merge_insert_update_expr_on_float32() {
        use datafusion_expr::{col, lit};

        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(("id", Int32, [0, 1, 2]), ("c", Float32, [0.1, 0.3, 0.9]));
        let table = conn
            .create_table("t", batch.unwrap())
            .execute()
            .await
            .unwrap();

        let source =
            record_batch!(("id", Int32, [0, 1, 2]), ("c", Float32, [1.0, 2.0, 3.0])).unwrap();

        // SQL resolves the literal to Float32, so a stored 0.3 is not > 0.3.
        let mut sql_merge = table.merge_insert(&["id"]);
        sql_merge.when_matched_update_all(Some("target.c > 0.3".to_string()));
        assert_eq!(
            sql_merge
                .execute(source.clone())
                .await
                .unwrap()
                .num_updated_rows,
            1
        );

        let batch = record_batch!(("id", Int32, [0, 1, 2]), ("c", Float32, [0.1, 0.3, 0.9]));
        let table = conn
            .create_table("t_expr", batch.unwrap())
            .execute()
            .await
            .unwrap();
        let mut merge_insert_builder = table.merge_insert(&["id"]);
        merge_insert_builder.when_matched_update_all_expr(col("target.c").gt(lit(0.3)));
        let result = merge_insert_builder.execute(source.clone()).await.unwrap();
        assert_eq!(result.num_updated_rows, 1);

        let batch = record_batch!(("id", Int32, [0, 1, 2]), ("c", Float32, [0.1, 0.3, 0.9]));
        let table = conn
            .create_table("t_source_expr", batch.unwrap())
            .execute()
            .await
            .unwrap();
        let source =
            record_batch!(("id", Int32, [0, 1, 2]), ("c", Float32, [0.1, 0.3, 0.9])).unwrap();
        let mut sql_merge = table.merge_insert(&["id"]);
        sql_merge.when_matched_update_all(Some("source.c > 0.3".to_string()));
        assert_eq!(
            sql_merge
                .execute(source.clone())
                .await
                .unwrap()
                .num_updated_rows,
            1
        );

        let batch = record_batch!(("id", Int32, [0, 1, 2]), ("c", Float32, [0.1, 0.3, 0.9]));
        let table = conn
            .create_table("t_source_expr2", batch.unwrap())
            .execute()
            .await
            .unwrap();
        let mut merge_insert_builder = table.merge_insert(&["id"]);
        merge_insert_builder.when_matched_update_all_expr(col("source.c").gt(lit(0.3)));
        let result = merge_insert_builder.execute(source).await.unwrap();
        assert_eq!(result.num_updated_rows, 1);
    }

    fn backtick_merge_batch(quoted: f64, plain: i32, value: i32) -> RecordBatch {
        use arrow_array::{ArrayRef, Float64Array};

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("`c`", DataType::Float64, false),
            Field::new("c", DataType::Int32, false),
            Field::new("v", DataType::Int32, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Float64Array::from(vec![quoted])) as ArrayRef,
                Arc::new(Int32Array::from(vec![plain])),
                Arc::new(Int32Array::from(vec![value])),
            ],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn merge_update_expr_resolves_literal_backtick_field_names() {
        use datafusion_common::Column;
        use datafusion_expr::{Expr, lit};
        use futures::TryStreamExt;

        let conn = connect("memory://").execute().await.unwrap();
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("`c`", DataType::Float64, false),
            Field::new("c", DataType::Int32, false),
            Field::new("v", DataType::Int32, false),
        ]);
        let resolved = super::resolve_merge_filter_expr(
            &Expr::Column(Column::new(Some("target"), "`c`")).gt(lit(0.3_f64)),
            &schema,
            &schema,
            false,
        )
        .unwrap();
        assert!(
            format!("{resolved:?}").contains("Float64(0.3)"),
            "literal backtick field must keep the Float64 threshold: {resolved:?}"
        );

        for indexed in [false, true] {
            for relation in ["target", "source"] {
                let table_name = format!("backtick_{relation}_{indexed}");
                let table = conn
                    .create_table(&table_name, backtick_merge_batch(0.2, 1, 10))
                    .execute()
                    .await
                    .unwrap();
                if indexed {
                    table
                        .create_index(&["id"], crate::index::Index::BTree(Default::default()))
                        .execute()
                        .await
                        .unwrap();
                }

                let source = backtick_merge_batch(0.2, 1, 20);
                let mut merge = table.merge_insert(&["id"]);
                if !indexed {
                    merge.use_index(false);
                }
                merge.when_matched_update_all_expr(
                    Expr::Column(Column::new(Some(relation), "`c`")).gt(lit(0.3_f64)),
                );
                match merge.execute(source).await {
                    Ok(result) => assert_eq!(
                        result.num_updated_rows, 0,
                        "indexed={indexed} relation={relation}"
                    ),
                    Err(error) => {
                        // Full-scan target conditions take columns through a
                        // field-path projection. A missing column must still
                        // leave the stored row unchanged.
                        assert!(
                            !indexed && relation == "target",
                            "indexed={indexed} relation={relation}: {error}"
                        );
                    }
                }

                let batches = table
                    .query()
                    .execute()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                let values = batches[0]
                    .column(3)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                assert_eq!(values.value(0), 10, "indexed={indexed} relation={relation}");
            }
        }
    }

    #[tokio::test]
    async fn merge_update_expr_resolves_source_against_cast_schema() {
        use arrow_array::{ArrayRef, Float32Array, Float64Array};
        use datafusion_expr::{col, lit};
        use futures::TryStreamExt;
        use lance_arrow::json::JsonArray;

        let conn = connect("memory://").execute().await.unwrap();
        let payload = lance_arrow::json::json_field("payload", true);
        let target_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("c", DataType::Float64, false),
            payload.clone(),
            Field::new("v", DataType::Int32, false),
        ]));
        let target = RecordBatch::try_new(
            target_schema,
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Float64Array::from(vec![0.3])),
                Arc::new(
                    JsonArray::try_from_iter([Some(r#"{"a":1}"#)])
                        .unwrap()
                        .into_inner(),
                ) as ArrayRef,
                Arc::new(Int32Array::from(vec![10])),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("json_cast_source", target)
            .execute()
            .await
            .unwrap();

        let source_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("c", DataType::Float32, false),
            Field::new("payload", DataType::Utf8, true),
            Field::new("v", DataType::Int32, false),
        ]));
        let source = RecordBatch::try_new(
            source_schema,
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Float32Array::from(vec![0.3])),
                Arc::new(arrow_array::StringArray::from(vec![r#"{"a":1}"#])),
                Arc::new(Int32Array::from(vec![20])),
            ],
        )
        .unwrap();

        for streaming in [false, true] {
            let table = conn.open_table("json_cast_source").execute().await.unwrap();
            let mut merge = table.merge_insert(&["id"]);
            if streaming {
                merge.source_collect_threshold_bytes(0);
            }
            merge.when_matched_update_all_expr(col("source.c").lt_eq(lit(0.3_f64)));
            let result = merge.execute(source.clone()).await.unwrap();
            assert_eq!(result.num_updated_rows, 0, "streaming={streaming}");
        }

        let batches = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let values = batches[0]
            .column_by_name("v")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(values.value(0), 10);
    }

    fn nested_merge_batch(id: i32, c: i32, nested_c: f64, value: i32) -> RecordBatch {
        use arrow_array::{Array, ArrayRef, Float64Array, StructArray};

        let nested = StructArray::from(vec![(
            Arc::new(Field::new("c", DataType::Float64, false)),
            Arc::new(Float64Array::from(vec![nested_c])) as ArrayRef,
        )]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
            Field::new("s", nested.data_type().clone(), false),
            Field::new("v", DataType::Int32, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![id])),
                Arc::new(Int32Array::from(vec![c])),
                Arc::new(nested),
                Arc::new(Int32Array::from(vec![value])),
            ],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn test_merge_insert_update_expr_on_nested_struct_field() {
        use datafusion_expr::{col, lit};

        let conn = connect("memory://").execute().await.unwrap();
        for (relation, table_name) in [("target", "nested_target"), ("source", "nested_source")] {
            let table = conn
                .create_table(table_name, nested_merge_batch(1, 99, 0.2, 10))
                .execute()
                .await
                .unwrap();
            table
                .create_index(&["id"], crate::index::Index::BTree(Default::default()))
                .execute()
                .await
                .unwrap();

            let source = nested_merge_batch(1, 99, 0.2, 20);
            let sql = format!("{relation}.s.c > 0.3");
            let mut sql_merge = table.merge_insert(&["id"]);
            sql_merge.when_matched_update_all(Some(sql));
            assert_eq!(
                sql_merge
                    .execute(source.clone())
                    .await
                    .unwrap()
                    .num_updated_rows,
                0,
                "{relation} SQL nested predicate"
            );

            let table = conn
                .create_table(
                    format!("{table_name}_expr"),
                    nested_merge_batch(1, 99, 0.2, 10),
                )
                .execute()
                .await
                .unwrap();
            table
                .create_index(&["id"], crate::index::Index::BTree(Default::default()))
                .execute()
                .await
                .unwrap();
            let mut merge_insert_builder = table.merge_insert(&["id"]);
            merge_insert_builder
                .when_matched_update_all_expr(col(format!("{relation}.s.c")).gt(lit(0.3_f64)));
            let result = merge_insert_builder.execute(source).await.unwrap();
            assert_eq!(
                result.num_updated_rows, 0,
                "{relation}.s.c expression nested predicate"
            );
        }
    }

    #[tokio::test]
    async fn test_merge_insert_update_expr_rejects_ambiguous_unqualified_column() {
        use datafusion_expr::col;
        use futures::TryStreamExt;

        let conn = connect("memory://").execute().await.unwrap();
        for indexed in [false, true] {
            let table_name = if indexed {
                "ambiguous_indexed"
            } else {
                "ambiguous_unindexed"
            };
            let target = record_batch!(("id", Int32, [1]), ("c", Int32, [10])).unwrap();
            let table = conn
                .create_table(table_name, target)
                .execute()
                .await
                .unwrap();
            if indexed {
                table
                    .create_index(&["id"], crate::index::Index::BTree(Default::default()))
                    .execute()
                    .await
                    .unwrap();
            }

            let source = record_batch!(("id", Int32, [1]), ("c", Int32, [20])).unwrap();
            let mut merge = table.merge_insert(&["id"]);
            merge.when_matched_update_all_expr(col("target.c").eq(col("c")));
            let error = merge
                .execute(source)
                .await
                .expect_err("ambiguous unqualified c must be rejected");
            assert!(
                error.to_string().to_lowercase().contains("ambiguous"),
                "indexed={indexed}: {error}"
            );

            let batches = table
                .query()
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let values = batches[0]
                .column_by_name("c")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert_eq!(values.value(0), 10, "indexed={indexed} must not overwrite");
        }
    }

    fn nested_ambiguity_batch(id: i32, nested_c: i32, value: i32) -> RecordBatch {
        use arrow_array::{Array, ArrayRef, StructArray};

        let nested = StructArray::from(vec![(
            Arc::new(Field::new("c", DataType::Int32, false)),
            Arc::new(Int32Array::from(vec![nested_c])) as ArrayRef,
        )]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("s", nested.data_type().clone(), false),
            Field::new("v", DataType::Int32, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![id])),
                Arc::new(nested),
                Arc::new(Int32Array::from(vec![value])),
            ],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn test_merge_insert_update_expr_rejects_ambiguous_nested_field() {
        use datafusion_expr::col;
        use datafusion_functions::core::expr_fn::get_field;
        use futures::TryStreamExt;

        let conn = connect("memory://").execute().await.unwrap();
        for indexed in [false, true] {
            let table_name = if indexed {
                "ambiguous_nested_indexed"
            } else {
                "ambiguous_nested_unindexed"
            };
            let table = conn
                .create_table(table_name, nested_ambiguity_batch(1, 10, 1))
                .execute()
                .await
                .unwrap();
            if indexed {
                table
                    .create_index(&["id"], crate::index::Index::BTree(Default::default()))
                    .execute()
                    .await
                    .unwrap();
            }

            let source = nested_ambiguity_batch(1, 10, 2);
            let mut merge = table.merge_insert(&["id"]);
            merge.when_matched_update_all_expr(col("target.s.c").eq(get_field(col("s"), "c")));
            let error = merge
                .execute(source)
                .await
                .expect_err("ambiguous nested s must be rejected");
            assert!(
                error.to_string().to_lowercase().contains("ambiguous"),
                "indexed={indexed}: {error}"
            );

            let batches = table
                .query()
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let values = batches[0]
                .column_by_name("v")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert_eq!(values.value(0), 1, "indexed={indexed} must not overwrite");
        }
    }

    #[test]
    fn merge_filter_resolve_keeps_nested_and_unknown_column_literals() {
        use datafusion_common::ScalarValue;
        use datafusion_expr::{Expr, col, lit};

        let nested = Field::new(
            "s",
            DataType::Struct(vec![Field::new("c", DataType::Float64, false)].into()),
            false,
        );
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
            nested,
        ]);

        for expr in [
            col("target.s.c").gt(lit(0.3_f64)),
            col("source.s.c").gt(lit(0.3_f64)),
            col("s.c").gt(lit(0.3_f64)),
            col("other.c").gt(lit(0.3_f64)),
        ] {
            let resolved =
                super::resolve_merge_filter_expr(&expr, &schema, &schema, false).unwrap();
            let Expr::BinaryExpr(binary) = &resolved else {
                panic!("expected comparison, got {resolved:?}");
            };
            assert_eq!(
                binary.right.as_ref(),
                &lit(ScalarValue::Float64(Some(0.3))),
                "{resolved:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_merge_insert_fixed_size_list_above_u32_child_count() {
        // Arrow's FixedSizeList take kernel uses u32 child indices. Previously,
        // delete-by-source materialized the target payload in a full outer join,
        // causing the final list below to overflow those indices and panic.
        // A Null child keeps this boundary test small in memory.
        const LIST_SIZE: i32 = 65_536;
        const ROW_COUNT: usize = (u32::MAX as usize / LIST_SIZE as usize) + 1;
        const BATCH_SIZE: usize = 8_192;

        let item = Arc::new(Field::new("item", DataType::Null, true));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt32, false),
            Field::new(
                "vector",
                DataType::FixedSizeList(item.clone(), LIST_SIZE),
                false,
            ),
        ]));
        let batch = |start: usize, len: usize| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(UInt32Array::from_iter_values(
                        start as u32..(start + len) as u32,
                    )),
                    Arc::new(FixedSizeListArray::new(
                        item.clone(),
                        LIST_SIZE,
                        Arc::new(NullArray::new(len * LIST_SIZE as usize)),
                        None,
                    )),
                ],
            )
            .unwrap()
        };

        let target_batches = (0..ROW_COUNT)
            .step_by(BATCH_SIZE)
            .map(|start| {
                let len = (ROW_COUNT - start).min(BATCH_SIZE);
                Ok(batch(start, len))
            })
            .collect::<Vec<_>>();
        let target_data: Box<dyn RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(target_batches, schema.clone()));
        let conn = connect("memory://").execute().await.unwrap();
        let table = conn
            .create_table("fixed_size_list_overflow", target_data)
            .execute()
            .await
            .unwrap();

        let source = batch(ROW_COUNT - 1, 1);
        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_by_source_delete(None);
        let result = merge
            .execute(Box::new(RecordBatchIterator::new([Ok(source)], schema)))
            .await
            .unwrap();

        assert_eq!(result.num_updated_rows, 1);
        assert_eq!(result.num_deleted_rows, (ROW_COUNT - 1) as u64);
        assert_eq!(table.count_rows(None).await.unwrap(), 1);
    }

    fn reader(batch: RecordBatch) -> Box<dyn RecordBatchReader + Send> {
        let schema = batch.schema();
        Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema))
    }

    /// Inserting rows through a merge is an append: the new rows' Function
    /// outputs come from the next refresh, so a binding does not refuse it.
    #[tokio::test]
    async fn merge_insert_only_is_allowed_on_a_function_table() {
        let table = crate::table::computed_columns::test_support::bound_table_from(
            arrow_array::record_batch!(
                ("id", Int32, [1]),
                ("note", Utf8, ["n"]),
                ("title", Utf8, ["a"]),
                ("body", Utf8, ["b"]),
                ("search_text", Utf8, ["a b"]),
                ("search_token_count", Int64, [2])
            )
            .unwrap(),
        )
        .await;
        let mut merge = table.merge_insert(&["id"]);
        merge.when_not_matched_insert_all();
        let result = merge
            .execute(reader(
                arrow_array::record_batch!(
                    ("id", Int32, [2]),
                    ("note", Utf8, ["m"]),
                    ("title", Utf8, ["c"]),
                    ("body", Utf8, ["d"])
                )
                .unwrap(),
            ))
            .await
            .unwrap();
        assert_eq!(result.num_inserted_rows, 1);
        assert_eq!(table.count_rows(None).await.unwrap(), 2);
    }

    /// A matched row takes every non-key source column. Function inputs are
    /// writable and become stale for the next refresh; computed outputs stay
    /// protected, and a mixed input/output source is rejected before commit.
    #[tokio::test]
    async fn merge_update_allows_function_inputs_but_protects_outputs() {
        let table = crate::table::computed_columns::test_support::bound_table_from(
            arrow_array::record_batch!(
                ("id", Int32, [1]),
                ("note", Utf8, ["n"]),
                ("title", Utf8, ["a"]),
                ("body", Utf8, ["b"]),
                ("search_text", Utf8, ["a b"]),
                ("search_token_count", Int64, [2])
            )
            .unwrap(),
        )
        .await;
        let mut merge = table.merge_insert(&["id"]);
        merge.when_matched_update_all(None);
        let result = merge
            .execute(reader(
                arrow_array::record_batch!(("id", Int32, [1]), ("note", Utf8, ["m"])).unwrap(),
            ))
            .await
            .unwrap();
        assert_eq!(result.num_updated_rows, 1);

        let mut merge = table.merge_insert(&["id"]);
        merge.when_matched_update_all(None);
        let result = merge
            .execute(reader(
                arrow_array::record_batch!(("id", Int32, [1]), ("title", Utf8, ["z"])).unwrap(),
            ))
            .await
            .unwrap();
        assert_eq!(result.num_updated_rows, 1);
        assert_eq!(
            table
                .count_rows(Some("title = 'z' AND search_text = 'a b'".into()))
                .await
                .unwrap(),
            1
        );

        let version = table.version().await.unwrap();
        for source in [
            arrow_array::record_batch!(("id", Int32, [1]), ("search_text", Utf8, ["uncomputed"]))
                .unwrap(),
            arrow_array::record_batch!(
                ("id", Int32, [1]),
                ("title", Utf8, ["must not commit"]),
                ("search_text", Utf8, ["uncomputed"])
            )
            .unwrap(),
        ] {
            let mut merge = table.merge_insert(&["id"]);
            merge.when_matched_update_all(None);
            let err = merge.execute(reader(source)).await.unwrap_err();
            assert!(
                matches!(&err, crate::Error::InvalidInput { message }
                    if message.contains("is computed")
                        && message.contains("cannot be written directly")),
                "{err:?}"
            );
            assert_eq!(table.version().await.unwrap(), version);
            assert_eq!(
                table.count_rows(Some("title = 'z'".into())).await.unwrap(),
                1
            );
        }
    }

    #[tokio::test]
    async fn connection_source_collect_threshold_defaults_and_propagates() {
        assert_eq!(
            super::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
            64 * 1024 * 1024
        );

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

        let default_conn = connect(uri).execute().await.unwrap();
        assert_eq!(
            default_conn.source_collect_threshold_bytes(),
            64 * 1024 * 1024
        );
        let default_table = default_conn
            .create_empty_table("default_tbl", schema.clone())
            .execute()
            .await
            .unwrap();
        assert_eq!(
            default_table.source_collect_threshold_bytes(),
            64 * 1024 * 1024
        );
        assert_eq!(
            default_table
                .merge_insert(&["id"])
                .source_collect_threshold_bytes,
            64 * 1024 * 1024
        );

        let custom_conn = connect(uri)
            .source_collect_threshold_bytes(1024)
            .execute()
            .await
            .unwrap();
        assert_eq!(custom_conn.source_collect_threshold_bytes(), 1024);

        let created = custom_conn
            .create_empty_table("custom_tbl", schema)
            .execute()
            .await
            .unwrap();
        assert_eq!(created.source_collect_threshold_bytes(), 1024);
        assert_eq!(
            created.merge_insert(&["id"]).source_collect_threshold_bytes,
            1024
        );

        let opened = custom_conn
            .open_table("custom_tbl")
            .execute()
            .await
            .unwrap();
        assert_eq!(opened.source_collect_threshold_bytes(), 1024);
        assert_eq!(
            opened.merge_insert(&["id"]).source_collect_threshold_bytes,
            1024
        );

        let branched = opened.create_branch("exp", 1).await.unwrap();
        assert_eq!(branched.source_collect_threshold_bytes(), 1024);
        let checked_out = opened.checkout_branch("exp", None).await.unwrap();
        assert_eq!(checked_out.source_collect_threshold_bytes(), 1024);

        let mut builder = opened.merge_insert(&["id"]);
        builder.source_collect_threshold_bytes(256);
        assert_eq!(builder.source_collect_threshold_bytes, 256);
    }

    #[tokio::test]
    async fn prepare_merge_source_spill_reports_inexact_prefix_statistics_and_replays_all_batches()
    {
        use futures::TryStreamExt;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let b1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1, 2]))])
            .unwrap();
        let b2 = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![3, 4, 5]))],
        )
        .unwrap();
        let b3 = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![6, 7, 8, 9]))],
        )
        .unwrap();

        let threshold = b1.get_array_memory_size();
        let reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            vec![Ok(b1), Ok(b2), Ok(b3)],
            schema.clone(),
        ));
        let prepared = super::prepare_merge_source(Box::new(reader), threshold)
            .await
            .unwrap();

        let super::PreparedMergeSource::Stream(stream) = prepared else {
            panic!("expected PreparedMergeSource::Stream");
        };

        assert_eq!(stream.schema(), schema);
        let batches: Vec<_> = stream.try_collect().await.unwrap();
        let ids: Vec<i32> = batches
            .iter()
            .flat_map(|batch| {
                batch["id"]
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(ids, vec![1, 2, 3, 4, 5, 6, 7, 8, 9]);
    }

    #[rstest::rstest]
    #[case(true)]
    #[case(false)]
    #[tokio::test]
    async fn spill_merge_insert_succeeds_with_native_conflict_retries_enabled_and_disabled(
        #[case] native_conflict_retries_enabled: bool,
    ) {
        use futures::TryStreamExt;
        use lance::dataset::{MergeInsertBuilder as LanceMergeInsertBuilder, WhenMatched};

        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Int32, false),
        ]));
        let initial = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![10, 20])),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("spill_modes", initial)
            .execute()
            .await
            .unwrap();
        let native = table.as_native().unwrap();
        let dataset = native.dataset.get().await.unwrap();

        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![2, 3])),
                Arc::new(Int32Array::from(vec![200, 300])),
            ],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![4])),
                Arc::new(Int32Array::from(vec![400])),
            ],
        )
        .unwrap();
        let reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            vec![Ok(b1), Ok(b2)],
            schema.clone(),
        ));

        let prepared = super::prepare_merge_source(Box::new(reader), 1)
            .await
            .unwrap();
        assert!(matches!(prepared, super::PreparedMergeSource::Stream(_)));

        let mut builder =
            LanceMergeInsertBuilder::try_new(dataset, vec!["id".to_string()]).unwrap();
        builder
            .when_matched(WhenMatched::UpdateAll)
            .when_not_matched(lance::dataset::WhenNotMatched::InsertAll);
        if !native_conflict_retries_enabled {
            builder.conflict_retries(0);
        }
        let job = builder.try_build().unwrap();

        let (new_dataset, stats) =
            super::execute_prepared_merge_source(job, prepared, native_conflict_retries_enabled)
                .await
                .unwrap();
        assert_eq!(stats.num_updated_rows, 1);
        assert_eq!(stats.num_inserted_rows, 2);
        native.dataset.update(new_dataset.as_ref().clone());

        let rows: Vec<_> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let total_rows: usize = rows.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 4);
    }

    #[tokio::test]
    async fn merge_insert_spill_respects_retries_zero_without_disabling_native_execution() {
        use futures::TryStreamExt;

        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .source_collect_threshold_bytes(1)
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Int32, false),
        ]));
        let initial = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![10])),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("spill_retries_zero", initial)
            .execute()
            .await
            .unwrap();

        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![100, 200])),
            ],
        )
        .unwrap();
        let reader: Box<dyn RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![Ok(b1)], schema));

        let mut merge = table.merge_insert(&["id"]);
        merge
            .retries(0)
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let result = merge.execute(reader).await.unwrap();
        assert_eq!(result.num_updated_rows, 1);
        assert_eq!(result.num_inserted_rows, 1);

        let rows: Vec<_> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let total_rows: usize = rows.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 2);
    }

    #[tokio::test]
    async fn merge_cast_provider_casts_on_every_scan_and_preserves_stats_and_schema() {
        use datafusion::execution::context::SessionContext;
        use datafusion_catalog::TableProvider;
        use datafusion_common::stats::Precision;
        use datafusion_physical_plan::statistics::{StatisticsArgs, StatisticsContext};
        use futures::TryStreamExt;

        let table_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            lance_arrow::json::json_field("payload", true),
        ]));
        let source_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("payload", DataType::Utf8, true),
        ]));

        let b1 = RecordBatch::try_new(
            source_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![r#"{"a":1}"#, r#"{"a":2}"#])),
            ],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(
            source_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![3])),
                Arc::new(StringArray::from(vec![r#"{"a":3}"#])),
            ],
        )
        .unwrap();

        let ctx = SessionContext::new();

        let rescannable = Arc::new(
            crate::table::datafusion::scannable_exec::ScannableProvider::new(Box::new(vec![
                b1.clone(),
                b2.clone(),
            ])),
        );
        let cast_provider =
            super::MergeCastProvider::try_new(rescannable, table_schema.clone()).unwrap();
        assert!(lance_arrow::json::is_arrow_json_field(
            cast_provider.schema().field_with_name("payload").unwrap()
        ));
        for _ in 0..2 {
            let plan = cast_provider
                .scan(&ctx.state(), None, &[], None)
                .await
                .unwrap();
            assert_eq!(plan.schema(), cast_provider.schema());
            let stats = StatisticsContext::new()
                .compute(&*plan, &StatisticsArgs::new())
                .unwrap();
            assert_eq!(stats.num_rows, Precision::Exact(3));
            let rows: Vec<_> = plan
                .execute(0, ctx.task_ctx())
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let total: usize = rows.iter().map(|b| b.num_rows()).sum();
            assert_eq!(total, 3);
        }

        let reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            vec![Ok(b1.clone()), Ok(b2.clone())],
            source_schema.clone(),
        ));
        let threshold = b1.get_array_memory_size().saturating_sub(1);
        let prepared = super::prepare_merge_source(Box::new(reader), threshold)
            .await
            .unwrap();
        let prepared =
            super::wrap_prepared_source_with_cast(prepared, table_schema.clone()).unwrap();
        let super::PreparedMergeSource::Stream(stream) = prepared else {
            panic!("expected PreparedMergeSource::Stream");
        };
        assert!(lance_arrow::json::is_arrow_json_field(
            stream.schema().field_with_name("payload").unwrap()
        ));
        let rows: Vec<_> = stream.try_collect().await.unwrap();
        let total: usize = rows.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, 3);

        let empty_reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            Vec::<std::result::Result<RecordBatch, arrow_schema::ArrowError>>::new(),
            source_schema,
        ));
        let empty_prepared = super::prepare_merge_source(Box::new(empty_reader), 1024)
            .await
            .unwrap();
        let empty_prepared =
            super::wrap_prepared_source_with_cast(empty_prepared, table_schema).unwrap();
        let super::PreparedMergeSource::Provider(empty_provider) = empty_prepared else {
            panic!("expected PreparedMergeSource::Provider");
        };
        let empty_plan = empty_provider
            .scan(&ctx.state(), None, &[], None)
            .await
            .unwrap();
        let empty_stats = StatisticsContext::new()
            .compute(&*empty_plan, &StatisticsArgs::new())
            .unwrap();
        assert_eq!(empty_stats.num_rows, Precision::Exact(0));
    }

    #[tokio::test]
    async fn merge_insert_json_and_blob_end_to_end_rescannable_and_spill() {
        use futures::TryStreamExt;

        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .source_collect_threshold_bytes(1)
            .execute()
            .await
            .unwrap();
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            lance_arrow::json::json_field("payload", true),
            crate::blob::blob("raw", true),
        ]));
        let table = conn
            .create_empty_table("json_blob_merge", table_schema)
            .execute()
            .await
            .unwrap();

        let source_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("payload", DataType::Utf8, true),
            Field::new("raw", DataType::LargeBinary, true),
        ]));

        let b1 = RecordBatch::try_new(
            source_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(StringArray::from(vec![r#"{"k":1}"#])),
                Arc::new(arrow_array::LargeBinaryArray::from(vec![Some(
                    b"hello".as_slice(),
                )])),
            ],
        )
        .unwrap();

        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let res = merge.execute(vec![b1]).await.unwrap();
        assert_eq!(res.num_inserted_rows, 1);

        let b2 = RecordBatch::try_new(
            source_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![r#"{"k":10}"#, r#"{"k":20}"#])),
                Arc::new(arrow_array::LargeBinaryArray::from(vec![
                    Some(b"updated".as_slice()),
                    Some(b"world".as_slice()),
                ])),
            ],
        )
        .unwrap();
        let reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            vec![Ok(b2)],
            source_schema.clone(),
        ));
        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let res = merge.execute(reader).await.unwrap();
        assert_eq!(res.num_updated_rows, 1);
        assert_eq!(res.num_inserted_rows, 1);

        let empty_reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            Vec::<std::result::Result<RecordBatch, arrow_schema::ArrowError>>::new(),
            source_schema,
        ));
        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let res = merge.execute(empty_reader).await.unwrap();
        assert_eq!(res.num_inserted_rows, 0);
        assert_eq!(res.num_updated_rows, 0);

        let rows: Vec<_> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let total: usize = rows.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, 2);
    }

    #[tokio::test]
    async fn gate5360_delete_missing_rescannable_reordered_source() {
        use futures::TryStreamExt;

        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let target_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Int32, false),
        ]));
        let initial = RecordBatch::try_new(
            target_schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![10, 20])),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("reordered_delete_missing", initial)
            .execute()
            .await
            .unwrap();

        let source_schema = Arc::new(Schema::new(vec![
            Field::new("val", DataType::Int32, false),
            Field::new("id", DataType::Int32, false),
        ]));
        let source = RecordBatch::try_new(
            source_schema,
            vec![
                Arc::new(Int32Array::from(vec![10])),
                Arc::new(Int32Array::from(vec![1])),
            ],
        )
        .unwrap();

        let mut merge = table.merge_insert(&["id"]);
        merge.when_not_matched_by_source_delete(None);
        let res = merge.execute(vec![source]).await.unwrap();
        assert_eq!(res.num_deleted_rows, 1);

        let rows: Vec<_> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let ids: Vec<i32> = rows
            .iter()
            .flat_map(|b| {
                b["id"]
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(ids, vec![1]);
        assert_eq!(table.count_rows(None).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn merge_insert_timeout_covers_slow_non_rescannable_source_preparation() {
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Int32, false),
        ]));
        let initial = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![10])),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("slow_prep_timeout", initial)
            .execute()
            .await
            .unwrap();
        let version_before = table.version().await.unwrap();

        let slow_schema = schema.clone();
        let stream: crate::arrow::SendableRecordBatchStream =
            Box::pin(crate::arrow::SimpleRecordBatchStream {
                schema: slow_schema.clone(),
                stream: futures::stream::once(async move {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    RecordBatch::try_new(
                        slow_schema,
                        vec![
                            Arc::new(Int32Array::from(vec![2])),
                            Arc::new(Int32Array::from(vec![20])),
                        ],
                    )
                    .map_err(crate::Error::from)
                }),
            });

        let start = Instant::now();
        let mut merge = table.merge_insert(&["id"]);
        merge
            .timeout(Duration::from_millis(80))
            .when_not_matched_insert_all();
        let err = merge.execute(stream).await.unwrap_err();
        let elapsed = start.elapsed();

        assert!(
            matches!(&err, crate::Error::Runtime { message } if message == "merge insert timed out"),
            "unexpected error: {err:?}"
        );
        assert!(
            elapsed < Duration::from_millis(350),
            "expected timeout during preparation, took {elapsed:?}"
        );
        assert_eq!(table.version().await.unwrap(), version_before);
        assert_eq!(table.count_rows(None).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn merge_insert_timeout_execution_receives_only_remaining_budget_after_preparation() {
        use futures::StreamExt;
        use std::time::{Duration, Instant};

        let budget = Duration::from_millis(180);
        let deadline = tokio::time::Instant::now() + budget;
        let prep_sleep = Duration::from_millis(100);
        super::run_with_deadline(Some(deadline), async move {
            tokio::time::sleep(prep_sleep).await;
            Ok::<_, crate::Error>(())
        })
        .await
        .unwrap();

        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            remaining < Duration::from_millis(120),
            "remaining budget {remaining:?} should reflect elapsed preparation time"
        );

        let exec_start = Instant::now();
        let err = super::run_with_deadline(Some(deadline), async {
            tokio::time::sleep(Duration::from_millis(150)).await;
            Ok::<_, crate::Error>(())
        })
        .await
        .unwrap_err();
        let exec_elapsed = exec_start.elapsed();
        assert!(
            matches!(&err, crate::Error::Runtime { message } if message == "merge insert timed out"),
            "unexpected error: {err:?}"
        );
        assert!(
            exec_elapsed < Duration::from_millis(130),
            "execution should only get remaining budget (~80ms), took {exec_elapsed:?}"
        );

        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .source_collect_threshold_bytes(1)
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Int32, false),
        ]));
        let initial = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![10])),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("spill_exec_timeout", initial)
            .execute()
            .await
            .unwrap();

        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![2])),
                Arc::new(Int32Array::from(vec![20])),
            ],
        )
        .unwrap();
        let slow_schema = schema.clone();
        let stream: crate::arrow::SendableRecordBatchStream =
            Box::pin(crate::arrow::SimpleRecordBatchStream {
                schema,
                stream: futures::stream::iter([Ok(b1)]).chain(futures::stream::once(async move {
                    tokio::time::sleep(Duration::from_millis(400)).await;
                    RecordBatch::try_new(
                        slow_schema,
                        vec![
                            Arc::new(Int32Array::from(vec![3])),
                            Arc::new(Int32Array::from(vec![30])),
                        ],
                    )
                    .map_err(crate::Error::from)
                })),
            });

        let start = Instant::now();
        let mut merge = table.merge_insert(&["id"]);
        merge
            .timeout(Duration::from_millis(100))
            .when_not_matched_insert_all();
        let err = merge.execute(stream).await.unwrap_err();
        let elapsed = start.elapsed();

        assert!(
            matches!(&err, crate::Error::Runtime { message } if message == "merge insert timed out"),
            "unexpected error: {err:?}"
        );
        assert!(
            elapsed < Duration::from_millis(350),
            "expected execution timeout from remaining budget, took {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn merge_insert_completes_within_configured_timeout() {
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Int32, false),
        ]));
        let initial = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![10])),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("within_timeout", initial)
            .execute()
            .await
            .unwrap();

        let source = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![100, 200])),
            ],
        )
        .unwrap();
        let reader: Box<dyn RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![Ok(source)], schema));

        let mut merge = table.merge_insert(&["id"]);
        merge
            .timeout(Duration::from_secs(5))
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let res = merge.execute(reader).await.unwrap();
        assert_eq!(res.num_updated_rows, 1);
        assert_eq!(res.num_inserted_rows, 1);
        assert_eq!(table.count_rows(None).await.unwrap(), 2);
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn gate5360_spill_honors_disk_quota() {
        struct EnvGuard {
            key: &'static str,
            prev: Option<std::ffi::OsString>,
        }
        impl Drop for EnvGuard {
            fn drop(&mut self) {
                // SAFETY: serialized via #[serial_test::serial]
                unsafe {
                    match &self.prev {
                        Some(v) => std::env::set_var(self.key, v),
                        None => std::env::remove_var(self.key),
                    }
                }
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .source_collect_threshold_bytes(1)
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("payload", DataType::LargeBinary, false),
        ]));
        let initial = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(arrow_array::LargeBinaryArray::from(vec![
                    b"a".as_slice(),
                    b"b".as_slice(),
                ])),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("spill_quota", initial)
            .execute()
            .await
            .unwrap();

        // Exceed both source_collect_threshold_bytes (1 byte) and Lance's 100 MiB
        // in-memory replay buffer so source replay must spill to Lance's disk manager.
        let chunk = vec![7u8; 2 * 1024 * 1024];
        let make_reader = || -> Box<dyn RecordBatchReader + Send> {
            let batches = (0..55).map(|i| {
                let id = if i == 0 { 1 } else { i + 2 };
                Ok(RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(Int32Array::from(vec![id])),
                        Arc::new(arrow_array::LargeBinaryArray::from(vec![chunk.as_slice()])),
                    ],
                )
                .unwrap())
            });
            Box::new(RecordBatchIterator::new(
                batches.collect::<Vec<_>>(),
                schema.clone(),
            ))
        };

        let prev = std::env::var_os("LANCE_MAX_TEMP_DIRECTORY_SIZE");
        unsafe {
            std::env::set_var("LANCE_MAX_TEMP_DIRECTORY_SIZE", "1");
        }
        let guard = EnvGuard {
            key: "LANCE_MAX_TEMP_DIRECTORY_SIZE",
            prev,
        };

        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let err = merge.execute(make_reader()).await.unwrap_err();
        let err_msg = err.to_string().to_lowercase();
        assert!(
            err_msg.contains("limit")
                || err_msg.contains("spill")
                || err_msg.contains("temp")
                || err_msg.contains("disk"),
            "expected spill-limit error, got: {err}"
        );
        drop(guard);

        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let res = merge.execute(make_reader()).await.unwrap();
        assert_eq!(res.num_updated_rows, 1);
        assert_eq!(res.num_inserted_rows, 54);
        assert_eq!(table.count_rows(None).await.unwrap(), 56);
    }

    #[tokio::test]
    async fn merge_insert_duration_max_timeout_does_not_panic() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Int32, false),
        ]));
        let initial = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![10])),
            ],
        )
        .unwrap();
        let table = conn.create_table("items", initial).execute().await.unwrap();

        let incoming = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![100, 200])),
            ],
        )
        .unwrap();
        let mut builder = table.merge_insert(&["id"]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all()
            .timeout(std::time::Duration::MAX);
        let result = builder.execute(incoming).await.unwrap();

        assert_eq!(result.num_updated_rows, 1);
        assert_eq!(result.num_inserted_rows, 1);
        assert_eq!(table.count_rows(None).await.unwrap(), 2);
    }

    async fn upsert_fixture(dir: &tempfile::TempDir) -> (crate::Table, RecordBatch) {
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let initial = record_batch!(("id", Int32, [1, 2]), ("val", Int32, [10, 20])).unwrap();
        let table = conn.create_table("items", initial).execute().await.unwrap();
        let incoming = record_batch!(("id", Int32, [2, 3]), ("val", Int32, [200, 300])).unwrap();
        (table, incoming)
    }

    fn upsert(table: &crate::Table) -> super::MergeInsertBuilder {
        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        merge
    }

    #[tokio::test]
    async fn merge_insert_reserves_from_the_callers_memory_pool() {
        const LIMIT: usize = 64 * 1024 * 1024;
        let dir = tempfile::tempdir().unwrap();
        let (table, incoming) = upsert_fixture(&dir).await;
        let version = table.version().await.unwrap();
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(LIMIT, 1.0)
            .build_arc()
            .unwrap();
        let mut merge = upsert(&table);
        merge.runtime_env(runtime.clone());

        // Only a merge sharing this pool sees the competing reservation.
        let other = MemoryConsumer::new("other query").register(&runtime.memory_pool);
        other.try_grow(LIMIT).unwrap();
        let err = merge.clone().execute(incoming.clone()).await.unwrap_err();
        assert!(err.to_string().contains("other query"), "{err}");
        table.checkout_latest().await.unwrap();
        assert_eq!(table.version().await.unwrap(), version);

        drop(other);
        let result = merge.execute(incoming).await.unwrap();
        assert_eq!(result.num_updated_rows, 1);
        assert_eq!(result.num_inserted_rows, 1);
        assert_eq!(runtime.memory_pool.reserved(), 0);
    }

    #[tokio::test]
    async fn merge_insert_spills_through_the_callers_disk_manager() {
        let dir = tempfile::tempdir().unwrap();
        let (table, incoming) = upsert_fixture(&dir).await;
        let version = table.version().await.unwrap();
        let threshold = 1024 * 1024;
        let conn = connect(dir.path().to_str().unwrap())
            .source_collect_threshold_bytes(threshold)
            .execute()
            .await
            .unwrap();
        let reopened = conn.open_table("items").execute().await.unwrap();
        let make_reader = || {
            Box::new(RecordBatchIterator::new(
                [Ok(incoming.slice(0, 1)), Ok(incoming.slice(1, 1))],
                incoming.schema(),
            ))
        };
        let runtime = RuntimeEnvBuilder::new()
            .with_max_temp_directory_size(1)
            .build_arc()
            .unwrap();

        // The source fits both inherited thresholds. Only a per-merge override enables collection.
        for target in [&table, &reopened] {
            let mut merge = upsert(target);
            merge.runtime_env(runtime.clone());
            let err = merge.execute(make_reader()).await.unwrap_err();
            assert!(
                err.to_string()
                    .contains("datafusion.runtime.max_temp_directory_size"),
                "{err}"
            );
        }
        reopened.checkout_latest().await.unwrap();
        assert_eq!(reopened.version().await.unwrap(), version);

        let mut merge = upsert(&reopened);
        merge
            .source_collect_threshold_bytes(threshold)
            .runtime_env(runtime);
        let result = merge.execute(make_reader()).await.unwrap();
        assert_eq!(result.num_updated_rows, 1);
        assert_eq!(result.num_inserted_rows, 1);
    }
}

#[cfg(test)]
mod lsm_tests {
    use std::sync::Arc;

    use arrow_array::{
        Int64Array, RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray,
    };
    use arrow_schema::{DataType, Field, Schema};
    use tempfile::{TempDir, tempdir};

    use crate::connect;
    use crate::error::Error;
    use crate::query::ExecutableQuery;
    use crate::table::{RTEWriteSpec, Table};

    /// A reader of `[id: Int64, value: Int64]` rows; `value` is `0..n`.
    fn id_value_reader(ids: Vec<i64>) -> Box<dyn RecordBatchReader + Send> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let n = ids.len() as i64;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from_iter_values(0..n)),
            ],
        )
        .unwrap();
        Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema))
    }

    /// A reader of `[id: Int64, region: Utf8]` rows.
    fn id_region_reader(rows: Vec<(i64, &str)>) -> Box<dyn RecordBatchReader + Send> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, false),
        ]));
        let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
        let regions: Vec<&str> = rows.iter().map(|(_, region)| *region).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(regions)),
            ],
        )
        .unwrap();
        Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema))
    }

    /// A multi-batch reader of `[id: Int64, region: Utf8]` rows.
    fn id_region_multi_reader(batches: Vec<Vec<(i64, &str)>>) -> Box<dyn RecordBatchReader + Send> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, false),
        ]));
        let records: Vec<_> = batches
            .into_iter()
            .map(|rows| {
                let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
                let regions: Vec<&str> = rows.iter().map(|(_, region)| *region).collect();
                Ok(RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(Int64Array::from(ids)),
                        Arc::new(StringArray::from(regions)),
                    ],
                )
                .unwrap())
            })
            .collect();
        Box::new(RecordBatchIterator::new(records, schema))
    }

    /// Create an `[id, value]` table with `id` as the unenforced primary key.
    async fn id_value_table(dir: &TempDir) -> Table {
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("t", id_value_reader(vec![1, 2, 3]))
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table
    }

    #[tokio::test]
    async fn lsm_merge_insert_bucket() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await;
        // num_buckets = 1: every row routes to the single bucket.
        table
            .enable_rte(RTEWriteSpec::bucket("id", 1))
            .await
            .unwrap();

        // Empty `on` defaults to the primary key.
        let mut builder = table.merge_insert(&[]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let result = builder
            .execute(id_value_reader(vec![3, 4, 5]))
            .await
            .unwrap();

        // LSM path: rows go to the RTE, the breakdown is unknown until
        // compaction, so only `num_rows` is populated.
        assert_eq!(result.num_rows, 3);
        assert_eq!(result.version, 0);
        assert_eq!(result.num_inserted_rows, 0);
        assert_eq!(result.num_updated_rows, 0);
    }

    #[tokio::test]
    async fn lsm_merge_insert_unsharded() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await;
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        let mut builder = table.merge_insert(&["id"]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let result = builder
            .execute(id_value_reader(vec![10, 11, 12, 13]))
            .await
            .unwrap();
        assert_eq!(result.num_rows, 4);
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn lsm_merge_insert_rejects_unknown_and_duplicate_source_columns(
        #[values(false, true)] duplicate: bool,
        #[values(false, true)] empty: bool,
    ) {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await;
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        let unexpected = if duplicate { "value" } else { "extra" };
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
            Field::new(unexpected, DataType::Int64, false),
        ]));
        let batch = if empty {
            RecordBatch::new_empty(schema.clone())
        } else {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![99])),
                    Arc::new(Int64Array::from(vec![10])),
                    Arc::new(Int64Array::from(vec![20])),
                ],
            )
            .unwrap()
        };
        let reader: Box<dyn RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema));

        let mut builder = table.merge_insert(&["id"]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let error = builder
            .execute(reader)
            .await
            .expect_err("RTE merge_insert must not silently drop unknown or duplicate columns");
        let expected = if duplicate {
            "more than once"
        } else {
            "not present"
        };
        assert!(
            matches!(error, Error::InvalidInput { ref message } if message.contains(expected)),
            "{error}"
        );

        let rows: Vec<RecordBatch> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let total: usize = rows.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, 3);
    }

    #[tokio::test]
    async fn lsm_merge_insert_rejects_empty_input_with_missing_or_mistyped_column() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await;
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        let missing_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let missing_reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            vec![Ok(RecordBatch::new_empty(missing_schema.clone()))],
            missing_schema,
        ));
        let mut builder = table.merge_insert(&["id"]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let error = builder
            .execute(missing_reader)
            .await
            .expect_err("empty RTE merge_insert with missing column must fail");
        assert!(
            matches!(error, Error::InvalidInput { ref message } if message.contains("missing column 'value'")),
            "{error}"
        );

        let mistyped_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Utf8, false),
        ]));
        let mistyped_reader: Box<dyn RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![], mistyped_schema));
        let mut builder = table.merge_insert(&["id"]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let error = builder
            .execute(mistyped_reader)
            .await
            .expect_err("empty RTE merge_insert with mistyped column must fail");
        assert!(
            matches!(error, Error::InvalidInput { ref message } if message.contains("has dtype")),
            "{error}"
        );
    }

    #[tokio::test]
    async fn lsm_merge_insert_rejects_empty_json_input_with_missing_column() {
        use arrow_array::ArrayRef;
        use lance_arrow::json::{JsonArray, json_field};

        let table_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            json_field("payload", true),
            Field::new("value", DataType::Int64, false),
        ]));
        let seed_json: ArrayRef = Arc::new(
            JsonArray::try_from_iter([Some(r#"{"k":1}"#)])
                .unwrap()
                .into_inner(),
        );
        let seed = RecordBatch::try_new(
            table_schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                seed_json,
                Arc::new(Int64Array::from(vec![10])),
            ],
        )
        .unwrap();

        let dir = tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = conn.create_table("t", seed).execute().await.unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        // Empty input with a JSON text column but missing required column `value`
        // must still be rejected upfront, matching non-JSON RTE inputs.
        let missing_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, true),
        ]));
        let missing_reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            vec![Ok(RecordBatch::new_empty(missing_schema.clone()))],
            missing_schema,
        ));
        let mut builder = table.merge_insert(&["id"]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let error = builder
            .execute(missing_reader)
            .await
            .expect_err("empty JSON RTE merge_insert with missing column must fail");
        assert!(
            matches!(error, Error::InvalidInput { ref message } if message.contains("missing column 'value'")),
            "{error}"
        );

        // A valid empty input with JSON text still succeeds with 0 rows.
        let valid_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, true),
            Field::new("value", DataType::Int64, false),
        ]));
        let valid_reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            vec![Ok(RecordBatch::new_empty(valid_schema.clone()))],
            valid_schema,
        ));
        let mut builder = table.merge_insert(&["id"]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let result = builder.execute(valid_reader).await.unwrap();
        assert_eq!(result.num_rows, 0);
    }

    #[tokio::test]
    async fn lsm_merge_insert_validates_nested_json_before_writing() {
        use arrow_array::{Array, ArrayRef, LargeBinaryArray, ListArray, NullArray, StructArray};
        use arrow_buffer::OffsetBuffer;
        use arrow_schema::FieldRef;
        use lance_arrow::json::{JsonArray, json_field};

        fn docs_batch(ids: Vec<i64>, fields: Vec<(FieldRef, ArrayRef)>) -> RecordBatch {
            let docs = StructArray::from(fields);
            let docs_item = Arc::new(Field::new_list_field(docs.data_type().clone(), true));
            let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(1, ids.len()));
            let docs = ListArray::new(docs_item, offsets, Arc::new(docs), None);
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("docs", docs.data_type().clone(), true),
            ]));
            RecordBatch::try_new(
                schema,
                vec![Arc::new(Int64Array::from(ids)), Arc::new(docs)],
            )
            .unwrap()
        }

        let jsonb = |values: &[Option<&str>]| -> ArrayRef {
            Arc::new(
                JsonArray::try_from_iter(values.iter().copied())
                    .unwrap()
                    .into_inner(),
            )
        };
        let a = Arc::new(json_field("a", true));
        let b = Arc::new(json_field("b", true));
        let seed = docs_batch(
            vec![1],
            vec![
                (a, jsonb(&[Some(r#"{"k":0}"#)])),
                (b.clone(), jsonb(&[Some(r#"{"k":0}"#)])),
            ],
        );
        let dir = tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = connect(uri).execute().await.unwrap();
        let table = db.create_table("t", seed).execute().await.unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        let a = Arc::new(Field::new("a", DataType::Utf8, true));
        let source = docs_batch(
            vec![1, 2],
            vec![
                (
                    a.clone(),
                    Arc::new(StringArray::from(vec![r#"{"k":9}"#, r#"{"k":10}"#])),
                ),
                (
                    Arc::new(Field::new("b", DataType::LargeBinary, true)),
                    Arc::new(LargeBinaryArray::from(vec![
                        br#"{"k":9}"#.as_slice(),
                        br#"{"k":10}"#.as_slice(),
                    ])),
                ),
            ],
        );
        let reader = |batch: RecordBatch| -> Box<dyn RecordBatchReader + Send> {
            let schema = batch.schema();
            Box::new(RecordBatchIterator::new([Ok(batch)], schema))
        };
        let upsert = |table: &Table| {
            let mut merge = table.merge_insert(&["id"]);
            merge
                .when_matched_update_all(None)
                .when_not_matched_insert_all();
            merge
        };
        let error = upsert(&table)
            .execute(reader(source))
            .await
            .expect_err("an unmarked binary JSON leaf must be refused");
        assert!(
            matches!(&error, Error::InvalidInput { message } if message.contains("field 'b' requires JSON text")),
            "{error}"
        );

        table.close_rte_writers().await.unwrap();
        let reopened = connect(uri)
            .execute()
            .await
            .unwrap()
            .open_table("t")
            .execute()
            .await
            .unwrap();
        assert_eq!(
            collect_ids(reopened.query().execute().await.unwrap()).await,
            vec![1]
        );
        let original = reopened.query()
            .only_if("json_extract(get_field(docs[1], 'a'), '$.k') = '0' AND json_extract(get_field(docs[1], 'b'), '$.k') = '0'")
            .execute().await.unwrap();
        assert_eq!(collect_ids(original).await, vec![1]);

        let valid = docs_batch(
            vec![1],
            vec![
                (a.clone(), Arc::new(StringArray::from(vec![r#"{"k":9}"#]))),
                (b, jsonb(&[Some(r#"{"k":8}"#)])),
            ],
        );
        let null = docs_batch(
            vec![2],
            vec![
                (a, Arc::new(StringArray::from(vec![r#"{"k":10}"#]))),
                (
                    Arc::new(Field::new("b", DataType::Null, true)),
                    Arc::new(NullArray::new(1)),
                ),
            ],
        );
        for batch in [valid, null] {
            let result = upsert(&reopened).execute(reader(batch)).await.unwrap();
            assert_eq!(result.num_rows, 1);
            assert_eq!(result.version, 0);
        }
        reopened.close_rte_writers().await.unwrap();
        let reopened = db.open_table("t").execute().await.unwrap();
        let mixed = reopened.query()
            .only_if("json_extract(get_field(docs[1], 'a'), '$.k') = '9' AND json_extract(get_field(docs[1], 'b'), '$.k') = '8'")
            .execute().await.unwrap();
        assert_eq!(collect_ids(mixed).await, vec![1]);
        let with_null = reopened.query()
            .only_if("get_field(docs[1], 'b') IS NULL AND json_extract(get_field(docs[1], 'a'), '$.k') = '10'")
            .execute().await.unwrap();
        assert_eq!(collect_ids(with_null).await, vec![2]);
    }

    #[tokio::test]
    async fn lsm_merge_insert_identity() {
        let dir = tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("t", id_region_reader(vec![(1, "us"), (2, "us")]))
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table
            .enable_rte(RTEWriteSpec::identity("region"))
            .await
            .unwrap();

        // All rows share one identity value, so they route to one shard.
        let mut builder = table.merge_insert(&[]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let result = builder
            .execute(id_region_reader(vec![(3, "us"), (4, "us")]))
            .await
            .unwrap();
        assert_eq!(result.num_rows, 2);
    }

    #[tokio::test]
    async fn lsm_merge_insert_use_rte_false_falls_back() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await;
        table
            .enable_rte(RTEWriteSpec::bucket("id", 1))
            .await
            .unwrap();

        // use_rte(false) opts out: the standard path runs and commits even though
        // a spec is installed.
        let mut builder = table.merge_insert(&["id"]);
        builder.when_not_matched_insert_all().use_rte(false);
        let result = builder
            .execute(id_value_reader(vec![3, 4, 5]))
            .await
            .unwrap();

        assert_eq!(result.num_inserted_rows, 2);
        assert_eq!(table.count_rows(None).await.unwrap(), 5);
    }

    #[tokio::test]
    async fn lsm_merge_insert_use_rte_true_without_spec_errors() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await;

        // use_rte(true) demands RTE routing; without a write spec it errors
        // rather than silently falling back to the standard path.
        let mut builder = table.merge_insert(&["id"]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all()
            .use_rte(true);
        let err = builder
            .execute(id_value_reader(vec![3, 4, 5]))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn lsm_merge_insert_rejects_on_not_primary_key() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await;
        table
            .enable_rte(RTEWriteSpec::bucket("id", 1))
            .await
            .unwrap();

        let mut builder = table.merge_insert(&["value"]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let err = builder.execute(id_value_reader(vec![1])).await.unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn lsm_merge_insert_rejects_non_upsert() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await;
        table
            .enable_rte(RTEWriteSpec::bucket("id", 1))
            .await
            .unwrap();

        // Insert-only (no when_matched_update_all) is not the upsert shape.
        let mut builder = table.merge_insert(&[]);
        builder.when_not_matched_insert_all();
        let err = builder.execute(id_value_reader(vec![4])).await.unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn lsm_close_writers_then_reopen() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await;
        table
            .enable_rte(RTEWriteSpec::bucket("id", 1))
            .await
            .unwrap();

        let mut builder = table.merge_insert(&[]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        builder.execute(id_value_reader(vec![7, 8])).await.unwrap();

        table.close_rte_writers().await.unwrap();

        // The writer reopens lazily on the next merge_insert.
        let mut builder = table.merge_insert(&[]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let result = builder.execute(id_value_reader(vec![9])).await.unwrap();
        assert_eq!(result.num_rows, 1);
    }

    #[tokio::test]
    async fn lsm_merge_insert_multi_batch() {
        let dir = tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("t", id_region_reader(vec![(1, "us")]))
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table
            .enable_rte(RTEWriteSpec::identity("region"))
            .await
            .unwrap();

        // Multiple batches that all route to one shard are written together.
        let mut builder = table.merge_insert(&[]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let result = builder
            .execute(id_region_multi_reader(vec![
                vec![(2, "us"), (3, "us")],
                vec![(4, "us")],
            ]))
            .await
            .unwrap();
        assert_eq!(result.num_rows, 3);

        // Batches that route to different shards are rejected; the validation
        // runs before any write, so no partial write is left behind.
        let mut builder = table.merge_insert(&[]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let err = builder
            .execute(id_region_multi_reader(vec![
                vec![(5, "us")],
                vec![(6, "eu")],
            ]))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn lsm_merge_insert_no_spec_uses_standard_path() {
        let dir = tempdir().unwrap();
        // id_value_table sets a primary key but no RTE write spec.
        let table = id_value_table(&dir).await;

        // Without a spec, a default merge_insert (use_rte unset) simply uses
        // the standard path and commits — no opt-out required, no error.
        let mut builder = table.merge_insert(&["id"]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let result = builder
            .execute(id_value_reader(vec![3, 4, 5]))
            .await
            .unwrap();
        assert_eq!(result.num_inserted_rows, 2);
        assert_eq!(table.count_rows(None).await.unwrap(), 5);
    }

    #[tokio::test]
    async fn lsm_merge_insert_rejects_second_shard() {
        let dir = tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("t", id_region_reader(vec![(1, "us")]))
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table
            .enable_rte(RTEWriteSpec::identity("region"))
            .await
            .unwrap();

        // The first merge_insert opens the single writer for shard "us".
        let mut builder = table.merge_insert(&[]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        builder
            .execute(id_region_reader(vec![(2, "us")]))
            .await
            .unwrap();

        // A merge_insert routing to a different shard is rejected.
        let mut builder = table.merge_insert(&[]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let err = builder
            .execute(id_region_reader(vec![(3, "eu")]))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "got {err:?}");

        // After closing the writer, a different shard can be written.
        table.close_rte_writers().await.unwrap();
        let mut builder = table.merge_insert(&[]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        builder
            .execute(id_region_reader(vec![(4, "eu")]))
            .await
            .unwrap();
    }

    // ---------------------------------------------------------------------
    // RTE read path
    // ---------------------------------------------------------------------

    use crate::arrow::SendableRecordBatchStream;
    use crate::query::QueryBase;
    use arrow::array::AsArray;
    use arrow::datatypes::Int64Type;
    use futures::TryStreamExt;

    /// Collect `(id, value)` pairs from a result stream, sorted by id.
    async fn collect_id_value(stream: SendableRecordBatchStream) -> Vec<(i64, i64)> {
        let batches: Vec<_> = stream.try_collect().await.unwrap();
        let mut rows = Vec::new();
        for batch in &batches {
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int64Type>();
            let values = batch
                .column_by_name("value")
                .unwrap()
                .as_primitive::<Int64Type>();
            for i in 0..batch.num_rows() {
                rows.push((ids.value(i), values.value(i)));
            }
        }
        rows.sort();
        rows
    }

    async fn collect_ids(stream: SendableRecordBatchStream) -> Vec<i64> {
        let batches: Vec<_> = stream.try_collect().await.unwrap();
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("id")
                    .unwrap()
                    .as_primitive::<Int64Type>()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    /// Upsert `ids` (value = 0..n) through the LSM `merge_insert` path.
    async fn lsm_upsert(table: &Table, ids: Vec<i64>) {
        let mut builder = table.merge_insert(&[]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        builder.execute(id_value_reader(ids)).await.unwrap();
    }

    #[tokio::test]
    async fn lsm_read_sees_active_memtable() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await; // base: ids 1,2,3 (value 0,1,2)
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        // Insert ids 4,5 into the active memtable (not committed to base).
        lsm_upsert(&table, vec![4, 5]).await;

        // Default read auto-routes through the LSM scanner: base ∪ active memtable.
        let lsm = table.query().execute().await.unwrap();
        let rows = collect_id_value(lsm).await;
        assert_eq!(
            rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5]
        );

        // use_rte(false) bypasses the RTE and reads the base table only.
        let base_only = table.query().use_rte(false).execute().await.unwrap();
        let rows = collect_id_value(base_only).await;
        assert_eq!(
            rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
    }

    /// Another process re-initializing the MemWAL retires this process's
    /// cached writer: its rows are not read, and the next write opens a
    /// writer for the new MemWAL.
    ///
    /// `disable_rte` refuses while the writer holds rows, so the MemWAL index
    /// is dropped through Lance directly, standing in for a write that lands
    /// after that check. The writer's rows are lost to the base table either
    /// way; what this pins is that they are not served from a directory the
    /// index no longer names.
    #[tokio::test]
    async fn lsm_writer_of_a_retired_mem_wal_is_replaced() {
        use lance::index::DatasetIndexExt;

        let dir = tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let conn = connect(uri)
            .read_consistency_interval(std::time::Duration::ZERO)
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("t", id_value_reader(vec![1, 2, 3]))
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        lsm_upsert(&table, vec![4, 5]).await;
        let retired_dir_id = mem_wal_dir_id(&table).await;

        let mut dataset = lance::Dataset::open(&table.uri().await.unwrap())
            .await
            .unwrap();
        dataset
            .drop_index(lance_index::mem_wal::MEM_WAL_INDEX_NAME)
            .await
            .unwrap();
        let other = connect(uri)
            .execute()
            .await
            .unwrap()
            .open_table("t")
            .execute()
            .await
            .unwrap();
        other.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        let dir_id = mem_wal_dir_id(&table).await;
        assert_ne!(dir_id, retired_dir_id);

        let ids = || async {
            let rows = collect_id_value(table.query().execute().await.unwrap()).await;
            rows.into_iter().map(|(id, _)| id).collect::<Vec<_>>()
        };
        assert_eq!(ids().await, vec![1, 2, 3]);

        lsm_upsert(&table, vec![6]).await;
        assert_eq!(ids().await, vec![1, 2, 3, 6]);
        let native = table.as_native().unwrap();
        assert!(
            native
                .dataset
                .shard_writer()
                .read_snapshot(&dir_id)
                .await
                .unwrap()
                .is_some(),
            "the write opened a writer for the new MemWAL"
        );
    }

    /// `disable_rte` refuses while the MemWAL holds rows the base table does
    /// not, since a MemWAL installed later would not read them.
    #[tokio::test]
    async fn lsm_disable_is_refused_while_rows_are_unmerged() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await;
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        lsm_upsert(&table, vec![4, 5]).await;

        let err = table.disable_rte().await.unwrap_err();
        assert!(
            err.to_string()
                .contains("not been merged into the base table"),
            "unexpected error: {err}"
        );
        assert_eq!(
            table.get_rte_spec().await.unwrap(),
            Some(RTEWriteSpec::unsharded())
        );
        let rows = collect_id_value(table.query().execute().await.unwrap()).await;
        assert_eq!(
            rows.into_iter().map(|(id, _)| id).collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5]
        );
    }

    /// Rows another process's writer has acknowledged but not flushed are in
    /// its WAL only, and still refuse `disable_rte`.
    #[tokio::test]
    async fn lsm_disable_is_refused_while_another_writer_holds_rows() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await;
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        lsm_upsert(&table, vec![4, 5]).await;

        let other = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap()
            .open_table("t")
            .execute()
            .await
            .unwrap();
        let err = other.disable_rte().await.unwrap_err();
        assert!(
            err.to_string().contains("0 SSTable(s) not merged")
                && !err.to_string().contains(" 0 WAL entry(ies) not flushed"),
            "unexpected error: {err}"
        );
        let rows = collect_id_value(table.query().execute().await.unwrap()).await;
        assert_eq!(
            rows.into_iter().map(|(id, _)| id).collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5]
        );
    }

    #[tokio::test]
    async fn base_table_adapter_use_rte_false_scans_the_base_only() {
        use crate::table::datafusion::BaseTableAdapter;
        use datafusion::prelude::SessionContext;

        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await; // base: ids 1,2,3
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        // Ids 4,5 land in the active memtable, not the base table.
        lsm_upsert(&table, vec![4, 5]).await;

        let adapter = BaseTableAdapter::try_new(table.base_table().clone())
            .await
            .unwrap()
            .with_use_rte(Some(false));
        let ctx = SessionContext::new();
        ctx.register_table("base_only", Arc::new(adapter)).unwrap();
        let batches = ctx
            .sql("SELECT id FROM base_only")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut ids: Vec<i64> = batches
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
            .collect();
        ids.sort();
        assert_eq!(ids, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn query_snapshot_preserves_lsm_read_semantics() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await;
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        lsm_upsert(&table, vec![4, 5]).await;

        let snapshot = table.query_snapshot().await.unwrap();
        let rows = collect_id_value(snapshot.query().execute().await.unwrap()).await;
        assert_eq!(
            rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5]
        );
    }

    #[tokio::test]
    async fn query_snapshot_preserves_time_travel_lsm_guard() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await;
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        lsm_upsert(&table, vec![4]).await;

        let version = table.version().await.unwrap();
        table.checkout(version).await.unwrap();
        let direct_error = table.query().execute().await.err().unwrap();
        assert!(matches!(direct_error, Error::NotSupported { .. }));

        let snapshot = table.query_snapshot().await.unwrap();
        let snapshot_error = snapshot.query().execute().await.err().unwrap();
        assert!(matches!(snapshot_error, Error::NotSupported { .. }));
    }

    #[tokio::test]
    async fn lsm_read_dedup_newest_wins() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await; // base: id 2 -> value 1
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        // Upsert ids 2,3,4 with values 0,1,2. id 2 and 3 shadow the base rows.
        lsm_upsert(&table, vec![2, 3, 4]).await;

        let lsm = table.query().execute().await.unwrap();
        let rows = collect_id_value(lsm).await;
        // id 1 from base (value 0); ids 2,3,4 from memtable (values 0,1,2).
        assert_eq!(rows, vec![(1, 0), (2, 0), (3, 1), (4, 2)]);
    }

    #[tokio::test]
    async fn lsm_read_point_lookup_filter() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await;
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        lsm_upsert(&table, vec![2, 3, 4]).await; // id 2 -> value 0 (shadows base)

        let lsm = table.query().only_if("id = 2").execute().await.unwrap();
        let rows = collect_id_value(lsm).await;
        assert_eq!(rows, vec![(2, 0)]);
    }

    #[tokio::test]
    async fn lsm_read_multi_shard() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await;
        table
            .enable_rte(RTEWriteSpec::bucket("id", 8))
            .await
            .unwrap();

        // Two single-row upserts that route to (likely) different shards; each
        // closes the writer so the next opens a fresh shard.
        lsm_upsert(&table, vec![10]).await;
        table.close_rte_writers().await.unwrap();
        lsm_upsert(&table, vec![11]).await;

        let lsm = table.query().execute().await.unwrap();
        let rows = collect_id_value(lsm).await;
        let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
        // Base 1,2,3 + flushed/active shards for 10 and 11.
        assert_eq!(ids, vec![1, 2, 3, 10, 11]);
    }

    #[tokio::test]
    async fn lsm_read_after_close_sees_flushed() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await;
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        lsm_upsert(&table, vec![4, 5]).await;
        // close flushes the active memtable to an on-disk generation and drops
        // the cached writer; the read must still see those rows via the shard
        // manifest snapshot.
        table.close_rte_writers().await.unwrap();

        let lsm = table.query().execute().await.unwrap();
        let ids: Vec<i64> = collect_id_value(lsm)
            .await
            .iter()
            .map(|(id, _)| *id)
            .collect();
        assert_eq!(ids, vec![1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    async fn lsm_read_without_spec_reads_base() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await; // no RTE write spec

        // With no spec installed there is nothing to route: the default read and
        // an explicit use_rte(false) both read the base table without error.
        for query in [table.query(), table.query().use_rte(false)] {
            let rows = collect_id_value(query.execute().await.unwrap()).await;
            assert_eq!(
                rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
                vec![1, 2, 3]
            );
        }
    }

    #[tokio::test]
    async fn lsm_read_unsupported_shape_errors_without_use_rte_false() {
        let dir = tempdir().unwrap();
        let table = id_value_table(&dir).await;
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        lsm_upsert(&table, vec![4]).await;

        // `with_row_id` is a shape the LSM scanner cannot honor. On an RTE
        // table the default (auto-routed) read hard-errors rather than silently
        // reading a stale base-only result that would exclude un-compacted row 4.
        let err = table
            .query()
            .with_row_id()
            .execute()
            .await
            .err()
            .expect("unsupported shape on an RTE table must error");
        assert!(matches!(err, Error::NotSupported { .. }), "got {err:?}");

        // use_rte(false) is the escape hatch: it reads the base table only.
        let rows = collect_id_value(
            table
                .query()
                .with_row_id()
                .use_rte(false)
                .execute()
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(
            rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
    }

    /// A table with `id`/`text` and a primary key, ready for an RTE write spec.
    async fn lsm_text_table(dir: &tempfile::TempDir) -> crate::Table {
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("t", id_text_reader(vec![(1, "alpha")]))
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table
    }

    /// Upsert `rows` through the RTE write path.
    async fn upsert_text(table: &crate::Table, rows: Vec<(i64, &str)>) {
        let mut builder = table.merge_insert(&[]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        builder.execute(id_text_reader(rows)).await.unwrap();
    }

    /// A reader of `[id: Int64, text: Utf8]` rows.
    fn id_text_reader(rows: Vec<(i64, &str)>) -> Box<dyn RecordBatchReader + Send> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("text", DataType::Utf8, false),
        ]));
        let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
        let texts: Vec<&str> = rows.iter().map(|(_, t)| *t).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(texts)),
            ],
        )
        .unwrap();
        Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema))
    }

    /// Under the default set, an index created while a writer is open reaches
    /// that writer.
    ///
    /// The default maintains every index the table has, so creating one changes
    /// what the table maintains without anyone touching the spec. A writer left
    /// on its old configs would keep building MemTables the new index does not
    /// cover.
    #[tokio::test]
    async fn lsm_default_set_picks_up_an_index_created_while_writing() {
        use crate::index::Index;
        use lance_index::scalar::FullTextSearchQuery;

        let dir = tempdir().unwrap();
        let table = lsm_text_table(&dir).await;
        // The default set, on a table with no FTS index yet.
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        // Opens the writer, whose MemTable carries no FTS index.
        upsert_text(&table, vec![(99, "zebra")]).await;

        // Created with the writer still open and never reopened.
        table
            .create_index(&["text"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();

        upsert_text(&table, vec![(100, "zebra stripes")]).await;

        let query = FullTextSearchQuery::new("stripes".to_string())
            .with_column("text".to_string())
            .unwrap();
        let batches = table
            .query()
            .full_text_search(query)
            .execute()
            .await
            .expect("the created index reached the open writer")
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let found: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(found, 1, "the row written after create_index must be found");
    }

    /// A spec is replaced by unsetting it and setting the new one.
    ///
    /// The writer the next write opens builds its MemTables from the new set.
    /// Unsetting is refused while the MemWAL holds unmerged rows (see
    /// `lsm_disable_is_refused_while_rows_are_unmerged`), so nothing is
    /// written before the replacement.
    #[tokio::test]
    async fn lsm_spec_is_replaced_by_unsetting_it_first() {
        use crate::index::Index;
        use lance_index::scalar::FullTextSearchQuery;

        let dir = tempdir().unwrap();
        let table = lsm_text_table(&dir).await;
        table
            .create_index(&["text"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();
        let fts_index = table.list_indices().await.unwrap()[0].name.clone();

        // Installed maintaining nothing.
        table
            .enable_rte(RTEWriteSpec::unsharded().with_maintained_indexes(Vec::new()))
            .await
            .unwrap();

        // Setting over an installed spec is refused; unset, then set.
        let err = table
            .enable_rte(RTEWriteSpec::unsharded().with_maintained_indexes(vec![fts_index.clone()]))
            .await
            .expect_err("an installed spec cannot be set over");
        assert!(
            err.to_string().contains("already set"),
            "unexpected error: {err}"
        );
        table.disable_rte().await.unwrap();
        table
            .enable_rte(RTEWriteSpec::unsharded().with_maintained_indexes(vec![fts_index]))
            .await
            .unwrap();

        // A row written after the replacement is answered by the index the new
        // writer maintains.
        upsert_text(&table, vec![(100, "zebra stripes")]).await;

        let query = FullTextSearchQuery::new("stripes".to_string())
            .with_column("text".to_string())
            .unwrap();
        let batches = table
            .query()
            .full_text_search(query)
            .execute()
            .await
            .expect("the replaced spec maintains the index")
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let found: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(
            found, 1,
            "the row written after the replacement must be found"
        );
    }

    /// A row written before the index exists is searchable once it does.
    ///
    /// The MemTable holding it was built without the index. Creating the index
    /// replaces the writer's configs, which freezes that MemTable and waits for
    /// its flush, so no resident MemTable is left that cannot answer the read.
    #[tokio::test]
    async fn lsm_a_row_written_before_the_index_is_searchable_after_it() {
        use crate::index::Index;
        use lance_index::scalar::FullTextSearchQuery;

        let dir = tempdir().unwrap();
        let table = lsm_text_table(&dir).await;
        // No index yet, and the default set: maintain whatever the table has.
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        // Opens the writer, whose MemTable therefore carries no FTS index.
        upsert_text(&table, vec![(99, "zebra")]).await;

        // Built afterwards: the spec now resolves to it, the MemTable does not.
        table
            .create_index(&["text"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();

        let query = FullTextSearchQuery::new("zebra".to_string())
            .with_column("text".to_string())
            .unwrap();
        let batches = table
            .query()
            .full_text_search(query)
            .execute()
            .await
            .expect("no resident MemTable is left that cannot answer")
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let found: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(found, 1, "the row written before the index must be found");
    }

    #[tokio::test]
    async fn lsm_read_full_text_search() {
        use crate::index::Index;
        use lance_index::scalar::FullTextSearchQuery;

        let dir = tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table(
                "t",
                id_text_reader(vec![(1, "alpha"), (2, "beta"), (3, "gamma")]),
            )
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table
            .create_index(&["text"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();
        let fts_index = table.list_indices().await.unwrap()[0].name.clone();
        table
            .enable_rte(RTEWriteSpec::unsharded().with_maintained_indexes(vec![fts_index]))
            .await
            .unwrap();

        // Insert a row whose term ("zebra") exists in no base row.
        let mut builder = table.merge_insert(&[]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        builder
            .execute(id_text_reader(vec![(99, "zebra")]))
            .await
            .unwrap();

        let search = |term: &str| {
            let q = FullTextSearchQuery::new(term.to_string())
                .with_column("text".to_string())
                .unwrap();
            table.query().full_text_search(q)
        };

        // "zebra" lives only in the active memtable; LSM read finds it.
        let stream = search("zebra").execute().await.unwrap();
        let batches: Vec<_> = stream.try_collect().await.unwrap();
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 1, "LSM FTS must surface the memtable row");

        // A base-only term still matches the base table through the LSM scan.
        let stream = search("alpha").execute().await.unwrap();
        let batches: Vec<_> = stream.try_collect().await.unwrap();
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 1, "LSM FTS must still see base rows");
    }

    /// A table whose vector index the LSM maintains: base rows filled with
    /// their id, and one memtable row filled with 1000, nearest to `[1000; 8]`.
    /// `registry` replaces the table's memtable kinds.
    async fn lsm_vector_table(
        dir: &std::path::Path,
        registry: Option<lance::dataset::mem_wal::MemIndexRegistry>,
    ) -> Table {
        use crate::index::Index;
        use crate::index::vector::IvfPqIndexBuilder;
        use arrow::array::{FixedSizeListBuilder, Float32Builder};

        const DIM: i32 = 8;
        const N: i64 = 256;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "vec",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), DIM),
                false,
            ),
        ]));
        let make_batch = |rows: Vec<(i64, f32)>| -> RecordBatch {
            let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
            let mut vb = FixedSizeListBuilder::new(Float32Builder::new(), DIM);
            for (_, fill) in &rows {
                for _ in 0..DIM {
                    vb.values().append_value(*fill);
                }
                vb.append(true);
            }
            RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(ids)), Arc::new(vb.finish())],
            )
            .unwrap()
        };

        let conn = connect(dir.to_str().unwrap()).execute().await.unwrap();
        let base = make_batch((0..N).map(|i| (i, i as f32)).collect());
        let base_reader: Box<dyn RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![Ok(base)], schema.clone()));
        let table = conn.create_table("t", base_reader).execute().await.unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table
            .create_index(
                &["vec"],
                Index::IvfPq(
                    IvfPqIndexBuilder::default()
                        .num_partitions(8)
                        .num_sub_vectors(2),
                ),
            )
            .execute()
            .await
            .unwrap();
        if let Some(registry) = registry {
            table.as_native().unwrap().set_mem_index_registry(registry);
        }
        let vec_index = table.list_indices().await.unwrap()[0].name.clone();
        table
            .enable_rte(RTEWriteSpec::unsharded().with_maintained_indexes(vec![vec_index]))
            .await
            .unwrap();

        let mut builder = table.merge_insert(&[]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let insert_reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            vec![Ok(make_batch(vec![(9999, 1000.0)]))],
            schema.clone(),
        ));
        builder.execute(insert_reader).await.unwrap();
        table
    }

    /// The ids of the nearest row to `[1000; 8]` through the default read.
    async fn nearest_ids(table: &Table) -> Vec<i64> {
        let query = table.query().nearest_to(&[1000.0_f32; 8]).unwrap().limit(1);
        collect_ids(query.execute().await.unwrap()).await
    }

    #[tokio::test]
    async fn lsm_read_vector_search() {
        let dir = tempdir().unwrap();
        let table = lsm_vector_table(dir.path(), None).await;
        assert_eq!(
            nearest_ids(&table).await,
            vec![9999],
            "LSM vector search must rank the memtable row first"
        );

        let base_query = table
            .query()
            .nearest_to(&[0.0_f32; 8])
            .unwrap()
            .only_if("id = 255")
            .limit(1);
        for query in [
            base_query.clone(),
            base_query.clone().nprobes(8).unwrap(),
            base_query.clone().minimum_nprobes(8).unwrap(),
            base_query.clone().maximum_nprobes(Some(8)).unwrap(),
            base_query
                .nprobes(1)
                .unwrap()
                .maximum_nprobes(None)
                .unwrap(),
        ] {
            let ids = collect_ids(query.execute().await.unwrap()).await;
            assert_eq!(ids, vec![255]);
        }
    }

    #[tokio::test]
    async fn lsm_writer_config_defaults_apply_hnsw_params() {
        use crate::index::Index;
        use crate::index::vector::IvfPqIndexBuilder;
        use arrow::array::{FixedSizeListBuilder, Float32Builder};
        use lance::dataset::mem_wal::DatasetMemWalExt;
        use lance::dataset::mem_wal::index::HnswMemIndex;

        const DIM: i32 = 8;
        const N: i64 = 256;

        let dir = tempdir().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "vec",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), DIM),
                false,
            ),
        ]));
        let make_batch = |rows: Vec<(i64, f32)>| -> RecordBatch {
            let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
            let mut vb = FixedSizeListBuilder::new(Float32Builder::new(), DIM);
            for (_, fill) in &rows {
                for _ in 0..DIM {
                    vb.values().append_value(*fill);
                }
                vb.append(true);
            }
            RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(ids)), Arc::new(vb.finish())],
            )
            .unwrap()
        };

        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let base = make_batch((0..N).map(|i| (i, i as f32)).collect());
        let base_reader: Box<dyn RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![Ok(base)], schema.clone()));
        let table = conn.create_table("t", base_reader).execute().await.unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table
            .create_index(
                &["vec"],
                Index::IvfPq(
                    IvfPqIndexBuilder::default()
                        .num_partitions(8)
                        .num_sub_vectors(2),
                ),
            )
            .execute()
            .await
            .unwrap();

        let vec_index = table.list_indices().await.unwrap()[0].name.clone();
        table
            .enable_rte(
                RTEWriteSpec::unsharded()
                    .with_maintained_indexes(vec![vec_index.clone()])
                    .with_writer_config_defaults([
                        (format!("hnsw.{vec_index}.num_edges"), "7".to_string()),
                        (
                            format!("hnsw.{vec_index}.ef_construction"),
                            "48".to_string(),
                        ),
                        (format!("hnsw.{vec_index}.max_level"), "5".to_string()),
                    ]),
            )
            .await
            .unwrap();

        let mut builder = table.merge_insert(&[]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let insert_reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            vec![Ok(make_batch(vec![(9999, 1000.0)]))],
            schema.clone(),
        ));
        builder.execute(insert_reader).await.unwrap();

        let native = table.as_native().unwrap();
        let dir_id = native
            .dataset
            .get()
            .await
            .unwrap()
            .mem_wal_index_details()
            .await
            .unwrap()
            .unwrap()
            .dir_id;
        let (_, _, memtables) = native
            .dataset
            .shard_writer()
            .read_snapshot(&dir_id)
            .await
            .unwrap()
            .expect("shard writer must be cached after merge_insert");
        let memtables = memtables.expect("in-memory memtables must exist");
        let index = memtables
            .active
            .index_store
            .get_index(&vec_index)
            .expect("maintained HNSW index must exist in active memtable");
        let hnsw = (index.as_ref() as &dyn std::any::Any)
            .downcast_ref::<HnswMemIndex>()
            .expect("vector index must be backed by HnswMemIndex");
        assert_eq!(hnsw.build_params().m, 7);
        assert_eq!(hnsw.build_params().ef_construction, 48);
        assert_eq!(hnsw.build_params().max_level, 5);
    }

    /// The built-in vector plugin, except that its index answers no search.
    #[derive(Debug)]
    struct AnswersNothing;

    #[derive(Debug)]
    struct AnswersNothingIndex(Arc<dyn lance::dataset::mem_wal::index::MemIndex>);

    fn vector_plugin() -> Arc<dyn lance::dataset::mem_wal::index::MemIndexPlugin> {
        Arc::new(lance::dataset::mem_wal::index::HnswMemIndexPlugin)
    }

    #[async_trait::async_trait]
    impl lance::dataset::mem_wal::index::MemIndexPlugin for AnswersNothing {
        fn name(&self) -> &str {
            "AnswersNothing"
        }
        fn details_message(&self) -> &str {
            "VectorIndexDetails"
        }
        fn flush_index_type(&self) -> lance_index::IndexType {
            vector_plugin().flush_index_type()
        }
        fn training_criteria(&self) -> lance_index::scalar::registry::TrainingCriteria {
            vector_plugin().training_criteria()
        }
        async fn resolve(
            &self,
            ctx: &lance::dataset::mem_wal::index::ResolveContext<'_>,
        ) -> lance_core::Result<lance::dataset::mem_wal::index::ResolvedIndex> {
            vector_plugin().resolve(ctx).await
        }
        fn validate(
            &self,
            ctx: &lance::dataset::mem_wal::index::MemIndexBuildContext<'_>,
        ) -> lance_core::Result<()> {
            vector_plugin().validate(ctx)
        }
        fn create(
            &self,
            ctx: &lance::dataset::mem_wal::index::MemIndexBuildContext<'_>,
        ) -> lance_core::Result<Arc<dyn lance::dataset::mem_wal::index::MemIndex>> {
            Ok(Arc::new(AnswersNothingIndex(vector_plugin().create(ctx)?)))
        }
    }

    #[async_trait::async_trait]
    impl lance::dataset::mem_wal::index::MemIndex for AnswersNothingIndex {
        fn columns(&self) -> &[String] {
            self.0.columns()
        }
        fn can_answer(&self, _query: &dyn lance::dataset::mem_wal::index::MemQuery) -> bool {
            false
        }
        fn insert(&self, batch: &RecordBatch, row_offset: u64) -> lance_core::Result<()> {
            self.0.insert(batch, row_offset)
        }
        fn insert_batches(
            &self,
            batches: &[lance::dataset::mem_wal::memtable::batch_store::StoredBatch],
        ) -> lance_core::Result<()> {
            self.0.insert_batches(batches)
        }
        fn resident_bytes(&self) -> usize {
            self.0.resident_bytes()
        }
        fn search(
            &self,
            _query: &dyn lance::dataset::mem_wal::index::MemQuery,
            _ctx: &lance::dataset::mem_wal::index::SearchContext,
        ) -> lance_core::Result<Option<lance::dataset::mem_wal::index::MemMatches>> {
            Ok(None)
        }
        async fn flush(
            &self,
            ctx: &lance::dataset::mem_wal::index::FlushContext<'_>,
        ) -> lance_core::Result<lance::dataset::mem_wal::index::FlushOutcome> {
            self.0.flush(ctx).await
        }
    }

    /// A resident memtable whose vector index answers nothing still serves an
    /// LSM vector search: Lance compares every row instead.
    #[tokio::test]
    async fn lsm_vector_search_compares_every_row_when_no_resident_index_answers() {
        let dir = tempdir().unwrap();
        let mut registry = lance::dataset::mem_wal::MemIndexRegistry::default();
        registry.replace_plugin(Arc::new(AnswersNothing)).unwrap();
        let table = lsm_vector_table(dir.path(), Some(registry)).await;
        assert_eq!(nearest_ids(&table).await, vec![9999]);

        // The second page starts after the memtable row.
        let page = table
            .query()
            .nearest_to(&[1000.0_f32; 8])
            .unwrap()
            .limit(2)
            .offset(1);
        assert_eq!(
            collect_ids(page.execute().await.unwrap()).await,
            vec![255, 254]
        );
    }

    /// Claims the base table's bitmap index and keeps it as a B-tree.
    #[derive(Debug)]
    struct BitmapAsBTree;

    #[derive(Debug)]
    struct BitmapAsBTreeIndex(lance::dataset::mem_wal::index::BTreeMemIndex);

    fn btree_plugin() -> Arc<dyn lance::dataset::mem_wal::index::MemIndexPlugin> {
        lance::dataset::mem_wal::MemIndexRegistry::default()
            .plugin_for_details_url("/lance.table.BTreeIndexDetails")
            .unwrap()
            .clone()
    }

    #[async_trait::async_trait]
    impl lance::dataset::mem_wal::index::MemIndexPlugin for BitmapAsBTree {
        fn name(&self) -> &str {
            "BitmapAsBTree"
        }
        fn details_message(&self) -> &str {
            "BitmapIndexDetails"
        }
        fn flush_index_type(&self) -> lance_index::IndexType {
            lance_index::IndexType::Bitmap
        }
        fn training_criteria(&self) -> lance_index::scalar::registry::TrainingCriteria {
            use lance_index::scalar::registry::{TrainingCriteria, TrainingOrdering};
            TrainingCriteria::new(TrainingOrdering::Values).with_row_addr()
        }
        fn validate(
            &self,
            ctx: &lance::dataset::mem_wal::index::MemIndexBuildContext<'_>,
        ) -> lance_core::Result<()> {
            btree_plugin().validate(ctx)
        }
        fn create(
            &self,
            ctx: &lance::dataset::mem_wal::index::MemIndexBuildContext<'_>,
        ) -> lance_core::Result<Arc<dyn lance::dataset::mem_wal::index::MemIndex>> {
            let (column, field_id) = ctx.single_column()?;
            Ok(Arc::new(BitmapAsBTreeIndex(
                lance::dataset::mem_wal::index::BTreeMemIndex::new(field_id, column.to_string()),
            )))
        }
    }

    #[async_trait::async_trait]
    impl lance::dataset::mem_wal::index::MemIndex for BitmapAsBTreeIndex {
        fn columns(&self) -> &[String] {
            self.0.columns()
        }
        fn can_answer(&self, query: &dyn lance::dataset::mem_wal::index::MemQuery) -> bool {
            self.0.can_answer(query)
        }
        fn insert(&self, batch: &RecordBatch, row_offset: u64) -> lance_core::Result<()> {
            self.0.insert(batch, row_offset)
        }
        fn resident_bytes(&self) -> usize {
            self.0.resident_bytes()
        }
        fn search(
            &self,
            query: &dyn lance::dataset::mem_wal::index::MemQuery,
            ctx: &lance::dataset::mem_wal::index::SearchContext,
        ) -> lance_core::Result<Option<lance::dataset::mem_wal::index::MemMatches>> {
            self.0.search(query, ctx)
        }
        async fn flush(
            &self,
            ctx: &lance::dataset::mem_wal::index::FlushContext<'_>,
        ) -> lance_core::Result<lance::dataset::mem_wal::index::FlushOutcome> {
            Ok(lance::dataset::mem_wal::index::FlushOutcome::from_batches(
                self.0.to_training_batches(ctx.batch_size)?,
            ))
        }
    }

    /// A kind Lance has no memtable index for is refused when named until the
    /// table's registry maintains it; then it is maintained, flushed into each
    /// SSTable, and answers searches on the SSTables.
    #[tokio::test]
    async fn lsm_maintains_an_index_kind_from_the_tables_registry() {
        let dir = tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("t", id_region_reader(vec![(1, "us"), (2, "eu"), (3, "us")]))
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table
            .create_index(&["region"], crate::index::Index::Bitmap(Default::default()))
            .name("region_bitmap".to_string())
            .execute()
            .await
            .unwrap();
        let spec =
            || RTEWriteSpec::unsharded().with_maintained_indexes(vec!["region_bitmap".to_string()]);

        let refused = table.enable_rte(spec()).await.unwrap_err();
        assert!(
            refused.to_string().contains("region_bitmap")
                && refused
                    .to_string()
                    .contains("no registered plugin maintains"),
            "{refused:?}"
        );

        let registry = lance::dataset::mem_wal::MemIndexRegistry::default()
            .with_plugin(Arc::new(BitmapAsBTree))
            .unwrap();
        table.as_native().unwrap().set_mem_index_registry(registry);
        table.enable_rte(spec()).await.unwrap();

        // The registry is not stored with the table.
        let other = conn.open_table("t").execute().await.unwrap();
        let mut builder = other.merge_insert(&["id"]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let refused = builder
            .execute(id_region_reader(vec![(20, "us")]))
            .await
            .unwrap_err();
        assert!(
            refused
                .to_string()
                .contains("no registered plugin maintains"),
            "{refused:?}"
        );

        let mut builder = table.merge_insert(&["id"]);
        builder
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        builder
            .execute(id_region_reader(vec![
                (10, "fresh"),
                (11, "fresh"),
                (12, "eu"),
            ]))
            .await
            .unwrap();

        let fresh = || async {
            let query = table.query().only_if("region = 'fresh'");
            let mut ids = collect_ids(query.execute().await.unwrap()).await;
            ids.sort_unstable();
            ids
        };
        assert_eq!(fresh().await, vec![10, 11]);
        let (_, _, memtables) = table
            .as_native()
            .unwrap()
            .dataset
            .shard_writer()
            .read_snapshot(&mem_wal_dir_id(&table).await)
            .await
            .unwrap()
            .expect("the merge opened a writer");
        let active = memtables.expect("the writer keeps memtables").active;
        assert!(
            active
                .index_store
                .index_names()
                .contains(&"region_bitmap".to_string()),
            "the memtable maintains the plugin's index: {:?}",
            active.index_store.index_names()
        );

        table.close_rte_writers().await.unwrap();
        assert_eq!(fresh().await, vec![10, 11]);
        assert_sstables_answer_through_region_bitmap(&table, vec![10, 11]).await;
    }

    /// The `dir_id` of the table's current MemWAL, read from storage.
    async fn mem_wal_dir_id(table: &Table) -> String {
        use lance::dataset::mem_wal::DatasetMemWalExt;

        lance::Dataset::open(&table.uri().await.unwrap())
            .await
            .unwrap()
            .mem_wal_index_details()
            .await
            .unwrap()
            .expect("the table has a MemWAL")
            .dir_id
    }

    /// The SSTables each shard's manifest publishes.
    async fn published_sstables(table: &Table) -> Vec<lance::Dataset> {
        use lance::dataset::mem_wal::ShardManifestStore;

        let uri = table.uri().await.unwrap();
        let (store, base) = lance_io::storage::Storage::from_uri(&uri).await.unwrap();
        let dir_id = mem_wal_dir_id(table).await;
        let mem_wal = std::path::Path::new(&uri)
            .join(lance::dataset::mem_wal::util::mem_wal_dir_name(&dir_id));
        let mut sstables = Vec::new();
        for shard in std::fs::read_dir(&mem_wal).unwrap() {
            let Ok(shard_id) = shard.unwrap().file_name().to_string_lossy().parse() else {
                continue;
            };
            let manifest = ShardManifestStore::new(store.clone(), &base, &dir_id, shard_id, 2)
                .latest()
                .await
                .unwrap()
                .expect("a shard directory has a manifest");
            for sstable in manifest.sstables {
                let path = mem_wal.join(shard_id.to_string()).join(&sstable.path);
                sstables.push(lance::Dataset::open(path.to_str().unwrap()).await.unwrap());
            }
        }
        sstables
    }

    /// Every published SSTable carries `region_bitmap` as a bitmap index on
    /// `region`, and a search for `region = 'fresh'` on it uses that index.
    async fn assert_sstables_answer_through_region_bitmap(table: &Table, fresh: Vec<i64>) {
        use lance::index::DatasetIndexExt;

        let sstables = published_sstables(table).await;
        assert!(
            !sstables.is_empty(),
            "closing the writer flushed an SSTable"
        );
        let mut found = Vec::new();
        for sstable in sstables {
            let region = sstable.schema().field("region").unwrap().id;
            let indices = sstable.load_indices().await.unwrap();
            let index = indices
                .iter()
                .find(|index| index.name == "region_bitmap")
                .expect("the SSTable carries the index the plugin trained");
            assert_eq!(index.fields, vec![region]);
            assert!(
                index
                    .index_details
                    .as_ref()
                    .is_some_and(|details| details.type_url.ends_with("BitmapIndexDetails")),
                "{:?}",
                index.index_details
            );

            let mut scan = sstable.scan();
            scan.filter("region = 'fresh'").unwrap();
            let plan = scan.explain_plan(false).await.unwrap();
            assert!(plan.contains("ScalarIndexQuery"), "{plan}");
            let batch = scan.try_into_batch().await.unwrap();
            found.extend(
                batch["id"]
                    .as_primitive::<Int64Type>()
                    .values()
                    .iter()
                    .copied(),
            );
        }
        found.sort_unstable();
        assert_eq!(found, fresh);
    }

    /// Under the default set, a kind only the registry maintains is picked up
    /// when its index is created after the writer opened, and the table's
    /// clones share the registry.
    #[tokio::test]
    async fn lsm_default_set_maintains_a_registry_kind_created_while_writing() {
        let dir = tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("t", id_region_reader(vec![(1, "us"), (2, "eu")]))
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        let registry = lance::dataset::mem_wal::MemIndexRegistry::default()
            .with_plugin(Arc::new(BitmapAsBTree))
            .unwrap();
        table.as_native().unwrap().set_mem_index_registry(registry);
        let clone = table.clone();
        assert!(
            clone
                .as_native()
                .unwrap()
                .mem_index_registry()
                .plugin_for_details_url("/lance.table.BitmapIndexDetails")
                .is_some(),
            "a clone shares the handle's registry"
        );
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        let upsert = |rows: Vec<(i64, &'static str)>| {
            let table = table.clone();
            async move {
                let mut builder = table.merge_insert(&["id"]);
                builder
                    .when_matched_update_all(None)
                    .when_not_matched_insert_all();
                builder.execute(id_region_reader(rows)).await.unwrap();
            }
        };
        // Opens the writer before the table has a bitmap index.
        upsert(vec![(3, "us")]).await;
        table
            .create_index(&["region"], crate::index::Index::Bitmap(Default::default()))
            .name("region_bitmap".to_string())
            .execute()
            .await
            .unwrap();
        upsert(vec![(10, "fresh"), (11, "fresh")]).await;

        let (_, _, memtables) = table
            .as_native()
            .unwrap()
            .dataset
            .shard_writer()
            .read_snapshot(&mem_wal_dir_id(&table).await)
            .await
            .unwrap()
            .expect("the merge opened a writer");
        let active = memtables.expect("the writer keeps memtables").active;
        assert!(
            active
                .index_store
                .index_names()
                .contains(&"region_bitmap".to_string()),
            "the open writer picked up the new index: {:?}",
            active.index_store.index_names()
        );

        table.close_rte_writers().await.unwrap();
        // Only the SSTable written after the index exists carries it.
        let sstables = published_sstables(&table).await;
        let mut carrying = 0;
        for sstable in &sstables {
            use lance::index::DatasetIndexExt;
            if sstable
                .load_indices()
                .await
                .unwrap()
                .iter()
                .any(|index| index.name == "region_bitmap")
            {
                carrying += 1;
            }
        }
        assert!(
            carrying >= 1,
            "{} SSTables, none carry the index",
            sstables.len()
        );
    }

    #[tokio::test]
    async fn lsm_cosine_distance_scale_and_mixed_tier_ordering() {
        use arrow::array::{
            FixedSizeListArray, FixedSizeListBuilder, Float32Array, Float32Builder,
        };
        use arrow::datatypes::Float32Type;

        use crate::index::Index;
        use crate::index::vector::IvfPqIndexBuilder;
        use datafusion_physical_plan::{ExecutionPlan, displayable};
        use lance::io::exec::ANNIvfSubIndexExec;
        use std::any::Any;

        const DIM: usize = 8;
        const N: usize = 256;

        fn normalized_vector(state: &mut u64) -> Vec<f32> {
            let mut vector = (0..DIM)
                .map(|_| {
                    *state = state
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1);
                    ((*state >> 32) as u32 as f32 / u32::MAX as f32) * 2.0 - 1.0
                })
                .collect::<Vec<_>>();
            let norm = vector.iter().map(|value| value * value).sum::<f32>().sqrt();
            vector.iter_mut().for_each(|value| *value /= norm);
            vector
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "vec",
                DataType::FixedSizeList(
                    Arc::new(Field::new("item", DataType::Float32, true)),
                    DIM as i32,
                ),
                false,
            ),
        ]));
        let make_batch = |rows: Vec<(i64, Vec<f32>)>| {
            let ids = rows.iter().map(|(id, _)| *id).collect::<Vec<_>>();
            let mut vectors = FixedSizeListBuilder::new(Float32Builder::new(), DIM as i32);
            for (_, vector) in &rows {
                vectors.values().append_slice(vector);
                vectors.append(true);
            }
            RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(ids)), Arc::new(vectors.finish())],
            )
            .unwrap()
        };
        let first_result = |batches: &[RecordBatch]| {
            let batch = &batches[0];
            let id = batch["id"].as_primitive::<Int64Type>().value(0);
            let distance = batch["_distance"].as_primitive::<Float32Type>().value(0);
            (id, distance)
        };

        let mut state = 42;
        let base_rows = (0..N)
            .map(|id| (id as i64, normalized_vector(&mut state)))
            .collect::<Vec<_>>();
        let query = normalized_vector(&mut state);

        let dir = tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let base = make_batch(base_rows.clone());
        let reader: Box<dyn RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![Ok(base)], schema.clone()));
        let table = conn
            .create_table("cosine_lsm", reader)
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table
            .create_index(
                &["vec"],
                Index::IvfPq(
                    IvfPqIndexBuilder::default()
                        .distance_type(crate::DistanceType::Cosine)
                        .num_partitions(1)
                        .num_sub_vectors(1),
                ),
            )
            .name("vec_cosine".to_string())
            .execute()
            .await
            .unwrap();
        table
            .enable_rte(
                RTEWriteSpec::unsharded().with_maintained_indexes(vec!["vec_cosine".to_string()]),
            )
            .await
            .unwrap();

        let base_only = table
            .query()
            .nearest_to(query.as_slice())
            .unwrap()
            .limit(1)
            .use_rte(false)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let (base_id, public_distance) = first_result(&base_only);
        let expected = 1.0
            - base_rows[base_id as usize]
                .1
                .iter()
                .zip(&query)
                .map(|(a, b)| a * b)
                .sum::<f32>();
        assert!((public_distance - expected).abs() < 1e-5);

        let bounded = table
            .query()
            .nearest_to(query.as_slice())
            .unwrap()
            .use_rte(true)
            .distance_range(Some(0.2), Some(0.5));
        let error = bounded
            .execute()
            .await
            .err()
            .expect("RTE must reject bounds");
        assert!(matches!(error, Error::NotSupported { .. }));
        assert!(
            error
                .to_string()
                .contains("distance_range on vector search")
        );

        let lsm = table
            .query()
            .nearest_to(query.as_slice())
            .unwrap()
            .limit(1)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let (lsm_id, lsm_distance) = first_result(&lsm);
        assert_eq!(lsm_id, base_id);
        assert!(
            (lsm_distance - public_distance).abs() < 1e-5,
            "LSM cosine distance {lsm_distance} did not use the public scale {public_distance}"
        );

        // Add an exact memtable result whose distance lies between the public ANN
        // score and its doubled internal score. Correctly normalized plans still
        // rank the ANN row first; mixed units would incorrectly rank this row first.
        assert!(public_distance > 0.0 && public_distance < 4.0 / 3.0);
        let memtable_distance = public_distance * 1.5;
        let cosine_similarity = 1.0 - memtable_distance;
        let mut orthogonal = normalized_vector(&mut state);
        let projection = orthogonal
            .iter()
            .zip(&query)
            .map(|(left, right)| left * right)
            .sum::<f32>();
        for (value, query_value) in orthogonal.iter_mut().zip(&query) {
            *value -= projection * query_value;
        }
        let norm = orthogonal
            .iter()
            .map(|value| value * value)
            .sum::<f32>()
            .sqrt();
        orthogonal.iter_mut().for_each(|value| *value /= norm);
        let sine = (1.0 - cosine_similarity * cosine_similarity).sqrt();
        let memtable_vector = query
            .iter()
            .zip(&orthogonal)
            .map(|(query_value, orthogonal_value)| {
                cosine_similarity * query_value + sine * orthogonal_value
            })
            .collect::<Vec<_>>();

        let mut merge = table.merge_insert(&[]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let memtable = make_batch(vec![(N as i64, memtable_vector)]);
        merge
            .execute(Box::new(RecordBatchIterator::new(
                vec![Ok(memtable)],
                schema.clone(),
            )))
            .await
            .unwrap();

        let mixed = table
            .query()
            .nearest_to(query.as_slice())
            .unwrap()
            .limit(1)
            .use_rte(true)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let (mixed_id, mixed_distance) = first_result(&mixed);
        assert_eq!(
            mixed_id, base_id,
            "mixed LSM tiers must compare ANN and exact distances in public units"
        );
        assert!((mixed_distance - public_distance).abs() < 1e-5);

        // Re-ingest every base row so the flushed SSTable generation owns a
        // complete copy of the dataset. ANN ranking of the rebuilt index is an
        // independent approximation, so exact row parity with the base scan is
        // not guaranteed.
        let mut merge = table.merge_insert(&[]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let upsert_batch = make_batch(base_rows.clone());
        merge
            .execute(Box::new(RecordBatchIterator::new(
                vec![Ok(upsert_batch)],
                schema.clone(),
            )))
            .await
            .unwrap();
        assert!(
            base_rows.iter().any(|(id, _)| *id == base_id),
            "upsert source must still contain the nearest base row"
        );

        table.close_rte_writers().await.unwrap();
        let sstables = published_sstables(&table).await;
        assert_eq!(sstables.len(), 1, "expected one published SSTable");
        assert_eq!(
            sstables[0].count_rows(None).await.unwrap(),
            N + 1,
            "published SSTable must contain the complete replacement fixture"
        );

        // The public query sets no explicit refine factor. Because the upsert
        // rewrote every base id, a newer generation exists, so the engine must
        // auto-refine ANN results over the published SSTable.
        let public_query = table.query().nearest_to(query.as_slice()).unwrap().limit(1);

        fn collect_ann_nodes<'a>(
            node: &'a dyn ExecutionPlan,
            target_uri: &str,
            out: &mut Vec<&'a ANNIvfSubIndexExec>,
        ) {
            // Local datasets may report their path with a different separator on Windows.
            if let Some(ann) = (node as &dyn Any).downcast_ref::<ANNIvfSubIndexExec>()
                && std::path::Path::new(ann.dataset().uri()) == std::path::Path::new(target_uri)
            {
                out.push(ann);
            }
            for child in node.children() {
                collect_ann_nodes(child.as_ref(), target_uri, out);
            }
        }

        let plan = public_query
            .create_plan(crate::query::QueryExecutionOptions::default())
            .await
            .unwrap();
        let mut ann_nodes = Vec::new();
        collect_ann_nodes(plan.as_ref(), sstables[0].uri(), &mut ann_nodes);
        assert!(
            !ann_nodes.is_empty(),
            "public plan must contain an ANN sub-index over the published SSTable"
        );
        assert_eq!(
            ann_nodes[0].query().refine_factor,
            Some(1),
            "engine must auto-refine the SSTable ANN results"
        );
        println!(
            "RTE LSM public query plan:\n{}",
            displayable(plan.as_ref()).indent(true)
        );

        // Execute the same public query.
        let published = public_query
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let (published_id, published_distance) = first_result(&published);
        assert!(
            (0_i64..=N as i64).contains(&published_id),
            "SSTable result id {published_id} must belong to the complete 0..={N} replacement fixture"
        );

        // The maintained ANN index may rank near-tied rows differently than
        // the base scan, so the durable contract is distance correctness: the
        // auto-refined result carries its own stored vector, and the query
        // returns the analytical cosine distance of that exact vector.
        let expected_distance = {
            let published_vec = published[0]["vec"]
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .unwrap()
                .values()
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap();
            // The query is a unit vector, so cosine distance is 1 - cos(q, v).
            let dot = (0..DIM)
                .map(|index| query[index] * published_vec.value(index))
                .sum::<f32>();
            let norm = (0..DIM)
                .map(|index| published_vec.value(index) * published_vec.value(index))
                .sum::<f32>()
                .sqrt();
            1.0 - dot / norm
        };
        assert!(
            expected_distance > 0.0 && expected_distance.is_finite(),
            "independent cosine oracle is degenerate: {expected_distance}"
        );
        assert!(
            (published_distance - expected_distance).abs() < 1e-5,
            "SSTable ANN distance {published_distance} must match the analytical cosine distance {expected_distance} of its returned vector"
        );
        println!(
            "sstable_uri={} ann_nodes={} refine_factor={:?} observed_distance={} expected_cosine={}",
            sstables[0].uri(),
            ann_nodes.len(),
            ann_nodes[0].query().refine_factor,
            published_distance,
            expected_distance,
        );
    }
}
