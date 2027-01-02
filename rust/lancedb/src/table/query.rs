// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{borrow::Cow, sync::Arc};

pub(crate) mod direct_take;
mod fast_search;
pub(crate) mod lsm;
pub(crate) mod subquery_filter;
mod subquery_names;
mod tokenizer_models;

pub(crate) use subquery_filter::PreparedSubquery;

use super::NativeTable;
use super::datafusion::{
    is_row_version_column, references_row_version, supports_row_version_columns,
};
use crate::connection::NamespaceClientPushdownOperation;
use crate::error::{Error, Result};
use crate::expr::{expr_to_sql_string, resolve_filter_expr};
use crate::index::IndexType;
use crate::index::scalar::{FtsQuery, MatchQuery};
use crate::query::{
    ColumnOrdering, DEFAULT_TOP_K, MetadataRequest, PaginationError, QueryExecutionOptions,
    QueryFilter, QueryRequest, QueryResult, Select, TrackTotalHits, VectorQueryRequest,
    validate_pagination_request,
};
use crate::utils::{MaxBatchLengthStream, TimeoutStream};
use arrow::array::{AsArray, FixedSizeListArray, FixedSizeListBuilder, Float32Builder};
use arrow::datatypes::{Float32Type, Float64Type};
use arrow_array::Array;
use arrow_schema::{DataType, Field, Schema, SortOptions};
use datafusion_common::ScalarValue;
use datafusion_common::tree_node::TreeNode;
use datafusion_common::{Column, DataFusionError, SchemaError};
use datafusion_physical_expr::expressions::{Column as PhysicalColumn, Literal};
use datafusion_physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::repartition::RepartitionExec;
use datafusion_physical_plan::sorts::sort::SortExec;
use datafusion_physical_plan::union::UnionExec;
use futures::TryStreamExt;
use lance::dataset::mem_wal::DatasetMemWalExt;
use lance::dataset::scanner::DatasetRecordBatchStream;
use lance::dataset::scanner::Scanner;
use lance::index::DatasetIndexExt;
use lance::index::DatasetIndexInternalExt;
use lance::io::exec::{ANNIvfBatchExec, QUERY_INDEX_COL};
use lance_core::datatypes::{escape_field_path_for_project, format_field_path};
use lance_core::{ROW_CREATED_AT_VERSION, ROW_LAST_UPDATED_AT_VERSION};
use lance_datafusion::exec::{analyze_plan as lance_analyze_plan, execute_plan};
use lance_datafusion::projection::ProjectionPlan;
use lance_index::metrics::NoOpMetricsCollector;
use lance_index::scalar::FullTextSearchQuery;
use lance_namespace::LanceNamespace;
use lance_namespace::models::{
    CountTableRowsRequest, QueryTableRequest as NsQueryTableRequest, QueryTableRequestColumns,
    QueryTableRequestFullTextQuery, QueryTableRequestVector, StringFtsQuery, StructuredFtsQuery,
};
use roaring::RoaringBitmap;

#[derive(Debug, Clone)]
pub enum AnyQuery {
    Query(QueryRequest),
    VectorQuery(VectorQueryRequest),
}

impl AnyQuery {
    pub(crate) fn base(&self) -> &QueryRequest {
        match self {
            Self::Query(query) => query,
            Self::VectorQuery(query) => &query.base,
        }
    }

    fn base_mut(&mut self) -> &mut QueryRequest {
        match self {
            Self::Query(query) => query,
            Self::VectorQuery(query) => &mut query.base,
        }
    }

    fn requests_row_address(&self) -> bool {
        matches!(self, Self::Query(request)
            if request.with_row_address && request.full_text_search.is_none() && !request.has_take())
    }

    fn resolved_ordered_results(&self) -> bool {
        if self.base().ordered_results {
            return true;
        }
        let standalone_search = match self {
            Self::Query(base) => base.full_text_search.is_some() && !base.has_take(),
            Self::VectorQuery(vector) => {
                vector.query_vector.len() == 1 && vector.base.full_text_search.is_none()
            }
        };
        let base = self.base();
        !standalone_search
            || base.reranker.is_some()
            || base.offset.unwrap_or(0) > 0
            || base.order_by.as_ref().is_some_and(|keys| !keys.is_empty())
    }

    fn needs_sql_canonicalization(&self) -> bool {
        let base = self.base();
        matches!(
            &base.filter,
            Some(QueryFilter::Sql(predicate))
                if base.canonicalized_sql.as_deref() != Some(predicate.as_str())
        )
    }

    /// Canonicalize this query in place immediately before backend dispatch.
    pub(crate) fn canonicalize_in_place(&mut self) -> Result<()> {
        let ordered_results = self.resolved_ordered_results();
        let base = self.base_mut();
        base.ordered_results = ordered_results;
        if let Some(QueryFilter::Sql(predicate)) = &mut base.filter
            && base.canonicalized_sql.as_deref() != Some(predicate.as_str())
        {
            *predicate = crate::expr::canonicalize_sql_predicate(predicate)?;
            base.canonicalized_sql = Some(Arc::from(predicate.as_str()));
        }
        Ok(())
    }

    /// Canonicalize the query immediately before backend dispatch, borrowing
    /// unchanged queries without cloning.
    pub(crate) fn canonicalized(&self) -> Result<Cow<'_, Self>> {
        let ordered_results = self.resolved_ordered_results();
        if ordered_results == self.base().ordered_results && !self.needs_sql_canonicalization() {
            return Ok(Cow::Borrowed(self));
        }
        let mut query = self.clone();
        query.canonicalize_in_place()?;
        Ok(Cow::Owned(query))
    }

    /// Consume and canonicalize the query in place without an extra clone.
    pub(crate) fn into_canonicalized(mut self) -> Result<Self> {
        self.canonicalize_in_place()?;
        Ok(self)
    }
}

//Decide between namespace or local
pub async fn execute_query(
    table: &NativeTable,
    query: &AnyQuery,
    options: QueryExecutionOptions,
) -> Result<DatasetRecordBatchStream> {
    if query.base().pagination.is_some() {
        return Err(Error::InvalidInput {
            message: "paginated queries require execute_page() or execute_with_metadata() to receive next_page_token".to_string(),
        });
    }
    options.validate_scan_memory_bounds()?;
    let query = query.canonicalized()?;
    // QueryTable pushdown runs the query server-side. The request carries
    // the handle's branch and explicitly pinned version (see
    // `convert_to_namespace_query`), so branch and checked-out handles are
    // authorized and read server-side on the selected snapshot. Explicit
    // local scan memory bounds still require local Embedded execution
    // because NsQueryTableRequest has no scanner memory fields.
    if !options.has_scan_memory_bounds()
        && let Some(admission) = resolve_namespace_query_admission(table, query.as_ref()).await?
        && let Some(ref namespace_client) = table.namespace_client
    {
        return execute_namespace_query(
            table,
            namespace_client.clone(),
            query.as_ref(),
            admission.resolved_vector_column,
            options,
        )
        .await;
    }
    execute_generic_query(table, query.as_ref(), options).await
}

struct NamespaceQueryAdmission {
    resolved_vector_column: Option<String>,
}

fn allows_namespace_query(table: &NativeTable, query: &AnyQuery) -> bool {
    // Branch and pinned-version handles are admitted: the outgoing request
    // carries `branch` and the explicitly pinned `version`, so the server
    // authorizes and reads the selected snapshot. Live handles send no
    // version and read the branch's latest.
    table
        .pushdown_operations
        .contains(&NamespaceClientPushdownOperation::QueryTable)
        && table.namespace_client.is_some()
        && !requires_local_namespace_execution(query)
}

/// The snapshot to analyze a hybrid query on, if the table pushes queries to a
/// namespace.
///
/// The namespace QueryTable protocol has no plan analysis, so both searches run
/// in Embedded. For a branch or a pinned version, that would read the selected
/// snapshot without server authorization or auditing, so it returns an error.
/// Live handles on main keep the Embedded behavior. This matches
/// `_check_analyze_plan_allowed` in Python.
///
/// Run both searches on the returned snapshot: a concurrent checkout can change
/// what the caller's handle selects after this check.
pub(crate) async fn hybrid_analysis_snapshot(
    table: &NativeTable,
) -> Result<Option<Arc<dyn super::BaseTable>>> {
    if table.namespace_client.is_none()
        || !table
            .pushdown_operations
            .contains(&NamespaceClientPushdownOperation::QueryTable)
    {
        return Ok(None);
    }
    // Keeps an explicit pin of the handle, and reports none for a live one.
    let snapshot = table.dataset.new_query_snapshot().await?;
    let selector = match snapshot.snapshot_selectors() {
        (Some(branch), _) => format!("branch '{branch}'"),
        (None, Some(version)) => format!("version {version}"),
        (None, None) => {
            let mut snapshot = table.with_dataset(snapshot);
            snapshot
                .pushdown_operations
                .remove(&NamespaceClientPushdownOperation::QueryTable);
            return Ok(Some(Arc::new(snapshot)));
        }
    };
    Err(Error::NotSupported {
        message: format!(
            "cannot analyze a hybrid query on {selector} with QueryTable pushdown configured: \
             the namespace QueryTable protocol has no plan analysis, so the query would run in \
             Embedded without server authorization or auditing. Use explain_plan to inspect the \
             plans without executing the query"
        ),
    })
}

/// A sibling table handle pinned to `version` on the handle's current
/// branch, so namespace requests built from it carry that version
/// selector and read one snapshot server-side.
///
/// The sibling always wraps an independent snapshot state, even when
/// the handle is already pinned to `version`: returning a clone of
/// the caller's handle would share its mutable state, so a checkout
/// of the original handle between two requests built from the clone
/// could retarget the second request to another snapshot.
pub(crate) async fn pinned_namespace_table(
    table: &NativeTable,
    version: u64,
) -> Result<NativeTable> {
    let (branch, _) = table.dataset.snapshot_selectors();
    pinned_namespace_table_on_branch(table, branch, version).await
}

/// A sibling table handle pinned to `version` on `branch`, wrapping an
/// independent snapshot state (see [`pinned_namespace_table`]).
pub(crate) async fn pinned_namespace_table_on_branch(
    table: &NativeTable,
    branch: Option<String>,
    version: u64,
) -> Result<NativeTable> {
    let wrapper = table.dataset.new_snapshot(None).await?;
    let (snapshot_branch, snapshot_version) = wrapper.snapshot_selectors();
    if snapshot_branch != branch || snapshot_version != Some(version) {
        wrapper
            .as_time_travel(lance::dataset::refs::Ref::Version(branch, Some(version)))
            .await?;
    }
    Ok(table.with_dataset(wrapper))
}

pub(crate) async fn hybrid_base_snapshot(
    table: &NativeTable,
    fts: &AnyQuery,
    vector: &AnyQuery,
) -> Result<Option<Arc<dyn super::BaseTable>>> {
    // Only leave hybrid queries on the namespace pushdown path when both
    // legs are eligible; if either leg falls back locally (for example, a
    // binary vector column), pin both legs to one local snapshot below so
    // they cannot read different versions.
    if resolve_namespace_query_admission(table, fts)
        .await?
        .is_some()
        && resolve_namespace_query_admission(table, vector)
            .await?
            .is_some()
    {
        // Both legs push down. Bind them to one independent snapshot
        // handle before either executes: both requests then carry the
        // same branch/version selectors and read one snapshot
        // server-side. The snapshot handle wraps its own state, so a
        // checkout of the caller's handle between the legs cannot
        // retarget the second leg; this holds for checked-out handles
        // too, whose pin lives in the same mutable state a checkout
        // rewrites. The pin resolves from the handle's currently
        // visible snapshot (its cached branch version, after any
        // read-consistency refresh in `new_snapshot`), so commits
        // after the pin do not affect the query; callers refresh the
        // handle (`checkout_latest`, an explicit `checkout(version)`,
        // or reopening the table) to read a fresher snapshot. See
        // `VectorQuery::execute_hybrid`.
        let pinned = table.with_dataset(table.dataset.new_snapshot(None).await?);
        return Ok(Some(Arc::new(pinned)));
    }
    let snapshot = table.dataset.new_query_snapshot().await?;
    // A dataset snapshot does not freeze live RTE memtables. This only
    // provides snapshot consistency for the Embedded base-table path.
    if vector.base().use_rte != Some(false)
        && (vector.base().use_rte == Some(true)
            || snapshot
                .get()
                .await?
                .mem_wal_index_details()
                .await?
                .is_some())
    {
        return Ok(None);
    }
    let mut pinned = table.with_dataset(snapshot);
    pinned
        .pushdown_operations
        .remove(&NamespaceClientPushdownOperation::QueryTable);
    Ok(Some(Arc::new(pinned)))
}

async fn resolve_namespace_query_admission(
    table: &NativeTable,
    query: &AnyQuery,
) -> Result<Option<NamespaceQueryAdmission>> {
    if !allows_namespace_query(table, query) {
        return Ok(None);
    }
    // An RTE write spec means reads auto-route through the LSM scanner in
    // `create_plan` even when `use_rte` is unset. The namespace request has no
    // use_rte field, so pushing the default query down would silently omit
    // un-compacted rows — force local execution whenever a spec is installed.
    let dataset = table.dataset.get().await?;
    if dataset.mem_wal_index_details().await?.is_some() {
        return Ok(None);
    }
    if !supports_row_version_columns(&dataset)
        && matches!(&query.base().filter, Some(QueryFilter::Sql(sql)) if sql_may_reference_row_version(sql))
    {
        // Bind the predicate against the local snapshot before deciding whether
        // it needs a version column. The namespace plan is opaque to us.
        return Ok(None);
    }
    validate_row_version_scan(&dataset, query.base(), None, false)?;
    let mut resolved_vector_column = None;
    if let AnyQuery::VectorQuery(vq) = query
        && let Some(first_vector) = vq.query_vector.first()
    {
        let dim = query_vector_dimension(first_vector);
        let Ok((column, vector_type, element_type)) =
            vq.resolve_vector_column(dataset.schema(), dim)
        else {
            return Ok(None);
        };
        // Namespace QueryTable only accepts Float32 queries against
        // FixedSizeList<Float32> columns; keep binary/Float16/Float64 casts
        // and List multivector columns on the local Embedded path.
        if !matches!(element_type, DataType::Float32) || matches!(vector_type, DataType::List(_)) {
            return Ok(None);
        }
        if vq.column.is_none() {
            resolved_vector_column = Some(column);
        }
    }
    Ok(Some(NamespaceQueryAdmission {
        resolved_vector_column,
    }))
}

#[cfg(test)]
async fn can_execute_namespace_query(table: &NativeTable, query: &AnyQuery) -> Result<bool> {
    Ok(resolve_namespace_query_admission(table, query)
        .await?
        .is_some())
}

pub(crate) fn requires_local_namespace_execution(query: &AnyQuery) -> bool {
    let base = query.base();
    // DirectoryNamespace::query_table treats k = 0 as unbounded for non-vector scans
    // (including FTS) and falls back to k = 10 for vector queries.
    if base.limit == Some(0) {
        return true;
    }

    // QueryTable rejects dynamic projections, treats empty projections as all
    // columns, serializes Select::Expr into an unordered HashMap of aliases,
    // and always auto-projects search scores.
    if matches!(&base.select, Select::Dynamic(_))
        || matches!(&base.select, Select::Columns(cols) if cols.is_empty())
        || matches!(&base.select, Select::Expr(pairs) if pairs.is_empty() || pairs.len() > 1)
        || (base.disable_scoring_autoprojection
            && (base.full_text_search.is_some() || matches!(query, AnyQuery::VectorQuery(_))))
    {
        return true;
    }

    // The namespace QueryTable request cannot represent Substrait filters,
    // approx_mode, search_effort, query_parallelism, use_rte, order_by,
    // scan_in_order, use_scalar_index, ignored_scalar_indices or row addresses.
    // RTE read routing lives only in `create_plan`, so a pushed-down query would
    // return stale base-only data.
    // Dropping order_by changes the top-K rows, and dropping scan_in_order loses
    // the guarantee of manifest order.
    if matches!(base.filter, Some(QueryFilter::Substrait(_)))
        || subquery_filter::predicate(query.base().filter.as_ref()).is_some()
        || query.requests_row_address()
        || query.base().disable_namespace_pushdown
        || query.base().reranker.is_some()
        || query.base().use_rte.is_some()
        || query.base().has_take()
        || query.base().scan_in_order == Some(true)
        || query.base().use_scalar_index == Some(false)
        || !query.base().ignored_scalar_indices.is_empty()
        || query
            .base()
            .order_by
            .as_ref()
            .is_some_and(|order_by| !order_by.is_empty())
    {
        return true;
    }

    // wand_factor=1.0 is equivalent to the default (None), so it can use
    // namespace pushdown. Only non-default factors require local execution
    // because QueryTable cannot represent wand_factor. Non-default factors
    // are currently rejected by the public API
    if query
        .base()
        .full_text_search
        .as_ref()
        .and_then(|fts| fts.wand_factor)
        .is_some_and(|wf| wf != 1.0)
    {
        return true;
    }

    // Namespace QueryTable has no field for FullTextSearchQuery.limit, so fall back
    // to local execution when an explicit FTS limit is set.
    if query
        .base()
        .full_text_search
        .as_ref()
        .and_then(|fts| fts.limit)
        .is_some()
    {
        return true;
    }

    if query
        .base()
        .full_text_search
        .as_ref()
        .and_then(|fts| unsupported_namespace_fts_feature(&fts.query))
        .is_some()
    {
        return true;
    }

    if exceeds_namespace_i32_bounds(query) {
        return true;
    }

    matches!(
        query,
        AnyQuery::Query(query)
            if query.fast_search && query.full_text_search.is_some()
    ) || matches!(
        query,
        AnyQuery::VectorQuery(vector_query)
            if vector_query.approx_mode.is_some()
                || vector_query.search_effort.is_some()
                || vector_query.query_parallelism.is_some()
                // DirectoryNamespace sends k=limit and skips offset candidates,
                // truncating single- and multi-vector pages when offset > 0.
                || vector_query.base.offset.is_some_and(|offset| offset > 0)
                // Preserve Embedded fast_search metric-mismatch validation (#5169).
                || (vector_query.base.fast_search
                    && vector_query.use_index
                    && vector_query.distance_type.is_some())
                || (!vector_query.query_vector.is_empty()
                    && vector_query
                        .query_vector
                        .iter()
                        .any(|arr| !is_namespace_pushdown_query_vector(arr)))
    )
}

fn query_vector_dimension(arr: &Arc<dyn arrow_array::Array>) -> usize {
    arr.as_any()
        .downcast_ref::<arrow_array::FixedSizeListArray>()
        .map(|fsl| fsl.value_length() as usize)
        .unwrap_or_else(|| arr.len())
}

fn is_namespace_pushdown_query_vector(arr: &Arc<dyn arrow_array::Array>) -> bool {
    if arr.as_any().is::<arrow_array::Float32Array>() {
        return !arr.is_empty();
    }
    if let Some(fsl) = arr
        .as_any()
        .downcast_ref::<arrow_array::FixedSizeListArray>()
    {
        return fsl.len() == 1
            && !fsl.values().is_empty()
            && fsl.values().as_any().is::<arrow_array::Float32Array>();
    }
    false
}

fn exceeds_namespace_i32_bounds(query: &AnyQuery) -> bool {
    let base = query.base();
    if base.limit.is_some_and(|v| i32::try_from(v).is_err())
        || base.offset.is_some_and(|v| i32::try_from(v).is_err())
    {
        return true;
    }
    matches!(
        query,
        AnyQuery::VectorQuery(vq)
            if vq.nprobes.is_some_and(|v| i32::try_from(v).is_err())
                || vq.minimum_nprobes.is_some_and(|v| i32::try_from(v).is_err())
                || vq.maximum_nprobes.is_some_and(|v| i32::try_from(v).is_err())
                || vq.ef.is_some_and(|v| i32::try_from(v).is_err())
                || vq.refine_factor.is_some_and(|v| i32::try_from(v).is_err())
    )
}

fn to_namespace_i32<T: TryInto<i32> + std::fmt::Display + Copy>(
    field: &str,
    value: T,
) -> Result<i32> {
    value.try_into().map_err(|_| Error::NotSupported {
        message: format!(
            "namespace QueryTable does not support {field} ({value}) above {}; execute the query locally",
            i32::MAX
        ),
    })
}

/// Returns whether an Embedded SQL filter needs cross-table eligibility resolution.
#[doc(hidden)]
pub fn uses_sql_subquery_filter(sql: &str) -> bool {
    subquery_filter::parse_predicate(sql).is_some()
}

pub(crate) async fn prepare_hybrid_subquery(
    table: &NativeTable,
    query: &QueryRequest,
    options: &QueryExecutionOptions,
) -> Result<Option<Arc<PreparedSubquery>>> {
    let Some(predicate) = subquery_filter::predicate(query.filter.as_ref()) else {
        return Ok(None);
    };
    query.check_filter()?;
    let dataset = table.dataset.get().await?;
    // Let create_plan report the ordinary validation error for an LSM scan.
    if query.use_rte == Some(true)
        || (query.use_rte.is_none() && dataset.mem_wal_index_details().await?.is_some())
    {
        return Ok(None);
    }
    Ok(Some(Arc::new(
        PreparedSubquery::try_new(table, dataset, query, predicate, true, options).await?,
    )))
}

pub async fn analyze_query_plan(
    table: &NativeTable,
    query: &AnyQuery,
    options: QueryExecutionOptions,
) -> Result<String> {
    let plan = create_plan(table, query, options).await?;
    Ok(lance_analyze_plan(plan, Default::default()).await?)
}

/// Reject requests that ask for storage order in a query shape that cannot
/// preserve it, or that also define a different result order.
fn validate_scan_in_order(query: &AnyQuery) -> Result<()> {
    if query.base().scan_in_order != Some(true) {
        return Ok(());
    }

    let ranked = match query {
        AnyQuery::VectorQuery(_) => true,
        AnyQuery::Query(query) => {
            query.full_text_search.is_some() || query.reranker.is_some() || query.norm.is_some()
        }
    };
    if ranked {
        return Err(Error::InvalidInput {
            message: "scan_in_order(true) is only supported for ordinary scans; vector, \
                      full-text, hybrid, and reranked queries return ranked results"
                .to_string(),
        });
    }

    if query
        .base()
        .order_by
        .as_ref()
        .is_some_and(|order_by| !order_by.is_empty())
    {
        return Err(Error::InvalidInput {
            message: "scan_in_order(true) conflicts with a nonempty order_by; remove the \
                      ordering to keep manifest order, or remove scan_in_order(true) to sort"
                .to_string(),
        });
    }

    if query.base().has_take() {
        return crate::query::validate_take_scan_in_order(query.base());
    }

    Ok(())
}

/// Local Execution Path (DataFusion)
async fn execute_generic_query(
    table: &NativeTable,
    query: &AnyQuery,
    options: QueryExecutionOptions,
) -> Result<DatasetRecordBatchStream> {
    let plan = create_plan_canonical(table, query, options.clone(), None).await?;
    let inner = execute_plan(plan, Default::default())?;
    let inner = MaxBatchLengthStream::new_boxed(inner, options.max_batch_length as usize);
    let inner = if let Some(timeout) = options.timeout {
        TimeoutStream::new_boxed(inner, timeout)
    } else {
        inner
    };
    Ok(DatasetRecordBatchStream::new(inner))
}

/// Returns the live row count of a fragment from manifest metadata when
/// trusted (non-empty data files, known `physical_rows`, known deletion count,
/// and no arithmetic underflow). Mirrors `lance-table-runtime`'s fast-path
/// trust rules.
fn trusted_fragment_live_rows(fragment: &lance_table::format::Fragment) -> Option<usize> {
    if fragment.files.is_empty() {
        return None;
    }
    let physical_rows = fragment.physical_rows?;
    let deleted_rows = match fragment.deletion_file.as_ref() {
        None => 0,
        Some(deletion_file) => deletion_file.num_deleted_rows?,
    };
    physical_rows.checked_sub(deleted_rows)
}

/// Compute `requested_top_k.min(dataset_row_count.max(1))` without calling
/// `Dataset::count_rows(None)` whenever manifest metadata is sufficient.
async fn clamp_vector_top_k(ds_ref: &lance::Dataset, requested_top_k: usize) -> Result<usize> {
    if requested_top_k <= 1 {
        return Ok(requested_top_k);
    }

    if ds_ref.count_fragments() == 0 {
        return Ok(1);
    }

    // Legacy manifests without `writer_version` may contain stale
    // `physical_rows` counts (lance#1531); only trust fragment counts when
    // `writer_version` is present.
    if ds_ref.manifest().writer_version.is_some() {
        let mut known_live_rows = 0usize;
        let mut all_known = true;
        for fragment in ds_ref.iter_fragments() {
            if let Some(rows) = trusted_fragment_live_rows(fragment) {
                known_live_rows = known_live_rows.saturating_add(rows);
                if known_live_rows >= requested_top_k {
                    return Ok(requested_top_k);
                }
            } else {
                all_known = false;
            }
        }
        if all_known {
            // Since `requested_top_k >= 2` and the loop did not return early,
            // `known_live_rows < requested_top_k`, so `known_live_rows.max(1)
            // <= requested_top_k`.
            return Ok(known_live_rows.max(1));
        }
    }

    Ok(requested_top_k.min(ds_ref.count_rows(None).await?.max(1)))
}

pub async fn create_plan(
    table: &NativeTable,
    query: &AnyQuery,
    options: QueryExecutionOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    let query = query.canonicalized()?;
    create_plan_canonical(table, query.as_ref(), options, None).await
}

fn selects_top_level(selected: &[String], matches_column: impl Fn(&str) -> bool) -> bool {
    selected.iter().any(|column| {
        matches_column(column)
            || (column.starts_with('`')
                && lance_core::datatypes::parse_field_path(column)
                    .is_ok_and(|parts| matches!(parts.as_slice(), [name] if matches_column(name))))
    })
}

fn sql_may_reference_row_version(sql: &str) -> bool {
    [ROW_CREATED_AT_VERSION, ROW_LAST_UPDATED_AT_VERSION]
        .iter()
        .any(|name| {
            sql.as_bytes()
                .windows(name.len())
                .any(|word| word.eq_ignore_ascii_case(name.as_bytes()))
        })
}

fn validate_row_version_scan(
    dataset: &Arc<lance::Dataset>,
    request: &QueryRequest,
    scanner: Option<&Scanner>,
    use_rte: bool,
) -> Result<()> {
    let supported_snapshot = supports_row_version_columns(dataset);
    if supported_snapshot && !use_rte {
        return Ok(());
    }

    let projects_row_version = match &request.select {
        Select::Columns(columns) => selects_top_level(columns, is_row_version_column),
        Select::Expr(expressions) => expressions
            .iter()
            .any(|(_, expr)| references_row_version(expr)),
        Select::Dynamic(expressions)
            if expressions
                .iter()
                .any(|(_, sql)| sql_may_reference_row_version(sql)) =>
        {
            // Bind with the same projection planner as the scanner. An output
            // alias or string literal containing a version name is not a read.
            let projection = ProjectionPlan::from_expressions(dataset.clone(), expressions)?;
            projection.physical_projection.with_row_created_at_version
                || projection
                    .physical_projection
                    .with_row_last_updated_at_version
        }
        _ => false,
    };
    let filters_row_version = match (&request.filter, scanner) {
        (Some(QueryFilter::Datafusion(expr)), _) => references_row_version(expr),
        (Some(QueryFilter::Sql(sql)), Some(scanner)) if sql_may_reference_row_version(sql) => {
            scanner
                .get_expr_filter()
                .map_err(|error| enrich_lance_field_not_found(error, dataset.schema()))?
                .as_ref()
                .is_some_and(references_row_version)
        }
        _ => false,
    };
    if !projects_row_version && !filters_row_version {
        return Ok(());
    }
    if !supported_snapshot {
        return Err(Error::InvalidInput {
            message: format!(
                "Row version columns require stable row IDs and Lance V2 storage at table version {}",
                dataset.version_id()
            ),
        });
    }
    Err(Error::NotSupported {
        message: "Row version columns require a base-table scan. Use use_rte(false) to read only the base table.".into(),
    })
}

async fn create_plan_canonical(
    table: &NativeTable,
    query: &AnyQuery,
    options: QueryExecutionOptions,
    parent_dataset: Option<&Arc<lance::Dataset>>,
) -> Result<Arc<dyn ExecutionPlan>> {
    options.validate_scan_memory_bounds()?;
    validate_scan_in_order(query)?;
    if query.base().pagination.is_some() {
        return Err(Error::pagination_unsupported(
            "create_plan, explain_plan, and analyze_plan do not support cursor pagination; use execute_page() or execute_with_metadata()",
        ));
    }
    if let AnyQuery::Query(request) = query
        && request.has_take()
    {
        return crate::query::create_take_plan(table, request, options, request.preserve_order)
            .await;
    }

    let with_row_address = query.requests_row_address();
    let base = query.base();
    let vector_query = match query {
        AnyQuery::VectorQuery(vq) => Some(vq),
        AnyQuery::Query(_) => None,
    };
    base.check_filter()?;
    if let Some(vq) = vector_query {
        vq.validate_search_effort()?;
        vq.validate_query_parallelism()?;
    }

    let ds_ref = match (parent_dataset, &base.prepared_subquery) {
        (Some(dataset), _) => Arc::clone(dataset),
        (None, Some(prepared)) => prepared.dataset.clone(),
        (None, None) => table.dataset.get().await?,
    };
    if let Some(fts) = &query.base().full_text_search {
        tokenizer_models::prepare(&ds_ref, &fts.query).await?;
    }

    // RTE read routing driven by `use_rte`:
    //   * unset  — route through the LSM scanner iff the table carries a write spec
    //   * Some(true)  — force RTE routing; error if the table has no write spec
    //   * Some(false) — read the base table only, bypassing the RTE
    // The LSM scanner surfaces in-flight `merge_insert` data (active/frozen
    // memtables + SSTables); validation and dispatch live in `lsm`.
    let has_spec = ds_ref.mem_wal_index_details().await?.is_some();
    let use_rte = match base.use_rte {
        Some(true) if !has_spec => {
            return Err(Error::InvalidInput {
                message: "use_rte(true) was set but the table has no RTE write spec; \
                    install one with enable_rte or leave use_rte unset"
                    .to_string(),
            });
        }
        Some(enable) => enable,
        None => has_spec,
    };
    if let Some(vq) = vector_query
        && vq.query_vector.iter().any(|vec| vec.null_count() > 0)
    {
        return Err(Error::InvalidInput {
            message: "query vector must not contain null values".into(),
        });
    }

    if use_rte {
        validate_row_version_scan(&ds_ref, base, None, true)?;
        options.reject_scan_memory_bounds_for(
            "MemWAL LSM / RTE scans; set use_rte(false) to scan the base table with local scanner memory bounds",
        )?;
        if with_row_address {
            return Err(Error::NotSupported {
                message: "with_row_address() requires a base-table scan. Use use_rte(false) to read only the base table.".into(),
            });
        }
        if subquery_filter::predicate(base.filter.as_ref()).is_some() {
            return Err(Error::NotSupported {
                message: "SQL subquery filters require a base table scan. Use use_rte(false) to search the base table.".into(),
            });
        }
        validate_ignored_scalar_indices(&ds_ref, &base.ignored_scalar_indices).await?;
        let lsm_query = match query {
            AnyQuery::VectorQuery(vq) => vq.clone(),
            AnyQuery::Query(q) => VectorQueryRequest::from_plain_query(q.clone()),
        };
        return lsm::create_lsm_plan(table, ds_ref, lsm_query).await;
    }

    let schema = ds_ref.schema();
    let mut query_vector = vector_query.and_then(|vq| vq.query_vector.first().cloned());
    let vector_column = match (vector_query, query_vector.as_ref()) {
        (Some(vq), Some(vector)) => Some(vq.resolve_vector_column(schema, vector.len())?),
        _ => None,
    };
    let mut is_batch_query = false;
    if let (Some(vq), Some((_, vector_type, element_type))) = (vector_query, &vector_column)
        && vq.query_vector.len() > 1
    {
        let is_list_vector = matches!(vector_type, DataType::List(_));
        vq.validate_rerank_batch(!is_list_vector)?;
        let is_binary = matches!(element_type, DataType::UInt8);
        if is_list_vector || (base.offset.unwrap_or(0) == 0 && !is_binary) {
            // Lance distinguishes these cases from the vector column type: a
            // list-like query against a List column is one multivector query,
            // while the same query against a FixedSizeList column is a batch of
            // independent queries. The batch path shares a single flat scan and
            // bounds retained candidate data instead of running one scan per
            // query vector.
            let vectors = vq
                .query_vector
                .iter()
                .map(|arr| arr.as_ref())
                .collect::<Vec<_>>();
            let dim = vectors[0].len();
            if let Some((query_index, actual_dim)) = vectors
                .iter()
                .enumerate()
                .find_map(|(index, vector)| (vector.len() != dim).then_some((index, vector.len())))
            {
                return Err(Error::InvalidInput {
                    message: format!(
                        "query vector at index {query_index} has dimension {actual_dim}, expected {dim}"
                    ),
                });
            }
            let mut fsl_builder = FixedSizeListBuilder::with_capacity(
                Float32Builder::with_capacity(dim * vectors.len()),
                dim as i32,
                vectors.len(),
            );
            for vec in vectors {
                let array =
                    vec.as_primitive_opt::<Float32Type>()
                        .ok_or_else(|| Error::InvalidInput {
                            message: "VectorQuery vector must be of type Float32".into(),
                        })?;
                if array.null_count() > 0 {
                    return Err(Error::InvalidInput {
                        message: "query vector must not contain null values".into(),
                    });
                }
                fsl_builder.values().append_slice(array.values());
                fsl_builder.append(true);
            }
            query_vector = Some(Arc::new(fsl_builder.finish()));
            is_batch_query = !is_list_vector;
        } else {
            // Lance's batch path has no per-query offset, and its binary path
            // requires primitive UInt8 queries rather than a fixed-size list.
            // Keep the prior plan shape for these cases so offsets are applied
            // per query and binary query vectors retain their primitive shape.
            // All children must use the dataset already selected by this plan.
            let parent_dataset = &ds_ref;
            // Each query only sorts its own rows, so select what the combined rows
            // are sorted by as well.
            let order_by = base.order_by.as_deref().unwrap_or_default();
            let select = select_with_order_keys(&base.select, order_by, schema)?;
            let generated_index = schema.field_case_insensitive(QUERY_INDEX_COL).is_none();
            let plan_futures = vq
                .query_vector
                .iter()
                .cloned()
                .enumerate()
                .map(|(index, query_vector)| {
                    let mut sub_query = vq.with_single_query_vector(query_vector);
                    sub_query.base.select = select.clone();
                    if generated_index {
                        project_query_index(&mut sub_query.base.select, index);
                    }
                    let options_ref = options.clone();
                    async move {
                        create_plan_canonical(
                            table,
                            &AnyQuery::VectorQuery(sub_query),
                            options_ref,
                            Some(parent_dataset),
                        )
                        .await
                    }
                })
                .collect::<Vec<_>>();
            let plans = futures::future::try_join_all(plan_futures).await?;
            return sort_by_order_keys(create_multi_vector_plan(plans)?, order_by);
        }
    }

    let mut scanner: Scanner = ds_ref.scan();

    if let (Some(vq), Some(query_vector), Some((column, vector_type, element_type))) =
        (vector_query, query_vector, vector_column)
    {
        let requested_top_k = base
            .limit
            .unwrap_or(DEFAULT_TOP_K)
            .saturating_add(base.offset.unwrap_or(0));
        // Lance allocates candidates from k; no search can return more rows than the table.
        let top_k = clamp_vector_top_k(&ds_ref, requested_top_k).await?;

        configure_vector_nearest(
            vq,
            &query_vector,
            &column,
            &element_type,
            top_k,
            &mut scanner,
        )?;

        if base.fast_search
            && vq.use_index
            && let Some(metric) = vq.distance_type
        {
            fast_search::check_metric(&ds_ref, &column, &vector_type, &element_type, metric)
                .await?;
        }
    }

    let eligibility = configure_scanner(
        table,
        &ds_ref,
        query,
        &mut scanner,
        &options,
        is_batch_query,
        with_row_address,
    )
    .await?;

    // A plain scan cannot resolve explicit _score projections. Use the FTS
    // schema even for empty results, including _rowid ordering. A query that
    // names no column takes its columns from the indexes, so without one it
    // keeps the plain scan.
    let mut needs_empty_score = false;
    if base.limit == Some(0)
        && let Some(fts) = &base.full_text_search
    {
        if !fts.query.is_missing_column() || has_fts_index(&ds_ref).await? {
            scanner.full_text_search(fts.clone())?;
        } else {
            needs_empty_score = !base.disable_scoring_autoprojection;
        }
    }

    let query_parallelism = vector_query.and_then(|query| query.query_parallelism);
    let plan = create_scanner_plan(&scanner, schema, query_parallelism).await?;
    let plan = if needs_empty_score {
        add_zero_limit_score_column(plan)?
    } else {
        plan
    };
    if let Some(eligibility) = eligibility {
        return Ok(Arc::new(subquery_filter::SubqueryPrefilterExec::new(
            eligibility,
            scanner,
            query_parallelism,
            plan,
        )));
    }
    Ok(plan)
}

/// Convert query values to the integer element type of `column`.
///
/// An int8 query must be exact: the cast alone would truncate a normalized float
/// embedding to zeros, and turn values outside the int8 range into nulls.
fn cast_query_values(
    values: &arrow_array::ArrayRef,
    column: &str,
    element_type: &DataType,
) -> Result<arrow_array::ArrayRef> {
    if matches!(element_type, DataType::Int8) {
        // A `VectorQueryRequest` can carry any numeric type, not only the Float32
        // that `VectorQuery` produces. Float64 holds every candidate value closely
        // enough to tell whether int8 can represent it.
        let wide = arrow::compute::cast(values, &DataType::Float64)?;
        if let Some(value) = wide
            .as_primitive::<Float64Type>()
            .values()
            .iter()
            .find(|value| value.fract() != 0.0 || !(-128.0..=127.0).contains(*value))
        {
            return Err(Error::InvalidInput {
                message: format!(
                    "query vector for int8 column `{column}` must contain only whole numbers from -128 to 127, got {value}"
                ),
            });
        }
    }
    Ok(arrow::compute::cast(values, element_type)?)
}

fn configure_vector_nearest(
    vq: &VectorQueryRequest,
    query_vector: &arrow_array::ArrayRef,
    column: &str,
    element_type: &DataType,
    top_k: usize,
    scanner: &mut Scanner,
) -> Result<()> {
    // Lance converts queries between float types, but not to an integer element type.
    if matches!(element_type, DataType::UInt8 | DataType::Int8) {
        if let DataType::FixedSizeList(field, dim) = query_vector.data_type() {
            let values = cast_query_values(
                query_vector.as_fixed_size_list().values(),
                column,
                element_type,
            )?;
            let query_vector = FixedSizeListArray::try_new(
                Arc::new(Field::new(
                    field.name(),
                    element_type.clone(),
                    field.is_nullable(),
                )),
                *dim,
                values,
                query_vector.nulls().cloned(),
            )?;
            scanner.nearest(column, &query_vector, top_k)?;
        } else {
            let query_vector = cast_query_values(query_vector, column, element_type)?;
            scanner.nearest(column, query_vector.as_ref(), top_k)?;
        }
    } else {
        scanner.nearest(column, query_vector.as_ref(), top_k)?;
    }

    if let Some(approx_mode) = vq.approx_mode {
        scanner.approx_mode(approx_mode.into());
    }

    if vq.search_effort.is_none()
        && let Some(nprobes) = vq.nprobes
    {
        if vq.maximum_nprobes == Some(0) {
            scanner.minimum_nprobes(nprobes);
        } else {
            scanner.nprobes(nprobes);
        }
    }
    if let Some(minimum_nprobes) = vq.minimum_nprobes {
        scanner.minimum_nprobes(minimum_nprobes);
    }
    if let Some(maximum_nprobes) = vq.maximum_nprobes.filter(|nprobes| *nprobes != 0) {
        scanner.maximum_nprobes(maximum_nprobes);
    }
    if let Some(search_effort) = vq.search_effort {
        scanner.search_effort(search_effort)?;
    }
    Ok(())
}

fn is_definition_only_index_segment(metadata: &lance_table::format::IndexMetadata) -> bool {
    let no_files = metadata.files.as_ref().is_none_or(|files| files.is_empty());
    let covers_nothing = metadata
        .fragment_bitmap
        .as_ref()
        .is_some_and(RoaringBitmap::is_empty);
    no_files && covers_nothing
}

/// Mirror Lance's `VectorFrontier` logical index selection (`pagination_vector.rs:1384-1435`
/// and `vector.rs:1664-1678`) so legacy v1 `IVF_PQ` segments fail closed with typed
/// `PaginationError::Unsupported` before scoring, while preserving flat fallback when
/// `use_index == false` or when the selected logical index has no live searchable segments.
async fn reject_legacy_v1_ivf_for_pagination(
    dataset: &lance::Dataset,
    column: &str,
    vq: &VectorQueryRequest,
) -> Result<()> {
    if !vq.use_index {
        return Ok(());
    }
    let Ok(column_id) = dataset.schema().field_id(column) else {
        return Ok(());
    };
    let indices = dataset.load_indices().await?;
    let candidates = indices.iter().filter(|idx| {
        idx.fields.first() == Some(&column_id)
            && (vq.distance_type != Some(crate::DistanceType::Cosine)
                || fast_search::may_be_vector_index(idx))
    });

    let mut selected_name: Option<String> = None;
    for candidate in candidates {
        let candidate_metric =
            if let Some(metric) = fast_search::metric_from_index_metadata(candidate) {
                Some(metric)
            } else if is_definition_only_index_segment(candidate) {
                None
            } else {
                let opened = dataset
                    .open_vector_index(column, &candidate.uuid, &NoOpMetricsCollector)
                    .await?;
                Some(opened.metric_type().into())
            };
        match vq.distance_type {
            None => {
                selected_name = Some(candidate.name.clone());
                break;
            }
            Some(user_metric) if candidate_metric == Some(user_metric) => {
                selected_name = Some(candidate.name.clone());
                break;
            }
            Some(_) => continue,
        }
    }

    let Some(index_name) = selected_name else {
        return Ok(());
    };
    let segments = dataset.load_indices_by_name(&index_name).await?;
    if segments.is_empty() {
        return Ok(());
    }

    // Match Lance's `get_indexed_frags`: treat any missing fragment bitmap as covering
    // all live dataset fragments; otherwise intersect unioned bitmaps with live fragments.
    let live_fragments = dataset.fragment_bitmap();
    let mut union_frags = RoaringBitmap::new();
    let mut unknown_coverage = false;
    for seg in &segments {
        if let Some(fragmap) = seg.fragment_bitmap.as_ref() {
            union_frags |= fragmap;
        } else {
            unknown_coverage = true;
            break;
        }
    }
    let indexed_frags = if unknown_coverage {
        (**live_fragments).clone()
    } else {
        union_frags & &**live_fragments
    };
    if indexed_frags.is_empty() {
        return Ok(());
    }

    for seg in segments {
        if is_definition_only_index_segment(&seg) {
            continue;
        }
        let opened = dataset
            .open_vector_index(column, &seg.uuid, &NoOpMetricsCollector)
            .await?;
        if opened.as_any().is::<lance::index::vector::ivf::IVFIndex>() {
            return Err(Error::pagination_unsupported(
                "vector search cursor pagination does not support legacy v1 IVF_PQ indices",
            ));
        }
    }
    Ok(())
}

/// Reject names in [`QueryRequest::ignored_scalar_indices`] that are not
/// indexes of `dataset`, so a misspelled name fails instead of leaving the
/// index in use. Lance itself ignores unknown names.
pub(crate) async fn validate_ignored_scalar_indices(
    dataset: &lance::Dataset,
    names: &[String],
) -> Result<()> {
    if names.is_empty() {
        return Ok(());
    }
    let indices = dataset.load_indices().await?;
    let known: std::collections::BTreeSet<&str> =
        indices.iter().map(|index| index.name.as_str()).collect();
    let unknown: Vec<&str> = names
        .iter()
        .map(String::as_str)
        .filter(|name| !known.contains(name))
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    Err(Error::InvalidInput {
        message: format!(
            "ignored_scalar_indices names indexes this table does not have: [{}]; its indexes are [{}]",
            unknown.join(", "),
            known.into_iter().collect::<Vec<_>>().join(", ")
        ),
    })
}

async fn configure_scanner(
    table: &NativeTable,
    ds_ref: &Arc<lance::Dataset>,
    query: &AnyQuery,
    scanner: &mut Scanner,
    options: &QueryExecutionOptions,
    is_batch_query: bool,
    with_row_address: bool,
) -> Result<Option<Arc<PreparedSubquery>>> {
    let base = query.base();
    scanner.ordered_results(base.ordered_results);

    // For a batch query, `nearest` already applies k to each query vector.
    // Adding Scanner's global limit would truncate the combined result to k rows.
    // For a paginated query, `Scanner::paginate` controls page size / max_results
    // and rejects scanner.limit/offset (so skip implicit search defaults).
    if !is_batch_query && base.pagination.is_none() {
        let offset = base
            .offset
            .map(|offset| i64::try_from(offset).unwrap_or(i64::MAX));
        scanner.limit(
            // Lance's FTS planner adds limit + offset as i64.
            base.limit.map(|limit| {
                i64::try_from(limit)
                    .unwrap_or(i64::MAX)
                    .min(i64::MAX - offset.unwrap_or(0))
            }),
            offset,
        )?;
    }

    if let AnyQuery::VectorQuery(vq) = query {
        if let Some(ef) = vq.ef {
            scanner.ef(ef);
        }
        if let Some(parallelism) = vq.query_parallelism {
            scanner.query_parallelism(parallelism);
        }
        scanner.distance_range(vq.lower_bound, vq.upper_bound);
        scanner.use_index(vq.use_index);
        if let Some(refine_factor) = vq.refine_factor {
            scanner.refine(refine_factor);
        }
        if let Some(distance_type) = vq.distance_type {
            scanner.distance_metric(distance_type.into());
        }
    }

    scanner.prefilter(base.prefilter);

    match base.select {
        Select::Columns(ref columns) => {
            scanner.project(columns.as_slice())?;
        }
        Select::Dynamic(ref select_with_transform) => {
            scanner.project_with_transform(select_with_transform.as_slice())?;
        }
        Select::Expr(ref expr_pairs) => {
            let sql_pairs: crate::Result<Vec<(String, String)>> = expr_pairs
                .iter()
                .map(|(name, expr)| expr_to_sql_string(expr).map(|sql| (name.clone(), sql)))
                .collect();
            scanner.project_with_transform(sql_pairs?.as_slice())?;
        }
        Select::All => {}
    }

    if base.with_row_id {
        scanner.with_row_id();
    }
    if with_row_address {
        scanner.with_row_address();
    }

    if options.max_batch_length > 0 {
        scanner.batch_size(options.max_batch_length as usize);
    }
    if let Some(io_buffer_size) = options.io_buffer_size {
        scanner.io_buffer_size(io_buffer_size);
    }
    if let Some(batch_readahead) = options.batch_readahead {
        scanner.batch_readahead(batch_readahead);
    }
    if let Some(fragment_readahead) = options.fragment_readahead {
        scanner.fragment_readahead(fragment_readahead);
    }
    if let Some(batch_size_bytes) = options.batch_size_bytes {
        scanner.batch_size_bytes(batch_size_bytes);
    }

    if base.fast_search {
        scanner.fast_search();
    }

    let mut eligibility = base.prepared_subquery.clone();
    if let Some(filter) = &base.filter {
        match filter {
            QueryFilter::Sql(sql) => {
                if eligibility.is_none() {
                    if let Some(predicate) = subquery_filter::predicate(Some(filter)) {
                        eligibility = Some(Arc::new(
                            PreparedSubquery::try_new(
                                table,
                                ds_ref.clone(),
                                base,
                                predicate,
                                false,
                                options,
                            )
                            .await?,
                        ));
                    } else {
                        scanner.filter(sql)?;
                    }
                }
            }
            QueryFilter::Substrait(substrait) => {
                scanner.filter_substrait(substrait)?;
            }
            QueryFilter::Datafusion(expr) => {
                scanner.filter_expr(resolve_filter_expr(expr, ds_ref.schema())?);
            }
        }
    }

    if let Some(fts) = &base.full_text_search {
        // At limit zero the caller decides whether an index is available
        // or an empty scan can supply the result without one.
        if base.limit != Some(0) {
            scanner.full_text_search(fts.clone())?;
        }
    }

    if base.disable_scoring_autoprojection {
        scanner.disable_scoring_autoprojection();
    }

    if let Some(order_by) = &base.order_by {
        scanner.order_by(Some(order_by.clone()))?;
    }

    if let Some(use_scalar_index) = base.use_scalar_index {
        scanner.use_scalar_index(use_scalar_index);
    }
    if !base.ignored_scalar_indices.is_empty() {
        validate_ignored_scalar_indices(ds_ref, &base.ignored_scalar_indices).await?;
        scanner.with_ignored_scalar_indices(base.ignored_scalar_indices.iter().cloned());
    }

    // Must stay after use_scalar_index: an ordered scan overrides it.
    if let Some(scan_in_order) = base.scan_in_order {
        scanner.scan_in_order(scan_in_order);
        if scan_in_order {
            // Legacy scalar-index plans can union materialized index rows with
            // unindexed fragments and emit a different sequence. Explicit
            // storage order must come from the manifest scan, so filters fall
            // back to evaluating over the ordered fragments.
            scanner.use_scalar_index(false);
        }
    }

    validate_row_version_scan(ds_ref, base, Some(scanner), false)?;
    Ok(eligibility)
}

async fn resolve_paginated_dataset(
    table: &NativeTable,
    page_token: Option<&str>,
) -> Result<Arc<lance::Dataset>> {
    let mut dataset = table.dataset.get().await?;
    if let Some(token) = page_token.filter(|token| !token.is_empty()) {
        let decoded = lance::dataset::scanner::decode_page_token(token)
            .map_err(|err| Error::pagination(err.into()))?;
        if let Some(tok) = decoded {
            let token_version = tok.snapshot_version;
            if table.dataset.time_travel_version().is_none()
                && dataset.manifest().version != token_version
            {
                let target_ref = lance::dataset::refs::Ref::Version(
                    table.dataset.current_branch(),
                    Some(token_version),
                );
                dataset =
                    Arc::new(dataset.checkout_version(target_ref).await.map_err(
                        |err| match err {
                            lance_core::Error::DatasetNotFound { .. } => {
                                Error::pagination(PaginationError::SnapshotExpired {
                                    version: token_version,
                                    message: err.to_string(),
                                })
                            }
                            other => other.into(),
                        },
                    )?);
            }
            let snapshot_version = dataset.manifest().version;
            let snapshot_id = dataset.snapshot_identity().ok_or_else(|| {
                Error::pagination_unsupported(
                    "cursor pagination requires a manifest with a stable snapshot identity",
                )
            })?;
            if tok.snapshot_version != snapshot_version || tok.snapshot_id != snapshot_id.as_str() {
                return Err(Error::pagination(PaginationError::SnapshotMismatch {
                    message: format!(
                        "token snapshot (version={}, id={}) does not match opened dataset (version={}, id={})",
                        tok.snapshot_version,
                        tok.snapshot_id,
                        snapshot_version,
                        snapshot_id.as_str()
                    ),
                }));
            }
        }
    }
    Ok(dataset)
}

pub(crate) async fn paginated_output_schema(
    table: &NativeTable,
    query: &AnyQuery,
    options: QueryExecutionOptions,
) -> Result<arrow_schema::SchemaRef> {
    options.validate_scan_memory_bounds()?;
    let pagination = validate_pagination_request(query)?;
    let query = query.clone().into_canonicalized()?;
    validate_scan_in_order(&query)?;
    let request = query.base();
    request.check_filter()?;
    if request.has_take()
        || request.reranker.is_some()
        || request.norm.is_some()
        || request.prepared_subquery.is_some()
        || subquery_filter::predicate(request.filter.as_ref()).is_some()
    {
        return Err(Error::pagination_unsupported(
            "cursor pagination requires a row-level scan, ordered query, lexical query, or single-vector search without take, rerank, or subqueries",
        ));
    }
    if !options.has_scan_memory_bounds() && allows_namespace_query(table, &query) {
        return Err(Error::pagination_unsupported(
            "namespace query pushdown does not support cursor pagination",
        ));
    }

    let dataset = resolve_paginated_dataset(
        table,
        pagination.as_ref().and_then(|p| p.page_token.as_deref()),
    )
    .await?;
    let has_spec = dataset.mem_wal_index_details().await?.is_some();
    let uses_rte = match request.use_rte {
        Some(true) if !has_spec => {
            return Err(Error::InvalidInput {
                message: "use_rte(true) was set but the table has no RTE write spec; \
                    install one with enable_rte or leave use_rte unset"
                    .to_string(),
            });
        }
        Some(enabled) => enabled,
        None => has_spec,
    };
    if uses_rte {
        options.reject_scan_memory_bounds_for(
            "MemWAL LSM / RTE scans; set use_rte(false) to scan the base table with local scanner memory bounds",
        )?;
    }
    if has_spec {
        return Err(Error::pagination_unsupported(
            "cursor pagination is unavailable for tables with an RTE write spec",
        ));
    }

    if let Some(fts) = &request.full_text_search {
        tokenizer_models::prepare(&dataset, &fts.query).await?;
    }

    let mut scanner = dataset.scan();
    if let AnyQuery::VectorQuery(vq) = &query {
        let query_vector = vq
            .query_vector
            .first()
            .expect("validated single-vector query");
        let (column, _, element_type) =
            vq.resolve_vector_column(dataset.schema(), query_vector.len())?;
        let top_k = pagination
            .as_ref()
            .map_or(DEFAULT_TOP_K, |p| p.page_size.get());
        configure_vector_nearest(
            vq,
            query_vector,
            &column,
            &element_type,
            top_k,
            &mut scanner,
        )?;
    }
    let with_row_address = query.requests_row_address();
    if configure_scanner(
        table,
        &dataset,
        &query,
        &mut scanner,
        &options,
        false,
        with_row_address,
    )
    .await?
    .is_some()
    {
        return Err(Error::pagination_unsupported(
            "cursor pagination is unavailable for cross-table subqueries",
        ));
    }

    let plan = create_scanner_plan(&scanner, dataset.schema(), None).await?;
    Ok(plan.schema())
}

pub(crate) async fn execute_with_metadata(
    table: &NativeTable,
    query: &AnyQuery,
    options: QueryExecutionOptions,
    fields: MetadataRequest,
) -> Result<QueryResult> {
    options.validate_scan_memory_bounds()?;
    let raw_query = query.clone();
    // Validate cursor pagination BEFORE canonicalization so `ordered_results(false)`
    // is never silently coerced to `true` for non-ranked scans.
    let pagination = validate_pagination_request(&raw_query)?;
    let is_paginated = pagination.is_some();

    let query = raw_query.into_canonicalized()?;
    validate_scan_in_order(&query)?;
    let request = query.base();
    request.check_filter()?;
    if request.has_take()
        || request.reranker.is_some()
        || request.norm.is_some()
        || request.prepared_subquery.is_some()
        || subquery_filter::predicate(request.filter.as_ref()).is_some()
    {
        if is_paginated {
            return Err(Error::pagination_unsupported(
                "cursor pagination requires a row-level scan, ordered query, lexical query, or single-vector search without take, rerank, or subqueries",
            ));
        }
        return Err(Error::metadata_unsupported(
            "total_hits requires a row-level scan or lexical predicate",
        ));
    }
    if !options.has_scan_memory_bounds() && allows_namespace_query(table, &query) {
        if is_paginated {
            return Err(Error::pagination_unsupported(
                "namespace query pushdown does not support cursor pagination",
            ));
        }
        return Err(Error::metadata_unsupported(
            "namespace query pushdown does not provide total_hits",
        ));
    }

    if is_paginated
        && let Some(timeout) = options.timeout
        && timeout.is_zero()
    {
        return Err(Error::Timeout {
            message: format!("Query timeout after {} ms", timeout.as_millis()),
        });
    }
    let deadline = is_paginated
        .then(|| {
            options
                .timeout
                .and_then(|timeout| tokio::time::Instant::now().checked_add(timeout))
        })
        .flatten();

    let execute_fut = async {
        let dataset = resolve_paginated_dataset(
            table,
            pagination.as_ref().and_then(|p| p.page_token.as_deref()),
        )
        .await?;

        let has_spec = dataset.mem_wal_index_details().await?.is_some();
        let uses_rte = match request.use_rte {
            Some(true) if !has_spec => {
                return Err(Error::InvalidInput {
                    message: "use_rte(true) was set but the table has no RTE write spec; \
                        install one with enable_rte or leave use_rte unset"
                        .to_string(),
                });
            }
            Some(enabled) => enabled,
            None => has_spec,
        };
        if uses_rte {
            options.reject_scan_memory_bounds_for(
                "MemWAL LSM / RTE scans; set use_rte(false) to scan the base table with local scanner memory bounds",
            )?;
        }
        if is_paginated && has_spec {
            return Err(Error::pagination_unsupported(
                "cursor pagination is unavailable for tables with an RTE write spec",
            ));
        }
        if uses_rte {
            return Err(Error::metadata_unsupported(
                "total_hits is unavailable for RTE scans",
            ));
        }

        if let Some(fts) = &request.full_text_search {
            tokenizer_models::prepare(&dataset, &fts.query).await?;
        }

        let mut scanner = dataset.scan();
        if let AnyQuery::VectorQuery(vq) = &query {
            let query_vector = vq
                .query_vector
                .first()
                .expect("validated single-vector query");
            let (column, _, element_type) =
                vq.resolve_vector_column(dataset.schema(), query_vector.len())?;
            if is_paginated {
                reject_legacy_v1_ivf_for_pagination(&dataset, &column, vq).await?;
            }
            let top_k = pagination
                .as_ref()
                .map_or(DEFAULT_TOP_K, |p| p.page_size.get());
            configure_vector_nearest(
                vq,
                query_vector,
                &column,
                &element_type,
                top_k,
                &mut scanner,
            )?;
        }
        let with_row_address = query.requests_row_address();
        if configure_scanner(
            table,
            &dataset,
            &query,
            &mut scanner,
            &options,
            false,
            with_row_address,
        )
        .await?
        .is_some()
        {
            if is_paginated {
                return Err(Error::pagination_unsupported(
                    "cursor pagination is unavailable for cross-table subqueries",
                ));
            }
            return Err(Error::metadata_unsupported(
                "total_hits is unavailable for cross-table subqueries",
            ));
        }

        if request.limit == Some(0)
            && fields.total_hits != TrackTotalHits::Off
            && let Some(fts) = &request.full_text_search
        {
            // A zero limit skips FTS execution, so total_hits cannot come
            // from the scan. Run the FTS metadata search when an INVERTED
            // index can answer it; otherwise the metadata is unavailable.
            if !has_fts_index(&dataset).await? {
                return Err(Error::metadata_unsupported(
                    "total_hits is unavailable for a zero-limit full-text search without an INVERTED index",
                ));
            }
            scanner.full_text_search(fts.clone())?;
        }

        if let Some(page) = pagination {
            let mut page_req = lance::dataset::scanner::PageRequest::new(page.page_size);
            if let Some(token) = page.page_token {
                page_req = page_req.with_page_token(token);
            }
            if let Some(max_results) = page.max_results {
                page_req = page_req.with_max_results(max_results);
            }
            let branch = table.dataset.current_branch();
            let fp_context = serde_json::to_vec(&(branch.as_deref(), request.use_rte))
                .expect("tuple serialization cannot fail");
            page_req = page_req.with_query_fingerprint_context(fp_context);
            scanner.paginate(page_req);
        }

        scanner
            .try_into_stream_with_metadata(fields)
            .await
            .map_err(|error| match error {
                lance::dataset::scanner::MetadataExecutionError::UnsupportedMetadata(message) => {
                    Error::metadata_unsupported(message)
                }
                lance::dataset::scanner::MetadataExecutionError::Pagination(error) => {
                    Error::pagination(error.into())
                }
                lance::dataset::scanner::MetadataExecutionError::Execution(source) => {
                    if is_paginated
                        && matches!(&source, lance_core::Error::NotSupported { .. })
                        && source.to_string().contains(
                            "scoring every row of a partition is not supported for this index",
                        )
                    {
                        Error::pagination_unsupported(source.to_string())
                    } else {
                        enrich_lance_field_not_found(source, dataset.schema())
                    }
                }
                other => Error::External {
                    source: Box::new(other),
                },
            })
    };

    let result = match (is_paginated, deadline) {
        (true, Some(deadline_instant)) => tokio::time::timeout_at(deadline_instant, execute_fut)
            .await
            .map_err(|_| Error::Timeout {
                message: format!(
                    "Query timeout after {} ms",
                    options
                        .timeout
                        .expect("deadline implies timeout")
                        .as_millis()
                ),
            })??,
        _ => execute_fut.await?,
    };
    Ok(QueryResult::from_embedded_with_deadline(
        result, options, deadline,
    ))
}

async fn has_fts_index(dataset: &lance::Dataset) -> Result<bool> {
    Ok(dataset
        .describe_indices(None)
        .await?
        .iter()
        .any(|index| IndexType::from_description(index.as_ref()) == IndexType::FTS))
}

/// Supply the auto-projected score for an empty scan without an FTS index.
fn add_zero_limit_score_column(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = plan.schema();
    if schema
        .column_with_name(lance_index::scalar::inverted::SCORE_COL)
        .is_some()
    {
        return Ok(plan);
    }
    let mut exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            (
                Arc::new(PhysicalColumn::new(field.name(), index)) as Arc<dyn PhysicalExpr>,
                field.name().clone(),
            )
        })
        .collect();
    exprs.push((
        Arc::new(Literal::new(ScalarValue::Float32(None))),
        lance_index::scalar::inverted::SCORE_COL.to_string(),
    ));
    Ok(Arc::new(ProjectionExec::try_new(exprs, plan)?))
}

async fn create_scanner_plan(
    scanner: &Scanner,
    schema: &lance_core::datatypes::Schema,
    query_parallelism: Option<i32>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let plan = scanner
        .create_plan()
        .await
        .map_err(|error| enrich_lance_field_not_found(error, schema))?;
    if query_parallelism.is_some() && plan.exists(|node| Ok(node.is::<ANNIvfBatchExec>()))? {
        return Err(Error::NotSupported {
            message: "query_parallelism is unsupported by the batch IVF search plan".into(),
        });
    }
    Ok(plan)
}

/// Replace DataFusion's top-level field candidates with qualified leaf paths.
///
/// DataFusion resolves nested fields but its `FieldNotFound` error only lists the
/// top-level Arrow fields. This makes a missing leaf look unavailable even when it
/// exists below a struct. Keep every other Lance/DataFusion error unchanged and
/// enrich only this one schema error at the LanceDB query boundary.
fn enrich_lance_field_not_found(
    error: lance::Error,
    schema: &lance_core::datatypes::Schema,
) -> Error {
    let Some(field) = find_missing_field(&error) else {
        return error.into();
    };
    log::info!("Query field rejected: {error}");
    field_not_found_error(field, &Schema::from(schema))
}

fn field_not_found_diagnostic(
    error: &(dyn std::error::Error + 'static),
    schema: &Schema,
) -> Option<Error> {
    let field = find_missing_field(error)?;
    Some(field_not_found_error(field, schema))
}

fn field_not_found_error(field: &Column, schema: &Schema) -> Error {
    let valid_fields = leaf_field_paths(schema);
    let mut message = format!("Schema error: No field named {}", field.quoted_flat_name());
    if !valid_fields.is_empty() {
        message.push_str(". Valid fields are ");
        message.push_str(&valid_fields.join(", "));
    }
    message.push('.');

    Error::FieldNotFound {
        name: field.name.clone(),
        message,
        source: Box::new(lance::Error::field_not_found(
            field.name.clone(),
            valid_fields,
        )),
    }
}

fn find_missing_field<'a>(error: &'a (dyn std::error::Error + 'static)) -> Option<&'a Column> {
    if let Some(DataFusionError::SchemaError(schema_error, _)) =
        error.downcast_ref::<DataFusionError>()
        && let SchemaError::FieldNotFound { field, .. } = schema_error.as_ref()
    {
        return Some(field);
    }

    error.source().and_then(find_missing_field)
}

fn leaf_field_paths(schema: &Schema) -> Vec<String> {
    fn format_segment(segment: &str) -> String {
        // Quote every segment instead of maintaining a SQL keyword list. Bare
        // lowercase names such as `true` can be parsed as expressions rather
        // than identifiers, while backticks preserve all field names in both
        // local SQL parsers.
        format!("`{}`", segment.replace('`', "``"))
    }

    fn visit(fields: &arrow_schema::Fields, path: &mut Vec<String>, paths: &mut Vec<String>) {
        for field in fields {
            // Neither local planner can address an empty field-path segment,
            // even when it is backtick-quoted. Do not advertise leaves beneath
            // such a segment as valid filter fields.
            if field.name().is_empty() {
                continue;
            }
            path.push(field.name().clone());
            match field.data_type() {
                DataType::Struct(children) if !children.is_empty() => {
                    visit(children, path, paths);
                }
                _ => {
                    paths.push(
                        path.iter()
                            .map(|segment| format_segment(segment))
                            .collect::<Vec<_>>()
                            .join("."),
                    );
                }
            }
            path.pop();
        }
    }

    let mut paths = Vec::new();
    visit(schema.fields(), &mut Vec::new(), &mut paths);
    paths
}

//Helper functions below

// Take many execution plans and map them into a single plan that adds
// a query_index column and unions them.
pub(crate) fn create_multi_vector_plan(
    plans: Vec<Arc<dyn ExecutionPlan>>,
) -> Result<Arc<dyn ExecutionPlan>> {
    if plans.is_empty() {
        return Err(Error::InvalidInput {
            message: "No plans provided".to_string(),
        });
    }
    // Projection to keeping all existing columns
    let first_plan = plans[0].clone();
    let project_all_columns = first_plan
        .schema()
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let expr = datafusion_physical_plan::expressions::Column::new(field.name().as_str(), i);
            let expr = Arc::new(expr) as Arc<dyn datafusion_physical_plan::PhysicalExpr>;
            (expr, field.name().clone())
        })
        .collect::<Vec<_>>();

    let projected_plans = plans
        .into_iter()
        .enumerate()
        .map(|(plan_i, plan)| {
            let query_index = datafusion_common::ScalarValue::Int32(Some(plan_i as i32));
            let query_index_expr = datafusion_physical_plan::expressions::Literal::new(query_index);
            let query_index_expr =
                Arc::new(query_index_expr) as Arc<dyn datafusion_physical_plan::PhysicalExpr>;
            let mut projections = vec![(query_index_expr, QUERY_INDEX_COL.to_string())];
            projections.extend_from_slice(&project_all_columns);
            let projection =
                ProjectionExec::try_new(projections, plan).map_err(|err| Error::Runtime {
                    message: err.to_string(),
                })?;
            Ok(Arc::new(projection) as Arc<dyn datafusion_physical_plan::ExecutionPlan>)
        })
        .collect::<Result<Vec<_>>>()?;

    let unioned = UnionExec::try_new(projected_plans).map_err(|err| Error::Runtime {
        message: err.to_string(),
    })?;
    // We require 1 partition in the final output
    let repartitioned = RepartitionExec::try_new(
        unioned,
        datafusion_physical_plan::Partitioning::RoundRobinBatch(1),
    )
    .map_err(|err| Error::Runtime {
        message: err.to_string(),
    })?;
    Ok(Arc::new(repartitioned))
}

const ORDER_KEY_PREFIX: &str = "__lancedb_order_key_";

/// Select the `order_by` columns too, under names that [`sort_by_order_keys`] knows.
fn select_with_order_keys(
    select: &Select,
    order_by: &[ColumnOrdering],
    schema: &lance_core::datatypes::Schema,
) -> Result<Select> {
    let mut columns = match select {
        Select::All if order_by.is_empty() => return Ok(Select::All),
        Select::All => schema
            .fields
            .iter()
            .map(|field| {
                let path = format_field_path(&[field.name.as_str()]);
                (field.name.clone(), escape_field_path_for_project(&path))
            })
            .collect(),
        Select::Columns(columns) => columns
            .iter()
            .map(|column| (column.clone(), escape_field_path_for_project(column)))
            .collect(),
        Select::Dynamic(columns) => columns.clone(),
        Select::Expr(columns) => columns
            .iter()
            .map(|(name, expr)| Ok((name.clone(), expr_to_sql_string(expr)?)))
            .collect::<Result<Vec<_>>>()?,
    };
    for (index, key) in order_by.iter().enumerate() {
        // Like the scanner, `order_by` ignores the case of column names.
        let path = match schema.resolve_case_insensitive(&key.column_name) {
            Some(fields) => {
                format_field_path(&fields.iter().map(|f| f.name.as_str()).collect::<Vec<_>>())
            }
            None => key.column_name.clone(),
        };
        columns.push((
            format!("{ORDER_KEY_PREFIX}{index}"),
            escape_field_path_for_project(&path),
        ));
    }
    Ok(Select::Dynamic(columns))
}

// The union prepends query_index. Only direct aliases need a value in
// the child scan, at their requested position in the projection.
fn project_query_index(select: &mut Select, index: usize) {
    let Select::Dynamic(columns) = select else {
        return;
    };
    // Leave duplicate output names for the scanner to reject.
    if columns
        .iter()
        .filter(|(name, _)| name == QUERY_INDEX_COL)
        .count()
        > 1
    {
        return;
    }
    columns.retain_mut(|(name, sql)| {
        if !matches!(sql.trim(), QUERY_INDEX_COL | "`query_index`") {
            return true;
        }
        if name == QUERY_INDEX_COL {
            return false;
        }
        *sql = format!("CAST({index} AS INT)");
        true
    });
}

/// Sort by the columns that [`select_with_order_keys`] added, and drop those.
fn sort_by_order_keys(
    plan: Arc<dyn ExecutionPlan>,
    order_by: &[ColumnOrdering],
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = plan.schema();
    let keys = order_by
        .iter()
        .enumerate()
        .map(|(index, key)| {
            let expr = datafusion_physical_expr::expressions::col(
                &format!("{ORDER_KEY_PREFIX}{index}"),
                &schema,
            )?;
            let options = SortOptions {
                descending: !key.ascending,
                nulls_first: key.nulls_first,
            };
            Ok(PhysicalSortExpr::new(expr, options))
        })
        .collect::<datafusion_common::Result<Vec<_>>>()?;
    let Some(ordering) = LexOrdering::new(keys) else {
        return Ok(plan);
    };
    let columns = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| !field.name().starts_with(ORDER_KEY_PREFIX))
        .map(|(index, field)| {
            let column = Arc::new(PhysicalColumn::new(field.name(), index));
            (column as Arc<dyn PhysicalExpr>, field.name().clone())
        })
        .collect::<Vec<_>>();
    let sorted = Arc::new(SortExec::new(ordering, plan));
    Ok(Arc::new(ProjectionExec::try_new(columns, sorted)?))
}

/// Execute a query on the namespace server instead of locally.
async fn execute_namespace_query(
    table: &NativeTable,
    namespace_client: Arc<dyn LanceNamespace>,
    query: &AnyQuery,
    resolved_vector_column: Option<String>,
    options: QueryExecutionOptions,
) -> Result<DatasetRecordBatchStream> {
    // Convert AnyQuery to namespace QueryTableRequest, carrying the
    // handle's branch and explicitly pinned version so the server reads
    // the selected snapshot.
    let (branch, version, guard) = namespace_snapshot_selectors(table).await?;
    execute_namespace_query_with_capture(
        table,
        namespace_client,
        query,
        resolved_vector_column,
        options,
        branch,
        version,
        guard.as_ref(),
    )
    .await
}

/// Execute a namespace query with selectors and guard captured by the
/// caller, so a multi-request operation (the count fallback) forwards
/// exactly the snapshot its earlier steps resolved instead of
/// re-sampling mutable handle state.
#[allow(clippy::too_many_arguments)]
async fn execute_namespace_query_with_capture(
    table: &NativeTable,
    namespace_client: Arc<dyn LanceNamespace>,
    query: &AnyQuery,
    resolved_vector_column: Option<String>,
    options: QueryExecutionOptions,
    branch: Option<String>,
    version: Option<i64>,
    guard: Option<&super::dataset::SnapshotBranchGuard>,
) -> Result<DatasetRecordBatchStream> {
    if let Some(timeout) = options.timeout
        && timeout.is_zero()
    {
        return Err(Error::Timeout {
            message: format!("Query timeout after {} ms", timeout.as_millis()),
        });
    }
    let deadline = options
        .timeout
        .and_then(|timeout| tokio::time::Instant::now().checked_add(timeout));

    // Build table_id from namespace + table name
    let mut table_id = table.namespace.clone();
    table_id.push(table.name.clone());

    let mut ns_request = convert_to_namespace_query(query, branch, version)?;
    if ns_request.vector_column.is_none() {
        ns_request.vector_column = resolved_vector_column;
    }
    // Set the table ID on the request
    ns_request.id = Some(table_id);

    // Call the namespace query_table API
    let query_fut = namespace_client.query_table(ns_request);
    let response_bytes = match (options.timeout, deadline) {
        (Some(timeout), Some(deadline_instant)) => {
            tokio::time::timeout_at(deadline_instant, query_fut)
                .await
                .map_err(|_| Error::Timeout {
                    message: format!("Query timeout after {} ms", timeout.as_millis()),
                })?
        }
        _ => query_fut.await,
    }
    .map_err(|e| Error::Runtime {
        message: format!("Failed to execute server-side query: {}", e),
    })?;

    // The branch may have been deleted and recreated while the request
    // was in flight, in which case the response describes the
    // replacement branch at the same version number. Validate the
    // identity captured with the selectors before parsing or exposing
    // any rows.
    if let Some(guard) = guard {
        guard.validate().await?;
    }

    // Parse the Arrow IPC response and enforce execution options.
    let inner = parse_arrow_ipc_stream(response_bytes)?;
    let inner = MaxBatchLengthStream::new_boxed(inner, options.max_batch_length as usize);
    let inner = match (options.timeout, deadline) {
        (Some(timeout), Some(deadline_instant)) => Box::pin(TimeoutStream::with_deadline(
            inner,
            timeout,
            deadline_instant,
        )),
        (Some(timeout), None) => TimeoutStream::new_boxed(inner, timeout),
        (None, _) => inner,
    };
    Ok(DatasetRecordBatchStream::new(inner))
}

/// Whether a namespace error means the scalar count operation is not
/// implemented by this server, so counting may fall back to a
/// payload-free QueryTable count. Authorization and other errors are
/// not fallback-eligible: they propagate.
fn count_not_implemented(error: &lance::Error) -> bool {
    use lance_namespace::error::ErrorCode;

    // Native REST namespaces report an unimplemented operation as
    // `NamespaceError::Unsupported` (code 0), wrapped in
    // `lance::Error::Namespace`. Walk the source chain so wrapped and
    // re-wrapped forms classify the same; other codes (for example
    // `PermissionDenied`) stay ineligible.
    if let Some(ns_error) = super::find_namespace_error(error) {
        return ns_error.code() == ErrorCode::Unsupported;
    }
    match error {
        lance::Error::NotSupported { .. } => true,
        // Language-bridge clients surface an unimplemented Python
        // `count_table_rows` as an IO error carrying the Python
        // exception text. The `LanceNamespace` base class raises
        // `UnsupportedOperationError("Not supported: count_table_rows")`
        // for QueryTable-only clients, so that explicit unsupported
        // signal is fallback-eligible alongside the missing-method
        // shapes. Authorization text matches none of these markers.
        lance::Error::IO { source, .. } => {
            let message = source.to_string();
            message.contains("count_table_rows")
                && (message.contains("UnsupportedOperationError")
                    || message.contains("Not supported")
                    || message.contains("NotImplementedError")
                    || message.contains("not implemented")
                    || message.contains("has no attribute"))
        }
        _ => false,
    }
}

/// Count rows through the namespace server when the table is admitted
/// for namespace execution. Returns `None` when pushdown does not
/// apply (not configured, or the filter requires Embedded execution),
/// leaving the caller on the Embedded count path. Namespace errors
/// propagate.
///
/// The count uses the scalar `count_table_rows` operation with the
/// filter as its predicate, so the response is O(1) and the server
/// authorizes the count on the selected snapshot. Configuring
/// QueryTable pushdown enables these `count_table_rows` calls.
/// Servers that do not implement the operation — reported as
/// `NamespaceError::Unsupported` (code 0) by native REST namespaces,
/// or as a Python `UnsupportedOperationError` by QueryTable-only
/// language-bridge clients — fall back to a QueryTable count
/// projecting only the narrowest bounded scalar column, whose
/// response does not scale with payload width. When the executed
/// snapshot's schema has no bounded column (for example only a binary
/// payload or an embedding vector), the fallback projects the
/// `_rowid` system column instead, whose fixed 8-byte width is
/// independent of user column types. Authorization failures never
/// fall back: they propagate.
///
/// Selectors, guard, and schema come from one pinned snapshot capture
/// (`capture_pinned_snapshot`): a live handle resolves to its
/// branch's latest version from storage at capture time, and both
/// the scalar request and the fallback forward that resolved version.
/// The bounded column is chosen from the captured dataset's schema,
/// so the width bound holds for the snapshot the server actually
/// executes; a schema sampled separately could describe a different
/// snapshot after schema evolution or a concurrent checkout and void
/// the bound.
pub(crate) async fn count_rows_via_namespace(
    table: &NativeTable,
    filter: Option<&str>,
) -> Result<Option<usize>> {
    let query = AnyQuery::Query(QueryRequest {
        filter: filter.map(|sql| QueryFilter::Sql(sql.to_string())),
        ..Default::default()
    });
    let Some(admission) = resolve_namespace_query_admission(table, &query).await? else {
        return Ok(None);
    };
    let Some(namespace_client) = table.namespace_client.clone() else {
        return Ok(None);
    };
    let capture = table.dataset.capture_pinned_snapshot(true).await?;
    let branch = capture.branch().map(str::to_string);
    let version = namespace_version_i64(capture.version())?;
    let guard = capture.guard();
    let mut table_id = table.namespace.clone();
    table_id.push(table.name.clone());
    let request = CountTableRowsRequest {
        id: Some(table_id),
        version: Some(version),
        branch: branch.clone(),
        predicate: filter.map(|sql| sql.to_string()),
        ..Default::default()
    };
    match namespace_client.count_table_rows(request).await {
        Ok(count) => {
            // A branch replacement during the request would make this
            // the replacement's count at the same version number;
            // validate the captured identity before returning it.
            if let Some(guard) = guard {
                guard.validate().await?;
            }
            let count = usize::try_from(count).map_err(|_| Error::Runtime {
                message: format!("namespace count_table_rows returned negative count {count}"),
            })?;
            return Ok(Some(count));
        }
        Err(error) if count_not_implemented(&error) => {}
        Err(error) => {
            return Err(Error::Runtime {
                message: format!("Failed to execute server-side count: {error}"),
            });
        }
    }
    // Project the narrowest bounded scalar column of the executed
    // snapshot, or the `_rowid` system column when the schema has
    // none: either way the response width is bounded independently
    // of user payload columns.
    let column = capture
        .bounded_count_column()
        .unwrap_or_else(|| "_rowid".to_string());
    let query = AnyQuery::Query(QueryRequest {
        filter: filter.map(|sql| QueryFilter::Sql(sql.to_string())),
        select: Select::Columns(vec![column]),
        ..Default::default()
    });
    let mut stream = execute_namespace_query_with_capture(
        table,
        namespace_client,
        &query,
        admission.resolved_vector_column,
        QueryExecutionOptions::default(),
        branch,
        Some(version),
        guard,
    )
    .await?;
    let mut count = 0_usize;
    while let Some(batch) = stream.try_next().await? {
        count += batch.num_rows();
    }
    Ok(Some(count))
}

fn unsupported_namespace_match_feature(match_query: &MatchQuery) -> Option<&'static str> {
    let MatchQuery {
        column: _,
        terms: _,
        boost: _,
        fuzziness,
        max_expansions: _,
        operator: _,
        prefix_length: _,
        last_as_prefix,
        document_granularity,
    } = match_query;
    if document_granularity.is_some() {
        return Some("document_granularity");
    }
    if fuzziness.is_none() {
        return Some("automatic fuzziness");
    }
    if *last_as_prefix {
        return Some("last_as_prefix");
    }
    None
}

fn unsupported_namespace_fts_feature(query: &FtsQuery) -> Option<&'static str> {
    match query {
        FtsQuery::CombinedFields(_) => Some("CombinedFieldsQuery"),
        FtsQuery::Match(match_query) => unsupported_namespace_match_feature(match_query),
        FtsQuery::Phrase(phrase_query) => phrase_query
            .document_granularity
            .map(|_| "document_granularity"),
        FtsQuery::MultiMatch(multi_match) => multi_match
            .match_queries
            .iter()
            .find_map(unsupported_namespace_match_feature),
        FtsQuery::Boost(boost) => unsupported_namespace_fts_feature(&boost.positive)
            .or_else(|| unsupported_namespace_fts_feature(&boost.negative)),
        FtsQuery::Boolean(boolean) => boolean
            .must
            .iter()
            .chain(boolean.should.iter())
            .chain(boolean.must_not.iter())
            .find_map(unsupported_namespace_fts_feature),
    }
}

fn namespace_fts_query(fts: &FullTextSearchQuery) -> Result<Box<QueryTableRequestFullTextQuery>> {
    if let Some(feature) = unsupported_namespace_fts_feature(&fts.query) {
        return Err(Error::NotSupported {
            message: format!(
                "namespace QueryTable does not support {feature}; execute the query locally"
            ),
        });
    }
    let is_plain_string_match = matches!(
        &fts.query,
        FtsQuery::Match(match_query)
            if *match_query
                == MatchQuery::new(match_query.terms.clone())
                    .with_column(match_query.column.clone())
    );
    if !is_plain_string_match {
        let query = serde_json::to_value(&fts.query)
            .and_then(serde_json::from_value)
            .map_err(|error| Error::InvalidInput {
                message: format!("Cannot serialize namespace full-text query: {error}"),
            })?;
        Ok(Box::new(QueryTableRequestFullTextQuery {
            string_query: None,
            structured_query: Some(Box::new(StructuredFtsQuery::new(query))),
        }))
    } else {
        let columns = fts.columns();
        Ok(Box::new(QueryTableRequestFullTextQuery {
            string_query: Some(Box::new(StringFtsQuery {
                query: fts.query.query().clone(),
                columns: if columns.is_empty() {
                    None
                } else {
                    Some(columns.into_iter().collect())
                },
            })),
            structured_query: None,
        }))
    }
}

/// The (branch, pinned version) selectors for a table handle.
///
/// `branch` is the visible snapshot's branch (`None` selects main
/// server-side); `version` is set only for an explicitly checked-out
/// version, so live handles read the branch's latest.
///
/// Selectors and branch identity come from one atomic capture
/// (`DatasetConsistencyWrapper::capture_snapshot_selectors`), so a
/// concurrent checkout cannot tear them: sampling the pair and the
/// identity separately would let a checkout land between the samples
/// and pair one snapshot's selectors with another snapshot's guard.
///
/// A pinned version is forwarded by branch name, which can identify a
/// replacement branch after deletion and recreation. The capture
/// checks the snapshot's branch identity against storage (the same
/// check Embedded scans apply) so dispatch fails clearly instead of
/// silently reading replacement data. The captured guard travels with
/// the selectors: callers retain it through completion of the request
/// and validate it after the response arrives, rejecting a
/// replacement that lands mid-request before any rows or scalar count
/// are exposed.
async fn namespace_snapshot_selectors(
    table: &NativeTable,
) -> Result<(
    Option<String>,
    Option<i64>,
    Option<super::dataset::SnapshotBranchGuard>,
)> {
    let (branch, version, guard) = table.dataset.capture_snapshot_selectors(None).await?;
    let version = version.map(namespace_version_i64).transpose()?;
    Ok((branch, version, guard))
}

/// Convert a snapshot version to the namespace protocol's `i64`.
fn namespace_version_i64(version: u64) -> Result<i64> {
    i64::try_from(version).map_err(|_| Error::NotSupported {
        message: format!(
            "namespace QueryTable does not support version {version} above {}; execute the query locally",
            i64::MAX
        ),
    })
}

/// Convert an AnyQuery to the namespace QueryTableRequest format.
///
/// `branch` and `version` are the querying handle's snapshot selectors:
/// `branch` selects the branch server-side (`None` means main) and
/// `version` pins an explicitly checked-out version (`None` reads the
/// branch's latest).
fn convert_to_namespace_query(
    query: &AnyQuery,
    branch: Option<String>,
    version: Option<i64>,
) -> Result<NsQueryTableRequest> {
    query.base().check_filter()?;
    // The namespace QueryTable serializer cannot represent wand_factor.
    // The default value (1.0) is equivalent to None, so it is safe to push down.
    // Reject other explicit values because they cannot be preserved by QueryTable.
    if query
        .base()
        .full_text_search
        .as_ref()
        .and_then(|fts| fts.wand_factor)
        .is_some_and(|wf| wf != 1.0)
    {
        return Err(Error::NotSupported {
            message: "namespace QueryTable does not support non-default wand_factor; execute the query locally"
                .to_string(),
        });
    }
    if query
        .base()
        .full_text_search
        .as_ref()
        .and_then(|fts| fts.limit)
        .is_some()
    {
        return Err(Error::NotSupported {
            message: "namespace QueryTable does not support FullTextSearchQuery.limit; execute the query locally"
                .to_string(),
        });
    }
    match query {
        AnyQuery::VectorQuery(vq) => {
            // Extract the query vector(s)
            let vector = extract_query_vector(&vq.query_vector)?;

            // Convert filter to SQL string
            let filter = match &vq.base.filter {
                Some(f) => Some(filter_to_sql(f)?),
                None => None,
            };

            // Convert select to columns list
            let columns = match &vq.base.select {
                Select::All => None,
                Select::Columns(cols) => Some(Box::new(QueryTableRequestColumns {
                    column_names: Some(cols.clone()),
                    column_aliases: None,
                })),
                Select::Dynamic(_) => {
                    return Err(Error::NotSupported {
                        message:
                            "Dynamic column selection is not supported for server-side queries"
                                .to_string(),
                    });
                }
                Select::Expr(pairs) => {
                    let sql_pairs: crate::Result<Vec<(String, String)>> = pairs
                        .iter()
                        .map(|(name, expr)| expr_to_sql_string(expr).map(|sql| (name.clone(), sql)))
                        .collect();
                    let sql_pairs = sql_pairs?;
                    Some(Box::new(QueryTableRequestColumns {
                        column_names: None,
                        column_aliases: Some(sql_pairs.into_iter().collect()),
                    }))
                }
            };

            // Check for unsupported features
            if vq.query_parallelism.is_some() {
                return Err(Error::NotSupported {
                    message: "namespace QueryTable does not support query_parallelism; execute the query locally".to_string(),
                });
            }
            if vq.search_effort.is_some() {
                return Err(Error::NotSupported {
                    message: "namespace QueryTable does not support search_effort; execute the query locally".to_string(),
                });
            }
            if vq.base.reranker.is_some() {
                return Err(Error::NotSupported {
                    message: "Reranker is not supported for server-side queries".to_string(),
                });
            }

            // Convert FTS query if present
            let full_text_query = vq
                .base
                .full_text_search
                .as_ref()
                .map(namespace_fts_query)
                .transpose()?;

            Ok(NsQueryTableRequest {
                id: None, // Will be set in namespace_query
                k: to_namespace_i32("limit", vq.base.limit.unwrap_or(10))?,
                vector: Box::new(vector),
                vector_column: vq.column.clone(),
                filter,
                columns,
                offset: vq
                    .base
                    .offset
                    .map(|o| to_namespace_i32("offset", o))
                    .transpose()?,
                distance_type: vq.distance_type.map(|dt| dt.to_string()),
                nprobes: vq
                    .nprobes
                    .map(|nprobes| to_namespace_i32("nprobes", nprobes))
                    .transpose()?,
                minimum_nprobes: vq
                    .minimum_nprobes
                    .map(|nprobes| to_namespace_i32("minimum_nprobes", nprobes))
                    .transpose()?,
                maximum_nprobes: vq
                    .maximum_nprobes
                    .map(|nprobes| to_namespace_i32("maximum_nprobes", nprobes))
                    .transpose()?,
                ef: vq.ef.map(|e| to_namespace_i32("ef", e)).transpose()?,
                refine_factor: vq
                    .refine_factor
                    .map(|r| to_namespace_i32("refine_factor", r))
                    .transpose()?,
                lower_bound: vq.lower_bound,
                upper_bound: vq.upper_bound,
                prefilter: Some(vq.base.prefilter),
                fast_search: vq.base.fast_search_override(),
                with_row_id: Some(vq.base.with_row_id),
                bypass_vector_index: Some(!vq.use_index),
                full_text_query,
                branch,
                version,
                ..Default::default()
            })
        }
        AnyQuery::Query(q) => {
            // For non-vector queries, pass an empty vector (similar to remote table implementation)
            if q.reranker.is_some() {
                return Err(Error::NotSupported {
                    message: "Reranker is not supported for server-side query execution"
                        .to_string(),
                });
            }

            let k = match q.limit {
                Some(limit) => to_namespace_i32("limit", limit)?,
                None => i32::MAX,
            };

            let filter = q.filter.as_ref().map(filter_to_sql).transpose()?;

            let columns = match &q.select {
                Select::All => None,
                Select::Columns(cols) => Some(Box::new(QueryTableRequestColumns {
                    column_names: Some(cols.clone()),
                    column_aliases: None,
                })),
                Select::Dynamic(_) => {
                    return Err(Error::NotSupported {
                        message: "Dynamic columns are not supported for server-side query"
                            .to_string(),
                    });
                }
                Select::Expr(pairs) => {
                    let sql_pairs: crate::Result<Vec<(String, String)>> = pairs
                        .iter()
                        .map(|(name, expr)| expr_to_sql_string(expr).map(|sql| (name.clone(), sql)))
                        .collect();
                    let sql_pairs = sql_pairs?;
                    Some(Box::new(QueryTableRequestColumns {
                        column_names: None,
                        column_aliases: Some(sql_pairs.into_iter().collect()),
                    }))
                }
            };

            // Handle full text search if present
            let full_text_query = q
                .full_text_search
                .as_ref()
                .map(namespace_fts_query)
                .transpose()?;

            // Empty vector for non-vector queries
            let vector = Box::new(QueryTableRequestVector {
                single_vector: Some(vec![]),
                multi_vector: None,
            });

            Ok(NsQueryTableRequest {
                id: None, // Will be set by caller
                vector,
                k,
                filter,
                columns,
                prefilter: Some(q.prefilter),
                fast_search: q.fast_search_override(),
                offset: q
                    .offset
                    .map(|o| to_namespace_i32("offset", o))
                    .transpose()?,
                vector_column: None, // No vector column for plain queries
                with_row_id: Some(q.with_row_id),
                bypass_vector_index: Some(true), // No vector index for plain queries
                full_text_query,
                branch,
                version,
                ..Default::default()
            })
        }
    }
}

fn filter_to_sql(filter: &QueryFilter) -> Result<String> {
    match filter {
        QueryFilter::Sql(sql) => Ok(sql.clone()),
        QueryFilter::Substrait(_) => Err(Error::NotSupported {
            message: "Substrait filters are not supported for server-side queries".to_string(),
        }),
        QueryFilter::Datafusion(expr) => expr_to_sql_string(expr),
    }
}

/// Extract query vector(s) from Arrow arrays into the namespace format.
fn extract_query_vector(
    query_vectors: &[Arc<dyn arrow_array::Array>],
) -> Result<QueryTableRequestVector> {
    if query_vectors.is_empty() {
        return Err(Error::InvalidInput {
            message: "Query vector is required for vector search".to_string(),
        });
    }

    // Handle single vector case
    if query_vectors.len() == 1 {
        let arr = &query_vectors[0];
        let single_vector = array_to_f32_vec(arr)?;
        Ok(QueryTableRequestVector {
            single_vector: Some(single_vector),
            multi_vector: None,
        })
    } else {
        // Handle multi-vector case
        let multi_vector: Result<Vec<Vec<f32>>> =
            query_vectors.iter().map(array_to_f32_vec).collect();
        Ok(QueryTableRequestVector {
            single_vector: None,
            multi_vector: Some(multi_vector?),
        })
    }
}

/// Convert an Arrow array to a Vec<f32>.
fn array_to_f32_vec(arr: &Arc<dyn arrow_array::Array>) -> Result<Vec<f32>> {
    if arr.null_count() > 0 {
        return Err(Error::InvalidInput {
            message: "query vector must not contain null values".to_string(),
        });
    }
    // Handle FixedSizeList (common for vectors)
    if let Some(fsl) = arr
        .as_any()
        .downcast_ref::<arrow_array::FixedSizeListArray>()
    {
        let values = fsl.values();
        if values.null_count() > 0 {
            return Err(Error::InvalidInput {
                message: "query vector must not contain null values".to_string(),
            });
        }
        if let Some(f32_arr) = values.as_any().downcast_ref::<arrow_array::Float32Array>() {
            return Ok(f32_arr.values().to_vec());
        }
    }

    // Handle direct Float32Array
    if let Some(f32_arr) = arr.as_any().downcast_ref::<arrow_array::Float32Array>() {
        return Ok(f32_arr.values().to_vec());
    }

    Err(Error::InvalidInput {
        message: "Query vector must be Float32 type".to_string(),
    })
}

/// Magic bytes that prefix (and suffix) the Arrow IPC *file* format.
const ARROW_IPC_FILE_MAGIC: &[u8] = b"ARROW1";

/// Parse Arrow IPC response from the namespace server.
///
/// The server may return either the Arrow IPC *file* format or the *stream*
/// format. REST/phalanx returns the file format (it begins with the `ARROW1`
/// magic); reading that with a `StreamReader` fails with "failed to fill whole
/// buffer". Detect the magic and pick the matching reader so both are handled.
fn parse_arrow_ipc_stream(
    bytes: bytes::Bytes,
) -> Result<datafusion_execution::SendableRecordBatchStream> {
    use arrow_ipc::reader::{FileReader, StreamReader};
    use std::io::Cursor;

    let (schema, batches) = if bytes.starts_with(ARROW_IPC_FILE_MAGIC) {
        let reader = FileReader::try_new(Cursor::new(bytes), None).map_err(|e| Error::Runtime {
            message: format!("Failed to parse Arrow IPC file response: {}", e),
        })?;
        let schema = reader.schema();
        let batches = reader
            .into_iter()
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| Error::Runtime {
                message: format!("Failed to read Arrow IPC file batches: {}", e),
            })?;
        (schema, batches)
    } else {
        let reader =
            StreamReader::try_new(Cursor::new(bytes), None).map_err(|e| Error::Runtime {
                message: format!("Failed to parse Arrow IPC response: {}", e),
            })?;
        let schema = reader.schema();
        let batches = reader
            .into_iter()
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| Error::Runtime {
                message: format!("Failed to read Arrow IPC batches: {}", e),
            })?;
        (schema, batches)
    };

    // Create a stream from the batches
    let stream = futures::stream::iter(batches.into_iter().map(Ok));
    Ok(Box::pin(
        datafusion_physical_plan::stream::RecordBatchStreamAdapter::new(schema, stream),
    ))
}

#[cfg(test)]
async fn parse_arrow_ipc_response(bytes: bytes::Bytes) -> Result<DatasetRecordBatchStream> {
    Ok(DatasetRecordBatchStream::new(parse_arrow_ipc_stream(
        bytes,
    )?))
}

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use crate::index::scalar::{MatchQuery, Operator as FullTextOperator};
    use arrow::datatypes::UInt8Type;
    use arrow_array::{
        ArrayRef, FixedSizeListArray, Float32Array, Int32Array, RecordBatch, StringArray,
        StructArray,
    };
    use futures::TryStreamExt;
    use lance::dataset::builder::DatasetBuilder;
    use lance::io::exec::ANNIvfSubIndexExec;
    use lance_arrow::FixedSizeListArrayExt;
    use lance_index::{IndexType, vector::DIST_COL};
    use lance_io::assert_io_eq;
    use lance_linalg::distance::DistanceType as LanceDistanceType;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use super::*;
    use crate::query::{ExecutableQuery, QueryBase, QueryExecutionOptions, QueryRequest};
    use crate::table::BaseTable;

    fn fixed_size_list_array(values: Vec<f32>, dimension: i32) -> FixedSizeListArray {
        FixedSizeListArray::try_new_from_values(Float32Array::from(values), dimension).unwrap()
    }

    fn collect_i32(batches: &[RecordBatch]) -> Vec<i32> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    #[tokio::test]
    async fn metadata_unordered_fts_preserves_ranked_page() -> Result<()> {
        use crate::query::{HitRelation, TrackTotalHits};
        use std::num::NonZeroU64;

        fn scored_ids(batches: &[RecordBatch]) -> Vec<(i32, u32)> {
            batches
                .iter()
                .flat_map(|batch| {
                    let ids = batch["id"].as_primitive::<arrow_array::types::Int32Type>();
                    let scores = batch["_score"].as_primitive::<Float32Type>();
                    ids.values()
                        .iter()
                        .zip(scores.values().iter())
                        .map(|(&id, &score)| (id, score.to_bits()))
                })
                .collect()
        }

        // Equal document lengths and distinct term frequencies yield an unambiguous cutoff.
        let text = [
            "dog fish fish fish",
            "dog dog dog fish",
            "dog dog dog dog",
            "dog dog fish fish",
            "fish fish fish fish",
        ];
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from(vec![0, 1, 2, 3, 4])) as ArrayRef,
            ),
            (
                "text",
                Arc::new(StringArray::from_iter_values(text)) as ArrayRef,
            ),
        ])?;
        let db = crate::connect("memory://metadata_unordered_fts")
            .execute()
            .await?;
        let table = db.create_table("docs", batch).execute().await?;
        table
            .create_index(&["text"], crate::index::Index::FTS(Default::default()))
            .execute()
            .await?;
        let search = table
            .query()
            .full_text_search(FullTextSearchQuery::new("dog".into()));
        let ranked = scored_ids(&search.execute().await?.try_collect::<Vec<_>>().await?);
        assert_eq!(
            ranked.iter().map(|row| row.0).collect::<Vec<_>>(),
            [2, 1, 3, 0]
        );

        let native = table.as_native().unwrap();
        let dataset = native.dataset.get().await?;
        for offset in [0, 1] {
            let query = search
                .clone()
                .ordered_results(false)
                .limit(2)
                .offset(offset);
            let request = AnyQuery::Query(query.current_request().clone()).into_canonicalized()?;
            let mut scanner = dataset.scan();
            let options = QueryExecutionOptions::default();
            assert!(
                configure_scanner(
                    native,
                    &dataset,
                    &request,
                    &mut scanner,
                    &options,
                    false,
                    false
                )
                .await?
                .is_none()
            );
            let plan = scanner.explain_plan(false).await?;
            assert_eq!(plan.contains("output_order=heap"), offset == 0, "{plan}");

            for (mode, hits) in [
                (TrackTotalHits::Off, None),
                (TrackTotalHits::Exact, Some((4, HitRelation::Exact))),
                (
                    TrackTotalHits::UpTo(NonZeroU64::new(3).unwrap()),
                    Some((3, HitRelation::GreaterThanOrEqual)),
                ),
            ] {
                let result = query
                    .execute_with_metadata(
                        options.clone(),
                        MetadataRequest::new().track_total_hits(mode),
                    )
                    .await?;
                let metadata = result.metadata_handle();
                let mut actual = scored_ids(&result.try_collect::<Vec<_>>().await?);
                let mut expected = ranked[offset..offset + 2].to_vec();
                if offset == 0 {
                    actual.sort_unstable();
                    expected.sort_unstable();
                }
                assert_eq!(actual, expected, "{mode:?}, offset={offset}");
                assert_eq!(
                    metadata
                        .metadata()
                        .unwrap()
                        .total_hits
                        .map(|h| (h.value, h.relation)),
                    hits
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_parse_arrow_ipc_response_handles_file_and_stream() {
        use arrow_array::{Int32Array, RecordBatch};
        use arrow_ipc::writer::{FileWriter, StreamWriter};
        use arrow_schema::{DataType, Field, Schema};

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef],
        )
        .unwrap();

        // Arrow IPC *file* format -- what REST/phalanx returns. Previously this
        // failed with "failed to fill whole buffer" because we used a StreamReader.
        let mut file_buf = Vec::new();
        {
            let mut writer = FileWriter::try_new(&mut file_buf, &schema).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        assert!(file_buf.starts_with(ARROW_IPC_FILE_MAGIC));
        let rows: usize = parse_arrow_ipc_response(bytes::Bytes::from(file_buf))
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert_eq!(rows, 3);

        // Arrow IPC *stream* format must still parse.
        let mut stream_buf = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut stream_buf, &schema).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        assert!(!stream_buf.starts_with(ARROW_IPC_FILE_MAGIC));
        let rows: usize = parse_arrow_ipc_response(bytes::Bytes::from(stream_buf))
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert_eq!(rows, 3);
    }

    #[test]
    fn test_convert_to_namespace_query_carries_branch_and_version() {
        // Live main handle: no selectors, server reads main's latest.
        let plain = AnyQuery::Query(QueryRequest::default());
        let request = convert_to_namespace_query(&plain, None, None).unwrap();
        assert_eq!(request.branch, None);
        assert_eq!(request.version, None);

        // Live branch handle: branch only, version stays unset.
        let request = convert_to_namespace_query(&plain, Some("exp".to_string()), None).unwrap();
        assert_eq!(request.branch, Some("exp".to_string()));
        assert_eq!(request.version, None);

        // Pinned branch handle: both selectors.
        let request = convert_to_namespace_query(&plain, Some("exp".to_string()), Some(7)).unwrap();
        assert_eq!(request.branch, Some("exp".to_string()));
        assert_eq!(request.version, Some(7));

        // Pinned main handle: version only.
        let request = convert_to_namespace_query(&plain, None, Some(3)).unwrap();
        assert_eq!(request.branch, None);
        assert_eq!(request.version, Some(3));

        // Vector queries carry the selectors too.
        let query_vector = Arc::new(Float32Array::from(vec![1.0, 2.0]));
        let vector = AnyQuery::VectorQuery(VectorQueryRequest {
            query_vector: vec![query_vector as Arc<dyn Array>],
            ..Default::default()
        });
        let request =
            convert_to_namespace_query(&vector, Some("exp".to_string()), Some(2)).unwrap();
        assert_eq!(request.branch, Some("exp".to_string()));
        assert_eq!(request.version, Some(2));
    }

    #[test]
    fn test_convert_to_namespace_query_vector() {
        let query_vector = Arc::new(Float32Array::from(vec![1.0, 2.0, 3.0, 4.0]));

        let vq = VectorQueryRequest {
            base: QueryRequest {
                limit: Some(10),
                offset: Some(5),
                filter: Some(QueryFilter::Sql("id > 0".to_string())),
                select: Select::Columns(vec!["id".to_string()]),
                ..Default::default()
            },
            column: Some("vector".to_string()),
            // We cast here to satisfy the struct definition
            query_vector: vec![query_vector as Arc<dyn Array>],
            distance_type: Some(crate::DistanceType::L2),
            ..Default::default()
        };

        let any_query = AnyQuery::VectorQuery(vq);

        let ns_request = convert_to_namespace_query(&any_query, None, None).unwrap();

        assert_eq!(ns_request.k, 10);
        assert_eq!(ns_request.offset, Some(5));
        assert_eq!(ns_request.filter, Some("id > 0".to_string()));
        assert_eq!(
            ns_request
                .columns
                .as_ref()
                .and_then(|c| c.column_names.as_ref()),
            Some(&vec!["id".to_string()])
        );
        assert_eq!(ns_request.vector_column, Some("vector".to_string()));
        assert_eq!(ns_request.distance_type, Some("l2".to_string()));
        assert_eq!(ns_request.nprobes, None);

        // Verify the vector data was extracted correctly
        assert!(ns_request.vector.single_vector.is_some());
        assert_eq!(
            ns_request.vector.single_vector.as_ref().unwrap(),
            &vec![1.0, 2.0, 3.0, 4.0]
        );
    }

    #[test]
    fn test_namespace_query_probe_pushdown_compatibility() {
        let default_query = AnyQuery::VectorQuery(VectorQueryRequest::default());
        assert!(!requires_local_namespace_execution(&default_query));

        for effort in [0.0, 0.5, 1.0] {
            let effort_query = AnyQuery::VectorQuery(VectorQueryRequest {
                query_vector: vec![Arc::new(Float32Array::from(vec![1.0, 2.0]))],
                search_effort: Some(effort),
                ..Default::default()
            });
            assert!(requires_local_namespace_execution(&effort_query));
            assert!(matches!(
                convert_to_namespace_query(&effort_query, None, None),
                Err(Error::NotSupported { message }) if message.contains("search_effort")
            ));
        }

        for parallelism in [-1, 0, 1, 4] {
            let query = AnyQuery::VectorQuery(VectorQueryRequest {
                query_vector: vec![Arc::new(Float32Array::from(vec![1.0, 2.0]))],
                query_parallelism: Some(parallelism),
                ..Default::default()
            });
            assert!(requires_local_namespace_execution(&query));
            assert!(matches!(convert_to_namespace_query(&query, None, None),
                Err(Error::NotSupported { message }) if message.contains("query_parallelism")));
        }
        let nprobes_query = AnyQuery::VectorQuery(VectorQueryRequest {
            query_vector: vec![Arc::new(Float32Array::from(vec![1.0, 2.0]))],
            nprobes: Some(20),
            ..Default::default()
        });
        assert!(!requires_local_namespace_execution(&nprobes_query));
        assert_eq!(
            convert_to_namespace_query(&nprobes_query, None, None)
                .unwrap()
                .nprobes,
            Some(20)
        );

        let minimum_query = AnyQuery::VectorQuery(VectorQueryRequest {
            query_vector: vec![Arc::new(Float32Array::from(vec![1.0, 2.0]))],
            minimum_nprobes: Some(5),
            ..Default::default()
        });
        assert!(!requires_local_namespace_execution(&minimum_query));
        let request = convert_to_namespace_query(&minimum_query, None, None).unwrap();
        assert_eq!(request.minimum_nprobes, Some(5));
        assert_eq!(request.maximum_nprobes, None);

        let maximum_query = AnyQuery::VectorQuery(VectorQueryRequest {
            query_vector: vec![Arc::new(Float32Array::from(vec![1.0, 2.0]))],
            maximum_nprobes: Some(10),
            ..Default::default()
        });
        assert!(!requires_local_namespace_execution(&maximum_query));
        let request = convert_to_namespace_query(&maximum_query, None, None).unwrap();
        assert_eq!(request.minimum_nprobes, None);
        assert_eq!(request.maximum_nprobes, Some(10));

        let exact_query = AnyQuery::VectorQuery(VectorQueryRequest {
            query_vector: vec![Arc::new(Float32Array::from(vec![1.0, 2.0]))],
            nprobes: Some(8),
            minimum_nprobes: Some(20),
            maximum_nprobes: Some(20),
            ..Default::default()
        });
        assert!(!requires_local_namespace_execution(&exact_query));
        let request = convert_to_namespace_query(&exact_query, None, None).unwrap();
        assert_eq!(request.nprobes, Some(8));
        assert_eq!(request.minimum_nprobes, Some(20));
        assert_eq!(request.maximum_nprobes, Some(20));

        let explicitly_unbounded_query = AnyQuery::VectorQuery(VectorQueryRequest {
            query_vector: vec![Arc::new(Float32Array::from(vec![1.0, 2.0]))],
            nprobes: Some(8),
            maximum_nprobes: Some(0),
            ..Default::default()
        });
        let request = convert_to_namespace_query(&explicitly_unbounded_query, None, None).unwrap();
        assert_eq!(request.nprobes, Some(8));
        assert_eq!(request.maximum_nprobes, Some(0));
    }

    #[test]
    fn test_namespace_query_wand_factor_pushdown_compatibility() {
        let fts = lance_index::scalar::FullTextSearchQuery::new("test".into());
        let default_query = AnyQuery::Query(QueryRequest {
            full_text_search: Some(fts),
            ..Default::default()
        });
        assert!(!requires_local_namespace_execution(&default_query));

        let mut fts_with_wand = lance_index::scalar::FullTextSearchQuery::new("test".into());
        fts_with_wand.wand_factor = Some(1.5);
        let wand_query = AnyQuery::Query(QueryRequest {
            full_text_search: Some(fts_with_wand.clone()),
            ..Default::default()
        });
        assert!(requires_local_namespace_execution(&wand_query));

        let mut fts_with_wand_1_0 = lance_index::scalar::FullTextSearchQuery::new("test".into());
        fts_with_wand_1_0.wand_factor = Some(1.0);
        let wand_1_0_query = AnyQuery::Query(QueryRequest {
            full_text_search: Some(fts_with_wand_1_0.clone()),
            ..Default::default()
        });
        assert!(!requires_local_namespace_execution(&wand_1_0_query));
        assert!(convert_to_namespace_query(&wand_1_0_query, None, None).is_ok());

        let default_hybrid = AnyQuery::VectorQuery(VectorQueryRequest {
            query_vector: vec![Arc::new(Float32Array::from(vec![1.0, 2.0]))],
            base: QueryRequest {
                full_text_search: Some(lance_index::scalar::FullTextSearchQuery::new(
                    "test".into(),
                )),
                ..Default::default()
            },
            ..Default::default()
        });
        assert!(!requires_local_namespace_execution(&default_hybrid));
        assert!(convert_to_namespace_query(&default_hybrid, None, None).is_ok());

        let wand_hybrid = AnyQuery::VectorQuery(VectorQueryRequest {
            query_vector: vec![Arc::new(Float32Array::from(vec![1.0, 2.0]))],
            base: QueryRequest {
                full_text_search: Some(fts_with_wand),
                ..Default::default()
            },
            ..Default::default()
        });
        assert!(requires_local_namespace_execution(&wand_hybrid));

        let wand_1_0_hybrid = AnyQuery::VectorQuery(VectorQueryRequest {
            query_vector: vec![Arc::new(Float32Array::from(vec![1.0, 2.0]))],
            base: QueryRequest {
                full_text_search: Some(fts_with_wand_1_0),
                ..Default::default()
            },
            ..Default::default()
        });
        assert!(!requires_local_namespace_execution(&wand_1_0_hybrid));
        assert!(convert_to_namespace_query(&wand_1_0_hybrid, None, None).is_ok());

        assert!(matches!(
            convert_to_namespace_query(&wand_query, None, None),
            Err(Error::NotSupported { message }) if message.contains("wand_factor")
        ));
        assert!(matches!(
            convert_to_namespace_query(&wand_hybrid, None, None),
            Err(Error::NotSupported { message }) if message.contains("wand_factor")
        ));
    }

    #[test]
    fn test_namespace_query_fts_limit_and_zero_limit_require_local_execution() {
        let fts_with_limit =
            lance_index::scalar::FullTextSearchQuery::new("test".into()).limit(Some(2));
        let fts_limit_query = AnyQuery::Query(QueryRequest {
            full_text_search: Some(fts_with_limit.clone()),
            ..Default::default()
        });
        assert!(requires_local_namespace_execution(&fts_limit_query));
        assert!(matches!(
            convert_to_namespace_query(&fts_limit_query, None, None),
            Err(Error::NotSupported { message }) if message.contains("FullTextSearchQuery.limit")
        ));

        let fts_limit_hybrid = AnyQuery::VectorQuery(VectorQueryRequest {
            query_vector: vec![Arc::new(Float32Array::from(vec![1.0, 2.0]))],
            base: QueryRequest {
                full_text_search: Some(fts_with_limit),
                ..Default::default()
            },
            ..Default::default()
        });
        assert!(requires_local_namespace_execution(&fts_limit_hybrid));
        assert!(matches!(
            convert_to_namespace_query(&fts_limit_hybrid, None, None),
            Err(Error::NotSupported { message }) if message.contains("FullTextSearchQuery.limit")
        ));

        // limit(0) must force local execution for plain, FTS, and vector queries alike
        let plain_zero = AnyQuery::Query(QueryRequest {
            limit: Some(0),
            ..Default::default()
        });
        assert!(requires_local_namespace_execution(&plain_zero));

        let fts_zero = AnyQuery::Query(QueryRequest {
            limit: Some(0),
            full_text_search: Some(lance_index::scalar::FullTextSearchQuery::new("test".into())),
            ..Default::default()
        });
        assert!(requires_local_namespace_execution(&fts_zero));

        let vector_zero = AnyQuery::VectorQuery(VectorQueryRequest {
            query_vector: vec![Arc::new(Float32Array::from(vec![1.0, 2.0]))],
            base: QueryRequest {
                limit: Some(0),
                ..Default::default()
            },
            ..Default::default()
        });
        assert!(requires_local_namespace_execution(&vector_zero));
    }

    #[test]
    fn test_namespace_query_unsupported_fts_features_fall_back_locally() {
        use lance_index::scalar::inverted::DocumentGranularity;
        use lance_index::scalar::inverted::query::{
            BooleanQuery, CombinedFieldsQuery, MatchQuery, Occur, PhraseQuery,
        };

        let combined = CombinedFieldsQuery::try_new(
            "hello".to_string(),
            vec!["title".to_string(), "body".to_string()],
        )
        .unwrap();
        let nested_combined =
            BooleanQuery::new([(Occur::Must, FtsQuery::CombinedFields(combined.clone()))]);
        let match_auto_fuzz = MatchQuery::new("hellp".to_string())
            .with_column(Some("title".to_string()))
            .with_fuzziness(None);
        let nested_auto_fuzz =
            BooleanQuery::new([(Occur::Must, FtsQuery::Match(match_auto_fuzz.clone()))]);
        let match_granularity = MatchQuery::new("hello".to_string())
            .with_column(Some("title".to_string()))
            .with_document_granularity(DocumentGranularity::Row);
        let phrase_granularity = PhraseQuery::new("hello world".to_string())
            .with_column(Some("title".to_string()))
            .with_document_granularity(DocumentGranularity::Row);

        for (fts_query, expected_feature) in [
            (FtsQuery::CombinedFields(combined), "CombinedFieldsQuery"),
            (FtsQuery::Boolean(nested_combined), "CombinedFieldsQuery"),
            (FtsQuery::Match(match_auto_fuzz), "automatic fuzziness"),
            (FtsQuery::Boolean(nested_auto_fuzz), "automatic fuzziness"),
            (FtsQuery::Match(match_granularity), "document_granularity"),
            (FtsQuery::Phrase(phrase_granularity), "document_granularity"),
        ] {
            let query = AnyQuery::Query(QueryRequest {
                full_text_search: Some(lance_index::scalar::FullTextSearchQuery::new_query(
                    fts_query,
                )),
                ..Default::default()
            });
            assert!(
                requires_local_namespace_execution(&query),
                "expected {expected_feature} to require local execution"
            );
            assert!(
                matches!(
                    convert_to_namespace_query(&query, None, None),
                    Err(Error::NotSupported { message }) if message.contains(expected_feature)
                ),
                "expected NotSupported mentioning {expected_feature}"
            );
        }
    }

    #[test]
    fn test_convert_to_namespace_query_plain_query() {
        let q = QueryRequest {
            limit: Some(20),
            offset: Some(5),
            filter: Some(QueryFilter::Sql("id > 5".to_string())),
            select: Select::Columns(vec!["id".to_string()]),
            with_row_id: true,
            ..Default::default()
        };

        let any_query = AnyQuery::Query(q);

        let ns_request = convert_to_namespace_query(&any_query, None, None).unwrap();

        assert_eq!(ns_request.k, 20);
        assert_eq!(ns_request.offset, Some(5));
        assert_eq!(ns_request.filter, Some("id > 5".to_string()));
        assert_eq!(
            ns_request
                .columns
                .as_ref()
                .and_then(|c| c.column_names.as_ref()),
            Some(&vec!["id".to_string()])
        );
        assert_eq!(ns_request.with_row_id, Some(true));
        assert_eq!(ns_request.bypass_vector_index, Some(true));
        assert!(ns_request.vector_column.is_none());

        assert!(ns_request.vector.single_vector.as_ref().unwrap().is_empty());
    }

    #[test]
    fn test_convert_to_namespace_query_plain_query_without_limit() {
        let any_query = AnyQuery::Query(QueryRequest::default());

        let ns_request = convert_to_namespace_query(&any_query, None, None).unwrap();

        assert_eq!(ns_request.k, i32::MAX);
    }

    #[test]
    fn test_convert_to_namespace_query_plain_query_with_explicit_limit() {
        let any_query = AnyQuery::Query(QueryRequest {
            limit: Some(10),
            ..Default::default()
        });

        let ns_request = convert_to_namespace_query(&any_query, None, None).unwrap();

        assert_eq!(ns_request.k, 10);
    }

    #[test]
    fn test_convert_to_namespace_query_vector_without_limit() {
        let query_vector = Arc::new(Float32Array::from(vec![1.0, 2.0, 3.0, 4.0]));
        let any_query = AnyQuery::VectorQuery(VectorQueryRequest {
            query_vector: vec![query_vector as ArrayRef],
            ..Default::default()
        });

        let ns_request = convert_to_namespace_query(&any_query, None, None).unwrap();

        assert_eq!(ns_request.k, 10);
    }

    #[test]
    fn test_convert_to_namespace_query_fts_without_limit() {
        let any_query = AnyQuery::Query(QueryRequest {
            full_text_search: Some(lance_index::scalar::FullTextSearchQuery::new(
                "hello world".to_string(),
            )),
            ..Default::default()
        });

        let ns_request = convert_to_namespace_query(&any_query, None, None).unwrap();

        assert_eq!(ns_request.k, i32::MAX);
    }

    #[test]
    fn test_convert_to_namespace_query_fast_search_override() {
        let unset_plain = AnyQuery::Query(QueryRequest::default());
        assert_eq!(
            convert_to_namespace_query(&unset_plain, None, None)
                .unwrap()
                .fast_search,
            None
        );

        let mut enabled_plain = QueryRequest::default();
        enabled_plain.set_fast_search(true);
        assert_eq!(
            convert_to_namespace_query(&AnyQuery::Query(enabled_plain), None, None)
                .unwrap()
                .fast_search,
            Some(true)
        );

        let mut disabled_plain = QueryRequest::default();
        disabled_plain.set_fast_search(false);
        assert_eq!(
            convert_to_namespace_query(&AnyQuery::Query(disabled_plain), None, None)
                .unwrap()
                .fast_search,
            Some(false)
        );

        let query_vector = Arc::new(Float32Array::from(vec![1.0, 2.0, 3.0, 4.0]));
        let unset_vector = AnyQuery::VectorQuery(VectorQueryRequest {
            query_vector: vec![query_vector.clone() as ArrayRef],
            ..Default::default()
        });
        assert_eq!(
            convert_to_namespace_query(&unset_vector, None, None)
                .unwrap()
                .fast_search,
            None
        );

        let mut disabled_vector = VectorQueryRequest {
            query_vector: vec![query_vector as ArrayRef],
            ..Default::default()
        };
        disabled_vector.base.set_fast_search(false);
        assert_eq!(
            convert_to_namespace_query(&AnyQuery::VectorQuery(disabled_vector), None, None)
                .unwrap()
                .fast_search,
            Some(false)
        );
    }

    #[test]
    fn test_namespace_fts_operators_and_unbounded_counts() {
        for columns in [
            vec!["text".to_string()],
            vec!["title".to_string(), "body".to_string()],
        ] {
            let fts = FullTextSearchQuery::new_query(
                MatchQuery::new("gripper closed".to_string())
                    .with_operator(FullTextOperator::And)
                    .into(),
            )
            .with_columns(&columns)
            .unwrap();
            let request = convert_to_namespace_query(
                &AnyQuery::Query(QueryRequest {
                    full_text_search: Some(fts),
                    ..Default::default()
                }),
                None,
                None,
            )
            .unwrap();
            assert_eq!(request.k, i32::MAX);
            let full_text_query = request.full_text_query.unwrap();
            assert!(full_text_query.string_query.is_none());
            let query =
                serde_json::to_value(full_text_query.structured_query.unwrap().query).unwrap();
            if columns.len() == 1 {
                assert_eq!(query["match"]["operator"], "And");
                assert_eq!(query["match"]["column"], "text");
            } else {
                let leaves = query["multi_match"]["match_queries"].as_array().unwrap();
                assert_eq!(leaves.len(), 2);
                assert!(leaves.iter().all(|leaf| leaf["operator"] == "And"));
            }
        }
        let request =
            namespace_fts_query(&FullTextSearchQuery::new("gripper closed".to_string())).unwrap();
        assert_eq!(request.string_query.unwrap().query, "gripper closed");
        assert!(request.structured_query.is_none());
    }

    #[tokio::test]
    async fn test_namespace_fts_preserves_match_query_options_with_or_operator() {
        use crate::connect_namespace;
        use crate::connection::NamespaceClientPushdownOperation;
        use crate::index::Index;
        use crate::index::scalar::FtsIndexBuilder;

        // 1. Unit check: non-default MatchQuery options with Operator::Or must serialize
        //    as StructuredFtsQuery instead of degrading to StringFtsQuery.
        let cases = [
            (
                "fuzziness",
                MatchQuery::new("hellp".to_string())
                    .with_column(Some("text".to_string()))
                    .with_fuzziness(Some(1)),
                "fuzziness",
                serde_json::json!(1),
            ),
            (
                "boost",
                MatchQuery::new("hello".to_string())
                    .with_column(Some("text".to_string()))
                    .with_boost(2.5),
                "boost",
                serde_json::json!(2.5),
            ),
            (
                "max_expansions",
                MatchQuery::new("hello".to_string())
                    .with_column(Some("text".to_string()))
                    .with_max_expansions(10),
                "max_expansions",
                serde_json::json!(10),
            ),
            (
                "prefix_length",
                MatchQuery::new("hello".to_string())
                    .with_column(Some("text".to_string()))
                    .with_prefix_length(2),
                "prefix_length",
                serde_json::json!(2),
            ),
        ];
        for (label, mq, field, expected) in cases {
            let fts = FullTextSearchQuery::new_query(FtsQuery::Match(mq));
            let request = namespace_fts_query(&fts).unwrap();
            assert!(
                request.string_query.is_none(),
                "{label}: expected StructuredFtsQuery, got StringFtsQuery"
            );
            let query = serde_json::to_value(
                request
                    .structured_query
                    .expect("expected structured_query")
                    .query,
            )
            .unwrap();
            assert_eq!(query["match"][field], expected, "mismatch for {label}");
        }

        // 2. End-to-end check through QueryTable pushdown on a directory namespace:
        //    fuzzy MatchQuery with default Operator::Or must match "hello world".
        let dir = tempfile::tempdir().unwrap();
        let conn = connect_namespace(
            "dir",
            std::collections::HashMap::from([(
                "root".to_string(),
                dir.path().to_string_lossy().to_string(),
            )]),
        )
        .pushdown_operations([NamespaceClientPushdownOperation::QueryTable])
        .execute()
        .await
        .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("text", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["hello world", "goodbye moon"])),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("fts_pushdown", batch)
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["text"], Index::FTS(FtsIndexBuilder::default()))
            .execute()
            .await
            .unwrap();

        let q = MatchQuery::new("hellp".to_string())
            .with_column(Some("text".to_string()))
            .with_fuzziness(Some(1));
        let batches = table
            .query()
            .full_text_search(FullTextSearchQuery::new_query(FtsQuery::Match(q)))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 1);
    }

    #[tokio::test]
    async fn test_namespace_query_prefix_match_preserves_local_semantics() {
        use crate::connect_namespace;
        use crate::index::{Index, scalar::FtsIndexBuilder};
        use lance_index::scalar::FullTextSearchQuery;
        use lance_index::scalar::inverted::query::{
            BooleanQuery, BoostQuery, MultiMatchQuery, Occur, Operator,
        };

        // Plain-string normalization remains intact for default MatchQuery.
        let plain = FullTextSearchQuery::new_query(FtsQuery::Match(
            MatchQuery::new("lazy wal".to_string()).with_column(Some("text".to_string())),
        ));
        let plain_req = namespace_fts_query(&plain).unwrap();
        assert!(plain_req.string_query.is_some());
        assert!(plain_req.structured_query.is_none());

        let prefix_mq = MatchQuery::new("lazy wal".to_string())
            .with_column(Some("text".to_string()))
            .with_operator(Operator::And)
            .with_last_as_prefix(true);
        let default_prefix_mq = MatchQuery::new("wal".to_string())
            .with_column(Some("text".to_string()))
            .with_last_as_prefix(true);

        // Plain-string default fields + `last_as_prefix: true` must NOT normalize to StringFtsQuery,
        // and all top-level + nested forms must route to local execution.
        let mut multi =
            MultiMatchQuery::try_new("lazy wal".to_string(), vec!["text".to_string()]).unwrap();
        multi.match_queries = vec![prefix_mq.clone()];
        let boost = BoostQuery::new(
            FtsQuery::Match(MatchQuery::new("lazy".to_string()).with_column(Some("text".into()))),
            FtsQuery::Match(prefix_mq.clone()),
            Some(0.5),
        );
        let nested_bool = BooleanQuery::new([(Occur::Must, FtsQuery::Match(prefix_mq.clone()))]);

        for fts_query in [
            FtsQuery::Match(default_prefix_mq),
            FtsQuery::Match(prefix_mq.clone()),
            FtsQuery::MultiMatch(multi),
            FtsQuery::Boost(boost),
            FtsQuery::Boolean(nested_bool.clone()),
        ] {
            let fts = FullTextSearchQuery::new_query(fts_query);
            assert!(matches!(
                namespace_fts_query(&fts),
                Err(Error::NotSupported { message }) if message.contains("last_as_prefix")
            ));
            let any_query = AnyQuery::Query(QueryRequest {
                full_text_search: Some(fts),
                ..Default::default()
            });
            assert!(requires_local_namespace_execution(&any_query));
            assert!(matches!(
                convert_to_namespace_query(&any_query, None, None),
                Err(Error::NotSupported { message }) if message.contains("last_as_prefix")
            ));
        }

        // End-to-end check on a QueryTable-pushdown namespace connection:
        // "lazy wal" with Operator::And + last_as_prefix=true must match "lazy walrus"
        // via local fallback (pushdown stripping `last_as_prefix` would return 0 rows).
        let dir = tempfile::tempdir().unwrap();
        let conn = connect_namespace(
            "dir",
            std::collections::HashMap::from([(
                "root".to_string(),
                dir.path().to_string_lossy().to_string(),
            )]),
        )
        .pushdown_operations([NamespaceClientPushdownOperation::QueryTable])
        .execute()
        .await
        .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("text", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["lazy walrus", "lazy otter"])),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("fts_prefix_local_fallback", batch)
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["text"], Index::FTS(FtsIndexBuilder::default()))
            .execute()
            .await
            .unwrap();

        for query in [FtsQuery::Match(prefix_mq), FtsQuery::Boolean(nested_bool)] {
            let batches = table
                .query()
                .full_text_search(FullTextSearchQuery::new_query(query))
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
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
            assert_eq!(ids, vec![1]);
        }
    }

    #[tokio::test]
    async fn test_execute_query_local_routing() {
        use crate::connect;
        use crate::table::query::execute_query;
        use arrow_schema::{DataType, Field, Schema};

        let conn = connect("memory://").execute().await.unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5]))],
        )
        .unwrap();

        let table = conn
            .create_table("test_routing", vec![batch])
            .execute()
            .await
            .unwrap();

        let native_table = table.as_native().unwrap();

        // Setup a request
        let req = QueryRequest {
            filter: Some(QueryFilter::Sql("id > 3".to_string())),
            ..Default::default()
        };
        let query = AnyQuery::Query(req);

        // Action: Call execute_query directly
        // This validates that execute_query correctly routes to the local DataFusion engine
        // when table.namespace_client is None.
        let stream = execute_query(native_table, &query, QueryExecutionOptions::default())
            .await
            .unwrap();

        // Verify results
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        let count: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(count, 2); // 4 and 5
    }

    #[tokio::test]
    async fn test_missing_filter_field_lists_nested_fields_in_local_planners() {
        use crate::connect;
        use arrow_schema::{DataType, Field, Schema};

        let conn = connect("memory://").execute().await.unwrap();
        let metadata = Arc::new(StructArray::from(vec![
            (
                Arc::new(Field::new("year", DataType::Int32, false)),
                Arc::new(Int32Array::from(vec![2024])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("genre", DataType::Utf8, false)),
                Arc::new(StringArray::from(vec!["fiction"])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("Title", DataType::Int32, false)),
                Arc::new(Int32Array::from(vec![7])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("true", DataType::Int32, false)),
                Arc::new(Int32Array::from(vec![8])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("", DataType::Int32, false)),
                Arc::new(Int32Array::from(vec![10])) as ArrayRef,
            ),
        ]));
        let vector = Arc::new(fixed_size_list_array(vec![0.0, 1.0], 2));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("vector", vector.data_type().clone(), false),
            Field::new("content", DataType::Utf8, false),
            Field::new("metadata", metadata.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1])),
                vector,
                Arc::new(StringArray::from(vec!["example"])),
                metadata,
            ],
        )
        .unwrap();
        let table = conn
            .create_table("nested_error", batch)
            .execute()
            .await
            .unwrap();

        let error = table
            .query()
            .only_if("year = 2024")
            .execute()
            .await
            .err()
            .expect("query should reject the unqualified nested field");
        let case_sensitive_path = "`metadata`.`Title`";
        let keyword_path = "`metadata`.`true`";
        let expected = format!(
            "No field named year. Valid fields are `id`, `vector`, `content`, `metadata`.`year`, `metadata`.`genre`, {case_sensitive_path}, {keyword_path}."
        );

        assert!(
            error.to_string().contains(&expected),
            "unexpected error: {error}"
        );
        for (path, value) in [(case_sensitive_path, 7), (keyword_path, 8)] {
            table
                .query()
                .only_if(format!("{path} = {value}"))
                .execute()
                .await
                .expect("the path advertised by the diagnostic should be reusable");
        }

        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table
            .enable_rte(crate::table::RTEWriteSpec::unsharded())
            .await
            .unwrap();
        let lsm_error = table
            .query()
            .only_if("year = 2024")
            .execute()
            .await
            .err()
            .expect("LSM query should reject the unqualified nested field");

        assert!(
            lsm_error.to_string().contains(&expected),
            "unexpected LSM error: {lsm_error}"
        );
        for (path, value) in [(case_sensitive_path, 7), (keyword_path, 8)] {
            table
                .query()
                .only_if(format!("{path} = {value}"))
                .execute()
                .await
                .expect("the path advertised by the diagnostic should be reusable in LSM queries");
        }
    }

    #[test]
    fn test_leaf_field_paths_preserve_arbitrary_depth() {
        use arrow_schema::{DataType, Field, Schema};

        fn nested_field(path: &[&str]) -> Field {
            let mut segments = path.iter().rev();
            let mut field = Field::new(
                *segments.next().expect("path must have a leaf"),
                DataType::Int32,
                false,
            );
            for segment in segments {
                field = Field::new(*segment, DataType::Struct(vec![field].into()), false);
            }
            field
        }

        let schema = Schema::new(vec![
            nested_field(&["a", "b", "c", "d", "e"]),
            nested_field(&["metadata", "child.with.dot"]),
            nested_field(&["metadata", "Title"]),
            nested_field(&["metadata", "123child"]),
            nested_field(&["metadata", "child`tick"]),
            nested_field(&["metadata", ""]),
            nested_field(&["", "child"]),
        ]);

        assert_eq!(
            leaf_field_paths(&schema),
            vec![
                "`a`.`b`.`c`.`d`.`e`",
                "`metadata`.`child.with.dot`",
                "`metadata`.`Title`",
                "`metadata`.`123child`",
                "`metadata`.`child``tick`",
            ]
        );

        let source = DataFusionError::SchemaError(
            Box::new(SchemaError::FieldNotFound {
                field: Box::new(Column::from_name("missing")),
                valid_fields: Vec::new(),
            }),
            Box::new(None),
        );
        let error = field_not_found_diagnostic(&source, &schema).unwrap();
        assert!(matches!(&error, Error::FieldNotFound { name, .. } if name == "missing"));
        assert!(matches!(
            std::error::Error::source(&error)
                .unwrap()
                .downcast_ref::<lance::Error>(),
            Some(lance::Error::FieldNotFound { .. })
        ));
        assert!(
            error.to_string().contains(
                "Valid fields are `a`.`b`.`c`.`d`.`e`, `metadata`.`child.with.dot`, `metadata`.`Title`, `metadata`.`123child`, `metadata`.`child``tick`"
            ),
            "unexpected error: {error}"
        );
    }

    #[derive(Debug, Default)]
    struct CountingNamespaceClient {
        query_table_calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl LanceNamespace for CountingNamespaceClient {
        fn namespace_id(&self) -> String {
            "counting".to_string()
        }

        async fn query_table(&self, _request: NsQueryTableRequest) -> lance::Result<bytes::Bytes> {
            self.query_table_calls.fetch_add(1, Ordering::SeqCst);
            panic!("query must not be pushed down to namespace query_table");
        }
    }

    #[tokio::test]
    async fn test_dynamic_projection_with_namespace_pushdown_runs_locally() {
        let db = crate::connect("memory://").execute().await.unwrap();
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
        )])
        .unwrap();
        let table = db
            .create_table("dynamic_projection", batch)
            .execute()
            .await
            .unwrap();
        let namespace = Arc::new(CountingNamespaceClient::default());
        let mut native = table.as_native().unwrap().clone();
        native.namespace_client = Some(namespace.clone());
        native
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);
        let table = crate::Table::new(Arc::new(native), table.database().clone());

        let batches = table
            .query()
            .select(Select::dynamic(&[("doubled", "CAST(id * 2 AS INT)")]))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches[0].schema().field(0).name(), "doubled");
        assert_eq!(collect_i32(&batches), [2, 4]);
        assert_eq!(namespace.query_table_calls.load(Ordering::SeqCst), 0);
    }

    async fn assert_zero_limit_keeps_projection(table: &crate::Table, fts: FullTextSearchQuery) {
        let query = table
            .query()
            .full_text_search(fts)
            .select(Select::columns(&["id", "_score"]))
            .with_row_id();
        let expected = query.clone().limit(1).output_schema().await.unwrap();
        let empty = query.limit(0).execute().await.unwrap();
        assert_eq!(empty.schema(), expected);
        let batches = empty.try_collect::<Vec<_>>().await.unwrap();
        assert!(batches.iter().all(|batch| batch.num_rows() == 0));
    }

    #[tokio::test]
    async fn test_zero_limit_fts_without_index_returns_empty() {
        // A zero limit returns no rows, so FTS execution must not require
        // an INVERTED index (namespace zero-limit queries run in Embedded
        // for the same reason).
        let db = crate::connect("memory://").execute().await.unwrap();
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef),
            (
                "text",
                Arc::new(StringArray::from(vec!["dog", "cat"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let table = db
            .create_table("zero_limit_fts", batch)
            .execute()
            .await
            .unwrap();

        let query = table
            .query()
            .full_text_search(FullTextSearchQuery::new("dog".into()))
            .limit(0);
        let schema = query.output_schema().await.unwrap();
        let score = schema.field_with_name("_score").unwrap();
        assert_eq!(score.data_type(), &DataType::Float32);
        assert!(score.is_nullable());
        let batches = query
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            0
        );
        assert!(batches.iter().all(|batch| batch.schema() == schema));

        // A search that names its column runs without an index at nonzero
        // limits, so limit zero must keep the same score projection.
        let named_column = FullTextSearchQuery::new("dog".into())
            .with_column("text".into())
            .unwrap();
        assert_zero_limit_keeps_projection(&table, named_column).await;

        // total_hits needs the FTS search itself: unavailable without an
        // INVERTED index, exact with one.
        let Err(metadata_error) = table
            .query()
            .full_text_search(FullTextSearchQuery::new("dog".into()))
            .limit(0)
            .execute_with_metadata(
                QueryExecutionOptions::default(),
                MetadataRequest::new().track_total_hits(TrackTotalHits::Exact),
            )
            .await
        else {
            panic!("zero-limit FTS metadata without an index must fail")
        };
        assert!(
            metadata_error
                .to_string()
                .contains("total_hits is unavailable"),
            "unexpected error: {metadata_error}"
        );

        table
            .create_index(&["text"], crate::index::Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();
        // An indexed search must keep the same score projection at limit zero.
        assert_zero_limit_keeps_projection(&table, FullTextSearchQuery::new("dog".into())).await;

        let result = table
            .query()
            .full_text_search(FullTextSearchQuery::new("dog".into()))
            .limit(0)
            .execute_with_metadata(
                QueryExecutionOptions::default(),
                MetadataRequest::new().track_total_hits(TrackTotalHits::Exact),
            )
            .await
            .unwrap();
        let metadata = result.metadata_handle();
        let batches = result.try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            0
        );
        assert_eq!(
            metadata
                .metadata()
                .unwrap()
                .total_hits
                .map(|hits| (hits.value, hits.relation)),
            Some((1, crate::query::HitRelation::Exact))
        );
    }

    #[tokio::test]
    async fn test_fts_without_score_with_namespace_pushdown_runs_locally() {
        use crate::query::HasQuery;

        let db = crate::connect("memory://").execute().await.unwrap();
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef),
            (
                "text",
                Arc::new(StringArray::from(vec!["dog", "cat"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let table = db
            .create_table("fts_without_score", batch)
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["text"], crate::index::Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();
        let namespace = Arc::new(CountingNamespaceClient::default());
        let mut native = table.as_native().unwrap().clone();
        native.namespace_client = Some(namespace.clone());
        native
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);
        let table = crate::Table::new(Arc::new(native), table.database().clone());

        let mut query = table
            .query()
            .full_text_search(FullTextSearchQuery::new("dog".into()))
            .select(Select::columns(&["id"]));
        query.mut_query().disable_scoring_autoprojection = true;
        let batches = query
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_i32(&batches), [1]);
        assert_eq!(batches[0].num_columns(), 1);
        assert_eq!(namespace.query_table_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_fts_reranks_namespace_query_table_candidates_once() {
        use crate::rerankers::{Reranker, rrf::RRFReranker};

        #[derive(Debug)]
        struct FtsNamespace {
            candidates: bytes::Bytes,
            calls: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl LanceNamespace for FtsNamespace {
            fn namespace_id(&self) -> String {
                "fts-test".to_string()
            }

            async fn query_table(
                &self,
                request: NsQueryTableRequest,
            ) -> lance::Result<bytes::Bytes> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                assert_eq!(request.k, 2);
                assert_eq!(request.vector.single_vector, Some(vec![]));
                let fts = request.full_text_query.unwrap();
                assert_eq!(fts.string_query.unwrap().query, "dog");
                Ok(self.candidates.clone())
            }
        }

        #[derive(Debug, Default)]
        struct FtsReranker(AtomicUsize);

        #[async_trait::async_trait]
        impl Reranker for FtsReranker {
            async fn rerank_fts(
                &self,
                query: &str,
                candidates: RecordBatch,
            ) -> Result<RecordBatch> {
                self.0.fetch_add(1, Ordering::SeqCst);
                assert_eq!(query, "dog");
                RRFReranker::default().rerank_fts(query, candidates).await
            }

            async fn rerank_hybrid(
                &self,
                _: &str,
                _: RecordBatch,
                _: RecordBatch,
            ) -> Result<RecordBatch> {
                panic!("unexpected hybrid rerank");
            }
        }

        let candidates = RecordBatch::try_from_iter([
            ("id", Arc::new(Int32Array::from(vec![42, 7])) as ArrayRef),
            (
                "_score",
                Arc::new(Float32Array::from(vec![2.0, 1.0])) as ArrayRef,
            ),
        ])
        .unwrap();
        let namespace = Arc::new(FtsNamespace {
            candidates: crate::ipc::batches_to_ipc_file(&[candidates])
                .unwrap()
                .into(),
            calls: AtomicUsize::new(0),
        });
        let db = crate::connect("memory://").execute().await.unwrap();
        let table = db
            .create_table(
                "pushed_fts",
                RecordBatch::try_from_iter([(
                    "id",
                    Arc::new(Int32Array::from(vec![0])) as ArrayRef,
                )])
                .unwrap(),
            )
            .execute()
            .await
            .unwrap();
        let mut native = table.as_native().unwrap().clone();
        native.namespace_client = Some(namespace.clone());
        native
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);
        let table = crate::Table::new(Arc::new(native), table.database().clone());

        let reranker = Arc::new(FtsReranker::default());
        // This table has no text column or index. Success requires QueryTable.
        let query = table
            .query()
            .full_text_search(FullTextSearchQuery::new("dog".into()))
            .select(Select::columns(&["id"]))
            .limit(2)
            .rerank(reranker.clone());
        let batches = query
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_i32(&batches), vec![42, 7]);
        let scores = batches[0]["_relevance_score"].as_primitive::<Float32Type>();
        assert_eq!(scores.values().as_ref(), &[1.0 / 61.0, 1.0 / 62.0]);
        assert_eq!(namespace.calls.load(Ordering::SeqCst), 1);
        assert_eq!(reranker.0.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_vector_query_uses_namespace_query_table_pushdown() {
        use crate::query::{ExecutableQuery, QueryBase};

        #[derive(Debug)]
        struct VectorNamespace {
            response: bytes::Bytes,
            calls: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl LanceNamespace for VectorNamespace {
            fn namespace_id(&self) -> String {
                "vector-test".to_string()
            }

            async fn query_table(
                &self,
                _request: NsQueryTableRequest,
            ) -> lance_core::Result<bytes::Bytes> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Ok(self.response.clone())
            }
        }

        let pushed = RecordBatch::try_from_iter([
            ("id", Arc::new(Int32Array::from(vec![42, 7])) as ArrayRef),
            (
                "_distance",
                Arc::new(Float32Array::from(vec![0.1, 0.2])) as ArrayRef,
            ),
        ])
        .unwrap();
        let namespace = Arc::new(VectorNamespace {
            response: crate::ipc::batches_to_ipc_file(&[pushed]).unwrap().into(),
            calls: AtomicUsize::new(0),
        });

        let db = crate::connect("memory://").execute().await.unwrap();
        let vectors = Arc::new(fixed_size_list_array(vec![0.0, 0.0, 10.0, 10.0], 2));
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int32, false),
            arrow_schema::Field::new("vector", vectors.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![1, 2])), vectors],
        )
        .unwrap();
        let table = db
            .create_table("pushed_vector", batch)
            .execute()
            .await
            .unwrap();

        let mut native = table.as_native().unwrap().clone();
        native.namespace_client = Some(namespace.clone());
        native
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);
        let table = crate::Table::new(Arc::new(native), table.database().clone());

        let batches = table
            .vector_search(&[1.0_f32, 2.0])
            .unwrap()
            .limit(2)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_i32(&batches), vec![42, 7]);
        assert_eq!(namespace.calls.load(Ordering::SeqCst), 1);

        // Non-Float32 vector queries and multi-vector queries with offset > 0 fall back locally
        let f64_query = AnyQuery::VectorQuery(VectorQueryRequest {
            query_vector: vec![Arc::new(arrow_array::Float64Array::from(vec![1.0, 2.0]))],
            ..Default::default()
        });
        assert!(requires_local_namespace_execution(&f64_query));

        let multi_with_offset = AnyQuery::VectorQuery(VectorQueryRequest {
            query_vector: vec![
                Arc::new(Float32Array::from(vec![1.0, 2.0])),
                Arc::new(Float32Array::from(vec![3.0, 4.0])),
            ],
            base: QueryRequest {
                offset: Some(1),
                ..Default::default()
            },
            ..Default::default()
        });
        assert!(requires_local_namespace_execution(&multi_with_offset));

        // Explicit disable_namespace_pushdown forces local execution (used when
        // a sibling hybrid leg requires local execution).
        let forced_local = AnyQuery::VectorQuery(VectorQueryRequest {
            query_vector: vec![Arc::new(Float32Array::from(vec![1.0, 2.0]))],
            base: QueryRequest {
                disable_namespace_pushdown: true,
                ..Default::default()
            },
            ..Default::default()
        });
        assert!(requires_local_namespace_execution(&forced_local));
    }

    #[tokio::test]
    async fn test_vector_query_directory_namespace_preserves_embedded_semantics() {
        use crate::DistanceType;
        use crate::connection::NamespaceClientPushdownOperation;
        use crate::expr::col;
        use crate::index::Index;
        use crate::index::vector::IvfFlatIndexBuilder;
        use crate::query::{ExecutableQuery, QueryBase, Select};
        use arrow_array::types::{Float32Type, UInt8Type};
        use std::collections::HashMap;

        let root = tempfile::tempdir().unwrap();
        let props = HashMap::from([("root".to_string(), root.path().display().to_string())]);
        let embedded = crate::connect_namespace("dir", props.clone())
            .execute()
            .await
            .unwrap();
        let pushed_db = crate::connect_namespace("dir", props)
            .pushdown_operation(NamespaceClientPushdownOperation::QueryTable)
            .execute()
            .await
            .unwrap();

        // 1. Float32 table with custom vector column name ("embedding")
        let vectors: ArrayRef = Arc::new(FixedSizeListArray::from_iter_primitive::<
            Float32Type,
            _,
            _,
        >(
            (0..16).map(|i| Some([Some(i as f32), Some(0.0)])), 2
        ));
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", DataType::Int32, false),
            arrow_schema::Field::new("embedding", vectors.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from((0..16).collect::<Vec<_>>())),
                vectors,
            ],
        )
        .unwrap();
        let emb_tbl = embedded
            .create_table("custom_vec", batch)
            .execute()
            .await
            .unwrap();
        let push_tbl = pushed_db.open_table("custom_vec").execute().await.unwrap();

        // Custom vector column inference works without specifying .column("embedding")
        let custom_rows = push_tbl
            .vector_search(&[0.0_f32, 0.0])
            .unwrap()
            .limit(2)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_i32(&custom_rows), vec![0, 1]);

        // Single-vector positive offset preserves limit + offset candidate semantics
        let expected_offset = collect_i32(
            &emb_tbl
                .vector_search(&[0.0_f32, 0.0])
                .unwrap()
                .limit(2)
                .offset(1)
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
        );
        let pushed_offset = collect_i32(
            &push_tbl
                .vector_search(&[0.0_f32, 0.0])
                .unwrap()
                .limit(2)
                .offset(1)
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
        );
        assert_eq!(pushed_offset, expected_offset);
        assert_eq!(pushed_offset, vec![1, 2]);

        // Empty query vector preserves local error behavior instead of plain scan
        let empty_vec_err = push_tbl
            .vector_search(&[] as &[f32])
            .unwrap()
            .column("embedding")
            .limit(2)
            .execute()
            .await;
        assert!(empty_vec_err.is_err());

        // Empty projection returns only _distance (matching Embedded)
        let empty_proj_batches = push_tbl
            .vector_search(&[0.0_f32, 0.0])
            .unwrap()
            .select(Select::columns(&[] as &[&str]))
            .limit(2)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let empty_proj_names: Vec<&str> = empty_proj_batches[0]
            .schema_ref()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(empty_proj_names, vec!["_distance"]);

        // Multi-alias Select::Expr preserves exact output_schema() column order
        let expr_query = push_tbl
            .vector_search(&[0.0_f32, 0.0])
            .unwrap()
            .select(Select::expr_projection(&[
                ("z_col", col("id")),
                ("a_col", col("id")),
                ("m_col", col("id")),
            ]))
            .limit(2);
        let expected_schema = expr_query.output_schema().await.unwrap();
        let expected_names: Vec<&str> = expected_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        let expr_batches = expr_query
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let actual_names: Vec<&str> = expr_batches[0]
            .schema_ref()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(actual_names, expected_names);

        // Plain queries with empty or multi-alias Select::Expr projections also fall
        // back locally so they match output_schema() instead of hitting DirectoryNamespace's
        // empty-projection or unordered HashMap alias limitations.
        let empty_plain = AnyQuery::Query(QueryRequest {
            select: Select::columns(&[] as &[&str]),
            limit: Some(2),
            ..Default::default()
        });
        assert!(requires_local_namespace_execution(&empty_plain));

        let empty_expr_plain = AnyQuery::Query(QueryRequest {
            select: Select::Expr(vec![]),
            limit: Some(2),
            ..Default::default()
        });
        assert!(requires_local_namespace_execution(&empty_expr_plain));

        let single_expr_plain = AnyQuery::Query(QueryRequest {
            select: Select::expr_projection(&[("only_col", col("id"))]),
            limit: Some(2),
            ..Default::default()
        });
        assert!(!requires_local_namespace_execution(&single_expr_plain));

        let plain_empty_query = push_tbl
            .query()
            .select(Select::columns(&[] as &[&str]))
            .limit(2);
        let plain_empty_expected = plain_empty_query.output_schema().await.unwrap();
        let plain_empty_batches = plain_empty_query
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            plain_empty_batches[0].schema_ref().fields().len(),
            plain_empty_expected.fields().len()
        );
        assert!(plain_empty_batches[0].schema_ref().fields().is_empty());

        let plain_expr_query = push_tbl
            .query()
            .select(Select::expr_projection(&[
                ("z_col", col("id")),
                ("a_col", col("id")),
                ("m_col", col("id")),
            ]))
            .limit(2);
        let plain_expr_expected = plain_expr_query.output_schema().await.unwrap();
        let plain_expr_expected_names: Vec<&str> = plain_expr_expected
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        let plain_expr_batches = plain_expr_query
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let plain_expr_actual_names: Vec<&str> = plain_expr_batches[0]
            .schema_ref()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(plain_expr_actual_names, plain_expr_expected_names);

        // Substrait filters are unsupported by QueryTable and must fall back locally.
        let substrait_plain = AnyQuery::Query(QueryRequest {
            filter: Some(QueryFilter::Substrait(vec![1, 2, 3].into())),
            limit: Some(2),
            ..Default::default()
        });
        assert!(requires_local_namespace_execution(&substrait_plain));

        let substrait_vector = AnyQuery::VectorQuery(VectorQueryRequest {
            base: QueryRequest {
                filter: Some(QueryFilter::Substrait(vec![1, 2, 3].into())),
                limit: Some(2),
                ..Default::default()
            },
            ..Default::default()
        });
        assert!(requires_local_namespace_execution(&substrait_vector));

        // fast_search metric mismatch preserves Embedded error diagnostic (#5169)
        emb_tbl
            .create_index(
                &["embedding"],
                Index::IvfFlat(
                    IvfFlatIndexBuilder::default()
                        .distance_type(DistanceType::L2)
                        .num_partitions(1),
                ),
            )
            .execute()
            .await
            .unwrap();
        let indexed_push = pushed_db.open_table("custom_vec").execute().await.unwrap();
        let metric_err = indexed_push
            .vector_search(&[0.0_f32, 0.0])
            .unwrap()
            .distance_type(DistanceType::Cosine)
            .fast_search()
            .limit(2)
            .execute()
            .await;
        assert!(metric_err.is_err());

        // 2. Binary (FixedSizeList<UInt8>) vector column falls back locally
        let bin_vectors: ArrayRef =
            Arc::new(FixedSizeListArray::from_iter_primitive::<UInt8Type, _, _>(
                [Some([Some(0_u8), Some(0)]), Some([Some(255_u8), Some(255)])],
                2,
            ));
        let bin_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", DataType::Int32, false),
            arrow_schema::Field::new("text", DataType::Utf8, false),
            arrow_schema::Field::new("vector", bin_vectors.data_type().clone(), false),
        ]));
        let bin_batch = RecordBatch::try_new(
            bin_schema,
            vec![
                Arc::new(Int32Array::from(vec![10, 20])),
                Arc::new(StringArray::from(vec!["hello world", "goodbye world"])),
                bin_vectors,
            ],
        )
        .unwrap();
        let bin_emb = embedded
            .create_table("bin_vec", bin_batch)
            .execute()
            .await
            .unwrap();
        bin_emb
            .create_index(&["text"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();
        let bin_push = pushed_db.open_table("bin_vec").execute().await.unwrap();
        let bin_rows = bin_push
            .vector_search(&[0.0_f32, 0.0])
            .unwrap()
            .distance_type(DistanceType::Hamming)
            .limit(1)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_i32(&bin_rows), vec![10]);

        // Hybrid search with explicit reranker on a binary vector column must
        // keep both legs on the same local snapshot (zero QueryTable calls).
        let bin_ns_client = Arc::new(CountingNamespaceClient::default());
        let mut bin_native = bin_push.as_native().unwrap().clone();
        bin_native.namespace_client = Some(bin_ns_client.clone());
        bin_native
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);
        let bin_counted =
            crate::Table::from(Arc::new(bin_native) as Arc<dyn crate::table::BaseTable>);
        let hybrid_bin_rows = bin_counted
            .vector_search(&[0.0_f32, 0.0])
            .unwrap()
            .distance_type(DistanceType::Hamming)
            .full_text_search(crate::index::scalar::FullTextSearchQuery::new(
                "hello".to_string(),
            ))
            .rerank(Arc::new(crate::rerankers::rrf::RRFReranker::default()))
            .limit(1)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_i32(&hybrid_bin_rows), vec![10]);
        assert_eq!(bin_ns_client.query_table_calls.load(Ordering::SeqCst), 0);
    }

    #[derive(Debug, Default)]
    struct RecordingNamespaceClient {
        query_table_calls: AtomicUsize,
        last_request: std::sync::Mutex<Option<NsQueryTableRequest>>,
        response: std::sync::Mutex<Option<RecordBatch>>,
    }

    #[async_trait::async_trait]
    impl LanceNamespace for RecordingNamespaceClient {
        fn namespace_id(&self) -> String {
            "recording".to_string()
        }

        async fn query_table(&self, request: NsQueryTableRequest) -> lance::Result<bytes::Bytes> {
            self.query_table_calls.fetch_add(1, Ordering::SeqCst);
            *self.last_request.lock().unwrap() = Some(request);
            let batch = self
                .response
                .lock()
                .unwrap()
                .clone()
                .expect("recording client needs a canned response");
            let mut buf = Vec::new();
            {
                let mut writer =
                    arrow_ipc::writer::FileWriter::try_new(&mut buf, batch.schema_ref()).unwrap();
                writer.write(&batch).unwrap();
                writer.finish().unwrap();
            }
            Ok(bytes::Bytes::from(buf))
        }
    }

    #[tokio::test]
    async fn test_execute_query_pinned_snapshot_pushes_down_with_version() {
        use crate::connect;
        use arrow_array::{Int32Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema};

        let conn = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5]))],
        )
        .unwrap();
        let table = conn
            .create_table("test_pinned_namespace_pushdown", vec![batch])
            .execute()
            .await
            .unwrap();

        let namespace_client = Arc::new(RecordingNamespaceClient::default());
        *namespace_client.response.lock().unwrap() = Some(
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![4, 5]))]).unwrap(),
        );
        let mut native_table = table.as_native().unwrap().clone();
        native_table.namespace_client = Some(namespace_client.clone());
        native_table
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);

        let snapshot = native_table.checkout_current().await.unwrap();
        let snapshot = snapshot.as_any().downcast_ref::<NativeTable>().unwrap();
        assert_eq!(snapshot.dataset.time_travel_version(), Some(1));

        let query = AnyQuery::Query(QueryRequest {
            filter: Some(QueryFilter::Sql("id > 3".to_string())),
            ..Default::default()
        });
        let stream = execute_query(snapshot, &query, QueryExecutionOptions::default())
            .await
            .unwrap();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();

        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            2
        );
        assert_eq!(namespace_client.query_table_calls.load(Ordering::SeqCst), 1);
        let request = namespace_client
            .last_request
            .lock()
            .unwrap()
            .clone()
            .unwrap();
        assert_eq!(request.branch, None);
        assert_eq!(request.version, Some(1));
        assert_eq!(request.filter, Some("id > 3".to_string()));
    }

    #[tokio::test]
    async fn test_execute_query_branch_pushes_down_with_branch() {
        use crate::connect;
        use arrow_array::{Int32Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema};

        let conn = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![10]))])
                .unwrap();
        let table = conn
            .create_table("test_branch_namespace_pushdown", vec![batch])
            .execute()
            .await
            .unwrap();

        let namespace_client = Arc::new(RecordingNamespaceClient::default());
        *namespace_client.response.lock().unwrap() = Some(
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![10, 99]))]).unwrap(),
        );
        let mut native_table = table.as_native().unwrap().clone();
        native_table.namespace_client = Some(namespace_client.clone());
        native_table
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);

        let branch = native_table
            .create_branch("exp", lance::dataset::refs::Ref::Version(None, None))
            .await
            .unwrap();
        let branch = branch.as_any().downcast_ref::<NativeTable>().unwrap();
        assert_eq!(branch.dataset.current_branch(), Some("exp".to_string()));
        assert_eq!(branch.dataset.time_travel_version(), None);

        let query = AnyQuery::Query(QueryRequest::default());
        let stream = execute_query(branch, &query, QueryExecutionOptions::default())
            .await
            .unwrap();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();

        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            2
        );
        assert_eq!(namespace_client.query_table_calls.load(Ordering::SeqCst), 1);
        let request = namespace_client
            .last_request
            .lock()
            .unwrap()
            .clone()
            .unwrap();
        assert_eq!(request.branch, Some("exp".to_string()));
        assert_eq!(request.version, None);
    }

    #[tokio::test]
    async fn test_execute_query_approx_mode_with_namespace_pushdown_runs_locally() {
        use crate::connect;
        use crate::table::query::execute_query;
        use arrow_array::{Int32Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema};

        let conn = connect("memory://").execute().await.unwrap();

        let vectors = Arc::new(fixed_size_list_array(
            vec![0.0, 0.0, 10.0, 10.0, 20.0, 20.0],
            2,
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("vector", vectors.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![1, 2, 3])), vectors],
        )
        .unwrap();

        let table = conn
            .create_table("test_approx_mode_namespace_fallback", batch)
            .execute()
            .await
            .unwrap();
        let namespace_client = Arc::new(CountingNamespaceClient::default());
        let mut native_table = table.as_native().unwrap().clone();
        native_table.namespace_client = Some(namespace_client.clone());
        native_table
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);

        let query_vector = Arc::new(Float32Array::from(vec![0.0, 0.0]));
        let query = AnyQuery::VectorQuery(VectorQueryRequest {
            base: QueryRequest {
                limit: Some(1),
                ..Default::default()
            },
            column: Some("vector".to_string()),
            query_vector: vec![query_vector as ArrayRef],
            approx_mode: Some(crate::ApproxMode::Accurate),
            ..Default::default()
        });

        let stream = execute_query(&native_table, &query, QueryExecutionOptions::default())
            .await
            .unwrap();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        let count: usize = batches.iter().map(|b| b.num_rows()).sum();

        assert_eq!(count, 1);
        assert_eq!(namespace_client.query_table_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_execute_query_use_rte_with_namespace_pushdown_runs_locally() {
        use crate::connect;
        use crate::table::query::execute_query;
        use arrow_array::{Int32Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema};

        let conn = connect("memory://").execute().await.unwrap();

        let vectors = Arc::new(fixed_size_list_array(
            vec![0.0, 0.0, 10.0, 10.0, 20.0, 20.0],
            2,
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("vector", vectors.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![1, 2, 3])), vectors],
        )
        .unwrap();

        let table = conn
            .create_table("test_use_rte_namespace_fallback", batch)
            .execute()
            .await
            .unwrap();
        let namespace_client = Arc::new(CountingNamespaceClient::default());
        let mut native_table = table.as_native().unwrap().clone();
        native_table.namespace_client = Some(namespace_client.clone());
        native_table
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);

        // `use_rte` set (even to false) must force local execution — the namespace
        // request has no use_rte field, so a pushdown would silently ignore it.
        let query_vector = Arc::new(Float32Array::from(vec![0.0, 0.0]));
        let query = AnyQuery::VectorQuery(VectorQueryRequest {
            base: QueryRequest {
                limit: Some(1),
                use_rte: Some(false),
                ..Default::default()
            },
            column: Some("vector".to_string()),
            query_vector: vec![query_vector as ArrayRef],
            ..Default::default()
        });

        let stream = execute_query(&native_table, &query, QueryExecutionOptions::default())
            .await
            .unwrap();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        let count: usize = batches.iter().map(|b| b.num_rows()).sum();

        assert_eq!(count, 1);
        assert_eq!(namespace_client.query_table_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_execute_query_order_by_with_namespace_pushdown_runs_locally() {
        use crate::connect;
        use crate::query::ColumnOrdering;
        use crate::table::query::execute_query;
        use arrow_array::{Int32Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema};

        let conn = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        // Insertion order differs from ascending id, so a pushed-down query that
        // drops order_by would return 3 instead of the correct top-1 row 1.
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![3, 1, 2]))]).unwrap();

        let table = conn
            .create_table("test_order_by_namespace_fallback", vec![batch])
            .execute()
            .await
            .unwrap();
        let namespace_client = Arc::new(CountingNamespaceClient::default());
        let mut native_table = table.as_native().unwrap().clone();
        native_table.namespace_client = Some(namespace_client.clone());
        native_table
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);

        let query = AnyQuery::Query(QueryRequest {
            limit: Some(1),
            order_by: Some(vec![ColumnOrdering::asc_nulls_first("id".to_string())]),
            ..Default::default()
        });

        let stream = execute_query(&native_table, &query, QueryExecutionOptions::default())
            .await
            .unwrap();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        let ids: Vec<i32> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();

        assert_eq!(ids, vec![1]);
        assert_eq!(namespace_client.query_table_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_query_snapshot_disables_namespace_pushdown() {
        use crate::connect;
        use crate::table::BaseTable;
        use arrow_array::{Int32Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema};

        let conn = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1, 2, 3]))]).unwrap();
        let table = conn
            .create_table("test_snapshot_namespace_fallback", vec![batch])
            .execute()
            .await
            .unwrap();
        let mut native_table = table.as_native().unwrap().clone();
        native_table.namespace_client = Some(Arc::new(CountingNamespaceClient::default()));
        native_table
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);

        let snapshot = BaseTable::query_snapshot(&native_table).await.unwrap();
        let snapshot = snapshot.as_any().downcast_ref::<NativeTable>().unwrap();
        assert!(
            !can_execute_namespace_query(snapshot, &AnyQuery::Query(QueryRequest::default()),)
                .await
                .unwrap()
        );
    }

    #[test]
    fn test_convert_to_namespace_query_rejects_i32_overflow() {
        let too_large_usize = (i32::MAX as usize) + 1;
        let too_large_u32 = (i32::MAX as u32) + 1;
        let query_vector = Arc::new(Float32Array::from(vec![1.0, 2.0])) as ArrayRef;

        // Boundary value i32::MAX fits cleanly in both plain and vector requests.
        let max_plain = convert_to_namespace_query(
            &AnyQuery::Query(QueryRequest {
                limit: Some(i32::MAX as usize),
                offset: Some(i32::MAX as usize),
                ..Default::default()
            }),
            None,
            None,
        )
        .unwrap();
        assert_eq!(max_plain.k, i32::MAX);
        assert_eq!(max_plain.offset, Some(i32::MAX));

        let max_vector = convert_to_namespace_query(
            &AnyQuery::VectorQuery(VectorQueryRequest {
                base: QueryRequest {
                    limit: Some(i32::MAX as usize),
                    offset: Some(i32::MAX as usize),
                    ..Default::default()
                },
                query_vector: vec![query_vector.clone()],
                nprobes: Some(i32::MAX as usize),
                minimum_nprobes: Some(i32::MAX as usize),
                maximum_nprobes: Some(i32::MAX as usize),
                ef: Some(i32::MAX as usize),
                refine_factor: Some(i32::MAX as u32),
                ..Default::default()
            }),
            None,
            None,
        )
        .unwrap();
        assert_eq!(max_vector.k, i32::MAX);
        assert_eq!(max_vector.offset, Some(i32::MAX));
        assert_eq!(max_vector.nprobes, Some(i32::MAX));
        assert_eq!(max_vector.minimum_nprobes, Some(i32::MAX));
        assert_eq!(max_vector.maximum_nprobes, Some(i32::MAX));
        assert_eq!(max_vector.ef, Some(i32::MAX));
        assert_eq!(max_vector.refine_factor, Some(i32::MAX));

        // Values above i32::MAX must not silently wrap/truncate to negative or small i32s.
        let cases: Vec<(&str, AnyQuery)> = vec![
            (
                "limit",
                AnyQuery::Query(QueryRequest {
                    limit: Some(too_large_usize),
                    ..Default::default()
                }),
            ),
            (
                "offset",
                AnyQuery::Query(QueryRequest {
                    offset: Some(too_large_usize),
                    ..Default::default()
                }),
            ),
            (
                "limit",
                AnyQuery::VectorQuery(VectorQueryRequest {
                    base: QueryRequest {
                        limit: Some(too_large_usize),
                        ..Default::default()
                    },
                    query_vector: vec![query_vector.clone()],
                    ..Default::default()
                }),
            ),
            (
                "offset",
                AnyQuery::VectorQuery(VectorQueryRequest {
                    base: QueryRequest {
                        offset: Some(too_large_usize),
                        ..Default::default()
                    },
                    query_vector: vec![query_vector.clone()],
                    ..Default::default()
                }),
            ),
            (
                "nprobes",
                AnyQuery::VectorQuery(VectorQueryRequest {
                    query_vector: vec![query_vector.clone()],
                    nprobes: Some(too_large_usize),
                    ..Default::default()
                }),
            ),
            (
                "minimum_nprobes",
                AnyQuery::VectorQuery(VectorQueryRequest {
                    query_vector: vec![query_vector.clone()],
                    minimum_nprobes: Some(too_large_usize),
                    ..Default::default()
                }),
            ),
            (
                "maximum_nprobes",
                AnyQuery::VectorQuery(VectorQueryRequest {
                    query_vector: vec![query_vector.clone()],
                    maximum_nprobes: Some(too_large_usize),
                    ..Default::default()
                }),
            ),
            (
                "ef",
                AnyQuery::VectorQuery(VectorQueryRequest {
                    query_vector: vec![query_vector.clone()],
                    ef: Some(too_large_usize),
                    ..Default::default()
                }),
            ),
            (
                "refine_factor",
                AnyQuery::VectorQuery(VectorQueryRequest {
                    query_vector: vec![query_vector],
                    refine_factor: Some(too_large_u32),
                    ..Default::default()
                }),
            ),
        ];

        for (field, query) in cases {
            assert!(
                requires_local_namespace_execution(&query),
                "expected local fallback for overflowing {field}"
            );
            let err = convert_to_namespace_query(&query, None, None)
                .expect_err(&format!("overflowing {field} must be rejected"));
            assert!(
                matches!(err, Error::NotSupported { .. }),
                "expected NotSupported for {field}, got {err:?}"
            );
            assert!(
                err.to_string().contains(field),
                "error for {field} should mention field name: {err}"
            );
        }
    }

    #[tokio::test]
    async fn test_namespace_query_falls_back_locally_when_bounds_exceed_i32() {
        use crate::connect;
        use arrow_array::{FixedSizeListArray, Float32Array, Int32Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema};

        let conn = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
                false,
            ),
        ]));
        let vectors = FixedSizeListArray::try_new(
            Arc::new(Field::new("item", DataType::Float32, true)),
            2,
            Arc::new(Float32Array::from(vec![1.0, 0.0, 0.0, 1.0, 1.0, 1.0])),
            None,
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![1, 2, 3])), Arc::new(vectors)],
        )
        .unwrap();
        let table = conn
            .create_table("test_namespace_i32_overflow_fallback", vec![batch])
            .execute()
            .await
            .unwrap();
        let mut native_table = table.as_native().unwrap().clone();
        let namespace_client = Arc::new(CountingNamespaceClient::default());
        native_table.namespace_client = Some(namespace_client.clone());
        native_table
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);

        let too_large_usize = (i32::MAX as usize) + 1;
        let limit_query = AnyQuery::Query(QueryRequest {
            limit: Some(too_large_usize),
            ..Default::default()
        });
        let batches = execute_query(
            &native_table,
            &limit_query,
            QueryExecutionOptions::default(),
        )
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 3);
        assert_eq!(namespace_client.query_table_calls.load(Ordering::SeqCst), 0);

        let offset_query = AnyQuery::Query(QueryRequest {
            offset: Some(too_large_usize),
            ..Default::default()
        });
        let batches = execute_query(
            &native_table,
            &offset_query,
            QueryExecutionOptions::default(),
        )
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 0);
        assert_eq!(namespace_client.query_table_calls.load(Ordering::SeqCst), 0);

        let vector_query = AnyQuery::VectorQuery(VectorQueryRequest {
            query_vector: vec![Arc::new(Float32Array::from(vec![1.0, 0.0])) as ArrayRef],
            refine_factor: Some((i32::MAX as u32) + 1),
            ..Default::default()
        });
        let batches = execute_query(
            &native_table,
            &vector_query,
            QueryExecutionOptions::default(),
        )
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 3);
        assert_eq!(namespace_client.query_table_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_create_plan_batch_vector_uses_shared_scan() {
        use arrow_array::{Float32Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema};
        use datafusion_physical_plan::display::DisplayableExecutionPlan;

        use crate::table::query::create_plan;

        use crate::connect;

        let conn = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
                false,
            ),
        ]));

        let batch = RecordBatch::new_empty(schema.clone());
        let table = conn
            .create_table("test_plan", vec![batch])
            .execute()
            .await
            .unwrap();
        let native_table = table.as_native().unwrap();

        // A batch of vectors against a fixed-size vector column should use
        // Lance's native batch KNN path instead of independent scan plans.
        let q1 = Arc::new(Float32Array::from(vec![1.0, 2.0]));
        let q2 = Arc::new(Float32Array::from(vec![3.0, 4.0]));

        let req = VectorQueryRequest {
            base: QueryRequest {
                filter: Some(QueryFilter::Sql("id >= 0".to_string())),
                limit: Some(1),
                select: Select::Columns(vec!["id".to_string()]),
                ..Default::default()
            },
            column: Some("vector".to_string()),
            query_vector: vec![q1, q2],
            ..Default::default()
        };
        let query = AnyQuery::VectorQuery(req);

        // Create the Plan
        let plan = create_plan(native_table, &query, QueryExecutionOptions::default())
            .await
            .unwrap();

        // formatting it allows us to see the hierarchy
        let display = DisplayableExecutionPlan::new(plan.as_ref())
            .indent(true)
            .to_string();

        assert!(
            display.contains("KNNVectorDistance: queries=2"),
            "plan should use native batch KNN, got:\n{display}"
        );
        assert!(
            !display.contains("UnionExec"),
            "flat batch KNN should share one scan, got:\n{display}"
        );
        assert!(
            display.contains("query_index"),
            "plan should add query_index column, got:\n{display}"
        );
    }

    #[tokio::test]
    async fn test_create_plan_batch_vector_missing_column_returns_sdk_error() {
        use crate::connect;
        use crate::table::query::create_plan;
        use arrow_array::{Float32Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema};

        let conn = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
                false,
            ),
        ]));
        let batch = RecordBatch::new_empty(schema);
        let table = conn
            .create_table("test_batch_vector_missing_column", vec![batch])
            .execute()
            .await
            .unwrap();
        let native_table = table.as_native().unwrap();

        let query = AnyQuery::VectorQuery(VectorQueryRequest {
            base: QueryRequest {
                limit: Some(1),
                ..Default::default()
            },
            column: Some("missing_vector".to_string()),
            query_vector: vec![
                Arc::new(Float32Array::from(vec![1.0, 2.0])),
                Arc::new(Float32Array::from(vec![3.0, 4.0])),
            ],
            ..Default::default()
        });

        let error = create_plan(native_table, &query, QueryExecutionOptions::default())
            .await
            .unwrap_err();

        assert!(
            matches!(
                &error,
                Error::Lance {
                    source: lance::Error::Index { message, .. }
                } if message.contains("column missing_vector does not exist in schema")
            ),
            "expected ordinary vector column validation error, got: {error:?}"
        );
    }

    #[tokio::test]
    async fn test_cold_cosine_rq_plan_only_needs_index_header() {
        use crate::index::{Index, vector::IvfRqIndexBuilder};
        use lance::index::DatasetIndexExt;

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let conn = crate::connect(uri).execute().await.unwrap();
        let vectors = Arc::new(fixed_size_list_array(
            (0..512 * 8).map(|n| (1 + n % 31) as f32).collect(),
            8,
        ));
        let schema = Arc::new(Schema::new(vec![arrow_schema::Field::new(
            "vector",
            vectors.data_type().clone(),
            false,
        )]));
        let batch = RecordBatch::try_new(schema, vec![vectors]).unwrap();
        let table = conn.create_table("vectors", batch).execute().await.unwrap();
        table
            .create_index(
                &["vector"],
                Index::IvfRq(
                    IvfRqIndexBuilder::default()
                        .distance_type(crate::DistanceType::Cosine)
                        .num_partitions(1),
                ),
            )
            .execute()
            .await
            .unwrap();
        let dataset = table.dataset().unwrap().get().await.unwrap();
        let indices = dataset.load_indices().await.unwrap();
        assert_eq!(indices.len(), 1);
        // The quantizer is needed to execute the search. Planning should only read
        // the segment's type from index.idx, even with an empty session cache.
        let auxiliary = dir
            .path()
            .join("vectors.lance/_indices")
            .join(indices[0].uuid.to_string())
            .join(lance_index::INDEX_AUXILIARY_FILE_NAME);
        std::fs::remove_file(auxiliary).unwrap();
        let conn = crate::connect(uri).execute().await.unwrap();
        let table = conn.open_table("vectors").execute().await.unwrap();
        let plan = table
            .vector_search([1.0_f32; 8].as_slice())
            .unwrap()
            .create_plan(QueryExecutionOptions::default())
            .await
            .unwrap();
        assert!(
            plan.exists(|node| Ok(node
                .downcast_ref::<ANNIvfSubIndexExec>()
                .is_some_and(|ann| ann.query().metric_type == Some(LanceDistanceType::Cosine))))
                .unwrap()
        );
    }

    #[tokio::test]
    async fn test_cosine_rq_distance_uses_lance_scanner_scale() {
        use arrow_array::types::{Float32Type, Int32Type};

        use crate::connect;
        use crate::index::{Index, vector::IvfRqIndexBuilder};

        fn scored_ids(batches: &[RecordBatch]) -> Vec<(i32, f32)> {
            let mut scores = Vec::new();
            for batch in batches {
                let ids = batch["id"].as_primitive::<Int32Type>().values();
                let distances = batch[DIST_COL].as_primitive::<Float32Type>().values();
                scores.extend(ids.iter().copied().zip(distances.iter().copied()));
            }
            scores.sort_by_key(|(id, _)| *id);
            scores
        }

        let conn = connect("memory://").execute().await.unwrap();
        let num_rows = 256;
        let values = (0..num_rows)
            .flat_map(|id| {
                let angle = id as f32 * std::f32::consts::TAU / num_rows as f32;
                [angle.cos(), angle.sin(), 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]
            })
            .collect();
        let vectors = Arc::new(fixed_size_list_array(values, 8));
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from_iter_values(0..num_rows)) as ArrayRef,
            ),
            ("vector", vectors),
        ])
        .unwrap();
        let table = conn.create_table("vectors", batch).execute().await.unwrap();
        table
            .create_index(
                &["vector"],
                Index::IvfRq(
                    IvfRqIndexBuilder::default()
                        .distance_type(crate::DistanceType::Cosine)
                        .num_partitions(1),
                ),
            )
            .execute()
            .await
            .unwrap();

        let key = [1.0_f32, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
        let bounds = (Some(0.25), Some(0.75));
        for (refine, appended) in [(false, false), (true, false), (false, true)] {
            if appended {
                let values = vec![0.5, 0.75_f32.sqrt(), 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
                let vectors = Arc::new(fixed_size_list_array(values, 8));
                let batch = RecordBatch::try_from_iter([
                    ("id", Arc::new(Int32Array::from(vec![num_rows])) as ArrayRef),
                    ("vector", vectors),
                ])
                .unwrap();
                table.add(batch).execute().await.unwrap();
            }
            let dataset = table.dataset().unwrap().get().await.unwrap();
            let mut scan = dataset.scan();
            scan.nearest(
                "vector",
                &Float32Array::from(key.to_vec()),
                num_rows as usize,
            )
            .unwrap()
            .distance_metric(LanceDistanceType::Cosine)
            .distance_range(bounds.0, bounds.1);
            let mut search = table
                .vector_search(key.as_slice())
                .unwrap()
                .distance_type(crate::DistanceType::Cosine)
                .distance_range(bounds.0, bounds.1)
                .limit(num_rows as usize);
            if refine {
                scan.refine(1);
                search = search.refine_factor(1);
            }
            let expected = scored_ids(&[scan.try_into_batch().await.unwrap()]);
            assert!(!expected.is_empty());
            if appended {
                let (id, distance) = *expected.last().unwrap();
                assert_eq!(id, num_rows);
                assert!((distance - 0.5).abs() < 1e-5);
            }
            let actual = search
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(
                scored_ids(&actual),
                expected,
                "refine = {refine}, appended = {appended}"
            );
        }
    }

    #[rstest::rstest]
    #[case::sq(crate::index::IndexType::IvfSq)]
    #[case::hnsw_pq(crate::index::IndexType::IvfHnswPq)]
    #[case::hnsw_sq(crate::index::IndexType::IvfHnswSq)]
    #[tokio::test]
    async fn test_dense_cosine_sdk_range_and_refine(#[case] index_type: crate::index::IndexType) {
        use arrow::datatypes::Int32Type;

        use crate::index::Index;
        use crate::index::vector::{
            IvfHnswPqIndexBuilder, IvfHnswSqIndexBuilder, IvfSqIndexBuilder,
        };

        let metric = crate::DistanceType::Cosine;
        let index = match index_type {
            crate::index::IndexType::IvfSq => Index::IvfSq(
                IvfSqIndexBuilder::default()
                    .distance_type(metric)
                    .num_partitions(1),
            ),
            crate::index::IndexType::IvfHnswPq => Index::IvfHnswPq(
                IvfHnswPqIndexBuilder::default()
                    .distance_type(metric)
                    .num_partitions(1)
                    .num_sub_vectors(1),
            ),
            crate::index::IndexType::IvfHnswSq => Index::IvfHnswSq(
                IvfHnswSqIndexBuilder::default()
                    .distance_type(metric)
                    .num_partitions(1),
            ),
            _ => unreachable!(),
        };
        let similarity = [0.92_f32, 0.75, 0.62, 0.48, 0.23];
        let make_batch = |ids: std::ops::Range<i32>, cosines: &[f32]| {
            let values = cosines
                .iter()
                .flat_map(|&x| [x, (1.0 - x * x).sqrt(), 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]);
            RecordBatch::try_from_iter([
                ("id", Arc::new(Int32Array::from_iter_values(ids)) as _),
                (
                    "vector",
                    Arc::new(fixed_size_list_array(values.collect(), 8)) as _,
                ),
            ])
            .unwrap()
        };
        let all = similarity
            .into_iter()
            .chain((0..251).map(|i| -0.2 - 0.003 * i as f32));
        let conn = crate::connect("memory://").execute().await.unwrap();
        let table = conn
            .create_table("dense_cosine", make_batch(0..256, &all.collect::<Vec<_>>()))
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["vector"], index)
            .execute()
            .await
            .unwrap();
        let query = [1.0_f32, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
        let search = table
            .vector_search(query.as_slice())
            .unwrap()
            .distance_type(metric)
            .nprobes(1)
            .unwrap()
            .ef(256)
            .limit(3);
        let bounded = search.clone().distance_range(Some(0.2), Some(0.5));
        let execute = |search: crate::query::VectorQuery| async move {
            search
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
        };
        let scores = |batches: &[RecordBatch]| {
            batches
                .iter()
                .flat_map(|batch| {
                    batch["id"]
                        .as_primitive::<Int32Type>()
                        .values()
                        .iter()
                        .copied()
                        .zip(
                            batch[DIST_COL]
                                .as_primitive::<Float32Type>()
                                .values()
                                .iter()
                                .copied(),
                        )
                })
                .collect::<Vec<_>>()
        };
        let assert_scores = |results: Vec<(i32, f32)>, expected: &[(i32, f32)], tolerance| {
            assert_eq!(results.len(), expected.len());
            for ((id, distance), &(expected_id, expected_distance)) in
                results.into_iter().zip(expected)
            {
                assert_eq!(id, expected_id);
                assert!(
                    (distance - expected_distance).abs() < tolerance,
                    "row {id}: distance {distance}, expected {expected_distance} within {tolerance}"
                );
            }
        };
        assert_scores(
            scores(&execute(search).await),
            &[(0, 0.08), (1, 0.25), (2, 0.38)],
            0.015,
        );
        let expected = [(1, 0.25), (2, 0.38)];
        assert_scores(scores(&execute(bounded.clone()).await), &expected, 0.015);
        assert_scores(
            scores(&execute(bounded.clone().refine_factor(1)).await),
            &expected,
            1e-6,
        );
        let batch = bounded.clone().add_query_vector(query.as_slice()).unwrap();
        let shared = batch
            .explain_plan(false)
            .await
            .unwrap()
            .contains("ANNIvfBatch");
        assert_eq!(shared, index_type == crate::index::IndexType::IvfSq);
        let batches = execute(batch).await;
        for query_index in 0..2 {
            let mut matches = Vec::new();
            for batch in &batches {
                for (score, &actual_query) in scores(std::slice::from_ref(batch))
                    .into_iter()
                    .zip(batch["query_index"].as_primitive::<Int32Type>().values())
                {
                    if actual_query == query_index {
                        matches.push(score);
                    }
                }
            }
            assert_scores(matches, &expected, 0.015);
        }
        table
            .add(make_batch(256..257, &[0.7]))
            .execute()
            .await
            .unwrap();
        assert_scores(
            scores(&execute(bounded).await),
            &[(1, 0.25), (256, 0.30), (2, 0.38)],
            1e-6,
        );
    }

    #[tokio::test]
    async fn test_xtr_cosine_scores_and_document_distance_range() {
        use arrow_array::ListArray;
        use arrow_buffer::OffsetBuffer;
        use arrow_schema::Field;
        use lance::io::exec::MultivectorScoringExec;

        use crate::index::{Index, vector::IvfHnswSqIndexBuilder};

        let cosines = [1.0_f32, 0.92, 0.75, 0.62, 0.48, 0.23];
        let values = cosines
            .into_iter()
            .flat_map(|x| [x, (1.0 - x * x).sqrt(), 0.0, 0.0, 0.0, 0.0, 0.0, 0.0])
            .collect();
        let tokens = Arc::new(fixed_size_list_array(values, 8));
        let docs = ListArray::new(
            Arc::new(Field::new("item", tokens.data_type().clone(), true)),
            OffsetBuffer::new(vec![0, 1, 2, 3, 4, 5, 6].into()),
            tokens,
            None,
        );
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from_iter_values(0..6)) as ArrayRef,
            ),
            ("vector", Arc::new(docs) as ArrayRef),
        ])
        .unwrap();
        let conn = crate::connect("memory://").execute().await.unwrap();
        let table = conn
            .create_table("xtr_cosine", batch)
            .execute()
            .await
            .unwrap();
        table
            .create_index(
                &["vector"],
                Index::IvfHnswSq(
                    IvfHnswSqIndexBuilder::default()
                        .distance_type(crate::DistanceType::Cosine)
                        .num_partitions(1),
                ),
            )
            .execute()
            .await
            .unwrap();
        let token = [1.0_f32, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
        let query = table
            .vector_search(token.as_slice())
            .unwrap()
            .add_query_vector(token.as_slice())
            .unwrap()
            .distance_type(crate::DistanceType::Cosine)
            .nprobes(1)
            .unwrap()
            .ef(64)
            .limit(6)
            .select(Select::columns(&["id"]));

        for ((lower, upper), expected_ids) in [
            ((None, None), &[0, 1, 2, 3, 4, 5][..]),
            ((Some(0.1), Some(0.7)), &[1, 2][..]),
        ] {
            let query = query.clone().distance_range(lower, upper);
            let plan = query
                .create_plan(QueryExecutionOptions::default())
                .await
                .unwrap();
            assert!(
                plan.exists(|node| Ok(node.is::<MultivectorScoringExec>()))
                    .unwrap()
            );
            let planned = execute_plan(plan, Default::default())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let executed = query
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();

            for batches in [planned, executed] {
                assert_eq!(collect_i32(&batches), expected_ids);
                let distances = batches.iter().flat_map(|batch| {
                    batch[DIST_COL]
                        .as_primitive::<Float32Type>()
                        .values()
                        .iter()
                        .copied()
                });
                for (id, distance) in expected_ids.iter().zip(distances) {
                    let expected = 2.0 * (1.0 - cosines[*id as usize]);
                    assert!(
                        (distance - expected).abs() < 0.03,
                        "row {id}: {distance} vs {expected}"
                    );
                }
            }
        }
    }

    #[rstest::rstest]
    #[case::modern(false)]
    #[case::legacy(true)]
    #[tokio::test]
    async fn test_cosine_pq_distance_uses_public_cosine_scale(#[case] legacy: bool) {
        use arrow_array::{
            Float32Array, Int32Array, RecordBatch,
            types::{Float32Type, Int32Type},
        };
        use arrow_schema::{DataType, Field, Schema};

        use crate::connect;
        use crate::index::{Index, vector::IvfPqIndexBuilder};
        use lance::index::{
            DatasetIndexExt, DatasetIndexInternalExt,
            vector::{IndexFileVersion, VectorIndexParams},
        };
        use lance_index::metrics::NoOpMetricsCollector;

        fn normalized_vector(state: &mut u64, dimension: usize) -> Vec<f32> {
            let mut vector = (0..dimension)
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

        fn distances(batches: &[RecordBatch]) -> Vec<f32> {
            batches
                .iter()
                .flat_map(|batch| {
                    batch[DIST_COL]
                        .as_primitive::<Float32Type>()
                        .values()
                        .to_vec()
                })
                .collect()
        }

        let conn = connect("memory://").execute().await.unwrap();
        let dimension = 8;
        let num_rows = 256;
        let mut state = 42;
        let values = (0..num_rows)
            .flat_map(|_| normalized_vector(&mut state, dimension))
            .collect::<Vec<_>>();
        let query_vector = normalized_vector(&mut state, dimension);
        let vectors = Arc::new(fixed_size_list_array(values, dimension as i32));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("vector", vectors.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from_iter_values(0..num_rows)), vectors],
        )
        .unwrap();
        let table = conn
            .create_table("test_cosine_pq_distance", batch)
            .execute()
            .await
            .unwrap();
        if legacy {
            let mut dataset = (*table.dataset().unwrap().get().await.unwrap()).clone();
            dataset
                .create_index(
                    &["vector"],
                    IndexType::Vector,
                    None,
                    VectorIndexParams::ivf_pq(1, 8, 1, LanceDistanceType::Cosine, 10)
                        .version(IndexFileVersion::Legacy),
                    true,
                )
                .await
                .unwrap();
            table.dataset().unwrap().update(dataset);
        } else {
            table
                .create_index(
                    &["vector"],
                    Index::IvfPq(
                        IvfPqIndexBuilder::default()
                            .distance_type(crate::DistanceType::Cosine)
                            .num_partitions(1)
                            .num_sub_vectors(1),
                    ),
                )
                .execute()
                .await
                .unwrap();
        }

        let expected_index_version = if legacy { "Legacy" } else { "V3" };
        let index_file_version = {
            let dataset = table.dataset().unwrap().get().await.unwrap();
            let metadata = dataset
                .load_indices()
                .await
                .unwrap()
                .first()
                .unwrap()
                .clone();
            let index = dataset
                .open_vector_index("vector", &metadata.uuid, &NoOpMetricsCollector)
                .await
                .unwrap();
            index.statistics().unwrap()["index_file_version"]
                .as_str()
                .unwrap()
                .to_string()
        };
        assert_eq!(index_file_version, expected_index_version);

        let plan = table
            .dataset()
            .unwrap()
            .get()
            .await
            .unwrap()
            .scan()
            .nearest("vector", &Float32Array::from(query_vector.clone()), 5)
            .unwrap()
            .create_plan()
            .await
            .unwrap();
        assert!(
            plan.exists(|node| Ok(node.is::<ANNIvfSubIndexExec>()))
                .unwrap()
        );

        let approximate = table
            .vector_search(query_vector.as_slice())
            .unwrap()
            .limit(5)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let refined = table
            .vector_search(query_vector.as_slice())
            .unwrap()
            .limit(5)
            .refine_factor(1)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let approximate_distances = distances(&approximate);
        let refined_distances = distances(&refined);
        assert_eq!(approximate_distances.len(), 5);
        assert_eq!(approximate_distances.len(), refined_distances.len());
        for (approximate, refined) in approximate_distances.iter().zip(&refined_distances) {
            assert!(
                (approximate - refined).abs() < 1e-5,
                "approximate cosine distance {approximate} did not use the public scale; refined distance was {refined}"
            );
        }

        // Distance range bounds are public cosine distances too. Lance applies them to
        // internal ANN scores, so the planner must translate the bounds before execution.
        let nearest = approximate_distances[0];
        let ranged = table
            .vector_search(query_vector.as_slice())
            .unwrap()
            .limit(1)
            .distance_range(Some(nearest - 1e-5), Some(nearest + 1e-5))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let ranged_distances = distances(&ranged);
        assert_eq!(ranged_distances.len(), 1);
        assert!((ranged_distances[0] - nearest).abs() < 1e-5);

        if !legacy {
            fn batch_distances_by_query(
                batches: &[RecordBatch],
                query_count: usize,
            ) -> Vec<Vec<f32>> {
                let mut distances = vec![Vec::new(); query_count];
                for batch in batches {
                    let query_index_column = batch["query_index"].as_primitive::<Int32Type>();
                    let distance_column = batch[DIST_COL].as_primitive::<Float32Type>();
                    for row in 0..batch.num_rows() {
                        let query_index = query_index_column.value(row) as usize;
                        distances[query_index].push(distance_column.value(row));
                    }
                }
                distances
            }

            fn sorted(mut values: Vec<f32>) -> Vec<f32> {
                values.sort_by(|left, right| left.partial_cmp(right).unwrap());
                values
            }

            let batch_query = table
                .vector_search(query_vector.as_slice())
                .unwrap()
                .add_query_vector(query_vector.as_slice())
                .unwrap()
                .nprobes(1)
                .unwrap()
                .limit(5);
            let batch_plan = batch_query.explain_plan(false).await.unwrap();
            assert!(batch_plan.contains("ANNIvfBatch"), "{batch_plan}");
            let batched = batch_query
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let batched_distances = batch_distances_by_query(&batched, 2);
            let expected_distances = sorted(approximate_distances.clone());
            for (query_index, actual) in batched_distances.into_iter().enumerate() {
                assert_eq!(
                    actual.len(),
                    expected_distances.len(),
                    "query {query_index} returned the wrong number of rows"
                );
                for (actual, expected) in sorted(actual).into_iter().zip(&expected_distances) {
                    assert!(
                        (actual - expected).abs() < 1e-5,
                        "batch distance {actual} for query {query_index} must use single-query public scale {expected}"
                    );
                }
            }

            let ranged_batch = table
                .vector_search(query_vector.as_slice())
                .unwrap()
                .add_query_vector(query_vector.as_slice())
                .unwrap()
                .nprobes(1)
                .unwrap()
                .limit(1)
                .distance_range(Some(nearest - 1e-5), Some(nearest + 1e-5));
            for query in [ranged_batch.clone(), ranged_batch.refine_factor(1)] {
                let batched_ranged = query
                    .execute()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                let batched_ranged_distances = batch_distances_by_query(&batched_ranged, 2);
                for (query_index, query_distances) in
                    batched_ranged_distances.into_iter().enumerate()
                {
                    assert_eq!(
                        query_distances.len(),
                        1,
                        "public cosine range must return one hit for query {query_index}"
                    );
                    assert!(
                        (query_distances[0] - nearest).abs() < 1e-5,
                        "ranged batch distance {} for query {query_index} must match {nearest}",
                        query_distances[0]
                    );
                }
            }
        }

        let refined_ranged = table
            .vector_search(query_vector.as_slice())
            .unwrap()
            .limit(1)
            .refine_factor(1)
            .distance_range(Some(nearest - 1e-5), Some(nearest + 1e-5))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            distances(&refined_ranged).len(),
            1,
            "refinement must not apply public cosine bounds to internal ANN scores"
        );

        let aliased = table
            .vector_search(query_vector.as_slice())
            .unwrap()
            .limit(1)
            .select(Select::dynamic(&[("aliased_distance", "_distance")]))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let batch = &aliased[0];
        let aliased_distance = batch["aliased_distance"]
            .as_primitive::<Float32Type>()
            .value(0);
        let public_distance = batch[DIST_COL].as_primitive::<Float32Type>().value(0);
        assert!(
            (aliased_distance - public_distance).abs() < 1e-5,
            "distance aliases and auto-projected distances must use the same public scale"
        );

        // Appended rows take an exact fallback branch. Its public range filter must stay
        // independent of the translated ANN bounds before both branches are merged.
        let mut orthogonal = normalized_vector(&mut state, dimension);
        let projection = orthogonal
            .iter()
            .zip(&query_vector)
            .map(|(left, right)| left * right)
            .sum::<f32>();
        for (value, query_value) in orthogonal.iter_mut().zip(&query_vector) {
            *value -= projection * query_value;
        }
        let norm = orthogonal
            .iter()
            .map(|value| value * value)
            .sum::<f32>()
            .sqrt();
        orthogonal.iter_mut().for_each(|value| *value /= norm);
        let appended_vectors = Arc::new(fixed_size_list_array(orthogonal, dimension as i32));
        let appended = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![num_rows])), appended_vectors],
        )
        .unwrap();
        table.add(appended).execute().await.unwrap();

        let mixed_query = table
            .vector_search(query_vector.as_slice())
            .unwrap()
            .limit(5)
            .distance_range(Some(nearest - 1e-5), Some(nearest + 1e-5));
        let exact = mixed_query
            .clone()
            // Bypassing the index also skips its metric selection.
            .distance_type(crate::DistanceType::Cosine)
            .bypass_vector_index()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let mixed = mixed_query
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let mixed_distances = distances(&mixed);
        assert_eq!(mixed_distances.len(), 1);
        assert!((mixed_distances[0] - nearest).abs() < 1e-5);
        let ids = |batches: &[RecordBatch]| -> Vec<i32> {
            batches
                .iter()
                .flat_map(|batch| {
                    batch["id"]
                        .as_primitive::<Int32Type>()
                        .values()
                        .iter()
                        .copied()
                })
                .collect()
        };
        assert_eq!(ids(&mixed), ids(&exact));
    }

    #[tokio::test]
    async fn test_create_plan_applies_approx_mode_to_ann_query() {
        use arrow_array::RecordBatch;
        use arrow_schema::{DataType, Field, Schema};
        use datafusion_physical_plan::ExecutionPlan;
        use lance::io::exec::{ANNIvfPartitionExec, ANNIvfSubIndexExec};
        use lance_index::vector::ApproxMode;

        use crate::connect;
        use crate::index::{Index, vector::IvfRqIndexBuilder};
        use crate::table::query::create_plan;

        fn find_ann_approx_mode(plan: &dyn ExecutionPlan) -> Option<ApproxMode> {
            if let Some(ann) = (plan as &dyn std::any::Any).downcast_ref::<ANNIvfSubIndexExec>() {
                return Some(ann.query().approx_mode);
            }
            if let Some(ann) = (plan as &dyn std::any::Any).downcast_ref::<ANNIvfPartitionExec>() {
                return Some(ann.query.approx_mode);
            }
            plan.children()
                .into_iter()
                .find_map(|child| find_ann_approx_mode(child.as_ref()))
        }

        let conn = connect("memory://").execute().await.unwrap();
        let dimension = 8;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "vector",
                DataType::FixedSizeList(
                    Arc::new(Field::new("item", DataType::Float32, true)),
                    dimension,
                ),
                false,
            ),
        ]));

        let vectors = Arc::new(fixed_size_list_array(
            (0..512 * dimension)
                .map(|value| value as f32 / dimension as f32)
                .collect(),
            dimension,
        ));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow_array::Int32Array::from_iter_values(0..512)),
                vectors,
            ],
        )
        .unwrap();
        let table = conn
            .create_table("test_approx_mode_plan", vec![batch])
            .execute()
            .await
            .unwrap();
        table
            .create_index(
                &["vector"],
                Index::IvfRq(
                    IvfRqIndexBuilder::default()
                        .num_partitions(1)
                        .sample_rate(1)
                        .max_iterations(1)
                        .num_bits(1),
                ),
            )
            .execute()
            .await
            .unwrap();
        let native_table = table.as_native().unwrap();
        let query_vector = Arc::new(Float32Array::from(vec![0.0; dimension as usize]));
        let query = AnyQuery::VectorQuery(VectorQueryRequest {
            column: Some("vector".to_string()),
            query_vector: vec![query_vector as ArrayRef],
            base: QueryRequest {
                limit: Some(1),
                ..Default::default()
            },
            approx_mode: Some(crate::ApproxMode::Accurate),
            ..Default::default()
        });

        let plan = create_plan(native_table, &query, QueryExecutionOptions::default())
            .await
            .unwrap();
        assert_eq!(
            find_ann_approx_mode(plan.as_ref()),
            Some(ApproxMode::Accurate)
        );
    }

    #[tokio::test]
    async fn test_scan_in_order_local_multi_fragment_contract() {
        use crate::connect;
        use crate::query::ColumnOrdering;
        use arrow_schema::{DataType, Field, Schema};

        let conn = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = |ids: Vec<i32>| {
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(ids))]).unwrap()
        };

        let table = conn
            .create_table("scan_in_order_contract", batch(vec![0, 1]))
            .execute()
            .await
            .unwrap();
        table.add(batch(vec![2, 3])).execute().await.unwrap();
        table.add(batch(vec![4, 5])).execute().await.unwrap();

        let fragments = table
            .as_native()
            .unwrap()
            .dataset
            .get()
            .await
            .unwrap()
            .get_fragments()
            .len();
        assert_eq!(fragments, 3, "the test needs real multi-fragment data");

        // An ordered scan must not introduce a global sort.
        let plan = table
            .query()
            .select(Select::columns(&["id"]))
            .scan_in_order(true)
            .explain_plan(false)
            .await
            .unwrap();
        assert!(
            !plan.contains("SortExec"),
            "scan_in_order(true) must not add a sort, got:\n{plan}"
        );

        // Pin one version so repeated executions describe the same manifest.
        let version = table.version().await.unwrap();
        table.checkout(version).await.unwrap();
        for _ in 0..2 {
            let batches = table
                .query()
                .select(Select::columns(&["id"]))
                .scan_in_order(true)
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(collect_i32(&batches), vec![0, 1, 2, 3, 4, 5]);
        }

        // The default keeps the ordered local behavior.
        let batches = table
            .query()
            .select(Select::columns(&["id"]))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_i32(&batches), vec![0, 1, 2, 3, 4, 5]);

        // Allowing unordered scans changes no membership.
        let mut unordered = collect_i32(
            &table
                .query()
                .select(Select::columns(&["id"]))
                .scan_in_order(false)
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
        );
        unordered.sort();
        assert_eq!(unordered, vec![0, 1, 2, 3, 4, 5]);

        // An explicit sort still wins when storage order is not required.
        let batches = table
            .query()
            .select(Select::columns(&["id"]))
            .scan_in_order(false)
            .order_by(Some(vec![ColumnOrdering::desc_nulls_last(
                "id".to_string(),
            )]))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_i32(&batches), vec![5, 4, 3, 2, 1, 0]);

        // Deletions keep manifest order, and small output batches plus
        // limit/offset must not disturb it.
        table.checkout_latest().await.unwrap();
        table.delete("id = 3").await.unwrap();
        let version = table.version().await.unwrap();
        table.checkout(version).await.unwrap();
        let batches = table
            .query()
            .select(Select::columns(&["id"]))
            .scan_in_order(true)
            .offset(1)
            .limit(2)
            .execute_with_options(QueryExecutionOptions {
                max_batch_length: 1,
                ..Default::default()
            })
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(
            batches.iter().all(|batch| batch.num_rows() <= 1),
            "max_batch_length must stay bounded"
        );
        assert_eq!(collect_i32(&batches), vec![1, 2]);
    }

    #[tokio::test]
    async fn test_use_scalar_index_false_scans_without_changing_results() {
        use crate::connect;
        use crate::index::Index;
        use crate::query::{Query, VectorQuery};
        use arrow_schema::{DataType, Field, Schema};

        let dim = 2;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "vec",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), dim),
                false,
            ),
        ]));
        let ids = Int32Array::from_iter_values(0..1000);
        let vectors = FixedSizeListArray::try_new_from_values(
            Float32Array::from_iter_values((0..1000).flat_map(|i| [i as f32, 1.0])),
            dim,
        )
        .unwrap();
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(ids), Arc::new(vectors)]).unwrap();

        let conn = connect("memory://").execute().await.unwrap();
        let table = conn
            .create_table("use_scalar_index", batch)
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["id"], Index::BTree(Default::default()))
            .execute()
            .await
            .unwrap();

        let filter = "id >= 100 AND id < 150";
        let uses_scalar_index =
            |plan: &str| plan.contains("ScalarIndexQuery") || plan.contains("MaterializeIndex");

        // Plain filtered scan.
        let indexed_plan = table
            .query()
            .only_if(filter)
            .explain_plan(true)
            .await
            .unwrap();
        assert!(
            uses_scalar_index(&indexed_plan),
            "the default plan should use the scalar index, got:\n{indexed_plan}"
        );
        let scan_plan = table
            .query()
            .only_if(filter)
            .use_scalar_index(false)
            .explain_plan(true)
            .await
            .unwrap();
        assert!(
            !uses_scalar_index(&scan_plan),
            "use_scalar_index(false) must not use the scalar index, got:\n{scan_plan}"
        );
        // An explicit true keeps the default plan.
        let explicit_plan = table
            .query()
            .only_if(filter)
            .use_scalar_index(true)
            .explain_plan(true)
            .await
            .unwrap();
        assert!(uses_scalar_index(&explicit_plan), "got:\n{explicit_plan}");

        let read = |query: Query| async move {
            let batches = query
                .select(Select::columns(&["id"]))
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let mut ids = collect_i32(&batches);
            ids.sort();
            ids
        };
        let indexed = read(table.query().only_if(filter)).await;
        let scanned = read(table.query().only_if(filter).use_scalar_index(false)).await;
        assert_eq!(indexed, (100..150).collect::<Vec<_>>());
        assert_eq!(scanned, indexed);

        // A prefiltered vector search.
        let vector_query = || {
            table
                .query()
                .nearest_to(&[120.0_f32, 1.0])
                .unwrap()
                .only_if(filter)
                .limit(5)
        };
        let vector_index_plan = vector_query().explain_plan(true).await.unwrap();
        assert!(
            uses_scalar_index(&vector_index_plan),
            "the default prefiltered vector plan should use the scalar index, got:\n{vector_index_plan}"
        );
        let vector_scan_plan = vector_query()
            .use_scalar_index(false)
            .explain_plan(true)
            .await
            .unwrap();
        assert!(
            !uses_scalar_index(&vector_scan_plan),
            "got:\n{vector_scan_plan}"
        );
        let vector_ids = |query: VectorQuery| async move {
            let batches = query
                .select(Select::columns(&["id"]))
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let mut ids = collect_i32(&batches);
            ids.sort();
            ids
        };
        let indexed = vector_ids(vector_query()).await;
        let scanned = vector_ids(vector_query().use_scalar_index(false)).await;
        assert_eq!(indexed, vec![118, 119, 120, 121, 122]);
        assert_eq!(scanned, indexed);

        // The namespace QueryTable request cannot carry the option.
        let request = table
            .query()
            .only_if(filter)
            .use_scalar_index(false)
            .into_request();
        assert!(requires_local_namespace_execution(&AnyQuery::Query(
            request
        )));
    }

    #[tokio::test]
    async fn test_ignored_scalar_indices_skips_named_index() {
        use crate::connect;
        use crate::index::Index;
        use crate::query::Query;
        use crate::table::CountRowsOptions;
        use arrow_schema::{DataType, Field, Schema};

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from_iter_values(0..1000)),
                Arc::new(Int32Array::from_iter_values((0..1000).map(|i| i % 100))),
            ],
        )
        .unwrap();
        let conn = connect("memory://").execute().await.unwrap();
        let table = conn
            .create_table("ignored_scalar_indices", batch)
            .execute()
            .await
            .unwrap();
        for column in ["a", "b"] {
            table
                .create_index(&[column], Index::BTree(Default::default()))
                .name(format!("{column}_idx"))
                .execute()
                .await
                .unwrap();
        }

        let filter = "a < 500 AND b < 50";
        let default_plan = table
            .query()
            .only_if(filter)
            .explain_plan(true)
            .await
            .unwrap();
        assert!(default_plan.contains("@a_idx"), "{default_plan}");
        assert!(default_plan.contains("@b_idx"), "{default_plan}");

        // The skipped index is not searched, and its condition is checked on
        // the rows the other index selects.
        let ignored_plan = table
            .query()
            .only_if(filter)
            .ignored_scalar_indices(["b_idx"])
            .explain_plan(true)
            .await
            .unwrap();
        assert!(ignored_plan.contains("@a_idx"), "{ignored_plan}");
        assert!(!ignored_plan.contains("@b_idx"), "{ignored_plan}");
        let refine_filter = ignored_plan
            .split("refine_filter=")
            .nth(1)
            .and_then(|rest| rest.lines().next())
            .unwrap_or_else(|| panic!("no refine filter in:\n{ignored_plan}"));
        assert!(refine_filter.contains("b <"), "{ignored_plan}");

        let read = |query: Query| async move {
            let batches = query
                .select(Select::columns(&["a"]))
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let mut ids = collect_i32(&batches);
            ids.sort();
            ids
        };
        let expected: Vec<i32> = (0..500).filter(|a| a % 100 < 50).collect();
        assert_eq!(read(table.query().only_if(filter)).await, expected);
        for ignored in [vec!["b_idx"], vec!["a_idx"], vec!["a_idx", "b_idx"]] {
            let rows = read(
                table
                    .query()
                    .only_if(filter)
                    .ignored_scalar_indices(ignored.clone()),
            )
            .await;
            assert_eq!(rows, expected, "ignoring {ignored:?}");
        }
        // An empty list uses every index again.
        let reset_plan = table
            .query()
            .only_if(filter)
            .ignored_scalar_indices(["b_idx"])
            .ignored_scalar_indices(Vec::<String>::new())
            .explain_plan(true)
            .await
            .unwrap();
        assert!(reset_plan.contains("@b_idx"), "{reset_plan}");

        // A filtered count with the same options plans the filter the same
        // way and counts the same rows.
        for options in [
            CountRowsOptions::new(),
            CountRowsOptions::new().use_scalar_index(false),
            CountRowsOptions::new().ignored_scalar_indices(["b_idx"]),
        ] {
            let count = table
                .count_rows_with_options(Some(filter.to_string()), options.clone())
                .await
                .unwrap();
            assert_eq!(count, expected.len(), "{options:?}");
        }

        // A name that is not an index of the table fails the query and the
        // count instead of leaving the index in use.
        let err = table
            .query()
            .only_if(filter)
            .ignored_scalar_indices(["b_idx", "missing_idx"])
            .execute()
            .await
            .err()
            .expect("an unknown index name is an error");
        assert!(
            matches!(&err, Error::InvalidInput { message }
                if message.contains("[missing_idx]") && message.contains("a_idx, b_idx")),
            "unexpected error: {err}"
        );
        let err = table
            .count_rows_with_options(
                Some(filter.to_string()),
                CountRowsOptions::new().ignored_scalar_indices(["missing_idx"]),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("[missing_idx]")),
            "unexpected error: {err}"
        );

        // The namespace QueryTable request cannot carry the option.
        let request = table
            .query()
            .only_if(filter)
            .ignored_scalar_indices(["b_idx"])
            .into_request();
        assert!(requires_local_namespace_execution(&AnyQuery::Query(
            request
        )));
    }

    #[tokio::test]
    async fn test_scan_in_order_rejects_ranked_and_sorted_queries() {
        use crate::connect;
        use crate::query::ColumnOrdering;
        use arrow_schema::{DataType, Field, Schema};

        let conn = connect("memory://").execute().await.unwrap();
        let vector = fixed_size_list_array(vec![0.0, 0.0, 1.0, 0.0, 2.0, 0.0], 2);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("vector", vector.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![0, 1, 2])), Arc::new(vector)],
        )
        .unwrap();
        let table = conn
            .create_table("scan_in_order_conflicts", batch)
            .execute()
            .await
            .unwrap();

        let err = table
            .query()
            .scan_in_order(true)
            .order_by(Some(vec![ColumnOrdering::asc_nulls_last("id".to_string())]))
            .execute()
            .await
            .err()
            .expect("ranked and sorted scans must be rejected");
        assert!(
            matches!(&err, Error::InvalidInput { message }
                if message.contains("nonempty order_by")),
            "unexpected error: {err}"
        );

        let err = table
            .query()
            .scan_in_order(true)
            .nearest_to(vec![0.0f32, 0.0])
            .unwrap()
            .execute()
            .await
            .err()
            .expect("ranked scans must be rejected");
        assert!(
            matches!(&err, Error::InvalidInput { message }
                if message.contains("ranked results")),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn test_scan_in_order_with_namespace_pushdown_runs_locally() {
        use crate::connect;
        use crate::query::ColumnOrdering;
        use arrow_schema::{DataType, Field, Schema};

        let conn = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = |ids: Vec<i32>| {
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(ids))]).unwrap()
        };
        // Insertion order differs from sorted order so a dropped scan order or
        // an accidental sort changes the result.
        let table = conn
            .create_table("scan_in_order_namespace", batch(vec![3, 1]))
            .execute()
            .await
            .unwrap();
        table.add(batch(vec![2])).execute().await.unwrap();

        let namespace_client = Arc::new(CountingNamespaceClient::default());
        let mut native_table = table.as_native().unwrap().clone();
        native_table.namespace_client = Some(namespace_client.clone());
        native_table
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);

        let query = AnyQuery::Query(QueryRequest {
            filter: Some(QueryFilter::Sql("id >= 1".to_string())),
            select: Select::columns(&["id"]),
            limit: Some(2),
            scan_in_order: Some(true),
            ..Default::default()
        });
        assert!(requires_local_namespace_execution(&query));

        let batches = execute_query(&native_table, &query, QueryExecutionOptions::default())
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_i32(&batches), vec![3, 1]);
        assert_eq!(namespace_client.query_table_calls.load(Ordering::SeqCst), 0);

        // Allowing unordered scans does not require local execution.
        let allow_unordered = AnyQuery::Query(QueryRequest {
            scan_in_order: Some(false),
            ..Default::default()
        });
        assert!(!requires_local_namespace_execution(&allow_unordered));

        // An explicit sort is already local because the namespace request has
        // no order_by field.
        let sorted = AnyQuery::Query(QueryRequest {
            order_by: Some(vec![ColumnOrdering::asc_nulls_last("id".to_string())]),
            ..Default::default()
        });
        assert!(requires_local_namespace_execution(&sorted));
    }

    #[tokio::test]
    async fn test_scan_in_order_true_rejected_on_rte() {
        use crate::connect;
        use crate::table::RTEWriteSpec;
        use arrow_schema::{DataType, Field, Schema};

        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![0, 1]))]).unwrap();
        let table = conn
            .create_table("scan_in_order_rte", batch)
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        let err = table
            .query()
            .scan_in_order(true)
            .execute()
            .await
            .err()
            .expect("RTE scans cannot guarantee manifest order");
        assert!(
            matches!(&err, Error::NotSupported { message }
                if message.contains("scan_in_order(true)") && message.contains("use_rte(false)")),
            "unexpected error: {err}"
        );

        // The base table can still be read in storage order explicitly.
        let batches = table
            .query()
            .scan_in_order(true)
            .use_rte(false)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_i32(&batches), vec![0, 1]);
    }

    #[tokio::test]
    async fn test_ignored_scalar_indices_unknown_name_rejected_on_rte() {
        use crate::connect;
        use crate::table::RTEWriteSpec;
        use arrow_schema::{DataType, Field, Schema};

        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![0, 1]))]).unwrap();
        let table = conn
            .create_table("ignored_index_rte", batch)
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["id"], crate::index::Index::BTree(Default::default()))
            .name("id_idx".to_string())
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        let err = table
            .query()
            .only_if("id >= 1")
            .ignored_scalar_indices(["typo_idx"])
            .execute()
            .await
            .err()
            .expect("an unknown index name is an error on an RTE query");
        assert!(
            matches!(&err, Error::InvalidInput { message }
                if message.contains("[typo_idx]") && message.contains("id_idx")),
            "unexpected error: {err}"
        );

        let batches = table
            .query()
            .only_if("id >= 1")
            .ignored_scalar_indices(["id_idx"])
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_i32(&batches), vec![1]);
    }

    #[tokio::test]
    async fn test_clamp_vector_top_k_short_circuits_without_io_before_unknown_fragment()
    -> Result<()> {
        use arrow_schema::{Field, Schema};

        let tmp_dir = tempfile::tempdir().unwrap();
        let conn = crate::connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await?;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let frag0 = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from_iter_values(0..10))],
        )?;
        let frag1 =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from_iter_values(10..20))])?;

        let table = conn
            .create_table("clamp_short_circuit", frag0)
            .execute()
            .await?;
        table.add(frag1).execute().await?;
        table.delete("id IN (10, 11)").await?;

        let table_uri = tmp_dir
            .path()
            .join("clamp_short_circuit.lance")
            .to_string_lossy()
            .to_string();

        // Reopen with a fresh cold Session so deletion files are not pre-cached.
        let mut ds = DatasetBuilder::from_uri(&table_uri).load().await?;
        let store = ds.storage(None).await?;
        assert_eq!(ds.manifest().fragments.len(), 2);
        assert_eq!(ds.manifest().fragments[0].physical_rows, Some(10));
        assert_eq!(
            ds.manifest().fragments[1]
                .deletion_file
                .as_ref()
                .and_then(|d| d.num_deleted_rows),
            Some(2)
        );

        // Clone before mutating `ds`: `ds_unknown_first` shares `store` while
        // keeping Fragment 1's trusted deletion count intact and marking only
        // Fragment 0 unknown.
        let mut ds_unknown_first = ds.clone();
        {
            let manifest = Arc::make_mut(&mut ds_unknown_first.manifest);
            let fragments = Arc::make_mut(&mut manifest.fragments);
            fragments[0].physical_rows = None;
        }

        // Clear Fragment 1's cached deletion count on `ds` so `count_rows(None)`
        // must perform cold storage I/O to inspect Fragment 1's deletion file.
        {
            let manifest = Arc::make_mut(&mut ds.manifest);
            let fragments = Arc::make_mut(&mut manifest.fragments);
            fragments[1]
                .deletion_file
                .as_mut()
                .expect("fragment 1 should have a deletion file")
                .num_deleted_rows = None;
        }

        let _ = store.io_tracker().incremental_stats();

        // Fragment 0 alone satisfies requested_top_k == 5 without touching Fragment 1.
        assert_eq!(clamp_vector_top_k(&ds, 5).await?, 5);
        let stats = store.io_tracker().incremental_stats();
        assert_io_eq!(stats, read_iops, 0);

        // Exact boundary: known_live_rows == requested_top_k (10 == 10).
        assert_eq!(clamp_vector_top_k(&ds, 10).await?, 10);
        let stats = store.io_tracker().incremental_stats();
        assert_io_eq!(stats, read_iops, 0);

        // Fragment-order independence: skipping unknown Fragment 0 still
        // short-circuits with 0 I/O once Fragment 1's 8 live rows reach 5.
        assert_eq!(clamp_vector_top_k(&ds_unknown_first, 5).await?, 5);
        let stats = store.io_tracker().incremental_stats();
        assert_io_eq!(stats, read_iops, 0);

        // When Fragment 0 is insufficient (15 > 10), fallback reads Fragment 1
        // from cold storage.
        assert_eq!(clamp_vector_top_k(&ds, 15).await?, 15);
        let stats = store.io_tracker().incremental_stats();
        assert!(
            stats.read_iops > 0,
            "expected fallback to count_rows(None) to perform storage I/O"
        );

        // Exact live row count across both fragments (10 + 8 = 18).
        assert_eq!(clamp_vector_top_k(&ds, usize::MAX).await?, 18);

        Ok(())
    }

    #[tokio::test]
    async fn test_clamp_vector_top_k_ignores_legacy_manifest_physical_rows() -> Result<()> {
        use arrow_schema::{Field, Schema};

        let tmp_dir = tempfile::tempdir().unwrap();
        let conn = crate::connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await?;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from_iter_values(0..5))])?;
        conn.create_table("clamp_legacy", batch).execute().await?;

        let table_uri = tmp_dir
            .path()
            .join("clamp_legacy.lance")
            .to_string_lossy()
            .to_string();

        let mut ds = DatasetBuilder::from_uri(&table_uri).load().await?;
        let store = ds.storage(None).await?;
        {
            let manifest = Arc::make_mut(&mut ds.manifest);
            manifest.writer_version = None;
            let fragments = Arc::make_mut(&mut manifest.fragments);
            fragments[0].physical_rows = Some(9999);
        }

        let _ = store.io_tracker().incremental_stats();
        assert_eq!(clamp_vector_top_k(&ds, 100).await?, 5);
        let stats = store.io_tracker().incremental_stats();
        assert!(
            stats.read_iops > 0,
            "expected legacy manifest fallback to perform storage I/O"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_clamp_vector_top_k_edge_cases() -> Result<()> {
        use arrow_schema::{Field, Schema};

        let tmp_dir = tempfile::tempdir().unwrap();
        let conn = crate::connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await?;

        let vec_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
                false,
            ),
        ]));

        // 1. Empty table (0 fragments).
        conn.create_empty_table("clamp_empty", vec_schema.clone())
            .execute()
            .await?;
        let empty_uri = tmp_dir
            .path()
            .join("clamp_empty.lance")
            .to_string_lossy()
            .to_string();
        let empty_ds = DatasetBuilder::from_uri(&empty_uri).load().await?;
        let empty_store = empty_ds.storage(None).await?;
        assert_eq!(empty_ds.count_fragments(), 0);

        let _ = empty_store.io_tracker().incremental_stats();
        assert_eq!(clamp_vector_top_k(&empty_ds, 0).await?, 0);
        let stats = empty_store.io_tracker().incremental_stats();
        assert_io_eq!(stats, read_iops, 0);

        assert_eq!(clamp_vector_top_k(&empty_ds, 1).await?, 1);
        let stats = empty_store.io_tracker().incremental_stats();
        assert_io_eq!(stats, read_iops, 0);

        assert_eq!(clamp_vector_top_k(&empty_ds, 10).await?, 1);
        let stats = empty_store.io_tracker().incremental_stats();
        assert_io_eq!(stats, read_iops, 0);

        assert_eq!(clamp_vector_top_k(&empty_ds, usize::MAX).await?, 1);
        let stats = empty_store.io_tracker().incremental_stats();
        assert_io_eq!(stats, read_iops, 0);

        // 2. Populated 5-row table with 2 deleted rows (3 live rows).
        let batch = RecordBatch::try_new(
            vec_schema.clone(),
            vec![
                Arc::new(Int32Array::from_iter_values(0..5)),
                Arc::new(fixed_size_list_array(
                    vec![0.0, 0.0, 1.0, 0.0, 2.0, 0.0, 3.0, 0.0, 4.0, 0.0],
                    2,
                )),
            ],
        )?;
        let table = conn.create_table("clamp_deleted", batch).execute().await?;
        table.delete("id IN (0, 1)").await?;

        // `create_plan` with `limit(0)` on vector search returns InvalidInput ("k must be positive").
        let zero_limit_query = table
            .query()
            .nearest_to(&[0.0_f32, 0.0])?
            .limit(0)
            .into_request();
        let err = create_plan(
            table.as_native().unwrap(),
            &AnyQuery::VectorQuery(zero_limit_query),
            QueryExecutionOptions::default(),
        )
        .await
        .expect_err("limit(0) vector search must be rejected");
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("k must be positive")),
            "unexpected error for limit(0): {err}"
        );

        let deleted_uri = tmp_dir
            .path()
            .join("clamp_deleted.lance")
            .to_string_lossy()
            .to_string();
        let deleted_ds = DatasetBuilder::from_uri(&deleted_uri).load().await?;
        let deleted_store = deleted_ds.storage(None).await?;

        let _ = deleted_store.io_tracker().incremental_stats();
        assert_eq!(clamp_vector_top_k(&deleted_ds, 0).await?, 0);
        let stats = deleted_store.io_tracker().incremental_stats();
        assert_io_eq!(stats, read_iops, 0);

        assert_eq!(clamp_vector_top_k(&deleted_ds, 1).await?, 1);
        let stats = deleted_store.io_tracker().incremental_stats();
        assert_io_eq!(stats, read_iops, 0);

        assert_eq!(clamp_vector_top_k(&deleted_ds, 10).await?, 3);
        let stats = deleted_store.io_tracker().incremental_stats();
        assert_io_eq!(stats, read_iops, 0);

        assert_eq!(clamp_vector_top_k(&deleted_ds, usize::MAX).await?, 3);
        let stats = deleted_store.io_tracker().incremental_stats();
        assert_io_eq!(stats, read_iops, 0);

        // `requested_top_k == 1` on legacy `writer_version == None` table -> returns 1 with 0 I/O.
        let mut legacy_ds = deleted_ds.clone();
        Arc::make_mut(&mut legacy_ds.manifest).writer_version = None;
        let _ = deleted_store.io_tracker().incremental_stats();
        assert_eq!(clamp_vector_top_k(&legacy_ds, 1).await?, 1);
        let stats = deleted_store.io_tracker().incremental_stats();
        assert_io_eq!(stats, read_iops, 0);

        // 3. Non-empty manifest where all rows in a live fragment are deleted in-memory.
        let mut all_deleted_ds = deleted_ds.clone();
        {
            let manifest = Arc::make_mut(&mut all_deleted_ds.manifest);
            let fragments = Arc::make_mut(&mut manifest.fragments);
            fragments[0]
                .deletion_file
                .as_mut()
                .expect("fragment 0 should have a deletion file")
                .num_deleted_rows = Some(5);
        }
        assert!(all_deleted_ds.count_fragments() > 0);
        let _ = deleted_store.io_tracker().incremental_stats();
        assert_eq!(clamp_vector_top_k(&all_deleted_ds, 10).await?, 1);
        let stats = deleted_store.io_tracker().incremental_stats();
        assert_io_eq!(stats, read_iops, 0);

        // 4. `trusted_fragment_live_rows` unit checks.
        let base_frag = deleted_ds.manifest().fragments[0].clone();
        assert_eq!(trusted_fragment_live_rows(&base_frag), Some(3));

        let mut empty_files_frag = base_frag.clone();
        empty_files_frag.files.clear();
        assert_eq!(trusted_fragment_live_rows(&empty_files_frag), None);

        let mut missing_physical_frag = base_frag.clone();
        missing_physical_frag.physical_rows = None;
        assert_eq!(trusted_fragment_live_rows(&missing_physical_frag), None);

        let mut missing_deleted_frag = base_frag.clone();
        missing_deleted_frag
            .deletion_file
            .as_mut()
            .unwrap()
            .num_deleted_rows = None;
        assert_eq!(trusted_fragment_live_rows(&missing_deleted_frag), None);

        let mut underflow_frag = base_frag;
        underflow_frag.physical_rows = Some(2);
        underflow_frag
            .deletion_file
            .as_mut()
            .unwrap()
            .num_deleted_rows = Some(5);
        assert_eq!(trusted_fragment_live_rows(&underflow_frag), None);

        // 5. Saturation overflow guard across 2 fragments with `writer_version.is_some()`.
        let batch2 = RecordBatch::try_new(
            vec_schema,
            vec![
                Arc::new(Int32Array::from_iter_values(5..10)),
                Arc::new(fixed_size_list_array(
                    vec![5.0, 0.0, 6.0, 0.0, 7.0, 0.0, 8.0, 0.0, 9.0, 0.0],
                    2,
                )),
            ],
        )?;
        table.add(batch2).execute().await?;
        let mut two_frag_ds = DatasetBuilder::from_uri(&deleted_uri).load().await?;
        let two_frag_store = two_frag_ds.storage(None).await?;
        assert!(two_frag_ds.manifest().writer_version.is_some());
        assert_eq!(two_frag_ds.manifest().fragments.len(), 2);
        {
            let manifest = Arc::make_mut(&mut two_frag_ds.manifest);
            let fragments = Arc::make_mut(&mut manifest.fragments);
            fragments[0].physical_rows = Some(10);
            fragments[0].deletion_file = None;
            fragments[1].physical_rows = Some(usize::MAX);
            fragments[1].deletion_file = None;
        }
        let _ = two_frag_store.io_tracker().incremental_stats();
        assert_eq!(
            clamp_vector_top_k(&two_frag_ds, usize::MAX).await?,
            usize::MAX
        );
        let stats = two_frag_store.io_tracker().incremental_stats();
        assert_io_eq!(stats, read_iops, 0);

        Ok(())
    }

    async fn collect_batch_search(query: crate::query::VectorQuery) -> Result<RecordBatch> {
        let schema = query.output_schema().await?;
        let stream = query.execute().await?;
        assert_eq!(stream.schema(), schema);
        let batches = stream.try_collect::<Vec<_>>().await?;
        let result = arrow_select::concat::concat_batches(&schema, &batches)?;
        assert_eq!(
            schema
                .fields()
                .iter()
                .filter(|f| f.name() == "query_index")
                .count(),
            1
        );
        assert_eq!(result["query_index"].data_type(), &DataType::Int32);
        assert!(result.column_by_name("_distance").is_some());
        if let Some(q) = result.column_by_name("q") {
            assert_eq!(q, &result["query_index"]);
        }
        Ok(result)
    }

    fn batch_hits(batch: &RecordBatch) -> Vec<(i32, i32)> {
        use arrow_array::types::Int32Type;
        let indices = batch["query_index"].as_primitive::<Int32Type>();
        let ids = batch["id"].as_primitive::<Int32Type>();
        let mut pairs: Vec<_> = indices
            .values()
            .iter()
            .zip(ids.values())
            .map(|(&q, &id)| (q, id))
            .collect();
        pairs.sort_unstable();
        pairs
    }

    #[tokio::test]
    async fn test_vector_batch_query_index_projection() -> Result<()> {
        use arrow_array::types::Int32Type;

        let ids = Int32Array::from_iter_values(0..10);
        let vectors = fixed_size_list_array((0..10).flat_map(|i| [i as f32, 0.0]).collect(), 2);
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(ids) as ArrayRef),
            ("vector", Arc::new(vectors)),
        ])?;
        let table = crate::connect("memory://")
            .execute()
            .await?
            .create_table("items", batch)
            .execute()
            .await?;
        let query = table
            .query()
            .nearest_to(&[0.0_f32, 0.0])?
            .add_query_vector(&[9.0_f32, 0.0])?
            .limit(2);

        for select in [
            Select::columns(&["query_index", "id"]),
            Select::dynamic(&[("q", "query_index"), ("id", "id")]),
            Select::columns(&["query_index"]),
        ] {
            let shared = query.clone().select(select);
            let schema = shared.output_schema().await?;
            let fallback = shared.offset(1);
            let result = collect_batch_search(fallback.clone()).await?;
            assert_eq!(result.schema().fields(), schema.fields());
            if result.column_by_name("id").is_some() {
                assert_eq!(batch_hits(&result), [(0, 1), (0, 2), (1, 7), (1, 8)]);
            }
            let ordered = fallback
                .clone()
                .order_by(Some(vec![ColumnOrdering::desc_nulls_last(
                    "id".to_string(),
                )]));
            let sorted = collect_batch_search(ordered).await?;
            assert_eq!(sorted.schema().fields(), schema.fields());
            assert_eq!(
                sorted["query_index"].as_primitive::<Int32Type>().values(),
                &[1, 1, 0, 0]
            );

            let empty = collect_batch_search(fallback.only_if("id < 0")).await?;
            assert_eq!(empty.schema().fields(), schema.fields());
            assert_eq!(empty.num_rows(), 0);
        }

        for select in [
            Select::columns(&["query_index", "query_index"]),
            Select::dynamic(&[("query_index", "query_index"), ("query_index", "id")]),
        ] {
            let err = query
                .clone()
                .offset(1)
                .select(select)
                .output_schema()
                .await
                .unwrap_err();
            assert!(err.to_string().contains("Duplicate column name"), "{err}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_vector_batch_offset_uses_selected_dataset() -> Result<()> {
        use arrow_array::types::Int32Type;

        let conn = crate::connect("memory://vector_batch_snapshot")
            .execute()
            .await?;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
                false,
            ),
        ]));
        let batch = |ids: Vec<i32>, values: Vec<f32>| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(fixed_size_list_array(values, 2)),
                ],
            )
        };
        let table = conn
            .create_table("vectors", batch(vec![10, 11], vec![0.0, 0.0, 10.0, 0.0])?)
            .execute()
            .await?;
        let native = table.as_native().unwrap();
        let selected_dataset = native.dataset.get().await?;

        // Make the held snapshot visibly different from a fresh table read.
        table
            .add(batch(vec![12], vec![4.0, 0.0])?)
            .execute()
            .await?;

        let query = AnyQuery::VectorQuery(VectorQueryRequest {
            base: QueryRequest {
                limit: Some(1),
                offset: Some(1),
                ..Default::default()
            },
            column: Some("vector".to_string()),
            query_vector: vec![
                Arc::new(Float32Array::from(vec![0.0, 0.0])),
                Arc::new(Float32Array::from(vec![10.0, 0.0])),
            ],
            ..Default::default()
        });
        let query = query.canonicalized()?;
        let rows = |plan: Arc<dyn ExecutionPlan>| async move {
            let batches = execute_plan(plan, Default::default())?
                .try_collect::<Vec<_>>()
                .await?;
            let mut pairs = Vec::new();
            for batch in batches {
                let indices = batch["query_index"].as_primitive::<Int32Type>().values();
                let ids = batch["id"].as_primitive::<Int32Type>().values();
                pairs.extend(indices.iter().copied().zip(ids.iter().copied()));
            }
            pairs.sort_unstable();
            Ok::<_, Error>(pairs)
        };

        let pinned = create_plan_canonical(
            native,
            query.as_ref(),
            QueryExecutionOptions::default(),
            Some(&selected_dataset),
        )
        .await?;
        assert_eq!(rows(pinned).await?, vec![(0, 11), (1, 10)]);

        let latest = create_plan_canonical(
            native,
            query.as_ref(),
            QueryExecutionOptions::default(),
            None,
        )
        .await?;
        assert_eq!(rows(latest).await?, vec![(0, 12), (1, 12)]);
        Ok(())
    }

    #[tokio::test]
    async fn test_vector_query_limit_zero_and_multi_vector_fallback_with_filter() -> Result<()> {
        use crate::DistanceType;
        use arrow_schema::{Field, Schema};

        let conn = crate::connect("memory://vector_fallback_filter")
            .execute()
            .await?;

        // 1. Float table for limit(0) and offset(1) multi-vector fallback.
        let float_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("PartyAbbrev", DataType::Utf8, false),
            Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
                false,
            ),
        ]));
        let float_batch = RecordBatch::try_new(
            float_schema,
            vec![
                Arc::new(Int32Array::from(vec![0, 1, 2, 3])),
                Arc::new(StringArray::from(vec!["D", "R", "D", "D"])),
                Arc::new(fixed_size_list_array(
                    vec![
                        0.0, 0.0, // id=0 (D)
                        0.1, 0.0, // id=1 (R) - filtered out
                        1.0, 0.0, // id=2 (D)
                        10.0, 0.0, // id=3 (D)
                    ],
                    2,
                )),
            ],
        )?;
        let float_table = conn
            .create_table("float_vecs", float_batch)
            .execute()
            .await?;

        let zero_err = float_table
            .query()
            .nearest_to(&[0.0_f32, 0.0])?
            .limit(0)
            .execute()
            .await
            .err()
            .expect("limit(0) vector query must fail");
        assert!(
            matches!(zero_err, Error::InvalidInput { .. }),
            "expected InvalidInput, got: {zero_err}"
        );

        let float_multi = float_table
            .query()
            .only_if(r#""PartyAbbrev" = 'D'"#)
            .nearest_to(&[0.0_f32, 0.0])?
            .add_query_vector(&[10.0_f32, 0.0])?
            .limit(1)
            .offset(1);
        let float_plan = float_multi.explain_plan(true).await?;
        assert!(
            float_plan.contains("UnionExec"),
            "expected multi-vector offset fallback to use UnionExec: {float_plan}"
        );

        let float_result = collect_batch_search(float_multi).await?;
        // For query 0 ([0, 0]), D rows by distance are [0, 2, 3]; offset(1) limit(1) -> id=2.
        // For query 1 ([10, 0]), D rows by distance are [3, 2, 0]; offset(1) limit(1) -> id=2.
        assert_eq!(batch_hits(&float_result), [(0, 2), (1, 2)]);

        // 2. Binary table for Hamming multi-vector fallback.
        let binary_vectors = FixedSizeListArray::from_iter_primitive::<UInt8Type, _, _>(
            vec![
                Some(vec![Some(0), Some(0)]),     // id=0 (D)
                Some(vec![Some(0), Some(1)]),     // id=1 (R) - filtered out
                Some(vec![Some(255), Some(255)]), // id=2 (D)
            ],
            2,
        );
        let binary_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("PartyAbbrev", DataType::Utf8, false),
            Field::new("vector", binary_vectors.data_type().clone(), false),
        ]));
        let binary_batch = RecordBatch::try_new(
            binary_schema,
            vec![
                Arc::new(Int32Array::from(vec![0, 1, 2])),
                Arc::new(StringArray::from(vec!["D", "R", "D"])),
                Arc::new(binary_vectors),
            ],
        )?;
        let binary_table = conn
            .create_table("binary_vecs", binary_batch)
            .execute()
            .await?;

        let binary_multi = binary_table
            .query()
            .only_if(r#""PartyAbbrev" = 'D'"#)
            .nearest_to(&[0.0_f32, 0.0])?
            .add_query_vector(&[255.0_f32, 255.0])?
            .distance_type(DistanceType::Hamming)
            .limit(1);
        let binary_plan = binary_multi.explain_plan(true).await?;
        assert!(
            binary_plan.contains("UnionExec"),
            "expected binary multi-vector fallback to use UnionExec: {binary_plan}"
        );

        let control =
            collect_batch_search(binary_multi.clone().select(Select::columns(&["id"]))).await?;
        assert_eq!(batch_hits(&control), [(0, 0), (1, 2)]);
        for select in [
            Select::All,
            Select::columns(&["query_index", "id"]),
            Select::dynamic(&[("q", "query_index"), ("id", "id")]),
        ] {
            let result = collect_batch_search(binary_multi.clone().select(select)).await?;
            assert_eq!(batch_hits(&result), batch_hits(&control));
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_binary_multivector_query_multiple_vectors() -> Result<()> {
        use crate::DistanceType;
        use arrow_array::types::Int32Type;
        use arrow_select::concat::concat_batches;

        let conn = crate::connect("memory://binary_multivectors")
            .execute()
            .await?;

        // Two rows of List<FixedSizeList<UInt8, 2>>:
        // row 0: [[0, 0], [255, 255]] -> exact match for both query vectors [0, 0] and [255, 255]
        // row 1: [[0, 1], [1, 0]]     -> non-zero Hamming distance to both query vectors
        let flat_vectors = FixedSizeListArray::from_iter_primitive::<UInt8Type, _, _>(
            vec![
                Some(vec![Some(0), Some(0)]),
                Some(vec![Some(255), Some(255)]),
                Some(vec![Some(0), Some(1)]),
                Some(vec![Some(1), Some(0)]),
            ],
            2,
        );
        let offsets = arrow_buffer::OffsetBuffer::new(vec![0_i32, 2, 4].into());
        let multivectors = arrow_array::ListArray::try_new(
            Arc::new(Field::new("item", flat_vectors.data_type().clone(), true)),
            offsets,
            Arc::new(flat_vectors),
            None,
        )?;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("vector", multivectors.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![0, 1])),
                Arc::new(multivectors),
            ],
        )?;
        let table = conn
            .create_table("binary_multivectors", batch)
            .execute()
            .await?;

        // Explicit Hamming distance with multiple query vectors (one multivector query)
        let batches = table
            .query()
            .nearest_to(&[0.0_f32, 0.0])?
            .add_query_vector(&[255.0_f32, 255.0])?
            .distance_type(DistanceType::Hamming)
            .limit(2)
            .execute()
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        let result = concat_batches(&batches[0].schema(), &batches)?;
        assert_eq!(result["id"].as_primitive::<Int32Type>().values(), &[0, 1]);
        let distances = result[DIST_COL].as_primitive::<Float32Type>().values();
        assert_eq!(distances[0], 0.0);
        assert!(distances[1] > 0.0);

        // Default distance type (Hamming for UInt8) with multiple query vectors
        let batches = table
            .query()
            .nearest_to(&[0.0_f32, 0.0])?
            .add_query_vector(&[255.0_f32, 255.0])?
            .limit(1)
            .execute()
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        let result = concat_batches(&batches[0].schema(), &batches)?;
        assert_eq!(result["id"].as_primitive::<Int32Type>().values(), &[0]);

        // Reversed multivector query proves both query vectors contribute to ranking
        let batches = table
            .query()
            .nearest_to(&[0.0_f32, 1.0])?
            .add_query_vector(&[1.0_f32, 0.0])?
            .distance_type(DistanceType::Hamming)
            .limit(2)
            .execute()
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        let result = concat_batches(&batches[0].schema(), &batches)?;
        assert_eq!(result["id"].as_primitive::<Int32Type>().values(), &[1, 0]);
        let distances = result[DIST_COL].as_primitive::<Float32Type>().values();
        assert_eq!(distances[0], 0.0);
        assert!(distances[1] > 0.0);

        // Out-of-range uint8 query values fail cleanly instead of panicking
        let err = table
            .query()
            .nearest_to(&[0.0_f32, 0.0])?
            .add_query_vector(&[300.0_f32, 0.0])?
            .distance_type(DistanceType::Hamming)
            .limit(1)
            .execute()
            .await
            .err()
            .expect("out-of-range uint8 query vector should fail");
        assert!(
            matches!(err, Error::InvalidInput { .. } | Error::Lance { .. }),
            "expected clean error for out-of-range uint8 value, got {err:?}"
        );

        // Single query vector against the same binary multivector column continues to work
        let batches = table
            .query()
            .nearest_to(&[0.0_f32, 1.0])?
            .distance_type(DistanceType::Hamming)
            .limit(1)
            .execute()
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        let result = concat_batches(&batches[0].schema(), &batches)?;
        assert_eq!(result["id"].as_primitive::<Int32Type>().values(), &[1]);

        Ok(())
    }

    #[tokio::test]
    async fn test_any_query_canonicalized_borrows_builder_filters_and_clones_on_mutation()
    -> Result<()> {
        use arrow_schema::{Field, Schema};
        use datafusion_expr::{col, lit};

        let conn = crate::connect("memory://canonicalized_borrow_check")
            .execute()
            .await?;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("PartyAbbrev", DataType::Utf8, false),
            Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 4),
                false,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["D"])),
                Arc::new(fixed_size_list_array(vec![0.1, 0.2, 0.3, 0.4], 4)),
            ],
        )?;
        let table = conn.create_table("canonical_tbl", batch).execute().await?;

        // --- Cow::Borrowed cases ---
        let q1 = AnyQuery::Query(table.query().only_if("id > 0").into_request());
        assert!(matches!(q1.canonicalized()?, Cow::Borrowed(_)));

        let q2 = AnyQuery::Query(
            table
                .query()
                .only_if(r#""PartyAbbrev" = 'D'"#)
                .into_request(),
        );
        assert!(matches!(
            &q2.base().filter,
            Some(QueryFilter::Sql(s)) if s == "`PartyAbbrev` = 'D'"
        ));
        assert!(matches!(q2.canonicalized()?, Cow::Borrowed(_)));

        let q3 = AnyQuery::Query(table.query().only_if("id != 5").into_request());
        assert!(matches!(
            &q3.base().filter,
            Some(QueryFilter::Sql(s)) if s == "id <> 5"
        ));
        assert!(matches!(q3.canonicalized()?, Cow::Borrowed(_)));

        let q4 = AnyQuery::Query(
            table
                .query()
                .only_if("id > 0")
                .only_if("id < 100")
                .into_request(),
        );
        assert!(matches!(q4.canonicalized()?, Cow::Borrowed(_)));

        let vq1 = AnyQuery::VectorQuery(
            table
                .query()
                .only_if("id > 0")
                .nearest_to(&[0.1_f32; 4])?
                .into_request(),
        );
        assert!(matches!(vq1.canonicalized()?, Cow::Borrowed(_)));

        // Cloned QueryRequest / VectorQueryRequest retain shared Arc<str>.
        let q_cloned = q2.clone();
        assert!(matches!(q_cloned.canonicalized()?, Cow::Borrowed(_)));
        let vq_cloned = vq1.clone();
        assert!(matches!(vq_cloned.canonicalized()?, Cow::Borrowed(_)));

        // Standalone ordered_results(false) single-vector and FTS queries borrow cleanly.
        let standalone_vec = AnyQuery::VectorQuery(
            table
                .query()
                .only_if("id > 0")
                .ordered_results(false)
                .nearest_to(&[0.1_f32; 4])?
                .into_request(),
        );
        assert!(matches!(standalone_vec.canonicalized()?, Cow::Borrowed(_)));

        let standalone_fts = AnyQuery::Query(
            table
                .query()
                .only_if("id > 0")
                .full_text_search(FullTextSearchQuery::new("hello".into()))
                .ordered_results(false)
                .into_request(),
        );
        assert!(matches!(standalone_fts.canonicalized()?, Cow::Borrowed(_)));

        // --- Cow::Owned and error cases ---
        // 1. Raw QueryRequest construction.
        let raw = AnyQuery::Query(QueryRequest {
            filter: Some(QueryFilter::Sql(r#""PartyAbbrev" = 'D'"#.into())),
            ..Default::default()
        });
        let canon_raw = raw.canonicalized()?;
        assert!(matches!(canon_raw, Cow::Owned(_)));
        assert!(matches!(
            &canon_raw.base().filter,
            Some(QueryFilter::Sql(s)) if s == "`PartyAbbrev` = 'D'"
        ));

        // 2. Direct field overwrite after only_if.
        let mut overwritten = table.query().only_if("id > 0").into_request();
        overwritten.filter = Some(QueryFilter::Sql(r#""Other" = 1"#.into()));
        let overwritten = AnyQuery::Query(overwritten);
        let canon_overwritten = overwritten.canonicalized()?;
        assert!(matches!(canon_overwritten, Cow::Owned(_)));
        assert!(matches!(
            &canon_overwritten.base().filter,
            Some(QueryFilter::Sql(s)) if s == "`Other` = 1"
        ));

        // 3. In-place String mutation after only_if.
        let mut mutated = table.query().only_if("id > 0").into_request();
        if let Some(QueryFilter::Sql(s)) = &mut mutated.filter {
            s.push_str(r#" AND "Other" = 2"#);
        }
        let mutated = AnyQuery::Query(mutated);
        let canon_mutated = mutated.canonicalized()?;
        assert!(matches!(canon_mutated, Cow::Owned(_)));
        assert!(matches!(
            &canon_mutated.base().filter,
            Some(QueryFilter::Sql(s)) if s == "id > 0 AND `Other` = 2"
        ));

        // 4. Direct overwrite followed by add_sql_filter clears cache and canonicalizes both clauses.
        let mut overwritten_then_added = table.query().only_if("id > 0").into_request();
        overwritten_then_added.filter = Some(QueryFilter::Sql(r#""PartyAbbrev" = 'D'"#.into()));
        overwritten_then_added.add_sql_filter("id < 10");
        let overwritten_then_added = AnyQuery::Query(overwritten_then_added);
        let canon_overwritten_added = overwritten_then_added.canonicalized()?;
        assert!(matches!(canon_overwritten_added, Cow::Owned(_)));
        assert!(matches!(
            &canon_overwritten_added.base().filter,
            Some(QueryFilter::Sql(s)) if s == "(`PartyAbbrev` = 'D') AND (id < 10)"
        ));

        // 5. Mixed only_if + only_if_expr.
        let mixed_expr = col("id").lt(lit(10i32));
        let mixed = AnyQuery::Query(
            table
                .query()
                .only_if("id > 0")
                .only_if_expr(mixed_expr.clone())
                .into_request(),
        );
        let canon_mixed = mixed.canonicalized()?;
        assert!(matches!(canon_mixed, Cow::Owned(_)));
        let expected_mixed = crate::expr::canonicalize_sql_predicate(&format!(
            "(id > 0) AND ({})",
            crate::expr::expr_to_sql_string(&mixed_expr)?
        ))?;
        assert!(matches!(
            &canon_mixed.base().filter,
            Some(QueryFilter::Sql(s)) if s == &expected_mixed
        ));

        // 6. Chained lhs with `--` comment preserves exact InvalidInput error on canonicalized().
        // 6. Chained lhs with `--` comment terminates the comment before `)` so
        // it cannot swallow the closing parenthesis or corrupt a multiline rhs,
        // while still clearing the canonicalization cache (Cow::Owned).
        let lhs_comment = AnyQuery::Query(
            table
                .query()
                .only_if("id = 1 -- comment")
                .only_if("name = 'a\nb'")
                .into_request(),
        );
        let canon_lhs_comment = lhs_comment.canonicalized()?;
        assert!(matches!(canon_lhs_comment, Cow::Owned(_)));
        assert!(matches!(
            &canon_lhs_comment.base().filter,
            Some(QueryFilter::Sql(s)) if s == "(id = 1 -- comment\n) AND (name = 'a\nb')"
        ));

        // 7. Chained rhs with `--` comment terminates the comment before `)`,
        // clears cache, and returns Cow::Owned.
        let rhs_comment = AnyQuery::Query(
            table
                .query()
                .only_if("id > 0")
                .only_if("id < 10 -- comment")
                .into_request(),
        );
        let canon_rhs_comment = rhs_comment.canonicalized()?;
        assert!(matches!(canon_rhs_comment, Cow::Owned(_)));
        assert!(matches!(
            &canon_rhs_comment.base().filter,
            Some(QueryFilter::Sql(s)) if s == "(id > 0) AND (id < 10 -- comment\n)"
        ));

        // 8. Chained invalid filter followed by valid filter preserves check_filter().is_err()
        // and leaves canonicalized_sql cleared (Cow::Owned).
        let chained_err = AnyQuery::Query(
            table
                .query()
                .only_if("id > 0")
                .only_if(r#""unterminated"#)
                .only_if("id < 10")
                .into_request(),
        );
        assert!(chained_err.base().check_filter().is_err());
        let canon_chained_err = chained_err.canonicalized()?;
        assert!(matches!(canon_chained_err, Cow::Owned(_)));
        assert!(canon_chained_err.base().check_filter().is_err());

        // 9. Non-standalone ordered_results(false) returns Cow::Owned with ordered_results == true.
        let plain_unordered = AnyQuery::Query(
            table
                .query()
                .only_if("id > 0")
                .ordered_results(false)
                .into_request(),
        );
        let canon_plain = plain_unordered.canonicalized()?;
        assert!(matches!(canon_plain, Cow::Owned(_)));
        assert!(canon_plain.base().ordered_results);

        let multi_vec_unordered = AnyQuery::VectorQuery(
            table
                .query()
                .only_if("id > 0")
                .ordered_results(false)
                .nearest_to(&[0.1_f32; 4])?
                .add_query_vector(&[0.2_f32; 4])?
                .into_request(),
        );
        let canon_multi = multi_vec_unordered.canonicalized()?;
        assert!(matches!(canon_multi, Cow::Owned(_)));
        assert!(canon_multi.base().ordered_results);

        let offset_unordered = AnyQuery::VectorQuery(
            table
                .query()
                .only_if("id > 0")
                .ordered_results(false)
                .offset(1)
                .nearest_to(&[0.1_f32; 4])?
                .into_request(),
        );
        let canon_offset = offset_unordered.canonicalized()?;
        assert!(matches!(canon_offset, Cow::Owned(_)));
        assert!(canon_offset.base().ordered_results);

        Ok(())
    }

    fn find_filtered_read_exec(
        plan: &Arc<dyn ExecutionPlan>,
    ) -> Option<&lance::io::exec::filtered_read::FilteredReadExec> {
        if let Some(filtered) = (plan.as_ref() as &dyn std::any::Any)
            .downcast_ref::<lance::io::exec::filtered_read::FilteredReadExec>()
        {
            return Some(filtered);
        }
        for child in plan.children() {
            if let Some(filtered) = find_filtered_read_exec(child) {
                return Some(filtered);
            }
        }
        None
    }

    #[tokio::test]
    async fn test_scan_memory_options_propagated_individually() {
        use crate::connect;
        use arrow_schema::{DataType, Field, Schema};
        use lance::io::exec::filtered_read::FilteredReadThreadingMode;

        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1, 2, 3]))]).unwrap();
        let table = conn
            .create_table("scan_memory_indiv", batch)
            .execute()
            .await
            .unwrap();

        // Default leaves all explicit memory bounds unset.
        let default_plan = table
            .query()
            .create_plan(QueryExecutionOptions::default())
            .await
            .unwrap();
        let default_read = find_filtered_read_exec(&default_plan).expect("FilteredReadExec");
        assert_eq!(default_read.options().io_buffer_size_bytes, None);
        assert_eq!(default_read.options().fragment_readahead, None);
        assert_eq!(
            default_read
                .options()
                .file_reader_options
                .as_ref()
                .and_then(|o| o.batch_size_bytes),
            None
        );

        // 1. io_buffer_size alone
        let opts = QueryExecutionOptions {
            io_buffer_size: Some(4 * 1024 * 1024),
            ..Default::default()
        };
        let plan = table.query().create_plan(opts).await.unwrap();
        let read = find_filtered_read_exec(&plan).expect("FilteredReadExec");
        assert_eq!(read.options().io_buffer_size_bytes, Some(4 * 1024 * 1024));
        assert_eq!(read.options().fragment_readahead, None);

        // 2. batch_readahead alone
        let opts = QueryExecutionOptions {
            batch_readahead: Some(3),
            ..Default::default()
        };
        let plan = table.query().create_plan(opts).await.unwrap();
        let read = find_filtered_read_exec(&plan).expect("FilteredReadExec");
        assert_eq!(
            read.options().threading_mode,
            FilteredReadThreadingMode::OnePartitionMultipleThreads(3)
        );
        assert_eq!(read.options().io_buffer_size_bytes, None);

        // 3. fragment_readahead alone
        let opts = QueryExecutionOptions {
            fragment_readahead: Some(2),
            ..Default::default()
        };
        let plan = table.query().create_plan(opts).await.unwrap();
        let read = find_filtered_read_exec(&plan).expect("FilteredReadExec");
        assert_eq!(read.options().fragment_readahead, Some(2));
        assert_eq!(read.options().io_buffer_size_bytes, None);

        // 4. batch_size_bytes alone
        let opts = QueryExecutionOptions {
            batch_size_bytes: Some(16 * 1024),
            ..Default::default()
        };
        let plan = table.query().create_plan(opts).await.unwrap();
        let read = find_filtered_read_exec(&plan).expect("FilteredReadExec");
        assert_eq!(
            read.options()
                .file_reader_options
                .as_ref()
                .and_then(|o| o.batch_size_bytes),
            Some(16 * 1024)
        );
    }

    #[tokio::test]
    async fn test_scan_memory_options_reject_zero() {
        use crate::connect;
        use arrow_schema::{DataType, Field, Schema};

        let conn = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1, 2]))]).unwrap();
        let table = conn
            .create_table("scan_memory_zero", batch)
            .execute()
            .await
            .unwrap();

        let cases = [
            (
                "io_buffer_size",
                QueryExecutionOptions {
                    io_buffer_size: Some(0),
                    ..Default::default()
                },
            ),
            (
                "batch_readahead",
                QueryExecutionOptions {
                    batch_readahead: Some(0),
                    ..Default::default()
                },
            ),
            (
                "fragment_readahead",
                QueryExecutionOptions {
                    fragment_readahead: Some(0),
                    ..Default::default()
                },
            ),
            (
                "batch_size_bytes",
                QueryExecutionOptions {
                    batch_size_bytes: Some(0),
                    ..Default::default()
                },
            ),
        ];

        for (name, opts) in cases {
            let err = table
                .query()
                .create_plan(opts.clone())
                .await
                .expect_err("zero must be rejected by create_plan");
            assert!(
                matches!(&err, Error::InvalidInput { message } if message.contains(name)),
                "unexpected create_plan error for {name}: {err}"
            );

            let err = table
                .query()
                .execute_with_options(opts.clone())
                .await
                .err()
                .expect("zero must be rejected by execute_with_options");
            assert!(
                matches!(&err, Error::InvalidInput { message } if message.contains(name)),
                "unexpected execute error for {name}: {err}"
            );

            let err = table
                .query()
                .explain_plan_with_options(false, opts.clone())
                .await
                .expect_err("zero must be rejected by explain_plan_with_options");
            assert!(
                matches!(&err, Error::InvalidInput { message } if message.contains(name)),
                "unexpected explain error for {name}: {err}"
            );

            let err = table
                .query()
                .analyze_plan_with_options(opts)
                .await
                .expect_err("zero must be rejected by analyze_plan_with_options");
            assert!(
                matches!(&err, Error::InvalidInput { message } if message.contains(name)),
                "unexpected analyze error for {name}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn test_scan_memory_options_rejected_on_rte_and_allowed_with_use_rte_false() {
        use crate::connect;
        use crate::table::RTEWriteSpec;
        use arrow_schema::{DataType, Field, Schema};

        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![10, 20]))]).unwrap();
        let table = conn
            .create_table("scan_memory_rte", batch)
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        let opts = QueryExecutionOptions {
            batch_readahead: Some(2),
            ..Default::default()
        };

        // Auto-routed RTE (use_rte = None) rejects explicit scan memory bounds.
        let err = table
            .query()
            .execute_with_options(opts.clone())
            .await
            .err()
            .expect("auto-routed RTE must reject scan memory bounds");
        assert!(
            matches!(&err, Error::NotSupported { message } if message.contains("use_rte(false)")),
            "unexpected error: {err}"
        );

        // Explicit use_rte(true) also rejects.
        let err = table
            .query()
            .use_rte(true)
            .execute_with_options(opts.clone())
            .await
            .err()
            .expect("explicit use_rte(true) must reject scan memory bounds");
        assert!(
            matches!(&err, Error::NotSupported { message } if message.contains("use_rte(false)")),
            "unexpected error: {err}"
        );

        // Opting into base-table scan with use_rte(false) succeeds.
        let batches = table
            .query()
            .use_rte(false)
            .execute_with_options(opts)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_i32(&batches), vec![10, 20]);
    }

    #[tokio::test]
    async fn test_scan_memory_options_with_namespace_pushdown_runs_locally() {
        use crate::connect;
        use arrow_schema::{DataType, Field, Schema};

        let conn = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1, 2, 3]))]).unwrap();
        let table = conn
            .create_table("scan_memory_namespace", batch)
            .execute()
            .await
            .unwrap();

        let namespace_client = Arc::new(CountingNamespaceClient::default());
        let mut native_table = table.as_native().unwrap().clone();
        native_table.namespace_client = Some(namespace_client.clone());
        native_table
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);

        let query = AnyQuery::Query(QueryRequest {
            select: Select::columns(&["id"]),
            ..Default::default()
        });
        let opts = QueryExecutionOptions {
            io_buffer_size: Some(2 * 1024 * 1024),
            ..Default::default()
        };

        let batches = execute_query(&native_table, &query, opts)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_i32(&batches), vec![1, 2, 3]);
        assert_eq!(namespace_client.query_table_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_scan_memory_options_propagated_to_subquery_filter_eligibility() {
        use crate::connect;
        use arrow_schema::{DataType, Field, Schema};
        use lance::io::exec::filtered_read::FilteredReadThreadingMode;

        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let main_batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3, 4]))],
        )
        .unwrap();
        let ref_batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![2, 4]))]).unwrap();
        let main_tbl = conn
            .create_table("subquery_main", main_batch)
            .execute()
            .await
            .unwrap();
        conn.create_table("subquery_ref", ref_batch)
            .execute()
            .await
            .unwrap();

        let opts = QueryExecutionOptions {
            io_buffer_size: Some(2 * 1024 * 1024),
            batch_readahead: Some(2),
            fragment_readahead: Some(1),
            batch_size_bytes: Some(4096),
            ..Default::default()
        };

        // Verify the eligibility plan propagates all 4 options into BOTH the
        // current-table scan and the referenced-table scan.
        let req = main_tbl
            .query()
            .only_if("id IN (SELECT id FROM subquery_ref)")
            .into_request();
        let predicate = subquery_filter::predicate(req.filter.as_ref()).expect("subquery");
        let native = main_tbl.as_native().unwrap();
        let ds = native.dataset.get().await.unwrap();
        let prepared = PreparedSubquery::try_new(native, ds, &req, predicate, false, &opts)
            .await
            .unwrap();
        fn collect_filtered_reads<'a>(
            plan: &'a Arc<dyn ExecutionPlan>,
            out: &mut Vec<&'a lance::io::exec::filtered_read::FilteredReadExec>,
        ) {
            if let Some(filtered) = (plan.as_ref() as &dyn std::any::Any)
                .downcast_ref::<lance::io::exec::filtered_read::FilteredReadExec>(
            ) {
                out.push(filtered);
            }
            for child in plan.children() {
                collect_filtered_reads(child, out);
            }
        }
        let mut reads = Vec::new();
        collect_filtered_reads(prepared.plan(), &mut reads);
        assert!(
            reads.len() >= 2,
            "expected at least 2 FilteredReadExec nodes (main + ref), got {}",
            reads.len()
        );
        for read in reads {
            assert_eq!(read.options().io_buffer_size_bytes, Some(2 * 1024 * 1024));
            assert_eq!(
                read.options().threading_mode,
                FilteredReadThreadingMode::OnePartitionMultipleThreads(2)
            );
            assert_eq!(read.options().fragment_readahead, Some(1));
            assert_eq!(
                read.options()
                    .file_reader_options
                    .as_ref()
                    .and_then(|o| o.batch_size_bytes),
                Some(4096)
            );
        }

        let batches = main_tbl
            .query()
            .only_if("id IN (SELECT id FROM subquery_ref)")
            .execute_with_options(opts)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_i32(&batches), vec![2, 4]);
    }

    #[tokio::test]
    async fn test_scan_memory_options_v1_multifragment_eof_and_v20_safe_degradation() {
        use crate::connect;
        use crate::database::listing::{ListingDatabaseOptions, NewTableConfig};
        use arrow_schema::{DataType, Field, Schema};
        use lance_file::version::LanceFileVersion;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let mk_batch = |vals: Vec<i32>| {
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vals))]).unwrap()
        };

        // V1 (Legacy) multi-fragment scan with fragment_readahead=1 must complete to EOF.
        let v1_dir = tempfile::tempdir().unwrap();
        let v1_conn = connect(v1_dir.path().to_str().unwrap())
            .database_options(&ListingDatabaseOptions {
                new_table_config: NewTableConfig {
                    data_storage_version: Some(LanceFileVersion::Legacy),
                    ..Default::default()
                },
                ..Default::default()
            })
            .execute()
            .await
            .unwrap();
        let v1_tbl = v1_conn
            .create_table("v1_multifrag", mk_batch(vec![1, 2]))
            .execute()
            .await
            .unwrap();
        v1_tbl.add(mk_batch(vec![3, 4])).execute().await.unwrap();

        let v1_opts = QueryExecutionOptions {
            io_buffer_size: Some(1024 * 1024),
            batch_readahead: Some(1),
            fragment_readahead: Some(1),
            ..Default::default()
        };
        let batches = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            v1_tbl
                .query()
                .scan_in_order(false)
                .execute_with_options(v1_opts)
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
        })
        .await
        .expect("V1 multi-fragment scan must reach EOF without hanging");
        let mut ids = collect_i32(&batches);
        ids.sort();
        assert_eq!(ids, vec![1, 2, 3, 4]);

        // V2.0 table with batch_size_bytes degrades safely without error.
        let v20_dir = tempfile::tempdir().unwrap();
        let v20_conn = connect(v20_dir.path().to_str().unwrap())
            .database_options(&ListingDatabaseOptions {
                new_table_config: NewTableConfig {
                    data_storage_version: Some(LanceFileVersion::V2_0),
                    ..Default::default()
                },
                ..Default::default()
            })
            .execute()
            .await
            .unwrap();
        let v20_tbl = v20_conn
            .create_table("v20_table", mk_batch(vec![10, 20, 30]))
            .execute()
            .await
            .unwrap();
        let v20_opts = QueryExecutionOptions {
            io_buffer_size: Some(1024 * 1024),
            batch_readahead: Some(1),
            fragment_readahead: Some(1),
            batch_size_bytes: Some(4096),
            ..Default::default()
        };
        let batches = v20_tbl
            .query()
            .execute_with_options(v20_opts)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_i32(&batches), vec![10, 20, 30]);
    }

    #[tokio::test]
    async fn test_scan_memory_options_subquery_preserves_nested_blob_v2_metadata() {
        use crate::connect;
        use crate::database::listing::{ListingDatabaseOptions, NewTableConfig};
        use arrow_array::StructArray;
        use arrow_schema::{DataType, Field, Fields, Schema};
        use lance::blob::BlobArrayBuilder;
        use lance_file::version::LanceFileVersion;

        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .database_options(&ListingDatabaseOptions {
                new_table_config: NewTableConfig {
                    data_storage_version: Some(LanceFileVersion::V2_2),
                    ..Default::default()
                },
                ..Default::default()
            })
            .execute()
            .await
            .unwrap();

        let mut payload_field = lance::blob::blob_field("payload", true);
        let mut meta = payload_field.metadata().clone();
        meta.insert("fixture".to_string(), "nested-blob".to_string());
        payload_field = payload_field.with_metadata(meta);

        let mut builder = BlobArrayBuilder::new(2);
        builder.push_bytes(b"hello").unwrap();
        builder.push_bytes(b"world").unwrap();
        let blobs = builder.finish().unwrap();

        let nested_fields = Fields::from(vec![payload_field.clone()]);
        let nested_array = StructArray::new(nested_fields.clone(), vec![blobs], None);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("nested", DataType::Struct(nested_fields), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(nested_array),
            ],
        )
        .unwrap();
        let table = conn.create_table("docs", batch).execute().await.unwrap();

        let filter = "id IN (SELECT id FROM docs WHERE arrow_metadata(nested['payload'], 'fixture') = 'nested-blob')";
        let default_batches = table
            .query()
            .only_if(filter)
            .select(Select::columns(&["id"]))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let bounded_opts = QueryExecutionOptions {
            io_buffer_size: Some(2 * 1024 * 1024),
            batch_readahead: Some(1),
            fragment_readahead: Some(1),
            batch_size_bytes: Some(4096),
            ..Default::default()
        };
        let bounded_batches = table
            .query()
            .only_if(filter)
            .select(Select::columns(&["id"]))
            .execute_with_options(bounded_opts)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let mut default_ids = collect_i32(&default_batches);
        let mut bounded_ids = collect_i32(&bounded_batches);
        default_ids.sort();
        bounded_ids.sort();
        assert_eq!(default_ids, vec![1, 2]);
        assert_eq!(bounded_ids, default_ids);
    }

    #[tokio::test]
    async fn test_scan_memory_options_oversized_single_row_forward_progress() {
        use crate::connect;
        use arrow_array::LargeBinaryArray;
        use arrow_schema::{DataType, Field, Schema};

        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("payload", DataType::LargeBinary, false),
        ]));
        let small = vec![b's'; 128];
        let oversized = vec![b'L'; 256 * 1024]; // 8x larger than 32 KiB target
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(LargeBinaryArray::from_vec(vec![
                    small.as_slice(),
                    oversized.as_slice(),
                    small.as_slice(),
                ])),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("oversized_row", batch)
            .execute()
            .await
            .unwrap();

        let opts = QueryExecutionOptions {
            io_buffer_size: Some(1024 * 1024),
            batch_readahead: Some(1),
            fragment_readahead: Some(1),
            batch_size_bytes: Some(32 * 1024),
            ..Default::default()
        };
        let batches = table
            .query()
            .scan_in_order(true)
            .execute_with_options(opts)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_i32(&batches), vec![1, 2, 3]);
        let mut payload_lens = Vec::new();
        for b in &batches {
            let col = b
                .column_by_name("payload")
                .unwrap()
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap();
            for i in 0..col.len() {
                payload_lens.push(col.value(i).len());
            }
        }
        assert_eq!(payload_lens, vec![128, 256 * 1024, 128]);
    }

    #[tokio::test]
    async fn test_direct_vector_query_request_rejects_null_elements() {
        use crate::connect;

        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
                false,
            ),
        ]));
        let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
            vec![
                Some(vec![Some(1.0_f32), Some(0.0)]),
                Some(vec![Some(1.0_f32), Some(10.0)]),
            ],
            2,
        );
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![1, 2])), Arc::new(vectors)],
        )
        .unwrap();
        let table = conn
            .create_table("null_vec_guard", batch)
            .execute()
            .await
            .unwrap();

        let valid: Arc<dyn arrow_array::Array> = Arc::new(Float32Array::from(vec![1.0_f32, 10.0]));
        let with_null: Arc<dyn arrow_array::Array> =
            Arc::new(Float32Array::from(vec![Some(1.0_f32), None]));

        // Guard batch multi-vector planning even when VectorQueryRequest is constructed directly.
        let req = VectorQueryRequest {
            query_vector: vec![valid, with_null.clone()],
            ..Default::default()
        };
        let err = table
            .base_table()
            .create_plan(
                &AnyQuery::VectorQuery(req),
                QueryExecutionOptions::default(),
            )
            .await
            .expect_err("expected null element in batch VectorQueryRequest to fail");
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.contains("null")),
            "expected InvalidInput mentioning null, got {err:?}"
        );

        // Guard RTE early-return path too when VectorQueryRequest is constructed directly.
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table
            .enable_rte(crate::table::RTEWriteSpec::unsharded())
            .await
            .unwrap();
        let rte_req = VectorQueryRequest {
            query_vector: vec![with_null.clone()],
            ..Default::default()
        };
        let err = table
            .base_table()
            .create_plan(
                &AnyQuery::VectorQuery(rte_req),
                QueryExecutionOptions::default(),
            )
            .await
            .expect_err("expected null element in RTE VectorQueryRequest to fail");
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.contains("null")),
            "expected InvalidInput mentioning null on RTE path, got {err:?}"
        );

        // Guard namespace pushdown vector conversion for both Float32Array and FixedSizeListArray.
        let err = array_to_f32_vec(&with_null).expect_err("expected null Float32Array to fail");
        assert!(matches!(err, Error::InvalidInput { ref message } if message.contains("null")));

        let fsl_with_null: Arc<dyn arrow_array::Array> = Arc::new(
            FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                vec![Some(vec![Some(1.0_f32), None])],
                2,
            ),
        );
        let err = array_to_f32_vec(&fsl_with_null)
            .expect_err("expected null FixedSizeListArray element to fail");
        assert!(matches!(err, Error::InvalidInput { ref message } if message.contains("null")));
    }

    #[derive(Debug)]
    struct DelayedBatchNamespaceClient {
        payload: bytes::Bytes,
        delay: Option<std::time::Duration>,
        query_table_calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl LanceNamespace for DelayedBatchNamespaceClient {
        fn namespace_id(&self) -> String {
            "delayed-batch".to_string()
        }

        async fn query_table(&self, _request: NsQueryTableRequest) -> lance::Result<bytes::Bytes> {
            self.query_table_calls.fetch_add(1, Ordering::SeqCst);
            if let Some(delay) = self.delay {
                tokio::time::sleep(delay).await;
            }
            Ok(self.payload.clone())
        }
    }

    fn ipc_stream_bytes(batch: &RecordBatch) -> bytes::Bytes {
        let mut buf = Vec::new();
        {
            let mut writer =
                arrow_ipc::writer::StreamWriter::try_new(&mut buf, batch.schema_ref()).unwrap();
            writer.write(batch).unwrap();
            writer.finish().unwrap();
        }
        bytes::Bytes::from(buf)
    }

    #[tokio::test]
    async fn test_execute_namespace_query_honors_max_batch_length() {
        let db = crate::connect("memory://").execute().await.unwrap();
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])) as ArrayRef,
        )])
        .unwrap();
        let payload = ipc_stream_bytes(&batch);
        let table = db
            .create_table("ns_max_batch_length", batch)
            .execute()
            .await
            .unwrap();
        let client = Arc::new(DelayedBatchNamespaceClient {
            payload,
            delay: None,
            query_table_calls: AtomicUsize::new(0),
        });
        let mut native_table = table.as_native().unwrap().clone();
        native_table.namespace_client = Some(client.clone());
        native_table
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);

        let options = QueryExecutionOptions {
            max_batch_length: 2,
            ..Default::default()
        };
        let stream = execute_query(
            &native_table,
            &AnyQuery::Query(QueryRequest::default()),
            options,
        )
        .await
        .unwrap();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        let row_counts: Vec<usize> = batches.iter().map(|b| b.num_rows()).collect();
        assert_eq!(row_counts, vec![2, 2, 1]);
        assert_eq!(client.query_table_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_execute_namespace_query_honors_timeout() {
        let db = crate::connect("memory://").execute().await.unwrap();
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
        )])
        .unwrap();
        let payload = ipc_stream_bytes(&batch);
        let table = db
            .create_table("ns_timeout", batch)
            .execute()
            .await
            .unwrap();

        let client = Arc::new(DelayedBatchNamespaceClient {
            payload: payload.clone(),
            delay: Some(std::time::Duration::from_millis(250)),
            query_table_calls: AtomicUsize::new(0),
        });
        let mut native_table = table.as_native().unwrap().clone();
        native_table.namespace_client = Some(client.clone());
        native_table
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);

        // Zero timeout must fail immediately without issuing a namespace RPC.
        let zero_opts = QueryExecutionOptions {
            timeout: Some(std::time::Duration::ZERO),
            ..Default::default()
        };
        let Err(err) = execute_query(
            &native_table,
            &AnyQuery::Query(QueryRequest::default()),
            zero_opts,
        )
        .await
        else {
            panic!("expected zero timeout to fail");
        };
        assert!(
            matches!(err, Error::Timeout { .. }),
            "expected Error::Timeout for zero timeout, got {err:?}"
        );
        assert_eq!(client.query_table_calls.load(Ordering::SeqCst), 0);

        // Short timeout must abort a slow namespace query_table call.
        let short_opts = QueryExecutionOptions {
            timeout: Some(std::time::Duration::from_millis(30)),
            ..Default::default()
        };
        let Err(err) = execute_query(
            &native_table,
            &AnyQuery::Query(QueryRequest::default()),
            short_opts,
        )
        .await
        else {
            panic!("expected short timeout to abort slow namespace query");
        };
        assert!(
            matches!(err, Error::Timeout { .. }),
            "expected Error::Timeout for slow namespace query, got {err:?}"
        );
        assert_eq!(client.query_table_calls.load(Ordering::SeqCst), 1);

        // Duration::MAX must not overflow or panic.
        let fast_client = Arc::new(DelayedBatchNamespaceClient {
            payload,
            delay: None,
            query_table_calls: AtomicUsize::new(0),
        });
        native_table.namespace_client = Some(fast_client.clone());
        let max_opts = QueryExecutionOptions {
            timeout: Some(std::time::Duration::MAX),
            ..Default::default()
        };
        let batches = execute_query(
            &native_table,
            &AnyQuery::Query(QueryRequest::default()),
            max_opts,
        )
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 2);
        assert_eq!(fast_client.query_table_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn paginated_query_duration_max_timeout_does_not_panic() {
        let dir = tempfile::tempdir().unwrap();
        let db = crate::connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1, 2, 3]))]).unwrap();
        let table = db.create_table("items", batch).execute().await.unwrap();

        let options = QueryExecutionOptions {
            timeout: Some(std::time::Duration::MAX),
            ..Default::default()
        };

        let mut result = table
            .query()
            .paginate(2)
            .execute_with_metadata(options, crate::query::MetadataRequest::default())
            .await
            .unwrap();
        let mut total_rows = 0;
        while let Some(batch) = result.try_next().await.unwrap() {
            total_rows += batch.num_rows();
        }
        assert_eq!(total_rows, 2);
        assert!(result.metadata().unwrap().next_page_token.is_some());
    }

    #[tokio::test]
    async fn test_hybrid_with_explicit_reranker_pushes_down_both_legs() {
        use crate::index::Index;
        use crate::index::scalar::FullTextSearchQuery;
        use crate::query::{ExecutableQuery, QueryBase};
        use crate::rerankers::rrf::RRFReranker;
        use arrow_array::{FixedSizeListArray, Int32Array, StringArray, types::Float32Type};
        use arrow_schema::{DataType, Field, Schema};
        use lance_namespace_impls::DirectoryNamespaceBuilder;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct CountingDirectoryNamespace {
            inner: Arc<dyn LanceNamespace>,
            calls: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl LanceNamespace for CountingDirectoryNamespace {
            fn namespace_id(&self) -> String {
                self.inner.namespace_id()
            }

            async fn query_table(
                &self,
                request: NsQueryTableRequest,
            ) -> lance::Result<bytes::Bytes> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                self.inner.query_table(request).await
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = crate::connect(uri).execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("text", DataType::Utf8, false),
            Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
                false,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["hello world", "goodbye world"])),
                Arc::new(
                    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                        vec![
                            Some(vec![Some(1.0_f32), Some(0.0)]),
                            Some(vec![Some(0.0_f32), Some(1.0)]),
                        ],
                        2,
                    ),
                ),
            ],
        )
        .unwrap();
        let tbl = db.create_table("items", batch).execute().await.unwrap();
        tbl.create_index(&["text"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();

        let dir_ns: Arc<dyn LanceNamespace> =
            Arc::new(DirectoryNamespaceBuilder::new(uri).build().await.unwrap());
        let counting_ns = Arc::new(CountingDirectoryNamespace {
            inner: dir_ns,
            calls: AtomicUsize::new(0),
        });
        let mut native = tbl.as_native().unwrap().clone();
        native.namespace_client = Some(counting_ns.clone());
        native
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);
        let push_tbl = crate::Table::from(Arc::new(native) as Arc<dyn crate::table::BaseTable>);

        let batches = push_tbl
            .query()
            .nearest_to(&[1.0_f32, 0.0])
            .unwrap()
            .full_text_search(FullTextSearchQuery::new("hello".to_string()))
            .rerank(Arc::new(RRFReranker::default()))
            .limit(2)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(!batches.is_empty());
        assert_eq!(counting_ns.calls.load(Ordering::SeqCst), 2);
    }
    #[tokio::test]
    async fn test_count_rows_via_namespace_projects_no_payload_columns() {
        use arrow_array::{BinaryArray, Int32Array};
        use arrow_schema::{DataType, Field, Schema};
        use lance_namespace_impls::DirectoryNamespaceBuilder;
        use std::sync::Mutex;

        #[derive(Debug)]
        struct RecordingNamespace {
            inner: Arc<dyn LanceNamespace>,
            requests: Mutex<Vec<NsQueryTableRequest>>,
            response_sizes: Mutex<Vec<usize>>,
        }

        #[async_trait::async_trait]
        impl LanceNamespace for RecordingNamespace {
            fn namespace_id(&self) -> String {
                self.inner.namespace_id()
            }

            async fn count_table_rows(&self, request: CountTableRowsRequest) -> lance::Result<i64> {
                self.inner.count_table_rows(request).await
            }

            async fn query_table(
                &self,
                request: NsQueryTableRequest,
            ) -> lance::Result<bytes::Bytes> {
                self.requests.lock().unwrap().push(request.clone());
                let data = self.inner.query_table(request).await?;
                self.response_sizes.lock().unwrap().push(data.len());
                Ok(data)
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = crate::connect(uri).execute().await.unwrap();
        let payloads: Vec<Vec<u8>> = (0..16u8).map(|i| vec![i; 1024 * 1024]).collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("payload", DataType::Binary, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from((0..16).collect::<Vec<_>>())),
                Arc::new(BinaryArray::from_iter_values(
                    payloads.iter().map(|p| p.as_slice()),
                )),
            ],
        )
        .unwrap();
        let tbl = db.create_table("items", batch).execute().await.unwrap();

        let dir_ns: Arc<dyn LanceNamespace> =
            Arc::new(DirectoryNamespaceBuilder::new(uri).build().await.unwrap());
        let recording = Arc::new(RecordingNamespace {
            inner: dir_ns,
            requests: Mutex::new(Vec::new()),
            response_sizes: Mutex::new(Vec::new()),
        });
        let mut native = tbl.as_native().unwrap().clone();
        native.namespace_client = Some(recording.clone());
        native
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);

        let count = count_rows_via_namespace(&native, None).await.unwrap();
        assert_eq!(count, Some(16));
        let filtered = count_rows_via_namespace(&native, Some("id >= 8"))
            .await
            .unwrap();
        assert_eq!(filtered, Some(8));

        // DirectoryNamespace implements the scalar count, so no
        // QueryTable request (and no payload bytes) cross the wire.
        assert!(
            recording.requests.lock().unwrap().is_empty(),
            "scalar count must not fall back to QueryTable"
        );
        assert!(recording.response_sizes.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_count_rows_with_options_uses_namespace_count_unless_skipping_indexes() {
        use crate::table::CountRowsOptions;
        use arrow_array::Int32Array;
        use arrow_schema::{DataType, Field, Schema};
        use lance_namespace_impls::DirectoryNamespaceBuilder;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct CountingNamespace {
            inner: Arc<dyn LanceNamespace>,
            counts: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl LanceNamespace for CountingNamespace {
            fn namespace_id(&self) -> String {
                self.inner.namespace_id()
            }

            async fn count_table_rows(&self, request: CountTableRowsRequest) -> lance::Result<i64> {
                self.counts.fetch_add(1, Ordering::SeqCst);
                self.inner.count_table_rows(request).await
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = crate::connect(uri).execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from((0..16).collect::<Vec<_>>()))],
        )
        .unwrap();
        let tbl = db.create_table("items", batch).execute().await.unwrap();
        tbl.create_index(&["id"], crate::index::Index::BTree(Default::default()))
            .name("id_idx".to_string())
            .execute()
            .await
            .unwrap();

        let dir_ns: Arc<dyn LanceNamespace> =
            Arc::new(DirectoryNamespaceBuilder::new(uri).build().await.unwrap());
        let counting = Arc::new(CountingNamespace {
            inner: dir_ns,
            counts: AtomicUsize::new(0),
        });
        let mut native = tbl.as_native().unwrap().clone();
        native.namespace_client = Some(counting.clone());
        native
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);
        let push_tbl = crate::Table::from(Arc::new(native) as Arc<dyn crate::table::BaseTable>);

        for (options, server_counts) in [
            (CountRowsOptions::new(), 1),
            (CountRowsOptions::new().use_scalar_index(true), 1),
            (CountRowsOptions::new().use_scalar_index(false), 0),
            (
                CountRowsOptions::new().ignored_scalar_indices(["id_idx"]),
                0,
            ),
        ] {
            counting.counts.store(0, Ordering::SeqCst);
            let count = push_tbl
                .count_rows_with_options(Some("id >= 8".to_string()), options.clone())
                .await
                .unwrap();
            assert_eq!(count, 8, "{options:?}");
            assert_eq!(
                counting.counts.load(Ordering::SeqCst),
                server_counts,
                "{options:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_count_rows_falls_back_to_cheapest_column_without_scalar_count() {
        use arrow_array::{BinaryArray, Int32Array};
        use arrow_schema::{DataType, Field, Schema};
        use lance_namespace_impls::DirectoryNamespaceBuilder;
        use std::sync::Mutex;

        // Delegates query_table but leaves count_table_rows at the
        // trait default (NotSupported), exercising the fallback.
        #[derive(Debug)]
        struct QueryOnlyNamespace {
            inner: Arc<dyn LanceNamespace>,
            requests: Mutex<Vec<NsQueryTableRequest>>,
            response_sizes: Mutex<Vec<usize>>,
        }

        #[async_trait::async_trait]
        impl LanceNamespace for QueryOnlyNamespace {
            fn namespace_id(&self) -> String {
                self.inner.namespace_id()
            }

            async fn query_table(
                &self,
                request: NsQueryTableRequest,
            ) -> lance::Result<bytes::Bytes> {
                self.requests.lock().unwrap().push(request.clone());
                let data = self.inner.query_table(request).await?;
                self.response_sizes.lock().unwrap().push(data.len());
                Ok(data)
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = crate::connect(uri).execute().await.unwrap();
        let payloads: Vec<Vec<u8>> = (0..16u8).map(|i| vec![i; 1024 * 1024]).collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("payload", DataType::Binary, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from((0..16).collect::<Vec<_>>())),
                Arc::new(BinaryArray::from_iter_values(
                    payloads.iter().map(|p| p.as_slice()),
                )),
            ],
        )
        .unwrap();
        let tbl = db.create_table("items", batch).execute().await.unwrap();

        let dir_ns: Arc<dyn LanceNamespace> =
            Arc::new(DirectoryNamespaceBuilder::new(uri).build().await.unwrap());
        let recording = Arc::new(QueryOnlyNamespace {
            inner: dir_ns,
            requests: Mutex::new(Vec::new()),
            response_sizes: Mutex::new(Vec::new()),
        });
        let mut native = tbl.as_native().unwrap().clone();
        native.namespace_client = Some(recording.clone());
        native
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);

        let count = count_rows_via_namespace(&native, None).await.unwrap();
        assert_eq!(count, Some(16));

        let requests = recording.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let columns = requests[0]
            .columns
            .as_ref()
            .and_then(|c| c.column_names.as_ref())
            .expect("fallback count carries an explicit projection");
        assert_eq!(columns, &vec!["id".to_string()]);
        for size in recording.response_sizes.lock().unwrap().iter() {
            assert!(*size < 1024 * 1024, "count response was {size} bytes");
        }
    }

    #[tokio::test]
    async fn test_count_rows_payload_only_schema_counts_via_row_id_without_scalar_count() {
        use arrow_array::BinaryArray;
        use arrow_schema::{DataType, Field, Schema};
        use lance_namespace_impls::DirectoryNamespaceBuilder;
        use std::sync::Mutex;

        // Delegates query_table but leaves count_table_rows at the
        // trait default (NotSupported), exercising the fallback.
        #[derive(Debug)]
        struct QueryOnlyNamespace {
            inner: Arc<dyn LanceNamespace>,
            requests: Mutex<Vec<NsQueryTableRequest>>,
        }

        #[async_trait::async_trait]
        impl LanceNamespace for QueryOnlyNamespace {
            fn namespace_id(&self) -> String {
                self.inner.namespace_id()
            }

            async fn query_table(
                &self,
                request: NsQueryTableRequest,
            ) -> lance::Result<bytes::Bytes> {
                self.requests.lock().unwrap().push(request.clone());
                self.inner.query_table(request).await
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = crate::connect(uri).execute().await.unwrap();
        let payloads: Vec<Vec<u8>> = (0..16u8).map(|i| vec![i; 1024 * 1024]).collect();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Binary,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(BinaryArray::from_iter_values(
                payloads.iter().map(|p| p.as_slice()),
            ))],
        )
        .unwrap();
        let tbl = db.create_table("items", batch).execute().await.unwrap();

        let dir_ns: Arc<dyn LanceNamespace> =
            Arc::new(DirectoryNamespaceBuilder::new(uri).build().await.unwrap());
        let recording = Arc::new(QueryOnlyNamespace {
            inner: dir_ns,
            requests: Mutex::new(Vec::new()),
        });
        let mut native = tbl.as_native().unwrap().clone();
        native.namespace_client = Some(recording.clone());
        native
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);

        // No bounded scalar column exists, so the fallback projects
        // the `_rowid` system column: the count succeeds without
        // transferring any payload through QueryTable.
        let count = count_rows_via_namespace(&native, None).await.unwrap();
        assert_eq!(count, Some(16));
        let requests = recording.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let columns = requests[0]
            .columns
            .as_ref()
            .and_then(|c| c.column_names.as_ref())
            .expect("fallback count carries an explicit projection");
        assert_eq!(columns, &vec!["_rowid".to_string()]);
    }

    #[test]
    fn test_bounded_count_column_rejects_payload_widths() {
        use arrow_schema::{DataType, Field, Schema};

        let payload_only = Schema::new(vec![Field::new("payload", DataType::Binary, false)]);
        assert_eq!(
            crate::table::dataset::bounded_count_column(&payload_only),
            None
        );

        let vector_only = Schema::new(vec![Field::new(
            "vector",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 768),
            false,
        )]);
        assert_eq!(
            crate::table::dataset::bounded_count_column(&vector_only),
            None
        );

        let wide_binary = Schema::new(vec![Field::new(
            "hash",
            DataType::FixedSizeBinary(64),
            false,
        )]);
        assert_eq!(
            crate::table::dataset::bounded_count_column(&wide_binary),
            None
        );

        let mixed = Schema::new(vec![
            Field::new("payload", DataType::Binary, false),
            Field::new("id", DataType::Int64, false),
            Field::new("flag", DataType::Boolean, false),
        ]);
        assert_eq!(
            crate::table::dataset::bounded_count_column(&mixed),
            Some("flag".to_string())
        );
    }

    #[test]
    fn test_count_not_implemented_classifies_unsupported_shapes() {
        use lance_namespace::error::NamespaceError;

        // Native REST namespaces surface Unsupported (code 0) wrapped
        // in lance::Error::Namespace.
        let rest_unsupported: lance::Error = NamespaceError::Unsupported {
            message: "count_table_rows is not supported".to_string(),
        }
        .into();
        assert!(count_not_implemented(&rest_unsupported));

        // Language-bridge clients surface the Python base-class
        // UnsupportedOperationError as IO text.
        let bridge_unsupported = lance::Error::io(
            "Python error in count_table_rows: UnsupportedOperationError: \
             Not supported: count_table_rows"
                .to_string(),
        );
        assert!(count_not_implemented(&bridge_unsupported));

        let not_supported = lance::Error::not_supported("count_table_rows");
        assert!(count_not_implemented(&not_supported));

        // Authorization failures are never fallback-eligible.
        let denied: lance::Error = NamespaceError::PermissionDenied {
            message: "denied".to_string(),
        }
        .into();
        assert!(!count_not_implemented(&denied));
        let unauthenticated: lance::Error = NamespaceError::Unauthenticated {
            message: "missing credentials".to_string(),
        }
        .into();
        assert!(!count_not_implemented(&unauthenticated));
        let bridge_denied = lance::Error::io(
            "Python error in count_table_rows: PermissionDeniedError: denied".to_string(),
        );
        assert!(!count_not_implemented(&bridge_denied));
    }

    #[tokio::test]
    async fn test_count_rows_falls_back_on_rest_unsupported() {
        use arrow_array::{BinaryArray, Int32Array};
        use arrow_schema::{DataType, Field, Schema};
        use lance_namespace::error::NamespaceError;
        use lance_namespace_impls::DirectoryNamespaceBuilder;
        use std::sync::Mutex;

        // Delegates query_table but reports the scalar count as
        // NamespaceError::Unsupported, the native REST shape.
        #[derive(Debug)]
        struct RestUnsupportedNamespace {
            inner: Arc<dyn LanceNamespace>,
            requests: Mutex<Vec<NsQueryTableRequest>>,
        }

        #[async_trait::async_trait]
        impl LanceNamespace for RestUnsupportedNamespace {
            fn namespace_id(&self) -> String {
                self.inner.namespace_id()
            }

            async fn count_table_rows(
                &self,
                _request: CountTableRowsRequest,
            ) -> lance::Result<i64> {
                Err(NamespaceError::Unsupported {
                    message: "count_table_rows is not supported".to_string(),
                }
                .into())
            }

            async fn query_table(
                &self,
                request: NsQueryTableRequest,
            ) -> lance::Result<bytes::Bytes> {
                self.requests.lock().unwrap().push(request.clone());
                self.inner.query_table(request).await
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = crate::connect(uri).execute().await.unwrap();
        let payloads: Vec<Vec<u8>> = (0..4u8).map(|i| vec![i; 1024 * 1024]).collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("payload", DataType::Binary, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from((0..4).collect::<Vec<_>>())),
                Arc::new(BinaryArray::from_iter_values(
                    payloads.iter().map(|p| p.as_slice()),
                )),
            ],
        )
        .unwrap();
        let tbl = db.create_table("items", batch).execute().await.unwrap();

        let dir_ns: Arc<dyn LanceNamespace> =
            Arc::new(DirectoryNamespaceBuilder::new(uri).build().await.unwrap());
        let recording = Arc::new(RestUnsupportedNamespace {
            inner: dir_ns,
            requests: Mutex::new(Vec::new()),
        });
        let mut native = tbl.as_native().unwrap().clone();
        native.namespace_client = Some(recording.clone());
        native
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);

        let count = count_rows_via_namespace(&native, None).await.unwrap();
        assert_eq!(count, Some(4));

        let requests = recording.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let columns = requests[0]
            .columns
            .as_ref()
            .and_then(|c| c.column_names.as_ref())
            .expect("fallback count carries an explicit projection");
        assert_eq!(columns, &vec!["id".to_string()]);
    }

    #[tokio::test]
    async fn test_count_rows_authorization_failure_does_not_fall_back() {
        use arrow_array::Int32Array;
        use arrow_schema::{DataType, Field, Schema};
        use lance_namespace::error::NamespaceError;
        use lance_namespace_impls::DirectoryNamespaceBuilder;
        use std::sync::Mutex;

        #[derive(Debug)]
        struct DeniedNamespace {
            inner: Arc<dyn LanceNamespace>,
            requests: Mutex<Vec<NsQueryTableRequest>>,
        }

        #[async_trait::async_trait]
        impl LanceNamespace for DeniedNamespace {
            fn namespace_id(&self) -> String {
                self.inner.namespace_id()
            }

            async fn count_table_rows(
                &self,
                _request: CountTableRowsRequest,
            ) -> lance::Result<i64> {
                Err(NamespaceError::PermissionDenied {
                    message: "denied".to_string(),
                }
                .into())
            }

            async fn query_table(
                &self,
                request: NsQueryTableRequest,
            ) -> lance::Result<bytes::Bytes> {
                self.requests.lock().unwrap().push(request.clone());
                self.inner.query_table(request).await
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = crate::connect(uri).execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from((0..4).collect::<Vec<_>>()))],
        )
        .unwrap();
        let tbl = db.create_table("items", batch).execute().await.unwrap();

        let dir_ns: Arc<dyn LanceNamespace> =
            Arc::new(DirectoryNamespaceBuilder::new(uri).build().await.unwrap());
        let recording = Arc::new(DeniedNamespace {
            inner: dir_ns,
            requests: Mutex::new(Vec::new()),
        });
        let mut native = tbl.as_native().unwrap().clone();
        native.namespace_client = Some(recording.clone());
        native
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);

        let error = count_rows_via_namespace(&native, None).await.unwrap_err();
        assert!(
            error.to_string().contains("denied"),
            "authorization error must propagate, got: {error}"
        );
        assert!(
            recording.requests.lock().unwrap().is_empty(),
            "authorization failure must not fall back to QueryTable"
        );
    }

    #[tokio::test]
    async fn test_live_branch_hybrid_legs_carry_one_pinned_version() {
        use crate::index::Index;
        use crate::index::scalar::FullTextSearchQuery;
        use crate::query::{ExecutableQuery, QueryBase};
        use crate::rerankers::rrf::RRFReranker;
        use arrow_array::{FixedSizeListArray, Int32Array, StringArray, types::Float32Type};
        use arrow_schema::{DataType, Field, Schema};
        use lance_namespace_impls::DirectoryNamespaceBuilder;
        use std::sync::Mutex;

        #[derive(Debug)]
        struct RecordingNamespace {
            inner: Arc<dyn LanceNamespace>,
            requests: Mutex<Vec<NsQueryTableRequest>>,
        }

        #[async_trait::async_trait]
        impl LanceNamespace for RecordingNamespace {
            fn namespace_id(&self) -> String {
                self.inner.namespace_id()
            }

            async fn query_table(
                &self,
                request: NsQueryTableRequest,
            ) -> lance::Result<bytes::Bytes> {
                self.requests.lock().unwrap().push(request.clone());
                self.inner.query_table(request).await
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = crate::connect(uri).execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("text", DataType::Utf8, false),
            Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
                false,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["hello world", "hello there"])),
                Arc::new(
                    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                        vec![
                            Some(vec![Some(1.0_f32), Some(0.0)]),
                            Some(vec![Some(0.0_f32), Some(1.0)]),
                        ],
                        2,
                    ),
                ),
            ],
        )
        .unwrap();
        let tbl = db.create_table("items", batch).execute().await.unwrap();
        tbl.create_index(&["text"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();
        let version = tbl.version().await.unwrap();
        let branch_tbl = tbl
            .create_branch("exp", lance::dataset::refs::Ref::VersionNumber(version))
            .await
            .unwrap();
        let branch_version = branch_tbl.version().await.unwrap();

        let dir_ns: Arc<dyn LanceNamespace> =
            Arc::new(DirectoryNamespaceBuilder::new(uri).build().await.unwrap());
        let recording = Arc::new(RecordingNamespace {
            inner: dir_ns,
            requests: Mutex::new(Vec::new()),
        });
        let mut native = branch_tbl.as_native().unwrap().clone();
        native.namespace_client = Some(recording.clone());
        native
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);
        let push_tbl = crate::Table::from(Arc::new(native) as Arc<dyn crate::table::BaseTable>);

        let batches = push_tbl
            .query()
            .nearest_to(&[1.0_f32, 0.0])
            .unwrap()
            .full_text_search(FullTextSearchQuery::new("hello".to_string()))
            .rerank(Arc::new(RRFReranker::default()))
            .limit(2)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(!batches.is_empty());

        let requests = recording.requests.lock().unwrap();
        assert_eq!(requests.len(), 2, "both hybrid legs push down");
        for request in requests.iter() {
            assert_eq!(request.branch.as_deref(), Some("exp"));
            assert_eq!(
                request.version,
                Some(branch_version as i64),
                "live-branch hybrid legs must carry one pinned version"
            );
        }
    }

    /// A namespace delegate that deletes and recreates branch `exp`
    /// mid-request, before delegating to DirectoryNamespace, so the
    /// request addressed to the original `exp@2` ([10, 99]) is served
    /// by the replacement `exp@2` ([10, 777, 888]).
    #[derive(Debug)]
    struct ReplacingNamespace {
        inner: Arc<dyn LanceNamespace>,
        uri: String,
        replace_on_count: bool,
        replaced: std::sync::atomic::AtomicBool,
    }

    impl ReplacingNamespace {
        async fn replace_branch_once(&self) -> lance::Result<()> {
            use arrow_array::Int32Array;
            use arrow_schema::{DataType, Field, Schema};

            if self
                .replaced
                .swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                return Ok(());
            }
            let db = crate::connect(&self.uri)
                .execute()
                .await
                .map_err(|e| lance::Error::io(e.to_string()))?;
            let main = db
                .open_table("items")
                .execute()
                .await
                .map_err(|e| lance::Error::io(e.to_string()))?;
            main.delete_branch("exp")
                .await
                .map_err(|e| lance::Error::io(e.to_string()))?;
            let replacement = main
                .create_branch("exp", lance::dataset::refs::Ref::VersionNumber(1))
                .await
                .map_err(|e| lance::Error::io(e.to_string()))?;
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
            let batch =
                RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![777, 888]))])
                    .map_err(|e| lance::Error::io(e.to_string()))?;
            replacement
                .add(batch)
                .execute()
                .await
                .map_err(|e| lance::Error::io(e.to_string()))?;
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl LanceNamespace for ReplacingNamespace {
        fn namespace_id(&self) -> String {
            self.inner.namespace_id()
        }

        async fn count_table_rows(&self, request: CountTableRowsRequest) -> lance::Result<i64> {
            if self.replace_on_count {
                self.replace_branch_once().await?;
            }
            self.inner.count_table_rows(request).await
        }

        async fn query_table(&self, request: NsQueryTableRequest) -> lance::Result<bytes::Bytes> {
            if !self.replace_on_count {
                self.replace_branch_once().await?;
            }
            self.inner.query_table(request).await
        }
    }

    /// A handle pinned to `exp@2` ([10, 99]) whose namespace delegate
    /// replaces `exp` mid-request. `replace_on_count` selects whether
    /// the replacement lands inside the scalar count call; otherwise
    /// it lands inside QueryTable (the query and fallback-count
    /// paths).
    async fn pinned_handle_with_replacing_namespace(
        replace_on_count: bool,
    ) -> (tempfile::TempDir, NativeTable, Arc<ReplacingNamespace>) {
        use arrow_array::Int32Array;
        use arrow_schema::{DataType, Field, Schema};
        use lance_namespace_impls::DirectoryNamespaceBuilder;

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        let db = crate::connect(&uri).execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![10]))])
                .unwrap();
        let tbl = db.create_table("items", batch).execute().await.unwrap();
        let exp = tbl
            .create_branch("exp", lance::dataset::refs::Ref::VersionNumber(1))
            .await
            .unwrap();
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![99]))]).unwrap();
        exp.add(batch).execute().await.unwrap();
        assert_eq!(exp.version().await.unwrap(), 2);

        let dir_ns: Arc<dyn LanceNamespace> =
            Arc::new(DirectoryNamespaceBuilder::new(&uri).build().await.unwrap());
        let replacing = Arc::new(ReplacingNamespace {
            inner: dir_ns,
            uri,
            replace_on_count,
            replaced: std::sync::atomic::AtomicBool::new(false),
        });
        let mut native = exp.as_native().unwrap().clone();
        native.namespace_client = Some(replacing.clone());
        native
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::QueryTable);
        let pinned = native.checkout_current().await.unwrap();
        let pinned = pinned
            .as_any()
            .downcast_ref::<NativeTable>()
            .unwrap()
            .clone();
        assert_eq!(pinned.dataset.time_travel_version(), Some(2));
        (dir, pinned, replacing)
    }

    #[tokio::test]
    async fn test_mid_request_branch_replacement_rejected_query() {
        let (_dir, pinned, replacing) = pinned_handle_with_replacing_namespace(false).await;

        let query = AnyQuery::Query(QueryRequest::default());
        let Err(error) = execute_query(&pinned, &query, QueryExecutionOptions::default()).await
        else {
            panic!("replacement rows must be rejected, not returned")
        };
        assert!(
            replacing.replaced.load(std::sync::atomic::Ordering::SeqCst),
            "the mid-request replacement must actually land"
        );
        assert!(
            error.to_string().contains("deleted and recreated"),
            "replacement rows must be rejected, got: {error}"
        );
    }

    #[tokio::test]
    async fn test_mid_request_branch_replacement_rejected_scalar_count() {
        let (_dir, pinned, replacing) = pinned_handle_with_replacing_namespace(true).await;

        let error = count_rows_via_namespace(&pinned, None).await.unwrap_err();
        assert!(
            replacing.replaced.load(std::sync::atomic::Ordering::SeqCst),
            "the mid-request replacement must actually land"
        );
        assert!(
            error.to_string().contains("deleted and recreated"),
            "replacement count must be rejected, got: {error}"
        );
    }

    #[tokio::test]
    async fn test_mid_request_branch_replacement_rejected_fallback_count() {
        use lance_namespace_impls::DirectoryNamespaceBuilder;

        // A QueryTable-only delegate (scalar count at the trait
        // default) that replaces the branch inside QueryTable, so the
        // bounded fallback count is served by the replacement.
        #[derive(Debug)]
        struct QueryOnlyReplacingNamespace {
            inner: Arc<dyn LanceNamespace>,
            uri: String,
            replaced: std::sync::atomic::AtomicBool,
        }

        #[async_trait::async_trait]
        impl LanceNamespace for QueryOnlyReplacingNamespace {
            fn namespace_id(&self) -> String {
                self.inner.namespace_id()
            }

            async fn query_table(
                &self,
                request: NsQueryTableRequest,
            ) -> lance::Result<bytes::Bytes> {
                if !self
                    .replaced
                    .swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    let db = crate::connect(&self.uri)
                        .execute()
                        .await
                        .map_err(|e| lance::Error::io(e.to_string()))?;
                    let main = db
                        .open_table("items")
                        .execute()
                        .await
                        .map_err(|e| lance::Error::io(e.to_string()))?;
                    main.delete_branch("exp")
                        .await
                        .map_err(|e| lance::Error::io(e.to_string()))?;
                    let replacement = main
                        .create_branch("exp", lance::dataset::refs::Ref::VersionNumber(1))
                        .await
                        .map_err(|e| lance::Error::io(e.to_string()))?;
                    use arrow_array::Int32Array;
                    use arrow_schema::{DataType, Field, Schema};
                    let schema =
                        Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
                    let batch = RecordBatch::try_new(
                        schema,
                        vec![Arc::new(Int32Array::from(vec![777, 888]))],
                    )
                    .map_err(|e| lance::Error::io(e.to_string()))?;
                    replacement
                        .add(batch)
                        .execute()
                        .await
                        .map_err(|e| lance::Error::io(e.to_string()))?;
                }
                self.inner.query_table(request).await
            }
        }

        let (dir, mut pinned, _replacing) = pinned_handle_with_replacing_namespace(false).await;
        let uri = dir.path().to_str().unwrap().to_string();
        let dir_ns: Arc<dyn LanceNamespace> =
            Arc::new(DirectoryNamespaceBuilder::new(&uri).build().await.unwrap());
        let query_only = Arc::new(QueryOnlyReplacingNamespace {
            inner: dir_ns,
            uri,
            replaced: std::sync::atomic::AtomicBool::new(false),
        });
        pinned.namespace_client = Some(query_only.clone());

        let error = count_rows_via_namespace(&pinned, None).await.unwrap_err();
        assert!(
            query_only
                .replaced
                .load(std::sync::atomic::Ordering::SeqCst),
            "the mid-request replacement must actually land"
        );
        assert!(
            error.to_string().contains("deleted and recreated"),
            "replacement fallback count must be rejected, got: {error}"
        );
    }

    #[test]
    fn test_create_multi_vector_plan_returns_err_on_schema_mismatch() {
        use arrow_schema::{DataType, Field, Schema};
        use datafusion_physical_plan::empty::EmptyExec;

        let schema_a = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let schema_empty = Arc::new(Schema::empty());
        let schema_mismatch = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));

        let err = create_multi_vector_plan(vec![
            Arc::new(EmptyExec::new(schema_a.clone())),
            Arc::new(EmptyExec::new(schema_empty)),
        ])
        .unwrap_err();
        assert!(matches!(err, Error::Runtime { .. }), "got {err:?}");

        let err = create_multi_vector_plan(vec![
            Arc::new(EmptyExec::new(schema_a.clone())),
            Arc::new(EmptyExec::new(schema_mismatch)),
        ])
        .unwrap_err();
        assert!(matches!(err, Error::Runtime { .. }), "got {err:?}");

        assert!(
            create_multi_vector_plan(vec![
                Arc::new(EmptyExec::new(schema_a.clone())),
                Arc::new(EmptyExec::new(schema_a)),
            ])
            .is_ok()
        );
    }
}
