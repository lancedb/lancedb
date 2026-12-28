// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

pub mod exec;
pub mod gather;
pub mod projection;
pub mod stream;
#[cfg(test)]
pub mod tests;

use std::collections::HashSet;
use std::sync::Arc;

use datafusion_common::ScalarValue;
use datafusion_expr::Expr;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::limit::GlobalLimitExec;
use lance::dataset::ProjectionRequest;
use lance::dataset::mem_wal::DatasetMemWalExt;
use lance_core::{ROW_ID, ROW_OFFSET};

use crate::connection::NamespaceClientPushdownOperation;
use crate::error::Result;
use crate::query::{QueryExecutionOptions, QueryFilter, QueryRequest};
use crate::table::NativeTable;

use exec::DirectTakeExec;
pub use projection::{DirectProjection, DirectProjectionOptions, build_direct_projection};

/// Maximum distinct keys read once for ordered duplicate takes before switching
/// to per-chunk deduplication to bound peak payload memory.
pub const DEDUP_ONCE_MAX_DISTINCT: usize = 4096;

/// Build a direct `Dataset::take_rows` or `Dataset::take` execution plan when a
/// `TakeQuery` request is eligible for the native fast path.
///
/// Returns `Ok(None)` when the request must use the general `Scanner` + `TakeRestoreExec`
/// path (e.g. non-stable row IDs on `take_row_ids`, RTE/LSM tables, namespace pushdown,
/// explicit `order_by`, scan memory bounds, custom filters, blob fields, row-version
/// system columns, or non-identity/nested/duplicate projections).
pub async fn try_create_direct_take_plan(
    table: &NativeTable,
    request: &QueryRequest,
    options: &QueryExecutionOptions,
    preserve_order: bool,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    request.check_filter()?;
    if options.has_scan_memory_bounds() {
        return Ok(None);
    }
    let (keys, is_offsets, effective_preserve_order) =
        match (&request.take_row_ids, &request.take_offsets) {
            (Some(row_ids), None) => (row_ids.as_slice(), false, true),
            (None, Some(offsets)) => (
                offsets.as_slice(),
                true,
                preserve_order || request.preserve_order,
            ),
            _ => return Ok(None),
        };
    if keys.len() > u32::MAX as usize {
        return Ok(None);
    }
    if request
        .order_by
        .as_ref()
        .is_some_and(|order_by| !order_by.is_empty())
        || request.full_text_search.is_some()
        || request.reranker.is_some()
        || request.norm.is_some()
        || request.pagination.is_some()
        || request.prepared_subquery.is_some()
    {
        return Ok(None);
    }
    let expected_col = if is_offsets { ROW_OFFSET } else { ROW_ID };
    let Some(has_duplicates) =
        check_default_take_filter(request.filter.as_ref(), keys, expected_col)
    else {
        return Ok(None);
    };
    // Mirror namespace admission: when QueryTable pushdown is configured,
    // leave execution to the generic path instead of taking rows directly.
    // (Take requests themselves always require Embedded execution; this
    // keeps the mirror exact if admission changes.)
    if table
        .pushdown_operations
        .contains(&NamespaceClientPushdownOperation::QueryTable)
        && table.namespace_client.is_some()
    {
        return Ok(None);
    }

    let dataset = table.dataset.get().await?;
    let has_spec = dataset.mem_wal_index_details().await?.is_some();
    if request.use_rte == Some(true) || (request.use_rte.is_none() && has_spec) {
        return Ok(None);
    }
    // `Dataset::take_rows` treats non-stable row IDs as physical addresses and
    // errors on invalid fragment IDs instead of omitting missing rows.
    if !is_offsets && !dataset.manifest().uses_stable_row_ids() {
        return Ok(None);
    }

    let Some(projection) = build_direct_projection(
        dataset.schema(),
        &request.select,
        request.with_row_id,
        request.with_row_address,
        DirectProjectionOptions {
            allow_row_offset: is_offsets,
            move_row_id_to_end: !is_offsets,
        },
    )?
    else {
        return Ok(None);
    };

    // Validate the physical projection against the manifest at plan time.
    if !projection.physical_schema.fields.is_empty() {
        let _ = dataset.take_builder(
            &[],
            ProjectionRequest::Schema(projection.physical_schema.clone()),
        )?;
    }

    let max_batch_length = options.max_batch_length as usize;
    let projection = Arc::new(projection);
    let direct: Arc<dyn ExecutionPlan> = if is_offsets {
        let total_live_rows = dataset.count_rows(None).await? as u64;
        let valid_offsets: Vec<u64> = keys
            .iter()
            .copied()
            .filter(|&offset| offset < total_live_rows)
            .collect();
        Arc::new(DirectTakeExec::new_offsets(
            dataset,
            valid_offsets,
            projection,
            max_batch_length,
            effective_preserve_order,
            has_duplicates,
        ))
    } else {
        Arc::new(DirectTakeExec::new_row_ids(
            dataset,
            keys.to_vec(),
            projection,
            max_batch_length,
            has_duplicates,
        ))
    };

    let output_offset = request.offset.unwrap_or_default();
    let output_limit = request.limit;
    if output_offset > 0 || output_limit.is_some() {
        Ok(Some(Arc::new(GlobalLimitExec::new(
            direct,
            output_offset,
            output_limit,
        ))))
    } else {
        Ok(Some(direct))
    }
}

/// Confirm that `filter` is either absent or the unmodified
/// `<expected_col> IN (...)` expression constructed by `TakeQuery::from_row_ids`
/// or `TakeQuery::from_offsets`, and report whether `keys` contains duplicates.
///
/// Returns `None` if a caller replaced or augmented `request.filter` via
/// `mut_query()`, in which case we fall back to `Scanner`.
pub fn check_default_take_filter(
    filter: Option<&QueryFilter>,
    keys: &[u64],
    expected_col: &str,
) -> Option<bool> {
    let mut seen = HashSet::with_capacity(keys.len());
    let mut unique_keys = Vec::with_capacity(keys.len());
    for &key in keys {
        if seen.insert(key) {
            unique_keys.push(key);
        }
    }
    let has_duplicates = unique_keys.len() != keys.len();

    let Some(filter) = filter else {
        return Some(has_duplicates);
    };
    let QueryFilter::Datafusion(Expr::InList(in_list)) = filter else {
        return None;
    };
    if in_list.negated {
        return None;
    }
    let Expr::Column(column) = in_list.expr.as_ref() else {
        return None;
    };
    if column.name != expected_col || column.relation.is_some() {
        return None;
    }
    if in_list.list.len() != unique_keys.len() {
        return None;
    }
    for (expr, expected) in in_list.list.iter().zip(unique_keys) {
        let Expr::Literal(ScalarValue::UInt64(Some(actual)), _) = expr else {
            return None;
        };
        if *actual != expected {
            return None;
        }
    }
    Some(has_duplicates)
}
