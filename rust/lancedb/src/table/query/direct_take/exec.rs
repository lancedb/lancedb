// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use super::gather::{dedup_with_positions, run_length_encode_sorted};
use super::stream::{
    execute_chunked_dedup, execute_dedup_once, execute_unique_chunks, execute_unordered_rle,
};
use super::{DEDUP_ONCE_MAX_DISTINCT, DirectProjection};
use datafusion_common::{DataFusionError, Result as DataFusionResult};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_expr::EquivalenceProperties;
use datafusion_physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion_physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use std::fmt;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub enum DirectTakeMode {
    RowIdsUnique(Vec<u64>),
    RowIdsDedupOnce {
        requested: Vec<u64>,
        unique: Vec<u64>,
        positions: Vec<u32>,
    },
    RowIdsChunkedDedup(Vec<u64>),
    OffsetsUnique(Vec<u64>),
    OffsetsUnorderedRle(Vec<(u64, usize)>),
    OffsetsOrderedDedupOnce {
        unique: Vec<u64>,
        positions: Vec<u32>,
    },
    OffsetsOrderedChunkedDedup(Vec<u64>),
}

/// Physical execution plan that takes stable row IDs or logical offsets directly
/// via Lance's [`lance::Dataset::take_rows`] / [`lance::Dataset::take`] without
/// constructing a DataFusion `Scanner` or `IN` filter.
#[derive(Debug)]
pub(super) struct DirectTakeExec {
    dataset: Arc<lance::Dataset>,
    mode: DirectTakeMode,
    is_offsets: bool,
    requested_count: usize,
    preserve_order: bool,
    projection: Arc<DirectProjection>,
    properties: Arc<PlanProperties>,
    max_batch_length: usize,
    metrics: ExecutionPlanMetricsSet,
}

impl DirectTakeExec {
    fn build(
        dataset: Arc<lance::Dataset>,
        mode: DirectTakeMode,
        is_offsets: bool,
        requested_count: usize,
        preserve_order: bool,
        projection: Arc<DirectProjection>,
        max_batch_length: usize,
    ) -> Self {
        let emission_type = match mode {
            DirectTakeMode::RowIdsDedupOnce { .. }
            | DirectTakeMode::OffsetsOrderedDedupOnce { .. } => EmissionType::Final,
            DirectTakeMode::RowIdsUnique(_)
            | DirectTakeMode::RowIdsChunkedDedup(_)
            | DirectTakeMode::OffsetsUnique(_)
            | DirectTakeMode::OffsetsUnorderedRle(_)
            | DirectTakeMode::OffsetsOrderedChunkedDedup(_) => EmissionType::Incremental,
        };
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(projection.output_schema.clone()),
            Partitioning::UnknownPartitioning(1),
            emission_type,
            Boundedness::Bounded,
        ));
        Self {
            dataset,
            mode,
            is_offsets,
            requested_count,
            preserve_order,
            projection,
            properties,
            max_batch_length,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    pub(super) fn new_row_ids(
        dataset: Arc<lance::Dataset>,
        row_ids: Vec<u64>,
        projection: Arc<DirectProjection>,
        max_batch_length: usize,
        has_duplicates: bool,
    ) -> Self {
        let requested_count = row_ids.len();
        let mode = if !has_duplicates || row_ids.is_empty() {
            DirectTakeMode::RowIdsUnique(row_ids)
        } else {
            let (unique, positions) = dedup_with_positions(&row_ids);
            if unique.len() == row_ids.len() {
                DirectTakeMode::RowIdsUnique(row_ids)
            } else if unique.len() <= DEDUP_ONCE_MAX_DISTINCT
                && (max_batch_length == 0 || unique.len() <= max_batch_length)
            {
                DirectTakeMode::RowIdsDedupOnce {
                    requested: row_ids,
                    unique,
                    positions,
                }
            } else {
                DirectTakeMode::RowIdsChunkedDedup(row_ids)
            }
        };
        Self::build(
            dataset,
            mode,
            false,
            requested_count,
            true,
            projection,
            max_batch_length,
        )
    }

    pub(super) fn new_offsets(
        dataset: Arc<lance::Dataset>,
        valid_offsets: Vec<u64>,
        projection: Arc<DirectProjection>,
        max_batch_length: usize,
        preserve_order: bool,
        has_duplicates: bool,
    ) -> Self {
        let requested_count = valid_offsets.len();
        let mode = if !has_duplicates || valid_offsets.is_empty() {
            DirectTakeMode::OffsetsUnique(valid_offsets)
        } else if !preserve_order {
            DirectTakeMode::OffsetsUnorderedRle(run_length_encode_sorted(valid_offsets))
        } else {
            let (unique, positions) = dedup_with_positions(&valid_offsets);
            if unique.len() == valid_offsets.len() {
                DirectTakeMode::OffsetsUnique(valid_offsets)
            } else if unique.len() <= DEDUP_ONCE_MAX_DISTINCT
                && (max_batch_length == 0 || unique.len() <= max_batch_length)
            {
                DirectTakeMode::OffsetsOrderedDedupOnce { unique, positions }
            } else {
                DirectTakeMode::OffsetsOrderedChunkedDedup(valid_offsets)
            }
        };
        Self::build(
            dataset,
            mode,
            true,
            requested_count,
            preserve_order,
            projection,
            max_batch_length,
        )
    }
}

impl DisplayAs for DirectTakeExec {
    fn fmt_as(&self, _display_type: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_offsets {
            write!(
                f,
                "DirectTakeOffsetsExec: offsets={}, preserve_order={}, projection=[{}]",
                self.requested_count,
                self.preserve_order,
                self.projection.output_names.join(", ")
            )
        } else {
            write!(
                f,
                "DirectTakeRowsExec: row_ids={}, projection=[{}]",
                self.requested_count,
                self.projection.output_names.join(", ")
            )
        }
    }
}

impl ExecutionPlan for DirectTakeExec {
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion_physical_expr::PhysicalExpr>,
        ) -> datafusion_common::Result<
            datafusion_common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion_common::Result<datafusion_common::tree_node::TreeNodeRecursion> {
        Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
    }

    fn name(&self) -> &str {
        if self.is_offsets {
            "DirectTakeOffsetsExec"
        } else {
            "DirectTakeRowsExec"
        }
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(format!(
                "{} expected no children, got {}",
                self.name(),
                children.len()
            )));
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "{} cannot execute partition {partition}; expected partition 0",
                self.name()
            )));
        }
        let dataset = self.dataset.clone();
        let projection = self.projection.clone();
        let chunk_size = if self.max_batch_length == 0 {
            self.requested_count.max(1)
        } else {
            self.max_batch_length
        };
        let baseline_metrics = BaselineMetrics::new(&self.metrics, partition);

        let stream = match self.mode.clone() {
            DirectTakeMode::RowIdsUnique(keys) | DirectTakeMode::OffsetsUnique(keys) => {
                execute_unique_chunks(
                    dataset,
                    keys,
                    self.is_offsets,
                    projection,
                    chunk_size,
                    baseline_metrics,
                )
            }
            DirectTakeMode::OffsetsUnorderedRle(rle) => {
                execute_unordered_rle(dataset, rle, projection, chunk_size, baseline_metrics)
            }
            DirectTakeMode::RowIdsDedupOnce {
                requested,
                unique,
                positions,
            } => execute_dedup_once(
                dataset,
                Some(requested),
                unique,
                positions,
                false,
                projection,
                chunk_size,
                baseline_metrics,
            ),
            DirectTakeMode::OffsetsOrderedDedupOnce { unique, positions } => execute_dedup_once(
                dataset,
                None,
                unique,
                positions,
                true,
                projection,
                chunk_size,
                baseline_metrics,
            ),
            DirectTakeMode::RowIdsChunkedDedup(keys)
            | DirectTakeMode::OffsetsOrderedChunkedDedup(keys) => execute_chunked_dedup(
                dataset,
                keys,
                self.is_offsets,
                projection,
                chunk_size,
                baseline_metrics,
            ),
        };
        Ok(stream)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}
