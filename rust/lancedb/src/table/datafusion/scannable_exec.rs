// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use core::fmt;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion_catalog::{Session, TableProvider};
use datafusion_common::{DataFusionError, Result as DFResult, Statistics, stats::Precision};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_expr::{Expr, TableType};
use datafusion_physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion_physical_plan::expressions::Column;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    execution_plan::EmissionType,
    statistics::{ChildStats, StatisticsArgs},
};
use futures::TryStreamExt;

use crate::table::write_progress::WriteProgressTracker;
use crate::{
    arrow::SendableRecordBatchStreamExt,
    data::scannable::{Scannable, sample_batch_bytes},
};

pub(crate) struct ScannableExec {
    // We don't require Scannable to be Sync, so we wrap it in a Mutex to allow safe concurrent access.
    source: Arc<Mutex<Box<dyn Scannable>>>,
    num_rows: Option<usize>,
    properties: Arc<PlanProperties>,
    tracker: Option<Arc<WriteProgressTracker>>,
}

/// A DataFusion provider backed by a rescannable [`Scannable`] source.
#[derive(Debug)]
pub(crate) struct ScannableProvider {
    source: Arc<Mutex<Box<dyn Scannable>>>,
}

impl ScannableProvider {
    pub(crate) fn new(source: Box<dyn Scannable>) -> Self {
        Self {
            source: Arc::new(Mutex::new(source)),
        }
    }
}

#[async_trait]
impl TableProvider for ScannableProvider {
    fn schema(&self) -> arrow_schema::SchemaRef {
        match self.source.lock() {
            Ok(source) => source.schema(),
            Err(poison) => poison.into_inner().schema(),
        }
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        let plan: Arc<dyn ExecutionPlan> = {
            let source = match self.source.lock() {
                Ok(source) => source,
                Err(poison) => poison.into_inner(),
            };
            Arc::new(ScannableExec::from_shared(
                self.source.clone(),
                source.schema(),
                source.num_rows(),
            ))
        };
        apply_projection(plan, projection)
    }
}

pub(crate) fn apply_projection(
    plan: Arc<dyn ExecutionPlan>,
    projection: Option<&Vec<usize>>,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    let Some(indices) = projection else {
        return Ok(plan);
    };
    let schema = plan.schema();
    let exprs: Vec<_> = indices
        .iter()
        .map(|&idx| {
            let field = schema.field(idx);
            (
                Arc::new(Column::new(field.name(), idx)) as Arc<dyn PhysicalExpr>,
                field.name().clone(),
            )
        })
        .collect();
    Ok(Arc::new(ProjectionExec::try_new(exprs, plan)?))
}

impl std::fmt::Debug for ScannableExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScannableExec")
            .field("schema", &self.schema())
            .field("num_rows", &self.num_rows)
            .finish()
    }
}

impl ScannableExec {
    pub fn new(source: Box<dyn Scannable>, tracker: Option<Arc<WriteProgressTracker>>) -> Self {
        let schema = source.schema();
        let eq_properties = EquivalenceProperties::new(schema);
        let properties = PlanProperties::new(
            eq_properties,
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            datafusion_physical_plan::execution_plan::Boundedness::Bounded,
        );

        let num_rows = source.num_rows();
        let source = Arc::new(Mutex::new(source));
        Self {
            source,
            num_rows,
            properties: Arc::new(properties),
            tracker,
        }
    }

    fn from_shared(
        source: Arc<Mutex<Box<dyn Scannable>>>,
        schema: arrow_schema::SchemaRef,
        num_rows: Option<usize>,
    ) -> Self {
        let eq_properties = EquivalenceProperties::new(schema);
        let properties = PlanProperties::new(
            eq_properties,
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            datafusion_physical_plan::execution_plan::Boundedness::Bounded,
        );
        Self {
            num_rows,
            source,
            properties: Arc::new(properties),
            tracker: None,
        }
    }
}

impl DisplayAs for ScannableExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ScannableExec: num_rows={:?}", self.num_rows)
    }
}

impl ExecutionPlan for ScannableExec {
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
        "ScannableExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "ScannableExec does not have children".to_string(),
            ));
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "ScannableExec only supports partition 0, got {}",
                partition
            )));
        }

        let stream = match self.source.lock() {
            Ok(mut guard) => guard.scan_as_stream(),
            Err(poison) => poison.into_inner().scan_as_stream(),
        };

        let tracker = self.tracker.clone();
        let stream = stream.into_df_stream().map_ok(move |batch| {
            if let Some(ref t) = tracker {
                t.record_batch(batch.num_rows(), sample_batch_bytes(&batch));
            }
            batch
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }

    fn partition_statistics(&self, _partition: Option<usize>) -> DFResult<Arc<Statistics>> {
        Ok(Arc::new(Statistics {
            num_rows: self
                .num_rows
                .map(Precision::Exact)
                .unwrap_or(Precision::Absent),
            total_byte_size: Precision::Absent,
            column_statistics: Statistics::unknown_column(&self.schema()),
        }))
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        Ok(Arc::new(Statistics {
            num_rows: self
                .num_rows
                .map(Precision::Exact)
                .unwrap_or(Precision::Absent),
            total_byte_size: Precision::Absent,
            column_statistics: Statistics::unknown_column(&self.schema()),
        }))
    }
}

/// A DataFusion `TableProvider` wrapper that reports an inexact lower-bound row count.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(crate) struct InexactRowCountProvider {
    inner: Arc<dyn TableProvider>,
    prefix_rows: usize,
}

#[cfg_attr(not(test), allow(dead_code))]
impl InexactRowCountProvider {
    pub(crate) fn new(inner: Arc<dyn TableProvider>, prefix_rows: usize) -> Self {
        Self { inner, prefix_rows }
    }
}

#[async_trait]
impl TableProvider for InexactRowCountProvider {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.inner.schema()
    }

    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let plan = self.inner.scan(state, projection, filters, limit).await?;
        Ok(Arc::new(InexactRowCountExec::new(plan, self.prefix_rows)))
    }
}

/// An `ExecutionPlan` wrapper that preserves child schema, partitioning, and
/// execution while reporting `Precision::Inexact(prefix_rows)` for `num_rows`.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(crate) struct InexactRowCountExec {
    inner: Arc<dyn ExecutionPlan>,
    prefix_rows: usize,
}

#[cfg_attr(not(test), allow(dead_code))]
impl InexactRowCountExec {
    pub(crate) fn new(inner: Arc<dyn ExecutionPlan>, prefix_rows: usize) -> Self {
        Self { inner, prefix_rows }
    }
}

impl DisplayAs for InexactRowCountExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "InexactRowCountExec: prefix_rows={}", self.prefix_rows)
    }
}

impl ExecutionPlan for InexactRowCountExec {
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion_physical_expr::PhysicalExpr>,
        ) -> DFResult<datafusion_common::tree_node::TreeNodeRecursion>,
    ) -> DFResult<datafusion_common::tree_node::TreeNodeRecursion> {
        Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
    }

    fn name(&self) -> &str {
        "InexactRowCountExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.inner.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.inner]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(format!(
                "InexactRowCountExec expected 1 child, got {}",
                children.len()
            )));
        }
        Ok(Arc::new(Self::new(
            children.into_iter().next().unwrap(),
            self.prefix_rows,
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        self.inner.execute(partition, context)
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn partition_statistics(&self, partition: Option<usize>) -> DFResult<Arc<Statistics>> {
        #[expect(deprecated)]
        let mut stats = (*self.inner.partition_statistics(partition)?).clone();
        stats.num_rows = Precision::Inexact(self.prefix_rows);
        Ok(Arc::new(stats))
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        let mut stats = input_stats
            .first()
            .map(|s| (**s).clone())
            .unwrap_or_else(|| Statistics::new_unknown(&self.schema()));
        stats.num_rows = Precision::Inexact(self.prefix_rows);
        Ok(Arc::new(stats))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::record_batch;
    use datafusion::execution::context::SessionContext;
    use datafusion_catalog::TableProvider;
    use datafusion_common::stats::Precision;
    use futures::TryStreamExt;

    #[tokio::test]
    async fn provider_preserves_schema_statistics_and_repeated_scans() {
        let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();
        let provider = ScannableProvider::new(Box::new(vec![batch.clone()]));
        let ctx = SessionContext::new();

        assert_eq!(provider.schema(), batch.schema());
        let plan = provider.scan(&ctx.state(), None, &[], None).await.unwrap();
        assert_eq!(
            datafusion_physical_plan::statistics::StatisticsContext::new()
                .compute(&*plan, &StatisticsArgs::new())
                .unwrap()
                .num_rows,
            Precision::Exact(3)
        );
        let first: Vec<_> = plan
            .execute(0, ctx.task_ctx())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(first, vec![batch.clone()]);

        let plan = provider.scan(&ctx.state(), None, &[], None).await.unwrap();
        let second: Vec<_> = plan
            .execute(0, ctx.task_ctx())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(second, vec![batch]);
    }

    #[tokio::test]
    async fn provider_preserves_empty_source_schema() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            true,
        )]));
        let source = vec![arrow_array::RecordBatch::new_empty(schema.clone())];
        let provider = ScannableProvider::new(Box::new(source));
        assert_eq!(provider.schema(), schema);
        let ctx = SessionContext::new();
        let plan = provider.scan(&ctx.state(), None, &[], None).await.unwrap();
        assert_eq!(
            datafusion_physical_plan::statistics::StatisticsContext::new()
                .compute(&*plan, &StatisticsArgs::new())
                .unwrap()
                .num_rows,
            Precision::Exact(0)
        );
    }

    #[tokio::test]
    async fn inexact_row_count_provider_reports_inexact_statistics_and_delegates_execution() {
        let batch = record_batch!(("id", Int64, [1, 2, 3, 4, 5])).unwrap();
        let inner = Arc::new(ScannableProvider::new(Box::new(vec![batch.clone()])));
        let provider = InexactRowCountProvider::new(inner, 2);
        let ctx = SessionContext::new();

        assert_eq!(provider.schema(), batch.schema());
        let plan = provider.scan(&ctx.state(), None, &[], None).await.unwrap();
        let stats = datafusion_physical_plan::statistics::StatisticsContext::new()
            .compute(&*plan, &StatisticsArgs::new())
            .unwrap();
        assert_eq!(stats.num_rows, Precision::Inexact(2));

        let rows: Vec<_> = plan
            .execute(0, ctx.task_ctx())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(rows, vec![batch]);
    }

    #[tokio::test]
    async fn provider_applies_projection_preserves_stats_and_rescans() {
        let batch = record_batch!(("val", Int64, [10, 20]), ("id", Int64, [1, 2])).unwrap();
        let provider = ScannableProvider::new(Box::new(vec![batch.clone()]));
        let ctx = SessionContext::new();

        // 1. Projection [1] returns only [id]
        let proj_id = vec![1];
        for _ in 0..2 {
            let plan = provider
                .scan(&ctx.state(), Some(&proj_id), &[], None)
                .await
                .unwrap();
            let plan_schema = plan.schema();
            let field_names: Vec<_> = plan_schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect();
            assert_eq!(field_names, vec!["id"]);
            let stats = datafusion_physical_plan::statistics::StatisticsContext::new()
                .compute(&*plan, &StatisticsArgs::new())
                .unwrap();
            assert_eq!(stats.num_rows, Precision::Exact(2));
            let rows: Vec<_> = plan
                .execute(0, ctx.task_ctx())
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            assert_eq!(rows, vec![record_batch!(("id", Int64, [1, 2])).unwrap()]);
        }

        // 2. Reordered projection [1, 0] returns [id, val]
        let proj_reordered = vec![1, 0];
        for _ in 0..2 {
            let plan = provider
                .scan(&ctx.state(), Some(&proj_reordered), &[], None)
                .await
                .unwrap();
            let plan_schema = plan.schema();
            let field_names: Vec<_> = plan_schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect();
            assert_eq!(field_names, vec!["id", "val"]);
            let stats = datafusion_physical_plan::statistics::StatisticsContext::new()
                .compute(&*plan, &StatisticsArgs::new())
                .unwrap();
            assert_eq!(stats.num_rows, Precision::Exact(2));
            let rows: Vec<_> = plan
                .execute(0, ctx.task_ctx())
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            assert_eq!(
                rows,
                vec![record_batch!(("id", Int64, [1, 2]), ("val", Int64, [10, 20])).unwrap()]
            );
        }

        // 3. Projection None returns complete original schema [val, id]
        let plan = provider.scan(&ctx.state(), None, &[], None).await.unwrap();
        assert_eq!(plan.schema(), batch.schema());
        let rows: Vec<_> = plan
            .execute(0, ctx.task_ctx())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(rows, vec![batch]);
    }
}
