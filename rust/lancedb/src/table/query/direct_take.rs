// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Schema as ArrowSchema, SchemaRef};
use datafusion_common::{DataFusionError, Result as DataFusionResult, ScalarValue};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_expr::Expr;
use datafusion_physical_expr::EquivalenceProperties;
use datafusion_physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion_physical_plan::limit::GlobalLimitExec;
use datafusion_physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use futures::TryStreamExt;
use lance::dataset::mem_wal::DatasetMemWalExt;
use lance::dataset::{ProjectionRequest, TakeBuilder};
use lance_core::datatypes::{Field as LanceField, Schema as LanceSchema};
use lance_core::{ROW_ADDR_FIELD, ROW_ID, ROW_ID_FIELD};

use crate::connection::NamespaceClientPushdownOperation;
use crate::error::Result;
use crate::query::{QueryExecutionOptions, QueryFilter, QueryRequest, Select};
use crate::table::NativeTable;

/// Build a direct `Dataset::take_rows` execution plan when a `TakeQuery::from_row_ids`
/// request is eligible for the native stable-row-ID fast path.
///
/// Returns `Ok(None)` when the request must use the general `Scanner` + `TakeRestoreExec`
/// path (e.g. non-stable row IDs, RTE/LSM tables, namespace pushdown, explicit `order_by`,
/// scan memory bounds, custom filters, or dynamic/nested/duplicate projections).
pub(crate) async fn try_create_direct_take_plan(
    table: &NativeTable,
    request: &QueryRequest,
    options: &QueryExecutionOptions,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if options.has_scan_memory_bounds() {
        return Ok(None);
    }
    if request.take_offsets.is_some() {
        return Ok(None);
    }
    let Some(row_ids) = request.take_row_ids.as_ref() else {
        return Ok(None);
    };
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
    if !is_default_take_row_ids_filter(request.filter.as_ref(), row_ids) {
        return Ok(None);
    }
    if table
        .pushdown_operations
        .contains(&NamespaceClientPushdownOperation::QueryTable)
        && table.namespace_client.is_some()
        && table.dataset.current_branch().is_none()
        && table.dataset.time_travel_version().is_none()
    {
        return Ok(None);
    }

    let dataset = table.dataset.get().await?;
    let has_spec = dataset.mem_wal_index_details().await?.is_some();
    if request.use_rte == Some(true) || (request.use_rte.is_none() && has_spec) {
        return Ok(None);
    }
    if !dataset.manifest().uses_stable_row_ids() {
        return Ok(None);
    }

    let Some(projection) = build_direct_projection(
        dataset.schema(),
        &request.select,
        request.with_row_id,
        request.with_row_address,
    )?
    else {
        return Ok(None);
    };

    let take_builder =
        dataset.take_builder(row_ids, ProjectionRequest::Schema(projection.clone()))?;
    let max_batch_length = options.max_batch_length as usize;
    let direct: Arc<dyn ExecutionPlan> = Arc::new(DirectTakeRowsExec::new(
        take_builder,
        row_ids.len(),
        projection,
        max_batch_length,
    ));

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

/// Confirm that `filter` is either absent or the unmodified `_rowid IN (...)`
/// expression constructed by `TakeQuery::from_row_ids`. If a caller replaced or
/// augmented `request.filter` via `mut_query()`, we fall back to `Scanner`.
fn is_default_take_row_ids_filter(filter: Option<&QueryFilter>, row_ids: &[u64]) -> bool {
    let Some(filter) = filter else {
        return true;
    };
    let QueryFilter::Datafusion(Expr::InList(in_list)) = filter else {
        return false;
    };
    if in_list.negated {
        return false;
    }
    let Expr::Column(column) = in_list.expr.as_ref() else {
        return false;
    };
    if column.name != ROW_ID || column.relation.is_some() {
        return false;
    }

    let mut seen = HashSet::with_capacity(row_ids.len());
    let mut unique_ids = row_ids.iter().copied().filter(|id| seen.insert(*id));
    for expr in &in_list.list {
        let Some(expected) = unique_ids.next() else {
            return false;
        };
        let Expr::Literal(ScalarValue::UInt64(Some(actual)), _) = expr else {
            return false;
        };
        if *actual != expected {
            return false;
        }
    }
    unique_ids.next().is_none()
}

/// Build a `lance_core::datatypes::Schema` projection directly from top-level
/// schema fields (avoiding SQL/path parsing), preserving exact requested column
/// order and `with_row_id` / `with_row_address` placement semantics.
fn build_direct_projection(
    dataset_schema: &LanceSchema,
    select: &Select,
    with_row_id: bool,
    with_row_address: bool,
) -> Result<Option<Arc<LanceSchema>>> {
    let mut fields = match select {
        Select::All => {
            if dataset_schema.fields.is_empty() {
                return Ok(None);
            }
            if !with_row_id && !with_row_address {
                return Ok(Some(Arc::new(dataset_schema.clone())));
            }
            dataset_schema.fields.clone()
        }
        Select::Columns(columns) => {
            if columns.is_empty() {
                return Ok(None);
            }
            let mut seen = HashSet::with_capacity(columns.len());
            let mut selected = Vec::with_capacity(
                columns.len() + usize::from(with_row_id) + usize::from(with_row_address),
            );
            for col in columns {
                if !seen.insert(col.as_str()) {
                    return Ok(None);
                }
                if col == ROW_ID {
                    // When `with_row_id()` is also set, `_rowid` is placed at the end
                    // to match `TakeQuery::prepare_take_lookup`.
                    if !with_row_id {
                        selected.push(LanceField::try_from(ROW_ID_FIELD.clone())?);
                    }
                    continue;
                }
                let Some(field) = dataset_schema.fields.iter().find(|f| f.name == *col) else {
                    return Ok(None);
                };
                selected.push(field.clone());
            }
            selected
        }
        Select::Dynamic(_) | Select::Expr(_) => return Ok(None),
    };

    if with_row_id {
        fields.push(LanceField::try_from(ROW_ID_FIELD.clone())?);
    }
    if with_row_address {
        fields.push(LanceField::try_from(ROW_ADDR_FIELD.clone())?);
    }

    Ok(Some(Arc::new(LanceSchema {
        fields,
        metadata: dataset_schema.metadata.clone(),
    })))
}

fn slice_batch(batch: RecordBatch, max_batch_length: usize) -> Vec<RecordBatch> {
    if batch.num_rows() == 0 || max_batch_length == 0 || batch.num_rows() <= max_batch_length {
        return vec![batch];
    }
    let mut slices = Vec::with_capacity(batch.num_rows().div_ceil(max_batch_length));
    let mut offset = 0;
    while offset < batch.num_rows() {
        let len = (batch.num_rows() - offset).min(max_batch_length);
        slices.push(batch.slice(offset, len));
        offset += len;
    }
    slices
}

/// Physical execution plan that takes stable row IDs directly via Lance's
/// [`TakeBuilder`] without constructing a DataFusion `Scanner` or `IN` filter.
#[derive(Debug)]
struct DirectTakeRowsExec {
    take_builder: TakeBuilder,
    row_id_count: usize,
    projection_names: Vec<String>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    max_batch_length: usize,
    metrics: ExecutionPlanMetricsSet,
}

impl DirectTakeRowsExec {
    fn new(
        take_builder: TakeBuilder,
        row_id_count: usize,
        projection: Arc<LanceSchema>,
        max_batch_length: usize,
    ) -> Self {
        let projection_names = projection
            .fields
            .iter()
            .map(|field| field.name.clone())
            .collect();
        let schema: SchemaRef = Arc::new(ArrowSchema::from(projection.as_ref()));
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            take_builder,
            row_id_count,
            projection_names,
            schema,
            properties,
            max_batch_length,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl DisplayAs for DirectTakeRowsExec {
    fn fmt_as(&self, _display_type: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "DirectTakeRowsExec: row_ids={}, projection=[{}]",
            self.row_id_count,
            self.projection_names.join(", ")
        )
    }
}

impl ExecutionPlan for DirectTakeRowsExec {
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
        "DirectTakeRowsExec"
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
                "DirectTakeRowsExec expected no children, got {}",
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
                "DirectTakeRowsExec cannot execute partition {partition}; expected partition 0"
            )));
        }
        let take_builder = self.take_builder.clone();
        let max_batch_length = self.max_batch_length;
        let baseline_metrics = BaselineMetrics::new(&self.metrics, partition);

        let stream = futures::stream::once(async move {
            let _timer = baseline_metrics.elapsed_compute().timer();
            let batch = take_builder
                .execute()
                .await
                .map_err(|err| DataFusionError::External(Box::new(err)))?;
            let batches = slice_batch(batch, max_batch_length);
            for batch in &batches {
                baseline_metrics.record_output(batch.num_rows());
            }
            Ok::<_, DataFusionError>(batches)
        })
        .map_ok(|batches| futures::stream::iter(batches.into_iter().map(Ok)))
        .try_flatten();

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            stream,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::compute::concat_batches;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int32Type, UInt64Type};
    use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use datafusion_expr::{col, lit};
    use futures::TryStreamExt;
    use lance::dataset::WriteParams;
    use lance_core::{ROW_ADDR, ROW_ID};
    use tempfile::tempdir;

    use crate::connect;
    use crate::query::{
        ColumnOrdering, ExecutableQuery, HasQuery, QueryBase, QueryExecutionOptions, QueryFilter,
        Select,
    };
    use crate::table::{OptimizeAction, WriteOptions};

    async fn create_take_table(
        dir: &tempfile::TempDir,
        stable: bool,
    ) -> (crate::Table, HashMap<i32, u64>) {
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("label", DataType::Utf8, false),
            Field::new("source", DataType::Utf8, false),
        ]));
        let make_batch = |ids: &[i32]| {
            let labels: Vec<String> = ids.iter().map(|i| format!("lbl_{i}")).collect();
            let sources: Vec<String> = ids.iter().map(|i| format!("src_{i}")).collect();
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(ids.to_vec())),
                    Arc::new(StringArray::from(labels)),
                    Arc::new(StringArray::from(sources)),
                ],
            )
            .unwrap()
        };
        let opts = || WriteOptions {
            lance_write_params: Some(WriteParams {
                enable_stable_row_ids: stable,
                ..Default::default()
            }),
        };
        let r1: Box<dyn arrow_array::RecordBatchReader + Send> = Box::new(
            RecordBatchIterator::new(vec![Ok(make_batch(&[0, 1, 2]))], schema.clone()),
        );
        let table = conn
            .create_table("items", r1)
            .write_options(opts())
            .execute()
            .await
            .unwrap();
        let r2: Box<dyn arrow_array::RecordBatchReader + Send> = Box::new(
            RecordBatchIterator::new(vec![Ok(make_batch(&[3, 4, 5]))], schema.clone()),
        );
        table.add(r2).write_options(opts()).execute().await.unwrap();

        let batches = table
            .query()
            .select(Select::columns(&["id"]))
            .with_row_id()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let combined = concat_batches(&batches[0].schema(), &batches).unwrap();
        let map = combined["id"]
            .as_primitive::<Int32Type>()
            .values()
            .iter()
            .copied()
            .zip(
                combined[ROW_ID]
                    .as_primitive::<UInt64Type>()
                    .values()
                    .iter()
                    .copied(),
            )
            .collect();
        (table, map)
    }

    #[tokio::test]
    async fn test_direct_take_plan_projection_order_and_metadata_columns() {
        let dir = tempdir().unwrap();
        let (table, row_ids) = create_take_table(&dir, true).await;

        let requested = vec![row_ids[&4], row_ids[&1], row_ids[&4], u64::MAX, row_ids[&0]];
        let mut take = table
            .take_row_ids(requested)
            .select(Select::columns(&["source", "label"]))
            .with_row_id();
        take.mut_query().with_row_address = true;

        let explained = take.explain_plan(false).await.unwrap();
        assert!(
            explained.contains("DirectTakeRowsExec"),
            "expected DirectTakeRowsExec, got:\n{explained}"
        );
        assert!(!explained.contains("TakeRestoreExec"));

        let analyzed = take.analyze_plan().await.unwrap();
        assert!(analyzed.contains("DirectTakeRowsExec"));
        assert!(analyzed.contains("output_rows=4"));

        let plan = take.create_plan(Default::default()).await.unwrap();
        let batches = take
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let actual = concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(actual.schema(), plan.schema());
        assert_eq!(
            actual
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            vec!["source", "label", ROW_ID, ROW_ADDR]
        );
        assert_eq!(
            actual["source"]
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some("src_4"), Some("src_1"), Some("src_4"), Some("src_0")]
        );
        assert_eq!(
            actual["label"]
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some("lbl_4"), Some("lbl_1"), Some("lbl_4"), Some("lbl_0")]
        );
        assert_eq!(
            actual[ROW_ID]
                .as_primitive::<UInt64Type>()
                .values()
                .as_ref(),
            &[row_ids[&4], row_ids[&1], row_ids[&4], row_ids[&0]]
        );
        assert_eq!(actual[ROW_ADDR].len(), 4);
    }

    #[tokio::test]
    async fn test_direct_take_after_delete_compaction_and_historical_checkout() {
        let dir = tempdir().unwrap();
        let (table, row_ids) = create_take_table(&dir, true).await;
        let v_before_delete = table.version().await.unwrap();

        table.delete("id = 1").await.unwrap();
        table.optimize(OptimizeAction::All).await.unwrap();

        let take = table
            .take_row_ids(vec![row_ids[&5], row_ids[&1], row_ids[&2], row_ids[&5]])
            .select(Select::columns(&["id"]));
        assert!(
            take.explain_plan(false)
                .await
                .unwrap()
                .contains("DirectTakeRowsExec")
        );
        let batches = take
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let actual = concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(
            actual["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[5, 2, 5]
        );

        // Historical snapshot still sees the row deleted in a later version.
        table.checkout(v_before_delete).await.unwrap();
        let hist_take = table
            .take_row_ids(vec![row_ids[&1], row_ids[&5]])
            .select(Select::columns(&["id"]));
        assert!(
            hist_take
                .explain_plan(false)
                .await
                .unwrap()
                .contains("DirectTakeRowsExec")
        );
        let hist_batches = hist_take
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let hist_actual = concat_batches(&hist_batches[0].schema(), &hist_batches).unwrap();
        assert_eq!(
            hist_actual["id"]
                .as_primitive::<Int32Type>()
                .values()
                .as_ref(),
            &[1, 5]
        );
    }

    #[tokio::test]
    async fn test_direct_take_all_missing_returns_single_empty_batch() {
        let dir = tempdir().unwrap();
        let (table, _) = create_take_table(&dir, true).await;

        let take = table
            .take_row_ids(vec![u64::MAX, u64::MAX - 1])
            .select(Select::columns(&["label", "id"]));
        assert!(
            take.explain_plan(false)
                .await
                .unwrap()
                .contains("DirectTakeRowsExec")
        );
        let batches = take
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 0);
        assert_eq!(
            batches[0]
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            vec!["label", "id"]
        );
    }

    #[tokio::test]
    async fn test_direct_take_fallbacks_preserve_scanner_path() {
        let dir = tempdir().unwrap();
        let (stable_table, stable_ids) = create_take_table(&dir, true).await;

        // 1. Explicit order_by falls back.
        let ordered = stable_table
            .take_row_ids(vec![stable_ids[&4], stable_ids[&1]])
            .order_by(Some(vec![ColumnOrdering::asc_nulls_first(
                "id".to_string(),
            )]));
        assert!(
            ordered
                .explain_plan(false)
                .await
                .unwrap()
                .contains("TakeRestoreExec")
        );

        // 2. Dynamic projection falls back.
        let dynamic = stable_table
            .take_row_ids(vec![stable_ids[&4], stable_ids[&1]])
            .select(Select::dynamic(&[("doubled", "id * 2")]));
        assert!(
            dynamic
                .explain_plan(false)
                .await
                .unwrap()
                .contains("TakeRestoreExec")
        );

        // 3. Duplicate column projection falls back to Scanner and preserves its error.
        let dup_col = stable_table
            .take_row_ids(vec![stable_ids[&4]])
            .select(Select::columns(&["id", "id"]));
        let dup_err = dup_col
            .explain_plan(false)
            .await
            .expect_err("duplicate column selection must preserve Scanner validation error");
        assert!(
            dup_err.to_string().contains("Duplicate column name"),
            "unexpected error: {dup_err}"
        );

        // 4. Scan memory bounds fall back.
        let bounded = stable_table
            .take_row_ids(vec![stable_ids[&4]])
            .select(Select::columns(&["id"]));
        let bounded_plan = bounded
            .explain_plan_with_options(
                false,
                QueryExecutionOptions {
                    batch_readahead: Some(2),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(bounded_plan.contains("TakeRestoreExec"));

        // 5. Caller-modified filter falls back instead of ignoring the custom filter.
        let mut custom_filter = stable_table
            .take_row_ids(vec![stable_ids[&4], stable_ids[&1]])
            .select(Select::columns(&["id"]));
        custom_filter.mut_query().filter = Some(QueryFilter::Datafusion(col("id").eq(lit(4i32))));
        assert!(
            custom_filter
                .explain_plan(false)
                .await
                .unwrap()
                .contains("TakeRestoreExec")
        );
        let batches = custom_filter
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let actual = concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(
            actual["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[4]
        );

        // 6. Legacy (non-stable-row-ID) table falls back.
        let legacy_dir = tempdir().unwrap();
        let (legacy_table, legacy_ids) = create_take_table(&legacy_dir, false).await;
        let legacy_take = legacy_table
            .take_row_ids(vec![legacy_ids[&3], legacy_ids[&0]])
            .select(Select::columns(&["id"]));
        assert!(
            legacy_take
                .explain_plan(false)
                .await
                .unwrap()
                .contains("TakeRestoreExec")
        );
    }
}
