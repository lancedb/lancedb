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
use lance::dataset::ProjectionRequest;
use lance::dataset::mem_wal::DatasetMemWalExt;
use lance_arrow::json::lance_json_to_arrow_json;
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
/// path (e.g. non-stable row IDs, duplicate row IDs, RTE/LSM tables, namespace pushdown,
/// explicit `order_by`, scan memory bounds, custom filters, blob/JSON fields requiring
/// logical schema conversion, or dynamic/nested/duplicate projections).
pub(crate) async fn try_create_direct_take_plan(
    table: &NativeTable,
    request: &QueryRequest,
    options: &QueryExecutionOptions,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    request.check_filter()?;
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
    let Some(has_duplicates) = check_default_take_row_ids_filter(request.filter.as_ref(), row_ids)
    else {
        return Ok(None);
    };
    // Sampling-with-replacement requests with duplicate IDs use `TakeRestoreExec`
    // so each distinct row is read once and occurrences are gathered lazily in
    // bounded `max_batch_length` batches.
    if has_duplicates {
        return Ok(None);
    }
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

    // Validate the projection against the manifest at plan time before returning.
    let _ = dataset.take_builder(&[], ProjectionRequest::Schema(projection.clone()))?;

    let max_batch_length = options.max_batch_length as usize;
    let direct: Arc<dyn ExecutionPlan> = Arc::new(DirectTakeRowsExec::new(
        dataset,
        row_ids.clone(),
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
/// expression constructed by `TakeQuery::from_row_ids`, and report whether
/// `row_ids` contains duplicate IDs.
///
/// Returns `None` if a caller replaced or augmented `request.filter` via
/// `mut_query()`, in which case we fall back to `Scanner`.
fn check_default_take_row_ids_filter(
    filter: Option<&QueryFilter>,
    row_ids: &[u64],
) -> Option<bool> {
    let mut seen = HashSet::with_capacity(row_ids.len());
    let mut unique_ids = Vec::with_capacity(row_ids.len());
    for &id in row_ids {
        if seen.insert(id) {
            unique_ids.push(id);
        }
    }
    let has_duplicates = unique_ids.len() != row_ids.len();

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
    if column.name != ROW_ID || column.relation.is_some() {
        return None;
    }
    if in_list.list.len() != unique_ids.len() {
        return None;
    }
    for (expr, expected) in in_list.list.iter().zip(unique_ids) {
        let Expr::Literal(ScalarValue::UInt64(Some(actual)), _) = expr else {
            return None;
        };
        if *actual != expected {
            return None;
        }
    }
    Some(has_duplicates)
}

/// Whether `field` or any nested descendant is a blob field whose storage
/// schema differs from the descriptor struct returned during take.
fn field_has_blob(field: &LanceField) -> bool {
    if field.is_blob() || field.is_blob_v2() {
        return true;
    }
    field.children.iter().any(field_has_blob)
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
            if dataset_schema.fields.iter().any(field_has_blob) {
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
                if field_has_blob(field) {
                    return Ok(None);
                }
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

/// Physical execution plan that takes unique stable row IDs directly via Lance's
/// [`lance::Dataset::take_rows`] without constructing a DataFusion `Scanner` or
/// `IN` filter. Requests larger than `max_batch_length` are fetched lazily one
/// chunk at a time so downstream limits stop before reading remaining rows.
#[derive(Debug)]
struct DirectTakeRowsExec {
    dataset: Arc<lance::Dataset>,
    row_ids: Vec<u64>,
    projection: Arc<LanceSchema>,
    projection_names: Vec<String>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    max_batch_length: usize,
    metrics: ExecutionPlanMetricsSet,
}

impl DirectTakeRowsExec {
    fn new(
        dataset: Arc<lance::Dataset>,
        row_ids: Vec<u64>,
        projection: Arc<LanceSchema>,
        max_batch_length: usize,
    ) -> Self {
        let projection_names = projection
            .fields
            .iter()
            .map(|field| field.name.clone())
            .collect();
        let arrow_schema = ArrowSchema::from(projection.as_ref());
        let logical_fields: Vec<Arc<arrow_schema::Field>> = arrow_schema
            .fields()
            .iter()
            .map(|field| Arc::new(lance_json_to_arrow_json(field)))
            .collect();
        let schema: SchemaRef = Arc::new(ArrowSchema::new_with_metadata(
            logical_fields,
            arrow_schema.metadata().clone(),
        ));
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            dataset,
            row_ids,
            projection,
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
            self.row_ids.len(),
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
        let dataset = self.dataset.clone();
        let row_ids = self.row_ids.clone();
        let projection = self.projection.clone();
        let schema = self.schema.clone();
        let chunk_size = if self.max_batch_length == 0 {
            row_ids.len().max(1)
        } else {
            self.max_batch_length
        };
        let baseline_metrics = BaselineMetrics::new(&self.metrics, partition);

        struct ChunkState {
            dataset: Arc<lance::Dataset>,
            row_ids: Vec<u64>,
            projection: Arc<LanceSchema>,
            schema: SchemaRef,
            offset: usize,
            chunk_size: usize,
            emitted_any: bool,
            done: bool,
            baseline_metrics: BaselineMetrics,
        }

        let initial_state = ChunkState {
            dataset,
            row_ids,
            projection,
            schema: schema.clone(),
            offset: 0,
            chunk_size,
            emitted_any: false,
            done: false,
            baseline_metrics,
        };

        let stream = futures::stream::try_unfold(initial_state, |mut state| async move {
            if state.done {
                return Ok(None);
            }
            loop {
                if state.offset >= state.row_ids.len() {
                    state.done = true;
                    if !state.emitted_any {
                        let empty = RecordBatch::new_empty(state.schema.clone());
                        state.emitted_any = true;
                        return Ok(Some((empty, state)));
                    }
                    return Ok(None);
                }
                let end = (state.offset + state.chunk_size).min(state.row_ids.len());
                let chunk = &state.row_ids[state.offset..end];
                state.offset = end;

                let batch = {
                    let _timer = state.baseline_metrics.elapsed_compute().timer();
                    state
                        .dataset
                        .take_rows(chunk, ProjectionRequest::Schema(state.projection.clone()))
                        .await
                        .map_err(|err| DataFusionError::External(Box::new(err)))?
                };
                if batch.num_rows() > 0 {
                    state.baseline_metrics.record_output(batch.num_rows());
                    state.emitted_any = true;
                    return Ok(Some((batch, state)));
                }
            }
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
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
    use arrow_array::{
        Array, Int32Array, LargeBinaryArray, RecordBatch, RecordBatchIterator, StringArray,
        StructArray,
    };
    use arrow_schema::{DataType, Field, Fields, Schema};
    use datafusion_expr::{col, lit};
    use futures::TryStreamExt;
    use lance::dataset::WriteParams;
    use lance_arrow::ARROW_EXT_NAME_KEY;
    use lance_arrow::json::ARROW_JSON_EXT_NAME;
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

        let requested = vec![row_ids[&4], row_ids[&1], u64::MAX, row_ids[&0]];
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
        assert!(analyzed.contains("output_rows=3"));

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
            vec![Some("src_4"), Some("src_1"), Some("src_0")]
        );
        assert_eq!(
            actual["label"]
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some("lbl_4"), Some("lbl_1"), Some("lbl_0")]
        );
        assert_eq!(
            actual[ROW_ID]
                .as_primitive::<UInt64Type>()
                .values()
                .as_ref(),
            &[row_ids[&4], row_ids[&1], row_ids[&0]]
        );
        assert_eq!(actual[ROW_ADDR].len(), 3);
    }

    #[tokio::test]
    async fn test_direct_take_after_delete_compaction_and_historical_checkout() {
        let dir = tempdir().unwrap();
        let (table, row_ids) = create_take_table(&dir, true).await;
        let v_before_delete = table.version().await.unwrap();

        table.delete("id = 1").await.unwrap();
        table.optimize(OptimizeAction::All).await.unwrap();

        let take = table
            .take_row_ids(vec![row_ids[&5], row_ids[&1], row_ids[&2]])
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
            &[5, 2]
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
    async fn test_direct_take_rejects_invalid_filter() {
        let dir = tempdir().unwrap();
        let (table, ids) = create_take_table(&dir, true).await;
        let take = table
            .take_row_ids(vec![ids[&1]])
            .only_if("id = 'unterminated");
        assert!(take.current_request().check_filter().is_err());

        assert!(
            take.explain_plan(false).await.is_err(),
            "explain_plan must reject invalid filter"
        );
        assert!(
            take.create_plan(Default::default()).await.is_err(),
            "create_plan must reject invalid filter"
        );
        let direct = match take.execute().await {
            Err(err) => Err(err),
            Ok(stream) => stream.try_collect::<Vec<_>>().await,
        };
        assert!(
            direct.is_err(),
            "direct execution accepted invalid filter: {direct:?}"
        );
    }

    #[tokio::test]
    async fn test_direct_take_blob_and_json_schema_match_output() {
        // Top-level blob column falls back so advertised schema matches descriptor batch.
        let dir = tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let blob_schema = Arc::new(Schema::new(vec![
            Field::new("payload", DataType::LargeBinary, false).with_metadata(HashMap::from([(
                "lance-encoding:blob".into(),
                "true".into(),
            )])),
        ]));
        let blob_batch = RecordBatch::try_new(
            blob_schema,
            vec![Arc::new(LargeBinaryArray::from(vec![b"abc".as_slice()]))],
        )
        .unwrap();
        let blob_table = conn
            .create_table("blob_v1", blob_batch)
            .write_options(WriteOptions {
                lance_write_params: Some(WriteParams {
                    enable_stable_row_ids: true,
                    ..Default::default()
                }),
            })
            .execute()
            .await
            .unwrap();
        let blob_take = blob_table.take_row_ids(vec![0]);
        let blob_plan = blob_take.create_plan(Default::default()).await.unwrap();
        let blob_batches = blob_take
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(blob_plan.schema(), blob_batches[0].schema());

        // Top-level and nested JSON columns fall back so advertised schema matches output.
        let json_field = Field::new("payload", DataType::Utf8, false).with_metadata(HashMap::from(
            [(ARROW_EXT_NAME_KEY.into(), ARROW_JSON_EXT_NAME.into())],
        ));
        let nested_fields = Fields::from(vec![json_field.clone()]);
        let json_schema = Arc::new(Schema::new(vec![
            json_field,
            Field::new("wrapped", DataType::Struct(nested_fields.clone()), false),
        ]));
        let json_arr = Arc::new(StringArray::from(vec![r#"{"a":1}"#]));
        let struct_arr = Arc::new(StructArray::new(
            nested_fields,
            vec![json_arr.clone()],
            None,
        ));
        let json_batch = RecordBatch::try_new(json_schema, vec![json_arr, struct_arr]).unwrap();
        let json_table = conn
            .create_table("json_schema", json_batch)
            .write_options(WriteOptions {
                lance_write_params: Some(WriteParams {
                    enable_stable_row_ids: true,
                    ..Default::default()
                }),
            })
            .execute()
            .await
            .unwrap();
        for selection in [
            Select::All,
            Select::columns(&["payload"]),
            Select::columns(&["wrapped"]),
        ] {
            let take = json_table.take_row_ids(vec![0]).select(selection);
            let plan = take.create_plan(Default::default()).await.unwrap();
            let batches = take
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(plan.schema(), batches[0].schema());
        }
    }

    #[tokio::test]
    async fn test_direct_take_duplicate_and_large_unique_memory_bounded() {
        let dir = tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::LargeBinary,
            false,
        )]));
        let payload = vec![7u8; 8192];
        let payloads: Vec<&[u8]> = (0..256).map(|_| payload.as_slice()).collect();
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(LargeBinaryArray::from(payloads))]).unwrap();
        let table = conn
            .create_table("payloads", batch)
            .write_options(WriteOptions {
                lance_write_params: Some(WriteParams {
                    enable_stable_row_ids: true,
                    ..Default::default()
                }),
            })
            .execute()
            .await
            .unwrap();

        let options = QueryExecutionOptions {
            max_batch_length: 32,
            ..Default::default()
        };
        let mut fallback_options = options.clone();
        fallback_options.batch_readahead = Some(1);

        // Duplicate requests fall back to TakeRestoreExec and stay memory-bounded.
        let dup_take = table.take_row_ids(vec![0; 8192]).limit(1);
        assert!(
            dup_take
                .explain_plan(false)
                .await
                .unwrap()
                .contains("TakeRestoreExec")
        );
        let fallback = dup_take
            .execute_with_options(fallback_options)
            .await
            .unwrap()
            .try_next()
            .await
            .unwrap()
            .unwrap();
        let direct = dup_take
            .execute_with_options(options.clone())
            .await
            .unwrap()
            .try_next()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(direct.num_rows(), 1);
        assert!(
            direct.column(0).get_buffer_memory_size()
                <= fallback.column(0).get_buffer_memory_size() * 2,
            "one output row retains all duplicate payloads"
        );

        // Large unique requests on DirectTakeRowsExec fetch lazily in max_batch_length chunks.
        let unique_ids: Vec<u64> = (0..256).collect();
        let unique_take = table.take_row_ids(unique_ids).limit(1);
        assert!(
            unique_take
                .explain_plan_with_options(false, options.clone())
                .await
                .unwrap()
                .contains("DirectTakeRowsExec")
        );
        let unique_batch = unique_take
            .execute_with_options(options)
            .await
            .unwrap()
            .try_next()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(unique_batch.num_rows(), 1);
        // Chunk size 32 * 8192 bytes ~= 262 KB, far less than all 256 rows (~2 MB).
        assert!(
            unique_batch.column(0).get_buffer_memory_size() <= 32 * 8192 + 4096,
            "lazy chunking materialized unread rows: {} bytes",
            unique_batch.column(0).get_buffer_memory_size()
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
