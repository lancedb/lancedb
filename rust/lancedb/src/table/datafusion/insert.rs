// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! DataFusion ExecutionPlan for inserting data into LanceDB tables.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use arrow_array::{RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion_common::{DataFusionError, Result as DataFusionResult};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_expr::{EquivalenceProperties, Partitioning};
use datafusion_physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion_physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use futures::StreamExt;
use lance::Dataset;
use lance::dataset::transaction::{Operation, Transaction};
use lance::dataset::{CommitBuilder, InsertBuilder, WriteParams, WriteProgressFn};
use lance::io::exec::utils::InstrumentedRecordBatchStreamAdapter;
use lance_table::format::Fragment;

use crate::table::dataset::DatasetConsistencyWrapper;
use crate::table::write_progress::WriteProgressTracker;

pub(crate) static COUNT_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    Arc::new(ArrowSchema::new(vec![Field::new(
        "count",
        DataType::UInt64,
        false,
    )]))
});

fn operation_fragments(operation: &Operation) -> &[Fragment] {
    match operation {
        Operation::Append { fragments } => fragments,
        Operation::Overwrite { fragments, .. } => fragments,
        _ => &[],
    }
}

fn count_rows_from_operation(operation: &Operation) -> u64 {
    operation_fragments(operation)
        .iter()
        .map(|f| f.num_rows().unwrap_or(0) as u64)
        .sum()
}

fn operation_fragments_mut(operation: &mut Operation) -> &mut Vec<Fragment> {
    match operation {
        Operation::Append { fragments } => fragments,
        Operation::Overwrite { fragments, .. } => fragments,
        _ => panic!("Unsupported operation type for getting mutable fragments"),
    }
}

fn merge_transactions(mut transactions: Vec<Transaction>) -> Option<Transaction> {
    let mut first = transactions.pop()?;

    for txn in transactions {
        let first_fragments = operation_fragments_mut(&mut first.operation);
        let txn_fragments = operation_fragments(&txn.operation);
        first_fragments.extend_from_slice(txn_fragments);
    }

    Some(first)
}

/// ExecutionPlan for inserting data into a native LanceDB table.
///
/// This plan executes inserts by:
/// 1. Each partition writes data independently using InsertBuilder::execute_uncommitted_stream
/// 2. The last partition to complete commits all transactions atomically
/// 3. Returns the count of inserted rows per partition
#[derive(Debug)]
pub struct InsertExec {
    ds_wrapper: DatasetConsistencyWrapper,
    dataset: Arc<Dataset>,
    input: Arc<dyn ExecutionPlan>,
    write_params: WriteParams,
    tracker: Option<Arc<WriteProgressTracker>>,
    properties: Arc<PlanProperties>,
    partial_transactions: Arc<Mutex<Vec<Transaction>>>,
    metrics: ExecutionPlanMetricsSet,
}

impl InsertExec {
    pub fn new(
        ds_wrapper: DatasetConsistencyWrapper,
        dataset: Arc<Dataset>,
        input: Arc<dyn ExecutionPlan>,
        write_params: WriteParams,
    ) -> Self {
        Self::new_with_tracker(ds_wrapper, dataset, input, write_params, None)
    }

    pub(crate) fn new_with_tracker(
        ds_wrapper: DatasetConsistencyWrapper,
        dataset: Arc<Dataset>,
        input: Arc<dyn ExecutionPlan>,
        write_params: WriteParams,
        tracker: Option<Arc<WriteProgressTracker>>,
    ) -> Self {
        let schema = COUNT_SCHEMA.clone();
        let num_partitions = input.output_partitioning().partition_count();
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(num_partitions),
            EmissionType::Final,
            Boundedness::Bounded,
        );

        Self {
            ds_wrapper,
            dataset,
            input,
            write_params,
            tracker,
            properties: Arc::new(properties),
            partial_transactions: Arc::new(Mutex::new(Vec::with_capacity(num_partitions))),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl DisplayAs for InsertExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "InsertExec: mode={:?}", self.write_params.mode)
            }
            DisplayFormatType::TreeRender => {
                write!(f, "InsertExec")
            }
        }
    }
}

impl ExecutionPlan for InsertExec {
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
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![false]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(
                "InsertExec requires exactly one child".to_string(),
            ));
        }
        Ok(Arc::new(Self::new_with_tracker(
            self.ds_wrapper.clone(),
            self.dataset.clone(),
            children[0].clone(),
            self.write_params.clone(),
            self.tracker.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let input_stream = self.input.execute(partition, context)?;
        let input_plan = self.input.clone();
        let dataset = self.dataset.clone();
        let mut write_params = self.write_params.clone();
        let partial_transactions = self.partial_transactions.clone();
        let total_partitions = self.input.output_partitioning().partition_count();
        let ds_wrapper = self.ds_wrapper.clone();
        let tracker = self.tracker.clone();

        let output_bytes = MetricBuilder::new(&self.metrics).output_bytes(partition);
        let input_schema = input_stream.schema();
        let declared: Vec<String> = crate::table::computed_columns::computed_columns(
            &arrow_schema::Schema::from(self.dataset.schema()),
        )
        .into_iter()
        .map(|declaration| declaration.name)
        .collect();
        let input_stream: SendableRecordBatchStream =
            Box::pin(InstrumentedRecordBatchStreamAdapter::new(
                input_schema,
                input_stream.map(move |batch| {
                    let batch = batch?;
                    crate::table::computed_columns::ensure_batch_writes_no_computed_values(
                        &declared, &batch,
                    )
                    .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;
                    output_bytes.add(batch.get_array_memory_size());
                    Ok(batch)
                }),
                partition,
                &self.metrics,
            ));

        let stream = futures::stream::once(async move {
            // Source blob snapshots must outlive the final target commit, not
            // only the consumption of the input stream.
            let _input_plan = input_plan;
            if let Some(tracker) = tracker
                && write_params.write_progress.is_none()
            {
                let last_bytes = Arc::new(AtomicU64::new(0));
                write_params.write_progress = Some(WriteProgressFn::new(move |stats| {
                    let previous = last_bytes.swap(stats.bytes_written, Ordering::Relaxed);
                    if stats.bytes_written > previous {
                        let delta =
                            usize::try_from(stats.bytes_written - previous).unwrap_or(usize::MAX);
                        tracker.record_bytes(delta);
                    }
                }));
            }

            let transaction = InsertBuilder::new(dataset.clone())
                .with_params(&write_params)
                .execute_uncommitted_stream(input_stream)
                .await?;

            let num_rows = count_rows_from_operation(&transaction.operation);

            let to_commit = {
                // Don't hold the lock over an await point.
                let mut txns = partial_transactions
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                txns.push(transaction);
                if txns.len() == total_partitions {
                    Some(std::mem::take(&mut *txns))
                } else {
                    None
                }
            };

            if let Some(transactions) = to_commit
                && let Some(merged_txn) = merge_transactions(transactions)
            {
                #[cfg(feature = "test-fixtures")]
                commit_hook::before_commit().await;

                // Commit and publish the new dataset version in a task that is
                // *not* owned by the caller's future. If the caller cancels
                // while the commit is in flight, dropping this handle detaches
                // the task instead of aborting it, so a commit that landed on
                // storage still refreshes the shared table handle. Without this
                // the handle can stay stale ("committed but invisible") until
                // the next successful write or a re-open.
                let commit_dataset = dataset.clone();
                let commit_wrapper = ds_wrapper.clone();
                let commit_task = tokio::spawn(async move {
                    let new_dataset = CommitBuilder::new(commit_dataset)
                        .execute(merged_txn)
                        .await?;
                    #[cfg(feature = "test-fixtures")]
                    commit_hook::commit_before_update().await;
                    commit_wrapper.update(new_dataset);
                    #[cfg(feature = "test-fixtures")]
                    commit_hook::after_commit().await;
                    Ok::<(), lance::Error>(())
                });
                commit_task
                    .await
                    .map_err(|join_error| DataFusionError::External(Box::new(join_error)))?
                    .map_err(|err| DataFusionError::External(Box::new(err)))?;
            }

            Ok(RecordBatch::try_new(
                COUNT_SCHEMA.clone(),
                vec![Arc::new(UInt64Array::from(vec![num_rows]))],
            )?)
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            COUNT_SCHEMA.clone(),
            stream,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use std::vec;

    use super::*;
    use arrow_array::{RecordBatchIterator, record_batch};
    use datafusion::prelude::SessionContext;
    use datafusion_catalog::MemTable;
    use tempfile::tempdir;

    use crate::connect;

    #[tokio::test]
    async fn test_insert_via_sql() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let db = connect(uri).execute().await.unwrap();

        // Create initial table
        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        let table = db
            .create_table("test_insert", batch)
            .execute()
            .await
            .unwrap();

        // Verify initial count
        assert_eq!(table.count_rows(None).await.unwrap(), 3);

        let ctx = SessionContext::new();
        let provider =
            crate::table::datafusion::BaseTableAdapter::try_new(table.base_table().clone())
                .await
                .unwrap();
        ctx.register_table("test_insert", Arc::new(provider))
            .unwrap();

        ctx.sql("INSERT INTO test_insert VALUES (4), (5), (6)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        // Verify final count
        table.checkout_latest().await.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 6);
    }

    #[tokio::test]
    async fn test_insert_overwrite_via_sql() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let db = connect(uri).execute().await.unwrap();

        // Create initial table with 3 rows
        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        let table = db
            .create_table("test_overwrite", batch)
            .execute()
            .await
            .unwrap();

        assert_eq!(table.count_rows(None).await.unwrap(), 3);

        let ctx = SessionContext::new();
        let provider =
            crate::table::datafusion::BaseTableAdapter::try_new(table.base_table().clone())
                .await
                .unwrap();
        ctx.register_table("test_overwrite", Arc::new(provider))
            .unwrap();

        ctx.sql("INSERT OVERWRITE INTO test_overwrite VALUES (10), (20)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        // Verify: should have 2 rows (overwritten, not appended)
        table.checkout_latest().await.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn test_insert_empty_batch() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let db = connect(uri).execute().await.unwrap();

        // Create initial table
        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        let table = db
            .create_table("test_empty", batch)
            .execute()
            .await
            .unwrap();

        assert_eq!(table.count_rows(None).await.unwrap(), 3);

        let ctx = SessionContext::new();
        let provider =
            crate::table::datafusion::BaseTableAdapter::try_new(table.base_table().clone())
                .await
                .unwrap();
        ctx.register_table("test_empty", Arc::new(provider))
            .unwrap();

        let source_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int32,
            false,
        )]));
        // Empty batches
        let source_reader: Box<dyn arrow_array::RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(
                std::iter::empty::<Result<RecordBatch, arrow_schema::ArrowError>>(),
                source_schema,
            ));
        let source_table = db
            .create_table("empty_source", source_reader)
            .execute()
            .await
            .unwrap();
        let source_provider =
            crate::table::datafusion::BaseTableAdapter::try_new(source_table.base_table().clone())
                .await
                .unwrap();
        ctx.register_table("empty_source", Arc::new(source_provider))
            .unwrap();

        // Execute INSERT with empty source
        ctx.sql("INSERT INTO test_empty SELECT * FROM empty_source")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        // Verify: should still have 3 rows (nothing inserted)
        table.checkout_latest().await.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 3);
    }

    #[tokio::test]
    async fn test_insert_multiple_batches() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let db = connect(uri).execute().await.unwrap();

        // Create initial table
        let batch = record_batch!(("id", Int32, [1])).unwrap();
        let schema = batch.schema();
        let table = db
            .create_table("test_multi_batch", batch)
            .execute()
            .await
            .unwrap();

        let ctx = SessionContext::new();
        let provider =
            crate::table::datafusion::BaseTableAdapter::try_new(table.base_table().clone())
                .await
                .unwrap();
        ctx.register_table("test_multi_batch", Arc::new(provider))
            .unwrap();

        // Memtable with multiple batches and multiple partitions
        let source_table = MemTable::try_new(
            schema.clone(),
            vec![
                // Partition 0
                vec![
                    record_batch!(("id", Int32, [2, 3])).unwrap(),
                    record_batch!(("id", Int32, [4, 5])).unwrap(),
                ],
                // Partition 1
                vec![record_batch!(("id", Int32, [6, 7, 8])).unwrap()],
            ],
        )
        .unwrap();
        ctx.register_table("multi_batch_source", Arc::new(source_table))
            .unwrap();

        ctx.sql("INSERT INTO test_multi_batch SELECT * FROM multi_batch_source")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        // Verify: should have 1 + 2 + 2 + 3 = 8 rows
        table.checkout_latest().await.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 8);
    }
}

/// Deterministic barriers around the commit step, for cancellation tests.
///
/// Enabled only with the `test-fixtures` feature: a test installs a hook, the
/// last partition blocks before/after `CommitBuilder::execute`, and the test
/// decides when (and whether) the commit proceeds.
#[cfg(feature = "test-fixtures")]
pub mod commit_hook {
    use std::sync::{Arc, Mutex, OnceLock};

    use tokio::sync::Semaphore;

    /// Barrier pair for one commit step.
    ///
    /// `*_reached` gains a permit when the writer arrives; the writer then
    /// waits for a permit on `*_gate` before continuing.
    pub struct CommitHook {
        pub before_reached: Arc<Semaphore>,
        pub before_gate: Arc<Semaphore>,
        pub after_reached: Arc<Semaphore>,
        pub after_gate: Arc<Semaphore>,
        /// Between a successful commit and the in-memory wrapper update.
        pub commit_before_update_reached: Arc<Semaphore>,
        pub commit_before_update_gate: Arc<Semaphore>,
    }

    impl CommitHook {
        pub fn new() -> Arc<Self> {
            Arc::new(Self {
                before_reached: Arc::new(Semaphore::new(0)),
                before_gate: Arc::new(Semaphore::new(0)),
                after_reached: Arc::new(Semaphore::new(0)),
                after_gate: Arc::new(Semaphore::new(0)),
                commit_before_update_reached: Arc::new(Semaphore::new(0)),
                commit_before_update_gate: Arc::new(Semaphore::new(0)),
            })
        }
    }

    static HOOK: OnceLock<Mutex<Option<Arc<CommitHook>>>> = OnceLock::new();

    fn slot() -> &'static Mutex<Option<Arc<CommitHook>>> {
        HOOK.get_or_init(|| Mutex::new(None))
    }

    /// Install a hook for the next commit.
    pub fn install(hook: Arc<CommitHook>) {
        *slot().lock().unwrap_or_else(|e| e.into_inner()) = Some(hook);
    }

    /// Remove the installed hook.
    pub fn clear() {
        *slot().lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    fn current() -> Option<Arc<CommitHook>> {
        slot().lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub(crate) async fn before_commit() {
        if let Some(hook) = current() {
            hook.before_reached.add_permits(1);
            let _ = hook.before_gate.acquire().await;
        }
    }

    pub(crate) async fn commit_before_update() {
        if let Some(hook) = current() {
            hook.commit_before_update_reached.add_permits(1);
            let _ = hook.commit_before_update_gate.acquire().await;
        }
    }

    pub(crate) async fn after_commit() {
        if let Some(hook) = current() {
            hook.after_reached.add_permits(1);
            let _ = hook.after_gate.acquire().await;
        }
    }
}
