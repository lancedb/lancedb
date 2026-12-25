// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! DataFusion ExecutionPlan for inserting data into LanceDB tables.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, OnceLock};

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
use futures::{StreamExt, TryStreamExt};
use lance::Dataset;
use lance::dataset::transaction::{Operation, Transaction};
use lance::dataset::{CommitBuilder, InsertBuilder, WriteMode, WriteParams, WriteProgressFn};
use lance::io::exec::utils::InstrumentedRecordBatchStreamAdapter;
use lance_table::format::{DataFile, Fragment};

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

/// Fragments written by insert partitions that have not been published.
///
/// A failed or cancelled insert drops the transactions that describe these
/// fragments. Nothing else references their data files, so remove them here
/// instead of waiting for an explicit cleanup.
#[derive(Debug)]
struct UncommittedInsert {
    dataset: Arc<Dataset>,
    inner: Mutex<UncommittedInsertInner>,
}

#[derive(Debug, Default)]
struct UncommittedInsertInner {
    transactions: Vec<Transaction>,
    aborted: bool,
}

impl UncommittedInsert {
    fn new(dataset: Arc<Dataset>) -> Self {
        Self {
            dataset,
            inner: Mutex::new(UncommittedInsertInner::default()),
        }
    }

    fn finish(
        &self,
        transaction: Transaction,
        total_partitions: usize,
    ) -> Option<Vec<Transaction>> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.transactions.push(transaction);
        // Leave late arrivals for the final abort or drop. Once handed to the
        // commit task, files must never be reclaimed, even if commit returns an error.
        if !inner.aborted && inner.transactions.len() == total_partitions {
            Some(std::mem::take(&mut inner.transactions))
        } else {
            None
        }
    }

    fn start_cleanup(&self) -> Option<tokio::task::JoinHandle<()>> {
        let transactions = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.aborted = true;
            std::mem::take(&mut inner.transactions)
        };
        if transactions.is_empty() {
            return None;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            log::warn!("Cannot clean up uncommitted insert files without a Tokio runtime");
            return None;
        };
        // Transfer ownership before yielding. A sibling failure can cancel
        // this partition while it waits, but dropping the handle only detaches cleanup.
        let dataset = self.dataset.clone();
        Some(handle.spawn(async move {
            cleanup_transactions(&dataset, transactions).await;
        }))
    }

    async fn abort(&self) {
        if let Some(task) = self.start_cleanup()
            && let Err(error) = task.await
        {
            log::warn!("Uncommitted insert cleanup failed: {error}");
        }
    }
}

impl Drop for UncommittedInsert {
    fn drop(&mut self) {
        drop(self.start_cleanup());
    }
}

async fn cleanup_transactions(dataset: &Dataset, transactions: Vec<Transaction>) {
    for transaction in transactions {
        for fragment in operation_fragments(&transaction.operation) {
            for file in &fragment.files {
                if let Err(error) = cleanup_data_file(dataset, file).await {
                    log::warn!(
                        "Failed to clean up uncommitted insert data file '{}': {error}",
                        file.path
                    );
                }
            }
        }
    }
}

async fn cleanup_data_file(dataset: &Dataset, file: &DataFile) -> lance::Result<()> {
    let (store, data_path) = dataset.resolve_data_file_location(file).await?;
    if let Some(stem) = file
        .path
        .strip_suffix(".lance")
        .filter(|stem| !stem.is_empty() && !stem.contains('/'))
    {
        // Only Lance sidecars under this fresh data file's key belong to
        // the transaction. Never follow blob URIs from the input.
        let blob_dir = data_path.parent().unwrap_or_default().join(stem);
        let mut blobs = store.list_objects(Some(&blob_dir));
        while let Some(blob) = blobs.try_next().await? {
            if blob.location.parent().as_ref() == Some(&blob_dir)
                && let Some(name) = blob.location.filename()
                && lance_core::utils::blob::validate_managed_payload_path(
                    &format!("{stem}/{name}"),
                    Some(false),
                )
                .is_ok()
            {
                delete_if_present(&store, &blob.location).await?;
            }
        }
    }
    #[cfg(feature = "test-fixtures")]
    commit_hook::before_delete(dataset.uri()).await;
    delete_if_present(&store, &data_path).await
}

async fn delete_if_present(
    store: &lance_io::storage::Storage,
    path: &lance_io::storage::Path,
) -> lance::Result<()> {
    match store.delete(path).await {
        Ok(()) => Ok(()),
        Err(lance_io::storage::Error::NotFound { .. }) => Ok(()),
        Err(error) => Err(error.into()),
    }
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
    uncommitted: Arc<UncommittedInsert>,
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
        let input_partitions = input.output_partitioning().partition_count();
        let num_partitions =
            if input_partitions == 0 && matches!(write_params.mode, WriteMode::Overwrite) {
                1
            } else {
                input_partitions
            };
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(num_partitions),
            EmissionType::Final,
            Boundedness::Bounded,
        );

        let uncommitted = Arc::new(UncommittedInsert::new(dataset.clone()));
        Self {
            ds_wrapper,
            dataset,
            input,
            write_params,
            tracker,
            properties: Arc::new(properties),
            uncommitted,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    /// Remove data files written by partitions that were never committed.
    pub(crate) async fn abort(&self) {
        self.uncommitted.abort().await;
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
        self.execute_with_commit_version(partition, context, None)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

impl InsertExec {
    // Native add needs the commit version; the SQL plan still returns only row counts.
    pub(crate) fn execute_with_commit_version(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
        committed_version: Option<Arc<OnceLock<u64>>>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let input_partitions = self.input.output_partitioning().partition_count();
        let total_partitions = self.properties.output_partitioning().partition_count();
        let input_stream: SendableRecordBatchStream = if input_partitions == 0 {
            Box::pin(RecordBatchStreamAdapter::new(
                self.input.schema(),
                futures::stream::empty(),
            ))
        } else {
            self.input.execute(partition, context)?
        };
        let input_plan = self.input.clone();
        let dataset = self.dataset.clone();
        let mut write_params = self.write_params.clone();
        let uncommitted = self.uncommitted.clone();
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
            #[cfg(feature = "test-fixtures")]
            commit_hook::wait_partition_gate(dataset.uri(), partition).await?;

            // Source blob snapshots must outlive the final target commit, not
            // only the consumption of the input stream: keep the plan alive in
            // this future and hand it to the detached commit task below.
            let input_plan = input_plan;
            if let Some(tracker) = tracker.clone()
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

            let transaction = match InsertBuilder::new(dataset.clone())
                .with_params(&write_params)
                .execute_uncommitted_stream(input_stream)
                .await
            {
                Ok(transaction) => transaction,
                Err(error) => {
                    // Another partition may already have written fragments.
                    uncommitted.abort().await;
                    return Err(error.into());
                }
            };

            let num_rows = count_rows_from_operation(&transaction.operation);

            if let Some(transactions) = uncommitted.finish(transaction, total_partitions)
                && let Some(merged_txn) = merge_transactions(transactions)
            {
                #[cfg(feature = "test-fixtures")]
                commit_hook::before_commit(dataset.uri()).await;

                // Commit and publish the new dataset version in a task that is
                // *not* owned by the caller's future. If the caller cancels
                // while the commit is in flight, dropping this handle detaches
                // the task instead of aborting it, so a commit that landed on
                // storage still refreshes the shared table handle. Without this
                // the handle can stay stale ("committed but invisible") until
                // the next successful write or a re-open.
                let commit_dataset = dataset.clone();
                let commit_wrapper = ds_wrapper.clone();
                #[cfg(feature = "test-fixtures")]
                let commit_uri = commit_dataset.uri().to_string();
                // The commit can outlive its partition after cancellation.
                let task_guard = tracker.as_ref().map(|tracker| tracker.track_task());
                let commit_task = tokio::spawn(async move {
                    let _task_guard = task_guard;
                    // Hold the source plan (and its blob snapshots) until the
                    // commit finishes. The caller may drop its future mid-flight,
                    // which would release a guard owned by that future.
                    let _input_plan = input_plan;
                    let new_dataset =
                        match CommitBuilder::new(commit_dataset).execute(merged_txn).await {
                            Ok(new_dataset) => new_dataset,
                            Err(error) => {
                                commit_wrapper.reload_after_conflict(&error).await;
                                return Err(error);
                            }
                        };
                    #[cfg(feature = "test-fixtures")]
                    commit_hook::commit_before_update(&commit_uri).await;
                    if let Some(receipt) = committed_version {
                        let _ = receipt.set(new_dataset.manifest().version);
                    }
                    commit_wrapper.update(new_dataset);
                    #[cfg(feature = "test-fixtures")]
                    commit_hook::after_commit(&commit_uri).await;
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

    #[tokio::test]
    async fn test_insert_into_read_only_checked_out_table_rejected() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let db = connect(uri).execute().await.unwrap();
        let batch1 = record_batch!(("id", Int32, [1, 2])).unwrap();
        let table = db.create_table("test_ro", batch1).execute().await.unwrap();
        let v1 = table.version().await.unwrap();

        let batch2 = record_batch!(("id", Int32, [3, 4])).unwrap();
        table.add(batch2).execute().await.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 4);

        // Check out historical version (read-only)
        table.checkout(v1).await.unwrap();

        let ctx = SessionContext::new();
        let provider =
            crate::table::datafusion::BaseTableAdapter::try_new(table.base_table().clone())
                .await
                .unwrap();
        ctx.register_table("test_ro", Arc::new(provider)).unwrap();

        for sql in [
            "INSERT INTO test_ro VALUES (99)",
            "INSERT OVERWRITE INTO test_ro VALUES (99)",
        ] {
            let err = match ctx.sql(sql).await {
                Ok(df) => df
                    .collect()
                    .await
                    .expect_err("SQL insert on checked-out historical version must fail"),
                Err(err) => err,
            };
            let msg = err.to_string().to_lowercase();
            assert!(
                msg.contains("read-only")
                    || msg.contains("checked out")
                    || msg.contains("checkout"),
                "unexpected error for `{sql}`: {err}"
            );
        }

        // Underlying latest version must remain completely untouched
        table.checkout_latest().await.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 4);
    }

    #[tokio::test]
    async fn test_insert_overwrite_zero_partition_source_clears_table() {
        #[derive(Debug)]
        struct ZeroPartitionExec {
            properties: Arc<PlanProperties>,
        }

        impl ZeroPartitionExec {
            fn new(schema: SchemaRef) -> Self {
                Self {
                    properties: Arc::new(PlanProperties::new(
                        EquivalenceProperties::new(schema),
                        Partitioning::UnknownPartitioning(0),
                        EmissionType::Final,
                        Boundedness::Bounded,
                    )),
                }
            }
        }

        impl DisplayAs for ZeroPartitionExec {
            fn fmt_as(
                &self,
                _t: DisplayFormatType,
                f: &mut std::fmt::Formatter<'_>,
            ) -> std::fmt::Result {
                write!(f, "ZeroPartitionExec")
            }
        }

        impl ExecutionPlan for ZeroPartitionExec {
            fn apply_expressions(
                &self,
                _f: &mut dyn FnMut(
                    &Arc<dyn datafusion_physical_expr::PhysicalExpr>,
                ) -> datafusion_common::Result<
                    datafusion_common::tree_node::TreeNodeRecursion,
                >,
            ) -> datafusion_common::Result<datafusion_common::tree_node::TreeNodeRecursion>
            {
                Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
            }

            fn name(&self) -> &str {
                "ZeroPartitionExec"
            }

            fn properties(&self) -> &Arc<PlanProperties> {
                &self.properties
            }

            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![]
            }

            fn with_new_children(
                self: Arc<Self>,
                _children: Vec<Arc<dyn ExecutionPlan>>,
            ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
                Ok(self)
            }

            fn execute(
                &self,
                partition: usize,
                _context: Arc<TaskContext>,
            ) -> DataFusionResult<SendableRecordBatchStream> {
                Err(DataFusionError::Internal(format!(
                    "ZeroPartitionExec has 0 partitions, cannot execute partition {partition}"
                )))
            }
        }

        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let db = connect(uri).execute().await.unwrap();
        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        let schema = batch.schema();
        let table = db
            .create_table("test_zero_part", batch)
            .execute()
            .await
            .unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 3);

        let insert_plan = table
            .base_table()
            .create_insert_exec(
                Arc::new(ZeroPartitionExec::new(schema)),
                WriteParams {
                    mode: WriteMode::Overwrite,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(insert_plan.output_partitioning().partition_count(), 1);

        let ctx = SessionContext::new();
        let out = datafusion_physical_plan::collect(insert_plan, ctx.task_ctx())
            .await
            .unwrap();
        let inserted = out
            .iter()
            .map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap()
                    .value(0)
            })
            .sum::<u64>();
        assert_eq!(inserted, 0);
        assert_eq!(table.count_rows(None).await.unwrap(), 0);
    }
}

/// Deterministic barriers around the commit step, for cancellation tests.
///
/// Enabled only with the `test-fixtures` feature: a test installs a hook, the
/// last partition blocks before/after `CommitBuilder::execute`, and the test
/// decides when (and whether) the commit proceeds.
#[cfg(feature = "test-fixtures")]
pub mod commit_hook {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, OnceLock};

    use datafusion_common::{DataFusionError, Result as DataFusionResult};
    use tokio::sync::Semaphore;

    /// Barrier pair for one commit step.
    ///
    /// `*_reached` gains a permit when the writer arrives; the writer then
    /// waits for a permit on `*_gate` before continuing.
    pub struct CommitHook {
        pub delete_reached: Semaphore,
        pub delete_gate: Semaphore,
        pub before_reached: Arc<Semaphore>,
        pub before_gate: Arc<Semaphore>,
        pub after_reached: Arc<Semaphore>,
        pub after_gate: Arc<Semaphore>,
        /// Between a successful commit and the in-memory wrapper update.
        pub commit_before_update_reached: Arc<Semaphore>,
        pub commit_before_update_gate: Arc<Semaphore>,
        pub partition_started: Arc<Semaphore>,
        pub sibling_gate: Arc<Semaphore>,
        pub failing_gate: Arc<Semaphore>,
        partition_dropped: Mutex<HashMap<usize, Arc<Semaphore>>>,
        pub fail_partition: AtomicUsize,
    }

    impl CommitHook {
        pub fn partition_dropped_signal(&self, partition: usize) -> Arc<Semaphore> {
            self.partition_dropped
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entry(partition)
                .or_insert_with(|| Arc::new(Semaphore::new(0)))
                .clone()
        }

        pub fn new() -> Arc<Self> {
            Arc::new(Self {
                delete_reached: Semaphore::new(0),
                delete_gate: Semaphore::new(0),
                before_reached: Arc::new(Semaphore::new(0)),
                before_gate: Arc::new(Semaphore::new(0)),
                after_reached: Arc::new(Semaphore::new(0)),
                after_gate: Arc::new(Semaphore::new(0)),
                commit_before_update_reached: Arc::new(Semaphore::new(0)),
                commit_before_update_gate: Arc::new(Semaphore::new(0)),
                partition_started: Arc::new(Semaphore::new(0)),
                sibling_gate: Arc::new(Semaphore::new(0)),
                failing_gate: Arc::new(Semaphore::new(0)),
                partition_dropped: Mutex::new(HashMap::new()),
                fail_partition: AtomicUsize::new(usize::MAX),
            })
        }
    }

    /// Hooks are keyed by table URI so tests running in parallel against
    /// different tables never observe each other's barriers. A process-wide
    /// single slot made concurrent tests overwrite each other and hang.
    static HOOKS: OnceLock<Mutex<HashMap<String, Arc<CommitHook>>>> = OnceLock::new();

    fn slot() -> &'static Mutex<HashMap<String, Arc<CommitHook>>> {
        HOOKS.get_or_init(|| Mutex::new(HashMap::new()))
    }

    /// Install a hook for the next commit of the table at `uri`.
    pub fn install(uri: &str, hook: Arc<CommitHook>) {
        slot()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(uri.to_string(), hook);
    }

    /// Remove the installed hook for the table at `uri`.
    pub fn clear(uri: &str) {
        slot().lock().unwrap_or_else(|e| e.into_inner()).remove(uri);
    }

    fn current(uri: &str) -> Option<Arc<CommitHook>> {
        slot()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(uri)
            .cloned()
    }

    pub struct PartitionGuard(Arc<Semaphore>);

    impl Drop for PartitionGuard {
        fn drop(&mut self) {
            self.0.add_permits(1);
        }
    }

    pub(crate) fn partition_guard(uri: &str, partition: usize) -> Option<PartitionGuard> {
        current(uri).map(|hook| PartitionGuard(hook.partition_dropped_signal(partition)))
    }

    pub(crate) async fn wait_partition_gate(uri: &str, partition: usize) -> DataFusionResult<()> {
        let Some(hook) = current(uri) else {
            return Ok(());
        };
        let failed_partition = hook.fail_partition.load(Ordering::SeqCst);
        if failed_partition == usize::MAX {
            return Ok(());
        }
        hook.partition_started.add_permits(1);
        let gate = if failed_partition == partition {
            &hook.failing_gate
        } else {
            &hook.sibling_gate
        };
        let _permit = gate
            .acquire()
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        if failed_partition == partition {
            return Err(DataFusionError::External(Box::new(std::io::Error::other(
                "intentional partition failure",
            ))));
        }
        Ok(())
    }

    pub(crate) async fn before_delete(uri: &str) {
        if let Some(hook) = current(uri) {
            hook.delete_reached.add_permits(1);
            let _ = hook.delete_gate.acquire().await;
        }
    }

    pub(crate) async fn before_commit(uri: &str) {
        if let Some(hook) = current(uri) {
            hook.before_reached.add_permits(1);
            let _ = hook.before_gate.acquire().await;
        }
    }

    pub(crate) async fn commit_before_update(uri: &str) {
        if let Some(hook) = current(uri) {
            hook.commit_before_update_reached.add_permits(1);
            let _ = hook.commit_before_update_gate.acquire().await;
        }
    }

    pub(crate) async fn after_commit(uri: &str) {
        if let Some(hook) = current(uri) {
            hook.after_reached.add_permits(1);
            let _ = hook.after_gate.acquire().await;
        }
    }
}

/// Regression test for the blob-snapshot lifetime: the input plan must stay
/// alive until the detached commit finishes, not just until the caller's
/// stream is dropped.
#[cfg(all(test, feature = "test-fixtures"))]
mod input_plan_lifetime_tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use arrow_array::{Int64Array, RecordBatch, RecordBatchIterator};
    use futures::StreamExt;
    use lance::dataset::{WriteMode, WriteParams};
    use tempfile::tempdir;

    use super::*;
    use crate::table::dataset::DatasetConsistencyWrapper;

    /// Wraps an input plan and records when the wrapper is dropped.
    #[derive(Debug)]
    struct TrackedPlan {
        inner: Arc<dyn ExecutionPlan>,
        dropped: Arc<AtomicBool>,
        properties: Arc<PlanProperties>,
    }

    impl TrackedPlan {
        fn new(inner: Arc<dyn ExecutionPlan>, dropped: Arc<AtomicBool>) -> Self {
            let properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(inner.schema()),
                Partitioning::UnknownPartitioning(inner.output_partitioning().partition_count()),
                EmissionType::Final,
                Boundedness::Bounded,
            ));
            Self {
                inner,
                dropped,
                properties,
            }
        }
    }

    impl Drop for TrackedPlan {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    impl ExecutionPlan for TrackedPlan {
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
            "TrackedPlan"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.inner]
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(Self::new(
                children[0].clone(),
                self.dropped.clone(),
            )))
        }

        fn execute(
            &self,
            partition: usize,
            ctx: Arc<TaskContext>,
        ) -> DataFusionResult<SendableRecordBatchStream> {
            self.inner.execute(partition, ctx)
        }
    }

    impl DisplayAs for TrackedPlan {
        fn fmt_as(
            &self,
            _t: DisplayFormatType,
            f: &mut std::fmt::Formatter<'_>,
        ) -> std::fmt::Result {
            write!(f, "TrackedPlan")
        }
    }

    /// Minimal leaf plan that yields fixed batches, so the test does not depend
    /// on a table provider.
    #[derive(Debug)]
    struct StaticPlan {
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        properties: Arc<PlanProperties>,
    }

    impl StaticPlan {
        fn new(schema: SchemaRef, batches: Vec<RecordBatch>) -> Self {
            let properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema.clone()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            ));
            Self {
                schema,
                batches,
                properties,
            }
        }
    }

    impl ExecutionPlan for StaticPlan {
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
            "StaticPlan"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _ctx: Arc<TaskContext>,
        ) -> DataFusionResult<SendableRecordBatchStream> {
            let batches = self.batches.clone();
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.schema.clone(),
                futures::stream::iter(batches.into_iter().map(Ok)),
            )))
        }
    }

    impl DisplayAs for StaticPlan {
        fn fmt_as(
            &self,
            _t: DisplayFormatType,
            f: &mut std::fmt::Formatter<'_>,
        ) -> std::fmt::Result {
            write!(f, "StaticPlan")
        }
    }

    fn schema() -> Arc<ArrowSchema> {
        Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]))
    }

    fn batch(values: &[i64]) -> RecordBatch {
        RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(values.to_vec()))]).unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_input_plan_survives_a_dropped_insert_stream() {
        let tmp = tempdir().unwrap();
        let uri = tmp.path().to_string_lossy().to_string();

        let seed = batch(&[1, 2, 3]);
        let dataset = lance::Dataset::write(
            RecordBatchIterator::new(vec![Ok(seed)], schema()),
            &uri,
            Some(WriteParams::default()),
        )
        .await
        .unwrap();

        // The writer looks the hook up by the dataset's own uri, which may carry
        // a scheme the plain tempdir path does not.
        let table_uri = dataset.uri().to_string();

        let input: Arc<dyn ExecutionPlan> =
            Arc::new(StaticPlan::new(schema(), vec![batch(&[4, 5, 6])]));

        let dropped = Arc::new(AtomicBool::new(false));
        let tracked: Arc<dyn ExecutionPlan> = Arc::new(TrackedPlan::new(input, dropped.clone()));

        let wrapper = DatasetConsistencyWrapper::new_latest(dataset.clone(), None);
        // The dataset was created above, so the insert has to append to it.
        let write_params = WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        };
        let insert = InsertExec::new(wrapper, Arc::new(dataset), tracked, write_params);

        let hook = commit_hook::CommitHook::new();
        commit_hook::install(&table_uri, hook.clone());

        let mut stream = insert
            .execute(0, Arc::new(TaskContext::default()))
            .expect("insert stream");
        // Drop the plan owner: from here on the only references are the ones the
        // insert future and the detached commit task hold.
        drop(insert);

        // Drive the stream until it blocks on the pre-commit barrier.
        match tokio::time::timeout(Duration::from_secs(5), stream.next()).await {
            // The expected outcome: the insert is parked on the commit barrier.
            Err(_) => {}
            Ok(Some(Err(err))) => panic!("insert stream failed before the commit barrier: {err}"),
            Ok(Some(Ok(batch))) => panic!(
                "insert finished without waiting on the commit barrier ({} rows)",
                batch.num_rows()
            ),
            Ok(None) => panic!("insert stream ended before the commit barrier"),
        }
        assert!(
            hook.before_reached.try_acquire().is_ok(),
            "the writer should have reached the commit barrier"
        );

        // Let the commit run and block between the commit and the handle update.
        // The future only advances while it is being polled, so drive the stream
        // again after opening the gate.
        hook.before_gate.add_permits(1);
        let _ = tokio::time::timeout(Duration::from_secs(5), stream.next()).await;
        assert!(
            hook.commit_before_update_reached.try_acquire().is_ok(),
            "the commit should have published the manifest"
        );

        // The caller cancels: drop the insert stream while the commit is in flight.
        drop(stream);

        assert!(
            !dropped.load(Ordering::SeqCst),
            "input plan must stay alive while the detached commit is in flight"
        );

        // Finish the commit; now the plan can be released. Both remaining
        // barriers have to be opened or the commit task parks forever.
        hook.commit_before_update_gate.add_permits(1);
        hook.after_gate.add_permits(1);
        for _ in 0..50 {
            if dropped.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        assert!(
            dropped.load(Ordering::SeqCst),
            "input plan should be released once the commit finishes"
        );

        commit_hook::clear(&table_uri);
    }
}
