// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Data files written by an insert partition that never commits must be
//! removed when the write fails or is cancelled before the commit barrier.

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion_common::{DataFusionError, Result as DataFusionResult};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_expr::{EquivalenceProperties, Partitioning};
use datafusion_physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::TryStreamExt;
use lance::dataset::{WriteMode, WriteParams};
use lancedb::connect;
use tempfile::tempdir;
use tokio::time::{Duration, Instant, sleep};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn batch(start: i64, rows: i64) -> RecordBatch {
    let ids: Vec<i64> = (start..start + rows).collect();
    RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(ids))]).unwrap()
}

/// Only partition zero writes a batch. All other partitions fail.
#[derive(Debug)]
struct PartitionInput {
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl PartitionInput {
    fn new(partitions: usize) -> Self {
        let schema = schema();
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        Self {
            schema,
            properties: Arc::new(properties),
        }
    }
}

impl DisplayAs for PartitionInput {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PartitionInput")
    }
}

impl ExecutionPlan for PartitionInput {
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion_physical_expr::PhysicalExpr>,
        )
            -> DataFusionResult<datafusion_common::tree_node::TreeNodeRecursion>,
    ) -> DataFusionResult<datafusion_common::tree_node::TreeNodeRecursion> {
        Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
    }

    fn name(&self) -> &str {
        "PartitionInput"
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
        let stream: futures::stream::Iter<
            std::vec::IntoIter<Result<RecordBatch, DataFusionError>>,
        > = if partition == 0 {
            futures::stream::iter(vec![Ok(batch(0, 1024))])
        } else {
            futures::stream::iter(vec![Err(DataFusionError::Execution(
                "intentional partition failure".into(),
            ))])
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            stream,
        )))
    }
}

fn data_dir(table_dir: &std::path::Path) -> std::path::PathBuf {
    table_dir.join("cleanup.lance").join("data")
}

fn data_files(table_dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    std::fs::read_dir(data_dir(table_dir))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect()
}

#[tokio::test]
async fn failed_partition_removes_earlier_uncommitted_data_files() {
    let tmp = tempdir().unwrap();
    let db = connect(tmp.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let table = db
        .create_empty_table("cleanup", schema())
        .execute()
        .await
        .unwrap();
    let version = table.version().await.unwrap();

    let insert = table
        .base_table()
        .create_insert_exec(
            Arc::new(PartitionInput::new(2)),
            WriteParams {
                mode: WriteMode::Append,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let context = Arc::new(TaskContext::default());

    let first: Vec<RecordBatch> = insert
        .execute(0, context.clone())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(table.count_rows(None).await.unwrap(), 0);
    assert_eq!(table.version().await.unwrap(), version);
    assert!(
        !data_files(tmp.path()).is_empty(),
        "the first partition must have written a data file"
    );

    insert
        .execute(1, context)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .expect_err("the second partition must fail");

    let files = data_files(tmp.path());
    assert!(
        files.is_empty(),
        "a failed partition left uncommitted data files behind: {files:?}"
    );
    table.checkout_latest().await.unwrap();
    assert_eq!(table.count_rows(None).await.unwrap(), 0);
    assert_eq!(table.version().await.unwrap(), version);
}

#[tokio::test]
async fn dropping_uncommitted_insert_removes_data_files() {
    let tmp = tempdir().unwrap();
    let db = connect(tmp.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let table = db
        .create_empty_table("cleanup", schema())
        .execute()
        .await
        .unwrap();
    let version = table.version().await.unwrap();

    let insert = table
        .base_table()
        .create_insert_exec(
            Arc::new(PartitionInput::new(2)),
            WriteParams {
                mode: WriteMode::Append,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let context = Arc::new(TaskContext::default());

    insert
        .execute(0, context)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert!(
        !data_files(tmp.path()).is_empty(),
        "the first partition must have written a data file"
    );

    // Cancellation before the commit barrier drops the transaction. Nothing
    // can ever reference the data files it wrote.
    drop(insert);
    let deadline = Instant::now() + Duration::from_secs(5);
    while !data_files(tmp.path()).is_empty() && Instant::now() < deadline {
        sleep(Duration::from_millis(10)).await;
    }

    let files = data_files(tmp.path());
    assert!(
        files.is_empty(),
        "a cancelled insert left uncommitted data files behind: {files:?}"
    );
    table.checkout_latest().await.unwrap();
    assert_eq!(table.count_rows(None).await.unwrap(), 0);
    assert_eq!(table.version().await.unwrap(), version);
}

#[cfg(feature = "test-fixtures")]
#[tokio::test]
async fn cancelling_failed_partition_during_delete_keeps_cleanup_alive() {
    use lancedb::table::datafusion::insert::commit_hook::{self, CommitHook};
    use tokio::time::timeout;

    let tmp = tempdir().unwrap();
    let db = connect(tmp.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let table = db
        .create_empty_table("cleanup", schema())
        .execute()
        .await
        .unwrap();
    table.add(batch(0, 1)).execute().await.unwrap();
    let committed = data_files(tmp.path());
    let insert = table
        .base_table()
        .create_insert_exec(
            Arc::new(PartitionInput::new(3)),
            WriteParams {
                mode: WriteMode::Append,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let run = |partition| {
        insert
            .execute(partition, Arc::new(TaskContext::default()))
            .unwrap()
            .try_collect::<Vec<_>>()
    };
    run(0).await.unwrap();
    assert_eq!(data_files(tmp.path()).len(), committed.len() + 1);

    let uri = table.uri().await.unwrap();
    let hook = CommitHook::new();
    commit_hook::install(&uri, hook.clone());
    let limit = Duration::from_secs(5);
    let mut writers = tokio::task::JoinSet::new();
    writers.spawn(run(1));
    timeout(limit, hook.delete_reached.acquire())
        .await
        .expect("delete did not start")
        .unwrap()
        .forget();
    writers.spawn(run(2));
    let error = timeout(limit, writers.join_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(
        error.to_string().contains("intentional partition failure"),
        "{error}"
    );
    writers.shutdown().await;
    commit_hook::clear(&uri);
    hook.delete_gate.add_permits(1);

    // Keep the plan alive so its destructor cannot mask an interrupted delete.
    timeout(limit, async {
        while data_files(tmp.path()) != committed {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cancelling a partition interrupted cleanup");
    drop(insert);
    assert_eq!(table.count_rows(None).await.unwrap(), 1);
}
