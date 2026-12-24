// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use crate::Error;
use crate::error::Result;
use crate::index::IndexStatistics;
use crate::table::BaseTable;
use futures::{Stream, StreamExt, TryStreamExt, pin_mut, stream};
use log::debug;
use std::time::Duration;
use tokio::time::{Instant, sleep};

const DEFAULT_SLEEP_MS: u64 = 1000;
pub(crate) const MAX_WAIT: Duration = Duration::from_secs(2 * 60 * 60);
/// Maximum number of concurrent `index_stats` calls per polling operation.
const INDEX_STATS_CONCURRENCY: usize = 4;

fn validate_wait_timeout(timeout: Duration) -> Result<()> {
    if timeout > MAX_WAIT {
        return Err(Error::InvalidInput {
            message: format!("timeout must be less than {:?}", MAX_WAIT),
        });
    }
    Ok(())
}

async fn sleep_until_next_poll(start: Instant, timeout: Duration) -> bool {
    let Some(remaining_timeout) = timeout.checked_sub(start.elapsed()) else {
        return false;
    };
    if remaining_timeout.is_zero() {
        return false;
    }
    sleep(Duration::from_millis(DEFAULT_SLEEP_MS).min(remaining_timeout)).await;
    true
}

// Bound in-flight stats reads while preserving caller order so the first failing
// occurrence always wins over later errors or provisional successes.
fn ordered_stats<'a, 'n>(
    table: &'a dyn BaseTable,
    names: impl Iterator<Item = &'n str> + Send + 'a,
    limit: usize,
) -> impl Stream<Item = Result<(&'n str, Option<IndexStatistics>)>> + Send + 'a
where
    'n: 'a,
{
    stream::iter(names)
        .map(move |name| async move {
            let stats = table.index_stats(name).await?;
            Ok((name, stats))
        })
        .buffered(limit)
}

/// Check the indices one last time, since they may have completed after the previous poll.
///
/// Returns the names of the indices that are still not fully indexed.
async fn incomplete_at_timeout<'n>(
    table: &dyn BaseTable,
    index_names: &[&'n str],
    timeout: Duration,
    concurrency: usize,
) -> Result<Vec<&'n str>> {
    let mut incomplete = vec![];
    let reads = ordered_stats(table, index_names.iter().copied(), concurrency);
    pin_mut!(reads);
    while let Some((name, stats)) = reads.try_next().await? {
        match stats {
            Some(s) if s.num_unindexed_rows == 0 => continue,
            Some(s) => debug!(
                "index '{}' not fully indexed after {:?}. stats: {:?}",
                name, timeout, s
            ),
            None => debug!("index '{}' not found after {:?}", name, timeout),
        }
        incomplete.push(name);
    }
    Ok(incomplete)
}

/// Poll the table using list_indices() and index_stats() until all of the indices have 0 un-indexed rows.
/// Will return Error::Timeout if the columns are not fully indexed within the timeout.
pub async fn wait_for_index(
    table: &dyn BaseTable,
    index_names: &[&str],
    timeout: Duration,
) -> Result<()> {
    validate_wait_timeout(timeout)?;
    if index_names.is_empty() {
        return Ok(());
    }
    let start = Instant::now();
    let mut remaining = index_names.to_vec();

    // poll via list_indices() and index_stats() until all indices are created and fully indexed
    while start.elapsed() < timeout {
        let mut completed = vec![];
        let indices = table.list_indices().await?;

        {
            let visible_names = remaining.iter().copied().filter(|idx| {
                if indices.iter().any(|i| i.name == *idx) {
                    true
                } else {
                    debug!("still waiting for new index '{}'", idx);
                    false
                }
            });
            let reads = ordered_stats(table, visible_names, INDEX_STATS_CONCURRENCY);
            pin_mut!(reads);
            while let Some((idx, stats)) = reads.try_next().await? {
                match stats {
                    None => {
                        debug!("still waiting for new index '{}'", idx);
                    }
                    Some(s) if s.num_unindexed_rows == 0 => {
                        // note: this may never stabilize under constant writes.
                        // we should later replace this with a status/job model
                        completed.push(idx);
                        debug!(
                            "fully indexed '{}'. indexed rows: {}",
                            idx, s.num_indexed_rows
                        );
                    }
                    Some(s) => {
                        debug!(
                            "still waiting for index '{}'. unindexed rows: {}",
                            idx, s.num_unindexed_rows
                        );
                    }
                }
            }
        }
        remaining.retain(|idx| !completed.contains(idx));
        if remaining.is_empty() {
            return Ok(());
        }
        if !sleep_until_next_poll(start, timeout).await {
            break;
        }
    }

    let remaining =
        incomplete_at_timeout(table, &remaining, timeout, INDEX_STATS_CONCURRENCY).await?;
    if remaining.is_empty() {
        return Ok(());
    }

    Err(Error::Timeout {
        message: format!(
            "timed out waiting for indices: {:?} after {:?}",
            remaining, timeout
        ),
    })
}

/// Poll the table using `list_indices()` and `index_stats()` until any one of
/// `candidate_names` has 0 un-indexed rows.
///
/// Used for legacy Enterprise `create_index(..., wait_timeout)` calls when no
/// `job_id` or explicit index name is present, because servers may either
/// preserve or strip backticks in the generated default index name.
#[cfg(feature = "remote")]
pub(crate) async fn wait_for_any_index(
    table: &dyn BaseTable,
    candidate_names: &[&str],
    timeout: Duration,
) -> Result<()> {
    validate_wait_timeout(timeout)?;
    if candidate_names.is_empty() {
        return Ok(());
    }
    let start = Instant::now();

    while start.elapsed() < timeout {
        let indices = table.list_indices().await?;

        for &idx in candidate_names {
            if !indices.iter().any(|i| i.name == idx) {
                debug!("still waiting for new index '{}'", idx);
                continue;
            }

            let stats = table.index_stats(idx).await?;
            match stats {
                None => {
                    debug!("still waiting for new index '{}'", idx);
                }
                Some(s) if s.num_unindexed_rows == 0 => {
                    debug!(
                        "fully indexed '{}'. indexed rows: {}",
                        idx, s.num_indexed_rows
                    );
                    return Ok(());
                }
                Some(s) => {
                    debug!(
                        "still waiting for index '{}'. unindexed rows: {}",
                        idx, s.num_unindexed_rows
                    );
                }
            }
        }

        if !sleep_until_next_poll(start, timeout).await {
            break;
        }
    }

    // Keep the last any-name check serial to match candidate-order short-circuiting.
    let incomplete = incomplete_at_timeout(table, candidate_names, timeout, 1).await?;
    if incomplete.len() < candidate_names.len() {
        return Ok(());
    }

    Err(Error::Timeout {
        message: format!(
            "timed out waiting for any of indices: {:?} after {:?}",
            candidate_names, timeout
        ),
    })
}

#[cfg(test)]
mod tests {
    mod concurrency;
    mod embedded;

    use super::*;
    use crate::index::{IndexBuilder, IndexConfig, IndexStatistics, IndexType};
    use crate::job::Job;
    use crate::query::QueryExecutionOptions;
    use crate::table::merge::MergeInsertBuilder;
    use crate::table::optimize::{OptimizeAction, OptimizeStats};
    use crate::table::schema_evolution::{AddColumnsResult, AlterColumnsResult, DropColumnsResult};
    use crate::table::{
        AddDataBuilder, AddResult, AnyQuery, BranchContents, ColumnAlteration,
        DatasetRecordBatchStream, DeleteResult, Filter, MergeResult, NewColumnTransform, Predicate,
        TableDefinition, TableStatistics, Tags, UpdateBuilder, UpdateResult, Version,
    };
    use arrow_schema::{DataType, Field, Schema, SchemaRef};
    use datafusion_physical_plan::ExecutionPlan;
    use std::collections::{HashMap, VecDeque};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    type ListHandler = Arc<
        dyn Fn() -> futures::future::BoxFuture<'static, Result<Vec<IndexConfig>>> + Send + Sync,
    >;
    type StatsHandler = Arc<
        dyn Fn(&str) -> futures::future::BoxFuture<'static, Result<Option<IndexStatistics>>>
            + Send
            + Sync,
    >;

    struct MockWaiterTable {
        indices: Vec<IndexConfig>,
        unindexed_counts: Mutex<VecDeque<Option<usize>>>,
        list_calls: AtomicUsize,
        stats_calls: AtomicUsize,
        list_handler: Option<ListHandler>,
        stats_handler: Option<StatsHandler>,
    }

    impl std::fmt::Debug for MockWaiterTable {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("MockWaiterTable")
                .field("indices", &self.indices)
                .field("list_calls", &self.list_calls)
                .field("stats_calls", &self.stats_calls)
                .field("has_list_handler", &self.list_handler.is_some())
                .field("has_stats_handler", &self.stats_handler.is_some())
                .finish()
        }
    }

    impl MockWaiterTable {
        fn with_unindexed_counts(counts: Vec<Option<usize>>) -> Self {
            let indices = vec![IndexConfig {
                name: "idx".to_string(),
                index_type: IndexType::BTree,
                columns: vec!["id".to_string()],
                index_uuid: None,
                type_url: None,
                created_at: None,
                num_indexed_rows: None,
                num_unindexed_rows: None,
                size_bytes: None,
                num_segments: None,
                index_version: None,
                index_details: None,
            }];
            Self {
                indices,
                unindexed_counts: Mutex::new(counts.into()),
                list_calls: AtomicUsize::new(0),
                stats_calls: AtomicUsize::new(0),
                list_handler: None,
                stats_handler: None,
            }
        }

        fn with_handlers(
            indices: Vec<IndexConfig>,
            list_handler: Option<ListHandler>,
            stats_handler: Option<StatsHandler>,
        ) -> Self {
            Self {
                indices,
                unindexed_counts: Mutex::new(VecDeque::new()),
                list_calls: AtomicUsize::new(0),
                stats_calls: AtomicUsize::new(0),
                list_handler,
                stats_handler,
            }
        }

        fn list_call_count(&self) -> usize {
            self.list_calls.load(Ordering::SeqCst)
        }

        fn stats_call_count(&self) -> usize {
            self.stats_calls.load(Ordering::SeqCst)
        }
    }

    impl std::fmt::Display for MockWaiterTable {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "MockWaiterTable")
        }
    }

    #[async_trait::async_trait]
    impl BaseTable for MockWaiterTable {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        fn name(&self) -> &str {
            "mock_waiter"
        }

        fn namespace(&self) -> &[String] {
            &[]
        }

        fn id(&self) -> &str {
            "mock_waiter"
        }

        async fn schema(&self) -> Result<SchemaRef> {
            unreachable!("schema not used in waiter tests")
        }

        async fn query_snapshot(&self) -> Result<Arc<dyn BaseTable>> {
            unreachable!("query_snapshot not used in waiter tests")
        }

        async fn count_rows(&self, _filter: Option<Filter>) -> Result<usize> {
            unreachable!("count_rows not used in waiter tests")
        }

        async fn create_plan(
            &self,
            _query: &AnyQuery,
            _options: QueryExecutionOptions,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            unreachable!("create_plan not used in waiter tests")
        }

        async fn query(
            &self,
            _query: &AnyQuery,
            _options: QueryExecutionOptions,
        ) -> Result<DatasetRecordBatchStream> {
            unreachable!("query not used in waiter tests")
        }

        async fn analyze_plan(
            &self,
            _query: &AnyQuery,
            _options: QueryExecutionOptions,
        ) -> Result<String> {
            unreachable!("analyze_plan not used in waiter tests")
        }

        async fn add(&self, _add: AddDataBuilder) -> Result<AddResult> {
            unreachable!("add not used in waiter tests")
        }

        async fn delete(&self, _predicate: Predicate<'_>) -> Result<DeleteResult> {
            unreachable!("delete not used in waiter tests")
        }

        async fn update(&self, _update: UpdateBuilder) -> Result<UpdateResult> {
            unreachable!("update not used in waiter tests")
        }

        async fn create_index(&self, _index: IndexBuilder) -> Result<()> {
            unreachable!("create_index not used in waiter tests")
        }

        async fn create_index_async(&self, _index: IndexBuilder) -> Result<Job> {
            unreachable!("create_index_async not used in waiter tests")
        }

        async fn list_indices(&self) -> Result<Vec<IndexConfig>> {
            self.list_calls.fetch_add(1, Ordering::SeqCst);
            if let Some(handler) = &self.list_handler {
                return handler().await;
            }
            Ok(self.indices.clone())
        }

        async fn drop_index(&self, _name: &str) -> Result<()> {
            unreachable!("drop_index not used in waiter tests")
        }

        async fn prewarm_index(&self, _name: &str) -> Result<()> {
            unreachable!("prewarm_index not used in waiter tests")
        }

        async fn prewarm_data(&self, _columns: Option<Vec<String>>) -> Result<()> {
            unreachable!("prewarm_data not used in waiter tests")
        }

        async fn index_stats(&self, index_name: &str) -> Result<Option<IndexStatistics>> {
            self.stats_calls.fetch_add(1, Ordering::SeqCst);
            if let Some(handler) = &self.stats_handler {
                return handler(index_name).await;
            }
            let mut counts = self.unindexed_counts.lock().unwrap();
            let count = if counts.len() > 1 {
                counts.pop_front().flatten()
            } else {
                counts.front().copied().flatten()
            };
            Ok(count.map(|num_unindexed_rows| IndexStatistics {
                num_indexed_rows: 10,
                num_unindexed_rows,
                index_type: IndexType::BTree,
                distance_type: None,
                num_indices: None,
            }))
        }

        async fn merge_insert(
            &self,
            _params: MergeInsertBuilder,
            _new_data: Box<dyn crate::data::scannable::Scannable>,
        ) -> Result<MergeResult> {
            unreachable!("merge_insert not used in waiter tests")
        }

        async fn tags(&self) -> Result<Box<dyn Tags + '_>> {
            unreachable!("tags not used in waiter tests")
        }

        async fn optimize(&self, _action: OptimizeAction) -> Result<OptimizeStats> {
            unreachable!("optimize not used in waiter tests")
        }

        async fn add_columns(
            &self,
            _transforms: NewColumnTransform,
            _read_columns: Option<Vec<String>>,
        ) -> Result<AddColumnsResult> {
            unreachable!("add_columns not used in waiter tests")
        }

        async fn alter_columns(
            &self,
            _alterations: &[ColumnAlteration],
        ) -> Result<AlterColumnsResult> {
            unreachable!("alter_columns not used in waiter tests")
        }

        async fn drop_columns(&self, _columns: &[&str]) -> Result<DropColumnsResult> {
            unreachable!("drop_columns not used in waiter tests")
        }

        async fn version(&self) -> Result<u64> {
            unreachable!("version not used in waiter tests")
        }

        async fn checkout(&self, _version: u64) -> Result<()> {
            unreachable!("checkout not used in waiter tests")
        }

        async fn checkout_tag(&self, _tag: &str) -> Result<()> {
            unreachable!("checkout_tag not used in waiter tests")
        }

        async fn checkout_latest(&self) -> Result<()> {
            unreachable!("checkout_latest not used in waiter tests")
        }

        async fn restore(&self) -> Result<()> {
            unreachable!("restore not used in waiter tests")
        }

        async fn list_versions(&self) -> Result<Vec<Version>> {
            unreachable!("list_versions not used in waiter tests")
        }

        async fn create_branch(
            &self,
            _name: &str,
            _from: lance::dataset::refs::Ref,
        ) -> Result<Arc<dyn BaseTable>> {
            unreachable!("create_branch not used in waiter tests")
        }

        async fn checkout_branch(&self, _name: &str) -> Result<Arc<dyn BaseTable>> {
            unreachable!("checkout_branch not used in waiter tests")
        }

        async fn list_branches(&self) -> Result<HashMap<String, BranchContents>> {
            unreachable!("list_branches not used in waiter tests")
        }

        async fn delete_branch(&self, _name: &str) -> Result<()> {
            unreachable!("delete_branch not used in waiter tests")
        }

        fn current_branch(&self) -> Option<String> {
            None
        }

        async fn table_definition(&self) -> Result<TableDefinition> {
            unreachable!("table_definition not used in waiter tests")
        }

        async fn uri(&self) -> Result<String> {
            unreachable!("uri not used in waiter tests")
        }

        async fn storage_options(&self) -> Option<HashMap<String, String>> {
            None
        }

        async fn initial_storage_options(&self) -> Option<HashMap<String, String>> {
            None
        }

        async fn latest_storage_options(&self) -> Result<Option<HashMap<String, String>>> {
            Ok(None)
        }

        async fn wait_for_index(&self, index_names: &[&str], timeout: Duration) -> Result<()> {
            wait_for_index(self, index_names, timeout).await
        }

        async fn stats(&self) -> Result<TableStatistics> {
            unreachable!("stats not used in waiter tests")
        }
    }

    #[tokio::test(start_paused = true)]
    async fn wait_for_index_empty_names_returns_ok_without_polling() {
        let table = MockWaiterTable::with_unindexed_counts(vec![Some(5)]);

        wait_for_index(&table, &[], Duration::ZERO).await.unwrap();
        wait_for_index(&table, &[], Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(table.list_call_count(), 0);
        assert_eq!(table.stats_call_count(), 0);

        let err = wait_for_index(&table, &[], MAX_WAIT + Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }));
        assert_eq!(table.list_call_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn wait_for_index_zero_timeout_with_names_returns_timeout() {
        let table = MockWaiterTable::with_unindexed_counts(vec![Some(5)]);
        let started = Instant::now();

        let err = wait_for_index(&table, &["idx"], Duration::ZERO)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Timeout { .. }));
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(table.list_call_count(), 0);
        assert_eq!(table.stats_call_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn wait_for_index_caps_short_and_multipoll_sleeps_to_timeout() {
        let short_table = MockWaiterTable::with_unindexed_counts(vec![Some(5)]);
        let started = Instant::now();
        let err = wait_for_index(&short_table, &["idx"], Duration::from_millis(50))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Timeout { .. }));
        assert_eq!(started.elapsed(), Duration::from_millis(50));
        assert_eq!(short_table.list_call_count(), 1);

        let multi_table = MockWaiterTable::with_unindexed_counts(vec![Some(5)]);
        let started = Instant::now();
        let err = wait_for_index(&multi_table, &["idx"], Duration::from_millis(1500))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Timeout { .. }));
        assert_eq!(started.elapsed(), Duration::from_millis(1500));
        assert_eq!(multi_table.list_call_count(), 2);

        let ready_short_table = MockWaiterTable::with_unindexed_counts(vec![Some(0)]);
        let started = Instant::now();
        wait_for_index(&ready_short_table, &["idx"], Duration::from_millis(50))
            .await
            .unwrap();
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(ready_short_table.list_call_count(), 1);

        let ready_table = MockWaiterTable::with_unindexed_counts(vec![Some(5), Some(0)]);
        let started = Instant::now();
        wait_for_index(&ready_table, &["idx"], Duration::from_millis(1500))
            .await
            .unwrap();
        assert_eq!(started.elapsed(), Duration::from_millis(DEFAULT_SLEEP_MS));
        assert_eq!(ready_table.list_call_count(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn wait_for_index_checks_again_at_the_timeout() {
        // Already complete, with no time to wait.
        let ready_table = MockWaiterTable::with_unindexed_counts(vec![Some(0)]);
        wait_for_index(&ready_table, &["idx"], Duration::ZERO)
            .await
            .unwrap();

        // Completes while sleeping until the timeout.
        let table = MockWaiterTable::with_unindexed_counts(vec![Some(5), Some(0)]);
        let started = Instant::now();
        wait_for_index(&table, &["idx"], Duration::from_millis(50))
            .await
            .unwrap();
        assert_eq!(started.elapsed(), Duration::from_millis(50));
        assert_eq!(table.stats_call_count(), 2);

        // Only the indices that are still incomplete are reported.
        let table = MockWaiterTable::with_unindexed_counts(vec![Some(0), Some(5)]);
        let err = wait_for_index(&table, &["done", "pending"], Duration::ZERO)
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Timeout error: timed out waiting for indices: [\"pending\"] after 0ns"
        );
    }

    #[cfg(feature = "remote")]
    #[tokio::test(start_paused = true)]
    async fn wait_for_any_index_checks_again_at_the_timeout() {
        let table = MockWaiterTable::with_unindexed_counts(vec![Some(5), None, Some(0)]);
        let started = Instant::now();
        wait_for_any_index(&table, &["other", "idx"], Duration::from_millis(50))
            .await
            .unwrap();
        assert_eq!(started.elapsed(), Duration::from_millis(50));
    }

    #[cfg(feature = "remote")]
    #[tokio::test(start_paused = true)]
    async fn wait_for_any_index_caps_short_and_multipoll_sleeps_to_timeout() {
        let short_table = MockWaiterTable::with_unindexed_counts(vec![Some(5)]);
        let started = Instant::now();
        let err = wait_for_any_index(&short_table, &["idx"], Duration::from_millis(50))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Timeout { .. }));
        assert_eq!(started.elapsed(), Duration::from_millis(50));
        assert_eq!(short_table.list_call_count(), 1);

        let multi_table = MockWaiterTable::with_unindexed_counts(vec![Some(5)]);
        let started = Instant::now();
        let err = wait_for_any_index(&multi_table, &["idx"], Duration::from_millis(1500))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Timeout { .. }));
        assert_eq!(started.elapsed(), Duration::from_millis(1500));
        assert_eq!(multi_table.list_call_count(), 2);

        let ready_short_table = MockWaiterTable::with_unindexed_counts(vec![Some(0)]);
        let started = Instant::now();
        wait_for_any_index(&ready_short_table, &["idx"], Duration::from_millis(50))
            .await
            .unwrap();
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(ready_short_table.list_call_count(), 1);

        let ready_table = MockWaiterTable::with_unindexed_counts(vec![Some(5), Some(0)]);
        let started = Instant::now();
        wait_for_any_index(&ready_table, &["idx"], Duration::from_millis(1500))
            .await
            .unwrap();
        assert_eq!(started.elapsed(), Duration::from_millis(DEFAULT_SLEEP_MS));
        assert_eq!(ready_table.list_call_count(), 2);
    }

    #[tokio::test]
    async fn embedded_table_wait_for_index_empty_zero_timeout_succeeds() {
        let conn = crate::connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let table = conn
            .create_empty_table("empty_wait_test", schema)
            .execute()
            .await
            .unwrap();
        table.wait_for_index(&[], Duration::ZERO).await.unwrap();
    }
}
