// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Table optimization operations for compaction, pruning, and index optimization.
//!
//! This module contains the implementation of optimization operations that help
//! maintain good performance for LanceDB tables.

use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
};

use arrow_schema::DataType;
use chrono::{DateTime, Utc};
use lance::dataset::cleanup::{CleanupPolicyBuilder, RemovalStats};
use lance::dataset::index::DatasetIndexRemapperOptions;
use lance::dataset::optimize::{
    CompactionMetrics, CompactionPlan, CompactionPlanner, DefaultCompactionPlanner,
    IndexRemapperOptions, compact_files_with_planner,
};
use lance::index::{DatasetIndexExt, DatasetIndexInternalExt};
use lance_core::utils::tracing::{DATASET_COMPACTING_EVENT, TRACE_DATASET_EVENTS};
use lance_index::IndexType;
use lance_index::metrics::NoOpMetricsCollector;
use lance_index::optimize::OptimizeOptions;
use log::{debug, info};

use super::NativeTable;
use crate::error::{Error, Result};
pub use chrono::Duration;
pub use lance::dataset::optimize::{CompactionMode, CompactionOptions, IndexRemapMode};

const MAX_ARROW_FIXED_SIZE_LIST_CHILD_INDEX: u64 = u32::MAX as u64;

/// Actual outcome of one remote compaction job, returned by its job handle.
///
/// A successful bounded run can leave more work for another invocation. A
/// partial commit reports uncommitted rows rather than inventing file counts.
/// File/fragment counts are unknown (`None`) when an older worker omitted them.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct CompactionResult {
    /// A complete bounded plan left eligible work for a later invocation.
    #[serde(default)]
    pub more_work: bool,
    /// Some planned groups were not committed.
    pub partial_commit: bool,
    /// Live source rows in committed rewrite groups.
    pub rows_succeeded: u64,
    /// Planned live rows not committed by this job.
    pub rows_failed: u64,
    /// Percentage of planned live rows committed, from 0 to 100.
    pub completion_percentage: f64,
    /// Files added by committed rewrites, including deletion files, when reported.
    pub files_added: Option<u64>,
    /// Files removed by committed rewrites, including deletion files, when reported.
    pub files_removed: Option<u64>,
    /// Fragments added by committed rewrites, when reported by the server.
    pub fragments_added: Option<u64>,
    /// Fragments removed by committed rewrites, when reported by the server.
    pub fragments_removed: Option<u64>,
}

struct PrecomputedCompactionPlanner {
    plan: Mutex<Option<CompactionPlan>>,
}

impl PrecomputedCompactionPlanner {
    fn new(plan: CompactionPlan) -> Self {
        Self {
            plan: Mutex::new(Some(plan)),
        }
    }
}

#[async_trait::async_trait]
impl CompactionPlanner for PrecomputedCompactionPlanner {
    async fn plan(&self, dataset: &lance::Dataset) -> lance::Result<CompactionPlan> {
        let plan = self
            .plan
            .lock()
            .map_err(|_| lance_core::Error::internal("precomputed compaction plan lock poisoned"))?
            .take()
            .ok_or_else(|| {
                lance_core::Error::internal("precomputed compaction plan was already consumed")
            })?;
        debug_assert_eq!(dataset.manifest().version, plan.read_version());
        Ok(plan)
    }
}

fn sq_vector_dimension(data_type: &DataType) -> Option<i32> {
    match data_type {
        DataType::FixedSizeList(_, dimension) => Some(*dimension),
        DataType::List(field) => match field.data_type() {
            DataType::FixedSizeList(_, dimension) => Some(*dimension),
            _ => None,
        },
        _ => None,
    }
}

fn segment_touches_fragments(
    fragment_ids: Option<impl IntoIterator<Item = u32>>,
    affected_fragments: &HashSet<u64>,
) -> bool {
    fragment_ids.is_none_or(|fragment_ids| {
        fragment_ids
            .into_iter()
            .any(|fragment| affected_fragments.contains(&(fragment as u64)))
    })
}

fn oversized_sq_partition(
    partition_sizes: impl IntoIterator<Item = u64>,
    dimension: u64,
) -> Option<u64> {
    partition_sizes.into_iter().find(|partition_size| {
        partition_size
            .checked_mul(dimension)
            .is_none_or(|child_len| child_len > MAX_ARROW_FIXED_SIZE_LIST_CHILD_INDEX)
    })
}

async fn validate_sq_index_remapping(
    dataset: &lance::Dataset,
    options: &CompactionOptions,
    custom_remapper: Option<&dyn IndexRemapperOptions>,
) -> Result<CompactionPlan> {
    let has_custom_remapper = custom_remapper.is_some();
    // The planner needs the remapper to combine fragments that different segments
    // of a vector index cover. Without it, one index segment per append keeps the
    // appended fragments apart.
    let plan = DefaultCompactionPlanner::new(options.clone())?
        .with_index_remapper(custom_remapper.unwrap_or(&DatasetIndexRemapperOptions::default()))
        .plan(dataset)
        .await?;
    if options.defer_index_remap || has_custom_remapper || dataset.manifest().uses_stable_row_ids()
    {
        return Ok(plan);
    }

    if plan.tasks.is_empty() {
        return Ok(plan);
    }
    let affected_fragments: HashSet<u64> = plan
        .tasks
        .iter()
        .flat_map(|task| task.fragments.iter().map(|fragment| fragment.id))
        .collect();

    for segment in dataset.load_indices().await?.iter() {
        if !segment_touches_fragments(
            segment
                .fragment_bitmap
                .as_ref()
                .map(|fragment_bitmap| fragment_bitmap.iter()),
            &affected_fragments,
        ) {
            continue;
        }
        let Some(field_id) = segment.fields.first() else {
            continue;
        };
        let Some(field) = dataset.schema().field_by_id(*field_id) else {
            continue;
        };
        let data_type = field.data_type();
        let Some(dimension) = sq_vector_dimension(&data_type) else {
            continue;
        };
        let dimension = u64::try_from(dimension).map_err(|_| Error::InvalidInput {
            message: format!(
                "SQ index '{}' has an invalid vector dimension of {}",
                segment.name, dimension
            ),
        })?;

        let field_path = dataset.schema().field_path(*field_id)?;
        let vector_index = match dataset
            .open_vector_index(&field_path, &segment.uuid, &NoOpMetricsCollector)
            .await
        {
            Ok(vector_index) => vector_index,
            Err(error) => {
                // The default remapper also treats an index it cannot open as
                // unusable and drops it, so it cannot reach the SQ take kernel.
                debug!(
                    "Skipping remap preflight for index segment {} because it could not be opened: {}",
                    segment.uuid, error
                );
                continue;
            }
        };
        if !matches!(
            vector_index.index_type(),
            IndexType::IvfSq | IndexType::IvfHnswSq
        ) {
            continue;
        }

        let partition_sizes = (0..vector_index.total_partitions())
            .map(|partition_id| vector_index.partition_size(partition_id) as u64);
        if let Some(partition_size) = oversized_sq_partition(partition_sizes, dimension) {
            let max_partition_size = MAX_ARROW_FIXED_SIZE_LIST_CHILD_INDEX / dimension;
            return Err(Error::InvalidInput {
                message: format!(
                    "Cannot compact table because SQ index '{}' segment {} has a partition with {} vectors of dimension {}. Arrow's fixed-size-list take kernel cannot remap partitions whose child array exceeds {} values. Recreate the index with default IVF partitioning, or enough partitions to keep each partition at or below {} vectors, before compacting.",
                    segment.name,
                    segment.uuid,
                    partition_size,
                    dimension,
                    MAX_ARROW_FIXED_SIZE_LIST_CHILD_INDEX,
                    max_partition_size,
                ),
            });
        }
    }

    Ok(plan)
}

/// Optional compaction tuning. Remote tables inherit omitted values from table
/// policy, then deployment/built-in defaults. Explicit values, including a zero
/// I/O budget, take precedence. Local tables use Lance defaults for omissions.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CompactionOverrides {
    pub target_rows_per_fragment: Option<usize>,
    pub max_source_rows: Option<usize>,
    /// Read-ahead budget in bytes; zero disables byte-based I/O backpressure.
    pub io_buffer_size: Option<u64>,
    pub batch_size: Option<usize>,
}

impl CompactionOverrides {
    pub(crate) fn into_options(self) -> CompactionOptions {
        let mut options = CompactionOptions::default();
        if let Some(target) = self.target_rows_per_fragment {
            options.target_rows_per_fragment = target;
        }
        options.max_source_rows = self.max_source_rows;
        options.io_buffer_size = self.io_buffer_size;
        options.batch_size = self.batch_size;
        options
    }
}

impl TryFrom<CompactionOptions> for CompactionOverrides {
    type Error = Error;

    fn try_from(options: CompactionOptions) -> Result<Self> {
        let mut remaining = options.clone();
        let defaults = CompactionOptions::default();
        remaining.target_rows_per_fragment = defaults.target_rows_per_fragment;
        remaining.max_source_rows = defaults.max_source_rows;
        remaining.io_buffer_size = defaults.io_buffer_size;
        remaining.batch_size = defaults.batch_size;
        if remaining != defaults {
            return Err(Error::NotSupported { message: "remote CompactionOptions support only target_rows_per_fragment, max_source_rows, io_buffer_size, and batch_size; other options must retain their defaults".into() });
        }
        Ok(Self {
            target_rows_per_fragment: Some(options.target_rows_per_fragment),
            max_source_rows: options.max_source_rows,
            io_buffer_size: options.io_buffer_size,
            batch_size: options.batch_size,
        })
    }
}

/// Optimize the dataset.
///
/// Similar to `VACUUM` in PostgreSQL, it offers different options to
/// optimize different parts of the table on disk.
///
/// By default, it optimizes everything, as [`OptimizeAction::All`].
#[derive(Default)]
pub enum OptimizeAction {
    /// Run all optimizations with default values
    #[default]
    All,
    /// Compacts files in the dataset
    ///
    /// LanceDb uses a readonly filesystem for performance and safe concurrency.  Every time
    /// new data is added it will be added into new files.  Small files
    /// can hurt both read and write performance.  Compaction will merge small files
    /// into larger ones.
    ///
    /// All operations that modify data (add, delete, update, merge insert, etc.) will create
    /// new files.  If these operations are run frequently then compaction should run frequently.
    ///
    /// If these operations are never run (search only) then compaction is not necessary.
    ///
    /// # LanceDB Enterprise (remote tables)
    ///
    /// A remote table supports per-job `target_rows_per_fragment`,
    /// `max_source_rows`, `io_buffer_size`, and `batch_size`. Other non-default
    /// options and custom `remap_options` return [`crate::Error::NotSupported`]
    /// before submission. The server must support these SQL options; errors
    /// from older servers are returned without dropping the settings.
    /// The source-row budget admits whole tasks. On current Enterprise servers,
    /// worker planning fails if the budget cannot admit the first useful task,
    /// reporting its required live rows and source fragment count. Older servers
    /// may instead finish without rewriting data in this case.
    /// Zero I/O buffer size disables byte-based I/O
    /// backpressure. Use a positive size to limit I/O read-ahead; this is not a
    /// total-memory limit. Row targets, source-row budgets, and batch sizes must
    /// be positive.
    /// The legacy Lance options type cannot distinguish an omitted fragment target
    /// from its default value; that default is treated as unspecified remotely.
    /// Use [`crate::Table::compact`] with [`CompactionOverrides`] to explicitly
    /// override a table target with the Lance default value.
    /// Omitted options inherit table tuning, then deployment/built-in defaults; options
    /// affect only this job, without changing ongoing table policy.
    ///
    /// It submits a durable
    /// compaction job to the server over SQL and waits for that submission to
    /// be confirmed, not for compaction itself to finish: the job then runs
    /// asynchronously on the server, so this call can return well before the
    /// data is actually compacted. Because of that, the returned
    /// [`OptimizeStats::compaction`] is a zeroed [`CompactionMetrics`]
    /// placeholder rather than the real counts a local table reports.
    ///
    /// ```
    /// use lancedb::{Table, table::{CompactionOptions, OptimizeAction}};
    /// # async fn compact(table: &Table) -> lancedb::Result<()> {
    /// table.optimize(OptimizeAction::Compact {
    ///     options: CompactionOptions {
    ///         target_rows_per_fragment: 100_000,
    ///         max_source_rows: Some(1_000_000),
    ///         io_buffer_size: Some(64 * 1024 * 1024),
    ///         batch_size: Some(1024),
    ///         ..Default::default()
    ///     },
    ///     remap_options: None,
    /// }).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// A branch-scoped table handle compacts that branch. Current Enterprise
    /// servers validate the table and branch through the service catalog before
    /// creating the compaction job, so a nonexistent branch fails submission.
    /// Older servers may accept submission and fail the compaction job
    /// asynchronously instead.
    Compact {
        options: CompactionOptions,
        remap_options: Option<Arc<dyn IndexRemapperOptions>>,
    },
    /// Prune old version of datasets
    ///
    /// Every change in LanceDb is additive.  When data is removed from a dataset a new version is
    /// created that doesn't contain the removed data.  However, the old version, which does contain
    /// the removed data, is left in place.  This is necessary for consistency and concurrency and
    /// also enables time travel functionality like the ability to checkout an older version of the
    /// dataset to undo changes.
    ///
    /// Over time, these old versions can consume a lot of disk space.  The prune operation will
    /// remove versions of the dataset that are older than a certain age.  This will free up the
    /// space used by that old data.
    ///
    /// Once a version is pruned it can no longer be checked out.
    Prune {
        /// The duration of time to keep versions of the dataset.
        older_than: Option<Duration>,
        /// Because they may be part of an in-progress transaction, files newer than 7 days old are not deleted by default.
        /// If you are sure that there are no in-progress transactions, then you can set this to True to delete all files older than `older_than`.
        ///
        /// **WARNING**: This should only be set to true if you can guarantee that no other process is
        /// currently working on this dataset.  Otherwise the dataset could be put into a corrupted state.
        delete_unverified: Option<bool>,
        /// Tagged versions are never removed, regardless of their age.
        ///
        /// If true, an error will be returned if there are any old versions that are still tagged.
        /// If false or `None` (the default), tagged versions are silently retained and all other
        /// old versions are removed.
        error_if_tagged_old_versions: Option<bool>,
    },
    /// Optimize the indices
    ///
    /// This operation optimizes all indices in the table.  When new data is added to LanceDb
    /// it is not added to the indices.  However, it can still turn up in searches because the search
    /// function will scan both the indexed data and the unindexed data in parallel.  Over time, the
    /// unindexed data can become large enough that the search performance is slow.  This operation
    /// will add the unindexed data to the indices without rerunning the full index creation process.
    ///
    /// Optimizing an index is faster than re-training the index but it does not typically adjust the
    /// underlying model relied upon by the index.  This can eventually lead to poor search accuracy
    /// and so users may still want to occasionally retrain the index after adding a large amount of
    /// data.
    ///
    /// For example, when using IVF, an index will create clusters.  Optimizing an index assigns unindexed
    /// data to the existing clusters, but it does not move the clusters or create new clusters.
    ///
    /// Use [`OptimizeOptions::with_num_threads`] to bound the compute-stage parallelism of
    /// index optimization, like [`CompactionOptions::num_threads`] for compaction. The value
    /// must be greater than zero. This is not a process-wide CPU or thread limit: I/O and
    /// independent stages may still run concurrently. Index optimization runs only on LanceDB
    /// Embedded tables.
    ///
    /// ```
    /// use lancedb::table::{OptimizeAction, OptimizeOptions};
    /// # use lancedb::Table;
    /// # async fn optimize(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// table
    ///     .optimize(OptimizeAction::Index(OptimizeOptions::default().with_num_threads(2)))
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    Index(OptimizeOptions),
}

/// Statistics about the optimization.
#[derive(Debug, Default)]
pub struct OptimizeStats {
    /// Stats of the file compaction.
    pub compaction: Option<CompactionMetrics>,

    /// Stats of the version pruning
    pub prune: Option<RemovalStats>,
}

async fn writable_dataset_for_step(
    table: &NativeTable,
    expected_branch: Option<Option<&str>>,
) -> Result<Arc<lance::Dataset>> {
    match expected_branch {
        Some(branch) => table.dataset.writable_dataset_on_branch(branch).await,
        None => table.dataset.writable_dataset().await,
    }
}

/// Internal implementation of optimize_indices
///
/// This logic was moved from NativeTable to keep table.rs clean.
async fn optimize_indices_on_branch(
    table: &NativeTable,
    options: &OptimizeOptions,
    expected_branch: Option<Option<&str>>,
) -> Result<()> {
    info!("LanceDB: optimizing indices: {:?}", options);
    let mut dataset = (*writable_dataset_for_step(table, expected_branch).await?).clone();
    let result = dataset.optimize_indices(options).await;
    table.dataset.reload_on_conflict(result).await?;
    table.dataset.update(dataset);
    Ok(())
}

/// Remove old versions of the dataset from disk.
///
/// # Arguments
/// * `older_than` - The duration of time to keep versions of the dataset.
/// * `delete_unverified` - Because they may be part of an in-progress
///   transaction, files newer than 7 days old are not deleted by default.
///   If you are sure that there are no in-progress transactions, then you
///   can set this to True to delete all files older than `older_than`.
///
///   **WARNING**: This should only be set to true if you can guarantee that
///   no other process is currently working on this dataset.  Otherwise the
///   dataset could be put into a corrupted state.
///
/// * `error_if_tagged_old_versions` - Tagged versions are always retained.  If
///   this is true, an error is returned when a tagged version is older than the
///   cutoff.  Defaults to false (the tagged versions are retained silently),
///   unlike Lance's own default, so that `optimize` does not fail (and skip the
///   steps after pruning) once a tagged version ages past the cutoff.
///
/// This calls into [lance::dataset::Dataset::cleanup_old_versions] and
/// returns the result.
async fn cleanup_old_versions_on_branch(
    table: &NativeTable,
    older_than: Duration,
    delete_unverified: Option<bool>,
    error_if_tagged_old_versions: Option<bool>,
    expected_branch: Option<Option<&str>>,
) -> Result<RemovalStats> {
    let dataset = writable_dataset_for_step(table, expected_branch).await?;
    let stats = dataset
        .cleanup_old_versions(
            older_than,
            delete_unverified,
            Some(error_if_tagged_old_versions.unwrap_or(false)),
        )
        .await?;
    // Computed-column signature sidecars live outside lance's directories;
    // drop the ones the surviving versions no longer reference.
    let removed =
        super::freshness::prune_sidecars(&dataset, delete_unverified.unwrap_or(false)).await?;
    if removed > 0 {
        log::debug!("removed {removed} unreferenced computed-column signature sidecars");
    }
    Ok(stats)
}

/// Remove dataset versions committed before an absolute timestamp.
pub(crate) async fn cleanup_old_versions_before(
    table: &NativeTable,
    before_timestamp: DateTime<Utc>,
    delete_unverified: Option<bool>,
    error_if_tagged_old_versions: Option<bool>,
) -> Result<RemovalStats> {
    cleanup_old_versions_before_on_branch(
        table,
        before_timestamp,
        delete_unverified,
        error_if_tagged_old_versions,
        None,
    )
    .await
}

async fn cleanup_old_versions_before_on_branch(
    table: &NativeTable,
    before_timestamp: DateTime<Utc>,
    delete_unverified: Option<bool>,
    error_if_tagged_old_versions: Option<bool>,
    expected_branch: Option<Option<&str>>,
) -> Result<RemovalStats> {
    let dataset = writable_dataset_for_step(table, expected_branch).await?;
    let mut policy = CleanupPolicyBuilder::default().before_timestamp(before_timestamp);
    if let Some(delete_unverified) = delete_unverified {
        policy = policy.delete_unverified(delete_unverified);
    }
    // Tagged versions are retained rather than raising an error unless asked.
    policy = policy.error_if_tagged_old_versions(error_if_tagged_old_versions.unwrap_or(false));
    let stats = dataset.cleanup_with_policy(policy.build()).await?;
    // Computed-column signature sidecars live outside lance's directories;
    // drop the ones the surviving versions no longer reference.
    let removed =
        super::freshness::prune_sidecars(&dataset, delete_unverified.unwrap_or(false)).await?;
    if removed > 0 {
        log::debug!("removed {removed} unreferenced computed-column signature sidecars");
    }
    Ok(stats)
}

/// Compact files in the dataset and return the metrics plus the branch that
/// was compacted so multi-step maintenance stays bound to that branch.
///
/// This can be run after making several small appends to optimize the table
/// for faster reads.
///
/// This calls into [lance::dataset::optimize::compact_files_with_planner].
async fn compact_files_with_branch(
    table: &NativeTable,
    options: CompactionOptions,
    remap_options: Option<Arc<dyn IndexRemapperOptions>>,
) -> Result<(CompactionMetrics, Option<String>)> {
    let mut dataset = (*table.dataset.writable_dataset().await?).clone();
    let branch = dataset.manifest().branch.clone();
    tracing::info!(target: TRACE_DATASET_EVENTS, event=DATASET_COMPACTING_EVENT, uri = dataset.uri());
    let plan = validate_sq_index_remapping(&dataset, &options, remap_options.as_deref()).await?;
    let planner = PrecomputedCompactionPlanner::new(plan);
    let result = compact_files_with_planner(&mut dataset, remap_options, &planner).await;
    let metrics = table.dataset.reload_on_conflict(result).await?;
    table.dataset.update(dataset);
    Ok((metrics, branch))
}

/// Run compaction, pruning, and index optimization on one branch.
pub(crate) async fn execute_optimize_full(
    table: &NativeTable,
    compaction_options: CompactionOptions,
    older_than: Option<Duration>,
    before_timestamp: Option<DateTime<Utc>>,
    delete_unverified: Option<bool>,
    index_options: OptimizeOptions,
) -> Result<OptimizeStats> {
    let (compaction, expected_branch) =
        compact_files_with_branch(table, compaction_options, None).await?;
    let prune = if let Some(before_timestamp) = before_timestamp {
        cleanup_old_versions_before_on_branch(
            table,
            before_timestamp,
            delete_unverified,
            None,
            Some(expected_branch.as_deref()),
        )
        .await?
    } else {
        cleanup_old_versions_on_branch(
            table,
            older_than.unwrap_or(Duration::try_days(7).expect("valid delta")),
            delete_unverified,
            None,
            Some(expected_branch.as_deref()),
        )
        .await?
    };
    optimize_indices_on_branch(table, &index_options, Some(expected_branch.as_deref())).await?;
    Ok(OptimizeStats {
        compaction: Some(compaction),
        prune: Some(prune),
    })
}

/// Execute the optimize operation on the table.
///
/// This is the main entry point for all optimization operations.
pub(crate) async fn execute_optimize(
    table: &NativeTable,
    action: OptimizeAction,
) -> Result<OptimizeStats> {
    let mut stats = OptimizeStats {
        compaction: None,
        prune: None,
    };
    match action {
        OptimizeAction::All => {
            return execute_optimize_full(
                table,
                CompactionOptions::default(),
                Some(Duration::try_days(7).expect("valid delta")),
                None,
                None,
                OptimizeOptions::default(),
            )
            .await;
        }
        OptimizeAction::Compact {
            options,
            remap_options,
        } => {
            stats.compaction = Some(
                compact_files_with_branch(table, options, remap_options)
                    .await?
                    .0,
            );
        }
        OptimizeAction::Prune {
            older_than,
            delete_unverified,
            error_if_tagged_old_versions,
        } => {
            stats.prune = Some(
                cleanup_old_versions_on_branch(
                    table,
                    older_than.unwrap_or(Duration::try_days(7).expect("valid delta")),
                    delete_unverified,
                    error_if_tagged_old_versions,
                    None,
                )
                .await?,
            );
        }
        OptimizeAction::Index(options) => {
            optimize_indices_on_branch(table, &options, None).await?;
        }
    }
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use super::{oversized_sq_partition, segment_touches_fragments, sq_vector_dimension};
    use arrow::compute::concat_batches;
    use arrow_array::{
        Array, FixedSizeListArray, Float32Array, Int32Array, RecordBatch, StringArray,
        cast::AsArray,
        types::{Float32Type, Int32Type},
    };
    use arrow_schema::{DataType, Field, Schema};
    use lance::index::DatasetIndexExt;
    use lance_arrow::FixedSizeListArrayExt;
    use lance_index::frag_reuse::FRAG_REUSE_INDEX_NAME;
    use rstest::rstest;
    use std::{collections::HashSet, sync::Arc};

    use crate::connect;
    use crate::database::listing::OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS;
    use crate::index::{
        Index,
        scalar::BTreeIndexBuilder,
        vector::{
            IvfFlatIndexBuilder, IvfHnswSqIndexBuilder, IvfRqIndexBuilder, IvfSqIndexBuilder,
        },
    };
    use crate::query::{ExecutableQuery, QueryBase};
    use crate::table::{CompactionOptions, OptimizeAction, OptimizeOptions, OptimizeStats};
    use futures::TryStreamExt;

    /// Regression test for https://github.com/lancedb/lancedb/issues/2866.
    #[test]
    fn test_detect_oversized_sq_partition() {
        const DIMENSION: u64 = 4095;
        let safe_size = u32::MAX as u64 / DIMENSION;

        assert_eq!(
            oversized_sq_partition([safe_size, safe_size + 1], DIMENSION),
            Some(safe_size + 1)
        );
        assert_eq!(
            oversized_sq_partition([safe_size / 2, safe_size / 2 + 1], DIMENSION),
            None
        );
    }

    #[test]
    fn test_segment_touches_fragments_includes_unknown_coverage() {
        let affected_fragments = HashSet::from([7]);

        assert!(segment_touches_fragments(
            Some([7_u32]),
            &affected_fragments
        ));
        assert!(!segment_touches_fragments(
            Some([8_u32]),
            &affected_fragments
        ));
        assert!(segment_touches_fragments(
            None::<[u32; 0]>,
            &affected_fragments
        ));
    }

    #[test]
    fn test_sq_vector_dimension_includes_multivectors() {
        const DIMENSION: i32 = 4095;
        let vector = DataType::FixedSizeList(
            Arc::new(Field::new("item", DataType::Float32, false)),
            DIMENSION,
        );
        let multivector = DataType::List(Arc::new(Field::new("item", vector.clone(), false)));

        assert_eq!(sq_vector_dimension(&vector), Some(DIMENSION));
        assert_eq!(sq_vector_dimension(&multivector), Some(DIMENSION));
        assert_eq!(sq_vector_dimension(&DataType::Float32), None);
    }

    #[tokio::test]
    async fn test_compact_legacy_vector_index_with_unknown_fragment_coverage() {
        use lance::Dataset;
        use lance::index::vector::{IndexFileVersion, VectorIndexParams};
        use lance::index::{DatasetIndexExt, DatasetIndexInternalExt};
        use lance_index::IndexType;
        use lance_linalg::distance::MetricType;
        use lance_table::io::commit::write_manifest_file_to_path;

        const INDEX_NAME: &str = "legacy_ivf_pq";
        const ROWS: i32 = 128;
        const DIMENSION: i32 = 8;

        let tmpdir = tempfile::tempdir().unwrap();
        let conn = connect(tmpdir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let vectors = FixedSizeListArray::try_new_from_values(
            Float32Array::from_iter_values((0..ROWS).flat_map(|row| {
                (0..DIMENSION).map(move |offset| (row * DIMENSION + offset) as f32)
            })),
            DIMENSION,
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "vector",
            vectors.data_type().clone(),
            false,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(vectors)]).unwrap();
        let table = conn
            .create_table("test_legacy_vector_compact", batch.clone())
            .execute()
            .await
            .unwrap();
        table.add(batch.clone()).execute().await.unwrap();
        table.add(batch).execute().await.unwrap();
        let mut dataset = (*table.dataset().unwrap().get().await.unwrap()).clone();
        let mut params = VectorIndexParams::ivf_pq(1, 8, 1, MetricType::L2, 10);
        params.version(IndexFileVersion::Legacy);
        dataset
            .create_index(
                &["vector"],
                IndexType::Vector,
                Some(INDEX_NAME.to_string()),
                &params,
                true,
            )
            .await
            .unwrap();
        table.dataset().unwrap().update(dataset);

        let dataset = table.dataset().unwrap().get().await.unwrap();
        let mut segments = dataset.load_indices_by_name(INDEX_NAME).await.unwrap();
        assert_eq!(segments.len(), 1);
        let original = segments.pop().unwrap();
        let field_path = dataset.schema().field_path(original.fields[0]).unwrap();
        let vector_index = dataset
            .open_vector_index(
                &field_path,
                &original.uuid,
                &lance_index::metrics::NoOpMetricsCollector,
            )
            .await
            .unwrap();
        assert_eq!(vector_index.index_type(), IndexType::IvfPq);
        assert_eq!(
            vector_index.statistics().unwrap()["index_file_version"],
            "Legacy"
        );
        let mut legacy = original.clone();
        legacy.fragment_bitmap = None;
        let object_store = dataset.storage(None).await.unwrap();
        let mut manifest = dataset.manifest().clone();
        manifest.index_section = None;
        manifest.transaction_section = None;
        let manifest_path = dataset.manifest_location().path.clone();
        object_store.delete(&manifest_path).await.unwrap();
        write_manifest_file_to_path(
            object_store.as_ref(),
            &mut manifest,
            Some(vec![legacy]),
            &manifest_path,
            None,
        )
        .await
        .unwrap();
        let legacy_dataset = Dataset::open(dataset.uri()).await.unwrap();
        table.dataset().unwrap().update(legacy_dataset);

        let dataset = table.dataset().unwrap().get().await.unwrap();
        let description_error = dataset
            .describe_indices(None)
            .await
            .err()
            .expect("legacy coverage should be unknown to index descriptions");
        assert!(
            description_error
                .to_string()
                .contains("Fragment bitmap is required")
        );

        let stats = table
            .optimize(OptimizeAction::Compact {
                options: CompactionOptions {
                    target_rows_per_fragment: 1_000,
                    ..Default::default()
                },
                remap_options: None,
            })
            .await
            .unwrap();
        assert!(stats.compaction.unwrap().fragments_removed > 0);
        assert_eq!(table.count_rows(None).await.unwrap(), ROWS as usize * 3);
    }

    #[tokio::test]
    async fn test_optimize_compact_simple() {
        let conn = connect("memory://").execute().await.unwrap();

        // Create a table with initial data
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from_iter_values(0..100))],
        )
        .unwrap();

        let table = conn
            .create_table("test_compact", batch)
            .execute()
            .await
            .unwrap();

        // Add more data to create multiple fragments
        for i in 0..5 {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int32Array::from_iter_values(
                    (i * 100 + 100)..((i + 1) * 100 + 100),
                ))],
            )
            .unwrap();
            table.add(batch).execute().await.unwrap();
        }

        // Verify we have multiple fragments before compaction
        let initial_row_count = table.count_rows(None).await.unwrap();
        assert_eq!(initial_row_count, 600);

        // Run compaction
        let stats = table
            .optimize(OptimizeAction::Compact {
                options: CompactionOptions {
                    target_rows_per_fragment: 1000,
                    ..Default::default()
                },
                remap_options: None,
            })
            .await
            .unwrap();

        // Verify compaction occurred
        assert!(stats.compaction.is_some());
        let compaction_metrics = stats.compaction.unwrap();
        assert!(compaction_metrics.fragments_removed > 0);

        // Verify data integrity after compaction
        let final_row_count = table.count_rows(None).await.unwrap();
        assert_eq!(final_row_count, 600);

        // Verify data content is correct
        let batches = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 600);

        // Verify the values are as expected
        let mut all_values: Vec<i32> = Vec::new();
        for batch in &batches {
            let array = batch["i"].as_any().downcast_ref::<Int32Array>().unwrap();
            all_values.extend(array.values().iter().copied());
        }
        all_values.sort();
        let expected: Vec<i32> = (0..600).collect();
        assert_eq!(all_values, expected);
    }

    #[tokio::test]
    async fn test_parallel_compaction_reserves_fragment_ids_once() {
        let conn = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from_iter_values(0..10))])
                .unwrap();

        let table = conn
            .create_table("test_parallel_compaction", batch.clone())
            .execute()
            .await
            .unwrap();

        // Create 64 fragments. With a 20-row target, compaction plans 32 tasks,
        // which is more than the commit retry limit that used to be exhausted
        // when each parallel task reserved fragment IDs independently.
        for _ in 1..64 {
            table.add(batch.clone()).execute().await.unwrap();
        }

        // Legacy row IDs require fragment IDs before an index can be remapped.
        assert!(
            !table
                .as_native()
                .unwrap()
                .manifest()
                .await
                .unwrap()
                .uses_stable_row_ids()
        );
        table
            .create_index(&["i"], Index::BTree(BTreeIndexBuilder::default()))
            .execute()
            .await
            .unwrap();

        let version_before = table.version().await.unwrap();
        let stats = table
            .optimize(OptimizeAction::Compact {
                options: CompactionOptions {
                    target_rows_per_fragment: 20,
                    num_threads: Some(64),
                    ..Default::default()
                },
                remap_options: None,
            })
            .await
            .unwrap()
            .compaction
            .unwrap();

        assert_eq!(stats.fragments_removed, 64);
        assert_eq!(stats.fragments_added, 32);
        assert_eq!(table.count_rows(None).await.unwrap(), 640);
        assert_eq!(
            table.version().await.unwrap(),
            version_before + 2,
            "parallel compaction should use one fragment reservation commit and one rewrite commit"
        );
    }

    #[tokio::test]
    async fn test_compact_with_concurrent_add() {
        const NUM_FRAGMENTS: usize = 5;
        const ROWS_PER_FRAGMENT: i32 = 300;

        let tmpdir = tempfile::tempdir().unwrap();
        let conn = connect(tmpdir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from_iter_values(0..ROWS_PER_FRAGMENT))],
        )
        .unwrap();

        let table = conn
            .create_table("test_concurrent_compact", batch.clone())
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
            .execute()
            .await
            .unwrap();
        for _ in 0..NUM_FRAGMENTS {
            table.add(batch.clone()).execute().await.unwrap();
        }

        // Use separate handles so the two writes actually overlap, as they can
        // when different Node connections operate on the same S3 table.
        let compact_table = conn
            .open_table("test_concurrent_compact")
            .execute()
            .await
            .unwrap();
        let append_table = conn
            .open_table("test_concurrent_compact")
            .execute()
            .await
            .unwrap();
        let compact_task = tokio::spawn(async move {
            compact_table
                .optimize(OptimizeAction::Compact {
                    options: CompactionOptions {
                        target_rows_per_fragment: 1_000,
                        ..Default::default()
                    },
                    remap_options: None,
                })
                .await
        });
        tokio::task::yield_now().await;
        for _ in 0..NUM_FRAGMENTS {
            append_table.add(batch.clone()).execute().await.unwrap();
        }
        compact_task.await.unwrap().unwrap();

        let table = conn
            .open_table("test_concurrent_compact")
            .execute()
            .await
            .unwrap();
        let dataset = table.dataset().unwrap().get().await.unwrap();
        let fragment_ids = dataset
            .get_fragments()
            .iter()
            .map(|fragment| fragment.id())
            .collect::<Vec<_>>();
        assert!(fragment_ids.windows(2).all(|ids| ids[0] < ids[1]));

        // A second compaction exposed the original out-of-order row-id bug.
        table
            .optimize(OptimizeAction::Compact {
                options: CompactionOptions {
                    target_rows_per_fragment: 1_000,
                    ..Default::default()
                },
                remap_options: None,
            })
            .await
            .unwrap();
        assert_eq!(
            table.count_rows(None).await.unwrap(),
            ROWS_PER_FRAGMENT as usize * (NUM_FRAGMENTS * 2 + 1)
        );
    }

    #[tokio::test]
    async fn test_optimize_prune_versions() {
        let conn = connect("memory://").execute().await.unwrap();

        // Create a table
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from_iter_values(0..10))],
        )
        .unwrap();

        let table = conn
            .create_table("test_prune", batch)
            .execute()
            .await
            .unwrap();

        // Make several modifications to create versions
        for i in 0..5 {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int32Array::from_iter_values(
                    (i * 10 + 10)..((i + 1) * 10 + 10),
                ))],
            )
            .unwrap();
            table.add(batch).execute().await.unwrap();
        }

        // Verify multiple versions exist
        let versions = table.list_versions().await.unwrap();
        assert!(versions.len() > 1);

        // Run prune with a very old cutoff (won't delete recent versions)
        let stats = table
            .optimize(OptimizeAction::Prune {
                older_than: Some(chrono::Duration::try_days(0).unwrap()),
                delete_unverified: Some(true),
                error_if_tagged_old_versions: None,
            })
            .await
            .unwrap();

        // Prune-only operation should not have compaction stats
        assert!(stats.compaction.is_none());

        // Verify prune stats
        let prune_stats = stats.prune.unwrap();
        assert!(prune_stats.bytes_removed > 0);
        assert_eq!(prune_stats.old_versions, 5);

        // Verify data is still intact
        let final_row_count = table.count_rows(None).await.unwrap();
        assert_eq!(final_row_count, 60);

        // Verify data content is correct
        let batches = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let mut all_values: Vec<i32> = Vec::new();
        for batch in &batches {
            let array = batch["i"].as_any().downcast_ref::<Int32Array>().unwrap();
            all_values.extend(array.values().iter().copied());
        }
        all_values.sort();
        let expected: Vec<i32> = (0..60).collect();
        assert_eq!(all_values, expected);
    }

    #[tokio::test]
    async fn test_optimize_prune_retains_tagged_versions() {
        let tmpdir = tempfile::tempdir().unwrap();
        let conn = connect(tmpdir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)]));
        let make_batch = |start: i32| {
            RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int32Array::from_iter_values(start..start + 10))],
            )
            .unwrap()
        };

        let table = conn
            .create_table("test_prune_tagged", make_batch(0))
            .execute()
            .await
            .unwrap();
        // Tag the first version, then create more versions after it.
        table.tags().await.unwrap().create("keep", 1).await.unwrap();
        for i in 1..4 {
            table.add(make_batch(i * 10)).execute().await.unwrap();
        }
        assert_eq!(table.list_versions().await.unwrap().len(), 4);

        // Explicitly asking for an error still errors, and leaves everything in place.
        let err = table
            .optimize(OptimizeAction::Prune {
                older_than: Some(chrono::Duration::try_days(0).unwrap()),
                delete_unverified: Some(true),
                error_if_tagged_old_versions: Some(true),
            })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("tagged version"), "{err}");
        assert_eq!(table.list_versions().await.unwrap().len(), 4);

        // By default, tagged versions are retained and the other old versions are removed.
        let stats = table
            .optimize(OptimizeAction::Prune {
                older_than: Some(chrono::Duration::try_days(0).unwrap()),
                delete_unverified: Some(true),
                error_if_tagged_old_versions: None,
            })
            .await
            .unwrap();
        assert_eq!(stats.prune.unwrap().old_versions, 2);
        let mut versions = table
            .list_versions()
            .await
            .unwrap()
            .into_iter()
            .map(|v| v.version)
            .collect::<Vec<_>>();
        versions.sort();
        assert_eq!(versions, vec![1, 4]);

        // Same through the absolute-cutoff entry point used by the Node binding.
        table.add(make_batch(40)).execute().await.unwrap();
        let stats = table
            .optimize_prune_before(chrono::Utc::now(), Some(true), None)
            .await
            .unwrap();
        assert_eq!(stats.prune.unwrap().old_versions, 1);

        // The tagged version is still readable, including its data files.
        assert_eq!(table.count_rows(None).await.unwrap(), 50);
        table.checkout_tag("keep").await.unwrap();
        let batches = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 10);
    }

    #[tokio::test]
    async fn test_optimize_index() {
        let conn = connect("memory://").execute().await.unwrap();

        // Create a table with data
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from_iter_values(0..100))],
        )
        .unwrap();

        let table = conn
            .create_table("test_index_optimize", batch)
            .execute()
            .await
            .unwrap();

        // Create an index
        table
            .create_index(&["i"], Index::BTree(BTreeIndexBuilder::default()))
            .execute()
            .await
            .unwrap();

        // Add more data (unindexed)
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from_iter_values(100..200))],
        )
        .unwrap();
        table.add(batch).execute().await.unwrap();

        // Verify index stats before optimization
        let indices = table.list_indices().await.unwrap();
        assert_eq!(indices.len(), 1);
        let index_name = indices[0].name.clone();
        let stats_before = table.index_stats(&index_name).await.unwrap().unwrap();
        assert_eq!(stats_before.num_indexed_rows, 100);
        assert_eq!(stats_before.num_unindexed_rows, 100);

        // Run index optimization
        let stats = table
            .optimize(OptimizeAction::Index(Default::default()))
            .await
            .unwrap();

        // For index optimization, compaction and prune stats should be None
        assert!(stats.compaction.is_none());
        assert!(stats.prune.is_none());

        // Verify index stats after optimization
        let stats_after = table.index_stats(&index_name).await.unwrap().unwrap();
        assert_eq!(stats_after.num_indexed_rows, 200);
        assert_eq!(stats_after.num_unindexed_rows, 0);
        assert!(stats_after.num_indices.is_some());

        // Verify data integrity
        let final_row_count = table.count_rows(None).await.unwrap();
        assert_eq!(final_row_count, 200);
    }

    #[tokio::test]
    async fn test_optimize_index_with_num_threads() {
        let conn = connect("memory://").execute().await.unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from_iter_values(0..100))],
        )
        .unwrap();

        let table = conn
            .create_table("test_index_optimize_with_num_threads", batch)
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["i"], Index::BTree(BTreeIndexBuilder::default()))
            .execute()
            .await
            .unwrap();

        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from_iter_values(100..200))],
        )
        .unwrap();
        table.add(batch).execute().await.unwrap();

        let indices = table.list_indices().await.unwrap();
        assert_eq!(indices.len(), 1);
        let index_name = indices[0].name.clone();

        let error = table
            .optimize(OptimizeAction::Index(
                OptimizeOptions::default().with_num_threads(0),
            ))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("num_threads"));

        let stats_after_error = table.index_stats(&index_name).await.unwrap().unwrap();
        assert_eq!(stats_after_error.num_indexed_rows, 100);
        assert_eq!(stats_after_error.num_unindexed_rows, 100);

        table
            .optimize(OptimizeAction::Index(
                OptimizeOptions::default().with_num_threads(1),
            ))
            .await
            .unwrap();

        let stats_after = table.index_stats(&index_name).await.unwrap().unwrap();
        assert_eq!(stats_after.num_indexed_rows, 200);
        assert_eq!(stats_after.num_unindexed_rows, 0);
        assert_eq!(table.count_rows(None).await.unwrap(), 200);
    }

    #[tokio::test]
    async fn test_optimize_vector_index_after_delete_with_stable_row_ids() {
        const NUM_ROWS: i32 = 400;
        const DIMENSION: i32 = 32;

        let conn = connect("memory://").execute().await.unwrap();
        let vectors = FixedSizeListArray::try_new_from_values(
            Float32Array::from_iter_values((0..NUM_ROWS).flat_map(|id| {
                (0..DIMENSION).map(move |offset| ((id as f32 * 0.1) + (offset as f32 * 0.3)).sin())
            })),
            DIMENSION,
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("vector", vectors.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from_iter_values(0..NUM_ROWS)),
                Arc::new(vectors),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("test_vector_index_optimize_after_delete", batch)
            .storage_option(OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS, "true")
            .execute()
            .await
            .unwrap();

        table
            .create_index(
                &["vector"],
                Index::IvfRq(IvfRqIndexBuilder::default().num_partitions(4)),
            )
            .execute()
            .await
            .unwrap();
        table.delete("id % 3 = 0").await.unwrap();

        // Regression test for #3330: deleted stable row IDs used to become
        // misaligned with row addresses while joining small IVF partitions.
        table
            .optimize(OptimizeAction::Index(Default::default()))
            .await
            .unwrap();

        assert_eq!(table.count_rows(None).await.unwrap(), 266);
    }

    #[tokio::test]
    async fn test_optimize_all() {
        let conn = connect("memory://").execute().await.unwrap();

        // Create a table with data
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from_iter_values(0..100))],
        )
        .unwrap();

        let table = conn
            .create_table("test_optimize_all", batch)
            .execute()
            .await
            .unwrap();

        // Add more data
        for i in 0..3 {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int32Array::from_iter_values(
                    (i * 100 + 100)..((i + 1) * 100 + 100),
                ))],
            )
            .unwrap();
            table.add(batch).execute().await.unwrap();
        }

        // Run all optimizations
        let stats = table.optimize(OptimizeAction::All).await.unwrap();

        // Verify stats from both compaction and prune
        assert!(stats.compaction.is_some());
        assert!(stats.prune.is_some());

        // Verify data integrity
        let final_row_count = table.count_rows(None).await.unwrap();
        assert_eq!(final_row_count, 400);

        // Verify data content
        let batches = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let mut all_values: Vec<i32> = Vec::new();
        for batch in &batches {
            let array = batch["i"].as_any().downcast_ref::<Int32Array>().unwrap();
            all_values.extend(array.values().iter().copied());
        }
        all_values.sort();
        let expected: Vec<i32> = (0..400).collect();
        assert_eq!(all_values, expected);
    }

    #[tokio::test]
    async fn test_optimize_all_with_hnsw_index() {
        let conn = connect("memory://").execute().await.unwrap();

        let dimension = 8;
        let item_field = Arc::new(Field::new("item", DataType::Float32, true));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "vector",
            DataType::FixedSizeList(item_field.clone(), dimension),
            false,
        )]));

        let make_batch = |offset: usize| {
            let values = Float32Array::from_iter_values(
                (offset * dimension as usize..(offset + 128) * dimension as usize)
                    .map(|value| value as f32),
            );
            let vectors =
                FixedSizeListArray::try_new(item_field.clone(), dimension, Arc::new(values), None)
                    .unwrap();
            RecordBatch::try_new(schema.clone(), vec![Arc::new(vectors)]).unwrap()
        };

        let table = conn
            .create_table("test_hnsw_optimize", make_batch(0))
            .execute()
            .await
            .unwrap();
        for offset in [128, 256, 384] {
            table.add(make_batch(offset)).execute().await.unwrap();
        }

        table
            .create_index(
                &["vector"],
                Index::IvfHnswSq(IvfHnswSqIndexBuilder::default()),
            )
            .execute()
            .await
            .unwrap();

        let stats = table.optimize(OptimizeAction::All).await.unwrap();
        assert!(stats.compaction.unwrap().fragments_removed > 0);

        let indices = table.list_indices().await.unwrap();
        assert_eq!(indices.len(), 1);
        assert_eq!(indices[0].index_type, crate::index::IndexType::IvfHnswSq);

        let index_stats = table.index_stats(&indices[0].name).await.unwrap().unwrap();
        assert_eq!(index_stats.num_indexed_rows, 512);
        assert_eq!(index_stats.num_unindexed_rows, 0);
        assert_eq!(table.count_rows(None).await.unwrap(), 512);
    }

    /// Every append leaves an index segment of its own. Unless compaction merges
    /// these segments, it cannot combine the fragments they cover either. The
    /// appends are small and the index has one partition, so that updating the
    /// index has no reason to merge segments itself.
    #[rstest]
    #[case::ivf_flat(Index::IvfFlat(IvfFlatIndexBuilder::default().num_partitions(1)))]
    #[case::ivf_sq(Index::IvfSq(IvfSqIndexBuilder::default().num_partitions(1)))]
    #[tokio::test]
    async fn test_optimize_merges_vector_index_segments(#[case] index: Index) {
        let make_batch = |rows: std::ops::Range<i32>| {
            let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                rows.map(|row| Some([Some((row % 128) as f32), Some((row / 128) as f32)])),
                2,
            );
            RecordBatch::try_from_iter([("vector", Arc::new(vectors) as _)]).unwrap()
        };
        let conn = connect("memory://").execute().await.unwrap();
        let table = conn
            .create_table("segments", make_batch(0..1024))
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["vector"], index)
            .execute()
            .await
            .unwrap();
        for start in (1024..1184).step_by(32) {
            table
                .add(make_batch(start..start + 32))
                .execute()
                .await
                .unwrap();
            table.optimize(OptimizeAction::All).await.unwrap();
        }

        let indices = table.list_indices().await.unwrap();
        let stats = table.index_stats(&indices[0].name).await.unwrap().unwrap();
        assert_eq!(stats.num_indexed_rows, 1184);
        assert_eq!(stats.num_unindexed_rows, 0);
        // The last append is indexed after the compaction, so it stays separate.
        assert!(stats.num_indices.unwrap() <= 2, "{stats:?}");
        let fragments = table.stats().await.unwrap().fragment_stats.num_fragments;
        assert!(fragments <= 2, "{fragments} fragments");

        let nearest = table.query().nearest_to(&[69.0, 8.0]).unwrap();
        let rows: Vec<RecordBatch> = nearest
            .limit(1)
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let vector = rows[0]["vector"].as_fixed_size_list().value(0);
        assert_eq!(
            vector.as_primitive::<Float32Type>().values(),
            &[69.0f32, 8.0]
        );
    }

    #[tokio::test]
    async fn test_optimize_default_action() {
        // Verify that default action is All
        let action: OptimizeAction = Default::default();
        assert!(matches!(action, OptimizeAction::All));
    }

    #[tokio::test]
    async fn test_optimize_stats_default() {
        // Verify OptimizeStats default values
        let stats: OptimizeStats = Default::default();
        assert!(stats.compaction.is_none());
        assert!(stats.prune.is_none());
    }

    #[tokio::test]
    async fn test_compact_with_deferred_index_remap() {
        // Smoke test: verifies compaction with deferred index remap doesn't error.
        // We don't currently assert that remap is actually deferred.
        let conn = connect("memory://").execute().await.unwrap();

        // Create a table with data
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from_iter_values(0..100))],
        )
        .unwrap();

        let table = conn
            .create_table("test_deferred_remap", batch.clone())
            .execute()
            .await
            .unwrap();

        // Add more data
        table.add(batch).execute().await.unwrap();

        // Create an index
        table
            .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
            .execute()
            .await
            .unwrap();

        // Run compaction with deferred index remap
        let stats = table
            .optimize(OptimizeAction::Compact {
                options: CompactionOptions {
                    target_rows_per_fragment: 2000,
                    defer_index_remap: true,
                    ..Default::default()
                },
                remap_options: None,
            })
            .await
            .unwrap();

        assert!(stats.compaction.is_some());

        // Verify data integrity after compaction
        let final_row_count = table.count_rows(None).await.unwrap();
        assert_eq!(final_row_count, 200);

        // Verify data content is correct
        let batches = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let mut all_values: Vec<i32> = Vec::new();
        for batch in &batches {
            let array = batch["id"].as_any().downcast_ref::<Int32Array>().unwrap();
            all_values.extend(array.values().iter().copied());
        }
        all_values.sort();

        // Since we added the same data twice (0..100 twice), we expect 200 values
        // with values 0-99 appearing twice
        let mut expected: Vec<i32> = (0..100).chain(0..100).collect();
        expected.sort();
        assert_eq!(all_values, expected);
    }

    #[tokio::test]
    async fn test_refined_rq_query_after_deferred_compaction() {
        const ROWS: i32 = 128;
        const DIMENSION: i32 = 32;
        let conn = connect("memory://").execute().await.unwrap();
        let vectors = FixedSizeListArray::try_new_from_values(
            Float32Array::from_iter_values((0..ROWS).flat_map(|id| {
                (0..DIMENSION).map(move |offset| (id as f32 * 0.1 + offset as f32 * 0.3).sin())
            })),
            DIMENSION,
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("vector", vectors.data_type().clone(), false),
            ])),
            vec![
                Arc::new(Int32Array::from_iter_values(0..ROWS)),
                Arc::new(vectors),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("refined_rq_compaction", batch.slice(0, 64))
            .storage_option(OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS, "false")
            .execute()
            .await
            .unwrap();
        table.add(batch.slice(64, 64)).execute().await.unwrap();
        table
            .create_index(
                &["vector"],
                Index::IvfRq(
                    IvfRqIndexBuilder::default()
                        .num_partitions(4)
                        .num_bits(7)
                        .max_iterations(5),
                ),
            )
            .name("rq".to_string())
            .execute()
            .await
            .unwrap();
        table.delete("id % 7 = 0").await.unwrap();
        let dataset = table.dataset().unwrap().get().await.unwrap();
        assert_eq!(dataset.fragments().len(), 2);
        let original_index = dataset.load_indices_by_name("rq").await.unwrap()[0].uuid;

        let key = (0..DIMENSION)
            .map(|offset| (0.5 + offset as f32 * 0.3).sin())
            .collect::<Vec<_>>();
        let query = || {
            table
                .query()
                .only_if("id % 3 != 0")
                .nearest_to(key.as_slice())
                .unwrap()
                .nprobes(4)
                .unwrap()
                .limit(8)
        };
        let before = query()
            .fast_search()
            .refine_factor(4)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let before = concat_batches(&before[0].schema(), &before).unwrap();

        let stats = table
            .optimize(OptimizeAction::Compact {
                options: CompactionOptions {
                    target_rows_per_fragment: 256,
                    defer_index_remap: true,
                    ..Default::default()
                },
                remap_options: None,
            })
            .await
            .unwrap();
        assert_eq!(stats.compaction.unwrap().fragments_removed, 2);
        let dataset = table.dataset().unwrap().get().await.unwrap();
        assert_eq!(dataset.fragments().len(), 1);
        assert_eq!(
            dataset.load_indices_by_name("rq").await.unwrap()[0].uuid,
            original_index
        );
        assert!(
            dataset
                .load_indices()
                .await
                .unwrap()
                .iter()
                .any(|index| index.name == FRAG_REUSE_INDEX_NAME)
        );

        let refined = query().fast_search().refine_factor(4);
        let plan = refined.explain_plan(false).await.unwrap();
        assert!(plan.contains("ANNIvf"), "{plan}");
        let after = refined
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let after = concat_batches(&after[0].schema(), &after).unwrap();
        assert_eq!(after.num_rows(), 8);
        assert_eq!(after["id"].as_ref(), before["id"].as_ref());
        assert_eq!(after["_distance"].as_ref(), before["_distance"].as_ref());
        let found = after["id"].as_primitive::<Int32Type>().values();
        assert!(found.iter().all(|id| id % 7 != 0 && id % 3 != 0));
        assert!(after["_distance"].as_primitive::<Float32Type>().values()[0] < 1e-5);

        let exact = query()
            .bypass_vector_index()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let exact = concat_batches(&exact[0].schema(), &exact).unwrap();
        let truth = exact["id"].as_primitive::<Int32Type>().values();
        let recall = found.iter().filter(|id| truth.contains(id)).count() as f64 / 8.0;
        assert!(recall >= 0.5, "recall={recall}");
    }

    #[tokio::test]
    async fn test_compaction_preserves_schema() {
        let conn = connect("memory://").execute().await.unwrap();

        // Create a table with multiple columns
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
        ]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from_iter_values(0..10)),
                Arc::new(StringArray::from(
                    (0..10).map(|i| format!("name_{}", i)).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap();

        let original_schema = batch.schema();

        let table = conn
            .create_table("test_schema_preserved", batch.clone())
            .execute()
            .await
            .unwrap();

        // Add more data
        table.add(batch).execute().await.unwrap();

        // Run compaction
        table
            .optimize(OptimizeAction::Compact {
                options: CompactionOptions::default(),
                remap_options: None,
            })
            .await
            .unwrap();

        // Verify schema is preserved
        let current_schema = table.schema().await.unwrap();
        assert_eq!(current_schema, original_schema);

        // Verify data is intact and correct
        let batches = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 20);
    }

    #[tokio::test]
    async fn test_optimize_empty_table() {
        let conn = connect("memory://").execute().await.unwrap();

        // Create a table and delete all data
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from_iter_values(0..10))],
        )
        .unwrap();

        let table = conn
            .create_table("test_empty_optimize", batch)
            .execute()
            .await
            .unwrap();

        // Delete all rows
        table.delete("true").await.unwrap();

        // Verify table is empty
        assert_eq!(table.count_rows(None).await.unwrap(), 0);

        // Optimize should work on empty table
        let stats = table.optimize(OptimizeAction::All).await.unwrap();
        assert!(stats.compaction.is_some());
        assert!(stats.prune.is_some());

        // Verify table is still empty but schema is preserved
        assert_eq!(table.count_rows(None).await.unwrap(), 0);
        let current_schema = table.schema().await.unwrap();
        assert_eq!(current_schema, schema);
    }

    #[rstest]
    #[case::all(OptimizeAction::All)]
    #[case::compact(OptimizeAction::Compact {
        options: CompactionOptions::default(),
        remap_options: None,
    })]
    #[case::prune(OptimizeAction::Prune {
        older_than: Some(chrono::Duration::try_days(0).unwrap()),
        delete_unverified: Some(true),
        error_if_tagged_old_versions: None,
    })]
    #[case::index(OptimizeAction::Index(Default::default()))]
    #[tokio::test]
    async fn test_optimize_fails_on_checked_out_table(#[case] action: OptimizeAction) {
        let conn = connect("memory://").execute().await.unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from_iter_values(0..10))],
        )
        .unwrap();

        let table = conn
            .create_table("test_checkout_optimize", batch.clone())
            .execute()
            .await
            .unwrap();

        table.add(batch).execute().await.unwrap();

        table.checkout(1).await.unwrap();

        let result = table.optimize(action).await;
        assert!(result.is_err());

        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("cannot be modified when a specific version is checked out"),
            "Expected error message about checked out table, got: {}",
            err_msg
        );
    }

    #[derive(Debug)]
    struct SwitchBranchOnCommitNamespace {
        inner: Arc<dyn lance_namespace::LanceNamespace>,
        remaining_commits: Arc<std::sync::atomic::AtomicUsize>,
        handle: Arc<tokio::sync::Mutex<Option<crate::Table>>>,
        branch: &'static str,
    }

    #[async_trait::async_trait]
    impl lance_namespace::LanceNamespace for SwitchBranchOnCommitNamespace {
        fn namespace_id(&self) -> String {
            self.inner.namespace_id()
        }

        fn versions_derived_from_storage(&self) -> bool {
            self.inner.versions_derived_from_storage()
        }

        async fn describe_table(
            &self,
            request: lance_namespace::models::DescribeTableRequest,
        ) -> lance_core::Result<lance_namespace::models::DescribeTableResponse> {
            self.inner.describe_table(request).await
        }

        async fn declare_table(
            &self,
            request: lance_namespace::models::DeclareTableRequest,
        ) -> lance_core::Result<lance_namespace::models::DeclareTableResponse> {
            self.inner.declare_table(request).await
        }

        async fn create_table(
            &self,
            request: lance_namespace::models::CreateTableRequest,
            request_data: bytes::Bytes,
        ) -> lance_core::Result<lance_namespace::models::CreateTableResponse> {
            self.inner.create_table(request, request_data).await
        }

        async fn create_table_version(
            &self,
            request: lance_namespace::models::CreateTableVersionRequest,
        ) -> lance_core::Result<lance_namespace::models::CreateTableVersionResponse> {
            let response = self.inner.create_table_version(request).await?;
            let should_switch = {
                let mut current = self
                    .remaining_commits
                    .load(std::sync::atomic::Ordering::Acquire);
                loop {
                    let Some(next) = current.checked_sub(1) else {
                        break false;
                    };
                    match self.remaining_commits.compare_exchange_weak(
                        current,
                        next,
                        std::sync::atomic::Ordering::AcqRel,
                        std::sync::atomic::Ordering::Acquire,
                    ) {
                        Ok(_) => break current == 1,
                        Err(observed) => current = observed,
                    }
                }
            };
            if should_switch {
                let handle = self.handle.lock().await.take();
                if let Some(handle) = handle {
                    handle
                        .dataset()
                        .unwrap()
                        .as_branch(self.branch)
                        .await
                        .map_err(|e| lance_core::Error::io(e.to_string()))?;
                }
            }
            Ok(response)
        }

        async fn list_table_tags(
            &self,
            request: lance_namespace::models::ListTableTagsRequest,
        ) -> lance_core::Result<lance_namespace::models::ListTableTagsResponse> {
            self.inner.list_table_tags(request).await
        }

        async fn describe_table_version(
            &self,
            request: lance_namespace::models::DescribeTableVersionRequest,
        ) -> lance_core::Result<lance_namespace::models::DescribeTableVersionResponse> {
            self.inner.describe_table_version(request).await
        }

        async fn list_table_versions(
            &self,
            request: lance_namespace::models::ListTableVersionsRequest,
        ) -> lance_core::Result<lance_namespace::models::ListTableVersionsResponse> {
            self.inner.list_table_versions(request).await
        }
    }

    async fn setup_optimize_branch_race_table() -> (
        tempfile::TempDir,
        crate::Table,
        crate::Table,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<tokio::sync::Mutex<Option<crate::Table>>>,
        usize,
    ) {
        use std::collections::HashMap;
        use std::sync::atomic::AtomicUsize;

        let dir = tempfile::tempdir().unwrap();
        let inner = Arc::new(
            lance_namespace_impls::DirectoryNamespaceBuilder::new(dir.path().to_str().unwrap())
                .table_version_tracking_enabled(true)
                .build()
                .await
                .unwrap(),
        );
        let direct_db = crate::database::namespace::LanceNamespaceDatabase::from_namespace_client(
            inner.clone(),
            "dir".into(),
            HashMap::new(),
            HashMap::new(),
            Some(std::time::Duration::ZERO),
            None,
            HashSet::new(),
        );
        let direct_conn = crate::Connection::new(
            Arc::new(direct_db),
            Arc::new(crate::embeddings::MemoryRegistry::new()),
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Int32, true),
        ]));
        let make_batch = |ids: std::ops::Range<i32>| {
            let len = ids.len();
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from_iter_values(ids)),
                    Arc::new(Int32Array::from(vec![0; len])),
                ],
            )
            .unwrap()
        };
        let other = direct_conn
            .create_table("t", make_batch(0..100))
            .execute()
            .await
            .unwrap();
        other.add(make_batch(100..200)).execute().await.unwrap();
        assert_eq!(other.version().await.unwrap(), 2);

        let exp = other.create_branch("exp", 2u64).await.unwrap();
        exp.add(make_batch(200..210)).execute().await.unwrap();
        exp.add(make_batch(210..220)).execute().await.unwrap();
        let exp_versions_before = exp.list_versions().await.unwrap().len();
        assert!(exp_versions_before >= 3);
        assert_eq!(other.version().await.unwrap(), 2);

        let remaining_commits = Arc::new(AtomicUsize::new(0));
        let handle_slot = Arc::new(tokio::sync::Mutex::new(None));
        let race_ns = Arc::new(SwitchBranchOnCommitNamespace {
            inner,
            remaining_commits: remaining_commits.clone(),
            handle: handle_slot.clone(),
            branch: "exp",
        });
        let race_db = crate::database::namespace::LanceNamespaceDatabase::from_namespace_client(
            race_ns,
            "dir".into(),
            HashMap::new(),
            HashMap::new(),
            Some(std::time::Duration::ZERO),
            None,
            HashSet::new(),
        );
        let race_conn = crate::Connection::new(
            Arc::new(race_db),
            Arc::new(crate::embeddings::MemoryRegistry::new()),
        );
        let table = race_conn.open_table("t").execute().await.unwrap();
        assert_eq!(table.version().await.unwrap(), 2);
        *handle_slot.lock().await = Some(table.clone());
        (
            dir,
            table,
            other,
            remaining_commits,
            handle_slot,
            exp_versions_before,
        )
    }

    #[tokio::test]
    async fn test_optimize_full_before_timestamp_rejects_concurrent_as_branch_after_compaction() {
        let (_dir, table, other, remaining_commits, handle_slot, exp_versions_before) =
            setup_optimize_branch_race_table().await;
        remaining_commits.store(2, std::sync::atomic::Ordering::Release);
        let err = table
            .optimize_full(
                CompactionOptions::default(),
                None,
                Some(chrono::Utc::now() + chrono::Duration::hours(1)),
                Some(true),
            )
            .await
            .unwrap_err();
        assert!(handle_slot.lock().await.is_none());
        assert!(
            matches!(&err, crate::Error::InvalidInput { message } if message.contains("branch") && message.contains("exp")),
            "{err:?}"
        );
        assert_eq!(other.version().await.unwrap(), 4);
        assert_eq!(
            other
                .checkout_branch("exp", None)
                .await
                .unwrap()
                .list_versions()
                .await
                .unwrap()
                .len(),
            exp_versions_before
        );
    }

    #[tokio::test]
    async fn test_optimize_with_options_before_timestamp_rejects_concurrent_as_branch_after_compaction()
     {
        let (_dir, table, other, remaining_commits, handle_slot, exp_versions_before) =
            setup_optimize_branch_race_table().await;
        remaining_commits.store(2, std::sync::atomic::Ordering::Release);
        let err = table
            .optimize_with_options(
                Default::default(),
                None,
                Some(chrono::Utc::now() + chrono::Duration::hours(1)),
                Some(true),
                None,
            )
            .await
            .unwrap_err();
        assert!(handle_slot.lock().await.is_none());
        assert!(
            matches!(&err, crate::Error::InvalidInput { message } if message.contains("branch") && message.contains("exp")),
            "{err:?}"
        );
        assert_eq!(other.version().await.unwrap(), 4);
        assert_eq!(
            other
                .checkout_branch("exp", None)
                .await
                .unwrap()
                .list_versions()
                .await
                .unwrap()
                .len(),
            exp_versions_before
        );
    }

    #[tokio::test]
    async fn test_optimize_all_rejects_concurrent_as_branch_after_compaction() {
        let (_dir, table, other, remaining_commits, handle_slot, exp_versions_before) =
            setup_optimize_branch_race_table().await;
        remaining_commits.store(2, std::sync::atomic::Ordering::Release);
        let err = table.optimize(OptimizeAction::All).await.unwrap_err();
        assert!(handle_slot.lock().await.is_none());
        assert!(
            matches!(&err, crate::Error::InvalidInput { message } if message.contains("branch") && message.contains("exp")),
            "{err:?}"
        );
        assert_eq!(other.version().await.unwrap(), 4);
        assert_eq!(
            other
                .checkout_branch("exp", None)
                .await
                .unwrap()
                .list_versions()
                .await
                .unwrap()
                .len(),
            exp_versions_before
        );
    }
}
