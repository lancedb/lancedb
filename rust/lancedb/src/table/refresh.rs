// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Filling computed columns.
//!
//! A row without a value gets one; a row that has one keeps it unless its
//! fragment's inputs moved since it was computed, which `freshness` decides
//! from the manifest and stamps after every fill.
//!
//! A column's computed inputs are filled first -- the dependency graph is
//! walked once, each reachable column filled once in dependency order, each
//! fill its own commit. Every fill in the pass, the requested column's
//! included, covers only the fragments of the snapshot the pass started
//! from: a commit may rebase over a concurrent append, and the fragment that
//! admits carries placeholder nulls no earlier fill covered, so it waits for
//! a later refresh rather than being read as values. Two concurrent fills of
//! one input collide on its field in lance's conflict check, so a dependent
//! fill can only commit over inputs that were durable when it read them.
//!
//! Two passes per fragment. The first scans only the unfilled live rows and
//! evaluates the expression over them, which yields the exact fill count and
//! decides whether the fragment is staged at all -- a fragment where nothing
//! would change stages nothing, which is what lets an expression yielding
//! null settle instead of restaging forever. The second streams the
//! fragment's physical rows into `write_columns` a batch at a time, so peak
//! memory is bounded by a scan batch. The expression is evaluated by this
//! module, never through a projection alias, and only over rows being
//! filled: every other row -- deleted, or already holding a value -- has its
//! inputs masked to null first, so a poison value in a row nobody is filling
//! cannot fail the refresh.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::{
    Array, ArrayRef, LargeBinaryArray, RecordBatch, RecordBatchOptions, StructArray, new_null_array,
};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use datafusion_expr::ColumnarValue;
use futures::{Stream, StreamExt, TryStreamExt};
use lance::Dataset;
use lance::dataset::WriteDestination;
use lance::dataset::fragment::FileFragment;
use lance::dataset::transaction::Operation;
use lance_core::ROW_ID;
use lance_core::datatypes::{BlobHandling, Schema as LanceSchema};
use serde::{Deserialize, Serialize};

use super::NativeTable;
use super::computed_columns::{BoundExpression, ComputedColumnKind, computed_column_from_field};
use super::freshness::{self, SignatureMap, StalenessPlan};
use crate::function::validate_gpu_class_name;
use crate::job::Job;
use crate::{Error, Result};

/// Aggregate worker resources for one Enterprise Function refresh.
///
/// CPU is in millicores (1000 = one core) and memory is in bytes. These
/// values cap the Function workers together; they are not per-worker
/// allocations. The default GPU budget is zero, which describes a CPU-only
/// Function. This option is rejected by LanceDB Embedded refreshes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct FunctionWorkerResourceBudget {
    pub total_cpu_millis: u64,
    pub total_memory_bytes: u64,
    /// Aggregate GPU budget across the refresh. Zero is CPU-only.
    #[serde(default)]
    pub total_gpu_count: u32,
}

impl FunctionWorkerResourceBudget {
    /// Create a CPU-only aggregate budget.
    pub fn new(total_cpu_millis: u64, total_memory_bytes: u64) -> Self {
        Self {
            total_cpu_millis,
            total_memory_bytes,
            total_gpu_count: 0,
        }
    }

    /// Set the aggregate GPU budget.
    pub fn with_total_gpu_count(mut self, total_gpu_count: u32) -> Self {
        self.total_gpu_count = total_gpu_count;
        self
    }

    /// Require every per-tier resource limit to request at least one unit.
    pub fn validate(&self) -> Result<()> {
        if self.total_cpu_millis == 0 {
            return Err(Error::InvalidInput {
                message: "total_cpu_millis must be greater than zero".into(),
            });
        }
        if self.total_memory_bytes == 0 {
            return Err(Error::InvalidInput {
                message: "total_memory_bytes must be greater than zero".into(),
            });
        }
        Ok(())
    }
}

/// CPU, memory, and ephemeral-storage limits for one Function refresh
/// control-plane pod.
///
/// This sizes the supervisor or planning worker pod for a registered
/// Function refresh. LanceDB Embedded rejects it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct FunctionRefreshPodResources {
    /// CPU limit in millicores; 1000 is one CPU.
    pub cpu_millis: u64,
    /// Memory limit in bytes.
    pub memory_bytes: u64,
    /// Ephemeral storage limit in bytes.
    pub ephemeral_storage_bytes: u64,
}

impl FunctionRefreshPodResources {
    /// Create positive CPU, memory, and ephemeral-storage limits.
    pub fn new(cpu_millis: u64, memory_bytes: u64, ephemeral_storage_bytes: u64) -> Self {
        Self {
            cpu_millis,
            memory_bytes,
            ephemeral_storage_bytes,
        }
    }

    fn validate(&self, prefix: &str) -> Result<()> {
        for (name, value) in [
            ("cpu_millis", self.cpu_millis),
            ("memory_bytes", self.memory_bytes),
            ("ephemeral_storage_bytes", self.ephemeral_storage_bytes),
        ] {
            if value == 0 {
                return Err(Error::InvalidInput {
                    message: format!("{prefix}.{name} must be greater than zero"),
                });
            }
        }
        Ok(())
    }
}

/// Resources and sizing policy for the CPU-only planning fleet of one
/// registered Function refresh.
///
/// `resources` describes one planning worker pod. The remaining fields bound
/// how many workers may run and how much work each worker receives. LanceDB
/// Embedded rejects this option.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct FunctionRefreshPlanningConfig {
    /// CPU, memory, and ephemeral-storage limits for one planning worker.
    pub resources: FunctionRefreshPodResources,
    /// Maximum number of planning workers.
    pub max_workers: usize,
    /// Maximum rows assigned to one planning worker.
    pub rows_per_worker: u64,
    /// Maximum fragments assigned to one planning worker.
    pub fragments_per_worker: u64,
}

impl FunctionRefreshPlanningConfig {
    /// Create a planning configuration; every value must be positive.
    pub fn new(
        resources: FunctionRefreshPodResources,
        max_workers: usize,
        rows_per_worker: u64,
        fragments_per_worker: u64,
    ) -> Self {
        Self {
            resources,
            max_workers,
            rows_per_worker,
            fragments_per_worker,
        }
    }

    fn validate(&self) -> Result<()> {
        self.resources.validate("planning_workers.resources")?;
        if self.max_workers == 0 {
            return Err(Error::InvalidInput {
                message: "planning_workers.max_workers must be greater than zero".into(),
            });
        }
        if self.rows_per_worker == 0 {
            return Err(Error::InvalidInput {
                message: "planning_workers.rows_per_worker must be greater than zero".into(),
            });
        }
        if self.fragments_per_worker == 0 {
            return Err(Error::InvalidInput {
                message: "planning_workers.fragments_per_worker must be greater than zero".into(),
            });
        }
        Ok(())
    }
}

/// Options for refreshing a computed column.
///
/// Serializes to the Enterprise backfill request body, one key per set
/// option; the SQL `REFRESH COLUMN ... WHERE ... WITH (...)` form takes the
/// same names.
///
/// If set, `retry_job_id`, `retry_error_type`, and `function_version` must
/// each contain a non-whitespace character. To leave a retry option unset,
/// omit it or pass `None` in Python (sync or async) or `undefined` in
/// TypeScript. An explicit Function upgrade requires a version.
#[derive(Debug, Clone, Default, Serialize)]
#[non_exhaustive]
pub struct RefreshColumnOptions {
    /// Select exactly the current failed rows. Enterprise only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_errors: Option<bool>,
    /// Restrict retry selection to this job. Enterprise only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_job_id: Option<String>,
    /// Restrict retry selection to this exception class. Enterprise only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_error_type: Option<String>,
    /// Explicitly release and retry quarantined rows. Enterprise only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_quarantined: Option<bool>,
    /// Upgrade the bound Function to this exact version. Enterprise only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub function_version: Option<String>,
    /// Rows recomputed by a Function upgrade. Enterprise only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recompute: Option<crate::function::FunctionRecompute>,
    /// Only refresh the rows matching this SQL filter. Enterprise only.
    #[serde(rename = "where", skip_serializing_if = "Option::is_none")]
    pub where_clause: Option<String>,
    /// Total Function refresh attempts, including the initial job. Enterprise only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_job_attempts: Option<u32>,
    /// Override the Function's default user-code retry policy. Enterprise only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_policy: Option<crate::function::FunctionRetryPolicy>,
    /// Replace the registered Function's error classification for this refresh.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_classification: Option<crate::function::FunctionErrorClassification>,
    /// Action after user-code failure or retry exhaustion. Enterprise only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_policy: Option<crate::function::FunctionErrorPolicy>,
    /// Under a skip policy, fail the job once more than this share of rows
    /// has failed, 0 to 1. Enterprise only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_failed_fraction: Option<f64>,
    /// Under a skip policy, fail the job once more than this many rows have
    /// failed. Enterprise only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_failed_rows: Option<u64>,
    /// Deadline for one Function call, in seconds. Enterprise only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_timeout_seconds: Option<f64>,
    /// Deadline for Function initialization, in seconds. Enterprise only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub init_timeout_seconds: Option<f64>,
    /// Worker count for an expression column in LanceDB Enterprise;
    /// registered Function columns reject it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub num_workers: Option<usize>,
    /// At most this many executor processes per Function worker. Enterprise
    /// only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_executor_processes_per_worker: Option<u32>,
    /// Maximum rows per Function call in LanceDB Enterprise.
    ///
    /// Must be greater than zero. `None` uses the server default. This has no
    /// effect on expression-backed columns in LanceDB Embedded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub batch_size: Option<usize>,
    /// Override the registered Function's maximum concurrent user-code calls
    /// for this logical execution. Must be greater than zero. `None` uses the
    /// registration default, or disabled when the Function declares none.
    /// This is not an account quota and does not change total resource limits.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<u32>,
    /// Opt-in row-count threshold for publishing completed Function outputs.
    ///
    /// Must be greater than zero. `None` keeps whole-fragment publication.
    /// Actual publication boundaries can be larger than this threshold because
    /// they also depend on completed work and Function batching. LanceDB Embedded
    /// rejects this option.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub publication_interval_rows: Option<u64>,
    /// Total CPU budget for this execution, in millicores.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_cpu_millis: Option<u64>,
    /// Total memory budget for this execution, in bytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_memory_bytes: Option<u64>,
    /// CPU, memory, and ephemeral-storage limits for the Function refresh
    /// supervisor pod. Enterprise only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supervisor_resources: Option<FunctionRefreshPodResources>,
    /// Resources and sizing limits for the Function refresh planning fleet.
    /// Enterprise only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub planning_workers: Option<FunctionRefreshPlanningConfig>,
    /// GPU class for Function workers in LanceDB Enterprise.
    ///
    /// `None` keeps the Function's registered class, or the deployment default
    /// when the Function does not declare one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu_class: Option<String>,
    /// Positive number of GPUs allocated to each Function worker.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu_count: Option<u32>,
    /// Nonnegative total GPU budget for Function workers in LanceDB Enterprise.
    /// Omitted values inherit column defaults, then Function defaults, then
    /// deployment defaults.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_gpu_count: Option<u32>,
}

impl RefreshColumnOptions {
    /// Retry only current failures, using the server's row identities.
    pub fn retry_errors(mut self, enabled: bool) -> Self {
        self.retry_errors = Some(enabled);
        self
    }

    /// Restrict a failed-row retry to one recorded job.
    pub fn retry_job_id(mut self, job_id: impl Into<String>) -> Self {
        self.retry_job_id = Some(job_id.into());
        self
    }

    /// Restrict a failed-row retry to one exception class.
    pub fn retry_error_type(mut self, error_type: impl Into<String>) -> Self {
        self.retry_error_type = Some(error_type.into());
        self
    }

    /// Release quarantine when explicitly retrying failures.
    pub fn include_quarantined(mut self, include: bool) -> Self {
        self.include_quarantined = Some(include);
        self
    }

    /// Change the Function version and select the upgrade's recomputation policy.
    pub fn upgrade(
        mut self,
        version: impl Into<String>,
        recompute: crate::function::FunctionRecompute,
    ) -> Self {
        self.function_version = Some(version.into());
        self.recompute = Some(recompute);
        self
    }
    /// Only refresh the rows matching `filter`.
    pub fn where_clause(mut self, filter: impl Into<String>) -> Self {
        self.where_clause = Some(filter.into());
        self
    }

    /// Fail the job once more than `fraction` of its rows has failed.
    pub fn max_failed_fraction(mut self, fraction: f64) -> Self {
        self.max_failed_fraction = Some(fraction);
        self
    }

    /// Fail the job once more than `rows` rows have failed.
    pub fn max_failed_rows(mut self, rows: u64) -> Self {
        self.max_failed_rows = Some(rows);
        self
    }

    /// Give each Function call at most `seconds` to return.
    pub fn row_timeout_seconds(mut self, seconds: f64) -> Self {
        self.row_timeout_seconds = Some(seconds);
        self
    }

    /// Give Function initialization at most `seconds` to complete.
    pub fn init_timeout_seconds(mut self, seconds: f64) -> Self {
        self.init_timeout_seconds = Some(seconds);
        self
    }

    /// Request `num_workers` workers for an expression column refresh.
    pub fn num_workers(mut self, num_workers: usize) -> Self {
        self.num_workers = Some(num_workers);
        self
    }

    /// Set the total job attempt limit for automatic Function refresh recovery.
    pub fn max_job_attempts(mut self, attempts: u32) -> Self {
        self.max_job_attempts = Some(attempts);
        self
    }

    /// Cap executor processes per Function worker at `processes`.
    pub fn max_executor_processes_per_worker(mut self, processes: u32) -> Self {
        self.max_executor_processes_per_worker = Some(processes);
        self
    }

    /// Override retries of failed Function calls for this refresh.
    pub fn retry_policy(mut self, policy: crate::function::FunctionRetryPolicy) -> Self {
        self.retry_policy = Some(policy);
        self
    }

    /// Use platform-managed retries with these rules for this refresh.
    pub fn error_classification(
        mut self,
        classification: crate::function::FunctionErrorClassification,
    ) -> Self {
        self.error_classification = Some(classification);
        self
    }

    /// Select fail or skip after the retry policy is exhausted.
    pub fn error_policy(mut self, policy: crate::function::FunctionErrorPolicy) -> Self {
        self.error_policy = Some(policy);
        self
    }
    /// Limit each Function call to at most `batch_size` rows.
    pub fn batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = Some(batch_size);
        self
    }

    /// Override the registered Function's maximum concurrent user-code calls
    /// for this logical execution.
    pub fn max_concurrency(mut self, max_concurrency: u32) -> Self {
        self.max_concurrency = Some(max_concurrency);
        self
    }

    /// Use `rows` as the opt-in publication threshold for completed Function
    /// outputs. The actual publication boundary can be larger than this value.
    pub fn publication_interval_rows(mut self, rows: u64) -> Self {
        self.publication_interval_rows = Some(rows);
        self
    }

    /// Override the total CPU budget for this refresh.
    pub fn total_cpu_millis(mut self, value: u64) -> Self {
        self.total_cpu_millis = Some(value);
        self
    }

    /// Override the total memory budget for this refresh.
    pub fn total_memory_bytes(mut self, value: u64) -> Self {
        self.total_memory_bytes = Some(value);
        self
    }

    /// Set the Function refresh supervisor pod resources.
    pub fn supervisor_resources(mut self, resources: FunctionRefreshPodResources) -> Self {
        self.supervisor_resources = Some(resources);
        self
    }

    /// Set the Function refresh planning fleet resources and sizing.
    pub fn planning_workers(mut self, planning: FunctionRefreshPlanningConfig) -> Self {
        self.planning_workers = Some(planning);
        self
    }

    /// Request Function workers from `gpu_class`.
    pub fn gpu_class(mut self, gpu_class: impl Into<String>) -> Self {
        self.gpu_class = Some(gpu_class.into());
        self
    }

    /// Set the number of GPUs allocated to each Function worker.
    pub fn gpu_count(mut self, gpu_count: u32) -> Self {
        self.gpu_count = Some(gpu_count);
        self
    }

    /// Request an aggregate GPU budget of `total_gpu_count`.
    pub fn total_gpu_count(mut self, total_gpu_count: u32) -> Self {
        self.total_gpu_count = Some(total_gpu_count);
        self
    }

    /// The first set option a LanceDB Embedded refresh cannot honor, if any.
    pub fn enterprise_only_option(&self) -> Option<&'static str> {
        [
            ("retry_errors", self.retry_errors.is_some()),
            ("retry_job_id", self.retry_job_id.is_some()),
            ("retry_error_type", self.retry_error_type.is_some()),
            ("include_quarantined", self.include_quarantined.is_some()),
            ("function_version", self.function_version.is_some()),
            ("recompute", self.recompute.is_some()),
            ("where", self.where_clause.is_some()),
            ("retry_policy", self.retry_policy.is_some()),
            ("error_classification", self.error_classification.is_some()),
            ("error_policy", self.error_policy.is_some()),
            ("max_failed_fraction", self.max_failed_fraction.is_some()),
            ("max_failed_rows", self.max_failed_rows.is_some()),
            ("row_timeout_seconds", self.row_timeout_seconds.is_some()),
            ("init_timeout_seconds", self.init_timeout_seconds.is_some()),
            ("num_workers", self.num_workers.is_some()),
            ("max_job_attempts", self.max_job_attempts.is_some()),
            (
                "max_executor_processes_per_worker",
                self.max_executor_processes_per_worker.is_some(),
            ),
            ("max_concurrency", self.max_concurrency.is_some()),
            (
                "publication_interval_rows",
                self.publication_interval_rows.is_some(),
            ),
            ("gpu_count", self.gpu_count.is_some()),
            ("total_cpu_millis", self.total_cpu_millis.is_some()),
            ("total_memory_bytes", self.total_memory_bytes.is_some()),
            ("supervisor_resources", self.supervisor_resources.is_some()),
            ("planning_workers", self.planning_workers.is_some()),
        ]
        .into_iter()
        .find_map(|(name, set)| set.then_some(name))
    }

    /// Validate client-side constraints before any request is sent.
    pub fn validate(&self) -> Result<()> {
        let retry = self.retry_errors == Some(true);
        if (retry || self.function_version.is_some()) && self.where_clause.is_some() {
            return Err(Error::InvalidInput {
                message: "retry_errors and Function upgrades cannot be combined with where".into(),
            });
        }
        if !retry
            && (self.retry_job_id.is_some()
                || self.retry_error_type.is_some()
                || self.include_quarantined == Some(true))
        {
            return Err(Error::InvalidInput {
                message: "retry filters require retry_errors=true".into(),
            });
        }
        if self
            .retry_job_id
            .as_deref()
            .is_some_and(|id| id.trim().is_empty())
        {
            return Err(Error::InvalidInput {
                message: "retry_job_id must not be empty".into(),
            });
        }
        if self
            .retry_error_type
            .as_deref()
            .is_some_and(|ty| ty.trim().is_empty())
        {
            return Err(Error::InvalidInput {
                message: "retry_error_type must not be empty".into(),
            });
        }
        if self
            .function_version
            .as_deref()
            .is_some_and(|version| version.trim().is_empty())
            || (self.recompute.is_some() && self.function_version.is_none())
        {
            return Err(Error::InvalidInput {
                message: "recompute requires a nonempty function_version".into(),
            });
        }
        if self
            .where_clause
            .as_deref()
            .is_some_and(|f| f.trim().is_empty())
        {
            return Err(Error::InvalidInput {
                message: "where must not be empty".into(),
            });
        }
        if let Some(policy) = &self.retry_policy {
            policy.validate()?;
        }
        if let Some(classification) = &self.error_classification {
            classification.validate_options(self.retry_policy.is_some())?;
        }
        if self
            .max_failed_fraction
            .is_some_and(|f| !f.is_finite() || !(0.0..=1.0).contains(&f))
        {
            return Err(Error::InvalidInput {
                message: "max_failed_fraction must be a finite number between 0 and 1".into(),
            });
        }
        for (name, seconds) in [
            ("row_timeout_seconds", self.row_timeout_seconds),
            ("init_timeout_seconds", self.init_timeout_seconds),
        ] {
            if seconds.is_some_and(|s| !s.is_finite() || s <= 0.0) {
                return Err(Error::InvalidInput {
                    message: format!("{name} must be a positive finite number"),
                });
            }
        }
        if self.num_workers == Some(0) {
            return Err(Error::InvalidInput {
                message: "num_workers must be greater than zero".into(),
            });
        }
        if self.max_job_attempts == Some(0) {
            return Err(Error::InvalidInput {
                message: "max_job_attempts must be greater than zero".into(),
            });
        }
        if self.max_executor_processes_per_worker == Some(0) {
            return Err(Error::InvalidInput {
                message: "max_executor_processes_per_worker must be greater than zero".into(),
            });
        }
        if self.batch_size == Some(0) {
            return Err(Error::InvalidInput {
                message: "batch_size must be greater than zero".into(),
            });
        }
        if self.max_concurrency == Some(0) {
            return Err(Error::InvalidInput {
                message: "max_concurrency must be greater than zero".into(),
            });
        }
        if self.publication_interval_rows == Some(0) {
            return Err(Error::InvalidInput {
                message: "publication_interval_rows must be greater than zero".into(),
            });
        }
        if self.total_cpu_millis == Some(0) || self.total_memory_bytes == Some(0) {
            return Err(Error::InvalidInput {
                message: "total_cpu_millis and total_memory_bytes must be positive integers".into(),
            });
        }

        if let Some(resources) = &self.supervisor_resources {
            resources.validate("supervisor_resources")?;
        }
        if let Some(planning) = &self.planning_workers {
            planning.validate()?;
        }
        if let Some(gpu_class) = &self.gpu_class {
            validate_gpu_class_name(gpu_class)?;
        }
        if self.gpu_count == Some(0) {
            return Err(Error::InvalidInput {
                message: "gpu_count must be positive".into(),
            });
        }
        if self
            .gpu_count
            .zip(self.total_gpu_count)
            .is_some_and(|(per_worker, total)| per_worker > total)
        {
            return Err(Error::InvalidInput {
                message: "total_gpu_count cannot fit one Function worker".into(),
            });
        }

        Ok(())
    }
}

/// The result of refreshing a computed column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct RefreshColumnResult {
    /// Rows that had a value computed, in the requested column only; inputs
    /// filled on its behalf are not counted.
    #[serde(default)]
    pub rows_filled: u64,
    /// The commit version associated with the operation.
    #[serde(default)]
    pub version: u64,
}

struct RefreshExecution {
    result: RefreshColumnResult,
    source_version: u64,
    published_version: Option<u64>,
}

/// Internal implementation of the refresh logic.
pub(crate) async fn execute_refresh_column(
    table: &NativeTable,
    column: &str,
) -> Result<RefreshColumnResult> {
    crate::require_experimental_functions()?;
    Ok(execute_refresh_column_with_source(table, column, None)
        .await?
        .result)
}

async fn execute_refresh_column_with_source(
    table: &NativeTable,
    column: &str,
    expected_branch: Option<Option<&str>>,
) -> Result<RefreshExecution> {
    let dataset = match expected_branch {
        Some(branch) => table.dataset.writable_dataset_on_branch(branch).await?,
        None => table.dataset.writable_dataset().await?,
    };
    ensure_no_rte_spec(&dataset).await?;
    declared_expression(&dataset, column)?;
    let schema = Arc::new(ArrowSchema::from(dataset.schema()));
    let bases = freshness::Bases::of(&dataset)?;

    // An output group publishes together: every member's files land in one
    // commit. Members never read one another, so all read the same snapshot.
    let mut fills = Vec::new();
    for member in super::computed_columns::output_group_members(&schema, column) {
        let fill = stage_fill(&dataset, &schema, &bases, &member).await?;
        fills.push((member, fill));
    }
    let rows_filled = fills
        .iter()
        .find(|(member, _)| member == column)
        .map_or(0, |(_, fill)| fill.rows_filled);
    let replacements = fills
        .iter_mut()
        .flat_map(|(_, fill)| std::mem::take(&mut fill.replacements))
        .collect::<Vec<_>>();

    let source_version = dataset.version().version;
    if replacements.is_empty() {
        // Nothing to fill; the stamp may still have something to record -- a
        // column not yet enrolled, or fragments a compaction carried.
        let mut latest = (*dataset).clone();
        let mut stamped = None;
        for (member, fill) in fills {
            stamped = record(&mut latest, &dataset, &member, fill)
                .await
                .or(stamped);
        }
        if stamped.is_some() {
            table.dataset.update(latest);
        }
        return Ok(RefreshExecution {
            result: RefreshColumnResult {
                rows_filled: 0,
                version: stamped.unwrap_or(source_version),
            },
            source_version,
            published_version: stamped,
        });
    }

    // The dataset's own session, so registrations and caches survive the
    // commit being installed on the handle.
    let session = dataset.session();
    let mut new_dataset = Dataset::commit(
        WriteDestination::Dataset(dataset.clone()),
        Operation::DataReplacement {
            replacements,
            data_change: true,
        },
        Some(source_version),
        None,
        None,
        session,
        false,
    )
    .await?;

    let mut version = new_dataset.version().version;
    for (member, fill) in fills {
        if let Some(stamped) = record(&mut new_dataset, &dataset, &member, fill).await {
            version = stamped;
        }
    }
    table.dataset.update(new_dataset);
    Ok(RefreshExecution {
        result: RefreshColumnResult {
            rows_filled,
            version,
        },
        source_version,
        published_version: Some(version),
    })
}

/// One computed column's share of a refresh: the files it writes, read from
/// `dataset`, and the input state to stamp once they commit.
struct StagedFill {
    /// Rows that gained a value.
    rows_filled: u64,
    replacements: Vec<lance::dataset::transaction::DataReplacementGroup>,
    definition: String,
    inputs: freshness::InputFields,
    staleness: StalenessPlan,
    /// Fragments computed in full, signed at the version read.
    computed: SignatureMap,
}

async fn stage_fill(
    dataset: &Dataset,
    schema: &Arc<ArrowSchema>,
    bases: &freshness::Bases,
    column: &str,
) -> Result<StagedFill> {
    let expression = declared_expression(dataset, column)?;
    let bound = Arc::new(super::computed_columns::bind(
        schema.clone(),
        column,
        &expression,
        dataset.session().datafusion_session(),
    )?);
    ensure_inputs_filled(dataset, schema, column, &bound).await?;
    let field = dataset
        .schema()
        .field(column)
        .ok_or_else(|| Error::ColumnNotFound {
            name: column.to_string(),
        })?;
    // The dataset's own field, so the identity write_columns checks against the
    // manifest holds by construction.
    let column_schema = LanceSchema {
        fields: vec![field.clone()],
        metadata: Default::default(),
    };
    let output_is_blob = field.is_blob_v2();

    // Which fragments the null filter cannot speak for: their inputs moved
    // since they were computed, or the definition did. Decided once, from
    // the manifest the values are read from.
    let inputs = freshness::fields_for_paths(dataset.schema(), &bound.inputs)?;
    let definition = freshness::definition_version(&expression);
    let staleness = freshness::staleness_against(dataset, column, &definition, &inputs).await?;

    let mut rows_filled = 0u64;
    let mut replacements = Vec::new();
    let mut computed = SignatureMap::new();
    for fragment in dataset.get_fragments() {
        let fragment_id = u32::try_from(fragment.id()).map_err(|_| Error::Runtime {
            message: format!("fragment id {} does not fit a signature map", fragment.id()),
        })?;
        // A recompute rewrites every live row, so it is staged without the
        // probe and counted as it fills; a null fill probes first, since a
        // fragment with nothing to gain is not worth a write.
        // Expression refreshes replace a whole column file, so any row-level
        // dirty state makes this fragment a whole-fragment recompute here.
        let recompute = staleness.needs_recompute(fragment_id);
        let whole = recompute || {
            let (gained, unfilled) =
                count_fragment_gains(dataset, &fragment, &bound, column).await?;
            if gained == 0 {
                continue;
            }
            rows_filled += gained;
            unfilled == u64::try_from(fragment.count_rows(None).await?).unwrap_or(u64::MAX)
        };
        if whole {
            computed.insert(
                fragment_id,
                freshness::fragment_input_signature(bases, fragment.metadata(), &inputs)?,
            );
        }
        let gained = Arc::new(AtomicU64::new(0));
        let values = fill_stream(
            dataset,
            &fragment,
            bound.clone(),
            column,
            output_is_blob,
            recompute,
            gained.clone(),
        )
        .await?;
        replacements.push(fragment.write_columns(values, &column_schema).await?);
        if recompute {
            rows_filled += gained.load(Ordering::Relaxed);
        }
    }
    Ok(StagedFill {
        rows_filled,
        replacements,
        definition,
        inputs,
        staleness,
        computed,
    })
}

/// Stamp the input state the refresh computed from (see
/// [`freshness::record_freshness`]); the version the stamp landed at, which
/// is the last one the refresh wrote. Never fails the refresh: the values
/// are committed, and a missing stamp only costs a recompute next time.
async fn record(
    latest: &mut Dataset,
    pinned: &Dataset,
    column: &str,
    fill: StagedFill,
) -> Option<u64> {
    match freshness::record_freshness(
        latest,
        Some((pinned, &fill.staleness)),
        column,
        &fill.definition,
        &fill.inputs,
        fill.computed,
    )
    .await
    {
        Ok(record) => record.version,
        Err(error) => {
            log::warn!(
                "could not record the input state computed column '{column}' was refreshed from ({error}); its fragments will recompute on the next refresh"
            );
            None
        }
    }
}

/// Refuse while any direct or transitive computed input still has rows a
/// refresh of it would fill: read now, its placeholder null would be evaluated
/// as a value and kept.
async fn ensure_inputs_filled(
    dataset: &Dataset,
    schema: &Arc<ArrowSchema>,
    column: &str,
    bound: &BoundExpression,
) -> Result<()> {
    // Collect computed ancestors in upstream-first (post-order) order so an
    // unfilled root (e.g. `a` in `a -> b -> c`) is checked before any
    // intermediate column whose expression propagates `a`'s placeholder nulls.
    enum Frame {
        Enter(String),
        Check {
            name: String,
            bound: Box<BoundExpression>,
        },
    }

    let mut visited = HashSet::new();
    let mut visiting = HashSet::from([column.to_string()]);
    let mut stack: Vec<Frame> = bound
        .roots
        .iter()
        .rev()
        .cloned()
        .map(Frame::Enter)
        .collect();
    let mut ordered = Vec::new();

    while let Some(frame) = stack.pop() {
        match frame {
            Frame::Enter(input) => {
                if visited.contains(&input) {
                    continue;
                }
                if visiting.contains(&input) {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "computed column '{column}' has a dependency cycle involving '{input}'"
                        ),
                    });
                }
                let Some(declaration) = schema
                    .field_with_name(&input)
                    .ok()
                    .and_then(computed_column_from_field)
                else {
                    continue;
                };
                let ComputedColumnKind::Sql { expression } = &declaration.kind else {
                    let relation = if bound.roots.iter().any(|root| root == &input) {
                        "reads"
                    } else {
                        "depends on"
                    };
                    return Err(Error::NotSupported {
                        message: format!(
                            "computed column '{column}' {relation} '{input}', whose fill state \
                             this refresh cannot check; refresh '{input}' first"
                        ),
                    });
                };
                let input_bound = super::computed_columns::bind(
                    schema.clone(),
                    &input,
                    expression,
                    dataset.session().datafusion_session(),
                )?;
                visiting.insert(input.clone());
                let upstream_roots = input_bound.roots.clone();
                stack.push(Frame::Check {
                    name: input,
                    bound: Box::new(input_bound),
                });
                for root in upstream_roots.into_iter().rev() {
                    stack.push(Frame::Enter(root));
                }
            }
            Frame::Check {
                name,
                bound: input_bound,
            } => {
                visiting.remove(&name);
                if visited.insert(name.clone()) {
                    ordered.push((name, *input_bound));
                }
            }
        }
    }

    let fragments = dataset.get_fragments();
    for (input, input_bound) in ordered {
        let mut unfilled = 0u64;
        for fragment in &fragments {
            unfilled += count_fragment_gains(dataset, fragment, &input_bound, &input)
                .await?
                .0;
        }
        if unfilled > 0 {
            let relation = if bound.roots.iter().any(|root| root == &input) {
                "reads"
            } else {
                "depends on"
            };
            return Err(Error::InvalidInput {
                message: format!(
                    "computed column '{column}' {relation} '{input}', which has {unfilled} \
                     unfilled rows; refresh '{input}' first"
                ),
            });
        }
    }
    Ok(())
}

/// Run the refresh as a [`Job`] in this process.
pub(crate) async fn execute_refresh_column_async(
    table: &NativeTable,
    column: &str,
) -> Result<Job<crate::function::RefreshColumnResult>> {
    crate::require_experimental_functions()?;
    // Validate before spawning so bad input is reported by this call rather
    // than only by the job.
    let dataset = table.dataset.writable_dataset().await?;
    ensure_no_rte_spec(&dataset).await?;
    declared_expression(&dataset, column)?;
    let expected_branch = dataset.manifest().branch.clone();
    drop(dataset);

    let table = table.clone();
    let column = column.to_string();
    Ok(Job::spawned(tokio::spawn(async move {
        let execution =
            execute_refresh_column_with_source(&table, &column, Some(expected_branch.as_deref()))
                .await?;
        table.bump_freshness();
        Ok(crate::function::RefreshColumnResult {
            error_groups: Vec::new(),
            error_groups_truncated: false,
            rows_assigned: execution.result.rows_filled,
            rows_failed: 0,
            rows_remaining: 0,
            source_version: execution.source_version,
            published_version: execution.published_version,
            plan: None,
        })
    })))
}

/// Refuse to refresh under an RTE write spec.
///
/// Refresh enumerates base fragments, and a write spec keeps visible rows in
/// un-compacted RTE tiers it cannot reach -- success would silently omit
/// readable rows.
async fn ensure_no_rte_spec(dataset: &Dataset) -> Result<()> {
    use lance::dataset::mem_wal::DatasetMemWalExt;

    // Unset drops the MemWAL index, so the spec alone stops describing a table
    // whose SSTables still hold rows. The shard directories outlive it and are
    // the durable evidence.
    let retained_sstables = !dataset.list_mem_wal_latest_shard_ids().await?.is_empty();
    if retained_sstables || dataset.mem_wal_index_details().await?.is_some() {
        return Err(Error::NotSupported {
            message: "refresh_column is not supported on a table with an LSM write \
                      spec: rows in un-compacted tiers are invisible to refresh"
                .into(),
        });
    }
    Ok(())
}

/// The SQL expression `column` is declared with.
fn declared_expression(dataset: &Dataset, column: &str) -> Result<String> {
    let schema = ArrowSchema::from(dataset.schema());
    let field = schema
        .field_with_name(column)
        .map_err(|_| Error::ColumnNotFound {
            name: column.to_string(),
        })?;
    let declaration =
        computed_column_from_field(field).ok_or_else(|| Error::NotAComputedColumn {
            name: column.to_string(),
        })?;
    match declaration.kind {
        ComputedColumnKind::Sql { expression } => Ok(expression),
        ComputedColumnKind::Function { .. } => Err(Error::NotSupported {
            message: "registered Function columns are refreshed only by a LanceDB Enterprise job"
                .into(),
        }),
        ComputedColumnKind::Unrecognized { kind } => Err(Error::NotSupported {
            message: format!(
                "computed column '{column}' is defined by '{kind}', which this version of \
                 lancedb cannot evaluate"
            ),
        }),
    }
}

/// Quote `name` as a lance SQL identifier.
///
/// Lance's dialect delimits with backticks, so a double-quoted name would
/// parse as a string literal rather than a column.
pub(crate) fn quote_identifier(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// Assemble the batch evaluation runs against: the bound roots, in read-schema
/// order. Built by name so scan-side column order never matters.
fn evaluation_batch(
    batch: &RecordBatch,
    bound: &BoundExpression,
) -> lance_core::Result<RecordBatch> {
    let mut columns = Vec::with_capacity(bound.roots.len());
    let mut fields = Vec::with_capacity(bound.roots.len());
    for name in &bound.roots {
        let index = batch.schema_ref().index_of(name).map_err(|_| {
            lance_core::Error::invalid_input(format!(
                "refreshing a computed column read no {name} column"
            ))
        })?;
        fields.push(batch.schema_ref().field(index).clone());
        columns.push(batch.column(index).clone());
    }
    Ok(RecordBatch::try_new_with_options(
        Arc::new(ArrowSchema::new(fields)),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )?)
}

/// Evaluate the expression over `batch`, materializing a constant result to
/// the batch's length.
fn evaluate(bound: &BoundExpression, batch: &RecordBatch) -> lance_core::Result<ArrayRef> {
    let value = bound
        .physical
        .evaluate(batch)
        .map_err(lance_core::Error::from)?;
    match value {
        ColumnarValue::Array(array) => Ok(array),
        scalar => scalar
            .into_array(batch.num_rows())
            .map_err(lance_core::Error::from),
    }
}

fn materialized_blob_ids(schema: &LanceSchema, paths: &[String]) -> Result<HashSet<u32>> {
    paths
        .iter()
        .map(|path| {
            let field = schema
                .resolve(path)
                .and_then(|fields| fields.last().copied())
                .ok_or_else(|| Error::InvalidInput {
                    message: format!("computed Blob input '{path}' no longer exists"),
                })?;
            if !field.is_blob_v2() {
                return Err(Error::InvalidInput {
                    message: format!("computed Blob input '{path}' is no longer Blob v2"),
                });
            }
            u32::try_from(field.id).map_err(|_| Error::InvalidInput {
                message: format!(
                    "computed Blob input '{path}' has invalid field id {}",
                    field.id
                ),
            })
        })
        .collect()
}

fn configure_blob_inputs(
    scanner: &mut lance::dataset::scanner::Scanner,
    schema: &LanceSchema,
    bound: &BoundExpression,
    extra_blob_id: Option<u32>,
) -> Result<()> {
    let mut ids = materialized_blob_ids(schema, &bound.blob_paths)?;
    ids.extend(extra_blob_id);
    scanner.blob_handling(BlobHandling::SomeBlobsBinary(ids));
    Ok(())
}

fn blob_array_from_binary(
    array: &ArrayRef,
    target_field: &ArrowField,
) -> lance_core::Result<ArrayRef> {
    let values = array
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .ok_or_else(|| {
            lance_core::Error::invalid_input(format!(
                "a Blob v2 computed output produced {}, expected LargeBinary",
                array.data_type()
            ))
        })?;
    let mut builder = lance::blob::BlobArrayBuilder::new(values.len());
    for index in 0..values.len() {
        if values.is_null(index) {
            builder.push_null()?;
        } else {
            builder.push_bytes(values.value(index))?;
        }
    }
    let minimal = builder.finish()?;
    let minimal = minimal
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| lance_core::Error::internal("Blob builder returned a non-struct array"))?;
    let DataType::Struct(target_fields) = target_field.data_type() else {
        return Err(lance_core::Error::invalid_input(format!(
            "Blob v2 output field '{}' has non-struct type {}",
            target_field.name(),
            target_field.data_type()
        )));
    };
    let columns = target_fields
        .iter()
        .map(|field| match field.name().as_str() {
            "data" | "uri" => minimal
                .column_by_name(field.name())
                .cloned()
                .ok_or_else(|| {
                    lance_core::Error::internal(format!("Blob builder omitted '{}'", field.name()))
                }),
            "position" | "size" => Ok(new_null_array(field.data_type(), minimal.len())),
            name => Err(lance_core::Error::invalid_input(format!(
                "Blob v2 output field '{}' has unsupported logical child '{name}'",
                target_field.name()
            ))),
        })
        .collect::<lance_core::Result<Vec<_>>>()?;
    Ok(Arc::new(StructArray::try_new(
        target_fields.clone(),
        columns,
        minimal.nulls().cloned(),
    )?))
}

/// How many rows of one fragment would gain a value.
///
/// Scans only the unfilled live rows -- deleted rows never reach the
/// expression here, the filter having already excluded them -- and counts the
/// non-null results. Exact, so it is both the staging decision and the
/// fragment's contribution to `rows_filled`. Returns the gains and the rows
/// scanned.
async fn count_fragment_gains(
    dataset: &Dataset,
    fragment: &FileFragment,
    bound: &BoundExpression,
    column: &str,
) -> Result<(u64, u64)> {
    let mut scanner = dataset.scan();
    scanner
        .with_fragments(vec![fragment.metadata().clone()])
        .with_row_id()
        .project(&bound.roots)?
        .filter(&format!("{} IS NULL", quote_identifier(column)))?;
    configure_blob_inputs(&mut scanner, dataset.schema(), bound, None)?;

    let mut gained = 0u64;
    let mut considered = 0u64;
    let mut batches = scanner.try_into_stream().await?;
    while let Some(batch) = batches.try_next().await? {
        let evaluated = evaluate(bound, &evaluation_batch(&batch, bound)?)?;
        gained += (batch.num_rows() - evaluated.null_count()) as u64;
        considered += batch.num_rows() as u64;
    }
    Ok((gained, considered))
}

/// Stream one fragment's column in physical order, filling the unfilled live
/// rows -- every live row, for a recompute -- and keeping every other value.
///
/// Deleted rows are carried through so the values line up positionally with
/// the fragment's data files; they are never read back, but the column file
/// has to cover them.
async fn fill_stream(
    dataset: &Dataset,
    fragment: &FileFragment,
    bound: Arc<BoundExpression>,
    column: &str,
    output_is_blob: bool,
    recompute: bool,
    gained: Arc<AtomicU64>,
) -> Result<impl Stream<Item = lance_core::Result<RecordBatch>> + Send + use<>> {
    let mut projection: Vec<String> = bound.roots.clone();
    projection.push(column.to_string());
    let mut scanner = dataset.scan();
    scanner
        .with_fragments(vec![fragment.metadata().clone()])
        .with_row_id()
        .include_deleted_rows()
        .project(&projection)?;
    let output_blob_id = output_is_blob
        .then(|| {
            dataset
                .schema()
                .field(column)
                .and_then(|field| u32::try_from(field.id).ok())
        })
        .flatten();
    configure_blob_inputs(
        &mut scanner,
        dataset.schema(),
        bound.as_ref(),
        output_blob_id,
    )?;

    let projected = Arc::new(ArrowSchema::new(vec![
        ArrowSchema::from(dataset.schema())
            .field_with_name(column)
            .map_err(|_| Error::ColumnNotFound {
                name: column.to_string(),
            })?
            .clone(),
    ]));

    let column = column.to_string();
    let batches = scanner.try_into_stream().await?;
    Ok(batches.map(move |batch| {
        let batch = batch?;
        let missing = |name: &str| {
            lance_core::Error::invalid_input(format!(
                "refreshing a computed column read no {name} column"
            ))
        };
        let existing = batch
            .column_by_name(&column)
            .ok_or_else(|| missing(&column))?;
        let row_ids = batch
            .column_by_name(ROW_ID)
            .ok_or_else(|| missing(ROW_ID))?;

        // Only an unfilled live row gains a value, or every live row under a
        // recompute; a deleted row has a null row id and keeps its (null) slot.
        let live = arrow::compute::is_not_null(row_ids.as_ref())?;
        let fill = if recompute {
            live
        } else {
            let unfilled = arrow::compute::is_null(existing.as_ref())?;
            arrow::compute::and(&unfilled, &live)?
        };

        let fill_count = fill.true_count();
        let merged = if fill_count == 0 {
            existing.clone()
        } else if fill_count == batch.num_rows() {
            let computed = evaluate(&bound, &evaluation_batch(&batch, &bound)?)?;
            gained.fetch_add(
                (computed.len() - computed.null_count()) as u64,
                Ordering::Relaxed,
            );
            computed
        } else {
            // Rows outside `fill` must not reach the expression: filter to the
            // rows being filled rather than null-masking them, so non-nullable
            // columns, nested struct fields, and null-sensitive expressions all
            // evaluate only over live unfilled rows.
            let eval_batch = arrow_select::filter::filter_record_batch(
                &evaluation_batch(&batch, &bound)?,
                &fill,
            )?;
            let computed = evaluate(&bound, &eval_batch)?;
            gained.fetch_add(
                (computed.len() - computed.null_count()) as u64,
                Ordering::Relaxed,
            );
            let mut next_computed = 0usize;
            let indices: Vec<(usize, usize)> = (0..batch.num_rows())
                .map(|row| {
                    if fill.is_valid(row) && fill.value(row) {
                        let idx = (1, next_computed);
                        next_computed += 1;
                        idx
                    } else {
                        (0, row)
                    }
                })
                .collect();
            arrow_select::interleave::interleave(&[existing.as_ref(), computed.as_ref()], &indices)?
        };
        let merged = if output_is_blob {
            blob_array_from_binary(&merged, projected.field(0))?
        } else {
            merged
        };
        Ok(RecordBatch::try_new(projected.clone(), vec![merged])?)
    }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{
        Array, ArrayRef, Int32Array, LargeBinaryArray, RecordBatch, StructArray, record_batch,
    };
    use arrow_schema::Field as ArrowField;
    use futures::TryStreamExt;
    use lance_core::ROW_ID;

    use crate::connect;
    use crate::query::{ExecutableQuery, QueryBase, Select};
    use crate::{Error, Result, Table};

    async fn table_with(name: &str, values: Vec<i32>) -> Table {
        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(("x", Int32, values)).unwrap();
        conn.create_table(name, batch).execute().await.unwrap()
    }

    async fn declare_doubled(table: &Table) -> Result<u64> {
        Ok(table
            .add_columns()
            .computed("doubled", "x * 2")
            .execute()
            .await?
            .version)
    }

    async fn read(table: &Table, column: &str) -> Vec<Option<i64>> {
        use arrow_array::{Array, Int64Array};
        let batches = table
            .query()
            .select(Select::columns(&[column]))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let mut values: Vec<Option<i64>> = batches
            .iter()
            .flat_map(|batch| {
                let array = &batch[column];
                match array.as_any().downcast_ref::<Int32Array>() {
                    Some(ints) => ints.iter().map(|v| v.map(i64::from)).collect::<Vec<_>>(),
                    None => array
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .iter()
                        .collect::<Vec<_>>(),
                }
            })
            .collect();
        values.sort();
        values
    }

    async fn append(table: &Table, values: Vec<i32>) {
        let batch = record_batch!(("x", Int32, values)).unwrap();
        table.add(batch).execute().await.unwrap();
    }

    #[test]
    fn test_blob_output_matches_complete_logical_field() {
        let values: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
            Some(b"hello".as_slice()),
            None,
        ]));
        let field = ArrowField::new(
            "image",
            lance_core::datatypes::BLOB_V2_LOGICAL_TYPE.clone(),
            true,
        );

        let output = super::blob_array_from_binary(&values, &field).unwrap();
        assert_eq!(output.data_type(), field.data_type());
        let output = output.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(output.column_by_name("position").unwrap().null_count(), 2);
        assert_eq!(output.column_by_name("size").unwrap().null_count(), 2);
    }

    /// The gate's reproducer: `b = coalesce(a, 0)` refreshed before `a`
    /// must not bake zeros from `a`'s placeholder null. It is refused, and
    /// names the input, until `a` is filled -- after every append too.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_dependent_refresh_refuses_an_unfilled_input() {
        let table = table_with("dependent_refresh_order", vec![1, 2, 3]).await;
        table
            .add_columns()
            .computed("a", "x + 1")
            .computed("b", "coalesce(a, 0)")
            .execute()
            .await
            .unwrap();

        let err = table.refresh_column("b").await.unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("refresh 'a' first")),
            "{err}"
        );
        assert_eq!(read(&table, "b").await, vec![None, None, None]);

        assert_eq!(table.refresh_column("a").await.unwrap().rows_filled, 3);
        assert_eq!(table.refresh_column("b").await.unwrap().rows_filled, 3);
        assert_eq!(read(&table, "b").await, vec![Some(2), Some(3), Some(4)]);

        append(&table, vec![10]).await;
        assert!(table.refresh_column("b").await.is_err());
        table.refresh_column("a").await.unwrap();
        assert_eq!(table.refresh_column("b").await.unwrap().rows_filled, 1);
        assert_eq!(
            table.count_rows(Some("b = 0".to_string())).await.unwrap(),
            0
        );
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_dependent_refresh_refuses_transitive_unfilled_inputs() {
        let table = table_with("transitive_dependent_refresh", vec![1, 2, 3]).await;
        table
            .add_columns()
            .computed("a", "x + 1")
            .computed("b", "a + 1")
            .computed("c", "coalesce(b, 0)")
            .execute()
            .await
            .unwrap();

        // Refreshing `c` before `a` and `b` must fail and name `a` rather than
        // evaluating `b = a + 1` against `a`'s placeholder nulls and baking 0s into `c`.
        let err = table.refresh_column("c").await.unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("refresh 'a' first")),
            "{err}"
        );
        assert_eq!(read(&table, "c").await, vec![None, None, None]);

        // After filling `a`, `c` must still refuse until `b` is filled.
        assert_eq!(table.refresh_column("a").await.unwrap().rows_filled, 3);
        let err = table.refresh_column("c").await.unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("refresh 'b' first")),
            "{err}"
        );
        assert_eq!(read(&table, "c").await, vec![None, None, None]);

        // Once both upstream columns are filled, `c` computes real values.
        assert_eq!(table.refresh_column("b").await.unwrap().rows_filled, 3);
        assert_eq!(table.refresh_column("c").await.unwrap().rows_filled, 3);
        assert_eq!(read(&table, "c").await, vec![Some(3), Some(4), Some(5)]);

        // Same invariant holds after appending a new row.
        append(&table, vec![10]).await;
        let err = table.refresh_column("c").await.unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("refresh 'a' first")),
            "{err}"
        );
        table.refresh_column("a").await.unwrap();
        let err = table.refresh_column("c").await.unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("refresh 'b' first")),
            "{err}"
        );
        table.refresh_column("b").await.unwrap();
        assert_eq!(table.refresh_column("c").await.unwrap().rows_filled, 1);
        assert_eq!(
            read(&table, "c").await,
            vec![Some(3), Some(4), Some(5), Some(12)]
        );

        // Diamond DAG (`a -> {b1, b2} -> d`) visits `a` once without false cycle errors.
        table
            .add_columns()
            .computed("b1", "a + 1")
            .computed("b2", "a * 2")
            .computed("d", "coalesce(b1, 0) + coalesce(b2, 0)")
            .execute()
            .await
            .unwrap();
        table.refresh_column("b1").await.unwrap();
        let err = table.refresh_column("d").await.unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("refresh 'b2' first")),
            "{err}"
        );
        table.refresh_column("b2").await.unwrap();
        assert_eq!(table.refresh_column("d").await.unwrap().rows_filled, 4);

        // Transitive non-SQL computed upstream must also be rejected with NotSupported.
        let foreign_table = table_with("transitive_foreign_refresh", vec![1, 2]).await;
        super::super::computed_columns::add_foreign_kind(&foreign_table, "ext", "udf").await;
        let planned = super::super::computed_columns::plan(
            foreign_table.schema().await.unwrap(),
            &[
                ("mid".to_string(), "ext + 1".to_string()),
                ("leaf".to_string(), "coalesce(mid, 0)".to_string()),
            ],
            None,
        )
        .unwrap();
        super::super::schema_evolution::commit_add_columns(
            foreign_table.as_native().unwrap(),
            crate::table::NewColumnTransform::AllNulls(Arc::new(arrow_schema::Schema::new(
                planned,
            ))),
            None,
        )
        .await
        .unwrap();
        let err = foreign_table.refresh_column("leaf").await.unwrap_err();
        assert!(
            matches!(&err, Error::NotSupported { message } if message.contains("refresh 'ext' first")),
            "{err}"
        );
        assert_eq!(read(&foreign_table, "leaf").await, vec![None, None]);
    }

    /// Names that need quoting, and a nested input, survive the trip through
    /// declaration metadata and the dependency check: the recorded inputs
    /// are matched by name, never re-parsed as SQL.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_dependent_refresh_handles_awkward_column_names() {
        use arrow_array::{Int32Array, StructArray};
        use arrow_schema::{DataType, Field, Fields};

        let conn = connect("memory://").execute().await.unwrap();
        let age_fields = Fields::from(vec![Field::new("age", DataType::Int32, true)]);
        let meta = StructArray::new(
            age_fields.clone(),
            vec![Arc::new(Int32Array::from(vec![10, 20])) as _],
            None,
        );
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            Field::new("camelCase", DataType::Int32, true),
            Field::new("with-hyphen", DataType::Int32, true),
            Field::new("meta", DataType::Struct(age_fields), true),
        ]));
        let batch = arrow_array::RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])) as _,
                Arc::new(Int32Array::from(vec![100, 200])) as _,
                Arc::new(meta) as _,
            ],
        )
        .unwrap();
        let table = conn
            .create_table("awkward_names", batch)
            .execute()
            .await
            .unwrap();

        table
            .add_columns()
            .computed("y", "`camelCase` * 2")
            .computed("z", "coalesce(y, 0) + `with-hyphen` + meta.age")
            .execute()
            .await
            .unwrap();
        let z = crate::table::computed_columns::computed_columns(
            table.schema().await.unwrap().as_ref(),
        )
        .into_iter()
        .find(|c| c.name == "z")
        .unwrap();
        assert_eq!(z.inputs, vec!["meta.age", "with-hyphen", "y"]);

        let err = table.refresh_column("z").await.unwrap_err();
        assert!(err.to_string().contains("refresh 'y' first"), "{err}");
        assert_eq!(table.refresh_column("y").await.unwrap().rows_filled, 2);
        assert_eq!(table.refresh_column("z").await.unwrap().rows_filled, 2);
        assert_eq!(read(&table, "z").await, vec![Some(112), Some(224)]);
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_fills_a_declared_column() {
        let table = table_with("refresh_fills", vec![1, 2, 3]).await;
        let declared = declare_doubled(&table).await.unwrap();
        assert_eq!(read(&table, "doubled").await, vec![None, None, None]);

        let result = table.refresh_column("doubled").await.unwrap();
        assert!(result.version > declared);
        assert_eq!(result.rows_filled, 3);
        assert_eq!(
            read(&table, "doubled").await,
            vec![Some(2), Some(4), Some(6)]
        );

        let no_op = table
            .refresh_column_async("doubled")
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(no_op.rows_assigned, 0);
        // The fill, then the stamp recording what it computed from.
        assert_eq!(no_op.source_version, 4);
        assert_eq!(no_op.published_version, None);
    }

    /// Values written after the last refresh must be reachable by another one.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_fills_rows_appended_since_the_last_refresh() {
        let table = table_with("refresh_appended", vec![1, 2]).await;
        declare_doubled(&table).await.unwrap();
        table.refresh_column("doubled").await.unwrap();

        append(&table, vec![5, 6]).await;
        assert_eq!(
            read(&table, "doubled").await,
            vec![None, None, Some(2), Some(4)]
        );

        let result = table.refresh_column("doubled").await.unwrap();
        assert_eq!(result.rows_filled, 2);
        assert_eq!(
            read(&table, "doubled").await,
            vec![Some(2), Some(4), Some(10), Some(12)]
        );
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_with_nothing_to_fill() {
        let table = table_with("refresh_noop", vec![1, 2, 3]).await;
        declare_doubled(&table).await.unwrap();
        table.refresh_column("doubled").await.unwrap();

        let again = table.refresh_column("doubled").await.unwrap();
        assert_eq!(again.rows_filled, 0);
        assert_eq!(
            read(&table, "doubled").await,
            vec![Some(2), Some(4), Some(6)]
        );
    }

    /// A branch inherits the freshness main recorded: its first refresh
    /// fills nothing, and only its own appends after that.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_a_branch_inherits_freshness() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let batch = record_batch!(("x", Int32, vec![1, 2, 3])).unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();
        declare_doubled(&table).await.unwrap();
        table.refresh_column("doubled").await.unwrap();
        let branch = table
            .create_branch("exp", table.version().await.unwrap())
            .await
            .unwrap();
        assert_eq!(
            branch.refresh_column("doubled").await.unwrap().rows_filled,
            0
        );
        append(&branch, vec![4]).await;
        assert_eq!(
            branch.refresh_column("doubled").await.unwrap().rows_filled,
            1
        );
        assert_eq!(
            table.refresh_column("doubled").await.unwrap().rows_filled,
            0
        );
        assert_eq!(
            read(&branch, "doubled").await,
            vec![Some(2), Some(4), Some(6), Some(8)]
        );
    }

    /// A shallow clone inherits the freshness its source recorded.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_a_shallow_clone_inherits_freshness() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let batch = record_batch!(("x", Int32, vec![1, 2, 3])).unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();
        declare_doubled(&table).await.unwrap();
        table.refresh_column("doubled").await.unwrap();
        let clone = conn
            .clone_table("copy", dir.path().join("t.lance").to_str().unwrap())
            .execute()
            .await
            .unwrap();
        assert_eq!(
            clone.refresh_column("doubled").await.unwrap().rows_filled,
            0
        );
        append(&clone, vec![4]).await;
        assert_eq!(
            clone.refresh_column("doubled").await.unwrap().rows_filled,
            1
        );
        assert_eq!(
            table.refresh_column("doubled").await.unwrap().rows_filled,
            0
        );
    }

    /// A row is filled only by gaining a value, so an expression yielding null
    /// settles at once instead of re-selecting the same rows forever: the
    /// second refresh finds the fragment signed and moves nothing.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_converges_on_a_null_result() {
        let table = table_with("refresh_null_result", vec![1, 2, 3]).await;
        let declared = table
            .add_columns()
            .computed("maybe", "nullif(x, x)")
            .execute()
            .await
            .unwrap()
            .version;

        let first = table.refresh_column("maybe").await.unwrap();
        assert_eq!(first.rows_filled, 0);
        assert!(first.version > declared);
        assert_eq!(read(&table, "maybe").await, vec![None, None, None]);

        let again = table.refresh_column("maybe").await.unwrap();
        assert_eq!(again.rows_filled, 0);
        assert_eq!(again.version, first.version);
    }

    /// A filled row whose input moved is recomputed: the update rewrites
    /// the row into a fragment the stamp never signed, and only that one.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_recomputes_a_row_whose_input_moved() {
        let table = table_with("refresh_mutation", vec![1, 2]).await;
        declare_doubled(&table).await.unwrap();
        append(&table, vec![5]).await;
        table.refresh_column("doubled").await.unwrap();
        assert_eq!(
            read(&table, "doubled").await,
            vec![Some(2), Some(4), Some(10)]
        );

        table
            .update()
            .column("x", "7")
            .only_if("x = 5")
            .execute()
            .await
            .unwrap();

        let again = table.refresh_column("doubled").await.unwrap();
        assert_eq!(again.rows_filled, 1);
        assert_eq!(
            read(&table, "doubled").await,
            vec![Some(2), Some(4), Some(14)]
        );

        let settled = table.refresh_column("doubled").await.unwrap();
        assert_eq!(settled.rows_filled, 0);
        assert_eq!(settled.version, again.version);
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_an_output_group_refreshes_in_one_commit() {
        let table = table_with("output_group_refresh", vec![1, 2]).await;
        let call = "named_struct('a', x + 1, 'b', x * 10)";
        table
            .add_columns()
            .computed("a", format!("{call}['a']"))
            .computed("b", format!("{call}['b']"))
            .output_group()
            .execute()
            .await
            .unwrap();
        let before = table.version().await.unwrap();

        let filled = table.refresh_column("a").await.unwrap();
        assert_eq!(filled.rows_filled, 2);
        assert_eq!(read(&table, "a").await, vec![Some(2), Some(3)]);
        assert_eq!(read(&table, "b").await, vec![Some(10), Some(20)]);
        // Both outputs land in the first commit; the freshness stamps follow.
        table.checkout(before + 1).await.unwrap();
        assert_eq!(read(&table, "a").await, vec![Some(2), Some(3)]);
        assert_eq!(read(&table, "b").await, vec![Some(10), Some(20)]);
        table.checkout_latest().await.unwrap();

        table
            .update()
            .column("x", "7")
            .only_if("x = 2")
            .execute()
            .await
            .unwrap();
        assert_eq!(table.refresh_column("b").await.unwrap().rows_filled, 1);
        assert_eq!(read(&table, "a").await, vec![Some(2), Some(8)]);
        assert_eq!(read(&table, "b").await, vec![Some(10), Some(70)]);
        assert_eq!(table.refresh_column("a").await.unwrap().rows_filled, 0);
    }

    /// Each stamp is a sidecar under `_computed/`; pruning old versions
    /// removes the sidecars only they referenced, and keeps the current one.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_pruning_drops_the_sidecars_of_pruned_versions() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let batch = record_batch!(("x", Int32, [1, 2])).unwrap();
        let table = conn
            .create_table("sidecars", batch)
            .execute()
            .await
            .unwrap();
        declare_doubled(&table).await.unwrap();
        table.refresh_column("doubled").await.unwrap();
        append(&table, vec![5]).await;
        table.refresh_column("doubled").await.unwrap();
        let sidecars = || {
            std::fs::read_dir(dir.path().join("sidecars.lance").join("_computed"))
                .unwrap()
                .count()
        };
        assert_eq!(sidecars(), 2);

        table
            .optimize(crate::table::OptimizeAction::Prune {
                older_than: Some(chrono::Duration::zero()),
                delete_unverified: Some(true),
                error_if_tagged_old_versions: None,
            })
            .await
            .unwrap();
        assert_eq!(sidecars(), 1);
        assert_eq!(
            table.refresh_column("doubled").await.unwrap().rows_filled,
            0
        );
    }

    /// Absolute timestamp pruning applies the same computed-column sidecar
    /// cleanup as duration-based pruning.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_absolute_pruning_drops_the_sidecars_of_pruned_versions() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let batch = record_batch!(("x", Int32, [1, 2])).unwrap();
        let table = conn
            .create_table("sidecars", batch)
            .execute()
            .await
            .unwrap();
        declare_doubled(&table).await.unwrap();
        table.refresh_column("doubled").await.unwrap();
        append(&table, vec![5]).await;
        table.refresh_column("doubled").await.unwrap();
        let sidecars = || {
            std::fs::read_dir(dir.path().join("sidecars.lance").join("_computed"))
                .unwrap()
                .count()
        };
        assert_eq!(sidecars(), 2);

        table
            .optimize_prune_before(chrono::Utc::now(), Some(true), None)
            .await
            .unwrap();
        assert_eq!(sidecars(), 1);
        assert_eq!(
            table.refresh_column("doubled").await.unwrap().rows_filled,
            0
        );
    }

    /// A deleted row is never computed and the rows that stay keep their
    /// values: a delete recomputes nothing and stamps nothing.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_a_delete_recomputes_nothing() {
        let table = table_with("refresh_delete", vec![1, 2, 3]).await;
        declare_doubled(&table).await.unwrap();
        let filled = table.refresh_column("doubled").await.unwrap();

        table.delete("x = 2").await.unwrap();
        let deleted = table.version().await.unwrap();

        let again = table.refresh_column("doubled").await.unwrap();
        assert_eq!(again.rows_filled, 0);
        assert_eq!(again.version, deleted);
        assert!(deleted > filled.version);
        assert_eq!(read(&table, "doubled").await, vec![Some(2), Some(6)]);
    }

    /// Compaction copies inputs unchanged, so a fragment it builds from
    /// signed ones is fresh: the refresh recomputes nothing and only records
    /// the new fragment.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_a_compaction_of_signed_fragments_recomputes_nothing() {
        let table = table_with("refresh_compact_signed", vec![1, 2]).await;
        declare_doubled(&table).await.unwrap();
        append(&table, vec![5]).await;
        table.refresh_column("doubled").await.unwrap();

        table
            .optimize(crate::table::OptimizeAction::Compact {
                options: crate::table::CompactionOptions::default(),
                remap_options: None,
            })
            .await
            .unwrap();
        let compacted = table.version().await.unwrap();

        let carried = table.refresh_column("doubled").await.unwrap();
        assert_eq!(carried.rows_filled, 0);
        assert_eq!(carried.version, compacted + 1);
        let settled = table.refresh_column("doubled").await.unwrap();
        assert_eq!(settled.version, carried.version);
        assert_eq!(
            read(&table, "doubled").await,
            vec![Some(2), Some(4), Some(10)]
        );
    }

    /// A column declared before signatures existed has no map. Its first
    /// refresh keeps the null-fill contract and enrolls what it read from;
    /// from then on a moved input is recomputed like any other.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_an_unsigned_column_is_enrolled_by_its_first_refresh() {
        let table = table_with("refresh_legacy", vec![1, 2]).await;
        declare_doubled(&table).await.unwrap();
        table.refresh_column("doubled").await.unwrap();
        table
            .update()
            .column("x", "3")
            .only_if("x = 1")
            .execute()
            .await
            .unwrap();

        let native = table.as_native().unwrap();
        let mut dataset = (*native.dataset.get().await.unwrap()).clone();
        let declaration = dataset
            .schema()
            .field("doubled")
            .unwrap()
            .metadata
            .iter()
            .filter(|(key, _)| !key.starts_with("computed_refresh."))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<Vec<_>>();
        dataset
            .update_field_metadata()
            .replace("doubled", declaration)
            .unwrap()
            .await
            .unwrap();
        table.checkout_latest().await.unwrap();

        // Null-fill only: the moved row keeps the value it was filled with.
        let enrolled = table.refresh_column("doubled").await.unwrap();
        assert_eq!(enrolled.rows_filled, 0);
        assert_eq!(read(&table, "doubled").await, vec![Some(2), Some(4)]);

        table
            .update()
            .column("x", "5")
            .only_if("x = 3")
            .execute()
            .await
            .unwrap();
        let again = table.refresh_column("doubled").await.unwrap();
        assert_eq!(again.rows_filled, 1);
        assert_eq!(read(&table, "doubled").await, vec![Some(4), Some(10)]);
    }

    /// A row rewrite before the first refresh materializes the declared
    /// column as null behind a covering data file. Those rows are still
    /// unfilled and a later refresh has to reach them.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_update_before_the_first_refresh() {
        let table = table_with("refresh_update_first", vec![1]).await;
        declare_doubled(&table).await.unwrap();

        table.update().column("x", "3").execute().await.unwrap();

        let result = table.refresh_column("doubled").await.unwrap();
        assert_eq!(result.rows_filled, 1);
        assert_eq!(read(&table, "doubled").await, vec![Some(6)]);
    }

    /// A fragment compacted out of one the stamp never signed cannot vouch
    /// for any of its rows: every live row is recomputed, the moved one
    /// included.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_a_compaction_of_an_unsigned_fragment_recomputes_it() {
        let table = table_with("refresh_mixed", vec![1, 2]).await;
        declare_doubled(&table).await.unwrap();
        table.refresh_column("doubled").await.unwrap();

        append(&table, vec![5]).await;
        table
            .update()
            .column("x", "100")
            .only_if("x = 1")
            .execute()
            .await
            .unwrap();
        table
            .optimize(crate::table::OptimizeAction::Compact {
                options: crate::table::CompactionOptions::default(),
                remap_options: None,
            })
            .await
            .unwrap();

        let result = table.refresh_column("doubled").await.unwrap();
        assert_eq!(result.rows_filled, 3);
        assert_eq!(
            read(&table, "doubled").await,
            vec![Some(4), Some(10), Some(200)]
        );
    }

    /// The gate's reproducer: a raw lance append may carry a value for the
    /// computed column. Compaction cannot certify it, so the product is
    /// recomputed and the supplied value replaced.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_raw_append_values_are_not_trusted_after_compaction() {
        use arrow_array::RecordBatchIterator;
        use lance::Dataset;
        use lance::dataset::{WriteMode, WriteParams};

        let dir = tempfile::tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let batch = record_batch!(("x", Int32, [1, 2])).unwrap();
        let table = conn
            .create_table("raw_append", batch)
            .execute()
            .await
            .unwrap();
        declare_doubled(&table).await.unwrap();
        table.refresh_column("doubled").await.unwrap();

        let batch = record_batch!(("x", Int32, [5]), ("doubled", Int32, [Some(999_i32)])).unwrap();
        let schema = batch.schema();
        let uri = table.uri().await.unwrap();
        Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema),
            &uri,
            Some(WriteParams {
                mode: WriteMode::Append,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        table.checkout_latest().await.unwrap();
        table
            .optimize(crate::table::OptimizeAction::Compact {
                options: crate::table::CompactionOptions::default(),
                remap_options: None,
            })
            .await
            .unwrap();

        let result = table.refresh_column("doubled").await.unwrap();
        assert_eq!(result.rows_filled, 3);
        assert_eq!(
            read(&table, "doubled").await,
            vec![Some(2), Some(4), Some(10)]
        );
    }

    /// An appended fragment holds no values, so compacting it into a signed
    /// one leaves the product fresh: only the appended rows are filled.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_a_compaction_with_an_appended_fragment_fills_only_its_rows() {
        let table = table_with("refresh_preserves", vec![1, 2]).await;
        declare_doubled(&table).await.unwrap();
        table.refresh_column("doubled").await.unwrap();

        append(&table, vec![5]).await;
        table
            .optimize(crate::table::OptimizeAction::Compact {
                options: crate::table::CompactionOptions::default(),
                remap_options: None,
            })
            .await
            .unwrap();

        let result = table.refresh_column("doubled").await.unwrap();
        assert_eq!(result.rows_filled, 1);
        assert_eq!(
            read(&table, "doubled").await,
            vec![Some(2), Some(4), Some(10)]
        );
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_leaves_deleted_rows_alone() {
        let table = table_with("refresh_deleted", vec![1, 2, 3, 4]).await;
        declare_doubled(&table).await.unwrap();
        table.delete("x = 2").await.unwrap();

        let result = table.refresh_column("doubled").await.unwrap();
        assert_eq!(result.rows_filled, 3);
        assert_eq!(
            read(&table, "doubled").await,
            vec![Some(2), Some(6), Some(8)]
        );
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_a_constant_expression() {
        let table = table_with("refresh_constant", vec![1, 2, 3]).await;
        table
            .add_columns()
            .computed("answer", "42")
            .execute()
            .await
            .unwrap();

        let result = table.refresh_column("answer").await.unwrap();
        assert_eq!(result.rows_filled, 3);
    }

    /// A name needing quotes reaches the evaluator intact: it is carried as a
    /// projection alias, never spliced into SQL text.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_a_column_whose_name_needs_quoting() {
        let table = table_with("refresh_quoted", vec![1, 2, 3]).await;
        table
            .add_columns()
            .computed("double value", "x * 2")
            .execute()
            .await
            .unwrap();

        let result = table.refresh_column("double value").await.unwrap();
        assert_eq!(result.rows_filled, 3);
        assert_eq!(
            read(&table, "double value").await,
            vec![Some(2), Some(4), Some(6)]
        );
    }

    /// A fragment spanning several scan batches exercises the streamed fill:
    /// the probe buffers only until the first gained value and the rest flows
    /// through write_columns a batch at a time.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_streams_a_multi_batch_fragment() {
        let values: Vec<i32> = (0..20_000).collect();
        let table = table_with("refresh_multi_batch", values.clone()).await;
        declare_doubled(&table).await.unwrap();

        let result = table.refresh_column("doubled").await.unwrap();
        assert_eq!(result.rows_filled, 20_000);

        let read_back = read(&table, "doubled").await;
        assert_eq!(read_back.len(), 20_000);
        let mut expected: Vec<Option<i64>> =
            values.iter().map(|v| Some(i64::from(v * 2))).collect();
        expected.sort();
        assert_eq!(read_back, expected);
    }

    /// The gate's reproducer: the commit must reuse the configured session,
    /// or registrations and caches vanish from the handle after a refresh.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_preserves_the_configured_session() {
        let session = Arc::new(lance::session::Session::default());
        let conn = crate::connect("memory://")
            .session(session.clone())
            .execute()
            .await
            .unwrap();
        let batch = record_batch!(("x", Int32, [1, 2])).unwrap();
        let table = conn
            .create_table("session_kept", batch)
            .execute()
            .await
            .unwrap();
        declare_doubled(&table).await.unwrap();
        table.refresh_column("doubled").await.unwrap();

        let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
        assert!(Arc::ptr_eq(&dataset.session(), &session));
    }

    /// The async form's job settles with the fill visible, like
    /// create_index's execute_async.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_async_job_waits_for_the_fill() {
        let table = table_with("refresh_async", vec![1, 2, 3]).await;
        declare_doubled(&table).await.unwrap();

        let job = table.refresh_column_async("doubled").await.unwrap();
        assert!(job.id().is_none(), "in-process jobs have no server id");
        let result = job.wait().await.unwrap();
        assert_eq!(result.rows_assigned, 3);
        assert_eq!(result.rows_failed, 0);
        assert_eq!(result.rows_remaining, 0);
        assert_eq!(result.source_version, 2);
        // The fill lands at 3; the stamp recording its inputs is published at 4.
        assert_eq!(result.published_version, Some(4));
        assert_eq!(job.status().await.unwrap(), "finished");
        assert_eq!(
            read(&table, "doubled").await,
            vec![Some(2), Some(4), Some(6)]
        );
    }

    /// Bad input is reported by the call, not by the job.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_async_rejects_bad_input_before_spawning() {
        let table = table_with("refresh_async_bad", vec![1, 2, 3]).await;

        let err = table.refresh_column_async("x").await.unwrap_err();
        assert!(matches!(err, Error::NotAComputedColumn { name } if name == "x"));

        let err = table.refresh_column_async("nope").await.unwrap_err();
        assert!(matches!(err, Error::ColumnNotFound { name } if name == "nope"));
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_async_job_reports_success_to_every_waiter() {
        let table = table_with("refresh_async_waiters", vec![1, 2]).await;
        declare_doubled(&table).await.unwrap();

        let job = table.refresh_column_async("doubled").await.unwrap();
        let first = job.wait().await.unwrap();
        // A second wait after completion observes the same outcome.
        assert_eq!(job.wait().await.unwrap(), first);
        assert_eq!(job.status().await.unwrap(), "finished");
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_rejects_a_plain_column() {
        let table = table_with("refresh_plain", vec![1, 2, 3]).await;
        let err = table.refresh_column("x").await.unwrap_err();
        assert!(matches!(err, Error::NotAComputedColumn { name } if name == "x"));
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_rejects_an_unknown_column() {
        let table = table_with("refresh_missing", vec![1, 2, 3]).await;
        let err = table.refresh_column("nope").await.unwrap_err();
        assert!(matches!(err, Error::ColumnNotFound { name } if name == "nope"));
    }

    /// The gate's reproducer: a poison value in a deleted row must not
    /// abort filling the live rows, since nobody can read it.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_a_deleted_rows_value_is_never_evaluated() {
        let table = table_with("refresh_deleted_poison", vec![1, 0]).await;
        table
            .add_columns()
            .computed("quotient", "10 / x")
            .execute()
            .await
            .unwrap();
        table.delete("x = 0").await.unwrap();

        let result = table.refresh_column("quotient").await.unwrap();
        assert_eq!(result.rows_filled, 1);
        assert_eq!(read(&table, "quotient").await, vec![Some(10)]);
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_masks_rows_on_non_nullable_input_columns() {
        use arrow_array::{Int32Array, StructArray};
        use arrow_schema::{DataType, Fields, Schema as ArrowSchema};

        // 1. Non-nullable primitive column with a deleted trap row.
        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "x",
            DataType::Int32,
            false,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1, 0]))]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let db = crate::connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = db
            .create_table("non_null_primitive", batch)
            .execute()
            .await
            .unwrap();
        table
            .add_columns()
            .computed("quotient", "10 / x")
            .execute()
            .await
            .unwrap();
        table.delete("x = 0").await.unwrap();

        let result = table.refresh_column("quotient").await.unwrap();
        assert_eq!(result.rows_filled, 1);
        assert_eq!(read(&table, "quotient").await, vec![Some(10)]);

        // 2. Non-nullable struct column (with non-nullable child) and a deleted trap row.
        let struct_fields = Fields::from(vec![ArrowField::new("a", DataType::Int32, false)]);
        let struct_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "s",
            DataType::Struct(struct_fields.clone()),
            false,
        )]));
        let struct_array = StructArray::try_new(
            struct_fields,
            vec![Arc::new(Int32Array::from(vec![2, 0]))],
            None,
        )
        .unwrap();
        let struct_batch =
            RecordBatch::try_new(struct_schema, vec![Arc::new(struct_array)]).unwrap();
        let struct_table = db
            .create_table("non_null_struct", struct_batch)
            .execute()
            .await
            .unwrap();
        struct_table
            .add_columns()
            .computed("quotient", "10 / s.a")
            .execute()
            .await
            .unwrap();
        struct_table.delete("s.a = 0").await.unwrap();

        let result = struct_table.refresh_column("quotient").await.unwrap();
        assert_eq!(result.rows_filled, 1);
        assert_eq!(read(&struct_table, "quotient").await, vec![Some(5)]);

        // 3. Null-sensitive expression and constant expression with a deleted row:
        // deleted rows must not be turned into synthetic NULLs and 0-column
        // filtered batches must still evaluate.
        let ns_table = table_with("non_null_coalesce_and_const", vec![5, 2]).await;
        ns_table
            .add_columns()
            .computed("ratio", "10 / coalesce(x, 0)")
            .computed("tag", "42")
            .execute()
            .await
            .unwrap();
        ns_table.delete("x = 2").await.unwrap();

        let result = ns_table.refresh_column("ratio").await.unwrap();
        assert_eq!(result.rows_filled, 1);
        assert_eq!(read(&ns_table, "ratio").await, vec![Some(2)]);

        let result = ns_table.refresh_column("tag").await.unwrap();
        assert_eq!(result.rows_filled, 1);
        assert_eq!(read(&ns_table, "tag").await, vec![Some(42)]);
    }

    /// A filled row whose input moved is re-evaluated, and a row whose
    /// input did not move is not: the untouched fragment is never read, so
    /// its poison input is never reached.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_only_a_moved_rows_value_is_re_evaluated() {
        let table = table_with("refresh_filled_poison", vec![1, 0]).await;
        table
            .add_columns()
            .computed("quotient", "10 / coalesce(nullif(x, 0), 1)")
            .execute()
            .await
            .unwrap();
        table.refresh_column("quotient").await.unwrap();
        assert_eq!(read(&table, "quotient").await, vec![Some(10), Some(10)]);

        append(&table, vec![5]).await;
        table
            .update()
            .column("x", "2")
            .only_if("x = 1")
            .execute()
            .await
            .unwrap();

        let result = table.refresh_column("quotient").await.unwrap();
        assert_eq!(result.rows_filled, 2);
        assert_eq!(
            read(&table, "quotient").await,
            vec![Some(2), Some(5), Some(10)]
        );
    }

    /// The gate's reproducer: the old internal projection alias is an
    /// ordinary column name; a computed column may use it.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_a_column_named_like_the_old_alias() {
        let table = table_with("refresh_alias_name", vec![1, 2]).await;
        table
            .add_columns()
            .computed("__lancedb_computed", "x * 2")
            .execute()
            .await
            .unwrap();

        let result = table.refresh_column("__lancedb_computed").await.unwrap();
        assert_eq!(result.rows_filled, 2);
        assert_eq!(
            read(&table, "__lancedb_computed").await,
            vec![Some(2), Some(4)]
        );
    }

    /// The gate's reproducer: a late-gain fragment (filled, then one null row
    /// compacted onto the end) fills without the old probe's buffering, which
    /// this pins behaviorally; the memory bound is structural -- the fill
    /// stream retains no batches at all.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_fills_a_late_gain_fragment() {
        let values: Vec<i32> = (0..20_000).collect();
        let table = table_with("refresh_late_gain", values).await;
        declare_doubled(&table).await.unwrap();
        table.refresh_column("doubled").await.unwrap();

        append(&table, vec![2_000_000]).await;
        table
            .optimize(crate::table::OptimizeAction::Compact {
                options: crate::table::CompactionOptions::default(),
                remap_options: None,
            })
            .await
            .unwrap();

        let result = table.refresh_column("doubled").await.unwrap();
        assert_eq!(result.rows_filled, 1);
        let read_back = read(&table, "doubled").await;
        assert_eq!(read_back.len(), 20_001);
        assert_eq!(read_back.last().unwrap(), &Some(4_000_000));
    }

    /// The gate's reproducer: a nested input declares, refreshes, and guards
    /// its root against invalidating schema changes.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_a_nested_input_declares_and_refreshes() {
        use arrow_array::{Int32Array, StructArray};
        use arrow_schema::{DataType, Field, Fields};

        let conn = connect("memory://").execute().await.unwrap();
        let age = Arc::new(Int32Array::from(vec![30, 40]));
        let fields = Fields::from(vec![Field::new("age", DataType::Int32, true)]);
        let metadata = StructArray::new(fields.clone(), vec![age as _], None);
        let schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
            "metadata",
            DataType::Struct(fields),
            true,
        )]));
        let batch =
            arrow_array::RecordBatch::try_new(schema, vec![Arc::new(metadata) as _]).unwrap();
        let table = conn
            .create_table("refresh_nested", batch)
            .execute()
            .await
            .unwrap();

        table
            .add_columns()
            .computed("next_age", "metadata.age + 1")
            .execute()
            .await
            .unwrap();
        let declaration =
            &crate::table::computed_columns(table.schema().await.unwrap().as_ref())[0];
        assert_eq!(declaration.inputs, vec!["metadata.age".to_string()]);

        let result = table.refresh_column("next_age").await.unwrap();
        assert_eq!(result.rows_filled, 2);
        assert_eq!(read(&table, "next_age").await, vec![Some(31), Some(41)]);

        // The dotted input guards its root.
        let err = table.drop_columns(&["metadata"]).await.unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("next_age")),
            "{err:?}"
        );

        // Masking a struct input for a deleted row goes through the same
        // nullif path as a primitive; a nested input plus deletions must not
        // be the combination that breaks it.
        table.delete("next_age = 31").await.unwrap();
        append_struct_row(&table, 50).await;
        let result = table.refresh_column("next_age").await.unwrap();
        assert_eq!(result.rows_filled, 1);
        assert_eq!(read(&table, "next_age").await, vec![Some(41), Some(51)]);
    }

    /// Append one `metadata: {age}` row to the nested-input table.
    async fn append_struct_row(table: &Table, age: i32) {
        use arrow_array::{Int32Array, StructArray};
        use arrow_schema::{DataType, Field, Fields};

        let ages = Arc::new(Int32Array::from(vec![age]));
        let fields = Fields::from(vec![Field::new("age", DataType::Int32, true)]);
        let metadata = StructArray::new(fields.clone(), vec![ages as _], None);
        let schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
            "metadata",
            DataType::Struct(fields),
            true,
        )]));
        let batch =
            arrow_array::RecordBatch::try_new(schema, vec![Arc::new(metadata) as _]).unwrap();
        table.add(batch).execute().await.unwrap();
    }

    /// Both orders of declare+spec are refused at the source (see the
    /// schema_evolution tests); refresh's own check covers a dataset another
    /// writer left in that state.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_refuses_a_foreign_lsm_state() {
        use crate::table::RTEWriteSpec;

        let tmp_dir = tempfile::tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "x",
            arrow_schema::DataType::Int32,
            false,
        )]));
        let batch =
            arrow_array::RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1]))])
                .unwrap();
        let table = conn.create_table("lsm", batch).execute().await.unwrap();
        table.set_unenforced_primary_key(["x"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        super::super::computed_columns::add_foreign_kind(&table, "doubled", "sql").await;

        let err = table.refresh_column("doubled").await.unwrap_err();
        assert!(
            matches!(&err, Error::NotSupported { message } if message.contains("LSM")),
            "{err:?}"
        );
        let err = table.refresh_column_async("doubled").await.unwrap_err();
        assert!(matches!(err, Error::NotSupported { .. }));
    }

    /// Rows written through the RTE keep the spec installed, since
    /// `disable_rte` refuses while they are unmerged, so refresh refuses.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_refuses_retained_catchup_state() {
        use crate::table::RTEWriteSpec;

        let tmp_dir = tempfile::tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "x",
            arrow_schema::DataType::Int32,
            false,
        )]));
        let batch = arrow_array::RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();
        let table = conn
            .create_table("catchup", batch.clone())
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["x"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        let mut merge = table.merge_insert(&["x"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all()
            .use_rte(true);
        merge
            .execute(Box::new(arrow_array::RecordBatchIterator::new(
                vec![Ok(batch)],
                schema,
            )))
            .await
            .unwrap();
        // The RTE holds the written rows, so unsetting it is refused.
        table.disable_rte().await.unwrap_err();
        super::super::computed_columns::add_foreign_kind(&table, "doubled", "sql").await;

        let err = table.refresh_column("doubled").await.unwrap_err();
        assert!(
            matches!(&err, Error::NotSupported { message } if message.contains("LSM")),
            "{err:?}"
        );
    }

    /// A declaration of a kind this version cannot evaluate is refused by
    /// name, rather than mistaken for a plain column or fed to the SQL path.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_rejects_a_kind_it_cannot_evaluate() {
        let table = table_with("refresh_foreign", vec![1, 2, 3]).await;
        super::super::computed_columns::add_foreign_kind(&table, "embedding", "udf").await;

        let err = table.refresh_column("embedding").await.unwrap_err();
        assert!(matches!(err, Error::NotSupported { message } if message.contains("udf")));
    }

    fn blob_batch(ids: Vec<i32>, payloads: Vec<Option<&[u8]>>) -> RecordBatch {
        use arrow_array::Int32Array;
        use arrow_schema::{Field, Schema};

        let mut builder = lance::blob::BlobArrayBuilder::new(payloads.len());
        for payload in payloads {
            match payload {
                Some(payload) => builder.push_bytes(payload).unwrap(),
                None => builder.push_null().unwrap(),
            }
        }
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", arrow_schema::DataType::Int32, false),
                lance::blob::blob_field("image", true),
            ])),
            vec![Arc::new(Int32Array::from(ids)), builder.finish().unwrap()],
        )
        .unwrap()
    }

    async fn create_blob_table(path: &std::path::Path, batch: RecordBatch) -> Table {
        let conn = connect(path.to_str().unwrap()).execute().await.unwrap();
        conn.create_table("blobs", batch).execute().await.unwrap()
    }

    #[rstest::rstest]
    #[case::managed_default(true)]
    #[case::file_relative(false)]
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_inherits_and_publishes_blob_output(#[case] managed: bool) {
        use arrow_array::UInt64Array;
        use lance_arrow::{
            BLOB_DEDICATED_SIZE_THRESHOLD_META_KEY, BLOB_INLINE_SIZE_THRESHOLD_META_KEY,
        };
        use lance_core::datatypes::BlobKind;
        use lance_table::feature_flags::MANAGED_BLOBS_META_KEY;

        use crate::table::schema_evolution::FieldMetadataUpdate;

        let tmp = tempfile::tempdir().unwrap();
        let mut batch = blob_batch(
            vec![1, 2, 3, 4],
            vec![Some(b"hello"), Some(b"ab"), Some(b""), None],
        );
        if !managed {
            let mut schema = batch.schema().as_ref().clone();
            schema
                .metadata
                .insert(MANAGED_BLOBS_META_KEY.to_owned(), "false".into());
            batch = batch.with_schema(Arc::new(schema)).unwrap();
        }
        let table = create_blob_table(tmp.path(), batch).await;
        table
            .add_columns()
            .computed("image_copy", "image")
            .execute()
            .await
            .unwrap();
        table
            .update_field_metadata(&[FieldMetadataUpdate::new("image_copy")
                .set(BLOB_INLINE_SIZE_THRESHOLD_META_KEY, "1")
                .set(BLOB_DEDICATED_SIZE_THRESHOLD_META_KEY, "4")])
            .await
            .unwrap();

        let first_refresh = table.refresh_column("image_copy").await.unwrap();
        assert_eq!(first_refresh.rows_filled, 3);
        assert_eq!(
            table.blob_columns().await.unwrap(),
            vec!["image".to_string(), "image_copy".to_string()]
        );

        let batches = table
            .query()
            .with_row_id()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let batch = arrow_select::concat::concat_batches(&batches[0].schema(), &batches).unwrap();
        assert!(
            batch
                .column_by_name("image_copy")
                .unwrap()
                .as_any()
                .is::<arrow_array::StructArray>()
        );
        let row_ids = batch
            .column_by_name(ROW_ID)
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .values()
            .to_vec();
        let original = table.fetch_blobs("image", &row_ids).await.unwrap();
        let copied = table.fetch_blobs("image_copy", &row_ids).await.unwrap();
        assert_eq!(original, copied);
        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let files = table
            .fetch_blob_files("image_copy", &row_ids)
            .await
            .unwrap();
        let mut layouts = ids
            .values()
            .iter()
            .copied()
            .zip(files)
            .map(|(id, file)| (id, file.and_then(|file| file.kind())))
            .collect::<Vec<_>>();
        layouts.sort_by_key(|(id, _)| *id);
        let (large, medium) = if managed {
            (BlobKind::Managed, BlobKind::Managed)
        } else {
            (BlobKind::Dedicated, BlobKind::Packed)
        };
        assert_eq!(
            layouts,
            vec![
                (1, Some(large)),
                (2, Some(medium)),
                (3, Some(BlobKind::Inline)),
                (4, None),
            ]
        );

        table
            .add(blob_batch(vec![5], vec![Some(b"appended")]))
            .execute()
            .await
            .unwrap();
        table
            .optimize(crate::table::OptimizeAction::Compact {
                options: crate::table::CompactionOptions::default(),
                remap_options: None,
            })
            .await
            .unwrap();
        assert_eq!(
            table
                .refresh_column("image_copy")
                .await
                .unwrap()
                .rows_filled,
            1
        );
        assert_eq!(
            table
                .refresh_column("image_copy")
                .await
                .unwrap()
                .rows_filled,
            0
        );

        table.checkout(first_refresh.version).await.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 4);
        assert_eq!(
            table.blob_columns().await.unwrap(),
            vec!["image".to_string(), "image_copy".to_string()]
        );
        table.checkout_latest().await.unwrap();
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_inherits_nested_struct_blob_input() {
        use arrow_array::{Int32Array, StructArray, UInt64Array};
        use arrow_schema::{DataType, Field, Fields, Schema};

        let tmp = tempfile::tempdir().unwrap();
        let mut blob_builder = lance::blob::BlobArrayBuilder::new(2);
        blob_builder.push_bytes(b"nested").unwrap();
        blob_builder.push_null().unwrap();
        let blob_field = lance::blob::blob_field("image", true);
        let metadata_fields = Fields::from(vec![blob_field.clone()]);
        let metadata = StructArray::new(
            metadata_fields.clone(),
            vec![blob_builder.finish().unwrap()],
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("metadata", DataType::Struct(metadata_fields), true),
            ])),
            vec![Arc::new(Int32Array::from(vec![1, 2])), Arc::new(metadata)],
        )
        .unwrap();
        let table = create_blob_table(tmp.path(), batch).await;
        table
            .add_columns()
            .computed("payload_copy", "metadata.image")
            .execute()
            .await
            .unwrap();

        assert_eq!(
            table
                .refresh_column("payload_copy")
                .await
                .unwrap()
                .rows_filled,
            1
        );
        assert_eq!(
            table.blob_columns().await.unwrap(),
            vec!["metadata.image".to_string(), "payload_copy".to_string()]
        );
        let batches = table
            .query()
            .with_row_id()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let row_ids = batches[0]
            .column_by_name(ROW_ID)
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .values();
        let payloads = table.fetch_blobs("payload_copy", row_ids).await.unwrap();
        assert_eq!(payloads.value(0), b"nested");
        assert!(payloads.is_null(1));
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_preserves_list_shape_when_materializing_blob_input() {
        use arrow_array::{Int32Array, ListArray};
        use arrow_buffer::{OffsetBuffer, ScalarBuffer};
        use arrow_schema::{DataType, Field, Schema};

        let tmp = tempfile::tempdir().unwrap();
        let mut blob_builder = lance::blob::BlobArrayBuilder::new(3);
        blob_builder.push_bytes(b"a").unwrap();
        blob_builder.push_bytes(b"bb").unwrap();
        blob_builder.push_null().unwrap();
        let item = Arc::new(lance::blob::blob_field("item", true));
        let images = ListArray::new(
            item.clone(),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 2, 3])),
            blob_builder.finish().unwrap(),
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("images", DataType::List(item), true),
            ])),
            vec![Arc::new(Int32Array::from(vec![1, 2])), Arc::new(images)],
        )
        .unwrap();
        let table = create_blob_table(tmp.path(), batch).await;
        table
            .add_columns()
            .computed("image_payloads", "images")
            .execute()
            .await
            .unwrap();

        assert_eq!(
            table
                .refresh_column("image_payloads")
                .await
                .unwrap()
                .rows_filled,
            2
        );
        let batches = table
            .query()
            .select(Select::columns(&["image_payloads"]))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let output = batches[0]
            .column_by_name("image_payloads")
            .unwrap()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(output.value_offsets(), &[0, 2, 3]);
        assert!(output.values().as_any().is::<LargeBinaryArray>());
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_refresh_inherits_external_blob_input() {
        use arrow_array::{Int32Array, StringArray, UInt64Array};
        use arrow_schema::{DataType, Field, Schema};

        let tmp = tempfile::tempdir().unwrap();
        let payload = b"external-payload";
        let path = tmp.path().join("payload.bin");
        std::fs::write(&path, payload).unwrap();
        let uri = url::Url::from_file_path(path).unwrap().to_string();
        let conn = connect(tmp.path().join("db").to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_empty_table(
                "external",
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int32, false),
                    crate::blob("image", true),
                ])),
            )
            .execute()
            .await
            .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("image", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(StringArray::from(vec![Some(uri)])),
            ],
        )
        .unwrap();
        table
            .add(batch)
            .allow_external_blob_outside_bases(true)
            .execute()
            .await
            .unwrap();
        table
            .add_columns()
            .computed("payload_copy", "image")
            .execute()
            .await
            .unwrap();

        let err = table.refresh_column("payload_copy").await.unwrap_err();
        assert!(
            err.to_string()
                .contains("allow_external_blob_outside_bases"),
            "default read handle must reject unregistered external blob input during refresh, got: {err}"
        );

        let table = conn
            .open_table("external")
            .allow_external_blob_outside_bases(true)
            .execute()
            .await
            .unwrap();
        assert_eq!(
            table
                .refresh_column("payload_copy")
                .await
                .unwrap()
                .rows_filled,
            1
        );
        let batches = table
            .query()
            .with_row_id()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let row_ids = batches[0]
            .column_by_name(ROW_ID)
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .values();
        let payloads = table.fetch_blobs("payload_copy", row_ids).await.unwrap();
        assert_eq!(payloads.value(0), payload);
    }
}

#[cfg(test)]
mod resource_validation_tests {
    use super::{FunctionRefreshPlanningConfig, FunctionRefreshPodResources, RefreshColumnOptions};

    #[test]
    fn independent_totals_preserve_placement_and_pod_validation() {
        assert!(
            RefreshColumnOptions::default()
                .total_cpu_millis(1000)
                .validate()
                .is_ok()
        );
        assert!(
            RefreshColumnOptions::default()
                .total_gpu_count(0)
                .validate()
                .is_ok()
        );
        assert!(
            RefreshColumnOptions::default()
                .gpu_class("H100:2")
                .validate()
                .is_err()
        );
        assert!(
            RefreshColumnOptions::default()
                .supervisor_resources(FunctionRefreshPodResources::new(0, 1024, 1024))
                .validate()
                .is_err()
        );
        assert!(
            RefreshColumnOptions::default()
                .planning_workers(FunctionRefreshPlanningConfig::new(
                    FunctionRefreshPodResources::new(1000, 1024, 1024),
                    0,
                    1,
                    1
                ))
                .validate()
                .is_err()
        );
    }

    #[test]
    fn blank_string_filters_and_versions_are_rejected() {
        for blank in ["", "   "] {
            let err = RefreshColumnOptions::default()
                .retry_errors(true)
                .retry_job_id(blank)
                .validate()
                .unwrap_err();
            assert!(err.to_string().contains("retry_job_id"), "{err}");

            let err = RefreshColumnOptions::default()
                .retry_errors(true)
                .retry_error_type(blank)
                .validate()
                .unwrap_err();
            assert!(err.to_string().contains("retry_error_type"), "{err}");

            let err = RefreshColumnOptions::default()
                .upgrade(blank, crate::function::FunctionRecompute::Failed)
                .validate()
                .unwrap_err();
            assert!(err.to_string().contains("function_version"), "{err}");
        }

        assert!(
            RefreshColumnOptions::default()
                .retry_errors(true)
                .retry_job_id("job-1")
                .retry_error_type("ValueError")
                .validate()
                .is_ok()
        );
    }
}
