// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use crate::error::{Error, Result};
use crate::function::FunctionErrorsRequest;
use crate::job::Job;

use super::{
    FunctionColumnStatus, RefreshColumnOptions, RefreshColumnResult, Table, function_column_status,
};

impl Table {
    /// Fill the fragments of a computed column that hold no values yet.
    ///
    /// Declared with
    /// [`AddColumnsBuilder::computed`](super::add_columns::AddColumnsBuilder::computed),
    /// a column starts empty and gets its values here. Fragments appended
    /// since the last refresh are filled by the next one, and fragments whose
    /// inputs changed since they were computed are recomputed (see
    /// [`freshness`](crate::table::freshness)); everything else is left as
    /// it is.
    ///
    /// LanceDB Embedded only: in LanceDB Enterprise a refresh runs as a server job, through
    /// [`Table::refresh_column_async`].
    ///
    /// ```
    /// # use lancedb::Table;
    /// # async fn refresh(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let result = table.refresh_column("doubled").await?;
    /// println!("filled {} rows at version {}", result.rows_filled, result.version);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn refresh_column(&self, column: impl AsRef<str>) -> Result<RefreshColumnResult> {
        self.inner.refresh_column(column.as_ref()).await
    }

    /// Start one Enterprise refresh job for the specified Function columns.
    ///
    /// The server fills missing or stale results and executes selected
    /// prerequisite bindings before the bindings that read them.
    ///
    /// ```no_run
    /// # async fn refresh(table: &lancedb::Table) -> lancedb::Result<()> {
    /// table.refresh_columns(["embedding", "category"]).await?.wait().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn refresh_columns(
        &self,
        columns: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<Job> {
        let columns = columns
            .into_iter()
            .map(|column| column.as_ref().to_owned())
            .collect::<Vec<_>>();
        if columns.is_empty() {
            return Err(Error::InvalidInput {
                message: "refresh_columns requires at least one column".into(),
            });
        }
        self.inner.refresh_columns(&columns).await
    }

    /// Like [`Table::refresh_column`], with explicit refresh options.
    ///
    /// [`RefreshColumnOptions::batch_size()`] caps rows per Function call in
    /// LanceDB Enterprise and must be greater than zero when set.
    /// [`RefreshColumnOptions::publication_interval_rows()`] sets an opt-in
    /// row-count publication threshold for completed Function outputs; unset
    /// keeps whole-fragment publication.
    /// [`RefreshColumnOptions::total_memory_bytes()`] sets the aggregate CPU,
    /// memory, and GPU budget for a Function refresh.
    /// [`RefreshColumnOptions::gpu_class()`] selects a GPU pool and
    /// [`RefreshColumnOptions::total_gpu_count()`] sets the aggregate GPU budget
    /// without changing the deployment's CPU and memory defaults.
    /// Batch-size and GPU options have no effect on expression-backed columns
    /// in LanceDB Embedded; a resource budget and publication threshold are
    /// rejected there.
    /// Remote refreshes require
    /// [`Table::refresh_column_async_with_options`].
    ///
    /// ```
    /// # use lancedb::{Table, table::RefreshColumnOptions};
    /// # async fn refresh(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let result = table.refresh_column_with_options(
    ///     "doubled", RefreshColumnOptions::default(),
    /// ).await?;
    /// println!("filled {} rows", result.rows_filled);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn refresh_column_with_options(
        &self,
        column: impl AsRef<str>,
        options: RefreshColumnOptions,
    ) -> Result<RefreshColumnResult> {
        self.inner
            .refresh_column_with_options(column.as_ref(), options)
            .await
    }

    /// Like [`Table::refresh_column`], but returns a [`Job`] tracking the
    /// operation instead of blocking until it completes.
    ///
    /// The job may already be complete when returned, and callers must not
    /// assume the column is filled until [`Job::wait`] returns. A successful
    /// wait returns the durable [`crate::function::RefreshColumnResult`] for
    /// both expression-backed and Function-backed columns. Invalid input
    /// -- an unknown column, or one that is not computed -- is reported by
    /// this call rather than by the job. In LanceDB Embedded the job runs as an
    /// in-process task; in LanceDB Enterprise it is the server's
    /// backfill job.
    ///
    /// ```
    /// # use lancedb::Table;
    /// # async fn refresh_in_background(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let job = table.refresh_column_async("doubled").await?;
    /// println!("refresh running: {:?}", job.status().await?);
    /// let result = job.wait().await?;
    /// println!("assigned {} rows", result.rows_assigned);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn refresh_column_async(
        &self,
        column: impl AsRef<str>,
    ) -> Result<Job<crate::function::RefreshColumnResult>> {
        self.inner.refresh_column_async(column.as_ref()).await
    }

    /// Resume a failed Function refresh on this table and its current branch.
    /// Returns the successor attempt. Its result includes the published table version.
    ///
    /// ```
    /// # use lancedb::Table;
    /// # async fn resume(table: &Table, failed_job_id: &str) -> lancedb::Result<()> {
    /// let job = table.resume_refresh(failed_job_id).await?;
    /// let result = job.wait().await?;
    /// println!("assigned {} rows", result.rows_assigned);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn resume_refresh(
        &self,
        job_id: impl AsRef<str>,
    ) -> Result<Job<crate::function::RefreshColumnResult>> {
        self.inner.resume_refresh(job_id.as_ref()).await
    }

    /// Like [`Table::refresh_column_async`], with explicit refresh options.
    ///
    /// Set [`RefreshColumnOptions::batch_size()`] to cap the rows each remote
    /// Function call receives, for example to keep slow Functions within the
    /// executor's per-call deadline. Set
    /// [`RefreshColumnOptions::publication_interval_rows()`] to publish
    /// completed Function outputs at a row-count threshold; unset keeps
    /// whole-fragment publication. Set
    /// [`RefreshColumnOptions::total_memory_bytes()`] to pass a complete aggregate
    /// CPU, memory, and GPU budget for a Function refresh. The standalone
    /// [`RefreshColumnOptions::total_gpu_count()`] shorthand and
    /// [`RefreshColumnOptions::gpu_class()`] placement remain available; a
    /// resource budget cannot be combined with the gpu-count shorthand. Unset
    /// values use the Function and server defaults; invalid counts and malformed
    /// class names are rejected before submitting a job. Embedded expression
    /// refreshes ignore the batch-size and GPU options, and reject resource
    /// budgets, publication thresholds, and other Enterprise-only options.
    ///
    /// Native failed-row retry and upgrades require Enterprise workflow version
    /// 1 or later. The SDK checks the server capability before submitting them.
    /// An upgrade targets an existing immutable version of the same Function.
    ///
    /// ```
    /// # use lancedb::{Table, table::RefreshColumnOptions};
    /// use lancedb::function::FunctionRecompute;
    /// # async fn retry_and_upgrade(table: &Table) -> lancedb::Result<()> {
    /// let retry = table.refresh_column_async_with_options(
    ///     "embedding",
    ///     RefreshColumnOptions::default()
    ///         .retry_errors(true)
    ///         .retry_error_type("ValueError"),
    /// ).await?;
    /// retry.wait().await?;
    /// let upgrade = table.refresh_column_async_with_options(
    ///     "embedding",
    ///     RefreshColumnOptions::default().upgrade("2", FunctionRecompute::Failed),
    /// ).await?;
    /// upgrade.wait().await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// ```
    /// # use lancedb::{Table, table::RefreshColumnOptions};
    /// # async fn refresh(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let job = table.refresh_column_async_with_options(
    ///     "quality",
    ///     RefreshColumnOptions::default()
    ///         .batch_size(8)
    ///         .gpu_class("a10g")
    ///         .total_gpu_count(2),
    /// ).await?;
    /// let result = job.wait().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn refresh_column_async_with_options(
        &self,
        column: impl AsRef<str>,
        options: RefreshColumnOptions,
    ) -> Result<Job<crate::function::RefreshColumnResult>> {
        self.inner
            .refresh_column_async_with_options(column.as_ref(), options)
            .await
    }

    /// Return exact freshness status for all Function-backed output columns.
    ///
    /// The server evaluates all counts at one table version. Clients never
    /// derive counts by joining schema, Job, and error listings. A handle
    /// pinned with `checkout` sends that exact version, while a latest handle
    /// keeps the existing read-freshness headers.
    pub async fn function_column_statuses(
        &self,
        column: Option<&str>,
    ) -> Result<Vec<FunctionColumnStatus>> {
        let statuses = self.inner.function_column_statuses(column).await?;
        function_column_status::validate_statuses(&statuses)?;
        Ok(statuses)
    }

    /// Return exact freshness status for one Function-backed output column.
    pub async fn function_column_status(&self, column: &str) -> Result<FunctionColumnStatus> {
        let mut statuses = self.function_column_statuses(Some(column)).await?;
        if statuses.len() != 1 || statuses[0].column != column {
            return Err(Error::ColumnNotFound {
                name: column.to_string(),
            });
        }
        Ok(statuses.remove(0))
    }

    /// Poll until a Function output has no stale or never-computed rows.
    ///
    /// Failed rows do not keep the call pending. A typed
    /// `function_column_status_finalization_pending` response is retried with
    /// bounded exponential backoff; every other error is returned immediately.
    /// Latest handles checkout the current snapshot before each poll so they
    /// observe publications that happened after the wait started. Pinned
    /// handles keep their explicit version.
    pub async fn wait_for_function_column(
        &self,
        column: &str,
        timeout: Option<std::time::Duration>,
    ) -> Result<FunctionColumnStatus> {
        let started = std::time::Instant::now();
        let mut delay = std::time::Duration::from_millis(250);
        loop {
            self.inner.checkout_latest_if_latest().await?;
            let result = self.function_column_status(column).await;
            match result {
                Ok(status) if status.stale == 0 && status.never_computed == 0 => return Ok(status),
                Ok(_) => {}
                Err(error) if function_column_status::is_finalization_pending(&error) => {}
                Err(error) => return Err(error),
            }

            let sleep_for = match timeout {
                Some(timeout) => {
                    let remaining = timeout.saturating_sub(started.elapsed());
                    if remaining.is_zero() {
                        return Err(Error::Timeout {
                            message: format!(
                                "Function column '{column}' did not become fresh before timeout"
                            ),
                        });
                    }
                    delay.min(remaining)
                }
                None => delay,
            };
            tokio::time::sleep(sleep_for).await;
            delay = std::cmp::min(delay * 2, std::time::Duration::from_secs(1));
        }
    }

    /// The per-row errors Function refreshes recorded on this table: the
    /// rows a refresh skipped under its skip policy, with the failing input
    /// and the error, plus a summary for any fragment whose detail was
    /// capped. Filter by job or column through the request; a listing that
    /// hit its limit reports [`crate::function::FunctionErrors::truncated`].
    ///
    /// A record carries a stable `row_id` when the refresh source used stable
    /// row IDs. Prefer it over the physical `row_address` for retries:
    /// compaction and rewrite can change the address.
    /// With Enterprise workflow version 1, the default lists current failures;
    /// [`FunctionErrorsRequest::history`] selects retained historical attempts.
    /// Earlier servers retain their existing default behavior.
    ///
    /// LanceDB Enterprise only, and the caller needs read access
    /// to the table, since a message carries the value that failed.
    ///
    /// ```
    /// # use lancedb::Table;
    /// use lancedb::function::FunctionErrorsRequest;
    ///
    /// # async fn list_errors(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let errors = table
    ///     .function_errors(FunctionErrorsRequest::new().column("embedding"))
    ///     .await?;
    /// for record in &errors.records {
    ///     println!("{}: {}", record.error_type, record.error_message);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn function_errors(
        &self,
        request: FunctionErrorsRequest,
    ) -> Result<crate::function::FunctionErrors> {
        self.inner.function_errors(&request).await
    }

    /// Quarantine current failures, or release them with `quarantined=false`.
    /// Normal and automatic Function refreshes skip quarantined rows.
    /// Requires Enterprise workflow version 1 or later.
    ///
    /// ```
    /// # use lancedb::Table;
    /// use lancedb::function::FunctionQuarantineOptions;
    /// # async fn quarantine(table: &Table) -> lancedb::Result<()> {
    /// let count = table.quarantine_function_errors(
    ///     "embedding",
    ///     FunctionQuarantineOptions {
    ///         after_attempts: Some(3),
    ///         ..Default::default()
    ///     },
    /// ).await?;
    /// println!("quarantined {count} rows");
    /// # Ok(())
    /// # }
    /// ```
    pub async fn quarantine_function_errors(
        &self,
        column: &str,
        options: crate::function::FunctionQuarantineOptions,
    ) -> Result<u64> {
        self.inner
            .quarantine_function_errors(column, &options)
            .await
    }

    /// Look up the producer of each stored Function value in LanceDB Enterprise.
    /// Requires stable row IDs. A missing row and a live row without producer
    /// evidence have distinct outcomes. An unfiltered read of more than 100,000
    /// live rows fails. Supply individual IDs for larger tables.
    ///
    /// ```
    /// # use lancedb::Table;
    /// use lancedb::function::FunctionProvenanceOptions;
    /// # async fn provenance(table: &Table) -> lancedb::Result<()> {
    /// let values = table.function_provenance(
    ///     "embedding", FunctionProvenanceOptions { version: Some(42), row_ids: Some(vec![7, 8]) },
    /// ).await?;
    /// for value in values.records {
    ///     println!("{} {:?}", value.row_id, value.attribution);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn function_provenance(
        &self,
        column: &str,
        options: crate::function::FunctionProvenanceOptions,
    ) -> Result<crate::function::FunctionProvenance> {
        self.inner.function_provenance(column, &options).await
    }
}
