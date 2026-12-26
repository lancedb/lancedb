// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use lance::dataset::cleanup::RemovalStats;
use lance_index::optimize::OptimizeOptions;

use crate::error::{Error, Result};
use crate::job::Job;

use super::{
    CleanupOptions, CleanupPlan, CleanupResult, CompactionOptions, CompactionResult,
    OptimizeAction, OptimizeStats, Table, optimize,
};

impl Table {
    /// Optimize the on-disk data and indices for better performance.
    ///
    /// Modeled after ``VACUUM`` in PostgreSQL.
    ///
    /// Optimization is discussed in more detail in the [OptimizeAction] documentation
    /// and covers three operations:
    ///
    ///  * Compaction: Merges small files into larger ones
    ///  * Prune: Removes old versions of the dataset
    ///  * Index: Optimizes the indices, adding new data to existing indices
    ///
    /// The frequency an application should call optimize is based on the frequency of
    /// data modifications.  If data is frequently added, deleted, or updated then
    /// optimize should be run frequently.  A good rule of thumb is to run optimize if
    /// you have added or modified 100,000 or more records or run more than 20 data
    /// modification operations.
    ///
    /// # LanceDB Enterprise (remote tables)
    ///
    /// [`OptimizeAction::Compact`] supports per-job `target_rows_per_fragment`,
    /// `max_source_rows`, `io_buffer_size`, and `batch_size`, with no custom
    /// `remap_options`. Other non-default options, `All`, `Prune`, and `Index` return
    /// [`crate::Error::NotSupported`]. See [`OptimizeAction::Compact`] for
    /// what a remote call submits and what it does and does not wait for.
    pub async fn optimize(&self, action: OptimizeAction) -> Result<OptimizeStats> {
        self.inner.optimize(action).await
    }

    /// Compact data files with optional tuning fields. On remote tables,
    /// omitted fields inherit table tuning, then deployment/built-in defaults.
    /// Returns after job submission; remote statistics are placeholders.
    ///
    /// ```
    /// use lancedb::{Table, table::optimize::CompactionOverrides};
    /// # async fn compact(table: &Table) -> lancedb::Result<()> {
    /// table.compact(CompactionOverrides {
    ///     io_buffer_size: Some(64 * 1024 * 1024),
    ///     ..Default::default()
    /// }).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn compact(&self, options: optimize::CompactionOverrides) -> Result<OptimizeStats> {
        self.inner.compact(options).await
    }

    /// Submit remote compaction and return its durable job after acceptance.
    ///
    /// Uses SQL `OPTIMIZE ... REWRITE DATA` with the table handle's namespace
    /// and branch. The four fields of [`super::optimize::CompactionOverrides`] retain
    /// server defaults when omitted. Requires a compatible remote SQL server
    /// and table Ownership plus database/namespace Usage under Standard authorization.
    /// Historical-version and local handles are unsupported.
    ///
    /// Unlike [`Self::optimize`], waiting on this handle waits for compaction
    /// itself and returns actual [`CompactionResult`] values. Status, progress,
    /// events, and cancellation use the generic HTTP job APIs. A timeout or
    /// dropping the handle does not cancel work. Missing result payloads are
    /// errors, never placeholder zero statistics. An older worker may omit
    /// file counts, represented as `None`. Reopen with
    /// `connection.open_job(id).await?.into_typed::<CompactionResult>()?`.
    ///
    /// ```no_run
    /// # async fn compact(table: &lancedb::Table) -> lancedb::Result<()> {
    /// let job = table.compact_async(Default::default()).await?;
    /// let result = job.wait().await?;
    /// println!("Committed {} rows", result.rows_succeeded);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn compact_async(
        &self,
        options: optimize::CompactionOverrides,
    ) -> Result<Job<CompactionResult>> {
        self.inner.compact_async(options).await
    }

    /// Submit durable version cleanup through SQL VACUUM and return after acceptance.
    ///
    /// Retention resolves invocation > selected table/branch > deployment. Requires
    /// Ownership and parent Usage. Local and historical handles are unsupported.
    /// Operators must disable/drain automatic cleanup and prevent other cleanup,
    /// tag/branch publication and restore until completion, including direct clients.
    /// The server does not enforce that coordination. Preview is available without deletion.
    /// Wait, cancel and reopen reuse the shared Job APIs; timeout does not cancel,
    /// and cancellation cannot undo deletion or prove storage I/O has stopped.
    ///
    /// ```
    /// # async fn example(table: &lancedb::Table) -> lancedb::Result<()> {
    /// let job = table.cleanup_async(lancedb::table::CleanupOptions::new()
    ///     .min_age_seconds(604800)).await?;
    /// let result = job.wait().await?;
    /// println!("{:?}", result.old_versions);
    /// # Ok(()) }
    /// ```
    pub async fn cleanup_async(&self, options: CleanupOptions) -> Result<Job<CleanupResult>> {
        self.inner.cleanup_async(options).await
    }

    /// Explain Enterprise version cleanup without deleting files or submitting a job.
    /// Requires the same ownership and retention options as [`Self::cleanup_async`].
    /// Counts are observational estimates, not a reservation for later execution.
    pub async fn explain_cleanup(&self, options: CleanupOptions) -> Result<CleanupPlan> {
        self.inner.explain_cleanup(options).await
    }

    /// Language-binding entry point retaining optional compaction fields.
    #[doc(hidden)]
    pub async fn optimize_full_with_overrides(
        &self,
        options: optimize::CompactionOverrides,
        older_than: Option<chrono::Duration>,
        before_timestamp: Option<chrono::DateTime<chrono::Utc>>,
        delete_unverified: Option<bool>,
    ) -> Result<OptimizeStats> {
        self.optimize_with_options(
            options,
            older_than,
            before_timestamp,
            delete_unverified,
            None,
        )
        .await
    }

    /// Run the binding maintenance cycle with optional settings for the index step.
    /// Reject explicit index settings on Enterprise before submitting compaction.
    #[doc(hidden)]
    pub async fn optimize_with_options(
        &self,
        options: optimize::CompactionOverrides,
        older_than: Option<chrono::Duration>,
        before_timestamp: Option<chrono::DateTime<chrono::Utc>>,
        delete_unverified: Option<bool>,
        index_options: Option<OptimizeOptions>,
    ) -> Result<OptimizeStats> {
        if self.as_native().is_some() || index_options.is_some() {
            return self
                .optimize_full_with_index_options(
                    options.into_options(),
                    older_than,
                    before_timestamp,
                    delete_unverified,
                    index_options,
                )
                .await;
        }
        if older_than.is_some() || before_timestamp.is_some() || delete_unverified == Some(true) {
            return Err(Error::NotSupported { message: "pruning is not supported in LanceDB Enterprise; omit pruning options to run compaction only".into() });
        }
        let stats = self.compact(options).await?;
        Ok(OptimizeStats {
            compaction: stats.compaction,
            prune: Some(RemovalStats::default()),
        })
    }

    /// Prune versions committed before an absolute timestamp.
    ///
    /// This is an internal entry point for language bindings whose public API
    /// accepts an absolute cleanup cutoff.
    #[doc(hidden)]
    pub async fn optimize_prune_before(
        &self,
        before_timestamp: chrono::DateTime<chrono::Utc>,
        delete_unverified: Option<bool>,
        error_if_tagged_old_versions: Option<bool>,
    ) -> Result<OptimizeStats> {
        let native = self.as_native().ok_or_else(|| Error::NotSupported {
            message: "optimize is not supported in LanceDB Enterprise.".into(),
        })?;
        let prune = optimize::cleanup_old_versions_before(
            native,
            before_timestamp,
            delete_unverified,
            error_if_tagged_old_versions,
        )
        .await?;
        Ok(OptimizeStats {
            compaction: None,
            prune: Some(prune),
        })
    }

    /// Run the maintenance cycle used by language bindings' `optimize()`
    /// convenience method: compact, then -- on a local table -- prune and
    /// optimize indices.
    ///
    /// This is an internal entry point for language bindings. On a remote
    /// table (LanceDB Enterprise) only [`OptimizeAction::Compact`] with its
    /// supported per-job options is supported. A caller asking for anything pruning-related
    /// (`older_than`, `before_timestamp`, or `delete_unverified: Some(true)`)
    /// gets `NotSupported` before anything is submitted, the same way
    /// unsupported `CompactionOptions` are rejected -- rather than a
    /// success that silently reports zero bytes pruned when nothing was
    /// pruned at all. A plain call with none of those set only compacts:
    /// `Prune` and `Index` are skipped here rather than attempted and
    /// failed, since by this point the compaction job has already been
    /// durably submitted and a caller retrying on that failure would
    /// resubmit it. The returned prune stats are zeroed in that case. See
    /// [`OptimizeAction::Compact`] for what the submission does and does not
    /// wait for.
    #[doc(hidden)]
    pub async fn optimize_full(
        &self,
        compaction_options: CompactionOptions,
        older_than: Option<chrono::Duration>,
        before_timestamp: Option<chrono::DateTime<chrono::Utc>>,
        delete_unverified: Option<bool>,
    ) -> Result<OptimizeStats> {
        self.optimize_full_with_index_options(
            compaction_options,
            older_than,
            before_timestamp,
            delete_unverified,
            None,
        )
        .await
    }

    /// Run the binding maintenance cycle with full compaction settings and optional
    /// index settings. Bindings must validate index options before calling.
    /// LanceDB Enterprise rejects explicit index settings before job submission.
    #[doc(hidden)]
    pub async fn optimize_full_with_index_options(
        &self,
        compaction_options: CompactionOptions,
        older_than: Option<chrono::Duration>,
        before_timestamp: Option<chrono::DateTime<chrono::Utc>>,
        delete_unverified: Option<bool>,
        index_options: Option<OptimizeOptions>,
    ) -> Result<OptimizeStats> {
        if let Some(native) = self.as_native() {
            return optimize::execute_optimize_full(
                native,
                compaction_options,
                older_than,
                before_timestamp,
                delete_unverified,
                index_options.unwrap_or_default(),
            )
            .await;
        }
        if index_options.is_some() {
            return Err(Error::NotSupported {
                message: "Index optimization options are only supported on LanceDB Embedded".into(),
            });
        }
        if older_than.is_some() || before_timestamp.is_some() || delete_unverified == Some(true) {
            return Err(Error::NotSupported {
                message: "pruning (older_than, before_timestamp, or \
                          delete_unverified) is not supported in LanceDB \
                          Enterprise; omit those options to run compaction \
                          only."
                    .into(),
            });
        }
        let compaction = self
            .optimize(OptimizeAction::Compact {
                options: compaction_options,
                remap_options: None,
            })
            .await?
            .compaction;
        Ok(OptimizeStats {
            compaction,
            prune: Some(RemovalStats::default()),
        })
    }
}

#[cfg(all(test, feature = "remote"))]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::{remote::table::RemoteTable, table::BaseTable};

    #[tokio::test]
    async fn remote_optimize_rejects_index_options_without_transport() {
        let table: Arc<dyn BaseTable> = Arc::new(RemoteTable::new_mock(
            "items".into(),
            |request| -> http::Response<String> {
                panic!("unexpected request: {}", request.url().path());
            },
            None,
        ));
        let error = Table::from(table)
            .optimize_with_options(
                Default::default(),
                None,
                None,
                Some(false),
                Some(OptimizeOptions::default()),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(
                &error,
                Error::NotSupported { message }
                    if message == "Index optimization options are only supported on LanceDB Embedded"
            ),
            "{error:?}"
        );
    }
}
