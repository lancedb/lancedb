// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use lance::dataset::{Version, VersionTransaction};

use crate::error::Result;

use super::{BranchContents, BranchDiff, CherryPickResult, DeltaRef, Table, TableDelta, Tags};

impl Table {
    /// Retrieve the version of the table
    ///
    /// LanceDb supports versioning.  Every operation that modifies the table increases
    /// version.  As long as a version hasn't been deleted you can `[Self::checkout]` that
    /// version to view the data at that point.  In addition, you can `[Self::restore]` the
    /// version to replace the current table with a previous version.
    pub async fn version(&self) -> Result<u64> {
        self.inner.version().await
    }

    /// Compare two persisted versions of this table on its current branch.
    ///
    /// `from_version` is exclusive and `to_version` is inclusive. Both accept
    /// a version number (starting at 1) or a tag on the current branch.
    /// Omitting `to_version` uses the version this handle currently sees,
    /// including a time-travel [`Self::checkout`]. The endpoints are resolved
    /// once when this method is called, so moving a tag or advancing the table
    /// later does not change the delta, and the table's own checkout state is
    /// left untouched.
    ///
    /// The returned [`TableDelta`] streams the rows inserted, updated,
    /// upserted, or deleted between the endpoints. Those row-level readers
    /// require stable row ids at both endpoints; create the table with
    /// `storage_options={"new_table_enable_stable_row_ids": "true"}` to enable
    /// them. [`TableDelta::list_transactions`] works without stable row ids.
    /// Equal valid versions produce empty streams with the same schemas.
    ///
    /// Reversed ranges, version 0, missing versions or tags, and tags from a
    /// different branch are rejected. A row-level range that contains a
    /// `Restore`, or whose transaction history is incomplete, is rejected
    /// because the restored snapshot can retain older row-version metadata that
    /// the delta readers would omit; recompute the checkpoint with a full
    /// rescan and reinitialize it at the end version. Remote tables return
    /// [`crate::Error::NotSupported`].
    ///
    /// ```no_run
    /// # use lancedb::table::DeltaRef;
    /// # async fn example(table: &lancedb::Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let delta = table.delta(1u64, Some(DeltaRef::Version(table.version().await?))).await?;
    /// let _inserted = delta.inserted_rows().await?;
    /// let transactions = delta.list_transactions().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn delta(
        &self,
        from_version: impl Into<DeltaRef>,
        to_version: Option<DeltaRef>,
    ) -> Result<TableDelta> {
        self.inner.delta(from_version.into(), to_version).await
    }

    /// Read the transaction that produced `version` on this table's current
    /// branch, together with that version's commit time.
    ///
    /// Only `version`'s own manifest and transaction are read. Unlike
    /// [`Self::delta`], no earlier version has to exist, so this works for
    /// version 1 and after [`super::OptimizeAction::Prune`] has removed the versions
    /// before `version`. The lookup does not depend on, or change,
    /// the version this handle has checked out.
    ///
    /// [`VersionTransaction::transaction`] is `None` when the version recorded
    /// no transaction. Version 0 and versions that do not exist on the current
    /// branch (including cleaned-up versions) return [`crate::Error::InvalidInput`].
    /// LanceDB Enterprise tables return [`crate::Error::NotSupported`].
    ///
    /// ```no_run
    /// # async fn example(table: &lancedb::Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let record = table.version_transaction(table.version().await?).await?;
    /// let committed_at = record.timestamp;
    /// let operation = record.transaction.as_ref().map(|t| t.operation.name());
    /// # Ok(())
    /// # }
    /// ```
    pub async fn version_transaction(&self, version: u64) -> Result<VersionTransaction> {
        self.inner.version_transaction(version).await
    }

    /// Return a new table handle pinned to the exact revision currently visible.
    ///
    /// This is used when asynchronous preparation must remain consistent with
    /// the revision used for a later read.
    #[doc(hidden)]
    pub async fn checkout_current(&self) -> Result<Self> {
        let inner = self.inner.checkout_current().await?;
        Ok(Self {
            inner,
            database: self.database.clone(),
            embedding_registry: self.embedding_registry.clone(),
            source_collect_threshold_bytes: self.source_collect_threshold_bytes,
        })
    }

    /// Checks out a specific version of the Table
    ///
    /// Any read operation on the table will now access the data at the checked out version.
    /// As a consequence, calling this method will disable any read consistency interval
    /// that was previously set.
    ///
    /// This is a read-only operation that turns the table into a sort of "view"
    /// or "detached head".  Other table instances will not be affected.  To make the change
    /// permanent you can use the `[Self::restore]` method.
    ///
    /// Any operation that modifies the table will fail while the table is in a checked
    /// out state.
    ///
    /// To return the table to a normal state use `[Self::checkout_latest]`
    pub async fn checkout(&self, version: u64) -> Result<()> {
        self.inner.checkout(version).await
    }

    /// Pin this table to the highest retained version on its branch whose commit time
    /// is at or before `timestamp`. The lookup uses the commit times reported by the
    /// backend in the branch's version history and returns an error if none qualifies.
    /// Use [`Self::checkout_latest`] to resume reading the latest version.
    ///
    /// Some Enterprise servers report commit times in whole milliseconds. A commit
    /// later in the cutoff millisecond can qualify. To read the same snapshot again,
    /// record both [`Self::current_branch`] and [`Self::version`] after checkout
    /// and reopen that branch at the recorded version.
    ///
    /// ```
    /// use chrono::{DateTime, Utc};
    /// use lancedb::Table;
    ///
    /// # async fn read_as_of(table: &Table, cutoff: DateTime<Utc>) -> lancedb::Result<()> {
    /// table.checkout_as_of(cutoff).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn checkout_as_of(&self, timestamp: DateTime<Utc>) -> Result<()> {
        self.inner.checkout_as_of(timestamp).await
    }

    /// Checks out a specific version of the Table by tag
    ///
    /// On Enterprise tables, the tag must belong to this handle's branch. Use
    /// [`Self::checkout_branch`] to obtain a handle for another branch first.
    /// A failed Enterprise tag checkout leaves the handle unchanged.
    ///
    /// Any read operation on the table will now access the data at the version referenced by the tag.
    /// As a consequence, calling this method will disable any read consistency interval
    /// that was previously set.
    ///
    /// On Embedded tables, a tag can select a read-only snapshot on another branch.
    /// [`Self::checkout_latest`] returns to the handle's original branch. Restoring
    /// a snapshot from another branch is rejected before writing; open that branch
    /// with [`Self::checkout_branch`] before restoring its tag.
    ///
    /// This is a read-only operation that turns the table into a sort of "view"
    /// or "detached head".  Other table instances will not be affected.  To make the change
    /// permanent you can use the `[Self::restore]` method.
    ///
    /// Any operation that modifies the table will fail while the table is in a checked
    /// out state.
    ///
    /// To return the table to a normal state use `[Self::checkout_latest]`
    pub async fn checkout_tag(&self, tag: &str) -> Result<()> {
        self.inner.checkout_tag(tag).await
    }

    /// Ensures the table is pointing at the latest version
    ///
    /// This can be used to manually update a table when the read_consistency_interval is None
    /// It can also be used to undo a `[Self::checkout]` operation
    ///
    /// In LanceDB Embedded, if the table was dropped and created again at the same
    /// path, the handle can move to the new table, whose version can be lower. It
    /// can also miss the new table, because this compares commit times. Open the
    /// table again before writing to it.
    pub async fn checkout_latest(&self) -> Result<()> {
        self.inner.checkout_latest().await
    }

    /// Restore the table to the currently checked out version
    ///
    /// Embedded tables reject a snapshot on another branch before writing. Open
    /// that branch with [`Self::checkout_branch`] before restoring its tag.
    ///
    /// This operation will fail if checkout has not been called previously
    ///
    /// This operation will overwrite the latest version of the table with a
    /// previous version.  Any changes made since the checked out version will
    /// no longer be visible.
    ///
    /// Once the operation concludes the table will no longer be in a checked
    /// out state and the read_consistency_interval, if any, will apply.
    pub async fn restore(&self) -> Result<()> {
        self.inner.restore().await
    }

    /// List all the versions of the table
    pub async fn list_versions(&self) -> Result<Vec<Version>> {
        self.inner.list_versions().await
    }

    /// Get the tags manager.
    pub async fn tags(&self) -> Result<Box<dyn Tags + '_>> {
        self.inner.tags().await
    }

    /// Create a new branch from `from` (a version, tag, or branch)
    ///
    /// On an Embedded table with RTE enabled, this fails if the RTE holds rows
    /// that have not been merged into the base table: the branch would lack them.
    pub async fn create_branch(
        &self,
        name: &str,
        from: impl Into<lance::dataset::refs::Ref>,
    ) -> Result<Self> {
        let inner = self.inner.create_branch(name, from.into()).await?;
        Ok(Self {
            inner,
            database: self.database.clone(),
            embedding_registry: self.embedding_registry.clone(),
            source_collect_threshold_bytes: self.source_collect_threshold_bytes,
        })
    }

    /// Check out an existing branch and return a handle scoped to it.
    ///
    /// With `version` set, the returned handle is pinned to that version of the
    /// branch: a read-only, detached view (as with [`Self::checkout`]). With
    /// `version` as `None` it tracks the branch's latest and stays writable.
    ///
    /// ```
    /// # use lancedb::Table;
    /// # async fn f(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let exp_at_v3 = table.checkout_branch("exp", Some(3)).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn checkout_branch(&self, name: &str, version: Option<u64>) -> Result<Self> {
        let inner = self.inner.checkout_branch_version(name, version).await?;
        Ok(Self {
            inner,
            database: self.database.clone(),
            embedding_registry: self.embedding_registry.clone(),
            source_collect_threshold_bytes: self.source_collect_threshold_bytes,
        })
    }

    /// List the branches of the table.
    pub async fn list_branches(&self) -> Result<HashMap<String, BranchContents>> {
        self.inner.list_branches().await
    }

    /// Delete a branch.
    pub async fn delete_branch(&self, name: &str) -> Result<()> {
        self.inner.delete_branch(name).await
    }

    /// Diff a branch against main. Remote only.
    pub async fn diff_branch(&self, from_branch: &str) -> Result<BranchDiff> {
        self.inner.diff_branch(from_branch).await
    }

    /// Cherry-pick a branch onto main, or dry-run. Remote only.
    /// HTTP 409 still returns [`Ok`] with [`super::CherryPickStatus::Failed`].
    pub async fn cherry_pick(&self, from_branch: &str, dry_run: bool) -> Result<CherryPickResult> {
        self.inner.cherry_pick(from_branch, dry_run).await
    }

    /// The branch of the visible snapshot, or `None` for `main`.
    /// During Embedded tag time travel this can differ from the original branch
    /// that `checkout_latest` returns to.
    pub fn current_branch(&self) -> Option<String> {
        self.inner.current_branch()
    }
}
