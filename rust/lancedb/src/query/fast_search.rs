// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Per-query control over searching unindexed data.

use super::{HasQuery, Query, VectorQuery};

/// Opt-in extension for setting fast search on [`Query`] and [`VectorQuery`].
pub trait FastSearchExt {
    /// Set whether this query skips unindexed data.
    ///
    /// Pass `true` to search only indexed data, as with
    /// [`QueryBase::fast_search`](super::QueryBase::fast_search). Pass `false` to
    /// allow searching eligible unindexed data, which can increase scan work.
    /// The last fast-search setting wins. An Enterprise REST query without an
    /// explicit setting uses the deployment default.
    ///
    /// ```
    /// use lancedb::query::{ExecutableQuery, fast_search::FastSearchExt};
    ///
    /// # async fn search(table: &lancedb::Table) -> lancedb::Result<()> {
    /// let results = table.query()
    ///     .nearest_to(&[1.0, 2.0])?
    ///     .with_fast_search(false)
    ///     .execute()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    fn with_fast_search(self, enabled: bool) -> Self;
}

impl FastSearchExt for Query {
    fn with_fast_search(mut self, enabled: bool) -> Self {
        self.mut_query().set_fast_search(enabled);
        self
    }
}

impl FastSearchExt for VectorQuery {
    fn with_fast_search(mut self, enabled: bool) -> Self {
        self.mut_query().set_fast_search(enabled);
        self
    }
}
