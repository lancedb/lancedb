// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Options for counting rows.

/// How [`crate::Table::count_rows_with_options`] evaluates its filter.
///
/// The options plan a count's filter the same way
/// [`crate::query::QueryBase::use_scalar_index`] and
/// [`crate::query::QueryBase::ignored_scalar_indices`] plan a query's
/// filter, so a count and a read with the same options do the same work. The
/// count is the same either way.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct CountRowsOptions {
    /// Allow (`Some(true)`), forbid (`Some(false)`), or leave to the planner
    /// (`None`, the default) the use of scalar indexes for the filter.
    pub use_scalar_index: Option<bool>,
    /// Names of scalar indexes the filter is evaluated without. Empty (the
    /// default) uses every eligible index.
    pub ignored_scalar_indices: Vec<String>,
}

impl CountRowsOptions {
    /// Options that use every eligible scalar index, as [`crate::Table::count_rows`] does.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether the filter may be evaluated with scalar indexes. See
    /// [`crate::query::QueryBase::use_scalar_index`].
    pub fn use_scalar_index(mut self, enabled: bool) -> Self {
        self.use_scalar_index = Some(enabled);
        self
    }

    /// Evaluate the filter without the named scalar indexes, replacing any
    /// names given before. See
    /// [`crate::query::QueryBase::ignored_scalar_indices`].
    pub fn ignored_scalar_indices<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.ignored_scalar_indices = names.into_iter().map(Into::into).collect();
        self
    }

    /// Whether these options leave the filter to the default plan, which
    /// `use_scalar_index(true)` does too.
    pub(crate) fn is_default(&self) -> bool {
        self.use_scalar_index != Some(false) && self.ignored_scalar_indices.is_empty()
    }
}
