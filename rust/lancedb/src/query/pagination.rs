// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::num::NonZeroUsize;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::TryStreamExt;
use lance::dataset::scanner::{MAX_PAGE_TOKEN_BYTES, PaginationError as LancePaginationError};
use snafu::Snafu;

use super::{QueryMetadata, QueryResult};
use crate::table::AnyQuery;
use crate::{Error, Result};

/// Typed errors produced by cursor-based snapshot pagination.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[non_exhaustive]
pub enum PaginationError {
    /// The supplied `page_token` is malformed, exceeds the maximum token size,
    /// has an unknown version, or references invalid cursor coordinates.
    #[snafu(display("Invalid page token: {message}"))]
    InvalidPageToken { message: String },

    /// The dataset snapshot pinned by `page_token` is no longer available
    /// (for example, it was purged by garbage collection).
    #[snafu(display("Pagination snapshot version {version} has expired: {message}"))]
    SnapshotExpired { version: u64, message: String },

    /// The opened table does not match the snapshot identity or version bound
    /// by `page_token` (for example, the table was dropped and recreated).
    #[snafu(display("Pagination snapshot mismatch: {message}"))]
    SnapshotMismatch { message: String },

    /// One or more query-defining parameters (filter, ordering, `max_results`,
    /// target table/branch, etc.) changed between pages.
    #[snafu(display("Pagination query mismatch: {message}"))]
    QueryMismatch { message: String },

    /// Cursor pagination is not supported for this query shape, backend,
    /// dataset version, or sort-key type.
    #[snafu(display("Pagination unsupported: {reason}"))]
    Unsupported { reason: String },
}

impl PaginationError {
    /// Stable machine-readable pagination error code for language bindings.
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidPageToken { .. } => "invalid_token",
            Self::SnapshotExpired { .. } => "snapshot_expired",
            Self::SnapshotMismatch { .. } => "snapshot_mismatch",
            Self::QueryMismatch { .. } => "query_mismatch",
            Self::Unsupported { .. } => "unsupported",
        }
    }
}

impl From<LancePaginationError> for PaginationError {
    fn from(error: LancePaginationError) -> Self {
        match error {
            LancePaginationError::InvalidPageToken { message } => {
                Self::InvalidPageToken { message }
            }
            LancePaginationError::SnapshotExpired { version, message } => {
                Self::SnapshotExpired { version, message }
            }
            LancePaginationError::SnapshotMismatch { message } => {
                Self::SnapshotMismatch { message }
            }
            LancePaginationError::QueryMismatch { message } => Self::QueryMismatch { message },
            LancePaginationError::Unsupported { reason } => Self::Unsupported { reason },
            other => Self::Unsupported {
                reason: other.to_string(),
            },
        }
    }
}

impl Error {
    pub(crate) fn pagination(error: PaginationError) -> Self {
        Self::External {
            source: Box::new(error),
        }
    }

    pub(crate) fn pagination_unsupported(reason: impl Into<String>) -> Self {
        Self::pagination(PaginationError::Unsupported {
            reason: reason.into(),
        })
    }

    /// Return the typed pagination error when cursor pagination rejected the
    /// token, snapshot, or query shape.
    pub fn pagination_error(&self) -> Option<&PaginationError> {
        let mut current: Option<&(dyn std::error::Error + 'static)> = Some(self);
        while let Some(err) = current {
            if let Some(pagination) = err.downcast_ref::<PaginationError>() {
                return Some(pagination);
            }
            if let Some(Self::External { source }) = err.downcast_ref::<Self>() {
                if let Some(pagination) = source.downcast_ref::<PaginationError>() {
                    return Some(pagination);
                }
                current = Some(source.as_ref());
                continue;
            }
            current = err.source();
        }
        None
    }
}

/// One materialized page returned by [`super::ExecutableQuery::execute_page`]
/// or [`super::ExecutableQuery::execute_page_with_options`].
///
/// Check [`Self::next_page_token`] or [`Self::has_more`] (never
/// `num_rows() < page_size`) to detect whether additional pages exist.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct QueryPage {
    /// Arrow record batches belonging to this page.
    pub batches: Vec<RecordBatch>,
    /// Output schema of this page (available even when `batches` is empty).
    pub schema: SchemaRef,
    /// Opaque continuation token to pass to [`super::QueryBase::page_token`]
    /// for the next page, or `None` when the traversal has reached EOF.
    pub next_page_token: Option<String>,
    /// Final execution metadata published at clean page EOF.
    pub metadata: QueryMetadata,
}

impl QueryPage {
    /// Returns `true` when another page can be fetched using [`Self::next_page_token`].
    pub fn has_more(&self) -> bool {
        self.next_page_token.is_some()
    }

    /// Total number of rows delivered in this page.
    pub fn num_rows(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PaginationRequest {
    pub page_size: Option<usize>,
    pub page_token: Option<String>,
    pub max_results: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedPagination {
    pub page_size: NonZeroUsize,
    pub page_token: Option<String>,
    pub max_results: Option<usize>,
}

pub fn validate_pagination_request(query: &AnyQuery) -> Result<Option<ValidatedPagination>> {
    let base = query.base();
    let Some(pagination) = &base.pagination else {
        return Ok(None);
    };

    let page_size = match pagination.page_size {
        None => {
            return Err(Error::InvalidInput {
                message:
                    "page_token() and max_results() require paginate(page_size) to be configured"
                        .to_string(),
            });
        }
        Some(0) => {
            return Err(Error::InvalidInput {
                message: "page_size must be greater than 0".to_string(),
            });
        }
        Some(size) => NonZeroUsize::new(size).expect("checked non-zero"),
    };

    // Enforce D1 mutual exclusion with explicit limit()/offset() while ignoring
    // implicit DEFAULT_TOP_K written by full_text_search() or nearest_to().
    let has_implicit_search_default =
        base.full_text_search.is_some() || matches!(query, AnyQuery::VectorQuery(_));
    let has_conflicting_limit =
        base.explicit_limit || (base.limit.is_some() && !has_implicit_search_default);
    let has_conflicting_offset = base.explicit_offset || base.offset.is_some();
    if has_conflicting_limit || has_conflicting_offset {
        return Err(Error::InvalidInput {
            message: "paginate() cannot be combined with explicit limit() or offset(); use max_results() for a total cap"
                .to_string(),
        });
    }

    if !base.ordered_results || base.scan_in_order == Some(false) {
        return Err(Error::InvalidInput {
            message: "cursor pagination requires deterministic ordering (scan_in_order=true and ordered_results=true)"
                .to_string(),
        });
    }
    if base.scan_in_order == Some(true) && matches!(query, AnyQuery::VectorQuery(_)) {
        return Err(Error::InvalidInput {
            message: "scan_in_order(true) cannot be combined with vector search cursor pagination"
                .to_string(),
        });
    }
    if crate::table::query::subquery_filter::predicate(base.filter.as_ref()).is_some() {
        return Err(Error::pagination_unsupported(
            "subquery filters are not supported with cursor pagination",
        ));
    }

    let page_token = pagination
        .page_token
        .as_deref()
        .filter(|token| !token.is_empty())
        .map(str::to_owned);
    if let Some(token) = &page_token
        && token.len() > MAX_PAGE_TOKEN_BYTES
    {
        return Err(Error::pagination(PaginationError::InvalidPageToken {
            message: format!("page token exceeds maximum length of {MAX_PAGE_TOKEN_BYTES} bytes"),
        }));
    }

    if let AnyQuery::VectorQuery(vq) = query {
        if base.full_text_search.is_some() {
            return Err(Error::pagination_unsupported(
                "hybrid search cursor pagination is not supported",
            ));
        }
        if vq.query_vector.len() != 1 {
            return Err(Error::pagination_unsupported(
                "vector search cursor pagination requires a single query vector (multi-vector and batch vector queries are not supported)",
            ));
        }
        let vector = &vq.query_vector[0];
        if vector.is_empty() {
            return Err(Error::InvalidInput {
                message: "query vector must not be empty".to_string(),
            });
        }
        if vector.null_count() > 0 {
            return Err(Error::InvalidInput {
                message: "query vector must not contain null values".to_string(),
            });
        }
        if base
            .order_by
            .as_ref()
            .is_some_and(|order_by| !order_by.is_empty())
        {
            return Err(Error::pagination_unsupported(
                "order_by cannot be combined with vector search cursor pagination",
            ));
        }
        vq.validate_search_effort()?;
        vq.validate_query_parallelism()?;
        if vq.query_parallelism.is_some() {
            return Err(Error::pagination_unsupported(
                "query_parallelism is not supported with cursor pagination",
            ));
        }
    }
    if base.has_take() {
        return Err(Error::pagination_unsupported(
            "take queries do not support cursor pagination",
        ));
    }
    if base.reranker.is_some() || base.norm.is_some() {
        return Err(Error::pagination_unsupported(
            "reranked queries do not support cursor pagination",
        ));
    }
    if base.fast_search {
        return Err(Error::pagination_unsupported(
            "fast_search is not supported with cursor pagination",
        ));
    }
    if !base.prefilter {
        return Err(Error::pagination_unsupported(
            "postfilter queries do not support cursor pagination",
        ));
    }
    if base.prepared_subquery.is_some() {
        return Err(Error::pagination_unsupported(
            "cross-table subqueries do not support cursor pagination",
        ));
    }
    if let Some(fts) = &base.full_text_search {
        if fts.limit.is_some() {
            return Err(Error::pagination_unsupported(
                "FullTextSearchQuery.limit cannot be combined with cursor pagination; use max_results() instead",
            ));
        }
        if fts.wand_factor.is_some_and(|w| w != 1.0) {
            return Err(Error::pagination_unsupported(
                "wand_factor != 1.0 is not supported with cursor pagination",
            ));
        }
    }

    Ok(Some(ValidatedPagination {
        page_size,
        page_token,
        max_results: pagination.max_results,
    }))
}

pub async fn collect_query_page(mut result: QueryResult) -> Result<QueryPage> {
    let schema = result.schema();
    let mut batches = Vec::new();
    while let Some(batch) = result.try_next().await? {
        batches.push(batch);
    }
    let metadata = result.metadata().cloned().map_err(|err| Error::External {
        source: Box::new(err),
    })?;
    let next_page_token = metadata.next_page_token.clone();
    Ok(QueryPage {
        batches,
        schema,
        next_page_token,
        metadata,
    })
}
