// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Handles to SQL queries running on a LanceDB Enterprise database.

use std::{fmt, sync::Arc, time::Duration};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::{Result, arrow::SendableRecordBatchStream};

/// Controls for one SQL execution.
#[non_exhaustive]
#[derive(Clone, Debug, Default)]
pub struct QueryOptions {
    /// Limit submission and result consumption together, starting at submission.
    /// On expiry, the SDK stops reading and attempts to cancel Flight execution.
    /// Durable server-side jobs still require explicit job cancellation.
    pub timeout: Option<Duration>,
    /// Limit each wait for a server response or the next result batch.
    /// Defaults to the connection's read timeout.
    pub read_timeout: Option<Duration>,
    /// Attempt to cancel deferred Flight execution when its unread handle or
    /// reader is dropped. Defaults to false so deferred queries can be detached.
    /// Directly streamed queries always stop when their reader is dropped.
    pub cancel_on_drop: bool,
}

/// The externally visible lifecycle state of a submitted SQL query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueryStatus {
    /// The server is still executing the query.
    Running,
    /// The server has made the result available for reading.
    ///
    /// A deferred query can reach this state before any rows are computed.
    /// Reading the result can still block or fail. Directly streamed queries
    /// report `Finished` at end of stream, so open the reader without waiting
    /// for this status.
    Finished,
    /// The server accepted cancellation but has not confirmed it yet.
    Cancelling,
    /// The query was cancelled or its result stream was closed by the client.
    Cancelled,
}

impl fmt::Display for QueryStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Running => "running",
            Self::Finished => "finished",
            Self::Cancelling => "cancelling",
            Self::Cancelled => "cancelled",
        })
    }
}

/// A point-in-time description of a submitted SQL query.
#[derive(Clone, Debug, PartialEq)]
pub struct QueryDescription {
    /// The stable, connection-scoped identifier assigned when the query was submitted.
    pub id: Uuid,
    /// The durable Job Registry identifier for a server-side SQL job, when the
    /// submitted statement ran as one. This identifier can be passed to
    /// `open_job`; `id` remains connection-scoped.
    pub job_id: Option<String>,
    /// The server-visible lifecycle state.
    pub status: QueryStatus,
    /// Server-reported completion progress, when known. Values are in `[0.0, 1.0]`,
    /// with `1.0` meaning complete.
    pub progress: Option<f64>,
    /// When the server may stop accepting this query's continuation token.
    pub expires_at: Option<DateTime<Utc>>,
}

#[async_trait]
pub(crate) trait QueryHandle: Send + Sync {
    fn id(&self) -> Uuid;
    fn job_id(&self) -> Option<String> {
        None
    }
    async fn describe(&self) -> Result<QueryDescription>;
    async fn reader(&self) -> Result<SendableRecordBatchStream>;
    async fn cancel(&self) -> Result<()>;
}

/// A handle to a submitted SQL query.
///
/// The handle can be inspected, opened as an Arrow reader, or cancelled.
/// The server may stream results on the initial call or defer execution and
/// return result tickets. Dropping an unread handle or its reader stops a
/// directly streamed query. Deferred execution continues until cancelled,
/// unless a timeout or `cancel_on_drop` was set on its execution builder.
/// This applies equally with and without parameters.
/// [`Self::id`] is scoped to the connection that submitted the query. When the
/// server runs the statement as a SQL job, [`Self::job_id`] exposes the durable
/// Job Registry identifier accepted by `open_job`.
pub struct Query {
    handle: Arc<dyn QueryHandle>,
}

impl std::fmt::Debug for Query {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Query")
            .field("id", &self.id())
            .field("job_id", &self.job_id())
            .finish()
    }
}

impl Query {
    #[cfg(feature = "remote")]
    pub(crate) fn new(handle: Arc<dyn QueryHandle>) -> Self {
        Self { handle }
    }

    /// Return the stable, connection-scoped identifier for this query.
    pub fn id(&self) -> Uuid {
        self.handle.id()
    }

    /// Return the durable Job Registry identifier when the server has reported
    /// one for this query.
    ///
    /// A running query may report it after [`Self::describe`] observes the
    /// server's latest status. The connection-scoped [`Self::id`] remains a
    /// separate identifier.
    pub fn job_id(&self) -> Option<String> {
        self.handle.job_id()
    }

    /// Get a point-in-time description of the query.
    ///
    /// Directly streamed queries stay [`QueryStatus::Running`] until the result
    /// stream ends. Deferred queries expose the server's execution state. Open
    /// [`Self::reader`] directly instead of waiting for [`QueryStatus::Finished`].
    pub async fn describe(&self) -> Result<QueryDescription> {
        self.handle.describe().await
    }

    /// Wait for the initial result stream and return its Arrow record batches.
    ///
    /// The stream can begin yielding partial results before query execution is
    /// complete. It continues polling for newly available result endpoints
    /// until the query finishes and all endpoints have been consumed.
    ///
    /// Results are single-consumer. Calling this method more than once on the
    /// same handle returns an error.
    pub async fn reader(&self) -> Result<SendableRecordBatchStream> {
        self.handle.reader().await
    }

    /// Request cancellation of this query's Flight execution.
    ///
    /// This also closes a pending or active result stream after the server
    /// reports [`QueryStatus::Finished`]. Once the stream ends, cancellation
    /// has no effect.
    ///
    /// For a durable server-side SQL job, the operation may return
    /// [`Error::NotSupported`] because the Flight waiter cannot cancel the
    /// registry job. Use [`Connection::cancel_job`](crate::Connection::cancel_job)
    /// with [`Self::job_id`] to cancel that job.
    pub async fn cancel(&self) -> Result<()> {
        self.handle.cancel().await
    }
}

#[cfg(test)]
mod tests {
    use super::QueryStatus;

    #[test]
    fn query_status_display_is_stable() {
        assert_eq!(QueryStatus::Running.to_string(), "running");
        assert_eq!(QueryStatus::Finished.to_string(), "finished");
        assert_eq!(QueryStatus::Cancelling.to_string(), "cancelling");
        assert_eq!(QueryStatus::Cancelled.to_string(), "cancelled");
    }
}
