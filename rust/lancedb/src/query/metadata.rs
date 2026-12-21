// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion_common::DataFusionError;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use futures::{Stream, TryStreamExt};
use lance::dataset::scanner;
use tokio::time::Sleep;

use super::{QueryExecutionOptions, QueryMetadata};
use crate::arrow::{RecordBatchStream, SendableRecordBatchStream, SimpleRecordBatchStream};
use crate::utils::MaxBatchLengthStream;
use crate::{Error, Result};

/// The execution backend or predicate cannot certify the requested metadata.
#[derive(Debug, snafu::Snafu)]
#[snafu(display("Unsupported query metadata: {message}"))]
pub struct UnsupportedMetadata {
    /// Which requirement prevents this execution from publishing a total.
    pub message: String,
}

impl Error {
    pub(crate) fn metadata_unsupported(message: impl Into<String>) -> Self {
        Self::External {
            source: Box::new(UnsupportedMetadata {
                message: message.into(),
            }),
        }
    }

    /// Return the typed reason when the backend cannot supply requested metadata.
    pub fn unsupported_metadata(&self) -> Option<&UnsupportedMetadata> {
        match self {
            Self::External { source } => source.downcast_ref(),
            _ => None,
        }
    }
}

/// Why final metadata cannot be read.
#[derive(Debug, Clone)]
pub enum MetadataAccessError {
    /// The consumer has not yet observed EOF.
    Pending,
    /// The result was closed or dropped before EOF.
    Cancelled,
    /// Execution terminated with this cause.
    Failed(Arc<Error>),
}

impl fmt::Display for MetadataAccessError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pending => f.write_str("query metadata is pending"),
            Self::Cancelled => f.write_str("query result was cancelled"),
            Self::Failed(cause) => cause.fmt(f),
        }
    }
}

impl std::error::Error for MetadataAccessError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Failed(cause) => Some(cause.as_ref()),
            _ => None,
        }
    }
}

/// A nonblocking view of one execution's terminal state. Keeping this handle
/// alive never keeps the scanner, its buffers, or a count traversal alive.
#[derive(Clone, Default)]
pub struct MetadataHandle(Arc<OnceLock<std::result::Result<QueryMetadata, MetadataAccessError>>>);

impl MetadataHandle {
    /// Read the metadata published at EOF.
    pub fn metadata(&self) -> std::result::Result<&QueryMetadata, MetadataAccessError> {
        self.0
            .get()
            .ok_or(MetadataAccessError::Pending)?
            .as_ref()
            .map_err(Clone::clone)
    }
}

/// A single open query. Poll it to consume batches, then read its metadata.
/// Dropping or closing the result releases the underlying execution.
pub struct QueryResult {
    batches: Option<SendableRecordBatchStream>,
    schema: SchemaRef,
    completion: MetadataHandle,
    core_metadata: Option<scanner::MetadataHandle>,
    eof_metadata: Option<QueryMetadata>,
    timeout: Option<Duration>,
    deadline_instant: Option<tokio::time::Instant>,
    deadline: Option<Pin<Box<Sleep>>>,
}

impl QueryResult {
    pub(crate) fn from_batches(batches: SendableRecordBatchStream) -> Self {
        Self {
            schema: batches.schema(),
            batches: Some(batches),
            completion: MetadataHandle::default(),
            core_metadata: None,
            eof_metadata: None,
            timeout: None,
            deadline_instant: None,
            deadline: None,
        }
    }

    #[cfg(feature = "remote")]
    pub(crate) fn from_remote(
        batches: SendableRecordBatchStream,
        next_page_token: Option<String>,
    ) -> Self {
        let mut metadata = QueryMetadata::default();
        metadata.next_page_token = next_page_token;
        let mut result = Self::from_batches(batches);
        result.eof_metadata = Some(metadata);
        result
    }

    pub(crate) fn from_embedded_with_deadline(
        result: scanner::QueryResult,
        options: QueryExecutionOptions,
        deadline_instant: Option<tokio::time::Instant>,
    ) -> Self {
        let metadata = result.metadata_handle();
        let schema = result.schema();
        let stream = RecordBatchStreamAdapter::new(
            schema.clone(),
            result.map_err(|e| DataFusionError::External(Box::new(e))),
        );
        let stream =
            MaxBatchLengthStream::new_boxed(Box::pin(stream), options.max_batch_length as usize);
        let mut result = Self::from_batches(Box::pin(SimpleRecordBatchStream::new(
            stream.map_err(Error::from),
            schema,
        )));
        result.core_metadata = Some(metadata);
        result.timeout = options.timeout;
        result.deadline_instant = deadline_instant;
        result
    }

    /// Output schema, available for empty results as well.
    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    /// Get an independent, read-only completion handle.
    pub fn metadata_handle(&self) -> MetadataHandle {
        self.completion.clone()
    }

    /// Read final metadata without advancing the stream.
    pub fn metadata(&self) -> std::result::Result<&QueryMetadata, MetadataAccessError> {
        self.completion.metadata()
    }

    /// Cancel unfinished execution. Previously observed success or failure is preserved.
    pub fn close(&mut self) {
        self.batches = None;
        self.core_metadata = None;
        self.eof_metadata = None;
        self.deadline = None;
        let _ = self.completion.0.set(Err(MetadataAccessError::Cancelled));
    }

    /// Drain remaining rows and return final metadata.
    pub async fn finish(mut self) -> Result<QueryMetadata> {
        while self.try_next().await?.is_some() {}
        self.metadata().cloned().map_err(|err| Error::External {
            source: Box::new(err),
        })
    }

    fn fail(&mut self, error: Error) -> Poll<Option<Result<RecordBatch>>> {
        let shared = Arc::new(error);
        let _ = self
            .completion
            .0
            .set(Err(MetadataAccessError::Failed(shared.clone())));
        self.close();
        Poll::Ready(Some(Err(shared.clone_shared().unwrap_or_else(|| {
            Error::External {
                source: Box::new(shared),
            }
        }))))
    }
}

impl Drop for QueryResult {
    fn drop(&mut self) {
        self.close();
    }
}

impl Stream for QueryResult {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.batches.is_none() {
            return Poll::Ready(None);
        }
        if let Some(timeout) = self.timeout {
            if timeout.is_zero()
                || self
                    .deadline_instant
                    .is_some_and(|instant| tokio::time::Instant::now() >= instant)
            {
                return self.fail(Error::Timeout {
                    message: format!("Query timeout after {} ms", timeout.as_millis()),
                });
            }
            let deadline_instant = self.deadline_instant;
            let sleep = self.deadline.get_or_insert_with(|| match deadline_instant {
                Some(instant) => Box::pin(tokio::time::sleep_until(instant)),
                None => Box::pin(tokio::time::sleep(timeout)),
            });
            if sleep.as_mut().poll(cx).is_ready() {
                return self.fail(Error::Timeout {
                    message: format!("Query timeout after {} ms", timeout.as_millis()),
                });
            }
        }

        match ready!(self.batches.as_mut().unwrap().as_mut().poll_next(cx)) {
            Some(Ok(batch)) => Poll::Ready(Some(Ok(batch))),
            Some(Err(error)) => self.fail(error),
            None => {
                let metadata = match &self.core_metadata {
                    Some(core) => match core.metadata() {
                        Ok(metadata) => metadata.clone(),
                        Err(error) => {
                            return self.fail(Error::External {
                                source: Box::new(error),
                            });
                        }
                    },
                    None => self.eof_metadata.take().unwrap_or_default(),
                };
                let _ = self.completion.0.set(Ok(metadata));
                self.close();
                Poll::Ready(None)
            }
        }
    }
}

impl RecordBatchStream for QueryResult {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}
