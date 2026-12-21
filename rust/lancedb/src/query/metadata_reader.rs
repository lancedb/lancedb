// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Pull-driven adapter for foreign runtimes which can cancel a pending read.

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::StreamExt;
use futures::future::{AbortHandle, Abortable};
use tokio::sync::Mutex;

use super::{MetadataAccessError, MetadataHandle, QueryMetadata, QueryResult};
use crate::Result;

pub struct QueryResultReader {
    stream: Mutex<Option<Abortable<QueryResult>>>,
    abort: AbortHandle,
    schema: SchemaRef,
    metadata: MetadataHandle,
}

impl QueryResultReader {
    pub fn new(result: QueryResult) -> Self {
        let schema = result.schema();
        let metadata = result.metadata_handle();
        let (abort, registration) = AbortHandle::new_pair();
        Self {
            stream: Mutex::new(Some(Abortable::new(result, registration))),
            abort,
            schema,
            metadata,
        }
    }

    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    pub async fn next(&self) -> Result<Option<RecordBatch>> {
        let mut slot = self.stream.lock().await;
        // The polling future must own the execution so cancelling the foreign
        // awaitable drops producers even while the reader is still referenced.
        let Some(mut stream) = slot.take() else {
            return Ok(None);
        };
        let next = stream.next().await.transpose()?;
        if next.is_some() {
            *slot = Some(stream);
        }
        Ok(next)
    }

    pub fn metadata(&self) -> std::result::Result<&QueryMetadata, MetadataAccessError> {
        self.metadata.metadata()
    }

    pub async fn close(&self) {
        self.abort.abort();
        self.stream.lock().await.take();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::task::Poll;

    use arrow_schema::Schema;
    use futures::stream;

    use super::*;
    use crate::arrow::SimpleRecordBatchStream;

    #[tokio::test]
    async fn close_interrupts_an_inflight_read_while_a_handle_is_retained() {
        let pending = SimpleRecordBatchStream::new(stream::pending(), Arc::new(Schema::empty()));
        let reader = QueryResultReader::new(QueryResult::from_batches(Box::pin(pending)));
        let mut read = Box::pin(reader.next());
        assert!(matches!(futures::poll!(&mut read), Poll::Pending));
        let (result, ()) = tokio::join!(read, reader.close());
        assert!(result.unwrap().is_none());
        assert!(matches!(
            reader.metadata(),
            Err(MetadataAccessError::Cancelled)
        ));
    }

    #[tokio::test]
    async fn dropping_a_foreign_read_releases_the_pending_stream() {
        let pending = SimpleRecordBatchStream::new(stream::pending(), Arc::new(Schema::empty()));
        let reader = QueryResultReader::new(QueryResult::from_batches(Box::pin(pending)));
        let mut read = Box::pin(reader.next());
        assert!(matches!(futures::poll!(&mut read), Poll::Pending));
        drop(read);
        assert!(matches!(
            reader.metadata(),
            Err(MetadataAccessError::Cancelled)
        ));
    }
}
