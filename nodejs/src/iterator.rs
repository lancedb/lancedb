// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use arrow_schema::SchemaRef;
use futures::StreamExt;
use lancedb::arrow::SendableRecordBatchStream;
use lancedb::ipc::batches_to_ipc_file;
use napi::bindgen_prelude::*;
use napi_derive::napi;

use crate::util::schema_to_buffer;

/** Typescript-style Async Iterator over RecordBatches */
#[napi]
pub struct RecordBatchIterator {
    schema: SchemaRef,
    /// `None` once the stream is exhausted or closed, so its scan and I/O end
    /// right away instead of when V8 collects this wrapper.
    inner: futures::lock::Mutex<Option<SendableRecordBatchStream>>,
}

#[napi]
impl RecordBatchIterator {
    pub(crate) fn new(inner: SendableRecordBatchStream) -> Self {
        Self {
            schema: inner.schema(),
            inner: futures::lock::Mutex::new(Some(inner)),
        }
    }

    /// Return the executed stream's output schema as an Arrow IPC file.
    #[napi]
    pub fn schema(&self) -> napi::Result<Buffer> {
        schema_to_buffer(&self.schema)
    }

    #[napi(catch_unwind)]
    pub async fn next(&self) -> napi::Result<Option<Buffer>> {
        let mut inner = self.inner.lock().await;
        let Some(stream) = inner.as_mut() else {
            return Ok(None);
        };
        let Some(rst) = stream.next().await else {
            *inner = None;
            return Ok(None);
        };
        let batch = rst.map_err(|e| crate::error::convert_error(&e))?;
        batches_to_ipc_file(&[batch])
            .map_err(|e| crate::error::convert_error(&e))
            .map(|buf| Some(Buffer::from(buf)))
    }

    /// Drop the stream. Later `next()` calls return `null`.
    #[napi(catch_unwind)]
    pub async fn close(&self) -> napi::Result<()> {
        self.inner.lock().await.take();
        Ok(())
    }
}

/// A pull-driven result with interruptible reads and a final count.
#[napi]
pub struct NativeQueryResult {
    reader: lancedb::query::metadata_reader::QueryResultReader,
}

#[napi(object)]
pub struct NativeTotalHits {
    pub value: BigInt,
    pub relation: String,
}

#[napi]
impl NativeQueryResult {
    pub(crate) fn new(result: lancedb::query::QueryResult) -> Self {
        Self {
            reader: lancedb::query::metadata_reader::QueryResultReader::new(result),
        }
    }

    #[napi(catch_unwind)]
    pub async fn next_batch(&self) -> napi::Result<Option<Buffer>> {
        let batch = self
            .reader
            .next()
            .await
            .map_err(|e| crate::error::convert_error(&e))?;
        batch
            .map(|b| {
                batches_to_ipc_file(&[b])
                    .map(Buffer::from)
                    .map_err(|e| crate::error::convert_error(&e))
            })
            .transpose()
    }

    #[napi]
    pub fn total_hits(&self) -> napi::Result<Option<NativeTotalHits>> {
        let metadata = self
            .reader
            .metadata()
            .map_err(|e| napi::Error::from_reason(e.to_string()))?;
        Ok(metadata.total_hits.as_ref().map(|hits| NativeTotalHits {
            value: BigInt::from(hits.value),
            relation: hits.relation.as_str().into(),
        }))
    }

    #[napi]
    pub fn next_page_token(&self) -> napi::Result<Option<String>> {
        let metadata = self
            .reader
            .metadata()
            .map_err(|e| napi::Error::from_reason(e.to_string()))?;
        Ok(metadata.next_page_token.clone())
    }

    #[napi]
    pub fn schema(&self) -> napi::Result<Buffer> {
        schema_to_buffer(&self.reader.schema())
    }

    #[napi(catch_unwind)]
    pub async fn close(&self) -> napi::Result<()> {
        self.reader.close().await;
        Ok(())
    }
}
