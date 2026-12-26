// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Int32Array, RecordBatch, StringArray};
use async_trait::async_trait;
use futures::TryStreamExt;
use futures::stream::BoxStream;
use lance::dataset::ReadParams;
use lance::io::{BackendWrapper, StorageParams};
use lance_index::scalar::FullTextSearchQuery;
use lance_io::storage::{
    self, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PaginatedListOptions, PaginatedListResult, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, RenameOptions, StorageBackend,
};
use lancedb::index::Index;
use lancedb::query::{ExecutableQuery, QueryBase, QueryExecutionOptions};
use lancedb::{Error, Session, connect};

#[derive(Debug)]
struct SlowReads {
    delay: Duration,
}

#[derive(Debug)]
struct DelayStore {
    inner: Arc<dyn StorageBackend>,
    delay: Duration,
}

impl std::fmt::Display for DelayStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DelayStore({})", self.inner)
    }
}

#[async_trait]
impl StorageBackend for DelayStore {
    async fn put_opts(
        &self,
        location: &storage::Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> storage::Result<PutResult> {
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &storage::Path,
        options: PutMultipartOptions,
    ) -> storage::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &storage::Path,
        options: GetOptions,
    ) -> storage::Result<GetResult> {
        tokio::time::sleep(self.delay).await;
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        path: &storage::Path,
        ranges: &[std::ops::Range<u64>],
    ) -> storage::Result<Vec<bytes::Bytes>> {
        tokio::time::sleep(self.delay).await;
        self.inner.get_ranges(path, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, storage::Result<storage::Path>>,
    ) -> BoxStream<'static, storage::Result<storage::Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&storage::Path>,
    ) -> BoxStream<'static, storage::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&storage::Path>,
        offset: &storage::Path,
    ) -> BoxStream<'static, storage::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        options: PaginatedListOptions,
    ) -> storage::Result<PaginatedListResult> {
        self.inner.list_paginated(prefix, options).await
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&storage::Path>,
    ) -> storage::Result<ListResult> {
        tokio::time::sleep(self.delay).await;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &storage::Path,
        to: &storage::Path,
        options: CopyOptions,
    ) -> storage::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &storage::Path,
        to: &storage::Path,
        options: RenameOptions,
    ) -> storage::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

impl BackendWrapper for SlowReads {
    fn wrap(
        &self,
        _store_prefix: &str,
        inner: Arc<dyn storage::StorageBackend>,
    ) -> Arc<dyn storage::StorageBackend> {
        Arc::new(DelayStore {
            inner,
            delay: self.delay,
        })
    }
}

fn docs() -> RecordBatch {
    RecordBatch::try_from_iter([
        ("id", Arc::new(Int32Array::from_iter_values(0..64)) as _),
        (
            "text",
            Arc::new(StringArray::from_iter_values(
                (0..64).map(|_| "the dog chased the cat through the park"),
            )) as _,
        ),
    ])
    .unwrap()
}

#[tokio::test]
async fn timed_out_fts_query_does_not_block_the_next_query() -> lancedb::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();

    let builder = connect(uri).execute().await?;
    let table = builder.create_table("docs", docs()).execute().await?;
    table
        .create_index(&["text"], Index::FTS(Default::default()))
        .execute()
        .await?;
    drop(table);
    drop(builder);

    // A fresh session makes sure the index and posting lists are not cached.
    let session = Arc::new(Session::default());
    let conn = connect(uri).session(session).execute().await?;
    let table = conn
        .open_table("docs")
        .lance_read_params(ReadParams {
            store_params: Some(StorageParams {
                backend_wrappers: vec![Arc::new(SlowReads {
                    delay: Duration::from_millis(150),
                })],
                ..Default::default()
            }),
            ..Default::default()
        })
        .execute()
        .await?;

    let query = || {
        table
            .query()
            .full_text_search(FullTextSearchQuery::new("dog".into()))
            .limit(10)
    };

    // The first poll starts loading the FTS index and posting lists. Retain the
    // timed-out stream, like an async reader still referenced by Node.js.
    let mut options = QueryExecutionOptions::default();
    options.timeout = Some(Duration::from_millis(20));
    let mut timed_out = query().execute_with_options(options).await?;
    let error = timed_out
        .try_next()
        .await
        .expect_err("the first query must time out");
    assert!(
        matches!(&error, Error::Timeout { message } if message == "Query timeout after 20 ms"),
        "unexpected first query error: {error:?}"
    );

    let next = tokio::time::timeout(Duration::from_secs(5), async {
        query().execute().await?.try_collect::<Vec<_>>().await
    })
    .await
    .expect("the next FTS query hung after the earlier timeout")?;
    assert!(!next.is_empty(), "the next FTS query returned no rows");

    // Keep the timed-out stream alive through the second query, then release it.
    drop(timed_out);
    Ok(())
}
