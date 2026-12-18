// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use arrow_array::LargeBinaryArray;
use lance_table::format::BasePath;

use crate::blob::{BlobDescriptor, BlobFile, BlobRangeRequest};
use crate::error::{Error, Result};

use super::Table;

impl Table {
    /// Names of the row-addressable blob v1 and v2 columns, in declaration order.
    ///
    /// Blobs nested in structs use dotted paths (e.g. `info.blob`). Blobs
    /// inside lists are omitted because row ids cannot identify their elements.
    /// Returns [`Error::NotSupported`] on table types without blob support.
    pub async fn blob_columns(&self) -> Result<Vec<String>> {
        self.inner.blob_columns().await
    }

    /// Register additional storage bases on the latest version of the table.
    ///
    /// Use a non-root base to register a prefix for external blob URIs. Each
    /// base must have a nonempty path. Lance assigns an ID when the input
    /// base's ID is zero. Passing no bases is a no-op.
    ///
    /// On LanceDB Enterprise tables, `is_dataset_root` must be `false` and
    /// explicit non-zero base IDs are rejected; each cloud prefix must be
    /// authorized by a storage integration.
    ///
    /// ```
    /// # use lancedb::{BasePath, Result, Table};
    /// # async fn register(table: &Table) -> Result<()> {
    /// let base = BasePath::new(0, "s3://bucket/media/".into(), None, false);
    /// table.add_bases(vec![base]).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn add_bases(&self, bases: Vec<BasePath>) -> Result<()> {
        self.inner.add_bases(bases).await
    }

    /// List the storage bases registered in the current checkout of the table.
    ///
    /// The result includes the IDs stored in the current version's manifest.
    /// On LanceDB Enterprise tables, only external bases visible to the table
    /// are returned (internal branch/clone/placement bases are omitted).
    /// Ordering is unspecified.
    ///
    /// ```
    /// # use lancedb::{Result, Table};
    /// # async fn list(table: &Table) -> Result<()> {
    /// for base in table.list_bases().await? {
    ///     println!("{}: {}", base.id, base.path);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn list_bases(&self) -> Result<Vec<BasePath>> {
        self.inner.list_bases().await
    }

    /// Materialize blob bytes for the given row ids.
    ///
    /// Native tables support both legacy blob v1 and blob v2 columns.
    /// Output matches `row_ids` in length and order. Null blobs are null;
    /// valid empty blobs contain empty byte strings. LanceDB Enterprise limits individual
    /// requests to 1024 row ids and 64 MiB of blob bytes; the client
    /// splits requests and reads a single larger blob through the Range route.
    /// This method still materializes all bytes in memory, so prefer
    /// [`Self::fetch_blob_files`] for large selections.
    ///
    /// `_rowid` values stay valid after compaction when the table has stable
    /// row ids. One missing or deleted row id rejects the whole request; no
    /// partial results are returned.
    ///
    /// ```
    /// use arrow_array::UInt64Array;
    /// use futures::TryStreamExt;
    /// use lancedb::query::{ExecutableQuery, QueryBase};
    ///
    /// # use lancedb::Table;
    /// # async fn materialize(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let mut stream = table.query().with_row_id().limit(10).execute().await?;
    /// while let Some(batch) = stream.try_next().await? {
    ///     let row_ids = batch
    ///         .column_by_name("_rowid")
    ///         .unwrap()
    ///         .as_any()
    ///         .downcast_ref::<UInt64Array>()
    ///         .unwrap();
    ///     let images = table.fetch_blobs("image", row_ids.values()).await?;
    ///     let _ = images;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// On LanceDB Enterprise clusters that enable direct Blob reads, eligible
    /// Blob V2 values of at least 32 MiB may use short-lived object-store URLs.
    /// Smaller values go through LanceDB. Direct reads also require
    /// network access to the object store, including endpoint routing, DNS,
    /// TLS trust, and egress rules.
    /// Blobs inside lists cannot be fetched by row id. Returns
    /// [`Error::InvalidInput`] for those paths, when the column does not exist,
    /// or when it is not a blob column. Returns [`Error::NotSupported`] on
    /// table types without blob support.
    pub async fn fetch_blobs(
        &self,
        column: impl AsRef<str>,
        row_ids: &[u64],
    ) -> Result<LargeBinaryArray> {
        self.inner.fetch_blobs(column.as_ref(), row_ids).await
    }

    /// Materialize row-specific ranges from a blob column.
    ///
    /// Native tables support both legacy blob v1 and blob v2 columns.
    /// Each request contains a row id and a blob-local offset and length.
    /// Requests may be duplicated or reordered, including multiple
    /// ranges for the same blob. The output has the same length and order as
    /// the requests. Null blobs produce null output slots; empty ranges on
    /// non-null blobs produce empty byte strings.
    /// LanceDB Enterprise uses the batched endpoint when the server advertises
    /// support, splitting calls at 1024 ranges and 64 MiB of requested bytes.
    /// Individual larger ranges are partitioned and reassembled into one result.
    /// Older servers use descriptor queries and [`Self::fetch_blob_files`] range
    /// reads. Both protocols read one exact branch and version without changing
    /// this handle's checkout. The final materialized output still occupies memory.
    /// Errors from an advertised endpoint propagate without switching protocols.
    ///
    /// `_rowid` values stay valid after compaction when the table has stable
    /// row ids. One missing or deleted row id rejects the whole request; no
    /// partial results are returned.
    ///
    /// ```
    /// use lancedb::blob::BlobRangeRequest;
    ///
    /// # use lancedb::Table;
    /// # async fn read_ranges(table: &Table, row_id: u64) -> Result<(), Box<dyn std::error::Error>> {
    /// let ranges = table
    ///     .fetch_blob_ranges(
    ///         "image",
    ///         [
    ///             BlobRangeRequest::new(row_id, 0, 1024),
    ///             BlobRangeRequest::new(row_id, 4096, 1024),
    ///         ],
    ///     )
    ///     .await?;
    /// # let _ = ranges;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// On LanceDB Enterprise clusters that enable direct Blob reads, eligible
    /// Blob V2 ranges of at least 32 MiB may use short-lived object-store URLs.
    /// Smaller ranges go through LanceDB. Direct reads also require
    /// network access to the object store, including endpoint routing, DNS,
    /// TLS trust, and egress rules.
    /// Returns an error when a range is invalid, a requested row id does not
    /// exist, or the column is not a blob column. Returns
    /// [`Error::NotSupported`] on table types without blob support.
    pub async fn fetch_blob_ranges(
        &self,
        column: impl AsRef<str>,
        requests: impl IntoIterator<Item = BlobRangeRequest>,
    ) -> Result<LargeBinaryArray> {
        let mut ranges = Vec::new();
        for request in requests {
            ranges.try_reserve(1).map_err(|error| Error::InvalidInput {
                message: format!("cannot allocate blob range requests: {error}"),
            })?;
            ranges.push(request);
        }
        self.inner.fetch_blob_ranges(column.as_ref(), &ranges).await
    }

    /// Open lazy [`BlobFile`] handles for the given row ids.
    ///
    /// Use handles for large files or partial reads on demand. For batches of
    /// small or medium blobs, use [`Self::fetch_blobs`] for whole values or
    /// [`Self::fetch_blob_ranges`] for known byte ranges. Both batch methods
    /// materialize the requested bytes in memory.
    ///
    /// Embedded tables support both legacy blob v1 and blob v2 columns.
    /// Same length and order as `row_ids`. Null rows are `None`. Bytes are not
    /// read from disk until a call to [`BlobFile::read`].
    /// On Enterprise, when the descriptor query returns a snapshot, every
    /// subsequent request to LanceDB must verify its version and identity.
    /// Enterprise blob requests share a connection-wide concurrency limit. Set
    /// `ClientConfig::blob_request_concurrency` or the
    /// `LANCE_CLIENT_BLOB_REQUEST_CONCURRENCY` environment variable to tune it.
    ///
    /// On LanceDB Enterprise clusters that enable direct Blob reads, eligible
    /// Blob V2 reads of at least 32 MiB may use short-lived object-store URLs.
    /// Smaller reads go through LanceDB. Direct reads also require
    /// network access to the object store, including endpoint routing, DNS,
    /// TLS trust, and egress rules.
    /// `_rowid` values stay valid after compaction when the table has stable
    /// row ids. One missing or deleted row id rejects the whole request; no
    /// partial handles are returned.
    ///
    /// ```
    /// # use lancedb::Table;
    /// # async fn lazy_read(table: &Table, row_ids: &[u64]) -> Result<(), Box<dyn std::error::Error>> {
    /// let handles = table.fetch_blob_files("image", row_ids).await?;
    /// if let Some(Some(first)) = handles.first() {
    ///     let bytes = first.read().await?;
    ///     println!("first blob is {} bytes", bytes.len());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn fetch_blob_files(
        &self,
        column: impl AsRef<str>,
        row_ids: &[u64],
    ) -> Result<Vec<Option<BlobFile>>> {
        self.inner.fetch_blob_files(column.as_ref(), row_ids).await
    }

    /// Open seekable Blob handles by zero-based position among the visible snapshot's rows.
    ///
    /// Results follow `offsets` in order, with independent cursors for duplicates.
    /// NULL values return `None`, and valid empty values return a zero-length handle.
    /// An out-of-range offset rejects the whole batch. An empty slice returns no handles.
    /// Offsets can change across versions. The returned files stay bound to the
    /// snapshot selected at opening, and that snapshot must remain available for reads.
    ///
    /// LanceDB Embedded supports Blob v1 and v2. LanceDB Enterprise requires
    /// Blob v2 on a native table and a gateway that verifies query snapshots.
    /// Realtime/MemWAL tables do not support this operation. When Enterprise
    /// direct Blob reads are enabled, eligible ranges at or above the client's
    /// threshold can use them. The client threshold defaults to 32 MiB.
    ///
    /// ```
    /// # use lancedb::Table;
    /// # async fn read_header(table: &Table) -> lancedb::Result<()> {
    /// let files = table.take_blob_files("video", &[5, 1, 5]).await?;
    /// for file in files.into_iter().flatten() {
    ///     let _header = file.read_range(0..file.size().min(4096)).await?;
    ///     file.close().await?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn take_blob_files(
        &self,
        column: impl AsRef<str>,
        offsets: &[u64],
    ) -> Result<Vec<Option<BlobFile>>> {
        self.inner.take_blob_files(column.as_ref(), offsets).await
    }

    /// Open a seekable file from a SQL `blob_descriptor` result.
    ///
    /// The descriptor carries its table version, branch, column and row identity.
    /// Opening does not materialize the payload or change this table's checkout.
    /// On Enterprise clusters that enable direct Blob reads, eligible Blob V2
    /// ranges of at least 32 MiB may use a short-lived object-store URL.
    /// Direct reads require network access to the object-store endpoint.
    /// Smaller ranges go through the authenticated LanceDB byte-range endpoint.
    ///
    /// ```
    /// use lancedb::{Table, blob::BlobDescriptor};
    ///
    /// # async fn read_header(videos: &Table, descriptor: &BlobDescriptor) -> lancedb::Result<()> {
    /// let video = videos.open_blob_file(descriptor).await?;
    /// let header = video.read_range(0..video.size().min(4096)).await?;
    /// video.close().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn open_blob_file(&self, descriptor: &BlobDescriptor) -> Result<BlobFile> {
        self.inner.open_blob_file(descriptor).await
    }
}
