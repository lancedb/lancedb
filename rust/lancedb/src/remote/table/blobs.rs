// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Cloud blob column listing, whole-byte fetch, and seekable HTTP byte-range handles.

mod aggregate;

use aggregate::BlobAccumulator;
use arrow_buffer::{Buffer, OffsetBuffer};

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow_array::builder::LargeBinaryBuilder;
use arrow_array::{Array, LargeBinaryArray, RecordBatch, StructArray, UInt8Array, UInt64Array};
use arrow_schema::DataType;
use bytes::Bytes;
use datafusion_expr::{col, lit};
use futures::{StreamExt, TryStreamExt};
use lance::dataset::ROW_ID;
use lance_arrow::FieldExt;
use lance_core::datatypes::{BlobKind, parse_field_path};
use reqwest::{Response, StatusCode, header};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, Notify, OwnedSemaphorePermit, RwLock};

use crate::Error;
use crate::blob::{BlobDescriptor, BlobDescriptorSource, BlobFile, BlobRangeRequest};
use crate::error::Result;
use crate::query::{QueryFilter, QueryRequest, Select};
#[cfg(test)]
use crate::remote::client::DEFAULT_BLOB_REQUEST_CONCURRENCY;
use crate::remote::client::{
    HttpSend, PresignedReadError, REQUEST_ID_HEADER, RequestResultExt, RestfulLanceDbClient,
};
use crate::table::{AnyQuery, BaseTable};

use super::{
    FreshnessHeaders, FreshnessState, QUERY_SNAPSHOT_HEADER, ReadSnapshot, RemoteTable,
    VERSION_HEADER, check_planned_snapshot_response, check_query_snapshot_response,
    freshness_headers_snapshot, query_response_snapshot, valid_query_snapshot_identity,
};

// The Cloud route rejects larger row-id lists. Its separate 64 MiB byte limit
// is handled by splitting a rejected request below.
const MAX_FETCH_BLOBS_ROW_IDS: usize = 1024;
const ROW_OFFSET: &str = "_rowoffset";
const MAX_FETCH_BLOB_RANGE_BYTES: u64 = 64 * 1024 * 1024;
// Refresh shortly before expiry so a request does not start with a URL that
// expires while it is being signed and sent.
const BLOB_PRESIGN_REFRESH_SKEW: Duration = Duration::from_secs(30);
// Retry after a rolling upgrade without probing an older node on every open.
const BLOB_METADATA_RETRY_INTERVAL: Duration = Duration::from_secs(30);
const DIRECT_RANGE_PART_SIZE: usize = 16 * 1024 * 1024;

fn is_blob_locations_unavailable(error: &Error) -> bool {
    error.status_code() == Some(StatusCode::SERVICE_UNAVAILABLE)
}

fn is_fetch_blobs_byte_limit_error(error: &Error) -> bool {
    matches!(error, Error::Http {
        source,
        status_code: Some(StatusCode::BAD_REQUEST),
        ..
    } if source.to_string().contains("fetch_blobs accepts at most")
        && source.to_string().contains("total blob bytes"))
}

#[derive(Debug, Clone, Copy)]
enum RangeRequestMode {
    SizeProbe,
    DataRead,
    MetadataRead,
}

#[async_trait::async_trait]
trait BlobRangeRequester: Send + Sync + std::fmt::Debug {
    async fn request_range(
        &self,
        range: Range<u64>,
        mode: RangeRequestMode,
        version: Option<u64>,
    ) -> Result<BlobRangeResponse>;
}

#[async_trait::async_trait]
trait BlobRangeReader: Send + Sync + std::fmt::Debug {
    async fn read_blob_range(
        &self,
        range: Range<u64>,
        version: Option<u64>,
        size: u64,
    ) -> Result<Bytes>;
}

#[async_trait::async_trait]
impl<T: BlobRangeRequester> BlobRangeReader for T {
    async fn read_blob_range(
        &self,
        range: Range<u64>,
        version: Option<u64>,
        size: u64,
    ) -> Result<Bytes> {
        let response = self
            .request_range(range.clone(), RangeRequestMode::DataRead, version)
            .await?;
        validate_partial_response(&response.response, range.clone(), size)?;
        response.read_body(range.end - range.start).await
    }
}

/// Keep the connection slot until the response body has been consumed or dropped.
#[derive(Debug)]
struct BlobRangeResponse {
    request_id: String,
    response: Response,
    _permit: Option<OwnedSemaphorePermit>,
}

impl BlobRangeResponse {
    async fn read_body(self, len: u64) -> Result<Bytes> {
        let Self {
            request_id,
            response,
            _permit,
        } = self;
        Ok(read_blob_body(response, len, request_id).await?)
    }

    async fn read_body_into(self, destination: &mut [u8]) -> Result<()> {
        let Self {
            request_id,
            mut response,
            _permit,
        } = self;
        let expected = destination.len();
        let mut received: usize = 0;
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(reqwest::Error::without_url)
            .err_to_http(request_id.clone())?
        {
            let end = received.saturating_add(chunk.len());
            let buffer = destination.get_mut(received..end).ok_or_else(|| {
                remote_blob_error(format!(
                    "byte range returned {end} bytes, expected {expected}"
                ))
            })?;
            buffer.copy_from_slice(&chunk);
            received = end;
        }
        if received != expected {
            return Err(remote_blob_error(format!(
                "byte range returned {received} bytes, expected {expected}"
            ))
            .into());
        }
        Ok(())
    }
}

#[cfg(test)]
impl From<(String, Response)> for BlobRangeResponse {
    fn from((request_id, response): (String, Response)) -> Self {
        Self {
            request_id,
            response,
            _permit: None,
        }
    }
}

#[derive(Debug)]
struct TableBlobRangeRequester<S: HttpSend> {
    client: RestfulLanceDbClient<S>,
    path: String,
    version: Option<u64>,
    branch: Option<String>,
    source_uri: Option<String>,
    expected_query_snapshot: Option<String>,
    planned_query_snapshot: Option<String>,
    require_version_echo: bool,
    source_commit_micros: Option<u64>,
    row_is_address: bool,
    freshness: Arc<std::sync::Mutex<FreshnessState>>,
    parent_freshness: Arc<std::sync::Mutex<FreshnessState>>,
    parent_freshness_request: FreshnessHeaders,
    read_consistency_interval: Option<Duration>,
}

#[async_trait::async_trait]
impl<S: HttpSend> BlobRangeRequester for TableBlobRangeRequester<S> {
    async fn request_range(
        &self,
        range: Range<u64>,
        mode: RangeRequestMode,
        version: Option<u64>,
    ) -> Result<BlobRangeResponse> {
        let range_header = format!("bytes={}-{}", range.start, range.end.saturating_sub(1));
        let permit = self
            .client
            .blob_request_semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("blob request semaphore is never closed");
        let freshness_request =
            freshness_headers_snapshot(&self.freshness, self.read_consistency_interval);
        let mut request = if matches!(mode, RangeRequestMode::MetadataRead) {
            freshness_request.apply(self.client.head(&self.path))
        } else {
            freshness_request
                .apply(self.client.get(&self.path))
                .header(header::RANGE, range_header)
        };
        if let Some(identity) = &self.expected_query_snapshot {
            request = request.header(QUERY_SNAPSHOT_HEADER, identity);
        }
        let version = if self.require_version_echo {
            self.version
        } else {
            version.or(self.version)
        };
        if let Some(version) = version {
            request = request.query(&[("version", version)]);
        }
        if let Some(branch) = &self.branch {
            request = request.query(&[("branch", branch)]);
        }
        if let Some(source_uri) = &self.source_uri {
            request = request
                .query(&[("source_uri", source_uri)])
                .query(&[("row_is_address", self.row_is_address)]);
        }
        if let Some(timestamp) = self.source_commit_micros {
            request = request.query(&[("source_commit_micros", timestamp)]);
        }
        let (request_id, response) = self.client.send_with_retry(request, None, true).await?;
        if response.status().is_success() || response.status() == StatusCode::RANGE_NOT_SATISFIABLE
        {
            check_query_snapshot_response(self.expected_query_snapshot.as_deref(), &response)?;
            check_planned_snapshot_response(self.planned_query_snapshot.as_deref(), &response)?;
            if self.require_version_echo {
                let expected = version.expect("a guarded Blob range has a pinned version");
                let actual = blob_response_version(&response, &request_id)?;
                if actual != expected {
                    return Err(Error::Http {
                        source: format!(
                            "blob byte response read version {actual}, expected pinned version {expected}"
                        )
                        .into(),
                        request_id,
                        status_code: Some(response.status()),
                    });
                }
            }
        }
        // Preserve 416 size-probe responses so the caller can detect empty blobs.
        if response.status() == StatusCode::RANGE_NOT_SATISFIABLE
            && matches!(mode, RangeRequestMode::SizeProbe)
        {
            return Ok(BlobRangeResponse {
                request_id,
                response,
                _permit: Some(permit),
            });
        }
        let response = self.client.check_response(&request_id, response).await?;
        freshness_request.observe_headers(&self.freshness, response.headers());
        if self.source_uri.is_none() {
            self.parent_freshness_request
                .observe_headers(&self.parent_freshness, response.headers());
        }
        Ok(BlobRangeResponse {
            request_id,
            response,
            _permit: Some(permit),
        })
    }
}

#[derive(Debug)]
struct RemoteBlobState {
    cursor: u64,
    buffer_size: usize,
}

impl Default for RemoteBlobState {
    fn default() -> Self {
        Self {
            cursor: 0,
            buffer_size: BlobFile::DEFAULT_READ_BUFFER_SIZE,
        }
    }
}

#[derive(Debug, Default)]
struct RemoteBlobBuffer {
    start: u64,
    bytes: Bytes,
}

/// Seekable Cloud blob handle over HTTP Range.
///
/// Handles read the table version used to fetch their descriptor or probe their size.
#[derive(Debug)]
pub struct RemoteBlobFile {
    requester: Arc<dyn BlobRangeReader>,
    state: Mutex<RemoteBlobState>,
    // Never held across I/O: close can release cached bytes even while a read
    // holds the cursor lock. A reader may retain its own prefix until it ends.
    buffer: std::sync::Mutex<RemoteBlobBuffer>,
    closed: AtomicBool,
    on_close: Notify,
    size: u64,
    version: Option<u64>,
    request_concurrency: usize,
}

impl RemoteBlobFile {
    #[cfg(test)]
    fn new(requester: Arc<dyn BlobRangeReader>, size: u64, version: Option<u64>) -> Self {
        Self::new_with_concurrency(requester, size, version, DEFAULT_BLOB_REQUEST_CONCURRENCY)
    }

    fn new_with_concurrency(
        requester: Arc<dyn BlobRangeReader>,
        size: u64,
        version: Option<u64>,
        request_concurrency: usize,
    ) -> Self {
        Self {
            requester,
            state: Mutex::new(RemoteBlobState::default()),
            buffer: std::sync::Mutex::new(RemoteBlobBuffer::default()),
            closed: AtomicBool::new(false),
            on_close: Notify::new(),
            size,
            version,
            request_concurrency: request_concurrency.max(1),
        }
    }

    /// Close the handle without waiting for an in-flight read.
    pub(crate) async fn close(&self) -> lance_core::Result<()> {
        self.closed.store(true, Ordering::Release);
        self.on_close.notify_waiters();
        self.buffer.lock().unwrap().bytes = Bytes::new();
        Ok(())
    }

    pub(crate) async fn set_buffer_size(&self, size: usize) -> lance_core::Result<()> {
        self.ensure_open()?;
        let mut state = self.state.lock().await;
        self.ensure_open()?;
        if state.buffer_size != size {
            state.buffer_size = size;
            self.buffer.lock().unwrap().bytes = Bytes::new();
        }
        Ok(())
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn ensure_open(&self) -> lance_core::Result<()> {
        if self.closed.load(Ordering::Acquire) {
            Err(lance_core::Error::invalid_input(
                "blob file is already closed",
            ))
        } else {
            Ok(())
        }
    }

    pub(crate) async fn read_range(&self, range: Range<u64>) -> lance_core::Result<Bytes> {
        let closed = self.on_close.notified();
        self.ensure_open()?;
        if range.start > range.end {
            return Err(lance_core::Error::invalid_input(format!(
                "blob range start {} exceeds end {}",
                range.start, range.end
            )));
        }
        if range.end > self.size {
            return Err(lance_core::Error::invalid_input(format!(
                "blob range end {} exceeds blob size {}",
                range.end, self.size
            )));
        }
        if range.is_empty() {
            return Ok(Bytes::new());
        }
        let bytes = tokio::select! {
            _ = closed => return Err(lance_core::Error::invalid_input("blob file is already closed")),
            result = self.requester.read_blob_range(range, self.version, self.size) => result.map_err(remote_blob_read_error)?,
        };
        self.ensure_open()?;
        Ok(bytes)
    }

    /// Read ranges concurrently while preserving input order.
    pub(crate) async fn read_ranges(
        &self,
        ranges: &[Range<u64>],
    ) -> lance_core::Result<Vec<Bytes>> {
        let mut output: Vec<Option<Bytes>> = vec![None; ranges.len()];
        let mut stream = futures::stream::iter(ranges.iter().cloned().enumerate().map(
            |(index, range)| async move {
                Ok::<_, lance_core::Error>((index, self.read_range(range).await?))
            },
        ))
        .buffer_unordered(self.request_concurrency.max(1));
        while let Some((index, bytes)) = stream.try_next().await? {
            output[index] = Some(bytes);
        }
        Ok(output
            .into_iter()
            .map(|bytes| bytes.expect("every range index is populated"))
            .collect())
    }

    /// Read from the cursor to the end of the blob.
    ///
    /// Holds the state lock across cursor calculation and reading so a concurrent
    /// seek cannot change the cursor between them.
    pub(crate) async fn read(&self) -> lance_core::Result<Bytes> {
        self.ensure_open()?;
        let mut state = self.state.lock().await;
        self.ensure_open()?;
        let remaining = self.size.saturating_sub(state.cursor);
        let remaining = usize::try_from(remaining).map_err(|_| {
            lance_core::Error::invalid_input("remaining blob length exceeds addressable memory")
        })?;
        // Joining a small cached prefix to a large tail would copy the entire
        // blob while both allocations are live. Match the native reader's
        // bounded reuse rule for whole-blob reads.
        let held_len = cached_prefix(&self.buffer.lock().unwrap(), state.cursor, remaining).len();
        if remaining > held_len.saturating_mul(2) {
            self.buffer.lock().unwrap().bytes = Bytes::new();
        }
        let bytes = self.read_up_to_locked(&mut state, remaining).await?;
        self.buffer.lock().unwrap().bytes = Bytes::new();
        Ok(bytes)
    }

    pub(crate) async fn read_up_to(&self, len: usize) -> lance_core::Result<Bytes> {
        self.ensure_open()?;
        let mut state = self.state.lock().await;
        self.ensure_open()?;
        self.read_up_to_locked(&mut state, len).await
    }

    /// Read up to `len` bytes using caller-validated, locked state.
    async fn read_up_to_locked(
        &self,
        state: &mut RemoteBlobState,
        len: usize,
    ) -> lance_core::Result<Bytes> {
        let target_len = self.size.saturating_sub(state.cursor).min(len as u64) as usize;
        if target_len == 0 {
            return Ok(Bytes::new());
        }

        let prefix = cached_prefix(&self.buffer.lock().unwrap(), state.cursor, target_len);
        if prefix.len() == target_len {
            state.cursor += target_len as u64;
            return Ok(prefix);
        }
        let fetch_start = state.cursor + prefix.len() as u64;
        let still_need = target_len - prefix.len();
        let fetch_len = if state.buffer_size == 0 {
            still_need as u64
        } else {
            (state.buffer_size.max(still_need) as u64).min(self.size - fetch_start)
        };
        // Fully consume the response before retaining only its Bytes. read_range
        // releases both the connection and the concurrency permit before return.
        let data = self
            .read_range(fetch_start..fetch_start + fetch_len)
            .await?;
        self.ensure_open()?;
        let tail = data.slice(..still_need);
        let result = if prefix.is_empty() {
            tail
        } else {
            let mut joined = Vec::new();
            joined.try_reserve_exact(target_len).map_err(|error| {
                remote_blob_error(format!(
                    "cannot allocate blob read of {target_len} bytes: {error}"
                ))
            })?;
            joined.extend_from_slice(&prefix);
            joined.extend_from_slice(&tail);
            Bytes::from(joined)
        };
        {
            let mut buffer = self.buffer.lock().unwrap();
            // Serialize publishing a new window with close clearing the cache.
            self.ensure_open()?;
            if state.buffer_size != 0 {
                buffer.start = fetch_start;
                buffer.bytes = data;
            } else {
                buffer.bytes = Bytes::new();
            }
        }
        state.cursor += target_len as u64;
        Ok(result)
    }

    pub(crate) async fn seek(&self, new_cursor: u64) -> lance_core::Result<()> {
        self.ensure_open()?;
        let mut state = self.state.lock().await;
        self.ensure_open()?;
        state.cursor = new_cursor;
        Ok(())
    }

    pub(crate) async fn tell(&self) -> lance_core::Result<u64> {
        self.ensure_open()?;
        let state = self.state.lock().await;
        self.ensure_open()?;
        Ok(state.cursor)
    }

    pub(crate) fn size(&self) -> u64 {
        self.size
    }
}

/// Collect a range without retaining a second payload's worth of network chunks.
async fn read_blob_body(
    response: Response,
    expected: u64,
    request_id: String,
) -> lance_core::Result<Bytes> {
    let expected = usize::try_from(expected).map_err(|_| {
        lance_core::Error::invalid_input("blob range length exceeds addressable memory")
    })?;
    let length_error = |received| {
        remote_blob_error(format!(
            "byte range returned {received} bytes, expected {expected}"
        ))
    };
    let mut chunks = response.bytes_stream().map_err(reqwest::Error::without_url);
    let first = chunks
        .try_next()
        .await
        .err_to_http(request_id.clone())
        .map_err(remote_blob_error)?
        .ok_or_else(|| length_error(0))?;
    if first.len() > expected {
        return Err(length_error(first.len()));
    }
    if first.len() == expected {
        while let Some(chunk) = chunks
            .try_next()
            .await
            .err_to_http(request_id.clone())
            .map_err(remote_blob_error)?
        {
            if !chunk.is_empty() {
                return Err(length_error(expected.saturating_add(chunk.len())));
            }
        }
        return Ok(first);
    }
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(expected).map_err(|error| {
        remote_blob_error(format!(
            "cannot allocate blob range of {expected} bytes: {error}"
        ))
    })?;
    bytes.extend_from_slice(&first);
    drop(first);
    while let Some(chunk) = chunks
        .try_next()
        .await
        .err_to_http(request_id.clone())
        .map_err(remote_blob_error)?
    {
        let received = bytes.len().saturating_add(chunk.len());
        if received > expected {
            return Err(length_error(received));
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() != expected {
        return Err(length_error(bytes.len()));
    }
    Ok(Bytes::from(bytes))
}

fn cached_prefix(buffer: &RemoteBlobBuffer, cursor: u64, length: usize) -> Bytes {
    let Some(offset) = cursor.checked_sub(buffer.start) else {
        return Bytes::new();
    };
    let Ok(offset) = usize::try_from(offset) else {
        return Bytes::new();
    };
    if offset >= buffer.bytes.len() {
        return Bytes::new();
    }
    let end = offset.saturating_add(length).min(buffer.bytes.len());
    buffer.bytes.slice(offset..end)
}

fn remote_blob_error(error: impl std::fmt::Display) -> lance_core::Error {
    lance_core::Error::io(format!("remote blob read failed: {error}"))
}

/// Keeps the type of an error that says the table was replaced, so that callers
/// can tell it from a failed request.
fn remote_blob_read_error(error: Error) -> lance_core::Error {
    match error {
        error @ Error::SnapshotVerification { .. } => lance_core::Error::external(error.into()),
        error => remote_blob_error(error),
    }
}

fn parse_content_range(value: &str) -> Option<(u64, u64, u64)> {
    let value = value.strip_prefix("bytes ")?;
    let (range, total) = value.split_once('/')?;
    let (start, end) = range.split_once('-')?;
    Some((start.parse().ok()?, end.parse().ok()?, total.parse().ok()?))
}

/// Parse the total from an unsatisfied-range header, `bytes */{total}`.
fn parse_unsatisfied_content_range(value: &str) -> Option<u64> {
    value.strip_prefix("bytes */")?.parse().ok()
}

/// Validate a partial response against the requested range and blob size.
///
/// Reject `200 OK` because it may contain the entire object.
fn validate_partial_response(
    response: &Response,
    expected: Range<u64>,
    size: u64,
) -> lance_core::Result<()> {
    validate_content_range(response, expected.start, expected.end - 1, size, true)
}

/// Validate a direct object-store response whose `Content-Range` uses physical
/// offsets in a shared sidecar. The object may be larger than the logical blob;
/// only its total must cover the full logical value.
fn validate_physical_content_range(
    response: &Response,
    expected: Range<u64>,
    base_offset: u64,
    logical_size: u64,
) -> lance_core::Result<()> {
    let start = base_offset
        .checked_add(expected.start)
        .ok_or_else(|| remote_blob_error("blob physical range start overflows u64"))?;
    let end = base_offset
        .checked_add(expected.end)
        .ok_or_else(|| remote_blob_error("blob physical range end overflows u64"))?;
    let minimum_total = base_offset
        .checked_add(logical_size)
        .ok_or_else(|| remote_blob_error("blob physical range total overflows u64"))?;
    validate_content_range(response, start, end - 1, minimum_total, false)
}

fn validate_content_range(
    response: &Response,
    expected_start: u64,
    expected_end: u64,
    expected_total: u64,
    exact_total: bool,
) -> lance_core::Result<()> {
    if response.status() != StatusCode::PARTIAL_CONTENT {
        return Err(remote_blob_error(format!(
            "expected HTTP 206 Partial Content, got {}",
            response.status()
        )));
    }
    let content_range = response
        .headers()
        .get(header::CONTENT_RANGE)
        .and_then(|value| value.to_str().ok())
        .and_then(parse_content_range)
        .ok_or_else(|| remote_blob_error("response is missing a valid Content-Range header"))?;
    if content_range.0 != expected_start
        || content_range.1 != expected_end
        || (exact_total && content_range.2 != expected_total)
        || (!exact_total && content_range.2 < expected_total)
    {
        return Err(remote_blob_error(format!(
            "expected Content-Range 'bytes {expected_start}-{expected_end}/{expected_total}{}', got 'bytes {}-{}/{}'",
            if exact_total { "" } else { " or larger" },
            content_range.0,
            content_range.1,
            content_range.2
        )));
    }
    Ok(())
}

#[derive(Deserialize)]
struct BlobLocationSource {
    url: String,
    #[serde(default)]
    expires_at_unix_secs: Option<u64>,
    #[serde(skip)]
    retired: AtomicBool,
}

impl BlobLocationSource {
    fn needs_refresh(&self) -> bool {
        self.retired.load(Ordering::Acquire)
            || self.expires_at_unix_secs.is_some_and(|expiry| {
                expiry <= unix_now_secs().saturating_add(BLOB_PRESIGN_REFRESH_SKEW.as_secs())
            })
    }
}

#[derive(Hash, PartialEq, Eq)]
enum BlobLocationSnapshot {
    Guarded(String),
    Descriptor {
        uri: String,
        committed_at_micros: u64,
        row_is_address: bool,
    },
}

#[derive(Hash, PartialEq, Eq)]
struct BlobLocationScope {
    table: String,
    column: String,
    branch: Option<String>,
    version: u64,
    snapshot: BlobLocationSnapshot,
    headers: [u8; 32],
}

type CachedBlobLocationKey = (Arc<BlobLocationScope>, u64);

#[derive(Clone)]
struct CachedBlobLocation {
    source: Arc<BlobLocationSource>,
    offset: u64,
    size: u64,
    identity: String,
}

#[derive(Clone)]
pub struct BlobLocationCache(moka::future::Cache<CachedBlobLocationKey, CachedBlobLocation>);

impl Default for BlobLocationCache {
    fn default() -> Self {
        Self(moka::future::Cache::new(MAX_FETCH_BLOBS_ROW_IDS as u64))
    }
}

fn blob_location_header_digest(headers: &header::HeaderMap) -> [u8; 32] {
    // Per-request tracing must not fragment the authorization-sensitive cache.
    let mut entries: Vec<_> = headers
        .iter()
        .filter(|(name, _)| *name != REQUEST_ID_HEADER)
        .collect();
    entries.sort_unstable_by(|(left, _), (right, _)| left.as_str().cmp(right.as_str()));
    let mut digest = Sha256::new();
    for (name, value) in entries {
        digest.update((name.as_str().len() as u64).to_le_bytes());
        digest.update(name.as_str().as_bytes());
        digest.update((value.as_bytes().len() as u64).to_le_bytes());
        digest.update(value.as_bytes());
    }
    digest.finalize().into()
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum BlobLocationItem {
    Presigned {
        source_index: usize,
        offset: u64,
        size: u64,
    },
    Inline {
        size: u64,
        data_base64: String,
    },
    Proxy {
        size: u64,
    },
}

struct ResolvedBlobLocations {
    sources: Vec<Arc<BlobLocationSource>>,
    items: Vec<Option<BlobLocationItem>>,
    version: u64,
    identity: Option<String>,
}

#[derive(Deserialize)]
struct BlobLocationsBody {
    sources: Vec<BlobLocationSource>,
    items: Vec<Option<BlobLocationItem>>,
}

/// One pinned table/column position used to resolve or refresh Blob locations.
#[derive(Clone)]
struct BlobLocationsContext<S: HttpSend> {
    client: RestfulLanceDbClient<S>,
    identifier: String,
    table_name: String,
    column: String,
    version: Option<u64>,
    branch: Option<String>,
    source_uri: Option<String>,
    source_commit_micros: Option<u64>,
    row_is_address: bool,
    expected_query_snapshot: Option<String>,
    planned_query_snapshot: Option<String>,
    freshness: Option<FreshnessHeaders>,
}

impl<S: HttpSend> BlobLocationsContext<S> {
    fn cache_scope(
        &self,
        headers: &header::HeaderMap,
        version: u64,
    ) -> Option<Arc<BlobLocationScope>> {
        let snapshot = match (&self.source_uri, self.source_commit_micros) {
            // The server checks this provenance before it returns a location.
            // These fields can identify a previously verified row even when
            // the caller has no x-lancedb-query-snapshot header of its own.
            (Some(uri), Some(committed_at_micros)) => BlobLocationSnapshot::Descriptor {
                uri: uri.clone(),
                committed_at_micros,
                row_is_address: self.row_is_address,
            },
            _ => BlobLocationSnapshot::Guarded(self.expected_query_snapshot.clone()?),
        };
        Some(Arc::new(BlobLocationScope {
            table: self.identifier.clone(),
            column: self.column.clone(),
            branch: self.branch.clone(),
            version,
            snapshot,
            headers: blob_location_header_digest(headers),
        }))
    }

    async fn resolve(
        &self,
        row_ids: &[u64],
        include_inline_data: bool,
    ) -> Result<ResolvedBlobLocations> {
        self.resolve_with_cache(row_ids, include_inline_data, None)
            .await
    }

    async fn resolve_with_cache(
        &self,
        row_ids: &[u64],
        include_inline_data: bool,
        previous_offset_and_size: Option<(u64, u64)>,
    ) -> Result<ResolvedBlobLocations> {
        // Fetch headers once. Sending with a newer set could authorize a
        // lookup under different credentials than those in the cache key.
        let headers = self.client.dynamic_headers().await?;
        let Some((version, scope)) = self.version.and_then(|version| {
            self.cache_scope(&headers, version)
                .map(|scope| (version, scope))
        }) else {
            return self
                .resolve_rows(row_ids, include_inline_data, headers)
                .await;
        };
        let cache = &self.client.blob_location_cache.0;
        let mut identity = self.expected_query_snapshot.clone();
        let mut hits = Vec::with_capacity(row_ids.len());
        let mut misses = Vec::new();
        for &row_id in row_ids {
            let entry = if previous_offset_and_size.is_none() {
                cache.get(&(scope.clone(), row_id)).await.filter(|entry| {
                    !entry.source.needs_refresh()
                        && identity
                            .as_ref()
                            .is_none_or(|expected| expected == &entry.identity)
                })
            } else {
                None
            };
            if let Some(cached) = &entry {
                if identity.is_none() {
                    identity = Some(cached.identity.clone());
                }
            } else {
                misses.push(row_id);
            }
            hits.push(entry);
        }
        let mut resolved = if misses.is_empty() && !hits.is_empty() {
            ResolvedBlobLocations {
                sources: Vec::new(),
                items: Vec::new(),
                version,
                identity,
            }
        } else {
            let fresh = self
                .resolve_rows(&misses, include_inline_data, headers)
                .await?;
            if identity
                .as_ref()
                .is_some_and(|expected| fresh.identity.as_ref() != Some(expected))
            {
                return Err(Error::SnapshotVerification {
                    message: "blob_locations returned a different identity from the cached \
                              snapshot: the table was dropped and created again, or is now \
                              stored at a different location"
                        .into(),
                });
            }
            if let Some((previous_offset, previous_size)) = previous_offset_and_size
                && fresh.items.iter().flatten().any(|item| {
                    matches!(item, BlobLocationItem::Presigned { offset, size, .. }
                        if (*offset, *size) != (previous_offset, previous_size))
                })
            {
                return Err(Error::InvalidInput {
                    message: "presigned blob range changed at the pinned version".into(),
                });
            }
            if let Some(identity) = &fresh.identity {
                for (&row_id, item) in misses.iter().zip(&fresh.items) {
                    if let Some(BlobLocationItem::Presigned {
                        source_index,
                        offset,
                        size,
                    }) = item
                    {
                        let source = &fresh.sources[*source_index];
                        if source.expires_at_unix_secs.is_some() && !source.needs_refresh() {
                            cache
                                .insert(
                                    (scope.clone(), row_id),
                                    CachedBlobLocation {
                                        source: source.clone(),
                                        offset: *offset,
                                        size: *size,
                                        identity: identity.clone(),
                                    },
                                )
                                .await;
                        }
                    }
                }
            }
            fresh
        };
        if misses.len() == row_ids.len() {
            return Ok(resolved);
        }
        let sources = &mut resolved.sources;
        let mut fresh_items = std::mem::take(&mut resolved.items).into_iter();
        resolved.items = hits
            .into_iter()
            .map(|entry| {
                if let Some(entry) = entry {
                    let source_index = sources.len();
                    sources.push(entry.source);
                    Some(BlobLocationItem::Presigned {
                        source_index,
                        offset: entry.offset,
                        size: entry.size,
                    })
                } else {
                    fresh_items
                        .next()
                        .expect("blob_locations validated the number of remaining items")
                }
            })
            .collect();
        Ok(resolved)
    }

    async fn resolve_rows(
        &self,
        row_ids: &[u64],
        include_inline_data: bool,
        headers: header::HeaderMap,
    ) -> Result<ResolvedBlobLocations> {
        let started = Instant::now();
        let mut body = serde_json::json!({
            "column": &self.column,
            "version": self.version,
            "row_ids": row_ids,
            "row_is_address": self.row_is_address,
            "include_inline_data": include_inline_data,
        });
        if let Some(branch) = &self.branch {
            body["branch"] = serde_json::Value::String(branch.clone());
        }
        if let Some(source_uri) = &self.source_uri {
            body["source_uri"] = serde_json::Value::String(source_uri.clone());
        }
        if let Some(timestamp) = self.source_commit_micros {
            body["source_commit_micros"] = serde_json::Value::Number(timestamp.into());
        }

        let mut request = self
            .client
            .post(&format!("/v1/table/{}/blob_locations/", self.identifier))
            .json(&body);
        if let Some(identity) = &self.expected_query_snapshot {
            request = request.header(QUERY_SNAPSHOT_HEADER, identity);
        }
        if let Some(freshness) = self.freshness {
            request = freshness.apply(request);
        }
        // A resolver 503 means a PE lost the plan after describe. Do not spend
        // transport retries on it: the caller falls back to proxy immediately.
        let _permit = self
            .client
            .blob_request_semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("blob request semaphore is never closed");
        let (request_id, response) = self
            .client
            .send_with_resolved_headers(request, headers)
            .await?;
        let response =
            RemoteTable::<S>::handle_table_not_found(&self.table_name, response, &request_id)
                .await?;
        let response = self
            .client
            .check_response(&request_id, response)
            .await
            .map_err(|error| {
                if let Error::Http {
                    source,
                    request_id,
                    status_code: Some(StatusCode::BAD_REQUEST),
                } = error
                {
                    Error::InvalidInput {
                        message: format!("blob_locations (request {request_id}): {source}"),
                    }
                } else {
                    error
                }
            })?;
        let (version, identity) = blob_location_snapshot(
            &response,
            &request_id,
            self.version,
            self.expected_query_snapshot.as_deref(),
            self.planned_query_snapshot.as_deref(),
        )?;

        let body = response.text().await.err_to_http(request_id.clone())?;
        let parsed: BlobLocationsBody =
            serde_json::from_str(&body).map_err(|error| Error::Http {
                source: format!("failed to parse blob_locations response: {error}").into(),
                request_id: request_id.clone(),
                status_code: None,
            })?;
        if parsed.items.len() != row_ids.len() {
            return Err(Error::Http {
                source: format!(
                    "blob_locations returned {} items for {} row ids",
                    parsed.items.len(),
                    row_ids.len()
                )
                .into(),
                request_id: request_id.clone(),
                status_code: None,
            });
        }
        for item in parsed.items.iter().flatten() {
            match item {
                BlobLocationItem::Presigned {
                    source_index,
                    offset,
                    size,
                } => {
                    if *source_index >= parsed.sources.len() {
                        return Err(Error::Http {
                            source: format!(
                                "blob_locations item references source {source_index} of {}",
                                parsed.sources.len()
                            )
                            .into(),
                            request_id: request_id.clone(),
                            status_code: None,
                        });
                    }
                    offset.checked_add(*size).ok_or_else(|| Error::Http {
                        source: "blob_locations physical range overflows u64".into(),
                        request_id: request_id.clone(),
                        status_code: None,
                    })?;
                }
                BlobLocationItem::Inline { size, data_base64 } => {
                    if data_base64.len() as u64 > size.saturating_mul(4) {
                        return Err(Error::Http {
                            source: "blob_locations inline payload is larger than its decoded size"
                                .into(),
                            request_id: request_id.clone(),
                            status_code: None,
                        });
                    }
                }
                BlobLocationItem::Proxy { .. } => {}
            }
        }
        log::debug!(
            "blob_locations resolved rows={} version={} identity={} elapsed_ms={:.3}",
            row_ids.len(),
            version,
            identity,
            started.elapsed().as_secs_f64() * 1000.0
        );
        Ok(ResolvedBlobLocations {
            sources: parsed.sources.into_iter().map(Arc::new).collect(),
            items: parsed.items,
            version,
            identity: Some(identity),
        })
    }
}

fn blob_location_snapshot(
    response: &Response,
    request_id: &str,
    expected_version: Option<u64>,
    expected_identity: Option<&str>,
    planned_identity: Option<&str>,
) -> Result<(u64, String)> {
    check_query_snapshot_response(expected_identity, response)?;
    check_planned_snapshot_response(planned_identity, response)?;
    let version = response
        .headers()
        .get(&VERSION_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|version| *version > 0)
        .ok_or_else(|| Error::Http {
            source: "blob_locations response has no valid x-lancedb-version".into(),
            request_id: request_id.into(),
            status_code: None,
        })?;
    if let Some(expected) = expected_version
        && expected != version
    {
        return Err(Error::Http {
            source: format!(
                "blob_locations resolved version {version}, expected pinned version {expected}"
            )
            .into(),
            request_id: request_id.into(),
            status_code: None,
        });
    }
    let identity = query_response_snapshot(response.headers())
        .1
        .ok_or_else(|| Error::NotSupported {
            message: "Blob locations require a snapshot identity; upgrade every serving node"
                .into(),
        })?;
    Ok((version, identity.to_owned()))
}

fn decode_inline_data(data_base64: &str, expected_size: u64) -> Result<Bytes> {
    use base64::Engine as _;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(data_base64)
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(data_base64))
        .map_err(|error| Error::InvalidInput {
            message: format!("blob_locations returned invalid inline base64: {error}"),
        })?;
    if bytes.len() as u64 != expected_size {
        return Err(Error::InvalidInput {
            message: format!(
                "blob_locations inline item decoded to {} bytes, expected {expected_size}",
                bytes.len()
            ),
        });
    }
    Ok(Bytes::from(bytes))
}

#[derive(Clone)]
enum PresignedBlobState {
    Presigned {
        source: Arc<BlobLocationSource>,
        base_offset: u64,
    },
    Inline {
        bytes: Bytes,
    },
    Proxy,
}

struct PresignedBlobRangeRequester<S: HttpSend> {
    context: BlobLocationsContext<S>,
    row_id: u64,
    logical_size: u64,
    threshold_bytes: u64,
    proxy: Arc<TableBlobRangeRequester<S>>,
    state: RwLock<PresignedBlobState>,
    refresh_lock: Mutex<()>,
}

impl<S: HttpSend> std::fmt::Debug for PresignedBlobRangeRequester<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PresignedBlobRangeRequester")
            .field("row_id", &self.row_id)
            .field("logical_size", &self.logical_size)
            .finish_non_exhaustive()
    }
}

impl<S: HttpSend> PresignedBlobRangeRequester<S> {
    fn new(
        context: BlobLocationsContext<S>,
        row_id: u64,
        logical_size: u64,
        threshold_bytes: u64,
        proxy: Arc<TableBlobRangeRequester<S>>,
        source: &Arc<BlobLocationSource>,
        base_offset: u64,
    ) -> Self {
        Self {
            context,
            row_id,
            logical_size,
            threshold_bytes,
            proxy,
            state: RwLock::new(PresignedBlobState::Presigned {
                source: source.clone(),
                base_offset,
            }),
            refresh_lock: Mutex::new(()),
        }
    }

    async fn refresh(
        &self,
        previous: &Arc<BlobLocationSource>,
        previous_offset: u64,
    ) -> Result<()> {
        let _guard = self.refresh_lock.lock().await;
        if !matches!(&*self.state.read().await,
            PresignedBlobState::Presigned { source, .. } if Arc::ptr_eq(source, previous))
        {
            return Ok(());
        }
        previous.retired.store(true, Ordering::Release);
        let resolved = match self
            .context
            .resolve_with_cache(
                &[self.row_id],
                false,
                Some((previous_offset, self.logical_size)),
            )
            .await
        {
            Ok(resolved) => resolved,
            Err(error) if is_blob_locations_unavailable(&error) => {
                // The resolver lost its PE plan. Keep this handle usable by
                // switching it to the proxy route instead of failing the read.
                *self.state.write().await = PresignedBlobState::Proxy;
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        let item =
            resolved
                .items
                .into_iter()
                .next()
                .flatten()
                .ok_or_else(|| Error::InvalidInput {
                    message: "presigned blob is no longer stored as a non-null value".into(),
                })?;
        let next = match item {
            BlobLocationItem::Presigned {
                source_index,
                offset,
                size,
            } => {
                if size != self.logical_size {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "presigned blob size changed from {} to {size} at the pinned version",
                            self.logical_size
                        ),
                    });
                }
                let source =
                    resolved
                        .sources
                        .get(source_index)
                        .ok_or_else(|| Error::InvalidInput {
                            message: format!(
                                "presigned blob refresh references source {source_index} of {}",
                                resolved.sources.len()
                            ),
                        })?;
                if offset != previous_offset {
                    return Err(Error::InvalidInput {
                        message: "presigned blob offset changed at the pinned version".into(),
                    });
                }
                PresignedBlobState::Presigned {
                    source: source.clone(),
                    base_offset: offset,
                }
            }
            BlobLocationItem::Inline { size, data_base64 } => {
                if size != self.logical_size {
                    return Err(Error::InvalidInput {
                        message: "inline blob size changed at the pinned version".into(),
                    });
                }
                PresignedBlobState::Inline {
                    bytes: decode_inline_data(&data_base64, size)?,
                }
            }
            BlobLocationItem::Proxy { size } => {
                if size != self.logical_size {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "proxied blob size changed from {} to {size} at the pinned version",
                            self.logical_size
                        ),
                    });
                }
                PresignedBlobState::Proxy
            }
        };
        *self.state.write().await = next;
        Ok(())
    }

    async fn direct_read(
        &self,
        url: &str,
        expires_at_unix_secs: Option<u64>,
        base_offset: u64,
        range: Range<u64>,
    ) -> std::result::Result<BlobRangeResponse, PresignedReadError> {
        let permit = self
            .context
            .client
            .blob_request_semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("blob request semaphore is never closed");
        let start = base_offset.checked_add(range.start).ok_or_else(|| {
            PresignedReadError::Failed(Error::InvalidInput {
                message: "presigned physical range start overflows u64".into(),
            })
        })?;
        let end = base_offset.checked_add(range.end).ok_or_else(|| {
            PresignedReadError::Failed(Error::InvalidInput {
                message: "presigned physical range end overflows u64".into(),
            })
        })?;
        let (request_id, response) = self
            .context
            .client
            .send_object_store(url, start..end, expires_at_unix_secs, self.row_id)
            .await?;
        if matches!(
            response.status(),
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
        ) {
            return Err(PresignedReadError::Expired);
        }
        if response.status() != StatusCode::PARTIAL_CONTENT {
            return Err(PresignedReadError::Failed(Error::Http {
                source: format!(
                    "expected HTTP 206 Partial Content, got {}",
                    response.status()
                )
                .into(),
                request_id,
                status_code: Some(response.status()),
            }));
        }
        validate_physical_content_range(&response, range.clone(), base_offset, self.logical_size)
            .map_err(|error| PresignedReadError::Failed(error.into()))?;
        let content_range = response
            .headers()
            .get(header::CONTENT_RANGE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("");
        log::debug!(
            "blob_direct row={} content_range={} logical_range={}..{}",
            self.row_id,
            content_range,
            range.start,
            range.end
        );
        Ok(BlobRangeResponse {
            request_id,
            response,
            _permit: Some(permit),
        })
    }

    async fn read_direct(
        &self,
        source: &BlobLocationSource,
        base_offset: u64,
        range: Range<u64>,
    ) -> std::result::Result<Bytes, PresignedReadError> {
        let len = range.end - range.start;
        if len <= DIRECT_RANGE_PART_SIZE as u64 {
            let response = self
                .direct_read(&source.url, source.expires_at_unix_secs, base_offset, range)
                .await?;
            return Ok(response.read_body(len).await?);
        }
        let len = usize::try_from(len).map_err(|_| Error::InvalidInput {
            message: "blob range length exceeds addressable memory".into(),
        })?;
        // Write each part into its own slice of the final buffer. The parts
        // can complete in any order without buffering a second copy of the blob.
        let mut output = Vec::new();
        output
            .try_reserve_exact(len)
            .map_err(|error| Error::Other {
                message: format!("cannot allocate blob range of {len} bytes: {error}"),
                source: None,
            })?;
        output.resize(len, 0);
        // Materialize the futures so their output slices retain one concrete
        // lifetime across the async trait call. Only the buffered set is polled.
        let parts: Vec<_> = output
            .chunks_mut(DIRECT_RANGE_PART_SIZE)
            .enumerate()
            .map(|(index, destination)| async move {
                let start = range.start + index as u64 * DIRECT_RANGE_PART_SIZE as u64;
                let part = start..start + destination.len() as u64;
                let response = self
                    .direct_read(&source.url, source.expires_at_unix_secs, base_offset, part)
                    .await?;
                response
                    .read_body_into(destination)
                    .await
                    .map_err(PresignedReadError::from)
            })
            .collect();
        // The shared semaphore also caps total requests across handles, and
        // each part holds its permit until the body has been consumed.
        futures::stream::iter(parts)
            .buffer_unordered(self.context.client.object_store_read_parallelism)
            .try_collect::<()>()
            .await?;
        Ok(Bytes::from(output))
    }
}

#[async_trait::async_trait]
impl<S: HttpSend> BlobRangeReader for PresignedBlobRangeRequester<S> {
    async fn read_blob_range(
        &self,
        range: Range<u64>,
        version: Option<u64>,
        size: u64,
    ) -> Result<Bytes> {
        if range.end - range.start < self.threshold_bytes {
            return self.proxy.read_blob_range(range, version, size).await;
        }
        let mut refreshed = false;
        loop {
            let state = self.state.read().await.clone();
            match state {
                PresignedBlobState::Proxy => {
                    return self.proxy.read_blob_range(range, version, size).await;
                }
                PresignedBlobState::Inline { bytes } => {
                    if range.end > bytes.len() as u64 {
                        return Err(Error::InvalidInput {
                            message: "inline blob range exceeds the resolved value".into(),
                        });
                    }
                    return Ok(bytes.slice(range.start as usize..range.end as usize));
                }
                PresignedBlobState::Presigned {
                    source,
                    base_offset,
                } => {
                    let expires = source.expires_at_unix_secs;
                    if !refreshed && source.needs_refresh() {
                        log::debug!(
                            "blob_direct refresh row={} reason=proactive expires_at={expires:?}",
                            self.row_id
                        );
                        self.refresh(&source, base_offset).await?;
                        refreshed = true;
                        continue;
                    }
                    match self.read_direct(&source, base_offset, range.clone()).await {
                        Ok(bytes) => return Ok(bytes),
                        Err(PresignedReadError::Expired) if !refreshed => {
                            log::debug!("blob_direct refresh row={} reason=reactive", self.row_id);
                            self.refresh(&source, base_offset).await?;
                            refreshed = true;
                        }
                        Err(PresignedReadError::Expired) => {
                            source.retired.store(true, Ordering::Release);
                            return Err(Error::InvalidInput {
                                message: "presigned blob URL expired after refresh".into(),
                            });
                        }
                        Err(PresignedReadError::Failed(error)) => return Err(error),
                    }
                }
            }
        }
    }
}

fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs())
}

impl<S: HttpSend> RemoteTable<S> {
    async fn reject_list_blob_path_if_known(&self, column: &str) -> Result<()> {
        // A dotted path needs client-side validation because the server may
        // report an internal type mismatch when the path crosses a list. Use
        // an already cached schema for top-level list fields as well.
        // Guarded readers must validate the producing identity on the server
        // before consulting any schema resolved from a later logical binding.
        if self.expected_query_snapshot.is_none()
            && (column.contains('.') || self.schema_cache.try_get().is_some())
        {
            let schema = self.schema().await?;
            crate::blob::reject_list_blob_column(schema.as_ref(), column)?;
        }
        Ok(())
    }

    async fn explain_list_blob_bad_request(&self, column: &str, error: Error) -> Error {
        if self.expected_query_snapshot.is_some() {
            return error;
        }
        let is_bad_request = match &error {
            Error::Http {
                status_code: Some(code),
                ..
            } => *code == StatusCode::BAD_REQUEST || *code == StatusCode::UNPROCESSABLE_ENTITY,
            _ => false,
        };
        if is_bad_request
            && let Ok(schema) = self.schema().await
            && let Err(list_error) = crate::blob::reject_list_blob_column(schema.as_ref(), column)
        {
            return list_error;
        }
        error
    }

    /// Blob columns are marked in field metadata, which `describe` returns. Reading
    /// them from the cached schema needs no route of its own and no version gate.
    pub(super) async fn blob_columns_impl(&self) -> Result<Vec<String>> {
        let schema = self.schema().await?;
        Ok(crate::blob::blob_column_names(schema.as_ref()))
    }

    pub(super) async fn fetch_blobs_impl(
        &self,
        column: &str,
        row_ids: &[u64],
    ) -> Result<LargeBinaryArray> {
        self.reject_list_blob_path_if_known(column).await?;
        // Empty requests do not require blob-route support.
        if row_ids.is_empty() {
            return Ok(LargeBinaryArray::from(Vec::<Option<&[u8]>>::new()));
        }
        if !self.server_version.support_blobs() {
            return Err(Error::NotSupported {
                message: "fetch_blobs is not supported by this LanceDB server.".into(),
            });
        }
        let mut read_snapshot = self.snapshot_read_state().await;
        let mut identity = self.expected_query_snapshot.clone();
        let mut allow_direct_fallback = true;
        if self.blob_locations_supported.load(Ordering::Relaxed) {
            match self
                .fetch_blobs_via_locations(column, row_ids, &mut read_snapshot, &mut identity)
                .await
            {
                Ok(Some(blobs)) => return Ok(blobs),
                Ok(None) => {
                    log::warn!(
                        "blob_locations is unavailable (503); falling back to the proxy whole-blob path for this batch"
                    );
                    allow_direct_fallback = false;
                }
                Err(error) => return Err(error),
            }
        }
        // A selection spanning requests must use one exact dataset version.
        // Resolve latest before the first chunk; a checked-out version is exact already.
        if row_ids.len() > MAX_FETCH_BLOBS_ROW_IDS && read_snapshot.version.is_none() {
            read_snapshot.version = Some(self.describe_read_snapshot(read_snapshot).await?.version);
        }
        let mut pending: Vec<&[u64]> = row_ids.chunks(MAX_FETCH_BLOBS_ROW_IDS).rev().collect();
        let mut blobs = BlobAccumulator::new(row_ids.len())?;
        while let Some(ids) = pending.pop() {
            match self
                .fetch_blobs_chunk(column, ids, read_snapshot, identity.as_deref(), &mut blobs)
                .await
            {
                Ok(()) => {}
                Err(error) if is_fetch_blobs_byte_limit_error(&error) => {
                    // A single-request call may turn into several requests after a
                    // byte-cap error. No bytes from the failed request were used.
                    if read_snapshot.version.is_none() {
                        read_snapshot.version =
                            Some(self.describe_read_snapshot(read_snapshot).await?.version);
                    }
                    if ids.len() == 1 {
                        // The whole-byte route cannot serve this blob. The Range route
                        // has no aggregate response limit and preserves null alignment.
                        let mut files = self
                            .fetch_blob_files_with_snapshot(
                                column,
                                ids,
                                read_snapshot,
                                allow_direct_fallback,
                                identity.clone(),
                            )
                            .await?;
                        let blob = match files.pop().unwrap() {
                            Some(file) => Some(file.read().await?),
                            None => None,
                        };
                        let blob = match blob {
                            Some(bytes) => LargeBinaryArray::new(
                                OffsetBuffer::new(vec![0, bytes.len() as i64].into()),
                                Buffer::from(bytes),
                                None,
                            ),
                            None => LargeBinaryArray::new_null(1),
                        };
                        blobs.append(&blob)?;
                    } else {
                        let mid = ids.len() / 2;
                        pending.push(&ids[mid..]);
                        pending.push(&ids[..mid]);
                    }
                }
                Err(error) => return Err(error),
            }
        }

        Ok(blobs.finish()?)
    }

    /// Resolve locations once per batch, read large presigned values directly,
    /// consume inline bytes in place, and proxy only the remaining rows.
    ///
    /// `Ok(None)` means the resolver returned 503 after possibly pinning a
    /// version and identity; the caller must reuse that pinned state on the
    /// proxy path and must not resolve again.
    async fn fetch_blobs_via_locations(
        &self,
        column: &str,
        row_ids: &[u64],
        read_snapshot: &mut ReadSnapshot,
        identity: &mut Option<String>,
    ) -> Result<Option<LargeBinaryArray>> {
        let mut pending: Vec<&[u64]> = row_ids.chunks(MAX_FETCH_BLOBS_ROW_IDS).rev().collect();
        let mut blobs = BlobAccumulator::new(row_ids.len())?;
        while let Some(ids) = pending.pop() {
            let context = self.blob_locations_context(
                column,
                read_snapshot.version,
                self.branch.clone(),
                None,
                identity.clone(),
                Some(read_snapshot.freshness),
            );
            let resolved = match context.resolve(ids, true).await {
                Ok(resolved) => resolved,
                Err(error) if is_blob_locations_unavailable(&error) => return Ok(None),
                Err(error) => return Err(error),
            };
            if read_snapshot.version.is_none() {
                read_snapshot.version = Some(resolved.version);
            }
            if read_snapshot.version != Some(resolved.version) {
                return Err(Error::Http {
                    source: format!(
                        "blob_locations resolved version {} but this read is pinned to {:?}",
                        resolved.version, read_snapshot.version
                    )
                    .into(),
                    request_id: "blob-locations".into(),
                    status_code: None,
                });
            }
            if identity.is_none() {
                *identity = resolved.identity.clone();
            }
            if !read_snapshot.freshness_state.pinned {
                read_snapshot
                    .freshness
                    .observe_version(&self.freshness, resolved.version);
            }
            let array = self
                .fetch_blobs_locations_batch(
                    column,
                    ids,
                    &resolved,
                    *read_snapshot,
                    identity.as_deref(),
                )
                .await?;
            blobs.append(&array)?;
        }
        Ok(Some(blobs.finish()?))
    }

    async fn fetch_blobs_locations_batch(
        &self,
        column: &str,
        row_ids: &[u64],
        resolved: &ResolvedBlobLocations,
        read_snapshot: ReadSnapshot,
        identity: Option<&str>,
    ) -> Result<LargeBinaryArray> {
        let mut slots = Vec::with_capacity(row_ids.len());
        let mut proxy_row_ids = Vec::new();
        let mut direct = Vec::new();
        for (index, item) in resolved.items.iter().enumerate() {
            match item {
                None => slots.push(BatchValue::Null),
                Some(BlobLocationItem::Inline { size, data_base64 }) => {
                    slots.push(BatchValue::Owned(decode_inline_data(data_base64, *size)?));
                }
                Some(BlobLocationItem::Presigned {
                    source_index,
                    offset,
                    size,
                }) if *size >= self.client.blob_presign_threshold_bytes => {
                    slots.push(BatchValue::Unresolved);
                    direct.push((index, *source_index, *offset, *size));
                }
                Some(_) => {
                    slots.push(BatchValue::Proxy(proxy_row_ids.len()));
                    proxy_row_ids.push(row_ids[index]);
                }
            }
        }

        let proxy_count = proxy_row_ids.len();
        let all_proxy = !row_ids.is_empty() && proxy_count == row_ids.len();
        let proxy_row_ids_ref = &proxy_row_ids;
        let proxy_fut = async move {
            if proxy_row_ids_ref.is_empty() {
                Ok(None)
            } else {
                self.fetch_blobs_proxy_array(
                    column,
                    proxy_row_ids_ref,
                    read_snapshot,
                    identity.map(str::to_owned),
                )
                .await
                .map(Some)
            }
        };
        let concurrency = self.client.blob_request_concurrency.max(1);
        let direct_fut = async move {
            let direct_futures = direct
                .into_iter()
                .map(|(index, source_index, offset, size)| {
                    let source = resolved.sources[source_index].clone();
                    let row_id = row_ids[index];
                    let identity = identity.map(str::to_owned);
                    async move {
                        let proxy = self.blob_range_requester_with_identity(
                            column,
                            row_id,
                            &read_snapshot,
                            identity.as_deref(),
                        );
                        let context = self.blob_locations_context(
                            column,
                            Some(resolved.version),
                            self.branch.clone(),
                            None,
                            identity,
                            None,
                        );
                        let requester = Arc::new(PresignedBlobRangeRequester::new(
                            context,
                            row_id,
                            size,
                            self.client.blob_presign_threshold_bytes,
                            proxy,
                            &source,
                            offset,
                        ));
                        let bytes = requester
                            .read_blob_range(0..size, Some(resolved.version), size)
                            .await?;
                        Ok::<_, Error>((index, bytes))
                    }
                });
            futures::stream::iter(direct_futures)
                .buffer_unordered(concurrency)
                .try_collect::<Vec<_>>()
                .await
        };
        let (proxy_array, direct_values) = tokio::try_join!(proxy_fut, direct_fut)?;
        for (index, bytes) in direct_values {
            slots[index] = BatchValue::Owned(bytes);
        }

        finish_mixed_batch(
            slots,
            proxy_array,
            proxy_count,
            all_proxy,
            |index| Error::Http {
                source: format!("blob_locations left row {index} without a value").into(),
                request_id: "blob-locations".into(),
                status_code: None,
            },
            "blob batch length exceeds addressable memory",
        )
    }

    async fn fetch_blobs_proxy_array(
        &self,
        column: &str,
        row_ids: &[u64],
        read_snapshot: ReadSnapshot,
        identity: Option<String>,
    ) -> Result<LargeBinaryArray> {
        let mut pending: Vec<&[u64]> = vec![row_ids];
        let mut parts = Vec::new();
        while let Some(ids) = pending.pop() {
            match self
                .fetch_blobs_array(column, ids, read_snapshot, identity.clone())
                .await
            {
                Ok(array) => parts.push(array),
                Err(error) if is_fetch_blobs_byte_limit_error(&error) && ids.len() > 1 => {
                    let mid = ids.len() / 2;
                    pending.push(&ids[mid..]);
                    pending.push(&ids[..mid]);
                }
                Err(error) if is_fetch_blobs_byte_limit_error(&error) => {
                    let mut files = self
                        .fetch_blob_files_with_snapshot(
                            column,
                            ids,
                            read_snapshot,
                            false,
                            identity.clone(),
                        )
                        .await?;
                    let blob = match files.pop().unwrap() {
                        Some(file) => Some(file.read().await?),
                        None => None,
                    };
                    parts.push(match blob {
                        Some(bytes) => LargeBinaryArray::new(
                            OffsetBuffer::new(vec![0, bytes.len() as i64].into()),
                            Buffer::from(bytes),
                            None,
                        ),
                        None => LargeBinaryArray::new_null(1),
                    });
                }
                Err(error) => return Err(error),
            }
        }
        let mut blobs = BlobAccumulator::new(row_ids.len())?;
        for part in parts {
            blobs.append(&part)?;
        }
        Ok(blobs.finish()?)
    }

    async fn fetch_blobs_array(
        &self,
        column: &str,
        row_ids: &[u64],
        read_snapshot: ReadSnapshot,
        identity: Option<String>,
    ) -> Result<LargeBinaryArray> {
        let mut blobs = BlobAccumulator::new(row_ids.len())?;
        self.fetch_blobs_chunk(
            column,
            row_ids,
            read_snapshot,
            identity.as_deref(),
            &mut blobs,
        )
        .await?;
        Ok(blobs.finish()?)
    }

    async fn fetch_blobs_chunk(
        &self,
        column: &str,
        row_ids: &[u64],
        read_snapshot: ReadSnapshot,
        identity: Option<&str>,
        blobs: &mut BlobAccumulator,
    ) -> Result<()> {
        let permit = self
            .client
            .blob_request_semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("blob request semaphore is never closed");
        let mut body = serde_json::json!({
            "version": read_snapshot.version,
            "column": column,
            "row_ids": row_ids,
        });
        self.apply_branch_body(&mut body);

        let request = self
            .client
            .post(&format!("/v1/table/{}/fetch_blobs/", self.identifier))
            .json(&body);
        let expected_identity = identity.or(self.expected_query_snapshot.as_deref());
        let request = if let Some(identity) = expected_identity {
            request.header(QUERY_SNAPSHOT_HEADER, identity)
        } else {
            request
        };
        let (request_id, response) = self
            .send_with_freshness(request, true, read_snapshot.freshness)
            .await?;
        if response.status().is_success() {
            check_query_snapshot_response(expected_identity, &response)?;
        }
        let mut stream = match self.read_arrow_response(&request_id, response).await {
            Ok(stream) => stream,
            Err(error) => {
                drop(permit);
                return Err(self.explain_list_blob_bad_request(column, error).await);
            }
        };

        let mut rows = 0;
        while let Some(batch) = stream.try_next().await? {
            let blob_column = batch.column_by_name(column).ok_or_else(|| Error::Http {
                source: format!("fetch_blobs response is missing the '{column}' column").into(),
                request_id: request_id.clone(),
                status_code: None,
            })?;
            // The server returns LargeBinary today. Accept the other binary types so a
            // server that switches encodings does not break older clients.
            if !matches!(
                blob_column.data_type(),
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView
            ) {
                return Err(Error::Http {
                    source: format!(
                        "fetch_blobs response column has type {}, expected Binary, LargeBinary, or BinaryView",
                        blob_column.data_type()
                    )
                    .into(),
                    request_id: request_id.clone(),
                    status_code: None,
                });
            }
            let array = arrow::compute::cast(blob_column, &DataType::LargeBinary)?;
            let array = array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .expect("casting to LargeBinary returns LargeBinary");
            rows += array.len();
            blobs.append(array)?;
        }
        if rows != row_ids.len() {
            return Err(Error::Http {
                source: format!(
                    "fetch_blobs returned {} rows for {} row ids",
                    rows,
                    row_ids.len()
                )
                .into(),
                request_id,
                status_code: None,
            });
        }
        Ok(())
    }

    /// Materialize ranges using the protocol advertised by a successful describe.
    pub(super) async fn fetch_blob_ranges_impl(
        &self,
        column: &str,
        requests: &[BlobRangeRequest],
    ) -> Result<LargeBinaryArray> {
        if requests.is_empty() {
            return Ok(LargeBinaryArray::from(Vec::<Option<&[u8]>>::new()));
        }
        for request in requests {
            request
                .offset
                .checked_add(request.length)
                .ok_or_else(|| Error::InvalidInput {
                    message: "blob range offset + length overflows u64".into(),
                })?;
        }
        self.reject_list_blob_path_if_known(column).await?;
        if !self.blob_ranges_supported.load(Ordering::Relaxed) {
            return self.fetch_blob_ranges_legacy(column, requests).await;
        }
        let snapshot = self.snapshot_read_state().await;
        let mut identity = self.expected_query_snapshot.clone();
        if self.blob_locations_supported.load(Ordering::Relaxed)
            && requests
                .iter()
                .any(|request| request.length >= self.client.blob_presign_threshold_bytes)
        {
            let mut pinned = snapshot;
            match self
                .resolve_blob_range_locations(column, requests, &mut pinned, &mut identity)
                .await
            {
                Ok(Some(locations)) => {
                    return self
                        .fetch_blob_ranges_mixed(column, requests, pinned, identity, locations)
                        .await;
                }
                Ok(None) => {
                    // The QN advertised direct locations, but a PE lost the
                    // plan after describe. Reuse any version/identity pinned by
                    // earlier resolver partitions and retry this operation on
                    // the proxy path, exactly once.
                    log::warn!(
                        "blob_locations is unavailable (503); falling back to the proxy range path for this batch"
                    );
                    return self
                        .fetch_blob_ranges_proxy(column, requests, pinned, identity)
                        .await;
                }
                Err(error) => return Err(error),
            }
        }
        self.fetch_blob_ranges_proxy(column, requests, snapshot, identity)
            .await
    }

    /// Resolve the rows that carry at least one individually large range.
    ///
    /// Only these rows need locations; small-only batches never reach this
    /// method, so they keep their existing proxy round trips.
    async fn resolve_blob_range_locations(
        &self,
        column: &str,
        requests: &[BlobRangeRequest],
        snapshot: &mut ReadSnapshot,
        identity: &mut Option<String>,
    ) -> Result<Option<HashMap<u64, BlobRangeLocation>>> {
        let mut row_ids = requests
            .iter()
            .filter(|request| request.length >= self.client.blob_presign_threshold_bytes)
            .map(|request| request.row_id)
            .collect::<Vec<_>>();
        row_ids.sort_unstable();
        row_ids.dedup();
        let mut locations = HashMap::with_capacity(row_ids.len());
        let mut chunks = row_ids.chunks(MAX_FETCH_BLOBS_ROW_IDS);
        let Some(first_chunk) = chunks.next() else {
            return Ok(Some(locations));
        };
        let context = self.blob_locations_context(
            column,
            snapshot.version,
            self.branch.clone(),
            None,
            identity.clone(),
            Some(snapshot.freshness),
        );
        let resolved = match context.resolve(first_chunk, false).await {
            Ok(resolved) => resolved,
            Err(error) if is_blob_locations_unavailable(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        if snapshot.version.is_none() {
            snapshot.version = Some(resolved.version);
        }
        if snapshot.version != Some(resolved.version) {
            return Err(Error::Http {
                source: format!(
                    "blob_locations resolved version {} but this read is pinned to {:?}",
                    resolved.version, snapshot.version
                )
                .into(),
                request_id: "blob-locations".into(),
                status_code: None,
            });
        }
        if identity.is_none() {
            *identity = resolved.identity.clone();
        }
        if !snapshot.freshness_state.pinned {
            snapshot
                .freshness
                .observe_version(&self.freshness, resolved.version);
        }
        insert_blob_range_locations(&mut locations, first_chunk, &resolved)?;

        let remaining: Vec<&[u64]> = chunks.collect();
        if !remaining.is_empty() {
            let remaining = &remaining;
            let pinned_snapshot = *snapshot;
            let pinned_identity = identity.clone();
            let concurrency = self.client.blob_request_concurrency.max(1);
            let mut stream = futures::stream::iter((0..remaining.len()).map(|i| {
                let chunk = remaining[i];
                let chunk_identity = pinned_identity.clone();
                async move {
                    let context = self.blob_locations_context(
                        column,
                        pinned_snapshot.version,
                        self.branch.clone(),
                        None,
                        chunk_identity,
                        Some(pinned_snapshot.freshness),
                    );
                    let resolved = context.resolve(chunk, false).await?;
                    Ok::<_, Error>((chunk, resolved))
                }
            }))
            .buffer_unordered(concurrency);
            while let Some(result) = stream.next().await {
                let (chunk, resolved) = match result {
                    Ok(resolved) => resolved,
                    Err(error) if is_blob_locations_unavailable(&error) => return Ok(None),
                    Err(error) => return Err(error),
                };
                if snapshot.version != Some(resolved.version) {
                    return Err(Error::Http {
                        source: format!(
                            "blob_locations resolved version {} but this read is pinned to {:?}",
                            resolved.version, snapshot.version
                        )
                        .into(),
                        request_id: "blob-locations".into(),
                        status_code: None,
                    });
                }
                insert_blob_range_locations(&mut locations, chunk, &resolved)?;
            }
        }
        Ok(Some(locations))
    }

    async fn fetch_blob_ranges_mixed(
        &self,
        column: &str,
        requests: &[BlobRangeRequest],
        snapshot: ReadSnapshot,
        identity: Option<String>,
        locations: HashMap<u64, BlobRangeLocation>,
    ) -> Result<LargeBinaryArray> {
        let threshold = self.client.blob_presign_threshold_bytes;
        let mut slots = Vec::with_capacity(requests.len());
        let mut proxy_requests = Vec::new();
        let mut direct = Vec::new();
        for (index, request) in requests.iter().enumerate() {
            if request.length < threshold {
                slots.push(BatchValue::Proxy(proxy_requests.len()));
                proxy_requests.push(*request);
                continue;
            }
            match locations.get(&request.row_id) {
                Some(BlobRangeLocation::Null) => slots.push(BatchValue::Null),
                Some(BlobRangeLocation::Proxy) => {
                    slots.push(BatchValue::Proxy(proxy_requests.len()));
                    proxy_requests.push(*request);
                }
                Some(BlobRangeLocation::Presigned {
                    source,
                    offset,
                    size,
                }) => {
                    let end = request.offset.checked_add(request.length).ok_or_else(|| {
                        Error::InvalidInput {
                            message: "blob range offset + length overflows u64".into(),
                        }
                    })?;
                    if end > *size {
                        return Err(Error::InvalidInput {
                            message: format!(
                                "blob range end {end} exceeds blob size {size} for row {}",
                                request.row_id
                            ),
                        });
                    }
                    if request.length == 0 {
                        slots.push(BatchValue::Owned(Bytes::new()));
                    } else {
                        slots.push(BatchValue::Unresolved);
                        direct.push((index, *request, source.clone(), *offset, *size));
                    }
                }
                None => {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "blob range row {} was not resolved for a large range",
                            request.row_id
                        ),
                    });
                }
            }
        }

        let proxy_count = proxy_requests.len();
        let all_proxy = !requests.is_empty() && proxy_count == requests.len();
        let identity_ref = identity.as_deref();
        let proxy_requests_ref = &proxy_requests;
        let proxy_fut = async move {
            if proxy_requests_ref.is_empty() {
                Ok(None)
            } else {
                self.fetch_blob_ranges_proxy(
                    column,
                    proxy_requests_ref,
                    snapshot,
                    identity_ref.map(str::to_owned),
                )
                .await
                .map(Some)
            }
        };
        let concurrency = self.client.blob_request_concurrency.max(1);
        let direct_fut = async move {
            let direct_futures =
                direct
                    .into_iter()
                    .map(|(index, request, source, offset, size)| {
                        let proxy = self.blob_range_requester_with_identity(
                            column,
                            request.row_id,
                            &snapshot,
                            identity_ref,
                        );
                        let context = self.blob_locations_context(
                            column,
                            snapshot.version,
                            self.branch.clone(),
                            None,
                            identity_ref.map(str::to_owned),
                            None,
                        );
                        async move {
                            let requester = PresignedBlobRangeRequester::new(
                                context,
                                request.row_id,
                                size,
                                threshold,
                                proxy,
                                &source,
                                offset,
                            );
                            let bytes = requester
                                .read_blob_range(
                                    request.offset..request.offset + request.length,
                                    snapshot.version,
                                    size,
                                )
                                .await?;
                            Ok::<_, Error>((index, bytes))
                        }
                    });
            futures::stream::iter(direct_futures)
                .buffer_unordered(concurrency)
                .try_collect::<Vec<_>>()
                .await
        };
        let (proxy_array, direct_values) = tokio::try_join!(proxy_fut, direct_fut)?;
        for (index, bytes) in direct_values {
            slots[index] = BatchValue::Owned(bytes);
        }

        finish_mixed_batch(
            slots,
            proxy_array,
            proxy_count,
            all_proxy,
            |index| Error::Http {
                source: format!("blob range {index} has no resolved value").into(),
                request_id: "blob-locations".into(),
                status_code: None,
            },
            "blob range batch length exceeds addressable memory",
        )
    }

    async fn fetch_blob_ranges_proxy(
        &self,
        column: &str,
        requests: &[BlobRangeRequest],
        mut snapshot: ReadSnapshot,
        mut identity: Option<String>,
    ) -> Result<LargeBinaryArray> {
        let mut blobs = BlobAccumulator::new(requests.len())?;
        if requests.is_empty() {
            return Ok(blobs.finish()?);
        }
        let mut index = 0;
        let mut consumed = 0;
        let mut ranges = Vec::new();
        ranges
            .try_reserve_exact(MAX_FETCH_BLOBS_ROW_IDS)
            .map_err(|error| Error::InvalidInput {
                message: format!("cannot allocate blob range requests: {error}"),
            })?;
        while index < requests.len() {
            ranges.clear();
            let continuation = consumed != 0;
            let mut budget = MAX_FETCH_BLOB_RANGE_BYTES;
            while index < requests.len() && ranges.len() < MAX_FETCH_BLOBS_ROW_IDS {
                let request = requests[index];
                let remaining = request.length - consumed;
                if budget == 0 && remaining != 0 {
                    break;
                }
                let length = remaining.min(budget);
                // The full range was checked above; all subranges fit within it.
                ranges.push(BlobRangeRequest::new(
                    request.row_id,
                    request.offset + consumed,
                    length,
                ));
                consumed += length;
                budget -= length;
                if consumed == request.length {
                    index += 1;
                    consumed = 0;
                } else {
                    break;
                }
            }
            let array = self
                .fetch_blob_ranges_chunk(column, &ranges, &mut snapshot, &mut identity)
                .await?;
            // A null has no bytes to partition. Avoid sending arbitrarily many
            // empty fragments for a null with a very large requested length.
            if consumed != 0 && array.is_null(array.len() - 1) {
                index += 1;
                consumed = 0;
            }
            if continuation {
                blobs.append_continuation(&array)?;
            } else {
                blobs.append(&array)?;
            }
        }
        Ok(blobs.finish()?)
    }

    async fn fetch_blob_ranges_legacy(
        &self,
        column: &str,
        requests: &[BlobRangeRequest],
    ) -> Result<LargeBinaryArray> {
        let row_ids = requests
            .iter()
            .map(|request| request.row_id)
            .collect::<Vec<_>>();
        let files = self
            .fetch_blob_files_with_route(
                column,
                &row_ids,
                false,
                None,
                self.expected_query_snapshot.clone(),
            )
            .await?;
        let concurrency = self.client.blob_request_concurrency.max(1);
        let mut values: Vec<Option<Bytes>> = vec![None; requests.len()];
        let read_results = futures::stream::iter(
            files
                .into_iter()
                .zip(requests.iter().copied())
                .enumerate()
                .filter_map(|(index, (file, request))| {
                    file.map(|file| async move {
                        // Overflow was checked before selecting either protocol.
                        let bytes = file
                            .read_range(request.offset..request.offset + request.length)
                            .await?;
                        Ok::<_, Error>((index, bytes))
                    })
                }),
        )
        .buffer_unordered(concurrency)
        .try_collect::<Vec<_>>()
        .await?;
        for (index, bytes) in read_results {
            values[index] = Some(bytes);
        }
        let total_bytes = values
            .iter()
            .flatten()
            .map(Bytes::len)
            .try_fold(0usize, |total, length| total.checked_add(length))
            .ok_or_else(|| Error::InvalidInput {
                message: "blob range batch length exceeds addressable memory".into(),
            })?;
        let mut builder = LargeBinaryBuilder::with_capacity(requests.len(), total_bytes);
        for value in values {
            match value {
                Some(bytes) => builder.append_value(bytes),
                None => builder.append_null(),
            }
        }
        Ok(builder.finish())
    }

    async fn fetch_blob_ranges_chunk(
        &self,
        column: &str,
        ranges: &[BlobRangeRequest],
        snapshot: &mut ReadSnapshot,
        identity: &mut Option<String>,
    ) -> Result<LargeBinaryArray> {
        let _permit = self
            .client
            .blob_request_semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("blob request semaphore is never closed");
        let body = serde_json::json!({
            "column": column,
            "version": snapshot.version,
            "branch": self.branch,
            "ranges": ranges,
        });
        let request = self
            .client
            .post(&format!("/v1/table/{}/fetch_blob_ranges/", self.identifier))
            .json(&body);
        let request = if let Some(expected) = identity.as_deref() {
            request.header(super::QUERY_SNAPSHOT_HEADER, expected)
        } else {
            request
        };
        let (request_id, response) = self
            .send_with_freshness(request, false, snapshot.freshness)
            .await?;
        // The range operation defines 400 as invalid input. Let the established
        // checker decode structured/plain server errors before normalizing it.
        let response = self
            .check_table_response(&request_id, response)
            .await
            .map_err(|error| {
                if let Error::Http {
                    source,
                    request_id,
                    status_code: Some(StatusCode::BAD_REQUEST),
                } = error
                {
                    Error::InvalidInput {
                        message: format!("fetch_blob_ranges (request {request_id}): {source}"),
                    }
                } else {
                    error
                }
            })?;
        let invalid = |message: String| Error::Http {
            source: format!("fetch_blob_ranges: {message}").into(),
            request_id: request_id.clone(),
            status_code: None,
        };
        let version = response.headers().get(&VERSION_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|version| *version != 0)
            .ok_or_else(|| invalid("missing or invalid x-lancedb-version; a server supporting the batched range endpoint is required".into()))?;
        if snapshot.version.is_some_and(|expected| expected != version) {
            return Err(invalid(format!(
                "response version {version} differs from requested version {:?}",
                snapshot.version
            )));
        }
        // Do not decode or accept any payload before establishing/verifying the
        // identity. A later partition can never replace the original expectation.
        check_query_snapshot_response(identity.as_deref(), &response)?;
        check_planned_snapshot_response(self.planned_query_snapshot.as_deref(), &response)?;
        if identity.is_none() {
            let actual = response.headers().get(super::QUERY_SNAPSHOT_HEADER)
                .and_then(|value| value.to_str().ok())
                .filter(|value| valid_query_snapshot_identity(value))
                .ok_or_else(|| Error::NotSupported {
                    message: "Batched Blob ranges require a snapshot identity; upgrade every serving node".into(),
                })?;
            *identity = Some(actual.to_owned());
        }
        snapshot.version = Some(version);
        // This endpoint's contract is stream framing. Keep the bounded, fallible
        // IPC path from #4979 instead of buffering an Arrow file response.
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("");
        if !content_type
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .eq_ignore_ascii_case(crate::remote::ARROW_STREAM_CONTENT_TYPE)
        {
            return Err(invalid(format!(
                "expected Arrow IPC stream, got '{content_type}'"
            )));
        }
        let mut stream = super::ipc_stream::read_ipc_stream(
            response.bytes_stream(),
            request_id.clone(),
            Some(version),
        )
        .await?;
        let schema = stream.schema();
        if !matches!(
            schema
                .field_with_name("value")
                .map(|field| field.data_type()),
            Ok(DataType::LargeBinary)
        ) {
            return Err(invalid(
                "response requires a LargeBinary column named 'value'".into(),
            ));
        }
        let mut blobs = BlobAccumulator::new(ranges.len())?;
        let mut rows = 0usize;
        let mut bytes = 0u64;
        while let Some(batch) = stream.try_next().await? {
            let array = batch
                .column_by_name("value")
                .and_then(|column| column.as_any().downcast_ref::<LargeBinaryArray>())
                .ok_or_else(|| {
                    invalid("response requires a LargeBinary column named 'value'".into())
                })?;
            let end = rows
                .checked_add(array.len())
                .filter(|end| *end <= ranges.len())
                .ok_or_else(|| invalid("response has more rows than requested".into()))?;
            let offsets = array.value_offsets();
            bytes = bytes
                .checked_add((offsets[array.len()] - offsets[0]) as u64)
                .filter(|bytes| *bytes <= MAX_FETCH_BLOB_RANGE_BYTES)
                .ok_or_else(|| invalid("response exceeds 64 MiB of range bytes".into()))?;
            for (i, range) in ranges[rows..end].iter().enumerate() {
                if array.is_valid(i) && array.value_length(i) as u64 != range.length {
                    return Err(invalid(format!(
                        "row {} returned {} bytes for requested length {}",
                        rows + i,
                        array.value_length(i),
                        range.length
                    )));
                }
            }
            blobs.append(array)?;
            rows = end;
        }
        if rows != ranges.len() {
            return Err(invalid(format!(
                "returned {rows} rows for {} ranges",
                ranges.len()
            )));
        }
        Ok(blobs.finish()?)
    }

    /// Open seekable handles for `row_ids`.
    ///
    /// Resolve sizes in bounded batches at one snapshot. Presigning needs the
    /// descriptor's storage kind, while proxy handles need only a length.
    pub(super) async fn fetch_blob_files_impl(
        &self,
        column: &str,
        row_ids: &[u64],
    ) -> Result<Vec<Option<BlobFile>>> {
        self.fetch_blob_files_with_route(
            column,
            row_ids,
            true,
            None,
            self.expected_query_snapshot.clone(),
        )
        .await
    }

    pub(super) async fn take_blob_files_impl(
        &self,
        column: &str,
        offsets: &[u64],
    ) -> Result<Vec<Option<BlobFile>>> {
        if offsets.is_empty() {
            return Ok(Vec::new());
        }
        let mut snapshot = BlobFileSnapshot {
            read: self.snapshot_read_state().await,
            identity: self.expected_query_snapshot.clone(),
            require_version_echo: true,
        };
        let mut unique_offsets = offsets.to_vec();
        unique_offsets.sort_unstable();
        unique_offsets.dedup();

        let mut rows = HashMap::with_capacity(unique_offsets.len());
        let mut chunks = unique_offsets.chunks(MAX_FETCH_BLOBS_ROW_IDS);
        if let Some(first_chunk) = chunks.next() {
            rows.extend(
                self.take_offset_blob_descriptor_chunk(column, first_chunk, &mut snapshot)
                    .await?,
            );
            let remaining: Vec<&[u64]> = chunks.collect();
            if !remaining.is_empty() {
                let remaining = &remaining;
                let pinned = snapshot.clone();
                let concurrency = self.client.blob_request_concurrency.max(1);
                let mut stream = futures::stream::iter((0..remaining.len()).map(|i| {
                    let chunk = remaining[i];
                    let mut chunk_snapshot = pinned.clone();
                    async move {
                        self.take_offset_blob_descriptor_chunk(column, chunk, &mut chunk_snapshot)
                            .await
                    }
                }))
                .buffer_unordered(concurrency);
                while let Some(chunk_rows) = stream.try_next().await? {
                    rows.extend(chunk_rows);
                }
            }
        }
        // Validate the entire selection before resolving locations or probing sizes.
        let row_ids = offsets
            .iter()
            .map(|offset| {
                rows.get(offset)
                    .map(|&(row_id, _)| row_id)
                    .ok_or_else(|| Error::InvalidInput {
                        message: format!(
                            "row offset {offset} is out of range in the selected snapshot"
                        ),
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        let sizes = rows.into_values().collect::<HashMap<_, _>>();
        if sizes.len() != unique_offsets.len() {
            return Err(Error::InvalidInput {
                message: "blob descriptor take returned the same row ID for different offsets"
                    .into(),
            });
        }
        let use_locations = self.blob_locations_supported.load(Ordering::Relaxed);
        self.open_blob_files_from_sizes(column, &row_ids, sizes, snapshot, use_locations)
            .await
    }

    async fn take_offset_blob_descriptor_chunk(
        &self,
        column: &str,
        offsets: &[u64],
        snapshot: &mut BlobFileSnapshot,
    ) -> Result<HashMap<u64, (u64, DescriptorSize)>> {
        let query = AnyQuery::Query(QueryRequest {
            filter: Some(QueryFilter::Datafusion(
                col(ROW_OFFSET).in_list(offsets.iter().copied().map(lit).collect(), false),
            )),
            select: Select::columns(&[column, ROW_OFFSET]),
            with_row_id: true,
            // Let the server reject row-addressed reads on Realtime/MemWAL tables.
            use_rte: None,
            ..Default::default()
        });
        let _permit = self
            .client
            .blob_request_semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("blob request semaphore is never closed");
        let (request_id, response) = self
            .send_blob_descriptor_query(&query, snapshot.read, snapshot.identity.as_deref())
            .await?;
        if response.status().is_success() {
            snapshot.pin_query(&response, &request_id, "take_blob_files")?;
        }
        let mut stream = self.read_arrow_response(&request_id, response).await?;
        let invalid_response = |message: String| Error::Http {
            source: message.into(),
            request_id: request_id.clone(),
            status_code: None,
        };
        let mut rows = HashMap::with_capacity(offsets.len());
        while let Some(batch) = stream.try_next().await? {
            let index_column = |name| {
                batch
                    .column_by_name(name)
                    .and_then(|array| array.as_any().downcast_ref::<UInt64Array>())
                    .ok_or_else(|| {
                        invalid_response(format!("blob descriptor take is missing UInt64 '{name}'"))
                    })
            };
            let taken_offsets = index_column(ROW_OFFSET)?;
            let taken_row_ids = index_column(ROW_ID)?;
            let (descriptors, parents) = offset_blob_descriptors(&batch, column)?;
            for (index, (offset, row_id)) in
                taken_offsets.iter().zip(taken_row_ids.iter()).enumerate()
            {
                let (Some(offset), Some(row_id)) = (offset, row_id) else {
                    return Err(invalid_response(
                        "blob descriptor take returned a null row offset or row ID".into(),
                    ));
                };
                let size = if parents.iter().any(|parent| parent.is_null(index)) {
                    DescriptorSize::Null
                } else {
                    descriptors.size(index)?
                };
                if offsets.binary_search(&offset).is_err()
                    || rows.insert(offset, (row_id, size)).is_some()
                {
                    return Err(invalid_response(format!(
                        "blob descriptor take returned unexpected or duplicate row offset {offset}"
                    )));
                }
            }
        }
        Ok(rows)
    }

    async fn fetch_blob_files_with_route(
        &self,
        column: &str,
        row_ids: &[u64],
        allow_locations: bool,
        read_snapshot: Option<ReadSnapshot>,
        identity: Option<String>,
    ) -> Result<Vec<Option<BlobFile>>> {
        self.reject_list_blob_path_if_known(column).await?;
        // Empty requests do not require blob-route support.
        if row_ids.is_empty() {
            return Ok(Vec::new());
        }
        self.ensure_blob_files_supported()?;

        let mut snapshot = BlobFileSnapshot {
            read: match read_snapshot {
                Some(read) => read,
                None => self.snapshot_read_state().await,
            },
            identity: identity.or_else(|| self.expected_query_snapshot.clone()),
            require_version_echo: false,
        };
        let presign = allow_locations && self.blob_locations_supported.load(Ordering::Relaxed);
        // Only ordinary file opens can skip the descriptor query. Direct
        // reads need storage kinds, and legacy range reads keep their protocol.
        let metadata_only = allow_locations
            && !presign
            && read_snapshot.is_none()
            && self
                .blob_metadata_retry_at
                .lock()
                .unwrap()
                .is_none_or(|retry_at| tokio::time::Instant::now() >= retry_at);
        let sizes = match self
            .fetch_blob_sizes(column, row_ids, &mut snapshot, metadata_only)
            .await
        {
            Ok(sizes) => sizes,
            Err(error) => return Err(self.explain_list_blob_bad_request(column, error).await),
        };
        self.open_blob_files_from_sizes(column, row_ids, sizes, snapshot, presign)
            .await
    }

    async fn open_blob_files_from_sizes(
        &self,
        column: &str,
        row_ids: &[u64],
        sizes: HashMap<u64, DescriptorSize>,
        mut snapshot: BlobFileSnapshot,
        use_locations: bool,
    ) -> Result<Vec<Option<BlobFile>>> {
        let direct_candidates = if use_locations {
            let mut candidates = sizes
                .iter()
                .filter_map(|(row_id, size)| match size {
                    DescriptorSize::Known { kind, size }
                        if *size >= self.client.blob_presign_threshold_bytes
                            && is_direct_blob_kind(*kind) =>
                    {
                        Some(*row_id)
                    }
                    _ => None,
                })
                .collect::<Vec<_>>();
            candidates.sort_unstable();
            candidates
        } else {
            Vec::new()
        };
        let resolved_handles = if direct_candidates.is_empty() {
            HashMap::new()
        } else {
            match self
                .resolve_blob_file_candidates(column, &direct_candidates, &mut snapshot)
                .await
            {
                Ok(Some(handles)) => handles,
                Ok(None) => {
                    log::warn!(
                        "blob_locations is unavailable (503); keeping this handle batch on the proxy path"
                    );
                    HashMap::new()
                }
                Err(error) => return Err(self.explain_list_blob_bad_request(column, error).await),
            }
        };

        let version = snapshot.read.version;
        let mut files = Vec::with_capacity(row_ids.len());
        let mut probe_indices = Vec::new();
        let mut probe_requesters = Vec::new();
        for (index, row_id) in row_ids.iter().enumerate() {
            if let Some(handle) = resolved_handles.get(row_id) {
                if let DescriptorSize::Known { size, .. } = sizes[row_id]
                    && size != handle.size
                {
                    return Err(Error::Http {
                        source: format!(
                            "blob_locations resolved row {row_id} as {} bytes, descriptor says {size}",
                            handle.size
                        )
                        .into(),
                        request_id: "blob-locations".into(),
                        status_code: None,
                    });
                }
                files.push(handle.requester.clone().map(|requester| {
                    RemoteBlobFile::new_with_concurrency(
                        requester,
                        handle.size,
                        version,
                        self.client.blob_request_concurrency,
                    )
                    .into()
                }));
                continue;
            }
            match sizes[row_id] {
                DescriptorSize::Null => files.push(None),
                DescriptorSize::Known { size, .. } | DescriptorSize::Proxy(size) => {
                    let requester = self.blob_file_range_requester(column, *row_id, &snapshot);
                    files.push(Some(
                        RemoteBlobFile::new_with_concurrency(
                            requester,
                            size,
                            version,
                            self.client.blob_request_concurrency,
                        )
                        .into(),
                    ));
                }
                DescriptorSize::Unresolved => {
                    files.push(None);
                    probe_indices.push(index);
                    probe_requesters
                        .push(self.blob_file_range_requester(column, *row_id, &snapshot));
                }
            }
        }
        let metadata_version = version.filter(|_| snapshot.require_version_echo);
        let probed = match probe_blob_files(
            probe_requesters,
            metadata_version,
            self.client.blob_request_concurrency,
        )
        .await
        {
            Ok(files) => files,
            Err(error) => return Err(self.explain_list_blob_bad_request(column, error).await),
        };
        for (index, file) in probe_indices.into_iter().zip(probed) {
            files[index] = file;
        }
        Ok(files)
    }

    /// Resolve direct handles for descriptor rows whose logical size warrants
    /// presigning. Each item must agree with the descriptor size.
    async fn resolve_blob_file_candidates(
        &self,
        column: &str,
        candidate_row_ids: &[u64],
        snapshot: &mut BlobFileSnapshot,
    ) -> Result<Option<HashMap<u64, ResolvedBlobHandle>>> {
        let mut handles = HashMap::with_capacity(candidate_row_ids.len());
        let mut chunks = candidate_row_ids.chunks(MAX_FETCH_BLOBS_ROW_IDS);
        let Some(first_chunk) = chunks.next() else {
            return Ok(Some(handles));
        };
        let context = self.blob_locations_context(
            column,
            snapshot.read.version,
            self.branch.clone(),
            None,
            snapshot.identity.clone(),
            Some(snapshot.read.freshness),
        );
        let resolved = match context.resolve(first_chunk, false).await {
            Ok(resolved) => resolved,
            Err(error) if is_blob_locations_unavailable(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        if snapshot.read.version.is_none() {
            snapshot.read.version = Some(resolved.version);
        }
        if snapshot.read.version != Some(resolved.version) {
            return Err(Error::Http {
                source: format!(
                    "blob_locations resolved version {} but this read is pinned to {:?}",
                    resolved.version, snapshot.read.version
                )
                .into(),
                request_id: "blob-locations".into(),
                status_code: None,
            });
        }
        if snapshot.identity.is_none() {
            snapshot.identity = resolved.identity.clone();
        }
        if !snapshot.read.freshness_state.pinned {
            snapshot
                .read
                .freshness
                .observe_version(&self.freshness, resolved.version);
        }
        self.insert_blob_file_handles(&mut handles, column, first_chunk, &resolved, snapshot)?;

        let remaining: Vec<&[u64]> = chunks.collect();
        if !remaining.is_empty() {
            let remaining = &remaining;
            let pinned_read = snapshot.read;
            let pinned_identity = snapshot.identity.clone();
            let concurrency = self.client.blob_request_concurrency.max(1);
            let mut stream = futures::stream::iter((0..remaining.len()).map(|i| {
                let chunk = remaining[i];
                let chunk_identity = pinned_identity.clone();
                async move {
                    let context = self.blob_locations_context(
                        column,
                        pinned_read.version,
                        self.branch.clone(),
                        None,
                        chunk_identity,
                        Some(pinned_read.freshness),
                    );
                    let resolved = context.resolve(chunk, false).await?;
                    Ok::<_, Error>((chunk, resolved))
                }
            }))
            .buffer_unordered(concurrency);
            while let Some(result) = stream.next().await {
                let (chunk, resolved) = match result {
                    Ok(resolved) => resolved,
                    Err(error) if is_blob_locations_unavailable(&error) => return Ok(None),
                    Err(error) => return Err(error),
                };
                if snapshot.read.version != Some(resolved.version) {
                    return Err(Error::Http {
                        source: format!(
                            "blob_locations resolved version {} but this read is pinned to {:?}",
                            resolved.version, snapshot.read.version
                        )
                        .into(),
                        request_id: "blob-locations".into(),
                        status_code: None,
                    });
                }
                self.insert_blob_file_handles(&mut handles, column, chunk, &resolved, snapshot)?;
            }
        }
        Ok(Some(handles))
    }

    fn insert_blob_file_handles(
        &self,
        handles: &mut HashMap<u64, ResolvedBlobHandle>,
        column: &str,
        chunk: &[u64],
        resolved: &ResolvedBlobLocations,
        snapshot: &BlobFileSnapshot,
    ) -> Result<()> {
        for (row_id, item) in chunk.iter().zip(resolved.items.iter()) {
            let item = item.as_ref().ok_or_else(|| Error::InvalidInput {
                message: format!(
                    "blob_locations returned null for non-null descriptor row {row_id}"
                ),
            })?;
            let size = match item {
                BlobLocationItem::Presigned { size, .. }
                | BlobLocationItem::Inline { size, .. }
                | BlobLocationItem::Proxy { size } => *size,
            };
            let requester: Option<Arc<dyn BlobRangeReader>> =
                match item {
                    BlobLocationItem::Presigned {
                        source_index,
                        offset,
                        size,
                    } => {
                        let source = resolved.sources.get(*source_index).ok_or_else(|| {
                            Error::InvalidInput {
                                message: format!(
                                    "blob_locations references source {source_index} of {}",
                                    resolved.sources.len()
                                ),
                            }
                        })?;
                        let proxy = self.blob_file_range_requester(column, *row_id, snapshot);
                        let context = self.blob_locations_context(
                            column,
                            Some(resolved.version),
                            self.branch.clone(),
                            None,
                            snapshot.identity.clone(),
                            None,
                        );
                        Some(Arc::new(PresignedBlobRangeRequester::new(
                            context,
                            *row_id,
                            *size,
                            self.client.blob_presign_threshold_bytes,
                            proxy,
                            source,
                            *offset,
                        )) as Arc<dyn BlobRangeReader>)
                    }
                    BlobLocationItem::Inline { .. } | BlobLocationItem::Proxy { .. } => {
                        Some(self.blob_file_range_requester(column, *row_id, snapshot))
                    }
                };
            handles.insert(*row_id, ResolvedBlobHandle { size, requester });
        }
        Ok(())
    }

    pub(super) async fn open_blob_file_impl(
        &self,
        descriptor: &BlobDescriptor,
    ) -> Result<BlobFile> {
        descriptor.validate()?;
        self.ensure_blob_files_supported()?;
        let source = &descriptor.source;
        let snapshot = ReadSnapshot {
            version: Some(source.version),
            freshness_state: FreshnessState {
                pinned: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let proxy_requester = self.blob_range_requester_with_source(
            &source.column,
            source.row_reference,
            &snapshot,
            Some(source),
        );
        let descriptor_kind = BlobKind::try_from(descriptor.kind).unwrap_or(BlobKind::External);
        let direct_candidate = self.blob_locations_supported.load(Ordering::Relaxed)
            && descriptor.size >= self.client.blob_presign_threshold_bytes
            && is_direct_blob_kind(descriptor_kind);
        if direct_candidate
            && let Some(file) = self
                .open_blob_file_from_locations(descriptor, source, snapshot)
                .await?
        {
            return Ok(file);
        }
        let size = if descriptor.kind == 3 && descriptor.size == 0 {
            probe_blob_metadata_size(proxy_requester.as_ref()).await?
        } else {
            descriptor.size
        };
        Ok(RemoteBlobFile::new_with_concurrency(
            proxy_requester,
            size,
            Some(source.version),
            self.client.blob_request_concurrency,
        )
        .into())
    }

    async fn open_blob_file_from_locations(
        &self,
        descriptor: &BlobDescriptor,
        source: &BlobDescriptorSource,
        snapshot: ReadSnapshot,
    ) -> Result<Option<BlobFile>> {
        let context = self.blob_locations_context_for_source(source);
        let resolved = match context.resolve(&[source.row_reference], false).await {
            Ok(resolved) => resolved,
            Err(Error::Http {
                status_code: Some(StatusCode::SERVICE_UNAVAILABLE),
                ..
            }) => {
                log::warn!(
                    "blob_locations is unavailable (503); opening this descriptor on the proxy path"
                );
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let proxy_requester = self.blob_range_requester_with_source_and_identity(
            &source.column,
            source.row_reference,
            &snapshot,
            Some(source),
            resolved
                .identity
                .clone()
                .or_else(|| self.expected_query_snapshot.clone()),
            false,
        );
        let item =
            resolved
                .items
                .into_iter()
                .next()
                .flatten()
                .ok_or_else(|| Error::InvalidInput {
                    message: "non-null blob descriptor did not resolve to a stored value".into(),
                })?;
        let size = match &item {
            BlobLocationItem::Presigned { size, .. }
            | BlobLocationItem::Inline { size, .. }
            | BlobLocationItem::Proxy { size } => *size,
        };
        if size != descriptor.size {
            return Err(Error::InvalidInput {
                message: format!(
                    "blob descriptor size {} differs from resolved size {size}",
                    descriptor.size
                ),
            });
        }
        let requester: Arc<dyn BlobRangeReader> = match item {
            BlobLocationItem::Presigned {
                source_index,
                offset,
                size,
            } => {
                let source_info =
                    resolved
                        .sources
                        .get(source_index)
                        .ok_or_else(|| Error::InvalidInput {
                            message: format!(
                                "blob_locations references source {source_index} of {}",
                                resolved.sources.len()
                            ),
                        })?;
                let refresh_context = self.blob_locations_context(
                    &source.column,
                    Some(source.version),
                    source.branch.clone(),
                    Some(source),
                    resolved
                        .identity
                        .clone()
                        .or_else(|| self.expected_query_snapshot.clone()),
                    None,
                );
                Arc::new(PresignedBlobRangeRequester::new(
                    refresh_context,
                    source.row_reference,
                    size,
                    self.client.blob_presign_threshold_bytes,
                    proxy_requester,
                    source_info,
                    offset,
                ))
            }
            BlobLocationItem::Inline { .. } | BlobLocationItem::Proxy { .. } => proxy_requester,
        };
        Ok(Some(
            RemoteBlobFile::new_with_concurrency(
                requester,
                size,
                Some(source.version),
                self.client.blob_request_concurrency,
            )
            .into(),
        ))
    }

    /// Probe each row once for its size.
    ///
    /// Serves callers that must not issue a descriptor query, such as a single
    /// blob that the whole-byte route could not return. Direct resolution is
    /// only used when the caller wants it and the server advertises it.
    async fn fetch_blob_files_with_snapshot(
        &self,
        column: &str,
        row_ids: &[u64],
        read_snapshot: ReadSnapshot,
        prefer_direct: bool,
        identity: Option<String>,
    ) -> Result<Vec<Option<BlobFile>>> {
        if prefer_direct && self.blob_locations_supported.load(Ordering::Relaxed) {
            return self
                .fetch_blob_files_with_route(column, row_ids, true, Some(read_snapshot), identity)
                .await;
        }
        let requesters = row_ids
            .iter()
            .map(|row_id| {
                self.blob_range_requester_with_identity(
                    column,
                    *row_id,
                    &read_snapshot,
                    identity.as_deref(),
                )
            })
            .collect();
        match probe_blob_files(requesters, None, self.client.blob_request_concurrency).await {
            Ok(files) => Ok(files),
            Err(error) => Err(self.explain_list_blob_bad_request(column, error).await),
        }
    }

    /// A missing marker means a legacy resolver answered. Never deserialize
    /// its sources as locations or insert them into the direct-read cache.
    async fn resolve_blob_sizes(
        &self,
        column: &str,
        row_ids: &[u64],
        snapshot: &mut BlobFileSnapshot,
    ) -> Result<Option<Vec<Option<u64>>>> {
        // Legacy servers require top-level row_ids. Omitting it prevents them
        // from accidentally signing URLs when they ignore the new field.
        let mut request = self
            .client
            .post(&format!("/v1/table/{}/blob_locations/", self.identifier))
            .json(&serde_json::json!({
                "column": column,
                "version": snapshot.read.version,
                "branch": self.branch,
                "metadata_only": {"row_ids": row_ids},
            }));
        if let Some(identity) = &snapshot.identity {
            request = request.header(QUERY_SNAPSHOT_HEADER, identity);
        }
        let freshness = snapshot.read.freshness;
        let _permit = self
            .client
            .blob_request_semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("blob request semaphore is never closed");
        let (request_id, response) = self
            .client
            .send_with_retry(freshness.apply(request), None, true)
            .await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let response = match self.client.check_response(&request_id, response).await {
            Ok(response) => response,
            Err(Error::Http {
                source,
                status_code: Some(StatusCode::BAD_REQUEST),
                ..
            }) if source.to_string().contains("missing field `row_ids`") => return Ok(None),
            Err(error) => return Err(error),
        };
        #[derive(Deserialize)]
        struct Metadata {
            #[serde(default)]
            metadata_only: bool,
            #[serde(default)]
            sizes: Vec<Option<u64>>,
        }
        // Discard unmarked responses before applying their headers to this read.
        let pin = blob_location_snapshot(
            &response,
            &request_id,
            snapshot.read.version,
            snapshot.identity.as_deref(),
            self.planned_query_snapshot.as_deref(),
        );
        let body = response.bytes().await.err_to_http(request_id.clone())?;
        let invalid = |message: String| Error::Http {
            source: message.into(),
            request_id: request_id.clone(),
            status_code: None,
        };
        let metadata: Metadata = serde_json::from_slice(&body)
            .map_err(|_| invalid("invalid blob_locations metadata response".into()))?;
        if !metadata.metadata_only {
            return Ok(None);
        }
        if metadata.sizes.len() != row_ids.len() {
            return Err(invalid(format!(
                "blob_locations returned {} sizes for {} row ids",
                metadata.sizes.len(),
                row_ids.len()
            )));
        }
        let (version, identity) = pin?;
        snapshot.read.version = Some(version);
        snapshot.identity = Some(identity);
        snapshot.require_version_echo = true;
        freshness.observe_version(&self.freshness, version);
        Ok(Some(metadata.sizes))
    }

    /// Read the blob size of every unique row in `row_ids`.
    ///
    /// Keep the first snapshot across chunks, including a switch from the
    /// metadata route to descriptor queries during a rolling upgrade.
    async fn fetch_blob_sizes(
        &self,
        column: &str,
        row_ids: &[u64],
        snapshot: &mut BlobFileSnapshot,
        mut metadata_only: bool,
    ) -> Result<HashMap<u64, DescriptorSize>> {
        let mut unique_row_ids = row_ids.to_vec();
        unique_row_ids.sort_unstable();
        unique_row_ids.dedup();

        let mut sizes = HashMap::with_capacity(unique_row_ids.len());
        let mut chunks = unique_row_ids.chunks(MAX_FETCH_BLOBS_ROW_IDS);
        if let Some(first_chunk) = chunks.next() {
            if metadata_only {
                if let Some(lengths) = self
                    .resolve_blob_sizes(column, first_chunk, snapshot)
                    .await?
                {
                    sizes.extend(
                        first_chunk.iter().copied().zip(
                            lengths.into_iter().map(|size| {
                                size.map_or(DescriptorSize::Null, DescriptorSize::Proxy)
                            }),
                        ),
                    );
                } else {
                    // Remember only the unsupported operation, never a response or snapshot.
                    *self.blob_metadata_retry_at.lock().unwrap() =
                        Some(tokio::time::Instant::now() + BLOB_METADATA_RETRY_INTERVAL);
                    metadata_only = false;
                    sizes.extend(
                        self.take_first_blob_descriptor_chunk(column, first_chunk, snapshot)
                            .await?,
                    );
                }
            } else {
                sizes.extend(
                    self.take_first_blob_descriptor_chunk(column, first_chunk, snapshot)
                        .await?,
                );
            }

            let remaining: Vec<&[u64]> = chunks.collect();
            if !remaining.is_empty() {
                let remaining = &remaining;
                let use_metadata_only = Arc::new(AtomicBool::new(metadata_only));
                let pinned = snapshot.clone();
                let legacy_snapshot = pinned.identity.is_none();
                let concurrency = self.client.blob_request_concurrency.max(1);
                let mut stream = futures::stream::iter((0..remaining.len()).map(|i| {
                    let chunk = remaining[i];
                    let use_metadata_only = use_metadata_only.clone();
                    let mut chunk_snapshot = pinned.clone();
                    async move {
                        if use_metadata_only.load(Ordering::Relaxed) {
                            if let Some(lengths) = self
                                .resolve_blob_sizes(column, chunk, &mut chunk_snapshot)
                                .await?
                            {
                                return Ok::<_, Error>(
                                    chunk
                                        .iter()
                                        .copied()
                                        .zip(lengths.into_iter().map(|size| {
                                            size.map_or(DescriptorSize::Null, DescriptorSize::Proxy)
                                        }))
                                        .collect::<HashMap<_, _>>(),
                                );
                            }
                            // Remember only the unsupported operation, never a response or snapshot.
                            *self.blob_metadata_retry_at.lock().unwrap() =
                                Some(tokio::time::Instant::now() + BLOB_METADATA_RETRY_INTERVAL);
                            use_metadata_only.store(false, Ordering::Relaxed);
                        }
                        let chunk_sizes = self
                            .take_blob_descriptor_chunk(column, chunk, &mut chunk_snapshot)
                            .await?;
                        if legacy_snapshot && chunk_snapshot.identity.is_some() {
                            // A later identity cannot authenticate rows from an earlier legacy node.
                            return Err(Error::NotSupported {
                                message: "Blob descriptor queries returned inconsistent snapshot metadata across chunks".into(),
                            });
                        }
                        Ok(chunk_sizes)
                    }
                }))
                .buffer_unordered(concurrency);
                while let Some(chunk_sizes) = stream.try_next().await? {
                    sizes.extend(chunk_sizes);
                }
            }
        }
        let found = unique_row_ids
            .iter()
            .filter(|row_id| sizes.contains_key(row_id))
            .count();
        if found < unique_row_ids.len() {
            return Err(Error::InvalidInput {
                message: format!(
                    "blob read for column '{column}' requested {} row ids but only {found} exist \
                     in the table; pass row ids collected from this table. If these were row \
                     positions, call take_offsets(offsets, with_row_id=True) first and pass the \
                     resulting row ids",
                    unique_row_ids.len()
                ),
            });
        }
        Ok(sizes)
    }

    async fn take_first_blob_descriptor_chunk(
        &self,
        column: &str,
        row_ids: &[u64],
        snapshot: &mut BlobFileSnapshot,
    ) -> Result<HashMap<u64, DescriptorSize>> {
        let mut chunk_sizes = self
            .take_blob_descriptor_chunk(column, row_ids, snapshot)
            .await?;
        if snapshot.read.version.is_none() {
            // A legacy server may have read an older version than describe
            // returns now. Repeat the take pinned to the described version.
            snapshot.read.version = Some(self.describe_read_snapshot(snapshot.read).await?.version);
            chunk_sizes = self
                .take_blob_descriptor_chunk(column, row_ids, snapshot)
                .await?;
        }
        Ok(chunk_sizes)
    }

    async fn take_blob_descriptor_chunk(
        &self,
        column: &str,
        row_ids: &[u64],
        snapshot: &mut BlobFileSnapshot,
    ) -> Result<HashMap<u64, DescriptorSize>> {
        let query = AnyQuery::Query(QueryRequest {
            filter: Some(QueryFilter::Datafusion(
                col(ROW_ID).in_list(row_ids.iter().map(|id| lit(*id)).collect(), false),
            )),
            select: Select::columns(&[column]),
            with_row_id: true,
            // Row ids name base-table rows, and the RTE scanner has no stable `_rowid`.
            use_rte: Some(false),
            ..Default::default()
        });
        let _permit = self
            .client
            .blob_request_semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("blob request semaphore is never closed");
        let (request_id, response) = self
            .send_blob_descriptor_query(&query, snapshot.read, snapshot.identity.as_deref())
            .await?;
        if response.status().is_success() {
            let headers = response.headers();
            if snapshot.identity.is_some()
                || headers.contains_key(QUERY_SNAPSHOT_HEADER)
                || headers.contains_key(&super::QUERY_VERSION_HEADER)
            {
                snapshot.pin_query(&response, &request_id, "fetch_blob_files")?;
            } else if let Some(version) = headers
                .get(&VERSION_HEADER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse().ok())
            {
                // Only legacy row-ID queries use the freshness watermark.
                snapshot.pin_version(version, &request_id)?;
            }
        }
        let mut stream = self.read_arrow_response(&request_id, response).await?;

        let mut sizes = HashMap::with_capacity(row_ids.len());
        let invalid_response = |message: String| Error::Http {
            source: message.into(),
            request_id: request_id.clone(),
            status_code: None,
        };
        while let Some(batch) = stream.try_next().await? {
            let taken_row_ids = batch
                .column_by_name(ROW_ID)
                .and_then(|array| array.as_any().downcast_ref::<UInt64Array>())
                .ok_or_else(|| {
                    invalid_response(format!("blob descriptor take is missing UInt64 '{ROW_ID}'"))
                })?;
            let (_, values, parents) =
                resolve_projected_column(&batch, column)?.ok_or_else(|| {
                    invalid_response(format!("blob descriptor take is missing '{column}'"))
                })?;
            // An uncached top-level list can reach the descriptor query. Explain
            // that unsupported path before the generic descriptor type check.
            if matches!(
                values.data_type(),
                DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _)
            ) && let Ok(schema) = self.schema().await
            {
                crate::blob::reject_list_blob_column(schema.as_ref(), column)?;
            }
            // Only blob v2 columns read back as descriptors.
            let descriptors = values
                .as_any()
                .downcast_ref::<StructArray>()
                .and_then(BlobDescriptorSizes::try_new)
                .ok_or_else(|| Error::InvalidInput {
                    message: format!("column '{column}' is not a blob column"),
                })?;
            for (index, row_id) in taken_row_ids.values().iter().enumerate() {
                let size = if parents.iter().any(|parent| parent.is_null(index)) {
                    DescriptorSize::Null
                } else {
                    descriptors.size(index)?
                };
                sizes.insert(*row_id, size);
            }
        }
        Ok(sizes)
    }

    async fn send_blob_descriptor_query(
        &self,
        query: &AnyQuery,
        read_snapshot: ReadSnapshot,
        identity: Option<&str>,
    ) -> Result<(String, Response)> {
        let body = self
            .prepare_query_bodies(query, read_snapshot.version)?
            .pop()
            .expect("a plain query has one body");
        let mut request = self
            .client
            .post(&format!("/v1/table/{}/query/", self.identifier))
            .json(&body);
        // The query reports the dataset identity it read. The caller compares
        // that response with the pinned identity before accepting descriptors.
        if let Some(identity) = identity {
            request = request.header(QUERY_SNAPSHOT_HEADER, identity);
        }
        self.send_with_freshness(request, true, read_snapshot.freshness)
            .await
    }

    fn ensure_blob_files_supported(&self) -> Result<()> {
        if self.server_version.support_blobs() {
            Ok(())
        } else {
            Err(Error::NotSupported {
                message: "fetch_blob_files requires LanceDB server 0.5.0 or newer.".into(),
            })
        }
    }

    fn blob_locations_context(
        &self,
        column: &str,
        version: Option<u64>,
        branch: Option<String>,
        source: Option<&BlobDescriptorSource>,
        identity: Option<String>,
        freshness: Option<FreshnessHeaders>,
    ) -> BlobLocationsContext<S> {
        BlobLocationsContext {
            client: self.client.clone(),
            identifier: self.identifier.clone(),
            table_name: self.name.clone(),
            column: column.to_string(),
            version,
            branch: source.map_or(branch, |source| source.branch.clone()),
            source_uri: source.map(|source| source.uri.clone()),
            source_commit_micros: source.map(|source| source.committed_at_micros),
            row_is_address: source.is_some_and(|source| source.row_is_address),
            expected_query_snapshot: identity,
            planned_query_snapshot: self.planned_query_snapshot.clone(),
            freshness,
        }
    }

    fn blob_locations_context_for_source(
        &self,
        source: &BlobDescriptorSource,
    ) -> BlobLocationsContext<S> {
        self.blob_locations_context(
            &source.column,
            Some(source.version),
            source.branch.clone(),
            Some(source),
            self.expected_query_snapshot.clone(),
            None,
        )
    }

    fn blob_file_range_requester(
        &self,
        column: &str,
        row_id: u64,
        snapshot: &BlobFileSnapshot,
    ) -> Arc<TableBlobRangeRequester<S>> {
        self.blob_range_requester_with_source_and_identity(
            column,
            row_id,
            &snapshot.read,
            None,
            snapshot.identity.clone(),
            snapshot.require_version_echo,
        )
    }

    fn blob_range_requester_with_identity(
        &self,
        column: &str,
        row_id: u64,
        read_snapshot: &ReadSnapshot,
        identity: Option<&str>,
    ) -> Arc<TableBlobRangeRequester<S>> {
        self.blob_range_requester_with_source_and_identity(
            column,
            row_id,
            read_snapshot,
            None,
            identity.map(str::to_owned),
            false,
        )
    }

    fn blob_range_requester_with_source(
        &self,
        column: &str,
        row_id: u64,
        read_snapshot: &ReadSnapshot,
        source: Option<&BlobDescriptorSource>,
    ) -> Arc<TableBlobRangeRequester<S>> {
        self.blob_range_requester_with_source_and_identity(
            column,
            row_id,
            read_snapshot,
            source,
            self.expected_query_snapshot.clone(),
            false,
        )
    }

    fn blob_range_requester_with_source_and_identity(
        &self,
        column: &str,
        row_id: u64,
        read_snapshot: &ReadSnapshot,
        source: Option<&BlobDescriptorSource>,
        identity: Option<String>,
        require_version_echo: bool,
    ) -> Arc<TableBlobRangeRequester<S>> {
        let path = format!(
            "/v1/table/{}/blob/{}/{row_id}/bytes",
            self.identifier,
            urlencoding::encode(column)
        );
        Arc::new(TableBlobRangeRequester {
            client: self.client.clone(),
            path,
            version: read_snapshot.version,
            branch: source.map_or_else(|| self.branch.clone(), |source| source.branch.clone()),
            source_uri: source.map(|source| source.uri.clone()),
            expected_query_snapshot: identity,
            planned_query_snapshot: self.planned_query_snapshot.clone(),
            require_version_echo,
            source_commit_micros: source.map(|source| source.committed_at_micros),
            row_is_address: source.is_some_and(|source| source.row_is_address),
            freshness: Arc::new(std::sync::Mutex::new(read_snapshot.freshness_state)),
            parent_freshness: self.freshness.clone(),
            parent_freshness_request: read_snapshot.freshness,
            read_consistency_interval: self.client.read_consistency_interval,
        })
    }
}

/// Snapshot passed from descriptor selection to location resolution and byte reads.
#[derive(Clone)]
struct BlobFileSnapshot {
    read: ReadSnapshot,
    identity: Option<String>,
    // Legacy row-ID queries lack the snapshot and metadata-only probe contract.
    require_version_echo: bool,
}

impl BlobFileSnapshot {
    fn pin_query(&mut self, response: &Response, request_id: &str, operation: &str) -> Result<()> {
        check_query_snapshot_response(self.identity.as_deref(), response)?;
        let (Some(version), Some(identity)) = query_response_snapshot(response.headers()) else {
            return Err(Error::NotSupported {
                message: format!(
                    "{operation} requires x-lancedb-query-version and x-lancedb-query-snapshot on native Enterprise Blob queries. The snapshot must have a verifiable commit identity. Ensure every serving node supports both headers and the gateway forwards them. Proxied data sources and Realtime/MemWAL tables are unsupported."
                ),
            });
        };
        self.pin_version(version, request_id)?;
        self.identity.get_or_insert_with(|| identity.to_owned());
        self.require_version_echo = true;
        Ok(())
    }

    fn pin_version(&mut self, version: u64, request_id: &str) -> Result<()> {
        if let Some(expected) = self.read.version
            && version != expected
        {
            return Err(Error::Http {
                source: format!("blob descriptor take read version {version}, expected pinned version {expected}").into(),
                request_id: request_id.into(),
                status_code: None,
            });
        }
        self.read.version = Some(version);
        Ok(())
    }
}

/// What a blob v2 descriptor says about a row's size.
#[derive(Debug, Clone, Copy)]
enum DescriptorSize {
    Null,
    /// The metadata-only route resolves lengths without returning storage kinds.
    Proxy(u64),
    Known {
        kind: BlobKind,
        size: u64,
    },
    /// An external blob that recorded no size. Its length is the whole
    /// object's, which only the server can resolve.
    Unresolved,
}

/// A resolved handle candidate. `requester` is `None` only when the server
/// resolved a non-null descriptor to null, which is a protocol error.
struct ResolvedBlobHandle {
    size: u64,
    requester: Option<Arc<dyn BlobRangeReader>>,
}

/// A row's resolved backing object for a large range request.
enum BlobRangeLocation {
    Null,
    Presigned {
        source: Arc<BlobLocationSource>,
        offset: u64,
        size: u64,
    },
    Proxy,
}

/// Blob kinds that M1 may read directly. Inline bytes stay on the proxy route,
/// and External URIs keep their existing authority and lifecycle.
fn is_direct_blob_kind(kind: BlobKind) -> bool {
    matches!(
        kind,
        BlobKind::Dedicated | BlobKind::Packed | BlobKind::Managed | BlobKind::ManagedWithBase
    )
}

/// The `kind` and `size` children of a blob v2 descriptor array.
struct BlobDescriptorSizes<'a> {
    descriptors: &'a StructArray,
    kinds: &'a UInt8Array,
    sizes: &'a UInt64Array,
}

impl<'a> BlobDescriptorSizes<'a> {
    fn try_new(descriptors: &'a StructArray) -> Option<Self> {
        let child = |name: &str| descriptors.column_by_name(name);
        Some(Self {
            descriptors,
            kinds: child("kind")?.as_any().downcast_ref::<UInt8Array>()?,
            sizes: child("size")?.as_any().downcast_ref::<UInt64Array>()?,
        })
    }

    fn size(&self, index: usize) -> Result<DescriptorSize> {
        if self.descriptors.is_null(index) || self.kinds.is_null(index) {
            return Ok(DescriptorSize::Null);
        }
        let kind = BlobKind::try_from(self.kinds.value(index))?;
        let size = self.sizes.value(index);
        Ok(if kind == BlobKind::External && size == 0 {
            DescriptorSize::Unresolved
        } else {
            DescriptorSize::Known { kind, size }
        })
    }
}

/// Resolve a flat or dotted nested column and its enclosing struct arrays from
/// a projected batch. Returns `Ok(None)` when the path is missing from `batch`.
fn resolve_projected_column<'a>(
    batch: &'a RecordBatch,
    column: &str,
) -> Result<
    Option<(
        &'a arrow_schema::Field,
        &'a arrow_array::ArrayRef,
        Vec<&'a StructArray>,
    )>,
> {
    let schema = batch.schema_ref();
    // A named column can be returned flat or as a projected nested struct.
    let path = if schema.index_of(column).is_ok() {
        vec![column.to_owned()]
    } else {
        parse_field_path(column)?
    };
    let Some((root, children)) = path.split_first() else {
        return Ok(None);
    };
    let Ok(index) = schema.index_of(root) else {
        return Ok(None);
    };
    let mut field = schema.field(index);
    let mut values = batch.column(index);
    let mut parents = Vec::new();
    for child in children {
        let Some(parent) = values.as_any().downcast_ref::<StructArray>() else {
            return Ok(None);
        };
        let DataType::Struct(fields) = field.data_type() else {
            return Ok(None);
        };
        let Some((index, child_field)) = fields.find(child) else {
            return Ok(None);
        };
        field = child_field.as_ref();
        values = parent.column(index);
        parents.push(parent);
    }
    Ok(Some((field, values, parents)))
}

/// Resolve a descriptor and its containing structs from a projected batch.
fn offset_blob_descriptors<'a>(
    batch: &'a RecordBatch,
    column: &str,
) -> Result<(BlobDescriptorSizes<'a>, Vec<&'a StructArray>)> {
    let not_blob = || Error::InvalidInput {
        message: format!("column '{column}' is not a Blob v2 column"),
    };
    let (field, values, parents) = resolve_projected_column(batch, column)?.ok_or_else(not_blob)?;
    if !field.is_blob() {
        return Err(not_blob());
    }
    let descriptors = values
        .as_any()
        .downcast_ref::<StructArray>()
        .and_then(BlobDescriptorSizes::try_new)
        .ok_or_else(not_blob)?;
    Ok((descriptors, parents))
}

enum BatchValue {
    Unresolved,
    Null,
    Owned(Bytes),
    Proxy(usize),
}

fn finish_mixed_batch(
    slots: Vec<BatchValue>,
    proxy_array: Option<LargeBinaryArray>,
    proxy_count: usize,
    all_proxy: bool,
    empty_slot_error: impl Fn(usize) -> Error,
    overflow_message: &str,
) -> Result<LargeBinaryArray> {
    if let Some(proxy_array) = proxy_array.as_ref()
        && proxy_array.len() != proxy_count
    {
        return Err(Error::Http {
            source: format!(
                "proxy batch returned {} values for {} requested slots",
                proxy_array.len(),
                proxy_count
            )
            .into(),
            request_id: "blob-locations".into(),
            status_code: None,
        });
    }
    if all_proxy && let Some(proxy_array) = proxy_array {
        return Ok(proxy_array);
    }
    let total_bytes = slots.iter().try_fold(0usize, |total, slot| {
        let len = match slot {
            BatchValue::Owned(bytes) => bytes.len(),
            BatchValue::Proxy(pos) => {
                let proxy = proxy_array
                    .as_ref()
                    .expect("proxy slot implies proxy array is present");
                if proxy.is_null(*pos) {
                    0
                } else {
                    usize::try_from(proxy.value_length(*pos)).ok()?
                }
            }
            BatchValue::Null | BatchValue::Unresolved => 0,
        };
        total.checked_add(len)
    });
    let mut builder = LargeBinaryBuilder::with_capacity(
        slots.len(),
        total_bytes.ok_or_else(|| Error::InvalidInput {
            message: overflow_message.into(),
        })?,
    );
    for (index, slot) in slots.into_iter().enumerate() {
        match slot {
            BatchValue::Null => builder.append_null(),
            BatchValue::Owned(bytes) => builder.append_value(bytes),
            BatchValue::Proxy(pos) => {
                let proxy = proxy_array
                    .as_ref()
                    .expect("proxy slot implies proxy array is present");
                if proxy.is_null(pos) {
                    builder.append_null();
                } else {
                    builder.append_value(proxy.value(pos));
                }
            }
            BatchValue::Unresolved => return Err(empty_slot_error(index)),
        }
    }
    Ok(builder.finish())
}

fn insert_blob_range_locations(
    locations: &mut HashMap<u64, BlobRangeLocation>,
    chunk: &[u64],
    resolved: &ResolvedBlobLocations,
) -> Result<()> {
    for (row_id, item) in chunk.iter().zip(resolved.items.iter()) {
        let location = match item {
            None => BlobRangeLocation::Null,
            Some(BlobLocationItem::Presigned {
                source_index,
                offset,
                size,
            }) => {
                let source = resolved
                    .sources
                    .get(*source_index)
                    .cloned()
                    .ok_or_else(|| Error::InvalidInput {
                        message: format!(
                            "blob_locations references source {source_index} of {}",
                            resolved.sources.len()
                        ),
                    })?;
                BlobRangeLocation::Presigned {
                    source,
                    offset: *offset,
                    size: *size,
                }
            }
            Some(BlobLocationItem::Inline { .. }) | Some(BlobLocationItem::Proxy { .. }) => {
                BlobRangeLocation::Proxy
            }
        };
        locations.insert(*row_id, location);
    }
    Ok(())
}

/// Probe blob sizes while preserving row order. A verified descriptor only
/// needs a metadata request, including for an External object of length zero.
async fn probe_blob_files<T: BlobRangeRequester + 'static>(
    requesters: Vec<Arc<T>>,
    metadata_version: Option<u64>,
    concurrency: usize,
) -> Result<Vec<Option<BlobFile>>> {
    let len = requesters.len();
    // Collect before buffering to satisfy the async trait lifetime bounds.
    let probe_futures: Vec<_> = requesters
        .into_iter()
        .enumerate()
        .map(|(index, requester)| async move {
            let file = if let Some(version) = metadata_version {
                let size = probe_blob_metadata_size(requester.as_ref()).await?;
                Some(
                    RemoteBlobFile::new_with_concurrency(
                        requester,
                        size,
                        Some(version),
                        concurrency,
                    )
                    .into(),
                )
            } else {
                probe_blob_file(requester, concurrency).await?
            };
            Ok::<_, Error>((index, file))
        })
        .collect();
    let mut files: Vec<Option<BlobFile>> = (0..len).map(|_| None).collect();
    let mut stream = futures::stream::iter(probe_futures).buffer_unordered(concurrency.max(1));
    while let Some((index, file)) = stream.try_next().await? {
        files[index] = file;
    }
    Ok(files)
}

async fn probe_blob_metadata_size(requester: &impl BlobRangeRequester) -> Result<u64> {
    let metadata = requester
        .request_range(0..0, RangeRequestMode::MetadataRead, None)
        .await?;
    if metadata.response.status() != StatusCode::OK {
        return Err(Error::InvalidInput {
            message: "non-null blob descriptor did not resolve to a stored value".into(),
        });
    }
    metadata
        .response
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| Error::InvalidInput {
            message: "blob metadata response has no valid Content-Length".into(),
        })
}

fn blob_response_version(response: &Response, request_id: &str) -> Result<u64> {
    response
        .headers()
        .get(&VERSION_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| Error::Http {
            source: "blob response returned a missing or invalid x-lancedb-version header".into(),
            request_id: request_id.to_string(),
            status_code: Some(response.status()),
        })
}

/// Probe one blob's size.
///
/// `204` represents null. `416` with `bytes */0` represents an empty blob.
async fn probe_blob_file<T: BlobRangeRequester + 'static>(
    requester: Arc<T>,
    concurrency: usize,
) -> Result<Option<BlobFile>> {
    let BlobRangeResponse {
        request_id,
        response,
        _permit,
    } = requester
        .request_range(0..1, RangeRequestMode::SizeProbe, None)
        .await?;
    match response.status() {
        StatusCode::NO_CONTENT => {
            response.bytes().await.err_to_http(request_id)?;
            Ok(None)
        }
        StatusCode::RANGE_NOT_SATISFIABLE => {
            let total = response
                .headers()
                .get(header::CONTENT_RANGE)
                .and_then(|value| value.to_str().ok())
                .and_then(parse_unsatisfied_content_range);
            match total {
                Some(0) => {}
                Some(total) => {
                    return Err(Error::Http {
                        source: format!(
                            "blob size probe returned HTTP 416 for a {total}-byte blob"
                        )
                        .into(),
                        request_id,
                        status_code: Some(StatusCode::RANGE_NOT_SATISFIABLE),
                    });
                }
                None => {
                    return Err(Error::Http {
                        source: "blob size probe returned an invalid Content-Range header".into(),
                        request_id,
                        status_code: Some(StatusCode::RANGE_NOT_SATISFIABLE),
                    });
                }
            }
            // An empty handle never makes a data range request, so no version is needed.
            Ok(Some(
                RemoteBlobFile::new_with_concurrency(requester, 0, None, concurrency).into(),
            ))
        }
        StatusCode::PARTIAL_CONTENT => {
            let size = response
                .headers()
                .get(header::CONTENT_RANGE)
                .and_then(|value| value.to_str().ok())
                .and_then(parse_content_range)
                .and_then(|(start, end, total)| {
                    (start == 0 && end == 0 && total > 0).then_some(total)
                })
                .ok_or_else(|| Error::Http {
                    source: "blob size probe returned an invalid Content-Range header".into(),
                    request_id: request_id.clone(),
                    status_code: Some(StatusCode::PARTIAL_CONTENT),
                })?;
            let version = blob_response_version(&response, &request_id)?;
            let probe_body = response.bytes().await.err_to_http(request_id.clone())?;
            if probe_body.len() != 1 {
                return Err(Error::Http {
                    source: format!(
                        "blob size probe returned {} bytes, expected 1",
                        probe_body.len()
                    )
                    .into(),
                    request_id,
                    status_code: Some(StatusCode::PARTIAL_CONTENT),
                });
            }
            Ok(Some(
                RemoteBlobFile::new_with_concurrency(requester, size, Some(version), concurrency)
                    .into(),
            ))
        }
        status => Err(Error::Http {
            source: format!("blob size probe expected HTTP 206 Partial Content, got {status}")
                .into(),
            request_id,
            status_code: Some(status),
        }),
    }
}

#[cfg(test)]
mod freshness_tests;

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex as StdMutex};
    use std::time::Duration;

    use reqwest::Request;
    use semver::Version;

    use super::*;

    const PAYLOAD: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    const TEST_SNAPSHOT_IDENTITY: &str =
        "v1:0000000000000000000000000000000000000000000000000000000000000000";
    const SNAPSHOT_A: &str = "v1:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const SNAPSHOT_B: &str = "v1:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    #[test]
    fn blob_location_digest_ignores_request_id() {
        let first = header::HeaderMap::from_iter([
            (REQUEST_ID_HEADER, "first".parse().unwrap()),
            (header::AUTHORIZATION, "Bearer token".parse().unwrap()),
        ]);
        let mut second = first.clone();
        second.insert(REQUEST_ID_HEADER, "second".parse().unwrap());
        assert_eq!(
            blob_location_header_digest(&first),
            blob_location_header_digest(&second)
        );

        second.insert(header::AUTHORIZATION, "Bearer other".parse().unwrap());
        assert_ne!(
            blob_location_header_digest(&first),
            blob_location_header_digest(&second)
        );
    }

    fn null_blob_response() -> http::Response<Vec<u8>> {
        http::Response::builder()
            .status(StatusCode::NO_CONTENT)
            .body(Vec::new())
            .unwrap()
    }

    fn empty_blob_response() -> http::Response<Vec<u8>> {
        http::Response::builder()
            .status(StatusCode::RANGE_NOT_SATISFIABLE)
            .header(header::CONTENT_RANGE, "bytes */0")
            .body(Vec::new())
            .unwrap()
    }

    fn range_response(request: &Request, payload: &[u8]) -> http::Response<Vec<u8>> {
        let value = request
            .headers()
            .get(header::RANGE)
            .unwrap()
            .to_str()
            .unwrap();
        let (start, end) = value
            .strip_prefix("bytes=")
            .unwrap()
            .split_once('-')
            .unwrap();
        let start = start.parse::<usize>().unwrap();
        let end = if end.is_empty() {
            payload.len() - 1
        } else {
            end.parse::<usize>().unwrap()
        };
        http::Response::builder()
            .status(StatusCode::PARTIAL_CONTENT)
            .header(
                header::CONTENT_RANGE,
                format!("bytes {start}-{end}/{}", payload.len()),
            )
            .header(VERSION_HEADER, "5")
            .body(payload[start..=end].to_vec())
            .unwrap()
    }

    #[tokio::test]
    async fn open_descriptor_files_are_lazy_and_pin_ranges_for_every_storage_kind() {
        for kind in 0..=5 {
            let requests = Arc::new(StdMutex::new(Vec::new()));
            let captured = requests.clone();
            let table = RemoteTable::new_mock(
                "videos".to_string(),
                move |request| {
                    for name in [
                        "x-lancedb-min-version",
                        "x-lancedb-min-read-version",
                        "x-lancedb-min-timestamp",
                    ] {
                        assert!(request.headers().get(name).is_none());
                    }
                    assert_eq!(
                        request.url().path(),
                        "/v1/table/videos/blob/video/12884901889/bytes"
                    );
                    let parameters = request
                        .url()
                        .query_pairs()
                        .into_owned()
                        .collect::<HashMap<_, _>>();
                    assert_eq!(parameters["version"], "7");
                    assert_eq!(parameters["source_commit_micros"], "1234");
                    assert_eq!(parameters["branch"], "dev");
                    assert_eq!(parameters["row_is_address"], "true");
                    assert_eq!(
                        parameters["source_uri"],
                        "s3://bucket/videos.lance/tree/dev"
                    );
                    captured.lock().unwrap().push(request.method().clone());
                    if request.method() == reqwest::Method::HEAD {
                        assert!(request.headers().get(header::RANGE).is_none());
                        http::Response::builder()
                            .status(200)
                            .header(header::CONTENT_LENGTH, PAYLOAD.len().to_string())
                            .body(Vec::new())
                            .unwrap()
                    } else {
                        range_response(&request, PAYLOAD)
                    }
                },
                Some(Version::new(0, 5, 0)),
            );
            {
                let mut freshness = table.freshness.lock().unwrap();
                freshness.min_version = Some(99);
                freshness.min_read_version = Some(2);
            }
            let descriptor = BlobDescriptor {
                kind,
                position: 0,
                size: if kind == 3 { 0 } else { PAYLOAD.len() as u64 },
                blob_id: 0,
                blob_uri: String::new(),
                source: BlobDescriptorSource {
                    uri: "s3://bucket/videos.lance/tree/dev".into(),
                    version: 7,
                    committed_at_micros: 1234,
                    branch: Some("dev".into()),
                    column: "video".into(),
                    row_reference: 12884901889,
                    row_is_address: true,
                },
            };
            let file = table.open_blob_file(&descriptor).await.unwrap();
            let expected = if kind == 3 {
                vec![reqwest::Method::HEAD]
            } else {
                vec![]
            };
            assert_eq!(*requests.lock().unwrap(), expected);
            assert_eq!(file.size(), PAYLOAD.len() as u64);
            file.seek(4).await.unwrap();
            assert_eq!(file.read_up_to(5).await.unwrap().as_ref(), &PAYLOAD[4..9]);
            assert_eq!(file.tell().await.unwrap(), 9);
            assert_eq!(table.freshness.lock().unwrap().min_read_version, Some(2));
            assert_eq!(file.read_range(0..3).await.unwrap().as_ref(), &PAYLOAD[..3]);
            assert_eq!(file.tell().await.unwrap(), 9);
            assert_eq!(
                requests
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|method| **method == reqwest::Method::GET)
                    .count(),
                2
            );
        }
    }

    fn mock_remote_blob_table(
        requests: Arc<StdMutex<Vec<String>>>,
    ) -> RemoteTable<crate::remote::client::test_utils::MockSender> {
        RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                assert_eq!(request.method(), reqwest::Method::GET);
                let path = request.url().path();
                assert!(path.starts_with("/v1/table/my_table/blob/image/"));
                requests.lock().unwrap().push(
                    request
                        .headers()
                        .get(header::RANGE)
                        .unwrap()
                        .to_str()
                        .unwrap()
                        .to_string(),
                );
                if path.contains("/20/bytes") {
                    return null_blob_response();
                }
                if path.contains("/30/bytes") {
                    return empty_blob_response();
                }
                range_response(&request, PAYLOAD)
            },
            Some(Version::new(0, 5, 0)),
        )
    }

    #[tokio::test]
    async fn remote_blob_files_probe_sizes_and_preserve_nulls() {
        let requests = Arc::new(StdMutex::new(Vec::new()));
        let table = mock_remote_blob_table(requests.clone());

        let mut files = table.probe_files("image", &[10, 20]).await.unwrap();

        assert_eq!(files.len(), 2);
        assert!(files[1].is_none());
        let file = files[0].take().unwrap();
        assert_eq!(file.size(), PAYLOAD.len() as u64);
        assert_eq!(
            requests.lock().unwrap().as_slice(),
            ["bytes=0-0", "bytes=0-0"]
        );
    }

    /// Descriptors as a remote query returns them, one `(kind, size)` per row.
    fn descriptors(rows: &[Option<(BlobKind, u64)>]) -> StructArray {
        let kinds = rows
            .iter()
            .map(|row| row.map_or(0, |(kind, _)| kind as u8))
            .collect::<UInt8Array>();
        let sizes = rows
            .iter()
            .map(|row| row.map_or(0, |(_, size)| size))
            .collect::<UInt64Array>();
        let len = rows.len();
        StructArray::new(
            lance_core::datatypes::BLOB_V2_DESC_FIELDS.clone(),
            vec![
                Arc::new(kinds),
                Arc::new(UInt64Array::from(vec![0; len])),
                Arc::new(sizes),
                Arc::new(arrow_array::UInt32Array::from(vec![0; len])),
                Arc::new(arrow_array::StringArray::from(vec![""; len])),
            ],
            Some(rows.iter().map(Option::is_some).collect()),
        )
    }

    impl<S: HttpSend> RemoteTable<S> {
        /// Open handles through the per-row size probe alone.
        async fn probe_files(
            &self,
            column: &str,
            row_ids: &[u64],
        ) -> Result<Vec<Option<BlobFile>>> {
            let read_snapshot = self.snapshot_read_state().await;
            self.fetch_blob_files_with_snapshot(column, row_ids, read_snapshot, false, None)
                .await
        }
    }

    /// A request the take mock received.
    #[derive(Debug, Clone, PartialEq)]
    enum TakeMockRequest {
        Query {
            row_ids: Vec<u64>,
            version: Option<u64>,
        },
        Describe,
        Range {
            row_id: u64,
            range: String,
            version: Option<String>,
        },
    }

    /// Row ids named by a `_rowid IN (...)` filter.
    fn filter_row_ids(filter: &str) -> Vec<u64> {
        let list = filter.split_once('(').unwrap().1.trim_end_matches(')');
        list.split(',')
            .map(|id| id.trim().parse().unwrap())
            .collect()
    }

    type OffsetBlobRow = (u64, u64, Option<(BlobKind, u64)>);

    fn offset_descriptor_response(
        rows: &[OffsetBlobRow],
        query_version: Option<u64>,
        identity: Option<&str>,
    ) -> http::Response<Vec<u8>> {
        use arrow_schema::{Field, Schema};
        use lance_core::datatypes::BLOB_V2_DESC_FIELD;

        let sizes = rows.iter().map(|&(_, _, size)| size).collect::<Vec<_>>();
        let schema = Arc::new(Schema::new(vec![
            BLOB_V2_DESC_FIELD
                .clone()
                .with_name("image")
                .with_nullable(true),
            Field::new(ROW_OFFSET, DataType::UInt64, false),
            Field::new(ROW_ID, DataType::UInt64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(descriptors(&sizes)),
                Arc::new(UInt64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(UInt64Array::from_iter_values(rows.iter().map(|row| row.1))),
            ],
        )
        .unwrap();
        offset_descriptor_batch_response(&batch, query_version, identity)
    }

    fn offset_descriptor_batch_response(
        batch: &RecordBatch,
        query_version: Option<u64>,
        identity: Option<&str>,
    ) -> http::Response<Vec<u8>> {
        let mut body = Vec::new();
        let mut writer =
            arrow_ipc::writer::StreamWriter::try_new(&mut body, batch.schema_ref()).unwrap();
        writer.write(batch).unwrap();
        writer.finish().unwrap();
        drop(writer);

        // The generic freshness version is deliberately different.
        let mut response = http::Response::builder()
            .header(header::CONTENT_TYPE, "application/vnd.apache.arrow.stream")
            .header(VERSION_HEADER, "21");
        if let Some(version) = query_version {
            response = response.header(super::super::QUERY_VERSION_HEADER, version.to_string());
        }
        if let Some(identity) = identity {
            response = response.header(QUERY_SNAPSHOT_HEADER, identity);
        }
        response.body(body).unwrap()
    }

    fn offset_query_request(request: &Request) -> (serde_json::Value, Vec<u64>) {
        assert_eq!(request.url().path(), "/v1/table/my_table/query/");
        let body: serde_json::Value =
            serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
        assert_eq!(body["columns"], serde_json::json!(["image", ROW_OFFSET]));
        assert_eq!(body["with_row_id"], true);
        assert!(body.get("use_rte").is_none());
        let filter = body["filter"].as_str().unwrap();
        assert!(filter.contains(ROW_OFFSET), "{filter}");
        let offsets = filter_row_ids(filter);
        (body, offsets)
    }

    fn legacy_blob_locations(request: &Request) -> Option<http::Response<Vec<u8>>> {
        if !request.url().path().ends_with("/blob_locations/") {
            return None;
        }
        let body: serde_json::Value =
            serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
        assert!(body["metadata_only"]["row_ids"].is_array());
        assert!(body.get("row_ids").is_none());
        Some(
            http::Response::builder()
                .status(404)
                .body(Vec::new())
                .unwrap(),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn legacy_blob_metadata_probe_recovers_after_upgrade() {
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let table = RemoteTable::new_mock(
            "my_table".into(),
            move |request| match observed.fetch_add(1, Ordering::SeqCst) {
                0 => legacy_blob_locations(&request).unwrap(),
                1 | 2 => {
                    assert!(request.url().path().ends_with("/query/"));
                    offset_descriptor_response(
                        &[(0, 10, Some((BlobKind::Packed, 4)))],
                        Some(7),
                        Some(SNAPSHOT_A),
                    )
                }
                3 => {
                    assert!(request.url().path().ends_with("/blob_locations/"));
                    http::Response::builder()
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                        .body(br#"{"metadata_only":true,"sizes":[5]}"#.to_vec())
                        .unwrap()
                }
                _ => panic!("unexpected extra metadata request"),
            },
            Some(Version::new(1, 16, 0)),
        );
        for expected in [4, 4, 5] {
            if expected == 5 {
                tokio::time::advance(BLOB_METADATA_RETRY_INTERVAL).await;
            }
            let files = table.fetch_blob_files("image", &[10]).await.unwrap();
            assert_eq!(files[0].as_ref().unwrap().size(), expected);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }

    fn assert_blob_byte_pin(request: &Request) {
        assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
        let selector = request.url().query_pairs().collect::<HashMap<_, _>>();
        assert_eq!(selector["version"], "7");
        assert_eq!(selector["branch"], "training");
    }

    #[rstest::rstest]
    #[case::metadata(200, r#"{"metadata_only":true,"sizes":[4]}"#, 2)]
    #[case::old_request(400, "missing field `row_ids` at line 1 column 95", 3)]
    #[case::old_route(404, "", 3)]
    #[case::old_locations(200, r#"{"sources":[{"url":"https://objects.example/ignored"}],"items":[{"kind":"presigned","source_index":0,"offset":0,"size":99}],"sizes":[99]}"#, 3)]
    #[tokio::test]
    async fn remote_blob_files_pin_metadata_and_fallback_across_chunks(
        #[case] status: u16,
        #[case] body: &'static str,
        #[case] expected_calls: usize,
    ) {
        let last = MAX_FETCH_BLOBS_ROW_IDS as u64;
        let calls = Arc::new(AtomicUsize::new(0));
        let captured = calls.clone();
        let mut table = RemoteTable::new_mock(
            "my_table".into(),
            move |request| {
                let path = request.url().path();
                if path.ends_with("/bytes") {
                    assert_blob_byte_pin(&request);
                    assert_eq!(path, format!("/v1/table/my_table/blob/image/{last}/bytes"));
                    let mut response = range_response(&request, b"abcd");
                    response
                        .headers_mut()
                        .insert(VERSION_HEADER, "7".parse().unwrap());
                    response
                        .headers_mut()
                        .insert(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A.parse().unwrap());
                    return response;
                }
                let selection: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                let call = captured.fetch_add(1, Ordering::SeqCst);
                assert_eq!(selection["branch"], "training");
                if call > 0 {
                    assert_eq!(selection["version"], 7);
                    assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
                }
                if path.ends_with("/query/") {
                    assert_eq!(call, 2);
                    assert_eq!(
                        filter_row_ids(selection["filter"].as_str().unwrap()),
                        [last]
                    );
                    return offset_descriptor_response(
                        &[(0, last, Some((BlobKind::Packed, 4)))],
                        Some(7),
                        Some(SNAPSHOT_A),
                    );
                }
                assert_eq!(path, "/v1/table/my_table/blob_locations/");
                assert_eq!(selection["column"], "image");
                assert!(selection.get("row_ids").is_none());
                let ids = &selection["metadata_only"]["row_ids"];
                let response = http::Response::builder()
                    .header(VERSION_HEADER, "7")
                    .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A);
                if call == 0 {
                    assert!(selection["version"].is_null());
                    assert!(!request.headers().contains_key(QUERY_SNAPSHOT_HEADER));
                    assert_eq!(ids, &serde_json::json!((0..last).collect::<Vec<_>>()));
                    let mut sizes = vec![None; MAX_FETCH_BLOBS_ROW_IDS];
                    sizes[1] = Some(0);
                    return response
                        .body(
                            serde_json::to_vec(
                                &serde_json::json!({"metadata_only":true,"sizes":sizes}),
                            )
                            .unwrap(),
                        )
                        .unwrap();
                }
                assert_eq!(call, 1);
                assert_eq!(ids, &serde_json::json!([last]));
                // An unmarked legacy body and its headers must both be ignored.
                let response = if expected_calls == 3 {
                    http::Response::builder()
                        .header(VERSION_HEADER, "9")
                        .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_B)
                } else {
                    response
                };
                response
                    .status(status)
                    .body(body.as_bytes().to_vec())
                    .unwrap()
            },
            Some(Version::new(1, 16, 0)),
        );
        table.branch = Some("training".into());
        let rows = std::iter::once(last).chain(0..=last).collect::<Vec<_>>();
        let files = table.fetch_blob_files("image", &rows).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), expected_calls);
        assert_eq!(files.len(), rows.len());
        assert_eq!(files[0].as_ref().unwrap().size(), 4);
        assert!(files[1].is_none());
        assert_eq!(files[2].as_ref().unwrap().size(), 0);
        assert_eq!(
            files
                .last()
                .unwrap()
                .as_ref()
                .unwrap()
                .read_range(1..3)
                .await
                .unwrap()
                .as_ref(),
            b"bc"
        );
    }

    const NULL_SIZE: &str = r#"{"metadata_only":true,"sizes":[null]}"#;

    #[rstest::rstest]
    #[case::forbidden(403, "access denied", Some(7), Some(SNAPSHOT_A), "access denied")]
    #[case::missing_row(
        400,
        "row id 10 does not exist",
        Some(7),
        Some(SNAPSHOT_A),
        "does not exist"
    )]
    #[case::unavailable(
        503,
        "storage unavailable",
        Some(7),
        Some(SNAPSHOT_A),
        "storage unavailable"
    )]
    #[case::short(
        200,
        r#"{"metadata_only":true,"sizes":[]}"#,
        Some(7),
        Some(SNAPSHOT_A),
        "0 sizes for 1 row"
    )]
    #[case::missing_version(200, NULL_SIZE, None, Some(SNAPSHOT_A), "x-lancedb-version")]
    #[case::wrong_version(200, NULL_SIZE, Some(8), Some(SNAPSHOT_A), "expected pinned version 7")]
    #[case::missing_identity(200, NULL_SIZE, Some(7), None, "did not verify")]
    #[case::wrong_identity(200, NULL_SIZE, Some(7), Some(SNAPSHOT_B), "did not verify")]
    #[tokio::test]
    async fn remote_blob_files_reject_metadata_errors_without_fallback(
        #[case] status: u16,
        #[case] body: &'static str,
        #[case] version: Option<u64>,
        #[case] identity: Option<&'static str>,
        #[case] expected: &str,
    ) {
        let table = RemoteTable::new_mock(
            "my_table".into(),
            move |request| {
                assert_eq!(request.url().path(), "/v1/table/my_table/blob_locations/");
                assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
                let selection: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                assert_eq!(selection["version"], 7);
                let mut response = http::Response::builder().status(status);
                if let Some(version) = version {
                    response = response.header(VERSION_HEADER, version.to_string());
                }
                if let Some(identity) = identity {
                    response = response.header(QUERY_SNAPSHOT_HEADER, identity);
                }
                response.body(body.as_bytes().to_vec()).unwrap()
            },
            Some(Version::new(1, 16, 0)),
        );
        let pinned = table
            .query_snapshot_with_identity(7, SNAPSHOT_A)
            .await
            .unwrap();
        let error = pinned.fetch_blob_files("image", &[10]).await.unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
    }

    #[tokio::test]
    async fn remote_take_blob_files_preserves_offsets_and_pins_external_probes() {
        let query_count = Arc::new(AtomicUsize::new(0));
        let captured = query_count.clone();
        let mut table = RemoteTable::new_mock(
            "my_table".into(),
            move |request| {
                if request.url().path().ends_with("/query/") {
                    let (body, offsets) = offset_query_request(&request);
                    let chunk = captured.fetch_add(1, Ordering::SeqCst);
                    if chunk == 0 {
                        assert!(body["version"].is_null());
                        assert!(request.headers().get(QUERY_SNAPSHOT_HEADER).is_none());
                        assert_eq!(offsets, (0..1024).collect::<Vec<_>>());
                    } else {
                        assert_eq!(body["version"], 7);
                        assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
                        assert_eq!(offsets, [1024]);
                    }
                    assert_eq!(body["branch"], "training");
                    let rows = offsets
                        .into_iter()
                        .rev()
                        .map(|offset| {
                            let size = match offset {
                                0 => Some((BlobKind::Packed, PAYLOAD.len() as u64)),
                                1 => Some((BlobKind::Inline, 0)),
                                1024 => Some((BlobKind::External, 0)),
                                _ => None,
                            };
                            (offset, offset + 10_000, size)
                        })
                        .collect::<Vec<_>>();
                    return offset_descriptor_response(&rows, Some(7), Some(SNAPSHOT_A));
                }
                assert_blob_byte_pin(&request);
                let path = request.url().path();
                match *request.method() {
                    http::Method::HEAD => {
                        assert_eq!(path, "/v1/table/my_table/blob/image/11024/bytes");
                        assert!(request.headers().get(header::RANGE).is_none());
                        http::Response::builder()
                            .header(header::CONTENT_LENGTH, "0")
                            .header(VERSION_HEADER, "7")
                            .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                            .body(Vec::new())
                            .unwrap()
                    }
                    http::Method::GET => {
                        assert_eq!(path, "/v1/table/my_table/blob/image/10000/bytes");
                        let mut response = range_response(&request, PAYLOAD);
                        response
                            .headers_mut()
                            .insert(VERSION_HEADER, "7".parse().unwrap());
                        response
                            .headers_mut()
                            .insert(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A.parse().unwrap());
                        response
                    }
                    _ => panic!("unexpected request to {path}"),
                }
            },
            Some(Version::new(1, 16, 0)),
        );
        table.branch = Some("training".into());
        assert!(
            table
                .take_blob_files("image", &[])
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(query_count.load(Ordering::SeqCst), 0);

        let mut offsets = (0..=1024).rev().collect::<Vec<_>>();
        offsets.push(0);
        let files = table.take_blob_files("image", &offsets).await.unwrap();
        assert_eq!(query_count.load(Ordering::SeqCst), 2);
        assert_eq!(files.len(), offsets.len());
        assert_eq!(files[0].as_ref().unwrap().size(), 0);
        assert!(files[1..1023].iter().all(Option::is_none));
        assert_eq!(files[1023].as_ref().unwrap().size(), 0);
        let first = files[1024].as_ref().unwrap();
        let duplicate = files[1025].as_ref().unwrap();
        first.seek(2).await.unwrap();
        assert_eq!(first.read().await.unwrap(), &PAYLOAD[2..]);
        assert_eq!(duplicate.tell().await.unwrap(), 0);
        assert_eq!(duplicate.read().await.unwrap(), PAYLOAD);
    }

    #[tokio::test]
    async fn remote_take_blob_files_preserves_null_parents_in_a_pinned_nested_projection() {
        let mut table = RemoteTable::new_mock(
            "my_table".into(),
            |request| {
                assert_eq!(request.url().path(), "/v1/table/my_table/query/");
                assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                assert_eq!(
                    body["columns"],
                    serde_json::json!(["info.image", ROW_OFFSET])
                );
                assert_eq!(body["version"], 7);
                // Arrow can retain a non-null child under a null struct row.
                let child = descriptors(&[
                    Some((BlobKind::Inline, 5)),
                    Some((BlobKind::Inline, 0)),
                    Some((BlobKind::Inline, 3)),
                ]);
                let field = lance_core::datatypes::BLOB_V2_DESC_FIELD
                    .clone()
                    .with_name("image");
                let info = StructArray::new(
                    vec![field].into(),
                    vec![Arc::new(child)],
                    Some(vec![false, true, true].into()),
                );
                let batch = RecordBatch::try_from_iter([
                    ("info", Arc::new(info) as Arc<dyn Array>),
                    (ROW_OFFSET, Arc::new(UInt64Array::from(vec![0, 1, 2]))),
                    (ROW_ID, Arc::new(UInt64Array::from(vec![10, 20, 30]))),
                ])
                .unwrap();
                offset_descriptor_batch_response(&batch, Some(7), Some(SNAPSHOT_A))
            },
            Some(Version::new(1, 16, 0)),
        );
        *table.version.write().await = Some(7);
        table.expected_query_snapshot = Some(SNAPSHOT_A.into());
        let files = table
            .take_blob_files("info.image", &[2, 0, 1])
            .await
            .unwrap();
        assert_eq!(
            files
                .iter()
                .map(|file| file.as_ref().map(BlobFile::size))
                .collect::<Vec<_>>(),
            [Some(3), None, Some(0)],
        );
    }

    #[tokio::test]
    async fn remote_fetch_blob_files_supports_nested_struct_and_preserves_null_parents() {
        let table =
            crate::Table::new_with_handler_version("my_table", Version::new(1, 16, 0), |request| {
                if let Some(response) = legacy_blob_locations(&request) {
                    return response;
                }
                let path = request.url().path();
                if path == "/v1/table/my_table/describe/" {
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"version":7,"schema":{"fields":[]}}"#.as_bytes().to_vec())
                        .unwrap();
                }
                assert_eq!(path, "/v1/table/my_table/query/");
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                assert_eq!(body["columns"], serde_json::json!(["info.image"]));
                // Arrow can retain a non-null child under a null struct row.
                let child = descriptors(&[
                    Some((BlobKind::Inline, 5)),
                    Some((BlobKind::Inline, 0)),
                    Some((BlobKind::Inline, 3)),
                ]);
                let field = lance_core::datatypes::BLOB_V2_DESC_FIELD
                    .clone()
                    .with_name("image");
                let info = StructArray::new(
                    vec![field].into(),
                    vec![Arc::new(child)],
                    Some(vec![false, true, true].into()),
                );
                let batch = RecordBatch::try_from_iter([
                    ("info", Arc::new(info) as Arc<dyn Array>),
                    (ROW_ID, Arc::new(UInt64Array::from(vec![10, 20, 30]))),
                ])
                .unwrap();
                offset_descriptor_batch_response(&batch, Some(7), Some(SNAPSHOT_A))
            });

        let files = table
            .fetch_blob_files("info.image", &[30, 10, 20])
            .await
            .unwrap();
        assert_eq!(
            files
                .iter()
                .map(|file| file.as_ref().map(BlobFile::size))
                .collect::<Vec<_>>(),
            [Some(3), None, Some(0)],
        );
    }

    #[rstest::rstest]
    #[case::row_ids(false)]
    #[case::offsets(true)]
    #[tokio::test]
    async fn remote_blob_files_require_the_same_snapshot_on_each_chunk(#[case] by_offset: bool) {
        let selection = (0..=MAX_FETCH_BLOBS_ROW_IDS as u64).collect::<Vec<_>>();
        for (chunk_to_change, version, identity, expected) in [
            (
                0,
                None,
                Some(SNAPSHOT_A),
                "requires x-lancedb-query-version",
            ),
            (0, Some(7), None, "requires x-lancedb-query-version"),
            (
                0,
                None,
                None,
                if by_offset {
                    "requires x-lancedb-query-version"
                } else {
                    "inconsistent snapshot metadata"
                },
            ),
            (
                1,
                None,
                Some(SNAPSHOT_A),
                "requires x-lancedb-query-version",
            ),
            (1, Some(7), None, "did not verify the query snapshot"),
            (
                1,
                Some(7),
                Some(SNAPSHOT_B),
                "did not verify the query snapshot",
            ),
            (1, Some(8), Some(SNAPSHOT_A), "expected pinned version 7"),
        ] {
            let table = RemoteTable::new_mock(
                "my_table".into(),
                move |request| {
                    if let Some(response) = legacy_blob_locations(&request) {
                        return response;
                    }
                    let (body, selected) = if by_offset {
                        offset_query_request(&request)
                    } else {
                        let body: serde_json::Value =
                            serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                                .unwrap();
                        let ids = filter_row_ids(body["filter"].as_str().unwrap());
                        (body, ids)
                    };
                    let chunk = usize::from(selected[0] != 0);
                    if chunk == 1 {
                        assert_eq!(body["version"], 7);
                        if chunk_to_change == 1 {
                            assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
                        }
                    }
                    let rows = selected
                        .into_iter()
                        .map(|value| (value, if by_offset { value + 100 } else { value }, None))
                        .collect::<Vec<_>>();
                    let (version, identity) = if chunk == chunk_to_change {
                        (version, identity)
                    } else {
                        (Some(7), Some(SNAPSHOT_A))
                    };
                    let mut response = offset_descriptor_response(&rows, version, identity);
                    if version.is_none() && identity.is_none() {
                        response
                            .headers_mut()
                            .insert(VERSION_HEADER, "7".parse().unwrap());
                    }
                    response
                },
                Some(Version::new(1, 16, 0)),
            );
            let error = if by_offset {
                table.take_blob_files("image", &selection).await
            } else {
                table.fetch_blob_files("image", &selection).await
            }
            .unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
        }
    }

    #[tokio::test]
    async fn remote_take_blob_files_rejects_missing_rows_before_opening_any_handle() {
        let table = RemoteTable::new_mock(
            "my_table".into(),
            |request| {
                // The mock only accepts queries. Resolving the External size
                // before validating the final chunk would send a HEAD here.
                let (_, offsets) = offset_query_request(&request);
                let rows = offsets
                    .into_iter()
                    .filter(|&offset| offset < 1024)
                    .map(|offset| (offset, offset + 100, Some((BlobKind::External, 0))))
                    .collect::<Vec<_>>();
                offset_descriptor_response(&rows, Some(7), Some(SNAPSHOT_A))
            },
            Some(Version::new(1, 16, 0)),
        );
        let offsets = (0..=1024).collect::<Vec<_>>();
        let error = table.take_blob_files("image", &offsets).await.unwrap_err();
        assert!(
            matches!(error, Error::InvalidInput { message } if message.contains("row offset 1024 is out of range"))
        );
    }

    #[tokio::test]
    async fn remote_take_blob_files_propagates_memwal_rejection() {
        let table = RemoteTable::new_mock(
            "my_table".into(),
            |request| {
                offset_query_request(&request);
                http::Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .body(b"WAL unsupported: the MemWAL fresh tier has no row offsets".to_vec())
                    .unwrap()
            },
            Some(Version::new(1, 16, 0)),
        );
        let error = table.take_blob_files("image", &[0]).await.unwrap_err();
        assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST));
        assert!(error.to_string().contains("MemWAL fresh tier"), "{error}");
    }

    #[rstest::rstest]
    #[case::row_ids(false)]
    #[case::offsets(true)]
    #[tokio::test]
    async fn remote_blob_files_check_snapshot_echo_on_head_and_proxy_reads(
        #[case] by_offset: bool,
    ) {
        for (kind, version, identity, expected) in [
            (
                BlobKind::External,
                None,
                Some(SNAPSHOT_A),
                "x-lancedb-version",
            ),
            (
                BlobKind::External,
                Some(7),
                Some(SNAPSHOT_B),
                "did not verify the query snapshot",
            ),
            (
                BlobKind::Packed,
                Some(8),
                Some(SNAPSHOT_A),
                "expected pinned version 7",
            ),
            (
                BlobKind::Packed,
                Some(7),
                Some(SNAPSHOT_B),
                "did not verify the query snapshot",
            ),
            (
                BlobKind::Packed,
                Some(7),
                None,
                "did not verify the query snapshot",
            ),
        ] {
            let mut table = RemoteTable::new_mock(
                "my_table".into(),
                move |request| {
                    if let Some(response) = legacy_blob_locations(&request) {
                        return response;
                    }
                    if request.url().path().ends_with("/query/") {
                        if by_offset {
                            let (body, _) = offset_query_request(&request);
                            assert_eq!(body["version"], 7);
                        }
                        let size = if kind == BlobKind::External { 0 } else { 4 };
                        return offset_descriptor_response(
                            &[(0, 10, Some((kind, size)))],
                            Some(7),
                            Some(SNAPSHOT_A),
                        );
                    }
                    assert_blob_byte_pin(&request);
                    assert_eq!(
                        request.url().path(),
                        "/v1/table/my_table/blob/image/10/bytes"
                    );
                    let mut response = if kind == BlobKind::External {
                        assert_eq!(request.method(), http::Method::HEAD);
                        http::Response::builder()
                            .header(header::CONTENT_LENGTH, "4")
                            .body(Vec::new())
                            .unwrap()
                    } else {
                        assert_eq!(request.method(), http::Method::GET);
                        range_response(&request, b"abcd")
                    };
                    if let Some(identity) = identity {
                        response
                            .headers_mut()
                            .insert(QUERY_SNAPSHOT_HEADER, identity.parse().unwrap());
                    }
                    if let Some(version) = version {
                        response
                            .headers_mut()
                            .insert(VERSION_HEADER, version.to_string().parse().unwrap());
                    }
                    response
                },
                Some(Version::new(1, 16, 0)),
            );
            table.branch = Some("training".into());
            let files = if by_offset {
                *table.version.write().await = Some(7);
                table.take_blob_files("image", &[0]).await
            } else {
                table.fetch_blob_files("image", &[10]).await
            };
            let error = if kind == BlobKind::External {
                files.unwrap_err().to_string()
            } else {
                files.unwrap()[0]
                    .as_ref()
                    .unwrap()
                    .read_range(0..2)
                    .await
                    .unwrap_err()
                    .to_string()
            };
            assert!(error.contains(expected), "{error}");
        }
    }

    #[tokio::test]
    async fn remote_take_blob_files_uses_verified_locations_for_large_ranges() {
        let resolutions = Arc::new(AtomicUsize::new(0));
        let captured = resolutions.clone();
        let mut table = RemoteTable::new_mock_with_version_and_config(
            "my_table".into(),
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    assert!(request.headers().get("x-api-key").is_none());
                    assert!(request.headers().get(QUERY_SNAPSHOT_HEADER).is_none());
                    assert_eq!(request.headers()[header::RANGE], "bytes=2-5");
                    // Raw object storage only replies with its physical range.
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, "bytes 2-5/8")
                        .body(b"ABCD".to_vec())
                        .unwrap();
                }
                assert_eq!(request.headers()["x-api-key"], "fixture-0");
                if request.url().path().ends_with("/query/") {
                    let (body, offsets) = offset_query_request(&request);
                    assert_eq!(body["branch"], "training");
                    assert_eq!(offsets, [4]);
                    return offset_descriptor_response(
                        &[(4, 30, Some((BlobKind::Packed, 4)))],
                        Some(7),
                        Some(SNAPSHOT_A),
                    );
                }
                if request.url().path().ends_with("/blob_locations/") {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["row_ids"], serde_json::json!([30]));
                    assert_eq!(body["version"], 7);
                    assert_eq!(body["branch"], "training");
                    assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
                    // The first URL expires before the direct read. Refresh must
                    // preserve the same pin and physical range authorization.
                    let expires = if captured.fetch_add(1, Ordering::SeqCst) == 0 {
                        1
                    } else {
                        4102444800u64
                    };
                    let mut response = blob_locations_json(
                        serde_json::json!({
                            "sources": [{"url": "https://objects.example/sidecar.blob?sig=fixture", "expires_at_unix_secs": expires}],
                            "items": [{"kind": "presigned", "source_index": 0, "offset": 2, "size": 4}]
                        }),
                        7,
                    );
                    response
                        .headers_mut()
                        .insert(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A.parse().unwrap());
                    return response;
                }
                assert_eq!(
                    request.url().path(),
                    "/v1/table/my_table/blob/image/30/bytes"
                );
                assert_blob_byte_pin(&request);
                assert_eq!(request.headers()[header::RANGE], "bytes=1-2");
                let mut response = range_response(&request, b"ABCD");
                response
                    .headers_mut()
                    .insert(VERSION_HEADER, "7".parse().unwrap());
                response
                    .headers_mut()
                    .insert(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A.parse().unwrap());
                response
            },
            Some(Version::new(1, 16, 0)),
            crate::remote::ClientConfig {
                header_provider: Some(Arc::new(RotatingBlobHeaders(Arc::new(AtomicUsize::new(0))))),
                ..Default::default()
            },
        );
        table.branch = Some("training".into());
        table.client.blob_presign_threshold_bytes = 4;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);

        let files = table.take_blob_files("image", &[4]).await.unwrap();
        let file = files[0].as_ref().unwrap();
        assert_eq!(resolutions.load(Ordering::SeqCst), 1);
        assert_eq!(file.read_range(1..3).await.unwrap().as_ref(), b"BC");
        assert_eq!(resolutions.load(Ordering::SeqCst), 1);
        assert_eq!(file.read_range(0..4).await.unwrap().as_ref(), b"ABCD");
        assert_eq!(resolutions.load(Ordering::SeqCst), 2);
    }

    /// A table whose query route answers `_rowid` takes from `rows` and whose
    /// byte routes serve [`PAYLOAD`]. Takes return rows in reverse order, and
    /// report `query_version` in `x-lancedb-version` when it is set.
    fn mock_take_blob_table(
        rows: Vec<(u64, Option<(BlobKind, u64)>)>,
        query_version: Option<&'static str>,
    ) -> (
        RemoteTable<crate::remote::client::test_utils::MockSender>,
        Arc<StdMutex<Vec<TakeMockRequest>>>,
    ) {
        let requests = Arc::new(StdMutex::new(Vec::new()));
        let captured = requests.clone();
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                if let Some(response) = legacy_blob_locations(&request) {
                    return response;
                }
                let path = request.url().path().to_string();
                if path == "/v1/table/my_table/query/" {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["columns"], serde_json::json!(["image"]));
                    assert_eq!(body["with_row_id"], serde_json::json!(true));
                    assert_eq!(body["use_rte"], serde_json::json!(false));
                    let requested = filter_row_ids(body["filter"].as_str().unwrap());
                    let requested_version = body["version"].as_u64();
                    captured.lock().unwrap().push(TakeMockRequest::Query {
                        row_ids: requested.clone(),
                        version: body["version"].as_u64(),
                    });
                    let taken = rows
                        .iter()
                        .rev()
                        .filter(|(row_id, _)| requested.contains(row_id))
                        .collect::<Vec<_>>();
                    let batch = RecordBatch::try_from_iter([
                        (
                            "image",
                            Arc::new(descriptors(
                                &taken.iter().map(|(_, row)| *row).collect::<Vec<_>>(),
                            )) as Arc<dyn Array>,
                        ),
                        (
                            ROW_ID,
                            Arc::new(UInt64Array::from_iter_values(
                                taken.iter().map(|(row_id, _)| *row_id),
                            )) as Arc<dyn Array>,
                        ),
                    ])
                    .unwrap();
                    let mut body = Vec::new();
                    let mut writer =
                        arrow_ipc::writer::FileWriter::try_new(&mut body, &batch.schema()).unwrap();
                    writer.write(&batch).unwrap();
                    writer.finish().unwrap();
                    drop(writer);
                    let mut response = http::Response::builder().status(200);
                    if let Some(version) = requested_version {
                        response = response.header(VERSION_HEADER, version.to_string());
                    } else if let Some(version) = query_version {
                        response = response.header(VERSION_HEADER, version);
                    }
                    return response.body(body).unwrap();
                }
                if path == "/v1/table/my_table/describe/" {
                    captured.lock().unwrap().push(TakeMockRequest::Describe);
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"version":9,"schema":{"fields":[]}}"#.as_bytes().to_vec())
                        .unwrap();
                }
                let row_id = path
                    .strip_prefix("/v1/table/my_table/blob/image/")
                    .and_then(|rest| rest.strip_suffix("/bytes"))
                    .unwrap_or_else(|| panic!("unexpected path: {path}"))
                    .parse()
                    .unwrap();
                captured.lock().unwrap().push(TakeMockRequest::Range {
                    row_id,
                    range: request.headers()[header::RANGE]
                        .to_str()
                        .unwrap()
                        .to_string(),
                    version: request
                        .url()
                        .query_pairs()
                        .find(|(name, _)| name == "version")
                        .map(|(_, value)| value.into_owned()),
                });
                range_response(&request, PAYLOAD)
            },
            Some(Version::new(0, 5, 0)),
        );
        (table, requests)
    }

    #[tokio::test]
    async fn remote_blob_ranges_preserve_order_nulls_and_empty_ranges() {
        let (table, requests) = mock_take_blob_table(
            vec![
                (10, Some((BlobKind::Inline, PAYLOAD.len() as u64))),
                (20, None),
                (30, Some((BlobKind::Packed, PAYLOAD.len() as u64))),
                (40, Some((BlobKind::Inline, 0))),
            ],
            Some("7"),
        );

        let ranges = table
            .fetch_blob_ranges(
                "image",
                &[
                    BlobRangeRequest::new(30, 6, 5),
                    BlobRangeRequest::new(10, 0, 3),
                    BlobRangeRequest::new(20, 0, 1),
                    BlobRangeRequest::new(10, 2, 2),
                    BlobRangeRequest::new(40, 0, 0),
                    BlobRangeRequest::new(10, PAYLOAD.len() as u64, 0),
                    BlobRangeRequest::new(30, 6, 5),
                ],
            )
            .await
            .unwrap();

        assert_eq!(
            ranges,
            LargeBinaryArray::from(vec![
                Some(&PAYLOAD[6..11]),
                Some(&PAYLOAD[0..3]),
                None,
                Some(&PAYLOAD[2..4]),
                Some(b"".as_slice()),
                Some(b"".as_slice()),
                Some(&PAYLOAD[6..11]),
            ])
        );
        let requests = requests.lock().unwrap();
        assert_eq!(
            requests[0],
            TakeMockRequest::Query {
                row_ids: vec![10, 20, 30, 40],
                version: None,
            }
        );
        // Only nonempty, non-null ranges are read, at the descriptor take's version.
        let reads = requests[1..]
            .iter()
            .map(|request| match request {
                TakeMockRequest::Range {
                    row_id,
                    range,
                    version,
                } => {
                    assert_eq!(version.as_deref(), Some("7"));
                    (*row_id, range.as_str())
                }
                other => panic!("unexpected request: {other:?}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(
            reads,
            [
                (30, "bytes=6-10"),
                (10, "bytes=0-2"),
                (10, "bytes=2-3"),
                (30, "bytes=6-10")
            ]
        );
    }

    #[tokio::test]
    async fn remote_blob_ranges_reject_missing_rows_and_invalid_ranges() {
        for (ranges, message) in [
            (
                vec![
                    BlobRangeRequest::new(10, 0, 1),
                    BlobRangeRequest::new(99, 0, 1),
                ],
                "only 1 exist",
            ),
            (vec![BlobRangeRequest::new(10, 35, 2)], "exceeds blob size"),
            (vec![BlobRangeRequest::new(10, 37, 0)], "exceeds blob size"),
            (
                vec![BlobRangeRequest::new(10, u64::MAX, 1)],
                "overflows u64",
            ),
            (
                vec![BlobRangeRequest::new(20, u64::MAX, 1)],
                "overflows u64",
            ),
        ] {
            let (table, requests) = mock_take_blob_table(
                vec![
                    (10, Some((BlobKind::Inline, PAYLOAD.len() as u64))),
                    (20, None),
                ],
                Some("7"),
            );
            let error = table.fetch_blob_ranges("image", &ranges).await.unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
            // Missing rows and invalid ranges fail without reading any bytes.
            assert!(matches!(error, Error::InvalidInput { .. }));
            assert_eq!(
                requests.lock().unwrap().len(),
                usize::from(!message.contains("overflows"))
            );
        }
    }

    #[tokio::test]
    async fn remote_blob_ranges_keep_producing_query_identity_from_first_request() {
        const IDENTITY: &str =
            "v1:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let calls = Arc::new(StdMutex::new(Vec::new()));
        let captured = calls.clone();
        let table = RemoteTable::new_mock(
            "my_table".into(),
            move |request| {
                assert_eq!(
                    request.url().path(),
                    "/v1/table/my_table/fetch_blob_ranges/"
                );
                assert_eq!(
                    request.headers()[super::super::QUERY_SNAPSHOT_HEADER],
                    IDENTITY
                );
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                assert_eq!(body["version"], 42);
                let rows = body["ranges"].as_array().unwrap().len();
                captured.lock().unwrap().push(rows);
                let batch = RecordBatch::try_from_iter([(
                    "value",
                    Arc::new(LargeBinaryArray::from(vec![Some(b"A".as_slice()); rows]))
                        as Arc<dyn Array>,
                )])
                .unwrap();
                let mut bytes = Vec::new();
                let mut writer =
                    arrow_ipc::writer::StreamWriter::try_new(&mut bytes, &batch.schema()).unwrap();
                writer.write(&batch).unwrap();
                writer.finish().unwrap();
                drop(writer);
                http::Response::builder()
                    .status(200)
                    .header("content-type", "application/vnd.apache.arrow.stream")
                    .header(VERSION_HEADER, "42")
                    .header(super::super::QUERY_SNAPSHOT_HEADER, IDENTITY)
                    .body(bytes)
                    .unwrap()
            },
            Some(Version::new(1, 13, 0)),
        );
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-ranges", "1".parse().unwrap());
        table.seed_blob_ranges_capability(&headers);
        let snapshot = table
            .query_snapshot_with_identity(42, IDENTITY)
            .await
            .unwrap();
        let ranges = snapshot
            .fetch_blob_ranges("image", &[BlobRangeRequest::new(10, 0, 1); 1025])
            .await
            .unwrap();
        assert_eq!(
            ranges,
            LargeBinaryArray::from(vec![Some(b"A".as_slice()); 1025])
        );
        assert_eq!(*calls.lock().unwrap(), [1024, 1]);
        assert!(table.snapshot_read_state().await.version.is_none());
    }

    #[tokio::test]
    async fn remote_blob_ranges_cancel_releases_the_only_request_permit() {
        use std::sync::atomic::AtomicUsize;
        let entered = Arc::new(tokio::sync::Notify::new());
        let started = entered.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let captured = calls.clone();
        let table = Arc::new(RemoteTable::new_mock_with_version_and_config(
            "my_table".into(),
            move |request| {
                assert!(request.url().path().ends_with("/fetch_blob_ranges/"));
                if captured.fetch_add(1, Ordering::SeqCst) == 0 {
                    started.notify_one();
                    http::Response::builder()
                        .status(200)
                        .header("content-type", "application/vnd.apache.arrow.stream")
                        .header(VERSION_HEADER, "7")
                        .header(
                            super::super::QUERY_SNAPSHOT_HEADER,
                            format!("v1:{}", "a".repeat(64)),
                        )
                        .body(reqwest::Body::wrap_stream(futures::stream::pending::<
                            std::result::Result<Bytes, std::io::Error>,
                        >()))
                        .unwrap()
                } else {
                    http::Response::builder()
                        .status(400)
                        .header("x-lancedb-error-code", "invalid_input")
                        .body(reqwest::Body::from(
                            r#"{"error":"range exceeds blob size"}"#,
                        ))
                        .unwrap()
                }
            },
            Some(Version::new(1, 13, 0)),
            crate::remote::ClientConfig {
                blob_request_concurrency: Some(1),
                ..Default::default()
            },
        ));
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-ranges", "1".parse().unwrap());
        table.seed_blob_ranges_capability(&headers);
        let reader_table = table.clone();
        let reader = tokio::spawn(async move {
            reader_table
                .fetch_blob_ranges("image", &[BlobRangeRequest::new(10, 0, 1); 1025])
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .unwrap();
        reader.abort();
        assert!(reader.await.unwrap_err().is_cancelled());
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            table.fetch_blob_ranges("image", &[BlobRangeRequest::new(10, 0, 1)]),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(matches!(error, Error::InvalidInput { .. }));
        assert!(error.to_string().contains("range exceeds blob size"));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn remote_blob_ranges_reject_overflow_before_http() {
        let (table, requests) = mock_take_blob_table(vec![], Some("7"));
        let error = table
            .fetch_blob_ranges("image", &[BlobRangeRequest::new(20, u64::MAX, 1)])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("overflows u64"), "{error}");
        assert!(requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn remote_blob_files_reject_unverified_descriptor_identity_before_values() {
        const EXPECTED: &str =
            "v1:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        const OTHER: &str = "v1:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
        for response_identity in [None, Some(OTHER)] {
            let range_requests = Arc::new(AtomicUsize::new(0));
            let captured_ranges = range_requests.clone();
            let table = RemoteTable::new_mock(
                "my_table".to_string(),
                move |request| {
                    if let Some(response) = legacy_blob_locations(&request) {
                        return response;
                    }
                    let path = request.url().path().to_string();
                    if path == "/v1/table/my_table/query/" {
                        // Row 20 is NULL and row 40 is empty, so an unverified
                        // result could escape without any payload request.
                        assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], EXPECTED);
                        let body: serde_json::Value =
                            serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                                .unwrap();
                        assert_eq!(filter_row_ids(body["filter"].as_str().unwrap()), [20, 40]);
                        let batch = RecordBatch::try_from_iter([
                            (
                                "image",
                                Arc::new(descriptors(&[None, Some((BlobKind::Inline, 0))]))
                                    as Arc<dyn Array>,
                            ),
                            (
                                ROW_ID,
                                Arc::new(UInt64Array::from_iter_values([20, 40])) as Arc<dyn Array>,
                            ),
                        ])
                        .unwrap();
                        let mut body = Vec::new();
                        let mut writer =
                            arrow_ipc::writer::FileWriter::try_new(&mut body, &batch.schema())
                                .unwrap();
                        writer.write(&batch).unwrap();
                        writer.finish().unwrap();
                        drop(writer);
                        let mut response = http::Response::builder()
                            .status(200)
                            .header(VERSION_HEADER, "42");
                        if let Some(identity) = response_identity {
                            response = response.header(QUERY_SNAPSHOT_HEADER, identity);
                        }
                        return response.body(body).unwrap();
                    }
                    if path.starts_with("/v1/table/my_table/blob/") {
                        captured_ranges.fetch_add(1, Ordering::SeqCst);
                        panic!("descriptor verification must fail before any payload read");
                    }
                    panic!("unexpected path: {path}");
                },
                Some(Version::new(0, 5, 0)),
            );
            let snapshot = table
                .query_snapshot_with_identity(42, EXPECTED)
                .await
                .unwrap();

            let error = snapshot
                .fetch_blob_files("image", &[20, 40])
                .await
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("did not verify the query snapshot identity"),
                "{error}"
            );
            assert_eq!(range_requests.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn remote_blob_ranges_accept_empty_requests_without_http() {
        let (table, requests) = mock_take_blob_table(vec![], Some("7"));
        let ranges = table.fetch_blob_ranges("image", &[]).await.unwrap();
        assert!(ranges.is_empty());
        assert!(requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn remote_blob_files_are_sized_from_one_descriptor_take() {
        let payload_size = PAYLOAD.len() as u64;
        let (table, requests) = mock_take_blob_table(
            vec![
                (10, Some((BlobKind::Inline, payload_size))),
                (20, None),
                (30, Some((BlobKind::Inline, 0))),
                (40, Some((BlobKind::Packed, payload_size))),
                (50, Some((BlobKind::Dedicated, payload_size))),
                (60, Some((BlobKind::External, 0))),
            ],
            Some("7"),
        );

        // Reordered and duplicated row ids come back in request order.
        let files = table
            .fetch_blob_files_impl("image", &[60, 10, 20, 30, 40, 50, 10])
            .await
            .unwrap();

        let sizes = files
            .iter()
            .map(|file| file.as_ref().map(BlobFile::size))
            .collect::<Vec<_>>();
        assert_eq!(
            sizes,
            [
                Some(payload_size),
                Some(payload_size),
                None,
                Some(0),
                Some(payload_size),
                Some(payload_size),
                Some(payload_size),
            ]
        );
        // One take, then a probe for the external blob that recorded no size.
        assert_eq!(
            requests.lock().unwrap().as_slice(),
            [
                TakeMockRequest::Query {
                    row_ids: vec![10, 20, 30, 40, 50, 60],
                    version: None,
                },
                TakeMockRequest::Range {
                    row_id: 60,
                    range: "bytes=0-0".into(),
                    version: Some("7".into()),
                },
            ]
        );

        // Sized handles read the version the take read.
        assert_eq!(
            files[1].as_ref().unwrap().read_range(5..12).await.unwrap(),
            &PAYLOAD[5..12]
        );
        assert!(files[3].as_ref().unwrap().read().await.unwrap().is_empty());
        assert_eq!(
            requests.lock().unwrap().last().unwrap(),
            &TakeMockRequest::Range {
                row_id: 10,
                range: "bytes=5-11".into(),
                version: Some("7".into()),
            }
        );
    }

    #[tokio::test]
    async fn remote_blob_files_take_every_chunk_at_the_first_version() {
        let row_ids = (0..MAX_FETCH_BLOBS_ROW_IDS as u64 + 1).collect::<Vec<_>>();
        let (table, requests) = mock_take_blob_table(
            row_ids.iter().map(|row_id| (*row_id, None)).collect(),
            Some("7"),
        );

        let files = table
            .fetch_blob_files_impl("image", &row_ids)
            .await
            .unwrap();

        assert_eq!(files.len(), row_ids.len());
        let versions = requests
            .lock()
            .unwrap()
            .iter()
            .map(|request| match request {
                TakeMockRequest::Query { row_ids, version } => (row_ids.len(), *version),
                other => panic!("unexpected request: {other:?}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(versions, [(MAX_FETCH_BLOBS_ROW_IDS, None), (1, Some(7))]);
    }

    #[tokio::test]
    async fn remote_blob_files_retake_at_the_described_version_when_a_take_does_not_report_it() {
        let payload_size = PAYLOAD.len() as u64;
        let (table, requests) =
            mock_take_blob_table(vec![(10, Some((BlobKind::Inline, payload_size)))], None);

        let file = table
            .fetch_blob_files_impl("image", &[10])
            .await
            .unwrap()
            .pop()
            .flatten()
            .unwrap();
        file.read_range(0..4).await.unwrap();

        // The unversioned take is repeated at the described version.
        assert_eq!(
            requests.lock().unwrap().as_slice(),
            [
                TakeMockRequest::Query {
                    row_ids: vec![10],
                    version: None,
                },
                TakeMockRequest::Describe,
                TakeMockRequest::Query {
                    row_ids: vec![10],
                    version: Some(9),
                },
                TakeMockRequest::Range {
                    row_id: 10,
                    range: "bytes=0-3".into(),
                    version: Some("9".into()),
                },
            ]
        );
    }

    #[tokio::test]
    async fn remote_blob_files_take_at_the_checked_out_version() {
        let payload_size = PAYLOAD.len() as u64;
        let (table, requests) = mock_take_blob_table(
            vec![(10, Some((BlobKind::Inline, payload_size)))],
            Some("7"),
        );
        table.checkout(9).await.unwrap();
        requests.lock().unwrap().clear();

        table.fetch_blob_files_impl("image", &[10]).await.unwrap();

        assert_eq!(
            requests.lock().unwrap().as_slice(),
            [TakeMockRequest::Query {
                row_ids: vec![10],
                version: Some(9),
            }]
        );
    }

    #[tokio::test]
    async fn remote_blob_files_reject_row_ids_missing_from_the_take() {
        let (table, requests) = mock_take_blob_table(vec![(10, None)], Some("7"));

        let error = table
            .fetch_blob_files_impl("image", &[10, 99])
            .await
            .unwrap_err();

        assert!(matches!(error, Error::InvalidInput { .. }), "{error}");
        assert!(error.to_string().contains("only 1 exist"), "{error}");
        assert_eq!(requests.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn remote_blob_files_reject_a_non_blob_column() {
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            |request| {
                if let Some(response) = legacy_blob_locations(&request) {
                    return response;
                }
                assert_eq!(request.url().path(), "/v1/table/my_table/query/");
                let batch = RecordBatch::try_from_iter([
                    (
                        "id",
                        Arc::new(arrow_array::Int64Array::from(vec![1])) as Arc<dyn Array>,
                    ),
                    (
                        ROW_ID,
                        Arc::new(UInt64Array::from(vec![10])) as Arc<dyn Array>,
                    ),
                ])
                .unwrap();
                let mut body = Vec::new();
                let mut writer =
                    arrow_ipc::writer::FileWriter::try_new(&mut body, &batch.schema()).unwrap();
                writer.write(&batch).unwrap();
                writer.finish().unwrap();
                drop(writer);
                http::Response::builder().status(200).body(body).unwrap()
            },
            Some(Version::new(0, 5, 0)),
        );

        let error = table.fetch_blob_files_impl("id", &[10]).await.unwrap_err();

        assert!(matches!(error, Error::InvalidInput { .. }), "{error}");
        assert!(
            error.to_string().contains("'id' is not a blob column"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn remote_blob_file_reads_the_requested_range() {
        let requests = Arc::new(StdMutex::new(Vec::new()));
        let table = mock_remote_blob_table(requests.clone());
        let file = table
            .probe_files("image", &[10])
            .await
            .unwrap()
            .pop()
            .flatten()
            .unwrap();

        assert_eq!(file.read_range(5..12).await.unwrap(), &PAYLOAD[5..12]);
        assert!(requests.lock().unwrap().contains(&"bytes=5-11".to_string()));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn blob_requests_are_bounded_across_handles() {
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let table = RemoteTable::new_mock_with_version_and_config(
            "my_table".to_string(),
            {
                let in_flight = in_flight.clone();
                let max_in_flight = max_in_flight.clone();
                move |request| {
                    let range = request.headers().get(header::RANGE).unwrap();
                    if range != "bytes=0-0" {
                        let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                        max_in_flight.fetch_max(now, Ordering::SeqCst);
                        std::thread::sleep(Duration::from_millis(20));
                        in_flight.fetch_sub(1, Ordering::SeqCst);
                    }
                    range_response(&request, PAYLOAD)
                }
            },
            Some(Version::new(0, 5, 0)),
            crate::remote::ClientConfig {
                blob_request_concurrency: Some(3),
                ..Default::default()
            },
        );
        let files = table
            .probe_files("image", &(0..16).collect::<Vec<_>>())
            .await
            .unwrap();
        let start = Arc::new(tokio::sync::Barrier::new(files.len() + 1));
        let reads = files.into_iter().map(|file| {
            let start = start.clone();
            tokio::spawn(async move {
                start.wait().await;
                file.unwrap().read_range(1..2).await
            })
        });
        let reads = reads.collect::<Vec<_>>();
        start.wait().await;
        for result in futures::future::join_all(reads).await {
            assert_eq!(result.unwrap().unwrap(), &PAYLOAD[1..2]);
        }
        let max = max_in_flight.load(Ordering::SeqCst);
        assert!(max > 1, "reads never overlapped");
        assert!(
            max <= 3,
            "{max} blob requests exceeded the configured limit"
        );
    }

    #[tokio::test]
    async fn partial_reads_release_slots_for_other_handles() {
        let table = RemoteTable::new_mock_with_version_and_config(
            "my_table".to_string(),
            |request| range_response(&request, PAYLOAD),
            Some(Version::new(0, 5, 0)),
            crate::remote::ClientConfig {
                blob_request_concurrency: Some(1),
                ..Default::default()
            },
        );
        let files = table.probe_files("image", &[10, 20]).await.unwrap();
        let reads = files
            .iter()
            .map(|file| file.as_ref().unwrap().read_up_to(1));
        let results =
            tokio::time::timeout(Duration::from_secs(1), futures::future::join_all(reads))
                .await
                .expect("an idle partial response held the only connection slot");
        for result in results {
            assert_eq!(result.unwrap(), &PAYLOAD[..1]);
        }
    }

    #[tokio::test]
    async fn blob_retry_error_includes_last_status() {
        let table = RemoteTable::new_mock_with_version_and_config(
            "my_table".to_string(),
            |request| {
                if request.headers().get(header::RANGE).unwrap() == "bytes=0-0" {
                    range_response(&request, PAYLOAD)
                } else {
                    http::Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .body(Vec::new())
                        .unwrap()
                }
            },
            Some(Version::new(0, 5, 0)),
            crate::remote::ClientConfig {
                retry_config: crate::remote::RetryConfig {
                    retries: Some(1),
                    ..Default::default()
                },
                ..Default::default()
            },
        );
        let file = table.probe_files("image", &[10]).await.unwrap();
        let error = file[0]
            .as_ref()
            .unwrap()
            .read_range(1..2)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("503"), "got: {error}");
    }

    #[tokio::test]
    async fn remote_blob_file_reads_the_probed_version_after_table_changes() {
        let changed = Arc::new(AtomicBool::new(false));
        let requests = Arc::new(StdMutex::new(Vec::new()));
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            {
                let changed = changed.clone();
                let requests = requests.clone();
                move |request| {
                    let range = request
                        .headers()
                        .get(header::RANGE)
                        .unwrap()
                        .to_str()
                        .unwrap();
                    let version = request
                        .url()
                        .query_pairs()
                        .find(|(name, _)| name == "version")
                        .map(|(_, value)| value.into_owned());
                    requests
                        .lock()
                        .unwrap()
                        .push((range.to_string(), version.clone()));
                    if changed.load(Ordering::SeqCst) && version.as_deref() != Some("5") {
                        return http::Response::builder()
                            .status(StatusCode::BAD_REQUEST)
                            .body(b"row id is absent from the latest version".to_vec())
                            .unwrap();
                    }
                    range_response(&request, PAYLOAD)
                }
            },
            Some(Version::new(0, 5, 0)),
        );

        let file = table
            .probe_files("image", &[10])
            .await
            .unwrap()
            .pop()
            .flatten()
            .unwrap();
        changed.store(true, Ordering::SeqCst);

        assert_eq!(file.read_range(5..9).await.unwrap(), &PAYLOAD[5..9]);
        assert_eq!(file.read_up_to(4).await.unwrap(), &PAYLOAD[..4]);
        file.seek(10).await.unwrap();
        assert_eq!(file.read().await.unwrap(), &PAYLOAD[10..]);

        assert_eq!(
            requests.lock().unwrap().as_slice(),
            [
                ("bytes=0-0".to_string(), None),
                ("bytes=5-8".to_string(), Some("5".to_string())),
                (
                    format!("bytes=0-{}", PAYLOAD.len() - 1),
                    Some("5".to_string())
                ),
            ]
        );
    }

    #[tokio::test]
    async fn remote_blob_file_keeps_the_open_timeline_after_parent_checkout() {
        let range_requests = Arc::new(StdMutex::new(Vec::new()));
        let captured = range_requests.clone();
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"version":5,"schema":{"fields":[]}}"#.as_bytes().to_vec())
                    .unwrap(),
                "/v1/table/my_table/blob/image/10/bytes" => {
                    captured.lock().unwrap().push((
                        request.url().query().unwrap_or_default().to_string(),
                        request.headers().clone(),
                    ));
                    range_response(&request, PAYLOAD)
                }
                path => panic!("unexpected path: {path}"),
            },
            Some(Version::new(0, 5, 0)),
        );

        table.checkout(5).await.unwrap();
        let file = table
            .probe_files("image", &[10])
            .await
            .unwrap()
            .pop()
            .flatten()
            .unwrap();
        table.checkout_latest().await.unwrap();
        file.read_range(5..12).await.unwrap();

        let requests = range_requests.lock().unwrap();
        let (query, headers) = requests.last().unwrap();
        assert!(query.contains("version=5"));
        assert!(!headers.contains_key("x-lancedb-min-timestamp"));
    }

    #[tokio::test]
    async fn remote_blob_file_reuses_prefetched_bytes_across_reads_and_seeks() {
        let requests = Arc::new(StdMutex::new(Vec::new()));
        let table = mock_remote_blob_table(requests.clone());
        let file = table
            .probe_files("image", &[10])
            .await
            .unwrap()
            .pop()
            .flatten()
            .unwrap();

        assert_eq!(file.read_up_to(4).await.unwrap(), b"0123".as_slice());
        assert_eq!(file.read_up_to(3).await.unwrap(), b"456".as_slice());
        file.seek(20).await.unwrap();
        assert_eq!(file.read_up_to(4).await.unwrap(), &PAYLOAD[20..24]);
        assert_eq!(file.tell().await.unwrap(), 24);
        assert_eq!(
            requests.lock().unwrap().as_slice(),
            ["bytes=0-0", &format!("bytes=0-{}", PAYLOAD.len() - 1)]
        );
    }

    #[tokio::test]
    async fn remote_buffer_boundaries_and_disabled_read_ahead() {
        let requests = Arc::new(StdMutex::new(Vec::new()));
        let table = mock_remote_blob_table(requests.clone());
        let file = table
            .probe_files("image", &[10])
            .await
            .unwrap()
            .pop()
            .flatten()
            .unwrap();
        file.set_buffer_size(4).await.unwrap();
        assert_eq!(file.read_up_to(3).await.unwrap(), &PAYLOAD[..3]);
        assert_eq!(file.read_up_to(3).await.unwrap(), &PAYLOAD[3..6]);
        file.seek(5).await.unwrap();
        assert_eq!(file.read_up_to(2).await.unwrap(), &PAYLOAD[5..7]);
        assert_eq!(file.read_range(5..6).await.unwrap(), &PAYLOAD[5..6]);
        assert_eq!(file.tell().await.unwrap(), 7);
        file.set_buffer_size(0).await.unwrap();
        assert_eq!(file.read_up_to(1).await.unwrap(), &PAYLOAD[7..8]);
        assert_eq!(file.read_up_to(1).await.unwrap(), &PAYLOAD[8..9]);
        assert_eq!(
            requests.lock().unwrap().as_slice(),
            [
                "bytes=0-0",
                "bytes=0-3",
                "bytes=4-7",
                "bytes=5-5",
                "bytes=7-7",
                "bytes=8-8"
            ]
        );
    }

    #[tokio::test]
    async fn remote_blob_files_allow_an_empty_blob_without_a_version_header() {
        let requests = Arc::new(StdMutex::new(Vec::new()));
        let table = mock_remote_blob_table(requests.clone());

        let mut files = table.probe_files("image", &[10, 20, 30]).await.unwrap();

        assert_eq!(files.len(), 3);
        assert!(files[1].is_none());
        let empty = files[2].take().unwrap();
        assert_eq!(empty.size(), 0);
        let probe_requests = requests.lock().unwrap().len();
        assert!(empty.read_range(0..0).await.unwrap().is_empty());
        assert!(empty.read().await.unwrap().is_empty());
        assert_eq!(requests.lock().unwrap().len(), probe_requests);
        let nonempty = files[0].take().unwrap();
        assert_eq!(nonempty.size(), PAYLOAD.len() as u64);
    }

    #[tokio::test]
    async fn remote_blob_files_reject_unsatisfied_probe_for_nonempty_blob() {
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            |_| {
                http::Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(header::CONTENT_RANGE, "bytes */36")
                    .body(Vec::new())
                    .unwrap()
            },
            Some(Version::new(0, 5, 0)),
        );

        let error = table.probe_files("image", &[10]).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("blob size probe returned HTTP 416 for a 36-byte blob"),
            "got: {error}"
        );
    }

    #[tokio::test]
    async fn remote_blob_files_reject_a_self_contradictory_probe_response() {
        // A zero-length blob must use `416 Content-Range: bytes */0`.
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            |_| {
                http::Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(header::CONTENT_RANGE, "bytes 0-0/0")
                    .body(vec![0u8])
                    .unwrap()
            },
            Some(Version::new(0, 5, 0)),
        );

        let error = table.probe_files("image", &[10]).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("blob size probe returned an invalid Content-Range header"),
            "got: {error}"
        );
    }

    #[tokio::test]
    async fn remote_blob_files_reject_a_probe_without_a_version() {
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            |request| {
                let mut response = range_response(&request, PAYLOAD);
                response.headers_mut().remove(VERSION_HEADER);
                response
            },
            Some(Version::new(0, 5, 0)),
        );

        let error = table.probe_files("image", &[10]).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("missing or invalid x-lancedb-version"),
            "got: {error}"
        );
    }

    #[tokio::test]
    async fn remote_blob_files_reject_unsupported_server_version() {
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            |_| -> http::Response<String> {
                panic!("old servers must be rejected before a range request")
            },
            Some(Version::new(0, 4, 9)),
        );
        let error = table
            .fetch_blob_files_impl("image", &[10])
            .await
            .unwrap_err();
        assert!(matches!(error, Error::NotSupported { .. }));
        assert!(error.to_string().contains("0.5.0"));
    }

    #[tokio::test]
    async fn remote_blob_file_rejects_mismatched_content_range() {
        let requests = Arc::new(StdMutex::new(Vec::new()));
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            {
                let requests = requests.clone();
                move |request| {
                    let range = request
                        .headers()
                        .get(header::RANGE)
                        .unwrap()
                        .to_str()
                        .unwrap()
                        .to_string();
                    requests.lock().unwrap().push(range.clone());
                    if range == "bytes=0-0" {
                        return range_response(&request, PAYLOAD);
                    }
                    http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(
                            header::CONTENT_RANGE,
                            format!("bytes 6-12/{}", PAYLOAD.len()),
                        )
                        .body(PAYLOAD[6..=12].to_vec())
                        .unwrap()
                }
            },
            Some(Version::new(0, 5, 0)),
        );
        let file = table
            .probe_files("image", &[10])
            .await
            .unwrap()
            .pop()
            .flatten()
            .unwrap();

        let error = file.read_range(5..12).await.unwrap_err();
        assert!(
            error.to_string().contains("expected Content-Range"),
            "got: {error}"
        );
    }

    #[tokio::test]
    async fn remote_blob_file_rejects_short_response_body() {
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                let range = request
                    .headers()
                    .get(header::RANGE)
                    .unwrap()
                    .to_str()
                    .unwrap();
                if range == "bytes=0-0" {
                    return range_response(&request, PAYLOAD);
                }
                http::Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(
                        header::CONTENT_RANGE,
                        format!("bytes 5-11/{}", PAYLOAD.len()),
                    )
                    .body(PAYLOAD[5..=7].to_vec())
                    .unwrap()
            },
            Some(Version::new(0, 5, 0)),
        );
        let file = table
            .probe_files("image", &[10])
            .await
            .unwrap()
            .pop()
            .flatten()
            .unwrap();

        let error = file.read_range(5..12).await.unwrap_err();
        assert!(
            error.to_string().contains("returned 3 bytes, expected 7"),
            "got: {error}"
        );
    }

    #[tokio::test]
    async fn remote_blob_file_failed_read_preserves_cursor_and_retries_fresh() {
        let read_requests = Arc::new(AtomicUsize::new(0));
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            {
                let read_requests = read_requests.clone();
                move |request| {
                    let range = request
                        .headers()
                        .get(header::RANGE)
                        .unwrap()
                        .to_str()
                        .unwrap()
                        .to_string();
                    if range == "bytes=0-0" {
                        return range_response(&request, PAYLOAD);
                    }
                    let attempt = read_requests.fetch_add(1, Ordering::SeqCst);
                    if attempt == 0 {
                        // Return too few bytes for the requested range.
                        return http::Response::builder()
                            .status(StatusCode::PARTIAL_CONTENT)
                            .header(
                                header::CONTENT_RANGE,
                                format!("bytes 0-9/{}", PAYLOAD.len()),
                            )
                            .body(PAYLOAD[..5].to_vec())
                            .unwrap();
                    }
                    range_response(&request, PAYLOAD)
                }
            },
            Some(Version::new(0, 5, 0)),
        );
        let file = table
            .probe_files("image", &[10])
            .await
            .unwrap()
            .pop()
            .flatten()
            .unwrap();

        file.set_buffer_size(0).await.unwrap();
        let error = file.read_up_to(10).await.unwrap_err();
        assert!(
            error.to_string().contains("returned 5 bytes, expected 10"),
            "got: {error}"
        );
        assert_eq!(file.tell().await.unwrap(), 0);

        // Retry from the last committed cursor with a fresh request.
        let retried = file.read_up_to(4).await.unwrap();
        assert_eq!(retried, b"0123".as_slice());
        assert_eq!(read_requests.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn remote_blob_file_empty_range_sends_no_request() {
        let requests = Arc::new(StdMutex::new(Vec::new()));
        let table = mock_remote_blob_table(requests.clone());
        let file = table
            .probe_files("image", &[10])
            .await
            .unwrap()
            .pop()
            .flatten()
            .unwrap();

        assert!(file.read_range(3..3).await.unwrap().is_empty());
        assert_eq!(requests.lock().unwrap().as_slice(), ["bytes=0-0"]);
    }

    #[derive(Debug)]
    struct CountingProbeRequester {
        index: usize,
        in_flight: Arc<AtomicUsize>,
        max_in_flight: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl BlobRangeRequester for CountingProbeRequester {
        async fn request_range(
            &self,
            range: Range<u64>,
            _mode: RangeRequestMode,
            _version: Option<u64>,
        ) -> Result<BlobRangeResponse> {
            assert_eq!(range, 0..1);
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(now, Ordering::SeqCst);
            // Earlier probes sleep longer, so later probes finish first and the
            // ordered collection has to do real reordering work.
            tokio::time::sleep(Duration::from_millis(20 - self.index as u64)).await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            let response = http::Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(
                    header::CONTENT_RANGE,
                    format!("bytes 0-0/{}", 100 + self.index),
                )
                .header(VERSION_HEADER, "5")
                .body(vec![0u8])
                .unwrap();
            Ok((format!("probe-{}", self.index), Response::from(response)).into())
        }
    }

    #[tokio::test]
    async fn remote_blob_file_probes_are_bounded_and_preserve_order() {
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let probes = (0..16)
            .map(|index| {
                Arc::new(CountingProbeRequester {
                    index,
                    in_flight: in_flight.clone(),
                    max_in_flight: max_in_flight.clone(),
                })
            })
            .collect();

        let files = probe_blob_files(probes, None, DEFAULT_BLOB_REQUEST_CONCURRENCY)
            .await
            .unwrap();

        let sizes: Vec<u64> = files.into_iter().map(|file| file.unwrap().size()).collect();
        let expected: Vec<u64> = (0..16).map(|index| 100 + index as u64).collect();
        assert_eq!(sizes, expected);
        let max = max_in_flight.load(Ordering::SeqCst);
        assert!(max > 1, "probes never overlapped");
        assert!(
            max <= DEFAULT_BLOB_REQUEST_CONCURRENCY,
            "{max} probes in flight exceeds the bound"
        );
    }

    #[tokio::test]
    async fn remote_blob_file_metadata_reports_none() {
        let requests = Arc::new(StdMutex::new(Vec::new()));
        let table = mock_remote_blob_table(requests.clone());

        let mut files = table.probe_files("image", &[10]).await.unwrap();
        let file = files.remove(0).unwrap();

        assert_eq!(file.size(), PAYLOAD.len() as u64);
        assert_eq!(file.position(), None);
        assert_eq!(file.kind(), None);
        assert_eq!(file.data_path(), None);
        assert_eq!(file.uri(), None);
    }

    #[tokio::test]
    async fn closed_remote_blob_file_rejects_every_operation_without_requests() {
        let requests = Arc::new(StdMutex::new(Vec::new()));
        let table = mock_remote_blob_table(requests.clone());

        let mut files = table.probe_files("image", &[10]).await.unwrap();
        let file = files.remove(0).unwrap();
        let probe_requests = requests.lock().unwrap().len();

        file.close().await.unwrap();

        assert!(file.is_closed().await);
        for error in [
            file.read().await.unwrap_err(),
            file.read_range(0..1).await.unwrap_err(),
            file.read_ranges(&[0..1, 1..2]).await.unwrap_err(),
            file.read_up_to(1).await.unwrap_err(),
            file.seek(0).await.unwrap_err(),
            file.tell().await.unwrap_err(),
            file.set_buffer_size(0).await.unwrap_err(),
        ] {
            assert!(error.to_string().contains("already closed"), "got: {error}");
        }
        assert_eq!(requests.lock().unwrap().len(), probe_requests);
    }

    #[tokio::test]
    async fn out_of_range_read_fails_without_a_request() {
        let requests = Arc::new(StdMutex::new(Vec::new()));
        let table = mock_remote_blob_table(requests.clone());

        let mut files = table.probe_files("image", &[10]).await.unwrap();
        let file = files.remove(0).unwrap();
        let probe_requests = requests.lock().unwrap().len();

        let past_end = file.read_range(0..file.size() + 1).await.unwrap_err();
        assert!(
            past_end.to_string().contains("exceeds blob size"),
            "got: {past_end}"
        );
        let inverted = file
            .read_range(Range { start: 3, end: 1 })
            .await
            .unwrap_err();
        assert!(
            inverted.to_string().contains("exceeds end"),
            "got: {inverted}"
        );
        assert_eq!(requests.lock().unwrap().len(), probe_requests);
    }

    #[tokio::test]
    async fn data_read_rejects_416_response() {
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            |request| {
                let range = request
                    .headers()
                    .get(header::RANGE)
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .to_string();
                if range == "bytes=0-0" {
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(
                            header::CONTENT_RANGE,
                            format!("bytes 0-0/{}", PAYLOAD.len()),
                        )
                        .header(VERSION_HEADER, "5")
                        .body(vec![PAYLOAD[0]])
                        .unwrap();
                }
                http::Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(header::CONTENT_RANGE, "bytes */0")
                    .body(b"stale range".to_vec())
                    .unwrap()
            },
            Some(Version::new(0, 5, 0)),
        );

        let mut files = table.probe_files("image", &[10]).await.unwrap();
        let file = files.remove(0).unwrap();

        let error = file.read_range(1..3).await.unwrap_err();
        assert!(error.to_string().contains("416"), "got: {error}");
    }

    #[tokio::test]
    async fn empty_row_id_lists_bypass_server_version_gate() {
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            |_| -> http::Response<String> { panic!("an empty selection sends no request") },
            Some(Version::new(0, 4, 9)),
        );

        let files = table.fetch_blob_files_impl("image", &[]).await.unwrap();
        assert!(files.is_empty());

        let blobs = table.fetch_blobs_impl("image", &[]).await.unwrap();
        assert_eq!(blobs.len(), 0);
    }

    #[derive(Debug)]
    struct CountingRangeRequester {
        in_flight: Arc<AtomicUsize>,
        max_in_flight: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl BlobRangeRequester for CountingRangeRequester {
        async fn request_range(
            &self,
            range: Range<u64>,
            _mode: RangeRequestMode,
            _version: Option<u64>,
        ) -> Result<BlobRangeResponse> {
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(5)).await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            let start = range.start as usize;
            let end = (range.end - 1) as usize;
            let response = http::Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(
                    header::CONTENT_RANGE,
                    format!("bytes {start}-{end}/{}", PAYLOAD.len()),
                )
                .body(PAYLOAD[start..=end].to_vec())
                .unwrap();
            Ok(("range".to_string(), Response::from(response)).into())
        }
    }

    #[tokio::test]
    async fn read_ranges_run_bounded_and_preserve_order() {
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let requester = Arc::new(CountingRangeRequester {
            in_flight,
            max_in_flight: max_in_flight.clone(),
        });
        let file = RemoteBlobFile::new(requester, PAYLOAD.len() as u64, Some(5));

        let ranges: Vec<_> = (0..16u64).map(|start| start..start + 2).collect();
        let output = file.read_ranges(&ranges).await.unwrap();

        for (range, bytes) in ranges.iter().zip(&output) {
            assert_eq!(
                bytes.as_ref(),
                &PAYLOAD[range.start as usize..range.end as usize]
            );
        }
        let max = max_in_flight.load(Ordering::SeqCst);
        assert!(max > 1, "range reads never overlapped");
        assert!(
            max <= DEFAULT_BLOB_REQUEST_CONCURRENCY,
            "{max} range reads in flight exceeds the bound"
        );
    }

    #[tokio::test]
    async fn read_ranges_reject_out_of_bounds_range() {
        let requests = Arc::new(StdMutex::new(Vec::new()));
        let table = mock_remote_blob_table(requests.clone());
        let file = table
            .probe_files("image", &[10])
            .await
            .unwrap()
            .pop()
            .flatten()
            .unwrap();

        let oob = file
            .read_ranges(&[0..2, 0..PAYLOAD.len() as u64 + 1])
            .await
            .unwrap_err();
        assert!(oob.to_string().contains("exceeds blob size"), "got: {oob}");
    }

    #[tokio::test]
    async fn range_read_rejects_200_response() {
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            |request| {
                let range = request
                    .headers()
                    .get(header::RANGE)
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .to_string();
                if range == "bytes=0-0" {
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(
                            header::CONTENT_RANGE,
                            format!("bytes 0-0/{}", PAYLOAD.len()),
                        )
                        .header(VERSION_HEADER, "5")
                        .body(vec![PAYLOAD[0]])
                        .unwrap();
                }
                http::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_LENGTH, PAYLOAD.len().to_string())
                    .body(PAYLOAD.to_vec())
                    .unwrap()
            },
            Some(Version::new(0, 5, 0)),
        );

        let mut files = table.probe_files("image", &[10]).await.unwrap();
        let file = files.remove(0).unwrap();
        let error = file.read_range(1..3).await.unwrap_err();
        assert!(error.to_string().contains("206"), "got: {error}");
    }

    #[tokio::test]
    async fn impossible_range_capacity_returns_an_error() {
        let size = isize::MAX as u64 + 1;
        let table = RemoteTable::new_mock(
            "videos".to_string(),
            move |request| {
                let range = request
                    .headers()
                    .get(header::RANGE)
                    .unwrap()
                    .to_str()
                    .unwrap();
                let end = if range == "bytes=0-0" { 0 } else { size - 1 };
                http::Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(header::CONTENT_RANGE, format!("bytes 0-{end}/{size}"))
                    .header(VERSION_HEADER, "5")
                    .body(vec![1])
                    .unwrap()
            },
            Some(Version::new(0, 5, 0)),
        );
        let file = table
            .probe_files("image", &[10])
            .await
            .unwrap()
            .pop()
            .flatten()
            .unwrap();
        let error = file.read().await.unwrap_err();
        assert!(
            error.to_string().contains("cannot allocate blob range"),
            "{error}"
        );
        assert_eq!(file.tell().await.unwrap(), 0);
    }

    #[derive(Debug)]
    struct TrackedRangeBody {
        bytes: Vec<u8>,
        dropped: Arc<AtomicBool>,
    }

    impl AsRef<[u8]> for TrackedRangeBody {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }

    impl Drop for TrackedRangeBody {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::Release);
        }
    }

    #[tokio::test]
    async fn close_releases_existing_cache_after_in_flight_read_ends() {
        for cancel in [false, true] {
            let release = Arc::new(tokio::sync::Barrier::new(2));
            let started = Arc::new(tokio::sync::Notify::new());
            let dropped = Arc::new(AtomicBool::new(false));
            let file = Arc::new(RemoteBlobFile::new(
                Arc::new(BlockingRangeRequester {
                    release: release.clone(),
                    started: started.clone(),
                    block_start: 4,
                    tracked: Some(dropped.clone()),
                }),
                PAYLOAD.len() as u64,
                Some(5),
            ));
            file.set_buffer_size(4).await.unwrap();
            assert_eq!(file.read_up_to(1).await.unwrap().as_ref(), &PAYLOAD[..1]);
            file.seek(3).await.unwrap();
            assert!(
                !dropped.load(Ordering::Acquire),
                "warm cache was not retained"
            );
            let reader = {
                let file = file.clone();
                tokio::spawn(async move { file.read_up_to(2).await })
            };
            started.notified().await;
            tokio::time::timeout(Duration::from_millis(50), file.close())
                .await
                .expect("close waited for I/O")
                .unwrap();
            if cancel {
                reader.abort();
                assert!(reader.await.unwrap_err().is_cancelled());
            } else {
                release.wait().await;
                let error = reader.await.unwrap().unwrap_err();
                assert!(error.to_string().contains("already closed"), "{error}");
            }
            assert!(
                dropped.load(Ordering::Acquire),
                "closed handle retained its old window (cancel={cancel})"
            );
        }
    }

    #[derive(Debug)]
    struct BlockingRangeRequester {
        release: Arc<tokio::sync::Barrier>,
        started: Arc<tokio::sync::Notify>,
        block_start: usize,
        tracked: Option<Arc<AtomicBool>>,
    }

    #[async_trait::async_trait]
    impl BlobRangeRequester for BlockingRangeRequester {
        async fn request_range(
            &self,
            range: Range<u64>,
            _mode: RangeRequestMode,
            _version: Option<u64>,
        ) -> Result<BlobRangeResponse> {
            let start = range.start as usize;
            let end = (range.end - 1) as usize;
            if start == self.block_start {
                self.started.notify_one();
                self.release.wait().await;
            }
            let bytes = match &self.tracked {
                Some(dropped) if start == 0 => Bytes::from_owner(TrackedRangeBody {
                    bytes: PAYLOAD[start..=end].to_vec(),
                    dropped: dropped.clone(),
                }),
                _ => Bytes::copy_from_slice(&PAYLOAD[start..=end]),
            };
            let response = http::Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(
                    header::CONTENT_RANGE,
                    format!("bytes {start}-{end}/{}", PAYLOAD.len()),
                )
                .body(bytes)
                .unwrap();
            Ok(("hung".to_string(), Response::from(response)).into())
        }
    }

    #[tokio::test]
    async fn close_returns_while_a_sequential_read_is_in_flight() {
        let release = Arc::new(tokio::sync::Barrier::new(2));
        let started = Arc::new(tokio::sync::Notify::new());
        let requester = Arc::new(BlockingRangeRequester {
            release: release.clone(),
            started: started.clone(),
            block_start: 0,
            tracked: None,
        });
        let file = Arc::new(RemoteBlobFile::new(
            requester,
            PAYLOAD.len() as u64,
            Some(5),
        ));

        let reader = {
            let file = file.clone();
            tokio::spawn(async move { file.read_up_to(4).await })
        };
        started.notified().await;

        tokio::time::timeout(Duration::from_millis(50), file.close())
            .await
            .expect("close waited on the hung read")
            .unwrap();
        assert!(file.is_closed());

        let error = tokio::time::timeout(Duration::from_secs(2), reader)
            .await
            .expect("close must release the in-flight read")
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains("already closed"), "got: {error}");
        assert!(
            file.read_range(0..1)
                .await
                .unwrap_err()
                .to_string()
                .contains("already closed")
        );
    }

    fn blob_ipc_stream(values: &[Option<&[u8]>], column: &str) -> Vec<u8> {
        let array = LargeBinaryArray::from(values.to_vec());
        let batch =
            RecordBatch::try_from_iter([(column, Arc::new(array) as Arc<dyn Array>)]).unwrap();
        let mut bytes = Vec::new();
        let mut writer =
            arrow_ipc::writer::StreamWriter::try_new(&mut bytes, &batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        drop(writer);
        bytes
    }

    fn blob_locations_json(body: serde_json::Value, version: u64) -> http::Response<Vec<u8>> {
        http::Response::builder()
            .status(200)
            .header(VERSION_HEADER, version.to_string())
            .header(QUERY_SNAPSHOT_HEADER, TEST_SNAPSHOT_IDENTITY)
            .body(body.to_string().into_bytes())
            .unwrap()
    }

    fn direct_blob_file_table<F>(
        kind: BlobKind,
        size: u64,
        object_handler: F,
    ) -> RemoteTable<crate::remote::client::test_utils::MockSender>
    where
        F: Fn(reqwest::Request) -> http::Response<Vec<u8>> + Send + Sync + 'static,
    {
        RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    return object_handler(request);
                }
                let path = request.url().path();
                if path == "/v1/table/my_table/query/" {
                    let batch = RecordBatch::try_from_iter([
                        (
                            "image",
                            Arc::new(descriptors(&[Some((kind, size))])) as Arc<dyn Array>,
                        ),
                        (
                            ROW_ID,
                            Arc::new(UInt64Array::from_iter_values([10])) as Arc<dyn Array>,
                        ),
                    ])
                    .unwrap();
                    let mut body = Vec::new();
                    let mut writer =
                        arrow_ipc::writer::FileWriter::try_new(&mut body, &batch.schema()).unwrap();
                    writer.write(&batch).unwrap();
                    writer.finish().unwrap();
                    drop(writer);
                    return http::Response::builder()
                        .status(200)
                        .header(VERSION_HEADER, "7")
                        .body(body)
                        .unwrap();
                }
                if path == "/v1/table/my_table/blob_locations/" {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["row_ids"], serde_json::json!([10]));
                    assert_eq!(body["version"], serde_json::json!(7));
                    assert_eq!(body["include_inline_data"], serde_json::json!(false));
                    return blob_locations_json(
                        serde_json::json!({
                            "sources": [{
                                "url": "https://objects.example/sidecar.blob?sig=test",
                                "expires_at_unix_secs": 4102444800u64,
                            }],
                            "items": [{
                                "kind": "presigned",
                                "source_index": 0,
                                "offset": 100,
                                "size": size,
                            }],
                        }),
                        7,
                    );
                }
                if path == "/v1/table/my_table/blob/image/10/bytes" {
                    assert_eq!(
                        request
                            .url()
                            .query_pairs()
                            .find(|(name, _)| name == "version")
                            .map(|(_, value)| value.into_owned()),
                        Some("7".to_string())
                    );
                    let response = range_response(&request, PAYLOAD);
                    let content_range = response.headers()[header::CONTENT_RANGE].clone();
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, content_range)
                        .header(QUERY_SNAPSHOT_HEADER, TEST_SNAPSHOT_IDENTITY)
                        .header(VERSION_HEADER, "7")
                        .body(response.into_body())
                        .unwrap();
                }
                panic!("unexpected request: {path}");
            },
            Some(Version::new(1, 13, 0)),
        )
    }

    #[tokio::test]
    async fn describe_seeds_blob_locations_capability() {
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            |_| {
                http::Response::builder()
                    .status(200)
                    .header("x-lancedb-blob-locations", "1")
                    .body(r#"{"version":1,"schema":{"fields":[]}}"#.as_bytes().to_vec())
                    .unwrap()
            },
            Some(Version::new(1, 13, 0)),
        );
        table.describe().await.unwrap();
        assert!(
            table
                .blob_locations_supported
                .load(std::sync::atomic::Ordering::Relaxed)
        );
    }

    #[tokio::test]
    async fn batched_blob_locations_share_a_source_and_only_resolve_uncached_rows() {
        for kind in [BlobKind::Packed, BlobKind::Managed] {
            let calls = Arc::new(StdMutex::new(Vec::new()));
            let posted = calls.clone();
            let mut table = RemoteTable::new_mock(
                "my_table".into(),
                move |request| {
                    if request.url().host_str() == Some("objects.example") {
                        assert_eq!(request.url().path(), "/shared.blob");
                        return range_response(&request, b"__1111__2222__3333__");
                    }
                    let selection: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    if request.url().path().ends_with("/query/") {
                        let ids = filter_row_ids(selection["filter"].as_str().unwrap());
                        let batch = RecordBatch::try_from_iter([
                            (
                                "image",
                                Arc::new(descriptors(&vec![Some((kind, 4)); ids.len()]))
                                    as Arc<dyn Array>,
                            ),
                            (
                                ROW_ID,
                                Arc::new(UInt64Array::from_iter_values(ids)) as Arc<dyn Array>,
                            ),
                        ])
                        .unwrap();
                        let mut body = Vec::new();
                        let mut writer =
                            arrow_ipc::writer::FileWriter::try_new(&mut body, &batch.schema())
                                .unwrap();
                        writer.write(&batch).unwrap();
                        writer.finish().unwrap();
                        drop(writer);
                        return http::Response::builder()
                            .status(200)
                            .header(super::super::QUERY_VERSION_HEADER, "7")
                            .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                            .body(body)
                            .unwrap();
                    }
                    assert_eq!(request.url().path(), "/v1/table/my_table/blob_locations/");
                    assert_eq!(selection["version"], 7);
                    assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
                    let rows: Vec<u64> =
                        serde_json::from_value(selection["row_ids"].clone()).unwrap();
                    let items: Vec<_> = rows.iter().map(|row| serde_json::json!({
                        "kind": "presigned", "source_index": 0, "offset": 2 + 6 * (row - 10), "size": 4,
                    })).collect();
                    posted.lock().unwrap().push(rows);
                    http::Response::builder().status(200)
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                        .body(serde_json::json!({
                            "sources": [{"url": "https://objects.example/shared.blob", "expires_at_unix_secs": 4102444800u64}],
                            "items": items,
                        }).to_string().into_bytes()).unwrap()
                },
                Some(Version::new(1, 15, 0)),
            );
            table.client.blob_presign_threshold_bytes = 1;
            let mut headers = http::HeaderMap::new();
            headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
            table.seed_blob_locations_capability(&headers);
            for (ids, expected) in [
                (vec![11, 10, 11], vec![b"2222", b"1111", b"2222"]),
                (vec![10], vec![b"1111"]),
                (vec![11], vec![b"2222"]),
                (vec![12, 10], vec![b"3333", b"1111"]),
            ] {
                let files = table.fetch_blob_files("image", &ids).await.unwrap();
                for (file, expected) in files.into_iter().zip(expected) {
                    assert_eq!(
                        file.unwrap().read_range(0..4).await.unwrap().as_ref(),
                        expected
                    );
                }
            }
            assert_eq!(*calls.lock().unwrap(), [vec![10, 11], vec![12]]);
        }
    }

    #[derive(Debug)]
    struct RotatingBlobHeaders(Arc<AtomicUsize>);

    #[async_trait::async_trait]
    impl crate::remote::HeaderProvider for RotatingBlobHeaders {
        async fn get_headers(&self) -> Result<HashMap<String, String>> {
            let generation = self.0.load(Ordering::SeqCst);
            Ok(HashMap::from([(
                "x-api-key".into(),
                format!("fixture-{generation}"),
            )]))
        }
    }

    #[tokio::test]
    async fn lazy_blob_locations_cache_only_verified_rows_in_the_same_scope() {
        let generation = Arc::new(AtomicUsize::new(0));
        let calls = Arc::new(StdMutex::new(Vec::new()));
        let posted = calls.clone();
        let mut table = RemoteTable::new_mock_with_version_and_config(
            "my_table".into(),
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    assert!(!request.headers().contains_key("x-api-key"));
                    return range_response(&request, b"__1111__2222__");
                }
                assert!(request.url().path().ends_with("/blob_locations/"));
                let selection: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                let version = selection["version"].as_u64().unwrap();
                let expected = request.headers().get(QUERY_SNAPSHOT_HEADER).cloned();
                let api_key = request.headers()["x-api-key"].to_str().unwrap().to_owned();
                let row = selection["row_ids"][0].as_u64().unwrap();
                assert_eq!(selection["row_ids"].as_array().unwrap().len(), 1);
                let mut source = serde_json::json!({"url": "https://objects.example/shared.blob"});
                if row != 12 {
                    source["expires_at_unix_secs"] = 4102444800u64.into();
                }
                posted
                    .lock()
                    .unwrap()
                    .push((request.url().path().to_owned(), api_key, selection));
                http::Response::builder().status(200)
                    .header(VERSION_HEADER, version.to_string())
                    .header(QUERY_SNAPSHOT_HEADER, expected.unwrap_or_else(|| header::HeaderValue::from_static(SNAPSHOT_A)))
                    .body(serde_json::json!({
                        "sources": [source],
                        "items": [{"kind": "presigned", "source_index": 0, "offset": if row == 11 {8} else {2}, "size": 4}],
                    }).to_string().into_bytes()).unwrap()
            },
            Some(Version::new(1, 15, 0)),
            crate::remote::ClientConfig {
                header_provider: Some(Arc::new(RotatingBlobHeaders(generation.clone()))),
                ..Default::default()
            },
        );
        table.client.blob_presign_threshold_bytes = 1;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);
        let first = BlobDescriptor {
            kind: BlobKind::Packed as u8,
            position: 0, // The server's authorized physical offset is 2.
            size: 4,
            ..descriptor_for_refresh_harness()
        };
        let mut second = first.clone();
        second.source.row_reference = 11;
        for (desc, expected, post_count) in [
            (&first, b"1111", 1),
            (&first, b"1111", 1),
            (&second, b"2222", 2),
            (&second, b"2222", 2),
        ] {
            let file = table.open_blob_file(desc).await.unwrap();
            assert_eq!(file.read_range(0..4).await.unwrap().as_ref(), expected);
            assert_eq!(calls.lock().unwrap().len(), post_count);
        }

        let mut other = first.clone();
        other.source.column = "other_image".into();
        table.open_blob_file(&other).await.unwrap();
        other = first.clone();
        other.source.committed_at_micros += 1;
        table.open_blob_file(&other).await.unwrap();
        other = first.clone();
        other.source.version += 1;
        table.open_blob_file(&other).await.unwrap();
        other = first.clone();
        other.source.row_is_address = true;
        table.open_blob_file(&other).await.unwrap();
        other = first.clone();
        other.source.row_reference = 12;
        table.open_blob_file(&other).await.unwrap();
        table.open_blob_file(&other).await.unwrap(); // The server advertised no expiry.
        assert_eq!(calls.lock().unwrap().len(), 8);

        table.expected_query_snapshot = Some(SNAPSHOT_B.into());
        table.open_blob_file(&first).await.unwrap();
        generation.store(1, Ordering::SeqCst);
        table.open_blob_file(&first).await.unwrap();
        table.open_blob_file(&first).await.unwrap();
        assert_eq!(calls.lock().unwrap().len(), 10);
        assert_eq!(calls.lock().unwrap()[9].1, "fixture-1");
        let mut other_table = table.with_branch(None);
        other_table.identifier = "other_table".into();
        other_table.open_blob_file(&first).await.unwrap();
        assert_eq!(calls.lock().unwrap().len(), 11);
        assert_eq!(
            calls.lock().unwrap()[10].0,
            "/v1/table/other_table/blob_locations/"
        );
    }

    /// Cached locations of a table do not mix with those of its replacement.
    #[tokio::test]
    async fn cached_blob_locations_of_a_recreated_table_are_rejected() {
        let identity = Arc::new(StdMutex::new(SNAPSHOT_A));
        let served = identity.clone();
        let table = RemoteTable::new_mock_with_version_and_config(
            "my_table".into(),
            move |request| {
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                let items: Vec<_> = body["row_ids"].as_array().unwrap().iter().map(|_| {
                    serde_json::json!({"kind": "presigned", "source_index": 0, "offset": 2, "size": 4})
                }).collect();
                http::Response::builder()
                    .status(200)
                    .header(VERSION_HEADER, "7")
                    .header(QUERY_SNAPSHOT_HEADER, *served.lock().unwrap())
                    .body(serde_json::json!({
                        "sources": [{"url": "https://objects.example/shared.blob", "expires_at_unix_secs": 4102444800u64}],
                        "items": items,
                    }).to_string().into_bytes())
                    .unwrap()
            },
            Some(Version::new(1, 15, 0)),
            crate::remote::ClientConfig::default(),
        );
        let source = descriptor_for_refresh_harness().source;
        let context =
            table.blob_locations_context("image", Some(7), None, Some(&source), None, None);
        context.resolve(&[10], false).await.unwrap();
        *identity.lock().unwrap() = SNAPSHOT_B;
        let error = context.resolve(&[10, 11], false).await.err().unwrap();
        assert!(
            matches!(error, Error::SnapshotVerification { .. }),
            "{error}"
        );
    }

    /// A handle planned against a snapshot trusts blob responses that do not say
    /// what they read, unless it is strict, but never ones that name another.
    #[rstest::rstest]
    #[case::same(Some(SNAPSHOT_A), true, true)]
    #[case::omitted(None, true, false)]
    #[case::recreated(Some(SNAPSHOT_B), false, false)]
    #[tokio::test]
    async fn planned_blob_reads_compare_the_reported_snapshot(
        #[case] reported: Option<&'static str>,
        #[case] default_reads: bool,
        #[case] strict_reads: bool,
    ) {
        use crate::table::{BaseTable, SnapshotId};

        let table = RemoteTable::new_mock_with_version_and_config(
            "my_table".into(),
            move |request| {
                let mut response = if request.url().path().ends_with("/bytes") {
                    range_response(&request, PAYLOAD)
                } else {
                    assert_eq!(request.url().path(), "/v1/table/my_table/fetch_blobs/");
                    let blobs = LargeBinaryArray::from(vec![Some(PAYLOAD)]);
                    let batch =
                        RecordBatch::try_from_iter([("image", Arc::new(blobs) as Arc<dyn Array>)])
                            .unwrap();
                    let mut body = Vec::new();
                    let mut writer =
                        arrow_ipc::writer::FileWriter::try_new(&mut body, &batch.schema()).unwrap();
                    writer.write(&batch).unwrap();
                    writer.finish().unwrap();
                    drop(writer);
                    http::Response::builder().status(200).body(body).unwrap()
                };
                if let Some(identity) = reported {
                    let identity = header::HeaderValue::from_static(identity);
                    response
                        .headers_mut()
                        .insert(QUERY_SNAPSHOT_HEADER, identity);
                }
                response
            },
            Some(Version::new(1, 15, 0)),
            crate::remote::ClientConfig::default(),
        );
        let id = SnapshotId {
            identity: SNAPSHOT_A.into(),
            commit: None,
        };
        for (strict, reads) in [(false, default_reads), (true, strict_reads)] {
            let pinned = table.require_snapshot(7, &id, strict).await.unwrap();
            let pinned = pinned
                .as_any()
                .downcast_ref::<RemoteTable<crate::remote::client::test_utils::MockSender>>()
                .unwrap();
            let requester = pinned.blob_range_requester_with_source(
                "image",
                10,
                &pinned.snapshot_read_state().await,
                None,
            );
            let range = requester
                .request_range(0..4, RangeRequestMode::DataRead, None)
                .await
                .map(|_| ());
            let blobs = pinned.fetch_blobs_impl("image", &[10]).await.map(|_| ());
            for result in [range, blobs] {
                match result {
                    Ok(()) => assert!(reads, "strict={strict}"),
                    Err(error) => {
                        assert!(
                            matches!(error, Error::SnapshotVerification { .. }),
                            "{error}"
                        );
                        assert!(!reads, "strict={strict}: {error}");
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn direct_blob_file_honors_internal_threshold_and_translates_physical_offsets() {
        let object_requests = Arc::new(StdMutex::new(Vec::new()));
        let captured = object_requests.clone();
        let table =
            direct_blob_file_table(BlobKind::Packed, PAYLOAD.len() as u64, move |request| {
                assert_eq!(request.method(), reqwest::Method::GET);
                assert_eq!(
                    request.headers().get(header::RANGE).unwrap(),
                    "bytes=106-110"
                );
                assert!(request.headers().get("authorization").is_none());
                assert!(request.headers().get("x-api-key").is_none());
                captured.lock().unwrap().push(request.url().to_string());
                http::Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(header::CONTENT_RANGE, "bytes 106-110/500")
                    .body(PAYLOAD[6..11].to_vec())
                    .unwrap()
            });
        let mut table = table;
        table.client.blob_presign_threshold_bytes = 1;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);

        let mut files = table.fetch_blob_files_impl("image", &[10]).await.unwrap();
        let file = files.pop().unwrap().unwrap();
        assert_eq!(
            file.read_range(6..11).await.unwrap().as_ref(),
            &PAYLOAD[6..11]
        );
        assert_eq!(object_requests.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn direct_blob_file_reassembles_bounded_concurrent_ranges_in_order() {
        use sha2::{Digest, Sha256};
        use tokio::sync::{mpsc, oneshot};

        let part = DIRECT_RANGE_PART_SIZE as u64;
        let requested = 9..(2 * part + 16);
        let base = 100;
        let size = requested.end + 11;
        let (requests, mut observed) = mpsc::unbounded_channel();
        let table = RemoteTable::new_mock_with_version_and_config(
            "my_table".into(),
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    let (start, end) = request.headers()[header::RANGE]
                        .to_str()
                        .unwrap()
                        .strip_prefix("bytes=")
                        .unwrap()
                        .split_once('-')
                        .unwrap();
                    let (start, end): (u64, u64) = (start.parse().unwrap(), end.parse().unwrap());
                    let part_index = ((start - base - 9) / part) as u8;
                    let len = (end - start + 1) as usize;
                    let (release, released) = oneshot::channel::<()>();
                    requests.send((start..end + 1, release)).unwrap();
                    let body = reqwest::Body::wrap_stream(futures::stream::once(async move {
                        released.await.unwrap();
                        Ok::<_, std::io::Error>(Bytes::from(vec![b'A' + part_index; len]))
                    }));
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(
                            header::CONTENT_RANGE,
                            format!("bytes {start}-{end}/{}", base + size + 53),
                        )
                        .body(body)
                        .unwrap();
                }
                assert_eq!(request.url().path(), "/v1/table/my_table/blob_locations/");
                let selection: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                assert_eq!(selection["version"], 7);
                assert_eq!(selection["source_commit_micros"], 1234);
                let response = blob_locations_json(
                    serde_json::json!({
                        "sources": [{"url": "https://objects.example/shared.blob", "expires_at_unix_secs": 4102444800u64}],
                        "items": [{"kind": "presigned", "source_index": 0, "offset": base, "size": size}],
                    }),
                    7,
                );
                response.map(reqwest::Body::from)
            },
            Some(Version::new(1, 13, 0)),
            crate::remote::ClientConfig {
                blob_request_concurrency: Some(2),
                ..Default::default()
            },
        );
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);
        let descriptor = BlobDescriptor {
            kind: BlobKind::Packed as u8,
            position: base,
            size,
            ..descriptor_for_refresh_harness()
        };
        let file = table.open_blob_file(&descriptor).await.unwrap();
        let reader = tokio::spawn(async move { file.read_range(requested).await.unwrap() });
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut active = [
                observed.recv().await.unwrap(),
                observed.recv().await.unwrap(),
            ];
            active.sort_by_key(|(range, _)| range.start);
            let [(first, finish_first), (second, finish_second)] = active;
            assert_eq!(first, 109..109 + part);
            assert_eq!(second, 109 + part..109 + 2 * part);
            assert!(observed.try_recv().is_err());
            finish_second.send(()).unwrap();
            let (last, finish_last) = observed.recv().await.unwrap();
            assert_eq!(last, 109 + 2 * part..116 + 2 * part);
            finish_last.send(()).unwrap();
            finish_first.send(()).unwrap();
            let bytes = reader.await.unwrap();
            assert_eq!(bytes.len(), 2 * DIRECT_RANGE_PART_SIZE + 7);
            let mut expected = Sha256::new();
            expected.update(vec![b'A'; DIRECT_RANGE_PART_SIZE]);
            expected.update(vec![b'B'; DIRECT_RANGE_PART_SIZE]);
            expected.update(b"CCCCCCC");
            assert_eq!(Sha256::digest(bytes), expected.finalize());
            assert!(observed.try_recv().is_err());
        })
        .await
        .expect("parts must make progress while the first response body is still pending");
    }

    #[tokio::test]
    async fn direct_blob_file_small_ranges_stay_on_the_proxy() {
        let table = direct_blob_file_table(BlobKind::Managed, PAYLOAD.len() as u64, |_| {
            panic!("small range must not read from object storage")
        });
        let mut table = table;
        table.client.blob_presign_threshold_bytes = 10;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);

        let mut files = table.fetch_blob_files_impl("image", &[10]).await.unwrap();
        let file = files.pop().unwrap().unwrap();
        assert_eq!(
            file.read_range(6..11).await.unwrap().as_ref(),
            &PAYLOAD[6..11]
        );
    }

    #[tokio::test]
    async fn direct_blob_file_rejects_mismatched_content_range() {
        let table = direct_blob_file_table(BlobKind::Packed, PAYLOAD.len() as u64, |_| {
            http::Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(header::CONTENT_RANGE, "bytes 100-104/500")
                .body(PAYLOAD[..5].to_vec())
                .unwrap()
        });
        let mut table = table;
        table.client.blob_presign_threshold_bytes = 1;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);

        let mut files = table.fetch_blob_files_impl("image", &[10]).await.unwrap();
        let file = files.pop().unwrap().unwrap();
        let error = file.read_range(6..11).await.unwrap_err();
        assert!(error.to_string().contains("Content-Range"), "{error}");
    }

    #[tokio::test]
    async fn direct_blob_file_refreshes_expired_url_once() {
        const IDENTITY: &str =
            "v1:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let locations = Arc::new(AtomicUsize::new(0));
        let captured_locations = locations.clone();
        let object = Arc::new(AtomicUsize::new(0));
        let captured_object = object.clone();
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    let call = captured_object.fetch_add(1, Ordering::SeqCst) + 1;
                    if request
                        .url()
                        .query()
                        .is_some_and(|query| query.contains("sig=old"))
                    {
                        return http::Response::builder()
                            .status(StatusCode::FORBIDDEN)
                            .body(Vec::new())
                            .unwrap();
                    }
                    assert_eq!(call, 2);
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, "bytes 100-104/500")
                        .body(PAYLOAD[..5].to_vec())
                        .unwrap();
                }
                let path = request.url().path();
                if path == "/v1/table/my_table/query/" {
                    let batch = RecordBatch::try_from_iter([
                        (
                            "image",
                            Arc::new(descriptors(&[Some((
                                BlobKind::Packed,
                                PAYLOAD.len() as u64,
                            ))])) as Arc<dyn Array>,
                        ),
                        (
                            ROW_ID,
                            Arc::new(UInt64Array::from_iter_values([10])) as Arc<dyn Array>,
                        ),
                    ])
                    .unwrap();
                    let mut body = Vec::new();
                    let mut writer =
                        arrow_ipc::writer::FileWriter::try_new(&mut body, &batch.schema()).unwrap();
                    writer.write(&batch).unwrap();
                    writer.finish().unwrap();
                    drop(writer);
                    return http::Response::builder()
                        .status(200)
                        .header(VERSION_HEADER, "7")
                        .body(body)
                        .unwrap();
                }
                if path == "/v1/table/my_table/blob_locations/" {
                    let call = captured_locations.fetch_add(1, Ordering::SeqCst) + 1;
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["version"], serde_json::json!(7));
                    let sig = if call == 1 { "old" } else { "new" };
                    return http::Response::builder()
                        .status(200)
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, IDENTITY)
                        .body(
                            serde_json::json!({
                                "sources": [{
                                    "url": format!("https://objects.example/sidecar.blob?sig={sig}"),
                                }],
                                "items": [{
                                    "kind": "presigned",
                                    "source_index": 0,
                                    "offset": 100,
                                    "size": PAYLOAD.len(),
                                }],
                            })
                            .to_string()
                            .into_bytes(),
                        )
                        .unwrap();
                }
                panic!("unexpected request: {path}");
            },
            Some(Version::new(1, 13, 0)),
        );
        let mut table = table;
        table.client.blob_presign_threshold_bytes = 1;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);

        let mut files = table.fetch_blob_files_impl("image", &[10]).await.unwrap();
        let file = files.pop().unwrap().unwrap();
        assert_eq!(file.read_range(0..5).await.unwrap().as_ref(), &PAYLOAD[..5]);
        assert_eq!(locations.load(Ordering::SeqCst), 2);
        assert_eq!(object.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn fetch_blobs_reads_large_presigned_inline_and_proxy_rows_in_order() {
        const IDENTITY: &str =
            "v1:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let proxied = Arc::new(StdMutex::new(Vec::new()));
        let captured_proxied = proxied.clone();
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    assert_eq!(
                        request.headers().get(header::RANGE).unwrap(),
                        "bytes=100-135"
                    );
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, "bytes 100-135/500")
                        .body(PAYLOAD.to_vec())
                        .unwrap();
                }
                let path = request.url().path();
                if path == "/v1/table/my_table/blob_locations/" {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["row_ids"], serde_json::json!([10, 20, 30, 40]));
                    assert_eq!(body["include_inline_data"], serde_json::json!(true));
                    return http::Response::builder()
                        .status(200)
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, IDENTITY)
                        .body(
                            serde_json::json!({
                                "sources": [{
                                    "url": "https://objects.example/sidecar.blob?sig=test",
                                }],
                                "items": [
                                    { "kind": "presigned", "source_index": 0, "offset": 100, "size": PAYLOAD.len() },
                                    { "kind": "inline", "size": 4, "data_base64": "AQIDBA==" },
                                    { "kind": "proxy", "size": PAYLOAD.len() },
                                    null
                                ],
                            })
                            .to_string()
                            .into_bytes(),
                        )
                        .unwrap();
                }
                if path == "/v1/table/my_table/fetch_blobs/" {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["row_ids"], serde_json::json!([30]));
                    assert_eq!(body["version"], serde_json::json!(7));
                    assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], IDENTITY);
                    captured_proxied.lock().unwrap().push(30);
                    let body = blob_ipc_stream(&[Some(PAYLOAD)], "image");
                    return http::Response::builder()
                        .status(200)
                        .header("content-type", "application/vnd.apache.arrow.stream")
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, IDENTITY)
                        .body(body)
                        .unwrap();
                }
                panic!("unexpected request: {path}");
            },
            Some(Version::new(1, 13, 0)),
        );
        let mut table = table;
        table.client.blob_presign_threshold_bytes = 1;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);

        let blobs = table
            .fetch_blobs_impl("image", &[10, 20, 30, 40])
            .await
            .unwrap();
        assert_eq!(
            blobs,
            LargeBinaryArray::from(vec![
                Some(PAYLOAD),
                Some(b"\x01\x02\x03\x04".as_slice()),
                Some(PAYLOAD),
                None,
            ])
        );
        assert_eq!(*proxied.lock().unwrap(), [30]);
    }

    #[tokio::test]
    async fn fetch_blobs_keeps_small_presigned_values_on_the_proxy() {
        let proxied = Arc::new(StdMutex::new(Vec::new()));
        let captured_proxied = proxied.clone();
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    panic!("small presigned value must not use object storage");
                }
                let path = request.url().path();
                if path == "/v1/table/my_table/blob_locations/" {
                    return http::Response::builder()
                        .status(200)
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, TEST_SNAPSHOT_IDENTITY)
                        .body(
                            serde_json::json!({
                                "sources": [{
                                    "url": "https://objects.example/sidecar.blob?sig=test",
                                }],
                                "items": [{
                                    "kind": "presigned",
                                    "source_index": 0,
                                    "offset": 100,
                                    "size": PAYLOAD.len(),
                                }],
                            })
                            .to_string()
                            .into_bytes(),
                        )
                        .unwrap();
                }
                if path == "/v1/table/my_table/fetch_blobs/" {
                    captured_proxied.lock().unwrap().push(10);
                    let body = blob_ipc_stream(&[Some(PAYLOAD)], "image");
                    return http::Response::builder()
                        .status(200)
                        .header("content-type", "application/vnd.apache.arrow.stream")
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, TEST_SNAPSHOT_IDENTITY)
                        .body(body)
                        .unwrap();
                }
                panic!("unexpected request: {path}");
            },
            Some(Version::new(1, 13, 0)),
        );
        let mut table = table;
        table.client.blob_presign_threshold_bytes = 100;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);

        let blobs = table.fetch_blobs_impl("image", &[10]).await.unwrap();
        assert_eq!(blobs, LargeBinaryArray::from(vec![Some(PAYLOAD)]));
        assert_eq!(*proxied.lock().unwrap(), [10]);
    }

    #[tokio::test]
    async fn fetch_blob_ranges_routes_large_ranges_direct_and_small_ranges_proxy() {
        const IDENTITY: &str =
            "v1:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    assert_eq!(
                        request.headers().get(header::RANGE).unwrap(),
                        "bytes=100-109"
                    );
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, "bytes 100-109/500")
                        .body(PAYLOAD[..10].to_vec())
                        .unwrap();
                }
                let path = request.url().path();
                if path == "/v1/table/my_table/blob_locations/" {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["row_ids"], serde_json::json!([10, 30, 40]));
                    assert_eq!(body["include_inline_data"], serde_json::json!(false));
                    assert_eq!(body["version"], serde_json::Value::Null);
                    return http::Response::builder()
                        .status(200)
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, IDENTITY)
                        .body(
                            serde_json::json!({
                                "sources": [{
                                    "url": "https://objects.example/sidecar.blob?sig=test",
                                }],
                                "items": [
                                    { "kind": "presigned", "source_index": 0, "offset": 100, "size": PAYLOAD.len() },
                                    { "kind": "proxy", "size": PAYLOAD.len() },
                                    null
                                ],
                            })
                            .to_string()
                            .into_bytes(),
                        )
                        .unwrap();
                }
                if path == "/v1/table/my_table/fetch_blob_ranges/" {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["version"], serde_json::json!(7));
                    assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], IDENTITY);
                    assert_eq!(
                        body["ranges"],
                        serde_json::json!([
                            { "row_id": 20, "offset": 0, "length": 9 },
                            { "row_id": 30, "offset": 0, "length": 12 },
                        ])
                    );
                    let body =
                        blob_ipc_stream(&[Some(&PAYLOAD[..9]), Some(&PAYLOAD[..12])], "value");
                    return http::Response::builder()
                        .status(200)
                        .header("content-type", "application/vnd.apache.arrow.stream")
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, IDENTITY)
                        .body(body)
                        .unwrap();
                }
                panic!("unexpected request: {path}");
            },
            Some(Version::new(1, 13, 0)),
        );
        let mut table = table;
        table.client.blob_presign_threshold_bytes = 10;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-ranges", "1".parse().unwrap());
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_ranges_capability(&headers);
        table.seed_blob_locations_capability(&headers);

        let ranges = table
            .fetch_blob_ranges(
                "image",
                &[
                    BlobRangeRequest::new(10, 0, 10),
                    BlobRangeRequest::new(20, 0, 9),
                    BlobRangeRequest::new(30, 0, 12),
                    BlobRangeRequest::new(40, 0, 10),
                ],
            )
            .await
            .unwrap();
        assert_eq!(
            ranges,
            LargeBinaryArray::from(vec![
                Some(&PAYLOAD[..10]),
                Some(&PAYLOAD[..9]),
                Some(&PAYLOAD[..12]),
                None,
            ])
        );
    }

    #[tokio::test]
    async fn fetch_blob_ranges_falls_back_to_proxy_when_locations_lose_their_plan() {
        const IDENTITY: &str =
            "v1:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                let path = request.url().path();
                if path == "/v1/table/my_table/blob_locations/" {
                    return http::Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .body(Vec::new())
                        .unwrap();
                }
                if path == "/v1/table/my_table/fetch_blob_ranges/" {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(
                        body["ranges"],
                        serde_json::json!([
                            { "row_id": 10, "offset": 0, "length": 10 },
                            { "row_id": 20, "offset": 0, "length": 1 },
                        ])
                    );
                    let body =
                        blob_ipc_stream(&[Some(&PAYLOAD[..10]), Some(&PAYLOAD[..1])], "value");
                    return http::Response::builder()
                        .status(200)
                        .header("content-type", "application/vnd.apache.arrow.stream")
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, IDENTITY)
                        .body(body)
                        .unwrap();
                }
                panic!("unexpected request: {path}");
            },
            Some(Version::new(1, 13, 0)),
        );
        let mut table = table;
        table.client.blob_presign_threshold_bytes = 10;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-ranges", "1".parse().unwrap());
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_ranges_capability(&headers);
        table.seed_blob_locations_capability(&headers);

        let ranges = table
            .fetch_blob_ranges(
                "image",
                &[
                    BlobRangeRequest::new(10, 0, 10),
                    BlobRangeRequest::new(20, 0, 1),
                ],
            )
            .await
            .unwrap();
        assert_eq!(
            ranges,
            LargeBinaryArray::from(vec![Some(&PAYLOAD[..10]), Some(&PAYLOAD[..1])])
        );
    }

    #[tokio::test]
    async fn fetch_blob_ranges_small_only_batches_never_resolve_locations() {
        const IDENTITY: &str =
            "v1:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                let path = request.url().path();
                assert_ne!(path, "/v1/table/my_table/blob_locations/");
                assert_eq!(path, "/v1/table/my_table/fetch_blob_ranges/");
                let body = blob_ipc_stream(&[Some(&PAYLOAD[..1]), Some(&PAYLOAD[1..2])], "value");
                http::Response::builder()
                    .status(200)
                    .header("content-type", "application/vnd.apache.arrow.stream")
                    .header(VERSION_HEADER, "7")
                    .header(QUERY_SNAPSHOT_HEADER, IDENTITY)
                    .body(body)
                    .unwrap()
            },
            Some(Version::new(1, 13, 0)),
        );
        let mut table = table;
        table.client.blob_presign_threshold_bytes = 10;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-ranges", "1".parse().unwrap());
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_ranges_capability(&headers);
        table.seed_blob_locations_capability(&headers);

        let ranges = table
            .fetch_blob_ranges(
                "image",
                &[
                    BlobRangeRequest::new(10, 0, 1),
                    BlobRangeRequest::new(20, 1, 1),
                ],
            )
            .await
            .unwrap();
        assert_eq!(
            ranges,
            LargeBinaryArray::from(vec![Some(&PAYLOAD[..1]), Some(&PAYLOAD[1..2])])
        );
    }

    #[tokio::test]
    async fn fetch_blobs_falls_back_to_proxy_when_locations_lose_their_plan() {
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                let path = request.url().path();
                if path == "/v1/table/my_table/blob_locations/" {
                    return http::Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .body(Vec::new())
                        .unwrap();
                }
                assert_eq!(path, "/v1/table/my_table/fetch_blobs/");
                let body = blob_ipc_stream(&[Some(PAYLOAD)], "image");
                http::Response::builder()
                    .status(200)
                    .header("content-type", "application/vnd.apache.arrow.stream")
                    .header(VERSION_HEADER, "7")
                    .body(body)
                    .unwrap()
            },
            Some(Version::new(1, 13, 0)),
        );
        let mut table = table;
        table.client.blob_presign_threshold_bytes = 1;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);

        let blobs = table.fetch_blobs_impl("image", &[10]).await.unwrap();
        assert_eq!(blobs, LargeBinaryArray::from(vec![Some(PAYLOAD)]));
    }

    #[tokio::test]
    async fn blob_file_resolver_503_after_pinning_keeps_version_and_identity_on_proxy() {
        const IDENTITY: &str =
            "v1:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                let path = request.url().path();
                if path == "/v1/table/my_table/query/" {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    let requested = filter_row_ids(body["filter"].as_str().unwrap());
                    let rows = requested
                        .iter()
                        .map(|row_id| (*row_id, Some((BlobKind::Packed, PAYLOAD.len() as u64))))
                        .collect::<Vec<_>>();
                    let batch = RecordBatch::try_from_iter([
                        (
                            "image",
                            Arc::new(descriptors(
                                &rows.iter().map(|(_, row)| *row).collect::<Vec<_>>(),
                            )) as Arc<dyn Array>,
                        ),
                        (
                            ROW_ID,
                            Arc::new(UInt64Array::from_iter_values(
                                rows.iter().map(|(row_id, _)| *row_id),
                            )) as Arc<dyn Array>,
                        ),
                    ])
                    .unwrap();
                    let mut body = Vec::new();
                    let mut writer =
                        arrow_ipc::writer::FileWriter::try_new(&mut body, &batch.schema()).unwrap();
                    writer.write(&batch).unwrap();
                    writer.finish().unwrap();
                    drop(writer);
                    return http::Response::builder()
                        .status(200)
                        .header(VERSION_HEADER, "7")
                        .body(body)
                        .unwrap();
                }
                if path == "/v1/table/my_table/blob_locations/" {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    let requested = body["row_ids"].as_array().unwrap().len();
                    if requested != MAX_FETCH_BLOBS_ROW_IDS {
                        return http::Response::builder()
                            .status(StatusCode::SERVICE_UNAVAILABLE)
                            .body(Vec::new())
                            .unwrap();
                    }
                    let items = (0..requested)
                        .map(|_| {
                            serde_json::json!({
                                "kind": "presigned",
                                "source_index": 0,
                                "offset": 100,
                                "size": PAYLOAD.len(),
                            })
                        })
                        .collect::<Vec<_>>();
                    return http::Response::builder()
                        .status(200)
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, IDENTITY)
                        .body(
                            serde_json::json!({
                                "sources": [{
                                    "url": "https://objects.example/sidecar.blob?sig=test",
                                }],
                                "items": items,
                            })
                            .to_string()
                            .into_bytes(),
                        )
                        .unwrap();
                }
                if path == "/v1/table/my_table/blob/image/0/bytes" {
                    let parameters = request
                        .url()
                        .query_pairs()
                        .into_owned()
                        .collect::<HashMap<_, _>>();
                    assert_eq!(parameters["version"], "7");
                    assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], IDENTITY);
                    let response = range_response(&request, PAYLOAD);
                    let content_range = response.headers()[header::CONTENT_RANGE].clone();
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, content_range)
                        .header(QUERY_SNAPSHOT_HEADER, IDENTITY)
                        .header(VERSION_HEADER, "7")
                        .body(response.into_body())
                        .unwrap();
                }
                panic!("unexpected request: {path}");
            },
            Some(Version::new(1, 13, 0)),
        );
        let mut table = table;
        table.client.blob_presign_threshold_bytes = 1;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);

        let row_ids = (0..MAX_FETCH_BLOBS_ROW_IDS as u64 + 1).collect::<Vec<_>>();
        let files = table
            .fetch_blob_files_impl("image", &row_ids)
            .await
            .unwrap();
        assert_eq!(files.len(), row_ids.len());
        let file = files[0].as_ref().unwrap();
        assert_eq!(file.read_range(0..1).await.unwrap().as_ref(), &PAYLOAD[..1]);
    }

    #[tokio::test]
    async fn oversized_whole_blob_fallback_after_resolver_503_does_not_resolve_again() {
        let locations = Arc::new(AtomicUsize::new(0));
        let captured_locations = locations.clone();
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    panic!("proxy fallback must not use object storage");
                }
                let path = request.url().path();
                if path == "/v1/table/my_table/blob_locations/" {
                    captured_locations.fetch_add(1, Ordering::SeqCst);
                    return http::Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .body(Vec::new())
                        .unwrap();
                }
                if path == "/v1/table/my_table/describe/" {
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"version":7,"schema":{"fields":[]}}"#.as_bytes().to_vec())
                        .unwrap();
                }
                if path == "/v1/table/my_table/fetch_blobs/" {
                    return http::Response::builder()
                        .status(StatusCode::BAD_REQUEST)
                        .body(
                            "fetch_blobs accepts at most 64 MiB of total blob bytes per request"
                                .as_bytes()
                                .to_vec(),
                        )
                        .unwrap();
                }
                if path == "/v1/table/my_table/blob/image/10/bytes" {
                    return range_response(&request, PAYLOAD);
                }
                panic!("unexpected request: {path}");
            },
            Some(Version::new(1, 13, 0)),
        );
        let mut table = table;
        table.client.blob_presign_threshold_bytes = 1;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);

        let blobs = table.fetch_blobs_impl("image", &[10]).await.unwrap();
        assert_eq!(blobs, LargeBinaryArray::from(vec![Some(PAYLOAD)]));
        assert_eq!(locations.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn object_store_503_does_not_masquerade_as_resolver_unavailable() {
        let proxy_calls = Arc::new(AtomicUsize::new(0));
        let captured_proxy = proxy_calls.clone();
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    return http::Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .body(Vec::new())
                        .unwrap();
                }
                let path = request.url().path();
                if path == "/v1/table/my_table/blob_locations/" {
                    return http::Response::builder()
                        .status(200)
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, TEST_SNAPSHOT_IDENTITY)
                        .body(
                            serde_json::json!({
                                "sources": [{
                                    "url": "https://objects.example/sidecar.blob?sig=test",
                                }],
                                "items": [{
                                    "kind": "presigned",
                                    "source_index": 0,
                                    "offset": 100,
                                    "size": PAYLOAD.len(),
                                }],
                            })
                            .to_string()
                            .into_bytes(),
                        )
                        .unwrap();
                }
                if path == "/v1/table/my_table/fetch_blobs/" {
                    captured_proxy.fetch_add(1, Ordering::SeqCst);
                    let body = blob_ipc_stream(&[Some(PAYLOAD)], "image");
                    return http::Response::builder()
                        .status(200)
                        .header("content-type", "application/vnd.apache.arrow.stream")
                        .header(VERSION_HEADER, "7")
                        .body(body)
                        .unwrap();
                }
                panic!("unexpected request: {path}");
            },
            Some(Version::new(1, 13, 0)),
        );
        let mut table = table;
        table.client.blob_presign_threshold_bytes = 1;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);

        let error = table.fetch_blobs_impl("image", &[10]).await.unwrap_err();
        assert_eq!(error.status_code(), Some(StatusCode::SERVICE_UNAVAILABLE));
        assert_eq!(proxy_calls.load(Ordering::SeqCst), 0);
    }

    fn location_response(
        identity: Option<&str>,
        item: serde_json::Value,
    ) -> http::Response<Vec<u8>> {
        location_response_count(identity, item, 1)
    }

    fn location_response_count(
        identity: Option<&str>,
        item: serde_json::Value,
        count: usize,
    ) -> http::Response<Vec<u8>> {
        let mut response = http::Response::builder()
            .status(200)
            .header(VERSION_HEADER, "7");
        if let Some(identity) = identity {
            response = response.header(QUERY_SNAPSHOT_HEADER, identity);
        }
        response
            .body(
                serde_json::json!({
                    "sources": [{"url": "https://objects.example/object"}],
                    "items": vec![item; count],
                })
                .to_string()
                .into_bytes(),
            )
            .unwrap()
    }

    fn descriptor_take_response(version: u8, row_id: u64) -> http::Response<Vec<u8>> {
        let batch = RecordBatch::try_from_iter([
            (
                "image",
                Arc::new(descriptors(&[Some((BlobKind::Packed, 1))])) as Arc<dyn Array>,
            ),
            (
                ROW_ID,
                Arc::new(UInt64Array::from_iter_values([row_id])) as Arc<dyn Array>,
            ),
        ])
        .unwrap();
        let mut body = Vec::new();
        let mut writer =
            arrow_ipc::writer::FileWriter::try_new(&mut body, &batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        drop(writer);
        http::Response::builder()
            .status(200)
            .header(super::super::QUERY_VERSION_HEADER, version.to_string())
            .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
            .body(body)
            .unwrap()
    }

    #[tokio::test]
    async fn resolver_rejects_a_response_without_a_snapshot_identity() {
        let object_calls = Arc::new(AtomicUsize::new(0));
        let captured_object = object_calls.clone();
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    captured_object.fetch_add(1, Ordering::SeqCst);
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, "bytes 0-0/1")
                        .body(b"A".to_vec())
                        .unwrap();
                }
                if request.url().path() == "/v1/table/my_table/blob_locations/" {
                    return location_response(
                        None,
                        serde_json::json!({
                            "kind": "presigned", "source_index": 0, "offset": 0, "size": 1
                        }),
                    );
                }
                panic!("unexpected request: {}", request.url().path());
            },
            Some(Version::new(1, 15, 0)),
        );
        let mut table = table;
        table.client.blob_presign_threshold_bytes = 1;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        headers.insert("x-lancedb-blob-ranges", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);
        table.seed_blob_ranges_capability(&headers);

        let error = table
            .fetch_blob_ranges_impl("image", &[BlobRangeRequest::new(10, 0, 1)])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("snapshot identity"), "{error}");
        assert_eq!(object_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn resolver_rejects_a_different_identity_in_a_later_partition() {
        let resolves = Arc::new(AtomicUsize::new(0));
        let captured_resolves = resolves.clone();
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    panic!("no object read should happen after an identity mismatch");
                }
                if request.url().path() == "/v1/table/my_table/blob_locations/" {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    let count = body["row_ids"].as_array().unwrap().len();
                    let call = captured_resolves.fetch_add(1, Ordering::SeqCst);
                    let identity = if call == 0 { SNAPSHOT_A } else { SNAPSHOT_B };
                    return location_response_count(
                        Some(identity),
                        serde_json::json!({
                            "kind": "presigned", "source_index": 0, "offset": 0, "size": 1
                        }),
                        count,
                    );
                }
                panic!("unexpected request: {}", request.url().path());
            },
            Some(Version::new(1, 15, 0)),
        );
        let mut table = table;
        table.client.blob_presign_threshold_bytes = 1;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        headers.insert("x-lancedb-blob-ranges", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);
        table.seed_blob_ranges_capability(&headers);
        let requests = (0..=MAX_FETCH_BLOBS_ROW_IDS as u64)
            .map(|row_id| BlobRangeRequest::new(row_id, 0, 1))
            .collect::<Vec<_>>();
        let error = table
            .fetch_blob_ranges_impl("image", &requests)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("did not verify the query snapshot identity"),
            "{error}"
        );
    }

    fn refresh_503_table() -> RemoteTable<crate::remote::client::test_utils::MockSender> {
        let resolves = Arc::new(AtomicUsize::new(0));
        let mut table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    return http::Response::builder()
                        .status(StatusCode::FORBIDDEN)
                        .body(Vec::new())
                        .unwrap();
                }
                let path = request.url().path();
                if path == "/v1/table/my_table/blob_locations/" {
                    if resolves.fetch_add(1, Ordering::SeqCst) == 0 {
                        return location_response(
                            Some(SNAPSHOT_A),
                            serde_json::json!({
                                "kind": "presigned", "source_index": 0, "offset": 0, "size": 1
                            }),
                        );
                    }
                    return http::Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .body(Vec::new())
                        .unwrap();
                }
                if path == "/v1/table/my_table/blob/image/10/bytes" {
                    assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, "bytes 0-0/1")
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_B)
                        .body(b"B".to_vec())
                        .unwrap();
                }
                panic!("unexpected request: {path}");
            },
            Some(Version::new(1, 15, 0)),
        );
        table.client.blob_presign_threshold_bytes = 1;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        headers.insert("x-lancedb-blob-ranges", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);
        table.seed_blob_ranges_capability(&headers);
        table
    }

    #[tokio::test]
    async fn whole_read_proxy_fallback_after_refresh_503_keeps_resolver_identity() {
        let error = refresh_503_table()
            .fetch_blobs_impl("image", &[10])
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("did not verify the query snapshot identity"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn range_read_proxy_fallback_after_refresh_503_keeps_resolver_identity() {
        let error = refresh_503_table()
            .fetch_blob_ranges_impl("image", &[BlobRangeRequest::new(10, 0, 1)])
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("did not verify the query snapshot identity"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn oversized_proxy_fallback_keeps_resolver_identity() {
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                let path = request.url().path();
                if path == "/v1/table/my_table/describe/" {
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"version":7,"schema":{"fields":[]}}"#.as_bytes().to_vec())
                        .unwrap();
                }
                if path == "/v1/table/my_table/fetch_blobs/" {
                    assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
                    return http::Response::builder()
                        .status(StatusCode::BAD_REQUEST)
                        .body(
                            b"fetch_blobs accepts at most 64 MiB of total blob bytes per request"
                                .to_vec(),
                        )
                        .unwrap();
                }
                if path == "/v1/table/my_table/blob/image/10/bytes" {
                    assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, "bytes 0-0/1")
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_B)
                        .body(b"B".to_vec())
                        .unwrap();
                }
                panic!("unexpected request: {path}");
            },
            Some(Version::new(1, 15, 0)),
        );
        let snapshot = ReadSnapshot {
            version: Some(7),
            ..Default::default()
        };
        let error = table
            .fetch_blobs_proxy_array("image", &[10], snapshot, Some(SNAPSHOT_A.into()))
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("did not verify the query snapshot identity"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn direct_open_keeps_the_supplied_snapshot_when_capability_appears() {
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                if request.url().path() == "/v1/table/my_table/query/" {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["version"], serde_json::json!(7));
                    return descriptor_take_response(8, 20);
                }
                panic!("unexpected request: {}", request.url().path());
            },
            Some(Version::new(1, 15, 0)),
        );
        let mut table = table;
        table.client.blob_presign_threshold_bytes = 1;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);
        let snapshot = ReadSnapshot {
            version: Some(7),
            ..Default::default()
        };
        let error = table
            .fetch_blob_files_with_snapshot("image", &[20], snapshot, true, Some(SNAPSHOT_A.into()))
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("expected pinned version 7"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn direct_open_succeeds_at_the_supplied_snapshot() {
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, "bytes 0-0/1")
                        .body(b"A".to_vec())
                        .unwrap();
                }
                let path = request.url().path();
                if path == "/v1/table/my_table/query/" {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["version"], serde_json::json!(7));
                    return descriptor_take_response(7, 20);
                }
                if path == "/v1/table/my_table/blob_locations/" {
                    assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
                    return location_response(
                        Some(SNAPSHOT_A),
                        serde_json::json!({
                            "kind": "presigned", "source_index": 0, "offset": 0, "size": 1
                        }),
                    );
                }
                panic!("unexpected request: {path}");
            },
            Some(Version::new(1, 15, 0)),
        );
        let mut table = table;
        table.client.blob_presign_threshold_bytes = 1;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);
        let snapshot = ReadSnapshot {
            version: Some(7),
            ..Default::default()
        };
        let mut files = table
            .fetch_blob_files_with_snapshot("image", &[20], snapshot, true, Some(SNAPSHOT_A.into()))
            .await
            .unwrap();
        let file = files.pop().unwrap().unwrap();
        assert_eq!(file.read_range(0..1).await.unwrap().as_ref(), b"A");
    }

    struct RefreshHarness {
        table: RemoteTable<crate::remote::client::test_utils::MockSender>,
        resolves: Arc<AtomicUsize>,
        objects: Arc<AtomicUsize>,
    }

    fn refresh_harness(
        first_expires: Option<u64>,
        second_expires: Option<u64>,
        second_identity: &'static str,
        second_location_status: Option<StatusCode>,
        fail_second_object: bool,
    ) -> RefreshHarness {
        let resolves = Arc::new(AtomicUsize::new(0));
        let objects = Arc::new(AtomicUsize::new(0));
        let captured_resolves = resolves.clone();
        let captured_objects = objects.clone();
        let mut table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    captured_objects.fetch_add(1, Ordering::SeqCst);
                    let old = request
                        .url()
                        .query()
                        .is_some_and(|query| query.contains("sig=old"));
                    if old || fail_second_object {
                        return http::Response::builder()
                            .status(StatusCode::FORBIDDEN)
                            .body(Vec::new())
                            .unwrap();
                    }
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, "bytes 0-0/1")
                        .body(b"A".to_vec())
                        .unwrap();
                }
                let path = request.url().path();
                if path == "/v1/table/my_table/blob_locations/" {
                    let call = captured_resolves.fetch_add(1, Ordering::SeqCst) + 1;
                    if call == 2
                        && let Some(status) = second_location_status
                    {
                        return http::Response::builder()
                            .status(status)
                            .body(Vec::new())
                            .unwrap();
                    }
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["version"], serde_json::json!(7));
                    assert_eq!(
                        body["source_uri"],
                        serde_json::json!("s3://bucket/table.lance")
                    );
                    assert_eq!(body["source_commit_micros"], serde_json::json!(1234));
                    let identity = if call == 1 {
                        SNAPSHOT_A
                    } else {
                        second_identity
                    };
                    let expires = if call == 1 {
                        first_expires
                    } else {
                        second_expires
                    };
                    let mut source = serde_json::json!({"url": format!("https://objects.example/object?sig={sig}", sig = if call == 1 { "old" } else { "new" })});
                    if let Some(expires) = expires {
                        source["expires_at_unix_secs"] = expires.into();
                    }
                    return http::Response::builder()
                        .status(200)
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, identity)
                        .body(
                            serde_json::json!({
                                "sources": [source],
                                "items": [{
                                    "kind": "presigned",
                                    "source_index": 0,
                                    "offset": 0,
                                    "size": 1,
                                }],
                            })
                            .to_string()
                            .into_bytes(),
                        )
                        .unwrap();
                }
                panic!("unexpected request: {path}");
            },
            Some(Version::new(1, 15, 0)),
        );
        table.client.blob_presign_threshold_bytes = 1;
        let mut headers = http::HeaderMap::new();
        headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
        table.seed_blob_locations_capability(&headers);
        RefreshHarness {
            table,
            resolves,
            objects,
        }
    }

    fn descriptor_for_refresh_harness() -> BlobDescriptor {
        BlobDescriptor {
            kind: BlobKind::Dedicated as u8,
            position: 0,
            size: 1,
            blob_id: 0,
            blob_uri: String::new(),
            source: BlobDescriptorSource {
                uri: "s3://bucket/table.lance".into(),
                version: 7,
                committed_at_micros: 1234,
                branch: None,
                column: "image".into(),
                row_reference: 10,
                row_is_address: false,
            },
        }
    }

    async fn read_one_byte(harness: &RefreshHarness) -> Result<()> {
        let file = harness
            .table
            .open_blob_file(&descriptor_for_refresh_harness())
            .await?;
        file.read_range(0..1).await?;
        Ok(())
    }

    #[tokio::test]
    async fn direct_blob_file_refreshes_before_advertised_expiry() {
        let now = unix_now_secs();
        let harness = refresh_harness(Some(now + 10), Some(now + 3600), SNAPSHOT_A, None, false);
        read_one_byte(&harness).await.unwrap();
        assert_eq!(harness.resolves.load(Ordering::SeqCst), 2);
        assert_eq!(harness.objects.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn direct_blob_file_refreshes_when_provider_expiry_precedes_url_ttl() {
        let now = unix_now_secs();
        let harness = refresh_harness(Some(now + 3600), Some(now + 3600), SNAPSHOT_A, None, false);
        read_one_byte(&harness).await.unwrap();
        assert_eq!(harness.resolves.load(Ordering::SeqCst), 2);
        assert_eq!(harness.objects.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn reopening_a_descriptor_uses_its_refreshed_location() {
        let expiry = unix_now_secs() + 3600;
        let harness = refresh_harness(Some(expiry), Some(expiry), SNAPSHOT_A, None, false);
        read_one_byte(&harness).await.unwrap();
        read_one_byte(&harness).await.unwrap();
        assert_eq!(harness.resolves.load(Ordering::SeqCst), 2);
        assert_eq!(harness.objects.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn direct_blob_file_refresh_is_single_shot() {
        let now = unix_now_secs();
        let harness = refresh_harness(Some(now + 3600), Some(now + 3600), SNAPSHOT_A, None, true);
        let error = read_one_byte(&harness).await.unwrap_err();
        assert!(
            error.to_string().contains("expired after refresh"),
            "{error}"
        );
        assert_eq!(harness.resolves.load(Ordering::SeqCst), 2);
        assert_eq!(harness.objects.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn open_blob_file_refresh_preserves_the_resolver_identity() {
        let now = unix_now_secs();
        let harness = refresh_harness(Some(now + 3600), Some(now + 3600), SNAPSHOT_B, None, false);
        let error = read_one_byte(&harness).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("did not verify the query snapshot identity"),
            "{error}"
        );
        assert_eq!(harness.resolves.load(Ordering::SeqCst), 2);
        assert_eq!(harness.objects.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn open_blob_file_refresh_propagates_auth_rejection() {
        let now = unix_now_secs();
        let harness = refresh_harness(
            Some(now + 3600),
            Some(now + 3600),
            SNAPSHOT_A,
            Some(StatusCode::FORBIDDEN),
            false,
        );
        let error = read_one_byte(&harness).await.unwrap_err();
        assert!(error.to_string().contains("403"), "{error}");
        assert_eq!(harness.resolves.load(Ordering::SeqCst), 2);
        assert_eq!(harness.objects.load(Ordering::SeqCst), 1);
    }
}

#[cfg(test)]
mod concurrency_test;
#[cfg(test)]
mod multichunk_test;
