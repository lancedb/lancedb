// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use arrow_array::{Array, LargeBinaryArray, RecordBatch, StructArray, UInt8Array, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use base64::Engine as _;
use bytes::Bytes;
use futures::stream;
use lance_core::datatypes::{BLOB_V2_DESC_FIELD, BLOB_V2_DESC_FIELDS, BlobKind};
use reqwest::{Body, StatusCode, header};
use semver::Version;
use tokio::sync::{Barrier, Notify, oneshot};

use super::{QUERY_SNAPSHOT_HEADER, ROW_ID, ROW_OFFSET, VERSION_HEADER};
use crate::blob::BlobRangeRequest;
use crate::remote::ClientConfig;
use crate::remote::table::RemoteTable;

pub(super) const SNAPSHOT_A: &str =
    "v1:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
pub(super) const TEST_TIMEOUT: Duration = Duration::from_secs(2);
pub(super) const PRESIGNED_URL: &str = "https://objects.example/shared.blob";
pub(super) const FUTURE_EXPIRY: u64 = 4_102_444_800;

pub(super) struct InFlightGuard {
    in_flight: Arc<AtomicUsize>,
}

impl InFlightGuard {
    pub(super) fn enter(in_flight: Arc<AtomicUsize>, max_in_flight: &AtomicUsize) -> Self {
        let active = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        max_in_flight.fetch_max(active, Ordering::SeqCst);
        Self { in_flight }
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

pub(super) fn enable_blob_locations(
    table: &mut RemoteTable<crate::remote::client::test_utils::MockSender>,
) {
    table.client.blob_presign_threshold_bytes = 1;
    let mut headers = http::HeaderMap::new();
    headers.insert("x-lancedb-blob-locations", "1".parse().unwrap());
    table.seed_blob_locations_capability(&headers);
}

pub(super) fn enable_blob_ranges(
    table: &RemoteTable<crate::remote::client::test_utils::MockSender>,
) {
    let mut headers = http::HeaderMap::new();
    headers.insert("x-lancedb-blob-ranges", "1".parse().unwrap());
    table.seed_blob_ranges_capability(&headers);
}

pub fn ipc_stream_response(
    batch: &RecordBatch,
    version: Option<u64>,
    query_version: Option<u64>,
    identity: Option<&str>,
) -> http::Response<Body> {
    let mut bytes = Vec::new();
    let mut writer =
        arrow_ipc::writer::StreamWriter::try_new(&mut bytes, batch.schema_ref()).unwrap();
    writer.write(batch).unwrap();
    writer.finish().unwrap();
    drop(writer);
    let mut builder = http::Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.apache.arrow.stream");
    if let Some(version) = version {
        builder = builder.header(VERSION_HEADER, version.to_string());
    }
    if let Some(qv) = query_version {
        builder = builder.header(super::super::QUERY_VERSION_HEADER, qv.to_string());
    }
    if let Some(id) = identity {
        builder = builder.header(QUERY_SNAPSHOT_HEADER, id);
    }
    builder.body(Body::from(bytes)).unwrap()
}

pub(super) fn blob_column_ipc_bytes(values: &[Option<&[u8]>], column: &str) -> Vec<u8> {
    let array = LargeBinaryArray::from(values.to_vec());
    let batch = RecordBatch::try_from_iter([(column, Arc::new(array) as Arc<dyn Array>)]).unwrap();
    let mut bytes = Vec::new();
    let mut writer =
        arrow_ipc::writer::StreamWriter::try_new(&mut bytes, batch.schema_ref()).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    drop(writer);
    bytes
}

pub(super) fn blob_column_ipc_response(
    values: &[Option<&[u8]>],
    column: &str,
    version: u64,
    identity: &str,
) -> http::Response<Body> {
    http::Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.apache.arrow.stream")
        .header(VERSION_HEADER, version.to_string())
        .header(QUERY_SNAPSHOT_HEADER, identity)
        .body(Body::from(blob_column_ipc_bytes(values, column)))
        .unwrap()
}

pub(super) fn json_locations_response(
    body: serde_json::Value,
    version: u64,
) -> http::Response<Body> {
    http::Response::builder()
        .status(StatusCode::OK)
        .header(VERSION_HEADER, version.to_string())
        .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
        .body(Body::from(body.to_string().into_bytes()))
        .unwrap()
}

pub fn descriptor_array(rows: &[Option<(BlobKind, u64)>]) -> StructArray {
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
        BLOB_V2_DESC_FIELDS.clone(),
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

pub(super) fn row_id_descriptor_response(
    row_ids: &[u64],
    size: u64,
    version: u64,
) -> http::Response<Body> {
    let desc = descriptor_array(&vec![Some((BlobKind::Packed, size)); row_ids.len()]);
    let schema = Arc::new(Schema::new(vec![
        BLOB_V2_DESC_FIELD
            .clone()
            .with_name("image")
            .with_nullable(true),
        Field::new(ROW_ID, DataType::UInt64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(desc),
            Arc::new(UInt64Array::from(row_ids.to_vec())),
        ],
    )
    .unwrap();
    ipc_stream_response(&batch, None, Some(version), Some(SNAPSHOT_A))
}

pub(super) fn offset_descriptor_ipc_bytes(offsets: &[u64], size: u64) -> Vec<u8> {
    let desc = descriptor_array(&vec![Some((BlobKind::Packed, size)); offsets.len()]);
    let schema = Arc::new(Schema::new(vec![
        BLOB_V2_DESC_FIELD
            .clone()
            .with_name("image")
            .with_nullable(true),
        Field::new(ROW_OFFSET, DataType::UInt64, false),
        Field::new(ROW_ID, DataType::UInt64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(desc),
            Arc::new(UInt64Array::from(offsets.to_vec())),
            Arc::new(UInt64Array::from(offsets.to_vec())),
        ],
    )
    .unwrap();
    let mut bytes = Vec::new();
    let mut writer =
        arrow_ipc::writer::StreamWriter::try_new(&mut bytes, batch.schema_ref()).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    drop(writer);
    bytes
}

pub(super) fn parse_range_header(request: &reqwest::Request) -> (u64, u64) {
    let (start, end) = request.headers()[header::RANGE]
        .to_str()
        .unwrap()
        .strip_prefix("bytes=")
        .unwrap()
        .split_once('-')
        .unwrap();
    (start.parse().unwrap(), end.parse().unwrap())
}

pub(super) fn parse_filter_ids(filter: &str) -> Vec<u64> {
    let list = filter.split_once('(').unwrap().1.trim_end_matches(')');
    list.split(',')
        .map(|id| id.trim().parse().unwrap())
        .collect()
}

pub fn presigned_payload(row_id: u64, len: usize) -> Vec<u8> {
    vec![(row_id % 251) as u8; len]
}

// Group 1: Configured concurrency > 8 and cap enforcement.

#[tokio::test]
async fn fetch_blobs_direct_honors_configured_concurrency_above_8() {
    const CONCURRENCY: usize = 16;
    const COUNT: usize = 32;
    const BLOB_LEN: usize = 8;

    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_in_flight = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(CONCURRENCY));

    let mut table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let in_flight = in_flight.clone();
            let max_in_flight = max_in_flight.clone();
            let seen = seen.clone();
            let barrier = barrier.clone();
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    let (start, end) = parse_range_header(&request);
                    let row_id = start / BLOB_LEN as u64;
                    let len = (end - start + 1) as usize;
                    let guard = InFlightGuard::enter(in_flight.clone(), &max_in_flight);
                    let hit = seen.fetch_add(1, Ordering::SeqCst);
                    let barrier = barrier.clone();
                    let body = Body::wrap_stream(stream::once(async move {
                        let _guard = guard;
                        if hit < CONCURRENCY {
                            barrier.wait().await;
                        }
                        Ok::<_, std::io::Error>(Bytes::from(presigned_payload(row_id, len)))
                    }));
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(
                            header::CONTENT_RANGE,
                            format!("bytes {start}-{end}/{}", COUNT * BLOB_LEN),
                        )
                        .body(body)
                        .unwrap();
                }
                assert_eq!(request.url().path(), "/v1/table/my_table/blob_locations/");
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                let ids: Vec<u64> = serde_json::from_value(body["row_ids"].clone()).unwrap();
                let items: Vec<_> = ids
                    .iter()
                    .map(|id| {
                        serde_json::json!({
                            "kind": "presigned",
                            "source_index": 0,
                            "offset": id * BLOB_LEN as u64,
                            "size": BLOB_LEN,
                        })
                    })
                    .collect();
                json_locations_response(
                    serde_json::json!({
                        "sources": [{"url": PRESIGNED_URL, "expires_at_unix_secs": FUTURE_EXPIRY}],
                        "items": items,
                    }),
                    7,
                )
            }
        },
        Some(Version::new(1, 15, 0)),
        ClientConfig {
            blob_request_concurrency: Some(CONCURRENCY),
            ..Default::default()
        },
    );
    enable_blob_locations(&mut table);

    let row_ids: Vec<u64> = (0..COUNT as u64).collect();
    let result = tokio::time::timeout(TEST_TIMEOUT, table.fetch_blobs_impl("image", &row_ids))
        .await
        .expect("direct blob fetches should reach concurrency 16")
        .unwrap();

    assert_eq!(result.len(), COUNT);
    for (idx, row_id) in row_ids.iter().enumerate() {
        assert_eq!(
            result.value(idx),
            presigned_payload(*row_id, BLOB_LEN).as_slice()
        );
    }
    assert_eq!(max_in_flight.load(Ordering::SeqCst), CONCURRENCY);
    assert_eq!(
        table.client.blob_request_semaphore.available_permits(),
        CONCURRENCY
    );
}

#[tokio::test]
async fn fetch_blob_ranges_mixed_direct_honors_configured_concurrency_above_8() {
    const CONCURRENCY: usize = 12;
    const COUNT: usize = 24;
    const BLOB_LEN: usize = 8;

    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_in_flight = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(CONCURRENCY));

    let mut table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let in_flight = in_flight.clone();
            let max_in_flight = max_in_flight.clone();
            let seen = seen.clone();
            let barrier = barrier.clone();
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    let (start, end) = parse_range_header(&request);
                    let row_id = start / BLOB_LEN as u64;
                    let len = (end - start + 1) as usize;
                    let guard = InFlightGuard::enter(in_flight.clone(), &max_in_flight);
                    let hit = seen.fetch_add(1, Ordering::SeqCst);
                    let barrier = barrier.clone();
                    let body = Body::wrap_stream(stream::once(async move {
                        let _guard = guard;
                        if hit < CONCURRENCY {
                            barrier.wait().await;
                        }
                        Ok::<_, std::io::Error>(Bytes::from(presigned_payload(row_id, len)))
                    }));
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(
                            header::CONTENT_RANGE,
                            format!("bytes {start}-{end}/{}", COUNT * BLOB_LEN),
                        )
                        .body(body)
                        .unwrap();
                }
                assert_eq!(request.url().path(), "/v1/table/my_table/blob_locations/");
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                let ids: Vec<u64> = serde_json::from_value(body["row_ids"].clone()).unwrap();
                let items: Vec<_> = ids
                    .iter()
                    .map(|id| {
                        serde_json::json!({
                            "kind": "presigned",
                            "source_index": 0,
                            "offset": id * BLOB_LEN as u64,
                            "size": BLOB_LEN,
                        })
                    })
                    .collect();
                json_locations_response(
                    serde_json::json!({
                        "sources": [{"url": PRESIGNED_URL, "expires_at_unix_secs": FUTURE_EXPIRY}],
                        "items": items,
                    }),
                    7,
                )
            }
        },
        Some(Version::new(1, 15, 0)),
        ClientConfig {
            blob_request_concurrency: Some(CONCURRENCY),
            ..Default::default()
        },
    );
    enable_blob_ranges(&table);
    enable_blob_locations(&mut table);

    let requests: Vec<_> = (0..COUNT as u64)
        .map(|row_id| BlobRangeRequest::new(row_id, 0, BLOB_LEN as u64))
        .collect();
    let result = tokio::time::timeout(
        TEST_TIMEOUT,
        table.fetch_blob_ranges_impl("image", &requests),
    )
    .await
    .expect("direct range fetches should reach concurrency 12")
    .unwrap();

    assert_eq!(result.len(), COUNT);
    for (idx, req) in requests.iter().enumerate() {
        assert_eq!(
            result.value(idx),
            presigned_payload(req.row_id, BLOB_LEN).as_slice()
        );
    }
    assert_eq!(max_in_flight.load(Ordering::SeqCst), CONCURRENCY);
}

#[tokio::test]
async fn remote_blob_file_read_ranges_honors_client_concurrency_above_8() {
    const CONCURRENCY: usize = 12;
    const COUNT: usize = 24;
    const RANGE_LEN: usize = 4;
    const BLOB_SIZE: usize = COUNT * RANGE_LEN;

    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_in_flight = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(CONCURRENCY));

    let table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let in_flight = in_flight.clone();
            let max_in_flight = max_in_flight.clone();
            let seen = seen.clone();
            let barrier = barrier.clone();
            move |request| {
                let (start, end) = parse_range_header(&request);
                if start == 0 && end == 0 {
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, format!("bytes 0-0/{BLOB_SIZE}"))
                        .header(VERSION_HEADER, "7")
                        .body(Body::from(vec![0u8]))
                        .unwrap();
                }
                let index = start / RANGE_LEN as u64;
                let len = (end - start + 1) as usize;
                let guard = InFlightGuard::enter(in_flight.clone(), &max_in_flight);
                let hit = seen.fetch_add(1, Ordering::SeqCst);
                let barrier = barrier.clone();
                let body = Body::wrap_stream(stream::once(async move {
                    let _guard = guard;
                    if hit < CONCURRENCY {
                        barrier.wait().await;
                    }
                    Ok::<_, std::io::Error>(Bytes::from(vec![index as u8; len]))
                }));
                http::Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(
                        header::CONTENT_RANGE,
                        format!("bytes {start}-{end}/{BLOB_SIZE}"),
                    )
                    .header(VERSION_HEADER, "7")
                    .body(body)
                    .unwrap()
            }
        },
        Some(Version::new(1, 15, 0)),
        ClientConfig {
            blob_request_concurrency: Some(CONCURRENCY),
            ..Default::default()
        },
    );
    let snapshot = table.snapshot_read_state().await;
    let file = table
        .fetch_blob_files_with_snapshot("image", &[10], snapshot, false, None)
        .await
        .unwrap()
        .pop()
        .unwrap()
        .unwrap();

    let ranges: Vec<_> = (0..COUNT as u64)
        .map(|i| (i * RANGE_LEN as u64)..((i + 1) * RANGE_LEN as u64))
        .collect();
    let result = tokio::time::timeout(TEST_TIMEOUT, file.read_ranges(&ranges))
        .await
        .expect("read_ranges should reach concurrency 12")
        .unwrap();

    assert_eq!(result.len(), COUNT);
    for (idx, bytes) in result.iter().enumerate() {
        assert_eq!(bytes.as_ref(), vec![idx as u8; RANGE_LEN].as_slice());
    }
    assert_eq!(max_in_flight.load(Ordering::SeqCst), CONCURRENCY);
}

#[tokio::test]
async fn probe_blob_files_honors_configured_concurrency_above_8() {
    const CONCURRENCY: usize = 12;
    const COUNT: usize = 24;

    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_in_flight = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(CONCURRENCY));

    let table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let in_flight = in_flight.clone();
            let max_in_flight = max_in_flight.clone();
            let seen = seen.clone();
            let barrier = barrier.clone();
            move |request| {
                let path = request.url().path();
                let row_id: u64 = path
                    .strip_prefix("/v1/table/my_table/blob/image/")
                    .unwrap()
                    .strip_suffix("/bytes")
                    .unwrap()
                    .parse()
                    .unwrap();
                let guard = InFlightGuard::enter(in_flight.clone(), &max_in_flight);
                let hit = seen.fetch_add(1, Ordering::SeqCst);
                let barrier = barrier.clone();
                let body = Body::wrap_stream(stream::once(async move {
                    let _guard = guard;
                    if hit < CONCURRENCY {
                        barrier.wait().await;
                    }
                    Ok::<_, std::io::Error>(Bytes::from_static(b"x"))
                }));
                http::Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(header::CONTENT_RANGE, format!("bytes 0-0/{}", 100 + row_id))
                    .header(VERSION_HEADER, "7")
                    .body(body)
                    .unwrap()
            }
        },
        Some(Version::new(1, 15, 0)),
        ClientConfig {
            blob_request_concurrency: Some(CONCURRENCY),
            ..Default::default()
        },
    );

    let row_ids: Vec<u64> = (0..COUNT as u64).collect();
    let snapshot = table.snapshot_read_state().await;
    let files = tokio::time::timeout(
        TEST_TIMEOUT,
        table.fetch_blob_files_with_snapshot("image", &row_ids, snapshot, false, None),
    )
    .await
    .expect("probe_blob_files should reach concurrency 12")
    .unwrap();

    assert_eq!(files.len(), COUNT);
    for (idx, file) in files.into_iter().enumerate() {
        assert_eq!(file.unwrap().size(), 100 + idx as u64);
    }
    assert_eq!(max_in_flight.load(Ordering::SeqCst), CONCURRENCY);
}

#[tokio::test]
async fn fetch_blob_ranges_legacy_runs_concurrently_up_to_cap() {
    const CONCURRENCY: usize = 8;
    const NON_NULL: usize = 16;

    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_in_flight = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(CONCURRENCY));

    let table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let in_flight = in_flight.clone();
            let max_in_flight = max_in_flight.clone();
            let seen = seen.clone();
            let barrier = barrier.clone();
            move |request| {
                let path = request.url().path();
                if path.ends_with("/query/") {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    let ids = parse_filter_ids(body["filter"].as_str().unwrap());
                    let desc_rows: Vec<_> = ids
                        .iter()
                        .map(|&id| {
                            if id == 999 {
                                None
                            } else {
                                Some((BlobKind::Packed, 16))
                            }
                        })
                        .collect();
                    let schema = Arc::new(Schema::new(vec![
                        BLOB_V2_DESC_FIELD
                            .clone()
                            .with_name("image")
                            .with_nullable(true),
                        Field::new(ROW_ID, DataType::UInt64, false),
                    ]));
                    let batch = RecordBatch::try_new(
                        schema,
                        vec![
                            Arc::new(descriptor_array(&desc_rows)),
                            Arc::new(UInt64Array::from(ids)),
                        ],
                    )
                    .unwrap();
                    return ipc_stream_response(&batch, Some(7), Some(7), Some(SNAPSHOT_A));
                }
                let row_id: u64 = path
                    .strip_prefix("/v1/table/my_table/blob/image/")
                    .unwrap()
                    .strip_suffix("/bytes")
                    .unwrap()
                    .parse()
                    .unwrap();
                let (start, end) = parse_range_header(&request);
                let len = (end - start + 1) as usize;
                let guard = InFlightGuard::enter(in_flight.clone(), &max_in_flight);
                let hit = seen.fetch_add(1, Ordering::SeqCst);
                let barrier = barrier.clone();
                let body = Body::wrap_stream(stream::once(async move {
                    let _guard = guard;
                    if hit < CONCURRENCY {
                        barrier.wait().await;
                    }
                    Ok::<_, std::io::Error>(Bytes::from(vec![row_id as u8; len]))
                }));
                http::Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(header::CONTENT_RANGE, format!("bytes {start}-{end}/16"))
                    .header(VERSION_HEADER, "7")
                    .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                    .body(body)
                    .unwrap()
            }
        },
        Some(Version::new(1, 15, 0)),
        ClientConfig {
            blob_request_concurrency: Some(CONCURRENCY),
            ..Default::default()
        },
    );

    let mut requests = Vec::new();
    for id in 0..NON_NULL as u64 {
        if id == 4 {
            requests.push(BlobRangeRequest::new(999, 0, 4));
        }
        let len = if id == 8 { 0 } else { 4 };
        requests.push(BlobRangeRequest::new(id, 0, len));
    }

    let result = tokio::time::timeout(
        TEST_TIMEOUT,
        table.fetch_blob_ranges_impl("image", &requests),
    )
    .await
    .expect("legacy range reads should overlap up to cap 8")
    .unwrap();

    assert_eq!(result.len(), requests.len());
    for (idx, req) in requests.iter().enumerate() {
        if req.row_id == 999 {
            assert!(result.is_null(idx));
        } else {
            assert_eq!(
                result.value(idx),
                vec![req.row_id as u8; req.length as usize].as_slice()
            );
        }
    }
    assert_eq!(max_in_flight.load(Ordering::SeqCst), CONCURRENCY);
}

// Group 2: Head-of-line straggler non-blocking proof.

#[tokio::test]
async fn read_ranges_and_direct_fetch_do_not_stall_behind_index_0() {
    const CONCURRENCY: usize = 4;
    const COUNT: usize = 10;
    const RANGE_LEN: usize = 4;

    // Part A: RemoteBlobFile::read_ranges
    let (release_idx0_tx, release_idx0_rx) = oneshot::channel::<()>();
    let release_idx0_rx = Arc::new(StdMutex::new(Some(release_idx0_rx)));
    let tail_completed = Arc::new(AtomicUsize::new(0));
    let tail_done = Arc::new(Notify::new());

    let table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let release_idx0_rx = release_idx0_rx.clone();
            let tail_completed = tail_completed.clone();
            let tail_done = tail_done.clone();
            move |request| {
                let (start, end) = parse_range_header(&request);
                if start == 0 && end == 0 {
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(
                            header::CONTENT_RANGE,
                            format!("bytes 0-0/{}", COUNT * RANGE_LEN),
                        )
                        .header(VERSION_HEADER, "7")
                        .body(Body::from(vec![0u8]))
                        .unwrap();
                }
                let index = (start / RANGE_LEN as u64) as usize;
                let len = (end - start + 1) as usize;
                if index == 0 {
                    let rx = release_idx0_rx.lock().unwrap().take().unwrap();
                    let body = Body::wrap_stream(stream::once(async move {
                        let _ = rx.await;
                        Ok::<_, std::io::Error>(Bytes::from(vec![0u8; len]))
                    }));
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(
                            header::CONTENT_RANGE,
                            format!("bytes {start}-{end}/{}", COUNT * RANGE_LEN),
                        )
                        .header(VERSION_HEADER, "7")
                        .body(body)
                        .unwrap();
                }
                let tail_completed = tail_completed.clone();
                let tail_done = tail_done.clone();
                let body = Body::wrap_stream(stream::once(async move {
                    if tail_completed.fetch_add(1, Ordering::SeqCst) + 1 == COUNT - 1 {
                        tail_done.notify_one();
                    }
                    Ok::<_, std::io::Error>(Bytes::from(vec![index as u8; len]))
                }));
                http::Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(
                        header::CONTENT_RANGE,
                        format!("bytes {start}-{end}/{}", COUNT * RANGE_LEN),
                    )
                    .header(VERSION_HEADER, "7")
                    .body(body)
                    .unwrap()
            }
        },
        Some(Version::new(1, 15, 0)),
        ClientConfig {
            blob_request_concurrency: Some(CONCURRENCY),
            ..Default::default()
        },
    );
    let snapshot = table.snapshot_read_state().await;
    let file = table
        .fetch_blob_files_with_snapshot("image", &[10], snapshot, false, None)
        .await
        .unwrap()
        .pop()
        .unwrap()
        .unwrap();
    let ranges: Vec<_> = (0..COUNT as u64)
        .map(|i| (i * RANGE_LEN as u64)..((i + 1) * RANGE_LEN as u64))
        .collect();
    let task = tokio::spawn(async move { file.read_ranges(&ranges).await });
    tokio::time::timeout(TEST_TIMEOUT, tail_done.notified())
        .await
        .expect("ranges 1..10 should finish while index 0 is blocked");
    assert_eq!(tail_completed.load(Ordering::SeqCst), COUNT - 1);
    release_idx0_tx.send(()).unwrap();
    let out = task.await.unwrap().unwrap();
    for (idx, bytes) in out.iter().enumerate() {
        assert_eq!(bytes.as_ref(), vec![idx as u8; RANGE_LEN].as_slice());
    }

    // Part B: fetch_blobs_locations_batch direct fetch
    let (release_idx0_tx, release_idx0_rx) = oneshot::channel::<()>();
    let release_idx0_rx = Arc::new(StdMutex::new(Some(release_idx0_rx)));
    let tail_completed = Arc::new(AtomicUsize::new(0));
    let tail_done = Arc::new(Notify::new());

    let mut table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let release_idx0_rx = release_idx0_rx.clone();
            let tail_completed = tail_completed.clone();
            let tail_done = tail_done.clone();
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    let (start, end) = parse_range_header(&request);
                    let row_id = (start / RANGE_LEN as u64) as usize;
                    let len = (end - start + 1) as usize;
                    let body = if row_id == 0 {
                        let rx = release_idx0_rx.lock().unwrap().take().unwrap();
                        Body::wrap_stream(stream::once(async move {
                            let _ = rx.await;
                            Ok::<_, std::io::Error>(Bytes::from(vec![0u8; len]))
                        }))
                    } else {
                        let tail_completed = tail_completed.clone();
                        let tail_done = tail_done.clone();
                        Body::wrap_stream(stream::once(async move {
                            if tail_completed.fetch_add(1, Ordering::SeqCst) + 1 == COUNT - 1 {
                                tail_done.notify_one();
                            }
                            Ok::<_, std::io::Error>(Bytes::from(vec![row_id as u8; len]))
                        }))
                    };
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(
                            header::CONTENT_RANGE,
                            format!("bytes {start}-{end}/{}", COUNT * RANGE_LEN),
                        )
                        .body(body)
                        .unwrap();
                }
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                let ids: Vec<u64> = serde_json::from_value(body["row_ids"].clone()).unwrap();
                let items: Vec<_> = ids
                    .iter()
                    .map(|id| {
                        serde_json::json!({
                            "kind": "presigned",
                            "source_index": 0,
                            "offset": id * RANGE_LEN as u64,
                            "size": RANGE_LEN,
                        })
                    })
                    .collect();
                json_locations_response(
                    serde_json::json!({
                        "sources": [{"url": PRESIGNED_URL, "expires_at_unix_secs": FUTURE_EXPIRY}],
                        "items": items,
                    }),
                    7,
                )
            }
        },
        Some(Version::new(1, 15, 0)),
        ClientConfig {
            blob_request_concurrency: Some(CONCURRENCY),
            ..Default::default()
        },
    );
    enable_blob_locations(&mut table);
    let row_ids: Vec<u64> = (0..COUNT as u64).collect();
    let task = tokio::spawn(async move { table.fetch_blobs_impl("image", &row_ids).await });
    tokio::time::timeout(TEST_TIMEOUT, tail_done.notified())
        .await
        .expect("direct blobs 1..10 should finish while index 0 is blocked");
    assert_eq!(tail_completed.load(Ordering::SeqCst), COUNT - 1);
    release_idx0_tx.send(()).unwrap();
    let out = task.await.unwrap().unwrap();
    assert_eq!(out.len(), COUNT);
    for idx in 0..COUNT {
        assert_eq!(out.value(idx), vec![idx as u8; RANGE_LEN].as_slice());
    }
}

// Group 3: Proxy/direct overlap and copy elimination.

#[tokio::test]
async fn fetch_blobs_locations_batch_overlaps_proxy_and_direct() {
    let barrier = Arc::new(Barrier::new(2));
    let mut table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let barrier = barrier.clone();
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    let barrier = barrier.clone();
                    let body = Body::wrap_stream(stream::once(async move {
                        barrier.wait().await;
                        Ok::<_, std::io::Error>(Bytes::from_static(b"DIRECT!"))
                    }));
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, "bytes 0-6/7")
                        .body(body)
                        .unwrap();
                }
                let path = request.url().path();
                if path == "/v1/table/my_table/blob_locations/" {
                    return json_locations_response(
                        serde_json::json!({
                            "sources": [{"url": PRESIGNED_URL, "expires_at_unix_secs": FUTURE_EXPIRY}],
                            "items": [
                                {"kind": "presigned", "source_index": 0, "offset": 0, "size": 7},
                                {"kind": "proxy", "size": 5},
                            ],
                        }),
                        7,
                    );
                }
                assert_eq!(path, "/v1/table/my_table/fetch_blobs/");
                let barrier = barrier.clone();
                let ipc = blob_column_ipc_bytes(&[Some(b"PROXY")], "image");
                let body = Body::wrap_stream(stream::once(async move {
                    barrier.wait().await;
                    Ok::<_, std::io::Error>(Bytes::from(ipc))
                }));
                http::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "application/vnd.apache.arrow.stream")
                    .header(VERSION_HEADER, "7")
                    .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                    .body(body)
                    .unwrap()
            }
        },
        Some(Version::new(1, 15, 0)),
        ClientConfig {
            blob_request_concurrency: Some(2),
            ..Default::default()
        },
    );
    enable_blob_locations(&mut table);

    let out = tokio::time::timeout(TEST_TIMEOUT, table.fetch_blobs_impl("image", &[10, 20]))
        .await
        .expect("proxy and direct reads must overlap")
        .unwrap();
    assert_eq!(
        out,
        LargeBinaryArray::from(vec![Some(b"DIRECT!".as_slice()), Some(b"PROXY".as_slice())])
    );
}

#[tokio::test]
async fn fetch_blob_ranges_mixed_overlaps_proxy_and_direct() {
    let barrier = Arc::new(Barrier::new(2));
    let mut table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let barrier = barrier.clone();
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    let barrier = barrier.clone();
                    let body = Body::wrap_stream(stream::once(async move {
                        barrier.wait().await;
                        Ok::<_, std::io::Error>(Bytes::from_static(b"DIRECT!"))
                    }));
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, "bytes 0-6/7")
                        .body(body)
                        .unwrap();
                }
                let path = request.url().path();
                if path == "/v1/table/my_table/blob_locations/" {
                    return json_locations_response(
                        serde_json::json!({
                            "sources": [{"url": PRESIGNED_URL, "expires_at_unix_secs": FUTURE_EXPIRY}],
                            "items": [
                                {"kind": "presigned", "source_index": 0, "offset": 0, "size": 7},
                                {"kind": "proxy", "size": 5},
                            ],
                        }),
                        7,
                    );
                }
                assert_eq!(path, "/v1/table/my_table/fetch_blob_ranges/");
                let barrier = barrier.clone();
                let ipc = blob_column_ipc_bytes(&[Some(b"PROXY")], "value");
                let body = Body::wrap_stream(stream::once(async move {
                    barrier.wait().await;
                    Ok::<_, std::io::Error>(Bytes::from(ipc))
                }));
                http::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "application/vnd.apache.arrow.stream")
                    .header(VERSION_HEADER, "7")
                    .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                    .body(body)
                    .unwrap()
            }
        },
        Some(Version::new(1, 15, 0)),
        ClientConfig {
            blob_request_concurrency: Some(2),
            ..Default::default()
        },
    );
    enable_blob_ranges(&table);
    enable_blob_locations(&mut table);

    let requests = [
        BlobRangeRequest::new(10, 0, 7),
        BlobRangeRequest::new(20, 0, 5),
    ];
    let out = tokio::time::timeout(
        TEST_TIMEOUT,
        table.fetch_blob_ranges_impl("image", &requests),
    )
    .await
    .expect("mixed proxy and direct ranges must overlap")
    .unwrap();
    assert_eq!(
        out,
        LargeBinaryArray::from(vec![Some(b"DIRECT!".as_slice()), Some(b"PROXY".as_slice())])
    );
}

#[tokio::test]
async fn fetch_blobs_all_proxy_batch_returns_without_extra_copy_and_preserves_nulls() {
    let inline_bytes = b"inline!";
    let inline_b64 = base64::engine::general_purpose::STANDARD.encode(inline_bytes);

    let mut all_proxy_table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        move |request| {
            let path = request.url().path();
            if path == "/v1/table/my_table/blob_locations/" {
                return json_locations_response(
                    serde_json::json!({
                        "sources": [],
                        "items": [
                            {"kind": "proxy", "size": 5},
                            {"kind": "proxy", "size": 0},
                            {"kind": "proxy", "size": 3},
                            {"kind": "proxy", "size": 6},
                        ],
                    }),
                    7,
                );
            }
            assert_eq!(path, "/v1/table/my_table/fetch_blobs/");
            blob_column_ipc_response(
                &[Some(b"hello"), Some(b""), None, Some(b"world!")],
                "image",
                7,
                SNAPSHOT_A,
            )
        },
        Some(Version::new(1, 15, 0)),
        ClientConfig::default(),
    );
    enable_blob_locations(&mut all_proxy_table);
    let out = all_proxy_table
        .fetch_blobs_impl("image", &[1, 2, 3, 4])
        .await
        .unwrap();
    assert_eq!(
        out,
        LargeBinaryArray::from(vec![
            Some(b"hello".as_slice()),
            Some(b"".as_slice()),
            None,
            Some(b"world!".as_slice()),
        ])
    );

    let mut mixed_table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        move |request| {
            if request.url().host_str() == Some("objects.example") {
                return http::Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(header::CONTENT_RANGE, "bytes 0-5/6")
                    .body(Body::from(b"direct".to_vec()))
                    .unwrap();
            }
            let path = request.url().path();
            if path == "/v1/table/my_table/blob_locations/" {
                return json_locations_response(
                    serde_json::json!({
                        "sources": [{"url": PRESIGNED_URL, "expires_at_unix_secs": FUTURE_EXPIRY}],
                        "items": [
                            {"kind": "inline", "size": inline_bytes.len(), "data_base64": inline_b64},
                            null,
                            {"kind": "proxy", "size": 5},
                            {"kind": "presigned", "source_index": 0, "offset": 0, "size": 6},
                        ],
                    }),
                    7,
                );
            }
            assert_eq!(path, "/v1/table/my_table/fetch_blobs/");
            blob_column_ipc_response(&[Some(b"proxy")], "image", 7, SNAPSHOT_A)
        },
        Some(Version::new(1, 15, 0)),
        ClientConfig::default(),
    );
    enable_blob_locations(&mut mixed_table);
    let out = mixed_table
        .fetch_blobs_impl("image", &[1, 2, 3, 4])
        .await
        .unwrap();
    assert_eq!(
        out,
        LargeBinaryArray::from(vec![
            Some(inline_bytes.as_slice()),
            None,
            Some(b"proxy".as_slice()),
            Some(b"direct".as_slice()),
        ])
    );
}
