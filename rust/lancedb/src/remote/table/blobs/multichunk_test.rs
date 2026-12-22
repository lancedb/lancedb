// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use arrow_array::{Array, LargeBinaryArray};
use bytes::Bytes;
use futures::{StreamExt, stream};
use reqwest::{Body, StatusCode, header};
use semver::Version;
use tokio::sync::{Barrier, Notify, oneshot};

use super::concurrency_test::{
    FUTURE_EXPIRY, InFlightGuard, PRESIGNED_URL, SNAPSHOT_A, TEST_TIMEOUT, blob_column_ipc_bytes,
    blob_column_ipc_response, enable_blob_locations, enable_blob_ranges, json_locations_response,
    offset_descriptor_ipc_bytes, parse_filter_ids, parse_range_header, row_id_descriptor_response,
};
use super::{MAX_FETCH_BLOBS_ROW_IDS, QUERY_SNAPSHOT_HEADER, VERSION_HEADER};
use crate::blob::BlobRangeRequest;
use crate::remote::table::RemoteTable;
use crate::remote::{ClientConfig, RetryConfig};
use crate::table::BaseTable;

// Group 4: Multi-chunk (> 1024) parallel resolution and edge cases.

#[tokio::test]
async fn resolve_blob_range_locations_pins_chunk_0_then_parallelizes_remaining_chunks() {
    let chunk0_done = Arc::new(AtomicBool::new(false));
    let tail_barrier = Arc::new(Barrier::new(3));
    let total = 3 * MAX_FETCH_BLOBS_ROW_IDS + 1;

    let mut table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let chunk0_done = chunk0_done.clone();
            let tail_barrier = tail_barrier.clone();
            move |request| {
                let path = request.url().path();
                if path == "/v1/table/my_table/fetch_blob_ranges/" {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    let ranges = body["ranges"].as_array().unwrap();
                    let values: Vec<_> = ranges.iter().map(|_| Some(b"a".as_slice())).collect();
                    return blob_column_ipc_response(&values, "value", 7, SNAPSHOT_A);
                }
                assert_eq!(path, "/v1/table/my_table/blob_locations/");
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                let ids: Vec<u64> = serde_json::from_value(body["row_ids"].clone()).unwrap();
                let items: Vec<_> = ids
                    .iter()
                    .map(|_| serde_json::json!({"kind": "proxy", "size": 1}))
                    .collect();
                let payload = serde_json::json!({"sources": [], "items": items})
                    .to_string()
                    .into_bytes();
                if ids[0] == 0 {
                    assert!(body["version"].is_null());
                    chunk0_done.store(true, Ordering::SeqCst);
                    return http::Response::builder()
                        .status(StatusCode::OK)
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                        .body(Body::from(payload))
                        .unwrap();
                }
                assert!(chunk0_done.load(Ordering::SeqCst));
                assert_eq!(body["version"], 7);
                assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
                let tail_barrier = tail_barrier.clone();
                let body = Body::wrap_stream(stream::once(async move {
                    tail_barrier.wait().await;
                    Ok::<_, std::io::Error>(Bytes::from(payload))
                }));
                http::Response::builder()
                    .status(StatusCode::OK)
                    .header(VERSION_HEADER, "7")
                    .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                    .body(body)
                    .unwrap()
            }
        },
        Some(Version::new(1, 15, 0)),
        ClientConfig {
            blob_request_concurrency: Some(4),
            ..Default::default()
        },
    );
    enable_blob_ranges(&table);
    enable_blob_locations(&mut table);

    let requests: Vec<_> = (0..total as u64)
        .map(|row_id| BlobRangeRequest::new(row_id, 0, 1))
        .collect();
    let out = tokio::time::timeout(
        TEST_TIMEOUT,
        table.fetch_blob_ranges_impl("image", &requests),
    )
    .await
    .expect("chunks 1..3 should resolve concurrently after chunk 0 pins")
    .unwrap();
    assert_eq!(out.len(), total);
}

#[tokio::test]
async fn resolve_blob_file_candidates_pins_chunk_0_then_parallelizes_remaining_chunks() {
    let chunk0_done = Arc::new(AtomicBool::new(false));
    let tail_barrier = Arc::new(Barrier::new(3));
    let total = 3 * MAX_FETCH_BLOBS_ROW_IDS + 1;

    let mut table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let chunk0_done = chunk0_done.clone();
            let tail_barrier = tail_barrier.clone();
            move |request| {
                let path = request.url().path();
                if path == "/v1/table/my_table/query/" {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    let ids = parse_filter_ids(body["filter"].as_str().unwrap());
                    return row_id_descriptor_response(&ids, 4, 7);
                }
                assert_eq!(path, "/v1/table/my_table/blob_locations/");
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                let ids: Vec<u64> = serde_json::from_value(body["row_ids"].clone()).unwrap();
                let items: Vec<_> = ids
                    .iter()
                    .map(|_| serde_json::json!({"kind": "proxy", "size": 4}))
                    .collect();
                let payload = serde_json::json!({"sources": [], "items": items})
                    .to_string()
                    .into_bytes();
                assert_eq!(body["version"], 7);
                assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
                if ids[0] == 0 {
                    chunk0_done.store(true, Ordering::SeqCst);
                    return http::Response::builder()
                        .status(StatusCode::OK)
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                        .body(Body::from(payload))
                        .unwrap();
                }
                assert!(chunk0_done.load(Ordering::SeqCst));
                let tail_barrier = tail_barrier.clone();
                let body = Body::wrap_stream(stream::once(async move {
                    tail_barrier.wait().await;
                    Ok::<_, std::io::Error>(Bytes::from(payload))
                }));
                http::Response::builder()
                    .status(StatusCode::OK)
                    .header(VERSION_HEADER, "7")
                    .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                    .body(body)
                    .unwrap()
            }
        },
        Some(Version::new(1, 15, 0)),
        ClientConfig {
            blob_request_concurrency: Some(4),
            ..Default::default()
        },
    );
    enable_blob_locations(&mut table);

    let row_ids: Vec<u64> = (0..total as u64).collect();
    let files = tokio::time::timeout(TEST_TIMEOUT, table.fetch_blob_files_impl("image", &row_ids))
        .await
        .expect("candidate chunks 1..3 should resolve concurrently after chunk 0")
        .unwrap();
    assert_eq!(files.len(), total);
}

#[tokio::test]
async fn take_blob_files_pins_chunk_0_then_parallelizes_remaining_chunks() {
    let chunk0_done = Arc::new(AtomicBool::new(false));
    let tail_barrier = Arc::new(Barrier::new(3));
    let total = 3 * MAX_FETCH_BLOBS_ROW_IDS + 1;

    let table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let chunk0_done = chunk0_done.clone();
            let tail_barrier = tail_barrier.clone();
            move |request| {
                assert_eq!(request.url().path(), "/v1/table/my_table/query/");
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                let offsets = parse_filter_ids(body["filter"].as_str().unwrap());
                let ipc = offset_descriptor_ipc_bytes(&offsets, 4);
                if offsets[0] == 0 {
                    assert!(body["version"].is_null());
                    chunk0_done.store(true, Ordering::SeqCst);
                    return http::Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "application/vnd.apache.arrow.stream")
                        .header(VERSION_HEADER, "7")
                        .header(super::super::QUERY_VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                        .body(Body::from(ipc))
                        .unwrap();
                }
                assert!(chunk0_done.load(Ordering::SeqCst));
                assert_eq!(body["version"], 7);
                assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
                let tail_barrier = tail_barrier.clone();
                let body = Body::wrap_stream(stream::once(async move {
                    tail_barrier.wait().await;
                    Ok::<_, std::io::Error>(Bytes::from(ipc))
                }));
                http::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "application/vnd.apache.arrow.stream")
                    .header(VERSION_HEADER, "7")
                    .header(super::super::QUERY_VERSION_HEADER, "7")
                    .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                    .body(body)
                    .unwrap()
            }
        },
        Some(Version::new(1, 15, 0)),
        ClientConfig {
            blob_request_concurrency: Some(4),
            ..Default::default()
        },
    );

    let offsets: Vec<u64> = (0..total as u64).collect();
    let files = tokio::time::timeout(TEST_TIMEOUT, table.take_blob_files_impl("image", &offsets))
        .await
        .expect("take_blob_files chunks 1..3 should resolve concurrently after chunk 0")
        .unwrap();
    assert_eq!(files.len(), total);
}

#[tokio::test]
async fn fetch_blob_sizes_metadata_only_parallelizes_after_chunk_0_and_handles_rolling_upgrade() {
    let total = 3 * MAX_FETCH_BLOBS_ROW_IDS + 1;
    let row_ids: Vec<u64> = (0..total as u64).collect();

    // (a) Happy path: chunk 0 pins, chunks 1..3 hit 3-party barrier.
    let chunk0_done = Arc::new(AtomicBool::new(false));
    let tail_barrier = Arc::new(Barrier::new(3));
    let table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let chunk0_done = chunk0_done.clone();
            let tail_barrier = tail_barrier.clone();
            move |request| {
                assert_eq!(request.url().path(), "/v1/table/my_table/blob_locations/");
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                let ids: Vec<u64> =
                    serde_json::from_value(body["metadata_only"]["row_ids"].clone()).unwrap();
                let payload = serde_json::to_vec(&serde_json::json!({
                    "metadata_only": true,
                    "sizes": vec![Some(4u64); ids.len()],
                }))
                .unwrap();
                if ids[0] == 0 {
                    assert!(body["version"].is_null());
                    chunk0_done.store(true, Ordering::SeqCst);
                    return http::Response::builder()
                        .status(StatusCode::OK)
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                        .body(Body::from(payload))
                        .unwrap();
                }
                assert!(chunk0_done.load(Ordering::SeqCst));
                assert_eq!(body["version"], 7);
                assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
                let tail_barrier = tail_barrier.clone();
                let body = Body::wrap_stream(stream::once(async move {
                    tail_barrier.wait().await;
                    Ok::<_, std::io::Error>(Bytes::from(payload))
                }));
                http::Response::builder()
                    .status(StatusCode::OK)
                    .header(VERSION_HEADER, "7")
                    .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                    .body(body)
                    .unwrap()
            }
        },
        Some(Version::new(1, 16, 0)),
        ClientConfig {
            blob_request_concurrency: Some(4),
            ..Default::default()
        },
    );
    let files = tokio::time::timeout(TEST_TIMEOUT, table.fetch_blob_files_impl("image", &row_ids))
        .await
        .expect("metadata_only chunks 1..3 should resolve concurrently")
        .unwrap();
    assert_eq!(files.len(), total);

    // (b) Rolling upgrade: chunk 1 returns 404 and falls back to take_blob_descriptor_chunk.
    let fallback_queries = Arc::new(AtomicUsize::new(0));
    let table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let fallback_queries = fallback_queries.clone();
            move |request| {
                let path = request.url().path();
                if path == "/v1/table/my_table/query/" {
                    fallback_queries.fetch_add(1, Ordering::SeqCst);
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["version"], 7);
                    assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
                    let ids = parse_filter_ids(body["filter"].as_str().unwrap());
                    return row_id_descriptor_response(&ids, 4, 7);
                }
                assert_eq!(path, "/v1/table/my_table/blob_locations/");
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                let ids: Vec<u64> =
                    serde_json::from_value(body["metadata_only"]["row_ids"].clone()).unwrap();
                if ids[0] == MAX_FETCH_BLOBS_ROW_IDS as u64 {
                    return http::Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .body(Body::from(Vec::new()))
                        .unwrap();
                }
                let payload = serde_json::to_vec(&serde_json::json!({
                    "metadata_only": true,
                    "sizes": vec![Some(4u64); ids.len()],
                }))
                .unwrap();
                http::Response::builder()
                    .status(StatusCode::OK)
                    .header(VERSION_HEADER, "7")
                    .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                    .body(Body::from(payload))
                    .unwrap()
            }
        },
        Some(Version::new(1, 16, 0)),
        ClientConfig {
            blob_request_concurrency: Some(4),
            ..Default::default()
        },
    );
    let files = tokio::time::timeout(TEST_TIMEOUT, table.fetch_blob_files_impl("image", &row_ids))
        .await
        .expect("rolling upgrade fallback should complete")
        .unwrap();
    assert_eq!(files.len(), total);
    assert!(fallback_queries.load(Ordering::SeqCst) >= 1);
}

// Group 5: Freshness preservation (#6582) on multi-chunk calls.

#[tokio::test]
async fn multi_chunk_resolve_blob_range_locations_advances_min_read_version_and_fences_stale_generation()
 {
    let total = 2 * MAX_FETCH_BLOBS_ROW_IDS + 1;
    let requests: Vec<_> = (0..total as u64)
        .map(|row_id| BlobRangeRequest::new(row_id, 0, 1))
        .collect();

    let make_table = || {
        let mut table = RemoteTable::new_mock_with_version_and_config(
            "my_table".to_string(),
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    let (start, end) = parse_range_header(&request);
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(
                            header::CONTENT_RANGE,
                            format!("bytes {start}-{end}/{total}"),
                        )
                        .body(Body::from(vec![b'a'; (end - start + 1) as usize]))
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
                            "offset": id,
                            "size": 1,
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
            },
            Some(Version::new(1, 15, 0)),
            ClientConfig {
                blob_request_concurrency: Some(3),
                ..Default::default()
            },
        );
        enable_blob_ranges(&table);
        enable_blob_locations(&mut table);
        table
    };

    // Unpinned handle advances min_read_version.
    let unpinned = make_table();
    unpinned
        .fetch_blob_ranges_impl("image", &requests)
        .await
        .unwrap();
    assert_eq!(unpinned.freshness.lock().unwrap().min_read_version, Some(7));

    // Pinned handle does not leak min_read_version.
    let pinned = make_table();
    *pinned.version.write().await = Some(7);
    pinned.freshness.lock().unwrap().pinned = true;
    pinned
        .fetch_blob_ranges_impl("image", &requests)
        .await
        .unwrap();
    assert_eq!(pinned.freshness.lock().unwrap().min_read_version, None);

    // Stale generation is fenced when checkout_latest() runs while chunk 0 is in flight.
    let chunk0_started = Arc::new(Notify::new());
    let (release_tx, release_rx) = oneshot::channel::<()>();
    let release_rx = Arc::new(StdMutex::new(Some(release_rx)));
    let mut fenced = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let chunk0_started = chunk0_started.clone();
            let release_rx = release_rx.clone();
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    let (start, end) = parse_range_header(&request);
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(
                            header::CONTENT_RANGE,
                            format!("bytes {start}-{end}/{total}"),
                        )
                        .body(Body::from(vec![b'a'; (end - start + 1) as usize]))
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
                            "offset": id,
                            "size": 1,
                        })
                    })
                    .collect();
                let payload = serde_json::json!({
                    "sources": [{"url": PRESIGNED_URL, "expires_at_unix_secs": FUTURE_EXPIRY}],
                    "items": items,
                })
                .to_string()
                .into_bytes();
                if ids[0] == 0 {
                    let rx = release_rx.lock().unwrap().take().unwrap();
                    let started = chunk0_started.clone();
                    let body = Body::wrap_stream(stream::once(async move {
                        started.notify_one();
                        let _ = rx.await;
                        Ok::<_, std::io::Error>(Bytes::from(payload))
                    }));
                    return http::Response::builder()
                        .status(StatusCode::OK)
                        .header(VERSION_HEADER, "7")
                        .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                        .body(body)
                        .unwrap();
                }
                http::Response::builder()
                    .status(StatusCode::OK)
                    .header(VERSION_HEADER, "7")
                    .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                    .body(Body::from(payload))
                    .unwrap()
            }
        },
        Some(Version::new(1, 15, 0)),
        ClientConfig {
            blob_request_concurrency: Some(3),
            ..Default::default()
        },
    );
    enable_blob_ranges(&fenced);
    enable_blob_locations(&mut fenced);

    let fenced = Arc::new(fenced);
    let fenced_ref = fenced.clone();
    let task =
        tokio::spawn(async move { fenced_ref.fetch_blob_ranges_impl("image", &requests).await });
    tokio::time::timeout(TEST_TIMEOUT, chunk0_started.notified())
        .await
        .expect("chunk 0 should start");
    fenced.checkout_latest().await.unwrap();
    release_tx.send(()).unwrap();
    task.await.unwrap().unwrap();
    assert_eq!(fenced.freshness.lock().unwrap().min_read_version, None);
}

#[tokio::test]
async fn multi_chunk_resolve_blob_file_candidates_advances_min_read_version_only_when_unpinned() {
    let total = 2 * MAX_FETCH_BLOBS_ROW_IDS + 1;
    let row_ids: Vec<u64> = (0..total as u64).collect();

    let make_table = || {
        let mut table = RemoteTable::new_mock_with_version_and_config(
            "my_table".to_string(),
            move |request| {
                let path = request.url().path();
                if path == "/v1/table/my_table/query/" {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    let ids = parse_filter_ids(body["filter"].as_str().unwrap());
                    return row_id_descriptor_response(&ids, 4, 7);
                }
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                let ids: Vec<u64> = serde_json::from_value(body["row_ids"].clone()).unwrap();
                let items: Vec<_> = ids
                    .iter()
                    .map(|_| serde_json::json!({"kind": "proxy", "size": 4}))
                    .collect();
                json_locations_response(serde_json::json!({"sources": [], "items": items}), 7)
            },
            Some(Version::new(1, 15, 0)),
            ClientConfig {
                blob_request_concurrency: Some(3),
                ..Default::default()
            },
        );
        enable_blob_locations(&mut table);
        table
    };

    let unpinned = make_table();
    unpinned
        .fetch_blob_files_impl("image", &row_ids)
        .await
        .unwrap();
    assert_eq!(unpinned.freshness.lock().unwrap().min_read_version, Some(7));

    let pinned = make_table();
    *pinned.version.write().await = Some(7);
    pinned.freshness.lock().unwrap().pinned = true;
    pinned
        .fetch_blob_files_impl("image", &row_ids)
        .await
        .unwrap();
    assert_eq!(pinned.freshness.lock().unwrap().min_read_version, None);
}

// Group 6: Cancellation, timeout, 503 fallback, and error handling.

#[tokio::test]
async fn parallel_multi_chunk_503_cancels_siblings_and_preserves_pinned_snapshot_on_proxy() {
    const CONCURRENCY: usize = 4;
    let total = 3 * MAX_FETCH_BLOBS_ROW_IDS + 1;
    let proxy_called = Arc::new(AtomicBool::new(false));
    let siblings_started = Arc::new(AtomicUsize::new(0));
    let siblings_ready = Arc::new(Notify::new());

    let mut table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let proxy_called = proxy_called.clone();
            let siblings_started = siblings_started.clone();
            let siblings_ready = siblings_ready.clone();
            move |request| {
                let path = request.url().path();
                if path == "/v1/table/my_table/fetch_blob_ranges/" {
                    proxy_called.store(true, Ordering::SeqCst);
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["version"], 7);
                    assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
                    let ranges = body["ranges"].as_array().unwrap();
                    let values: Vec<_> = ranges.iter().map(|_| Some(b"p".as_slice())).collect();
                    return blob_column_ipc_response(&values, "value", 7, SNAPSHOT_A);
                }
                assert_eq!(path, "/v1/table/my_table/blob_locations/");
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                let ids: Vec<u64> = serde_json::from_value(body["row_ids"].clone()).unwrap();
                if ids[0] == 0 {
                    let items: Vec<_> = ids
                        .iter()
                        .map(|_| serde_json::json!({"kind": "proxy", "size": 1}))
                        .collect();
                    return json_locations_response(
                        serde_json::json!({"sources": [], "items": items}),
                        7,
                    );
                }
                if ids[0] == MAX_FETCH_BLOBS_ROW_IDS as u64 {
                    let ready = siblings_ready.clone();
                    let body = Body::wrap_stream(stream::once(async move {
                        ready.notified().await;
                        Ok::<_, std::io::Error>(Bytes::from_static(b"unavailable"))
                    }));
                    return http::Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .body(body)
                        .unwrap();
                }
                let started = siblings_started.clone();
                let ready = siblings_ready.clone();
                let body = Body::wrap_stream(
                    stream::once(async move {
                        if started.fetch_add(1, Ordering::SeqCst) + 1 == 2 {
                            ready.notify_one();
                        }
                        Ok::<_, std::io::Error>(Bytes::new())
                    })
                    .chain(stream::pending::<std::io::Result<Bytes>>()),
                );
                http::Response::builder()
                    .status(StatusCode::OK)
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
    enable_blob_ranges(&table);
    enable_blob_locations(&mut table);

    let requests: Vec<_> = (0..total as u64)
        .map(|row_id| BlobRangeRequest::new(row_id, 0, 1))
        .collect();
    let out = tokio::time::timeout(
        TEST_TIMEOUT,
        table.fetch_blob_ranges_impl("image", &requests),
    )
    .await
    .expect("503 should cancel pending sibling chunks and fall back to proxy")
    .unwrap();

    assert_eq!(out.len(), total);
    assert!(proxy_called.load(Ordering::SeqCst));
    assert_eq!(
        table.client.blob_request_semaphore.available_permits(),
        CONCURRENCY
    );
}

#[tokio::test]
async fn mixed_overlap_error_cancels_sibling_and_releases_permits() {
    const CONCURRENCY: usize = 2;
    let direct_started = Arc::new(Notify::new());
    let mut table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let direct_started = direct_started.clone();
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    let direct_started = direct_started.clone();
                    let body = Body::wrap_stream(
                        stream::once(async move {
                            direct_started.notify_one();
                            Ok::<_, std::io::Error>(Bytes::new())
                        })
                        .chain(stream::pending::<std::io::Result<Bytes>>()),
                    );
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, "bytes 0-3/4")
                        .body(body)
                        .unwrap();
                }
                let path = request.url().path();
                if path == "/v1/table/my_table/blob_locations/" {
                    return json_locations_response(
                        serde_json::json!({
                            "sources": [{"url": PRESIGNED_URL, "expires_at_unix_secs": FUTURE_EXPIRY}],
                            "items": [
                                {"kind": "presigned", "source_index": 0, "offset": 0, "size": 4},
                                {"kind": "proxy", "size": 4},
                            ],
                        }),
                        7,
                    );
                }
                assert_eq!(path, "/v1/table/my_table/fetch_blobs/");
                let direct_started = direct_started.clone();
                let body = Body::wrap_stream(stream::once(async move {
                    direct_started.notified().await;
                    Ok::<_, std::io::Error>(Bytes::from_static(b"boom"))
                }));
                http::Response::builder()
                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                    .body(body)
                    .unwrap()
            }
        },
        Some(Version::new(1, 15, 0)),
        ClientConfig {
            blob_request_concurrency: Some(CONCURRENCY),
            retry_config: RetryConfig {
                retries: Some(0),
                ..Default::default()
            },
            ..Default::default()
        },
    );
    enable_blob_locations(&mut table);

    let err = tokio::time::timeout(TEST_TIMEOUT, table.fetch_blobs_impl("image", &[10, 20]))
        .await
        .expect("proxy failure should cancel hanging direct read")
        .unwrap_err();
    assert!(err.to_string().contains("500") || err.to_string().contains("boom"));
    assert_eq!(
        table.client.blob_request_semaphore.available_permits(),
        CONCURRENCY
    );
}

#[tokio::test]
async fn read_ranges_close_and_task_abort_release_permits() {
    const CONCURRENCY: usize = 2;

    let make_table = |started: Arc<AtomicUsize>, notify: Arc<Notify>| {
        RemoteTable::new_mock_with_version_and_config(
            "my_table".to_string(),
            move |request| {
                let (start, end) = parse_range_header(&request);
                if start == 0 && end == 0 {
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, "bytes 0-0/16")
                        .header(VERSION_HEADER, "7")
                        .body(Body::from(vec![0u8]))
                        .unwrap();
                }
                if started.fetch_add(1, Ordering::SeqCst) + 1 == CONCURRENCY {
                    notify.notify_one();
                }
                http::Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(header::CONTENT_RANGE, format!("bytes {start}-{end}/16"))
                    .header(VERSION_HEADER, "7")
                    .body(Body::wrap_stream(
                        stream::pending::<std::io::Result<Bytes>>(),
                    ))
                    .unwrap()
            },
            Some(Version::new(1, 15, 0)),
            ClientConfig {
                blob_request_concurrency: Some(CONCURRENCY),
                ..Default::default()
            },
        )
    };

    // (a) close() cancels in-flight read_ranges and releases permits.
    let started = Arc::new(AtomicUsize::new(0));
    let notify = Arc::new(Notify::new());
    let table = make_table(started, notify.clone());
    let snapshot = table.snapshot_read_state().await;
    let file = Arc::new(
        table
            .fetch_blob_files_with_snapshot("image", &[10], snapshot, false, None)
            .await
            .unwrap()
            .pop()
            .unwrap()
            .unwrap(),
    );
    let task = tokio::spawn({
        let file = file.clone();
        async move { file.read_ranges(&[0..4, 4..8, 8..12, 12..16]).await }
    });
    tokio::time::timeout(TEST_TIMEOUT, notify.notified())
        .await
        .expect("range reads should fill concurrency slots");
    file.close().await.unwrap();
    let res = tokio::time::timeout(TEST_TIMEOUT, task)
        .await
        .expect("close should cancel read_ranges promptly")
        .unwrap();
    assert!(res.is_err());
    assert_eq!(
        table.client.blob_request_semaphore.available_permits(),
        CONCURRENCY
    );

    // (b) task abort cancels in-flight read_ranges and releases permits.
    let started = Arc::new(AtomicUsize::new(0));
    let notify = Arc::new(Notify::new());
    let table = make_table(started, notify.clone());
    let snapshot = table.snapshot_read_state().await;
    let file = Arc::new(
        table
            .fetch_blob_files_with_snapshot("image", &[10], snapshot, false, None)
            .await
            .unwrap()
            .pop()
            .unwrap()
            .unwrap(),
    );
    let task = tokio::spawn(async move { file.read_ranges(&[0..4, 4..8, 8..12, 12..16]).await });
    tokio::time::timeout(TEST_TIMEOUT, notify.notified())
        .await
        .expect("range reads should fill concurrency slots");
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(
        table.client.blob_request_semaphore.available_permits(),
        CONCURRENCY
    );
}

#[tokio::test]
async fn mixed_overlap_succeeds_at_concurrency_1_without_deadlock() {
    let mut table = RemoteTable::new_mock_with_version_and_config(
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
                            {"kind": "presigned", "source_index": 0, "offset": 0, "size": 6},
                            {"kind": "proxy", "size": 5},
                        ],
                    }),
                    7,
                );
            }
            if path == "/v1/table/my_table/fetch_blobs/" {
                return blob_column_ipc_response(&[Some(b"proxy")], "image", 7, SNAPSHOT_A);
            }
            assert_eq!(path, "/v1/table/my_table/fetch_blob_ranges/");
            blob_column_ipc_response(&[Some(b"proxy")], "value", 7, SNAPSHOT_A)
        },
        Some(Version::new(1, 15, 0)),
        ClientConfig {
            blob_request_concurrency: Some(1),
            ..Default::default()
        },
    );
    enable_blob_ranges(&table);
    enable_blob_locations(&mut table);

    let blobs = tokio::time::timeout(TEST_TIMEOUT, table.fetch_blobs_impl("image", &[10, 20]))
        .await
        .expect("fetch_blobs must not deadlock at concurrency 1")
        .unwrap();
    assert_eq!(
        blobs,
        LargeBinaryArray::from(vec![Some(b"direct".as_slice()), Some(b"proxy".as_slice())])
    );

    let requests = [
        BlobRangeRequest::new(10, 0, 6),
        BlobRangeRequest::new(20, 0, 5),
    ];
    let ranges = tokio::time::timeout(
        TEST_TIMEOUT,
        table.fetch_blob_ranges_impl("image", &requests),
    )
    .await
    .expect("fetch_blob_ranges must not deadlock at concurrency 1")
    .unwrap();
    assert_eq!(
        ranges,
        LargeBinaryArray::from(vec![Some(b"direct".as_slice()), Some(b"proxy".as_slice())])
    );
    assert_eq!(table.client.blob_request_semaphore.available_permits(), 1);
}

#[tokio::test]
async fn fetch_blobs_mixed_respects_connection_concurrency_cap() {
    // Part A: cap = 1 must serialize mixed direct + proxy whole-blob reads.
    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_in_flight = Arc::new(AtomicUsize::new(0));
    let mut table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let in_flight = in_flight.clone();
            let max_in_flight = max_in_flight.clone();
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    let guard = InFlightGuard::enter(in_flight.clone(), &max_in_flight);
                    let body = Body::wrap_stream(stream::once(async move {
                        let _guard = guard;
                        tokio::task::yield_now().await;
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
                let guard = InFlightGuard::enter(in_flight.clone(), &max_in_flight);
                let ipc = blob_column_ipc_bytes(&[Some(b"PROXY")], "image");
                let body = Body::wrap_stream(stream::once(async move {
                    let _guard = guard;
                    tokio::task::yield_now().await;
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
            blob_request_concurrency: Some(1),
            ..Default::default()
        },
    );
    enable_blob_locations(&mut table);

    let out = tokio::time::timeout(TEST_TIMEOUT, table.fetch_blobs_impl("image", &[10, 20]))
        .await
        .expect("mixed read should complete at cap 1")
        .unwrap();
    assert_eq!(
        out,
        LargeBinaryArray::from(vec![Some(b"DIRECT!".as_slice()), Some(b"PROXY".as_slice())])
    );
    assert_eq!(
        max_in_flight.load(Ordering::SeqCst),
        1,
        "connection cap 1 was exceeded"
    );
    assert_eq!(table.client.blob_request_semaphore.available_permits(), 1);

    // Part B: cap = 3 across 4 presigned + 1 proxy must never exceed 3 in flight.
    const CAP: usize = 3;
    const DIRECT_COUNT: usize = 4;
    const LEN: usize = 4;
    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_in_flight = Arc::new(AtomicUsize::new(0));
    let mut table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let in_flight = in_flight.clone();
            let max_in_flight = max_in_flight.clone();
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    let (start, end) = parse_range_header(&request);
                    let row = (start / LEN as u64) as u8;
                    let guard = InFlightGuard::enter(in_flight.clone(), &max_in_flight);
                    let body = Body::wrap_stream(stream::once(async move {
                        let _guard = guard;
                        tokio::task::yield_now().await;
                        Ok::<_, std::io::Error>(Bytes::from(vec![row; LEN]))
                    }));
                    return http::Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(
                            header::CONTENT_RANGE,
                            format!("bytes {start}-{end}/{}", DIRECT_COUNT * LEN),
                        )
                        .body(body)
                        .unwrap();
                }
                let path = request.url().path();
                if path == "/v1/table/my_table/blob_locations/" {
                    let mut items: Vec<_> = (0..DIRECT_COUNT as u64)
                        .map(|i| {
                            serde_json::json!({
                                "kind": "presigned",
                                "source_index": 0,
                                "offset": i * LEN as u64,
                                "size": LEN,
                            })
                        })
                        .collect();
                    items.push(serde_json::json!({"kind": "proxy", "size": 5}));
                    return json_locations_response(
                        serde_json::json!({
                            "sources": [{"url": PRESIGNED_URL, "expires_at_unix_secs": FUTURE_EXPIRY}],
                            "items": items,
                        }),
                        7,
                    );
                }
                assert_eq!(path, "/v1/table/my_table/fetch_blobs/");
                let guard = InFlightGuard::enter(in_flight.clone(), &max_in_flight);
                let ipc = blob_column_ipc_bytes(&[Some(b"PROXY")], "image");
                let body = Body::wrap_stream(stream::once(async move {
                    let _guard = guard;
                    tokio::task::yield_now().await;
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
            blob_request_concurrency: Some(CAP),
            ..Default::default()
        },
    );
    enable_blob_locations(&mut table);

    let out = tokio::time::timeout(
        TEST_TIMEOUT,
        table.fetch_blobs_impl("image", &[0, 1, 2, 3, 4]),
    )
    .await
    .expect("mixed read should complete at cap 3")
    .unwrap();
    assert_eq!(out.len(), 5);
    assert_eq!(out.value(4), b"PROXY");
    assert!(
        max_in_flight.load(Ordering::SeqCst) <= CAP,
        "connection cap {CAP} was exceeded: got {}",
        max_in_flight.load(Ordering::SeqCst)
    );
    assert_eq!(table.client.blob_request_semaphore.available_permits(), CAP);
}

#[tokio::test]
async fn fetch_blobs_proxy_byte_limit_fallback_succeeds_at_concurrency_1() {
    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_in_flight = Arc::new(AtomicUsize::new(0));
    let fallback_range_seen = Arc::new(AtomicUsize::new(0));
    let mut table = RemoteTable::new_mock_with_version_and_config(
        "my_table".to_string(),
        {
            let in_flight = in_flight.clone();
            let max_in_flight = max_in_flight.clone();
            let fallback_range_seen = fallback_range_seen.clone();
            move |request| {
                if request.url().host_str() == Some("objects.example") {
                    let guard = InFlightGuard::enter(in_flight.clone(), &max_in_flight);
                    let body = Body::wrap_stream(stream::once(async move {
                        let _guard = guard;
                        tokio::task::yield_now().await;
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
                if path == "/v1/table/my_table/describe/" {
                    return http::Response::builder()
                        .status(StatusCode::OK)
                        .body(Body::from(r#"{"version":7,"schema":{"fields":[]}}"#))
                        .unwrap();
                }
                if path == "/v1/table/my_table/fetch_blobs/" {
                    let guard = InFlightGuard::enter(in_flight.clone(), &max_in_flight);
                    let body = Body::wrap_stream(stream::once(async move {
                        let _guard = guard;
                        tokio::task::yield_now().await;
                        Ok::<_, std::io::Error>(Bytes::from_static(
                            b"fetch_blobs accepts at most 1 total blob bytes per request",
                        ))
                    }));
                    return http::Response::builder()
                        .status(StatusCode::BAD_REQUEST)
                        .body(body)
                        .unwrap();
                }
                assert_eq!(path, "/v1/table/my_table/blob/image/20/bytes");
                let (start, end) = parse_range_header(&request);
                let payload = b"PROXY";
                let slice = payload[start as usize..=end as usize].to_vec();
                fallback_range_seen.fetch_add(1, Ordering::SeqCst);
                let guard = InFlightGuard::enter(in_flight.clone(), &max_in_flight);
                let body = Body::wrap_stream(stream::once(async move {
                    let _guard = guard;
                    tokio::task::yield_now().await;
                    Ok::<_, std::io::Error>(Bytes::from(slice))
                }));
                http::Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(
                        header::CONTENT_RANGE,
                        format!("bytes {start}-{end}/{}", payload.len()),
                    )
                    .header(VERSION_HEADER, "7")
                    .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                    .body(body)
                    .unwrap()
            }
        },
        Some(Version::new(1, 15, 0)),
        ClientConfig {
            blob_request_concurrency: Some(1),
            ..Default::default()
        },
    );
    enable_blob_locations(&mut table);

    let out = tokio::time::timeout(TEST_TIMEOUT, table.fetch_blobs_impl("image", &[10, 20]))
        .await
        .expect("byte-limit fallback must not deadlock at cap 1")
        .unwrap();
    assert_eq!(
        out,
        LargeBinaryArray::from(vec![Some(b"DIRECT!".as_slice()), Some(b"PROXY".as_slice())])
    );
    assert_eq!(fallback_range_seen.load(Ordering::SeqCst), 2);
    assert_eq!(max_in_flight.load(Ordering::SeqCst), 1);
    assert_eq!(table.client.blob_request_semaphore.available_permits(), 1);
}
