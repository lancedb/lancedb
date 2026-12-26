// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use arrow_array::{
    Array, RecordBatch, StringArray, StructArray, UInt8Array, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use lance::arrow::json::JsonSchema;
use lance::dataset::ROW_ID;
use lance_core::datatypes::{BLOB_V2_DESC_FIELDS, BlobKind};
use reqwest::{StatusCode, header};
use semver::Version;
use serde_json::json;
use tokio::sync::oneshot;

use super::super::{
    MIN_READ_VERSION_HEADER, QUERY_SNAPSHOT_HEADER, QUERY_VERSION_HEADER, RemoteTable,
    VERSION_HEADER,
};
use crate::blob::{BlobDescriptor, BlobDescriptorSource, BlobRangeRequest};
use crate::table::BaseTable;

pub const SNAPSHOT_A: &str = "v1:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
pub const INLINE_FOUR_BYTES_B64: &str = "AQIDBA==";

pub fn blob_table_schema() -> Schema {
    Schema::new(vec![Field::new("image", DataType::LargeBinary, true)])
}

pub fn describe_response(version: u64) -> http::Response<Vec<u8>> {
    let json_schema = JsonSchema::try_from(&blob_table_schema()).unwrap();
    let body = serde_json::to_vec(&json!({
        "version": version,
        "schema": json_schema,
    }))
    .unwrap();
    http::Response::builder()
        .status(StatusCode::OK)
        .header(VERSION_HEADER, version.to_string())
        .header("x-lancedb-blob-locations", "1")
        .header("x-lancedb-blob-ranges", "1")
        .body(body)
        .unwrap()
}

pub fn min_read_version_header(request: &reqwest::Request) -> Option<u64> {
    request
        .headers()
        .get(&MIN_READ_VERSION_HEADER)
        .map(|value| value.to_str().unwrap().parse::<u64>().unwrap())
}

pub fn lagging_count_rows_response(
    request: &reqwest::Request,
    seen: &StdMutex<Vec<Option<u64>>>,
    fresh_version: u64,
    stale_version: u64,
) -> http::Response<Vec<u8>> {
    let min_read = min_read_version_header(request);
    seen.lock().unwrap().push(min_read);
    let served = if min_read.is_some_and(|version| version >= fresh_version) {
        fresh_version
    } else {
        stale_version
    };
    http::Response::builder()
        .status(StatusCode::OK)
        .header(VERSION_HEADER, served.to_string())
        .body(served.to_string().into_bytes())
        .unwrap()
}

pub fn blob_locations_response(body: serde_json::Value, version: u64) -> http::Response<Vec<u8>> {
    http::Response::builder()
        .status(StatusCode::OK)
        .header(VERSION_HEADER, version.to_string())
        .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
        .body(body.to_string().into_bytes())
        .unwrap()
}

pub fn packed_descriptor_query_response(
    row_id: u64,
    size: u64,
    query_version: u64,
) -> http::Response<Vec<u8>> {
    let descriptor = StructArray::new(
        BLOB_V2_DESC_FIELDS.clone(),
        vec![
            Arc::new(UInt8Array::from(vec![BlobKind::Packed as u8])),
            Arc::new(UInt64Array::from(vec![0])),
            Arc::new(UInt64Array::from(vec![size])),
            Arc::new(UInt32Array::from(vec![0])),
            Arc::new(StringArray::from(vec![""])),
        ],
        Some([true].into_iter().collect()),
    );
    let batch = RecordBatch::try_from_iter([
        ("image", Arc::new(descriptor) as Arc<dyn Array>),
        (
            ROW_ID,
            Arc::new(UInt64Array::from_iter_values([row_id])) as Arc<dyn Array>,
        ),
    ])
    .unwrap();
    let mut body = Vec::new();
    let mut writer = arrow_ipc::writer::FileWriter::try_new(&mut body, &batch.schema()).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    drop(writer);
    http::Response::builder()
        .status(StatusCode::OK)
        .header(QUERY_VERSION_HEADER, query_version.to_string())
        .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
        .body(body)
        .unwrap()
}

#[tokio::test]
async fn fetch_blobs_inline_advances_min_read_version_for_subsequent_reads() {
    let blob_locations_calls = Arc::new(AtomicUsize::new(0));
    let seen_min_read = Arc::new(StdMutex::new(Vec::new()));
    let locations_calls = blob_locations_calls.clone();
    let seen = seen_min_read.clone();

    let table = RemoteTable::new_mock(
        "my_table".to_string(),
        move |request| match request.url().path() {
            "/v1/table/my_table/describe/" => describe_response(1),
            "/v1/table/my_table/blob_locations/" => {
                assert_eq!(min_read_version_header(&request), Some(1));
                locations_calls.fetch_add(1, Ordering::SeqCst);
                blob_locations_response(
                    json!({
                        "sources": [],
                        "items": [{
                            "kind": "inline",
                            "size": 4,
                            "data_base64": INLINE_FOUR_BYTES_B64,
                        }],
                    }),
                    5,
                )
            }
            "/v1/table/my_table/count_rows/" => lagging_count_rows_response(&request, &seen, 5, 1),
            path => panic!("unexpected request: {path}"),
        },
        Some(Version::new(1, 15, 0)),
    );

    assert_eq!(table.describe().await.unwrap().version, 1);

    let blobs = table.fetch_blobs("image", &[10]).await.unwrap();
    assert_eq!(blobs.len(), 1);
    assert_eq!(blobs.value(0), &[1, 2, 3, 4]);
    assert_eq!(blob_locations_calls.load(Ordering::SeqCst), 1);

    let count = table.count_rows(None).await.unwrap();
    assert_eq!(*seen_min_read.lock().unwrap(), vec![Some(5)]);
    assert_eq!(count, 5);
}

#[tokio::test]
async fn fetch_blob_ranges_presigned_advances_min_read_version_for_subsequent_reads() {
    let blob_locations_calls = Arc::new(AtomicUsize::new(0));
    let object_calls = Arc::new(AtomicUsize::new(0));
    let seen_min_read = Arc::new(StdMutex::new(Vec::new()));
    let locations_calls = blob_locations_calls.clone();
    let objects = object_calls.clone();
    let seen = seen_min_read.clone();

    let mut table = RemoteTable::new_mock(
        "my_table".to_string(),
        move |request| {
            if request.url().host_str() == Some("objects.example") {
                assert_eq!(request.method(), reqwest::Method::GET);
                assert_eq!(request.headers()[header::RANGE], "bytes=100-103");
                objects.fetch_add(1, Ordering::SeqCst);
                return http::Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(header::CONTENT_RANGE, "bytes 100-103/200")
                    .body(b"abcd".to_vec())
                    .unwrap();
            }
            match request.url().path() {
                "/v1/table/my_table/describe/" => describe_response(1),
                "/v1/table/my_table/blob_locations/" => {
                    assert_eq!(min_read_version_header(&request), Some(1));
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["include_inline_data"], json!(false));
                    locations_calls.fetch_add(1, Ordering::SeqCst);
                    blob_locations_response(
                        json!({
                            "sources": [{
                                "url": "https://objects.example/blob.bin",
                                "expires_at_unix_secs": 4102444800u64,
                            }],
                            "items": [{
                                "kind": "presigned",
                                "source_index": 0,
                                "offset": 100,
                                "size": 4,
                            }],
                        }),
                        5,
                    )
                }
                "/v1/table/my_table/count_rows/" => {
                    lagging_count_rows_response(&request, &seen, 5, 1)
                }
                path => panic!("unexpected request: {path}"),
            }
        },
        Some(Version::new(1, 15, 0)),
    );
    table.client.blob_presign_threshold_bytes = 1;

    assert_eq!(table.describe().await.unwrap().version, 1);

    let ranges = table
        .fetch_blob_ranges("image", &[BlobRangeRequest::new(10, 0, 4)])
        .await
        .unwrap();
    assert_eq!(ranges.len(), 1);
    assert_eq!(ranges.value(0), b"abcd");
    assert_eq!(blob_locations_calls.load(Ordering::SeqCst), 1);
    assert_eq!(object_calls.load(Ordering::SeqCst), 1);

    let count = table.count_rows(None).await.unwrap();
    assert_eq!(*seen_min_read.lock().unwrap(), vec![Some(5)]);
    assert_eq!(count, 5);
}

#[tokio::test]
async fn fetch_blob_files_presigned_advances_min_read_version_before_byte_reads() {
    let blob_locations_calls = Arc::new(AtomicUsize::new(0));
    let object_calls = Arc::new(AtomicUsize::new(0));
    let seen_min_read = Arc::new(StdMutex::new(Vec::new()));
    let locations_calls = blob_locations_calls.clone();
    let objects = object_calls.clone();
    let seen = seen_min_read.clone();

    let mut table = RemoteTable::new_mock(
        "my_table".to_string(),
        move |request| {
            if request.url().host_str() == Some("objects.example") {
                objects.fetch_add(1, Ordering::SeqCst);
                panic!("object store must not be read before byte reads");
            }
            match request.url().path() {
                "/v1/table/my_table/describe/" => describe_response(1),
                "/v1/table/my_table/query/" => {
                    assert_eq!(min_read_version_header(&request), Some(1));
                    packed_descriptor_query_response(10, 4, 5)
                }
                "/v1/table/my_table/blob_locations/" => {
                    assert_eq!(min_read_version_header(&request), Some(1));
                    assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], SNAPSHOT_A);
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["version"], json!(5));
                    assert_eq!(body["include_inline_data"], json!(false));
                    locations_calls.fetch_add(1, Ordering::SeqCst);
                    blob_locations_response(
                        json!({
                            "sources": [{
                                "url": "https://objects.example/blob.bin",
                                "expires_at_unix_secs": 4102444800u64,
                            }],
                            "items": [{
                                "kind": "presigned",
                                "source_index": 0,
                                "offset": 100,
                                "size": 4,
                            }],
                        }),
                        5,
                    )
                }
                "/v1/table/my_table/count_rows/" => {
                    lagging_count_rows_response(&request, &seen, 5, 1)
                }
                path => panic!("unexpected request: {path}"),
            }
        },
        Some(Version::new(1, 15, 0)),
    );
    table.client.blob_presign_threshold_bytes = 1;

    assert_eq!(table.describe().await.unwrap().version, 1);

    let files = table.fetch_blob_files("image", &[10]).await.unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].as_ref().unwrap().size(), 4);
    assert_eq!(blob_locations_calls.load(Ordering::SeqCst), 1);
    assert_eq!(object_calls.load(Ordering::SeqCst), 0);

    let count = table.count_rows(None).await.unwrap();
    assert_eq!(*seen_min_read.lock().unwrap(), vec![Some(5)]);
    assert_eq!(count, 5);
}

#[tokio::test]
async fn pinned_checkout_and_open_blob_file_do_not_leak_blob_locations_version() {
    let seen_min_read = Arc::new(StdMutex::new(Vec::new()));
    let seen = seen_min_read.clone();
    let table = RemoteTable::new_mock(
        "my_table".to_string(),
        move |request| match request.url().path() {
            "/v1/table/my_table/describe/" => describe_response(1),
            "/v1/table/my_table/blob_locations/" => blob_locations_response(
                json!({
                    "sources": [],
                    "items": [{
                        "kind": "inline",
                        "size": 4,
                        "data_base64": INLINE_FOUR_BYTES_B64,
                    }],
                }),
                1,
            ),
            "/v1/table/my_table/count_rows/" => lagging_count_rows_response(&request, &seen, 5, 1),
            path => panic!("unexpected request: {path}"),
        },
        Some(Version::new(1, 15, 0)),
    );

    assert_eq!(table.describe().await.unwrap().version, 1);
    table.checkout(1).await.unwrap();
    let blobs = table.fetch_blobs("image", &[10]).await.unwrap();
    assert_eq!(blobs.value(0), &[1, 2, 3, 4]);
    assert_eq!(table.freshness.lock().unwrap().min_read_version, None);

    table.count_rows(None).await.unwrap();
    table.checkout_latest().await.unwrap();
    table.count_rows(None).await.unwrap();
    assert_eq!(*seen_min_read.lock().unwrap(), vec![None, None]);

    let descriptor_seen = Arc::new(StdMutex::new(Vec::new()));
    let desc_seen = descriptor_seen.clone();
    let desc_locations_calls = Arc::new(AtomicUsize::new(0));
    let desc_calls = desc_locations_calls.clone();
    let mut latest_table = RemoteTable::new_mock(
        "my_table".to_string(),
        move |request| match request.url().path() {
            "/v1/table/my_table/describe/" => describe_response(2),
            "/v1/table/my_table/blob_locations/" => {
                for name in [
                    "x-lancedb-min-version",
                    "x-lancedb-min-read-version",
                    "x-lancedb-min-timestamp",
                ] {
                    assert!(request.headers().get(name).is_none());
                }
                desc_calls.fetch_add(1, Ordering::SeqCst);
                blob_locations_response(
                    json!({
                        "sources": [{
                            "url": "https://objects.example/blob.bin",
                            "expires_at_unix_secs": 4102444800u64,
                        }],
                        "items": [{
                            "kind": "presigned",
                            "source_index": 0,
                            "offset": 100,
                            "size": 4,
                        }],
                    }),
                    7,
                )
            }
            "/v1/table/my_table/count_rows/" => {
                lagging_count_rows_response(&request, &desc_seen, 7, 2)
            }
            path => panic!("unexpected request: {path}"),
        },
        Some(Version::new(1, 15, 0)),
    );
    latest_table.client.blob_presign_threshold_bytes = 1;
    assert_eq!(latest_table.describe().await.unwrap().version, 2);

    let descriptor = BlobDescriptor {
        kind: BlobKind::Packed as u8,
        position: 0,
        size: 4,
        blob_id: 0,
        blob_uri: String::new(),
        source: BlobDescriptorSource {
            uri: "s3://bucket/t.lance".into(),
            version: 7,
            committed_at_micros: 1234,
            branch: None,
            column: "image".into(),
            row_reference: 10,
            row_is_address: true,
        },
    };
    let file = latest_table.open_blob_file(&descriptor).await.unwrap();
    assert_eq!(file.size(), 4);
    assert_eq!(desc_locations_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        latest_table.freshness.lock().unwrap().min_read_version,
        Some(2)
    );

    let count = latest_table.count_rows(None).await.unwrap();
    assert_eq!(*descriptor_seen.lock().unwrap(), vec![Some(2)]);
    assert_eq!(count, 2);
}

#[tokio::test]
async fn blob_locations_stale_generation_is_fenced_across_checkout_latest() {
    let (started_tx, started_rx) = oneshot::channel::<()>();
    let started_tx = Arc::new(StdMutex::new(Some(started_tx)));
    let (release_tx, release_rx) = oneshot::channel::<()>();
    let release_rx = Arc::new(StdMutex::new(Some(release_rx)));
    let seen_min_read = Arc::new(StdMutex::new(Vec::new()));
    let seen = seen_min_read.clone();

    let table = Arc::new(RemoteTable::new_mock(
        "my_table".to_string(),
        move |request| match request.url().path() {
            "/v1/table/my_table/describe/" => describe_response(1).map(reqwest::Body::from),
            "/v1/table/my_table/blob_locations/" => {
                if let Some(tx) = started_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let release = release_rx.lock().unwrap().take().unwrap();
                let payload = json!({
                    "sources": [],
                    "items": [{
                        "kind": "inline",
                        "size": 4,
                        "data_base64": INLINE_FOUR_BYTES_B64,
                    }],
                })
                .to_string()
                .into_bytes();
                let body = reqwest::Body::wrap_stream(futures::stream::once(async move {
                    release.await.unwrap();
                    Ok::<_, std::io::Error>(Bytes::from(payload))
                }));
                http::Response::builder()
                    .status(StatusCode::OK)
                    .header(VERSION_HEADER, "5")
                    .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_A)
                    .body(body)
                    .unwrap()
            }
            "/v1/table/my_table/count_rows/" => {
                lagging_count_rows_response(&request, &seen, 5, 1).map(reqwest::Body::from)
            }
            path => panic!("unexpected request: {path}"),
        },
        Some(Version::new(1, 15, 0)),
    ));

    assert_eq!(table.describe().await.unwrap().version, 1);

    let fetch_table = Arc::clone(&table);
    let fetch_task = tokio::spawn(async move { fetch_table.fetch_blobs("image", &[10]).await });

    tokio::time::timeout(Duration::from_secs(5), started_rx)
        .await
        .unwrap()
        .unwrap();

    table.checkout_latest().await.unwrap();
    let _ = release_tx.send(());

    let blobs = tokio::time::timeout(Duration::from_secs(5), fetch_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(blobs.value(0), &[1, 2, 3, 4]);
    assert_eq!(table.freshness.lock().unwrap().min_read_version, None);

    let count = table.count_rows(None).await.unwrap();
    assert_eq!(*seen_min_read.lock().unwrap(), vec![None]);
    assert_eq!(count, 1);
}
