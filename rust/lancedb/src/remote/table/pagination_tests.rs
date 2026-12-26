// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use arrow_array::{Int32Array, RecordBatch, cast::AsArray, types::Int32Type};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use http::header::CONTENT_TYPE;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::{
    MIN_READ_VERSION_HEADER, MIN_TIMESTAMP_HEADER, MIN_VERSION_HEADER, NEXT_PAGE_TOKEN_HEADER,
    PAGINATION_VERSION_HEADER, RemoteTable, VERSION_HEADER,
};
use crate::Error;
use crate::query::{
    ExecutableQuery, MetadataAccessError, MetadataRequest, PaginationError, Query, QueryBase,
    QueryExecutionOptions, TrackTotalHits,
};
use crate::remote::ARROW_STREAM_CONTENT_TYPE;
use crate::remote::client::{ClientConfig, RestfulLanceDbClient, RetryConfig};
use crate::remote::db::ServerVersion;
use crate::table::BaseTable;

pub fn sample_batch(ids: &[i32]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(ids.to_vec()))]).unwrap()
}

pub fn ipc_stream_bytes(batches: &[RecordBatch]) -> Vec<u8> {
    let schema = batches[0].schema();
    let mut buf = Vec::new();
    let mut writer = StreamWriter::try_new(&mut buf, &schema).unwrap();
    for batch in batches {
        writer.write(batch).unwrap();
    }
    writer.finish().unwrap();
    buf
}

pub fn remote_query(table: Arc<RemoteTable<crate::remote::client::test_utils::MockSender>>) -> Query {
    Query::new(table)
}

#[tokio::test]
async fn test_remote_pagination_wire_and_three_header_freshness_suppression() {
    #[derive(Debug, Default)]
    struct SeenRequest {
        body: serde_json::Value,
        has_min_version: bool,
        has_min_read_version: bool,
        has_min_timestamp: bool,
    }

    let seen: Arc<Mutex<Vec<SeenRequest>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_clone = seen.clone();
    let call_num = Arc::new(AtomicUsize::new(0));
    let call_num_clone = call_num.clone();

    let table = Arc::new(RemoteTable::new_mock_with_consistency_interval(
        "items".to_string(),
        move |req: reqwest::Request| {
            let n = call_num_clone.fetch_add(1, Ordering::SeqCst);
            let headers = req.headers();
            let has_min_version = headers.contains_key(&MIN_VERSION_HEADER);
            let has_min_read_version = headers.contains_key(&MIN_READ_VERSION_HEADER);
            let has_min_timestamp = headers.contains_key(&MIN_TIMESTAMP_HEADER);
            let body_bytes = req.body().and_then(|b| b.as_bytes()).unwrap_or_default();
            let body: serde_json::Value = serde_json::from_slice(body_bytes).unwrap();
            seen_clone.lock().unwrap().push(SeenRequest {
                body,
                has_min_version,
                has_min_read_version,
                has_min_timestamp,
            });

            match n {
                0 => {
                    // Page 1: version 10, returns next_page_token.
                    let payload = ipc_stream_bytes(&[sample_batch(&[1, 2])]);
                    http::Response::builder()
                        .status(200)
                        .header(CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE)
                        .header(&VERSION_HEADER, "10")
                        .header(&PAGINATION_VERSION_HEADER, "1")
                        .header(&NEXT_PAGE_TOKEN_HEADER, "lpt1.page2")
                        .body(payload)
                        .unwrap()
                }
                1 => {
                    // Page 2 (historical snapshot): advertises version 999 which must NOT
                    // overwrite FreshnessState!
                    let payload = ipc_stream_bytes(&[sample_batch(&[3])]);
                    http::Response::builder()
                        .status(200)
                        .header(CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE)
                        .header(&VERSION_HEADER, "999")
                        .header(&PAGINATION_VERSION_HEADER, "1")
                        .body(payload)
                        .unwrap()
                }
                _ => {
                    // Subsequent non-paginated query: must send `k` and observe min_read_version=10 (NOT 999!).
                    let payload = ipc_stream_bytes(&[sample_batch(&[1])]);
                    http::Response::builder()
                        .status(200)
                        .header(CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE)
                        .header(&VERSION_HEADER, "10")
                        .body(payload)
                        .unwrap()
                }
            }
        },
        Some(std::time::Duration::from_secs(5)),
    ));

    // Seed all three freshness signals: min_version, min_read_version, checkout_baseline.
    {
        let mut state = table.freshness.lock().unwrap();
        state.min_version = Some(7);
        state.min_read_version = Some(8);
        state.checkout_baseline = Some(std::time::SystemTime::now());
    }

    // Page 1: sends freshness headers, omits `k`, sends `page_size` and `max_results`.
    let page1 = remote_query(table.clone())
        .paginate(2)
        .max_results(5)
        .execute_page()
        .await
        .unwrap();
    assert_eq!(page1.num_rows(), 2);
    assert_eq!(page1.next_page_token.as_deref(), Some("lpt1.page2"));

    // Page 2: with page_token, suppresses ALL THREE freshness headers and does not mutate FreshnessState.
    let page2 = remote_query(table.clone())
        .paginate(2)
        .page_token("lpt1.page2")
        .max_results(5)
        .execute_page()
        .await
        .unwrap();
    assert_eq!(page2.num_rows(), 1);
    assert!(page2.next_page_token.is_none());
    assert!(!page2.has_more());

    // Confirm FreshnessState was NOT polluted by Page 2's version=999 header.
    assert_eq!(table.freshness.lock().unwrap().min_read_version, Some(10));

    // Non-paginated follow-up still sends `k` and freshness headers normally.
    let stream = remote_query(table.clone())
        .limit(1)
        .execute()
        .await
        .unwrap();
    let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    assert_eq!(
        batches[0]
            .column_by_name("id")
            .unwrap()
            .as_primitive::<Int32Type>()
            .values(),
        &[1]
    );

    let recorded = seen.lock().unwrap();
    assert_eq!(recorded.len(), 3);
    // Page 1
    assert!(recorded[0].body.get("k").is_none());
    assert_eq!(recorded[0].body["page_size"], 2);
    assert_eq!(recorded[0].body["max_results"], 5);
    assert!(recorded[0].body.get("page_token").is_none());
    assert!(recorded[0].has_min_version);
    assert!(recorded[0].has_min_read_version);
    assert!(recorded[0].has_min_timestamp);
    // Page 2
    assert!(recorded[1].body.get("k").is_none());
    assert_eq!(recorded[1].body["page_size"], 2);
    assert_eq!(recorded[1].body["page_token"], "lpt1.page2");
    assert_eq!(recorded[1].body["max_results"], 5);
    assert!(!recorded[1].has_min_version);
    assert!(!recorded[1].has_min_read_version);
    assert!(!recorded[1].has_min_timestamp);
    // Non-paginated query
    assert_eq!(recorded[2].body["k"], 1);
    assert!(recorded[2].has_min_read_version);
}

#[tokio::test]
async fn test_remote_old_server_guards_and_structured_error_codes() {
    // 1. Old server 400 without x-lancedb-error-code complaining about missing field `k`.
    let table_old_400 = Arc::new(RemoteTable::new_mock(
        "items".to_string(),
        |_req| {
            http::Response::builder()
                .status(400)
                .body("Failed to deserialize the JSON body into the target type: missing field `k` at line 1 column 42")
                .unwrap()
        },
        None,
    ));
    let err = remote_query(table_old_400)
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(
        err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));

    // 2. Old server 200 OK missing x-lancedb-pagination-version: 1 fails closed.
    let table_old_200 = Arc::new(RemoteTable::new_mock(
        "items".to_string(),
        |_req| {
            let payload = ipc_stream_bytes(&[sample_batch(&[1, 2])]);
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE)
                .body(payload)
                .unwrap()
        },
        None,
    ));
    let err = remote_query(table_old_200)
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(
        err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));

    // 3. Structured x-lancedb-error-code decoding BEFORE generic Error::Http.
    let cases = [
        (400, "pagination_invalid_token", "bad token"),
        (400, "pagination_query_mismatch", "filter changed"),
        (400, "pagination_unsupported", "vector unsupported"),
        (409, "pagination_snapshot_mismatch", "table recreated"),
        (
            410,
            "pagination_snapshot_expired",
            r#"{"version":42,"message":"purged"}"#,
        ),
    ];
    for (status, code, body) in cases {
        let table = Arc::new(RemoteTable::new_mock(
            "items".to_string(),
            move |_req| {
                http::Response::builder()
                    .status(status)
                    .header("x-lancedb-error-code", code)
                    .body(body)
                    .unwrap()
            },
            None,
        ));
        let err = remote_query(table)
            .paginate(2)
            .execute_page()
            .await
            .unwrap_err();
        let pagination = err
            .pagination_error()
            .unwrap_or_else(|| panic!("expected PaginationError for {code}, got {err:?}"));
        match code {
            "pagination_invalid_token" => {
                assert!(matches!(
                    pagination,
                    PaginationError::InvalidPageToken { .. }
                ))
            }
            "pagination_query_mismatch" => {
                assert!(matches!(pagination, PaginationError::QueryMismatch { .. }))
            }
            "pagination_unsupported" => {
                assert!(matches!(pagination, PaginationError::Unsupported { .. }))
            }
            "pagination_snapshot_mismatch" => {
                assert!(matches!(
                    pagination,
                    PaginationError::SnapshotMismatch { .. }
                ))
            }
            "pagination_snapshot_expired" => {
                assert!(matches!(
                    pagination,
                    PaginationError::SnapshotExpired { version: 42, .. }
                ))
            }
            _ => unreachable!(),
        }
    }

    // 4. RemoteTable + track_total_hits != Off fails closed with UnsupportedMetadata.
    let table_hits = Arc::new(RemoteTable::new_mock(
        "items".to_string(),
        |_req| -> http::Response<Vec<u8>> { unreachable!("must fail before HTTP call") },
        None,
    ));
    let err = remote_query(table_hits.clone())
        .paginate(2)
        .execute_with_metadata(
            QueryExecutionOptions::default(),
            MetadataRequest::new().track_total_hits(TrackTotalHits::Exact),
        )
        .await
        .err()
        .unwrap();
    assert!(err.unsupported_metadata().is_some());

    // 5. RemoteTable output_schema() and BaseTable::query() fail closed before HTTP.
    let err = remote_query(table_hits.clone())
        .paginate(2)
        .output_schema()
        .await
        .unwrap_err();
    assert!(
        matches!(
            err.pagination_error(),
            Some(PaginationError::Unsupported { .. })
        ),
        "expected PaginationError::Unsupported from RemoteTable output_schema(), got {err:?}"
    );
    let paginated_any =
        crate::table::AnyQuery::Query(remote_query(table_hits.clone()).paginate(2).into_request());
    let err = table_hits
        .query(&paginated_any, QueryExecutionOptions::default())
        .await
        .err()
        .unwrap();
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "expected InvalidInput from RemoteTable BaseTable::query() with pagination, got {err:?}"
    );
}

#[tokio::test]
async fn test_remote_interrupted_stream_never_publishes_next_page_token() {
    // Serve an Arrow IPC stream with x-lancedb-next-page-token header whose body
    // truncates mid-stream after the first batch, causing ResponseInterrupted.
    let full_payload = ipc_stream_bytes(&[sample_batch(&[1]), sample_batch(&[2])]);
    // Truncate in the middle of the second batch so IPC reader returns ResponseInterrupted.
    let truncated = full_payload[..full_payload.len() - 16].to_vec();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut req_buf = Vec::new();
        while !req_buf.ends_with(b"\r\n\r\n") {
            req_buf.push(socket.read_u8().await.unwrap());
        }
        let header_str = String::from_utf8_lossy(&req_buf);
        let content_len = header_str
            .lines()
            .find_map(|line| {
                let (name, val) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| val.trim().parse::<usize>().unwrap())
            })
            .unwrap_or(0);
        let mut body = vec![0u8; content_len];
        socket.read_exact(&mut body).await.unwrap();

        // Advertise a larger Content-Length than we send so hyper/reqwest detects truncation.
        let advertised_len = full_payload.len();
        let response_head = format!(
            "HTTP/1.1 200 OK\r\n\
             Content-Type: {ARROW_STREAM_CONTENT_TYPE}\r\n\
             Content-Length: {advertised_len}\r\n\
             x-lancedb-pagination-version: 1\r\n\
             x-lancedb-next-page-token: lpt1.should_never_publish\r\n\
             Connection: close\r\n\r\n"
        );
        socket.write_all(response_head.as_bytes()).await.unwrap();
        socket.write_all(&truncated).await.unwrap();
        socket.shutdown().await.unwrap();
    });

    let client = RestfulLanceDbClient::try_new(
        &crate::remote::client::parse_db_url("db://test").unwrap(),
        "us-east-1",
        Some(format!("http://{addr}")),
        Default::default(),
        ClientConfig {
            retry_config: RetryConfig {
                retries: Some(0),
                read_retries: Some(0),
                connect_retries: Some(0),
                ..Default::default()
            },
            ..Default::default()
        },
        None,
    )
    .unwrap();
    let table = Arc::new(RemoteTable::new_with_sql_client(
        client,
        "test".to_string(),
        "items".to_string(),
        vec![],
        "items".to_string(),
        ServerVersion::default(),
        None,
    ));

    let mut result = Query::new(table)
        .paginate(2)
        .execute_with_metadata(QueryExecutionOptions::default(), MetadataRequest::new())
        .await
        .unwrap();

    let mut saw_error = None;
    while let Some(item) = futures::StreamExt::next(&mut result).await {
        if let Err(err) = item {
            saw_error = Some(err);
            break;
        }
    }
    let err = saw_error.expect("truncated stream must fail");
    assert!(
        matches!(err, Error::ResponseInterrupted { .. }),
        "expected ResponseInterrupted, got {err:?}"
    );
    // Crucially, metadata() MUST report Failed, NEVER publishing the header's next_page_token!
    assert!(matches!(
        result.metadata(),
        Err(MetadataAccessError::Failed(_))
    ));
    server.await.unwrap();
}

pub fn sample_vector_batch(ids: &[i32], distances: &[f32]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("_distance", DataType::Float32, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids.to_vec())),
            Arc::new(arrow_array::Float32Array::from(distances.to_vec())),
        ],
    )
    .unwrap()
}

pub fn make_lpt1_token_for_version(version: u64) -> String {
    use lance::dataset::SnapshotIdentity;
    use lance::dataset::scanner::pagination::{
        CursorState, PageTokenV1, ScanResumePoint, encode_page_token,
    };
    let snap = SnapshotIdentity::parse(&format!("v1:{}", "a".repeat(64))).unwrap();
    let tok = PageTokenV1::new(
        version,
        &snap,
        "b".repeat(64),
        2,
        CursorState::ScanKeyset(ScanResumePoint {
            frag_ord: 0,
            frag_id: 0,
            row_off: 1,
        }),
    );
    encode_page_token(&tok).unwrap()
}

#[tokio::test]
async fn test_remote_vector_pagination_wire_and_client_validation() {
    #[derive(Debug, Default)]
    struct SeenReq {
        path: String,
        body: serde_json::Value,
        has_min_version: bool,
        has_min_read_version: bool,
        has_min_timestamp: bool,
    }

    let seen: Arc<Mutex<Vec<SeenReq>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_clone = seen.clone();
    let call_num = Arc::new(AtomicUsize::new(0));
    let call_num_clone = call_num.clone();
    let page2_token = make_lpt1_token_for_version(10);
    let page2_token_resp = page2_token.clone();

    let table = Arc::new(RemoteTable::new_mock_with_consistency_interval(
        "vec_items".to_string(),
        move |req: reqwest::Request| {
            let path = req.url().path().to_string();
            let headers = req.headers();
            let has_min_version = headers.contains_key(&MIN_VERSION_HEADER);
            let has_min_read_version = headers.contains_key(&MIN_READ_VERSION_HEADER);
            let has_min_timestamp = headers.contains_key(&MIN_TIMESTAMP_HEADER);
            let body_bytes = req.body().and_then(|b| b.as_bytes()).unwrap_or_default();
            let body: serde_json::Value = serde_json::from_slice(body_bytes).unwrap();
            seen_clone.lock().unwrap().push(SeenReq {
                path: path.clone(),
                body,
                has_min_version,
                has_min_read_version,
                has_min_timestamp,
            });

            if path.ends_with("/describe/") {
                let describe_json = serde_json::json!({
                    "version": 10,
                    "schema": {
                        "fields": [
                            { "name": "id", "type": { "type": "int32" }, "nullable": false }
                        ]
                    }
                });
                return http::Response::builder()
                    .status(200)
                    .header(CONTENT_TYPE, "application/json")
                    .header(&VERSION_HEADER, "999")
                    .body(serde_json::to_vec(&describe_json).unwrap())
                    .unwrap();
            }

            let n = call_num_clone.fetch_add(1, Ordering::SeqCst);
            match n {
                0 => {
                    let payload = ipc_stream_bytes(&[sample_vector_batch(&[1, 2], &[0.1, 0.2])]);
                    http::Response::builder()
                        .status(200)
                        .header(CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE)
                        .header(&VERSION_HEADER, "10")
                        .header(&PAGINATION_VERSION_HEADER, "1")
                        .header(&NEXT_PAGE_TOKEN_HEADER, page2_token_resp.as_str())
                        .body(payload)
                        .unwrap()
                }
                _ => {
                    let payload = ipc_stream_bytes(&[sample_vector_batch(&[3], &[0.3])]);
                    http::Response::builder()
                        .status(200)
                        .header(CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE)
                        .header(&VERSION_HEADER, "999")
                        .header(&PAGINATION_VERSION_HEADER, "1")
                        .body(payload)
                        .unwrap()
                }
            }
        },
        Some(std::time::Duration::from_secs(5)),
    ));

    {
        let mut state = table.freshness.lock().unwrap();
        state.min_version = Some(7);
        state.min_read_version = Some(8);
        state.checkout_baseline = Some(std::time::SystemTime::now());
    }

    // Client-side rejections must fail BEFORE issuing any HTTP request.
    let err = remote_query(table.clone())
        .nearest_to(Vec::<f32>::new())
        .unwrap()
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidInput { .. }));

    let err = remote_query(table.clone())
        .nearest_to(&[1.0_f32, 0.0])
        .unwrap()
        .add_query_vector(&[0.0_f32, 1.0])
        .unwrap()
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(
        err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));

    let err = remote_query(table.clone())
        .nearest_to(&[1.0_f32, 0.0])
        .unwrap()
        .query_parallelism(1)
        .unwrap()
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(
        err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));

    let err = remote_query(table.clone())
        .limit(5)
        .nearest_to(&[1.0_f32, 0.0])
        .unwrap()
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidInput { .. }));

    let err = remote_query(table.clone())
        .scan_in_order(true)
        .nearest_to(&[1.0_f32, 0.0])
        .unwrap()
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidInput { .. }));

    let err = remote_query(table.clone())
        .nearest_to(&[1.0_f32, 0.0])
        .unwrap()
        .only_if("id IN (SELECT id FROM other_table)")
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(
        err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));
    assert!(
        seen.lock().unwrap().is_empty(),
        "client rejections must not send HTTP"
    );

    // Page 1: sends vector params + page_size + max_results, omits `k`, sends freshness headers.
    let p1 = remote_query(table.clone())
        .nearest_to(&[1.0_f32, 0.5])
        .unwrap()
        .column("vec")
        .distance_type(crate::DistanceType::Cosine)
        .nprobes(12)
        .unwrap()
        .refine_factor(4)
        .distance_range(Some(0.0), Some(1.5))
        .paginate(2)
        .max_results(5)
        .execute_page()
        .await
        .unwrap();
    assert_eq!(p1.num_rows(), 2);
    assert_eq!(p1.next_page_token.as_deref(), Some(page2_token.as_str()));

    // Page 2a: Select::Columns + disable_scoring_autoprojection with invalidated schema_cache
    // must strip `_distance` with ZERO `/describe/` HTTP requests and ZERO freshness headers.
    table.invalidate_schema_cache();
    let mut p2_cols_q = remote_query(table.clone())
        .select(crate::query::Select::columns(&["id"]))
        .nearest_to(&[1.0_f32, 0.5])
        .unwrap()
        .paginate(2)
        .page_token(page2_token.clone());
    p2_cols_q.request.base.disable_scoring_autoprojection = true;
    let p2_cols = p2_cols_q.execute_page().await.unwrap();
    assert!(p2_cols.schema.field_with_name("_distance").is_err());

    // Page 2b: Select::All + disable_scoring_autoprojection with invalidated schema_cache
    // must issue an UNFENCED `/describe/` pinned to token version 10 (ZERO freshness headers,
    // no FreshnessState mutation, no schema_cache pollution) and strip `_distance`.
    table.invalidate_schema_cache();
    let mut p2_all_q = remote_query(table.clone())
        .nearest_to(&[1.0_f32, 0.5])
        .unwrap()
        .paginate(2)
        .page_token(page2_token.clone());
    p2_all_q.request.base.disable_scoring_autoprojection = true;
    let p2_all = p2_all_q.execute_page().await.unwrap();
    assert!(p2_all.schema.field_with_name("_distance").is_err());
    assert_eq!(table.freshness.lock().unwrap().min_read_version, Some(10));

    let recorded = seen.lock().unwrap();
    // Expect: [0] Page 1 /query/, [1] Page 2a /query/ (NO /describe/), [2] Page 2b /query/, [3] Page 2b /describe/
    assert_eq!(recorded.len(), 4, "recorded={recorded:?}");
    assert!(recorded[0].path.ends_with("/query/"));
    assert!(recorded[0].body.get("k").is_none());
    assert_eq!(recorded[0].body["page_size"], 2);
    assert_eq!(recorded[0].body["max_results"], 5);
    assert_eq!(recorded[0].body["vector"], serde_json::json!([1.0, 0.5]));
    assert_eq!(recorded[0].body["vector_column"], "vec");
    assert_eq!(recorded[0].body["nprobes"], 12);
    assert_eq!(recorded[0].body["refine_factor"], 4);
    assert!(recorded[0].has_min_version);

    assert!(recorded[1].path.ends_with("/query/"));
    assert!(recorded[1].body.get("k").is_none());
    assert_eq!(recorded[1].body["page_token"], page2_token);
    assert!(!recorded[1].has_min_version);
    assert!(!recorded[1].has_min_read_version);
    assert!(!recorded[1].has_min_timestamp);

    assert!(recorded[2].path.ends_with("/query/"));
    assert!(!recorded[2].has_min_version);

    assert!(recorded[3].path.ends_with("/describe/"));
    assert_eq!(recorded[3].body["version"], 10);
    assert!(!recorded[3].has_min_version);
    assert!(!recorded[3].has_min_read_version);
    assert!(!recorded[3].has_min_timestamp);
}
