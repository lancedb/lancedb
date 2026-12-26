// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;
use std::io::Cursor;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{RecordBatch, record_batch};
use arrow_ipc::reader::StreamReader;
use arrow_schema::Schema;
use futures::stream;
use lance::dataset::refs::Ref;
use uuid::Uuid;

use crate::arrow::{SendableRecordBatchStream, SimpleRecordBatchStream};
use crate::remote::ClientConfig;
use crate::table::AddDataMode;
use crate::{Error, Table};

use super::UnknownWriteOutcome;

pub const UPLOAD: &str = "21889f67-0b51-47a4-973e-c051957ac650";

pub fn response(status: u16, body: impl Into<String>) -> http::Response<String> {
    http::Response::builder()
        .status(status)
        .body(body.into())
        .unwrap()
}

pub fn describe() -> http::Response<String> {
    response(
        200,
        r#"{"version":1,"schema":{"fields":[{"name":"id","type":{"type":"int32"},"nullable":true}]}}"#,
    )
}

#[derive(Default)]
pub struct Upload {
    creates: usize,
    completes: usize,
    aborts: usize,
    fail_worker: bool,
    requests: Vec<(Uuid, Vec<u8>)>,
}

#[tokio::test]
async fn explicit_staging_reuses_enterprise_multipart_and_replays_only_matching_parts() {
    let upload = Arc::new(Mutex::new(Upload::default()));
    let server = upload.clone();
    let handler = move |request: reqwest::Request| {
        let params: HashMap<_, _> = request.url().query_pairs().into_owned().collect();
        let mut upload = server.lock().unwrap();
        match request.url().path() {
            "/v1/table/items/branches/create/" => response(200, "{}"),
            "/v1/table/items/branches/list/" => response(
                200,
                r#"{"branches":{"dev":{"parentBranch":null,"parentVersion":1,"createAt":1,"manifestSize":1}}}"#,
            ),
            "/v1/table/items/describe/" => describe(),
            "/v1/table/items/multipart_write/create" => {
                assert_eq!(params["branch"], "dev");
                assert!(!params.contains_key("mode"));
                upload.creates += 1;
                response(200, format!(r#"{{"upload_id":"{UPLOAD}"}}"#))
            }
            "/v1/table/items/insert/" => {
                assert_eq!(params["branch"], "dev");
                assert_eq!(params["upload_id"], UPLOAD);
                assert_eq!(params["mode"], "overwrite");
                assert_eq!(
                    request.headers()["content-type"],
                    crate::remote::ARROW_STREAM_CONTENT_TYPE
                );
                if upload.fail_worker {
                    return response(400, "worker rejected");
                }
                let part = params["upload_part_id"].parse::<Uuid>().unwrap();
                let body = request.body().unwrap().as_bytes().unwrap().to_vec();
                upload.requests.push((part, body));
                response(200, "{}")
            }
            "/v1/table/items/multipart_write/complete" => {
                assert_eq!(params["branch"], "dev");
                assert_eq!(params["upload_id"], UPLOAD);
                upload.completes += 1;
                response(200, r#"{"version":17}"#)
            }
            "/v1/table/items/multipart_write/abort" => {
                assert_eq!(params["branch"], "dev");
                assert_eq!(params["upload_id"], UPLOAD);
                upload.aborts += 1;
                response(200, "")
            }
            path => panic!("unexpected staged write request: {path}"),
        }
    };
    let table = Table::new_with_handler_version_and_config(
        "items",
        semver::Version::new(0, 4, 0),
        handler,
        ClientConfig {
            max_bytes_per_request: Some(2048),
            max_request_duration: Some(Duration::from_nanos(1)),
            ..Default::default()
        },
    );
    let branch = table
        .create_branch("dev", Ref::Version(None, None))
        .await
        .unwrap();
    let write = branch.begin_write(AddDataMode::Overwrite).await.unwrap();
    assert!(
        table
            .open_write(write.id())
            .await
            .unwrap_err()
            .to_string()
            .contains("different table or branch")
    );
    assert!(branch.open_write("not-an-id").await.is_err());
    let worker_table = table.checkout_branch("dev", None).await.unwrap();
    let worker = worker_table.open_write(write.id()).await.unwrap();
    let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
    worker
        .add(RecordBatch::new_empty(batch.schema()))
        .execute()
        .await
        .unwrap();
    worker
        .add(vec![batch.clone(), batch.clone()])
        .idempotency_key("small")
        .execute()
        .await
        .unwrap();
    let small = std::mem::take(&mut upload.lock().unwrap().requests);
    // Both batches fit, regardless of the client's one-nanosecond time limit.
    assert_eq!(small.len(), 1);
    let reader = StreamReader::try_new(Cursor::new(&small[0].1), None).unwrap();
    assert_eq!(
        reader.map(|batch| batch.unwrap().num_rows()).sum::<usize>(),
        6
    );

    let batch = record_batch!(("id", Int32, (0..4096).collect::<Vec<_>>())).unwrap();
    worker
        .add(batch.clone())
        .idempotency_key("large")
        .execute()
        .await
        .unwrap();
    let attempt = std::mem::take(&mut upload.lock().unwrap().requests);
    assert!(attempt.len() > 1);
    for (index, (id, _)) in attempt.iter().enumerate() {
        let upload = Uuid::parse_str(UPLOAD).unwrap();
        let task = Uuid::new_v5(&upload, b"large");
        assert_eq!(*id, Uuid::new_v5(&task, &(index as u64).to_be_bytes()));
    }
    let retry = branch.open_write(write.id()).await.unwrap();
    retry
        .add(batch.clone())
        .idempotency_key("large")
        .execute()
        .await
        .unwrap();
    assert_eq!(upload.lock().unwrap().requests, attempt);

    upload.lock().unwrap().fail_worker = true;
    let error = worker
        .add(batch)
        .idempotency_key("failed")
        .execute()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("worker rejected"), "{error}");
    {
        let upload = upload.lock().unwrap();
        assert_eq!((upload.creates, upload.completes, upload.aborts), (1, 0, 0));
    }
    assert_eq!(retry.commit().await.unwrap().version, 17);
    let discarded = branch.begin_write(AddDataMode::Append).await.unwrap();
    discarded.abort().await.unwrap();
    discarded.abort().await.unwrap();
    let upload = upload.lock().unwrap();
    assert_eq!((upload.creates, upload.completes, upload.aborts), (2, 1, 2));
}

#[tokio::test]
async fn explicit_enterprise_overwrite_rejects_schema_metadata_before_upload() {
    let inserts = Arc::new(Mutex::new(Vec::new()));
    let server = inserts.clone();
    let table =
        Table::new_with_handler_version("items", semver::Version::new(0, 4, 0), move |request| {
            match request.url().path() {
                "/v1/table/items/describe/" => describe(),
                "/v1/table/items/multipart_write/create" => {
                    response(200, format!(r#"{{"upload_id":"{UPLOAD}"}}"#))
                }
                "/v1/table/items/insert/" => {
                    let body = request.body().unwrap().as_bytes().unwrap();
                    let reader = StreamReader::try_new(Cursor::new(body), None).unwrap();
                    server.lock().unwrap().push(reader.schema());
                    response(200, "{}")
                }
                path => panic!("unexpected staged write request: {path}"),
            }
        });
    let write = table.begin_write(AddDataMode::Overwrite).await.unwrap();
    let row = record_batch!(("id", Int32, [1])).unwrap();
    let field = row
        .schema()
        .field(0)
        .clone()
        .with_metadata(HashMap::from([("label".into(), "retained".into())]));
    let field_only = Arc::new(Schema::new(vec![field]));
    let annotated = Arc::new(
        field_only
            .as_ref()
            .clone()
            .with_metadata(HashMap::from([("application".into(), "keep-me".into())])),
    );
    let empty = RecordBatch::new_empty(annotated.clone());
    write.add(empty.clone()).execute().await.unwrap();
    let empty_stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
        stream::iter([Ok(empty.clone())]),
        annotated.clone(),
    ));
    write.add(empty_stream).execute().await.unwrap();

    let annotated_row = RecordBatch::try_new(annotated.clone(), row.columns().to_vec()).unwrap();
    let nonempty_stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
        stream::iter([Ok(empty), Ok(annotated_row)]),
        annotated,
    ));
    let error = write.add(nonempty_stream).execute().await.unwrap_err();
    assert!(matches!(&error, Error::NotSupported { .. }), "{error}");
    assert!(
        error.to_string().contains("top-level schema metadata"),
        "{error}"
    );
    assert!(inserts.lock().unwrap().is_empty());

    let acceptable = RecordBatch::try_new(field_only.clone(), row.columns().to_vec()).unwrap();
    write.add(acceptable).execute().await.unwrap();
    assert_eq!(inserts.lock().unwrap().as_slice(), &[field_only]);
}

#[tokio::test]
async fn explicit_enterprise_completion_preserves_unknown_outcome_and_is_not_retried() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let server = requests.clone();
    let table =
        Table::new_with_handler_version("items", semver::Version::new(0, 4, 0), move |request| {
            server.lock().unwrap().push(request.url().path().to_owned());
            match request.url().path() {
                "/v1/table/items/multipart_write/create" => {
                    response(200, format!(r#"{{"upload_id":"{UPLOAD}"}}"#))
                }
                "/v1/table/items/multipart_write/complete" => response(504, "outcome unknown"),
                path => panic!("unexpected request after unknown completion: {path}"),
            }
        });
    let write = table.begin_write(AddDataMode::Append).await.unwrap();
    let err = write.commit().await.unwrap_err();
    match err {
        Error::Http {
            source,
            status_code: Some(status),
            request_id,
        } => {
            assert_eq!(status, reqwest::StatusCode::GATEWAY_TIMEOUT);
            assert!(!request_id.is_empty());
            assert!(source.downcast_ref::<UnknownWriteOutcome>().is_some());
        }
        other => panic!("expected unknown completion: {other:?}"),
    }
    assert_eq!(
        requests.lock().unwrap().as_slice(),
        [
            "/v1/table/items/multipart_write/create",
            "/v1/table/items/multipart_write/complete",
        ]
    );
}

#[tokio::test]
async fn explicit_enterprise_staging_requires_support_and_rejects_pinned_handles() {
    let unsupported = Table::new_with_handler_version(
        "items",
        semver::Version::new(0, 3, 0),
        |request: reqwest::Request| -> http::Response<String> {
            panic!("unsupported server got {request:?}")
        },
    );
    assert!(matches!(
        unsupported.begin_write(AddDataMode::Append).await,
        Err(Error::NotSupported { .. })
    ));

    let table =
        Table::new_with_handler_version("items", semver::Version::new(0, 4, 0), |request| {
            match request.url().path() {
                "/v1/table/items/describe/" => describe(),
                "/v1/table/items/multipart_write/create" => {
                    response(200, format!(r#"{{"upload_id":"{UPLOAD}"}}"#))
                }
                path => panic!("pinned table attempted {path}"),
            }
        });
    let write = table.begin_write(AddDataMode::Append).await.unwrap();
    table.checkout(1).await.unwrap();
    let data = record_batch!(("id", Int32, [5])).unwrap();
    for error in [
        table.begin_write(AddDataMode::Append).await.unwrap_err(),
        table.open_write(write.id()).await.unwrap_err(),
        write.add(data).execute().await.unwrap_err(),
        write.commit().await.unwrap_err(),
        write.abort().await.unwrap_err(),
    ] {
        assert!(error.to_string().contains("fixed at version 1"), "{error}");
    }
}
