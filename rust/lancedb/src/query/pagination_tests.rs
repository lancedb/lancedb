// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use crate::arrow::SendableRecordBatchStream;
use crate::query::{
    ColumnOrdering, ExecutableQuery, MetadataAccessError, MetadataRequest, PaginationError,
    QueryBase, QueryExecutionOptions, QueryPage, Select, TrackTotalHits,
};
use crate::table::{OptimizeAction, RTEWriteSpec};
use crate::{Error, Result, connect};
use arrow_array::{Int32Array, RecordBatch, StringArray, cast::AsArray, types::Int32Type};
use arrow_schema::{DataType, Field, Schema};
use chrono::Duration;
use datafusion_physical_plan::ExecutionPlan;
use futures::{StreamExt, TryStreamExt};
use lance_index::scalar::FullTextSearchQuery;
use tempfile::tempdir;

fn make_batch(ids: &[i32], labels: &[&str]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("label", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids.to_vec())),
            Arc::new(StringArray::from(
                labels.iter().map(|label| Some(*label)).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

fn make_nullable_batch(ids: &[i32], scores: &[Option<i32>]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("score", DataType::Int32, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids.to_vec())),
            Arc::new(Int32Array::from(scores.to_vec())),
        ],
    )
    .unwrap()
}

fn collect_ids(batches: &[RecordBatch]) -> Vec<i32> {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int32Type>()
                .values()
                .iter()
                .copied()
        })
        .collect()
}

#[tokio::test]
async fn test_external_executable_query_source_compat() {
    struct CustomQuery;

    impl ExecutableQuery for CustomQuery {
        async fn create_plan(
            &self,
            _options: QueryExecutionOptions,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Err(Error::NotSupported {
                message: "custom".into(),
            })
        }

        async fn execute_with_options(
            &self,
            _options: QueryExecutionOptions,
        ) -> Result<SendableRecordBatchStream> {
            Err(Error::NotSupported {
                message: "custom".into(),
            })
        }

        async fn explain_plan(&self, _verbose: bool) -> Result<String> {
            Ok(String::new())
        }

        async fn analyze_plan_with_options(
            &self,
            _options: QueryExecutionOptions,
        ) -> Result<String> {
            Ok(String::new())
        }
    }

    let err = CustomQuery.execute_page().await.unwrap_err();
    assert!(matches!(
        err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));
}

#[tokio::test]
async fn test_three_row_default_options_token_and_cancellation() {
    let tmp = tempdir().unwrap();
    let db = connect(tmp.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let batch = make_batch(&[10, 20, 30], &["a", "b", "c"]);
    let table = db.create_table("items", batch).execute().await.unwrap();

    // Default options (TrackTotalHits::Off) via execute_with_metadata:
    // Pages 1 and 2 must publish next_page_token; Page 3 must publish None.
    let mut token: Option<String> = None;
    let mut seen_ids = Vec::new();
    let mut tokens_seen = Vec::new();
    for _ in 0..3 {
        let mut query = table.query().paginate(1);
        if let Some(tok) = &token {
            query = query.page_token(tok.clone());
        }
        let mut result = query
            .execute_with_metadata(QueryExecutionOptions::default(), MetadataRequest::new())
            .await
            .unwrap();
        assert!(matches!(
            result.metadata(),
            Err(MetadataAccessError::Pending)
        ));
        let batches: Vec<RecordBatch> = result.by_ref().try_collect().await.unwrap();
        seen_ids.extend(collect_ids(&batches));
        let meta = result.metadata().unwrap();
        assert!(meta.total_hits.is_none());
        tokens_seen.push(meta.next_page_token.clone());
        token = meta.next_page_token.clone();
    }
    assert_eq!(seen_ids, vec![10, 20, 30]);
    assert!(tokens_seen[0].is_some());
    assert!(tokens_seen[1].is_some());
    assert!(tokens_seen[2].is_none());

    // Early cancellation must NOT publish next_page_token.
    let mut cancelled = table
        .query()
        .paginate(1)
        .execute_with_metadata(QueryExecutionOptions::default(), MetadataRequest::new())
        .await
        .unwrap();
    cancelled.close();
    assert!(matches!(
        cancelled.metadata(),
        Err(MetadataAccessError::Cancelled)
    ));
}

#[tokio::test]
async fn test_d1_explicit_limit_offset_and_terminal_guards() {
    let tmp = tempdir().unwrap();
    let db = connect(tmp.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let batch = make_batch(
        &[1, 2, 3, 4],
        &["alpha one", "alpha two", "alpha three", "beta four"],
    );
    let table = db.create_table("items", batch).execute().await.unwrap();

    // Explicit limit(0), limit(10), offset(0) rejected in both call orders.
    for query in [
        table.query().limit(0).paginate(2),
        table.query().paginate(2).limit(0),
        table.query().limit(10).paginate(2),
        table.query().paginate(2).limit(10),
        table.query().offset(0).paginate(2),
        table.query().paginate(2).offset(0),
        table.query().paginate(0),
        table.query().page_token("lpt1.abc"),
        table.query().max_results(5),
        table.query().ordered_results(false).paginate(2),
        table.query().scan_in_order(false).paginate(2),
    ] {
        let err = query.execute_page().await.unwrap_err();
        assert!(
            matches!(err, Error::InvalidInput { .. }),
            "expected InvalidInput, got {err:?}"
        );
    }

    // execute_page() without paginate() fails fast.
    let err = table.query().execute_page().await.unwrap_err();
    assert!(matches!(err, Error::InvalidInput { .. }));

    // Legacy execute() fails fast when paginate() or page_token() is configured.
    let err = table.query().paginate(2).execute().await.err().unwrap();
    assert!(matches!(err, Error::InvalidInput { .. }));
    let err = table
        .query()
        .page_token("lpt1.abc")
        .execute()
        .await
        .err()
        .unwrap();
    assert!(matches!(err, Error::InvalidInput { .. }));

    // Oversized page token > 4096 bytes returns typed InvalidPageToken.
    let huge_token = format!("lpt1.{}", "a".repeat(5000));
    let err = table
        .query()
        .paginate(2)
        .page_token(huge_token)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(
        err.pagination_error(),
        Some(PaginationError::InvalidPageToken { .. })
    ));

    // full_text_search() sets implicit DEFAULT_TOP_K = 10, which must NOT trigger D1
    // InvalidInput; with an FTS index on beta.14, paginated FTS executes end-to-end
    // across pages while an explicit limit() on FTS still triggers D1 InvalidInput.
    table
        .create_index(&["label"], crate::index::Index::FTS(Default::default()))
        .execute()
        .await
        .unwrap();
    let explicit_fts_err = table
        .query()
        .full_text_search(FullTextSearchQuery::new("alpha".into()))
        .limit(5)
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(
        matches!(explicit_fts_err, Error::InvalidInput { .. }),
        "explicit limit on paginated FTS must trip D1 InvalidInput, got {explicit_fts_err:?}"
    );
    let page1 = table
        .query()
        .full_text_search(FullTextSearchQuery::new("alpha".into()))
        .paginate(2)
        .execute_page()
        .await
        .expect("implicit FTS default limit must not trip D1 InvalidInput");
    let page1_token = page1
        .next_page_token
        .clone()
        .expect("3 matching rows with page_size=2 must produce a continuation token");
    let mut fts_ids = collect_ids(&page1.batches);
    assert_eq!(fts_ids.len(), 2);
    let page2 = table
        .query()
        .full_text_search(FullTextSearchQuery::new("alpha".into()))
        .paginate(2)
        .page_token(page1_token)
        .execute_page()
        .await
        .unwrap();
    assert!(page2.next_page_token.is_none());
    let page2_ids = collect_ids(&page2.batches);
    assert_eq!(page2_ids.len(), 1);
    fts_ids.extend(page2_ids);
    fts_ids.sort();
    assert_eq!(fts_ids, vec![1, 2, 3]);
}

#[tokio::test]
async fn test_vector_query_preserves_explicit_limit_and_rejects_pagination() {
    let tmp = tempdir().unwrap();
    let db = connect(tmp.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let batch = make_batch(&[1, 2, 3], &["a", "b", "c"]);
    let table = db.create_table("items", batch).execute().await.unwrap();

    // Explicit limit preserved across Query -> VectorQuery -> paginate().
    let err = table
        .query()
        .limit(10)
        .nearest_to(&[1.0_f32, 2.0])
        .unwrap()
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidInput { .. }));

    // Vector query without explicit limit fails closed with PaginationError::Unsupported.
    let err = table
        .query()
        .nearest_to(&[1.0_f32, 2.0])
        .unwrap()
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(
        err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));

    // Non-metadata execute() on paginated VectorQuery rejects with InvalidInput.
    let err = table
        .query()
        .nearest_to(&[1.0_f32, 2.0])
        .unwrap()
        .paginate(2)
        .execute()
        .await
        .err()
        .unwrap();
    assert!(matches!(err, Error::InvalidInput { .. }));
}

#[tokio::test]
async fn test_execute_page_order_by_max_results_projection_change_and_total_hits() {
    let tmp = tempdir().unwrap();
    let db = connect(tmp.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let batch = make_nullable_batch(
        &[1, 2, 3, 4, 5],
        &[Some(30), None, Some(10), Some(20), None],
    );
    let table = db.create_table("scored", batch).execute().await.unwrap();

    // Page 1: page_size=2, select=["id"], order_by score ASC NULLS LAST, max_results=4.
    let page1: QueryPage = table
        .query()
        .order_by(Some(vec![ColumnOrdering::asc_nulls_last(
            "score".to_string(),
        )]))
        .select(Select::columns(&["id"]))
        .paginate(2)
        .max_results(4)
        .execute_page()
        .await
        .unwrap();
    assert_eq!(page1.num_rows(), 2);
    assert!(page1.has_more());
    assert_eq!(collect_ids(&page1.batches), vec![3, 4]);
    assert_eq!(page1.schema.fields().len(), 1);

    // Page 2: change page_size (2 -> 3) AND change projection (["id"] -> ["id", "score"])
    // while keeping max_results=4.
    let page2 = table
        .query()
        .order_by(Some(vec![ColumnOrdering::asc_nulls_last(
            "score".to_string(),
        )]))
        .select(Select::columns(&["id", "score"]))
        .paginate(3)
        .page_token(page1.next_page_token.as_ref().unwrap())
        .max_results(4)
        .execute_page()
        .await
        .unwrap();
    assert_eq!(page2.num_rows(), 2); // capped at max_results=4
    assert!(!page2.has_more());
    assert!(page2.next_page_token.is_none());
    assert_eq!(collect_ids(&page2.batches), vec![1, 2]);
    assert_eq!(page2.schema.fields().len(), 2);

    // total_hits with pagination counts full matching snapshot (5 rows), not page rows (2).
    let mut res = table
        .query()
        .paginate(2)
        .execute_with_metadata(
            QueryExecutionOptions::default(),
            MetadataRequest::new().track_total_hits(TrackTotalHits::Exact),
        )
        .await
        .unwrap();
    let batches: Vec<RecordBatch> = res.by_ref().try_collect().await.unwrap();
    assert_eq!(collect_ids(&batches).len(), 2);
    let meta = res.metadata().unwrap();
    assert_eq!(meta.total_hits.as_ref().unwrap().value, 5);
    assert!(meta.next_page_token.is_some());
}

#[tokio::test]
async fn test_snapshot_pin_query_mismatch_drop_recreate_and_gc_expired() {
    let tmp = tempdir().unwrap();
    let db = connect(tmp.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let batch1 = make_batch(&[1, 2, 3], &["a", "b", "c"]);
    let table = db.create_table("items", batch1).execute().await.unwrap();

    // Page 1 pinned to initial version (3 rows).
    let page1 = table.query().paginate(2).execute_page().await.unwrap();
    assert_eq!(collect_ids(&page1.batches), vec![1, 2]);
    let tok1 = page1.next_page_token.clone().unwrap();

    // Concurrent write adds rows [4, 5] in newer version.
    let batch2 = make_batch(&[4, 5], &["d", "e"]);
    table.add(batch2).execute().await.unwrap();

    // Page 2 resumes against the pinned v1 snapshot: sees ONLY row 3 and EOF!
    let page2 = table
        .query()
        .paginate(2)
        .page_token(tok1.clone())
        .execute_page()
        .await
        .unwrap();
    assert_eq!(collect_ids(&page2.batches), vec![3]);
    assert!(!page2.has_more());

    // Query mutation between pages triggers PaginationError::QueryMismatch.
    let err = table
        .query()
        .only_if("id > 0")
        .paginate(2)
        .page_token(tok1.clone())
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(
        err.pagination_error(),
        Some(PaginationError::QueryMismatch { .. })
    ));

    // GC purging v1 triggers PaginationError::SnapshotExpired.
    table
        .optimize(OptimizeAction::Prune {
            older_than: Some(Duration::zero()),
            delete_unverified: Some(true),
            error_if_tagged_old_versions: Some(false),
        })
        .await
        .unwrap();
    let err = table
        .query()
        .paginate(2)
        .page_token(tok1)
        .execute_page()
        .await
        .unwrap_err();
    assert!(
        matches!(
            err.pagination_error(),
            Some(PaginationError::SnapshotExpired { version: 1, .. })
        ),
        "expected SnapshotExpired {{ version: 1 }}, got {err:?}"
    );

    // Drop + recreate at same version triggers PaginationError::SnapshotMismatch.
    let page_v1 = table.query().paginate(1).execute_page().await.unwrap();
    let old_version_tok = page_v1.next_page_token.unwrap();
    let old_version = table.version().await.unwrap();
    db.drop_table("items", &[]).await.unwrap();
    let recreated = db
        .create_table("items", make_batch(&[100, 200], &["x", "y"]))
        .execute()
        .await
        .unwrap();
    // Advance recreated table to match old_version so version number collides with a new snapshot_id.
    while recreated.version().await.unwrap() < old_version {
        recreated
            .add(make_batch(&[300], &["z"]))
            .execute()
            .await
            .unwrap();
    }
    let err = recreated
        .query()
        .paginate(1)
        .page_token(old_version_tok.clone())
        .execute_page()
        .await
        .unwrap_err();
    assert!(
        matches!(
            err.pagination_error(),
            Some(PaginationError::SnapshotMismatch { .. })
        ),
        "expected SnapshotMismatch after drop+recreate at same version, got {err:?}"
    );

    // output_schema() must also validate SnapshotIdentity and reject the stale token.
    let err = recreated
        .query()
        .paginate(1)
        .page_token(old_version_tok)
        .output_schema()
        .await
        .unwrap_err();
    assert!(
        matches!(
            err.pagination_error(),
            Some(PaginationError::SnapshotMismatch { .. })
        ),
        "expected SnapshotMismatch from output_schema() after drop+recreate, got {err:?}"
    );
}

#[tokio::test]
async fn test_rte_historical_snapshot_resume_and_honest_rejection() {
    let tmp = tempdir().unwrap();
    let db = connect(tmp.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let table = db
        .create_table("rte_items", make_batch(&[1, 2, 3], &["a", "b", "c"]))
        .execute()
        .await
        .unwrap();

    // Page 1 on pre-RTE v1.
    let page1 = table.query().paginate(2).execute_page().await.unwrap();
    assert_eq!(collect_ids(&page1.batches), vec![1, 2]);
    let tok1 = page1.next_page_token.clone().unwrap();

    // Enable RTE in a newer version (creates a new version with mem_wal_index_details).
    table
        .set_unenforced_primary_key(vec!["id".to_string()])
        .await
        .unwrap();
    table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

    // Page 2 resumes against the historical pre-RTE v1 snapshot and MUST succeed.
    let page2 = table
        .query()
        .paginate(2)
        .page_token(tok1)
        .execute_page()
        .await
        .unwrap();
    assert_eq!(collect_ids(&page2.batches), vec![3]);
    assert!(!page2.has_more());

    // Starting pagination on the RTE-enabled v2 snapshot fails closed with an
    // honest PaginationError::Unsupported message (both default and use_rte(false)).
    for query in [
        table.query().paginate(2),
        table.query().use_rte(false).paginate(2),
    ] {
        let err = query.execute_page().await.unwrap_err();
        assert!(
            matches!(
                err.pagination_error(),
                Some(PaginationError::Unsupported { .. })
            ),
            "expected PaginationError::Unsupported on RTE snapshot, got {err:?}"
        );
        assert!(
            !err.to_string().contains("use_rte(false)"),
            "error must not falsely suggest use_rte(false): {err}"
        );
    }
}

#[tokio::test]
async fn test_take_query_plan_inspection_and_timeout_guards() {
    let tmp = tempdir().unwrap();
    let db = connect(tmp.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let table = db
        .create_table("items", make_batch(&[1, 2, 3, 4], &["a", "b", "c", "d"]))
        .execute()
        .await
        .unwrap();

    // TakeQuery must reject pagination across execute, execute_with_metadata,
    // execute_page, create_plan, explain_plan, and analyze_plan.
    let err = table
        .take_offsets(vec![0, 1])
        .paginate(1)
        .execute()
        .await
        .err()
        .unwrap();
    assert!(matches!(err, Error::InvalidInput { .. }));

    let err = table
        .take_offsets(vec![0, 1])
        .paginate(1)
        .execute_with_metadata(QueryExecutionOptions::default(), MetadataRequest::new())
        .await
        .err()
        .unwrap();
    assert!(matches!(
        err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));

    let err = table
        .take_offsets(vec![0, 1])
        .paginate(1)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(
        err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));

    let err = table
        .take_offsets(vec![0, 1])
        .paginate(1)
        .create_plan(QueryExecutionOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(
        err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));

    // Plain Query plan inspection rejects pagination instead of running an
    // unpaginated full-table scan, while output_schema() still succeeds.
    let schema = table.query().paginate(1).output_schema().await.unwrap();
    assert_eq!(schema.fields().len(), 2);

    let err = table
        .query()
        .paginate(1)
        .create_plan(QueryExecutionOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(
        err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));

    let err = table
        .query()
        .paginate(1)
        .explain_plan(false)
        .await
        .unwrap_err();
    assert!(matches!(
        err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));

    let err = table.query().paginate(1).analyze_plan().await.unwrap_err();
    assert!(matches!(
        err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));

    // Zero timeout must fail with Error::Timeout before producing a page/token.
    let timeout_opts = QueryExecutionOptions {
        timeout: Some(std::time::Duration::ZERO),
        ..Default::default()
    };
    let err = table
        .query()
        .paginate(2)
        .execute_page_with_options(timeout_opts)
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::Timeout { .. }),
        "expected Error::Timeout for zero timeout, got {err:?}"
    );

    // Non-paginated execute_with_metadata preserves the lazy first-poll timeout
    // contract: waiting longer than `timeout` before the first poll must not
    // pre-expire the stream.
    let non_paginated_opts = QueryExecutionOptions {
        timeout: Some(std::time::Duration::from_millis(100)),
        ..Default::default()
    };
    let mut non_paginated = table
        .query()
        .limit(1)
        .execute_with_metadata(
            non_paginated_opts,
            MetadataRequest::new().track_total_hits(TrackTotalHits::Exact),
        )
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let first_batch = non_paginated.try_next().await.unwrap();
    assert!(first_batch.is_some());
    assert!(non_paginated.try_next().await.unwrap().is_none());
    assert_eq!(
        non_paginated.metadata().unwrap().total_hits.unwrap().value,
        4
    );

    // Direct BaseTable::query() must also reject paginated requests.
    let paginated_req = crate::table::AnyQuery::Query(table.query().paginate(1).into_request());
    let err = table
        .base_table()
        .query(&paginated_req, QueryExecutionOptions::default())
        .await
        .err()
        .unwrap();
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "expected InvalidInput from BaseTable::query() with pagination, got {err:?}"
    );

    // Continuation output_schema() must reflect the token's historical snapshot
    // even after schema evolution drops a column in a newer table version.
    let page1 = table.query().paginate(2).execute_page().await.unwrap();
    let tok1 = page1.next_page_token.clone().unwrap();
    table.drop_columns(&["label"]).await.unwrap();

    let continuation = table.query().paginate(2).page_token(tok1);
    let cont_schema = continuation.output_schema().await.unwrap();
    let cont_fields: Vec<&str> = cont_schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(cont_fields, vec!["id", "label"]);
    let page2 = continuation.execute_page().await.unwrap();
    let page2_fields: Vec<&str> = page2
        .schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(cont_fields, page2_fields);
}

#[tokio::test]
async fn test_namespace_reopened_handle_resumes_page_token_and_validates_snapshot() {
    use crate::connection::NamespaceClientPushdownOperation;
    use std::collections::HashMap;

    for (subdir, pushdown) in [("plain", false), ("pushdown", true)] {
        let dir = tempdir().unwrap();
        let root_path = dir.path().join(subdir).to_str().unwrap().to_string();
        std::fs::create_dir_all(&root_path).unwrap();
        let mut properties = HashMap::new();
        properties.insert("root".to_string(), root_path);

        let mut builder = crate::connect_namespace("dir", properties);
        if pushdown {
            builder = builder.pushdown_operation(NamespaceClientPushdownOperation::QueryTable);
        }
        let conn = builder.execute().await.unwrap();

        let batch = make_batch(&[0, 1, 2, 3, 4, 5, 6], &["a", "b", "c", "d", "e", "f", "g"]);
        let created = conn
            .create_table("items", batch.clone())
            .execute()
            .await
            .unwrap();
        let reopened = conn.open_table("items").execute().await.unwrap();
        assert_eq!(
            created.uri().await.unwrap(),
            reopened.uri().await.unwrap(),
            "namespace create and open must agree on canonical table URI (pushdown={pushdown})"
        );

        let mut opts = QueryExecutionOptions::default();
        if pushdown {
            opts.batch_readahead = Some(1);
        }

        let p1 = created
            .query()
            .paginate(4)
            .execute_page_with_options(opts.clone())
            .await
            .unwrap();
        assert_eq!(collect_ids(&p1.batches), vec![0, 1, 2, 3]);
        let tok1 = p1.next_page_token.clone().unwrap();

        let p2 = reopened
            .query()
            .paginate(4)
            .page_token(tok1.clone())
            .execute_page_with_options(opts.clone())
            .await
            .unwrap();
        assert_eq!(collect_ids(&p2.batches), vec![4, 5, 6]);
        assert!(p2.next_page_token.is_none());

        // Full snapshot identity validation must still reject drop + recreate.
        conn.drop_table("items", &[]).await.unwrap();
        let recreated = conn.create_table("items", batch).execute().await.unwrap();
        let err = recreated
            .query()
            .paginate(4)
            .page_token(tok1)
            .execute_page_with_options(opts)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err.pagination_error(),
                Some(PaginationError::SnapshotMismatch { .. })
            ),
            "expected SnapshotMismatch after drop+recreate (pushdown={pushdown}), got {err:?}"
        );
    }
}
