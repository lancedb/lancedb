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

pub fn make_batch(ids: &[i32], labels: &[&str]) -> RecordBatch {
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

pub fn make_nullable_batch(ids: &[i32], scores: &[Option<i32>]) -> RecordBatch {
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

pub fn collect_ids(batches: &[RecordBatch]) -> Vec<i32> {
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
async fn test_vector_query_preserves_explicit_limit_and_executes_pagination() {
    let tmp = tempdir().unwrap();
    let db = connect(tmp.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let batch = make_vector_batch(
        &[1, 2, 3, 4],
        &["a", "b", "c", "d"],
        &[[0.0, 0.0], [1.0, 0.0], [2.0, 0.0], [3.0, 0.0]],
    );
    let table = db.create_table("items", batch).execute().await.unwrap();

    // Explicit limit preserved across Query -> VectorQuery -> paginate().
    let err = table
        .query()
        .limit(10)
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidInput { .. }));

    // Explicit offset rejected on paginated VectorQuery.
    let err = table
        .query()
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .offset(1)
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidInput { .. }));

    // Empty vector rejected with InvalidInput before execution.
    let err = table
        .query()
        .nearest_to(Vec::<f32>::new())
        .unwrap()
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidInput { .. }));

    // Non-metadata execute() on paginated VectorQuery rejects with InvalidInput.
    let err = table
        .query()
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .paginate(2)
        .execute()
        .await
        .err()
        .unwrap();
    assert!(matches!(err, Error::InvalidInput { .. }));

    // Single-vector pagination executes end-to-end across pages.
    let p1 = table
        .query()
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .paginate(2)
        .execute_page()
        .await
        .unwrap();
    assert_eq!(collect_ids(&p1.batches), vec![1, 2]);
    assert!(p1.schema.field_with_name("_distance").is_ok());
    let tok1 = p1.next_page_token.expect("expected next page token");

    let p2 = table
        .query()
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .paginate(2)
        .page_token(tok1)
        .execute_page()
        .await
        .unwrap();
    assert_eq!(collect_ids(&p2.batches), vec![3, 4]);
    assert!(p2.next_page_token.is_none());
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

pub fn make_vector_batch(ids: &[i32], labels: &[&str], vectors: &[[f32; 2]]) -> RecordBatch {
    let dim = 2i32;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("label", DataType::Utf8, true),
        Field::new(
            "vector",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), dim),
            true,
        ),
    ]));
    let flat_values: Vec<f32> = vectors.iter().flat_map(|v| v.iter().copied()).collect();
    let values = Arc::new(arrow_array::Float32Array::from(flat_values));
    let vector_array = arrow_array::FixedSizeListArray::try_new(
        Arc::new(Field::new("item", DataType::Float32, true)),
        dim,
        values,
        None,
    )
    .unwrap();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids.to_vec())),
            Arc::new(StringArray::from(
                labels.iter().map(|label| Some(*label)).collect::<Vec<_>>(),
            )),
            Arc::new(vector_array),
        ],
    )
    .unwrap()
}

pub fn make_highdim_vector_batch(ids: &[i32], dim: usize) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new(
            "vector",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                dim as i32,
            ),
            true,
        ),
    ]));
    let mut flat = Vec::with_capacity(ids.len() * dim);
    for &id in ids {
        for d in 0..dim {
            let v = ((id as f32) * 0.13 + (d as f32) * 0.37).sin() + (id as f32) * 0.01;
            flat.push(v);
        }
    }
    let vector_array = arrow_array::FixedSizeListArray::try_new(
        Arc::new(Field::new("item", DataType::Float32, true)),
        dim as i32,
        Arc::new(arrow_array::Float32Array::from(flat)),
        None,
    )
    .unwrap();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids.to_vec())),
            Arc::new(vector_array),
        ],
    )
    .unwrap()
}

#[tokio::test]
async fn test_vector_pagination_flat_ties_empty_pinned_snapshot_schema_and_errors() {
    let tmp = tempdir().unwrap();
    let db = connect(tmp.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();

    // Empty table: returns 0 rows, next_page_token = None, schema includes _distance.
    let empty_batch = make_vector_batch(&[], &[], &[]);
    let empty_table = db
        .create_table("empty_vec", empty_batch)
        .execute()
        .await
        .unwrap();
    let empty_page = empty_table
        .query()
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .paginate(2)
        .execute_page()
        .await
        .unwrap();
    assert_eq!(empty_page.num_rows(), 0);
    assert!(empty_page.next_page_token.is_none());
    assert!(empty_page.schema.field_with_name("_distance").is_ok());

    // Exact distance ties ([1.0, 0.0] repeated) ordered deterministically by _rowid ASC.
    let batch = make_vector_batch(
        &[10, 20, 30, 40, 50],
        &["a", "b", "c", "d", "e"],
        &[[1.0, 0.0], [1.0, 0.0], [0.0, 0.0], [2.0, 0.0], [1.0, 0.0]],
    );
    let table = db.create_table("vec_items", batch).execute().await.unwrap();

    // output_schema() works for paginated VectorQuery and honors disable_scoring_autoprojection().
    let schema_with_dist = table
        .query()
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .paginate(2)
        .output_schema()
        .await
        .unwrap();
    assert!(schema_with_dist.field_with_name("_distance").is_ok());
    let mut no_dist_q = table
        .query()
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .paginate(2);
    no_dist_q.request.base.disable_scoring_autoprojection = true;
    let schema_no_dist = no_dist_q.output_schema().await.unwrap();
    assert!(schema_no_dist.field_with_name("_distance").is_err());

    // Walk all pages with page_size=2 and verify exact tie order + pinned snapshot across appends.
    let p1 = table
        .query()
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .paginate(2)
        .execute_page()
        .await
        .unwrap();
    assert_eq!(collect_ids(&p1.batches), vec![30, 10]);
    let tok1 = p1.next_page_token.clone().unwrap();

    // Concurrent append closer than every existing row must NOT leak into pinned continuation!
    table
        .add(make_vector_batch(&[999], &["new"], &[[0.0, 0.0]]))
        .execute()
        .await
        .unwrap();

    let p2 = table
        .query()
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .paginate(2)
        .page_token(tok1.clone())
        .execute_page()
        .await
        .unwrap();
    assert_eq!(collect_ids(&p2.batches), vec![20, 50]);
    let tok2 = p2.next_page_token.clone().unwrap();

    let p3 = table
        .query()
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .paginate(2)
        .page_token(tok2)
        .execute_page()
        .await
        .unwrap();
    assert_eq!(collect_ids(&p3.batches), vec![40]);
    assert!(p3.next_page_token.is_none());

    // distance_range + prefilter + max_results.
    let ranged = table
        .query()
        .only_if("id <= 50")
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .distance_range(Some(0.5), Some(1.5))
        .paginate(2)
        .max_results(2)
        .execute_page()
        .await
        .unwrap();
    assert_eq!(collect_ids(&ranged.batches), vec![10, 20]);
    assert!(ranged.next_page_token.is_none());

    // QueryMismatch on changed vector or filter.
    let err = table
        .query()
        .nearest_to(&[1.0_f32, 1.0])
        .unwrap()
        .paginate(2)
        .page_token(tok1.clone())
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(
        err.pagination_error(),
        Some(PaginationError::QueryMismatch { .. })
    ));

    // total_hits rejected on paginated VectorQuery with metadata_unsupported.
    let err = table
        .query()
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .paginate(2)
        .execute_with_metadata(
            QueryExecutionOptions::default(),
            MetadataRequest::new().track_total_hits(TrackTotalHits::Exact),
        )
        .await
        .err()
        .unwrap();
    assert!(err.unsupported_metadata().is_some());

    // Fail-closed rejections: hybrid, multi-vector, order_by+vector, query_parallelism,
    // fast_search, postfilter.
    table
        .create_index(&["label"], crate::index::Index::FTS(Default::default()))
        .execute()
        .await
        .unwrap();
    let hybrid_err = table
        .query()
        .full_text_search(FullTextSearchQuery::new("a".into()))
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(
        hybrid_err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));

    let multi_err = table
        .query()
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .add_query_vector(&[1.0_f32, 0.0])
        .unwrap()
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(
        multi_err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));

    let order_err = table
        .query()
        .order_by(Some(vec![ColumnOrdering::asc_nulls_last("id".to_string())]))
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(
        order_err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));

    let par_err = table
        .query()
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .query_parallelism(1)
        .unwrap()
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(
        par_err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));

    let fast_err = table
        .query()
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .fast_search()
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(
        fast_err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));

    let post_err = table
        .query()
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .postfilter()
        .paginate(2)
        .execute_page()
        .await
        .unwrap_err();
    assert!(matches!(
        post_err.pagination_error(),
        Some(PaginationError::Unsupported { .. })
    ));
}

#[tokio::test]
async fn test_vector_pagination_indexed_ivf_flat_ivf_rq_and_hnsw_rejection() {
    let tmp = tempdir().unwrap();
    let db = connect(tmp.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let ids: Vec<i32> = (0..300).collect();
    let batch = make_highdim_vector_batch(&ids, 8);
    let qv = vec![0.1_f32; 8];

    // 1. IVF_FLAT page-size invariance (page_size=7 vs page_size=19, max_results=40).
    let flat_tbl = db
        .create_table("ivf_flat_tbl", batch.clone())
        .execute()
        .await
        .unwrap();
    flat_tbl
        .create_index(
            &["vector"],
            crate::index::Index::IvfFlat(
                crate::index::vector::IvfFlatIndexBuilder::default().num_partitions(4),
            ),
        )
        .execute()
        .await
        .unwrap();
    let walk = |tbl: &crate::Table, page_size: usize, refine: Option<u32>| {
        let tbl = tbl.clone();
        let qv = qv.clone();
        async move {
            let mut token: Option<String> = None;
            let mut out = Vec::new();
            loop {
                let mut q = tbl
                    .query()
                    .nearest_to(qv.as_slice())
                    .unwrap()
                    .paginate(page_size)
                    .max_results(40);
                if let Some(r) = refine {
                    q = q.refine_factor(r);
                }
                if let Some(t) = token.take() {
                    q = q.page_token(t);
                }
                let page = q.execute_page().await.unwrap();
                out.extend(collect_ids(&page.batches));
                if let Some(next) = page.next_page_token {
                    token = Some(next);
                } else {
                    break;
                }
            }
            out
        }
    };
    let a = walk(&flat_tbl, 7, None).await;
    let b = walk(&flat_tbl, 19, None).await;
    assert_eq!(a.len(), 40);
    assert_eq!(a, b);
    let unique: std::collections::HashSet<i32> = a.iter().copied().collect();
    assert_eq!(unique.len(), 40);

    // 2. IVF_RQ with refine=None and refine=Some(4) page-size invariance.
    let rq_tbl = db
        .create_table("ivf_rq_tbl", batch.clone())
        .execute()
        .await
        .unwrap();
    rq_tbl
        .create_index(
            &["vector"],
            crate::index::Index::IvfRq(
                crate::index::vector::IvfRqIndexBuilder::default()
                    .num_partitions(4)
                    .num_bits(4),
            ),
        )
        .execute()
        .await
        .unwrap();
    for refine in [None, Some(4)] {
        let r1 = walk(&rq_tbl, 7, refine).await;
        let r2 = walk(&rq_tbl, 19, refine).await;
        assert_eq!(r1.len(), 40);
        assert_eq!(r1, r2);
        let uniq: std::collections::HashSet<i32> = r1.iter().copied().collect();
        assert_eq!(uniq.len(), 40);
    }

    // 3. IVF_HNSW_SQ fails closed with PaginationError::Unsupported.
    let hnsw_tbl = db.create_table("hnsw_tbl", batch).execute().await.unwrap();
    hnsw_tbl
        .create_index(
            &["vector"],
            crate::index::Index::IvfHnswSq(
                crate::index::vector::IvfHnswSqIndexBuilder::default().num_partitions(4),
            ),
        )
        .execute()
        .await
        .unwrap();
    let err = hnsw_tbl
        .query()
        .nearest_to(qv.as_slice())
        .unwrap()
        .paginate(5)
        .execute_page()
        .await
        .unwrap_err();
    assert!(
        matches!(
            err.pagination_error(),
            Some(PaginationError::Unsupported { .. })
        ),
        "expected Unsupported for IVF_HNSW_SQ, got {err:?}"
    );
}

#[tokio::test]
async fn test_vector_pagination_legacy_v1_ivf_pq_and_selection_order() {
    use lance::index::DatasetIndexExt;
    use lance::index::vector::VectorIndexParams;
    use lance_index::IndexType;
    use lance_linalg::distance::MetricType;

    let tmp = tempdir().unwrap();
    let db = connect(tmp.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let ids: Vec<i32> = (0..300).collect();
    let batch = make_highdim_vector_batch(&ids, 8);
    let qv = vec![0.1_f32; 8];

    // 1. Searchable legacy v1 IVF_PQ rejects before scoring with PaginationError::Unsupported,
    //    while bypass_vector_index() (`use_index = false`) executes flat KNN pagination cleanly.
    let tbl = db
        .create_table("legacy_pq", batch.clone())
        .execute()
        .await
        .unwrap();
    let ds_wrapper = tbl.dataset().expect("native dataset");
    let mut ds = (*ds_wrapper.get().await.unwrap()).clone();
    let mut params = VectorIndexParams::ivf_pq(2, 8, 2, MetricType::L2, 10);
    params.version(lance::index::vector::IndexFileVersion::Legacy);
    ds.create_index(&["vector"], IndexType::Vector, None, &params, true)
        .await
        .unwrap();
    let reopened = db.open_table("legacy_pq").execute().await.unwrap();

    let err = reopened
        .query()
        .nearest_to(qv.as_slice())
        .unwrap()
        .paginate(5)
        .execute_page()
        .await
        .unwrap_err();
    assert!(
        matches!(
            err.pagination_error(),
            Some(PaginationError::Unsupported { .. })
        ),
        "expected PaginationError::Unsupported for legacy v1 IVF_PQ, got {err:?}"
    );

    let bypassed = reopened
        .query()
        .nearest_to(qv.as_slice())
        .unwrap()
        .bypass_vector_index()
        .paginate(5)
        .execute_page()
        .await
        .unwrap();
    assert_eq!(bypassed.num_rows(), 5);

    // 2. Multiple indices where the first matching index is definition-only (0 indexed rows)
    //    and a second index on the same column is searchable legacy v1 IVF_PQ:
    //    must preserve Lance's first-matching-index selection and fall back to flat KNN.
    let empty_batch = make_highdim_vector_batch(&[], 8);
    let multi_tbl = db
        .create_table("multi_legacy_pq", empty_batch)
        .execute()
        .await
        .unwrap();
    // Create definition-only first index (`idx_a_def_only`) on empty table.
    let ds_wrap2 = multi_tbl.dataset().expect("native dataset");
    let mut ds2 = (*ds_wrap2.get().await.unwrap()).clone();
    let def_params = VectorIndexParams::ivf_pq(2, 8, 2, MetricType::L2, 10);
    ds2.create_index(
        &["vector"],
        IndexType::Vector,
        Some("idx_a_def_only".to_string()),
        &def_params,
        false,
    )
    .await
    .unwrap();
    // Append rows and build a second searchable legacy v1 IVF_PQ index (`idx_b_legacy`).
    let multi_tbl = db.open_table("multi_legacy_pq").execute().await.unwrap();
    multi_tbl.add(batch).execute().await.unwrap();
    let ds_wrap3 = multi_tbl.dataset().expect("native dataset");
    let mut ds3 = (*ds_wrap3.get().await.unwrap()).clone();
    let mut legacy_params = VectorIndexParams::ivf_pq(2, 8, 2, MetricType::L2, 10);
    legacy_params.version(lance::index::vector::IndexFileVersion::Legacy);
    ds3.create_index(
        &["vector"],
        IndexType::Vector,
        Some("idx_b_legacy".to_string()),
        &legacy_params,
        false,
    )
    .await
    .unwrap();
    let multi_reopened = db.open_table("multi_legacy_pq").execute().await.unwrap();
    let fallback_page = multi_reopened
        .query()
        .nearest_to(qv.as_slice())
        .unwrap()
        .paginate(5)
        .execute_page()
        .await
        .unwrap();
    assert_eq!(fallback_page.num_rows(), 5);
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
