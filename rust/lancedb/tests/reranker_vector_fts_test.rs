// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::buffer::OffsetBuffer;
use arrow::compute::concat_batches;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Int32Type};
use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, Int32Array, ListArray, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use futures::TryStreamExt;
use lance::dataset::ROW_ID;
use lance_arrow::RecordBatchExt;
use lance_index::scalar::FullTextSearchQuery;
use lancedb::arrow::SendableRecordBatchStream;
use lancedb::index::Index;
use lancedb::query::{ExecutableQuery, QueryBase, QueryExecutionOptions, Select};
use lancedb::rerankers::{Reranker, cohere::CohereReranker, rrf::RRFReranker};
use lancedb::{DistanceType, Error, Result, Table, connect};
use tempfile::TempDir;

const SCORE: &str = "_relevance_score";
const SEARCH_VECTOR: &[f32] = &[1.0, 0.0];

fn search_batch(start: i32, text: Vec<&str>, vectors: Vec<[f32; 2]>) -> RecordBatch {
    let vector = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
        vectors.into_iter().map(|v| Some(v.map(Some))),
        2,
    );
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("text", DataType::Utf8, false),
            Field::new("vector", vector.data_type().clone(), false),
        ])),
        vec![
            Arc::new(Int32Array::from_iter_values(
                start..start + text.len() as i32,
            )),
            Arc::new(StringArray::from(text)),
            Arc::new(vector),
        ],
    )
    .unwrap()
}

async fn search_table() -> (TempDir, Table) {
    let directory = tempfile::tempdir().unwrap();
    let db = connect(directory.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let table = db
        .create_table(
            "search",
            search_batch(1, vec!["dog dog", "cat"], vec![[1.0, 0.0], [2.0, 0.0]]),
        )
        .execute()
        .await
        .unwrap();
    table
        .add(search_batch(3, vec!["dog in a garden"], vec![[3.0, 0.0]]))
        .execute()
        .await
        .unwrap();
    table
        .create_index(&["text"], Index::FTS(Default::default()))
        .execute()
        .await
        .unwrap();
    (directory, table)
}

#[tokio::test]
async fn vector_rrf_matches_output_schema_and_keeps_rank_order() {
    let (_directory, table) = search_table().await;
    let query = table
        .vector_search(SEARCH_VECTOR)
        .unwrap()
        .select(Select::columns(&["id"]))
        .limit(2)
        .rerank(Arc::new(RRFReranker::default()));
    let schema = query.output_schema().await.unwrap();
    assert_eq!(
        schema.field_with_name(SCORE).unwrap().data_type(),
        &DataType::Float32
    );
    assert!(schema.column_with_name(ROW_ID).is_none());

    let mut options = QueryExecutionOptions::default();
    options.max_batch_length = 1;
    let results = query.execute_with_options(options).await.unwrap();
    assert_eq!(results.schema(), schema);
    let batches = results.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(batches.len(), 2);
    for (batch, (id, score)) in batches.iter().zip([(1, 1.0 / 61.0), (2, 1.0 / 62.0)]) {
        assert_eq!(batch.schema(), schema);
        assert_eq!(
            batch["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[id]
        );
        assert_eq!(
            batch[SCORE].as_primitive::<Float32Type>().values().as_ref(),
            &[score]
        );
    }
}

#[tokio::test]
async fn relaxed_fts_delivery_preserves_rrf_relevance_per_hit() {
    let (_directory, table) = search_table().await;
    let query = table
        .query()
        .full_text_search(FullTextSearchQuery::new("dog garden".into()))
        .select(Select::columns(&["id"]))
        .limit(2)
        .rerank(Arc::new(RRFReranker::default()));

    for ordered in [true, false] {
        let batches = query
            .clone()
            .ordered_results(ordered)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let mut hits = Vec::new();
        for batch in batches {
            let ids = batch["id"].as_primitive::<Int32Type>().values();
            let scores = batch[SCORE].as_primitive::<Float32Type>().values();
            hits.extend(ids.iter().copied().zip(scores.iter().copied()));
        }
        hits.sort_by_key(|&(id, _)| id);
        assert_eq!(hits, [(1, 1.0 / 62.0), (3, 1.0 / 61.0)]);
    }
}

#[tokio::test]
async fn fts_rrf_preserves_selected_row_ids_and_empty_schema() {
    let (_directory, table) = search_table().await;
    let reranker = Arc::new(RRFReranker::default());
    for (term, expected_ids, expected_scores) in [
        ("dog", &[1, 3][..], &[1.0 / 61.0, 1.0 / 62.0][..]),
        ("absent", &[][..], &[][..]),
    ] {
        let query = table
            .query()
            .full_text_search(FullTextSearchQuery::new(term.into()))
            .select(Select::columns(&["id"]))
            .with_row_id()
            .rerank(reranker.clone());
        let schema = query.output_schema().await.unwrap();
        assert!(schema.column_with_name(ROW_ID).is_some());
        let mut results = query.execute().await.unwrap();
        assert_eq!(results.schema(), schema);
        let batch = results.try_next().await.unwrap().unwrap();
        assert_eq!(batch.schema(), schema);
        assert_eq!(
            batch["id"].as_primitive::<Int32Type>().values().as_ref(),
            expected_ids
        );
        assert_eq!(
            batch[SCORE].as_primitive::<Float32Type>().values().as_ref(),
            expected_scores
        );
        assert!(results.try_next().await.unwrap().is_none());
    }
}

#[derive(Debug, Default)]
struct TrackingReranker {
    calls: Mutex<Vec<(&'static str, String)>>,
    pause_vector: bool,
}

#[async_trait]
impl Reranker for TrackingReranker {
    async fn rerank_vector(&self, query: &str, results: RecordBatch) -> Result<RecordBatch> {
        self.calls.lock().unwrap().push(("vector", query.into()));
        if self.pause_vector {
            // Pause after the candidates are ready, then let time advance inside the callback.
            tokio::time::pause();
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
        RRFReranker::default().rerank_vector(query, results).await
    }

    async fn rerank_fts(&self, query: &str, results: RecordBatch) -> Result<RecordBatch> {
        self.calls.lock().unwrap().push(("fts", query.into()));
        RRFReranker::default().rerank_fts(query, results).await
    }

    async fn rerank_hybrid(
        &self,
        query: &str,
        vector: RecordBatch,
        fts: RecordBatch,
    ) -> Result<RecordBatch> {
        self.calls.lock().unwrap().push(("hybrid", query.into()));
        RRFReranker::default()
            .rerank_hybrid(query, vector, fts)
            .await
    }
}

#[tokio::test]
async fn search_dispatches_only_the_matching_reranker_callback() {
    let (_directory, table) = search_table().await;
    let reranker = Arc::new(TrackingReranker::default());
    let fts = table
        .query()
        .full_text_search(FullTextSearchQuery::new("dog".into()));
    let vector = table
        .vector_search(SEARCH_VECTOR)
        .unwrap()
        .rerank(reranker.clone());
    vector.output_schema().await.unwrap();
    assert!(reranker.calls.lock().unwrap().is_empty());
    vector.execute().await.unwrap();
    fts.clone()
        .rerank(reranker.clone())
        .execute()
        .await
        .unwrap();
    fts.nearest_to(SEARCH_VECTOR)
        .unwrap()
        .rerank(reranker.clone())
        .execute()
        .await
        .unwrap();
    assert_eq!(
        *reranker.calls.lock().unwrap(),
        [
            ("vector", String::new()),
            ("fts", "dog".into()),
            ("hybrid", "dog".into())
        ],
    );
}

#[tokio::test]
async fn vector_query_timeout_covers_the_reranker_callback() {
    let (_directory, table) = search_table().await;
    let reranker = Arc::new(TrackingReranker {
        pause_vector: true,
        ..Default::default()
    });
    let query = table
        .vector_search(SEARCH_VECTOR)
        .unwrap()
        .rerank(reranker.clone());
    let mut options = QueryExecutionOptions::default();
    options.timeout = Some(Duration::from_secs(10));
    assert!(matches!(
        query.execute_with_options(options).await,
        Err(Error::Timeout { .. })
    ));
    assert_eq!(*reranker.calls.lock().unwrap(), [("vector", String::new())]);
}

#[tokio::test]
async fn vector_rerank_accepts_a_multivector_list_but_rejects_independent_queries() {
    let (_directory, table) = search_table().await;
    let reranker = Arc::new(RRFReranker::default());
    let batch_query = table
        .vector_search(SEARCH_VECTOR)
        .unwrap()
        .add_query_vector(&[0.0, 1.0])
        .unwrap()
        .rerank(reranker.clone());
    assert!(matches!(
        batch_query.output_schema().await,
        Err(Error::NotSupported { .. })
    ));
    assert!(matches!(
        batch_query.execute().await,
        Err(Error::NotSupported { .. })
    ));

    let db = connect("memory://").execute().await.unwrap();
    let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
        [Some([Some(1.0), Some(0.0)]), Some([Some(0.0), Some(1.0)])],
        2,
    );
    let column = ListArray::new(
        Arc::new(Field::new("item", vectors.data_type().clone(), true)),
        OffsetBuffer::new(vec![0, 2].into()),
        Arc::new(vectors),
        None,
    );
    let batch = RecordBatch::try_from_iter([
        ("vector", Arc::new(column) as ArrayRef),
        (
            "query_index",
            Arc::new(StringArray::from(vec!["user data"])) as ArrayRef,
        ),
    ])
    .unwrap();
    let table = db
        .create_table("multivector", batch)
        .execute()
        .await
        .unwrap();
    let query = table
        .vector_search(SEARCH_VECTOR)
        .unwrap()
        .add_query_vector(&[0.0, 1.0])
        .unwrap()
        .column("vector")
        .distance_type(DistanceType::Cosine)
        .select(Select::columns(&["query_index"]))
        .rerank(reranker);
    let schema = query.output_schema().await.unwrap();
    assert_eq!(
        schema.field_with_name("query_index").unwrap().data_type(),
        &DataType::Utf8
    );
    let mut results = query.execute().await.unwrap();
    assert_eq!(results.schema(), schema);
    let result = results.try_next().await.unwrap().unwrap();
    assert_eq!(
        result["query_index"].as_string::<i32>().value(0),
        "user data"
    );
    assert_eq!(
        result[SCORE]
            .as_primitive::<Float32Type>()
            .values()
            .as_ref(),
        &[1.0 / 61.0]
    );
}

/// Answers `count` rerank requests, ranking the second document first.
fn cohere_server(count: usize) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/v1/rerank", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming().take(count) {
            let mut stream = stream.unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line.trim().is_empty() {
                    break;
                }
                let line = line.to_ascii_lowercase();
                if let Some(value) = line.strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            reader.read_exact(&mut vec![0; length]).unwrap();
            let body = r#"{"results":[{"index":1,"relevance_score":0.9},{"index":0,"relevance_score":0.4}]}"#;
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });
    url
}

#[tokio::test]
async fn cohere_keeps_a_stored_column_named_like_the_other_search_score() {
    let stored = Arc::new(Int32Array::from(vec![95, 80])) as ArrayRef;
    let batch = |name: &str| {
        search_batch(
            1,
            vec!["dog dog", "dog in a garden"],
            vec![[1.0, 0.0], [2.0, 0.0]],
        )
        .try_with_column(Field::new(name, DataType::Int32, false), stored.clone())
        .unwrap()
    };
    let db = connect("memory://").execute().await.unwrap();
    let vector_table = db
        .create_table("vector", batch("_score"))
        .execute()
        .await
        .unwrap();
    let fts_table = db
        .create_table("fts", batch("_distance"))
        .execute()
        .await
        .unwrap();
    fts_table
        .create_index(&["text"], Index::FTS(Default::default()))
        .execute()
        .await
        .unwrap();
    // Only the two searches with rows reach the server.
    let reranker = Arc::new(
        CohereReranker::new()
            .with_api_key("test-key")
            .with_base_url(cohere_server(2)),
    );

    for (filter, expected) in [("id > 0", vec![80, 95]), ("id < 0", vec![])] {
        let vector = vector_table
            .vector_search(SEARCH_VECTOR)
            .unwrap()
            .only_if(filter)
            .rerank(reranker.clone());
        let schema = vector.output_schema().await.unwrap();
        let results = vector.execute().await.unwrap();
        check_stored_column(schema, results, "_score", "_distance", &expected).await;

        let fts = fts_table
            .query()
            .full_text_search(FullTextSearchQuery::new("dog".into()))
            .only_if(filter)
            .rerank(reranker.clone());
        let schema = fts.output_schema().await.unwrap();
        let results = fts.execute().await.unwrap();
        check_stored_column(schema, results, "_distance", "_score", &expected).await;
    }
}

async fn check_stored_column(
    schema: SchemaRef,
    results: SendableRecordBatchStream,
    stored: &str,
    generated: &str,
    expected: &[i32],
) {
    assert_eq!(results.schema(), schema);
    assert!(schema.column_with_name(generated).is_none());
    assert!(schema.column_with_name(SCORE).is_some());
    let batches = results.try_collect::<Vec<_>>().await.unwrap();
    let batch = concat_batches(&schema, &batches).unwrap();
    assert_eq!(
        batch[stored].as_primitive::<Int32Type>().values().as_ref(),
        expected
    );
}
