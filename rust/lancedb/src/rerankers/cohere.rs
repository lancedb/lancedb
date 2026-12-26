// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{collections::HashSet, io::Read, sync::Arc, time::Duration};

use arrow::compute::{filter_record_batch, take};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float32Array, LargeStringArray, RecordBatch, StringArray,
    StringViewArray, UInt32Array,
};
use arrow_schema::{DataType, Schema, SchemaRef};
use async_trait::async_trait;
use lance_index::{scalar::inverted::SCORE_COL, vector::DIST_COL};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::rerankers::linear_combination::ReturnScore;
use crate::rerankers::{RELEVANCE_SCORE, Reranker, relevance_score_field};

pub const DEFAULT_MODEL_NAME: &str = "rerank-english-v3.0";
pub const DEFAULT_COLUMN: &str = "text";
pub const DEFAULT_BASE_URL: &str = "https://api.cohere.com/v1/rerank";
pub const MAX_ERROR_BODY_BYTES: u64 = 64 * 1024;

/// Reranks search results using the Cohere Rerank API.
///
/// Rows whose text `column` is null are omitted from the reranked results.
/// Empty inputs (after null filtering) return an empty batch with the expected
/// output schema without making an API request.
///
/// # Example
///
/// ```rust
/// use std::sync::Arc;
///
/// use arrow_array::RecordBatch;
/// use futures::TryStreamExt;
/// use lance_index::scalar::FullTextSearchQuery;
/// use lancedb::query::{ExecutableQuery, QueryBase};
/// use lancedb::rerankers::cohere::CohereReranker;
///
/// async fn rerank(table: &lancedb::Table, vector: &[f32]) -> lancedb::Result<Vec<RecordBatch>> {
///     let reranker = CohereReranker::default()
///         .with_column("text")
///         .with_top_n(10)?;
///     table
///         .query()
///         .nearest_to(vector)?
///         .full_text_search(FullTextSearchQuery::new("puppy".into()))
///         .rerank(Arc::new(reranker))
///         .limit(10)
///         .execute()
///         .await?
///         .try_collect()
///         .await
/// }
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct CohereReranker {
    model_name: String,
    column: String,
    top_n: Option<usize>,
    return_score: ReturnScore,
    api_key: Option<String>,
    base_url: String,
}

impl std::fmt::Debug for CohereReranker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CohereReranker")
            .field("model_name", &self.model_name)
            .field("column", &self.column)
            .field("top_n", &self.top_n)
            .field("return_score", &self.return_score)
            .field("api_key", &self.api_key.as_ref().map(|_| "<redacted>"))
            .field("base_url", &self.base_url)
            .finish()
    }
}

impl Default for CohereReranker {
    fn default() -> Self {
        Self {
            model_name: DEFAULT_MODEL_NAME.to_string(),
            column: DEFAULT_COLUMN.to_string(),
            top_n: None,
            return_score: ReturnScore::Relevance,
            api_key: None,
            base_url: DEFAULT_BASE_URL.to_string(),
        }
    }
}

impl CohereReranker {
    /// Create a new [`CohereReranker`] with default settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the Cohere rerank model name (default `rerank-english-v3.0`).
    pub fn with_model_name(mut self, model_name: impl Into<String>) -> Self {
        self.model_name = model_name.into();
        self
    }

    /// Set the text column name passed to the rerank API (default `text`).
    pub fn with_column(mut self, column: impl Into<String>) -> Self {
        self.column = column.into();
        self
    }

    /// Set the maximum number of reranked results to return.
    pub fn with_top_n(mut self, top_n: usize) -> Result<Self> {
        if top_n == 0 {
            return Err(Error::InvalidInput {
                message: "top_n must be a positive integer".to_string(),
            });
        }
        self.top_n = Some(top_n);
        Ok(self)
    }

    /// Set which score columns are included in the output.
    pub fn with_return_score(mut self, return_score: ReturnScore) -> Self {
        self.return_score = return_score;
        self
    }

    /// Set the Cohere API key (falls back to `COHERE_API_KEY` if unset).
    pub fn with_api_key(mut self, api_key: impl Into<String>) -> Self {
        self.api_key = Some(api_key.into());
        self
    }

    /// Override the Cohere rerank endpoint URL (default `https://api.cohere.com/v1/rerank`).
    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into();
        self
    }

    /// Configured model name.
    pub fn model_name(&self) -> &str {
        &self.model_name
    }

    /// Configured document column name.
    pub fn column(&self) -> &str {
        &self.column
    }

    /// Configured `top_n` limit, if any.
    pub fn top_n(&self) -> Option<usize> {
        self.top_n
    }

    /// Configured score column behavior.
    pub fn return_score(&self) -> ReturnScore {
        self.return_score
    }

    fn resolve_api_key(&self) -> Result<String> {
        if let Some(key) = &self.api_key {
            let trimmed = key.trim();
            if !trimmed.is_empty() {
                return Ok(trimmed.to_string());
            }
        }
        if let Ok(env_key) = std::env::var("COHERE_API_KEY") {
            let trimmed = env_key.trim();
            if !trimmed.is_empty() {
                return Ok(trimmed.to_string());
            }
        }
        Err(Error::InvalidInput {
            message: "COHERE_API_KEY not set. Either set it in your environment or pass it via `CohereReranker::with_api_key`.".to_string(),
        })
    }

    fn build_output_schema(&self, input: &Schema, drop_cols: &[&str]) -> SchemaRef {
        let mut fields = Vec::with_capacity(input.fields().len() + 1);
        for field in input.fields() {
            if matches!(self.return_score, ReturnScore::Relevance)
                && drop_cols.contains(&field.name().as_str())
            {
                continue;
            }
            fields.push(field.as_ref().clone());
        }
        fields.push(relevance_score_field());
        Arc::new(Schema::new_with_metadata(fields, input.metadata().clone()))
    }

    fn mode_output_schema(&self, input: &Schema, drop_cols: &[&str]) -> Option<SchemaRef> {
        matches!(self.return_score, ReturnScore::Relevance)
            .then(|| self.build_output_schema(input, drop_cols))
    }

    async fn rerank_batch(
        &self,
        query: &str,
        batch: RecordBatch,
        drop_cols: &[&str],
    ) -> Result<RecordBatch> {
        if batch.schema().column_with_name(RELEVANCE_SCORE).is_some() {
            return Err(Error::InvalidInput {
                message: format!("input already contains {RELEVANCE_SCORE}"),
            });
        }

        let text_col = batch
            .column_by_name(&self.column)
            .ok_or_else(|| Error::InvalidInput {
                message: format!("column '{}' not found in rerank input", self.column),
            })?;

        // Validate column data type up front, even on empty batches.
        validate_string_column(text_col.as_ref(), &self.column)?;

        let batch = if batch.num_rows() > 0 && text_col.null_count() > 0 {
            let mask: BooleanArray = (0..batch.num_rows())
                .map(|i| Some(!text_col.is_null(i)))
                .collect();
            filter_record_batch(&batch, &mask)?
        } else {
            batch
        };

        let output_schema = self.build_output_schema(&batch.schema(), drop_cols);
        if batch.num_rows() == 0 {
            return Ok(RecordBatch::new_empty(output_schema));
        }

        let documents = extract_documents(
            batch
                .column_by_name(&self.column)
                .expect("validated column still exists")
                .as_ref(),
            &self.column,
        )?;

        let api_key = self.resolve_api_key()?;
        let base_url = self.base_url.trim().to_string();
        if base_url.is_empty() {
            return Err(Error::InvalidInput {
                message: "base_url must not be empty".to_string(),
            });
        }
        let model_name = self.model_name.clone();
        let query_owned = query.to_string();
        let top_n = self.top_n;

        let response = tokio::task::spawn_blocking(move || {
            call_cohere_rerank(
                &base_url,
                &api_key,
                &model_name,
                &query_owned,
                &documents,
                top_n,
            )
        })
        .await
        .map_err(|err| Error::Runtime {
            message: format!("Cohere rerank task failed: {err}"),
        })??;

        if response.results.is_empty() {
            return Ok(RecordBatch::new_empty(output_schema));
        }

        let num_rows = batch.num_rows();
        let mut seen = HashSet::with_capacity(response.results.len());
        let mut scored_rows: Vec<(usize, f32, usize)> = Vec::with_capacity(response.results.len());

        for (pos, entry) in response.results.into_iter().enumerate() {
            if entry.index >= num_rows {
                return Err(Error::Runtime {
                    message: format!(
                        "Cohere rerank returned out-of-range document index {} for {} documents",
                        entry.index, num_rows
                    ),
                });
            }
            if !seen.insert(entry.index) {
                return Err(Error::Runtime {
                    message: format!(
                        "Cohere rerank returned duplicate document index {}",
                        entry.index
                    ),
                });
            }
            let score_f32 = entry.relevance_score as f32;
            if !entry.relevance_score.is_finite() || !score_f32.is_finite() {
                return Err(Error::Runtime {
                    message: "Cohere relevance_score must be a finite float32".to_string(),
                });
            }
            scored_rows.push((entry.index, score_f32, pos));
        }

        scored_rows.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.2.cmp(&b.2)));

        let take_indices =
            UInt32Array::from_iter_values(scored_rows.iter().map(|&(idx, _, _)| idx as u32));
        let relevance_scores: ArrayRef = Arc::new(Float32Array::from_iter_values(
            scored_rows.iter().map(|&(_, score, _)| score),
        ));

        let mut columns = Vec::with_capacity(output_schema.fields().len());
        for (field, col) in batch.schema().fields().iter().zip(batch.columns().iter()) {
            if matches!(self.return_score, ReturnScore::Relevance)
                && drop_cols.contains(&field.name().as_str())
            {
                continue;
            }
            columns.push(take(col.as_ref(), &take_indices, None)?);
        }
        columns.push(relevance_scores);

        Ok(RecordBatch::try_new(output_schema, columns)?)
    }
}

#[derive(Serialize)]
pub struct CohereRerankRequest<'a> {
    model: &'a str,
    query: &'a str,
    documents: &'a [String],
    #[serde(skip_serializing_if = "Option::is_none")]
    top_n: Option<usize>,
}

#[derive(Deserialize)]
pub struct CohereRerankResponse {
    results: Vec<CohereRerankResult>,
}

#[derive(Deserialize)]
pub struct CohereRerankResult {
    index: usize,
    relevance_score: f64,
}

pub fn is_loopback_endpoint(endpoint: &str) -> bool {
    let Ok(parsed) = url::Url::parse(endpoint) else {
        return false;
    };
    match parsed.host() {
        Some(url::Host::Domain(host)) => {
            host.eq_ignore_ascii_case("localhost") || host.eq_ignore_ascii_case("ip6-localhost")
        }
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

pub fn call_cohere_rerank(
    endpoint: &str,
    api_key: &str,
    model: &str,
    query: &str,
    documents: &[String],
    top_n: Option<usize>,
) -> Result<CohereRerankResponse> {
    let agent = ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_secs(30))
        .timeout_read(Duration::from_secs(60))
        .try_proxy_from_env(!is_loopback_endpoint(endpoint))
        .build();

    let payload = CohereRerankRequest {
        model,
        query,
        documents,
        top_n,
    };

    let body = serde_json::to_string(&payload).map_err(|err| Error::Runtime {
        message: format!("failed to serialize Cohere rerank request: {err}"),
    })?;

    let response = agent
        .post(endpoint)
        .set("Authorization", &format!("Bearer {api_key}"))
        .set("Accept", "application/json")
        .set("Content-Type", "application/json")
        .send_string(&body);

    let resp = match response {
        Ok(resp) => resp,
        Err(ureq::Error::Status(status, resp)) => {
            let mut body = String::new();
            let _ = resp
                .into_reader()
                .take(MAX_ERROR_BODY_BYTES)
                .read_to_string(&mut body);
            return Err(Error::Runtime {
                message: format!("Cohere rerank API returned HTTP {status}: {body}"),
            });
        }
        Err(ureq::Error::Transport(err)) => {
            return Err(Error::Runtime {
                message: format!("Cohere rerank HTTP request failed: {err}"),
            });
        }
    };

    let body = resp.into_string().map_err(|err| Error::Runtime {
        message: format!("failed to read Cohere rerank response: {err}"),
    })?;
    serde_json::from_str::<CohereRerankResponse>(&body).map_err(|err| Error::Runtime {
        message: format!("failed to parse Cohere rerank response: {err}"),
    })
}

pub fn validate_string_column(array: &dyn Array, column_name: &str) -> Result<()> {
    match array.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(()),
        other => Err(Error::InvalidInput {
            message: format!(
                "CohereReranker column '{column_name}' must be Utf8, LargeUtf8, or Utf8View, got {other}"
            ),
        }),
    }
}

pub fn extract_documents(array: &dyn Array, column_name: &str) -> Result<Vec<String>> {
    match array.data_type() {
        DataType::Utf8 => {
            let arr = array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| Error::Runtime {
                    message: format!("expected StringArray for column '{column_name}'"),
                })?;
            Ok((0..arr.len()).map(|i| arr.value(i).to_string()).collect())
        }
        DataType::LargeUtf8 => {
            let arr = array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| Error::Runtime {
                    message: format!("expected LargeStringArray for column '{column_name}'"),
                })?;
            Ok((0..arr.len()).map(|i| arr.value(i).to_string()).collect())
        }
        DataType::Utf8View => {
            let arr = array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(|| Error::Runtime {
                    message: format!("expected StringViewArray for column '{column_name}'"),
                })?;
            Ok((0..arr.len()).map(|i| arr.value(i).to_string()).collect())
        }
        other => Err(Error::InvalidInput {
            message: format!(
                "CohereReranker column '{column_name}' must be Utf8, LargeUtf8, or Utf8View, got {other}"
            ),
        }),
    }
}

#[async_trait]
impl Reranker for CohereReranker {
    /// Drops both `_distance` and `_score` in [`ReturnScore::Relevance`] because
    /// this method has no search mode; prefer [`Reranker::vector_output_schema`]
    /// or [`Reranker::fts_output_schema`] for single-mode queries.
    async fn output_schema(&self, input: &SchemaRef) -> Result<Option<SchemaRef>> {
        Ok(self.mode_output_schema(input, &[DIST_COL, SCORE_COL]))
    }

    async fn vector_output_schema(&self, input: &SchemaRef) -> Result<Option<SchemaRef>> {
        Ok(self.mode_output_schema(input, &[DIST_COL]))
    }

    async fn fts_output_schema(&self, input: &SchemaRef) -> Result<Option<SchemaRef>> {
        Ok(self.mode_output_schema(input, &[SCORE_COL]))
    }

    fn restore_original_scores(&self) -> bool {
        true
    }

    async fn rerank_vector(&self, query: &str, vector_results: RecordBatch) -> Result<RecordBatch> {
        self.rerank_batch(query, vector_results, &[DIST_COL]).await
    }

    async fn rerank_fts(&self, query: &str, fts_results: RecordBatch) -> Result<RecordBatch> {
        self.rerank_batch(query, fts_results, &[SCORE_COL]).await
    }

    async fn rerank_hybrid(
        &self,
        query: &str,
        vector_results: RecordBatch,
        fts_results: RecordBatch,
    ) -> Result<RecordBatch> {
        if vector_results
            .schema()
            .column_with_name(RELEVANCE_SCORE)
            .is_some()
            || fts_results
                .schema()
                .column_with_name(RELEVANCE_SCORE)
                .is_some()
        {
            return Err(Error::InvalidInput {
                message: format!("input already contains {RELEVANCE_SCORE}"),
            });
        }

        let merged = self.merge_results(vector_results, fts_results)?;
        self.rerank_batch(query, merged, &[DIST_COL, SCORE_COL])
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int32Array, UInt64Array};
    use arrow_schema::Field;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;

    struct MockHttpServer {
        url: String,
        handle: Option<std::thread::JoinHandle<Vec<(String, serde_json::Value)>>>,
    }

    impl MockHttpServer {
        fn spawn(responses: Vec<(u16, String)>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let handle = std::thread::spawn(move || {
                let mut requests = Vec::with_capacity(responses.len());
                for (status, body) in responses {
                    let (mut stream, _) = listener.accept().unwrap();
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    let mut auth_header = String::new();
                    let mut content_len = 0usize;
                    let mut line = String::new();
                    // request line
                    reader.read_line(&mut line).unwrap();
                    loop {
                        line.clear();
                        reader.read_line(&mut line).unwrap();
                        if line == "\r\n" || line == "\n" || line.is_empty() {
                            break;
                        }
                        if let Some((name, val)) = line.split_once(':') {
                            if name.eq_ignore_ascii_case("authorization") {
                                auth_header = val.trim().to_string();
                            } else if name.eq_ignore_ascii_case("content-length") {
                                content_len = val.trim().parse().unwrap();
                            }
                        }
                    }
                    let mut req_bytes = vec![0u8; content_len];
                    reader.read_exact(&mut req_bytes).unwrap();
                    let json: serde_json::Value = serde_json::from_slice(&req_bytes).unwrap();
                    requests.push((auth_header, json));

                    let status_text = if status == 200 { "OK" } else { "Bad Request" };
                    let http_resp = format!(
                        "HTTP/1.1 {status} {status_text}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    stream.write_all(http_resp.as_bytes()).unwrap();
                    stream.flush().unwrap();
                }
                requests
            });
            Self {
                url: format!("http://{addr}/v1/rerank"),
                handle: Some(handle),
            }
        }

        fn finish(mut self) -> Vec<(String, serde_json::Value)> {
            self.handle.take().unwrap().join().unwrap()
        }
    }

    type TestRow<'a> = (u64, Option<&'a str>, Option<f32>, Option<f32>);

    fn make_batch(rows: Vec<TestRow<'_>>) -> RecordBatch {
        let mut fields = vec![
            Field::new("_rowid", DataType::UInt64, false),
            Field::new("text", DataType::Utf8, true),
        ];
        let mut include_dist = false;
        let mut include_score = false;
        for (_, _, d, s) in &rows {
            include_dist |= d.is_some();
            include_score |= s.is_some();
        }
        let row_ids = UInt64Array::from_iter_values(rows.iter().map(|r| r.0));
        let texts = StringArray::from(rows.iter().map(|r| r.1).collect::<Vec<_>>());
        let mut cols: Vec<ArrayRef> = vec![Arc::new(row_ids), Arc::new(texts)];
        if include_dist {
            fields.push(Field::new(DIST_COL, DataType::Float32, true));
            cols.push(Arc::new(Float32Array::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )));
        }
        if include_score {
            fields.push(Field::new(SCORE_COL, DataType::Float32, true));
            cols.push(Arc::new(Float32Array::from(
                rows.iter().map(|r| r.3).collect::<Vec<_>>(),
            )));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap()
    }

    #[test]
    fn test_cohere_reranker_builder_and_debug_redacts_key() {
        let err = CohereReranker::new().with_top_n(0).unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }));

        let reranker = CohereReranker::new()
            .with_model_name("rerank-multilingual-v3.0")
            .with_column("body")
            .with_top_n(5)
            .unwrap()
            .with_return_score(ReturnScore::All)
            .with_api_key("super-secret-cohere-key");
        let debug = format!("{reranker:?}");
        assert!(!debug.contains("super-secret-cohere-key"));
        assert!(debug.contains("<redacted>"));
        assert_eq!(reranker.model_name(), "rerank-multilingual-v3.0");
        assert_eq!(reranker.column(), "body");
        assert_eq!(reranker.top_n(), Some(5));
        assert_eq!(reranker.return_score(), ReturnScore::All);
    }

    #[tokio::test]
    async fn test_cohere_reranker_hybrid_filters_nulls_sorts_and_respects_return_score() {
        let server = MockHttpServer::spawn(vec![
            (
                200,
                serde_json::json!({
                    "results": [
                        { "index": 1, "relevance_score": 0.95 },
                        { "index": 0, "relevance_score": 0.42 }
                    ]
                })
                .to_string(),
            ),
            (
                200,
                serde_json::json!({
                    "results": [
                        { "index": 1, "relevance_score": 0.80 },
                        { "index": 0, "relevance_score": 0.90 }
                    ]
                })
                .to_string(),
            ),
        ]);

        let vec_batch = make_batch(vec![
            (10, Some("first doc"), Some(0.1), None),
            (20, None, Some(0.2), None),
        ]);
        let fts_batch = make_batch(vec![(30, Some("second doc"), None, Some(5.0))]);

        let reranker = CohereReranker::new()
            .with_api_key("test-key")
            .with_base_url(&server.url)
            .with_top_n(2)
            .unwrap();

        let out = reranker
            .rerank_hybrid("search query", vec_batch.clone(), fts_batch.clone())
            .await
            .unwrap();
        // ReturnScore::Relevance drops _distance and _score
        assert!(out.schema().column_with_name(DIST_COL).is_none());
        assert!(out.schema().column_with_name(SCORE_COL).is_none());
        assert_eq!(out.num_rows(), 2);
        let row_ids = out
            .column_by_name("_rowid")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(row_ids.values(), &[30, 10]);
        let scores = out
            .column_by_name(RELEVANCE_SCORE)
            .unwrap()
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert!((scores.value(0) - 0.95).abs() < 1e-6);
        assert!((scores.value(1) - 0.42).abs() < 1e-6);

        // ReturnScore::All preserves _distance and _score
        let reranker_all = reranker.with_return_score(ReturnScore::All);
        let out_all = reranker_all
            .rerank_hybrid("search query", vec_batch, fts_batch)
            .await
            .unwrap();
        assert!(out_all.schema().column_with_name(DIST_COL).is_some());
        assert!(out_all.schema().column_with_name(SCORE_COL).is_some());
        let row_ids_all = out_all
            .column_by_name("_rowid")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(row_ids_all.values(), &[10, 30]);

        let requests = server.finish();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].0, "Bearer test-key");
        assert_eq!(requests[0].1["model"], "rerank-english-v3.0");
        assert_eq!(requests[0].1["query"], "search query");
        assert_eq!(
            requests[0].1["documents"],
            serde_json::json!(["first doc", "second doc"])
        );
        assert_eq!(requests[0].1["top_n"], 2);
    }

    #[tokio::test]
    async fn test_cohere_reranker_empty_and_validation_errors() {
        let empty = make_batch(vec![(1, None, Some(0.1), None)]);
        // Should succeed without API key when all text rows are null (no HTTP call).
        let reranker = CohereReranker::new().with_base_url("http://127.0.0.1:9/unused");
        let out = reranker.rerank_vector("q", empty).await.unwrap();
        assert_eq!(out.num_rows(), 0);
        assert!(out.schema().column_with_name(RELEVANCE_SCORE).is_some());
        assert!(out.schema().column_with_name(DIST_COL).is_none());

        // Non-string column fails cleanly
        let bad_col_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "text",
                DataType::Int32,
                false,
            )])),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();
        assert!(matches!(
            reranker.rerank_fts("q", bad_col_batch).await,
            Err(Error::InvalidInput { .. })
        ));

        // Duplicate/out-of-range index and HTTP errors rejected
        let server = MockHttpServer::spawn(vec![
            (
                200,
                serde_json::json!({
                    "results": [
                        { "index": 0, "relevance_score": 0.5 },
                        { "index": 0, "relevance_score": 0.4 }
                    ]
                })
                .to_string(),
            ),
            (
                200,
                serde_json::json!({
                    "results": [
                        { "index": 5, "relevance_score": 0.5 }
                    ]
                })
                .to_string(),
            ),
            (401, r#"{"message":"invalid api token"}"#.to_string()),
        ]);

        let batch = make_batch(vec![(1, Some("hello"), None, None)]);
        let client = CohereReranker::new()
            .with_api_key("test-key")
            .with_base_url(&server.url);
        assert!(matches!(
            client.rerank_fts("q", batch.clone()).await,
            Err(Error::Runtime { .. })
        ));
        assert!(matches!(
            client.rerank_fts("q", batch.clone()).await,
            Err(Error::Runtime { .. })
        ));
        let err = client.rerank_fts("q", batch).await.unwrap_err();
        assert!(err.to_string().contains("401"));
        let _ = server.finish();
    }
}
