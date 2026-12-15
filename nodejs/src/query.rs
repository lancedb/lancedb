// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use crate::error::NapiErrorExt;
use crate::error::convert_error;
use crate::iterator::{NativeQueryResult, RecordBatchIterator};
use crate::rerankers::{
    RerankFtsCallbackArgs, RerankHybridCallbackArgs, RerankVectorCallbackArgs, Reranker,
};
use crate::util::{parse_distance_type, schema_to_buffer};
use arrow_array::{
    Array, Float16Array as ArrowFloat16Array, Float32Array as ArrowFloat32Array,
    Float64Array as ArrowFloat64Array, UInt8Array as ArrowUInt8Array,
};
use arrow_buffer::ScalarBuffer;
use half::f16;
use lancedb::ApproxMode;
use lancedb::index::scalar::{
    BooleanQuery, BoostQuery, FtsQuery, FullTextSearchQuery, MatchQuery, MultiMatchQuery, Occur,
    Operator, PhraseQuery,
};
use lancedb::query::AnalyzePlanDistributedMetrics;
use lancedb::query::ExecutableQuery;
use lancedb::query::HasQuery;
use lancedb::query::Query as LanceDbQuery;
use lancedb::query::QueryBase;
use lancedb::query::QueryExecutionOptions;
use lancedb::query::Select;
use lancedb::query::TakeQuery as LanceDbTakeQuery;
use lancedb::query::{ColumnOrdering as LanceDbColumnOrdering, VectorQuery as LanceDbVectorQuery};
use napi::bindgen_prelude::*;
use napi_derive::napi;

#[napi(object)]
pub struct ColumnOrdering {
    pub ascending: bool,
    pub nulls_first: bool,
    pub column_name: String,
}

impl From<ColumnOrdering> for LanceDbColumnOrdering {
    fn from(value: ColumnOrdering) -> Self {
        match (value.ascending, value.nulls_first) {
            (true, true) => Self::asc_nulls_first(value.column_name),
            (true, false) => Self::asc_nulls_last(value.column_name),
            (false, true) => Self::desc_nulls_first(value.column_name),
            (false, false) => Self::desc_nulls_last(value.column_name),
        }
    }
}

fn metadata_request(
    track: bool,
    cap: Option<BigInt>,
) -> napi::Result<lancedb::query::MetadataRequest> {
    use lancedb::query::{MetadataRequest, TrackTotalHits};
    let mode = if let Some(cap) = cap {
        let (negative, value, lossless) = cap.get_u64();
        let cap = std::num::NonZeroU64::new(value)
            .filter(|_| !negative && lossless)
            .ok_or_else(|| napi::Error::from_reason("trackTotalHits must be a positive u64"))?;
        TrackTotalHits::UpTo(cap)
    } else if track {
        TrackTotalHits::Exact
    } else {
        TrackTotalHits::Off
    };
    Ok(MetadataRequest::new().track_total_hits(mode))
}

fn analyze_plan_options(
    distributed_metrics: Option<String>,
) -> napi::Result<QueryExecutionOptions> {
    let analyze_plan_distributed_metrics =
        match distributed_metrics.as_deref().unwrap_or("aggregate") {
            "aggregate" => AnalyzePlanDistributedMetrics::Aggregate,
            "per_worker" => AnalyzePlanDistributedMetrics::PerWorker,
            "full" => AnalyzePlanDistributedMetrics::Full,
            mode => {
                return Err(napi::Error::from_reason(format!(
                    "Invalid distributedMetrics value '{}'. Expected one of: \
                 'aggregate', 'per_worker', 'full'",
                    mode
                )));
            }
        };

    let mut options = QueryExecutionOptions::default();
    options.analyze_plan_distributed_metrics = analyze_plan_distributed_metrics;
    Ok(options)
}

fn bytes_to_arrow_array(data: Uint8Array, dtype: String) -> napi::Result<Arc<dyn Array>> {
    bytes_slice_to_arrow_array(data.as_ref(), &dtype)
}

fn bytes_slice_to_arrow_array(bytes: &[u8], dtype: &str) -> napi::Result<Arc<dyn Array>> {
    let elem_size = match dtype {
        "float16" => 2,
        "float32" => 4,
        "float64" => 8,
        "uint8" => 1,
        _ => {
            return Err(napi::Error::from_reason(format!(
                "Unsupported vector dtype: {}. Expected one of: float16, float32, float64, uint8",
                dtype
            )));
        }
    };

    let num_bytes = bytes.len();
    if num_bytes == 0 {
        return Err(napi::Error::from_reason(
            "Query vector must not be empty".to_string(),
        ));
    }
    if !num_bytes.is_multiple_of(elem_size) {
        return Err(napi::Error::from_reason(format!(
            "Vector byte length {} is not a multiple of {} bytes for dtype '{}'",
            num_bytes, elem_size, dtype
        )));
    }

    // Copy into an Arrow-aligned buffer (64-byte aligned) rather than `Vec<u8>`
    // (1-byte aligned), so `ScalarBuffer::new` never panics on unaligned pointers.
    let buf = arrow_buffer::Buffer::from_slice_ref(bytes);
    let len = num_bytes / elem_size;
    match dtype {
        "float16" => {
            let scalar_buf = ScalarBuffer::<f16>::new(buf, 0, len);
            Ok(Arc::new(ArrowFloat16Array::new(scalar_buf, None)))
        }
        "float32" => {
            let scalar_buf = ScalarBuffer::<f32>::new(buf, 0, len);
            Ok(Arc::new(ArrowFloat32Array::new(scalar_buf, None)))
        }
        "float64" => {
            let scalar_buf = ScalarBuffer::<f64>::new(buf, 0, len);
            Ok(Arc::new(ArrowFloat64Array::new(scalar_buf, None)))
        }
        "uint8" => {
            let scalar_buf = ScalarBuffer::<u8>::new(buf, 0, len);
            Ok(Arc::new(ArrowUInt8Array::new(scalar_buf, None)))
        }
        _ => unreachable!(),
    }
}

#[napi]
pub struct Query {
    inner: LanceDbQuery,
}

#[napi]
impl Query {
    pub fn new(query: LanceDbQuery) -> Self {
        Self { inner: query }
    }

    // We cannot call this r#where because NAPI gets confused by the r#
    #[napi]
    pub fn only_if(&mut self, predicate: String) {
        self.inner = self.inner.clone().only_if(predicate);
    }

    #[napi]
    pub fn full_text_search(&mut self, query: Object) -> napi::Result<()> {
        let query = parse_fts_query(query)?;
        self.inner = self.inner.clone().full_text_search(query);
        Ok(())
    }

    #[napi]
    pub fn rerank(
        &mut self,
        rerank_hybrid: Function<RerankHybridCallbackArgs, Promise<Buffer>>,
        rerank_vector: Option<Function<RerankVectorCallbackArgs, Promise<Buffer>>>,
        output_schema: Option<Function<Buffer, Promise<Buffer>>>,
        rerank_fts: Option<Function<RerankFtsCallbackArgs, Promise<Buffer>>>,
    ) -> napi::Result<()> {
        if self.inner.current_request().full_text_search.is_none() {
            return Err(convert_error(&lancedb::Error::InvalidInput {
                message: "call fullTextSearch or nearestToText before rerank".to_string(),
            }));
        }
        let reranker = Reranker::new(rerank_hybrid, rerank_vector, output_schema, rerank_fts)?;
        self.inner = self.inner.clone().rerank(Arc::new(reranker));
        Ok(())
    }

    #[napi]
    pub fn select(&mut self, columns: Vec<(String, String)>) {
        self.inner = self.inner.clone().select(Select::dynamic(&columns));
    }

    #[napi]
    pub fn select_columns(&mut self, columns: Vec<String>) {
        self.inner = self.inner.clone().select(Select::columns(&columns));
    }

    #[napi]
    pub fn limit(&mut self, limit: u32) {
        self.inner = self.inner.clone().limit(limit as usize);
    }

    #[napi]
    pub fn offset(&mut self, offset: u32) {
        self.inner = self.inner.clone().offset(offset as usize);
    }

    #[napi]
    pub fn paginate(&mut self, page_size: u32) {
        self.inner = self.inner.clone().paginate(page_size as usize);
    }

    #[napi]
    pub fn page_token(&mut self, token: String) {
        self.inner = self.inner.clone().page_token(token);
    }

    #[napi]
    pub fn max_results(&mut self, max_results: u32) {
        self.inner = self.inner.clone().max_results(max_results as usize);
    }

    #[napi]
    pub fn nearest_to(&mut self, vector: Float32Array) -> Result<VectorQuery> {
        let inner = self
            .inner
            .clone()
            .nearest_to(vector.as_ref())
            .default_error()?;
        Ok(VectorQuery { inner })
    }

    #[napi(catch_unwind)]
    pub fn nearest_to_raw(&mut self, data: Uint8Array, dtype: String) -> Result<VectorQuery> {
        let array = bytes_to_arrow_array(data, dtype)?;
        let inner = self.inner.clone().nearest_to(array).default_error()?;
        Ok(VectorQuery { inner })
    }

    #[napi]
    pub fn fast_search(&mut self, enabled: Option<bool>) {
        self.inner
            .mut_query()
            .set_fast_search(enabled.unwrap_or(true));
    }

    #[napi]
    pub fn with_row_id(&mut self) {
        self.inner = self.inner.clone().with_row_id();
    }

    #[napi(js_name = "useRTE")]
    pub fn use_rte(&mut self, enable: bool) {
        self.inner = self.inner.clone().use_rte(enable);
    }

    #[napi]
    pub fn ordered_results(&mut self, ordered: bool) {
        self.inner = self.inner.clone().ordered_results(ordered);
    }

    #[napi]
    pub fn order_by(&mut self, ordering: Option<Vec<ColumnOrdering>>) -> napi::Result<()> {
        let ordering = ordering.map(|ordering| {
            ordering
                .into_iter()
                .map(LanceDbColumnOrdering::from)
                .collect()
        });
        self.inner = self.inner.clone().order_by(ordering);
        Ok(())
    }

    #[napi(catch_unwind)]
    pub async fn output_schema(&self) -> napi::Result<Buffer> {
        let schema = self.inner.output_schema().await.default_error()?;
        schema_to_buffer(&schema)
    }

    #[napi(catch_unwind)]
    pub async fn execute_with_metadata(
        &self,
        track: bool,
        cap: Option<BigInt>,
        timeout_ms: Option<u32>,
    ) -> napi::Result<NativeQueryResult> {
        let request = metadata_request(track, cap)?;
        let mut options = QueryExecutionOptions::default().with_optional_max_batch_length(None);
        if let Some(timeout_ms) = timeout_ms {
            options.timeout = Some(std::time::Duration::from_millis(timeout_ms as u64));
        }
        let result = self
            .inner
            .execute_with_metadata(options, request)
            .await
            .default_error()?;
        Ok(NativeQueryResult::new(result))
    }

    #[napi(catch_unwind)]
    pub async fn execute_page_with_metadata(
        &self,
        track: bool,
        cap: Option<BigInt>,
        timeout_ms: Option<u32>,
    ) -> napi::Result<NativeQueryResult> {
        if !self.inner.current_request().has_pagination() {
            return Err(convert_error(&lancedb::Error::InvalidInput {
                message: "toPage() requires paginate(pageSize) to be configured".to_string(),
            }));
        }
        self.execute_with_metadata(track, cap, timeout_ms).await
    }

    #[napi(catch_unwind)]
    pub async fn execute(
        &self,
        max_batch_length: Option<u32>,
        timeout_ms: Option<u32>,
        with_row_id: Option<bool>,
    ) -> napi::Result<RecordBatchIterator> {
        let mut execution_opts =
            QueryExecutionOptions::default().with_optional_max_batch_length(max_batch_length);
        if let Some(timeout_ms) = timeout_ms {
            execution_opts.timeout = Some(std::time::Duration::from_millis(timeout_ms as u64))
        }
        let query = if with_row_id == Some(true) {
            self.inner.clone().with_row_id()
        } else {
            self.inner.clone()
        };
        let inner_stream = query
            .execute_with_options(execution_opts)
            .await
            .map_err(|e| convert_error(&e))?;
        Ok(RecordBatchIterator::new(inner_stream))
    }

    #[napi]
    pub async fn explain_plan(&self, verbose: bool) -> napi::Result<String> {
        self.inner
            .explain_plan(verbose)
            .await
            .map_err(|e| convert_error(&e))
    }

    #[napi(catch_unwind)]
    pub async fn analyze_plan(&self, distributed_metrics: Option<String>) -> napi::Result<String> {
        let options = analyze_plan_options(distributed_metrics)?;
        self.inner
            .analyze_plan_with_options(options)
            .await
            .map_err(|e| convert_error(&e))
    }
}

#[napi]
pub struct VectorQuery {
    inner: LanceDbVectorQuery,
}

#[napi]
impl VectorQuery {
    #[napi]
    pub fn column(&mut self, column: String) {
        self.inner = self.inner.clone().column(&column);
    }

    #[napi]
    pub fn add_query_vector(&mut self, vector: Float32Array) -> Result<()> {
        self.inner = self
            .inner
            .clone()
            .add_query_vector(vector.as_ref())
            .default_error()?;
        Ok(())
    }

    #[napi(catch_unwind)]
    pub fn add_query_vector_raw(&mut self, data: Uint8Array, dtype: String) -> Result<()> {
        let array = bytes_to_arrow_array(data, dtype)?;
        self.inner = self.inner.clone().add_query_vector(array).default_error()?;
        Ok(())
    }

    #[napi]
    pub fn distance_type(&mut self, distance_type: String) -> napi::Result<()> {
        let distance_type = parse_distance_type(distance_type)?;
        self.inner = self.inner.clone().distance_type(distance_type);
        Ok(())
    }

    #[napi]
    pub fn postfilter(&mut self) {
        self.inner = self.inner.clone().postfilter();
    }

    #[napi]
    pub fn refine_factor(&mut self, refine_factor: u32) {
        self.inner = self.inner.clone().refine_factor(refine_factor);
    }

    #[napi]
    pub fn nprobes(&mut self, nprobe: u32) -> napi::Result<()> {
        self.inner = self
            .inner
            .clone()
            .nprobes(nprobe as usize)
            .default_error()?;
        Ok(())
    }

    #[napi]
    pub fn search_effort(&mut self, search_effort: Option<f64>) -> napi::Result<()> {
        self.inner = self
            .inner
            .clone()
            .search_effort(search_effort)
            .default_error()?;
        Ok(())
    }

    #[napi]
    pub fn minimum_nprobes(&mut self, minimum_nprobe: u32) -> napi::Result<()> {
        self.inner = self
            .inner
            .clone()
            .minimum_nprobes(minimum_nprobe as usize)
            .default_error()?;
        Ok(())
    }

    #[napi]
    pub fn maximum_nprobes(&mut self, maximum_nprobes: u32) -> napi::Result<()> {
        let maximum_nprobes = if maximum_nprobes == 0 {
            None
        } else {
            Some(maximum_nprobes as usize)
        };
        self.inner = self
            .inner
            .clone()
            .maximum_nprobes(maximum_nprobes)
            .default_error()?;
        Ok(())
    }

    #[napi]
    pub fn distance_range(&mut self, lower_bound: Option<f64>, upper_bound: Option<f64>) {
        // napi doesn't support f32, so we have to convert to f32
        self.inner = self
            .inner
            .clone()
            .distance_range(lower_bound.map(|v| v as f32), upper_bound.map(|v| v as f32));
    }

    #[napi]
    pub fn ef(&mut self, ef: u32) {
        self.inner = self.inner.clone().ef(ef as usize);
    }

    #[napi]
    pub fn approx_mode(&mut self, approx_mode: String) -> napi::Result<()> {
        let approx_mode = ApproxMode::try_from(approx_mode.as_str()).default_error()?;
        self.inner = self.inner.clone().approx_mode(approx_mode);
        Ok(())
    }

    #[napi]
    pub fn bypass_vector_index(&mut self) {
        self.inner = self.inner.clone().bypass_vector_index()
    }

    #[napi]
    pub fn only_if(&mut self, predicate: String) {
        self.inner = self.inner.clone().only_if(predicate);
    }

    #[napi]
    pub fn full_text_search(&mut self, query: Object) -> napi::Result<()> {
        let query = parse_fts_query(query)?;
        self.inner = self.inner.clone().full_text_search(query);
        Ok(())
    }

    #[napi]
    pub fn select(&mut self, columns: Vec<(String, String)>) {
        self.inner = self.inner.clone().select(Select::dynamic(&columns));
    }

    #[napi]
    pub fn select_columns(&mut self, columns: Vec<String>) {
        self.inner = self.inner.clone().select(Select::columns(&columns));
    }

    #[napi]
    pub fn limit(&mut self, limit: u32) {
        self.inner = self.inner.clone().limit(limit as usize);
    }

    #[napi]
    pub fn offset(&mut self, offset: u32) {
        self.inner = self.inner.clone().offset(offset as usize);
    }

    #[napi]
    pub fn paginate(&mut self, page_size: u32) {
        self.inner = self.inner.clone().paginate(page_size as usize);
    }

    #[napi]
    pub fn page_token(&mut self, token: String) {
        self.inner = self.inner.clone().page_token(token);
    }

    #[napi]
    pub fn max_results(&mut self, max_results: u32) {
        self.inner = self.inner.clone().max_results(max_results as usize);
    }

    #[napi]
    pub fn fast_search(&mut self, enabled: Option<bool>) {
        self.inner
            .mut_query()
            .set_fast_search(enabled.unwrap_or(true));
    }

    #[napi]
    pub fn with_row_id(&mut self) {
        self.inner = self.inner.clone().with_row_id();
    }

    #[napi(js_name = "useRTE")]
    pub fn use_rte(&mut self, enable: bool) {
        self.inner = self.inner.clone().use_rte(enable);
    }

    #[napi]
    pub fn rerank(
        &mut self,
        rerank_hybrid: Function<RerankHybridCallbackArgs, Promise<Buffer>>,
        rerank_vector: Option<Function<RerankVectorCallbackArgs, Promise<Buffer>>>,
        output_schema: Option<Function<Buffer, Promise<Buffer>>>,
        rerank_fts: Option<Function<RerankFtsCallbackArgs, Promise<Buffer>>>,
    ) -> napi::Result<()> {
        let reranker = Reranker::new(rerank_hybrid, rerank_vector, output_schema, rerank_fts)?;
        self.inner = self.inner.clone().rerank(Arc::new(reranker));
        Ok(())
    }

    #[napi]
    pub fn ordered_results(&mut self, ordered: bool) {
        self.inner = self.inner.clone().ordered_results(ordered);
    }

    #[napi]
    pub fn order_by(&mut self, ordering: Option<Vec<ColumnOrdering>>) -> napi::Result<()> {
        let ordering = ordering.map(|ordering| {
            ordering
                .into_iter()
                .map(LanceDbColumnOrdering::from)
                .collect()
        });
        self.inner = self.inner.clone().order_by(ordering);
        Ok(())
    }

    #[napi(catch_unwind)]
    pub async fn output_schema(&self) -> napi::Result<Buffer> {
        let schema = self.inner.output_schema().await.default_error()?;
        schema_to_buffer(&schema)
    }

    #[napi(catch_unwind)]
    pub async fn execute_with_metadata(
        &self,
        track: bool,
        cap: Option<BigInt>,
        timeout_ms: Option<u32>,
    ) -> napi::Result<NativeQueryResult> {
        let request = metadata_request(track, cap)?;
        let mut options = QueryExecutionOptions::default().with_optional_max_batch_length(None);
        if let Some(timeout_ms) = timeout_ms {
            options.timeout = Some(std::time::Duration::from_millis(timeout_ms as u64));
        }
        let result = self
            .inner
            .execute_with_metadata(options, request)
            .await
            .default_error()?;
        Ok(NativeQueryResult::new(result))
    }

    #[napi(catch_unwind)]
    pub async fn execute_page_with_metadata(
        &self,
        track: bool,
        cap: Option<BigInt>,
        timeout_ms: Option<u32>,
    ) -> napi::Result<NativeQueryResult> {
        if !self.inner.current_request().base.has_pagination() {
            return Err(convert_error(&lancedb::Error::InvalidInput {
                message: "toPage() requires paginate(pageSize) to be configured".to_string(),
            }));
        }
        self.execute_with_metadata(track, cap, timeout_ms).await
    }

    #[napi(catch_unwind)]
    pub async fn execute(
        &self,
        max_batch_length: Option<u32>,
        timeout_ms: Option<u32>,
        with_row_id: Option<bool>,
    ) -> napi::Result<RecordBatchIterator> {
        let mut execution_opts =
            QueryExecutionOptions::default().with_optional_max_batch_length(max_batch_length);
        if let Some(timeout_ms) = timeout_ms {
            execution_opts.timeout = Some(std::time::Duration::from_millis(timeout_ms as u64))
        }
        let query = if with_row_id == Some(true) {
            self.inner.clone().with_row_id()
        } else {
            self.inner.clone()
        };
        let inner_stream = query
            .execute_with_options(execution_opts)
            .await
            .map_err(|e| convert_error(&e))?;
        Ok(RecordBatchIterator::new(inner_stream))
    }

    #[napi]
    pub async fn explain_plan(&self, verbose: bool) -> napi::Result<String> {
        self.inner
            .explain_plan(verbose)
            .await
            .map_err(|e| convert_error(&e))
    }

    #[napi(catch_unwind)]
    pub async fn analyze_plan(&self, distributed_metrics: Option<String>) -> napi::Result<String> {
        let options = analyze_plan_options(distributed_metrics)?;
        self.inner
            .analyze_plan_with_options(options)
            .await
            .map_err(|e| convert_error(&e))
    }
}

#[napi]
pub struct TakeQuery {
    inner: LanceDbTakeQuery,
}

#[napi]
impl TakeQuery {
    pub fn new(query: LanceDbTakeQuery) -> Self {
        Self { inner: query }
    }

    #[napi]
    pub fn select(&mut self, columns: Vec<(String, String)>) {
        self.inner = self.inner.clone().select(Select::dynamic(&columns));
    }

    #[napi]
    pub fn select_columns(&mut self, columns: Vec<String>) {
        self.inner = self.inner.clone().select(Select::columns(&columns));
    }

    #[napi]
    pub fn with_row_id(&mut self) {
        self.inner = self.inner.clone().with_row_id();
    }

    #[napi(js_name = "useRTE")]
    pub fn use_rte(&mut self, enable: bool) {
        self.inner = self.inner.clone().use_rte(enable);
    }

    #[napi(catch_unwind)]
    pub async fn output_schema(&self) -> napi::Result<Buffer> {
        let schema = self.inner.output_schema().await.default_error()?;
        schema_to_buffer(&schema)
    }

    #[napi(catch_unwind)]
    pub async fn execute_with_metadata(
        &self,
        track: bool,
        cap: Option<BigInt>,
        timeout_ms: Option<u32>,
    ) -> napi::Result<NativeQueryResult> {
        let request = metadata_request(track, cap)?;
        let mut options = QueryExecutionOptions::default();
        if let Some(timeout_ms) = timeout_ms {
            options.timeout = Some(std::time::Duration::from_millis(timeout_ms as u64));
        }
        let result = self
            .inner
            .execute_with_metadata(options, request)
            .await
            .default_error()?;
        Ok(NativeQueryResult::new(result))
    }

    #[napi(catch_unwind)]
    pub async fn execute(
        &self,
        max_batch_length: Option<u32>,
        timeout_ms: Option<u32>,
        with_row_id: Option<bool>,
    ) -> napi::Result<RecordBatchIterator> {
        let mut execution_opts = QueryExecutionOptions::default();
        if let Some(max_batch_length) = max_batch_length {
            execution_opts.max_batch_length = max_batch_length;
        }
        if let Some(timeout_ms) = timeout_ms {
            execution_opts.timeout = Some(std::time::Duration::from_millis(timeout_ms as u64))
        }
        let query = if with_row_id == Some(true) {
            self.inner.clone().with_row_id()
        } else {
            self.inner.clone()
        };
        let inner_stream = query
            .execute_with_options(execution_opts)
            .await
            .map_err(|e| convert_error(&e))?;
        Ok(RecordBatchIterator::new(inner_stream))
    }

    #[napi]
    pub async fn explain_plan(&self, verbose: bool) -> napi::Result<String> {
        self.inner
            .explain_plan(verbose)
            .await
            .map_err(|e| convert_error(&e))
    }

    #[napi(catch_unwind)]
    pub async fn analyze_plan(&self, distributed_metrics: Option<String>) -> napi::Result<String> {
        let options = analyze_plan_options(distributed_metrics)?;
        self.inner
            .analyze_plan_with_options(options)
            .await
            .map_err(|e| convert_error(&e))
    }
}

#[napi]
#[derive(Debug, Clone)]
pub struct JsFullTextQuery {
    pub(crate) inner: FtsQuery,
}

#[napi]
impl JsFullTextQuery {
    #[napi(factory)]
    pub fn match_query(
        query: String,
        column: String,
        boost: f64,
        fuzziness: Option<u32>,
        max_expansions: u32,
        operator: String,
        prefix_length: u32,
    ) -> napi::Result<Self> {
        Ok(Self {
            inner: MatchQuery::new(query)
                .with_column(Some(column))
                .with_boost(boost as f32)
                .with_fuzziness(fuzziness)
                .with_max_expansions(max_expansions as usize)
                .with_operator(
                    Operator::try_from(operator.as_str()).map_err(|e| {
                        napi::Error::from_reason(format!("Invalid operator: {}", e))
                    })?,
                )
                .with_prefix_length(prefix_length)
                .into(),
        })
    }

    #[napi(factory)]
    pub fn phrase_query(query: String, column: String, slop: u32) -> napi::Result<Self> {
        Ok(Self {
            inner: PhraseQuery::new(query)
                .with_column(Some(column))
                .with_slop(slop)
                .into(),
        })
    }

    #[napi(factory)]
    #[allow(clippy::use_self)] // NAPI doesn't allow Self here but clippy reports it
    pub fn boost_query(
        positive: &JsFullTextQuery,
        negative: &JsFullTextQuery,
        negative_boost: Option<f64>,
    ) -> napi::Result<Self> {
        Ok(Self {
            inner: BoostQuery::new(
                positive.inner.clone(),
                negative.inner.clone(),
                negative_boost.map(|v| v as f32),
            )
            .into(),
        })
    }

    #[napi(factory)]
    pub fn multi_match_query(
        query: String,
        columns: Vec<String>,
        boosts: Option<Vec<f64>>,
        operator: String,
    ) -> napi::Result<Self> {
        let q = match boosts {
            Some(boosts) => MultiMatchQuery::try_new(query, columns)
                .and_then(|q| q.try_with_boosts(boosts.into_iter().map(|v| v as f32).collect())),
            None => MultiMatchQuery::try_new(query, columns),
        }
        .map_err(|e| {
            napi::Error::from_reason(format!("Failed to create multi match query: {}", e))
        })?;

        let operator = Operator::try_from(operator.as_str()).map_err(|e| {
            napi::Error::from_reason(format!("Invalid operator for multi match query: {}", e))
        })?;

        Ok(Self {
            inner: q.with_operator(operator).into(),
        })
    }

    #[napi(factory)]
    #[allow(clippy::use_self)] // NAPI doesn't allow Self here but clippy reports it
    pub fn boolean_query(queries: Vec<(String, &JsFullTextQuery)>) -> napi::Result<Self> {
        let mut sub_queries = Vec::with_capacity(queries.len());
        for (occur, q) in queries {
            let occur = Occur::try_from(occur.as_str())
                .map_err(|e| napi::Error::from_reason(e.to_string()))?;
            sub_queries.push((occur, q.inner.clone()));
        }
        Ok(Self {
            inner: BooleanQuery::new(sub_queries).into(),
        })
    }

    #[napi(getter)]
    pub fn query_type(&self) -> String {
        match self.inner {
            FtsQuery::Match(_) => "match".to_string(),
            FtsQuery::Phrase(_) => "phrase".to_string(),
            FtsQuery::Boost(_) => "boost".to_string(),
            FtsQuery::MultiMatch(_) => "multi_match".to_string(),
            FtsQuery::CombinedFields(_) => "combined_fields".to_string(),
            FtsQuery::Boolean(_) => "boolean".to_string(),
        }
    }
}

fn parse_fts_query(query: Object) -> napi::Result<FullTextSearchQuery> {
    // `&JsFullTextQuery` recovers a native class reference through napi's borrow-tracked
    // path, which is only usable from generated `#[napi]` argument conversion. This is a
    // manual lookup on a nested `Object` property instead, so use `ClassInstance`, which
    // unwraps the class without requiring a borrow scope.
    if let Ok(Some(fts_query)) = query.get::<ClassInstance<JsFullTextQuery>>("query") {
        let columns = query.get::<Option<Vec<String>>>("columns")?.flatten();
        if let Some(cols) = columns
            && !cols.is_empty()
        {
            validate_fts_query_columns(&fts_query.inner, &cols)
                .map_err(napi::Error::from_reason)?;
        }
        Ok(FullTextSearchQuery::new_query(fts_query.inner.clone()))
    } else if let Ok(Some(query_text)) = query.get::<String>("query") {
        let mut query_text = query_text;
        let columns = query.get::<Option<Vec<String>>>("columns")?.flatten();

        let is_phrase =
            query_text.len() >= 2 && query_text.starts_with('"') && query_text.ends_with('"');
        let is_multi_match = columns.as_ref().map(|cols| cols.len() > 1).unwrap_or(false);

        if is_phrase {
            // Remove the surrounding quotes for phrase queries
            query_text = query_text[1..query_text.len() - 1].to_string();
        }

        let query: FtsQuery = match (is_phrase, is_multi_match) {
            (false, _) => MatchQuery::new(query_text).into(),
            (true, false) => PhraseQuery::new(query_text).into(),
            (true, true) => {
                return Err(napi::Error::from_reason(
                    "Phrase queries cannot be used with multiple columns.",
                ));
            }
        };
        let mut query = FullTextSearchQuery::new_query(query);
        if let Some(cols) = columns
            && !cols.is_empty()
        {
            query = query.with_columns(&cols).map_err(|e| {
                napi::Error::from_reason(format!("Failed to set full text search columns: {}", e))
            })?;
        }
        Ok(query)
    } else {
        Err(napi::Error::from_reason(
            "Invalid full text search query object".to_string(),
        ))
    }
}

/// Check that `columns` passed next to a structured query name the same columns as the query.
///
/// Every leaf of a query built from JavaScript already has a column, so a mismatch would be
/// silently ignored rather than applied.
fn validate_fts_query_columns(
    query: &FtsQuery,
    columns: &[String],
) -> std::result::Result<(), String> {
    match query {
        FtsQuery::Match(match_query) => match &match_query.column {
            Some(column) if columns.len() != 1 || columns[0] != *column => Err(format!(
                "Conflicting columns {columns:?} for MatchQuery with explicit column {column:?}."
            )),
            _ => Ok(()),
        },
        FtsQuery::Phrase(phrase_query) => match &phrase_query.column {
            Some(column) if columns.len() != 1 || columns[0] != *column => Err(format!(
                "Conflicting columns {columns:?} for PhraseQuery with explicit column {column:?}."
            )),
            Some(_) => Ok(()),
            None if columns.len() > 1 => {
                Err("Phrase queries cannot be used with multiple columns.".to_string())
            }
            None => Ok(()),
        },
        FtsQuery::Boost(boost_query) => {
            validate_fts_query_columns(&boost_query.positive, columns)?;
            validate_fts_query_columns(&boost_query.negative, columns)
        }
        FtsQuery::Boolean(bool_query) => {
            for sub_query in bool_query
                .must
                .iter()
                .chain(bool_query.should.iter())
                .chain(bool_query.must_not.iter())
            {
                validate_fts_query_columns(sub_query, columns)?;
            }
            Ok(())
        }
        FtsQuery::MultiMatch(multi_match_query) => {
            let existing: Vec<&str> = multi_match_query
                .match_queries
                .iter()
                .filter_map(|q| q.column.as_deref())
                .collect();
            let matches = existing.len() == multi_match_query.match_queries.len()
                && existing
                    .iter()
                    .copied()
                    .eq(columns.iter().map(String::as_str));
            if !matches {
                return Err(format!(
                    "Conflicting columns {columns:?} for MultiMatchQuery with explicit columns {existing:?}."
                ));
            }
            Ok(())
        }
        FtsQuery::CombinedFields(combined_query) => {
            let existing: Vec<&str> = combined_query
                .weighted_columns()
                .map(|(col, _)| col)
                .collect();
            if !existing
                .iter()
                .copied()
                .eq(columns.iter().map(String::as_str))
            {
                return Err(format!(
                    "Conflicting columns {columns:?} for CombinedFieldsQuery with explicit columns {existing:?}."
                ));
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validate_fts_query_columns_rejects_conflicts() {
        let cols = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        let title_match: FtsQuery = MatchQuery::new("apple".to_string())
            .with_column(Some("title".to_string()))
            .into();
        assert!(validate_fts_query_columns(&title_match, &cols(&["title"])).is_ok());
        assert!(validate_fts_query_columns(&title_match, &cols(&["body"])).is_err());

        let boolean = FtsQuery::Boolean(BooleanQuery::new(vec![(Occur::Should, title_match)]));
        assert!(validate_fts_query_columns(&boolean, &cols(&["title"])).is_ok());
        assert!(validate_fts_query_columns(&boolean, &cols(&["body"])).is_err());

        let multi_match: FtsQuery =
            MultiMatchQuery::try_new("apple".to_string(), cols(&["title", "body"]))
                .unwrap()
                .into();
        assert!(validate_fts_query_columns(&multi_match, &cols(&["title", "body"])).is_ok());
        assert!(validate_fts_query_columns(&multi_match, &cols(&["title"])).is_err());
    }

    #[test]
    fn test_bytes_slice_to_arrow_array_rejects_empty_and_aligns_unaligned_slices() {
        for dtype in ["float16", "float32", "float64", "uint8"] {
            let err = bytes_slice_to_arrow_array(&[], dtype)
                .expect_err(&format!("empty {dtype} slice must be rejected"));
            assert!(err.reason.contains("must not be empty"), "{err}");
        }

        // Prefix with 1 padding byte so the input slice pointer is 1-byte aligned.
        let mut padded_f64 = vec![0u8];
        for v in [1.5_f64, -2.25_f64] {
            padded_f64.extend_from_slice(&v.to_ne_bytes());
        }
        let arr = bytes_slice_to_arrow_array(&padded_f64[1..], "float64").unwrap();
        let f64_arr = arr.as_any().downcast_ref::<ArrowFloat64Array>().unwrap();
        assert_eq!(f64_arr.values().as_ref(), &[1.5_f64, -2.25_f64]);

        let mut padded_f16 = vec![0u8];
        for v in [f16::from_f32(1.0), f16::from_f32(-0.5)] {
            padded_f16.extend_from_slice(&v.to_ne_bytes());
        }
        let arr = bytes_slice_to_arrow_array(&padded_f16[1..], "float16").unwrap();
        let f16_arr = arr.as_any().downcast_ref::<ArrowFloat16Array>().unwrap();
        assert_eq!(
            f16_arr.values().as_ref(),
            &[f16::from_f32(1.0), f16::from_f32(-0.5)]
        );
    }

    #[test]
    fn test_bytes_slice_to_arrow_array_rejects_unaligned_length() {
        for (dtype, bad_len) in [("float16", 1), ("float32", 3), ("float64", 5)] {
            let bytes = vec![0u8; bad_len];
            let err = bytes_slice_to_arrow_array(&bytes, dtype).expect_err(&format!(
                "non-multiple length {bad_len} for {dtype} must fail"
            ));
            assert!(err.reason.contains("not a multiple of"));
        }

        let err = bytes_slice_to_arrow_array(&[0u8; 4], "int32").unwrap_err();
        assert!(err.reason.contains("Unsupported vector dtype"));
    }
}
