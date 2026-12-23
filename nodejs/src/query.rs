// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use crate::error::NapiErrorExt;
use crate::error::convert_error;
use crate::iterator::{NativeQueryResult, RecordBatchIterator};
use crate::rerankers::{
    RerankFtsCallbackArgs, RerankHybridCallbackArgs, RerankVectorCallbackArgs, Reranker,
};
use crate::table::Table;
use crate::util::{parse_distance_type, parse_document_granularity, schema_to_buffer};
use arrow_array::{
    Array, Float16Array as ArrowFloat16Array, Float32Array as ArrowFloat32Array,
    Float64Array as ArrowFloat64Array, UInt8Array as ArrowUInt8Array,
};
use arrow_buffer::ScalarBuffer;
use half::f16;
use lancedb::ApproxMode;
use lancedb::index::scalar::{
    BooleanQuery, BoostQuery, FtsQuery, FullTextSearchQuery, MatchQuery, MultiMatchQuery, Occur,
    Operator, PhraseQuery, apply_fts_query_columns, is_single_quoted_phrase,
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

/// Local scan memory bounds kept on a query builder and applied to each execution.
#[derive(Clone, Copy, Debug, Default)]
struct ScanMemoryOptions {
    io_buffer_size: Option<u64>,
    batch_readahead: Option<usize>,
    fragment_readahead: Option<usize>,
    batch_size_bytes: Option<u64>,
}

impl ScanMemoryOptions {
    fn apply_to(&self, options: &mut QueryExecutionOptions) {
        options.io_buffer_size = self.io_buffer_size;
        options.batch_readahead = self.batch_readahead;
        options.fragment_readahead = self.fragment_readahead;
        options.batch_size_bytes = self.batch_size_bytes;
    }

    fn execution_options(&self) -> QueryExecutionOptions {
        let mut options = QueryExecutionOptions::default();
        self.apply_to(&mut options);
        options
    }
}

fn validate_f32_finite(value: f64, name: &str) -> napi::Result<f32> {
    let narrowed = if value == 0.0 { 0.0 } else { value as f32 };
    if !value.is_finite() || !narrowed.is_finite() {
        return Err(lancedb::error::Error::InvalidInput {
            message: format!("{name} must be finite as a 32-bit float, got {value}"),
        })
        .default_error();
    }
    Ok(narrowed)
}

fn validate_non_negative_f32(value: f64, name: &str) -> napi::Result<f32> {
    let narrowed = if value == 0.0 { 0.0 } else { value as f32 };
    if !value.is_finite() || value < 0.0 || !narrowed.is_finite() {
        return Err(lancedb::error::Error::InvalidInput {
            message: format!(
                "{name} must be finite and non-negative as a 32-bit float, got {value}"
            ),
        })
        .default_error();
    }
    Ok(narrowed)
}

fn positive_u64(value: Option<BigInt>, name: &str) -> napi::Result<Option<u64>> {
    value
        .map(|value| {
            let (negative, value, lossless) = value.get_u64();
            if negative || !lossless || value == 0 {
                return Err(napi::Error::new(
                    napi::Status::InvalidArg,
                    format!("{name} must be a positive integer no larger than 2^64 - 1"),
                ));
            }
            Ok(value)
        })
        .transpose()
}

fn positive_usize(value: Option<BigInt>, name: &str) -> napi::Result<Option<usize>> {
    positive_u64(value, name)?
        .map(|value| {
            usize::try_from(value).map_err(|_| {
                napi::Error::new(
                    napi::Status::InvalidArg,
                    format!("{name} exceeds the platform usize maximum"),
                )
            })
        })
        .transpose()
}

fn analyze_plan_options(
    distributed_metrics: Option<String>,
    scan_memory: ScanMemoryOptions,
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
    scan_memory.apply_to(&mut options);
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
    scan_memory: ScanMemoryOptions,
}

#[napi]
impl Query {
    #[napi]
    pub fn on_query_snapshot(&self, snapshot: &Table) -> napi::Result<Self> {
        Ok(Self {
            inner: self
                .inner
                .clone()
                .with_query_snapshot(snapshot.inner_ref()?),
            scan_memory: self.scan_memory,
        })
    }

    pub fn new(query: LanceDbQuery) -> Self {
        Self {
            inner: query,
            scan_memory: ScanMemoryOptions::default(),
        }
    }

    #[napi]
    pub fn clone_query(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            scan_memory: self.scan_memory,
        }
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
        restore_original_scores: Option<bool>,
        use_default_hybrid_rank_window: Option<bool>,
    ) -> napi::Result<()> {
        if self.inner.current_request().full_text_search.is_none() {
            return Err(convert_error(&lancedb::Error::InvalidInput {
                message: "call fullTextSearch or nearestToText before rerank".to_string(),
            }));
        }
        let reranker = Reranker::new(
            rerank_hybrid,
            rerank_vector,
            output_schema,
            rerank_fts,
            restore_original_scores.unwrap_or(false),
            use_default_hybrid_rank_window.unwrap_or(false),
        )?;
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
        Ok(VectorQuery {
            inner,
            scan_memory: self.scan_memory,
        })
    }

    #[napi(catch_unwind)]
    pub fn nearest_to_raw(&mut self, data: Uint8Array, dtype: String) -> Result<VectorQuery> {
        let array = bytes_to_arrow_array(data, dtype)?;
        let inner = self.inner.clone().nearest_to(array).default_error()?;
        Ok(VectorQuery {
            inner,
            scan_memory: self.scan_memory,
        })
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
    pub fn use_scalar_index(&mut self, enabled: bool) {
        self.inner = self.inner.clone().use_scalar_index(enabled);
    }

    #[napi]
    pub fn scan_in_order(&mut self, ordered: bool) {
        self.inner = self.inner.clone().scan_in_order(ordered);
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

    #[napi]
    pub fn io_buffer_size(&mut self, size: Option<BigInt>) -> napi::Result<()> {
        self.scan_memory.io_buffer_size = positive_u64(size, "ioBufferSize")?;
        Ok(())
    }

    #[napi]
    pub fn batch_readahead(&mut self, readahead: Option<BigInt>) -> napi::Result<()> {
        self.scan_memory.batch_readahead = positive_usize(readahead, "batchReadahead")?;
        Ok(())
    }

    #[napi]
    pub fn fragment_readahead(&mut self, readahead: Option<BigInt>) -> napi::Result<()> {
        self.scan_memory.fragment_readahead = positive_usize(readahead, "fragmentReadahead")?;
        Ok(())
    }

    #[napi]
    pub fn batch_size_bytes(&mut self, size: Option<BigInt>) -> napi::Result<()> {
        self.scan_memory.batch_size_bytes = positive_u64(size, "batchSizeBytes")?;
        Ok(())
    }

    #[napi(catch_unwind)]
    pub async fn output_schema(&self) -> napi::Result<Buffer> {
        let schema = self
            .inner
            .output_schema_with_options(self.scan_memory.execution_options())
            .await
            .default_error()?;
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
        self.scan_memory.apply_to(&mut options);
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
        self.scan_memory.apply_to(&mut execution_opts);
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
            .explain_plan_with_options(verbose, self.scan_memory.execution_options())
            .await
            .map_err(|e| convert_error(&e))
    }

    #[napi(catch_unwind)]
    pub async fn analyze_plan(&self, distributed_metrics: Option<String>) -> napi::Result<String> {
        let options = analyze_plan_options(distributed_metrics, self.scan_memory)?;
        self.inner
            .analyze_plan_with_options(options)
            .await
            .map_err(|e| convert_error(&e))
    }
}

#[napi]
pub struct VectorQuery {
    inner: LanceDbVectorQuery,
    scan_memory: ScanMemoryOptions,
}

#[napi]
impl VectorQuery {
    #[napi]
    pub fn on_query_snapshot(&self, snapshot: &Table) -> napi::Result<Self> {
        Ok(Self {
            inner: self
                .inner
                .clone()
                .with_query_snapshot(snapshot.inner_ref()?),
            scan_memory: self.scan_memory,
        })
    }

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
    pub fn query_parallelism(&mut self, parallelism: Option<i32>) -> napi::Result<()> {
        self.inner = self
            .inner
            .clone()
            .query_parallelism(parallelism)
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
    pub fn distance_range(
        &mut self,
        lower_bound: Option<f64>,
        upper_bound: Option<f64>,
    ) -> napi::Result<()> {
        // napi doesn't support f32, so validate before narrowing from f64.
        let lower_bound = lower_bound
            .map(|v| validate_f32_finite(v, "lowerBound"))
            .transpose()?;
        let upper_bound = upper_bound
            .map(|v| validate_f32_finite(v, "upperBound"))
            .transpose()?;
        self.inner = self.inner.clone().distance_range(lower_bound, upper_bound);
        Ok(())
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
    pub fn use_scalar_index(&mut self, enabled: bool) {
        self.inner = self.inner.clone().use_scalar_index(enabled);
    }

    #[napi]
    pub fn rerank(
        &mut self,
        rerank_hybrid: Function<RerankHybridCallbackArgs, Promise<Buffer>>,
        rerank_vector: Option<Function<RerankVectorCallbackArgs, Promise<Buffer>>>,
        output_schema: Option<Function<Buffer, Promise<Buffer>>>,
        rerank_fts: Option<Function<RerankFtsCallbackArgs, Promise<Buffer>>>,
        restore_original_scores: Option<bool>,
        use_default_hybrid_rank_window: Option<bool>,
    ) -> napi::Result<()> {
        let reranker = Reranker::new(
            rerank_hybrid,
            rerank_vector,
            output_schema,
            rerank_fts,
            restore_original_scores.unwrap_or(false),
            use_default_hybrid_rank_window.unwrap_or(false),
        )?;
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

    #[napi]
    pub fn io_buffer_size(&mut self, size: Option<BigInt>) -> napi::Result<()> {
        self.scan_memory.io_buffer_size = positive_u64(size, "ioBufferSize")?;
        Ok(())
    }

    #[napi]
    pub fn batch_readahead(&mut self, readahead: Option<BigInt>) -> napi::Result<()> {
        self.scan_memory.batch_readahead = positive_usize(readahead, "batchReadahead")?;
        Ok(())
    }

    #[napi]
    pub fn fragment_readahead(&mut self, readahead: Option<BigInt>) -> napi::Result<()> {
        self.scan_memory.fragment_readahead = positive_usize(readahead, "fragmentReadahead")?;
        Ok(())
    }

    #[napi]
    pub fn batch_size_bytes(&mut self, size: Option<BigInt>) -> napi::Result<()> {
        self.scan_memory.batch_size_bytes = positive_u64(size, "batchSizeBytes")?;
        Ok(())
    }

    #[napi(catch_unwind)]
    pub async fn output_schema(&self) -> napi::Result<Buffer> {
        let schema = self
            .inner
            .output_schema_with_options(self.scan_memory.execution_options())
            .await
            .default_error()?;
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
        self.scan_memory.apply_to(&mut options);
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
        self.scan_memory.apply_to(&mut execution_opts);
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
            .explain_plan_with_options(verbose, self.scan_memory.execution_options())
            .await
            .map_err(|e| convert_error(&e))
    }

    #[napi(catch_unwind)]
    pub async fn analyze_plan(&self, distributed_metrics: Option<String>) -> napi::Result<String> {
        let options = analyze_plan_options(distributed_metrics, self.scan_memory)?;
        self.inner
            .analyze_plan_with_options(options)
            .await
            .map_err(|e| convert_error(&e))
    }
}

#[napi]
pub struct TakeQuery {
    inner: LanceDbTakeQuery,
    scan_memory: ScanMemoryOptions,
}

#[napi]
impl TakeQuery {
    #[napi]
    pub fn on_query_snapshot(&self, snapshot: &Table) -> napi::Result<Self> {
        Ok(Self {
            inner: self
                .inner
                .clone()
                .with_query_snapshot(snapshot.inner_ref()?),
            scan_memory: self.scan_memory,
        })
    }

    pub fn new(query: LanceDbTakeQuery) -> Self {
        Self {
            inner: query,
            scan_memory: ScanMemoryOptions::default(),
        }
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

    #[napi]
    pub fn io_buffer_size(&mut self, size: Option<BigInt>) -> napi::Result<()> {
        self.scan_memory.io_buffer_size = positive_u64(size, "ioBufferSize")?;
        Ok(())
    }

    #[napi]
    pub fn batch_readahead(&mut self, readahead: Option<BigInt>) -> napi::Result<()> {
        self.scan_memory.batch_readahead = positive_usize(readahead, "batchReadahead")?;
        Ok(())
    }

    #[napi]
    pub fn fragment_readahead(&mut self, readahead: Option<BigInt>) -> napi::Result<()> {
        self.scan_memory.fragment_readahead = positive_usize(readahead, "fragmentReadahead")?;
        Ok(())
    }

    #[napi]
    pub fn batch_size_bytes(&mut self, size: Option<BigInt>) -> napi::Result<()> {
        self.scan_memory.batch_size_bytes = positive_u64(size, "batchSizeBytes")?;
        Ok(())
    }

    #[napi(catch_unwind)]
    pub async fn output_schema(&self) -> napi::Result<Buffer> {
        let schema = self
            .inner
            .output_schema_with_options(self.scan_memory.execution_options())
            .await
            .default_error()?;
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
        self.scan_memory.apply_to(&mut options);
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
        self.scan_memory.apply_to(&mut execution_opts);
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
            .explain_plan_with_options(verbose, self.scan_memory.execution_options())
            .await
            .map_err(|e| convert_error(&e))
    }

    #[napi(catch_unwind)]
    pub async fn analyze_plan(&self, distributed_metrics: Option<String>) -> napi::Result<String> {
        let options = analyze_plan_options(distributed_metrics, self.scan_memory)?;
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
    #[allow(clippy::too_many_arguments)]
    pub fn match_query(
        query: String,
        column: String,
        boost: f64,
        fuzziness: Option<u32>,
        max_expansions: u32,
        operator: String,
        prefix_length: u32,
        document_granularity: Option<String>,
    ) -> napi::Result<Self> {
        let boost = validate_non_negative_f32(boost, "boost")?;
        let mut query = MatchQuery::new(query)
            .with_column(Some(column))
            .with_boost(boost)
            .with_fuzziness(fuzziness)
            .with_max_expansions(max_expansions as usize)
            .with_operator(
                Operator::try_from(operator.as_str())
                    .map_err(|e| napi::Error::from_reason(format!("Invalid operator: {}", e)))?,
            )
            .with_prefix_length(prefix_length);
        if let Some(granularity) = document_granularity {
            query = query.with_document_granularity(parse_document_granularity(&granularity)?);
        }
        Ok(Self {
            inner: query.into(),
        })
    }

    #[napi(factory)]
    pub fn phrase_query(
        query: String,
        column: String,
        slop: u32,
        document_granularity: Option<String>,
    ) -> napi::Result<Self> {
        let mut query = PhraseQuery::new(query)
            .with_column(Some(column))
            .with_slop(slop);
        if let Some(granularity) = document_granularity {
            query = query.with_document_granularity(parse_document_granularity(&granularity)?);
        }
        Ok(Self {
            inner: query.into(),
        })
    }

    #[napi(factory)]
    #[allow(clippy::use_self)] // NAPI doesn't allow Self here but clippy reports it
    pub fn boost_query(
        positive: &JsFullTextQuery,
        negative: &JsFullTextQuery,
        negative_boost: Option<f64>,
    ) -> napi::Result<Self> {
        let negative_boost = negative_boost
            .map(|v| validate_non_negative_f32(v, "negativeBoost"))
            .transpose()?;
        Ok(Self {
            inner: BoostQuery::new(
                positive.inner.clone(),
                negative.inner.clone(),
                negative_boost,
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
            Some(boosts) => {
                let boosts = boosts
                    .into_iter()
                    .map(|v| validate_non_negative_f32(v, "boosts entry"))
                    .collect::<napi::Result<Vec<_>>>()?;
                MultiMatchQuery::try_new(query, columns).and_then(|q| q.try_with_boosts(boosts))
            }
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
        let columns = query
            .get::<Option<Vec<String>>>("columns")?
            .flatten()
            .unwrap_or_default();
        let fts_query = apply_fts_query_columns(fts_query.inner.clone(), &columns)
            .map_err(|e| convert_error(&e))?;
        Ok(FullTextSearchQuery::new_query(fts_query))
    } else if let Ok(Some(query_text)) = query.get::<String>("query") {
        let mut query_text = query_text;
        let columns = query.get::<Option<Vec<String>>>("columns")?.flatten();

        let is_phrase = is_single_quoted_phrase(&query_text);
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

#[cfg(test)]
mod tests {
    use super::*;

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

    // Distinct values, so a field mapped to the wrong option fails.
    const IO_BUFFER_SIZE: u64 = (1 << 20) + 1;
    const BATCH_READAHEAD: usize = 3;
    const FRAGMENT_READAHEAD: usize = 5;
    const BATCH_SIZE_BYTES: u64 = 7_000;

    fn big(value: u64) -> Option<BigInt> {
        Some(BigInt {
            sign_bit: false,
            words: vec![value],
        })
    }

    macro_rules! set_scan_memory {
        ($query:expr) => {{
            $query.io_buffer_size(big(IO_BUFFER_SIZE)).unwrap();
            $query.batch_readahead(big(BATCH_READAHEAD as u64)).unwrap();
            $query
                .fragment_readahead(big(FRAGMENT_READAHEAD as u64))
                .unwrap();
            $query.batch_size_bytes(big(BATCH_SIZE_BYTES)).unwrap();
        }};
    }

    macro_rules! reset_scan_memory {
        ($query:expr) => {{
            $query.io_buffer_size(None).unwrap();
            $query.batch_readahead(None).unwrap();
            $query.fragment_readahead(None).unwrap();
            $query.batch_size_bytes(None).unwrap();
        }};
    }

    fn assert_scan_memory(options: &QueryExecutionOptions) {
        assert_eq!(options.io_buffer_size, Some(IO_BUFFER_SIZE));
        assert_eq!(options.batch_readahead, Some(BATCH_READAHEAD));
        assert_eq!(options.fragment_readahead, Some(FRAGMENT_READAHEAD));
        assert_eq!(options.batch_size_bytes, Some(BATCH_SIZE_BYTES));
    }

    fn assert_no_scan_memory(options: &QueryExecutionOptions) {
        assert_eq!(options.io_buffer_size, None);
        assert_eq!(options.batch_readahead, None);
        assert_eq!(options.fragment_readahead, None);
        assert_eq!(options.batch_size_bytes, None);
    }

    fn assert_applied(scan_memory: ScanMemoryOptions) {
        assert_scan_memory(&scan_memory.execution_options());
        let analyze = analyze_plan_options(Some("full".to_string()), scan_memory).unwrap();
        assert_scan_memory(&analyze);
        assert!(matches!(
            analyze.analyze_plan_distributed_metrics,
            AnalyzePlanDistributedMetrics::Full
        ));
    }

    fn find_filtered_read(
        plan: &Arc<dyn lancedb::datafusion::physical_plan::ExecutionPlan>,
    ) -> Option<&lance::io::exec::filtered_read::FilteredReadExec> {
        if let Some(read) = (plan.as_ref() as &dyn std::any::Any)
            .downcast_ref::<lance::io::exec::filtered_read::FilteredReadExec>()
        {
            return Some(read);
        }
        plan.children().into_iter().find_map(find_filtered_read)
    }

    #[test]
    fn test_scan_memory_options_reach_execution_by_value() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let conn = lancedb::connect(dir.path().to_str().unwrap())
                .execute()
                .await
                .unwrap();
            let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "id",
                arrow_schema::DataType::Int32,
                false,
            )]));
            let batch = arrow_array::RecordBatch::try_new(
                schema,
                vec![Arc::new(arrow_array::Int32Array::from(vec![1, 2, 3]))],
            )
            .unwrap();
            let table = conn.create_table("t", batch).execute().await.unwrap();

            let mut query = Query::new(table.query());
            assert_no_scan_memory(&query.scan_memory.execution_options());
            set_scan_memory!(query);
            assert_applied(query.scan_memory);

            // The values reach Lance's scan node, not just the options struct.
            let plan = query
                .inner
                .create_plan(query.scan_memory.execution_options())
                .await
                .unwrap();
            let read = find_filtered_read(&plan).expect("FilteredReadExec");
            assert_eq!(read.options().io_buffer_size_bytes, Some(IO_BUFFER_SIZE));
            assert_eq!(read.options().fragment_readahead, Some(FRAGMENT_READAHEAD));
            assert_eq!(
                read.options().threading_mode,
                lance::io::exec::filtered_read::FilteredReadThreadingMode::OnePartitionMultipleThreads(
                    BATCH_READAHEAD
                )
            );
            assert_eq!(
                read.options()
                    .file_reader_options
                    .as_ref()
                    .and_then(|options| options.batch_size_bytes),
                Some(BATCH_SIZE_BYTES)
            );

            // Bounds set before nearest_to carry over to the vector query.
            let vector = query.nearest_to(Float32Array::new(vec![1.0, 2.0])).unwrap();
            assert_applied(vector.scan_memory);
            let mut raw = query
                .nearest_to_raw(Uint8Array::new(vec![0; 8]), "float32".to_string())
                .unwrap();
            assert_applied(raw.scan_memory);
            reset_scan_memory!(raw);
            assert_no_scan_memory(&raw.scan_memory.execution_options());

            let mut vector = Query::new(table.query())
                .nearest_to(Float32Array::new(vec![1.0, 2.0]))
                .unwrap();
            set_scan_memory!(vector);
            assert_applied(vector.scan_memory);

            let mut take = TakeQuery::new(table.take_offsets(vec![0]));
            set_scan_memory!(take);
            assert_applied(take.scan_memory);
            reset_scan_memory!(take);
            assert_no_scan_memory(&take.scan_memory.execution_options());

            reset_scan_memory!(query);
            assert_no_scan_memory(&query.scan_memory.execution_options());
        });
    }

    #[test]
    fn test_scan_memory_setters_reject_invalid_bigints() {
        let invalid = [
            BigInt {
                sign_bit: false,
                words: vec![0],
            },
            BigInt {
                sign_bit: true,
                words: vec![1],
            },
            BigInt {
                sign_bit: false,
                words: vec![1, 1],
            },
        ];
        for value in invalid {
            let err = positive_u64(Some(value.clone()), "ioBufferSize").unwrap_err();
            assert!(
                err.reason.contains("ioBufferSize must be a positive"),
                "{err}"
            );
            let err = positive_usize(Some(value), "batchReadahead").unwrap_err();
            assert!(
                err.reason.contains("batchReadahead must be a positive"),
                "{err}"
            );
        }
        assert_eq!(positive_u64(None, "ioBufferSize").unwrap(), None);
        assert_eq!(
            positive_u64(big(u64::MAX), "ioBufferSize").unwrap(),
            Some(u64::MAX)
        );
    }
    #[test]
    fn test_validate_f32_finite_rejects_non_finite_and_overflow() {
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1e40, -1e40] {
            let err = validate_f32_finite(bad, "lowerBound")
                .expect_err(&format!("expected error for {bad}"));
            assert!(err.reason.contains("InvalidInput"), "{err}");
            assert!(err.reason.contains("lowerBound"), "{err}");
        }

        assert_eq!(
            validate_f32_finite(0.0, "lowerBound").unwrap().to_bits(),
            0.0_f32.to_bits()
        );
        assert_eq!(
            validate_f32_finite(-0.0, "lowerBound").unwrap().to_bits(),
            0.0_f32.to_bits()
        );
        assert_eq!(validate_f32_finite(-0.5, "lowerBound").unwrap(), -0.5_f32);
        assert_eq!(
            validate_f32_finite(f32::MAX as f64, "upperBound").unwrap(),
            f32::MAX
        );
        assert_eq!(
            validate_f32_finite(-(f32::MAX as f64), "lowerBound").unwrap(),
            -f32::MAX
        );
    }

    #[test]
    fn test_validate_non_negative_f32_rejects_invalid_and_underflow() {
        for bad in [
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            -1.0,
            -1e-50,
            1e40,
        ] {
            let err = validate_non_negative_f32(bad, "boost")
                .expect_err(&format!("expected error for {bad}"));
            assert!(err.reason.contains("InvalidInput"), "{err}");
            assert!(err.reason.contains("boost"), "{err}");
        }

        assert_eq!(
            validate_non_negative_f32(0.0, "boost").unwrap().to_bits(),
            0.0_f32.to_bits()
        );
        assert_eq!(
            validate_non_negative_f32(-0.0, "boost").unwrap().to_bits(),
            0.0_f32.to_bits()
        );
        assert_eq!(validate_non_negative_f32(0.5, "boost").unwrap(), 0.5_f32);
        assert_eq!(
            validate_non_negative_f32(f32::MAX as f64, "boost").unwrap(),
            f32::MAX
        );
    }

    #[test]
    fn test_full_text_queries_validate_f32_boosts() {
        let base = JsFullTextQuery::match_query(
            "hello".to_string(),
            "text".to_string(),
            1.0,
            None,
            50,
            "OR".to_string(),
            0,
            None,
        )
        .unwrap();

        for bad in [
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            -1.0,
            -1e-50,
            1e40,
        ] {
            let err = JsFullTextQuery::match_query(
                "hello".to_string(),
                "text".to_string(),
                bad,
                None,
                50,
                "OR".to_string(),
                0,
                None,
            )
            .expect_err(&format!("match_query must reject {bad}"));
            assert!(err.reason.contains("InvalidInput"), "{err}");

            let err = JsFullTextQuery::boost_query(&base, &base, Some(bad))
                .expect_err(&format!("boost_query must reject {bad}"));
            assert!(err.reason.contains("InvalidInput"), "{err}");

            let err = JsFullTextQuery::multi_match_query(
                "hello".to_string(),
                vec!["a".to_string(), "b".to_string()],
                Some(vec![1.0, bad]),
                "OR".to_string(),
            )
            .expect_err(&format!("multi_match_query must reject {bad}"));
            assert!(err.reason.contains("InvalidInput"), "{err}");
        }

        assert!(JsFullTextQuery::boost_query(&base, &base, None).is_ok());
        assert!(JsFullTextQuery::boost_query(&base, &base, Some(-0.0)).is_ok());
        assert!(
            JsFullTextQuery::multi_match_query(
                "hello".to_string(),
                vec!["a".to_string(), "b".to_string()],
                Some(vec![0.0, f32::MAX as f64]),
                "OR".to_string(),
            )
            .is_ok()
        );
    }
}
