// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;
use lance_index::progress::IndexBuildProgress;

use lancedb::index::Index as LanceDbIndex;
use lancedb::index::scalar::{
    BTreeIndexBuilder, BloomFilterIndexBuilder, FmIndexBuilder, FtsIndexBuilder, NGramIndexBuilder,
    PluginIndexBuilder, RTreeIndexBuilder, ZoneMapIndexBuilder,
};
use lancedb::index::vector::{
    IvfFlatIndexBuilder, IvfHnswPqIndexBuilder, IvfHnswSqIndexBuilder, IvfPqIndexBuilder,
    IvfRqIndexBuilder, IvfSqIndexBuilder,
};
use lancedb::tokenize as lancedb_tokenize;
use napi::Status;
use napi::threadsafe_function::ThreadsafeFunction;
use napi_derive::napi;

use crate::error::NapiErrorExt;
use crate::table::FtsToken;
use crate::util::{parse_distance_type, parse_document_granularity};

#[napi]
pub struct Index {
    inner: Mutex<Option<LanceDbIndex>>,
}

impl Index {
    pub fn consume(&self) -> napi::Result<LanceDbIndex> {
        self.inner
            .lock()
            .unwrap()
            .take()
            .ok_or(napi::Error::from_reason(
                "attempt to use an index more than once",
            ))
    }
}

/// Code-analyzer options shared by `Index.fts` and `tokenize`.
struct CodeAnalyzerOptions {
    analyzer: Option<String>,
    split_identifiers: Option<bool>,
    split_on_numerics: Option<bool>,
    preserve_original: Option<bool>,
    index_operators: Option<bool>,
}

impl CodeAnalyzerOptions {
    /// Check the options against the requested base tokenizer and return the
    /// base tokenizer to use, if any. `analyzer: "code"` selects the code
    /// tokenizer when `baseTokenizer` is unset or `"simple"`.
    fn resolve_base_tokenizer(
        &self,
        base_tokenizer: Option<String>,
    ) -> napi::Result<Option<String>> {
        let uses_code = match self.analyzer.as_deref() {
            None | Some("text") => base_tokenizer.as_deref() == Some("code"),
            Some("code") => true,
            Some(other) => {
                return Err(napi::Error::from_reason(format!(
                    "analyzer must be 'text' or 'code', got '{other}'"
                )));
            }
        };
        match (self.analyzer.as_deref(), base_tokenizer.as_deref()) {
            (Some("text"), Some("code")) => {
                return Err(napi::Error::from_reason(
                    "baseTokenizer 'code' requires analyzer 'code'",
                ));
            }
            (Some("code"), Some(tokenizer)) if tokenizer != "code" && tokenizer != "simple" => {
                return Err(napi::Error::from_reason(format!(
                    "analyzer 'code' requires baseTokenizer 'code', got '{tokenizer}'"
                )));
            }
            _ => {}
        }
        let flags = [
            self.split_identifiers,
            self.split_on_numerics,
            self.preserve_original,
            self.index_operators,
        ];
        if !uses_code && flags.into_iter().flatten().any(|flag| flag) {
            return Err(napi::Error::from_reason(
                "splitIdentifiers, splitOnNumerics, preserveOriginal and indexOperators \
                 require analyzer 'code'",
            ));
        }
        Ok(if uses_code {
            Some("code".to_string())
        } else {
            base_tokenizer
        })
    }

    /// Apply the explicit flags on top of the tokenizer defaults.
    fn apply(&self, mut opts: FtsIndexBuilder) -> FtsIndexBuilder {
        if let Some(value) = self.split_identifiers {
            opts = opts.split_identifiers(value);
        }
        if let Some(value) = self.split_on_numerics {
            opts = opts.split_on_numerics(value);
        }
        if let Some(value) = self.preserve_original {
            opts = opts.preserve_original(value);
        }
        if let Some(value) = self.index_operators {
            opts = opts.index_operators(value);
        }
        opts
    }
}

#[napi(catch_unwind)]
#[allow(dead_code, clippy::too_many_arguments)]
pub async fn tokenize(
    query: String,
    base_tokenizer: Option<String>,
    language: Option<String>,
    max_token_length: Option<u32>,
    lower_case: Option<bool>,
    stem: Option<bool>,
    remove_stop_words: Option<bool>,
    custom_stop_words: Option<Vec<String>>,
    ascii_folding: Option<bool>,
    ngram_min_length: Option<u32>,
    ngram_max_length: Option<u32>,
    prefix_only: Option<bool>,
    analyzer: Option<String>,
    split_identifiers: Option<bool>,
    split_on_numerics: Option<bool>,
    preserve_original: Option<bool>,
    index_operators: Option<bool>,
) -> napi::Result<Vec<FtsToken>> {
    let mut opts = FtsIndexBuilder::default();
    let code_options = CodeAnalyzerOptions {
        analyzer,
        split_identifiers,
        split_on_numerics,
        preserve_original,
        index_operators,
    };
    if let Some(base_tokenizer) = code_options.resolve_base_tokenizer(base_tokenizer)? {
        opts = opts.base_tokenizer(base_tokenizer);
    }
    if let Some(language) = language {
        opts = opts.language(&language).map_err(|_| {
            napi::Error::from_reason(format!(
                "LanceDB does not support the requested language: '{}'",
                language
            ))
        })?;
    }
    if let Some(max_token_length) = max_token_length {
        opts = opts.max_token_length(Some(max_token_length as usize));
    }
    if let Some(lower_case) = lower_case {
        opts = opts.lower_case(lower_case);
    }
    if let Some(stem) = stem {
        opts = opts.stem(stem);
    }
    if let Some(remove_stop_words) = remove_stop_words {
        opts = opts.remove_stop_words(remove_stop_words);
    }
    opts = opts.custom_stop_words(custom_stop_words);
    if let Some(ascii_folding) = ascii_folding {
        opts = opts.ascii_folding(ascii_folding);
    }
    if let Some(ngram_min_length) = ngram_min_length {
        opts = opts.ngram_min_length(ngram_min_length);
    }
    if let Some(ngram_max_length) = ngram_max_length {
        opts = opts.ngram_max_length(ngram_max_length);
    }
    if let Some(prefix_only) = prefix_only {
        opts = opts.ngram_prefix_only(prefix_only);
    }
    opts = code_options.apply(opts);

    let tokens = napi::bindgen_prelude::spawn_blocking(move || lancedb_tokenize(&query, &opts))
        .await
        .map_err(|err| napi::Error::from_reason(err.to_string()))?
        .default_error()?;
    Ok(tokens.into_iter().map(FtsToken::from).collect())
}

#[napi]
impl Index {
    #[napi(factory)]
    pub fn ivf_pq(
        distance_type: Option<String>,
        num_partitions: Option<u32>,
        num_sub_vectors: Option<u32>,
        num_bits: Option<u32>,
        max_iterations: Option<u32>,
        sample_rate: Option<u32>,
        target_partition_size: Option<u32>,
    ) -> napi::Result<Self> {
        let mut ivf_pq_builder = IvfPqIndexBuilder::default();
        if let Some(distance_type) = distance_type {
            let distance_type = parse_distance_type(distance_type)?;
            ivf_pq_builder = ivf_pq_builder.distance_type(distance_type);
        }
        if let Some(num_partitions) = num_partitions {
            ivf_pq_builder = ivf_pq_builder.num_partitions(num_partitions);
        }
        if let Some(target_partition_size) = target_partition_size {
            ivf_pq_builder = ivf_pq_builder.target_partition_size(target_partition_size);
        }
        if let Some(num_sub_vectors) = num_sub_vectors {
            ivf_pq_builder = ivf_pq_builder.num_sub_vectors(num_sub_vectors);
        }
        if let Some(num_bits) = num_bits {
            ivf_pq_builder = ivf_pq_builder.num_bits(num_bits);
        }
        if let Some(max_iterations) = max_iterations {
            ivf_pq_builder = ivf_pq_builder.max_iterations(max_iterations);
        }
        if let Some(sample_rate) = sample_rate {
            ivf_pq_builder = ivf_pq_builder.sample_rate(sample_rate);
        }
        Ok(Self {
            inner: Mutex::new(Some(LanceDbIndex::IvfPq(ivf_pq_builder))),
        })
    }

    #[napi(factory)]
    pub fn ivf_rq(
        distance_type: Option<String>,
        num_partitions: Option<u32>,
        num_bits: Option<u32>,
        max_iterations: Option<u32>,
        sample_rate: Option<u32>,
        target_partition_size: Option<u32>,
    ) -> napi::Result<Self> {
        let mut ivf_rq_builder = IvfRqIndexBuilder::default();
        if let Some(distance_type) = distance_type {
            let distance_type = parse_distance_type(distance_type)?;
            ivf_rq_builder = ivf_rq_builder.distance_type(distance_type);
        }
        if let Some(num_partitions) = num_partitions {
            ivf_rq_builder = ivf_rq_builder.num_partitions(num_partitions);
        }
        if let Some(target_partition_size) = target_partition_size {
            ivf_rq_builder = ivf_rq_builder.target_partition_size(target_partition_size);
        }
        if let Some(num_bits) = num_bits {
            ivf_rq_builder = ivf_rq_builder.num_bits(num_bits);
        }
        if let Some(max_iterations) = max_iterations {
            ivf_rq_builder = ivf_rq_builder.max_iterations(max_iterations);
        }
        if let Some(sample_rate) = sample_rate {
            ivf_rq_builder = ivf_rq_builder.sample_rate(sample_rate);
        }
        Ok(Self {
            inner: Mutex::new(Some(LanceDbIndex::IvfRq(ivf_rq_builder))),
        })
    }

    #[napi(factory)]
    pub fn ivf_sq(
        distance_type: Option<String>,
        num_partitions: Option<u32>,
        max_iterations: Option<u32>,
        sample_rate: Option<u32>,
        target_partition_size: Option<u32>,
    ) -> napi::Result<Self> {
        let mut ivf_sq_builder = IvfSqIndexBuilder::default();
        if let Some(distance_type) = distance_type {
            let distance_type = parse_distance_type(distance_type)?;
            ivf_sq_builder = ivf_sq_builder.distance_type(distance_type);
        }
        if let Some(num_partitions) = num_partitions {
            ivf_sq_builder = ivf_sq_builder.num_partitions(num_partitions);
        }
        if let Some(target_partition_size) = target_partition_size {
            ivf_sq_builder = ivf_sq_builder.target_partition_size(target_partition_size);
        }
        if let Some(max_iterations) = max_iterations {
            ivf_sq_builder = ivf_sq_builder.max_iterations(max_iterations);
        }
        if let Some(sample_rate) = sample_rate {
            ivf_sq_builder = ivf_sq_builder.sample_rate(sample_rate);
        }
        Ok(Self {
            inner: Mutex::new(Some(LanceDbIndex::IvfSq(ivf_sq_builder))),
        })
    }

    #[napi(factory)]
    pub fn ivf_flat(
        distance_type: Option<String>,
        num_partitions: Option<u32>,
        max_iterations: Option<u32>,
        sample_rate: Option<u32>,
        target_partition_size: Option<u32>,
    ) -> napi::Result<Self> {
        let mut ivf_flat_builder = IvfFlatIndexBuilder::default();
        if let Some(distance_type) = distance_type {
            let distance_type = parse_distance_type(distance_type)?;
            ivf_flat_builder = ivf_flat_builder.distance_type(distance_type);
        }
        if let Some(num_partitions) = num_partitions {
            ivf_flat_builder = ivf_flat_builder.num_partitions(num_partitions);
        }
        if let Some(target_partition_size) = target_partition_size {
            ivf_flat_builder = ivf_flat_builder.target_partition_size(target_partition_size);
        }
        if let Some(max_iterations) = max_iterations {
            ivf_flat_builder = ivf_flat_builder.max_iterations(max_iterations);
        }
        if let Some(sample_rate) = sample_rate {
            ivf_flat_builder = ivf_flat_builder.sample_rate(sample_rate);
        }
        Ok(Self {
            inner: Mutex::new(Some(LanceDbIndex::IvfFlat(ivf_flat_builder))),
        })
    }

    #[napi(factory)]
    pub fn btree() -> Self {
        Self {
            inner: Mutex::new(Some(LanceDbIndex::BTree(BTreeIndexBuilder::default()))),
        }
    }

    #[napi(factory)]
    pub fn bitmap() -> Self {
        Self {
            inner: Mutex::new(Some(LanceDbIndex::Bitmap(Default::default()))),
        }
    }

    #[napi(factory)]
    pub fn label_list() -> Self {
        Self {
            inner: Mutex::new(Some(LanceDbIndex::LabelList(Default::default()))),
        }
    }

    #[napi(factory)]
    pub fn fm() -> Self {
        Self {
            inner: Mutex::new(Some(LanceDbIndex::Fm(FmIndexBuilder::default()))),
        }
    }

    /// `params_json`, if set, must be a string holding a JSON object.
    #[napi(factory)]
    pub fn plugin(index_type: String, params_json: Option<String>) -> napi::Result<Self> {
        let mut builder = PluginIndexBuilder::new(index_type).default_error()?;
        if let Some(params_json) = params_json {
            builder = builder.params_json(params_json).default_error()?;
        }
        Ok(Self {
            inner: Mutex::new(Some(LanceDbIndex::Plugin(builder))),
        })
    }

    #[napi(factory)]
    pub fn rtree(page_size: Option<u32>) -> napi::Result<Self> {
        let mut builder = RTreeIndexBuilder::default();
        if let Some(page_size) = page_size {
            builder = builder.page_size(page_size).default_error()?;
        }
        Ok(Self {
            inner: Mutex::new(Some(LanceDbIndex::RTree(builder))),
        })
    }

    /// Create a ZoneMap index using the defaults in [`ZoneMapIndexBuilder`].
    #[napi(factory)]
    pub fn zone_map() -> Self {
        Self {
            inner: Mutex::new(Some(LanceDbIndex::ZoneMap(ZoneMapIndexBuilder::default()))),
        }
    }

    /// Create a Bloom filter index with validated [`BloomFilterIndexBuilder`] options.
    #[napi(factory)]
    pub fn bloom_filter(
        number_of_items: Option<f64>,
        probability: Option<f64>,
    ) -> napi::Result<Self> {
        let mut opts = BloomFilterIndexBuilder::default();
        if let Some(number_of_items) = number_of_items {
            // JavaScript numbers must be losslessly representable before conversion to u64.
            if number_of_items.fract() != 0.0
                || !(1.0..=9_007_199_254_740_991.0).contains(&number_of_items)
            {
                return Err(napi::Error::from_reason(
                    "BloomFilter numberOfItems must be a positive safe integer",
                ));
            }
            opts = opts
                .number_of_items(number_of_items as u64)
                .default_error()?;
        }
        if let Some(probability) = probability {
            opts = opts.probability(probability).default_error()?;
        }
        Ok(Self {
            inner: Mutex::new(Some(LanceDbIndex::BloomFilter(opts))),
        })
    }

    /// Create an NGram index using the defaults in [`NGramIndexBuilder`].
    #[napi(factory)]
    pub fn ngram() -> Self {
        Self {
            inner: Mutex::new(Some(LanceDbIndex::NGram(NGramIndexBuilder::default()))),
        }
    }

    #[napi(factory)]
    #[allow(clippy::too_many_arguments)]
    pub fn fts(
        with_position: Option<bool>,
        base_tokenizer: Option<String>,
        language: Option<String>,
        max_token_length: Option<u32>,
        lower_case: Option<bool>,
        stem: Option<bool>,
        remove_stop_words: Option<bool>,
        custom_stop_words: Option<Vec<String>>,
        ascii_folding: Option<bool>,
        ngram_min_length: Option<u32>,
        ngram_max_length: Option<u32>,
        prefix_only: Option<bool>,
        block_size: Option<u32>,
        analyzer: Option<String>,
        split_identifiers: Option<bool>,
        split_on_numerics: Option<bool>,
        preserve_original: Option<bool>,
        index_operators: Option<bool>,
        document_granularity: Option<String>,
    ) -> napi::Result<Self> {
        let mut opts = FtsIndexBuilder::default();
        if let Some(granularity) = document_granularity {
            opts = opts.document_granularity(parse_document_granularity(&granularity)?);
        }
        if let Some(with_position) = with_position {
            opts = opts.with_position(with_position);
        }
        let code_options = CodeAnalyzerOptions {
            analyzer,
            split_identifiers,
            split_on_numerics,
            preserve_original,
            index_operators,
        };
        if let Some(base_tokenizer) = code_options.resolve_base_tokenizer(base_tokenizer)? {
            opts = opts.base_tokenizer(base_tokenizer);
        }
        opts = code_options.apply(opts);
        if let Some(language) = language {
            opts = opts.language(&language).map_err(|_| {
                napi::Error::from_reason(format!(
                    "LanceDB does not support the requested language: '{}'",
                    language
                ))
            })?;
        }
        if let Some(max_token_length) = max_token_length {
            opts = opts.max_token_length(Some(max_token_length as usize));
        }
        if let Some(lower_case) = lower_case {
            opts = opts.lower_case(lower_case);
        }
        if let Some(stem) = stem {
            opts = opts.stem(stem);
        }
        if let Some(remove_stop_words) = remove_stop_words {
            opts = opts.remove_stop_words(remove_stop_words);
        }
        opts = opts.custom_stop_words(custom_stop_words);
        if let Some(ascii_folding) = ascii_folding {
            opts = opts.ascii_folding(ascii_folding);
        }
        if let Some(ngram_min_length) = ngram_min_length {
            opts = opts.ngram_min_length(ngram_min_length);
        }
        if let Some(ngram_max_length) = ngram_max_length {
            opts = opts.ngram_max_length(ngram_max_length);
        }
        if let Some(prefix_only) = prefix_only {
            opts = opts.ngram_prefix_only(prefix_only);
        }
        if let Some(block_size) = block_size {
            opts = opts
                .block_size(block_size as usize)
                .map_err(|err| napi::Error::from_reason(err.to_string()))?;
        }

        Ok(Self {
            inner: Mutex::new(Some(LanceDbIndex::FTS(opts))),
        })
    }

    #[napi(factory)]
    #[allow(clippy::too_many_arguments)]
    pub fn hnsw_pq(
        distance_type: Option<String>,
        num_partitions: Option<u32>,
        num_sub_vectors: Option<u32>,
        max_iterations: Option<u32>,
        sample_rate: Option<u32>,
        m: Option<u32>,
        ef_construction: Option<u32>,
        target_partition_size: Option<u32>,
        num_bits: Option<u32>,
    ) -> napi::Result<Self> {
        let mut hnsw_pq_builder = IvfHnswPqIndexBuilder::default();
        if let Some(distance_type) = distance_type {
            let distance_type = parse_distance_type(distance_type)?;
            hnsw_pq_builder = hnsw_pq_builder.distance_type(distance_type);
        }
        if let Some(num_partitions) = num_partitions {
            hnsw_pq_builder = hnsw_pq_builder.num_partitions(num_partitions);
        }
        if let Some(target_partition_size) = target_partition_size {
            hnsw_pq_builder = hnsw_pq_builder.target_partition_size(target_partition_size);
        }
        if let Some(num_sub_vectors) = num_sub_vectors {
            hnsw_pq_builder = hnsw_pq_builder.num_sub_vectors(num_sub_vectors);
        }
        if let Some(num_bits) = num_bits {
            hnsw_pq_builder = hnsw_pq_builder.num_bits(num_bits);
        }
        if let Some(max_iterations) = max_iterations {
            hnsw_pq_builder = hnsw_pq_builder.max_iterations(max_iterations);
        }
        if let Some(sample_rate) = sample_rate {
            hnsw_pq_builder = hnsw_pq_builder.sample_rate(sample_rate);
        }
        if let Some(m) = m {
            hnsw_pq_builder = hnsw_pq_builder.num_edges(m);
        }
        if let Some(ef_construction) = ef_construction {
            hnsw_pq_builder = hnsw_pq_builder.ef_construction(ef_construction);
        }
        Ok(Self {
            inner: Mutex::new(Some(LanceDbIndex::IvfHnswPq(hnsw_pq_builder))),
        })
    }

    #[napi(factory)]
    pub fn hnsw_sq(
        distance_type: Option<String>,
        num_partitions: Option<u32>,
        max_iterations: Option<u32>,
        sample_rate: Option<u32>,
        m: Option<u32>,
        ef_construction: Option<u32>,
        target_partition_size: Option<u32>,
    ) -> napi::Result<Self> {
        let mut hnsw_sq_builder = IvfHnswSqIndexBuilder::default();
        if let Some(distance_type) = distance_type {
            let distance_type = parse_distance_type(distance_type)?;
            hnsw_sq_builder = hnsw_sq_builder.distance_type(distance_type);
        }
        if let Some(num_partitions) = num_partitions {
            hnsw_sq_builder = hnsw_sq_builder.num_partitions(num_partitions);
        }
        if let Some(target_partition_size) = target_partition_size {
            hnsw_sq_builder = hnsw_sq_builder.target_partition_size(target_partition_size);
        }
        if let Some(max_iterations) = max_iterations {
            hnsw_sq_builder = hnsw_sq_builder.max_iterations(max_iterations);
        }
        if let Some(sample_rate) = sample_rate {
            hnsw_sq_builder = hnsw_sq_builder.sample_rate(sample_rate);
        }
        if let Some(m) = m {
            hnsw_sq_builder = hnsw_sq_builder.num_edges(m);
        }
        if let Some(ef_construction) = ef_construction {
            hnsw_sq_builder = hnsw_sq_builder.ef_construction(ef_construction);
        }
        Ok(Self {
            inner: Mutex::new(Some(LanceDbIndex::IvfHnswSq(hnsw_sq_builder))),
        })
    }
}

/// One index build progress event, delivered to the JS callback passed to
/// `Table.createIndex` or `Table.createIndexAsync`.
#[napi(object)]
#[derive(Clone, Debug)]
pub struct IndexBuildProgressInfo {
    /// `"start"`, `"progress"`, or `"complete"`.
    pub event: String,
    /// The build stage, such as `"train_ivf"`.
    pub stage: String,
    /// Work completed in this stage, if known.
    pub completed: Option<i64>,
    /// Total work in this stage, if known.
    pub total: Option<i64>,
    /// Unit of `completed` and `total`, such as `"iterations"`, if known.
    pub unit: Option<String>,
}

pub type IndexProgressFn =
    ThreadsafeFunction<IndexBuildProgressInfo, (), IndexBuildProgressInfo, Status, false>;

#[derive(Clone, Debug, Default)]
struct IndexStageProgress {
    completed: Option<u64>,
    total: Option<u64>,
    unit: Option<String>,
}

/// Forwards Embedded index build progress to a JS callback.
///
/// Each stage's total and unit are kept from its start event, so updates and
/// completion carry them too. Completion carries the last reported count.
pub struct JsIndexBuildProgress {
    callback: IndexProgressFn,
    stages: Mutex<HashMap<String, IndexStageProgress>>,
}

impl JsIndexBuildProgress {
    pub fn new(callback: IndexProgressFn) -> Self {
        Self {
            callback,
            stages: Mutex::default(),
        }
    }

    async fn report(&self, event: &str, stage: &str, progress: IndexStageProgress) {
        let payload = IndexBuildProgressInfo {
            event: event.to_string(),
            stage: stage.to_string(),
            completed: progress.completed.map(|n| n as i64),
            total: progress.total.map(|n| n as i64),
            unit: progress.unit,
        };
        // Wait for the JS callback so events arrive in order before the build
        // finishes. The JS wrapper catches errors from the user's callback;
        // `call_async_catch` turns anything that still escapes into an `Err`
        // instead of a fatal process exception, so it is only logged.
        if let Err(error) = self.callback.call_async_catch(payload).await {
            log::warn!("index progress callback error: {error}");
        }
    }
}

impl std::fmt::Debug for JsIndexBuildProgress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JsIndexBuildProgress")
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl IndexBuildProgress for JsIndexBuildProgress {
    async fn stage_start(
        &self,
        stage: &str,
        total: Option<u64>,
        unit: &str,
    ) -> lance_core::Result<()> {
        let progress = IndexStageProgress {
            completed: Some(0),
            total,
            unit: (!unit.is_empty()).then(|| unit.to_string()),
        };
        self.stages
            .lock()
            .unwrap()
            .insert(stage.to_string(), progress.clone());
        self.report("start", stage, progress).await;
        Ok(())
    }

    async fn stage_progress(&self, stage: &str, completed: u64) -> lance_core::Result<()> {
        let progress = {
            let mut stages = self.stages.lock().unwrap();
            let current = stages.entry(stage.to_string()).or_default();
            current.completed = Some(completed);
            current.clone()
        };
        self.report("progress", stage, progress).await;
        Ok(())
    }

    async fn stage_complete(&self, stage: &str) -> lance_core::Result<()> {
        let progress = self
            .stages
            .lock()
            .unwrap()
            .remove(stage)
            .unwrap_or_default();
        self.report("complete", stage, progress).await;
        Ok(())
    }
}
