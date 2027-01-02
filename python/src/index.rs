// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{collections::HashMap, sync::Mutex};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use lance_index::progress::IndexBuildProgress;
use lancedb::index::vector::{
    IvfFlatIndexBuilder, IvfHnswFlatIndexBuilder, IvfHnswPqIndexBuilder, IvfHnswSqIndexBuilder,
    IvfPqIndexBuilder, IvfRqIndexBuilder, IvfSqIndexBuilder,
};
use lancedb::index::{
    Index as LanceDbIndex, IndexType,
    scalar::{
        BTreeIndexBuilder, BloomFilterIndexBuilder, DocumentGranularity, FmIndexBuilder,
        FtsIndexBuilder, NGramIndexBuilder, PluginIndexBuilder, RTreeIndexBuilder,
        ZoneMapIndexBuilder,
    },
};
use pyo3::IntoPyObject;
use pyo3::types::PyStringMethods;
use pyo3::{
    Bound, FromPyObject, Py, PyAny, PyResult, Python,
    exceptions::{PyKeyError, PyValueError},
    intern, pyclass, pymethods,
    types::{PyAnyMethods, PyDict, PyDictMethods, PyString},
};

use crate::util::parse_distance_type;

#[derive(Clone, Debug, Default)]
struct IndexStageProgress {
    completed: Option<u64>,
    total: Option<u64>,
    unit: Option<String>,
}

#[derive(Debug)]
pub(crate) struct PyIndexBuildProgress {
    callback: Py<PyAny>,
    stages: Mutex<HashMap<String, IndexStageProgress>>,
}

impl PyIndexBuildProgress {
    pub(crate) fn new(callback: Py<PyAny>) -> Self {
        Self {
            callback,
            stages: Mutex::default(),
        }
    }

    fn report(&self, event: &str, stage: &str, progress: IndexStageProgress) {
        Python::attach(|py| {
            let result: PyResult<()> = (|| {
                let payload = PyDict::new(py);
                payload.set_item("event", event)?;
                payload.set_item("stage", stage)?;
                payload.set_item("completed", progress.completed)?;
                payload.set_item("total", progress.total)?;
                payload.set_item("unit", progress.unit.as_deref())?;
                self.callback.call1(py, (payload,))?;
                Ok(())
            })();
            if let Err(error) = result {
                log::warn!("index progress callback error: {error}");
            }
        });
    }
}

#[async_trait]
impl IndexBuildProgress for PyIndexBuildProgress {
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
        self.report("start", stage, progress);
        Ok(())
    }

    async fn stage_progress(&self, stage: &str, completed: u64) -> lance_core::Result<()> {
        let progress = {
            let mut stages = self.stages.lock().unwrap();
            let current = stages.entry(stage.to_string()).or_default();
            current.completed = Some(completed);
            current.clone()
        };
        self.report("progress", stage, progress);
        Ok(())
    }

    async fn stage_complete(&self, stage: &str) -> lance_core::Result<()> {
        let progress = self
            .stages
            .lock()
            .unwrap()
            .remove(stage)
            .unwrap_or_default();
        self.report("complete", stage, progress);
        Ok(())
    }
}

pub fn class_name(ob: &'_ Bound<'_, PyAny>) -> PyResult<String> {
    let full_name = ob
        .getattr(intern!(ob.py(), "__class__"))?
        .getattr(intern!(ob.py(), "__name__"))?;
    let full_name = full_name.cast::<PyString>()?.to_string_lossy();

    match full_name.rsplit_once('.') {
        Some((_, name)) => Ok(name.to_string()),
        None => Ok(full_name.to_string()),
    }
}

/// Code-analyzer options shared by `FTS` and `tokenize`.
#[derive(Default)]
pub struct CodeAnalyzerOptions {
    pub analyzer: Option<String>,
    pub split_identifiers: Option<bool>,
    pub split_on_numerics: Option<bool>,
    pub preserve_original: Option<bool>,
    pub index_operators: Option<bool>,
}

impl CodeAnalyzerOptions {
    /// Check the options against the requested base tokenizer and return the
    /// base tokenizer to use. `analyzer="code"` selects the code tokenizer when
    /// `base_tokenizer` is left at its default of `"simple"`.
    pub fn resolve_base_tokenizer(&self, base_tokenizer: String) -> PyResult<String> {
        let uses_code = match self.analyzer.as_deref() {
            None | Some("text") => base_tokenizer == "code",
            Some("code") => true,
            Some(other) => {
                return Err(PyValueError::new_err(format!(
                    "analyzer must be 'text' or 'code', got '{other}'"
                )));
            }
        };
        match self.analyzer.as_deref() {
            Some("text") if base_tokenizer == "code" => {
                return Err(PyValueError::new_err(
                    "base_tokenizer='code' requires analyzer='code'",
                ));
            }
            Some("code") if base_tokenizer != "code" && base_tokenizer != "simple" => {
                return Err(PyValueError::new_err(format!(
                    "analyzer='code' requires base_tokenizer='code', got '{base_tokenizer}'"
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
        if !uses_code && flags.into_iter().flatten().any(|value| value) {
            return Err(PyValueError::new_err(
                "split_identifiers, split_on_numerics, preserve_original and \
                 index_operators require analyzer='code'",
            ));
        }
        Ok(if uses_code {
            "code".to_string()
        } else {
            base_tokenizer
        })
    }

    /// Apply the explicit flags on top of the tokenizer defaults.
    pub fn apply(&self, mut params: FtsIndexBuilder) -> FtsIndexBuilder {
        if let Some(value) = self.split_identifiers {
            params = params.split_identifiers(value);
        }
        if let Some(value) = self.split_on_numerics {
            params = params.split_on_numerics(value);
        }
        if let Some(value) = self.preserve_original {
            params = params.preserve_original(value);
        }
        if let Some(value) = self.index_operators {
            params = params.index_operators(value);
        }
        params
    }
}

pub fn extract_index_params(source: &Option<Bound<'_, PyAny>>) -> PyResult<LanceDbIndex> {
    if let Some(source) = source {
        match class_name(source)?.as_str() {
            "BTree" => Ok(LanceDbIndex::BTree(BTreeIndexBuilder::default())),
            "Bitmap" => Ok(LanceDbIndex::Bitmap(Default::default())),
            "LabelList" => Ok(LanceDbIndex::LabelList(Default::default())),
            "Fm" => Ok(LanceDbIndex::Fm(FmIndexBuilder::default())),
            "NGram" => Ok(LanceDbIndex::NGram(NGramIndexBuilder::default())),
            "ZoneMap" => Ok(LanceDbIndex::ZoneMap(ZoneMapIndexBuilder::default())),
            "RTree" => {
                let params = source.extract::<RTreeParams>()?;
                let mut builder = RTreeIndexBuilder::default();
                if let Some(page_size) = params.page_size {
                    builder = builder
                        .page_size(page_size)
                        .map_err(|err| PyValueError::new_err(err.to_string()))?;
                }
                Ok(LanceDbIndex::RTree(builder))
            }
            "ScalarPlugin" => {
                let params = source.extract::<ScalarPluginParams>()?;
                let invalid = |err: lancedb::Error| PyValueError::new_err(err.to_string());
                let mut builder = PluginIndexBuilder::new(params.index_type).map_err(invalid)?;
                if let Some(json) = params.params_json {
                    builder = builder.params_json(json).map_err(invalid)?;
                }
                Ok(LanceDbIndex::Plugin(builder))
            }
            "BloomFilter" => {
                let params = source.extract::<BloomFilterParams>()?;
                let mut bloom_filter_builder = BloomFilterIndexBuilder::default();
                if let Some(number_of_items) = params.number_of_items {
                    bloom_filter_builder = bloom_filter_builder
                        .number_of_items(number_of_items)
                        .map_err(|err| PyValueError::new_err(err.to_string()))?;
                }
                if let Some(probability) = params.probability {
                    bloom_filter_builder = bloom_filter_builder
                        .probability(probability)
                        .map_err(|err| PyValueError::new_err(err.to_string()))?;
                }
                Ok(LanceDbIndex::BloomFilter(bloom_filter_builder))
            }
            "FTS" => {
                let params = source.extract::<FtsParams>()?;
                let code_options = CodeAnalyzerOptions {
                    analyzer: params.analyzer,
                    split_identifiers: params.split_identifiers,
                    split_on_numerics: params.split_on_numerics,
                    preserve_original: params.preserve_original,
                    index_operators: params.index_operators,
                };
                let base_tokenizer = code_options.resolve_base_tokenizer(params.base_tokenizer)?;
                let mut inner_opts = FtsIndexBuilder::default()
                    .base_tokenizer(base_tokenizer)
                    .language(&params.language)
                    .map_err(|_| {
                        PyValueError::new_err(format!(
                            "LanceDB does not support the requested language: '{}'",
                            params.language
                        ))
                    })?
                    .with_position(params.with_position)
                    .lower_case(params.lower_case)
                    .max_token_length(params.max_token_length)
                    .ascii_folding(params.ascii_folding)
                    .ngram_min_length(params.ngram_min_length)
                    .ngram_max_length(params.ngram_max_length)
                    .ngram_prefix_only(params.prefix_only)
                    .custom_stop_words(params.custom_stop_words)
                    .document_granularity(
                        DocumentGranularity::try_from(params.document_granularity.as_str())
                            .map_err(|err| PyValueError::new_err(err.to_string()))?,
                    );
                if let Some(stem) = params.stem {
                    inner_opts = inner_opts.stem(stem);
                }
                if let Some(remove_stop_words) = params.remove_stop_words {
                    inner_opts = inner_opts.remove_stop_words(remove_stop_words);
                }
                if let Some(memory_limit) = params.memory_limit {
                    inner_opts = inner_opts.memory_limit_mb(memory_limit);
                }
                if let Some(num_workers) = params.num_workers {
                    inner_opts = inner_opts.num_workers(num_workers);
                }
                let inner_opts = code_options.apply(inner_opts);
                let inner_opts = inner_opts
                    .block_size(params.block_size)
                    .map_err(|err| PyValueError::new_err(err.to_string()))?;
                Ok(LanceDbIndex::FTS(inner_opts))
            }
            "IvfFlat" => {
                let params = source.extract::<IvfFlatParams>()?;
                let distance_type = parse_distance_type(params.distance_type)?;
                let mut ivf_flat_builder = IvfFlatIndexBuilder::default()
                    .distance_type(distance_type)
                    .max_iterations(params.max_iterations)
                    .sample_rate(params.sample_rate);
                if let Some(num_partitions) = params.num_partitions {
                    ivf_flat_builder = ivf_flat_builder.num_partitions(num_partitions);
                }
                if let Some(target_partition_size) = params.target_partition_size {
                    ivf_flat_builder =
                        ivf_flat_builder.target_partition_size(target_partition_size);
                }
                Ok(LanceDbIndex::IvfFlat(ivf_flat_builder))
            }
            "IvfPq" => {
                let params = source.extract::<IvfPqParams>()?;
                let distance_type = parse_distance_type(params.distance_type)?;
                let mut ivf_pq_builder = IvfPqIndexBuilder::default()
                    .distance_type(distance_type)
                    .max_iterations(params.max_iterations)
                    .sample_rate(params.sample_rate)
                    .num_bits(params.num_bits);
                if let Some(num_partitions) = params.num_partitions {
                    ivf_pq_builder = ivf_pq_builder.num_partitions(num_partitions);
                }
                if let Some(target_partition_size) = params.target_partition_size {
                    ivf_pq_builder = ivf_pq_builder.target_partition_size(target_partition_size);
                }
                if let Some(num_sub_vectors) = params.num_sub_vectors {
                    ivf_pq_builder = ivf_pq_builder.num_sub_vectors(num_sub_vectors);
                }
                Ok(LanceDbIndex::IvfPq(ivf_pq_builder))
            }
            "IvfSq" => {
                let params = source.extract::<IvfSqParams>()?;
                let distance_type = parse_distance_type(params.distance_type)?;
                let mut ivf_sq_builder = IvfSqIndexBuilder::default()
                    .distance_type(distance_type)
                    .max_iterations(params.max_iterations)
                    .sample_rate(params.sample_rate);
                if let Some(num_partitions) = params.num_partitions {
                    ivf_sq_builder = ivf_sq_builder.num_partitions(num_partitions);
                }
                if let Some(target_partition_size) = params.target_partition_size {
                    ivf_sq_builder = ivf_sq_builder.target_partition_size(target_partition_size);
                }
                Ok(LanceDbIndex::IvfSq(ivf_sq_builder))
            }
            "IvfRq" => {
                let params = source.extract::<IvfRqParams>()?;
                let distance_type = parse_distance_type(params.distance_type)?;
                let mut ivf_rq_builder = IvfRqIndexBuilder::default()
                    .distance_type(distance_type)
                    .max_iterations(params.max_iterations)
                    .sample_rate(params.sample_rate);
                if let Some(num_bits) = params.num_bits {
                    ivf_rq_builder = ivf_rq_builder.num_bits(num_bits);
                }
                if let Some(num_partitions) = params.num_partitions {
                    ivf_rq_builder = ivf_rq_builder.num_partitions(num_partitions);
                }
                if let Some(target_partition_size) = params.target_partition_size {
                    ivf_rq_builder = ivf_rq_builder.target_partition_size(target_partition_size);
                }
                Ok(LanceDbIndex::IvfRq(ivf_rq_builder))
            }
            "HnswPq" => {
                let params = source.extract::<IvfHnswPqParams>()?;
                let distance_type = parse_distance_type(params.distance_type)?;
                let mut hnsw_pq_builder = IvfHnswPqIndexBuilder::default()
                    .distance_type(distance_type)
                    .max_iterations(params.max_iterations)
                    .sample_rate(params.sample_rate)
                    .num_edges(params.m)
                    .ef_construction(params.ef_construction)
                    .num_bits(params.num_bits);
                if let Some(num_partitions) = params.num_partitions {
                    hnsw_pq_builder = hnsw_pq_builder.num_partitions(num_partitions);
                }
                if let Some(target_partition_size) = params.target_partition_size {
                    hnsw_pq_builder = hnsw_pq_builder.target_partition_size(target_partition_size);
                }
                if let Some(num_sub_vectors) = params.num_sub_vectors {
                    hnsw_pq_builder = hnsw_pq_builder.num_sub_vectors(num_sub_vectors);
                }
                Ok(LanceDbIndex::IvfHnswPq(hnsw_pq_builder))
            }
            "HnswSq" => {
                let params = source.extract::<IvfHnswSqParams>()?;
                let distance_type = parse_distance_type(params.distance_type)?;
                let mut hnsw_sq_builder = IvfHnswSqIndexBuilder::default()
                    .distance_type(distance_type)
                    .max_iterations(params.max_iterations)
                    .sample_rate(params.sample_rate)
                    .num_edges(params.m)
                    .ef_construction(params.ef_construction);
                if let Some(num_partitions) = params.num_partitions {
                    hnsw_sq_builder = hnsw_sq_builder.num_partitions(num_partitions);
                }
                if let Some(target_partition_size) = params.target_partition_size {
                    hnsw_sq_builder = hnsw_sq_builder.target_partition_size(target_partition_size);
                }
                Ok(LanceDbIndex::IvfHnswSq(hnsw_sq_builder))
            }
            "HnswFlat" => {
                let params = source.extract::<IvfHnswFlatParams>()?;
                let distance_type = parse_distance_type(params.distance_type)?;
                let mut hnsw_flat_builder = IvfHnswFlatIndexBuilder::default()
                    .distance_type(distance_type)
                    .max_iterations(params.max_iterations)
                    .sample_rate(params.sample_rate)
                    .num_edges(params.m)
                    .ef_construction(params.ef_construction);
                if let Some(num_partitions) = params.num_partitions {
                    hnsw_flat_builder = hnsw_flat_builder.num_partitions(num_partitions);
                }
                if let Some(target_partition_size) = params.target_partition_size {
                    hnsw_flat_builder =
                        hnsw_flat_builder.target_partition_size(target_partition_size);
                }
                Ok(LanceDbIndex::IvfHnswFlat(hnsw_flat_builder))
            }
            not_supported => Err(PyValueError::new_err(format!(
                "Invalid index type '{}'.  Must be one of BTree, Bitmap, LabelList, Fm, NGram, ZoneMap, RTree, ScalarPlugin, BloomFilter, FTS, IvfPq, IvfSq, IvfHnswPq, IvfHnswSq, or IvfHnswFlat",
                not_supported
            ))),
        }
    } else {
        Ok(LanceDbIndex::Auto)
    }
}

#[derive(FromPyObject)]
struct ScalarPluginParams {
    index_type: String,
    #[pyo3(attribute("_params_json"))]
    params_json: Option<String>,
}

#[derive(FromPyObject)]
struct FtsParams {
    with_position: bool,
    base_tokenizer: String,
    language: String,
    max_token_length: Option<usize>,
    lower_case: bool,
    stem: Option<bool>,
    remove_stop_words: Option<bool>,
    custom_stop_words: Option<Vec<String>>,
    ascii_folding: bool,
    ngram_min_length: u32,
    ngram_max_length: u32,
    prefix_only: bool,
    block_size: usize,
    memory_limit: Option<u64>,
    num_workers: Option<usize>,
    document_granularity: String,
    analyzer: Option<String>,
    split_identifiers: Option<bool>,
    split_on_numerics: Option<bool>,
    preserve_original: Option<bool>,
    index_operators: Option<bool>,
}

#[derive(FromPyObject)]
struct RTreeParams {
    page_size: Option<u32>,
}

#[derive(FromPyObject)]
struct BloomFilterParams {
    number_of_items: Option<u64>,
    probability: Option<f64>,
}

#[derive(FromPyObject)]
struct IvfFlatParams {
    distance_type: String,
    num_partitions: Option<u32>,
    max_iterations: u32,
    sample_rate: u32,
    target_partition_size: Option<u32>,
}

#[derive(FromPyObject)]
struct IvfPqParams {
    distance_type: String,
    num_partitions: Option<u32>,
    num_sub_vectors: Option<u32>,
    num_bits: u32,
    max_iterations: u32,
    sample_rate: u32,
    target_partition_size: Option<u32>,
}

#[derive(FromPyObject)]
struct IvfSqParams {
    distance_type: String,
    num_partitions: Option<u32>,
    max_iterations: u32,
    sample_rate: u32,
    target_partition_size: Option<u32>,
}

#[derive(FromPyObject)]
struct IvfRqParams {
    distance_type: String,
    num_partitions: Option<u32>,
    num_bits: Option<u32>,
    max_iterations: u32,
    sample_rate: u32,
    target_partition_size: Option<u32>,
}

#[derive(FromPyObject)]
struct IvfHnswPqParams {
    distance_type: String,
    num_partitions: Option<u32>,
    num_sub_vectors: Option<u32>,
    num_bits: u32,
    max_iterations: u32,
    sample_rate: u32,
    m: u32,
    ef_construction: u32,
    target_partition_size: Option<u32>,
}

#[derive(FromPyObject)]
struct IvfHnswSqParams {
    distance_type: String,
    num_partitions: Option<u32>,
    max_iterations: u32,
    sample_rate: u32,
    m: u32,
    ef_construction: u32,
    target_partition_size: Option<u32>,
}

#[derive(FromPyObject)]
struct IvfHnswFlatParams {
    distance_type: String,
    num_partitions: Option<u32>,
    max_iterations: u32,
    sample_rate: u32,
    m: u32,
    ef_construction: u32,
    target_partition_size: Option<u32>,
}

#[pyclass(module = "lancedb._lancedb", get_all)]
/// A description of an index currently configured on a column
pub struct IndexConfig {
    /// The type of the index
    pub index_type: String,
    /// The columns in the index
    ///
    /// Currently this is always a list of size 1.  In the future there may
    /// be more columns to represent composite indices.
    pub columns: Vec<String>,
    /// Name of the index.
    pub name: String,
    /// The UUID of the first segment of the index.
    pub index_uuid: Option<String>,
    /// The protobuf type URL, a precise type identifier for the index.
    pub type_url: Option<String>,
    /// When the index was created.
    pub created_at: Option<DateTime<Utc>>,
    /// The number of rows indexed, across all segments.
    pub num_indexed_rows: Option<u64>,
    /// The number of rows not yet covered by this index.
    pub num_unindexed_rows: Option<u64>,
    /// The total size in bytes of all index files across all segments.
    pub size_bytes: Option<u64>,
    /// The number of segments that make up the index.
    pub num_segments: Option<u32>,
    /// The on-disk index format version.
    pub index_version: Option<i32>,
    /// The result domain across all segments: row_id, row_address, or mixed.
    pub index_domain: Option<String>,
    /// Index-type-specific details parsed as a Python object (dict, list, etc.).
    ///
    /// Falls back to a raw string if JSON parsing fails. `None` when unavailable.
    pub index_details: Option<Py<PyAny>>,
}

#[pymethods]
impl IndexConfig {
    pub fn __repr__(&self, py: Python<'_>) -> String {
        let mut fields = vec![
            format!("name={:?}", self.name),
            format!("index_type={:?}", self.index_type),
            format!("columns={:?}", self.columns),
        ];
        if let Some(v) = &self.index_uuid {
            fields.push(format!("index_uuid={:?}", v));
        }
        if let Some(v) = &self.type_url {
            fields.push(format!("type_url={:?}", v));
        }
        if let Some(v) = self.created_at {
            // Render the datetime's own Python repr so the value round-trips,
            // falling back to RFC 3339 if the conversion ever fails.
            let rendered = v
                .into_pyobject(py)
                .ok()
                .and_then(|obj| obj.into_any().repr().ok())
                .map(|r| r.to_string())
                .unwrap_or_else(|| v.to_rfc3339());
            fields.push(format!("created_at={}", rendered));
        }
        if let Some(v) = self.num_indexed_rows {
            fields.push(format!("num_indexed_rows={}", fmt_thousands(v)));
        }
        if let Some(v) = self.num_unindexed_rows {
            fields.push(format!("num_unindexed_rows={}", fmt_thousands(v)));
        }
        if let Some(v) = self.size_bytes {
            fields.push(format!("size_bytes={}", fmt_thousands(v)));
        }
        if let Some(v) = self.num_segments {
            fields.push(format!("num_segments={}", v));
        }
        if let Some(v) = self.index_version {
            fields.push(format!("index_version={}", v));
        }
        if let Some(v) = &self.index_domain {
            fields.push(format!("index_domain={v:?}"));
        }
        if let Some(v) = &self.index_details {
            let details = v
                .bind(py)
                .repr()
                .map(|r| r.to_string())
                .unwrap_or_else(|_| "<unavailable>".to_string());
            fields.push(format!("index_details={}", details));
        }
        format!("IndexConfig({})", fields.join(", "))
    }

    // For backwards-compatibility with the old sync SDK, we also support getting
    // attributes via __getitem__.
    pub fn __getitem__<'a>(&self, key: String, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        match key.as_str() {
            "index_type" => Ok(self.index_type.clone().into_pyobject(py)?.into_any()),
            "columns" => Ok(self.columns.clone().into_pyobject(py)?.into_any()),
            "name" | "index_name" => Ok(self.name.clone().into_pyobject(py)?.into_any()),
            "index_uuid" => Ok(self.index_uuid.clone().into_pyobject(py)?.into_any()),
            "type_url" => Ok(self.type_url.clone().into_pyobject(py)?.into_any()),
            "created_at" => Ok(self.created_at.into_pyobject(py)?.into_any()),
            "num_indexed_rows" => Ok(self.num_indexed_rows.into_pyobject(py)?.into_any()),
            "num_unindexed_rows" => Ok(self.num_unindexed_rows.into_pyobject(py)?.into_any()),
            "size_bytes" => Ok(self.size_bytes.into_pyobject(py)?.into_any()),
            "num_segments" => Ok(self.num_segments.into_pyobject(py)?.into_any()),
            "index_version" => Ok(self.index_version.into_pyobject(py)?.into_any()),
            "index_domain" => Ok(self.index_domain.clone().into_pyobject(py)?.into_any()),
            "index_details" => Ok(self
                .index_details
                .as_ref()
                .map(|obj| obj.clone_ref(py))
                .into_pyobject(py)?
                .into_any()),
            _ => Err(PyKeyError::new_err(format!("Invalid key: {}", key))),
        }
    }
}

/// Format an integer with `_` thousands separators, e.g. `24_500_213`.
///
/// Underscores are valid Python int-literal syntax, so the repr stays
/// copy-pasteable and machine-parseable while remaining readable.
fn fmt_thousands(n: u64) -> String {
    let digits = n.to_string();
    let bytes = digits.as_bytes();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, b) in bytes.iter().enumerate() {
        if i > 0 && (bytes.len() - i).is_multiple_of(3) {
            out.push('_');
        }
        out.push(*b as char);
    }
    out
}

fn parse_index_details(py: Python<'_>, s: String) -> Py<PyAny> {
    let json = py.import("json").expect("json module is always available");
    match json.call_method1("loads", (s.as_str(),)) {
        Ok(obj) => obj.into_any().unbind(),
        Err(_) => s.into_pyobject(py).unwrap().into_any().unbind(),
    }
}

impl IndexConfig {
    pub fn from_lancedb(py: Python<'_>, value: lancedb::index::IndexConfig) -> Self {
        // A registered plugin's type is its display name, such as "MinHashLsh",
        // which `Debug` would render as `Custom("MinHashLsh")`.
        let index_type = match value.index_type {
            IndexType::Custom(name) => name,
            index_type => format!("{index_type:?}"),
        };
        Self {
            index_type,
            columns: value.columns,
            name: value.name,
            index_uuid: value.index_uuid,
            type_url: value.type_url,
            created_at: value.created_at,
            num_indexed_rows: value.num_indexed_rows,
            num_unindexed_rows: value.num_unindexed_rows,
            size_bytes: value.size_bytes,
            num_segments: value.num_segments,
            index_version: value.index_version,
            index_domain: value.index_domain.map(|domain| domain.to_string()),
            index_details: value.index_details.map(|s| parse_index_details(py, s)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pyo3::types::{PyDict, PyDictMethods};
    use serde_json::json;

    #[test]
    fn fts_build_controls_are_forwarded() {
        Python::initialize();
        Python::attach(|py| {
            let locals = PyDict::new(py);
            py.run(
                c"class FTS:
    with_position = True
    base_tokenizer = 'simple'
    language = 'English'
    max_token_length = None
    lower_case = True
    stem = False
    remove_stop_words = False
    custom_stop_words = None
    ascii_folding = False
    ngram_min_length = 3
    ngram_max_length = 3
    prefix_only = False
    block_size = 128
    memory_limit = 2048
    num_workers = 7
    document_granularity = 'row'
    analyzer = None
    split_identifiers = None
    split_on_numerics = None
    preserve_original = None
    index_operators = None

config = FTS()",
                None,
                Some(&locals),
            )
            .unwrap();

            let config = locals.get_item("config").unwrap().unwrap();
            let index = extract_index_params(&Some(config)).unwrap();
            let LanceDbIndex::FTS(params) = index else {
                panic!("expected FTS index parameters");
            };
            let training_json = params.to_training_json().unwrap();

            assert_eq!(training_json.get("memory_limit"), Some(&json!(2048)));
            assert_eq!(training_json.get("num_workers"), Some(&json!(7)));
        });
    }
}
