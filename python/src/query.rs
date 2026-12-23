// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::expr::PyExpr;
use crate::runtime::future_into_py;
use crate::sync_stream::SyncRecordBatchStream;
use crate::util::parse_distance_type;
use crate::{arrow::RecordBatchStream, util::PyLanceDB};
use crate::{error::PythonErrorExt, index::class_name};
use arrow::array::{Array, ArrayData, ArrayRef, AsArray, make_array};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::DataType;
use arrow::pyarrow::FromPyArrow;
use arrow::pyarrow::IntoPyArrow;
use arrow::pyarrow::ToPyArrow;
use futures::TryStreamExt;
use lancedb::ApproxMode;
use lancedb::index::scalar::{
    BooleanQuery, BoostQuery, CombinedFieldsQuery, DocumentGranularity, FtsQuery,
    FullTextSearchQuery, MatchQuery, MultiMatchQuery, Occur, Operator, PhraseQuery,
    apply_fts_query_columns, is_single_quoted_phrase,
};
use lancedb::query::AnalyzePlanDistributedMetrics;
use lancedb::query::QueryExecutionOptions;
use lancedb::query::QueryFilter;
use lancedb::query::{
    ColumnOrdering, ExecutableQuery, Query as LanceDbQuery, Select, TakeQuery as LanceDbTakeQuery,
    VectorQuery as LanceDbVectorQuery,
};
use lancedb::query::{HasQuery, QueryBase};
use lancedb::table::AnyQuery;
use pyo3::Bound;
use pyo3::IntoPyObject;
use pyo3::Py;
use pyo3::PyAny;
use pyo3::PyRef;
use pyo3::PyResult;
use pyo3::Python;
use pyo3::prelude::{PyAnyMethods, PyDictMethods};
use pyo3::pyfunction;
use pyo3::pymethods;
use pyo3::types::PyList;
use pyo3::types::{PyDict, PyString};
use pyo3::{Borrowed, FromPyObject, exceptions::PyRuntimeError};
use pyo3::{PyErr, pyclass};
use pyo3::{exceptions::PyValueError, intern};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ScanMemoryOptions {
    pub(crate) io_buffer_size: Option<u64>,
    pub(crate) batch_readahead: Option<usize>,
    pub(crate) fragment_readahead: Option<usize>,
    pub(crate) batch_size_bytes: Option<u64>,
}

impl ScanMemoryOptions {
    pub(crate) fn apply_to(&self, options: &mut QueryExecutionOptions) {
        options.io_buffer_size = self.io_buffer_size;
        options.batch_readahead = self.batch_readahead;
        options.fragment_readahead = self.fragment_readahead;
        options.batch_size_bytes = self.batch_size_bytes;
    }

    fn set_io_buffer_size(&mut self, size: Option<u64>) -> PyResult<()> {
        if size == Some(0) {
            return Err(PyValueError::new_err(
                "io_buffer_size must be greater than 0",
            ));
        }
        self.io_buffer_size = size;
        Ok(())
    }

    fn set_batch_readahead(&mut self, nbatches: Option<usize>) -> PyResult<()> {
        if nbatches == Some(0) {
            return Err(PyValueError::new_err(
                "batch_readahead must be greater than 0",
            ));
        }
        self.batch_readahead = nbatches;
        Ok(())
    }

    fn set_fragment_readahead(&mut self, nfragments: Option<usize>) -> PyResult<()> {
        if nfragments == Some(0) {
            return Err(PyValueError::new_err(
                "fragment_readahead must be greater than 0",
            ));
        }
        self.fragment_readahead = nfragments;
        Ok(())
    }

    fn set_batch_size_bytes(&mut self, size: Option<u64>) -> PyResult<()> {
        if size == Some(0) {
            return Err(PyValueError::new_err(
                "batch_size_bytes must be greater than 0",
            ));
        }
        self.batch_size_bytes = size;
        Ok(())
    }
}

fn analyze_plan_options(
    distributed_metrics: Option<&str>,
    scan_memory: ScanMemoryOptions,
) -> PyResult<QueryExecutionOptions> {
    let analyze_plan_distributed_metrics = match distributed_metrics.unwrap_or("aggregate") {
        "aggregate" => AnalyzePlanDistributedMetrics::Aggregate,
        "per_worker" => AnalyzePlanDistributedMetrics::PerWorker,
        "full" => AnalyzePlanDistributedMetrics::Full,
        mode => {
            return Err(PyValueError::new_err(format!(
                "Invalid distributed_metrics value '{}'. Expected one of: \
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

fn validate_wand_factor(wand_factor: Option<f32>) -> PyResult<Option<f32>> {
    if let Some(value) = wand_factor {
        if !value.is_finite() || value < 0.0 {
            return Err(PyValueError::new_err(
                "wand_factor must be finite and non-negative",
            ));
        }
        if value != 1.0 {
            return Err(PyValueError::new_err(format!(
                "wand_factor must be None or 1.0 (got {value}); non-default factors are currently unsupported",
            )));
        }
    }

    Ok(wand_factor)
}

fn execute_to_reader_sync<Q>(
    py: Python<'_>,
    query: Q,
    max_batch_length: Option<u32>,
    timeout: Option<Duration>,
    scan_memory: ScanMemoryOptions,
) -> PyResult<Py<PyAny>>
where
    Q: ExecutableQuery + Send + 'static,
{
    let reader = py.detach(move || {
        crate::arrow::execute_to_reader_sync(query, max_batch_length, timeout, scan_memory)
    })?;
    Python::attach(|py| reader.into_pyarrow(py).map(|obj| obj.unbind()))
}

pub(crate) fn query_execution_options(
    max_batch_length: Option<u32>,
    timeout: Option<Duration>,
    scan_memory: ScanMemoryOptions,
) -> QueryExecutionOptions {
    let mut options =
        QueryExecutionOptions::default().with_optional_max_batch_length(max_batch_length);
    options.timeout = timeout;
    scan_memory.apply_to(&mut options);
    options
}

impl<'a, 'py> FromPyObject<'a, 'py> for PyLanceDB<FtsQuery> {
    type Error = PyErr;

    fn extract(ob: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        let ob = ob.to_owned();
        match class_name(&ob)?.as_str() {
            "MatchQuery" => {
                let query = ob.getattr("query")?.extract()?;
                let column = ob.getattr("column")?.extract::<Option<String>>()?;
                let boost = ob.getattr("boost")?.extract()?;
                let fuzziness = ob.getattr("fuzziness")?.extract()?;
                let max_expansions = ob.getattr("max_expansions")?.extract()?;
                let operator = ob.getattr("operator")?.extract::<String>()?;
                let prefix_length = ob.getattr("prefix_length")?.extract()?;
                let document_granularity = ob
                    .getattr("document_granularity")?
                    .extract::<Option<String>>()?
                    .map(|value| {
                        DocumentGranularity::try_from(value.as_str())
                            .map_err(|err| PyValueError::new_err(err.to_string()))
                    })
                    .transpose()?;

                let mut query =
                    MatchQuery::new(query)
                        .with_column(column)
                        .with_boost(boost)
                        .with_fuzziness(fuzziness)
                        .with_max_expansions(max_expansions)
                        .with_operator(Operator::try_from(operator.as_str()).map_err(|e| {
                            PyValueError::new_err(format!("Invalid operator: {}", e))
                        })?)
                        .with_prefix_length(prefix_length);
                if let Some(document_granularity) = document_granularity {
                    query = query.with_document_granularity(document_granularity);
                }
                Ok(Self(query.into()))
            }
            "PhraseQuery" => {
                let query = ob.getattr("query")?.extract()?;
                let column = ob.getattr("column")?.extract::<Option<String>>()?;
                let slop = ob.getattr("slop")?.extract()?;
                let document_granularity = ob
                    .getattr("document_granularity")?
                    .extract::<Option<String>>()?
                    .map(|value| {
                        DocumentGranularity::try_from(value.as_str())
                            .map_err(|err| PyValueError::new_err(err.to_string()))
                    })
                    .transpose()?;

                let mut query = PhraseQuery::new(query).with_column(column).with_slop(slop);
                if let Some(document_granularity) = document_granularity {
                    query = query.with_document_granularity(document_granularity);
                }
                Ok(Self(query.into()))
            }
            "BoostQuery" => {
                let positive: Self = ob.getattr("positive")?.extract()?;
                let negative: Self = ob.getattr("negative")?.extract()?;
                let negative_boost = ob.getattr("negative_boost")?.extract()?;
                Ok(Self(
                    BoostQuery::new(positive.0, negative.0, negative_boost).into(),
                ))
            }
            "MultiMatchQuery" => {
                let query = ob.getattr("query")?.extract()?;
                let columns = ob.getattr("columns")?.extract()?;
                let boosts: Option<Vec<f32>> = ob.getattr("boosts")?.extract()?;
                let operator: String = ob.getattr("operator")?.extract()?;

                let q = MultiMatchQuery::try_new(query, columns)
                    .map_err(|e| PyValueError::new_err(format!("Invalid query: {}", e)))?;
                let q = if let Some(boosts) = boosts {
                    q.try_with_boosts(boosts)
                        .map_err(|e| PyValueError::new_err(format!("Invalid boosts: {}", e)))?
                } else {
                    q
                };

                let op = Operator::try_from(operator.as_str())
                    .map_err(|e| PyValueError::new_err(format!("Invalid operator: {}", e)))?;

                Ok(Self(q.with_operator(op).into()))
            }
            "CombinedFieldsQuery" => {
                let query = ob.getattr("query")?.extract()?;
                let columns = ob.getattr("columns")?.extract()?;
                let boosts: Option<Vec<f32>> = ob.getattr("boosts")?.extract()?;
                let operator: String = ob.getattr("operator")?.extract()?;

                let q = CombinedFieldsQuery::try_new(query, columns)
                    .map_err(|e| PyValueError::new_err(format!("Invalid query: {}", e)))?;
                let q = if let Some(boosts) = boosts {
                    q.try_with_boosts(boosts)
                        .map_err(|e| PyValueError::new_err(format!("Invalid boosts: {}", e)))?
                } else {
                    q
                };

                let op = Operator::try_from(operator.as_str())
                    .map_err(|e| PyValueError::new_err(format!("Invalid operator: {}", e)))?;

                Ok(Self(q.with_operator(op).into()))
            }
            "BooleanQuery" => {
                let queries: Vec<(String, Self)> = ob.getattr("queries")?.extract()?;
                let mut sub_queries = Vec::with_capacity(queries.len());
                for (occur, q) in queries {
                    let occur = Occur::try_from(occur.as_str())
                        .map_err(|e| PyValueError::new_err(e.to_string()))?;
                    sub_queries.push((occur, q.0));
                }
                Ok(Self(BooleanQuery::new(sub_queries).into()))
            }
            name => Err(PyValueError::new_err(format!(
                "Unsupported FTS query type: {}",
                name
            ))),
        }
    }
}

impl<'py> IntoPyObject<'py> for PyLanceDB<FtsQuery> {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: pyo3::Python<'py>) -> PyResult<Self::Output> {
        let namespace = py
            .import(intern!(py, "lancedb"))
            .and_then(|m| m.getattr(intern!(py, "query")))
            .expect("Failed to import namespace");

        match self.0 {
            FtsQuery::Match(query) => {
                let kwargs = PyDict::new(py);
                kwargs.set_item("boost", query.boost)?;
                kwargs.set_item("fuzziness", query.fuzziness)?;
                kwargs.set_item("max_expansions", query.max_expansions)?;
                kwargs.set_item::<_, &str>("operator", query.operator.into())?;
                kwargs.set_item("prefix_length", query.prefix_length)?;
                if let Some(document_granularity) = query.document_granularity {
                    let value = match document_granularity {
                        DocumentGranularity::Row => "row",
                        DocumentGranularity::ListElement => "list_element",
                    };
                    kwargs.set_item("document_granularity", value)?;
                }
                namespace
                    .getattr(intern!(py, "MatchQuery"))?
                    .call((query.terms, query.column), Some(&kwargs))
            }
            FtsQuery::Phrase(query) => {
                let kwargs = PyDict::new(py);
                kwargs.set_item("slop", query.slop)?;
                if let Some(document_granularity) = query.document_granularity {
                    let value = match document_granularity {
                        DocumentGranularity::Row => "row",
                        DocumentGranularity::ListElement => "list_element",
                    };
                    kwargs.set_item("document_granularity", value)?;
                }
                namespace
                    .getattr(intern!(py, "PhraseQuery"))?
                    .call((query.terms, query.column), Some(&kwargs))
            }
            FtsQuery::Boost(query) => {
                let positive = Self(query.positive.as_ref().clone()).into_pyobject(py)?;
                let negative = Self(query.negative.as_ref().clone()).into_pyobject(py)?;
                let kwargs = PyDict::new(py);
                kwargs.set_item("negative_boost", query.negative_boost)?;
                namespace
                    .getattr(intern!(py, "BoostQuery"))?
                    .call((positive, negative), Some(&kwargs))
            }
            FtsQuery::MultiMatch(query) => {
                let first = &query.match_queries[0];
                let (columns, boosts): (Vec<_>, Vec<_>) = query
                    .match_queries
                    .iter()
                    .map(|q| (q.column.as_ref().unwrap().clone(), q.boost))
                    .unzip();
                let kwargs = PyDict::new(py);
                kwargs.set_item("boosts", boosts)?;
                kwargs.set_item::<_, &str>("operator", first.operator.into())?;
                namespace
                    .getattr(intern!(py, "MultiMatchQuery"))?
                    .call((first.terms.clone(), columns), Some(&kwargs))
            }
            FtsQuery::CombinedFields(query) => {
                let (columns, boosts): (Vec<_>, Vec<_>) = query
                    .weighted_columns()
                    .map(|(column, boost)| (column.to_string(), boost))
                    .unzip();
                let kwargs = PyDict::new(py);
                kwargs.set_item("boosts", boosts)?;
                kwargs.set_item::<_, &str>("operator", query.operator().into())?;
                namespace
                    .getattr(intern!(py, "CombinedFieldsQuery"))?
                    .call((query.terms(), columns), Some(&kwargs))
            }
            FtsQuery::Boolean(query) => {
                let mut queries: Vec<(&str, Bound<'py, PyAny>)> = Vec::with_capacity(
                    query.should.len() + query.must.len() + query.must_not.len(),
                );
                for q in query.should {
                    queries.push((Occur::Should.into(), Self(q).into_pyobject(py)?));
                }
                for q in query.must {
                    queries.push((Occur::Must.into(), Self(q).into_pyobject(py)?));
                }
                for q in query.must_not {
                    queries.push((Occur::MustNot.into(), Self(q).into_pyobject(py)?));
                }

                namespace
                    .getattr(intern!(py, "BooleanQuery"))?
                    .call1((queries,))
            }
        }
    }
}

// Python representation of query vector(s)
#[derive(Clone)]
pub struct PyQueryVectors(Vec<Arc<dyn Array>>);

#[derive(Clone, FromPyObject)]
#[pyo3(from_item_all)]
pub struct PyColumnOrdering {
    pub column_name: String,
    pub ascending: bool,
    pub nulls_first: bool,
}

impl From<ColumnOrdering> for PyColumnOrdering {
    fn from(ordering: ColumnOrdering) -> Self {
        Self {
            column_name: ordering.column_name,
            ascending: ordering.ascending,
            nulls_first: ordering.nulls_first,
        }
    }
}

impl From<PyColumnOrdering> for ColumnOrdering {
    fn from(ordering: PyColumnOrdering) -> Self {
        Self {
            column_name: ordering.column_name,
            ascending: ordering.ascending,
            nulls_first: ordering.nulls_first,
        }
    }
}

impl<'py> IntoPyObject<'py> for PyColumnOrdering {
    type Target = PyDict;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: pyo3::Python<'py>) -> PyResult<Self::Output> {
        let dict = PyDict::new(py);
        dict.set_item("column_name", self.column_name)?;
        dict.set_item("ascending", self.ascending)?;
        dict.set_item("nulls_first", self.nulls_first)?;
        Ok(dict)
    }
}

impl<'py> IntoPyObject<'py> for PyQueryVectors {
    type Target = PyList;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: pyo3::Python<'py>) -> PyResult<Self::Output> {
        let py_objs = self
            .0
            .into_iter()
            .map(|v| v.to_data().into_pyarrow(py))
            .collect::<Result<Vec<_>, _>>()?;
        PyList::new(py, py_objs)
    }
}

// Python representation of a query
#[pyclass(get_all)]
pub struct PyQueryRequest {
    pub limit: Option<usize>,
    pub offset: Option<usize>,
    pub take_offsets: Option<Vec<u64>>,
    pub take_row_ids: Option<Vec<u64>>,
    pub preserve_order: Option<bool>,
    pub filter: Option<PyQueryFilter>,
    pub full_text_search: Option<PyLanceDB<FtsQuery>>,
    pub full_text_search_columns: Option<Vec<String>>,
    pub wand_factor: Option<f32>,
    pub select: PySelect,
    pub select_source_columns: Option<HashMap<String, String>>,
    pub fast_search: Option<bool>,
    pub with_row_id: Option<bool>,
    pub use_rte: Option<bool>,
    pub column: Option<String>,
    pub query_vector: Option<PyQueryVectors>,
    pub nprobes: Option<usize>,
    pub minimum_nprobes: Option<usize>,
    pub maximum_nprobes: Option<usize>,
    pub search_effort: Option<f64>,
    pub query_parallelism: Option<i32>,
    pub lower_bound: Option<f32>,
    pub upper_bound: Option<f32>,
    pub ef: Option<usize>,
    pub approx_mode: Option<String>,
    pub refine_factor: Option<u32>,
    pub distance_type: Option<String>,
    pub bypass_vector_index: Option<bool>,
    pub postfilter: Option<bool>,
    pub norm: Option<String>,
    pub order_by: Option<Vec<PyColumnOrdering>>,
    pub scan_in_order: Option<bool>,
    pub use_scalar_index: Option<bool>,
    pub ordered_results: bool,
    pub page_size: Option<usize>,
    pub page_token: Option<String>,
    pub max_results: Option<usize>,
    pub io_buffer_size: Option<u64>,
    pub batch_readahead: Option<usize>,
    pub fragment_readahead: Option<usize>,
    pub batch_size_bytes: Option<u64>,
}

impl PyQueryRequest {
    fn with_scan_memory(mut self, scan_memory: ScanMemoryOptions) -> Self {
        self.io_buffer_size = scan_memory.io_buffer_size;
        self.batch_readahead = scan_memory.batch_readahead;
        self.fragment_readahead = scan_memory.fragment_readahead;
        self.batch_size_bytes = scan_memory.batch_size_bytes;
        self
    }
}

impl From<AnyQuery> for PyQueryRequest {
    fn from(query: AnyQuery) -> Self {
        match query {
            AnyQuery::Query(query_request) => {
                let (page_size, page_token, max_results) = query_request.pagination_params();
                Self {
                    fast_search: query_request.fast_search_override(),
                    limit: query_request.limit,
                    offset: query_request.offset,
                    take_offsets: query_request.take_offsets,
                    take_row_ids: query_request.take_row_ids,
                    preserve_order: query_request.preserve_order.then_some(true),
                    filter: query_request.filter.map(PyQueryFilter),
                    full_text_search: query_request
                        .full_text_search
                        .as_ref()
                        .map(|fts| PyLanceDB(fts.query.clone())),
                    full_text_search_columns: None,
                    wand_factor: query_request
                        .full_text_search
                        .as_ref()
                        .and_then(|fts| fts.wand_factor),
                    select_source_columns: PySelect::source_columns(&query_request.select),
                    select: PySelect(query_request.select),
                    with_row_id: Some(query_request.with_row_id),
                    use_rte: query_request.use_rte,
                    column: None,
                    query_vector: None,
                    nprobes: None,
                    minimum_nprobes: None,
                    maximum_nprobes: None,
                    search_effort: None,
                    query_parallelism: None,
                    lower_bound: None,
                    upper_bound: None,
                    ef: None,
                    approx_mode: None,
                    refine_factor: None,
                    distance_type: None,
                    bypass_vector_index: None,
                    postfilter: (!query_request.prefilter).then_some(true),
                    norm: None,
                    order_by: query_request
                        .order_by
                        .map(|order_by| order_by.into_iter().map(PyColumnOrdering::from).collect()),
                    scan_in_order: query_request.scan_in_order,
                    use_scalar_index: query_request.use_scalar_index,
                    ordered_results: query_request.ordered_results,
                    page_size,
                    page_token,
                    max_results,
                    io_buffer_size: None,
                    batch_readahead: None,
                    fragment_readahead: None,
                    batch_size_bytes: None,
                }
            }
            AnyQuery::VectorQuery(vector_query) => {
                let (page_size, page_token, max_results) = vector_query.base.pagination_params();
                Self {
                    fast_search: vector_query.base.fast_search_override(),
                    limit: vector_query.base.limit,
                    offset: vector_query.base.offset,
                    take_offsets: vector_query.base.take_offsets,
                    take_row_ids: vector_query.base.take_row_ids,
                    preserve_order: vector_query.base.preserve_order.then_some(true),
                    filter: vector_query.base.filter.map(PyQueryFilter),
                    full_text_search: vector_query
                        .base
                        .full_text_search
                        .as_ref()
                        .map(|fts| PyLanceDB(fts.query.clone())),
                    full_text_search_columns: None,
                    wand_factor: vector_query
                        .base
                        .full_text_search
                        .as_ref()
                        .and_then(|fts| fts.wand_factor),
                    select_source_columns: PySelect::source_columns(&vector_query.base.select),
                    select: PySelect(vector_query.base.select),
                    with_row_id: Some(vector_query.base.with_row_id),
                    use_rte: vector_query.base.use_rte,
                    column: vector_query.column,
                    query_vector: Some(PyQueryVectors(vector_query.query_vector)),
                    nprobes: vector_query.nprobes,
                    minimum_nprobes: vector_query.minimum_nprobes,
                    maximum_nprobes: vector_query.maximum_nprobes,
                    search_effort: vector_query.search_effort,
                    query_parallelism: vector_query.query_parallelism,
                    lower_bound: vector_query.lower_bound,
                    upper_bound: vector_query.upper_bound,
                    ef: vector_query.ef,
                    approx_mode: vector_query.approx_mode.map(|m| m.to_string()),
                    refine_factor: vector_query.refine_factor,
                    distance_type: vector_query.distance_type.map(|d| d.to_string()),
                    bypass_vector_index: Some(!vector_query.use_index),
                    postfilter: Some(!vector_query.base.prefilter),
                    norm: vector_query.base.norm.map(|n| n.to_string()),
                    order_by: vector_query
                        .base
                        .order_by
                        .map(|order_by| order_by.into_iter().map(PyColumnOrdering::from).collect()),
                    scan_in_order: vector_query.base.scan_in_order,
                    use_scalar_index: vector_query.base.use_scalar_index,
                    ordered_results: vector_query.base.ordered_results,
                    page_size,
                    page_token,
                    max_results,
                    io_buffer_size: None,
                    batch_readahead: None,
                    fragment_readahead: None,
                    batch_size_bytes: None,
                }
            }
        }
    }
}

// Python representation of query selection
#[derive(Clone)]
pub struct PySelect(Select);

impl PySelect {
    fn source_columns(select: &Select) -> Option<HashMap<String, String>> {
        match select {
            Select::Expr(pairs) => Some(
                pairs
                    .iter()
                    .filter_map(|(output, expr)| match expr {
                        lancedb::expr::DfExpr::Column(column) if column.relation.is_none() => {
                            Some((output.clone(), column.name.clone()))
                        }
                        _ => None,
                    })
                    .collect(),
            ),
            _ => None,
        }
    }
}

impl<'py> IntoPyObject<'py> for PySelect {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: pyo3::Python<'py>) -> PyResult<Self::Output> {
        match self.0 {
            Select::All => Ok(py.None().into_bound(py).into_any()),
            Select::Columns(columns) => Ok(columns.into_pyobject(py)?.into_any()),
            Select::Dynamic(columns) => Ok(columns.into_pyobject(py)?.into_any()),
            Select::Expr(pairs) => {
                // Serialize DataFusion Expr -> SQL string so Python sees the same
                // format as Select::Dynamic: a list of (name, sql_string) tuples.
                let sql_pairs: PyResult<Vec<(String, String)>> = pairs
                    .into_iter()
                    .map(|(name, expr)| {
                        lancedb::expr::expr_to_sql_string(&expr)
                            .map(|sql| (name, sql))
                            .map_err(|e| PyRuntimeError::new_err(e.to_string()))
                    })
                    .collect();
                Ok(sql_pairs?.into_pyobject(py)?.into_any())
            }
        }
    }
}

// Python representation of query filter
#[derive(Clone)]
pub struct PyQueryFilter(QueryFilter);

impl<'py> IntoPyObject<'py> for PyQueryFilter {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: pyo3::Python<'py>) -> PyResult<Self::Output> {
        match self.0 {
            QueryFilter::Datafusion(expr) => {
                // Serialize the DataFusion expression to a SQL string so that
                // callers (e.g. remote tables) see the same format as Sql.
                let sql = lancedb::expr::expr_to_sql_string(&expr)
                    .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
                Ok(sql.into_pyobject(py)?.into_any())
            }
            QueryFilter::Sql(sql) => Ok(sql.into_pyobject(py)?.into_any()),
            QueryFilter::Substrait(substrait) => Ok(substrait.into_pyobject(py)?.into_any()),
        }
    }
}

fn ensure_non_null_query_vector(array: &dyn Array) -> PyResult<()> {
    if array.null_count() > 0 {
        return Err(PyValueError::new_err(
            "Invalid input, Query vectors must be non-null",
        ));
    }
    Ok(())
}

fn prepare_query_vector(array: ArrayRef) -> PyResult<ArrayRef> {
    ensure_non_null_query_vector(array.as_ref())?;
    if array.data_type() == &DataType::Float32 {
        return Ok(array);
    }
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    let casted = cast_with_options(array.as_ref(), &DataType::Float32, &options).map_err(|e| {
        PyValueError::new_err(format!(
            "Invalid input, failed to create query vector, the input data type was {:?} \
                 but the expected data type was Float32.  Attempt to cast yielded: {}",
            array.data_type(),
            e
        ))
    })?;
    ensure_non_null_query_vector(casted.as_ref())?;
    Ok(casted)
}

fn import_query_vectors(vector: Bound<'_, PyAny>) -> PyResult<Vec<ArrayRef>> {
    let data: ArrayData = ArrayData::from_pyarrow_bound(&vector)?;
    let array = make_array(data);
    if let Some(fsl) = array.as_fixed_size_list_opt() {
        let len = fsl.len();
        let dim = usize::try_from(fsl.value_length()).unwrap_or(0);
        if len == 0 || dim == 0 {
            return Err(PyValueError::new_err("Query vector must not be empty"));
        }
        if fsl.null_count() > 0 {
            return Err(PyValueError::new_err(
                "Invalid input, Query vectors must be non-null",
            ));
        }
        // Verified in arrow-array 59.3.2 (`FixedSizeListArray::from(ArrayData)`):
        // `fsl.values()` is already sliced to `[offset * dim .. (offset + len) * dim]`.
        let total = len
            .checked_mul(dim)
            .ok_or_else(|| PyValueError::new_err("Query vector size overflow"))?;
        let prepared = prepare_query_vector(fsl.values().slice(0, total))?;
        return Ok((0..len).map(|i| prepared.slice(i * dim, dim)).collect());
    }
    Ok(vec![array])
}

fn import_query_vector_list(vectors: Vec<Bound<'_, PyAny>>) -> PyResult<Vec<ArrayRef>> {
    if vectors.is_empty() {
        return Err(PyValueError::new_err("Query vector must not be empty"));
    }
    vectors
        .into_iter()
        .map(|v| ArrayData::from_pyarrow_bound(&v).map(make_array))
        .collect()
}

fn build_vector_query(
    base: LanceDbQuery,
    vectors: Vec<ArrayRef>,
    scan_memory: ScanMemoryOptions,
) -> PyResult<VectorQuery> {
    let mut iter = vectors.into_iter();
    let first = iter
        .next()
        .ok_or_else(|| PyValueError::new_err("Query vector must not be empty"))?;
    let mut inner = base
        .nearest_to(prepare_query_vector(first)?)
        .infer_error()?;
    for vec in iter {
        inner = inner
            .add_query_vector(prepare_query_vector(vec)?)
            .infer_error()?;
    }
    Ok(VectorQuery { inner, scan_memory })
}

#[pyclass(skip_from_py_object)]
#[derive(Clone)]
pub struct Query {
    inner: LanceDbQuery,
    scan_memory: ScanMemoryOptions,
}

impl Query {
    pub fn new(query: LanceDbQuery) -> Self {
        Self {
            inner: query,
            scan_memory: ScanMemoryOptions::default(),
        }
    }
}

#[pymethods]
impl Query {
    fn _on_query_snapshot(&self, snapshot: &crate::table::Table) -> PyResult<Self> {
        Ok(Self {
            inner: self
                .inner
                .clone()
                .with_query_snapshot(snapshot.inner_ref()?),
            scan_memory: self.scan_memory,
        })
    }

    pub fn r#where(&mut self, predicate: String) {
        self.inner = self.inner.clone().only_if(predicate);
    }

    pub fn where_expr(&mut self, expr: PyExpr) {
        self.inner = self.inner.clone().only_if_expr(expr.0);
    }

    pub fn select(&mut self, columns: Vec<(String, String)>) {
        self.inner = self.inner.clone().select(Select::dynamic(&columns));
    }

    pub fn select_expr(&mut self, columns: Vec<(String, PyExpr)>) {
        let pairs: Vec<(String, lancedb::expr::DfExpr)> =
            columns.into_iter().map(|(name, e)| (name, e.0)).collect();
        self.inner = self.inner.clone().select(Select::Expr(pairs));
    }

    pub fn select_columns(&mut self, columns: Vec<String>) {
        self.inner = self.inner.clone().select(Select::columns(&columns));
    }

    pub fn limit(&mut self, limit: u32) {
        self.inner = self.inner.clone().limit(limit as usize);
    }

    pub fn offset(&mut self, offset: u32) {
        self.inner = self.inner.clone().offset(offset as usize);
    }

    pub fn paginate(&mut self, page_size: usize) {
        self.inner = self.inner.clone().paginate(page_size);
    }

    pub fn page_token(&mut self, token: Option<String>) {
        match token {
            Some(token) => self.inner = self.inner.clone().page_token(token),
            None => self.inner.mut_query().clear_page_token(),
        }
    }

    pub fn max_results(&mut self, max_results: usize) {
        self.inner = self.inner.clone().max_results(max_results);
    }

    pub fn ordered_results(&mut self, ordered: bool) {
        self.inner = self.inner.clone().ordered_results(ordered);
    }

    pub fn _disable_namespace_pushdown(&mut self) {
        self.inner = self.inner.clone().disable_namespace_pushdown();
    }

    pub fn _pin_namespace_version<'py>(
        &self,
        py: Python<'py>,
        version: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mut pinned = self.clone();
        future_into_py(py, async move {
            pinned
                .inner
                .pin_namespace_version(version)
                .await
                .infer_error()?;
            Ok(pinned)
        })
    }

    pub fn _pin_namespace_snapshot<'py>(
        &self,
        py: Python<'py>,
        branch: Option<String>,
        version: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mut pinned = self.clone();
        future_into_py(py, async move {
            pinned
                .inner
                .pin_namespace_snapshot(branch, version)
                .await
                .infer_error()?;
            Ok(pinned)
        })
    }

    #[pyo3(signature = (enabled=None))]
    pub fn fast_search(&mut self, enabled: Option<bool>) {
        self.inner
            .mut_query()
            .set_fast_search(enabled.unwrap_or(true));
    }

    pub fn use_rte(&mut self, enable: bool) {
        self.inner = self.inner.clone().use_rte(enable);
    }

    pub fn use_scalar_index(&mut self, enabled: bool) {
        self.inner = self.inner.clone().use_scalar_index(enabled);
    }

    pub fn with_row_id(&mut self) {
        self.inner = self.inner.clone().with_row_id();
    }

    pub fn _set_with_row_id(&mut self, enabled: bool) {
        self.inner.mut_query().with_row_id = enabled;
    }

    pub fn _with_row_address(&mut self, enabled: bool) {
        self.inner = self.inner.clone().with_row_address(enabled);
    }

    pub fn postfilter(&mut self) {
        self.inner = self.inner.clone().postfilter();
    }

    pub fn nearest_to(&mut self, vector: Bound<'_, PyAny>) -> PyResult<VectorQuery> {
        let vectors = import_query_vectors(vector)?;
        build_vector_query(self.inner.clone(), vectors, self.scan_memory)
    }

    pub fn nearest_to_many(&mut self, vectors: Vec<Bound<'_, PyAny>>) -> PyResult<VectorQuery> {
        let arrays = import_query_vector_list(vectors)?;
        build_vector_query(self.inner.clone(), arrays, self.scan_memory)
    }

    pub fn nearest_to_text(&mut self, query: Bound<'_, PyDict>) -> PyResult<FTSQuery> {
        let fts_query = query
            .get_item("query")?
            .ok_or(PyErr::new::<PyRuntimeError, _>(
                "Query text is required for nearest_to_text",
            ))?;

        let wand_factor = query
            .get_item("wand_factor")?
            .map(|wf| wf.extract::<f32>())
            .transpose()?;

        let columns = query
            .get_item("columns")?
            .filter(|columns| !columns.is_none())
            .map(|columns| columns.extract::<Vec<String>>())
            .transpose()?;

        let (mut query, export_fts_query) = if let Ok(query_text) = fts_query.cast::<PyString>() {
            let mut query_text = query_text.to_string();

            let is_phrase = is_single_quoted_phrase(&query_text);
            let is_multi_match = columns.as_ref().map(|cols| cols.len() > 1).unwrap_or(false);

            if is_phrase {
                // Remove the surrounding quotes for phrase queries
                query_text = query_text[1..query_text.len() - 1].to_string();
            }

            let operator = query
                .get_item("operator")?
                .filter(|operator| !operator.is_none())
                .map(|operator| {
                    let operator = operator.extract::<String>()?;
                    Operator::try_from(operator.as_str())
                        .map_err(|err| PyValueError::new_err(err.to_string()))
                })
                .transpose()?
                .unwrap_or(Operator::Or);
            let query: FtsQuery = match (is_phrase, is_multi_match) {
                (false, _) => MatchQuery::new(query_text).with_operator(operator).into(),
                (true, false) => PhraseQuery::new(query_text).into(),
                (true, true) => {
                    return Err(PyValueError::new_err(
                        "Phrase queries cannot be used with multiple columns.",
                    ));
                }
            };
            let mut query = FullTextSearchQuery::new_query(query);
            match columns {
                Some(cols) if !cols.is_empty() => {
                    query = query.with_columns(&cols).map_err(|e| {
                        PyValueError::new_err(format!(
                            "Failed to set full text search columns: {}",
                            e
                        ))
                    })?;
                }
                _ => {}
            }
            (query, None)
        } else {
            let fts_query = fts_query.extract::<PyLanceDB<FtsQuery>>()?.0;
            let (bound_query, export_fts_query) = match columns.as_deref() {
                Some(cols) if !cols.is_empty() => {
                    let bound = apply_fts_query_columns(fts_query.clone(), cols).infer_error()?;
                    let export = fts_query_loses_options_on_py_export(&bound)
                        .then(|| (fts_query, cols.to_vec()));
                    (bound, export)
                }
                _ => (fts_query, None),
            };
            (
                FullTextSearchQuery::new_query(bound_query),
                export_fts_query,
            )
        };

        if let Some(wf) = validate_wand_factor(wand_factor)? {
            query.wand_factor = Some(wf);
        }

        Ok(FTSQuery {
            inner: self.inner.clone().with_row_address(false),
            fts_query: query,
            export_fts_query,
            scan_memory: self.scan_memory,
        })
    }

    pub fn order_by(&mut self, ordering: Option<Vec<PyColumnOrdering>>) -> PyResult<()> {
        let ordering =
            ordering.map(|ordering| ordering.into_iter().map(ColumnOrdering::from).collect());
        self.inner = self.inner.clone().order_by(ordering);
        Ok(())
    }

    pub fn scan_in_order(&mut self, ordered: bool) {
        self.inner = self.inner.clone().scan_in_order(ordered);
    }

    pub fn io_buffer_size(&mut self, size: Option<u64>) -> PyResult<()> {
        self.scan_memory.set_io_buffer_size(size)
    }

    pub fn batch_readahead(&mut self, nbatches: Option<usize>) -> PyResult<()> {
        self.scan_memory.set_batch_readahead(nbatches)
    }

    pub fn fragment_readahead(&mut self, nfragments: Option<usize>) -> PyResult<()> {
        self.scan_memory.set_fragment_readahead(nfragments)
    }

    pub fn batch_size_bytes(&mut self, size: Option<u64>) -> PyResult<()> {
        self.scan_memory.set_batch_size_bytes(size)
    }

    #[pyo3(signature = ())]
    pub fn output_schema(self_: PyRef<'_, Self>) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_.inner.clone();
        let scan_memory = self_.scan_memory;
        future_into_py(self_.py(), async move {
            let mut opts = QueryExecutionOptions::default();
            scan_memory.apply_to(&mut opts);
            let schema = inner.output_schema_with_options(opts).await.infer_error()?;
            Python::attach(|py| schema.to_pyarrow(py).map(|obj| obj.unbind()))
        })
    }

    #[pyo3(signature = (track, cap=None))]
    pub fn execute_with_metadata<'py>(
        &self,
        py: Python<'py>,
        track: bool,
        cap: Option<std::num::NonZeroU64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        crate::query_result::execute_with_metadata(
            py,
            self.inner.clone(),
            track,
            cap,
            self.scan_memory,
        )
    }

    #[pyo3(signature = (max_batch_length=None, timeout=None))]
    pub fn execute(
        self_: PyRef<'_, Self>,
        max_batch_length: Option<u32>,
        timeout: Option<Duration>,
    ) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_.inner.clone();
        let scan_memory = self_.scan_memory;
        future_into_py(self_.py(), async move {
            let opts = query_execution_options(max_batch_length, timeout, scan_memory);
            let inner_stream = inner.execute_with_options(opts).await.infer_error()?;
            Ok(RecordBatchStream::new(inner_stream))
        })
    }

    /// Execute this local query and return a pull-driven synchronous iterator.
    ///
    /// The query is started once. Each `__next__` fetches exactly one batch
    /// from the caller's thread while the GIL is released. `None` keeps the
    /// core's default 1024-row output cap, `0` lets the engine choose, and a
    /// positive value caps each returned batch.
    #[pyo3(signature = (max_batch_length=None, timeout=None))]
    pub fn execute_sync(
        self_: PyRef<'_, Self>,
        py: Python<'_>,
        max_batch_length: Option<u32>,
        timeout: Option<Duration>,
    ) -> PyResult<SyncRecordBatchStream> {
        let inner = self_.inner.clone();
        let opts = query_execution_options(max_batch_length, timeout, self_.scan_memory);
        let stream = py.detach(move || {
            crate::runtime::block_on_interruptible(async move {
                inner.execute_with_options(opts).await.infer_error()
            })
        })?;
        Ok(SyncRecordBatchStream::new(stream))
    }

    /// Execute this query eagerly and return an Arrow C Stream reader.
    ///
    /// The returned reader exposes batches already collected in Rust, so
    /// `pyarrow` can build a table without a Python future per batch. `None`
    /// leaves out the core's default 1024-row output slicing.
    #[pyo3(signature = (max_batch_length=None, timeout=None))]
    pub fn execute_to_reader(
        self_: PyRef<'_, Self>,
        max_batch_length: Option<u32>,
        timeout: Option<Duration>,
    ) -> PyResult<Bound<'_, PyAny>> {
        crate::arrow::execute_to_reader(
            self_.py(),
            self_.inner.clone(),
            max_batch_length,
            timeout,
            self_.scan_memory,
        )
    }

    #[pyo3(signature = (max_batch_length=None, timeout=None))]
    pub fn execute_to_reader_sync(
        self_: PyRef<'_, Self>,
        max_batch_length: Option<u32>,
        timeout: Option<Duration>,
    ) -> PyResult<Py<PyAny>> {
        execute_to_reader_sync(
            self_.py(),
            self_.inner.clone(),
            max_batch_length,
            timeout,
            self_.scan_memory,
        )
    }

    pub fn explain_plan(self_: PyRef<'_, Self>, verbose: bool) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_.inner.clone();
        let options = query_execution_options(None, None, self_.scan_memory);
        future_into_py(self_.py(), async move {
            inner
                .explain_plan_with_options(verbose, options)
                .await
                .infer_error()
        })
    }

    #[pyo3(signature = (distributed_metrics=None))]
    pub fn analyze_plan(
        self_: PyRef<'_, Self>,
        distributed_metrics: Option<String>,
    ) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_.inner.clone();
        let options = analyze_plan_options(distributed_metrics.as_deref(), self_.scan_memory)?;
        future_into_py(self_.py(), async move {
            inner.analyze_plan_with_options(options).await.infer_error()
        })
    }

    pub fn to_query_request(&self) -> PyQueryRequest {
        PyQueryRequest::from(AnyQuery::Query(self.inner.clone().into_request()))
            .with_scan_memory(self.scan_memory)
    }

    pub fn _projection(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        query_request_projection(py, &self.inner.current_request().select)
    }
}

#[pyclass]
pub struct TakeQuery {
    inner: LanceDbTakeQuery,
    scan_memory: ScanMemoryOptions,
}

impl TakeQuery {
    pub fn new(query: LanceDbTakeQuery) -> Self {
        Self {
            inner: query,
            scan_memory: ScanMemoryOptions::default(),
        }
    }
}

#[pymethods]
impl TakeQuery {
    fn _on_query_snapshot(&self, snapshot: &crate::table::Table) -> PyResult<Self> {
        Ok(Self {
            inner: self
                .inner
                .clone()
                .with_query_snapshot(snapshot.inner_ref()?),
            scan_memory: self.scan_memory,
        })
    }

    pub fn select(&mut self, columns: Vec<(String, String)>) {
        self.inner = self.inner.clone().select(Select::dynamic(&columns));
    }

    pub fn select_columns(&mut self, columns: Vec<String>) {
        self.inner = self.inner.clone().select(Select::columns(&columns));
    }

    pub fn with_row_id(&mut self) {
        self.inner = self.inner.clone().with_row_id();
    }

    pub fn _set_with_row_id(&mut self, enabled: bool) {
        self.inner.mut_query().with_row_id = enabled;
    }

    pub fn preserve_order(&mut self) {
        self.inner = self.inner.clone().preserve_order();
    }

    pub fn use_rte(&mut self, enable: bool) {
        self.inner = self.inner.clone().use_rte(enable);
    }

    pub fn io_buffer_size(&mut self, size: Option<u64>) -> PyResult<()> {
        self.scan_memory.set_io_buffer_size(size)
    }

    pub fn batch_readahead(&mut self, nbatches: Option<usize>) -> PyResult<()> {
        self.scan_memory.set_batch_readahead(nbatches)
    }

    pub fn fragment_readahead(&mut self, nfragments: Option<usize>) -> PyResult<()> {
        self.scan_memory.set_fragment_readahead(nfragments)
    }

    pub fn batch_size_bytes(&mut self, size: Option<u64>) -> PyResult<()> {
        self.scan_memory.set_batch_size_bytes(size)
    }

    #[pyo3(signature = ())]
    pub fn output_schema(self_: PyRef<'_, Self>) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_.inner.clone();
        let scan_memory = self_.scan_memory;
        future_into_py(self_.py(), async move {
            let mut opts = QueryExecutionOptions::default();
            scan_memory.apply_to(&mut opts);
            let schema = inner.output_schema_with_options(opts).await.infer_error()?;
            Python::attach(|py| schema.to_pyarrow(py).map(|obj| obj.unbind()))
        })
    }

    #[pyo3(signature = (track, cap=None))]
    pub fn execute_with_metadata<'py>(
        &self,
        py: Python<'py>,
        track: bool,
        cap: Option<std::num::NonZeroU64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        crate::query_result::execute_with_metadata(
            py,
            self.inner.clone(),
            track,
            cap,
            self.scan_memory,
        )
    }

    #[pyo3(signature = (max_batch_length=None, timeout=None))]
    pub fn execute(
        self_: PyRef<'_, Self>,
        max_batch_length: Option<u32>,
        timeout: Option<Duration>,
    ) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_.inner.clone();
        let scan_memory = self_.scan_memory;
        future_into_py(self_.py(), async move {
            let mut opts = QueryExecutionOptions::default();
            if let Some(max_batch_length) = max_batch_length {
                opts.max_batch_length = max_batch_length;
            }
            if let Some(timeout) = timeout {
                opts.timeout = Some(timeout);
            }
            scan_memory.apply_to(&mut opts);
            let inner_stream = inner.execute_with_options(opts).await.infer_error()?;
            Ok(RecordBatchStream::new(inner_stream))
        })
    }

    /// Execute this query eagerly and return an Arrow C Stream reader.
    ///
    /// The returned reader exposes batches already collected in Rust, so
    /// `pyarrow` can build a table without a Python future per batch. `None`
    /// leaves out the core's default 1024-row output slicing.
    #[pyo3(signature = (max_batch_length=None, timeout=None))]
    pub fn execute_to_reader(
        self_: PyRef<'_, Self>,
        max_batch_length: Option<u32>,
        timeout: Option<Duration>,
    ) -> PyResult<Bound<'_, PyAny>> {
        crate::arrow::execute_to_reader(
            self_.py(),
            self_.inner.clone(),
            max_batch_length,
            timeout,
            self_.scan_memory,
        )
    }

    pub fn explain_plan(self_: PyRef<'_, Self>, verbose: bool) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_.inner.clone();
        let options = query_execution_options(None, None, self_.scan_memory);
        future_into_py(self_.py(), async move {
            inner
                .explain_plan_with_options(verbose, options)
                .await
                .infer_error()
        })
    }

    #[pyo3(signature = (distributed_metrics=None))]
    pub fn analyze_plan(
        self_: PyRef<'_, Self>,
        distributed_metrics: Option<String>,
    ) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_.inner.clone();
        let options = analyze_plan_options(distributed_metrics.as_deref(), self_.scan_memory)?;
        future_into_py(self_.py(), async move {
            inner.analyze_plan_with_options(options).await.infer_error()
        })
    }

    pub fn to_query_request(&self) -> PyQueryRequest {
        PyQueryRequest::from(AnyQuery::Query(self.inner.clone().into_request()))
            .with_scan_memory(self.scan_memory)
    }

    pub fn _projection(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        query_request_projection(py, &self.inner.current_request().select)
    }
}

#[pyclass(from_py_object)]
#[derive(Clone)]
pub struct FTSQuery {
    inner: LanceDbQuery,
    fts_query: FullTextSearchQuery,
    export_fts_query: Option<(FtsQuery, Vec<String>)>,
    scan_memory: ScanMemoryOptions,
}

impl FTSQuery {
    fn fts_query_for_execution(&self) -> FullTextSearchQuery {
        let mut fts_query = self.fts_query.clone();
        // Normalize the default WAND factor for execution so explicit 1.0
        // follows the same execution path as None, without mutating the
        // original query configuration.
        if fts_query.wand_factor == Some(1.0) {
            fts_query.wand_factor = None;
        }
        fts_query
    }
}

#[pymethods]
impl FTSQuery {
    fn _on_query_snapshot(&self, snapshot: &crate::table::Table) -> PyResult<Self> {
        Ok(Self {
            inner: self
                .inner
                .clone()
                .with_query_snapshot(snapshot.inner_ref()?),
            ..self.clone()
        })
    }

    pub fn ordered_results(&mut self, ordered: bool) {
        self.inner = self.inner.clone().ordered_results(ordered);
    }

    pub fn _disable_namespace_pushdown(&mut self) {
        self.inner = self.inner.clone().disable_namespace_pushdown();
    }

    pub fn _pin_namespace_version<'py>(
        &self,
        py: Python<'py>,
        version: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mut pinned = self.clone();
        future_into_py(py, async move {
            pinned
                .inner
                .pin_namespace_version(version)
                .await
                .infer_error()?;
            Ok(pinned)
        })
    }

    pub fn _pin_namespace_snapshot<'py>(
        &self,
        py: Python<'py>,
        branch: Option<String>,
        version: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mut pinned = self.clone();
        future_into_py(py, async move {
            pinned
                .inner
                .pin_namespace_snapshot(branch, version)
                .await
                .infer_error()?;
            Ok(pinned)
        })
    }

    pub fn r#where(&mut self, predicate: String) {
        self.inner = self.inner.clone().only_if(predicate);
    }

    pub fn where_expr(&mut self, expr: PyExpr) {
        self.inner = self.inner.clone().only_if_expr(expr.0);
    }

    pub fn select(&mut self, columns: Vec<(String, String)>) {
        self.inner = self.inner.clone().select(Select::dynamic(&columns));
    }

    pub fn select_expr(&mut self, columns: Vec<(String, PyExpr)>) {
        let pairs: Vec<(String, lancedb::expr::DfExpr)> =
            columns.into_iter().map(|(name, e)| (name, e.0)).collect();
        self.inner = self.inner.clone().select(Select::Expr(pairs));
    }

    pub fn select_columns(&mut self, columns: Vec<String>) {
        self.inner = self.inner.clone().select(Select::columns(&columns));
    }

    pub fn limit(&mut self, limit: u32) {
        self.inner = self.inner.clone().limit(limit as usize);
    }

    pub fn offset(&mut self, offset: u32) {
        self.inner = self.inner.clone().offset(offset as usize);
    }

    pub fn paginate(&mut self, page_size: usize) {
        self.inner = self.inner.clone().paginate(page_size);
    }

    pub fn page_token(&mut self, token: Option<String>) {
        match token {
            Some(token) => self.inner = self.inner.clone().page_token(token),
            None => self.inner.mut_query().clear_page_token(),
        }
    }

    pub fn max_results(&mut self, max_results: usize) {
        self.inner = self.inner.clone().max_results(max_results);
    }

    pub fn order_by(&mut self, ordering: Option<Vec<PyColumnOrdering>>) -> PyResult<()> {
        let ordering =
            ordering.map(|ordering| ordering.into_iter().map(ColumnOrdering::from).collect());
        self.inner = self.inner.clone().order_by(ordering);
        Ok(())
    }

    #[pyo3(signature = (enabled=None))]
    pub fn fast_search(&mut self, enabled: Option<bool>) {
        self.inner
            .mut_query()
            .set_fast_search(enabled.unwrap_or(true));
    }

    pub fn use_rte(&mut self, enable: bool) {
        self.inner = self.inner.clone().use_rte(enable);
    }

    pub fn use_scalar_index(&mut self, enabled: bool) {
        self.inner = self.inner.clone().use_scalar_index(enabled);
    }

    pub fn with_row_id(&mut self) {
        self.inner = self.inner.clone().with_row_id();
    }

    pub fn _set_with_row_id(&mut self, enabled: bool) {
        self.inner.mut_query().with_row_id = enabled;
    }

    pub fn _limit_offset(&self) -> (Option<usize>, Option<usize>) {
        let request = self.inner.current_request();
        (request.limit, request.offset)
    }

    /// Copy of this query that fetches `limit` single-mode rerank candidates
    /// without an offset, so the caller can apply the offset after reranking.
    pub fn _rerank_candidates(&self, limit: u32) -> Self {
        let mut query = self.clone();
        let request = query.inner.mut_query();
        request.limit = Some(limit as usize);
        request.offset = None;
        query
    }

    pub fn postfilter(&mut self) {
        self.inner = self.inner.clone().postfilter();
    }

    pub fn io_buffer_size(&mut self, size: Option<u64>) -> PyResult<()> {
        self.scan_memory.set_io_buffer_size(size)
    }

    pub fn batch_readahead(&mut self, nbatches: Option<usize>) -> PyResult<()> {
        self.scan_memory.set_batch_readahead(nbatches)
    }

    pub fn fragment_readahead(&mut self, nfragments: Option<usize>) -> PyResult<()> {
        self.scan_memory.set_fragment_readahead(nfragments)
    }

    pub fn batch_size_bytes(&mut self, size: Option<u64>) -> PyResult<()> {
        self.scan_memory.set_batch_size_bytes(size)
    }

    #[pyo3(signature = ())]
    pub fn output_schema(self_: PyRef<'_, Self>) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_
            .inner
            .clone()
            .full_text_search(self_.fts_query_for_execution());
        let scan_memory = self_.scan_memory;
        future_into_py(self_.py(), async move {
            let mut opts = QueryExecutionOptions::default();
            scan_memory.apply_to(&mut opts);
            let schema = inner.output_schema_with_options(opts).await.infer_error()?;
            Python::attach(|py| schema.to_pyarrow(py).map(|obj| obj.unbind()))
        })
    }

    #[pyo3(signature = (track, cap=None))]
    pub fn execute_with_metadata<'py>(
        &self,
        py: Python<'py>,
        track: bool,
        cap: Option<std::num::NonZeroU64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        crate::query_result::execute_with_metadata(
            py,
            self.inner
                .clone()
                .full_text_search(self.fts_query_for_execution()),
            track,
            cap,
            self.scan_memory,
        )
    }

    #[pyo3(signature = (max_batch_length=None, timeout=None))]
    pub fn execute(
        self_: PyRef<'_, Self>,
        max_batch_length: Option<u32>,
        timeout: Option<Duration>,
    ) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_
            .inner
            .clone()
            .full_text_search(self_.fts_query_for_execution());
        let scan_memory = self_.scan_memory;

        future_into_py(self_.py(), async move {
            let opts = query_execution_options(max_batch_length, timeout, scan_memory);
            let inner_stream = inner.execute_with_options(opts).await.infer_error()?;
            Ok(RecordBatchStream::new(inner_stream))
        })
    }

    /// Execute this query eagerly and return an Arrow C Stream reader.
    ///
    /// The returned reader exposes batches already collected in Rust, so
    /// `pyarrow` can build a table without a Python future per batch. `None`
    /// leaves out the core's default 1024-row output slicing.
    #[pyo3(signature = (max_batch_length=None, timeout=None))]
    pub fn execute_to_reader(
        self_: PyRef<'_, Self>,
        max_batch_length: Option<u32>,
        timeout: Option<Duration>,
    ) -> PyResult<Bound<'_, PyAny>> {
        crate::arrow::execute_to_reader(
            self_.py(),
            self_
                .inner
                .clone()
                .full_text_search(self_.fts_query_for_execution()),
            max_batch_length,
            timeout,
            self_.scan_memory,
        )
    }

    #[pyo3(signature = (max_batch_length=None, timeout=None))]
    pub fn execute_to_reader_sync(
        self_: PyRef<'_, Self>,
        max_batch_length: Option<u32>,
        timeout: Option<Duration>,
    ) -> PyResult<Py<PyAny>> {
        execute_to_reader_sync(
            self_.py(),
            self_
                .inner
                .clone()
                .full_text_search(self_.fts_query_for_execution()),
            max_batch_length,
            timeout,
            self_.scan_memory,
        )
    }

    pub fn count_rows(self_: PyRef<'_, Self>) -> PyResult<Bound<'_, PyAny>> {
        let mut fts_query = self_.fts_query.clone();
        fts_query.wand_factor = None;

        let mut inner = self_.inner.clone().full_text_search(fts_query);
        let request = inner.mut_query();
        request.limit = None;
        request.offset = None;
        request.clear_pagination();
        request.select = Select::columns(&["_score"]);
        request.order_by = None;
        request.with_row_id = false;
        request.reranker = None;
        let opts = query_execution_options(None, None, self_.scan_memory);
        future_into_py(self_.py(), async move {
            let mut stream = inner.execute_with_options(opts).await.infer_error()?;
            let mut count = 0_u64;
            while let Some(batch) = stream.try_next().await.infer_error()? {
                count += batch.num_rows() as u64;
            }
            Ok(count)
        })
    }

    pub fn nearest_to(&mut self, vector: Bound<'_, PyAny>) -> PyResult<HybridQuery> {
        let vectors = import_query_vectors(vector)?;
        let vector_query = build_vector_query(self.inner.clone(), vectors, self.scan_memory)?;
        Ok(HybridQuery {
            inner_fts: self.clone(),
            inner_vec: vector_query,
        })
    }

    pub fn nearest_to_many(&mut self, vectors: Vec<Bound<'_, PyAny>>) -> PyResult<HybridQuery> {
        let arrays = import_query_vector_list(vectors)?;
        let vector_query = build_vector_query(self.inner.clone(), arrays, self.scan_memory)?;
        Ok(HybridQuery {
            inner_fts: self.clone(),
            inner_vec: vector_query,
        })
    }

    pub fn explain_plan(self_: PyRef<'_, Self>, verbose: bool) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_
            .inner
            .clone()
            .full_text_search(self_.fts_query_for_execution());
        let options = query_execution_options(None, None, self_.scan_memory);
        future_into_py(self_.py(), async move {
            inner
                .explain_plan_with_options(verbose, options)
                .await
                .infer_error()
        })
    }

    #[pyo3(signature = (distributed_metrics=None))]
    pub fn analyze_plan(
        self_: PyRef<'_, Self>,
        distributed_metrics: Option<String>,
    ) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_
            .inner
            .clone()
            .full_text_search(self_.fts_query_for_execution());
        let options = analyze_plan_options(distributed_metrics.as_deref(), self_.scan_memory)?;
        future_into_py(self_.py(), async move {
            inner.analyze_plan_with_options(options).await.infer_error()
        })
    }

    pub fn get_query(&self) -> String {
        self.fts_query.query.query().clone()
    }

    pub fn wand_factor(&mut self, wand_factor: Option<f32>) -> PyResult<()> {
        self.fts_query.wand_factor = validate_wand_factor(wand_factor)?;
        Ok(())
    }

    pub fn get_wand_factor(&self) -> Option<f32> {
        self.fts_query.wand_factor
    }

    pub fn to_query_request(&self) -> PyQueryRequest {
        let mut req = self.inner.clone().into_request();
        req.full_text_search = Some(self.fts_query.clone());
        let mut py_req =
            PyQueryRequest::from(AnyQuery::Query(req)).with_scan_memory(self.scan_memory);
        if let Some((export_query, export_columns)) = &self.export_fts_query {
            py_req.full_text_search = Some(PyLanceDB(export_query.clone()));
            py_req.full_text_search_columns = Some(export_columns.clone());
        }
        py_req
    }

    pub fn _projection(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        query_request_projection(py, &self.inner.current_request().select)
    }

    pub fn _reranker_query_text(&self) -> String {
        fts_query_reranker_text(&self.fts_query.query)
    }

    pub fn _has_sql_subquery_filter(&self) -> PyResult<bool> {
        query_request_has_sql_subquery_filter(self.inner.current_request().filter.as_ref())
    }
}

#[pyclass(from_py_object)]
#[derive(Clone)]
pub struct VectorQuery {
    inner: LanceDbVectorQuery,
    scan_memory: ScanMemoryOptions,
}

#[pymethods]
impl VectorQuery {
    fn _on_query_snapshot(&self, snapshot: &crate::table::Table) -> PyResult<Self> {
        Ok(Self {
            inner: self
                .inner
                .clone()
                .with_query_snapshot(snapshot.inner_ref()?),
            scan_memory: self.scan_memory,
        })
    }

    pub fn ordered_results(&mut self, ordered: bool) {
        self.inner = self.inner.clone().ordered_results(ordered);
    }

    pub fn _disable_namespace_pushdown(&mut self) {
        self.inner = self.inner.clone().disable_namespace_pushdown();
    }

    pub fn _pin_namespace_version<'py>(
        &self,
        py: Python<'py>,
        version: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mut pinned = self.clone();
        future_into_py(py, async move {
            pinned
                .inner
                .pin_namespace_version(version)
                .await
                .infer_error()?;
            Ok(pinned)
        })
    }

    pub fn _pin_namespace_snapshot<'py>(
        &self,
        py: Python<'py>,
        branch: Option<String>,
        version: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mut pinned = self.clone();
        future_into_py(py, async move {
            pinned
                .inner
                .pin_namespace_snapshot(branch, version)
                .await
                .infer_error()?;
            Ok(pinned)
        })
    }

    pub fn r#where(&mut self, predicate: String) {
        self.inner = self.inner.clone().only_if(predicate);
    }

    pub fn where_expr(&mut self, expr: PyExpr) {
        self.inner = self.inner.clone().only_if_expr(expr.0);
    }

    pub fn add_query_vector(&mut self, vector: Bound<'_, PyAny>) -> PyResult<()> {
        let data: ArrayData = ArrayData::from_pyarrow_bound(&vector)?;
        let array = prepare_query_vector(make_array(data))?;
        self.inner = self.inner.clone().add_query_vector(array).infer_error()?;
        Ok(())
    }

    pub fn select(&mut self, columns: Vec<(String, String)>) {
        self.inner = self.inner.clone().select(Select::dynamic(&columns));
    }

    pub fn select_expr(&mut self, columns: Vec<(String, PyExpr)>) {
        let pairs: Vec<(String, lancedb::expr::DfExpr)> =
            columns.into_iter().map(|(name, e)| (name, e.0)).collect();
        self.inner = self.inner.clone().select(Select::Expr(pairs));
    }

    pub fn select_columns(&mut self, columns: Vec<String>) {
        self.inner = self.inner.clone().select(Select::columns(&columns));
    }

    pub fn limit(&mut self, limit: u32) {
        self.inner = self.inner.clone().limit(limit as usize);
    }

    pub fn offset(&mut self, offset: u32) {
        self.inner = self.inner.clone().offset(offset as usize);
    }

    pub fn paginate(&mut self, page_size: usize) {
        self.inner = self.inner.clone().paginate(page_size);
    }

    pub fn page_token(&mut self, token: Option<String>) {
        match token {
            Some(token) => self.inner = self.inner.clone().page_token(token),
            None => self.inner.mut_query().clear_page_token(),
        }
    }

    pub fn max_results(&mut self, max_results: usize) {
        self.inner = self.inner.clone().max_results(max_results);
    }

    pub fn order_by(&mut self, ordering: Option<Vec<PyColumnOrdering>>) -> PyResult<()> {
        let ordering =
            ordering.map(|ordering| ordering.into_iter().map(ColumnOrdering::from).collect());
        self.inner = self.inner.clone().order_by(ordering);
        Ok(())
    }

    #[pyo3(signature = (enabled=None))]
    pub fn fast_search(&mut self, enabled: Option<bool>) {
        self.inner
            .mut_query()
            .set_fast_search(enabled.unwrap_or(true));
    }

    pub fn use_rte(&mut self, enable: bool) {
        self.inner = self.inner.clone().use_rte(enable);
    }

    pub fn use_scalar_index(&mut self, enabled: bool) {
        self.inner = self.inner.clone().use_scalar_index(enabled);
    }

    pub fn with_row_id(&mut self) {
        self.inner = self.inner.clone().with_row_id();
    }

    pub fn _set_with_row_id(&mut self, enabled: bool) {
        self.inner.mut_query().with_row_id = enabled;
    }

    pub fn _limit_offset(&self) -> (Option<usize>, Option<usize>) {
        let request = &self.inner.current_request().base;
        (request.limit, request.offset)
    }

    /// Copy of this query that fetches `limit` single-mode rerank candidates
    /// without an offset, so the caller can apply the offset after reranking.
    pub fn _rerank_candidates(&self, limit: u32) -> Self {
        let mut query = self.clone();
        let request = query.inner.mut_query();
        request.limit = Some(limit as usize);
        request.offset = None;
        query
    }

    pub fn column(&mut self, column: String) {
        self.inner = self.inner.clone().column(&column);
    }

    pub fn distance_type(&mut self, distance_type: String) -> PyResult<()> {
        let distance_type = parse_distance_type(distance_type)?;
        self.inner = self.inner.clone().distance_type(distance_type);
        Ok(())
    }

    pub fn postfilter(&mut self) {
        self.inner = self.inner.clone().postfilter();
    }

    pub fn refine_factor(&mut self, refine_factor: u32) {
        self.inner = self.inner.clone().refine_factor(refine_factor);
    }

    pub fn nprobes(&mut self, nprobe: u32) -> PyResult<()> {
        self.inner = self.inner.clone().nprobes(nprobe as usize).infer_error()?;
        Ok(())
    }

    pub fn search_effort(&mut self, search_effort: Option<f64>) -> PyResult<()> {
        self.inner = self
            .inner
            .clone()
            .search_effort(search_effort)
            .infer_error()?;
        Ok(())
    }

    pub fn query_parallelism(&mut self, parallelism: Option<i32>) -> PyResult<()> {
        self.inner = self
            .inner
            .clone()
            .query_parallelism(parallelism)
            .infer_error()?;
        Ok(())
    }

    pub fn minimum_nprobes(&mut self, minimum_nprobes: u32) -> PyResult<()> {
        self.inner = self
            .inner
            .clone()
            .minimum_nprobes(minimum_nprobes as usize)
            .infer_error()?;
        Ok(())
    }

    pub fn maximum_nprobes(&mut self, maximum_nprobes: u32) -> PyResult<()> {
        let maximum_nprobes = if maximum_nprobes == 0 {
            None
        } else {
            Some(maximum_nprobes as usize)
        };
        self.inner = self
            .inner
            .clone()
            .maximum_nprobes(maximum_nprobes)
            .infer_error()?;
        Ok(())
    }

    #[pyo3(signature = (lower_bound=None, upper_bound=None))]
    pub fn distance_range(&mut self, lower_bound: Option<f32>, upper_bound: Option<f32>) {
        self.inner = self.inner.clone().distance_range(lower_bound, upper_bound);
    }

    pub fn ef(&mut self, ef: u32) {
        self.inner = self.inner.clone().ef(ef as usize);
    }

    pub fn approx_mode(&mut self, approx_mode: String) -> PyResult<()> {
        let approx_mode = ApproxMode::try_from(approx_mode.as_str()).infer_error()?;
        self.inner = self.inner.clone().approx_mode(approx_mode);
        Ok(())
    }

    pub fn bypass_vector_index(&mut self) {
        self.inner = self.inner.clone().bypass_vector_index()
    }

    pub fn io_buffer_size(&mut self, size: Option<u64>) -> PyResult<()> {
        self.scan_memory.set_io_buffer_size(size)
    }

    pub fn batch_readahead(&mut self, nbatches: Option<usize>) -> PyResult<()> {
        self.scan_memory.set_batch_readahead(nbatches)
    }

    pub fn fragment_readahead(&mut self, nfragments: Option<usize>) -> PyResult<()> {
        self.scan_memory.set_fragment_readahead(nfragments)
    }

    pub fn batch_size_bytes(&mut self, size: Option<u64>) -> PyResult<()> {
        self.scan_memory.set_batch_size_bytes(size)
    }

    #[pyo3(signature = ())]
    pub fn output_schema(self_: PyRef<'_, Self>) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_.inner.clone();
        let scan_memory = self_.scan_memory;
        future_into_py(self_.py(), async move {
            let mut opts = QueryExecutionOptions::default();
            scan_memory.apply_to(&mut opts);
            let schema = inner.output_schema_with_options(opts).await.infer_error()?;
            Python::attach(|py| schema.to_pyarrow(py).map(|obj| obj.unbind()))
        })
    }

    #[pyo3(signature = (track, cap=None))]
    pub fn execute_with_metadata<'py>(
        &self,
        py: Python<'py>,
        track: bool,
        cap: Option<std::num::NonZeroU64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        crate::query_result::execute_with_metadata(
            py,
            self.inner.clone(),
            track,
            cap,
            self.scan_memory,
        )
    }

    #[pyo3(signature = (max_batch_length=None, timeout=None))]
    pub fn execute(
        self_: PyRef<'_, Self>,
        max_batch_length: Option<u32>,
        timeout: Option<Duration>,
    ) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_.inner.clone();
        let scan_memory = self_.scan_memory;
        future_into_py(self_.py(), async move {
            let opts = query_execution_options(max_batch_length, timeout, scan_memory);
            let inner_stream = inner.execute_with_options(opts).await.infer_error()?;
            Ok(RecordBatchStream::new(inner_stream))
        })
    }

    /// Execute this query eagerly and return an Arrow C Stream reader.
    ///
    /// The returned reader exposes batches already collected in Rust, so
    /// `pyarrow` can build a table without a Python future per batch. `None`
    /// leaves out the core's default 1024-row output slicing.
    #[pyo3(signature = (max_batch_length=None, timeout=None))]
    pub fn execute_to_reader(
        self_: PyRef<'_, Self>,
        max_batch_length: Option<u32>,
        timeout: Option<Duration>,
    ) -> PyResult<Bound<'_, PyAny>> {
        crate::arrow::execute_to_reader(
            self_.py(),
            self_.inner.clone(),
            max_batch_length,
            timeout,
            self_.scan_memory,
        )
    }

    #[pyo3(signature = (max_batch_length=None, timeout=None))]
    pub fn execute_to_reader_sync(
        self_: PyRef<'_, Self>,
        max_batch_length: Option<u32>,
        timeout: Option<Duration>,
    ) -> PyResult<Py<PyAny>> {
        execute_to_reader_sync(
            self_.py(),
            self_.inner.clone(),
            max_batch_length,
            timeout,
            self_.scan_memory,
        )
    }

    pub fn explain_plan(self_: PyRef<'_, Self>, verbose: bool) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_.inner.clone();
        let options = query_execution_options(None, None, self_.scan_memory);
        future_into_py(self_.py(), async move {
            inner
                .explain_plan_with_options(verbose, options)
                .await
                .infer_error()
        })
    }

    #[pyo3(signature = (distributed_metrics=None))]
    pub fn analyze_plan(
        self_: PyRef<'_, Self>,
        distributed_metrics: Option<String>,
    ) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_.inner.clone();
        let options = analyze_plan_options(distributed_metrics.as_deref(), self_.scan_memory)?;
        future_into_py(self_.py(), async move {
            inner.analyze_plan_with_options(options).await.infer_error()
        })
    }

    pub fn nearest_to_text(&mut self, query: Bound<'_, PyDict>) -> PyResult<HybridQuery> {
        let base_query = self.inner.clone().into_plain();
        let mut base_py = Query::new(base_query);
        base_py.scan_memory = self.scan_memory;
        let fts_query = base_py.nearest_to_text(query)?;
        Ok(HybridQuery {
            inner_vec: self.clone(),
            inner_fts: fts_query,
        })
    }

    pub fn to_query_request(&self) -> PyQueryRequest {
        PyQueryRequest::from(AnyQuery::VectorQuery(self.inner.clone().into_request()))
            .with_scan_memory(self.scan_memory)
    }

    pub fn _projection(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        query_request_projection(py, &self.inner.current_request().base.select)
    }

    pub fn _multivector_meta(&self) -> Option<(Option<String>, usize)> {
        let req = self.inner.current_request();
        if req.query_vector.len() > 1 {
            Some((req.column.clone(), req.query_vector[0].len()))
        } else {
            None
        }
    }
}

#[pyclass]
pub struct HybridQuery {
    inner_vec: VectorQuery,
    inner_fts: FTSQuery,
}

#[pymethods]
impl HybridQuery {
    fn _on_query_snapshot(&self, snapshot: &crate::table::Table) -> PyResult<Self> {
        Ok(Self {
            inner_vec: self.inner_vec._on_query_snapshot(snapshot)?,
            inner_fts: self.inner_fts._on_query_snapshot(snapshot)?,
        })
    }

    pub fn r#where(&mut self, predicate: String) {
        self.inner_vec.r#where(predicate.clone());
        self.inner_fts.r#where(predicate);
    }

    pub fn where_expr(&mut self, expr: PyExpr) {
        self.inner_vec.where_expr(expr.clone());
        self.inner_fts.where_expr(expr);
    }

    pub fn select(&mut self, columns: Vec<(String, String)>) {
        self.inner_vec.select(columns.clone());
        self.inner_fts.select(columns);
    }

    pub fn select_expr(&mut self, columns: Vec<(String, PyExpr)>) {
        self.inner_vec.select_expr(columns.clone());
        self.inner_fts.select_expr(columns);
    }

    pub fn select_columns(&mut self, columns: Vec<String>) {
        self.inner_vec.select_columns(columns.clone());
        self.inner_fts.select_columns(columns);
    }

    pub fn limit(&mut self, limit: u32) {
        self.inner_vec.limit(limit);
        self.inner_fts.limit(limit);
    }

    pub fn offset(&mut self, offset: u32) {
        self.inner_vec.offset(offset);
        self.inner_fts.offset(offset);
    }

    pub fn paginate(&mut self, page_size: usize) {
        self.inner_vec.paginate(page_size);
        self.inner_fts.paginate(page_size);
    }

    pub fn page_token(&mut self, token: Option<String>) {
        self.inner_vec.page_token(token.clone());
        self.inner_fts.page_token(token);
    }

    pub fn max_results(&mut self, max_results: usize) {
        self.inner_vec.max_results(max_results);
        self.inner_fts.max_results(max_results);
    }

    pub fn order_by(&mut self, ordering: Option<Vec<PyColumnOrdering>>) -> PyResult<()> {
        self.inner_vec.order_by(ordering.clone())?;
        self.inner_fts.order_by(ordering)?;
        Ok(())
    }

    #[pyo3(signature = (enabled=None))]
    pub fn fast_search(&mut self, enabled: Option<bool>) {
        self.inner_vec.fast_search(enabled);
        self.inner_fts.fast_search(enabled);
    }

    pub fn with_row_id(&mut self) {
        self.inner_fts.with_row_id();
        self.inner_vec.with_row_id();
    }

    pub fn _set_with_row_id(&mut self, enabled: bool) {
        self.inner_fts._set_with_row_id(enabled);
        self.inner_vec._set_with_row_id(enabled);
    }

    pub fn postfilter(&mut self) {
        self.inner_vec.postfilter();
        self.inner_fts.postfilter();
    }

    pub fn use_rte(&mut self, enable: bool) {
        self.inner_vec.use_rte(enable);
        self.inner_fts.use_rte(enable);
    }

    pub fn use_scalar_index(&mut self, enabled: bool) {
        self.inner_vec.use_scalar_index(enabled);
        self.inner_fts.use_scalar_index(enabled);
    }

    pub fn io_buffer_size(&mut self, size: Option<u64>) -> PyResult<()> {
        self.inner_vec.io_buffer_size(size)?;
        self.inner_fts.io_buffer_size(size)?;
        Ok(())
    }

    pub fn batch_readahead(&mut self, nbatches: Option<usize>) -> PyResult<()> {
        self.inner_vec.batch_readahead(nbatches)?;
        self.inner_fts.batch_readahead(nbatches)?;
        Ok(())
    }

    pub fn fragment_readahead(&mut self, nfragments: Option<usize>) -> PyResult<()> {
        self.inner_vec.fragment_readahead(nfragments)?;
        self.inner_fts.fragment_readahead(nfragments)?;
        Ok(())
    }

    pub fn batch_size_bytes(&mut self, size: Option<u64>) -> PyResult<()> {
        self.inner_vec.batch_size_bytes(size)?;
        self.inner_fts.batch_size_bytes(size)?;
        Ok(())
    }

    pub fn add_query_vector(&mut self, vector: Bound<'_, PyAny>) -> PyResult<()> {
        self.inner_vec.add_query_vector(vector)
    }

    pub fn column(&mut self, column: String) {
        self.inner_vec.column(column);
    }

    pub fn distance_type(&mut self, distance_type: String) -> PyResult<()> {
        self.inner_vec.distance_type(distance_type)
    }

    pub fn refine_factor(&mut self, refine_factor: u32) {
        self.inner_vec.refine_factor(refine_factor);
    }

    pub fn nprobes(&mut self, nprobe: u32) -> PyResult<()> {
        self.inner_vec.nprobes(nprobe)
    }

    pub fn search_effort(&mut self, search_effort: Option<f64>) -> PyResult<()> {
        self.inner_vec.search_effort(search_effort)
    }

    pub fn query_parallelism(&mut self, parallelism: Option<i32>) -> PyResult<()> {
        self.inner_vec.query_parallelism(parallelism)
    }

    pub fn minimum_nprobes(&mut self, minimum_nprobes: u32) -> PyResult<()> {
        self.inner_vec.minimum_nprobes(minimum_nprobes)
    }

    pub fn maximum_nprobes(&mut self, maximum_nprobes: u32) -> PyResult<()> {
        self.inner_vec.maximum_nprobes(maximum_nprobes)
    }

    pub fn ef(&mut self, ef: u32) {
        self.inner_vec.ef(ef);
    }

    pub fn approx_mode(&mut self, approx_mode: String) -> PyResult<()> {
        self.inner_vec.approx_mode(approx_mode)
    }

    pub fn bypass_vector_index(&mut self) {
        self.inner_vec.bypass_vector_index();
    }

    #[pyo3(signature = (lower_bound=None, upper_bound=None))]
    pub fn distance_range(&mut self, lower_bound: Option<f32>, upper_bound: Option<f32>) {
        self.inner_vec.distance_range(lower_bound, upper_bound);
    }

    pub fn to_vector_query(&mut self) -> PyResult<VectorQuery> {
        let mut inner = self.inner_vec.inner.clone().ordered_results(true);
        let fts_requires_local = self
            .inner_fts
            .inner
            .clone()
            .full_text_search(self.inner_fts.fts_query_for_execution())
            .requires_local_namespace_execution();
        if fts_requires_local || inner.requires_local_namespace_execution() {
            inner = inner.disable_namespace_pushdown();
        }
        Ok(VectorQuery {
            inner,
            scan_memory: self.inner_vec.scan_memory,
        })
    }

    pub fn to_fts_query(&mut self) -> PyResult<FTSQuery> {
        let mut inner = self.inner_fts.inner.clone().ordered_results(true);
        let fts_requires_local = inner
            .clone()
            .full_text_search(self.inner_fts.fts_query_for_execution())
            .requires_local_namespace_execution();
        if fts_requires_local || self.inner_vec.inner.requires_local_namespace_execution() {
            inner = inner.disable_namespace_pushdown();
        }
        Ok(FTSQuery {
            inner,
            fts_query: self.inner_fts.fts_query.clone(),
            export_fts_query: self.inner_fts.export_fts_query.clone(),
            scan_memory: self.inner_fts.scan_memory,
        })
    }

    pub fn get_limit(&mut self) -> Option<u32> {
        self.inner_fts
            .inner
            .current_request()
            .limit
            .map(|i| i as u32)
    }

    pub fn get_with_row_id(&mut self) -> bool {
        self.inner_fts.inner.current_request().with_row_id
    }

    pub fn wand_factor(&mut self, wand_factor: Option<f32>) -> PyResult<()> {
        let validated = validate_wand_factor(wand_factor)?;
        self.inner_fts.wand_factor(validated)?;
        Ok(())
    }

    pub fn get_wand_factor(&self) -> Option<f32> {
        self.inner_fts.get_wand_factor()
    }

    pub fn to_query_request(&self) -> PyQueryRequest {
        let mut req = self.inner_fts.to_query_request();
        let vec_req = self.inner_vec.to_query_request();
        req.query_vector = vec_req.query_vector;
        req.column = vec_req.column;
        req.distance_type = vec_req.distance_type;
        req.nprobes = vec_req.nprobes;
        req.minimum_nprobes = vec_req.minimum_nprobes;
        req.maximum_nprobes = vec_req.maximum_nprobes;
        req.search_effort = vec_req.search_effort;
        req.query_parallelism = vec_req.query_parallelism;
        req.ef = vec_req.ef;
        req.approx_mode = vec_req.approx_mode;
        req.refine_factor = vec_req.refine_factor;
        req.bypass_vector_index = vec_req.bypass_vector_index.filter(|&bypass| bypass);
        req.lower_bound = vec_req.lower_bound;
        req.upper_bound = vec_req.upper_bound;
        req
    }

    pub fn _projection(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        query_request_projection(py, &self.inner_fts.inner.current_request().select)
    }

    pub fn _select(&self) -> PySelect {
        PySelect(self.inner_fts.inner.current_request().select.clone())
    }

    pub fn _limit_offset(&self) -> (Option<usize>, usize) {
        hybrid_limit_offset(
            self.inner_fts.inner.current_request(),
            &self.inner_vec.inner.current_request().base,
        )
    }

    pub fn _use_rte(&self) -> Option<bool> {
        self.inner_fts.inner.current_request().use_rte
    }

    pub fn _has_order_by(&self) -> bool {
        [
            &self.inner_fts.inner.current_request().order_by,
            &self.inner_vec.inner.current_request().base.order_by,
        ]
        .into_iter()
        .any(|order_by| order_by.as_ref().is_some_and(|o| !o.is_empty()))
    }
}

/// Pin both hybrid legs to one snapshot before Python executes them
/// separately: the handle's resolved branch version when both legs
/// push down to the namespace server, otherwise one Embedded
/// snapshot. The pin resolves from the handle's currently visible
/// snapshot (its cached branch version, after any read-consistency
/// refresh), so both legs share that snapshot and later commits do
/// not affect the query; Python callers refresh the handle with
/// `checkout_latest()` / `checkout(version)` or reopen the table to
/// read a fresher snapshot.
#[pyfunction]
pub fn _pin_hybrid_snapshot(
    py: Python<'_>,
    mut fts: FTSQuery,
    mut vector: VectorQuery,
) -> PyResult<Bound<'_, PyAny>> {
    future_into_py(py, async move {
        vector
            .inner
            .pin_hybrid_snapshot_with(&mut fts.inner)
            .await
            .infer_error()?;
        Ok((fts, vector))
    })
}

/// Share a fresh eligibility plan without changing Python's reranking path.
#[pyfunction]
pub fn _share_hybrid_subquery_filter(
    py: Python<'_>,
    mut fts: FTSQuery,
    mut vector: VectorQuery,
) -> PyResult<Bound<'_, PyAny>> {
    let options = query_execution_options(None, None, vector.scan_memory);
    future_into_py(py, async move {
        vector
            .inner
            .share_subquery_filter_with_options(&mut fts.inner, &options)
            .await
            .infer_error()?;
        Ok((fts, vector))
    })
}

/// Convert a Python FTS query to JSON string
#[pyfunction]
pub fn fts_query_to_json(query_obj: &Bound<'_, PyAny>) -> PyResult<String> {
    let wrapped: PyLanceDB<FtsQuery> = query_obj.extract()?;
    lancedb::table::datafusion::udtf::fts::to_json(&wrapped.0).map_err(|e| {
        PyErr::new::<pyo3::exceptions::PyValueError, _>(format!(
            "Failed to serialize FTS query to JSON: {}",
            e
        ))
    })
}

fn query_request_projection(py: Python<'_>, select: &Select) -> PyResult<Py<PyAny>> {
    match select {
        Select::All => Ok(py.None()),
        Select::Columns(columns) => Ok(columns.into_pyobject(py)?.into_any().unbind()),
        Select::Dynamic(columns) => Ok(columns.into_pyobject(py)?.into_any().unbind()),
        Select::Expr(pairs) => {
            if let Some(source_cols) = PySelect::source_columns(select)
                && !source_cols.is_empty()
            {
                return Ok(source_cols.into_pyobject(py)?.into_any().unbind());
            }
            let sql_pairs: PyResult<Vec<(&str, String)>> = pairs
                .iter()
                .map(|(name, expr)| {
                    lancedb::expr::expr_to_sql_string(expr)
                        .map(|sql| (name.as_str(), sql))
                        .map_err(|e| PyRuntimeError::new_err(e.to_string()))
                })
                .collect();
            Ok(sql_pairs?.into_pyobject(py)?.into_any().unbind())
        }
    }
}

fn query_request_has_sql_subquery_filter(filter: Option<&QueryFilter>) -> PyResult<bool> {
    match filter {
        Some(QueryFilter::Sql(sql)) => Ok(lancedb::table::query::uses_sql_subquery_filter(sql)),
        Some(QueryFilter::Datafusion(expr)) => {
            let sql = lancedb::expr::expr_to_sql_string(expr)
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            Ok(lancedb::table::query::uses_sql_subquery_filter(&sql))
        }
        Some(QueryFilter::Substrait(_)) | None => Ok(false),
    }
}

fn fts_query_reranker_text(query: &FtsQuery) -> String {
    match query {
        FtsQuery::Match(q) => q.terms.clone(),
        FtsQuery::Phrase(q) => format!("\"{}\"", q.terms),
        FtsQuery::Boost(q) => fts_query_reranker_text(&q.positive),
        FtsQuery::MultiMatch(q) => q
            .match_queries
            .first()
            .map(|m| m.terms.clone())
            .unwrap_or_default(),
        FtsQuery::CombinedFields(q) => q.terms().to_string(),
        FtsQuery::Boolean(q) => q
            .must
            .iter()
            .chain(q.should.iter())
            .map(fts_query_reranker_text)
            .filter(|text| !text.is_empty())
            .collect::<Vec<_>>()
            .join(" "),
    }
}

fn hybrid_limit_offset(
    fts_req: &lancedb::query::QueryRequest,
    vec_req: &lancedb::query::QueryRequest,
) -> (Option<usize>, usize) {
    let limit = fts_req.limit.or(vec_req.limit);
    let offset = fts_req
        .offset
        .filter(|&o| o != 0)
        .or(vec_req.offset)
        .unwrap_or(0);
    (limit, offset)
}

fn match_query_has_non_multimatch_options(query: &MatchQuery) -> bool {
    query.fuzziness != Some(0)
        || query.max_expansions != 50
        || query.prefix_length != 0
        || query.document_granularity.is_some()
}

fn fts_query_loses_options_on_py_export(query: &FtsQuery) -> bool {
    match query {
        FtsQuery::Match(_) | FtsQuery::Phrase(_) | FtsQuery::CombinedFields(_) => false,
        FtsQuery::MultiMatch(mm) => mm
            .match_queries
            .iter()
            .any(match_query_has_non_multimatch_options),
        FtsQuery::Boost(b) => {
            fts_query_loses_options_on_py_export(&b.positive)
                || fts_query_loses_options_on_py_export(&b.negative)
        }
        FtsQuery::Boolean(b) => b
            .must
            .iter()
            .chain(b.should.iter())
            .chain(b.must_not.iter())
            .any(fts_query_loses_options_on_py_export),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_count_rows_cloned_fts_query_clears_wand_factor() {
        let mut original_fts_query = FullTextSearchQuery::new("machine learning".to_string());
        original_fts_query.wand_factor = Some(0.8);

        let mut count_fts_query = original_fts_query.clone();
        count_fts_query.wand_factor = None;

        assert_eq!(original_fts_query.wand_factor, Some(0.8));
        assert_eq!(count_fts_query.wand_factor, None);
    }

    #[test]
    fn test_hybrid_limit_offset_precedence() {
        let mut fts = lancedb::query::QueryRequest::default();
        let mut vec = lancedb::query::QueryRequest::default();
        assert_eq!(hybrid_limit_offset(&fts, &vec), (None, 0));

        fts.limit = Some(0);
        vec.limit = Some(10);
        assert_eq!(hybrid_limit_offset(&fts, &vec), (Some(0), 0));

        fts.limit = None;
        vec.limit = Some(0);
        assert_eq!(hybrid_limit_offset(&fts, &vec), (Some(0), 0));

        fts.offset = Some(0);
        vec.offset = Some(5);
        assert_eq!(hybrid_limit_offset(&fts, &vec), (Some(0), 5));

        fts.offset = Some(3);
        vec.offset = Some(5);
        assert_eq!(hybrid_limit_offset(&fts, &vec), (Some(0), 3));
    }

    #[test]
    fn test_query_request_has_sql_subquery_filter_variants() {
        assert!(!query_request_has_sql_subquery_filter(None).unwrap());

        let plain_sql = QueryFilter::Sql("id > 1".to_string());
        assert!(!query_request_has_sql_subquery_filter(Some(&plain_sql)).unwrap());

        let subquery_sql = QueryFilter::Sql("id IN (SELECT id FROM t)".to_string());
        assert!(query_request_has_sql_subquery_filter(Some(&subquery_sql)).unwrap());

        let df_filter = QueryFilter::Datafusion(lancedb::expr::col("id").gt(lancedb::expr::lit(1)));
        assert!(!query_request_has_sql_subquery_filter(Some(&df_filter)).unwrap());

        let substrait_filter = QueryFilter::Substrait(Arc::from([1u8, 2, 3]));
        assert!(!query_request_has_sql_subquery_filter(Some(&substrait_filter)).unwrap());
    }

    #[test]
    fn test_fts_query_reranker_text_variants() {
        assert_eq!(
            fts_query_reranker_text(&FtsQuery::Match(MatchQuery::new("hello world".to_string()))),
            "hello world"
        );
        assert_eq!(
            fts_query_reranker_text(&FtsQuery::Phrase(PhraseQuery::new(
                "exact phrase".to_string()
            ))),
            "\"exact phrase\""
        );

        let boost = FtsQuery::Boost(BoostQuery::new(
            MatchQuery::new("positive terms".to_string()).into(),
            MatchQuery::new("negative terms".to_string()).into(),
            Some(0.5),
        ));
        assert_eq!(fts_query_reranker_text(&boost), "positive terms");

        let multi_match =
            MultiMatchQuery::try_new("multi terms".to_string(), vec!["text".into()]).unwrap();
        assert_eq!(
            fts_query_reranker_text(&FtsQuery::MultiMatch(multi_match)),
            "multi terms"
        );

        let mut empty_mm = MultiMatchQuery::try_new("hello".into(), vec!["text".into()]).unwrap();
        empty_mm.match_queries.clear();
        assert_eq!(fts_query_reranker_text(&FtsQuery::MultiMatch(empty_mm)), "");

        let combined = CombinedFieldsQuery::try_new(
            "combined terms".to_string(),
            vec!["title".into(), "body".into()],
        )
        .unwrap();
        assert_eq!(
            fts_query_reranker_text(&FtsQuery::CombinedFields(combined)),
            "combined terms"
        );

        let nested_boolean = FtsQuery::Boolean(BooleanQuery::new(vec![
            (
                Occur::Should,
                PhraseQuery::new("should phrase".to_string()).into(),
            ),
            (Occur::Must, MatchQuery::new("must one".to_string()).into()),
            (
                Occur::MustNot,
                MatchQuery::new("excluded".to_string()).into(),
            ),
            (Occur::Must, MatchQuery::new(String::new()).into()),
            (
                Occur::Should,
                BooleanQuery::new(vec![
                    (
                        Occur::Must,
                        MatchQuery::new("nested must".to_string()).into(),
                    ),
                    (
                        Occur::Should,
                        MatchQuery::new("nested should".to_string()).into(),
                    ),
                    (
                        Occur::MustNot,
                        MatchQuery::new("nested excluded".to_string()).into(),
                    ),
                ])
                .into(),
            ),
        ]));
        assert_eq!(
            fts_query_reranker_text(&nested_boolean),
            "must one \"should phrase\" nested must nested should"
        );
    }

    #[test]
    fn test_apply_fts_query_columns_preserves_multimatch_options_and_validates_conflicts() {
        let cols = vec!["title".to_string(), "body".to_string()];
        let custom_match = MatchQuery::new("apple".to_string())
            .with_boost(2.5)
            .with_fuzziness(Some(1))
            .with_max_expansions(51)
            .with_operator(Operator::And)
            .with_prefix_length(2)
            .with_document_granularity(DocumentGranularity::Row);

        let bound = apply_fts_query_columns(FtsQuery::Match(custom_match.clone()), &cols).unwrap();
        assert!(fts_query_loses_options_on_py_export(&bound));
        match bound {
            FtsQuery::MultiMatch(mm) => {
                assert_eq!(mm.match_queries.len(), 2);
                assert_eq!(
                    mm.match_queries[0],
                    custom_match.clone().with_column(Some("title".to_string()))
                );
                assert_eq!(
                    mm.match_queries[1],
                    custom_match.with_column(Some("body".to_string()))
                );
            }
            other => panic!("expected MultiMatch, got {other:?}"),
        }

        // Default MatchQuery expands to MultiMatch without losing options on Python export.
        let default_bound =
            apply_fts_query_columns(FtsQuery::Match(MatchQuery::new("apple".to_string())), &cols)
                .unwrap();
        assert!(!fts_query_loses_options_on_py_export(&default_bound));

        // Nested BooleanQuery with fuzzy multi-column MatchQuery flags Python export loss.
        let nested_fuzzy = FtsQuery::Boolean(BooleanQuery::new(vec![(
            Occur::Must,
            MatchQuery::new("aple".to_string())
                .with_fuzziness(Some(2))
                .into(),
        )]));
        let bound_nested = apply_fts_query_columns(nested_fuzzy, &cols).unwrap();
        assert!(fts_query_loses_options_on_py_export(&bound_nested));

        // Matching explicit MultiMatchQuery is preserved without duplicating leaves.
        let explicit_mm = MultiMatchQuery::try_new("apple".to_string(), cols.clone()).unwrap();
        let bound_mm =
            apply_fts_query_columns(FtsQuery::MultiMatch(explicit_mm.clone()), &cols).unwrap();
        assert_eq!(bound_mm, FtsQuery::MultiMatch(explicit_mm));

        // PhraseQuery binds a single column and rejects multiple columns.
        let phrase = FtsQuery::Phrase(PhraseQuery::new("apple pie".to_string()));
        let bound_phrase = apply_fts_query_columns(phrase.clone(), &["title".to_string()]).unwrap();
        assert_eq!(
            bound_phrase,
            FtsQuery::Phrase(
                PhraseQuery::new("apple pie".to_string()).with_column(Some("title".to_string()))
            )
        );
        assert!(
            apply_fts_query_columns(phrase, &cols)
                .unwrap_err()
                .to_string()
                .contains("multiple columns")
        );

        // Explicit column conflicts fail with an informative error.
        let conflict_match =
            FtsQuery::Match(MatchQuery::new("apple".to_string()).with_column(Some("title".into())));
        assert!(
            apply_fts_query_columns(conflict_match, &["body".to_string()])
                .unwrap_err()
                .to_string()
                .contains("Conflicting columns")
        );

        let conflict_combined = FtsQuery::CombinedFields(
            CombinedFieldsQuery::try_new("apple".to_string(), cols).unwrap(),
        );
        assert!(
            apply_fts_query_columns(conflict_combined, &["title".to_string()])
                .unwrap_err()
                .to_string()
                .contains("Conflicting columns")
        );
    }
}
