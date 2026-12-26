// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::num::NonZeroU64;
use std::sync::Arc;

use lancedb::query::metadata_reader::QueryResultReader;
use lancedb::query::{ExecutableQuery, MetadataRequest, TrackTotalHits};
use pyo3::{Bound, PyAny, PyResult, Python, exceptions::PyRuntimeError, pyclass, pymethods};

use crate::{
    arrow::{batch_to_pyarrow, schema_to_pyarrow},
    error::PythonErrorExt,
    runtime::future_into_py,
};

#[pyclass]
pub struct NativeQueryResult(Arc<QueryResultReader>);

pub fn execute_with_metadata<Q: ExecutableQuery + Send + 'static>(
    py: Python<'_>,
    query: Q,
    track: bool,
    cap: Option<NonZeroU64>,
    scan_memory: crate::query::ScanMemoryOptions,
) -> PyResult<Bound<'_, PyAny>> {
    let mode = match (track, cap) {
        (_, Some(cap)) => TrackTotalHits::UpTo(cap),
        (true, None) => TrackTotalHits::Exact,
        (false, None) => TrackTotalHits::Off,
    };
    let request = MetadataRequest::new().track_total_hits(mode);
    future_into_py(py, async move {
        let result = query
            .execute_with_metadata(
                crate::query::query_execution_options(None, None, scan_memory),
                request,
            )
            .await
            .infer_error()?;
        Ok(NativeQueryResult(Arc::new(QueryResultReader::new(result))))
    })
}

#[pymethods]
impl NativeQueryResult {
    fn next_batch<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let reader = self.0.clone();
        future_into_py(py, async move {
            let batch = reader.next().await.infer_error()?;
            Python::attach(|py| {
                batch
                    .map(|batch| batch_to_pyarrow(batch, py).map(Bound::unbind))
                    .transpose()
            })
        })
    }

    fn total_hits(&self) -> PyResult<Option<(u64, &'static str)>> {
        let metadata = self
            .0
            .metadata()
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        Ok(metadata
            .total_hits
            .as_ref()
            .map(|hits| (hits.value, hits.relation.as_str())))
    }

    fn next_page_token(&self) -> PyResult<Option<String>> {
        let metadata = self
            .0
            .metadata()
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        Ok(metadata.next_page_token.clone())
    }

    fn schema(&self, py: Python<'_>) -> PyResult<pyo3::Py<PyAny>> {
        schema_to_pyarrow(&self.0.schema(), py).map(Bound::unbind)
    }

    fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let reader = self.0.clone();
        future_into_py(py, async move {
            reader.close().await;
            Ok(())
        })
    }
}
