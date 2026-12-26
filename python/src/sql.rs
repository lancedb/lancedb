// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use chrono::{DateTime, Utc};
use pyo3::{Bound, PyAny, PyRef, PyResult, prelude::PyAnyMethods, pyclass, pymethods};
use uuid::Uuid;

use crate::arrow::RecordBatchStream;
use crate::error::PythonErrorExt;
use crate::runtime::future_into_py;

#[pyclass(name = "SqlQuery")]
pub struct Query {
    inner: Arc<lancedb::sql::Query>,
}

impl Query {
    pub(crate) fn new(inner: lancedb::sql::Query) -> Self {
        Self {
            inner: Arc::new(inner),
        }
    }
}

#[pymethods]
impl Query {
    #[getter]
    pub fn id(&self) -> Uuid {
        self.inner.id()
    }

    #[getter]
    pub fn job_id(&self) -> Option<String> {
        self.inner.job_id()
    }

    pub fn describe(self_: PyRef<'_, Self>) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_.inner.clone();
        future_into_py(self_.py(), async move {
            inner
                .describe()
                .await
                .map(QueryDescription::from)
                .infer_error()
        })
    }

    pub fn reader(self_: PyRef<'_, Self>) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_.inner.clone();
        future_into_py(self_.py(), async move {
            let stream = inner.reader().await.infer_error()?;
            Ok(RecordBatchStream::new(stream))
        })
    }

    pub fn cancel(self_: PyRef<'_, Self>) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_.inner.clone();
        future_into_py(self_.py(), async move {
            inner.cancel().await.infer_error()?;
            Ok(())
        })
    }
}

#[pyclass(get_all, skip_from_py_object)]
#[derive(Clone)]
pub struct QueryDescription {
    id: Uuid,
    job_id: Option<String>,
    status: String,
    progress: Option<f64>,
    expires_at: Option<DateTime<Utc>>,
}

#[pymethods]
impl QueryDescription {
    fn __repr__(slf: &Bound<'_, Self>) -> PyResult<String> {
        Ok(format!(
            "QueryDescription(id={}, job_id={}, status={}, progress={}, expires_at={})",
            slf.getattr("id")?.repr()?,
            slf.getattr("job_id")?.repr()?,
            slf.getattr("status")?.repr()?,
            slf.getattr("progress")?.repr()?,
            slf.getattr("expires_at")?.repr()?,
        ))
    }
}

impl From<lancedb::sql::QueryDescription> for QueryDescription {
    fn from(description: lancedb::sql::QueryDescription) -> Self {
        Self {
            id: description.id,
            job_id: description.job_id,
            status: description.status.to_string(),
            progress: description.progress,
            expires_at: description.expires_at,
        }
    }
}
