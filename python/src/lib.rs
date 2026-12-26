// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use arrow::RecordBatchStream;
use connection::{Connection, connect, connect_namespace, connect_namespace_client};
use env_logger::Env;
use expr::{PyExpr, expr_col, expr_func, expr_lit};
use index::IndexConfig;
use permutation::{PyAsyncPermutationBuilder, PyPermutationReader};
use pyo3::{
    Borrowed, Bound, FromPyObject, PyAny, PyErr, PyResult, Python, pyfunction, pymodule,
    types::{PyAnyMethods, PyModule, PyModuleMethods},
    wrap_pyfunction,
};
use query::{FTSQuery, HybridQuery, Query, VectorQuery};
use session::Session;
use table::{
    AddColumnsResult, AddResult, AlterColumnsResult, DeleteResult, DropColumnsResult, FtsToken,
    FunctionColumnAutoRefreshStatus, FunctionColumnLastRefreshJob, FunctionColumnStatus,
    FunctionColumnVersionStatus, FunctionErrorFragment, FunctionErrorRecord, FunctionErrors,
    MergeResult, PyBlobFile, RTEWriteSpec, RefreshColumnResult, RefreshMaterializedViewResult,
    Table, UpdateFieldMetadataResult, UpdateResult,
};

pub mod arrow;
pub mod authz;
pub mod catalog;
pub mod connection;
pub mod error;
pub mod expr;
pub mod header;
pub mod index;
pub mod job;
mod listing;
pub mod namespace;
pub mod oauth;
pub mod object_store;
pub mod otel;
pub mod permutation;
pub mod query;
mod query_result;
pub mod runtime;
pub mod session;
pub mod sql;
mod sync_stream;
pub mod table;
pub mod util;

const MAX_SHUTDOWN_TIMEOUT_SECS: f64 = 1_000_000_000.0;

#[derive(Clone, Copy)]
struct RealFloat(f64);

impl<'a, 'py> FromPyObject<'a, 'py> for RealFloat {
    type Error = PyErr;

    fn extract(ob: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        if ob.is_instance_of::<pyo3::types::PyBool>() {
            return Err(pyo3::exceptions::PyTypeError::new_err(
                "timeout_secs must be a real number",
            ));
        }
        Ok(Self(ob.extract::<f64>()?))
    }
}

/// Shut down the shared Tokio runtime (see `runtime::shutdown`).
///
/// Registered below as a Python `atexit` callback and exposed to Python so
/// callers can release runtime worker threads before process exit. `atexit`
/// runs while the interpreter is still fully valid, which is the coordinated,
/// bounded exit the runtime otherwise never gets.
///
/// Runs the actual wait with the GIL released (`Python::detach`): shutdown
/// blocks the calling thread waiting on the runtime's own worker threads,
/// and if any in-flight task needs the GIL to finish (e.g. one that calls
/// back into Python), holding it here while waiting on that same task would
/// deadlock rather than time out.
#[pyfunction]
#[pyo3(signature = (timeout_secs = RealFloat(5.0)))]
fn shutdown_runtime(py: Python<'_>, timeout_secs: RealFloat) -> PyResult<()> {
    let secs = timeout_secs.0;
    if !secs.is_finite() || secs < 0.0 || secs > MAX_SHUTDOWN_TIMEOUT_SECS {
        return Err(pyo3::exceptions::PyValueError::new_err(format!(
            "timeout_secs must be a finite number between 0 and {MAX_SHUTDOWN_TIMEOUT_SECS}"
        )));
    }
    let timeout = std::time::Duration::try_from_secs_f64(secs).map_err(|err| {
        pyo3::exceptions::PyValueError::new_err(format!("invalid timeout_secs: {err}"))
    })?;
    if std::time::Instant::now().checked_add(timeout).is_none() {
        return Err(pyo3::exceptions::PyValueError::new_err(
            "timeout_secs exceeds supported deadline range",
        ));
    }
    if tokio::runtime::Handle::try_current().is_ok() {
        return Err(pyo3::exceptions::PyRuntimeError::new_err(
            "Cannot shut down the Tokio runtime from inside a Tokio runtime thread",
        ));
    }
    py.detach(|| runtime::shutdown(timeout));
    Ok(())
}

#[pyfunction]
fn _is_runtime_thread() -> bool {
    tokio::runtime::Handle::try_current().is_ok()
}

#[pyfunction]
fn _doc_url(campaign: &str) -> PyResult<String> {
    let link = lancedb::docs::DocLink::from_campaign(campaign).ok_or_else(|| {
        pyo3::exceptions::PyValueError::new_err(format!("unknown doc link campaign: {campaign}"))
    })?;
    Ok(link.url())
}

#[pyfunction]
fn _append_doc_url(message: &str, campaign: &str) -> PyResult<String> {
    let link = lancedb::docs::DocLink::from_campaign(campaign).ok_or_else(|| {
        pyo3::exceptions::PyValueError::new_err(format!("unknown doc link campaign: {campaign}"))
    })?;
    Ok(link.append_to(message))
}

#[pyfunction]
fn _uses_sql_subquery_filter(sql: &str) -> bool {
    lancedb::table::query::uses_sql_subquery_filter(sql)
}

#[pymodule]
pub fn _lancedb(py: Python, m: &Bound<'_, PyModule>) -> PyResult<()> {
    lancedb::docs::set_sdk_ident("python", env!("CARGO_PKG_VERSION"));
    let env = Env::new()
        .filter_or("LANCEDB_LOG", "warn")
        .write_style("LANCEDB_LOG_STYLE");
    env_logger::init_from_env(env);
    m.add_class::<Connection>()?;
    m.add_class::<connection::GpuClass>()?;
    m.add_class::<catalog::Catalog>()?;
    m.add_class::<catalog::DatabaseNames>()?;
    m.add_class::<listing::NameListing>()?;
    m.add_class::<listing::FunctionListing>()?;
    m.add_class::<listing::JobListing>()?;

    m.add_class::<authz::AuthorizationClient>()?;
    m.add_class::<authz::AuthzSubject>()?;
    m.add_class::<authz::AuthzObject>()?;
    m.add_class::<authz::AuthzPrivilege>()?;
    m.add_function(wrap_pyfunction!(catalog::connect_catalog, m)?)?;
    m.add_class::<Session>()?;
    m.add_class::<object_store::PyObjectStoreProvider>()?;
    m.add_class::<object_store::PyObjectStoreRegistry>()?;
    #[cfg(debug_assertions)]
    m.add_function(wrap_pyfunction!(
        object_store::_test_object_store_provider_capsule,
        m
    )?)?;
    #[cfg(all(debug_assertions, feature = "test-object-store-provider"))]
    m.add_function(wrap_pyfunction!(
        object_store::_test_versioned_object_store_provider_capsule,
        m
    )?)?;
    m.add_class::<Table>()?;
    m.add_class::<table::StagedWrite>()?;
    m.add_class::<table::TableDelta>()?;
    m.add_class::<table::CompactionStats>()?;
    m.add_class::<table::RemovalStats>()?;
    m.add_class::<table::OptimizeStats>()?;
    m.add_class::<crate::oauth::PyOAuthSession>()?;
    m.add_class::<crate::oauth::PySessionStatus>()?;
    m.add_class::<crate::oauth::PySessionLogout>()?;
    m.add_class::<crate::job::Job>()?;
    m.add_class::<crate::job::JobInfo>()?;
    m.add_class::<crate::job::JobDescription>()?;
    m.add_class::<crate::job::JobFailureInfo>()?;
    m.add_class::<crate::sql::Query>()?;
    m.add_class::<crate::sql::QueryDescription>()?;
    m.add_class::<PyBlobFile>()?;
    m.add_class::<IndexConfig>()?;
    m.add_function(wrap_pyfunction!(_uses_sql_subquery_filter, m)?)?;
    m.add_function(wrap_pyfunction!(arrow::_validate_arrow_extensions, m)?)?;
    m.add_function(wrap_pyfunction!(arrow::_localize_naive_timestamp_array, m)?)?;
    m.add_function(wrap_pyfunction!(query::_share_hybrid_subquery_filter, m)?)?;
    m.add_function(wrap_pyfunction!(query::_pin_hybrid_snapshot, m)?)?;
    m.add_class::<Query>()?;
    m.add_class::<query_result::NativeQueryResult>()?;
    m.add_class::<FTSQuery>()?;
    m.add_class::<HybridQuery>()?;
    m.add_class::<VectorQuery>()?;
    m.add_class::<RecordBatchStream>()?;
    m.add_class::<sync_stream::SyncRecordBatchStream>()?;
    m.add_class::<AddColumnsResult>()?;
    m.add_class::<RefreshColumnResult>()?;
    m.add_class::<FunctionErrors>()?;
    m.add_class::<FunctionErrorRecord>()?;
    m.add_class::<FunctionErrorFragment>()?;
    m.add_class::<FunctionColumnStatus>()?;
    m.add_class::<FunctionColumnVersionStatus>()?;
    m.add_class::<FunctionColumnLastRefreshJob>()?;
    m.add_class::<FunctionColumnAutoRefreshStatus>()?;
    m.add_class::<RefreshMaterializedViewResult>()?;
    m.add_class::<AlterColumnsResult>()?;
    m.add_class::<UpdateFieldMetadataResult>()?;
    m.add_class::<AddResult>()?;
    m.add_class::<MergeResult>()?;
    m.add_class::<RTEWriteSpec>()?;
    m.add_class::<DeleteResult>()?;
    m.add_class::<DropColumnsResult>()?;
    m.add_class::<UpdateResult>()?;
    m.add_class::<FtsToken>()?;
    m.add_class::<PyAsyncPermutationBuilder>()?;
    m.add_class::<PyPermutationReader>()?;
    m.add_class::<PyExpr>()?;
    // OpenTelemetry metrics bridge
    m.add_class::<otel::PyMetricPoint>()?;
    m.add_class::<otel::PyMetricDescription>()?;
    m.add_function(wrap_pyfunction!(
        otel::register_lancedb_metrics_recorder,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(otel::lancedb_metrics_catalog, m)?)?;
    m.add_function(wrap_pyfunction!(otel::snapshot_lancedb_metrics, m)?)?;
    m.add_function(wrap_pyfunction!(connect, m)?)?;
    m.add_function(wrap_pyfunction!(connect_namespace, m)?)?;
    m.add_function(wrap_pyfunction!(connect_namespace_client, m)?)?;
    m.add_function(wrap_pyfunction!(table::tokenize, m)?)?;
    m.add_function(wrap_pyfunction!(permutation::async_permutation_builder, m)?)?;
    m.add_function(wrap_pyfunction!(util::validate_table_name, m)?)?;
    m.add_function(wrap_pyfunction!(util::validate_conda_requirement, m)?)?;
    m.add_function(wrap_pyfunction!(util::validate_function_retry_policy, m)?)?;
    m.add_function(wrap_pyfunction!(
        util::validate_function_error_classification,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(util::parse_field_path, m)?)?;
    m.add_function(wrap_pyfunction!(query::fts_query_to_json, m)?)?;
    m.add_function(wrap_pyfunction!(expr_col, m)?)?;
    m.add_function(wrap_pyfunction!(expr_lit, m)?)?;
    m.add_function(wrap_pyfunction!(expr_func, m)?)?;
    m.add_function(wrap_pyfunction!(_doc_url, m)?)?;
    m.add_function(wrap_pyfunction!(_append_doc_url, m)?)?;
    m.add_function(wrap_pyfunction!(shutdown_runtime, m)?)?;
    m.add_function(wrap_pyfunction!(_is_runtime_thread, m)?)?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add(
        "_experimental_functions_enabled",
        cfg!(feature = "experimental-functions"),
    )?;
    // Give the shared runtime a coordinated, bounded shutdown at normal
    // process exit -- see `shutdown_runtime` and `runtime::shutdown` for why.
    py.import("atexit")?
        .call_method1("register", (m.getattr("shutdown_runtime")?,))?;
    Ok(())
}
