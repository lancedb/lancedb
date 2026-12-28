// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Namespace utilities for Python bindings

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use lance_io::storage::{LanceNamespaceStorageOptionsProvider, StorageOptionsProvider};
use lance_namespace::LanceNamespace as LanceNamespaceTrait;
use lance_namespace::error::NamespaceError;
use lance_namespace::models::*;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict};

/// Wrapper that allows any Python object implementing LanceNamespace protocol
/// to be used as a Rust LanceNamespace.
///
/// This is similar to PyLanceNamespace in lance's Python bindings - it wraps a Python
/// object and calls back into Python when namespace methods are invoked.
pub struct PyLanceNamespace {
    py_namespace: Arc<Py<PyAny>>,
    namespace_id: String,
}

impl PyLanceNamespace {
    /// Create a new PyLanceNamespace wrapper around a Python namespace object.
    pub fn new(_py: Python<'_>, py_namespace: &Bound<'_, PyAny>) -> PyResult<Self> {
        let namespace_id = py_namespace
            .call_method0("namespace_id")?
            .extract::<String>()?;

        Ok(Self {
            py_namespace: Arc::new(py_namespace.clone().unbind()),
            namespace_id,
        })
    }

    /// Create an Arc<dyn LanceNamespace> from a Python namespace object.
    pub fn create_arc(
        py: Python<'_>,
        py_namespace: &Bound<'_, PyAny>,
    ) -> PyResult<Arc<dyn LanceNamespaceTrait>> {
        let wrapper = Self::new(py, py_namespace)?;
        Ok(Arc::new(wrapper))
    }
}

impl std::fmt::Debug for PyLanceNamespace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PyLanceNamespace {{ id: {} }}", self.namespace_id)
    }
}

/// Get or create the DictWithModelDump class in Python.
/// This class acts like a dict but also has model_dump() method.
/// This allows it to work with both:
/// - depythonize (which expects a dict/Mapping)
/// - Python code that calls .model_dump() (like DirectoryNamespace wrapper)
fn get_dict_with_model_dump_class(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
    // Use a module-level cache via __builtins__
    let builtins = py.import("builtins")?;
    if builtins.hasattr("_DictWithModelDump")? {
        return builtins.getattr("_DictWithModelDump");
    }

    // Create the class using exec
    let locals = PyDict::new(py);
    py.run(
        c"class DictWithModelDump(dict):
    def model_dump(self):
        return dict(self)
    def __getattr__(self, name):
        if name.startswith('__'):
            raise AttributeError(name)
        value = self.get(name)
        cls = type(self)
        if isinstance(value, dict) and not isinstance(value, cls):
            value = cls(value)
            self[name] = value
        elif isinstance(value, list):
            value = [
                cls(item)
                if isinstance(item, dict) and not isinstance(item, cls)
                else item
                for item in value
            ]
            self[name] = value
        return value",
        None,
        Some(&locals),
    )?;
    let class = locals.get_item("DictWithModelDump")?.ok_or_else(|| {
        pyo3::exceptions::PyRuntimeError::new_err("Failed to create DictWithModelDump class")
    })?;

    // Cache it
    builtins.setattr("_DictWithModelDump", &class)?;
    Ok(class)
}

/// Convert an exception raised by a Python namespace method. Namespace errors
/// keep their code, because callers check it, for example to find out that a
/// table doesn't exist yet.
fn map_py_error(method_name: &str, err: PyErr) -> lance_core::Error {
    let message = format!("Python error in {method_name}: {err}");
    let code = Python::attach(|py| {
        let value = err.value(py);
        let base = py
            .import("lance_namespace")?
            .getattr("LanceNamespaceError")?;
        if !value.is_instance(&base)? {
            return Ok(None);
        }
        value.getattr("code")?.extract::<u32>().map(Some)
    });
    match code {
        Ok(Some(code)) => NamespaceError::from_code(code, message).into(),
        Ok(None) | Err(_) => lance_core::Error::io(message),
    }
}

/// Helper to call a Python namespace method with JSON serialization.
/// For methods that take a request and return a response.
/// Uses DictWithModelDump to pass a dict that also has model_dump() method,
/// making it compatible with both depythonize and Python wrappers.
async fn call_py_method<Req, Resp>(
    py_namespace: Arc<Py<PyAny>>,
    method_name: &'static str,
    request: Req,
) -> lance_core::Result<Resp>
where
    Req: serde::Serialize + Send + 'static,
    Resp: serde::de::DeserializeOwned + Send + 'static,
{
    let request_json = serde_json::to_string(&request).map_err(|e| {
        lance_core::Error::io(format!(
            "Failed to serialize request for {}: {}",
            method_name, e
        ))
    })?;

    let response_json = tokio::task::spawn_blocking(move || {
        Python::attach(|py| {
            let json_module = py.import("json")?;
            let request_dict = json_module.call_method1("loads", (&request_json,))?;

            // Wrap dict in DictWithModelDump so it works with both depythonize and .model_dump()
            let dict_class = get_dict_with_model_dump_class(py)?;
            let request_arg = dict_class.call1((request_dict,))?;

            // Call the Python method
            let result = py_namespace.call_method1(py, method_name, (request_arg,))?;

            // Convert response to dict, then to JSON
            // Pydantic models have model_dump() method
            let result_dict = if result.bind(py).hasattr("model_dump")? {
                result.call_method0(py, "model_dump")?
            } else {
                result
            };
            let response_json: String = json_module
                .call_method1("dumps", (result_dict,))?
                .extract()?;
            Ok::<_, PyErr>(response_json)
        })
    })
    .await
    .map_err(|e| lance_core::Error::io(format!("Task join error for {}: {}", method_name, e)))?
    .map_err(|e: PyErr| map_py_error(method_name, e))?;

    serde_json::from_str(&response_json).map_err(|e| {
        lance_core::Error::io(format!(
            "Failed to deserialize response from {}: {}",
            method_name, e
        ))
    })
}

/// Helper for methods that return () on success
async fn call_py_method_unit<Req>(
    py_namespace: Arc<Py<PyAny>>,
    method_name: &'static str,
    request: Req,
) -> lance_core::Result<()>
where
    Req: serde::Serialize + Send + 'static,
{
    let request_json = serde_json::to_string(&request).map_err(|e| {
        lance_core::Error::io(format!(
            "Failed to serialize request for {}: {}",
            method_name, e
        ))
    })?;

    tokio::task::spawn_blocking(move || {
        Python::attach(|py| {
            let json_module = py.import("json")?;
            let request_dict = json_module.call_method1("loads", (&request_json,))?;

            // Wrap dict in DictWithModelDump
            let dict_class = get_dict_with_model_dump_class(py)?;
            let request_arg = dict_class.call1((request_dict,))?;

            // Call the Python method
            py_namespace.call_method1(py, method_name, (request_arg,))?;
            Ok::<_, PyErr>(())
        })
    })
    .await
    .map_err(|e| lance_core::Error::io(format!("Task join error for {}: {}", method_name, e)))?
    .map_err(|e: PyErr| map_py_error(method_name, e))
}

/// Helper for methods that return a primitive type
async fn call_py_method_primitive<Req, Resp>(
    py_namespace: Arc<Py<PyAny>>,
    method_name: &'static str,
    request: Req,
) -> lance_core::Result<Resp>
where
    Req: serde::Serialize + Send + 'static,
    Resp: for<'a, 'py> pyo3::FromPyObject<'a, 'py> + Send + 'static,
{
    let request_json = serde_json::to_string(&request).map_err(|e| {
        lance_core::Error::io(format!(
            "Failed to serialize request for {}: {}",
            method_name, e
        ))
    })?;

    tokio::task::spawn_blocking(move || {
        Python::attach(|py| {
            let json_module = py.import("json")?;
            let request_dict = json_module.call_method1("loads", (&request_json,))?;

            // Wrap dict in DictWithModelDump
            let dict_class = get_dict_with_model_dump_class(py)?;
            let request_arg = dict_class.call1((request_dict,))?;

            // Call the Python method
            let result = py_namespace.call_method1(py, method_name, (request_arg,))?;
            let value: Resp = result.extract(py).map_err(Into::into)?;
            Ok::<_, PyErr>(value)
        })
    })
    .await
    .map_err(|e| lance_core::Error::io(format!("Task join error for {}: {}", method_name, e)))?
    .map_err(|e: PyErr| map_py_error(method_name, e))
}

/// Extract the integer count from a Python `count_table_rows` result.
///
/// The `lance-namespace` contract returns a `CountTableRowsResponse`
/// carrying the count in its `count` field, while some REST
/// transports surface the bare number. Accept the response model, a
/// mapping with a `count` entry, a model whose `model_dump()` carries
/// `count`, and a bare integer. The Rust namespace trait keeps its
/// integer result; anything else is malformed.
fn extract_count_table_rows(result: &Bound<'_, PyAny>) -> lance_core::Result<i64> {
    fn malformed(result: &Bound<'_, PyAny>) -> lance_core::Error {
        lance_core::Error::io(format!(
            "count_table_rows returned a malformed response: {result:?}"
        ))
    }

    fn is_numpy_bool(value: &Bound<'_, PyAny>) -> bool {
        let py = value.py();
        let Ok(sys) = py.import("sys") else {
            return false;
        };
        let Ok(modules) = sys.getattr("modules") else {
            return false;
        };
        let Ok(numpy) = modules.get_item("numpy") else {
            return false;
        };
        let Ok(np_bool) = numpy.getattr("bool_") else {
            return false;
        };
        value.is_instance(&np_bool).unwrap_or(false)
    }

    fn extract_non_bool_i64(value: &Bound<'_, PyAny>) -> Option<i64> {
        if value.is_instance_of::<PyBool>() || is_numpy_bool(value) {
            return None;
        }
        value.extract::<i64>().ok()
    }

    if let Some(count) = extract_non_bool_i64(result) {
        return Ok(count);
    }
    if let Ok(count) = result.getattr("count")
        && !count.is_none()
        && !count.is_callable()
    {
        return extract_non_bool_i64(&count).ok_or_else(|| malformed(result));
    }
    if let Ok(dict) = result.cast::<PyDict>()
        && let Ok(Some(count)) = dict.get_item("count")
        && !count.is_none()
    {
        return extract_non_bool_i64(&count).ok_or_else(|| malformed(result));
    }
    if let Ok(dumped) = result.call_method0("model_dump")
        && let Ok(dict) = dumped.cast::<PyDict>()
        && let Ok(Some(count)) = dict.get_item("count")
        && !count.is_none()
    {
        return extract_non_bool_i64(&count).ok_or_else(|| malformed(result));
    }
    Err(malformed(result))
}

/// Map a Python `count_table_rows` failure, preserving the explicit
/// unsupported signal as `NamespaceError::Unsupported` so the Rust
/// count dispatch can fall back to a QueryTable count. The
/// `LanceNamespace` base class raises `UnsupportedOperationError`
/// (error code 0) for QueryTable-only clients. Authorization and
/// other errors keep the generic IO mapping and propagate.
fn map_count_py_error(py: Python<'_>, err: PyErr) -> lance_core::Error {
    let value = err.value(py);
    let type_name = value
        .get_type()
        .name()
        .map(|name| name.to_string())
        .unwrap_or_default();
    let module = value
        .get_type()
        .getattr("__module__")
        .ok()
        .and_then(|module| module.extract::<String>().ok())
        .unwrap_or_default();
    let code_is_unsupported = value
        .getattr("code")
        .ok()
        .and_then(|code| code.extract::<i64>().ok())
        == Some(0);
    let is_unsupported = type_name == "UnsupportedOperationError"
        || (module.starts_with("lance_namespace") && code_is_unsupported);
    if is_unsupported {
        return NamespaceError::Unsupported {
            message: err.to_string(),
        }
        .into();
    }
    lance_core::Error::io(format!("Python error in count_table_rows: {err}"))
}

/// Call Python `count_table_rows` and normalize its result to the
/// Rust trait's integer count.
async fn call_py_count_table_rows(
    py_namespace: Arc<Py<PyAny>>,
    request: CountTableRowsRequest,
) -> lance_core::Result<i64> {
    let request_json = serde_json::to_string(&request).map_err(|e| {
        lance_core::Error::io(format!(
            "Failed to serialize request for count_table_rows: {}",
            e
        ))
    })?;

    tokio::task::spawn_blocking(move || {
        Python::attach(|py| -> lance_core::Result<i64> {
            let json_module = py.import("json").map_err(|e| map_count_py_error(py, e))?;
            let request_dict = json_module
                .call_method1("loads", (&request_json,))
                .map_err(|e| map_count_py_error(py, e))?;

            // Wrap dict in DictWithModelDump
            let dict_class =
                get_dict_with_model_dump_class(py).map_err(|e| map_count_py_error(py, e))?;
            let request_arg = dict_class
                .call1((request_dict,))
                .map_err(|e| map_count_py_error(py, e))?;

            // Call the Python method
            let result = py_namespace
                .call_method1(py, "count_table_rows", (request_arg,))
                .map_err(|e| map_count_py_error(py, e))?;
            extract_count_table_rows(result.bind(py))
        })
    })
    .await
    .map_err(|e| lance_core::Error::io(format!("Task join error for count_table_rows: {}", e)))?
}

/// Helper for methods that return Bytes
async fn call_py_method_bytes<Req>(
    py_namespace: Arc<Py<PyAny>>,
    method_name: &'static str,
    request: Req,
) -> lance_core::Result<Bytes>
where
    Req: serde::Serialize + Send + 'static,
{
    let request_json = serde_json::to_string(&request).map_err(|e| {
        lance_core::Error::io(format!(
            "Failed to serialize request for {}: {}",
            method_name, e
        ))
    })?;

    tokio::task::spawn_blocking(move || {
        Python::attach(|py| {
            let json_module = py.import("json")?;
            let request_dict = json_module.call_method1("loads", (&request_json,))?;

            // Wrap dict in DictWithModelDump
            let dict_class = get_dict_with_model_dump_class(py)?;
            let request_arg = dict_class.call1((request_dict,))?;

            // Call the Python method
            let result = py_namespace.call_method1(py, method_name, (request_arg,))?;
            // `QueryTableResponse` holds the bytes in its `data` field.
            let result = result.bind(py);
            let bytes_data: Vec<u8> = match result.getattr_opt("data")? {
                Some(data) => data.extract()?,
                None => result.extract()?,
            };
            Ok::<_, PyErr>(Bytes::from(bytes_data))
        })
    })
    .await
    .map_err(|e| lance_core::Error::io(format!("Task join error for {}: {}", method_name, e)))?
    .map_err(|e: PyErr| map_py_error(method_name, e))
}

/// Helper for methods that take request + data and return a response
async fn call_py_method_with_data<Req, Resp>(
    py_namespace: Arc<Py<PyAny>>,
    method_name: &'static str,
    request: Req,
    data: Bytes,
) -> lance_core::Result<Resp>
where
    Req: serde::Serialize + Send + 'static,
    Resp: serde::de::DeserializeOwned + Send + 'static,
{
    let request_json = serde_json::to_string(&request).map_err(|e| {
        lance_core::Error::io(format!(
            "Failed to serialize request for {}: {}",
            method_name, e
        ))
    })?;

    let response_json = tokio::task::spawn_blocking(move || {
        Python::attach(|py| {
            let json_module = py.import("json")?;
            let request_dict = json_module.call_method1("loads", (&request_json,))?;

            // Wrap dict in DictWithModelDump
            let dict_class = get_dict_with_model_dump_class(py)?;
            let request_arg = dict_class.call1((request_dict,))?;

            // Pass request and bytes to Python method
            let py_bytes = pyo3::types::PyBytes::new(py, &data);
            let result = py_namespace.call_method1(py, method_name, (request_arg, py_bytes))?;

            let result_dict = if result.bind(py).hasattr("model_dump")? {
                result.call_method0(py, "model_dump")?
            } else {
                result
            };
            let response_json: String = json_module
                .call_method1("dumps", (result_dict,))?
                .extract()?;
            Ok::<_, PyErr>(response_json)
        })
    })
    .await
    .map_err(|e| lance_core::Error::io(format!("Task join error for {}: {}", method_name, e)))?
    .map_err(|e: PyErr| map_py_error(method_name, e))?;

    serde_json::from_str(&response_json).map_err(|e| {
        lance_core::Error::io(format!(
            "Failed to deserialize response from {}: {}",
            method_name, e
        ))
    })
}

#[async_trait]
impl LanceNamespaceTrait for PyLanceNamespace {
    fn namespace_id(&self) -> String {
        self.namespace_id.clone()
    }

    async fn list_namespaces(
        &self,
        request: ListNamespacesRequest,
    ) -> lance_core::Result<ListNamespacesResponse> {
        call_py_method(self.py_namespace.clone(), "list_namespaces", request).await
    }

    async fn describe_namespace(
        &self,
        request: DescribeNamespaceRequest,
    ) -> lance_core::Result<DescribeNamespaceResponse> {
        call_py_method(self.py_namespace.clone(), "describe_namespace", request).await
    }

    async fn create_namespace(
        &self,
        request: CreateNamespaceRequest,
    ) -> lance_core::Result<CreateNamespaceResponse> {
        call_py_method(self.py_namespace.clone(), "create_namespace", request).await
    }

    async fn drop_namespace(
        &self,
        request: DropNamespaceRequest,
    ) -> lance_core::Result<DropNamespaceResponse> {
        call_py_method(self.py_namespace.clone(), "drop_namespace", request).await
    }

    async fn namespace_exists(&self, request: NamespaceExistsRequest) -> lance_core::Result<()> {
        call_py_method_unit(self.py_namespace.clone(), "namespace_exists", request).await
    }

    async fn list_tables(
        &self,
        request: ListTablesRequest,
    ) -> lance_core::Result<ListTablesResponse> {
        call_py_method(self.py_namespace.clone(), "list_tables", request).await
    }

    async fn describe_table(
        &self,
        request: DescribeTableRequest,
    ) -> lance_core::Result<DescribeTableResponse> {
        call_py_method(self.py_namespace.clone(), "describe_table", request).await
    }

    async fn register_table(
        &self,
        request: RegisterTableRequest,
    ) -> lance_core::Result<RegisterTableResponse> {
        call_py_method(self.py_namespace.clone(), "register_table", request).await
    }

    async fn table_exists(&self, request: TableExistsRequest) -> lance_core::Result<()> {
        call_py_method_unit(self.py_namespace.clone(), "table_exists", request).await
    }

    async fn drop_table(&self, request: DropTableRequest) -> lance_core::Result<DropTableResponse> {
        call_py_method(self.py_namespace.clone(), "drop_table", request).await
    }

    async fn deregister_table(
        &self,
        request: DeregisterTableRequest,
    ) -> lance_core::Result<DeregisterTableResponse> {
        call_py_method(self.py_namespace.clone(), "deregister_table", request).await
    }

    async fn count_table_rows(&self, request: CountTableRowsRequest) -> lance_core::Result<i64> {
        call_py_count_table_rows(self.py_namespace.clone(), request).await
    }

    async fn create_table(
        &self,
        request: CreateTableRequest,
        request_data: Bytes,
    ) -> lance_core::Result<CreateTableResponse> {
        call_py_method_with_data(
            self.py_namespace.clone(),
            "create_table",
            request,
            request_data,
        )
        .await
    }

    async fn declare_table(
        &self,
        request: DeclareTableRequest,
    ) -> lance_core::Result<DeclareTableResponse> {
        call_py_method(self.py_namespace.clone(), "declare_table", request).await
    }

    async fn insert_into_table(
        &self,
        request: InsertIntoTableRequest,
        request_data: Bytes,
    ) -> lance_core::Result<InsertIntoTableResponse> {
        call_py_method_with_data(
            self.py_namespace.clone(),
            "insert_into_table",
            request,
            request_data,
        )
        .await
    }

    async fn merge_insert_into_table(
        &self,
        request: MergeInsertIntoTableRequest,
        request_data: Bytes,
    ) -> lance_core::Result<MergeInsertIntoTableResponse> {
        call_py_method_with_data(
            self.py_namespace.clone(),
            "merge_insert_into_table",
            request,
            request_data,
        )
        .await
    }

    async fn update_table(
        &self,
        request: UpdateTableRequest,
    ) -> lance_core::Result<UpdateTableResponse> {
        call_py_method(self.py_namespace.clone(), "update_table", request).await
    }

    async fn delete_from_table(
        &self,
        request: DeleteFromTableRequest,
    ) -> lance_core::Result<DeleteFromTableResponse> {
        call_py_method(self.py_namespace.clone(), "delete_from_table", request).await
    }

    async fn query_table(&self, request: QueryTableRequest) -> lance_core::Result<Bytes> {
        call_py_method_bytes(self.py_namespace.clone(), "query_table", request).await
    }

    async fn create_table_index(
        &self,
        request: CreateTableIndexRequest,
    ) -> lance_core::Result<CreateTableIndexResponse> {
        call_py_method(self.py_namespace.clone(), "create_table_index", request).await
    }

    async fn list_table_indices(
        &self,
        request: ListTableIndicesRequest,
    ) -> lance_core::Result<ListTableIndicesResponse> {
        call_py_method(self.py_namespace.clone(), "list_table_indices", request).await
    }

    async fn describe_table_index_stats(
        &self,
        request: DescribeTableIndexStatsRequest,
    ) -> lance_core::Result<DescribeTableIndexStatsResponse> {
        call_py_method(
            self.py_namespace.clone(),
            "describe_table_index_stats",
            request,
        )
        .await
    }

    async fn describe_transaction(
        &self,
        request: DescribeTransactionRequest,
    ) -> lance_core::Result<DescribeTransactionResponse> {
        call_py_method(self.py_namespace.clone(), "describe_transaction", request).await
    }

    async fn alter_transaction(
        &self,
        request: AlterTransactionRequest,
    ) -> lance_core::Result<AlterTransactionResponse> {
        call_py_method(self.py_namespace.clone(), "alter_transaction", request).await
    }

    async fn create_table_scalar_index(
        &self,
        request: CreateTableIndexRequest,
    ) -> lance_core::Result<CreateTableScalarIndexResponse> {
        call_py_method(
            self.py_namespace.clone(),
            "create_table_scalar_index",
            request,
        )
        .await
    }

    async fn drop_table_index(
        &self,
        request: DropTableIndexRequest,
    ) -> lance_core::Result<DropTableIndexResponse> {
        call_py_method(self.py_namespace.clone(), "drop_table_index", request).await
    }

    async fn list_all_tables(
        &self,
        request: ListTablesRequest,
    ) -> lance_core::Result<ListTablesResponse> {
        call_py_method(self.py_namespace.clone(), "list_all_tables", request).await
    }

    async fn restore_table(
        &self,
        request: RestoreTableRequest,
    ) -> lance_core::Result<RestoreTableResponse> {
        call_py_method(self.py_namespace.clone(), "restore_table", request).await
    }

    async fn rename_table(
        &self,
        request: RenameTableRequest,
    ) -> lance_core::Result<RenameTableResponse> {
        call_py_method(self.py_namespace.clone(), "rename_table", request).await
    }

    async fn list_table_versions(
        &self,
        request: ListTableVersionsRequest,
    ) -> lance_core::Result<ListTableVersionsResponse> {
        call_py_method(self.py_namespace.clone(), "list_table_versions", request).await
    }

    async fn create_table_version(
        &self,
        request: CreateTableVersionRequest,
    ) -> lance_core::Result<CreateTableVersionResponse> {
        call_py_method(self.py_namespace.clone(), "create_table_version", request).await
    }

    async fn describe_table_version(
        &self,
        request: DescribeTableVersionRequest,
    ) -> lance_core::Result<DescribeTableVersionResponse> {
        call_py_method(self.py_namespace.clone(), "describe_table_version", request).await
    }

    async fn batch_delete_table_versions(
        &self,
        request: BatchDeleteTableVersionsRequest,
    ) -> lance_core::Result<BatchDeleteTableVersionsResponse> {
        call_py_method(
            self.py_namespace.clone(),
            "batch_delete_table_versions",
            request,
        )
        .await
    }

    async fn update_table_schema_metadata(
        &self,
        request: UpdateTableSchemaMetadataRequest,
    ) -> lance_core::Result<UpdateTableSchemaMetadataResponse> {
        call_py_method(
            self.py_namespace.clone(),
            "update_table_schema_metadata",
            request,
        )
        .await
    }

    async fn get_table_stats(
        &self,
        request: GetTableStatsRequest,
    ) -> lance_core::Result<GetTableStatsResponse> {
        call_py_method(self.py_namespace.clone(), "get_table_stats", request).await
    }

    async fn explain_table_query_plan(
        &self,
        request: ExplainTableQueryPlanRequest,
    ) -> lance_core::Result<String> {
        call_py_method_primitive(
            self.py_namespace.clone(),
            "explain_table_query_plan",
            request,
        )
        .await
    }

    async fn analyze_table_query_plan(
        &self,
        request: AnalyzeTableQueryPlanRequest,
    ) -> lance_core::Result<String> {
        call_py_method_primitive(
            self.py_namespace.clone(),
            "analyze_table_query_plan",
            request,
        )
        .await
    }

    async fn alter_table_add_columns(
        &self,
        request: AlterTableAddColumnsRequest,
    ) -> lance_core::Result<AlterTableAddColumnsResponse> {
        call_py_method(
            self.py_namespace.clone(),
            "alter_table_add_columns",
            request,
        )
        .await
    }

    async fn alter_table_alter_columns(
        &self,
        request: AlterTableAlterColumnsRequest,
    ) -> lance_core::Result<AlterTableAlterColumnsResponse> {
        call_py_method(
            self.py_namespace.clone(),
            "alter_table_alter_columns",
            request,
        )
        .await
    }

    async fn alter_table_drop_columns(
        &self,
        request: AlterTableDropColumnsRequest,
    ) -> lance_core::Result<AlterTableDropColumnsResponse> {
        call_py_method(
            self.py_namespace.clone(),
            "alter_table_drop_columns",
            request,
        )
        .await
    }

    async fn list_table_tags(
        &self,
        request: ListTableTagsRequest,
    ) -> lance_core::Result<ListTableTagsResponse> {
        call_py_method(self.py_namespace.clone(), "list_table_tags", request).await
    }

    async fn create_table_tag(
        &self,
        request: CreateTableTagRequest,
    ) -> lance_core::Result<CreateTableTagResponse> {
        call_py_method(self.py_namespace.clone(), "create_table_tag", request).await
    }

    async fn delete_table_tag(
        &self,
        request: DeleteTableTagRequest,
    ) -> lance_core::Result<DeleteTableTagResponse> {
        call_py_method(self.py_namespace.clone(), "delete_table_tag", request).await
    }

    async fn update_table_tag(
        &self,
        request: UpdateTableTagRequest,
    ) -> lance_core::Result<UpdateTableTagResponse> {
        call_py_method(self.py_namespace.clone(), "update_table_tag", request).await
    }

    async fn get_table_tag_version(
        &self,
        request: GetTableTagVersionRequest,
    ) -> lance_core::Result<GetTableTagVersionResponse> {
        call_py_method(self.py_namespace.clone(), "get_table_tag_version", request).await
    }
}

/// Convert Python dict to HashMap<String, String>
#[allow(dead_code)]
fn dict_to_hashmap(dict: &Bound<'_, PyDict>) -> PyResult<HashMap<String, String>> {
    let mut map = HashMap::new();
    for (key, value) in dict.iter() {
        let key_str: String = key.extract()?;
        let value_str: String = value.extract()?;
        map.insert(key_str, value_str);
    }
    Ok(map)
}

/// Extract an Arc<dyn LanceNamespace> from a Python namespace object.
///
/// This function wraps any Python namespace object with PyLanceNamespace.
/// The PyLanceNamespace wrapper uses DictWithModelDump to pass requests,
/// which works with both:
/// - Native namespaces (DirectoryNamespace, RestNamespace) that use depythonize (expects dict)
/// - Custom Python implementations that call .model_dump() on the request
pub fn extract_namespace_arc(
    py: Python<'_>,
    ns: Py<PyAny>,
) -> PyResult<Arc<dyn LanceNamespaceTrait>> {
    let ns_ref = ns.bind(py);
    PyLanceNamespace::create_arc(py, ns_ref)
}

/// Create a LanceNamespaceStorageOptionsProvider from a namespace client and table ID.
///
/// This creates a Rust storage options provider that fetches credentials from the
/// namespace's describe_table() method, enabling automatic credential refresh.
///
/// # Arguments
/// * `namespace_client` - The namespace client (wrapped PyLanceNamespace)
/// * `table_id` - Full table identifier (namespace_path + table_name)
pub fn create_namespace_storage_options_provider(
    namespace_client: Arc<dyn LanceNamespaceTrait>,
    table_id: Vec<String>,
) -> Arc<dyn StorageOptionsProvider> {
    Arc::new(LanceNamespaceStorageOptionsProvider::new(
        namespace_client,
        table_id,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use lance_namespace::error::ErrorCode;

    #[test]
    fn test_extract_count_table_rows_shapes() {
        Python::initialize();
        Python::attach(|py| {
            // Bare integer (REST bare-number responses).
            let bare = 42i64.into_pyobject(py).unwrap().into_any();
            assert_eq!(extract_count_table_rows(&bare).unwrap(), 42);

            // Response model shape: an object with a `count` field.
            let locals = PyDict::new(py);
            py.run(
                c"class CountTableRowsResponse:\n    def __init__(self, count):\n        self.count = count",
                None,
                Some(&locals),
            )
            .unwrap();
            let model_class = locals.get_item("CountTableRowsResponse").unwrap().unwrap();
            let model = model_class.call1((7,)).unwrap();
            assert_eq!(extract_count_table_rows(&model).unwrap(), 7);

            // Mapping shape.
            let mapping = PyDict::new(py);
            mapping.set_item("count", 5).unwrap();
            assert_eq!(extract_count_table_rows(&mapping.into_any()).unwrap(), 5);

            // Malformed shapes error instead of counting.
            let none = py.None().into_bound(py);
            assert!(extract_count_table_rows(&none).is_err());
            let boolean = PyBool::new(py, true).to_owned().into_any();
            assert!(extract_count_table_rows(&boolean).is_err());

            // Nested booleans and non-integer counts must also be rejected.
            let bool_model = model_class
                .call1((PyBool::new(py, true).to_owned(),))
                .unwrap();
            assert!(extract_count_table_rows(&bool_model).is_err());
            let float_model = model_class.call1((1.9f64,)).unwrap();
            assert!(extract_count_table_rows(&float_model).is_err());

            let bool_mapping = PyDict::new(py);
            bool_mapping.set_item("count", true).unwrap();
            assert!(extract_count_table_rows(&bool_mapping.into_any()).is_err());
            let float_mapping = PyDict::new(py);
            float_mapping.set_item("count", 1.9f64).unwrap();
            assert!(extract_count_table_rows(&float_mapping.into_any()).is_err());

            py.run(
                c"class DumpedResponse:\n    def __init__(self, val):\n        self._val = val\n    def model_dump(self):\n        return {'count': self._val}",
                None,
                Some(&locals),
            )
            .unwrap();
            let dumped_class = locals.get_item("DumpedResponse").unwrap().unwrap();
            let valid_dumped = dumped_class.call1((9,)).unwrap();
            assert_eq!(extract_count_table_rows(&valid_dumped).unwrap(), 9);
            let bool_dumped = dumped_class
                .call1((PyBool::new(py, false).to_owned(),))
                .unwrap();
            assert!(extract_count_table_rows(&bool_dumped).is_err());

            // Simulate older NumPy releases (e.g. NumPy 2.2.x) where numpy.bool_
            // implements __index__, so PyO3 extract::<i64>() would otherwise coerce
            // it to 1 or 0 unless explicitly rejected before extraction.
            py.run(
                c"
import sys, types

class LegacyNumpyBool:
    def __init__(self, v):
        self._v = bool(v)
    def __index__(self):
        return 1 if self._v else 0

_orig_numpy = sys.modules.get('numpy')
_fake_numpy = types.SimpleNamespace(bool_=LegacyNumpyBool)
sys.modules['numpy'] = _fake_numpy
try:
    legacy_bool_values = [LegacyNumpyBool(True), LegacyNumpyBool(False)]
    legacy_shapes = []
    for val in legacy_bool_values:
        legacy_shapes.append(val)
        legacy_shapes.append(CountTableRowsResponse(val))
        legacy_shapes.append({'count': val})
        legacy_shapes.append(DumpedResponse(val))
finally:
    pass
",
                None,
                Some(&locals),
            )
            .unwrap();
            let legacy_shapes = locals.get_item("legacy_shapes").unwrap().unwrap();
            let results: Vec<(String, bool)> = legacy_shapes
                .try_iter()
                .unwrap()
                .map(|shape| {
                    let shape = shape.unwrap();
                    (
                        format!("{shape:?}"),
                        extract_count_table_rows(&shape).is_err(),
                    )
                })
                .collect();
            // Always restore original sys.modules['numpy'] before asserting.
            py.run(
                c"
if _orig_numpy is None:
    sys.modules.pop('numpy', None)
else:
    sys.modules['numpy'] = _orig_numpy
",
                None,
                Some(&locals),
            )
            .unwrap();
            for (repr, rejected) in results {
                assert!(
                    rejected,
                    "legacy indexable numpy.bool_ must be rejected: {repr}"
                );
            }
        });
    }

    #[test]
    fn test_map_count_py_error_preserves_unsupported_only() {
        Python::initialize();
        Python::attach(|py| {
            let locals = PyDict::new(py);
            py.run(
                c"class UnsupportedOperationError(Exception):\n    code = 0\nclass PermissionDeniedError(Exception):\n    code = 15",
                None,
                Some(&locals),
            )
            .unwrap();

            let unsupported_class = locals
                .get_item("UnsupportedOperationError")
                .unwrap()
                .unwrap();
            let unsupported_err = PyErr::from_value(
                unsupported_class
                    .call1(("Not supported: count_table_rows",))
                    .unwrap(),
            );
            let mapped = map_count_py_error(py, unsupported_err);
            match &mapped {
                lance_core::Error::Namespace { source, .. } => {
                    let ns_error = source
                        .downcast_ref::<NamespaceError>()
                        .expect("unsupported maps to NamespaceError");
                    assert_eq!(ns_error.code(), ErrorCode::Unsupported);
                }
                other => panic!("expected Namespace error, got {other:?}"),
            }

            // Authorization failures stay generic IO errors and propagate.
            let denied_class = locals.get_item("PermissionDeniedError").unwrap().unwrap();
            let denied_err = PyErr::from_value(denied_class.call1(("denied",)).unwrap());
            let mapped = map_count_py_error(py, denied_err);
            assert!(
                matches!(mapped, lance_core::Error::IO { .. }),
                "authorization failure must not map to Unsupported: {mapped:?}"
            );
        });
    }
}
