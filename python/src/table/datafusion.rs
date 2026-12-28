// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{future::poll_fn, iter::zip, pin::pin, sync::Arc};

use async_trait::async_trait;
use datafusion::{
    arrow::{array::new_empty_array, datatypes::SchemaRef},
    catalog::{Session, TableProvider},
    config::ConfigOptions,
    functions::all_default_functions,
    logical_expr::{
        ColumnarValue, Expr, ExprSchemable, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
        TableProviderFilterPushDown, TableType, expr::ScalarFunction,
        type_coercion::functions::fields_with_udf,
    },
    physical_plan::ExecutionPlan,
};
use datafusion_common::{
    DFSchema, Result as DataFusionResult,
    tree_node::{Transformed, TreeNode},
};
use datafusion_ffi::{
    proto::logical_extension_codec::FFI_LogicalExtensionCodec, table_provider::FFI_TableProvider,
    udf::ForeignScalarUDF,
};
use lancedb::{Table, table::datafusion::BaseTableAdapter};
use pyo3::{
    Bound, PyAny, PyResult, Python,
    exceptions::{PyImportError, PyNotImplementedError},
    types::{PyAnyMethods, PyCapsule, PyCapsuleMethods},
};
use tokio::runtime::Handle;

use crate::{error::PythonErrorExt, runtime::block_on_interruptible};

/// Our own copy of a DataFusion function that needs literals for some arguments.
///
/// Calling a [`ForeignScalarUDF`] turns every argument into an array, which functions such
/// as `get_field` and `date_trunc` reject. A copy in this library gets the literals. Lance
/// chooses a scalar index by function name, which stays the same.
fn local_copy(call: &Expr, schema: &DFSchema) -> Option<Arc<ScalarUDF>> {
    let Expr::ScalarFunction(ScalarFunction { func, args }) = call else {
        return None;
    };
    if !func.inner().is::<ForeignScalarUDF>() || args.iter().all(Expr::any_column_refs) {
        return None;
    }
    let local = all_default_functions()
        .into_iter()
        .find(|local| local.name() == func.name())?;
    let arg_fields = args
        .iter()
        .map(|arg| Some(arg.to_field(schema).ok()?.1))
        .collect::<Option<Vec<_>>>()?;
    // A user's function can have the same name, and our copy can panic on arguments that
    // don't match its signature.
    let coerced = fields_with_udf(&arg_fields, local.as_ref()).ok()?;
    if zip(&coerced, &arg_fields).any(|(a, b)| a.data_type() != b.data_type()) {
        return None;
    }
    let literals = args.iter().map(Expr::as_literal).collect::<Vec<_>>();
    let return_field = local
        .return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &literals,
        })
        .ok()?;
    let arrays = ScalarFunctionArgs {
        args: arg_fields
            .iter()
            .map(|field| ColumnarValue::Array(new_empty_array(field.data_type())))
            .collect(),
        arg_fields,
        number_rows: 0,
        return_field,
        config_options: Arc::new(ConfigOptions::default()),
    };
    // It is DataFusion's own function if it rejects arrays with the same error.
    let local_error = local.invoke_with_args(arrays.clone()).err()?;
    let arrays = ScalarFunctionArgs {
        return_field: call.to_field(schema).ok()?.1,
        ..arrays
    };
    let error = func.invoke_with_args(arrays).err()?;
    error
        .to_string()
        .contains(&local_error.strip_backtrace())
        .then_some(local)
}

fn use_local_copies(filter: Expr, schema: &DFSchema) -> DataFusionResult<Expr> {
    let filter = filter.transform_up(|mut expr| {
        let local = local_copy(&expr, schema);
        let changed = local.is_some();
        if let (Some(local), Expr::ScalarFunction(call)) = (local, &mut expr) {
            call.func = local;
        }
        Ok(Transformed::new_transformed(expr, changed))
    })?;
    Ok(filter.data)
}

/// Runs scan planning with LanceDB's Tokio handle and exposes reads to DataFusion.
#[derive(Debug)]
struct DataFusionTable {
    adapter: BaseTableAdapter,
    runtime: Handle,
}

#[async_trait]
impl TableProvider for DataFusionTable {
    fn schema(&self) -> SchemaRef {
        self.adapter.schema()
    }

    fn table_type(&self) -> TableType {
        self.adapter.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        self.adapter.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let schema = DFSchema::try_from(self.schema())?;
        let filters = filters
            .iter()
            .map(|filter| use_local_copies(filter.clone(), &schema))
            .collect::<DataFusionResult<Vec<_>>>()?;
        let mut scan = pin!(self.adapter.scan(state, projection, &filters, limit));
        // DataFusion's extension polls this future on its own threads. The FFI
        // handles the runtime for execution, but scan planning needs it too.
        poll_fn(|cx| {
            let _runtime = self.runtime.enter();
            scan.as_mut().poll(cx)
        })
        .await
    }
}

pub(super) fn table_provider<'py>(
    py: Python<'py>,
    table: &Table,
    session: Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyCapsule>> {
    if table.as_native().is_none() {
        return Err(PyNotImplementedError::new_err(
            "DataFusion table registration is only supported for LanceDB Embedded tables",
        ));
    }

    // Check the Python consumer's major version before reading its FFI struct.
    let major = datafusion_ffi::version();
    let version: String = py.import("datafusion")?.getattr("__version__")?.extract()?;
    if version.split('.').next().and_then(|v| v.parse().ok()) != Some(major) {
        return Err(PyImportError::new_err(format!(
            "LanceDB table registration requires DataFusion {major}.x, found {version}"
        )));
    }

    // SessionContext supplies a session; Schema registration supplies the codec
    // capsule directly. Both are part of DataFusion's table provider protocol.
    let capsule = if session.hasattr("__datafusion_logical_extension_codec__")? {
        session.call_method0("__datafusion_logical_extension_codec__")?
    } else {
        session
    };
    let capsule = capsule.cast::<PyCapsule>()?;
    let codec_ptr = capsule
        .pointer_checked(Some(c"datafusion_logical_extension_codec"))?
        .cast::<FFI_LogicalExtensionCodec>();
    // SAFETY: The named capsule comes from the DataFusion table provider
    // protocol above, and the Python consumer uses the same FFI major version.
    let codec = unsafe { codec_ptr.as_ref() };
    let codec_major = unsafe { (codec.version)() };
    if codec_major != major {
        return Err(PyImportError::new_err(format!(
            "LanceDB requires DataFusion codec ABI {major}, found {codec_major}"
        )));
    }
    // Retain the codec after the source capsule goes out of scope.
    let codec = codec.clone();

    let table = Arc::clone(table.base_table());
    let (adapter, runtime) = py.detach(|| {
        block_on_interruptible(async move {
            let adapter = BaseTableAdapter::try_new(table).await.infer_error()?;
            Ok((adapter, Handle::current()))
        })
    })?;
    let provider = FFI_TableProvider::new_with_ffi_codec(
        Arc::new(DataFusionTable {
            adapter,
            runtime: runtime.clone(),
        }),
        true,
        Some(runtime),
        codec,
    );
    PyCapsule::new_with_value(py, provider, c"datafusion_table_provider")
}
