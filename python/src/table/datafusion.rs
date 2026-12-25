// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{
    future::poll_fn,
    hash::{Hash, Hasher},
    pin::pin,
    sync::Arc,
};

use async_trait::async_trait;
use datafusion::{
    arrow::{
        array::RecordBatch,
        datatypes::{DataType, FieldRef, Schema, SchemaRef},
    },
    catalog::{Session, TableProvider},
    logical_expr::{
        ColumnarValue, Expr, ExprSchemable, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
        ScalarUDFImpl, Signature, TableProviderFilterPushDown, TableType, expr::ScalarFunction,
    },
    physical_expr::PhysicalExpr,
    physical_plan::ExecutionPlan,
};
use datafusion_common::{
    Column, DFSchema, Result as DataFusionResult,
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

/// A function call in a pushed filter, evaluated by the DataFusion session.
///
/// Calling a [`ForeignScalarUDF`] directly turns every argument into an array, but
/// functions such as `get_field` and `date_trunc` need some of them to stay literals.
/// The session plans the call with its literals in place instead. The function
/// keeps its name and arguments, which Lance uses to choose a scalar index.
#[derive(Debug)]
struct SessionFunction {
    function: Arc<ScalarUDF>,
    /// The planned call. It reads the arguments at `inputs`, in order, as its columns.
    call: Arc<dyn PhysicalExpr>,
    inputs: Vec<usize>,
}

impl PartialEq for SessionFunction {
    fn eq(&self, other: &Self) -> bool {
        self.function == other.function && self.call.eq(&other.call) && self.inputs == other.inputs
    }
}

impl Eq for SessionFunction {}

impl Hash for SessionFunction {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.function.hash(state);
        self.call.hash(state);
        self.inputs.hash(state);
    }
}

impl SessionFunction {
    /// Plan the calls in `filter` that mix columns with literals. `session` must be the
    /// one the table was registered with, because planning finds a function by its name.
    fn plan_calls(
        filter: Expr,
        schema: &DFSchema,
        session: &dyn Session,
    ) -> DataFusionResult<Expr> {
        filter
            .transform_down(|expr| {
                let Expr::ScalarFunction(ScalarFunction { func, args }) = &expr else {
                    return Ok(Transformed::no(expr));
                };
                if !func.inner().is::<ForeignScalarUDF>() {
                    return Ok(Transformed::no(expr));
                }
                let mut fields = Vec::new();
                let mut inputs = Vec::new();
                let mut call_args = args.clone();
                for (index, arg) in call_args.iter_mut().enumerate() {
                    if arg.any_column_refs() {
                        let name = index.to_string();
                        let (_, field) = arg.to_field(schema)?;
                        fields.push(field.as_ref().clone().with_name(&name));
                        inputs.push(index);
                        *arg = Expr::Column(Column::new_unqualified(name));
                    }
                }
                if inputs.is_empty() || inputs.len() == args.len() {
                    return Ok(Transformed::no(expr));
                }
                let call =
                    Expr::ScalarFunction(ScalarFunction::new_udf(Arc::clone(func), call_args));
                // DataFusion aborts the process if the session can't look up a function by
                // name, such as one registered after the query was built. Call it directly.
                let unregistered = call.exists(|expr| {
                    Ok(matches!(expr, Expr::ScalarFunction(call)
                        if !session.scalar_functions().contains_key(call.func.name())))
                })?;
                if unregistered {
                    return Ok(Transformed::no(expr));
                }
                let call = session
                    .create_physical_expr(call, &DFSchema::try_from(Schema::new(fields))?)?;
                let function = ScalarUDF::new_from_impl(Self {
                    function: Arc::clone(func),
                    call,
                    inputs,
                });
                Ok(Transformed::yes(Expr::ScalarFunction(
                    ScalarFunction::new_udf(Arc::new(function), args.clone()),
                )))
            })
            .map(|filter| filter.data)
    }
}

impl ScalarUDFImpl for SessionFunction {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        self.function.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> DataFusionResult<DataType> {
        self.function.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DataFusionResult<FieldRef> {
        self.function.return_field_from_args(args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> DataFusionResult<Vec<DataType>> {
        self.function.coerce_types(arg_types)
    }

    fn short_circuits(&self) -> bool {
        self.function.short_circuits()
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DataFusionResult<ColumnarValue> {
        let mut fields = Vec::with_capacity(self.inputs.len());
        let mut columns = Vec::with_capacity(self.inputs.len());
        for &index in &self.inputs {
            let field = args.arg_fields[index].as_ref().clone();
            fields.push(field.with_nullable(true));
            columns.push(args.args[index].to_array(args.number_rows)?);
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;
        self.call.evaluate(&batch)
    }
}

/// Runs scan planning with LanceDB's Tokio handle and exposes reads to DataFusion.
#[derive(Debug)]
struct DataFusionTable {
    adapter: BaseTableAdapter,
    /// The session the table was registered with, if DataFusion passed it.
    session_id: Option<String>,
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
        let mut filters = filters.to_vec();
        // Another session can have a different function under the same name.
        if self.session_id.as_deref() == Some(state.session_id()) {
            let schema = DFSchema::try_from(self.schema())?;
            filters = filters
                .into_iter()
                .map(|filter| SessionFunction::plan_calls(filter, &schema, state))
                .collect::<DataFusionResult<_>>()?;
        }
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

    let session_id = match session.getattr_opt("session_id")? {
        Some(session_id) => Some(session_id.call0()?.extract::<String>()?),
        None => None,
    };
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
            session_id,
            runtime: runtime.clone(),
        }),
        true,
        Some(runtime),
        codec,
    );
    PyCapsule::new_with_value(py, provider, c"datafusion_table_provider")
}
