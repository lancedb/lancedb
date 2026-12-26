// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! DataFusion physical plan transformations for handling NaN values and null
//! elements in vector columns.

use std::ops::Range;
use std::sync::{Arc, LazyLock};

use arrow_array::cast::AsArray;
use arrow_array::types::{Float16Type, Float32Type, Float64Type};
use arrow_array::{Array, ArrowPrimitiveType, BooleanArray, FixedSizeListArray, PrimitiveArray};
use arrow_buffer::{BooleanBuffer, NullBuffer, bit_chunk_iterator::BitChunks};
use arrow_schema::{DataType, Field, FieldRef};
use datafusion_common::DataFusionError;
use datafusion_common::config::ConfigOptions;
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use datafusion_physical_expr::ScalarFunctionExpr;
use datafusion_physical_plan::expressions::Column;
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::{ExecutionPlan, PhysicalExpr};

use crate::table::BadVectorValueHandling;
use crate::{Error, Result};

mod multivector;
mod scannable;

pub(crate) use scannable::handle_bad_vector_values_scannable;

use multivector::{
    fill_bad_multivectors, mark_bad_multivector_rows, multivectors_have_bad_values,
    null_bad_multivectors,
};

static REJECT_NAN_UDF: LazyLock<Arc<datafusion_expr::ScalarUDF>> =
    LazyLock::new(|| Arc::new(datafusion_expr::ScalarUDF::from(RejectNanUdf::new())));

static VALID_VECTORS_UDF: LazyLock<Arc<datafusion_expr::ScalarUDF>> =
    LazyLock::new(|| Arc::new(datafusion_expr::ScalarUDF::from(ValidVectorsUdf::new())));

static NULL_BAD_VECTORS_UDF: LazyLock<Arc<datafusion_expr::ScalarUDF>> =
    LazyLock::new(|| Arc::new(datafusion_expr::ScalarUDF::from(NullBadVectorsUdf::new())));

/// Returns true if the type is `FixedSizeList<Float16/32/64>`.
fn is_float_vector_type(data_type: &DataType) -> bool {
    if let DataType::FixedSizeList(child, _) = data_type {
        matches!(
            child.data_type(),
            DataType::Float16 | DataType::Float32 | DataType::Float64
        )
    } else {
        false
    }
}

/// Returns true if the type is a `List` or `LargeList` of float vectors.
fn is_multivector_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(child) | DataType::LargeList(child)
            if is_float_vector_type(child.data_type())
    )
}

/// Returns true if the field is a single vector column: `FixedSizeList<Float16/32/64>`.
pub(crate) fn is_vector_field(field: &Field) -> bool {
    is_float_vector_type(field.data_type())
}

/// Returns true if the field is a single vector column or a multivector column
/// (`List` or `LargeList` of `FixedSizeList<Float16/32/64>`).
fn is_vector_or_multivector_field(field: &Field) -> bool {
    is_vector_field(field) || is_multivector_type(field.data_type())
}

/// Wraps the input plan with a projection that checks vector and multivector
/// columns for NaN or null elements.
///
/// Non-vector columns pass through unchanged. Whole null vectors and empty or
/// null multivector rows pass through unchanged. In a multivector column, a row
/// is rejected if any of its vectors is null or has a NaN or null element.
pub fn reject_nan_vectors(input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    handle_bad_vector_values(input, BadVectorValueHandling::Error)
}

/// Applies the configured [`BadVectorValueHandling`] strategy to all vector
/// columns in `input`.
///
/// Whole-null vectors (null parent rows) are preserved untouched when the column
/// is nullable.
pub fn handle_bad_vector_values(
    input: Arc<dyn ExecutionPlan>,
    handling: BadVectorValueHandling,
) -> Result<Arc<dyn ExecutionPlan>> {
    handle_bad_vector_values_for_table(input, None, handling)
}

/// Applies the configured [`BadVectorValueHandling`] strategy to all vector
/// columns in `input`, using `table_schema` (when present) to determine target
/// column nullability for [`BadVectorValueHandling::Null`].
pub(crate) fn handle_bad_vector_values_for_table(
    input: Arc<dyn ExecutionPlan>,
    table_schema: Option<&arrow_schema::Schema>,
    handling: BadVectorValueHandling,
) -> Result<Arc<dyn ExecutionPlan>> {
    if let BadVectorValueHandling::Fill(fill_value) = handling
        && fill_value.is_nan()
    {
        return Err(Error::InvalidInput {
            message: "fill_value for bad vector values cannot be NaN".to_string(),
        });
    }

    let schema = input.schema();
    let vector_cols: Vec<(usize, &FieldRef)> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| is_vector_or_multivector_field(field))
        .collect();

    if vector_cols.is_empty() {
        return Ok(input);
    }

    let config = Arc::new(ConfigOptions::default());

    match handling {
        BadVectorValueHandling::Error => wrap_vector_projection(
            input,
            &schema,
            None,
            &config,
            "reject_nan",
            REJECT_NAN_UDF.clone(),
        ),
        BadVectorValueHandling::Null => wrap_vector_projection(
            input,
            &schema,
            table_schema,
            &config,
            "null_bad_vectors",
            NULL_BAD_VECTORS_UDF.clone(),
        ),
        BadVectorValueHandling::Fill(fill_value) => {
            let udf = Arc::new(datafusion_expr::ScalarUDF::from(FillBadVectorsUdf::new(
                fill_value,
            )));
            wrap_vector_projection(input, &schema, None, &config, "fill_bad_vectors", udf)
        }
        BadVectorValueHandling::Drop => {
            let args: Vec<Arc<dyn PhysicalExpr>> = vector_cols
                .into_iter()
                .map(|(idx, field)| {
                    Arc::new(Column::new(field.name(), idx)) as Arc<dyn PhysicalExpr>
                })
                .collect();
            let predicate: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
                "valid_vectors",
                VALID_VECTORS_UDF.clone(),
                args,
                Arc::new(Field::new("valid_vectors", DataType::Boolean, false)),
                config,
            ));
            let filter = FilterExec::try_new(predicate, input).map_err(Error::from)?;
            Ok(Arc::new(filter))
        }
    }
}

fn wrap_vector_projection(
    input: Arc<dyn ExecutionPlan>,
    schema: &arrow_schema::SchemaRef,
    table_schema: Option<&arrow_schema::Schema>,
    config: &Arc<ConfigOptions>,
    fn_name: &str,
    udf: Arc<datafusion_expr::ScalarUDF>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(idx, field)| {
            let col_expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), idx));
            if is_vector_or_multivector_field(field) {
                let return_field = match table_schema
                    .and_then(|target| target.field_with_name(field.name()).ok())
                {
                    Some(target_field) if target_field.is_nullable() != field.is_nullable() => {
                        Arc::new(
                            field
                                .as_ref()
                                .clone()
                                .with_nullable(target_field.is_nullable()),
                        )
                    }
                    _ => Arc::clone(field),
                };
                let wrapped: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
                    &format!("{fn_name}({})", field.name()),
                    udf.clone(),
                    vec![col_expr],
                    return_field,
                    config.clone(),
                ));
                (wrapped, field.name().clone())
            } else {
                (col_expr, field.name().clone())
            }
        })
        .collect();

    let projection = ProjectionExec::try_new(exprs, input).map_err(Error::from)?;
    Ok(Arc::new(projection))
}

/// A scalar UDF that passes through vector and multivector arrays unchanged, but
/// errors if any float values in a valid row are NaN or null.
#[derive(Debug, Hash, PartialEq, Eq)]
struct RejectNanUdf {
    signature: Signature,
}

impl RejectNanUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for RejectNanUdf {
    fn name(&self) -> &str {
        "reject_nan"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion_common::Result<ColumnarValue> {
        let arg = &args.args[0];
        match arg {
            ColumnarValue::Array(array) => {
                check_no_nans(array)?;
                Ok(ColumnarValue::Array(array.clone()))
            }
            ColumnarValue::Scalar(_) => Ok(arg.clone()),
        }
    }
}

/// A scalar UDF taking one or more vector columns and returning a boolean mask
/// indicating which rows have no bad values across all passed vector columns.
#[derive(Debug, Hash, PartialEq, Eq)]
struct ValidVectorsUdf {
    signature: Signature,
}

impl ValidVectorsUdf {
    fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ValidVectorsUdf {
    fn name(&self) -> &str {
        "valid_vectors"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion_common::Result<ColumnarValue> {
        let num_rows = args.number_rows;
        let mut keep: Option<Vec<bool>> = None;

        for arg in &args.args {
            let array = arg.to_array(num_rows)?;
            match array.data_type() {
                DataType::List(_) => {
                    let list = array.as_list::<i32>();
                    if !multivectors_have_bad_values(list)? {
                        continue;
                    }
                    let keep_vec = keep.get_or_insert_with(|| vec![true; num_rows]);
                    mark_bad_multivector_rows(list, keep_vec)?;
                }
                DataType::LargeList(_) => {
                    let list = array.as_list::<i64>();
                    if !multivectors_have_bad_values(list)? {
                        continue;
                    }
                    let keep_vec = keep.get_or_insert_with(|| vec![true; num_rows]);
                    mark_bad_multivector_rows(list, keep_vec)?;
                }
                _ => {
                    let fsl = downcast_fsl(array.as_ref())?;
                    let dim =
                        checked_vector_dim(fsl.len(), fsl.value_length(), fsl.values().len())?;
                    if fsl.is_empty() || dim == 0 || fsl.null_count() == fsl.len() {
                        continue;
                    }
                    if !fsl_has_bad_values(fsl, dim)? {
                        continue;
                    }
                    let keep_vec = keep.get_or_insert_with(|| vec![true; num_rows]);
                    mark_bad_vector_rows(fsl, dim, keep_vec)?;
                }
            }
        }

        let bool_array = match keep {
            None => BooleanArray::new(BooleanBuffer::new_set(num_rows), None),
            Some(v) => BooleanArray::from(v),
        };
        Ok(ColumnarValue::Array(Arc::new(bool_array)))
    }
}

/// A scalar UDF that replaces vectors containing NaN or null elements with a null
/// parent vector.
#[derive(Debug, Hash, PartialEq, Eq)]
struct NullBadVectorsUdf {
    signature: Signature,
}

impl NullBadVectorsUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for NullBadVectorsUdf {
    fn name(&self) -> &str {
        "null_bad_vectors"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion_common::Result<ColumnarValue> {
        let arg = &args.args[0];
        let array = arg.to_array(args.number_rows)?;
        match array.data_type() {
            DataType::List(_) => null_bad_multivectors(array.as_list::<i32>(), &args.return_field),
            DataType::LargeList(_) => {
                null_bad_multivectors(array.as_list::<i64>(), &args.return_field)
            }
            _ => {
                let fsl = downcast_fsl(array.as_ref())?;
                let dim = checked_vector_dim(fsl.len(), fsl.value_length(), fsl.values().len())?;
                if fsl.is_empty()
                    || dim == 0
                    || fsl.null_count() == fsl.len()
                    || !fsl_has_bad_values(fsl, dim)?
                {
                    return Ok(ColumnarValue::Array(array));
                }

                if !args.return_field.is_nullable() {
                    return Err(non_nullable_bad_vector_err(args.return_field.name()));
                }

                let mut keep = vec![true; fsl.len()];
                if let Some(parent_nulls) = fsl.nulls() {
                    for (row, slot) in keep.iter_mut().enumerate() {
                        if parent_nulls.is_null(row) {
                            *slot = false;
                        }
                    }
                }
                mark_bad_vector_rows(fsl, dim, &mut keep)?;

                let new_nulls = NullBuffer::from(keep);
                let child_field = match fsl.data_type() {
                    DataType::FixedSizeList(field, _) => field.clone(),
                    other => {
                        return Err(DataFusionError::Internal(format!(
                            "unexpected vector type {other}"
                        )));
                    }
                };
                let new_fsl = FixedSizeListArray::try_new(
                    child_field,
                    fsl.value_length(),
                    fsl.values().clone(),
                    Some(new_nulls),
                )?;
                Ok(ColumnarValue::Array(Arc::new(new_fsl)))
            }
        }
    }
}

/// A scalar UDF that replaces NaN or null elements in valid vectors with a
/// configured fill value.
#[derive(Debug)]
struct FillBadVectorsUdf {
    fill_value: f64,
    signature: Signature,
}

impl FillBadVectorsUdf {
    fn new(fill_value: f64) -> Self {
        Self {
            fill_value,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl PartialEq for FillBadVectorsUdf {
    fn eq(&self, other: &Self) -> bool {
        self.fill_value.to_bits() == other.fill_value.to_bits()
    }
}

impl Eq for FillBadVectorsUdf {}

impl std::hash::Hash for FillBadVectorsUdf {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.fill_value.to_bits().hash(state);
    }
}

impl ScalarUDFImpl for FillBadVectorsUdf {
    fn name(&self) -> &str {
        "fill_bad_vectors"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion_common::Result<ColumnarValue> {
        let arg = &args.args[0];
        let array = arg.to_array(args.number_rows)?;
        match array.data_type() {
            DataType::List(_) => {
                fill_bad_multivectors(array.as_list::<i32>(), self.fill_value, &array)
            }
            DataType::LargeList(_) => {
                fill_bad_multivectors(array.as_list::<i64>(), self.fill_value, &array)
            }
            _ => {
                let fsl = downcast_fsl(array.as_ref())?;
                let dim = checked_vector_dim(fsl.len(), fsl.value_length(), fsl.values().len())?;
                if fsl.is_empty()
                    || dim == 0
                    || fsl.null_count() == fsl.len()
                    || !fsl_has_bad_values(fsl, dim)?
                {
                    return Ok(ColumnarValue::Array(array));
                }

                let new_fsl = fill_fsl(fsl, dim, self.fill_value, false)?;
                Ok(ColumnarValue::Array(Arc::new(new_fsl)))
            }
        }
    }
}

const NAN_SCAN_CHUNK_LEN: usize = 1024;

// Reduce without branching within each block so LLVM can vectorize the scan,
// while still exiting early when a block contains a NaN.
#[inline]
fn has_nan_chunked<T: Copy>(values: &[T], is_nan: impl Fn(T) -> bool) -> bool {
    let (chunks, remainder) = values.as_chunks::<NAN_SCAN_CHUNK_LEN>();
    for chunk in chunks {
        let mut found = false;
        for &value in chunk {
            found |= is_nan(value);
        }
        if found {
            return true;
        }
    }

    let mut found = false;
    for &value in remainder {
        found |= is_nan(value);
    }
    found
}

fn range_has_nulls(nulls: &NullBuffer, start: usize, len: usize) -> bool {
    // Unlike the primitive values slice, the bitmap bytes retain their offset.
    let chunks = BitChunks::new(nulls.validity(), nulls.offset() + start, len);
    chunks.iter().any(|word| word != u64::MAX)
        || chunks.remainder_bits() != (1u64 << chunks.remainder_len()) - 1
}

fn has_bad_values(
    fsl: &FixedSizeListArray,
    dim: usize,
    has_nan: impl Fn(Range<usize>) -> bool,
) -> bool {
    let values = fsl.values();
    let Some(parent_nulls) = fsl.nulls().filter(|nulls| nulls.null_count() > 0) else {
        return values.null_count() > 0 || has_nan(0..values.len());
    };

    // Arrow slices the child to this list's window. The checked child length
    // bounds the row-to-element multiplications below.
    let child_nulls = values.nulls().filter(|nulls| nulls.null_count() > 0);
    parent_nulls.valid_slices().any(|(start, end)| {
        let start = start * dim;
        let end = end * dim;
        child_nulls.is_some_and(|nulls| range_has_nulls(nulls, start, end - start))
            || has_nan(start..end)
    })
}

fn has_bad_float_values<T: ArrowPrimitiveType>(
    fsl: &FixedSizeListArray,
    dim: usize,
    is_nan: impl Fn(T::Native) -> bool,
) -> datafusion_common::Result<bool> {
    let values = fsl
        .values()
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| {
            datafusion_common::DataFusionError::Internal(format!(
                "reject_nan expected a primitive {} array",
                T::DATA_TYPE
            ))
        })?
        .values();
    Ok(has_bad_values(fsl, dim, |range| {
        has_nan_chunked(&values[range], &is_nan)
    }))
}

fn downcast_fsl(array: &dyn Array) -> datafusion_common::Result<&FixedSizeListArray> {
    array
        .as_any()
        .downcast_ref::<FixedSizeListArray>()
        .ok_or_else(|| {
            datafusion_common::DataFusionError::Internal(
                "reject_nan expected FixedSizeList".to_string(),
            )
        })
}

fn fsl_has_bad_values(fsl: &FixedSizeListArray, dim: usize) -> datafusion_common::Result<bool> {
    match fsl.values().data_type() {
        DataType::Float16 => has_bad_float_values::<Float16Type>(fsl, dim, half::f16::is_nan),
        DataType::Float32 => has_bad_float_values::<Float32Type>(fsl, dim, f32::is_nan),
        DataType::Float64 => has_bad_float_values::<Float64Type>(fsl, dim, f64::is_nan),
        _ => Ok(has_bad_values(fsl, dim, |_| false)),
    }
}

fn mark_bad_vector_rows(
    fsl: &FixedSizeListArray,
    dim: usize,
    valid: &mut [bool],
) -> datafusion_common::Result<()> {
    match fsl.values().data_type() {
        DataType::Float16 => mark_bad_float_rows::<Float16Type>(fsl, dim, half::f16::is_nan, valid),
        DataType::Float32 => mark_bad_float_rows::<Float32Type>(fsl, dim, f32::is_nan, valid),
        DataType::Float64 => mark_bad_float_rows::<Float64Type>(fsl, dim, f64::is_nan, valid),
        other => Err(DataFusionError::Internal(format!(
            "unexpected vector child type {other}"
        ))),
    }
}

fn mark_bad_float_rows<T: ArrowPrimitiveType>(
    fsl: &FixedSizeListArray,
    dim: usize,
    is_nan: impl Fn(T::Native) -> bool,
    valid: &mut [bool],
) -> datafusion_common::Result<()> {
    let values = fsl
        .values()
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| {
            DataFusionError::Internal(format!("expected a primitive {} array", T::DATA_TYPE))
        })?;
    let raw = values.values();
    let child_nulls = values.nulls().filter(|n| n.null_count() > 0);

    for (row, keep_slot) in valid.iter_mut().enumerate() {
        if !*keep_slot || fsl.is_null(row) {
            continue;
        }
        let start = row * dim;
        let end = start + dim;
        let has_null = child_nulls.is_some_and(|n| range_has_nulls(n, start, dim));
        let has_nan = has_null || raw[start..end].iter().any(|&v| is_nan(v));
        if has_nan {
            *keep_slot = false;
        }
    }
    Ok(())
}

fn non_nullable_bad_vector_err(col_name: &str) -> DataFusionError {
    DataFusionError::ArrowError(
        Box::new(arrow_schema::ArrowError::InvalidArgumentError(format!(
            "Vector column '{col_name}' cannot replace bad vector with null because it is non-nullable"
        ))),
        None,
    )
}

fn fill_fsl(
    fsl: &FixedSizeListArray,
    dim: usize,
    fill_value: f64,
    replace_null_vectors: bool,
) -> datafusion_common::Result<FixedSizeListArray> {
    let child_field = match fsl.data_type() {
        DataType::FixedSizeList(field, _) => field.clone(),
        other => {
            return Err(DataFusionError::Internal(format!(
                "unexpected vector type {other}"
            )));
        }
    };

    let filled_values: Arc<dyn Array> = if dim == 0 {
        fsl.values().clone()
    } else {
        match fsl.values().data_type() {
            DataType::Float16 => fill_float_values::<Float16Type>(
                fsl,
                dim,
                half::f16::from_f64(fill_value),
                half::f16::is_nan,
                replace_null_vectors,
            )?,
            DataType::Float32 => fill_float_values::<Float32Type>(
                fsl,
                dim,
                fill_value as f32,
                f32::is_nan,
                replace_null_vectors,
            )?,
            DataType::Float64 => fill_float_values::<Float64Type>(
                fsl,
                dim,
                fill_value,
                f64::is_nan,
                replace_null_vectors,
            )?,
            other => {
                return Err(DataFusionError::Internal(format!(
                    "fill_bad_vectors unsupported vector child type {other}"
                )));
            }
        }
    };

    let nulls = if replace_null_vectors {
        None
    } else {
        fsl.nulls().cloned()
    };
    Ok(FixedSizeListArray::try_new_with_length(
        child_field,
        fsl.value_length(),
        filled_values,
        nulls,
        fsl.len(),
    )?)
}

fn fill_float_values<T: ArrowPrimitiveType>(
    fsl: &FixedSizeListArray,
    dim: usize,
    fill_value: T::Native,
    is_nan: impl Fn(T::Native) -> bool,
    replace_null_vectors: bool,
) -> datafusion_common::Result<Arc<dyn Array>> {
    let values = fsl
        .values()
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| {
            DataFusionError::Internal(format!(
                "fill_bad_vectors expected a primitive {} array",
                T::DATA_TYPE
            ))
        })?;
    let raw = values.values();
    let child_nulls = values.nulls().filter(|n| n.null_count() > 0);
    let parent_nulls = if replace_null_vectors {
        fsl.nulls().filter(|n| n.null_count() > 0)
    } else {
        None
    };
    let mut out = Vec::with_capacity(raw.len());
    for (idx, &v) in raw.iter().enumerate() {
        let in_null_vector = parent_nulls.is_some_and(|n| n.is_null(idx / dim));
        if in_null_vector || child_nulls.is_some_and(|n| n.is_null(idx)) || is_nan(v) {
            out.push(fill_value);
        } else {
            out.push(v);
        }
    }
    Ok(Arc::new(PrimitiveArray::<T>::new(out.into(), None)))
}

fn checked_vector_dim(len: usize, dim: i32, values_len: usize) -> datafusion_common::Result<usize> {
    let dim = usize::try_from(dim).map_err(|_| {
        datafusion_common::DataFusionError::Internal(format!(
            "reject_nan encountered negative FixedSizeList length: {dim}"
        ))
    })?;
    let total_elems = len.checked_mul(dim).ok_or_else(|| {
        datafusion_common::DataFusionError::Internal(
            "reject_nan FixedSizeList element count overflow".to_string(),
        )
    })?;
    if values_len != total_elems {
        return Err(datafusion_common::DataFusionError::Internal(format!(
            "reject_nan FixedSizeList values length {values_len} does not match expected {total_elems}"
        )));
    }
    Ok(dim)
}

fn check_no_nans(array: &dyn Array) -> datafusion_common::Result<()> {
    let has_bad_values = match array.data_type() {
        DataType::List(_) => multivectors_have_bad_values(array.as_list::<i32>())?,
        DataType::LargeList(_) => multivectors_have_bad_values(array.as_list::<i64>())?,
        _ => {
            let fsl = downcast_fsl(array)?;
            let len = fsl.len();
            let dim = checked_vector_dim(len, fsl.value_length(), fsl.values().len())?;
            if len == 0 || dim == 0 || fsl.null_count() == len {
                false
            } else {
                fsl_has_bad_values(fsl, dim)?
            }
        }
    };

    if has_bad_values {
        return Err(datafusion_common::DataFusionError::ArrowError(
            Box::new(arrow_schema::ArrowError::ComputeError(
                "Vector column contains NaN or null values".to_string(),
            )),
            None,
        ));
    }

    Ok(())
}

#[cfg(test)]
mod tests;
