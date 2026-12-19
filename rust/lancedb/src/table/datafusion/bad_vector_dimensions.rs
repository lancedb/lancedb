// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! DataFusion physical plan transformations for handling variable-length or
//! mismatched-dimension vectors before casting to the table schema.

use std::sync::Arc;

use arrow_array::types::{Float16Type, Float32Type, Float64Type};
use arrow_array::{
    Array, ArrowPrimitiveType, BooleanArray, FixedSizeListArray, GenericListArray, OffsetSizeTrait,
    PrimitiveArray,
};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder, NullBuffer};
use arrow_schema::{DataType, Field, FieldRef, Schema};
use datafusion_common::DataFusionError;
use datafusion_common::config::ConfigOptions;
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use datafusion_physical_expr::ScalarFunctionExpr;
use datafusion_physical_plan::expressions::Column;
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::{ExecutionPlan, PhysicalExpr};

use super::bad_vector_values::is_vector_field;
use crate::table::BadVectorDimensionHandling;
use crate::{Error, Result};

struct DimensionTarget {
    col_idx: usize,
    in_field: FieldRef,
    table_field: FieldRef,
    tbl_child: FieldRef,
    expected_dim: i32,
    is_mismatched_fsl: bool,
}

fn input_child_nullable(dt: &DataType) -> Option<bool> {
    match dt {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            Some(f.is_nullable())
        }
        _ => None,
    }
}

/// Applies [`BadVectorDimensionHandling`] to columns in `input` that target
/// `FixedSizeList<Float16/32/64>` vector columns in `table_schema`.
pub fn handle_bad_vector_dimensions(
    input: Arc<dyn ExecutionPlan>,
    table_schema: &Schema,
    handling: BadVectorDimensionHandling,
) -> Result<Arc<dyn ExecutionPlan>> {
    if let BadVectorDimensionHandling::Fill(fill_value) = handling
        && fill_value.is_nan()
    {
        return Err(Error::InvalidInput {
            message: "fill_value for bad vector dimensions cannot be NaN".to_string(),
        });
    }

    let schema = input.schema();
    let mut targets: Vec<DimensionTarget> = Vec::new();

    for (col_idx, in_field) in schema.fields().iter().enumerate() {
        let Ok(table_field) = table_schema.field_with_name(in_field.name()) else {
            continue;
        };
        if !is_vector_field(table_field) {
            continue;
        }
        let DataType::FixedSizeList(tbl_child, expected_dim) = table_field.data_type() else {
            continue;
        };
        if *expected_dim < 0 {
            return Err(Error::InvalidInput {
                message: format!(
                    "Vector column '{}' has negative expected dimension {expected_dim}",
                    table_field.name()
                ),
            });
        }

        let is_mismatched_fsl = match in_field.data_type() {
            DataType::FixedSizeList(_, in_dim) => {
                if in_dim == expected_dim {
                    continue;
                }
                true
            }
            DataType::List(_) | DataType::LargeList(_) => false,
            _ => continue,
        };

        targets.push(DimensionTarget {
            col_idx,
            in_field: Arc::clone(in_field),
            table_field: Arc::new(table_field.clone()),
            tbl_child: Arc::clone(tbl_child),
            expected_dim: *expected_dim,
            is_mismatched_fsl,
        });
    }

    if targets.is_empty() {
        return Ok(input);
    }

    let config = Arc::new(ConfigOptions::default());

    match handling {
        BadVectorDimensionHandling::Error => {
            for target in &targets {
                if let DataType::FixedSizeList(_, in_dim) = target.in_field.data_type() {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "Vector column '{}' has dimension {in_dim}, expected {}",
                            target.in_field.name(),
                            target.expected_dim
                        ),
                    });
                }
            }
            wrap_dimension_projection(input, &targets, &config, false, None)
        }
        BadVectorDimensionHandling::Drop => {
            let expected_dims: Vec<i32> = targets.iter().map(|t| t.expected_dim).collect();
            let args: Vec<Arc<dyn PhysicalExpr>> = targets
                .iter()
                .map(|t| {
                    Arc::new(Column::new(t.in_field.name(), t.col_idx)) as Arc<dyn PhysicalExpr>
                })
                .collect();
            let udf = Arc::new(datafusion_expr::ScalarUDF::from(
                ValidDimensionVectorsUdf::new(expected_dims),
            ));
            let predicate: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
                "valid_vector_dimensions",
                udf,
                args,
                Arc::new(Field::new(
                    "valid_vector_dimensions",
                    DataType::Boolean,
                    false,
                )),
                config.clone(),
            ));
            let filtered: Arc<dyn ExecutionPlan> =
                Arc::new(FilterExec::try_new(predicate, input).map_err(Error::from)?);

            // If any column was a mismatched FixedSizeList, all non-null rows were
            // dropped above; reshape the empty/all-null FixedSizeList so cast_to_table_schema
            // sees the expected dimension.
            let mismatched: Vec<&DimensionTarget> =
                targets.iter().filter(|t| t.is_mismatched_fsl).collect();
            if mismatched.is_empty() {
                Ok(filtered)
            } else {
                wrap_reshape_selected(filtered, &targets, &config, ReshapeMode::Null, true)
            }
        }
        BadVectorDimensionHandling::Null => {
            wrap_dimension_projection(input, &targets, &config, true, Some(ReshapeMode::Null))
        }
        BadVectorDimensionHandling::Fill(fill_value) => wrap_dimension_projection(
            input,
            &targets,
            &config,
            true,
            Some(ReshapeMode::Fill(fill_value)),
        ),
    }
}

#[derive(Debug, Clone, Copy)]
enum ReshapeMode {
    Null,
    Fill(f64),
}

impl PartialEq for ReshapeMode {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Fill(a), Self::Fill(b)) => a.to_bits() == b.to_bits(),
            _ => false,
        }
    }
}

impl Eq for ReshapeMode {}

impl std::hash::Hash for ReshapeMode {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        core::mem::discriminant(self).hash(state);
        if let Self::Fill(v) = self {
            v.to_bits().hash(state);
        }
    }
}

fn wrap_dimension_projection(
    input: Arc<dyn ExecutionPlan>,
    targets: &[DimensionTarget],
    config: &Arc<ConfigOptions>,
    reshape: bool,
    mode: Option<ReshapeMode>,
) -> Result<Arc<dyn ExecutionPlan>> {
    if reshape {
        return wrap_reshape_selected(
            input,
            targets,
            config,
            mode.expect("reshape requires mode"),
            false,
        );
    }

    let schema = input.schema();
    let exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(idx, field)| {
            let col_expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), idx));
            if let Some(target) = targets.iter().find(|t| t.col_idx == idx) {
                let udf = Arc::new(datafusion_expr::ScalarUDF::from(
                    RejectBadDimensionsUdf::new(target.expected_dim, field.name().clone()),
                ));
                let wrapped: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
                    &format!("check_vector_dim({})", field.name()),
                    udf,
                    vec![col_expr],
                    Arc::clone(field),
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

fn wrap_reshape_selected(
    input: Arc<dyn ExecutionPlan>,
    targets: &[DimensionTarget],
    config: &Arc<ConfigOptions>,
    mode: ReshapeMode,
    only_mismatched_fsl: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = input.schema();
    let exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(idx, field)| {
            let col_expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), idx));
            if let Some(target) = targets
                .iter()
                .find(|t| t.col_idx == idx && (!only_mismatched_fsl || t.is_mismatched_fsl))
            {
                let in_child_nullable = input_child_nullable(field.data_type()).unwrap_or(true);
                let out_item_field = Arc::new(
                    target
                        .tbl_child
                        .as_ref()
                        .clone()
                        .with_nullable(in_child_nullable || target.tbl_child.is_nullable()),
                );
                let out_field = Arc::new(Field::new(
                    field.name(),
                    DataType::FixedSizeList(Arc::clone(&out_item_field), target.expected_dim),
                    field.is_nullable() || target.table_field.is_nullable(),
                ));
                let udf = Arc::new(datafusion_expr::ScalarUDF::from(
                    ReshapeBadDimensionsUdf::new(
                        target.expected_dim,
                        out_item_field,
                        target.table_field.is_nullable(),
                        field.name().clone(),
                        mode,
                    ),
                ));
                let wrapped: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
                    &format!("reshape_vector_dim({})", field.name()),
                    udf,
                    vec![col_expr],
                    out_field,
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

#[derive(Debug, Hash, PartialEq, Eq)]
struct RejectBadDimensionsUdf {
    expected_dim: i32,
    col_name: String,
    signature: Signature,
}

impl RejectBadDimensionsUdf {
    fn new(expected_dim: i32, col_name: String) -> Self {
        Self {
            expected_dim,
            col_name,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for RejectBadDimensionsUdf {
    fn name(&self) -> &str {
        "check_vector_dim"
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
        let expected = self.expected_dim as usize;

        match array.data_type() {
            DataType::List(_) => {
                check_list_dims::<i32>(&array, expected, &self.col_name)?;
            }
            DataType::LargeList(_) => {
                check_list_dims::<i64>(&array, expected, &self.col_name)?;
            }
            other => {
                return Err(DataFusionError::Internal(format!(
                    "check_vector_dim expected List or LargeList, got {other}"
                )));
            }
        }
        Ok(ColumnarValue::Array(array))
    }
}

fn check_list_dims<O: OffsetSizeTrait>(
    array: &dyn Array,
    expected: usize,
    col_name: &str,
) -> datafusion_common::Result<()> {
    let list = array
        .as_any()
        .downcast_ref::<GenericListArray<O>>()
        .ok_or_else(|| {
            DataFusionError::Internal("expected GenericListArray in check_list_dims".to_string())
        })?;
    let offsets = list.value_offsets();
    for row in 0..list.len() {
        if list.is_null(row) {
            continue;
        }
        let len = offsets[row + 1].as_usize() - offsets[row].as_usize();
        if len != expected {
            return Err(DataFusionError::ArrowError(
                Box::new(arrow_schema::ArrowError::InvalidArgumentError(format!(
                    "Vector column '{col_name}' has vector of dimension {len}, expected {expected}"
                ))),
                None,
            ));
        }
    }
    Ok(())
}

#[derive(Debug, Hash, PartialEq, Eq)]
struct ValidDimensionVectorsUdf {
    expected_dims: Vec<i32>,
    signature: Signature,
}

impl ValidDimensionVectorsUdf {
    fn new(expected_dims: Vec<i32>) -> Self {
        Self {
            expected_dims,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ValidDimensionVectorsUdf {
    fn name(&self) -> &str {
        "valid_vector_dimensions"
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

        for (arg, &expected_dim) in args.args.iter().zip(&self.expected_dims) {
            let array = arg.to_array(num_rows)?;
            let expected = expected_dim as usize;
            match array.data_type() {
                DataType::List(_) => {
                    mark_bad_list_dim_rows::<i32>(&array, expected, num_rows, &mut keep)?;
                }
                DataType::LargeList(_) => {
                    mark_bad_list_dim_rows::<i64>(&array, expected, num_rows, &mut keep)?;
                }
                DataType::FixedSizeList(_, in_dim) => {
                    if *in_dim != expected_dim {
                        let fsl = array
                            .as_any()
                            .downcast_ref::<FixedSizeListArray>()
                            .ok_or_else(|| {
                                DataFusionError::Internal("expected FixedSizeListArray".to_string())
                            })?;
                        if fsl.null_count() < fsl.len() {
                            let keep_vec = keep.get_or_insert_with(|| vec![true; num_rows]);
                            for (row, slot) in keep_vec.iter_mut().enumerate() {
                                if *slot && fsl.is_valid(row) {
                                    *slot = false;
                                }
                            }
                        }
                    }
                }
                other => {
                    return Err(DataFusionError::Internal(format!(
                        "valid_vector_dimensions unexpected type {other}"
                    )));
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

fn mark_bad_list_dim_rows<O: OffsetSizeTrait>(
    array: &dyn Array,
    expected: usize,
    num_rows: usize,
    keep: &mut Option<Vec<bool>>,
) -> datafusion_common::Result<()> {
    let list = array
        .as_any()
        .downcast_ref::<GenericListArray<O>>()
        .ok_or_else(|| DataFusionError::Internal("expected GenericListArray".to_string()))?;
    let offsets = list.value_offsets();
    for row in 0..list.len() {
        if list.is_null(row) {
            continue;
        }
        let len = offsets[row + 1].as_usize() - offsets[row].as_usize();
        if len != expected {
            let keep_vec = keep.get_or_insert_with(|| vec![true; num_rows]);
            keep_vec[row] = false;
        }
    }
    Ok(())
}

#[derive(Debug, Hash, PartialEq, Eq)]
struct ReshapeBadDimensionsUdf {
    expected_dim: i32,
    out_item_field: FieldRef,
    col_nullable: bool,
    col_name: String,
    mode: ReshapeMode,
    signature: Signature,
}

impl ReshapeBadDimensionsUdf {
    fn new(
        expected_dim: i32,
        out_item_field: FieldRef,
        col_nullable: bool,
        col_name: String,
        mode: ReshapeMode,
    ) -> Self {
        Self {
            expected_dim,
            out_item_field,
            col_nullable,
            col_name,
            mode,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ReshapeBadDimensionsUdf {
    fn name(&self) -> &str {
        "reshape_vector_dim"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(DataType::FixedSizeList(
            Arc::clone(&self.out_item_field),
            self.expected_dim,
        ))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion_common::Result<ColumnarValue> {
        let array = args.args[0].to_array(args.number_rows)?;
        let expected = self.expected_dim as usize;

        let fsl = match array.data_type() {
            DataType::List(_) => {
                let list = array
                    .as_any()
                    .downcast_ref::<GenericListArray<i32>>()
                    .ok_or_else(|| DataFusionError::Internal("expected ListArray".to_string()))?;
                reshape_list_to_fsl(
                    list,
                    expected,
                    &self.out_item_field,
                    self.col_nullable,
                    &self.col_name,
                    self.mode,
                )?
            }
            DataType::LargeList(_) => {
                let list = array
                    .as_any()
                    .downcast_ref::<GenericListArray<i64>>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("expected LargeListArray".to_string())
                    })?;
                reshape_list_to_fsl(
                    list,
                    expected,
                    &self.out_item_field,
                    self.col_nullable,
                    &self.col_name,
                    self.mode,
                )?
            }
            DataType::FixedSizeList(_, _) => {
                let fsl = array
                    .as_any()
                    .downcast_ref::<FixedSizeListArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("expected FixedSizeListArray".to_string())
                    })?;
                reshape_mismatched_fsl(
                    fsl,
                    expected,
                    &self.out_item_field,
                    self.col_nullable,
                    &self.col_name,
                    self.mode,
                )?
            }
            other => {
                return Err(DataFusionError::Internal(format!(
                    "reshape_vector_dim unexpected type {other}"
                )));
            }
        };

        Ok(ColumnarValue::Array(Arc::new(fsl)))
    }
}

fn reshape_mismatched_fsl(
    fsl: &FixedSizeListArray,
    expected_dim: usize,
    out_item_field: &FieldRef,
    col_nullable: bool,
    col_name: &str,
    mode: ReshapeMode,
) -> datafusion_common::Result<FixedSizeListArray> {
    let len = fsl.len();
    let has_valid = fsl.null_count() < len;

    match mode {
        ReshapeMode::Null => {
            if has_valid && !col_nullable {
                return Err(DataFusionError::ArrowError(
                    Box::new(arrow_schema::ArrowError::InvalidArgumentError(format!(
                        "Vector column '{col_name}' cannot replace bad-dimension vector with null because it is non-nullable"
                    ))),
                    None,
                ));
            }
            let values = make_zero_primitive(out_item_field.data_type(), len * expected_dim)?;
            let nulls = if len == 0 {
                None
            } else {
                Some(NullBuffer::new(BooleanBuffer::new_unset(len)))
            };
            Ok(FixedSizeListArray::try_new(
                Arc::clone(out_item_field),
                expected_dim as i32,
                values,
                nulls,
            )?)
        }
        ReshapeMode::Fill(fill_value) => {
            let values =
                make_filled_primitive(out_item_field.data_type(), len * expected_dim, fill_value)?;
            Ok(FixedSizeListArray::try_new(
                Arc::clone(out_item_field),
                expected_dim as i32,
                values,
                fsl.nulls().cloned(),
            )?)
        }
    }
}

fn reshape_list_to_fsl<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    expected_dim: usize,
    out_item_field: &FieldRef,
    col_nullable: bool,
    col_name: &str,
    mode: ReshapeMode,
) -> datafusion_common::Result<FixedSizeListArray> {
    let target_dt = out_item_field.data_type();
    let cast_values: Arc<dyn Array> = if list.values().data_type() == target_dt {
        Arc::clone(list.values())
    } else {
        arrow_cast::cast(list.values().as_ref(), target_dt)?
    };

    let (values, parent_nulls) = match target_dt {
        DataType::Float16 => reshape_list_typed::<O, Float16Type>(
            list,
            &cast_values,
            expected_dim,
            half::f16::ZERO,
            half::f16::from_f64,
            col_nullable,
            col_name,
            mode,
        )?,
        DataType::Float32 => reshape_list_typed::<O, Float32Type>(
            list,
            &cast_values,
            expected_dim,
            0.0_f32,
            |v| v as f32,
            col_nullable,
            col_name,
            mode,
        )?,
        DataType::Float64 => reshape_list_typed::<O, Float64Type>(
            list,
            &cast_values,
            expected_dim,
            0.0_f64,
            |v| v,
            col_nullable,
            col_name,
            mode,
        )?,
        other => {
            return Err(DataFusionError::Internal(format!(
                "reshape_list_to_fsl unsupported target element type {other}"
            )));
        }
    };

    Ok(FixedSizeListArray::try_new(
        Arc::clone(out_item_field),
        expected_dim as i32,
        values,
        parent_nulls,
    )?)
}

#[allow(clippy::too_many_arguments)]
fn reshape_list_typed<O: OffsetSizeTrait, T: ArrowPrimitiveType>(
    list: &GenericListArray<O>,
    cast_values: &Arc<dyn Array>,
    expected_dim: usize,
    zero: T::Native,
    from_f64: impl Fn(f64) -> T::Native,
    col_nullable: bool,
    col_name: &str,
    mode: ReshapeMode,
) -> datafusion_common::Result<(Arc<dyn Array>, Option<NullBuffer>)> {
    let prim = cast_values
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| {
            DataFusionError::Internal(format!("expected {} child array", T::DATA_TYPE))
        })?;
    let raw = prim.values();
    let child_nulls = prim.nulls().filter(|n| n.null_count() > 0);
    let offsets = list.value_offsets();
    let len = list.len();

    let mut out_vals: Vec<T::Native> = Vec::with_capacity(len * expected_dim);
    let mut out_child_valid: Option<BooleanBufferBuilder> = None;
    let mut parent_valid = BooleanBufferBuilder::new(len);
    let mut has_parent_nulls = false;

    for row in 0..len {
        if list.is_null(row) {
            has_parent_nulls = true;
            parent_valid.append(false);
            if let Some(child_builder) = out_child_valid.as_mut() {
                child_builder.append_n(expected_dim, true);
            }
            out_vals.resize(out_vals.len() + expected_dim, zero);
            continue;
        }

        let start = offsets[row].as_usize();
        let end = offsets[row + 1].as_usize();
        let row_len = end - start;

        if row_len == expected_dim {
            parent_valid.append(true);
            for elem_idx in start..end {
                let is_null = child_nulls.is_some_and(|n| n.is_null(elem_idx));
                if is_null {
                    let builder = out_child_valid.get_or_insert_with(|| {
                        let mut b = BooleanBufferBuilder::new(len * expected_dim);
                        b.append_n(out_vals.len(), true);
                        b
                    });
                    builder.append(false);
                    out_vals.push(zero);
                } else {
                    if let Some(child_builder) = out_child_valid.as_mut() {
                        child_builder.append(true);
                    }
                    out_vals.push(raw[elem_idx]);
                }
            }
        } else {
            match mode {
                ReshapeMode::Null => {
                    if !col_nullable {
                        return Err(DataFusionError::ArrowError(
                            Box::new(arrow_schema::ArrowError::InvalidArgumentError(format!(
                                "Vector column '{col_name}' cannot replace bad-dimension vector with null because it is non-nullable"
                            ))),
                            None,
                        ));
                    }
                    has_parent_nulls = true;
                    parent_valid.append(false);
                    if let Some(child_builder) = out_child_valid.as_mut() {
                        child_builder.append_n(expected_dim, true);
                    }
                    out_vals.resize(out_vals.len() + expected_dim, zero);
                }
                ReshapeMode::Fill(fill_f64) => {
                    parent_valid.append(true);
                    if let Some(child_builder) = out_child_valid.as_mut() {
                        child_builder.append_n(expected_dim, true);
                    }
                    out_vals.resize(out_vals.len() + expected_dim, from_f64(fill_f64));
                }
            }
        }
    }

    let child_nulls_buf = out_child_valid.map(|mut b| NullBuffer::new(b.finish()));
    let prim_out = PrimitiveArray::<T>::new(out_vals.into(), child_nulls_buf);
    let parent_nulls_buf = if has_parent_nulls {
        Some(NullBuffer::new(parent_valid.finish()))
    } else {
        None
    };

    Ok((Arc::new(prim_out), parent_nulls_buf))
}

fn make_zero_primitive(dt: &DataType, len: usize) -> datafusion_common::Result<Arc<dyn Array>> {
    make_filled_primitive(dt, len, 0.0)
}

fn make_filled_primitive(
    dt: &DataType,
    len: usize,
    fill_value: f64,
) -> datafusion_common::Result<Arc<dyn Array>> {
    match dt {
        DataType::Float16 => Ok(Arc::new(PrimitiveArray::<Float16Type>::from(vec![
            half::f16::from_f64(fill_value);
            len
        ]))),
        DataType::Float32 => Ok(Arc::new(PrimitiveArray::<Float32Type>::from(vec![
            fill_value as f32;
            len
        ]))),
        DataType::Float64 => Ok(Arc::new(PrimitiveArray::<Float64Type>::from(vec![
            fill_value;
            len
        ]))),
        other => Err(DataFusionError::Internal(format!(
            "unsupported vector element type {other}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::datafusion::scannable_exec::ScannableExec;
    use arrow_array::{Float32Array, Int32Array, ListArray, RecordBatch};
    use arrow_buffer::OffsetBuffer;
    use datafusion_execution::TaskContext;
    use datafusion_physical_plan::collect;

    fn table_schema_f32(dim: i32, nullable: bool) -> Schema {
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("vec", DataType::FixedSizeList(item, dim), nullable),
        ])
    }

    fn list_batch(ids: Vec<i32>, rows: Vec<Option<Vec<Option<f32>>>>) -> RecordBatch {
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let mut offsets = Vec::with_capacity(rows.len() + 1);
        offsets.push(0i32);
        let mut vals: Vec<Option<f32>> = Vec::new();
        let mut parent_valid = Vec::with_capacity(rows.len());

        for r in rows {
            match r {
                None => {
                    parent_valid.push(false);
                    offsets.push(*offsets.last().unwrap());
                }
                Some(elems) => {
                    parent_valid.push(true);
                    vals.extend(elems);
                    offsets.push(vals.len() as i32);
                }
            }
        }

        let list = ListArray::try_new(
            item.clone(),
            OffsetBuffer::new(offsets.into()),
            Arc::new(Float32Array::from(vals)),
            Some(NullBuffer::from(parent_valid)),
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("vec", DataType::List(item), true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(ids)), Arc::new(list)],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn test_handle_bad_vector_dimensions_list_strategies() {
        let ctx = Arc::new(TaskContext::default());
        let tbl_schema = table_schema_f32(2, true);
        let batch = list_batch(
            vec![0, 1, 2, 3],
            vec![
                Some(vec![Some(1.0), Some(2.0)]),
                Some(vec![Some(3.0)]),                       // too short
                Some(vec![Some(4.0), Some(5.0), Some(6.0)]), // too long
                None,                                        // null parent preserved
            ],
        );
        let input = || {
            Arc::new(ScannableExec::new(Box::new(batch.clone()), None)) as Arc<dyn ExecutionPlan>
        };

        // Error strategy rejects bad dimension
        let plan =
            handle_bad_vector_dimensions(input(), &tbl_schema, BadVectorDimensionHandling::Error)
                .unwrap();
        assert!(collect(plan, ctx.clone()).await.is_err());

        // Drop strategy keeps rows 0 and 3
        let plan =
            handle_bad_vector_dimensions(input(), &tbl_schema, BadVectorDimensionHandling::Drop)
                .unwrap();
        let batches = collect(plan, ctx.clone()).await.unwrap();
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(ids.values(), &[0, 3]);

        // Null strategy nulls rows 1 and 2, keeps row 0 valid and row 3 null
        let plan =
            handle_bad_vector_dimensions(input(), &tbl_schema, BadVectorDimensionHandling::Null)
                .unwrap();
        let batches = collect(plan, ctx.clone()).await.unwrap();
        let fsl = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();
        assert_eq!(fsl.value_length(), 2);
        assert!(fsl.is_valid(0));
        assert!(fsl.is_null(1));
        assert!(fsl.is_null(2));
        assert!(fsl.is_null(3));

        // Fill(-1.0) strategy fills rows 1 and 2 with [-1.0, -1.0], keeps row 3 null
        let plan = handle_bad_vector_dimensions(
            input(),
            &tbl_schema,
            BadVectorDimensionHandling::Fill(-1.0),
        )
        .unwrap();
        let batches = collect(plan, ctx.clone()).await.unwrap();
        let fsl = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();
        assert!(fsl.is_valid(0));
        assert!(fsl.is_valid(1));
        assert!(fsl.is_valid(2));
        assert!(fsl.is_null(3));
        let vals = fsl
            .values()
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert_eq!(&vals.values()[0..6], &[1.0, 2.0, -1.0, -1.0, -1.0, -1.0]);
    }
}
