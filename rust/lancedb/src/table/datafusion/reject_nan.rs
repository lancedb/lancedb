// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! A DataFusion projection that rejects vectors containing NaN or null elements.

use std::ops::Range;
use std::sync::{Arc, LazyLock};

use arrow_array::cast::AsArray;
use arrow_array::types::{Float16Type, Float32Type, Float64Type};
use arrow_array::{
    Array, ArrowPrimitiveType, FixedSizeListArray, GenericListArray, OffsetSizeTrait,
    PrimitiveArray,
};
use arrow_buffer::NullBuffer;
use arrow_buffer::bit_chunk_iterator::BitChunks;
use arrow_schema::{DataType, Field, FieldRef};
use datafusion_common::config::ConfigOptions;
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use datafusion_physical_expr::ScalarFunctionExpr;
use datafusion_physical_plan::expressions::Column;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::{ExecutionPlan, PhysicalExpr};

use crate::{Error, Result};

static REJECT_NAN_UDF: LazyLock<Arc<datafusion_expr::ScalarUDF>> =
    LazyLock::new(|| Arc::new(datafusion_expr::ScalarUDF::from(RejectNanUdf::new())));

/// Returns true if the type is FixedSizeList<Float16/32/64>.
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

/// Returns true if the field is a vector column, FixedSizeList<Float16/32/64>,
/// or a multivector column, a List or LargeList of such vectors.
fn is_vector_field(field: &Field) -> bool {
    match field.data_type() {
        DataType::List(child) | DataType::LargeList(child) => {
            is_float_vector_type(child.data_type())
        }
        data_type => is_float_vector_type(data_type),
    }
}

/// Wraps the input plan with a projection that checks vector columns for NaN or
/// null elements.
///
/// Non-vector columns pass through unchanged. Vector columns are wrapped with a
/// UDF that returns the column as-is if no NaN or null elements are present, or
/// errors otherwise. Whole null vectors pass through unchanged.
///
/// In a multivector column, a row is rejected if any of its vectors is null or
/// has a NaN or null element. Null and empty multivector rows pass through.
pub fn reject_nan_vectors(input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = input.schema();
    let config = Arc::new(ConfigOptions::default());
    let udf = REJECT_NAN_UDF.clone();

    let mut has_vector_cols = false;
    let mut exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = Vec::new();

    for (idx, field) in schema.fields().iter().enumerate() {
        let col_expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), idx));

        if is_vector_field(field) {
            has_vector_cols = true;
            let wrapped: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
                &format!("reject_nan({})", field.name()),
                udf.clone(),
                vec![col_expr],
                Arc::clone(field) as FieldRef,
                config.clone(),
            ));
            exprs.push((wrapped, field.name().clone()));
        } else {
            exprs.push((col_expr, field.name().clone()));
        }
    }

    if !has_vector_cols {
        return Ok(input);
    }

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

fn as_fixed_size_list(array: &dyn Array) -> datafusion_common::Result<&FixedSizeListArray> {
    array.as_fixed_size_list_opt().ok_or_else(|| {
        datafusion_common::DataFusionError::Internal(
            "reject_nan expected FixedSizeList".to_string(),
        )
    })
}

fn vectors_have_bad_values(fsl: &FixedSizeListArray) -> datafusion_common::Result<bool> {
    let len = fsl.len();
    let values = fsl.values();
    let dim = checked_vector_dim(len, fsl.value_length(), values.len())?;
    if len == 0 || dim == 0 || fsl.null_count() == len {
        return Ok(false);
    }

    // A null child in a valid row is an invalid vector component: pandas can
    // represent NaN components as Arrow nulls.
    Ok(match values.data_type() {
        DataType::Float16 => has_bad_float_values::<Float16Type>(fsl, dim, half::f16::is_nan)?,
        DataType::Float32 => has_bad_float_values::<Float32Type>(fsl, dim, f32::is_nan)?,
        DataType::Float64 => has_bad_float_values::<Float64Type>(fsl, dim, f64::is_nan)?,
        _ => has_bad_values(fsl, dim, |_| false),
    })
}

/// Checks the vectors of each valid multivector row. A null vector inside a
/// valid row is bad. Vectors under null rows are skipped.
fn multivectors_have_bad_values<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
) -> datafusion_common::Result<bool> {
    let vectors = as_fixed_size_list(list.values().as_ref())?;
    let offsets = list.value_offsets();
    let rows_have_bad_values = |start: usize, end: usize| -> datafusion_common::Result<bool> {
        let first = offsets[start].as_usize();
        let rows = vectors.slice(first, offsets[end].as_usize() - first);
        Ok(rows.null_count() > 0 || vectors_have_bad_values(&rows)?)
    };
    match list.nulls().filter(|nulls| nulls.null_count() > 0) {
        None => rows_have_bad_values(0, list.len()),
        Some(nulls) => {
            for (start, end) in nulls.valid_slices() {
                if rows_have_bad_values(start, end)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
    }
}

fn check_no_nans(array: &dyn Array) -> datafusion_common::Result<()> {
    let has_bad_values = match array.data_type() {
        DataType::List(_) => multivectors_have_bad_values(array.as_list::<i32>())?,
        DataType::LargeList(_) => multivectors_have_bad_values(array.as_list::<i64>())?,
        _ => vectors_have_bad_values(as_fixed_size_list(array)?)?,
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
mod tests {
    use super::*;
    use arrow_array::{
        ArrayRef, Float16Array, Float32Array, Float64Array, Int32Array, RecordBatch,
        new_empty_array,
    };
    use arrow_data::ArrayData;
    use arrow_schema::ArrowError;
    use datafusion_common::DataFusionError;
    use datafusion_execution::TaskContext;
    use datafusion_physical_plan::collect;
    use half::f16;

    use crate::table::datafusion::scannable_exec::ScannableExec;

    mod multivector;

    #[test]
    fn test_passes_clean_vectors() {
        let fsl = FixedSizeListArray::try_new(
            Arc::new(Field::new("item", DataType::Float32, true)),
            2,
            Arc::new(Float32Array::from(vec![1.0, 2.0, 3.0, 4.0])),
            None,
        )
        .unwrap();
        assert!(check_no_nans(&fsl).is_ok());
    }

    #[test]
    fn test_rejects_nan_vectors() {
        let fsl = FixedSizeListArray::try_new(
            Arc::new(Field::new("item", DataType::Float32, true)),
            2,
            Arc::new(Float32Array::from(vec![1.0, f32::NAN, 3.0, 4.0])),
            None,
        )
        .unwrap();
        assert!(check_no_nans(&fsl).is_err());
    }

    #[test]
    fn test_skips_null_rows() {
        // Values backing null rows may contain NaN per the Arrow spec.
        // We should not reject a batch just because of garbage in null slots.
        let values = Float32Array::from(vec![1.0, 2.0, f32::NAN, f32::NAN]);
        let fsl = FixedSizeListArray::try_new(
            Arc::new(Field::new("item", DataType::Float32, true)),
            2,
            Arc::new(values),
            // Row 0 is valid [1.0, 2.0], row 1 is null [NAN, NAN]
            Some(vec![true, false].into()),
        )
        .unwrap();
        assert!(fsl.is_null(1));
        assert!(check_no_nans(&fsl).is_ok());
    }

    #[test]
    fn test_rejects_null_elements_within_valid_row() {
        let arrays: Vec<Arc<dyn Array>> = vec![
            Arc::new(Float16Array::from(vec![Some(half::f16::ONE), None])),
            Arc::new(Float32Array::from(vec![Some(1.0), None])),
            Arc::new(Float64Array::from(vec![Some(1.0), None])),
        ];
        for values in arrays {
            let fsl = FixedSizeListArray::try_new(
                Arc::new(Field::new("item", values.data_type().clone(), true)),
                2,
                values,
                None,
            )
            .unwrap();
            let err = check_no_nans(&fsl).unwrap_err();
            assert!(err.to_string().contains("null"));
        }
    }

    #[test]
    fn test_skips_null_elements_in_null_rows_and_outside_slice() {
        let fsl = FixedSizeListArray::try_new(
            Arc::new(Field::new("item", DataType::Float32, true)),
            2,
            Arc::new(Float32Array::from(vec![
                None,
                Some(1.0),
                Some(2.0),
                Some(3.0),
                None,
                None,
            ])),
            Some(vec![true, true, false].into()),
        )
        .unwrap();
        assert!(check_no_nans(&fsl.slice(1, 2)).is_ok());
        assert!(check_no_nans(&fsl.slice(0, 2)).is_err());
    }

    #[test]
    fn test_rejects_nan_in_valid_row_with_nulls_present() {
        // Row 0 is null, row 1 is valid but contains NaN — should reject.
        let values = Float32Array::from(vec![0.0, 0.0, 1.0, f32::NAN]);
        let fsl = FixedSizeListArray::try_new(
            Arc::new(Field::new("item", DataType::Float32, true)),
            2,
            Arc::new(values),
            Some(vec![false, true].into()),
        )
        .unwrap();
        assert!(check_no_nans(&fsl).is_err());
    }

    #[test]
    fn test_is_vector_field() {
        assert!(is_vector_field(&Field::new(
            "v",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 4),
            false,
        )));
        assert!(is_vector_field(&Field::new(
            "v",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float64, true)), 4),
            false,
        )));
        assert!(!is_vector_field(&Field::new("id", DataType::Int32, false)));
        assert!(!is_vector_field(&Field::new(
            "v",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Int32, true)), 4),
            false,
        )));
    }

    fn make_fsl(
        dim: i32,
        values: impl Array + 'static,
        nulls: Option<NullBuffer>,
    ) -> FixedSizeListArray {
        let field = Arc::new(Field::new("item", values.data_type().clone(), true));
        FixedSizeListArray::try_new(field, dim, Arc::new(values), nulls).unwrap()
    }

    fn assert_bad_vector(result: datafusion_common::Result<impl std::fmt::Debug>) {
        let err = result.unwrap_err();
        assert!(
            matches!(&err, DataFusionError::ArrowError(inner, _) if matches!(
                inner.as_ref(), ArrowError::ComputeError(msg)
                    if msg == "Vector column contains NaN or null values"
            )),
            "{err:?}"
        );
    }

    fn check_float_vector<T: ArrowPrimitiveType>(
        values: Vec<T::Native>,
    ) -> datafusion_common::Result<()> {
        let dim = values.len() as i32;
        check_no_nans(&make_fsl(
            dim,
            PrimitiveArray::<T>::new(values.into(), None),
            None,
        ))
    }

    fn assert_special_and_nan_cases<T: ArrowPrimitiveType>(
        clean: [T::Native; 8],
        nans: [T::Native; 6],
    ) {
        let values = clean.repeat(NAN_SCAN_CHUNK_LEN / clean.len());
        check_float_vector::<T>(values.clone()).unwrap();
        for nan in nans {
            let mut values = values.clone();
            values[NAN_SCAN_CHUNK_LEN / 2] = nan;
            assert_bad_vector(check_float_vector::<T>(values));
        }
    }

    #[test]
    fn test_all_float_widths_special_values_and_nan_variants() {
        assert_special_and_nan_cases::<Float16Type>(
            [
                f16::ZERO,
                f16::NEG_ZERO,
                f16::from_bits(1),
                f16::from_bits(0x8001),
                f16::MIN,
                f16::MAX,
                f16::INFINITY,
                f16::NEG_INFINITY,
            ],
            [0x7e00, 0xfe00, 0x7c01, 0xfc01, 0x7fff, 0xffff].map(f16::from_bits),
        );
        assert_special_and_nan_cases::<Float32Type>(
            [
                0.0,
                -0.0,
                f32::from_bits(1),
                -f32::from_bits(1),
                f32::MIN,
                f32::MAX,
                f32::INFINITY,
                f32::NEG_INFINITY,
            ],
            [
                0x7fc0_0000,
                0xffc0_0000,
                0x7f80_0001,
                0xff80_0001,
                0x7fff_ffff,
                0xffff_ffff,
            ]
            .map(f32::from_bits),
        );
        assert_special_and_nan_cases::<Float64Type>(
            [
                0.0,
                -0.0,
                f64::from_bits(1),
                -f64::from_bits(1),
                f64::MIN,
                f64::MAX,
                f64::INFINITY,
                f64::NEG_INFINITY,
            ],
            [
                0x7ff8_0000_0000_0000,
                0xfff8_0000_0000_0000,
                0x7ff0_0000_0000_0001,
                0xfff0_0000_0000_0001,
                0x7fff_ffff_ffff_ffff,
                0xffff_ffff_ffff_ffff,
            ]
            .map(f64::from_bits),
        );
    }

    #[test]
    fn test_f16_exhaustive_bit_patterns() {
        let (nans, clean): (Vec<_>, Vec<_>) =
            (0..=u16::MAX).map(f16::from_bits).partition(|value| {
                let bits = value.to_bits();
                bits & 0x7c00 == 0x7c00 && bits & 0x03ff != 0
            });
        assert!(!has_nan_chunked(&clean, f16::is_nan));
        let mut chunk = [f16::ONE; NAN_SCAN_CHUNK_LEN];
        for nan in nans {
            chunk[0] = nan;
            assert!(
                has_nan_chunked(&chunk, f16::is_nan),
                "{:04x}",
                nan.to_bits()
            );
        }
    }

    #[test]
    fn test_chunk_boundary_nan_detection_all_widths() {
        fn check<T: ArrowPrimitiveType>(clean: T::Native, nan: T::Native) {
            for len in [1023, 1024, 1025, 2048, 2049] {
                check_float_vector::<T>(vec![clean; len]).unwrap();
                for pos in [0, 1023, 1024, 1025, 2047, 2048, len - 1]
                    .into_iter()
                    .filter(|&pos| pos < len)
                {
                    let mut values = vec![clean; len];
                    values[pos] = nan;
                    assert_bad_vector(check_float_vector::<T>(values));
                }
            }
        }
        check::<Float16Type>(f16::ONE, f16::NAN);
        check::<Float32Type>(1.0, f32::NAN);
        check::<Float64Type>(1.0, f64::NAN);
    }

    #[test]
    fn test_empty_zero_dim_and_all_null_parents() {
        for nulls in [None, Some(NullBuffer::new_valid(0))] {
            check_no_nans(&make_fsl(4, Float32Array::from(Vec::<f32>::new()), nulls)).unwrap();
        }
        let field = Arc::new(Field::new("item", DataType::Float32, true));
        for nulls in [None, Some(vec![true, false].into())] {
            let array = FixedSizeListArray::try_new_with_length(
                field.clone(),
                0,
                new_empty_array(&DataType::Float32),
                nulls,
                2,
            )
            .unwrap();
            check_no_nans(&array).unwrap();
        }
        check_no_nans(&FixedSizeListArray::new_null(field, 3, 2)).unwrap();
        check_no_nans(&make_fsl(
            2,
            Float32Array::from(vec![None, Some(f32::NAN), Some(f32::NAN), None]),
            Some(NullBuffer::new_null(2)),
        ))
        .unwrap();
    }

    #[test]
    fn test_all_valid_explicit_null_buffer_uses_fast_path_correctly() {
        let make = |values| {
            make_fsl(
                2,
                Float32Array::from(values),
                Some(NullBuffer::new_valid(3)),
            )
        };
        let clean = vec![Some(1.0); 6];
        let fsl = make(clean.clone());
        assert_eq!(fsl.nulls().unwrap().null_count(), 0);
        check_no_nans(&fsl).unwrap();
        for bad in [None, Some(f32::NAN)] {
            let mut values = clean.clone();
            values[3] = bad;
            assert_bad_vector(check_no_nans(&make(values)));
        }
        let fsl = make(vec![
            None,
            Some(f32::NAN),
            Some(1.0),
            Some(2.0),
            Some(f32::NAN),
            None,
        ]);
        check_no_nans(&fsl.slice(1, 1)).unwrap();
    }

    #[test]
    fn test_valid_slices_multi_run_unaligned_bit_offsets_and_bit_chunk_boundaries() {
        for dim in [1, 3, 5, 64, 65, 130] {
            for runs in [
                [(0, 66), (67, 1093), (1094, 1096)],
                [(0, 1), (2, 3), (4, 5)],
            ] {
                let rows: Vec<_> = (0..runs[2].1)
                    .map(|row| runs.iter().any(|&(start, end)| (start..end).contains(&row)))
                    .collect();
                let valid: Vec<_> = rows
                    .iter()
                    .flat_map(|&row| std::iter::repeat_n(row, dim))
                    .collect();
                let values: Vec<_> = valid
                    .iter()
                    .map(|&valid| if valid { 1.0 } else { f32::NAN })
                    .collect();
                let parent_nulls = NullBuffer::from(rows);
                let check = |values: Vec<f32>, nulls| {
                    let array = Float32Array::new(values.into(), nulls);
                    check_no_nans(&make_fsl(dim as i32, array, Some(parent_nulls.clone())))
                };
                let child_nulls = NullBuffer::from(valid.clone());
                check(values.clone(), Some(child_nulls.clone())).unwrap();
                for (start, end) in runs {
                    let (start, end) = (start * dim, end * dim);
                    for offset in [0, 62, 63, 64, 65, end - start - 1]
                        .into_iter()
                        .filter(|offset| start + offset < end)
                    {
                        let mut valid = valid.clone();
                        valid[start + offset] = false;
                        assert_bad_vector(check(values.clone(), Some(valid.into())));
                    }
                    for nulls in [
                        None,
                        Some(NullBuffer::new_valid(values.len())),
                        Some(child_nulls.clone()),
                    ] {
                        let mut values = values.clone();
                        values[start + (end - start) / 2] = f32::NAN;
                        assert_bad_vector(check(values, nulls));
                    }
                }
            }
        }
    }

    #[test]
    fn test_doubly_sliced_and_array_data_offset_fsl() {
        for (replacement, reject) in [(Some(1.0), false), (None, true), (Some(f32::NAN), true)] {
            let mut values = vec![Some(1.0); 18];
            values[2..5].copy_from_slice(&[None, Some(f32::NAN), None]);
            values[9..11].copy_from_slice(&[None, Some(f32::NAN)]);
            values[13] = replacement;
            values[15..17].copy_from_slice(&[Some(f32::NAN), None]);
            let child = Float32Array::from(values).slice(3, 12);
            let doubly_sliced =
                make_fsl(3, child, Some(vec![true, true, false, true].into())).slice(1, 3);

            let child = Float32Array::from(vec![
                None,
                Some(f32::NAN),
                replacement,
                Some(2.0),
                Some(3.0),
                Some(4.0),
            ]);
            let field = Arc::new(Field::new("item", DataType::Float32, true));
            let data = ArrayData::builder(DataType::FixedSizeList(field, 2))
                .len(2)
                .offset(1)
                .add_child_data(child.into_data())
                .build()
                .unwrap();
            for array in [doubly_sliced, FixedSizeListArray::from(data)] {
                let result = check_no_nans(&array);
                if reject {
                    assert_bad_vector(result);
                } else {
                    result.unwrap();
                }
            }
        }
    }

    #[test]
    fn test_non_float_fixed_size_list_preserves_null_semantics() {
        check_no_nans(&make_fsl(2, Int32Array::from(vec![1, 2]), None)).unwrap();
        let values = Int32Array::from(vec![Some(1), Some(2), None, Some(3)]);
        for nulls in [None, Some(vec![false, true].into())] {
            assert_bad_vector(check_no_nans(&make_fsl(2, values.clone(), nulls)));
        }
        check_no_nans(&make_fsl(2, values, Some(vec![true, false].into()))).unwrap();
    }

    #[test]
    fn test_non_fsl_array_returns_internal_error() {
        assert!(matches!(
            check_no_nans(&Float32Array::from(vec![1.0])),
            Err(DataFusionError::Internal(message)) if message == "reject_nan expected FixedSizeList"
        ));
    }

    #[test]
    fn test_invalid_fixed_size_list_layout_returns_internal_error() {
        // Check malformed metadata without constructing an invalid Arrow array.
        for (len, dim, values_len) in [(0, -1, 0), (usize::MAX / 2 + 1, 2, 0), (2, 3, 5)] {
            assert!(
                matches!(
                    checked_vector_dim(len, dim, values_len),
                    Err(DataFusionError::Internal(_))
                ),
                "rows: {len}, dimension: {dim}, child length: {values_len}"
            );
        }
    }

    #[test]
    fn test_unexpected_primitive_type_returns_internal_error() {
        let fsl = make_fsl(2, Float32Array::from(vec![1.0, 2.0]), None);
        assert!(matches!(
            has_bad_float_values::<Float64Type>(&fsl, 2, f64::is_nan),
            Err(DataFusionError::Internal(_))
        ));
    }

    #[tokio::test]
    async fn test_reject_nan_vectors_plan_execution() {
        fn input(batch: RecordBatch) -> Arc<dyn ExecutionPlan> {
            Arc::new(ScannableExec::new(Box::new(batch), None))
        }

        let id = ("id", Arc::new(Int32Array::from(vec![1])) as ArrayRef);
        let without_vectors = input(RecordBatch::try_from_iter([id.clone()]).unwrap());
        let unwrapped = reject_nan_vectors(without_vectors.clone()).unwrap();
        assert!(Arc::ptr_eq(&unwrapped, &without_vectors));

        fn vector(array: impl Array + 'static) -> ArrayRef {
            Arc::new(make_fsl(1, array, None))
        }
        let columns = [
            id,
            ("f16", vector(Float16Array::from(vec![f16::ONE]))),
            ("f32", vector(Float32Array::from(vec![1.0]))),
            ("f64", vector(Float64Array::from(vec![1.0]))),
        ];
        let ctx = Arc::new(TaskContext::default());
        let execute = |batch| collect(reject_nan_vectors(input(batch)).unwrap(), ctx.clone());
        let batch = RecordBatch::try_from_iter(columns.clone()).unwrap();
        assert_eq!(execute(batch.clone()).await.unwrap(), vec![batch]);

        for (index, bad) in [
            (1, vector(Float16Array::from(vec![f16::NAN]))),
            (2, vector(Float32Array::from(vec![f32::NAN]))),
            (3, vector(Float64Array::from(vec![f64::NAN]))),
            (2, vector(Float32Array::from(vec![None]))),
        ] {
            let mut columns = columns.clone();
            columns[index].1 = bad;
            let batch = RecordBatch::try_from_iter(columns).unwrap();
            assert_bad_vector(execute(batch).await);
        }
    }
}
