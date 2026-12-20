// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Multivector (`List` and `LargeList` of fixed-size float vectors) helpers
//! for bad-vector-value handling.

use std::sync::Arc;

use arrow_array::{Array, GenericListArray, OffsetSizeTrait};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, FieldRef};
use datafusion_common::DataFusionError;
use datafusion_expr::ColumnarValue;

use super::{
    checked_vector_dim, downcast_fsl, fill_fsl, fsl_has_bad_values, non_nullable_bad_vector_err,
};

/// Checks the vectors of each valid multivector row. A null vector inside a
/// valid row is bad. Vectors under null rows are skipped.
pub(super) fn multivectors_have_bad_values<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
) -> datafusion_common::Result<bool> {
    let vectors = downcast_fsl(list.values().as_ref())?;
    let dim = checked_vector_dim(
        vectors.len(),
        vectors.value_length(),
        vectors.values().len(),
    )?;
    if list.is_empty() || list.null_count() == list.len() {
        return Ok(false);
    }
    let offsets = list.value_offsets();
    let rows_have_bad_values = |start: usize, end: usize| -> datafusion_common::Result<bool> {
        let first = offsets[start].as_usize();
        let rows = vectors.slice(first, offsets[end].as_usize() - first);
        Ok(rows.null_count() > 0 || (dim > 0 && fsl_has_bad_values(&rows, dim)?))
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

pub(super) fn mark_bad_multivector_rows<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    valid: &mut [bool],
) -> datafusion_common::Result<()> {
    let vectors = downcast_fsl(list.values().as_ref())?;
    let dim = checked_vector_dim(
        vectors.len(),
        vectors.value_length(),
        vectors.values().len(),
    )?;
    let offsets = list.value_offsets();
    for (row, keep_slot) in valid.iter_mut().enumerate() {
        if !*keep_slot || list.is_null(row) {
            continue;
        }
        let first = offsets[row].as_usize();
        let last = offsets[row + 1].as_usize();
        if first == last {
            continue;
        }
        let rows = vectors.slice(first, last - first);
        if rows.null_count() > 0 || (dim > 0 && fsl_has_bad_values(&rows, dim)?) {
            *keep_slot = false;
        }
    }
    Ok(())
}

fn list_item_field(data_type: &DataType) -> datafusion_common::Result<FieldRef> {
    match data_type {
        DataType::List(field) | DataType::LargeList(field) => Ok(field.clone()),
        other => Err(DataFusionError::Internal(format!(
            "unexpected multivector type {other}"
        ))),
    }
}

pub(super) fn null_bad_multivectors<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    return_field: &Field,
) -> datafusion_common::Result<ColumnarValue> {
    if !multivectors_have_bad_values(list)? {
        return Ok(ColumnarValue::Array(Arc::new(list.clone())));
    }
    if !return_field.is_nullable() {
        return Err(non_nullable_bad_vector_err(return_field.name()));
    }

    let mut keep = vec![true; list.len()];
    if let Some(parent_nulls) = list.nulls() {
        for (row, slot) in keep.iter_mut().enumerate() {
            if parent_nulls.is_null(row) {
                *slot = false;
            }
        }
    }
    mark_bad_multivector_rows(list, &mut keep)?;

    let new_list = GenericListArray::<O>::try_new(
        list_item_field(list.data_type())?,
        list.offsets().clone(),
        list.values().clone(),
        Some(NullBuffer::from(keep)),
    )?;
    Ok(ColumnarValue::Array(Arc::new(new_list)))
}

pub(super) fn fill_bad_multivectors<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    fill_value: f64,
    original: &Arc<dyn Array>,
) -> datafusion_common::Result<ColumnarValue> {
    if !multivectors_have_bad_values(list)? {
        return Ok(ColumnarValue::Array(original.clone()));
    }
    let vectors = downcast_fsl(list.values().as_ref())?;
    let dim = checked_vector_dim(
        vectors.len(),
        vectors.value_length(),
        vectors.values().len(),
    )?;
    let filled_vectors = fill_fsl(vectors, dim, fill_value, true)?;
    let new_list = GenericListArray::<O>::try_new(
        list_item_field(list.data_type())?,
        list.offsets().clone(),
        Arc::new(filled_vectors),
        list.nulls().cloned(),
    )?;
    Ok(ColumnarValue::Array(Arc::new(new_list)))
}
