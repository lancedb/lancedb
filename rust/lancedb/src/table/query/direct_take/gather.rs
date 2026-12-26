// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{RecordBatch, UInt64Array};
use datafusion_common::{DataFusionError, Result as DataFusionResult};
use lance::dataset::ProjectionRequest;
use lance_arrow::RecordBatchExt;
use lance_core::datatypes::{Field as LanceField, Schema as LanceSchema};
use lance_core::{ROW_ID, ROW_ID_FIELD};
use std::collections::HashMap;
use std::sync::Arc;

use super::DirectProjection;

pub(super) fn dedup_with_positions(keys: &[u64]) -> (Vec<u64>, Vec<u32>) {
    let mut seen = HashMap::with_capacity(keys.len());
    let mut unique = Vec::with_capacity(keys.len());
    let mut positions = Vec::with_capacity(keys.len());
    for &key in keys {
        let pos = match seen.get(&key) {
            Some(&existing) => existing,
            None => {
                let next = unique.len() as u32;
                unique.push(key);
                seen.insert(key, next);
                next
            }
        };
        positions.push(pos);
    }
    (unique, positions)
}

pub(super) fn run_length_encode_sorted(mut offsets: Vec<u64>) -> Vec<(u64, usize)> {
    offsets.sort_unstable();
    let mut runs: Vec<(u64, usize)> = Vec::new();
    for offset in offsets {
        if let Some((last, count)) = runs.last_mut()
            && *last == offset
        {
            *count += 1;
        } else {
            runs.push((offset, 1));
        }
    }
    runs
}

pub fn splice_row_offset(
    batch: Option<RecordBatch>,
    offsets: &[u64],
    projection: &DirectProjection,
) -> DataFusionResult<RecordBatch> {
    let Some(insert_at) = projection.row_offset_index else {
        return Ok(batch.expect("physical batch present when _rowoffset is not selected"));
    };
    let offset_col = Arc::new(UInt64Array::from(offsets.to_vec())) as arrow_array::ArrayRef;
    let Some(batch) = batch else {
        return RecordBatch::try_new(projection.output_schema.clone(), vec![offset_col])
            .map_err(|err| DataFusionError::ArrowError(Box::new(err), None));
    };
    let mut columns = batch.columns().to_vec();
    columns.insert(insert_at, offset_col);
    RecordBatch::try_new(projection.output_schema.clone(), columns)
        .map_err(|err| DataFusionError::ArrowError(Box::new(err), None))
}

pub(super) async fn fetch_physical_offsets(
    dataset: &lance::Dataset,
    offsets: &[u64],
    projection: &DirectProjection,
) -> DataFusionResult<RecordBatch> {
    if projection.physical_schema.fields.is_empty() {
        return splice_row_offset(None, offsets, projection);
    }
    let batch = dataset
        .take(
            offsets,
            ProjectionRequest::Schema(projection.physical_schema.clone()),
        )
        .await
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    splice_row_offset(Some(batch), offsets, projection)
}

pub(super) async fn fetch_distinct_row_ids_with_positions(
    dataset: &lance::Dataset,
    requested: &[u64],
    unique: &[u64],
    precomputed_positions: Vec<u32>,
    projection: &DirectProjection,
) -> DataFusionResult<(RecordBatch, Vec<u32>)> {
    let (fetch_schema, drop_internal_row_id) = if projection.has_row_id {
        (projection.physical_schema.clone(), false)
    } else {
        let mut fields = projection.physical_schema.fields.clone();
        fields.push(
            LanceField::try_from(ROW_ID_FIELD.clone())
                .map_err(|err| DataFusionError::External(Box::new(err)))?,
        );
        (
            Arc::new(LanceSchema {
                fields,
                metadata: projection.physical_schema.metadata.clone(),
            }),
            true,
        )
    };

    let batch = dataset
        .take_rows(unique, ProjectionRequest::Schema(fetch_schema))
        .await
        .map_err(|err| DataFusionError::External(Box::new(err)))?;

    let positions = if batch.num_rows() == unique.len() {
        precomputed_positions
    } else {
        let row_id_col = batch
            .column_by_name(ROW_ID)
            .ok_or_else(|| DataFusionError::Internal("missing _rowid in take_rows result".into()))?
            .as_primitive::<UInt64Type>()
            .values();
        let index_by_id: HashMap<u64, u32> = row_id_col
            .iter()
            .copied()
            .enumerate()
            .map(|(idx, id)| (id, idx as u32))
            .collect();
        requested
            .iter()
            .filter_map(|id| index_by_id.get(id).copied())
            .collect()
    };

    let batch = if drop_internal_row_id {
        batch
            .drop_column(ROW_ID)
            .map_err(|err| DataFusionError::ArrowError(Box::new(err), None))?
    } else {
        batch
    };
    Ok((batch, positions))
}
