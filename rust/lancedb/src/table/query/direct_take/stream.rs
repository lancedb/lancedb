// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use arrow_array::{RecordBatch, UInt32Array};
use datafusion_common::DataFusionError;
use datafusion_execution::SendableRecordBatchStream;
use datafusion_physical_plan::metrics::BaselineMetrics;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use futures::{Stream, TryStreamExt};
use lance::dataset::ProjectionRequest;
use std::sync::Arc;

use super::DirectProjection;
use super::gather::{
    dedup_with_positions, fetch_distinct_row_ids_with_positions, fetch_physical_offsets,
};

pub fn output_stream(
    schema: arrow_schema::SchemaRef,
    stream: impl Stream<Item = Result<RecordBatch, DataFusionError>> + Send + 'static,
) -> SendableRecordBatchStream {
    // Lance can reorder unsorted takes through a StructArray, which cannot
    // represent top-level metadata. Keep each batch consistent with the plan.
    let expected = schema.clone();
    let batches = stream.map_ok(move |mut batch| {
        if batch.schema_ref().metadata() != expected.metadata() {
            batch.schema_metadata_mut().clone_from(expected.metadata());
        }
        batch
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, batches))
}

pub(super) fn execute_unique_chunks(
    dataset: Arc<lance::Dataset>,
    keys: Vec<u64>,
    is_offsets: bool,
    projection: Arc<DirectProjection>,
    chunk_size: usize,
    baseline_metrics: BaselineMetrics,
) -> SendableRecordBatchStream {
    let schema = projection.output_schema.clone();
    struct State {
        dataset: Arc<lance::Dataset>,
        keys: Vec<u64>,
        is_offsets: bool,
        projection: Arc<DirectProjection>,
        offset: usize,
        chunk_size: usize,
        emitted_any: bool,
        done: bool,
        baseline_metrics: BaselineMetrics,
    }
    let state = State {
        dataset,
        keys,
        is_offsets,
        projection,
        offset: 0,
        chunk_size,
        emitted_any: false,
        done: false,
        baseline_metrics,
    };
    let stream = futures::stream::try_unfold(state, |mut state| async move {
        if state.done {
            return Ok(None);
        }
        loop {
            if state.offset >= state.keys.len() {
                state.done = true;
                if !state.emitted_any {
                    state.emitted_any = true;
                    return Ok(Some((
                        RecordBatch::new_empty(state.projection.output_schema.clone()),
                        state,
                    )));
                }
                return Ok(None);
            }
            let end = (state.offset + state.chunk_size).min(state.keys.len());
            let chunk = &state.keys[state.offset..end];
            state.offset = end;
            let batch = {
                let _timer = state.baseline_metrics.elapsed_compute().timer();
                if state.is_offsets {
                    fetch_physical_offsets(&state.dataset, chunk, &state.projection).await?
                } else {
                    state
                        .dataset
                        .take_rows(
                            chunk,
                            ProjectionRequest::Schema(state.projection.physical_schema.clone()),
                        )
                        .await
                        .map_err(|err| DataFusionError::External(Box::new(err)))?
                }
            };
            if batch.num_rows() > 0 {
                state.baseline_metrics.record_output(batch.num_rows());
                state.emitted_any = true;
                return Ok(Some((batch, state)));
            }
        }
    });
    output_stream(schema, stream)
}

pub(super) fn execute_unordered_rle(
    dataset: Arc<lance::Dataset>,
    rle: Vec<(u64, usize)>,
    projection: Arc<DirectProjection>,
    chunk_size: usize,
    baseline_metrics: BaselineMetrics,
) -> SendableRecordBatchStream {
    let schema = projection.output_schema.clone();
    struct State {
        dataset: Arc<lance::Dataset>,
        rle: Vec<(u64, usize)>,
        projection: Arc<DirectProjection>,
        rle_idx: usize,
        active_repeat: Option<(RecordBatch, usize)>,
        chunk_size: usize,
        emitted_any: bool,
        done: bool,
        baseline_metrics: BaselineMetrics,
    }
    let state = State {
        dataset,
        rle,
        projection,
        rle_idx: 0,
        active_repeat: None,
        chunk_size,
        emitted_any: false,
        done: false,
        baseline_metrics,
    };
    let stream = futures::stream::try_unfold(state, |mut state| async move {
        if state.done {
            return Ok(None);
        }
        loop {
            if let Some((row_batch, remaining)) = state.active_repeat.take() {
                let take_n = remaining.min(state.chunk_size);
                if remaining > take_n {
                    state.active_repeat = Some((row_batch.clone(), remaining - take_n));
                }
                let batch = {
                    let _timer = state.baseline_metrics.elapsed_compute().timer();
                    let indices = UInt32Array::from(vec![0u32; take_n]);
                    arrow_select::take::take_record_batch(&row_batch, &indices)
                        .map_err(|err| DataFusionError::ArrowError(Box::new(err), None))?
                };
                state.baseline_metrics.record_output(batch.num_rows());
                state.emitted_any = true;
                return Ok(Some((batch, state)));
            }
            if state.rle_idx >= state.rle.len() {
                state.done = true;
                if !state.emitted_any {
                    state.emitted_any = true;
                    return Ok(Some((
                        RecordBatch::new_empty(state.projection.output_schema.clone()),
                        state,
                    )));
                }
                return Ok(None);
            }
            let (first_offset, first_count) = state.rle[state.rle_idx];
            if first_count > state.chunk_size {
                state.rle_idx += 1;
                let batch = {
                    let _timer = state.baseline_metrics.elapsed_compute().timer();
                    let row_batch =
                        fetch_physical_offsets(&state.dataset, &[first_offset], &state.projection)
                            .await?;
                    state.active_repeat = Some((row_batch.clone(), first_count - state.chunk_size));
                    let indices = UInt32Array::from(vec![0u32; state.chunk_size]);
                    arrow_select::take::take_record_batch(&row_batch, &indices)
                        .map_err(|err| DataFusionError::ArrowError(Box::new(err), None))?
                };
                state.baseline_metrics.record_output(batch.num_rows());
                state.emitted_any = true;
                return Ok(Some((batch, state)));
            }
            let mut window_offsets = Vec::new();
            let mut window_positions = Vec::new();
            let mut window_rows = 0usize;
            while state.rle_idx < state.rle.len() {
                let (offset, count) = state.rle[state.rle_idx];
                if count > state.chunk_size {
                    break;
                }
                if window_rows > 0 && window_rows + count > state.chunk_size {
                    break;
                }
                let local_idx = window_offsets.len() as u32;
                window_offsets.push(offset);
                window_positions.extend(std::iter::repeat_n(local_idx, count));
                window_rows += count;
                state.rle_idx += 1;
            }
            let batch = {
                let _timer = state.baseline_metrics.elapsed_compute().timer();
                let fetched =
                    fetch_physical_offsets(&state.dataset, &window_offsets, &state.projection)
                        .await?;
                if window_positions.len() == window_offsets.len() {
                    fetched
                } else {
                    let indices = UInt32Array::from(window_positions);
                    arrow_select::take::take_record_batch(&fetched, &indices)
                        .map_err(|err| DataFusionError::ArrowError(Box::new(err), None))?
                }
            };
            if batch.num_rows() > 0 {
                state.baseline_metrics.record_output(batch.num_rows());
                state.emitted_any = true;
                return Ok(Some((batch, state)));
            }
        }
    });
    output_stream(schema, stream)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_dedup_once(
    dataset: Arc<lance::Dataset>,
    requested_row_ids: Option<Vec<u64>>,
    unique: Vec<u64>,
    positions: Vec<u32>,
    is_offsets: bool,
    projection: Arc<DirectProjection>,
    chunk_size: usize,
    baseline_metrics: BaselineMetrics,
) -> SendableRecordBatchStream {
    let schema = projection.output_schema.clone();
    struct State {
        dataset: Arc<lance::Dataset>,
        requested_row_ids: Option<Vec<u64>>,
        unique: Vec<u64>,
        positions: Option<Vec<u32>>,
        is_offsets: bool,
        projection: Arc<DirectProjection>,
        cached: Option<(RecordBatch, UInt32Array)>,
        cursor: usize,
        chunk_size: usize,
        emitted_any: bool,
        done: bool,
        baseline_metrics: BaselineMetrics,
    }
    let state = State {
        dataset,
        requested_row_ids,
        unique,
        positions: Some(positions),
        is_offsets,
        projection,
        cached: None,
        cursor: 0,
        chunk_size,
        emitted_any: false,
        done: false,
        baseline_metrics,
    };
    let stream = futures::stream::try_unfold(state, |mut state| async move {
        if state.done {
            return Ok(None);
        }
        if state.cached.is_none() {
            let precomputed = state.positions.take().unwrap_or_default();
            let (distinct, surviving_positions) = {
                let _timer = state.baseline_metrics.elapsed_compute().timer();
                if state.is_offsets {
                    let batch =
                        fetch_physical_offsets(&state.dataset, &state.unique, &state.projection)
                            .await?;
                    (batch, precomputed)
                } else {
                    let requested = state.requested_row_ids.as_deref().unwrap_or(&[]);
                    fetch_distinct_row_ids_with_positions(
                        &state.dataset,
                        requested,
                        &state.unique,
                        precomputed,
                        &state.projection,
                    )
                    .await?
                }
            };
            state.cached = Some((distinct, UInt32Array::from(surviving_positions)));
        }
        let (distinct, positions) = state.cached.as_ref().unwrap();
        if state.cursor >= positions.len() {
            state.done = true;
            if !state.emitted_any {
                state.emitted_any = true;
                return Ok(Some((
                    RecordBatch::new_empty(state.projection.output_schema.clone()),
                    state,
                )));
            }
            return Ok(None);
        }
        let take_n = state.chunk_size.min(positions.len() - state.cursor);
        let slice = positions.slice(state.cursor, take_n);
        state.cursor += take_n;
        let batch = {
            let _timer = state.baseline_metrics.elapsed_compute().timer();
            arrow_select::take::take_record_batch(distinct, &slice)
                .map_err(|err| DataFusionError::ArrowError(Box::new(err), None))?
        };
        state.baseline_metrics.record_output(batch.num_rows());
        state.emitted_any = true;
        Ok(Some((batch, state)))
    });
    output_stream(schema, stream)
}

pub(super) fn execute_chunked_dedup(
    dataset: Arc<lance::Dataset>,
    keys: Vec<u64>,
    is_offsets: bool,
    projection: Arc<DirectProjection>,
    chunk_size: usize,
    baseline_metrics: BaselineMetrics,
) -> SendableRecordBatchStream {
    let schema = projection.output_schema.clone();
    struct State {
        dataset: Arc<lance::Dataset>,
        keys: Vec<u64>,
        is_offsets: bool,
        projection: Arc<DirectProjection>,
        offset: usize,
        chunk_size: usize,
        emitted_any: bool,
        done: bool,
        baseline_metrics: BaselineMetrics,
    }
    let state = State {
        dataset,
        keys,
        is_offsets,
        projection,
        offset: 0,
        chunk_size,
        emitted_any: false,
        done: false,
        baseline_metrics,
    };
    let stream = futures::stream::try_unfold(state, |mut state| async move {
        if state.done {
            return Ok(None);
        }
        loop {
            if state.offset >= state.keys.len() {
                state.done = true;
                if !state.emitted_any {
                    state.emitted_any = true;
                    return Ok(Some((
                        RecordBatch::new_empty(state.projection.output_schema.clone()),
                        state,
                    )));
                }
                return Ok(None);
            }
            let end = (state.offset + state.chunk_size).min(state.keys.len());
            let chunk = &state.keys[state.offset..end];
            state.offset = end;

            let (chunk_unique, chunk_positions) = dedup_with_positions(chunk);
            let batch = {
                let _timer = state.baseline_metrics.elapsed_compute().timer();
                if chunk_unique.len() == chunk.len() {
                    if state.is_offsets {
                        fetch_physical_offsets(&state.dataset, chunk, &state.projection).await?
                    } else {
                        state
                            .dataset
                            .take_rows(
                                chunk,
                                ProjectionRequest::Schema(state.projection.physical_schema.clone()),
                            )
                            .await
                            .map_err(|err| DataFusionError::External(Box::new(err)))?
                    }
                } else {
                    let (distinct, surviving_positions) = if state.is_offsets {
                        let batch = fetch_physical_offsets(
                            &state.dataset,
                            &chunk_unique,
                            &state.projection,
                        )
                        .await?;
                        (batch, chunk_positions)
                    } else {
                        fetch_distinct_row_ids_with_positions(
                            &state.dataset,
                            chunk,
                            &chunk_unique,
                            chunk_positions,
                            &state.projection,
                        )
                        .await?
                    };
                    if surviving_positions.is_empty() {
                        RecordBatch::new_empty(state.projection.output_schema.clone())
                    } else {
                        let indices = UInt32Array::from(surviving_positions);
                        arrow_select::take::take_record_batch(&distinct, &indices)
                            .map_err(|err| DataFusionError::ArrowError(Box::new(err), None))?
                    }
                }
            };
            if batch.num_rows() > 0 {
                state.baseline_metrics.record_output(batch.num_rows());
                state.emitted_any = true;
                return Ok(Some((batch, state)));
            }
        }
    });
    output_stream(schema, stream)
}
