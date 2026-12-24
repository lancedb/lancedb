// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Reads of contiguous row-offset ranges.
//!
//! Internal to LanceDB for now: the permutation reader and the Python
//! `StreamingDataset` are the only callers.

use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;

use arrow::compute::concat_batches;
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use futures::{StreamExt, TryStreamExt, stream};
use lance::dataset::ProjectionRequest;
use lance::dataset::mem_wal::DatasetMemWalExt;
use lance::dataset::scanner::DatasetRecordBatchStream;
use lance_core::ROW_OFFSET;
use lance_datafusion::exec::execute_plan;

use super::query::direct_take::{DirectProjectionOptions, build_direct_projection};
use super::{BaseTable, NativeTable};
use crate::Table;
use crate::arrow::{SendableRecordBatchStream, SimpleRecordBatchStream};
use crate::connection::NamespaceClientPushdownOperation;
use crate::error::{Error, Result};
use crate::query::{
    ExecutableQuery, QueryBase, QueryExecutionOptions, Select, TakeQuery, create_take_plan,
};

#[cfg(test)]
mod tests;

/// Most rows one offset take asks for. Bounds the request, which lists every
/// offset, and the rows buffered to restore their order.
const MAX_ROWS_PER_TAKE: u64 = 4096;

/// Offset takes in flight at once.
const CONCURRENT_TAKES: usize = 4;

/// An Embedded table reads a range of at least this many rows in a take of its own.
///
/// Shorter ranges share takes, which merges their requests. On object storage that
/// is faster than one take per range, while long ranges are faster on their own.
const LONG_RANGE_ROWS: u64 = 1024;

/// Rows of short ranges after which an Embedded table starts another take.
const MAX_SHARED_TAKE_ROWS: u64 = 16 * 1024;

/// Takes an Embedded table has in flight at once.
const CONCURRENT_EMBEDDED_TAKES: usize = 64;

/// Contiguous ranges of row offsets to read from one version of a table.
///
/// Offsets count the live rows of that version, as in [`Table::take_offsets`].
/// Rows come back range by range in the order given, ascending within each
/// range. Ranges may repeat or overlap, and an empty range returns nothing. A
/// range that names a row that does not exist is an error.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct TakeRangesRequest {
    pub ranges: Vec<Range<u64>>,
    pub select: Select,
    /// Same meaning as [`crate::query::QueryRequest::use_rte`].
    pub use_rte: Option<bool>,
}

/// Part of a requested range, with the range's position in the request.
#[derive(Debug, Clone)]
struct Piece {
    range: usize,
    offsets: Range<u64>,
}

fn missing_rows(position: usize, range: &Range<u64>, reason: String) -> Error {
    Error::InvalidInput {
        message: format!(
            "range {position} (offsets {}..{}) names rows that do not exist: {reason}",
            range.start, range.end
        ),
    }
}

/// Pack ranges, in order, into takes of at most `max_rows` offsets.
fn split_into_takes(ranges: &[Range<u64>], max_rows: u64) -> Vec<Vec<Piece>> {
    let mut takes = Vec::new();
    let mut take = Vec::new();
    let mut room = max_rows;
    for (range, offsets) in ranges.iter().enumerate() {
        let mut start = offsets.start;
        while start < offsets.end {
            let end = offsets.end.min(start.saturating_add(room));
            take.push(Piece {
                range,
                offsets: start..end,
            });
            room -= end - start;
            start = end;
            if room == 0 {
                takes.push(std::mem::take(&mut take));
                room = max_rows;
            }
        }
    }
    if !take.is_empty() {
        takes.push(take);
    }
    takes
}

/// Group ranges, in order, into the takes an Embedded table runs.
fn group_ranges(ranges: &[Range<u64>]) -> Vec<Vec<Range<u64>>> {
    let mut takes: Vec<Vec<Range<u64>>> = Vec::new();
    // Rows in the last take, if a short range may still join it.
    let mut shared = None;
    for range in ranges.iter().filter(|range| !range.is_empty()) {
        let rows = range.end - range.start;
        let short = rows < LONG_RANGE_ROWS;
        match (shared, takes.last_mut()) {
            (Some(used), Some(take)) if short && used + rows <= MAX_SHARED_TAKE_ROWS => {
                take.push(range.clone());
                shared = Some(used + rows);
            }
            _ => {
                takes.push(vec![range.clone()]);
                shared = short.then_some(rows);
            }
        }
    }
    takes
}

async fn take_offsets(
    table: &dyn BaseTable,
    offsets: Vec<u64>,
    select: Select,
    use_rte: Option<bool>,
) -> Result<RecordBatch> {
    let mut request = TakeQuery::offsets_request(offsets);
    request.select = select;
    request.use_rte = use_rte;
    let options = QueryExecutionOptions {
        max_batch_length: 0,
        ..Default::default()
    };
    let plan = create_take_plan(table, &request, options, true).await?;
    // Plans return JSON columns as stored. This stream turns them into text.
    let stream = DatasetRecordBatchStream::new(execute_plan(plan, Default::default())?);
    let stream = SendableRecordBatchStream::from(stream);
    let schema = stream.schema();
    let batches = stream.try_collect::<Vec<_>>().await?;
    Ok(match batches.len() {
        1 => batches.into_iter().next().unwrap(),
        _ => concat_batches(&schema, &batches)?,
    })
}

async fn read_take(
    table: &dyn BaseTable,
    request: &TakeRangesRequest,
    pieces: &[Piece],
) -> Result<RecordBatch> {
    let offsets = pieces
        .iter()
        .flat_map(|piece| piece.offsets.clone())
        .collect::<Vec<_>>();
    let batch = take_offsets(
        table,
        offsets.clone(),
        request.select.clone(),
        request.use_rte,
    )
    .await?;
    if batch.num_rows() != offsets.len() {
        // A take leaves missing rows out without saying which. Ask again for
        // just the offsets so the error can name the range.
        let found = take_offsets(
            table,
            offsets,
            Select::columns(&[ROW_OFFSET]),
            request.use_rte,
        )
        .await?;
        let found = found
            .column(0)
            .as_primitive::<UInt64Type>()
            .values()
            .iter()
            .copied()
            .collect::<HashSet<_>>();
        let missing = pieces.iter().find_map(|piece| {
            let offset = piece.offsets.clone().find(|o| !found.contains(o))?;
            Some((piece.range, offset))
        });
        return Err(match missing {
            Some((range, offset)) => missing_rows(
                range,
                &request.ranges[range],
                format!("the table returned no row at offset {offset}"),
            ),
            None => Error::Runtime {
                message: format!(
                    "a read of row ranges returned {} rows instead of {}",
                    batch.num_rows(),
                    pieces
                        .iter()
                        .map(|p| p.offsets.end - p.offsets.start)
                        .sum::<u64>()
                ),
            },
        });
    }
    Ok(batch)
}

/// Read ranges with ordered offset takes, which every table supports.
///
/// One take sees one version by itself. Anything larger runs on a handle pinned
/// to the version selected now, so a concurrent write cannot shift the offsets
/// between takes.
pub async fn take_ranges_by_offset(
    table: &dyn BaseTable,
    request: TakeRangesRequest,
) -> Result<SendableRecordBatchStream> {
    take_ranges_in_takes_of(table, request, MAX_ROWS_PER_TAKE).await
}

async fn take_ranges_in_takes_of(
    table: &dyn BaseTable,
    request: TakeRangesRequest,
    max_rows: u64,
) -> Result<SendableRecordBatchStream> {
    let takes = split_into_takes(&request.ranges, max_rows);
    if let [take] = takes.as_slice() {
        let batch = read_take(table, &request, take).await?;
        let schema = batch.schema();
        let stream = stream::once(std::future::ready(Ok(batch)));
        return Ok(Box::pin(SimpleRecordBatchStream::new(stream, schema)));
    }

    let snapshot =
        table
            .snapshot_at_current_version()
            .await?
            .ok_or_else(|| Error::NotSupported {
                message: "this table cannot pin a version for a read of row ranges".into(),
            })?;
    if takes.is_empty() {
        // limit(1) because some table types execute the query to get its schema
        let mut query = Table::from(snapshot)
            .query()
            .select(request.select)
            .limit(1);
        if let Some(use_rte) = request.use_rte {
            query = query.use_rte(use_rte);
        }
        let schema = query.output_schema().await?;
        let nothing = RecordBatchStreamAdapter::new(schema, stream::empty());
        return Ok(DatasetRecordBatchStream::new(Box::pin(nothing)).into());
    }

    let request = Arc::new(request);
    let mut batches = stream::iter(takes)
        .map(move |take| {
            let snapshot = snapshot.clone();
            let request = request.clone();
            async move { read_take(snapshot.as_ref(), &request, &take).await }
        })
        .buffered(CONCURRENT_TAKES)
        .boxed();
    // The first batch carries the output schema.
    let first = batches.try_next().await?.ok_or_else(|| Error::Runtime {
        message: "a read of row ranges returned no batches".into(),
    })?;
    let schema = first.schema();
    let stream = stream::once(std::future::ready(Ok(first))).chain(batches);
    Ok(Box::pin(SimpleRecordBatchStream::new(stream, schema)))
}

/// Read ranges of an Embedded table with [`lance::Dataset::take`].
///
/// It reads plain columns of the base table only. Other projections use offset
/// takes, as do tables that answer queries from somewhere else.
pub async fn take_ranges_native(
    table: &NativeTable,
    request: TakeRangesRequest,
) -> Result<SendableRecordBatchStream> {
    let dataset = table.dataset.get().await?;
    let pushdown = table.namespace_client.is_some()
        && table
            .pushdown_operations
            .contains(&NamespaceClientPushdownOperation::QueryTable);
    let reads_wal =
        request.use_rte != Some(false) && dataset.mem_wal_index_details().await?.is_some();
    let projection = if pushdown || reads_wal {
        None
    } else {
        build_direct_projection(
            dataset.schema(),
            &request.select,
            false,
            false,
            DirectProjectionOptions {
                allow_row_offset: false,
                move_row_id_to_end: false,
            },
        )?
    };
    let Some(projection) = projection else {
        return take_ranges_by_offset(table, request).await;
    };

    let num_rows = dataset.count_rows(None).await? as u64;
    for (position, range) in request.ranges.iter().enumerate() {
        if !range.is_empty() && range.end > num_rows {
            let reason = format!("the table has {num_rows} rows");
            return Err(missing_rows(position, range, reason));
        }
    }

    let schema = projection.output_schema;
    let metadata = schema.metadata().clone();
    let physical_schema = projection.physical_schema;
    let batches = stream::iter(group_ranges(&request.ranges))
        .map(move |ranges| {
            let dataset = dataset.clone();
            let projection = ProjectionRequest::Schema(physical_schema.clone());
            // Its own task, so takes decode in parallel.
            let take = lance_core::utils::tokio::spawn(async move {
                let offsets = ranges.into_iter().flatten().collect::<Vec<_>>();
                dataset.take(&offsets, projection).await
            });
            async move {
                let batch = take.await.map_err(|error| Error::Runtime {
                    message: format!("a read of row ranges stopped early: {error}"),
                })??;
                Ok::<_, Error>(batch)
            }
        })
        .buffered(CONCURRENT_EMBEDDED_TAKES)
        .map(move |batch| {
            let mut batch = batch?;
            // Takes can drop table metadata from the batches they return.
            batch.schema_metadata_mut().clone_from(&metadata);
            Ok(batch)
        });
    Ok(Box::pin(SimpleRecordBatchStream::new(batches, schema)))
}
