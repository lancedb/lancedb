// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Reads of contiguous row-offset ranges.
//!
//! Internal to LanceDB for now: the permutation reader and the Python
//! `StreamingDataset` are the only callers.

use std::collections::HashSet;
use std::ops::Range;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use arrow::compute::concat_batches;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{Array, ArrayRef, OffsetSizeTrait, RecordBatch};
use arrow_schema::{ArrowError, DataType};
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use futures::{FutureExt, StreamExt, TryStreamExt, stream};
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
pub mod tests;

/// Most rows one offset take asks for. Bounds the request, which lists every
/// offset, and the rows buffered to restore their order.
///
/// Also bounds the takes of an Embedded table that read text, binary or list
/// columns. Each take returns one batch, whose 32-bit offsets address 2 GiB per
/// column, so values averaging up to 512 KiB always fit.
pub const MAX_ROWS_PER_TAKE: u64 = 4096;

/// Offset takes in flight at once.
pub const CONCURRENT_TAKES: usize = 4;

/// An Embedded table reads a range of at least this many rows in a take of its own.
///
/// Shorter ranges share takes, which merges their requests. On object storage that
/// is faster than one take per range, while long ranges are faster on their own.
pub const LONG_RANGE_ROWS: u64 = 1024;

/// Rows of short ranges after which an Embedded table starts another take.
pub const MAX_SHARED_TAKE_ROWS: u64 = 16 * 1024;

/// Takes an Embedded table has in flight at once.
pub const CONCURRENT_EMBEDDED_TAKES: usize = 64;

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
pub struct Piece {
    range: usize,
    offsets: Range<u64>,
}

pub fn missing_rows(position: usize, range: &Range<u64>, reason: String) -> Error {
    Error::InvalidInput {
        message: format!(
            "range {position} (offsets {}..{}) names rows that do not exist: {reason}",
            range.start, range.end
        ),
    }
}

pub fn whole_pieces(ranges: &[Range<u64>]) -> Vec<Piece> {
    let piece = |(range, offsets): (usize, &Range<u64>)| Piece {
        range,
        offsets: offsets.clone(),
    };
    ranges.iter().enumerate().map(piece).collect()
}

pub fn count_rows(pieces: &[Piece]) -> u64 {
    pieces
        .iter()
        .map(|piece| piece.offsets.end - piece.offsets.start)
        .sum()
}

/// Pack pieces, in order, into takes of at most `max_rows` offsets.
pub fn split_into_takes(pieces: &[Piece], max_rows: u64) -> Vec<Vec<Piece>> {
    let mut takes = Vec::new();
    let mut take = Vec::new();
    let mut room = max_rows;
    for Piece { range, offsets } in pieces {
        let range = *range;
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

/// Group ranges, in order, into the takes an Embedded table runs, each of at most
/// `max_rows` rows if given.
pub fn group_ranges(ranges: &[Range<u64>], max_rows: Option<u64>) -> Vec<Vec<Piece>> {
    let mut pieces = whole_pieces(ranges);
    if let Some(max_rows) = max_rows {
        let split = |piece: &Piece| split_into_takes(std::slice::from_ref(piece), max_rows);
        pieces = pieces.iter().flat_map(split).flatten().collect();
    }
    let max_shared = max_rows.unwrap_or(MAX_SHARED_TAKE_ROWS);
    let mut takes: Vec<Vec<Piece>> = Vec::new();
    // Rows in the last take, if a short range may still join it.
    let mut shared = None;
    for piece in pieces {
        let rows = piece.offsets.end.saturating_sub(piece.offsets.start);
        if rows == 0 {
            continue;
        }
        let short = rows < LONG_RANGE_ROWS;
        match (shared, takes.last_mut()) {
            (Some(used), Some(take)) if short && used + rows <= max_shared => {
                take.push(piece);
                shared = Some(used + rows);
            }
            _ => {
                takes.push(vec![piece]);
                shared = short.then_some(rows);
            }
        }
    }
    takes
}

/// Whether a batch of this type addresses its values with 32-bit offsets.
pub fn has_offsets(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8 | DataType::Binary | DataType::List(_) | DataType::Map(_, _) => true,
        DataType::FixedSizeList(item, _) | DataType::LargeList(item) => {
            has_offsets(item.data_type())
        }
        DataType::Struct(fields) => fields.iter().any(|field| has_offsets(field.data_type())),
        _ => false,
    }
}

/// Fail if these arrays, all of one type, need more than 32-bit offsets once
/// concatenated.
///
/// Arrow's `concat` panics instead of returning an error for lists, maps and
/// dictionaries.
pub fn check_offsets(arrays: &[&dyn Array]) -> std::result::Result<(), ArrowError> {
    fn fits(lengths: impl Iterator<Item = usize>) -> std::result::Result<(), ArrowError> {
        let total = lengths.sum::<usize>();
        if total > i32::MAX as usize {
            return Err(ArrowError::OffsetOverflowError(total));
        }
        Ok(())
    }
    fn span<O: OffsetSizeTrait>(offsets: &[O]) -> Range<usize> {
        offsets[0].as_usize()..offsets[offsets.len() - 1].as_usize()
    }
    fn list_values<O: OffsetSizeTrait>(array: &dyn Array) -> ArrayRef {
        let list = array.as_list::<O>();
        let span = span(list.offsets());
        list.values().slice(span.start, span.len())
    }

    let Some(first) = arrays.first() else {
        return Ok(());
    };
    let arrays_iter = arrays.iter().copied();
    let children: Vec<Vec<ArrayRef>> = match first.data_type() {
        DataType::Utf8 => {
            return fits(arrays_iter.map(|a| span(a.as_string::<i32>().offsets()).len()));
        }
        DataType::Binary => {
            return fits(arrays_iter.map(|a| span(a.as_binary::<i32>().offsets()).len()));
        }
        DataType::List(_) => {
            let values = arrays_iter.map(list_values::<i32>).collect::<Vec<_>>();
            fits(values.iter().map(|values| values.len()))?;
            vec![values]
        }
        DataType::Map(_, _) => {
            let entries = arrays_iter
                .map(|array| {
                    let map = array.as_map();
                    let span = span(map.offsets());
                    Arc::new(map.entries().slice(span.start, span.len())) as ArrayRef
                })
                .collect::<Vec<_>>();
            fits(entries.iter().map(|entries| entries.len()))?;
            vec![entries]
        }
        DataType::LargeList(_) => vec![arrays_iter.map(list_values::<i64>).collect()],
        DataType::FixedSizeList(_, _) => vec![
            arrays_iter
                .map(|array| array.as_fixed_size_list().values().clone())
                .collect(),
        ],
        DataType::Struct(fields) => (0..fields.len())
            .map(|index| {
                let column = |array: &dyn Array| array.as_struct().column(index).clone();
                arrays_iter.clone().map(column).collect()
            })
            .collect(),
        DataType::Dictionary(_, _) => {
            let values = arrays_iter
                .map(|array| array.as_any_dictionary().values().clone())
                .collect::<Vec<_>>();
            // Concatenating arrays that share a dictionary keeps it as it is.
            let shared = values[0].to_data();
            if values.iter().all(|v| v.to_data().ptr_eq(&shared)) {
                return Ok(());
            }
            vec![values]
        }
        _ => return Ok(()),
    };
    children.iter().try_for_each(|child| {
        let child = child.iter().map(|array| array.as_ref()).collect::<Vec<_>>();
        check_offsets(&child)
    })
}

/// Whether a take may have failed because its values need more than 32-bit offsets.
///
/// Arrow and Lance report some overflows by panicking, so a panic counts too.
pub fn may_be_too_large(error: &Error) -> bool {
    // Lance keeps only the message of an Arrow error, or of a panic in its tasks.
    let message = error.to_string();
    [
        "Offset overflow error",
        "more than i32::MAX",
        "more than 2GiB of string/binary data",
        "panicked",
    ]
    .iter()
    .any(|sign| message.contains(sign))
}

/// Run a take, turning a panic into an error with the panic's message.
async fn catch_panic(read: impl Future<Output = Result<RecordBatch>>) -> Result<RecordBatch> {
    let result = AssertUnwindSafe(read).catch_unwind().await;
    result.unwrap_or_else(|panic| {
        let message = panic
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
            .unwrap_or("unknown error");
        Err(Error::Runtime {
            message: format!("a read of row ranges panicked: {message}"),
        })
    })
}

/// Run a take, in halves if its values may not fit in one batch.
///
/// How large values are is only known after reading them, so a take that was too
/// large is read again.
async fn read_in_parts<F>(
    take: Vec<Piece>,
    read: impl Fn(Vec<Piece>) -> F,
) -> Result<Vec<RecordBatch>>
where
    F: Future<Output = Result<RecordBatch>>,
{
    let mut pending = vec![take];
    let mut batches = Vec::with_capacity(1);
    while let Some(take) = pending.pop() {
        let rows = count_rows(&take);
        match catch_panic(read(take.clone())).await {
            Err(error) if rows > 1 && may_be_too_large(&error) => {
                pending.extend(split_into_takes(&take, rows.div_ceil(2)).into_iter().rev());
            }
            batch => batches.push(batch?),
        }
    }
    Ok(batches)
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
    collect_batch(stream.into()).await
}

/// Collect the stream into one batch, checking offset widths before concatenating.
pub(crate) async fn collect_batch(stream: SendableRecordBatchStream) -> Result<RecordBatch> {
    let schema = stream.schema();
    let batches = stream.try_collect::<Vec<_>>().await?;
    Ok(match batches.as_slice() {
        [batch] => batch.clone(),
        _ => {
            for index in 0..schema.fields().len() {
                let parts = batches.iter().map(|batch| batch.column(index).as_ref());
                check_offsets(&parts.collect::<Vec<_>>())?;
            }
            concat_batches(&schema, &batches)?
        }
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
                    count_rows(pieces)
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
    let takes = split_into_takes(&whole_pieces(&request.ranges), max_rows);
    if let [take] = takes.as_slice() {
        match catch_panic(read_take(table, &request, take)).await {
            // Reading it in parts needs a pinned version too.
            Err(error) if may_be_too_large(&error) => {}
            batch => {
                let batch = batch?;
                let schema = batch.schema();
                let stream = stream::once(std::future::ready(Ok(batch)));
                return Ok(Box::pin(SimpleRecordBatchStream::new(stream, schema)));
            }
        }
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
            async move {
                let read = |take: Vec<Piece>| {
                    let (snapshot, request) = (&snapshot, &request);
                    async move { read_take(snapshot.as_ref(), request, &take).await }
                };
                read_in_parts(take, read).await
            }
        })
        .buffered(CONCURRENT_TAKES)
        .map_ok(|batches| stream::iter(batches.into_iter().map(Ok)))
        .try_flatten()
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
    let max_rows = schema
        .fields()
        .iter()
        .any(|field| has_offsets(field.data_type()))
        .then_some(MAX_ROWS_PER_TAKE);
    let batches = stream::iter(group_ranges(&request.ranges, max_rows))
        .map(move |take| {
            let dataset = dataset.clone();
            let physical_schema = physical_schema.clone();
            let read = move |take: Vec<Piece>| {
                let dataset = dataset.clone();
                let projection = ProjectionRequest::Schema(physical_schema.clone());
                async move {
                    let offsets = take.into_iter().flat_map(|piece| piece.offsets);
                    let offsets = offsets.collect::<Vec<_>>();
                    Ok(dataset.take(&offsets, projection).await?)
                }
            };
            // Its own task, so takes decode in parallel.
            let take = lance_core::utils::tokio::spawn(read_in_parts(take, read));
            async move {
                take.await.map_err(|error| Error::Runtime {
                    message: format!("a read of row ranges stopped early: {error}"),
                })?
            }
        })
        .buffered(CONCURRENT_EMBEDDED_TAKES)
        .map_ok(|batches| stream::iter(batches.into_iter().map(Ok::<_, Error>)))
        .try_flatten()
        .map(move |batch| {
            let mut batch = batch?;
            // Takes can drop table metadata from the batches they return.
            batch.schema_metadata_mut().clone_from(&metadata);
            Ok(batch)
        });
    Ok(Box::pin(SimpleRecordBatchStream::new(batches, schema)))
}
