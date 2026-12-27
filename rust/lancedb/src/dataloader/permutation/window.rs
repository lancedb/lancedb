// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Permutations whose entries are windows of rows.
//!
//! Models trained on time series or robot episodes take a window of consecutive
//! rows as one sample. A window permutation orders and splits those windows. It
//! stores where each one starts and how long they are, never the rows. Reading it
//! returns one row per window, whose columns are lists of the window's values, or
//! the distinct rows of the windows as [`WindowRows`].

use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;

use arrow::compute::concat;
use arrow::row::{OwnedRow, Row, RowConverter, SortField};
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, RecordBatch, RecordBatchOptions, UInt64Array,
    new_empty_array,
};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::{TryStreamExt, stream};
use lance_arrow::ARROW_EXT_NAME_KEY;
use lance_core::{ROW_ID, ROW_OFFSET};
use lance_datafusion::planner::Planner;

use super::sort::sort_by_column_chunked;
use super::split::{SAMPLE_WEIGHT_COLUMN, SPLIT_ID_COLUMN, SplitStrategy};
use super::util::TemporaryDirectory;
use crate::arrow::{SendableRecordBatchStream, SimpleRecordBatchStream};
use crate::query::{ExecutableQuery, Query, QueryBase, Select};
use crate::table::take_ranges::check_offsets;
use crate::{Error, Result, Table};

/// Offset of a window's first row in the base table version the permutation records.
pub const WINDOW_START_COL: &str = "window_start";
/// Schema metadata of a permutation table: the number of rows in every window.
pub const WINDOW_LENGTH_CONFIG_KEY: &str = "window_length";

/// Windows generated per batch while building a permutation.
const WINDOWS_PER_BATCH: u64 = 64 * 1024;

/// Which windows of the base table a permutation contains.
///
/// See [`PermutationBuilder::with_windows`](super::builder::PermutationBuilder::with_windows).
#[derive(Debug, Clone)]
pub struct WindowSpec {
    length: u64,
    stride: u64,
    key: Option<String>,
}

impl WindowSpec {
    /// Windows of `length` rows, starting every `stride` rows.
    ///
    /// Windows overlap when `stride` is less than `length`. Rows left over at
    /// the end, too few to fill a window, are not used.
    ///
    /// With a filter, windows contain only matching rows and never span a gap.
    /// See [`Self::fixed_by_key`] to keep windows inside runs such as episodes.
    pub fn fixed(length: u64, stride: u64) -> Self {
        Self {
            length,
            stride,
            key: None,
        }
    }

    /// Like [`Self::fixed`], but `key` is the column that identifies the run,
    /// such as an episode, a row belongs to.
    ///
    /// Each run of consecutive rows with the same key is cut separately, so no
    /// window crosses from one run into the next.
    pub fn fixed_by_key(length: u64, stride: u64, key: impl Into<String>) -> Self {
        Self {
            length,
            stride,
            key: Some(key.into()),
        }
    }
}

/// The window length of a permutation table, or `None` if its entries are rows.
pub(super) fn window_length(plan: &Schema) -> Result<Option<i32>> {
    if plan.column_with_name(WINDOW_START_COL).is_none() {
        return Ok(None);
    }
    let length = plan.metadata().get(WINDOW_LENGTH_CONFIG_KEY);
    match length.and_then(|length| length.parse().ok()) {
        Some(length) if length > 0 => Ok(Some(length)),
        _ => Err(invalid(format!(
            "Window permutation table does not record a valid {WINDOW_LENGTH_CONFIG_KEY}"
        ))),
    }
}

/// The field with 64-bit offsets for text and binary values.
///
/// One batch holds every row of its windows, which can be more than the 2 GiB
/// that 32-bit offsets can address. Values nested in lists and maps, and extension
/// types, keep their offsets, so [`rows_to_windows`] fails if they need more.
fn wide_field(field: &Field) -> Field {
    // An extension type decides how it is stored.
    if field.metadata().contains_key(ARROW_EXT_NAME_KEY) {
        return field.clone();
    }
    let data_type = match field.data_type() {
        DataType::Utf8 => DataType::LargeUtf8,
        DataType::Binary => DataType::LargeBinary,
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().map(|field| wide_field(field)).collect())
        }
        data_type => data_type.clone(),
    };
    field.clone().with_data_type(data_type)
}

/// The rows that a set of windows reads, each of them once.
///
/// Overlapping windows share rows. This form holds one copy of a shared row, so
/// costly work such as decoding an image can run once per row, not once per window.
/// [`Self::to_windows`] gives the usual batch of one row per window.
///
/// All the columns of `rows` have the same windows. The indices say nothing about how
/// those windows were chosen, so they can repeat or skip rows and be in any order.
///
/// This API is experimental and may change.
#[derive(Debug, Clone)]
pub struct WindowRows {
    /// The distinct rows, in table order. Text and binary values use 64-bit offsets,
    /// as they do in a batch of windows.
    pub rows: RecordBatch,
    /// One list of `UInt64` per window: the positions of its rows in `rows`.
    pub indices: FixedSizeListArray,
}

impl WindowRows {
    /// Build the batch of one row per window that
    /// [`PermutationReader::take_offsets`](super::reader::PermutationReader::take_offsets)
    /// returns for the same windows.
    pub fn to_windows(&self) -> Result<RecordBatch> {
        let num_rows = self.rows.num_rows() as u64;
        let positions = self
            .indices
            .values()
            .as_primitive_opt::<UInt64Type>()
            .filter(|positions| positions.null_count() == 0 && self.indices.null_count() == 0)
            .filter(|positions| positions.values().iter().all(|p| *p < num_rows))
            .ok_or_else(|| {
                invalid(format!(
                    "window indices must be positions among the {num_rows} rows, of type UInt64"
                ))
            })?;
        let parts = contiguous(positions.values())
            .map(|run| {
                let length = (run.end - run.start) as usize;
                self.rows.slice(run.start as usize, length)
            })
            .collect::<Vec<_>>();
        rows_to_windows(
            &self.rows.schema(),
            &parts,
            self.indices.value_length(),
            self.indices.len(),
        )
    }
}

/// The distinct offsets, as ascending ranges, and the position of each given offset
/// among them.
pub(super) fn distinct_offsets(offsets: &[u64]) -> (Vec<Range<u64>>, Vec<u64>) {
    let mut distinct = offsets.to_vec();
    distinct.sort_unstable();
    distinct.dedup();
    let position = |offset: &u64| distinct.partition_point(|other| other < offset) as u64;
    let positions = offsets.iter().map(position).collect();
    (contiguous(&distinct).collect(), positions)
}

/// The schema of a batch of windows, given the schema of their rows.
///
/// Each column becomes a list of `length` values. The list item keeps the
/// column's metadata, which is where extension types are recorded.
pub(super) fn window_schema(rows: &Schema, length: i32) -> SchemaRef {
    let to_list = |field: &Arc<Field>| {
        let item = wide_field(field).with_name(Field::LIST_FIELD_DEFAULT_NAME);
        Field::new_fixed_size_list(field.name(), item, length, false)
    };
    let fields = rows.fields().iter().map(to_list).collect::<Vec<_>>();
    Arc::new(Schema::new_with_metadata(fields, rows.metadata().clone()))
}

/// Join batches of rows into one, with 64-bit offsets where windows have them.
pub(super) fn concat_rows(
    rows: &Schema,
    batches: &[RecordBatch],
    num_windows: usize,
) -> Result<RecordBatch> {
    let fields = rows.fields().iter().map(|field| wide_field(field));
    let schema = Schema::new_with_metadata(fields.collect::<Vec<_>>(), rows.metadata().clone());
    let mut columns = Vec::with_capacity(schema.fields().len());
    for (index, field) in schema.fields().iter().enumerate() {
        let parts = batches
            .iter()
            .map(|batch| arrow_cast::cast(batch.column(index), field.data_type()))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let parts = parts.iter().map(|part| part.as_ref()).collect::<Vec<_>>();
        check_offsets(&parts).map_err(|error| {
            invalid(format!(
                "column '{}' is too large for one batch of {num_windows} windows; \
                 use a smaller batch size: {error}",
                field.name()
            ))
        })?;
        columns.push(if parts.is_empty() {
            new_empty_array(field.data_type())
        } else {
            concat(&parts)?
        });
    }
    let num_rows = batches.iter().map(RecordBatch::num_rows).sum();
    let options = RecordBatchOptions::new().with_row_count(Some(num_rows));
    Ok(RecordBatch::try_new_with_options(
        Arc::new(schema),
        columns,
        &options,
    )?)
}

/// Turn the rows of `num_windows` windows, back to back, into one row per window.
pub(super) fn rows_to_windows(
    rows: &Schema,
    batches: &[RecordBatch],
    length: i32,
    num_windows: usize,
) -> Result<RecordBatch> {
    let schema = window_schema(rows, length);
    let rows = concat_rows(rows, batches, num_windows)?;
    let mut columns = Vec::with_capacity(schema.fields().len());
    for (field, values) in schema.fields().iter().zip(rows.columns()) {
        let DataType::FixedSizeList(item, _) = field.data_type() else {
            unreachable!("window_schema makes every column a fixed-size list");
        };
        let lists = FixedSizeListArray::try_new(item.clone(), length, values.clone(), None)?;
        columns.push(Arc::new(lists) as ArrayRef);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(num_windows));
    Ok(RecordBatch::try_new_with_options(
        schema, columns, &options,
    )?)
}

/// How the permutation builder was asked to scan.
pub(super) struct ScanOptions {
    pub filter: Option<String>,
    pub use_scalar_index: Option<bool>,
    pub temp_dir: TemporaryDirectory,
    pub memory_limit: usize,
}

impl ScanOptions {
    pub fn apply(&self, mut query: Query) -> Query {
        if let Some(filter) = &self.filter {
            query = query.only_if(filter);
        }
        if let Some(use_scalar_index) = self.use_scalar_index {
            query = query.use_scalar_index(use_scalar_index);
        }
        query.use_rte(false)
    }
}

fn invalid(message: String) -> Error {
    Error::InvalidInput { message }
}

/// Fixed-length windows, held as the runs they are cut from.
///
/// While the builder splits and shuffles, a window's start takes the place of a
/// row id in the `_rowid` column.
pub(super) struct FixedWindows {
    pub length: u64,
    stride: u64,
    /// First offset of every run long enough for a window, ascending.
    run_starts: Vec<u64>,
    /// How many windows come before each run.
    windows_before: Vec<u64>,
    pub num_windows: u64,
    /// The key column's name, and its value in each run.
    key: Option<(String, ArrayRef)>,
}

impl FixedWindows {
    pub async fn plan(spec: WindowSpec, base_table: &Table, scan: &ScanOptions) -> Result<Self> {
        let WindowSpec {
            length,
            stride,
            key,
        } = spec;
        if length == 0 || stride == 0 {
            return Err(invalid(
                "window length and stride must be greater than 0".into(),
            ));
        }
        if length > i32::MAX as u64 {
            return Err(invalid(format!(
                "window length must be at most {}, got {length}",
                i32::MAX
            )));
        }
        let mut runs = Runs::new(length, stride);
        let Some(key) = key else {
            if scan.filter.is_none() {
                let num_rows = base_table.count_base_rows(None, None).await? as u64;
                runs.push(0..num_rows, None)?;
            } else {
                let mut offsets = scan_offsets(base_table, None, scan).await?;
                while let Some(batch) = offsets.try_next().await? {
                    let offsets = batch[ROW_OFFSET].as_primitive::<UInt64Type>().values();
                    for range in contiguous(offsets) {
                        runs.push(range, None)?;
                    }
                }
            }
            return runs.finish(None);
        };

        let mut rows = scan_offsets(base_table, Some(&key), scan).await?;
        let key_index = 1 - rows.schema().index_of(ROW_OFFSET)?;
        let key_type = rows.schema().field(key_index).data_type().clone();
        let converter = RowConverter::new(vec![SortField::new(key_type)])?;
        while let Some(batch) = rows.try_next().await? {
            let offsets = batch[ROW_OFFSET].as_primitive::<UInt64Type>().values();
            let keys = batch.column(key_index);
            if keys.null_count() > 0 {
                return Err(invalid(format!(
                    "window key column '{key}' contains null values; \
                     filter those rows out or give them a key"
                )));
            }
            let key_rows = converter.convert_columns(std::slice::from_ref(keys))?;
            for same_key in arrow_ord::partition::partition(std::slice::from_ref(keys))?.ranges() {
                let row = same_key.start;
                for range in contiguous(&offsets[same_key]) {
                    if !runs.push(range, Some(key_rows.row(row)))? {
                        return Err(invalid(format!(
                            "rows with {key} = {} are not stored together, so windows would \
                             miss the rows between them; write the table ordered by '{key}'",
                            array_value_to_string(keys, row)?
                        )));
                    }
                }
            }
        }
        runs.finish(Some((key, converter)))
    }

    /// One row per window, with the columns `strategy` needs to split them.
    pub fn stream(self: &Arc<Self>, strategy: &SplitStrategy) -> Result<SendableRecordBatchStream> {
        let key_name = self.key.as_ref().map(|(name, _)| name.as_str());
        // An expression to evaluate for every window, and the column it goes in.
        let mut calculation = None;
        let mut with_key = false;
        match strategy {
            SplitStrategy::Hash { columns, .. } => {
                if let Some(other) = columns.iter().find(|c| Some(c.as_str()) != key_name) {
                    return Err(invalid(format!(
                        "cannot split windows by a hash of '{other}': fixed-length windows can \
                         only be hashed by their key column{}",
                        key_name.map_or(String::new(), |key| format!(" '{key}'"))
                    )));
                }
                with_key = true;
            }
            SplitStrategy::Calculated { calculation: sql }
            | SplitStrategy::Weighted { weight: sql, .. } => {
                let column = match strategy {
                    SplitStrategy::Weighted { .. } => SAMPLE_WEIGHT_COLUMN,
                    _ => SPLIT_ID_COLUMN,
                };
                let schema = self.batch(0..0, WINDOW_START_COL, true)?.schema();
                let planner = Planner::new(schema);
                let expr = planner.optimize_expr(planner.parse_expr(sql)?)?;
                calculation = Some((column, planner.create_physical_expr(&expr)?));
            }
            _ => {}
        }

        let windows = self.clone();
        let make_batch = move |range: Range<u64>| -> Result<RecordBatch> {
            let Some((column, calculation)) = &calculation else {
                return windows.batch(range, ROW_ID, with_key);
            };
            let entries = windows.batch(range, WINDOW_START_COL, true)?;
            let values = calculation
                .evaluate(&entries)?
                .into_array(entries.num_rows())?;
            Ok(RecordBatch::try_from_iter_with_nullable([
                (*column, values, true),
                (ROW_ID, entries[WINDOW_START_COL].clone(), false),
            ])?)
        };
        let schema = make_batch(0..0)?.schema();
        let num_windows = self.num_windows;
        let batches = (0..num_windows)
            .step_by(WINDOWS_PER_BATCH as usize)
            .map(move |first| make_batch(first..num_windows.min(first + WINDOWS_PER_BATCH)));
        Ok(Box::pin(SimpleRecordBatchStream::new(
            stream::iter(batches),
            schema,
        )))
    }

    /// Windows by position, with their starts in a column named `start_name`.
    fn batch(&self, range: Range<u64>, start_name: &str, with_key: bool) -> Result<RecordBatch> {
        let mut run = self.windows_before.partition_point(|n| *n <= range.start) - 1;
        let mut runs = Vec::with_capacity((range.end - range.start) as usize);
        let mut starts = Vec::with_capacity(runs.capacity());
        for window in range {
            while self.windows_before.get(run + 1) == Some(&window) {
                run += 1;
            }
            runs.push(run as u64);
            starts.push(self.run_starts[run] + (window - self.windows_before[run]) * self.stride);
        }
        let starts = Arc::new(UInt64Array::from(starts)) as ArrayRef;
        let mut columns = vec![(start_name, starts)];
        if with_key && let Some((name, keys)) = &self.key {
            let keys = arrow_select::take::take(keys, &UInt64Array::from(runs), None)?;
            columns.push((name, keys));
        }
        Ok(RecordBatch::try_from_iter(columns)?)
    }
}

/// Offsets of the rows windows may contain, ascending, with the key column.
async fn scan_offsets(
    base_table: &Table,
    key: Option<&str>,
    scan: &ScanOptions,
) -> Result<SendableRecordBatchStream> {
    let mut columns = vec![ROW_OFFSET.to_string()];
    columns.extend(key.map(str::to_string));
    let query = scan.apply(base_table.query().select(Select::Columns(columns)));
    if base_table.base_table().scan_order_is_deterministic() {
        return query.scan_in_order(true).execute().await;
    }
    sort_by_column_chunked(
        query.execute().await?,
        ROW_OFFSET,
        scan.temp_dir.clone(),
        scan.memory_limit,
        false,
    )
    .await
}

/// Group ascending offsets into ranges without gaps.
fn contiguous(offsets: &[u64]) -> impl Iterator<Item = Range<u64>> + '_ {
    offsets
        .chunk_by(|a, b| a.checked_add(1) == Some(*b))
        .map(|chunk| chunk[0]..chunk[chunk.len() - 1] + 1)
}

/// Collects the runs windows are cut from, joining ranges split across batches.
struct Runs {
    windows: FixedWindows,
    open: Range<u64>,
    key: Option<OwnedRow>,
    seen: HashSet<OwnedRow>,
    run_keys: Vec<OwnedRow>,
}

impl Runs {
    fn new(length: u64, stride: u64) -> Self {
        Self {
            windows: FixedWindows {
                length,
                stride,
                run_starts: Vec::new(),
                windows_before: Vec::new(),
                num_windows: 0,
                key: None,
            },
            open: 0..0,
            key: None,
            seen: HashSet::new(),
            run_keys: Vec::new(),
        }
    }

    /// Add rows. Returns false if their key already ended in an earlier run.
    fn push(&mut self, rows: Range<u64>, key: Option<Row<'_>>) -> Result<bool> {
        if rows.start < self.open.end {
            return Err(Error::Runtime {
                message: "row offsets were not read in ascending order".into(),
            });
        }
        let same_key = self.key.as_ref().map(|key| key.row()) == key;
        if same_key && rows.start == self.open.end {
            self.open.end = rows.end;
            return Ok(true);
        }
        self.close();
        self.open = rows;
        if !same_key {
            self.key = key.map(|key| key.owned());
            if let Some(key) = &self.key {
                return Ok(self.seen.insert(key.clone()));
            }
        }
        Ok(true)
    }

    fn close(&mut self) {
        let rows = self.open.end - self.open.start;
        let windows = &mut self.windows;
        if rows < windows.length {
            return;
        }
        windows.run_starts.push(self.open.start);
        windows.windows_before.push(windows.num_windows);
        windows.num_windows += (rows - windows.length) / windows.stride + 1;
        self.run_keys.extend(self.key.clone());
    }

    fn finish(mut self, key: Option<(String, RowConverter)>) -> Result<FixedWindows> {
        self.close();
        if self.windows.num_windows == 0 {
            return Err(invalid(format!(
                "no windows: the table has no run of {} consecutive rows to cut one from",
                self.windows.length
            )));
        }
        if let Some((name, converter)) = key {
            let keys = converter.convert_rows(self.run_keys.iter().map(|key| key.row()))?;
            self.windows.key = keys.into_iter().next().map(|keys| (name, keys));
        }
        Ok(self.windows)
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::types::Int32Type;
    use arrow_buffer::OffsetBuffer;
    use rstest::rstest;
    use std::collections::HashMap;

    use arrow_array::{
        BinaryArray, DictionaryArray, FixedSizeBinaryArray, Int32Array, Int64Array, ListArray,
        MapArray, NullArray, StringArray, StructArray,
    };

    use super::super::builder::{PermutationBuilder, ShuffleStrategy};
    use super::super::reader::PermutationReader;
    use super::super::split::SplitSizes;
    use super::*;
    use crate::connect;
    use crate::query::QueryExecutionOptions;

    /// Frames of episodes with the given lengths, in batches that do not line up
    /// with them. `t` is the row offset.
    async fn frames(lengths: &[i32]) -> Table {
        let db = connect("memory://").execute().await.unwrap();
        let episodes = lengths
            .iter()
            .enumerate()
            .flat_map(|(episode, length)| {
                std::iter::repeat_n(format!("ep{episode}"), *length as usize)
            })
            .collect::<Vec<_>>();
        let mut table: Option<Table> = None;
        for (i, chunk) in episodes.chunks(7).enumerate() {
            let first = i as i32 * 7;
            let batch = RecordBatch::try_from_iter([
                (
                    "t",
                    Arc::new(Int32Array::from_iter_values(
                        first..first + chunk.len() as i32,
                    )) as ArrayRef,
                ),
                (
                    "episode",
                    Arc::new(StringArray::from_iter_values(chunk)) as ArrayRef,
                ),
            ])
            .unwrap();
            table = Some(match table {
                None => db.create_table("frames", batch).execute().await.unwrap(),
                Some(table) => {
                    table.add(batch).execute().await.unwrap();
                    table
                }
            });
        }
        table.unwrap()
    }

    /// (start, split) of every entry.
    async fn entries(plan: &Table) -> Vec<(u64, String)> {
        let batches = plan.query().execute().await.unwrap();
        let batches = batches.try_collect::<Vec<_>>().await.unwrap();
        batches
            .iter()
            .flat_map(|batch| {
                let starts = batch[WINDOW_START_COL].as_primitive::<UInt64Type>();
                (0..batch.num_rows()).map(|row| {
                    let split = array_value_to_string(&batch[SPLIT_ID_COLUMN], row);
                    (starts.value(row), split.unwrap())
                })
            })
            .collect()
    }

    async fn starts(builder: PermutationBuilder) -> Vec<u64> {
        let entries = entries(&builder.build().await.unwrap()).await;
        entries.into_iter().map(|entry| entry.0).collect()
    }

    #[tokio::test]
    async fn windows_stay_inside_runs() {
        // Offsets: ep0 0..10, ep1 10..13, ep2 13..21
        let table = frames(&[10, 3, 8]).await;
        let spec = WindowSpec::fixed_by_key(4, 3, "episode");
        let plan = PermutationBuilder::new(table.clone())
            .with_windows(spec)
            .build()
            .await
            .unwrap();
        let expected = [0, 3, 6, 13, 16].map(|start| (start, "0".to_string()));
        assert_eq!(entries(&plan).await, expected);
        assert_eq!(
            window_length(&plan.schema().await.unwrap()).unwrap(),
            Some(4)
        );

        let keyless = PermutationBuilder::new(table).with_windows(WindowSpec::fixed(4, 5));
        assert_eq!(starts(keyless).await, [0, 5, 10, 15]);
    }

    #[tokio::test]
    async fn filtered_windows_do_not_span_gaps() {
        let table = frames(&[12]).await;
        let builder = PermutationBuilder::new(table)
            .with_windows(WindowSpec::fixed(3, 1))
            .with_filter("t NOT IN (4, 10)".into());
        assert_eq!(starts(builder).await, [0, 1, 5, 6, 7]);
    }

    #[tokio::test]
    async fn windows_need_runs_stored_together() {
        let db = connect("memory://").execute().await.unwrap();
        let batch = |episodes: Vec<Option<i64>>| {
            let episodes = Arc::new(Int64Array::from(episodes)) as ArrayRef;
            RecordBatch::try_from_iter([("episode", episodes)]).unwrap()
        };
        let build = async |name: &str, episodes, length| {
            let table = db.create_table(name, batch(episodes)).execute().await;
            PermutationBuilder::new(table.unwrap())
                .with_windows(WindowSpec::fixed_by_key(length, 1, "episode"))
                .build()
                .await
                .map(|_| ())
                .unwrap_err()
                .to_string()
        };
        let scattered = build("a", vec![Some(7), Some(8), Some(7)], 1).await;
        assert!(scattered.contains("episode = 7"), "{scattered}");
        let null = build("b", vec![Some(7), None], 1).await;
        assert!(null.contains("null"), "{null}");
        let short = build("c", vec![Some(7), Some(8)], 2).await;
        assert!(short.contains("no windows"), "{short}");
        let empty = build("d", vec![Some(7)], 0).await;
        assert!(empty.contains("greater than 0"), "{empty}");
        let long = build("e", vec![Some(7)], 1 << 31).await;
        assert!(long.contains("at most"), "{long}");
    }

    #[tokio::test]
    async fn splits_apply_to_windows() {
        let table = frames(&[9; 12]).await;
        let builder = || {
            PermutationBuilder::new(table.clone())
                .with_windows(WindowSpec::fixed_by_key(4, 1, "episode"))
        };

        // A hash of the key keeps each episode in one split.
        let hashed = builder()
            .with_split_strategy(
                SplitStrategy::Hash {
                    columns: vec!["episode".into()],
                    split_weights: vec![1, 1],
                    discard_weight: 0,
                },
                None,
            )
            .with_shuffle_strategy(ShuffleStrategy::Random {
                seed: Some(1),
                clump_size: None,
            })
            .build()
            .await
            .unwrap();
        let hashed = entries(&hashed).await;
        assert_eq!(hashed.len(), 12 * 6);
        let assignments = hashed
            .iter()
            .map(|(start, split)| (start / 9, split.clone()))
            .collect::<HashSet<_>>();
        assert_eq!(assignments.len(), 12);

        let other = builder()
            .with_split_strategy(
                SplitStrategy::Hash {
                    columns: vec!["t".into()],
                    split_weights: vec![1],
                    discard_weight: 0,
                },
                None,
            )
            .build()
            .await;
        let other = other.map(|_| ()).unwrap_err().to_string();
        assert!(
            other.contains("'t'") && other.contains("'episode'"),
            "{other}"
        );

        let calculated = builder()
            .with_split_strategy(
                SplitStrategy::Calculated {
                    calculation: "CASE WHEN episode = 'ep3' THEN 1 ELSE 0 END".into(),
                },
                None,
            )
            .build()
            .await
            .unwrap();
        for (start, split) in entries(&calculated).await {
            assert_eq!(split == "1", start / 9 == 3);
        }

        let sampled = builder()
            .with_split_strategy(
                SplitStrategy::Bootstrap {
                    num_samples: 200,
                    sizes: SplitSizes::Fixed(2),
                    seed: Some(3),
                },
                None,
            )
            .build()
            .await
            .unwrap();
        assert_eq!(sampled.count_rows(None).await.unwrap(), 200);

        // A weight can use the key and the start of each window.
        let weighted = builder()
            .with_split_strategy(
                SplitStrategy::Weighted {
                    weight: "CASE WHEN episode = 'ep3' AND window_start > 28 THEN 2 ELSE 0 END"
                        .into(),
                    num_samples: 50,
                    replacement: true,
                    sizes: SplitSizes::Fixed(1),
                    seed: Some(3),
                },
                None,
            )
            .build()
            .await
            .unwrap();
        let starts = entries(&weighted).await;
        assert_eq!(starts.len(), 50);
        let starts = starts.into_iter().map(|(start, _)| start);
        assert_eq!(
            starts.collect::<HashSet<_>>(),
            HashSet::from([29, 30, 31, 32])
        );
    }

    async fn reader(table: &Table, plan: &Table) -> PermutationReader {
        let base = table.base_table().clone();
        PermutationReader::try_from_tables(base, plan.base_table().clone(), 0)
            .await
            .unwrap()
    }

    /// The `t` values of each window in a batch.
    fn windows(batch: &RecordBatch) -> Vec<Vec<i32>> {
        let lists = batch["t"].as_fixed_size_list();
        lists
            .iter()
            .map(|window| {
                window
                    .unwrap()
                    .as_primitive::<Int32Type>()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    #[tokio::test]
    async fn reader_returns_one_row_per_window_of_the_pinned_version() {
        let table = frames(&[10, 3, 8]).await;
        let plan = PermutationBuilder::new(table.clone())
            .with_windows(WindowSpec::fixed_by_key(4, 2, "episode"))
            .build()
            .await
            .unwrap();
        table.delete("t < 5").await.unwrap();

        let reader = reader(&table, &plan).await;
        // ep0: 0, 2, 4, 6; ep2: 13, 15, 17
        assert_eq!(reader.count_rows(), 7);
        let read = async |reader: &PermutationReader, positions: &[u64]| {
            let batch = reader
                .take_offsets(positions, Select::columns(&["t"]))
                .await?;
            Ok::<_, Error>(windows(&batch))
        };
        assert_eq!(
            read(&reader, &[4, 0, 1, 4]).await.unwrap(),
            [
                [13, 14, 15, 16],
                [0, 1, 2, 3],
                [2, 3, 4, 5],
                [13, 14, 15, 16]
            ]
        );
        assert!(read(&reader, &[]).await.unwrap().is_empty());
        assert!(read(&reader, &[7]).await.is_err());

        let part = reader.with_offset(3).await.unwrap();
        let part = part.with_limit(3).await.unwrap();
        assert_eq!(part.count_rows(), 3);
        assert_eq!(read(&part, &[2]).await.unwrap(), [[15, 16, 17, 18]]);
        assert!(read(&part, &[3]).await.is_err());

        // The same windows as a stream.
        for batch_readahead in [None, Some(4)] {
            let options = QueryExecutionOptions {
                max_batch_length: 2,
                batch_readahead,
                ..Default::default()
            };
            let batches = part.read(Select::columns(&["t"]), options).await.unwrap();
            let batches = batches.try_collect::<Vec<_>>().await.unwrap();
            let batches = batches.iter().map(windows).collect::<Vec<_>>();
            assert_eq!(
                batches,
                [
                    vec![vec![6, 7, 8, 9], vec![13, 14, 15, 16]],
                    vec![vec![15, 16, 17, 18]]
                ]
            );
        }
    }

    #[tokio::test]
    async fn schema_describes_the_lists() {
        let extension =
            HashMap::from([(ARROW_EXT_NAME_KEY.to_string(), "lance.bfloat16".to_string())]);
        let half = Field::new("half", DataType::FixedSizeBinary(2), false)
            .with_metadata(extension.clone());
        let halves = FixedSizeBinaryArray::try_from_iter([[1u8, 2], [3, 4], [5, 6]].iter());
        let rows = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                half,
                Field::new("text", DataType::Utf8, true),
                Field::new("bytes", DataType::Binary, false),
            ])),
            vec![
                Arc::new(halves.unwrap()),
                Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])),
                Arc::new(BinaryArray::from_iter_values(["x", "y", "z"])),
            ],
        );
        let db = connect("memory://").execute().await.unwrap();
        let table = db.create_table("t", rows.unwrap()).execute().await.unwrap();
        let plan = PermutationBuilder::new(table.clone())
            .with_windows(WindowSpec::fixed(2, 1))
            .build()
            .await
            .unwrap();
        let reader = reader(&table, &plan).await;

        let schema = reader.output_schema(Select::All).await.unwrap();
        let item = |name: &str| match schema.field_with_name(name).unwrap().data_type() {
            DataType::FixedSizeList(item, 2) => item.clone(),
            other => panic!("{name} is {other}"),
        };
        assert_eq!(item("half").metadata(), &extension);
        assert_eq!(item("half").data_type(), &DataType::FixedSizeBinary(2));
        assert_eq!(item("text").data_type(), &DataType::LargeUtf8);
        assert!(item("text").is_nullable());
        assert_eq!(item("bytes").data_type(), &DataType::LargeBinary);

        let batch = reader.take_offsets(&[1, 0], Select::All).await.unwrap();
        assert_eq!(batch.schema(), schema);
        assert_eq!(batch.num_rows(), 2);
        let text = batch["text"].as_fixed_size_list().value(0);
        assert_eq!(
            text.as_string::<i64>().iter().collect::<Vec<_>>(),
            [None, Some("c")]
        );
    }

    #[tokio::test]
    async fn window_rows_hold_each_row_once() {
        // Offsets: ep0 0..20, ep1 20..23, ep2 23..41
        let table = frames(&[20, 3, 18]).await;
        let plan = PermutationBuilder::new(table.clone())
            .with_windows(WindowSpec::fixed_by_key(16, 1, "episode"))
            .build()
            .await
            .unwrap();
        let reader = reader(&table, &plan).await;
        // Windows start at 0..=4 and 23..=25.
        assert_eq!(reader.count_rows(), 8);
        for (positions, distinct) in [
            (vec![0, 1, 2, 3], (0..19).collect::<Vec<_>>()),
            (vec![6, 4, 5, 6], (4..20).chain(23..40).collect()),
            (vec![7], (25..41).collect()),
            (vec![], vec![]),
        ] {
            let shared = reader.take_window_rows(&positions, Select::All).await;
            let shared = shared.unwrap();
            let rows = shared.rows["t"].as_primitive::<Int32Type>();
            assert_eq!(rows.values().to_vec(), distinct);
            assert_eq!(shared.indices.len(), positions.len());
            let windows = reader.take_offsets(&positions, Select::All).await.unwrap();
            assert_eq!(shared.to_windows().unwrap(), windows);
        }
        assert!(reader.take_window_rows(&[8], Select::All).await.is_err());

        let mut shared = reader.take_window_rows(&[0], Select::All).await.unwrap();
        shared.rows = shared.rows.slice(0, 15);
        let error = shared.to_windows().unwrap_err().to_string();
        assert!(error.contains("15 rows"), "{error}");

        let rows = PermutationReader::identity(table.base_table().clone()).await;
        let error = rows.unwrap().take_window_rows(&[0], Select::All).await;
        assert!(error.unwrap_err().to_string().contains("not windows"));
    }

    #[test]
    fn distinct_offsets_can_repeat_skip_and_go_back() {
        let (ranges, positions) = distinct_offsets(&[7, 7, 8, 3, 9, 1, 3]);
        assert_eq!(ranges, [1..2, 3..4, 7..10]);
        assert_eq!(positions, [2, 2, 3, 1, 4, 0, 1]);
    }

    /// One take reads a repeated row once, but a large batch takes several.
    #[tokio::test]
    async fn window_rows_are_read_from_storage_once() {
        const ROW_BYTES: usize = 4096;
        let mut noise = 1u64;
        let images = (0..2000).map(|_| {
            let bytes = (0..ROW_BYTES).map(|_| {
                noise = noise.wrapping_mul(0x5851_F42D_4C95_7F2D).wrapping_add(1);
                (noise >> 56) as u8
            });
            bytes.collect::<Vec<_>>()
        });
        let images = Arc::new(BinaryArray::from_iter_values(images)) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("image", images)]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap()).execute().await;
        let table = db.unwrap().create_table("frames", batch).execute().await;
        let table = table.unwrap();
        let plan = PermutationBuilder::new(table.clone())
            .with_windows(WindowSpec::fixed(16, 1))
            .with_shuffle_strategy(ShuffleStrategy::Random {
                seed: Some(1),
                clump_size: None,
            })
            .build()
            .await
            .unwrap();
        let reader = reader(&table, &plan).await;
        let dataset = table.dataset().unwrap().get().await.unwrap();
        let store = dataset.storage(None).await.unwrap();
        let positions = (0..1024).collect::<Vec<_>>();
        // The first read also loads metadata.
        reader.take_offsets(&[0], Select::All).await.unwrap();

        store.io_tracker().incremental_stats();
        let windows = reader.take_offsets(&positions, Select::All).await.unwrap();
        let usual = store.io_tracker().incremental_stats().read_bytes as usize;
        let shared = reader.take_window_rows(&positions, Select::All).await;
        let shared = shared.unwrap();
        let once = store.io_tracker().incremental_stats().read_bytes as usize;

        assert_eq!(shared.to_windows().unwrap(), windows);
        assert!(shared.rows.num_rows() <= 2000);
        assert!(
            once < shared.rows.num_rows() * ROW_BYTES * 11 / 10,
            "{once}"
        );
        assert!(usual > 2 * once, "{usual} {once}");
    }

    /// One value of 64 MiB. 32 of them need one more byte than 32-bit offsets address.
    fn text() -> ArrayRef {
        Arc::new(StringArray::from(vec!["x".repeat(1 << 26)]))
    }

    fn list_of(values: ArrayRef) -> ArrayRef {
        let item = Arc::new(Field::new("item", values.data_type().clone(), true));
        let offsets = OffsetBuffer::from_lengths([values.len()]);
        Arc::new(ListArray::new(item, offsets, values, None))
    }

    fn map_of(values: ArrayRef) -> ArrayRef {
        let keys = Arc::new(Int32Array::from(vec![1])) as ArrayRef;
        let entries = StructArray::from(vec![
            (Arc::new(Field::new("key", DataType::Int32, false)), keys),
            (
                Arc::new(Field::new("value", values.data_type().clone(), true)),
                values,
            ),
        ]);
        let field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
        let offsets = OffsetBuffer::from_lengths([1]);
        Arc::new(MapArray::new(field, offsets, entries, None, false))
    }

    fn vector_of(values: ArrayRef) -> ArrayRef {
        let item = Arc::new(Field::new("item", values.data_type().clone(), true));
        Arc::new(FixedSizeListArray::new(item, 1, values, None))
    }

    fn struct_of(values: ArrayRef) -> ArrayRef {
        let field = Field::new("child", values.data_type().clone(), true);
        Arc::new(StructArray::from(vec![(Arc::new(field), values)]))
    }

    fn dictionary_of(values: ArrayRef) -> ArrayRef {
        let keys = Int32Array::from(vec![0]);
        Arc::new(DictionaryArray::<Int32Type>::new(keys, values))
    }

    /// Nested and extension columns keep 32-bit offsets, so too many values are an
    /// error that names the column, never a panic.
    #[rstest]
    #[case::list_items(|| list_of(Arc::new(NullArray::new(1 << 26))), None)]
    #[case::list_of_text(|| list_of(text()), None)]
    #[case::map(|| map_of(text()), None)]
    #[case::vector_of_text(|| vector_of(text()), None)]
    #[case::list_in_struct(|| struct_of(list_of(text())), None)]
    #[case::dictionary(|| dictionary_of(text()), None)]
    #[case::extension(text, Some("arrow.json"))]
    fn nested_values_over_the_offset_limit_are_an_error(
        #[case] column: fn() -> ArrayRef,
        #[case] extension: Option<&str>,
    ) {
        // Clones share memory, and two buffers keep dictionaries distinct.
        let columns = [column(), column()];
        let metadata = extension.map(|name| (ARROW_EXT_NAME_KEY.to_string(), name.to_string()));
        let field = Field::new("frames", columns[0].data_type().clone(), true)
            .with_metadata(metadata.into_iter().collect());
        let schema = Arc::new(Schema::new(vec![field]));
        let batches = columns
            .iter()
            .cycle()
            .take(32)
            .map(|column| RecordBatch::try_new(schema.clone(), vec![column.clone()]).unwrap())
            .collect::<Vec<_>>();

        let error = rows_to_windows(&schema, &batches, 1, 32).unwrap_err();
        assert!(matches!(error, Error::InvalidInput { .. }), "{error}");
        let error = error.to_string();
        assert!(
            error.contains("'frames'") && error.contains("smaller batch size"),
            "{error}"
        );
        let windows = rows_to_windows(&schema, &batches[..2], 1, 2).unwrap();
        assert_eq!(windows.num_rows(), 2);
    }

    #[tokio::test]
    async fn plans_must_say_how_long_windows_are() {
        let plan = |length: Option<&str>| {
            let field = Field::new(WINDOW_START_COL, DataType::UInt64, false);
            let length = length.map(|l| (WINDOW_LENGTH_CONFIG_KEY.to_string(), l.to_string()));
            Schema::new_with_metadata(vec![field], length.into_iter().collect())
        };
        assert_eq!(window_length(&plan(Some("16"))).unwrap(), Some(16));
        for bad in [
            None,
            Some("0"),
            Some("-1"),
            Some("many"),
            Some("2147483648"),
        ] {
            assert!(window_length(&plan(bad)).is_err(), "{bad:?}");
        }
        assert_eq!(window_length(&Schema::empty()).unwrap(), None);
    }
}
