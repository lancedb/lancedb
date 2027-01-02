// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Permutations whose entries are windows of rows.
//!
//! Models trained on time series or robot episodes take a window of consecutive
//! rows as one sample. A window permutation orders and splits those windows. It
//! stores where each one starts and how long they are, never the rows. Reading it
//! returns one row per window, whose columns are lists of the window's values, or
//! the distinct rows of the windows as [`WindowRows`].
//!
//! With [`WindowSpec::offsets`], each column has its own offsets from an anchor row
//! instead, and columns without offsets keep the anchor row's value.

mod offsets;

use std::collections::{BTreeMap, HashSet};
use std::ops::Range;
use std::sync::Arc;

use arrow::compute::concat;
use arrow::row::{OwnedRow, Row, RowConverter, Rows, SortField};
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, RecordBatch, RecordBatchOptions, StructArray, UInt64Array,
    new_empty_array,
};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::{TryStreamExt, stream};
use lance_arrow::ARROW_EXT_NAME_KEY;
use lance_core::datatypes::parse_field_path;
use lance_core::{ROW_ID, ROW_OFFSET};
use lance_datafusion::planner::Planner;

use super::sort::sort_by_column_chunked;
use super::split::{SAMPLE_WEIGHT_COLUMN, SPLIT_ID_COLUMN, SplitStrategy};
use super::util::{TemporaryDirectory, rename_column};
use crate::arrow::{SendableRecordBatchStream, SimpleRecordBatchStream};
use crate::query::{ExecutableQuery, Query, QueryBase, Select};
use crate::table::take_ranges::check_offsets;
use crate::table::{BaseTable, TakeRangesRequest};
use crate::{Error, Result, Table};

pub(super) use offsets::FieldWindows;
pub use offsets::{
    PAD_MASK_PREFIX, RUN_END_COL, RUN_START_COL, WINDOW_ANCHOR_COL, WINDOW_OFFSETS_CONFIG_KEY,
    WindowEnds,
};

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
    time_column: Option<String>,
    fields: Option<FieldWindows>,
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
            time_column: None,
            fields: None,
        }
    }

    /// Like [`Self::fixed`], but `key` is the column that identifies the run,
    /// such as an episode, a row belongs to.
    ///
    /// Each run of consecutive rows with the same key is cut separately, so no
    /// window crosses from one run into the next.
    pub fn fixed_by_key(length: u64, stride: u64, key: impl Into<String>) -> Self {
        Self::fixed(length, stride).with_key(key)
    }

    /// Windows around an anchor row, with offsets of their own for each column.
    ///
    /// Every `stride`-th row of a run is an anchor. A column in `offsets` reads as a
    /// list with the value at each offset, counted in rows from the anchor: `-1` is
    /// the row before it. Other columns read as the anchor row's value.
    ///
    /// `at_ends` says what happens to a window that reaches outside its run. Use
    /// [`Self::with_key`] to make every episode a run of its own.
    ///
    /// ```
    /// use lancedb::dataloader::permutation::window::{WindowEnds, WindowSpec};
    ///
    /// // The last two states, and the next 16 actions
    /// let offsets = [("state", vec![-1, 0]), ("action", (0..16).collect())];
    /// let spec = WindowSpec::offsets(offsets, 1, WindowEnds::Pad).with_key("episode_id");
    /// ```
    pub fn offsets(
        offsets: impl IntoIterator<Item = (impl Into<String>, Vec<i64>)>,
        stride: u64,
        at_ends: WindowEnds,
    ) -> Self {
        let offsets = offsets.into_iter().map(|(name, list)| (name.into(), list));
        let fields = FieldWindows::new(offsets.collect::<BTreeMap<_, _>>(), at_ends);
        let (length, _) = fields.extent(1);
        Self {
            fields: Some(fields),
            ..Self::fixed(length, stride)
        }
    }

    /// Cut each run of consecutive rows with the same `key` separately.
    pub fn with_key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }

    /// Fail to build the permutation if this column ever decreases within a run.
    ///
    /// Windows follow the order in which rows are stored, so rows out of time order
    /// would silently make wrong windows. Equal times are allowed, nulls are not.
    pub fn with_time_column(mut self, column: impl Into<String>) -> Self {
        self.time_column = Some(column.into());
        self
    }
}

/// How the entries of a window permutation are read.
#[derive(Clone)]
pub(super) enum Windows {
    /// Every column has this many consecutive rows.
    Fixed(i32),
    Fields(Arc<FieldWindows>),
}

impl Windows {
    /// The windows of a permutation table, or `None` if its entries are rows.
    pub fn from_plan(plan: &Schema) -> Result<Option<Self>> {
        if let Some(fields) = FieldWindows::from_plan(plan)? {
            return Ok(Some(Self::Fields(Arc::new(fields))));
        }
        Ok(window_length(plan)?.map(Self::Fixed))
    }

    /// The permutation table's columns that say what an entry reads.
    pub fn entry_columns(&self) -> &'static [&'static str] {
        match self {
            Self::Fixed(_) => &[WINDOW_START_COL],
            Self::Fields(_) => &[WINDOW_ANCHOR_COL, RUN_START_COL, RUN_END_COL],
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

fn wide_schema(rows: &Schema) -> Schema {
    let fields = rows.fields().iter().map(|field| wide_field(field));
    Schema::new_with_metadata(fields.collect::<Vec<_>>(), rows.metadata().clone())
}

/// The rows that a set of windows reads, each of them once.
///
/// Overlapping windows share rows. This form holds one copy of a shared row, so
/// costly work such as decoding an image can run once per row, not once per window.
/// [`Self::to_windows`] gives the usual batch of one row per window.
///
/// This API is experimental and may change.
#[derive(Debug, Clone)]
pub struct WindowRows {
    /// The distinct rows, in table order. Text and binary values use the same offsets
    /// as in a batch of windows. If columns have different windows, this has every row
    /// that any of them needs, with all of its columns.
    pub rows: RecordBatch,
    /// One row per window, and one column per output column. Its type says what it is:
    ///
    /// - a fixed-size list of `UInt64`: the positions of the window's rows in `rows`.
    ///   They can repeat or skip rows and be in any order.
    /// - `UInt64`: the position of the one row whose value the window has, for a column
    ///   without a window.
    /// - a fixed-size list of `Boolean`: a mask, which is not a column of `rows`.
    pub windows: RecordBatch,
}

impl WindowRows {
    /// Build the batch of one row per window that
    /// [`PermutationReader::take_offsets`](super::reader::PermutationReader::take_offsets)
    /// returns for the same windows.
    pub fn to_windows(&self) -> Result<RecordBatch> {
        let schema = self.windows.schema();
        let num_windows = self.windows.num_rows();
        let mut fields = Vec::with_capacity(schema.fields().len());
        let mut columns = Vec::with_capacity(schema.fields().len());
        for (field, column) in schema.fields().iter().zip(self.windows.columns()) {
            if is_mask(field) {
                fields.push(field.clone());
                columns.push(column.clone());
                continue;
            }
            let rows = self
                .rows
                .project(&[self.rows.schema().index_of(field.name())?])?;
            let window = match column.as_fixed_size_list_opt() {
                Some(lists) => {
                    let parts = self.rows_at(&rows, column, lists.values())?;
                    let length = lists.value_length();
                    rows_to_windows(&rows.schema(), &parts, length, num_windows)?
                }
                None => {
                    let parts = self.rows_at(&rows, column, column)?;
                    concat_rows(rows.schema(), &parts, num_windows)?
                }
            };
            fields.push(window.schema().fields()[0].clone());
            columns.push(window.column(0).clone());
        }
        let schema = Schema::new_with_metadata(fields, self.rows.schema().metadata().clone());
        let options = RecordBatchOptions::new().with_row_count(Some(num_windows));
        Ok(RecordBatch::try_new_with_options(
            Arc::new(schema),
            columns,
            &options,
        )?)
    }

    /// The rows at `positions`, which are the values of `column`, in consecutive parts.
    fn rows_at(
        &self,
        rows: &RecordBatch,
        column: &ArrayRef,
        positions: &ArrayRef,
    ) -> Result<Vec<RecordBatch>> {
        let num_rows = rows.num_rows() as u64;
        let positions = positions
            .as_primitive_opt::<UInt64Type>()
            .filter(|positions| positions.null_count() == 0 && column.null_count() == 0)
            .filter(|positions| positions.values().iter().all(|p| *p < num_rows))
            .ok_or_else(|| {
                invalid(format!(
                    "window indices must be positions among the {num_rows} rows, of type UInt64"
                ))
            })?;
        let part = |run: Range<u64>| rows.slice(run.start as usize, (run.end - run.start) as usize);
        Ok(contiguous(positions.values()).map(part).collect())
    }
}

/// Whether a column of [`WindowRows::windows`] is a mask.
fn is_mask(field: &Field) -> bool {
    matches!(field.data_type(), DataType::FixedSizeList(item, _) if item.data_type() == &DataType::Boolean)
}

/// The positions of each window's rows, `length` for every window.
fn position_lists(positions: &[u64], length: i32) -> Result<ArrayRef> {
    let item = Arc::new(Field::new_list_field(DataType::UInt64, false));
    let positions = Arc::new(UInt64Array::from(positions.to_vec()));
    Ok(Arc::new(FixedSizeListArray::try_new(
        item, length, positions, None,
    )?))
}

/// Read rows of the base table by their offsets.
async fn read_ranges(
    base_table: &dyn BaseTable,
    ranges: Vec<Range<u64>>,
    select: Select,
) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let request = TakeRangesRequest {
        ranges,
        select,
        use_rte: Some(false),
    };
    let batches = base_table.take_ranges(request).await?;
    Ok((batches.schema(), batches.try_collect().await?))
}

/// Read windows of `length` consecutive rows, given where each one starts.
pub(super) async fn load_fixed(
    base_table: &dyn BaseTable,
    starts: &UInt64Array,
    length: i32,
    select: Select,
) -> Result<RecordBatch> {
    let ranges = fixed_ranges(starts, length).collect();
    let (schema, batches) = read_ranges(base_table, ranges, select).await?;
    rows_to_windows(&schema, &batches, length, starts.len())
}

/// Like [`load_fixed`], but read and return each distinct row once.
pub(super) async fn load_fixed_rows(
    base_table: &dyn BaseTable,
    starts: &UInt64Array,
    length: i32,
    select: Select,
) -> Result<WindowRows> {
    let wanted = fixed_ranges(starts, length).flatten().collect::<Vec<_>>();
    let (ranges, positions) = distinct_offsets(&wanted);
    let (schema, batches) = read_ranges(base_table, ranges, select).await?;
    let rows = concat_rows(Arc::new(wide_schema(&schema)), &batches, starts.len())?;
    let positions = position_lists(&positions, length)?;
    let fields = schema.fields().iter();
    let fields = fields.map(|field| Field::new(field.name(), positions.data_type().clone(), false));
    let windows = Schema::new(fields.collect::<Vec<_>>());
    let columns = vec![positions; windows.fields().len()];
    let options = RecordBatchOptions::new().with_row_count(Some(starts.len()));
    Ok(WindowRows {
        rows,
        windows: RecordBatch::try_new_with_options(Arc::new(windows), columns, &options)?,
    })
}

fn fixed_ranges(starts: &UInt64Array, length: i32) -> impl Iterator<Item = Range<u64>> + '_ {
    let starts = starts.values().iter();
    starts.map(move |start| *start..start.saturating_add(length as u64))
}

/// The distinct offsets, as ascending ranges, and the position of each given offset
/// among them.
fn distinct_offsets(offsets: &[u64]) -> (Vec<Range<u64>>, Vec<u64>) {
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

/// Join one column of `batches`, as `field`'s type, for a batch of `num_windows` windows.
fn concat_column(
    batches: &[RecordBatch],
    index: usize,
    field: &Field,
    num_windows: usize,
) -> Result<ArrayRef> {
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
    if parts.is_empty() {
        return Ok(new_empty_array(field.data_type()));
    }
    Ok(concat(&parts)?)
}

/// Join batches of rows into one with the given schema.
fn concat_rows(
    schema: SchemaRef,
    batches: &[RecordBatch],
    num_windows: usize,
) -> Result<RecordBatch> {
    let fields = schema.fields().iter().enumerate();
    let columns = fields
        .map(|(index, field)| concat_column(batches, index, field, num_windows))
        .collect::<Result<Vec<_>>>()?;
    let num_rows = batches.iter().map(RecordBatch::num_rows).sum();
    let options = RecordBatchOptions::new().with_row_count(Some(num_rows));
    Ok(RecordBatch::try_new_with_options(
        schema, columns, &options,
    )?)
}

/// Turn the rows of `num_windows` windows, back to back, into one row per window.
fn rows_to_windows(
    rows: &Schema,
    batches: &[RecordBatch],
    length: i32,
    num_windows: usize,
) -> Result<RecordBatch> {
    let schema = window_schema(rows, length);
    let mut columns = Vec::with_capacity(schema.fields().len());
    for (index, field) in schema.fields().iter().enumerate() {
        let DataType::FixedSizeList(item, _) = field.data_type() else {
            unreachable!("window_schema makes every column a fixed-size list");
        };
        let rows = item.as_ref().clone().with_name(field.name());
        let values = concat_column(batches, index, &rows, num_windows)?;
        let lists = FixedSizeListArray::try_new(item.clone(), length, values, None)?;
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
    pub ignored_scalar_indices: Vec<String>,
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
        if !self.ignored_scalar_indices.is_empty() {
            query = query.ignored_scalar_indices(self.ignored_scalar_indices.iter().cloned());
        }
        query.use_rte(false)
    }
}

fn invalid(message: String) -> Error {
    Error::InvalidInput { message }
}

/// Windows, held as the runs they are cut from.
///
/// While the builder splits and shuffles, a window's start, or its anchor, takes the
/// place of a row id in the `_rowid` column.
pub(super) struct FixedWindows {
    /// The number of rows a run needs to have a window.
    length: u64,
    stride: u64,
    /// The offsets of each column, if windows are relative to an anchor.
    fields: Option<FieldWindows>,
    /// First offset of every run long enough for a window, ascending.
    run_starts: Vec<u64>,
    /// The offset after the last row of each run.
    run_ends: Vec<u64>,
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
            time_column,
            fields,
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
        if let Some(fields) = &fields {
            fields.validate(base_table.schema().await?.as_ref())?;
        }
        if key.is_some() && key == time_column {
            return Err(invalid(
                "the window key and the time column must be different columns".into(),
            ));
        }
        let length = fields
            .as_ref()
            .map_or(length, |fields| fields.extent(stride).0);
        let mut runs = Runs::new(length, stride, fields);
        if key.is_none() && time_column.is_none() && scan.filter.is_none() {
            let num_rows = base_table
                .count_base_rows(None, crate::table::CountRowsOptions::default())
                .await? as u64;
            runs.push(0..num_rows, None)?;
            return runs.finish(None);
        }

        let columns = [key.as_deref(), time_column.as_deref()];
        let mut rows = scan_offsets(base_table, columns, scan).await?;
        let schema = rows.schema();
        let offset_index = schema.index_of(ROW_OFFSET)?;
        let mut others = (0..schema.fields().len()).filter(|index| *index != offset_index);
        let mut scanned = |name: Option<String>| match (name, others.next()) {
            (Some(name), Some(index)) => {
                let field = SortField::new(schema.field(index).data_type().clone());
                let converter = RowConverter::new(vec![field])?;
                Ok::<_, Error>(Some(ScannedColumn {
                    name,
                    index,
                    converter,
                }))
            }
            _ => Ok(None),
        };
        // The key is scanned before the time. Without a key, the time comes first.
        let key = match key {
            Some(key) => scanned(Some(key))?,
            None => None,
        };
        let mut time = scanned(time_column)?.map(|column| TimeOrder { column, last: None });

        while let Some(batch) = rows.try_next().await? {
            let offsets = batch[ROW_OFFSET].as_primitive::<UInt64Type>().values();
            let keys = key.as_ref().map(|key| key.encode(&batch, "window key"));
            let keys = keys.transpose()?;
            let times = time.as_ref().map(|time| time.column.encode(&batch, "time"));
            let times = times.transpose()?;
            let same_keys = match &key {
                Some(key) => {
                    let keys = std::slice::from_ref(batch.column(key.index));
                    arrow_ord::partition::partition(keys)?.ranges()
                }
                None => std::iter::once(0..batch.num_rows()).collect(),
            };
            for same_key in same_keys {
                let key_row = keys.as_ref().map(|keys| keys.row(same_key.start));
                let mut first = same_key.start;
                for range in contiguous(&offsets[same_key.clone()]) {
                    let rows = first..first + (range.end - range.start) as usize;
                    first = rows.end;
                    if let (Some(time), Some(times)) = (&mut time, &times) {
                        if !runs.continues(range.start, key_row) {
                            time.last = None;
                        }
                        time.check(times, rows, &batch)?;
                    }
                    if !runs.push(range, key_row)?
                        && let Some(ScannedColumn { name, index, .. }) = &key
                    {
                        return Err(invalid(format!(
                            "rows with {name} = {} are not stored together, so windows would \
                             miss the rows between them; write the table ordered by '{name}'",
                            array_value_to_string(batch.column(*index), same_key.start)?
                        )));
                    }
                }
            }
        }
        runs.finish(key.map(|key| (key.name, key.converter)))
    }

    /// The permutation table's column that holds what `_rowid` holds meanwhile.
    fn entry_column(&self) -> &'static str {
        match self.fields {
            Some(_) => WINDOW_ANCHOR_COL,
            None => WINDOW_START_COL,
        }
    }

    /// Schema metadata a reader needs to read these windows.
    pub fn config(&self) -> Result<(String, String)> {
        Ok(match &self.fields {
            Some(fields) => (WINDOW_OFFSETS_CONFIG_KEY.to_string(), fields.to_config()?),
            None => (
                WINDOW_LENGTH_CONFIG_KEY.to_string(),
                self.length.to_string(),
            ),
        })
    }

    /// Name the entries' column, and add the run of every anchor.
    pub fn entries(
        self: &Arc<Self>,
        entries: SendableRecordBatchStream,
    ) -> Result<SendableRecordBatchStream> {
        let entries = rename_column(entries, ROW_ID, self.entry_column())?;
        if self.fields.is_none() {
            return Ok(entries);
        }
        let mut fields = entries.schema().fields().to_vec();
        for name in [RUN_START_COL, RUN_END_COL] {
            fields.push(Arc::new(Field::new(name, DataType::UInt64, false)));
        }
        let schema = Arc::new(Schema::new(fields));
        let (windows, output) = (self.clone(), schema.clone());
        let entries = entries.and_then(move |batch| {
            let anchors = batch[WINDOW_ANCHOR_COL].as_primitive::<UInt64Type>();
            let runs = anchors
                .values()
                .iter()
                .map(|anchor| windows.run_starts.partition_point(|start| start <= anchor) - 1)
                .collect::<Vec<_>>();
            let mut columns = batch.columns().to_vec();
            for bounds in [&windows.run_starts, &windows.run_ends] {
                let bounds = runs.iter().map(|run| bounds[*run]);
                columns.push(Arc::new(UInt64Array::from_iter_values(bounds)));
            }
            let batch = RecordBatch::try_new(output.clone(), columns);
            std::future::ready(batch.map_err(Error::from))
        });
        Ok(Box::pin(SimpleRecordBatchStream::new(entries, schema)))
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
                let schema = self.calculation_batch(0..0)?.schema();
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
            let entries = windows.calculation_batch(range)?;
            let values = calculation
                .evaluate(&entries)?
                .into_array(entries.num_rows())?;
            Ok(RecordBatch::try_from_iter_with_nullable([
                (*column, values, true),
                (ROW_ID, entries[windows.entry_column()].clone(), false),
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

    /// Windows by position, with the columns that an expression can use.
    fn calculation_batch(&self, range: Range<u64>) -> Result<RecordBatch> {
        let batch = self.batch(range, self.entry_column(), true)?;
        let Some((key, _)) = &self.key else {
            return Ok(batch);
        };
        // Name the key as the table does: without quotes, and nested in its structs.
        let path = parse_field_path(key)?;
        let mut column = batch[key.as_str()].clone();
        for name in path[1..].iter().rev() {
            let field = Field::new(name, column.data_type().clone(), true);
            column = Arc::new(StructArray::from(vec![(Arc::new(field), column)]));
        }
        Ok(RecordBatch::try_from_iter([
            (self.entry_column(), batch[self.entry_column()].clone()),
            (path[0].as_str(), column),
        ])?)
    }

    /// Windows by position, with their starts, or anchors, in a column named `start_name`.
    fn batch(&self, range: Range<u64>, start_name: &str, with_key: bool) -> Result<RecordBatch> {
        let mut run = self.windows_before.partition_point(|n| *n <= range.start) - 1;
        let mut runs = Vec::with_capacity((range.end - range.start) as usize);
        let mut starts = Vec::with_capacity(runs.capacity());
        let lead = self
            .fields
            .as_ref()
            .map_or(0, |fields| fields.extent(self.stride).1);
        for window in range {
            while self.windows_before.get(run + 1) == Some(&window) {
                run += 1;
            }
            runs.push(run as u64);
            let first = self.run_starts[run] + lead;
            starts.push(first + (window - self.windows_before[run]) * self.stride);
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

/// A column read while planning windows.
struct ScannedColumn {
    name: String,
    index: usize,
    converter: RowConverter,
}

impl ScannedColumn {
    fn encode(&self, batch: &RecordBatch, role: &str) -> Result<Rows> {
        let column = batch.column(self.index);
        if column.null_count() > 0 {
            return Err(invalid(format!(
                "{role} column '{}' contains null values; \
                 filter those rows out or give them a value",
                self.name
            )));
        }
        Ok(self
            .converter
            .convert_columns(std::slice::from_ref(column))?)
    }
}

/// Checks that time never goes back within a run.
struct TimeOrder {
    column: ScannedColumn,
    /// The time of the last row checked, if the next one may belong to its run.
    last: Option<OwnedRow>,
}

impl TimeOrder {
    fn check(&mut self, times: &Rows, rows: Range<usize>, batch: &RecordBatch) -> Result<()> {
        for row in rows.clone() {
            let before = match row > rows.start {
                true => Some(times.row(row - 1)),
                false => self.last.as_ref().map(|last| last.row()),
            };
            if before.is_some_and(|before| times.row(row) < before) {
                let name = &self.column.name;
                return Err(invalid(format!(
                    "rows are not in time order: {name} = {} at row offset {} is earlier than \
                     the row before it; write the rows of each run ordered by '{name}'",
                    array_value_to_string(batch.column(self.column.index), row)?,
                    array_value_to_string(&batch[ROW_OFFSET], row)?,
                )));
            }
        }
        self.last = Some(times.row(rows.end - 1).owned());
        Ok(())
    }
}

/// Offsets of the rows windows may contain, ascending, with the given columns.
async fn scan_offsets(
    base_table: &Table,
    others: [Option<&str>; 2],
    scan: &ScanOptions,
) -> Result<SendableRecordBatchStream> {
    let mut columns = vec![ROW_OFFSET.to_string()];
    columns.extend(others.into_iter().flatten().map(str::to_string));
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
    fn new(length: u64, stride: u64, fields: Option<FieldWindows>) -> Self {
        Self {
            windows: FixedWindows {
                length,
                stride,
                fields,
                run_starts: Vec::new(),
                run_ends: Vec::new(),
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

    fn has_key(&self, key: Option<Row<'_>>) -> bool {
        self.key.as_ref().map(|key| key.row()) == key
    }

    /// Whether the row at offset `start` belongs to the open run.
    fn continues(&self, start: u64, key: Option<Row<'_>>) -> bool {
        start == self.open.end && self.has_key(key)
    }

    /// Add rows. Returns false if their key already ended in an earlier run.
    fn push(&mut self, rows: Range<u64>, key: Option<Row<'_>>) -> Result<bool> {
        if rows.start < self.open.end {
            return Err(Error::Runtime {
                message: "row offsets were not read in ascending order".into(),
            });
        }
        if self.continues(rows.start, key) {
            self.open.end = rows.end;
            return Ok(true);
        }
        self.close();
        self.open = rows;
        if !self.has_key(key) {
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
        windows.run_ends.push(self.open.end);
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
    use arrow_array::ArrowPrimitiveType;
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

    #[tokio::test]
    async fn splits_can_calculate_with_nested_and_quoted_keys() {
        let episodes = Arc::new(Int64Array::from(vec![0, 0, 0, 0, 1, 1, 1, 1])) as ArrayRef;
        let field = Arc::new(Field::new("episode", DataType::Int64, true));
        let meta = Arc::new(StructArray::from(vec![(field, episodes.clone())])) as ArrayRef;
        let columns = [
            ("meta", meta),
            ("my key", episodes.clone()),
            ("t", episodes),
        ];
        let rows = RecordBatch::try_from_iter(columns).unwrap();
        let db = connect("memory://").execute().await.unwrap();
        let table = db.create_table("frames", rows).execute().await.unwrap();

        for (key, calculation) in [
            ("meta.episode", "meta.episode"),
            ("meta.episode", "meta.episode % 2"),
            ("meta.episode", "cast(window_start / 4 as bigint)"),
            ("`my key`", "`my key` % 2"),
        ] {
            let plan = PermutationBuilder::new(table.clone())
                .with_windows(WindowSpec::fixed_by_key(2, 2, key))
                .with_split_strategy(
                    SplitStrategy::Calculated {
                        calculation: calculation.into(),
                    },
                    None,
                )
                .build()
                .await
                .unwrap();
            let expected = [(0, "0"), (2, "0"), (4, "1"), (6, "1")];
            let expected = expected.map(|(start, split)| (start, split.to_string()));
            assert_eq!(entries(&plan).await, expected, "{calculation}");
        }

        // A weight too, also for windows around an anchor.
        let spec = WindowSpec::offsets([("t", vec![0, 1])], 2, WindowEnds::Drop);
        let weight = "CASE WHEN meta.episode = 1 AND window_anchor > 4 THEN 1 ELSE 0 END";
        let plan = PermutationBuilder::new(table)
            .with_windows(spec.with_key("meta.episode"))
            .with_split_strategy(
                SplitStrategy::Weighted {
                    weight: weight.into(),
                    num_samples: 5,
                    replacement: true,
                    sizes: SplitSizes::Fixed(1),
                    seed: Some(3),
                },
                None,
            )
            .build()
            .await
            .unwrap();
        let picked = plan.count_rows(Some("window_anchor = 6".into())).await;
        assert_eq!(picked.unwrap(), 5);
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

    /// Each row of a list column, with the item type `T`.
    fn lists<T: ArrowPrimitiveType>(batch: &RecordBatch, name: &str) -> Vec<Vec<T::Native>> {
        let lists = batch[name].as_fixed_size_list().iter();
        lists
            .map(|list| list.unwrap().as_primitive::<T>().values().to_vec())
            .collect()
    }

    fn masks(batch: &RecordBatch, name: &str) -> Vec<Vec<bool>> {
        let lists = batch[name].as_fixed_size_list().iter();
        lists
            .map(|list| list.unwrap().as_boolean().values().iter().collect())
            .collect()
    }

    #[tokio::test]
    async fn offsets_pad_at_both_ends_of_a_run() {
        // Offsets: ep0 0..3, ep1 3..8
        let table = frames(&[3, 5]).await;
        let spec = WindowSpec::offsets([("t", vec![-2, 0, 1])], 1, WindowEnds::Pad);
        let plan = PermutationBuilder::new(table.clone())
            .with_windows(spec.with_key("episode").with_time_column("t"))
            .build()
            .await
            .unwrap();
        let reader = reader(&table, &plan).await;
        assert_eq!(reader.count_rows(), 8);

        let batch = reader.take_offsets(&[0, 2, 3, 5, 7, 0], Select::All).await;
        let batch = batch.unwrap();
        assert_eq!(
            lists::<Int32Type>(&batch, "t"),
            [
                [0, 0, 1],
                [0, 2, 2],
                [3, 3, 4],
                [3, 5, 6],
                [5, 7, 7],
                [0, 0, 1]
            ]
        );
        assert_eq!(
            masks(&batch, "pad.time.t"),
            [
                [true, false, false],
                [false, false, true],
                [true, false, false],
                [false, false, false],
                [false, false, true],
                [true, false, false]
            ]
        );
        // A column without offsets is the anchor row's value.
        let episodes = batch["episode"].as_string::<i32>().iter();
        let episodes = episodes.map(Option::unwrap).collect::<Vec<_>>();
        assert_eq!(episodes, ["ep0", "ep0", "ep1", "ep1", "ep1", "ep0"]);
        assert_eq!(
            batch.schema(),
            reader.output_schema(Select::All).await.unwrap()
        );
    }

    #[tokio::test]
    async fn offsets_that_drop_leave_out_windows_at_the_ends() {
        let table = frames(&[3, 6]).await;
        let anchors = async |stride| {
            let spec = WindowSpec::offsets([("t", vec![-1, 2])], stride, WindowEnds::Drop);
            let plan = PermutationBuilder::new(table.clone())
                .with_windows(spec.with_key("episode"))
                .build()
                .await
                .unwrap();
            let reader = reader(&table, &plan).await;
            let all = (0..reader.count_rows()).collect::<Vec<_>>();
            let batch = reader.take_offsets(&all, Select::All).await.unwrap();
            assert!(batch.column_by_name("pad.time.t").is_none());
            lists::<Int32Type>(&batch, "t")
        };
        assert_eq!(anchors(1).await, [[3, 6], [4, 7], [5, 8]]);
        assert_eq!(anchors(2).await, [[4, 7]]);
    }

    #[rstest]
    #[tokio::test]
    async fn dropping_windows_does_not_move_anchors(
        #[values(vec![-1, 2], vec![-4, 0, 3], vec![-3, -1], vec![1, 3])] offsets: Vec<i64>,
        #[values(2, 3, 5)] stride: u64,
    ) {
        let lengths = [9, 1, 4, 14, 6, 10];
        let table = frames(&lengths).await;
        let build = async |at_ends| {
            let spec = WindowSpec::offsets([("t", offsets.clone())], stride, at_ends);
            let plan = PermutationBuilder::new(table.clone())
                .with_windows(spec.with_key("episode"))
                .build();
            let plan = plan.await.unwrap();
            let batches = plan.query().execute().await.unwrap();
            let batches = batches.try_collect::<Vec<_>>().await.unwrap();
            let anchors = batches
                .iter()
                .flat_map(|batch| {
                    batch[WINDOW_ANCHOR_COL]
                        .as_primitive::<UInt64Type>()
                        .values()
                })
                .map(|anchor| *anchor as i64)
                .collect::<Vec<_>>();
            (plan, anchors)
        };

        let (mut every, mut complete) = (Vec::new(), Vec::new());
        let mut start = 0;
        for length in lengths.map(i64::from) {
            let run = start..start + length;
            for anchor in run.clone().step_by(stride as usize) {
                every.push(anchor);
                if offsets
                    .iter()
                    .all(|offset| run.contains(&(anchor + offset)))
                {
                    complete.push(anchor);
                }
            }
            start = run.end;
        }

        let (plan, padded) = build(WindowEnds::Pad).await;
        assert_eq!(padded, every);
        let reader = reader(&table, &plan).await;
        let all = (0..reader.count_rows()).collect::<Vec<_>>();
        let batch = reader.take_offsets(&all, Select::All).await.unwrap();
        let unmasked = padded
            .into_iter()
            .zip(masks(&batch, "pad.time.t"))
            .filter(|(_, mask)| !mask.contains(&true))
            .map(|(anchor, _)| anchor)
            .collect::<Vec<_>>();
        assert_eq!(unmasked, complete);

        let (_, dropped) = build(WindowEnds::Drop).await;
        assert_eq!(dropped, complete);
    }

    #[tokio::test]
    async fn a_run_without_a_complete_window_at_an_anchor_has_none() {
        let table = frames(&[4]).await;
        let spec = WindowSpec::offsets([("t", vec![-1, 2])], 2, WindowEnds::Drop);
        let plan = PermutationBuilder::new(table).with_windows(spec).build();
        let error = plan.await.map(|_| ()).unwrap_err().to_string();
        assert!(error.contains("no windows"), "{error}");
    }

    #[tokio::test]
    async fn sql_has_the_window_of_the_columns_it_uses() {
        let table = frames(&[4]).await;
        let spec = WindowSpec::offsets([("t", vec![0, 1])], 1, WindowEnds::Pad);
        let plan = PermutationBuilder::new(table.clone())
            .with_windows(spec)
            .build()
            .await
            .unwrap();
        let reader = reader(&table, &plan).await;
        let select = Select::dynamic(&[
            ("mask", "pad.time.t"),
            ("next", "t + 1"),
            ("name", "upper(episode)"),
        ]);
        let batch = reader.take_offsets(&[3, 0], select.clone()).await.unwrap();
        assert_eq!(lists::<Int32Type>(&batch, "next"), [[4, 4], [1, 2]]);
        assert_eq!(masks(&batch, "mask"), [[false, true], [false, false]]);
        assert_eq!(batch["name"].as_string::<i32>().value(0), "EP0");
        assert_eq!(batch.schema(), reader.output_schema(select).await.unwrap());

        let mixed = Select::dynamic(&[("mixed", "concat(episode, CAST(t AS STRING))")]);
        let error = reader.take_offsets(&[0], mixed).await.unwrap_err();
        assert!(error.to_string().contains("different offsets"), "{error}");
    }

    #[tokio::test]
    async fn rows_out_of_time_order_are_rejected() {
        let batch = |times: Vec<Option<i32>>| {
            let times = Arc::new(Int32Array::from(times)) as ArrayRef;
            let runs = Arc::new(Int32Array::from(vec![0, 0, 0, 1, 1, 1])) as ArrayRef;
            RecordBatch::try_from_iter([("run", runs), ("time", times)]).unwrap()
        };
        let db = connect("memory://").execute().await.unwrap();
        let build = async |name: &str, times: [i32; 6], key: Option<&str>| {
            let times = times.map(|time| (time >= 0).then_some(time)).to_vec();
            let table = db.create_table(name, batch(times)).execute().await.unwrap();
            let mut spec = WindowSpec::fixed(2, 1).with_time_column("time");
            if let Some(key) = key {
                spec = spec.with_key(key);
            }
            let plan = PermutationBuilder::new(table).with_windows(spec).build();
            plan.await.map(|_| ()).map_err(|error| error.to_string())
        };
        // The clock may restart in the next run, and times may repeat.
        assert_eq!(build("a", [1, 1, 2, 0, 1, 2], Some("run")).await, Ok(()));
        let error = build("b", [1, 1, 2, 0, 1, 2], None).await.unwrap_err();
        assert!(error.contains("time = 0 at row offset 3"), "{error}");
        let error = build("c", [0, 1, 2, 0, 2, 1], Some("run")).await;
        let error = error.unwrap_err();
        assert!(error.contains("time = 1 at row offset 5"), "{error}");
        let error = build("d", [0, 1, 2, 0, -1, 1], Some("run")).await;
        let error = error.unwrap_err();
        assert!(error.contains("null"), "{error}");
        let error = build("e", [0; 6], Some("time")).await.unwrap_err();
        assert!(error.contains("different columns"), "{error}");
    }

    #[rstest]
    #[tokio::test]
    async fn the_clock_may_restart_after_a_gap(
        #[values(None, Some("run"))] key: Option<&str>,
        #[values(false, true)] split_at_gap: bool,
    ) {
        let batch = |times: &[i32]| {
            let runs = Arc::new(Int32Array::from(vec![0; times.len()])) as ArrayRef;
            let times = Arc::new(Int32Array::from(times.to_vec())) as ArrayRef;
            RecordBatch::try_from_iter([("run", runs), ("time", times)]).unwrap()
        };
        let times = [0, 1, 2, 9, 0, 1, 2];
        let (first, rest) = times.split_at(if split_at_gap { 4 } else { times.len() });
        let db = connect("memory://").execute().await.unwrap();
        let table = db.create_table("frames", batch(first)).execute().await;
        let table = table.unwrap();
        if !rest.is_empty() {
            table.add(batch(rest)).execute().await.unwrap();
        }
        let mut spec = WindowSpec::fixed(2, 1).with_time_column("time");
        if let Some(key) = key {
            spec = spec.with_key(key);
        }
        let builder = || PermutationBuilder::new(table.clone()).with_windows(spec.clone());
        let filtered = builder().with_filter("time < 9".into());
        assert_eq!(starts(filtered).await, [0, 1, 4, 5]);
        let error = builder().build().await.map(|_| ()).unwrap_err().to_string();
        assert!(error.contains("time = 0 at row offset 4"), "{error}");
    }

    #[rstest]
    #[tokio::test]
    async fn time_order_is_checked_across_batches(
        #[values(None, Some("episode"))] key: Option<&str>,
    ) {
        let table = frames(&[10]).await;
        let late = RecordBatch::try_from_iter([
            ("t", Arc::new(Int32Array::from(vec![4])) as ArrayRef),
            ("episode", Arc::new(StringArray::from(vec!["ep0"])) as _),
        ]);
        table.add(late.unwrap()).execute().await.unwrap();
        let mut spec = WindowSpec::fixed(2, 1).with_time_column("t");
        if let Some(key) = key {
            spec = spec.with_key(key);
        }
        let plan = PermutationBuilder::new(table).with_windows(spec).build();
        let error = plan.await.map(|_| ()).unwrap_err().to_string();
        assert!(error.contains("t = 4 at row offset 10"), "{error}");
    }

    #[tokio::test]
    async fn invalid_offsets_are_rejected() {
        let table = frames(&[4]).await;
        for (offsets, message) in [
            (vec![], "at least one column"),
            (vec![("t", vec![])], "between 1 and"),
            (vec![("x", vec![0])], "column 'x'"),
        ] {
            let spec = WindowSpec::offsets(offsets, 1, WindowEnds::Pad);
            let plan = PermutationBuilder::new(table.clone()).with_windows(spec);
            let error = plan.build().await.map(|_| ()).unwrap_err().to_string();
            assert!(error.contains(message), "{error}");
        }
    }

    #[test]
    fn plans_must_record_valid_offsets() {
        let plan = |config: Option<&str>| {
            let field = Field::new(WINDOW_ANCHOR_COL, DataType::UInt64, false);
            let config = config.map(|c| (WINDOW_OFFSETS_CONFIG_KEY.to_string(), c.to_string()));
            Schema::new_with_metadata(vec![field], config.into_iter().collect::<HashMap<_, _>>())
        };
        let valid = r#"{"offsets":{"t":[-1,0]},"at_ends":"pad"}"#;
        assert!(Windows::from_plan(&plan(Some(valid))).unwrap().is_some());
        for bad in [
            None,
            Some("16"),
            Some(r#"{"offsets":{"t":[]},"at_ends":"pad"}"#),
            Some(r#"{"offsets":{"t":[0]},"at_ends":"wrap"}"#),
        ] {
            assert!(Windows::from_plan(&plan(bad)).is_err(), "{bad:?}");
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
            assert_eq!(shared.windows.num_rows(), positions.len());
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

    #[tokio::test]
    async fn window_rows_have_masks_and_the_window_of_each_column() {
        // ep0 is rows 0..3 and ep1 is rows 3..7.
        let table = frames(&[3, 4]).await;
        let offsets = [("t", vec![-1, 0, 2])];
        let spec = WindowSpec::offsets(offsets, 1, WindowEnds::Pad).with_key("episode");
        let plan = PermutationBuilder::new(table.clone()).with_windows(spec);
        let plan = plan.build().await.unwrap();
        let reader = reader(&table, &plan).await;
        let shared = reader.take_window_rows(&[6, 0, 6], Select::All).await;
        let shared = shared.unwrap();

        // Row 6 is the last of ep1, row 0 the first of ep0.
        let rows = shared.rows["t"].as_primitive::<Int32Type>();
        assert_eq!(rows.values().to_vec(), [0, 2, 5, 6]);
        assert_eq!(
            lists::<UInt64Type>(&shared.windows, "t"),
            [[2, 3, 3], [0, 0, 1], [2, 3, 3]]
        );
        let episodes = shared.windows["episode"].as_primitive::<UInt64Type>();
        assert_eq!(episodes.values().to_vec(), [3, 0, 3]);
        let at_end = [false, false, true];
        let at_start = [true, false, false];
        assert_eq!(
            masks(&shared.windows, "pad.time.t"),
            [at_end, at_start, at_end]
        );

        let selections = [
            Select::All,
            Select::columns(&["pad.time.t", "episode", "t"]),
            Select::dynamic(&[("m", "pad.time.t"), ("next", "t + 1")]),
        ];
        for select in selections {
            for positions in [vec![6, 0, 6], (0..7).collect(), vec![]] {
                let shared = reader.take_window_rows(&positions, select.clone()).await;
                let windows = reader.take_offsets(&positions, select.clone()).await;
                assert_eq!(shared.unwrap().to_windows().unwrap(), windows.unwrap());
            }
        }
        let only_masks = Select::columns(&["pad.time.t"]);
        let error = reader.take_window_rows(&[0], only_masks).await.unwrap_err();
        assert!(error.to_string().contains("not only masks"), "{error}");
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
