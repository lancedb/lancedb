// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Permutations whose entries are windows of rows.
//!
//! Models trained on time series or robot episodes take a window of consecutive
//! rows as one sample. A window permutation orders and splits those windows. It
//! stores where each one starts and how long it is, never the rows.

use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;

use arrow::row::{OwnedRow, Row, RowConverter, SortField};
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{Array, ArrayRef, RecordBatch, UInt64Array};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use futures::{TryStreamExt, stream};
use lance_core::{ROW_ID, ROW_OFFSET};
use lance_datafusion::planner::Planner;

use super::sort::sort_by_column_chunked;
use super::split::{SPLIT_ID_COLUMN, SplitStrategy};
use super::util::TemporaryDirectory;
use crate::arrow::{SendableRecordBatchStream, SimpleRecordBatchStream};
use crate::query::{ExecutableQuery, Query, QueryBase, Select};
use crate::{Error, Result, Table};

/// Offset of a window's first row in the base table version the permutation records.
pub const WINDOW_START_COL: &str = "window_start";
/// Number of rows in a window.
pub const WINDOW_LENGTH_COL: &str = "window_length";

/// Windows generated per batch while building a permutation.
const WINDOWS_PER_BATCH: u64 = 64 * 1024;

/// Which windows of the base table a permutation contains.
///
/// See [`PermutationBuilder::with_windows`](super::builder::PermutationBuilder::with_windows).
#[derive(Debug, Clone)]
pub struct WindowSpec {
    source: WindowSource,
}

#[derive(Debug, Clone)]
enum WindowSource {
    Fixed {
        length: u64,
        stride: u64,
        key: Option<String>,
    },
    Table {
        table: Table,
        start: String,
        length: String,
    },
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
            source: WindowSource::Fixed {
                length,
                stride,
                key: None,
            },
        }
    }

    /// Like [`Self::fixed`], but `key` is the column that identifies the run,
    /// such as an episode, a row belongs to.
    ///
    /// Each run of consecutive rows with the same key is cut separately, so no
    /// window crosses from one run into the next.
    pub fn fixed_by_key(length: u64, stride: u64, key: impl Into<String>) -> Self {
        Self {
            source: WindowSource::Fixed {
                length,
                stride,
                key: Some(key.into()),
            },
        }
    }

    /// One window per row of `table`.
    ///
    /// `start` and `length` are columns of `table`, or SQL expressions over
    /// them, and must be integers. `start` is a row offset in the base table as
    /// it is when the permutation is built. A filter, and the columns or
    /// expression of a hash or calculated split, apply to `table`.
    pub fn from_table(table: Table, start: impl Into<String>, length: impl Into<String>) -> Self {
        Self {
            source: WindowSource::Table {
                table,
                start: start.into(),
                length: length.into(),
            },
        }
    }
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

/// Resolved windows. While the builder splits and shuffles, one u64 stands for
/// each window in the `_rowid` column; [`Self::resolve`] turns it into the
/// stored entry.
pub(super) enum Windows {
    /// The u64 is the window's start.
    Fixed(Arc<FixedWindows>),
    /// The u64 is the row id in the table that lists the windows.
    Listed(ListedWindows),
}

impl Windows {
    pub async fn plan(spec: WindowSpec, base_table: &Table, scan: &ScanOptions) -> Result<Self> {
        match spec.source {
            WindowSource::Fixed {
                length,
                stride,
                key,
            } => Ok(Self::Fixed(Arc::new(
                FixedWindows::plan(base_table, length, stride, key, scan).await?,
            ))),
            WindowSource::Table {
                table,
                start,
                length,
            } => Ok(Self::Listed(
                ListedWindows::load(base_table, table, &start, &length, scan).await?,
            )),
        }
    }

    fn entries(&self, ids: &UInt64Array) -> Result<(ArrayRef, ArrayRef)> {
        match self {
            Self::Fixed(windows) => {
                let lengths = UInt64Array::from_value(windows.length, ids.len());
                Ok((Arc::new(ids.clone()), Arc::new(lengths)))
            }
            Self::Listed(windows) => {
                let rows = ids
                    .values()
                    .iter()
                    .map(|id| {
                        let row = windows.row_ids.values().binary_search(id);
                        row.map(|row| row as u64).map_err(|_| Error::Runtime {
                            message: format!("no window was read for row id {id}"),
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let rows = UInt64Array::from(rows);
                Ok((
                    arrow_select::take::take(&windows.starts, &rows, None)?,
                    arrow_select::take::take(&windows.lengths, &rows, None)?,
                ))
            }
        }
    }

    /// Replace the `_rowid` column with the window it stands for.
    pub fn resolve(self, plan: SendableRecordBatchStream) -> Result<SendableRecordBatchStream> {
        let schema = Arc::new(Schema::new(vec![
            Field::new(WINDOW_START_COL, DataType::UInt64, false),
            Field::new(WINDOW_LENGTH_COL, DataType::UInt64, false),
            plan.schema().field_with_name(SPLIT_ID_COLUMN)?.clone(),
        ]));

        let output_schema = schema.clone();
        let entries = plan.and_then(move |batch| {
            let entry = || {
                let ids = batch[ROW_ID].as_primitive::<UInt64Type>();
                let (starts, lengths) = self.entries(ids)?;
                let columns = vec![starts, lengths, batch[SPLIT_ID_COLUMN].clone()];
                Ok(RecordBatch::try_new(schema.clone(), columns)?)
            };
            std::future::ready(entry())
        });
        Ok(Box::pin(SimpleRecordBatchStream::new(
            entries,
            output_schema,
        )))
    }
}

/// Fixed-length windows, held as the runs they are cut from.
pub(super) struct FixedWindows {
    length: u64,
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
    async fn plan(
        base_table: &Table,
        length: u64,
        stride: u64,
        key: Option<String>,
        scan: &ScanOptions,
    ) -> Result<Self> {
        if length == 0 || stride == 0 {
            return Err(invalid(
                "window length and stride must be greater than 0".into(),
            ));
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
            SplitStrategy::Calculated { calculation: sql } => {
                let schema = self.batch(0..0, true, true)?.schema();
                let planner = Planner::new(schema);
                let expr = planner.optimize_expr(planner.parse_expr(sql)?)?;
                calculation = Some(planner.create_physical_expr(&expr)?);
            }
            _ => {}
        }

        let windows = self.clone();
        let make_batch = move |range: Range<u64>| -> Result<RecordBatch> {
            let Some(calculation) = &calculation else {
                return windows.batch(range, with_key, false);
            };
            let entries = windows.batch(range, true, true)?;
            let splits = calculation
                .evaluate(&entries)?
                .into_array(entries.num_rows())?;
            Ok(RecordBatch::try_from_iter_with_nullable([
                (SPLIT_ID_COLUMN, splits, true),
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

    /// Windows by position. `as_entries` names the columns as the stored plan
    /// does, for a split expression to refer to.
    fn batch(&self, range: Range<u64>, with_key: bool, as_entries: bool) -> Result<RecordBatch> {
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
        let num_windows = starts.len();
        let starts = Arc::new(UInt64Array::from(starts)) as ArrayRef;
        let mut columns = if as_entries {
            let lengths = UInt64Array::from_value(self.length, num_windows);
            vec![
                (WINDOW_START_COL, starts),
                (WINDOW_LENGTH_COL, Arc::new(lengths) as ArrayRef),
            ]
        } else {
            vec![(ROW_ID, starts)]
        };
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

/// Windows listed in a table, one per row.
pub(super) struct ListedWindows {
    /// The listing, pinned to the version the windows were read from.
    pub table: Table,
    /// Ascending; the other arrays are in the same order.
    row_ids: UInt64Array,
    starts: ArrayRef,
    lengths: ArrayRef,
}

impl ListedWindows {
    async fn load(
        base_table: &Table,
        table: Table,
        start: &str,
        length: &str,
        scan: &ScanOptions,
    ) -> Result<Self> {
        let snapshot = table.base_table().snapshot_at_current_version().await?;
        let table = snapshot.map_or(table, Table::from);
        let schema = table.schema().await?;
        // A column name is not always a valid SQL identifier as written.
        let sql = |name: &str| match schema.field_with_name(name) {
            Ok(_) => format!("`{name}`"),
            Err(_) => name.to_string(),
        };
        let columns = vec![
            (ROW_ID.to_string(), ROW_ID.to_string()),
            (WINDOW_START_COL.to_string(), sql(start)),
            (WINDOW_LENGTH_COL.to_string(), sql(length)),
        ];
        let rows = scan
            .apply(table.query().select(Select::Dynamic(columns)))
            .execute()
            .await?;
        let schema = rows.schema();
        let batches = rows.try_collect::<Vec<_>>().await?;
        let mut windows = arrow::compute::concat_batches(&schema, &batches)?;
        if windows.num_rows() == 0 {
            return Err(invalid("no windows: the table of windows is empty".into()));
        }
        let row_ids = windows[ROW_ID].as_primitive::<UInt64Type>();
        if !row_ids.values().is_sorted() {
            let order = arrow_ord::sort::sort_to_indices(row_ids, None, None)?;
            windows = arrow_select::take::take_record_batch(&windows, &order)?;
        }

        let to_offsets = |column: &str| -> Result<UInt64Array> {
            let data_type = windows[column].data_type();
            if !data_type.is_integer() {
                return Err(invalid(format!(
                    "{column} must be an integer, got {data_type}; round or cast it in the SQL \
                     expression, for example `CAST(round(seconds * 30) AS BIGINT)`"
                )));
            }
            let options = arrow_cast::CastOptions {
                safe: false,
                ..Default::default()
            };
            let values =
                arrow_cast::cast_with_options(&windows[column], &DataType::UInt64, &options)
                    .map_err(|e| {
                        invalid(format!("{column} must be a non-negative integer: {e}"))
                    })?;
            if values.null_count() > 0 {
                return Err(invalid(format!("{column} must not be null")));
            }
            Ok(values.as_primitive::<UInt64Type>().clone())
        };
        let starts = to_offsets(WINDOW_START_COL)?;
        let lengths = to_offsets(WINDOW_LENGTH_COL)?;
        let num_rows = base_table.count_base_rows(None, None).await? as u64;
        for (start, length) in starts.values().iter().zip(lengths.values()) {
            if *length == 0 {
                return Err(invalid(format!("the window at offset {start} has no rows")));
            }
            if start.checked_add(*length).is_none_or(|end| end > num_rows) {
                return Err(invalid(format!(
                    "the window at offset {start} with {length} rows reaches past the end of \
                     the base table, which has {num_rows} rows"
                )));
            }
        }
        Ok(Self {
            table,
            row_ids: windows[ROW_ID].as_primitive::<UInt64Type>().clone(),
            starts: Arc::new(starts),
            lengths: Arc::new(lengths),
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::types::Int32Type;
    use arrow_array::{Float64Array, Int32Array, Int64Array, StringArray};

    use super::super::builder::{PermutationBuilder, ShuffleStrategy};
    use super::super::reader::PermutationReader;
    use super::super::split::SplitSizes;
    use super::*;
    use crate::connect;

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

    /// (start, length, split) of every entry.
    async fn entries(plan: &Table) -> Vec<(u64, u64, String)> {
        let batches = plan.query().execute().await.unwrap();
        let batches = batches.try_collect::<Vec<_>>().await.unwrap();
        batches
            .iter()
            .flat_map(|batch| {
                (0..batch.num_rows()).map(|row| {
                    let number = |name: &str| batch[name].as_primitive::<UInt64Type>().value(row);
                    (
                        number(WINDOW_START_COL),
                        number(WINDOW_LENGTH_COL),
                        array_value_to_string(&batch[SPLIT_ID_COLUMN], row).unwrap(),
                    )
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
        let expected = [0, 3, 6, 13, 16].map(|start| (start, 4, "0".to_string()));
        assert_eq!(entries(&plan).await, expected);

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
            .map(|(start, _, split)| (start / 9, split.clone()))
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
        for (start, _, split) in entries(&calculated).await {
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
    }

    #[tokio::test]
    async fn windows_from_a_table() {
        let table = frames(&[10, 3, 8]).await;
        let db = connect("memory://").execute().await.unwrap();
        let int = |values: Vec<i64>| Arc::new(Int64Array::from(values)) as ArrayRef;
        let listing = |from: Vec<i64>, to: Vec<i64>| {
            let kept = int((0..from.len() as i64).map(|i| i % 2).collect());
            RecordBatch::try_from_iter([("from", int(from)), ("To", int(to)), ("odd", kept)])
                .unwrap()
        };
        let create =
            async |name: &str, batch| db.create_table(name, batch).execute().await.unwrap();

        let good = create("good", listing(vec![10, 0, 13, 5], vec![13, 10, 21, 9])).await;
        let spec = WindowSpec::from_table(good, "from", "`To` - `from`");
        let plan = PermutationBuilder::new(table.clone())
            .with_windows(spec)
            .with_filter("`from` != 13".into())
            .with_split_strategy(
                SplitStrategy::Calculated {
                    calculation: "odd".into(),
                },
                None,
            )
            .build()
            .await
            .unwrap();
        let entry = |start, length, split: &str| (start, length, split.to_string());
        assert_eq!(
            entries(&plan).await,
            [entry(10, 3, "0"), entry(0, 10, "1"), entry(5, 4, "1"),]
        );

        for (name, from, to, message) in [
            ("past", 15, 22, "past the end"),
            ("empty", 5, 5, "no rows"),
            ("negative", -1, 5, "non-negative"),
        ] {
            let bad = create(name, listing(vec![from], vec![to])).await;
            let spec = WindowSpec::from_table(bad, "from", "`To` - `from`");
            let error = PermutationBuilder::new(table.clone())
                .with_windows(spec)
                .build()
                .await
                .map(|_| ())
                .unwrap_err()
                .to_string();
            assert!(error.contains(message), "{name}: {error}");
        }
    }

    #[tokio::test]
    async fn listed_windows_must_be_integers() {
        let table = frames(&[20]).await;
        let db = connect("memory://").execute().await.unwrap();
        let seconds = Arc::new(Float64Array::from(vec![0.29])) as ArrayRef;
        let frame = Arc::new(Int64Array::from(vec![4])) as ArrayRef;
        let listing = RecordBatch::try_from_iter([("seconds", seconds), ("frame", frame)]).unwrap();
        let listing = db.create_table("listing", listing).execute().await.unwrap();
        let build = |start: &str, length: &str| {
            PermutationBuilder::new(table.clone())
                .with_windows(WindowSpec::from_table(listing.clone(), start, length))
                .build()
        };

        for (start, length, column) in [
            ("seconds * 10", "frame", "window_start"),
            ("frame", "seconds * 10", "window_length"),
        ] {
            let error = build(start, length).await.map(|_| ()).unwrap_err();
            assert!(matches!(error, Error::InvalidInput { .. }), "{error:?}");
            let error = error.to_string();
            assert!(
                error.contains(column) && error.contains("round or cast"),
                "{error}"
            );
        }

        let plan = build("CAST(round(seconds * 10) AS BIGINT)", "frame").await;
        let [(start, length, _)] = entries(&plan.unwrap()).await.try_into().unwrap();
        assert_eq!((start, length), (3, 4));
    }

    #[tokio::test]
    async fn reader_returns_one_batch_per_window_of_the_pinned_version() {
        let table = frames(&[10, 3, 8]).await;
        let plan = PermutationBuilder::new(table.clone())
            .with_windows(WindowSpec::fixed_by_key(4, 2, "episode"))
            .build()
            .await
            .unwrap();
        table.delete("t < 5").await.unwrap();

        let reader = PermutationReader::try_from_tables(
            table.base_table().clone(),
            plan.base_table().clone(),
            0,
        )
        .await
        .unwrap();
        assert!(reader.is_windowed());
        // ep0: 0, 2, 4, 6; ep2: 13, 15, 17
        assert_eq!(reader.count_rows(), 7);
        let read = async |reader: &PermutationReader, positions: &[u64]| {
            let windows = reader
                .take_windows(positions, Select::columns(&["t"]))
                .await?;
            Ok::<_, Error>(
                windows
                    .iter()
                    .map(|window| window["t"].as_primitive::<Int32Type>().values().to_vec())
                    .collect::<Vec<_>>(),
            )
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
        assert!(read(&reader, &[7]).await.is_err());
        assert!(reader.take_offsets(&[0], Select::All).await.is_err());

        let part = reader.with_offset(5).await.unwrap();
        let part = part.with_limit(1).await.unwrap();
        assert_eq!(part.count_rows(), 1);
        assert_eq!(read(&part, &[0]).await.unwrap(), [[15, 16, 17, 18]]);
        assert!(read(&part, &[1]).await.is_err());
    }
}
