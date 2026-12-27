// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Windows in which each column has its own offsets from an anchor row.
//!
//! A robot policy may look at the last two states and predict the next 16 actions.
//! Both are read relative to one row, the anchor. An entry of the permutation stores
//! the anchor and the bounds of its run, so a reader can tell which offsets fall
//! outside the run without looking at the key column again.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{
    ArrayRef, BooleanArray, FixedSizeListArray, RecordBatch, RecordBatchOptions, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::future::try_join_all;
use lance_core::datatypes::parse_field_path;
use lance_datafusion::planner::Planner;
use serde::{Deserialize, Serialize};

use super::{
    WindowRows, concat_rows, distinct_offsets, invalid, position_lists, read_ranges,
    rows_to_windows, wide_field, wide_schema, window_schema,
};
use crate::Result;
use crate::expr::expr_to_sql_string;
use crate::query::Select;
use crate::table::BaseTable;

/// Offset of the row a window is relative to, in the base table version the
/// permutation records.
pub const WINDOW_ANCHOR_COL: &str = "window_anchor";
/// Offset of the first row of the anchor's run.
pub const RUN_START_COL: &str = "run_start";
/// Offset after the last row of the anchor's run.
pub const RUN_END_COL: &str = "run_end";
/// Schema metadata of a permutation table: each column's offsets, as JSON.
pub const WINDOW_OFFSETS_CONFIG_KEY: &str = "window_offsets";
/// A column's mask is named by this prefix and the column's name.
pub const PAD_MASK_PREFIX: &str = "pad.time.";

/// What to do with a window that reaches past an end of its run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WindowEnds {
    /// Keep it. The run's first or last row stands in for each missing row, and a
    /// mask column named `pad.time.<column>` is true in those places.
    Pad,
    /// Leave it out.
    Drop,
}

/// The offsets of every column that has a window.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FieldWindows {
    offsets: BTreeMap<String, Vec<i64>>,
    at_ends: WindowEnds,
}

/// An anchor row and the run it belongs to.
struct Anchor {
    row: u64,
    run: Range<u64>,
}

impl Anchor {
    fn target(&self, offset: i64) -> i128 {
        i128::from(self.row) + i128::from(offset)
    }

    /// The anchors of these entries of a permutation table.
    fn from_entries(entries: &RecordBatch) -> Result<Vec<Self>> {
        let [rows, starts, ends] = [WINDOW_ANCHOR_COL, RUN_START_COL, RUN_END_COL]
            .map(|name| entries[name].as_primitive::<UInt64Type>());
        (0..entries.num_rows())
            .map(|i| {
                let anchor = Self {
                    row: rows.value(i),
                    run: starts.value(i)..ends.value(i),
                };
                if anchor.run.contains(&anchor.row) {
                    return Ok(anchor);
                }
                Err(invalid(format!(
                    "Window permutation table has an anchor at offset {} outside its run {:?}",
                    anchor.row, anchor.run
                )))
            })
            .collect()
    }

    fn is_padding(&self, offset: i64) -> bool {
        let target = self.target(offset);
        target < i128::from(self.run.start) || target >= i128::from(self.run.end)
    }

    /// The row to read for an offset, which is the nearest one inside the run.
    fn row_at(&self, offset: i64) -> u64 {
        let last = i128::from(self.run.end) - 1;
        self.target(offset).clamp(self.run.start.into(), last) as u64
    }
}

/// Output columns whose windows have the same offsets, which are read together.
pub struct Read<'a> {
    /// `None` for columns without a window, which have the anchor row's value.
    offsets: Option<&'a [i64]>,
    pub select: Select,
}

enum Output<'a> {
    Column { read: usize, name: String },
    Mask { name: String, offsets: &'a [i64] },
}

fn mask_field(name: &str, offsets: &[i64]) -> Field {
    let item = Field::new(Field::LIST_FIELD_DEFAULT_NAME, DataType::Boolean, false);
    Field::new_fixed_size_list(name, item, offsets.len() as i32, false)
}

/// Which places of each anchor's window are padding.
fn mask_values(anchors: &[Anchor], offsets: &[i64]) -> Result<ArrayRef> {
    let item = Arc::new(Field::new_list_field(DataType::Boolean, false));
    let mask = anchors
        .iter()
        .flat_map(|anchor| offsets.iter().map(|offset| anchor.is_padding(*offset)))
        .collect::<Vec<_>>();
    let mask = Arc::new(BooleanArray::from(mask));
    Ok(Arc::new(FixedSizeListArray::try_new(
        item,
        offsets.len() as i32,
        mask,
        None,
    )?))
}

/// How to read the output columns of a selection.
pub struct Projection<'a> {
    pub reads: Vec<Read<'a>>,
    /// The columns of all the reads, in output order.
    select: Select,
    outputs: Vec<Output<'a>>,
}

impl FieldWindows {
    pub fn new(offsets: BTreeMap<String, Vec<i64>>, at_ends: WindowEnds) -> Self {
        Self { offsets, at_ends }
    }

    /// The windows of a permutation table, or `None` if it has no anchors.
    pub fn from_plan(plan: &Schema) -> Result<Option<Self>> {
        if plan.column_with_name(WINDOW_ANCHOR_COL).is_none() {
            return Ok(None);
        }
        let config = plan.metadata().get(WINDOW_OFFSETS_CONFIG_KEY);
        config
            .and_then(|config| serde_json::from_str::<Self>(config).ok())
            .filter(|windows| windows.offsets.values().all(|offsets| !offsets.is_empty()))
            .map(Some)
            .ok_or_else(|| {
                invalid(format!(
                    "Window permutation table does not record valid {WINDOW_OFFSETS_CONFIG_KEY}"
                ))
            })
    }

    pub fn to_config(&self) -> Result<String> {
        serde_json::to_string(self)
            .map_err(|error| invalid(format!("could not record the window offsets: {error}")))
    }

    pub fn validate(&self, base: &Schema) -> Result<()> {
        if self.offsets.is_empty() {
            return Err(invalid(
                "window offsets must name at least one column".into(),
            ));
        }
        for (column, offsets) in &self.offsets {
            if base.column_with_name(column).is_none() {
                return Err(invalid(format!(
                    "window offsets name column '{column}', which the table does not have"
                )));
            }
            if offsets.is_empty() || offsets.len() > i32::MAX as usize {
                return Err(invalid(format!(
                    "column '{column}' must have between 1 and {} window offsets, got {}",
                    i32::MAX,
                    offsets.len()
                )));
            }
        }
        Ok(())
    }

    /// The rows a run needs to have a window, and how many of them come before the
    /// first anchor whose window is kept. Every `stride`-th row of a run is an anchor.
    pub fn extent(&self, stride: u64) -> (u64, u64) {
        if self.at_ends == WindowEnds::Pad {
            return (1, 0);
        }
        let offsets = || self.offsets.values().flatten().copied();
        let before = offsets().min().unwrap_or(0).min(0).unsigned_abs();
        let before = before.next_multiple_of(stride);
        let after = offsets().max().unwrap_or(0).max(0) as u64;
        (before.saturating_add(after).saturating_add(1), before)
    }

    /// The offsets of the mask that `source` names, if it names one.
    fn mask(&self, source: &str) -> Option<&[i64]> {
        let column = source.strip_prefix(PAD_MASK_PREFIX)?;
        let offsets = self.offsets.get(column)?;
        (self.at_ends == WindowEnds::Pad).then_some(offsets)
    }

    /// The offsets of an output column, given the name or SQL it is read with.
    fn window(&self, planner: &Planner, base: &Schema, source: &str) -> Result<Option<&[i64]>> {
        if base.column_with_name(source).is_some() {
            return Ok(self.offsets.get(source).map(Vec::as_slice));
        }
        let inputs = Planner::column_names_in_expr(&planner.parse_expr(source)?);
        let columns = inputs
            .iter()
            .map(|input| Ok(parse_field_path(input)?.swap_remove(0)))
            .collect::<Result<Vec<_>>>()?;
        let mut windows = columns.iter().map(|column| {
            let same_name = |(name, _): &(&String, &Vec<i64>)| name.eq_ignore_ascii_case(column);
            // SQL may write a column's name in another case.
            let offsets = match base.column_with_name(column) {
                Some(_) => self.offsets.get(column),
                None => self
                    .offsets
                    .iter()
                    .find(same_name)
                    .map(|(_, offsets)| offsets),
            };
            offsets.map(Vec::as_slice)
        });
        let first = windows.next().flatten();
        if windows.any(|window| window != first) {
            return Err(invalid(format!(
                "'{source}' combines columns whose windows have different offsets"
            )));
        }
        Ok(first)
    }

    /// The offsets of a column given by its field path, which is not SQL.
    fn path_window(&self, base: &Schema, path: &str) -> Result<Option<&[i64]>> {
        let offsets = if base.column_with_name(path).is_some() {
            self.offsets.get(path)
        } else {
            self.offsets.get(&parse_field_path(path)?.swap_remove(0))
        };
        Ok(offsets.map(Vec::as_slice))
    }

    pub fn project(&self, base: SchemaRef, selection: Select) -> Result<Projection<'_>> {
        self.project_with_positions(base, selection, &[])
    }

    /// Project extra window positions without reading the corresponding columns.
    pub fn project_with_positions(
        &self,
        base: SchemaRef,
        selection: Select,
        positions: &[String],
    ) -> Result<Projection<'_>> {
        let names = |names: Vec<String>| names.into_iter().map(|name| (name.clone(), name));
        let (columns, is_sql) = match selection {
            Select::All => {
                let mut all = base
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect::<Vec<_>>();
                if self.at_ends == WindowEnds::Pad {
                    all.extend(self.offsets.keys().map(|c| format!("{PAD_MASK_PREFIX}{c}")));
                }
                (names(all).collect(), false)
            }
            Select::Columns(columns) => (names(columns).collect::<Vec<_>>(), false),
            Select::Dynamic(columns) => (columns, true),
            Select::Expr(columns) => {
                let to_sql = |(name, expr)| Ok((name, expr_to_sql_string(&expr)?));
                let columns = columns.into_iter().map(to_sql).collect::<Result<_>>()?;
                (columns, true)
            }
        };

        let planner = Planner::new(base.clone());
        let to_select = |columns: Vec<(String, String)>| {
            if is_sql {
                Select::Dynamic(columns)
            } else {
                Select::Columns(columns.into_iter().map(|(name, _)| name).collect())
            }
        };
        let mut outputs = Vec::with_capacity(columns.len());
        let mut all_columns = Vec::with_capacity(columns.len());
        let mut read_offsets: Vec<Option<&[i64]>> = Vec::new();
        let mut read_columns: Vec<Vec<(String, String)>> = Vec::new();
        let columns = columns
            .into_iter()
            .map(|(name, source)| (name, Some(source)));
        for (name, source) in columns.chain(positions.iter().cloned().map(|name| (name, None))) {
            let offsets = if let Some(source) = &source {
                if let Some(offsets) = self.mask(source) {
                    outputs.push(Output::Mask { name, offsets });
                    continue;
                }
                self.window(&planner, &base, source)?
            } else {
                self.path_window(&base, &name)?
            };
            let read = match read_offsets.iter().position(|other| *other == offsets) {
                Some(read) => read,
                None => {
                    read_offsets.push(offsets);
                    read_columns.push(Vec::new());
                    read_offsets.len() - 1
                }
            };
            if let Some(source) = source {
                all_columns.push((name.clone(), source.clone()));
                read_columns[read].push((name.clone(), source));
            }
            outputs.push(Output::Column { read, name });
        }
        // The blob reader needs row IDs for the union of the projected windows.
        // Only an explicitly selected row ID needs its own anchor positions.
        if !positions.is_empty() && !all_columns.iter().any(|(name, _)| name == "_rowid") {
            all_columns.push(("_rowid".into(), "_rowid".into()));
        }
        let reads = read_offsets.into_iter().zip(read_columns);
        let reads = reads.map(|(offsets, columns)| Read {
            offsets,
            select: to_select(columns),
        });
        Ok(Projection {
            reads: reads.collect(),
            select: to_select(all_columns),
            outputs,
        })
    }
}

impl Read<'_> {
    /// The schema this read returns, given the schema of the rows it reads.
    fn schema(&self, rows: &SchemaRef) -> SchemaRef {
        match self.offsets {
            Some(offsets) => window_schema(rows, offsets.len() as i32),
            None => rows.clone(),
        }
    }

    async fn load(&self, base_table: &dyn BaseTable, anchors: &[Anchor]) -> Result<RecordBatch> {
        let read_ranges = |ranges| read_ranges(base_table, ranges, self.select.clone());
        let Some(offsets) = self.offsets else {
            let ranges = anchors.iter().map(|anchor| anchor.row..anchor.row + 1);
            let (schema, batches) = read_ranges(ranges.collect()).await?;
            return concat_rows(schema, &batches, anchors.len());
        };

        let wanted = anchors
            .iter()
            .flat_map(|anchor| offsets.iter().map(|offset| anchor.row_at(*offset)))
            .collect::<Vec<_>>();
        // Windows overlap and padding repeats a row, but each row is read once.
        let (ranges, positions) = distinct_offsets(&wanted);
        let (schema, batches) = read_ranges(ranges).await?;
        // Text and binary values get 64-bit offsets before they are repeated.
        let length = offsets.len() as i32;
        let wide = Arc::new(wide_schema(&schema));
        let batch = concat_rows(wide, &batches, anchors.len())?;
        let windows = positions
            .chunks(offsets.len())
            .map(|positions| {
                let positions = UInt64Array::from(positions.to_vec());
                Ok(arrow_select::take::take_record_batch(&batch, &positions)?)
            })
            .collect::<Result<Vec<_>>>()?;
        rows_to_windows(&schema, &windows, length, anchors.len())
    }
}

impl Projection<'_> {
    /// The output schema, given the schema of the rows each read returns.
    pub fn schema(&self, rows: &[SchemaRef]) -> Result<SchemaRef> {
        let reads = self.reads.iter().zip(rows);
        self.output_schema(
            &reads
                .map(|(read, rows)| read.schema(rows))
                .collect::<Vec<_>>(),
        )
    }

    fn output_schema(&self, reads: &[SchemaRef]) -> Result<SchemaRef> {
        let field = |output: &Output| match output {
            Output::Column { read, name } => Ok(reads[*read].field_with_name(name)?.clone()),
            Output::Mask { name, offsets } => Ok(mask_field(name, offsets)),
        };
        let fields = self.outputs.iter().map(field).collect::<Result<Vec<_>>>()?;
        let metadata = reads.first().map(|schema| schema.metadata().clone());
        let metadata = metadata.unwrap_or_default();
        Ok(Arc::new(Schema::new_with_metadata(fields, metadata)))
    }

    /// Read one row per entry of the permutation.
    pub async fn load(
        &self,
        base_table: &dyn BaseTable,
        entries: &RecordBatch,
    ) -> Result<RecordBatch> {
        let anchors = Anchor::from_entries(entries)?;
        let reads = self
            .reads
            .iter()
            .map(|read| read.load(base_table, &anchors));
        let reads = try_join_all(reads).await?;
        let schemas = reads.iter().map(|batch| batch.schema()).collect::<Vec<_>>();
        let schema = self.output_schema(&schemas)?;
        let columns = self.outputs.iter().map(|output| match output {
            Output::Column { read, name } => Ok(reads[*read][name.as_str()].clone()),
            Output::Mask { offsets, .. } => mask_values(&anchors, offsets),
        });
        let columns = columns.collect::<Result<Vec<_>>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(anchors.len()));
        Ok(RecordBatch::try_new_with_options(
            schema, columns, &options,
        )?)
    }

    /// Like [`Self::load`], but read and return each distinct row once.
    pub async fn load_rows(
        &self,
        base_table: &dyn BaseTable,
        entries: &RecordBatch,
    ) -> Result<WindowRows> {
        if self.reads.is_empty() {
            return Err(invalid(
                "shared rows need at least one column of the table, not only masks".into(),
            ));
        }
        let anchors = Anchor::from_entries(entries)?;
        // The rows of every window of each read, one read after the other
        let mut wanted = Vec::new();
        let mut ends = Vec::with_capacity(self.reads.len());
        for read in &self.reads {
            // A column without offsets has the anchor row's value.
            let offsets = read.offsets.unwrap_or(&[0]);
            let rows = anchors.iter();
            wanted.extend(rows.flat_map(|anchor| offsets.iter().map(|o| anchor.row_at(*o))));
            ends.push(wanted.len());
        }
        let (ranges, positions) = distinct_offsets(&wanted);
        let (schema, batches) = read_ranges(base_table, ranges, self.select.clone()).await?;

        let has_window = |field: &Field| {
            self.outputs.iter().any(|output| {
                matches!(output, Output::Column { read, name }
                    if name == field.name() && self.reads[*read].offsets.is_some())
            })
        };
        let fields = schema.fields().iter().map(|field| match has_window(field) {
            true => wide_field(field),
            false => field.as_ref().clone(),
        });
        let fields = fields.collect::<Vec<_>>();
        let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
        let rows = concat_rows(Arc::new(schema), &batches, anchors.len())?;

        let mut fields = Vec::with_capacity(self.outputs.len());
        let mut columns = Vec::with_capacity(self.outputs.len());
        for output in &self.outputs {
            match output {
                Output::Column { read, name } => {
                    let start = read.checked_sub(1).map_or(0, |before| ends[before]);
                    let positions = &positions[start..ends[*read]];
                    let positions = match self.reads[*read].offsets {
                        Some(offsets) => position_lists(positions, offsets.len() as i32)?,
                        None => Arc::new(UInt64Array::from(positions.to_vec())) as ArrayRef,
                    };
                    fields.push(Field::new(name, positions.data_type().clone(), false));
                    columns.push(positions);
                }
                Output::Mask { name, offsets } => {
                    fields.push(mask_field(name, offsets));
                    columns.push(mask_values(&anchors, offsets)?);
                }
            }
        }
        let windows = Arc::new(Schema::new(fields));
        let options = RecordBatchOptions::new().with_row_count(Some(anchors.len()));
        let windows = RecordBatch::try_new_with_options(windows, columns, &options)?;
        Ok(WindowRows { rows, windows })
    }
}
