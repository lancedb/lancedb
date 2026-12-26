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
use futures::TryStreamExt;
use futures::future::try_join_all;
use lance_core::datatypes::parse_field_path;
use lance_datafusion::planner::Planner;
use serde::{Deserialize, Serialize};

use super::{concat_column, contiguous, invalid, rows_to_windows, window_schema};
use crate::Result;
use crate::expr::expr_to_sql_string;
use crate::query::Select;
use crate::table::{BaseTable, TakeRangesRequest};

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

/// How to read the output columns of a selection.
pub struct Projection<'a> {
    pub reads: Vec<Read<'a>>,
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

    pub fn project(&self, base: SchemaRef, selection: Select) -> Result<Projection<'_>> {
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
        let mut outputs = Vec::with_capacity(columns.len());
        let mut read_offsets: Vec<Option<&[i64]>> = Vec::new();
        let mut read_columns: Vec<Vec<(String, String)>> = Vec::new();
        for (name, source) in columns {
            if let Some(offsets) = self.mask(&source) {
                outputs.push(Output::Mask { name, offsets });
                continue;
            }
            let offsets = self.window(&planner, &base, &source)?;
            let read = match read_offsets.iter().position(|other| *other == offsets) {
                Some(read) => read,
                None => {
                    read_offsets.push(offsets);
                    read_columns.push(Vec::new());
                    read_offsets.len() - 1
                }
            };
            read_columns[read].push((name.clone(), source));
            outputs.push(Output::Column { read, name });
        }
        let reads = read_offsets.into_iter().zip(read_columns);
        let reads = reads.map(|(offsets, columns)| Read {
            offsets,
            select: if is_sql {
                Select::Dynamic(columns)
            } else {
                Select::Columns(columns.into_iter().map(|(name, _)| name).collect())
            },
        });
        Ok(Projection {
            reads: reads.collect(),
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
        let read_ranges = async |ranges| {
            let request = TakeRangesRequest {
                ranges,
                select: self.select.clone(),
                use_rte: Some(false),
            };
            let stream = base_table.take_ranges(request).await?;
            let schema = stream.schema();
            Ok::<_, crate::Error>((schema, stream.try_collect::<Vec<_>>().await?))
        };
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
        let mut rows = wanted.clone();
        rows.sort_unstable();
        rows.dedup();
        let (schema, batches) = read_ranges(contiguous(&rows).collect()).await?;
        // Text and binary values get 64-bit offsets before they are repeated.
        let length = offsets.len() as i32;
        let wide = Arc::new(super::wide_schema(&schema));
        let batch = concat_rows(wide, &batches, anchors.len())?;
        let windows = wanted
            .chunks(offsets.len())
            .map(|window| {
                let positions = window.iter().map(|row| {
                    let position = rows.binary_search(row);
                    position.expect("every wanted row was read") as u64
                });
                let positions = UInt64Array::from_iter_values(positions);
                Ok(arrow_select::take::take_record_batch(&batch, &positions)?)
            })
            .collect::<Result<Vec<_>>>()?;
        rows_to_windows(&schema, &windows, length, anchors.len())
    }
}

/// Join batches into one with the given schema.
fn concat_rows(
    schema: SchemaRef,
    batches: &[RecordBatch],
    num_windows: usize,
) -> Result<RecordBatch> {
    let fields = schema.fields().iter().enumerate();
    let columns = fields
        .map(|(index, field)| concat_column(batches, index, field, num_windows))
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(schema, columns)?)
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
            Output::Mask { name, offsets } => {
                let item = Field::new(Field::LIST_FIELD_DEFAULT_NAME, DataType::Boolean, false);
                let length = offsets.len() as i32;
                Ok(Field::new_fixed_size_list(name, item, length, false))
            }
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
        let [rows, starts, ends] = [WINDOW_ANCHOR_COL, RUN_START_COL, RUN_END_COL]
            .map(|name| entries[name].as_primitive::<UInt64Type>());
        let anchors = (0..entries.num_rows())
            .map(|i| {
                let anchor = Anchor {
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
            .collect::<Result<Vec<_>>>()?;

        let reads = self
            .reads
            .iter()
            .map(|read| read.load(base_table, &anchors));
        let reads = try_join_all(reads).await?;
        let schemas = reads.iter().map(|batch| batch.schema()).collect::<Vec<_>>();
        let schema = self.output_schema(&schemas)?;
        let columns = self.outputs.iter().zip(schema.fields());
        let columns = columns
            .map(|(output, field)| match output {
                Output::Column { read, name } => Ok(reads[*read][name.as_str()].clone()),
                Output::Mask { offsets, .. } => {
                    let DataType::FixedSizeList(item, length) = field.data_type() else {
                        unreachable!("a mask is a fixed-size list");
                    };
                    let mask = anchors
                        .iter()
                        .flat_map(|anchor| offsets.iter().map(|offset| anchor.is_padding(*offset)))
                        .collect::<Vec<_>>();
                    let mask = Arc::new(BooleanArray::from(mask));
                    let lists = FixedSizeListArray::try_new(item.clone(), *length, mask, None)?;
                    Ok(Arc::new(lists) as ArrayRef)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(anchors.len()));
        Ok(RecordBatch::try_new_with_options(
            schema, columns, &options,
        )?)
    }
}
