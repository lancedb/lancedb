// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Row ID-based views for LanceDB tables
//!
//! This module provides functionality for creating views that are based on specific row IDs.
//! The `IdView` allows you to create a virtual table that contains only
//! the rows from a source table that correspond to row IDs stored in a separate table.

mod payload;

use crate::arrow::{SendableRecordBatchStream, SimpleRecordBatchStream};
use crate::dataloader::permutation::builder::{
    BASE_BRANCH_CONFIG_KEY, BASE_VERSION_CONFIG_KEY, SRC_ROW_ID_COL,
};
use crate::dataloader::permutation::split::SPLIT_ID_COLUMN;
use crate::dataloader::permutation::window::{
    WINDOW_START_COL, WindowRows, Windows, load_fixed, load_fixed_rows, window_schema,
};
use crate::error::Error;
use crate::query::{
    ExecutableQuery, QueryBase, QueryExecutionOptions, QueryFilter, QueryRequest, Select,
};
use crate::table::snapshot::unidentified_error;
use crate::table::take_ranges::collect_batch;
use crate::table::{AnyQuery, BaseTable, Filter, NativeTableExt, SnapshotId, TakeRangesRequest};
use crate::{Result, Table};
use arrow::array::AsArray;
use arrow::datatypes::UInt64Type;
use arrow_array::{Array, ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::{DataType, SchemaRef};
use futures::future::try_join_all;
use futures::{StreamExt, TryStreamExt, stream};
use lance::dataset::refs::MAIN_BRANCH;
use lance_core::{ROW_ID, ROW_OFFSET};
use std::sync::Arc;

/// Reads a permutation of a source table based on row IDs stored in a separate table
///
/// If the permutation is made of [windows](super::window), it reads one row per
/// window. Every column is then a fixed-size list with the window's values, and
/// lengths, offsets, and batch sizes count windows. Text and binary values use
/// 64-bit offsets, except inside lists, maps and extension types such as JSON.
/// Those keep 32-bit offsets, and a batch that needs more is an error.
///
/// If the windows have [offsets for each column](super::window::WindowSpec::offsets),
/// only those columns are lists. The others have the anchor row's value.
#[derive(Clone)]
pub struct PermutationReader {
    base_table: Arc<dyn BaseTable>,
    base_only: bool,
    permutation_table: Option<Arc<dyn BaseTable>>,
    offset: Option<u64>,
    limit: Option<u64>,
    available_rows: u64,
    split: u64,
    // How to read an entry, if the permutation's entries are windows rather than rows.
    windows: Option<Windows>,
    // Row IDs, or the columns that locate windows, in split and skip/take order; the
    // index of a row in this batch is its offset.
    entries_by_offset: Arc<tokio::sync::Mutex<Option<RecordBatch>>>,
}

impl std::fmt::Debug for PermutationReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "PermutationReader(base={}, permutation={}, split={}, offset={:?}, limit={:?})",
            self.base_table.name(),
            self.permutation_table
                .as_ref()
                .map(|t| t.name())
                .unwrap_or("--"),
            self.split,
            self.offset,
            self.limit,
        )
    }
}

impl PermutationReader {
    /// Create a new PermutationReader
    pub async fn inner_new(
        base_table: Arc<dyn BaseTable>,
        permutation_table: Option<Arc<dyn BaseTable>>,
        split: u64,
    ) -> Result<Self> {
        Self::open(base_table, permutation_table, split, false).await
    }

    async fn open(
        base_table: Arc<dyn BaseTable>,
        permutation_table: Option<Arc<dyn BaseTable>>,
        split: u64,
        strict: bool,
    ) -> Result<Self> {
        let windows = match &permutation_table {
            Some(plan) => Windows::from_plan(plan.schema().await?.as_ref())?,
            None => None,
        };
        let (base_table, base_only) = match &permutation_table {
            Some(permutation_table) => {
                Self::pin_base_table(base_table, permutation_table, strict).await?
            }
            None => (base_table.checkout_current().await?, false),
        };
        let mut slf = Self {
            base_table,
            base_only,
            permutation_table,
            offset: None,
            limit: None,
            available_rows: 0,
            split,
            windows,
            entries_by_offset: Arc::new(tokio::sync::Mutex::new(None)),
        };
        slf.validate().await?;
        // Calculate the number of available rows
        slf.available_rows = slf.verify_limit_offset(None, None).await?;
        if slf.available_rows == 0 {
            return Err(Error::InvalidInput {
                message: "No rows found in the permutation table for the given split".to_string(),
            });
        }
        Ok(slf)
    }

    /// Pins the base table to the version the permutation was built against.
    /// Permutations written before that was recorded carry no key and stay unpinned.
    ///
    /// If the permutation also records the commit, reads fail instead of
    /// returning rows of a table or branch that was created again since. If
    /// `strict`, they also fail if that cannot be verified.
    async fn pin_base_table(
        base_table: Arc<dyn BaseTable>,
        permutation_table: &Arc<dyn BaseTable>,
        strict: bool,
    ) -> Result<(Arc<dyn BaseTable>, bool)> {
        let schema = permutation_table.schema().await?;
        let Some(raw) = schema.metadata.get(BASE_VERSION_CONFIG_KEY) else {
            if strict {
                return Err(unidentified_error(base_table.name()));
            }
            return Ok((base_table, false));
        };
        let version = raw.parse::<u64>().map_err(|e| Error::InvalidInput {
            message: format!(
                "Permutation table has an unreadable {} of {:?}: {}",
                BASE_VERSION_CONFIG_KEY, raw, e
            ),
        })?;
        // The recorded branch, not the handle's: a worker reopens by name and lands
        // on main, and version numbers are per-branch.
        let branch = schema
            .metadata
            .get(BASE_BRANCH_CONFIG_KEY)
            .map(String::as_str)
            .unwrap_or(MAIN_BRANCH);
        let recorded = SnapshotId::from_metadata(&schema.metadata)?;
        if strict && recorded.is_none() {
            return Err(unidentified_error(base_table.name()));
        }
        let require = async |snapshot: Arc<dyn BaseTable>| match &recorded {
            Some(id) => snapshot.require_snapshot(version, id, strict).await,
            None => Ok(snapshot),
        };
        if let Some(native) = base_table.as_native()
            && native.dataset.time_travel_version() == Some(version)
            && native.current_branch().as_deref().unwrap_or(MAIN_BRANCH) == branch
        {
            // The caller may have verified this exact manifest already.
            // Copy the pin without resolving the reusable branch/version again.
            let snapshot = base_table.checkout_current().await?;
            if snapshot.version().await? == version
                && snapshot.current_branch().as_deref().unwrap_or(MAIN_BRANCH) == branch
            {
                return Ok((require(snapshot).await?, true));
            }
        }
        let snapshot = base_table
            .checkout_branch_version(branch, Some(version))
            .await?;
        Ok((require(snapshot).await?, true))
    }

    pub async fn try_from_tables(
        base_table: Arc<dyn BaseTable>,
        permutation_table: Arc<dyn BaseTable>,
        split: u64,
    ) -> Result<Self> {
        Self::inner_new(base_table, Some(permutation_table), split).await
    }

    /// Like [`Self::try_from_tables`], but every read has to confirm that it
    /// reached the snapshot the permutation was built for.
    ///
    /// Both fail with [`Error::SnapshotVerification`] if the base table turns out
    /// to have been dropped and created again, or to be stored at a different
    /// location. This one also fails if a server does not say which snapshot it
    /// read, or if the permutation does not record one or was built through the
    /// other kind of access (directly, or through a server), instead of relying on the
    /// version number.
    pub async fn try_from_tables_strict(
        base_table: Arc<dyn BaseTable>,
        permutation_table: Arc<dyn BaseTable>,
        split: u64,
    ) -> Result<Self> {
        Self::open(base_table, Some(permutation_table), split, true).await
    }

    /// A reader over the base table in storage order, with no permutation.
    /// Construction pins the selected version before counting its rows.
    ///
    /// Reads fail with [`Error::SnapshotVerification`] once they reach a table
    /// that replaced it. If a namespace runs the queries and a branch was deleted
    /// and recreated, they fail with [`Error::Lance`] instead.
    pub async fn identity(base_table: Arc<dyn BaseTable>) -> Result<Self> {
        // A pinned native handle keeps the manifest it opened, and checks the
        // answers of a namespace that runs its queries. Other tables have to ask
        // the server which snapshot it read.
        let base_table = match base_table.as_native() {
            Some(_) => base_table,
            None => base_table
                .identified_snapshot(false)
                .await?
                .unwrap_or(base_table),
        };
        Self::inner_new(base_table, None, 0).await
    }

    /// Like [`Self::identity`], for the snapshot that [`Self::identity_snapshot`]
    /// returned earlier, maybe in another process.
    #[doc(hidden)]
    pub async fn identity_at(
        base_table: Arc<dyn BaseTable>,
        version: u64,
        branch: Option<&str>,
        id: &SnapshotId,
    ) -> Result<Self> {
        let base_table = base_table
            .checkout_branch_version(branch.unwrap_or(MAIN_BRANCH), Some(version))
            .await?
            .require_snapshot(version, id, false)
            .await?;
        Self::inner_new(base_table, None, 0).await
    }

    /// The version, branch and commit that this reader's offsets count rows of.
    ///
    /// `None` for a permutation, which records them itself, and if nothing
    /// identifies the commit.
    #[doc(hidden)]
    pub async fn identity_snapshot(&self) -> Result<Option<(u64, Option<String>, SnapshotId)>> {
        if self.permutation_table.is_some() {
            return Ok(None);
        }
        let Some(version) = self.base_table.checked_out_version().await? else {
            return Ok(None);
        };
        let id = self.base_table.snapshot_id().await?;
        Ok(id.map(|id| (version, self.base_table.current_branch(), id)))
    }

    /// Validates the limit and offset and returns the number of rows that will be read
    fn validate_limit_offset(
        limit: Option<u64>,
        offset: Option<u64>,
        available_rows: u64,
    ) -> Result<u64> {
        match (limit, offset) {
            (Some(limit), Some(offset)) => {
                if offset > available_rows || limit > available_rows - offset {
                    Err(Error::InvalidInput {
                        message: "Offset + limit is greater than the number of rows in the permutation table"
                            .to_string(),
                    })
                } else {
                    Ok(limit)
                }
            }
            (None, Some(offset)) => {
                if offset > available_rows {
                    Err(Error::InvalidInput {
                        message:
                            "Offset is greater than the number of rows in the permutation table"
                                .to_string(),
                    })
                } else {
                    Ok(available_rows - offset)
                }
            }
            (Some(limit), None) => {
                if limit > available_rows {
                    Err(Error::InvalidInput {
                        message:
                            "Limit is greater than the number of rows in the permutation table"
                                .to_string(),
                    })
                } else {
                    Ok(limit)
                }
            }
            (None, None) => Ok(available_rows),
        }
    }

    /// The permutation reads the base table only, so rows that are still in the
    /// RTE do not count.
    async fn count_base_rows(&self) -> Result<u64> {
        let table = Table::from(self.base_table.clone());
        Ok(table.count_base_rows(None, None).await? as u64)
    }

    async fn verify_limit_offset(&self, limit: Option<u64>, offset: Option<u64>) -> Result<u64> {
        let available_rows = if let Some(permutation_table) = &self.permutation_table {
            permutation_table
                .count_rows(Some(Filter::Sql(format!(
                    "{} = {}",
                    SPLIT_ID_COLUMN, self.split
                ))))
                .await? as u64
        } else {
            self.count_base_rows().await?
        };
        Self::validate_limit_offset(limit, offset, available_rows)
    }

    pub async fn with_offset(mut self, offset: u64) -> Result<Self> {
        let available_rows = self.verify_limit_offset(self.limit, Some(offset)).await?;
        self.offset = Some(offset);
        self.available_rows = available_rows;
        self.entries_by_offset = Arc::new(tokio::sync::Mutex::new(None));
        Ok(self)
    }

    pub async fn with_limit(mut self, limit: u64) -> Result<Self> {
        let available_rows = self.verify_limit_offset(Some(limit), self.offset).await?;
        self.available_rows = available_rows;
        self.limit = Some(limit);
        self.entries_by_offset = Arc::new(tokio::sync::Mutex::new(None));
        Ok(self)
    }

    /// The permutation table's columns that say what each entry reads.
    fn entry_columns(&self) -> &'static [&'static str] {
        match &self.windows {
            Some(windows) => windows.entry_columns(),
            None => &[SRC_ROW_ID_COL],
        }
    }

    async fn validate(&self) -> Result<()> {
        if let Some(permutation_table) = &self.permutation_table {
            let schema = permutation_table.schema().await?;
            // Offsets mean nothing without the version they were taken from.
            if self.windows.is_some() && !self.base_only {
                return Err(Error::InvalidInput {
                    message: format!(
                        "Window permutation table does not record the {BASE_VERSION_CONFIG_KEY} \
                         its windows refer to"
                    ),
                });
            }
            for entry_column in self.entry_columns() {
                let Some((_, entry_field)) = schema.column_with_name(entry_column) else {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "Permutation table must contain a column named {entry_column}"
                        ),
                    });
                };
                if entry_field.data_type() != &DataType::UInt64 {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "Permutation column '{}' must have type UInt64, got {}",
                            entry_column,
                            entry_field.data_type()
                        ),
                    });
                }
            }
            if schema.column_with_name(SPLIT_ID_COLUMN).is_none() {
                return Err(Error::InvalidInput {
                    message: "Permutation table must contain a column named split_id".to_string(),
                });
            }
        }
        let avail_rows = if let Some(permutation_table) = &self.permutation_table {
            permutation_table.count_rows(None).await? as u64
        } else {
            self.count_base_rows().await?
        };
        Self::validate_limit_offset(self.limit, self.offset, avail_rows)?;
        Ok(())
    }

    /// Stream rows in permutation order. A batch containing a null row ID
    /// fails before its base rows are fetched. Earlier batches remain valid.
    /// An invalid first batch returns an error while opening the stream.
    pub async fn read(
        &self,
        selection: Select,
        execution_options: QueryExecutionOptions,
    ) -> Result<SendableRecordBatchStream> {
        execution_options.validate_scan_memory_bounds()?;
        let batch_readahead = execution_options.batch_readahead.unwrap_or(1);
        if let (Some(permutation_table), Some(windows)) = (&self.permutation_table, &self.windows) {
            let entries = self.get_entries_by_offset(permutation_table).await?;
            let num_entries = entries.num_rows();
            let per_batch = match execution_options.max_batch_length as usize {
                0 => num_entries.max(1),
                windows => windows,
            };
            let schema = self.output_schema(selection.clone()).await?;
            let (base_table, windows) = (self.base_table.clone(), windows.clone());
            let batches =
                stream::iter((0..num_entries).step_by(per_batch))
                    .map(move |first| {
                        let entries = entries.slice(first, per_batch.min(num_entries - first));
                        let (base_table, windows) = (base_table.clone(), windows.clone());
                        let selection = selection.clone();
                        async move {
                            Self::load_windows(&base_table, &entries, &windows, selection).await
                        }
                    })
                    .buffered(batch_readahead.max(1));
            return Ok(Box::pin(SimpleRecordBatchStream::new(batches, schema)));
        }
        // Note: this relies on the row ids query here being returned in consistent order
        let row_ids = if let Some(permutation_table) = &self.permutation_table {
            permutation_table
                .query(
                    &AnyQuery::Query(QueryRequest {
                        select: Select::Columns(vec![SRC_ROW_ID_COL.to_string()]),
                        filter: Some(QueryFilter::Sql(format!(
                            "{} = {}",
                            SPLIT_ID_COLUMN, self.split
                        ))),
                        offset: self.offset.map(|o| o as usize),
                        limit: self.limit.map(|l| l as usize),
                        ..Default::default()
                    }),
                    execution_options,
                )
                .await?
        } else {
            self.base_table
                .query(
                    &AnyQuery::Query(QueryRequest {
                        select: Select::Columns(vec![ROW_ID.to_string()]),
                        offset: self.offset.map(|o| o as usize),
                        limit: self.limit.map(|l| l as usize),
                        ..Default::default()
                    }),
                    execution_options,
                )
                .await?
        };
        Self::row_ids_to_batches(
            self.base_table.clone(),
            row_ids,
            selection,
            self.base_only,
            batch_readahead,
        )
        .await
    }

    fn validate_row_ids(ids: &dyn Array) -> Result<()> {
        if ids.data_type() != &DataType::UInt64 {
            return Err(Error::InvalidInput {
                message: format!(
                    "Permutation column '{}' must have type UInt64, got {}",
                    SRC_ROW_ID_COL,
                    ids.data_type()
                ),
            });
        }
        if ids.null_count() != 0 {
            return Err(Error::InvalidInput {
                message: "Permutation column 'row_id' must not contain null values".into(),
            });
        }
        Ok(())
    }

    /// Read one row per window, given the entries that locate the windows.
    async fn load_windows(
        base_table: &Arc<dyn BaseTable>,
        entries: &RecordBatch,
        windows: &Windows,
        selection: Select,
    ) -> Result<RecordBatch> {
        Self::check_entries(entries, windows)?;
        match windows {
            Windows::Fixed(length) => {
                let starts = entries[WINDOW_START_COL].as_primitive();
                load_fixed(base_table.as_ref(), starts, *length, selection).await
            }
            Windows::Fields(fields) => {
                let projection = fields.project(base_table.schema().await?, selection)?;
                projection.load(base_table.as_ref(), entries).await
            }
        }
    }

    fn check_entries(entries: &RecordBatch, windows: &Windows) -> Result<()> {
        for name in windows.entry_columns() {
            if entries[*name].null_count() > 0 {
                return Err(Error::InvalidInput {
                    message: format!("Permutation column '{name}' must not contain null values"),
                });
            }
        }
        Ok(())
    }

    /// Load the columns that locate this reader's windows, by their position in the
    /// permutation table.
    ///
    /// A filtered scan may return rows in another order. Skipping within that
    /// order would repeat some windows and lose others, so sort by the stored
    /// position before applying the skip and the limit.
    async fn load_window_entries(
        &self,
        permutation_table: &Arc<dyn BaseTable>,
    ) -> Result<RecordBatch> {
        let columns = self.entry_columns();
        let entries = Table::from(permutation_table.clone())
            .query()
            .select(Select::columns(&[&[ROW_OFFSET], columns].concat()))
            .only_if(format!("{} = {}", SPLIT_ID_COLUMN, self.split))
            .execute()
            .await?;
        let schema = entries.schema();
        let batches = entries.try_collect::<Vec<_>>().await?;
        let entries = arrow::compute::concat_batches(&schema, &batches)?;
        let positions = entries[ROW_OFFSET].as_primitive::<UInt64Type>().values();
        let mut order = (0..positions.len() as u64).collect::<Vec<_>>();
        order.sort_unstable_by_key(|index| positions[*index as usize]);
        let skip = self.offset.unwrap_or(0) as usize;
        let limit = self.limit.map_or(usize::MAX, |limit| limit as usize);
        let order = order.into_iter().skip(skip).take(limit).collect::<Vec<_>>();
        let columns = columns.iter().map(|name| (*name, entries[*name].clone()));
        Self::take_entries(&RecordBatch::try_from_iter(columns)?, &order)
    }

    /// Entries at the given positions. A position past the end is an error.
    fn take_entries(entries: &RecordBatch, positions: &[u64]) -> Result<RecordBatch> {
        let positions = UInt64Array::from(positions.to_vec());
        let options = arrow_select::take::TakeOptions { check_bounds: true };
        let columns = entries.columns().iter();
        let columns = columns
            .map(|column| arrow_select::take::take(column, &positions, Some(options.clone())))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(RecordBatch::try_new(entries.schema(), columns)?)
    }

    /// Load the row IDs for this reader's split and window once, in scan order.
    /// For a permutation of windows, load what locates them, in stored order.
    async fn get_entries_by_offset(
        &self,
        permutation_table: &Arc<dyn BaseTable>,
    ) -> Result<RecordBatch> {
        let mut cached = self.entries_by_offset.lock().await;
        if let Some(entries) = &*cached {
            return Ok(entries.clone());
        }
        if self.windows.is_some() {
            let entries = self.load_window_entries(permutation_table).await?;
            *cached = Some(entries.clone());
            return Ok(entries);
        }
        let mut row_ids_query = Table::from(permutation_table.clone())
            .query()
            .select(Select::Columns(vec![SRC_ROW_ID_COL.to_string()]))
            .only_if(format!("{} = {}", SPLIT_ID_COLUMN, self.split));
        if let Some(offset) = self.offset {
            row_ids_query = row_ids_query.offset(offset as usize);
        }
        if let Some(limit) = self.limit {
            row_ids_query = row_ids_query.limit(limit as usize);
        }
        let ids = Self::collect_row_ids(row_ids_query.execute().await?).await?;
        let ids = Arc::new(ids) as ArrayRef;
        let entries = RecordBatch::try_from_iter_with_nullable([(SRC_ROW_ID_COL, ids, true)])?;
        *cached = Some(entries.clone());
        Ok(entries)
    }

    async fn collect_row_ids(mut batches: SendableRecordBatchStream) -> Result<UInt64Array> {
        let mut ids = UInt64Array::builder(0);
        while let Some(batch) = batches.try_next().await? {
            let col = batch.column(0);
            let row_ids =
                col.as_primitive_opt::<UInt64Type>()
                    .ok_or_else(|| Error::InvalidInput {
                        message: format!(
                            "Permutation column '{}' must have type UInt64, got {}",
                            SRC_ROW_ID_COL,
                            col.data_type()
                        ),
                    })?;
            ids.append_array(row_ids);
        }
        Ok(ids.finish())
    }

    /// Fetch rows at the requested positions in the current window.
    /// A null row ID at any requested position fails the entire request before
    /// fetching base rows. Nulls at other positions do not affect the result.
    pub async fn take_offsets(&self, offsets: &[u64], selection: Select) -> Result<RecordBatch> {
        if offsets.is_empty() {
            return Ok(RecordBatch::new_empty(self.output_schema(selection).await?));
        }

        if let Some(permutation_table) = &self.permutation_table {
            let entries = self.get_entries_by_offset(permutation_table).await?;
            let entries = Self::take_entries(&entries, offsets)?;
            if let Some(windows) = &self.windows {
                return Self::load_windows(&self.base_table, &entries, windows, selection).await;
            }
            Self::load_payload_batch(&self.base_table, entries, selection, self.base_only).await
        } else {
            // No permutation table: offsets address the base table. Shift by the
            // skip and reject anything outside the skip/take window, which is the
            // same index space `count_rows` and `read` use. An absent offset
            // on the permutation-table path is an error, so an offset past this
            // window is an error too.
            let start = self.offset.unwrap_or(0);
            let absolute_offsets = offsets
                .iter()
                .map(|offset| {
                    if *offset >= self.available_rows {
                        Err(Error::InvalidInput {
                            message: format!(
                                "Offset {offset} is outside the permutation window of length {}",
                                self.available_rows
                            ),
                        })
                    } else {
                        Ok(start + *offset)
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            let table = Table::from(self.base_table.clone());
            let batches = table
                .take_offsets(absolute_offsets)
                .preserve_order()
                .select(selection.clone())
                .execute()
                .await?
                .try_collect::<Vec<_>>()
                .await?;
            if let Some(first_batch) = batches.first() {
                let schema = first_batch.schema();
                let batch = arrow::compute::concat_batches(&schema, &batches)?;
                Ok(batch)
            } else {
                Ok(RecordBatch::new_empty(self.output_schema(selection).await?))
            }
        }
    }

    /// Fetch a contiguous span from an identity permutation in storage order.
    ///
    /// `start` counts live rows in the reader's current skip/take window.
    /// A zero length returns an empty batch, and the whole span must fit in
    /// that window. The read uses the snapshot pinned by the identity reader.
    ///
    /// ```
    /// use lancedb::dataloader::permutation::reader::PermutationReader;
    /// use lancedb::query::Select;
    ///
    /// # async fn read_frames(reader: &PermutationReader) -> lancedb::Result<()> {
    /// let _batch = reader.take_range(0, 4096, Select::columns(&["frame"])).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn take_range(
        &self,
        start: u64,
        length: u64,
        selection: Select,
    ) -> Result<RecordBatch> {
        if self.permutation_table.is_some() {
            return Err(Error::InvalidInput {
                message: "take_range requires an identity permutation".into(),
            });
        }
        if start > self.available_rows || length > self.available_rows - start {
            return Err(Error::InvalidInput {
                message: format!(
                    "Range starting at {start} with length {length} is outside the permutation window of length {}",
                    self.available_rows
                ),
            });
        }
        if length == 0 {
            return self.take_offsets(&[], selection).await;
        }

        let start = self.offset.unwrap_or(0) + start;
        let request = TakeRangesRequest {
            ranges: std::iter::once(start..start + length).collect(),
            select: selection,
            use_rte: None,
        };
        let stream = self.base_table.take_ranges(request).await?;
        collect_batch(stream).await
    }

    /// Fetch the windows at the requested positions as their distinct rows.
    ///
    /// Unlike [`Self::take_offsets`], this reads and returns a row that several of the
    /// windows share only once. It is an error if the permutation is not made of
    /// [windows](super::window).
    ///
    /// If columns have [windows of their own](super::window::WindowSpec::offsets), every
    /// selected column is read at each row that any of them needs, in one read. Masks
    /// belong to a window, not to a row, so they are in [`WindowRows::windows`]. The
    /// selection must have at least one column that is not a mask.
    ///
    /// This API is experimental and may change.
    pub async fn take_window_rows(&self, offsets: &[u64], selection: Select) -> Result<WindowRows> {
        self.take_window_rows_with_positions(offsets, selection, &[])
            .await
    }

    /// Read extra columns' window positions without loading their values.
    #[doc(hidden)]
    pub async fn take_window_rows_with_positions(
        &self,
        offsets: &[u64],
        selection: Select,
        positions: &[String],
    ) -> Result<WindowRows> {
        let (Some(permutation_table), Some(windows)) = (&self.permutation_table, &self.windows)
        else {
            return Err(Error::InvalidInput {
                message: "This permutation is made of rows, not windows of rows".to_string(),
            });
        };
        let entries = self.get_entries_by_offset(permutation_table).await?;
        let entries = Self::take_entries(&entries, offsets)?;
        Self::check_entries(&entries, windows)?;
        let base_table = self.base_table.as_ref();
        match windows {
            Windows::Fixed(length) => {
                let starts = entries[WINDOW_START_COL].as_primitive();
                load_fixed_rows(base_table, starts, *length, selection).await
            }
            Windows::Fields(fields) => {
                let projection = fields.project_with_positions(
                    base_table.schema().await?,
                    selection,
                    positions,
                )?;
                projection.load_rows(base_table, &entries).await
            }
        }
    }

    pub async fn output_schema(&self, selection: Select) -> Result<SchemaRef> {
        match &self.windows {
            None => self.rows_schema(selection).await,
            Some(Windows::Fixed(length)) => {
                let rows = self.rows_schema(selection).await?;
                Ok(window_schema(&rows, *length))
            }
            Some(Windows::Fields(fields)) => {
                let projection = fields.project(self.base_table.schema().await?, selection)?;
                let reads = projection.reads.iter();
                let rows = reads.map(|read| self.rows_schema(read.select.clone()));
                projection.schema(&try_join_all(rows).await?)
            }
        }
    }

    /// The schema of the base table's rows under a selection.
    async fn rows_schema(&self, selection: Select) -> Result<SchemaRef> {
        let table = Table::from(self.base_table.clone());
        // limit(1) because some table types execute the query to get its schema
        let mut query = table.query().select(selection).limit(1);
        if self.base_only {
            query = query.use_rte(false);
        }
        query.output_schema().await
    }

    /// Number of entries: windows for a window permutation, otherwise rows.
    pub fn count_rows(&self) -> u64 {
        self.available_rows
    }
}

#[cfg(test)]
mod tests {
    use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
    use lance::dataset::scanner::DatasetRecordBatchStream;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::datatypes::Int32Type;
    use arrow_array::{ArrowPrimitiveType, RecordBatch, UInt64Array};
    use arrow_schema::{DataType, Field, Schema};
    use lance_datagen::{BatchCount, RowCount};
    use rand::seq::SliceRandom;

    // Aliased: `test_utils::datagen` exports a trait of the same name.
    use crate::arrow::LanceDbDatagenExt as _;
    use crate::{
        Table,
        arrow::SendableRecordBatchStream,
        connect,
        dataloader::permutation::{
            builder::{PermutationBuilder, ShuffleStrategy},
            window::WindowSpec,
        },
        query::{ExecutableQuery, QueryBase},
        test_utils::datagen::{LanceDbDatagenExt, virtual_table},
    };

    use super::*;

    fn assert_null_id_error(err: Error) {
        assert!(
            matches!(err, Error::InvalidInput { ref message }
            if message.contains("row_id") && message.contains("null")),
            "{err}"
        );
    }

    #[test]
    fn row_id_validity_is_independent_of_value() {
        let ids = UInt64Array::new(vec![0, 2].into(), Some(vec![true, false].into()));
        assert_null_id_error(PermutationReader::validate_row_ids(&ids).unwrap_err());
        PermutationReader::validate_row_ids(&ids.slice(0, 1)).unwrap();
    }

    fn id_batch(ids: Vec<Option<u64>>) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable([(
            SRC_ROW_ID_COL,
            Arc::new(UInt64Array::from(ids)) as arrow_array::ArrayRef,
            true,
        )])
        .unwrap()
    }

    async fn nullable_reader(ids: Vec<Option<u64>>) -> PermutationReader {
        let base = RecordBatch::try_from_iter([(
            "value",
            Arc::new(arrow_array::Int32Array::from(vec![10, 20, 30])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let base = virtual_table("base", &base).await;
        let ids = id_batch(ids);
        let plan = RecordBatch::try_from_iter_with_nullable([
            (SRC_ROW_ID_COL, ids.column(0).clone(), true),
            (
                SPLIT_ID_COLUMN,
                Arc::new(UInt64Array::from(vec![0; ids.num_rows()])),
                false,
            ),
        ])
        .unwrap();
        let plan = virtual_table("plan", &plan).await;
        PermutationReader::try_from_tables(base.base_table().clone(), plan.base_table().clone(), 0)
            .await
            .unwrap()
    }

    async fn values_at(reader: &PermutationReader, offsets: &[u64]) -> Vec<i32> {
        let batch = reader.take_offsets(offsets, Select::All).await.unwrap();
        batch
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec()
    }

    #[tokio::test]
    async fn cache_preserves_validity_across_batches() {
        let batches = [id_batch(vec![Some(2)]), id_batch(vec![None, Some(1)])];
        let schema = batches[0].schema();
        let stream = crate::arrow::SimpleRecordBatchStream::new(
            futures::stream::iter(batches.into_iter().map(Ok)),
            schema,
        );
        let ids = PermutationReader::collect_row_ids(Box::pin(stream))
            .await
            .unwrap();
        assert_eq!(ids, UInt64Array::from(vec![Some(2), None, Some(1)]));
    }

    #[tokio::test]
    async fn take_offsets_rejects_only_requested_nulls() {
        let ids = vec![Some(2), None, Some(1)];
        let reader = nullable_reader(ids.clone()).await;
        assert_null_id_error(
            reader
                .take_offsets(&[0, 1, 2], Select::All)
                .await
                .unwrap_err(),
        );
        assert_eq!(values_at(&reader, &[0]).await, [30]);
        let reader = nullable_reader(ids).await;
        assert_eq!(values_at(&reader, &[0, 2]).await, [30, 20]);
        assert_null_id_error(reader.take_offsets(&[1], Select::All).await.unwrap_err());
        let limited = reader.with_limit(1).await.unwrap();
        assert_eq!(values_at(&limited, &[0]).await, [30]);
    }

    #[tokio::test]
    async fn nullable_ids_preserve_zero_and_duplicates() {
        let reader = nullable_reader(vec![Some(2), Some(0), Some(2), Some(1)]).await;
        assert_eq!(values_at(&reader, &[0, 1, 2, 3]).await, [30, 10, 30, 20]);
        let stream = reader
            .read(Select::All, QueryExecutionOptions::default())
            .await
            .unwrap();
        assert_eq!(
            collect_from_stream::<Int32Type>(stream, "value").await,
            [30, 10, 30, 20]
        );
    }

    #[tokio::test]
    async fn later_null_batch_preserves_first_result() {
        let (base, _, _) = setup_permutation_tables(3).await;
        let first = id_batch(vec![Some(2)]);
        let schema = first.schema();
        let batches = futures::stream::iter([Ok(first), Ok(id_batch(vec![None, None]))]);
        let ids =
            DatasetRecordBatchStream::new(Box::pin(RecordBatchStreamAdapter::new(schema, batches)));
        let mut stream = PermutationReader::row_ids_to_batches(
            base.base_table().clone(),
            ids,
            Select::All,
            false,
            2,
        )
        .await
        .unwrap();
        let batch = stream.try_next().await.unwrap().unwrap();
        assert_eq!(batch.column(0).as_primitive::<Int32Type>().value(0), 2);
        assert_null_id_error(stream.try_next().await.unwrap_err());
    }

    async fn collect_from_stream<T: ArrowPrimitiveType>(
        mut stream: SendableRecordBatchStream,
        column: &str,
    ) -> Vec<T::Native> {
        let mut row_ids = Vec::new();
        while let Some(batch) = stream.try_next().await.unwrap() {
            let col_idx = batch.schema().index_of(column).unwrap();
            row_ids.extend(batch.column(col_idx).as_primitive::<T>().values().to_vec());
        }
        row_ids
    }

    async fn collect_column<T: ArrowPrimitiveType>(table: &Table, column: &str) -> Vec<T::Native> {
        collect_from_stream::<T>(
            table
                .query()
                .select(Select::Columns(vec![column.to_string()]))
                .execute()
                .await
                .unwrap(),
            column,
        )
        .await
    }

    /// Compaction moves row addresses, so the reader must read the pinned version.
    #[tokio::test]
    async fn test_reader_pins_base_version() {
        let temp_dir = tempfile::tempdir().unwrap();
        let db = connect(temp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let data = lance_datagen::gen_batch()
            .col("idx", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(20), BatchCount::from(1));
        let base_table = db.create_table("base_tbl", data).execute().await.unwrap();

        let permutation_table = PermutationBuilder::new(base_table.clone())
            .build()
            .await
            .unwrap();

        base_table.delete("true").await.unwrap();
        base_table
            .optimize(crate::table::OptimizeAction::All)
            .await
            .unwrap();
        assert_eq!(base_table.count_rows(None).await.unwrap(), 0);

        let reader = PermutationReader::try_from_tables(
            base_table.base_table().clone(),
            permutation_table.base_table().clone(),
            0,
        )
        .await
        .unwrap();

        let values = collect_from_stream::<Int32Type>(
            reader
                .read(
                    Select::Columns(vec!["idx".to_string()]),
                    QueryExecutionOptions::default(),
                )
                .await
                .unwrap(),
            "idx",
        )
        .await;
        assert_eq!(
            values.len(),
            20,
            "reader should still see the pinned version"
        );
    }

    #[tokio::test]
    async fn test_permutation_reader() {
        let base_table = lance_datagen::gen_batch()
            .col("idx", lance_datagen::array::step::<Int32Type>())
            .col("other_col", lance_datagen::array::step::<UInt64Type>())
            .into_mem_table("tbl", RowCount::from(9), BatchCount::from(1))
            .await;

        let mut row_ids = collect_column::<UInt64Type>(&base_table, "_rowid").await;
        row_ids.shuffle(&mut rand::rng());
        // Put the last two rows in split 1
        let split_ids = UInt64Array::from_iter_values(
            std::iter::repeat_n(0, row_ids.len() - 2).chain(std::iter::repeat_n(1, 2)),
        );
        let permutation_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("row_id", DataType::UInt64, false),
                Field::new(SPLIT_ID_COLUMN, DataType::UInt64, false),
            ])),
            vec![
                Arc::new(UInt64Array::from(row_ids.clone())),
                Arc::new(split_ids),
            ],
        )
        .unwrap();
        let row_ids_table = virtual_table("row_ids", &permutation_batch).await;

        let reader = PermutationReader::try_from_tables(
            base_table.base_table().clone(),
            row_ids_table.base_table().clone(),
            0,
        )
        .await
        .unwrap();

        // Read split 0
        let mut stream = reader
            .read(
                Select::All,
                QueryExecutionOptions {
                    max_batch_length: 3,
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        assert_eq!(stream.schema(), base_table.schema().await.unwrap());

        let check_batch = async |stream: &mut SendableRecordBatchStream,
                                 expected_values: &[u64]| {
            let batch = stream.try_next().await.unwrap().unwrap();
            assert_eq!(batch.num_rows(), expected_values.len());
            assert_eq!(
                batch.column(0).as_primitive::<Int32Type>().values(),
                &expected_values
                    .iter()
                    .map(|o| *o as i32)
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                batch.column(1).as_primitive::<UInt64Type>().values(),
                &expected_values
            );
        };

        check_batch(&mut stream, &row_ids[0..3]).await;
        check_batch(&mut stream, &row_ids[3..6]).await;
        check_batch(&mut stream, &row_ids[6..7]).await;
        assert!(stream.try_next().await.unwrap().is_none());

        // Read split 1
        let reader = PermutationReader::try_from_tables(
            base_table.base_table().clone(),
            row_ids_table.base_table().clone(),
            1,
        )
        .await
        .unwrap();

        let mut stream = reader
            .read(
                Select::All,
                QueryExecutionOptions {
                    max_batch_length: 3,
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        check_batch(&mut stream, &row_ids[7..9]).await;
        assert!(stream.try_next().await.unwrap().is_none());
    }

    /// Helper to create a base table and permutation table for take_offsets tests.
    /// Returns (base_table, row_ids_table, shuffled_row_ids).
    async fn setup_permutation_tables(num_rows: usize) -> (Table, Table, Vec<u64>) {
        let base_table = lance_datagen::gen_batch()
            .col("idx", lance_datagen::array::step::<Int32Type>())
            .col("other_col", lance_datagen::array::step::<UInt64Type>())
            .into_mem_table("tbl", RowCount::from(num_rows as u64), BatchCount::from(1))
            .await;

        let mut row_ids = collect_column::<UInt64Type>(&base_table, "_rowid").await;
        row_ids.shuffle(&mut rand::rng());

        let split_ids = UInt64Array::from_iter_values(std::iter::repeat_n(0u64, row_ids.len()));
        let permutation_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("row_id", DataType::UInt64, false),
                Field::new(SPLIT_ID_COLUMN, DataType::UInt64, false),
            ])),
            vec![
                Arc::new(UInt64Array::from(row_ids.clone())),
                Arc::new(split_ids),
            ],
        )
        .unwrap();
        let row_ids_table = virtual_table("row_ids", &permutation_batch).await;

        (base_table, row_ids_table, row_ids)
    }

    #[tokio::test]
    async fn test_take_offsets_with_permutation_table() {
        let (base_table, row_ids_table, row_ids) = setup_permutation_tables(10).await;

        let reader = PermutationReader::try_from_tables(
            base_table.base_table().clone(),
            row_ids_table.base_table().clone(),
            0,
        )
        .await
        .unwrap();

        // Take specific offsets and verify the returned rows match the permutation order
        let offsets = vec![0, 2, 4];
        let batch = reader.take_offsets(&offsets, Select::All).await.unwrap();

        assert_eq!(batch.num_rows(), 3);

        let idx_values = batch
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        let expected: Vec<i32> = offsets
            .iter()
            .map(|&o| row_ids[o as usize] as i32)
            .collect();
        assert_eq!(idx_values, expected);
    }

    #[tokio::test]
    async fn test_take_offsets_preserves_order() {
        let (base_table, row_ids_table, row_ids) = setup_permutation_tables(10).await;

        let reader = PermutationReader::try_from_tables(
            base_table.base_table().clone(),
            row_ids_table.base_table().clone(),
            0,
        )
        .await
        .unwrap();

        // Take offsets in reverse order and verify returned rows match that order
        let offsets = vec![5, 3, 5, 1, 0];
        let batch = reader.take_offsets(&offsets, Select::All).await.unwrap();

        assert_eq!(batch.num_rows(), 5);

        let idx_values = batch
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        let expected: Vec<i32> = offsets
            .iter()
            .map(|&o| row_ids[o as usize] as i32)
            .collect();
        assert_eq!(idx_values, expected);
    }

    #[tokio::test]
    async fn test_take_offsets_preserves_repeated_rows_in_permutation() {
        let base_table = lance_datagen::gen_batch()
            .col("idx", lance_datagen::array::step::<Int32Type>())
            .into_mem_table("tbl", RowCount::from(5), BatchCount::from(1))
            .await;
        let base_row_ids = collect_column::<UInt64Type>(&base_table, "_rowid").await;
        let permutation_row_ids = vec![
            base_row_ids[3],
            base_row_ids[1],
            base_row_ids[3],
            base_row_ids[2],
        ];
        let permutation_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("row_id", DataType::UInt64, false),
                Field::new(SPLIT_ID_COLUMN, DataType::UInt64, false),
            ])),
            vec![
                Arc::new(UInt64Array::from(permutation_row_ids)),
                Arc::new(UInt64Array::from(vec![0; 4])),
            ],
        )
        .unwrap();
        let permutation_table = virtual_table("row_ids", &permutation_batch).await;
        let reader = PermutationReader::try_from_tables(
            base_table.base_table().clone(),
            permutation_table.base_table().clone(),
            0,
        )
        .await
        .unwrap();

        let batch = reader
            .take_offsets(&[0, 1, 2, 3], Select::All)
            .await
            .unwrap();
        let idx_values = batch
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();

        assert_eq!(idx_values, vec![3, 1, 3, 2]);
    }

    /// A plan's repeated rows come back in plan order from a server that returns each
    /// requested row once, and each request names each row once.
    #[cfg(feature = "remote")]
    #[tokio::test]
    async fn test_remote_reads_preserve_repeated_rows() {
        use arrow_array::{ArrayRef, Int32Array};
        use std::sync::Mutex;

        let requests = Arc::new(Mutex::new(Vec::<Vec<u64>>::new()));
        let seen = requests.clone();
        let base = Table::new_with_handler("base", move |request| {
            assert_eq!(request.url().path(), "/v1/table/base/query/");
            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            let filter = body["filter"].as_str().unwrap();
            let list = &filter[filter.rfind('(').unwrap() + 1..filter.rfind(')').unwrap()];
            let mut rows = list
                .split(',')
                .map(|id| id.trim().parse().unwrap())
                .collect::<Vec<u64>>();
            seen.lock().unwrap().push(rows.clone());
            rows.sort_unstable();
            rows.dedup();

            let ids = Int32Array::from_iter_values(rows.iter().map(|row| *row as i32 * 10));
            let batch = RecordBatch::try_from_iter([
                ("id", Arc::new(ids) as ArrayRef),
                (ROW_ID, Arc::new(UInt64Array::from(rows)) as ArrayRef),
            ])
            .unwrap();
            let mut bytes = Vec::new();
            {
                let mut writer =
                    arrow_ipc::writer::FileWriter::try_new(&mut bytes, &batch.schema()).unwrap();
                writer.write(&batch).unwrap();
                writer.finish().unwrap();
            }
            http::Response::builder()
                .status(200)
                .header("content-type", "application/vnd.apache.arrow.file")
                .body(bytes)
                .unwrap()
        });

        // Row 5 repeats inside the first batch and again in the second.
        let plan = [5u64, 2, 5, 9, 5, 2, 7, 7];
        let plan_batch = RecordBatch::try_from_iter([
            (
                SRC_ROW_ID_COL,
                Arc::new(UInt64Array::from(plan.to_vec())) as ArrayRef,
            ),
            (
                SPLIT_ID_COLUMN,
                Arc::new(UInt64Array::from(vec![0; plan.len()])) as ArrayRef,
            ),
        ])
        .unwrap();
        let plan_table = virtual_table("plan", &plan_batch).await;
        let reader = PermutationReader::try_from_tables(
            base.base_table().clone(),
            plan_table.base_table().clone(),
            0,
        )
        .await
        .unwrap();

        let options = QueryExecutionOptions {
            max_batch_length: 4,
            ..Default::default()
        };
        let stream = reader
            .read(Select::columns(&["id"]), options)
            .await
            .unwrap();
        let ids = collect_from_stream::<Int32Type>(stream, "id").await;
        assert_eq!(ids, plan.map(|row| row as i32 * 10));
        assert_eq!(
            std::mem::take(&mut *requests.lock().unwrap()),
            [vec![5, 2, 9], vec![5, 2, 7]]
        );

        let batch = reader
            .take_offsets(&[4, 1, 0, 4], Select::columns(&["id"]))
            .await
            .unwrap();
        assert_eq!(
            batch["id"].as_primitive::<Int32Type>().values(),
            &[50, 20, 50, 50]
        );
        assert_eq!(*requests.lock().unwrap(), [vec![5, 2]]);
    }

    #[tokio::test]
    async fn test_take_offsets_with_column_selection() {
        let (base_table, row_ids_table, row_ids) = setup_permutation_tables(10).await;

        let reader = PermutationReader::try_from_tables(
            base_table.base_table().clone(),
            row_ids_table.base_table().clone(),
            0,
        )
        .await
        .unwrap();

        let offsets = vec![1, 3];
        let batch = reader
            .take_offsets(&offsets, Select::Columns(vec!["idx".to_string()]))
            .await
            .unwrap();

        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(batch.schema().field(0).name(), "idx");

        let idx_values = batch
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        let expected: Vec<i32> = offsets
            .iter()
            .map(|&o| row_ids[o as usize] as i32)
            .collect();
        assert_eq!(idx_values, expected);
    }

    #[tokio::test]
    async fn test_take_offsets_invalid_offset() {
        let (base_table, row_ids_table, _) = setup_permutation_tables(5).await;

        let reader = PermutationReader::try_from_tables(
            base_table.base_table().clone(),
            row_ids_table.base_table().clone(),
            0,
        )
        .await
        .unwrap();

        // Offset 999 doesn't exist in the offset map
        let result = reader.take_offsets(&[0, 999], Select::All).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_take_offsets_identity_reader() {
        let base_table = lance_datagen::gen_batch()
            .col("idx", lance_datagen::array::step::<Int32Type>())
            .into_mem_table("tbl", RowCount::from(10), BatchCount::from(1))
            .await;

        let reader = PermutationReader::identity(base_table.base_table().clone())
            .await
            .unwrap();

        // With no permutation table, take_offsets uses the base table directly
        let offsets = vec![0, 2, 0, 4, 6];
        let batch = reader.take_offsets(&offsets, Select::All).await.unwrap();

        assert_eq!(batch.num_rows(), 5);

        let idx_values = batch
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        assert_eq!(idx_values, vec![0, 2, 0, 4, 6]);
    }

    #[tokio::test]
    async fn test_take_offsets_identity_window_matches_iteration() {
        let base_table = lance_datagen::gen_batch()
            .col("idx", lance_datagen::array::step::<Int32Type>())
            .into_mem_table("tbl", RowCount::from(10), BatchCount::from(1))
            .await;
        let base = base_table.base_table().clone();

        let window = PermutationReader::identity(base.clone())
            .await
            .unwrap()
            .with_offset(3)
            .await
            .unwrap()
            .with_limit(4)
            .await
            .unwrap();
        assert_eq!(window.count_rows(), 4);

        let iterated = collect_from_stream::<Int32Type>(
            window
                .read(
                    Select::All,
                    QueryExecutionOptions {
                        max_batch_length: 10,
                        ..Default::default()
                    },
                )
                .await
                .unwrap(),
            "idx",
        )
        .await;
        assert_eq!(iterated, vec![3, 4, 5, 6]);

        let taken = window.take_offsets(&[0, 3, 1], Select::All).await.unwrap();
        let taken_idx = taken
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        assert_eq!(taken_idx, vec![iterated[0], iterated[3], iterated[1]]);
        assert!(window.take_offsets(&[4], Select::All).await.is_err());
        assert!(window.take_offsets(&[0, 4], Select::All).await.is_err());

        let skipped = PermutationReader::identity(base.clone())
            .await
            .unwrap()
            .with_offset(3)
            .await
            .unwrap();
        assert_eq!(skipped.count_rows(), 7);
        let skipped_batch = skipped.take_offsets(&[0, 6], Select::All).await.unwrap();
        assert_eq!(
            skipped_batch
                .column(0)
                .as_primitive::<Int32Type>()
                .values()
                .to_vec(),
            vec![3, 9]
        );
        assert!(skipped.take_offsets(&[7], Select::All).await.is_err());

        let limited = PermutationReader::identity(base)
            .await
            .unwrap()
            .with_limit(2)
            .await
            .unwrap();
        assert_eq!(limited.count_rows(), 2);
        let limited_batch = limited.take_offsets(&[0, 1], Select::All).await.unwrap();
        assert_eq!(
            limited_batch
                .column(0)
                .as_primitive::<Int32Type>()
                .values()
                .to_vec(),
            vec![0, 1]
        );
        assert!(limited.take_offsets(&[2], Select::All).await.is_err());
    }

    #[tokio::test]
    async fn test_take_offsets_permutation_window_rejects_past_end() {
        let (base_table, row_ids_table, row_ids) = setup_permutation_tables(6).await;
        let reader = PermutationReader::try_from_tables(
            base_table.base_table().clone(),
            row_ids_table.base_table().clone(),
            0,
        )
        .await
        .unwrap()
        .with_offset(1)
        .await
        .unwrap()
        .with_limit(2)
        .await
        .unwrap();

        assert_eq!(reader.count_rows(), 2);
        let batch = reader.take_offsets(&[0, 1], Select::All).await.unwrap();
        let idx_values = batch
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        assert_eq!(idx_values, vec![row_ids[1] as i32, row_ids[2] as i32]);
        assert!(reader.take_offsets(&[2], Select::All).await.is_err());
    }

    #[tokio::test]
    async fn test_take_offsets_caches_row_ids_by_offset() {
        let (base_table, row_ids_table, row_ids) = setup_permutation_tables(10).await;

        let reader = PermutationReader::try_from_tables(
            base_table.base_table().clone(),
            row_ids_table.base_table().clone(),
            0,
        )
        .await
        .unwrap();

        // First call populates the cache
        let batch1 = reader.take_offsets(&[0, 1], Select::All).await.unwrap();

        // Second call should use the cached offset map and produce consistent results
        let batch2 = reader.take_offsets(&[0, 1], Select::All).await.unwrap();

        let values1 = batch1
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        let values2 = batch2
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        assert_eq!(values1, values2);

        let expected: Vec<i32> = vec![row_ids[0] as i32, row_ids[1] as i32];
        assert_eq!(values1, expected);
    }

    #[tokio::test]
    async fn test_take_offsets_single_offset() {
        let (base_table, row_ids_table, row_ids) = setup_permutation_tables(5).await;

        let reader = PermutationReader::try_from_tables(
            base_table.base_table().clone(),
            row_ids_table.base_table().clone(),
            0,
        )
        .await
        .unwrap();

        let batch = reader.take_offsets(&[2], Select::All).await.unwrap();

        assert_eq!(batch.num_rows(), 1);
        let idx_values = batch
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        assert_eq!(idx_values, vec![row_ids[2] as i32]);
    }

    #[tokio::test]
    async fn test_filtered_permutation_full_iteration() {
        use crate::dataloader::permutation::builder::PermutationBuilder;

        // Create a base table with 10000 rows where idx goes 0..10000.
        // Filter to even values only, giving 5000 rows in the permutation.
        let base_table = lance_datagen::gen_batch()
            .col("idx", lance_datagen::array::step::<Int32Type>())
            .into_mem_table("tbl", RowCount::from(10000), BatchCount::from(1))
            .await;

        let permutation_table = PermutationBuilder::new(base_table.clone())
            .with_filter("idx % 2 = 0".to_string())
            .build()
            .await
            .unwrap();

        assert_eq!(permutation_table.count_rows(None).await.unwrap(), 5000);

        let reader = PermutationReader::try_from_tables(
            base_table.base_table().clone(),
            permutation_table.base_table().clone(),
            0,
        )
        .await
        .unwrap();

        assert_eq!(reader.count_rows(), 5000);

        // Iterate through all batches using a batch size that doesn't evenly divide
        // the row count (5000 / 128 = 39 full batches + 1 batch of 8 rows).
        let batch_size = 128;
        let mut stream = reader
            .read(
                Select::All,
                QueryExecutionOptions {
                    max_batch_length: batch_size,
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let mut total_rows = 0u64;
        let mut all_idx_values = Vec::new();
        while let Some(batch) = stream.try_next().await.unwrap() {
            assert!(batch.num_rows() <= batch_size as usize);
            total_rows += batch.num_rows() as u64;
            let idx_col = batch.column(0).as_primitive::<Int32Type>().values();
            all_idx_values.extend(idx_col.iter().copied());
        }

        assert_eq!(total_rows, 5000);
        assert_eq!(all_idx_values.len(), 5000);

        // Every value should be even (from the filter)
        assert!(all_idx_values.iter().all(|v| v % 2 == 0));

        // Should have 5000 unique values
        let unique: std::collections::HashSet<i32> = all_idx_values.iter().copied().collect();
        assert_eq!(unique.len(), 5000);

        // Use take_offsets to fetch rows from the beginning, middle, and end
        // of the permutation. The values should match what we saw during iteration.

        // Beginning
        let batch = reader.take_offsets(&[0, 1, 2], Select::All).await.unwrap();
        assert_eq!(batch.num_rows(), 3);
        let idx_values = batch
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        assert_eq!(idx_values, &all_idx_values[0..3]);

        // Middle
        let batch = reader
            .take_offsets(&[2499, 2500, 2501], Select::All)
            .await
            .unwrap();
        assert_eq!(batch.num_rows(), 3);
        let idx_values = batch
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        assert_eq!(idx_values, &all_idx_values[2499..2502]);

        // End (last 3 rows)
        let batch = reader
            .take_offsets(&[4997, 4998, 4999], Select::All)
            .await
            .unwrap();
        assert_eq!(batch.num_rows(), 3);
        let idx_values = batch
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        assert_eq!(idx_values, &all_idx_values[4997..5000]);
    }

    #[tokio::test]
    async fn test_take_offsets_empty_identity_reader() {
        let base_table = lance_datagen::gen_batch()
            .col("idx", lance_datagen::array::step::<Int32Type>())
            .into_mem_table("tbl", RowCount::from(10), BatchCount::from(1))
            .await;

        let reader = PermutationReader::identity(base_table.base_table().clone())
            .await
            .unwrap();

        let batch = reader.take_offsets(&[], Select::All).await.unwrap();

        assert_eq!(batch.num_rows(), 0);
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(batch.schema().field(0).name(), "idx");
    }

    #[tokio::test]
    async fn test_take_offsets_empty_with_permutation_table() {
        let (base_table, row_ids_table, _) = setup_permutation_tables(5).await;

        let reader = PermutationReader::try_from_tables(
            base_table.base_table().clone(),
            row_ids_table.base_table().clone(),
            0,
        )
        .await
        .unwrap();

        let batch = reader.take_offsets(&[], Select::All).await.unwrap();

        assert_eq!(batch.num_rows(), 0);
        assert_eq!(batch.schema().fields().len(), 2);
        assert_eq!(batch.schema().field(0).name(), "idx");
        assert_eq!(batch.schema().field(1).name(), "other_col");
    }

    #[tokio::test]
    async fn test_take_offsets_empty_with_column_selection() {
        let (base_table, row_ids_table, _) = setup_permutation_tables(5).await;

        let reader = PermutationReader::try_from_tables(
            base_table.base_table().clone(),
            row_ids_table.base_table().clone(),
            0,
        )
        .await
        .unwrap();

        let batch = reader
            .take_offsets(&[], Select::Columns(vec!["idx".to_string()]))
            .await
            .unwrap();

        assert_eq!(batch.num_rows(), 0);
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(batch.schema().field(0).name(), "idx");
    }

    #[derive(Clone, Debug)]
    struct MockBaseTable {
        inner: Arc<dyn BaseTable>,
        expose_native: bool,
        empty_create_plan: bool,
        in_flight: Option<(Arc<AtomicUsize>, Arc<AtomicUsize>)>,
        query_delay: std::time::Duration,
        /// Answer queries in reverse, as a scan that promises no order may.
        reverse: bool,
    }

    struct ActiveGuard {
        counter: Arc<AtomicUsize>,
    }

    impl Drop for ActiveGuard {
        fn drop(&mut self) {
            self.counter.fetch_sub(1, Ordering::SeqCst);
        }
    }

    impl std::fmt::Display for MockBaseTable {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "MockBaseTable({})", self.inner)
        }
    }

    /// A resumed reader skips what an earlier one read, so both must number the
    /// windows alike however the scan orders them.
    #[tokio::test]
    async fn windows_keep_their_positions_when_a_scan_reorders_them() {
        let ids = arrow_array::Int32Array::from_iter_values(0..100);
        let ids = RecordBatch::try_from_iter([("id", Arc::new(ids) as arrow_array::ArrayRef)]);
        let base = virtual_table("base", &ids.unwrap()).await;
        let plan = PermutationBuilder::new(base.clone())
            .with_windows(WindowSpec::fixed(4, 4))
            .with_shuffle_strategy(ShuffleStrategy::Random {
                seed: Some(7),
                clump_size: None,
            })
            .build()
            .await
            .unwrap();
        let open = async |reverse: bool| {
            let base = base.base_table().clone();
            let plan = plan.base_table().clone();
            let mut reader = PermutationReader::try_from_tables(base, plan.clone(), 0)
                .await
                .unwrap();
            reader.permutation_table = Some(Arc::new(MockBaseTable {
                inner: plan,
                expose_native: false,
                empty_create_plan: false,
                in_flight: None,
                query_delay: std::time::Duration::ZERO,
                reverse,
            }));
            reader
        };
        let windows = async |reader: PermutationReader| {
            let positions = (0..reader.count_rows()).collect::<Vec<_>>();
            let batch = reader.take_offsets(&positions, Select::All).await.unwrap();
            let ids = batch["id"].as_fixed_size_list();
            let ids = ids.values().as_primitive::<Int32Type>().values().to_vec();
            ids.chunks(4).map(<[i32]>::to_vec).collect::<Vec<_>>()
        };

        let expected = windows(open(false).await).await;
        assert_eq!(expected.len(), 25);
        assert_eq!(windows(open(true).await).await, expected);
        let before = open(true).await.with_limit(10).await.unwrap();
        let resumed = open(true).await.with_offset(10).await.unwrap();
        assert_eq!(windows(before).await, expected[..10]);
        assert_eq!(windows(resumed).await, expected[10..]);
    }

    #[async_trait::async_trait]
    impl BaseTable for MockBaseTable {
        fn as_any(&self) -> &dyn std::any::Any {
            if self.expose_native {
                return self.inner.as_any();
            }
            self
        }

        fn name(&self) -> &str {
            self.inner.name()
        }

        fn namespace(&self) -> &[String] {
            self.inner.namespace()
        }

        fn id(&self) -> &str {
            self.inner.id()
        }

        async fn schema(&self) -> Result<SchemaRef> {
            self.inner.schema().await
        }

        async fn query_snapshot(&self) -> Result<Arc<dyn BaseTable>> {
            assert!(!self.expose_native, "unexpected optimized payload lookup");
            Ok(Arc::new(self.clone()))
        }

        async fn count_rows(&self, filter: Option<Filter>) -> Result<usize> {
            self.inner.count_rows(filter).await
        }

        async fn create_plan(
            &self,
            query: &AnyQuery,
            options: QueryExecutionOptions,
        ) -> Result<Arc<dyn datafusion_physical_plan::ExecutionPlan>> {
            if self.empty_create_plan {
                let base_schema = self.inner.schema().await?;
                let mut fields: Vec<Arc<arrow_schema::Field>> = base_schema.fields().to_vec();
                if let AnyQuery::Query(req) = query
                    && let Select::Columns(cols) = &req.select
                    && cols.iter().any(|c| c == lance_core::ROW_OFFSET)
                    && base_schema
                        .column_with_name(lance_core::ROW_OFFSET)
                        .is_none()
                {
                    fields.push(Arc::new(lance_core::ROW_OFFSET_FIELD.clone()));
                }
                let schema = Arc::new(arrow_schema::Schema::new_with_metadata(
                    fields,
                    base_schema.metadata().clone(),
                ));
                return Ok(Arc::new(datafusion_physical_plan::empty::EmptyExec::new(
                    schema,
                )));
            }
            self.inner.create_plan(query, options).await
        }

        async fn query(
            &self,
            query: &AnyQuery,
            options: QueryExecutionOptions,
        ) -> Result<DatasetRecordBatchStream> {
            let _guard = self.in_flight.as_ref().map(|(cur, max)| {
                let active = cur.fetch_add(1, Ordering::SeqCst) + 1;
                max.fetch_max(active, Ordering::SeqCst);
                ActiveGuard {
                    counter: cur.clone(),
                }
            });
            if !self.query_delay.is_zero() {
                tokio::time::sleep(self.query_delay).await;
            }
            if self.reverse
                && let AnyQuery::Query(request) = query
            {
                // The skip and limit apply to the order the scan happens to use.
                let mut request = request.clone();
                let skip = request.offset.take().unwrap_or(0);
                let limit = request.limit.take().unwrap_or(usize::MAX);
                let rows = self.inner.query(&AnyQuery::Query(request), options).await?;
                let rows = SendableRecordBatchStream::from(rows);
                let schema = rows.schema();
                let rows = rows.try_collect::<Vec<_>>().await?;
                let rows = arrow_select::concat::concat_batches(&schema, &rows)?;
                let order = (0..rows.num_rows() as u64).rev().skip(skip).take(limit);
                let order = UInt64Array::from_iter_values(order);
                let rows = arrow_select::take::take_record_batch(&rows, &order)?;
                let rows = stream::once(std::future::ready(Ok::<
                    _,
                    datafusion_common::DataFusionError,
                >(rows)));
                return Ok(DatasetRecordBatchStream::new(Box::pin(
                    datafusion_physical_plan::stream::RecordBatchStreamAdapter::new(schema, rows),
                )));
            }
            self.inner.query(query, options).await
        }

        async fn analyze_plan(
            &self,
            query: &AnyQuery,
            options: QueryExecutionOptions,
        ) -> Result<String> {
            self.inner.analyze_plan(query, options).await
        }

        async fn add(&self, add: crate::table::AddDataBuilder) -> Result<crate::table::AddResult> {
            self.inner.add(add).await
        }

        async fn delete(
            &self,
            predicate: crate::table::Predicate<'_>,
        ) -> Result<crate::table::DeleteResult> {
            self.inner.delete(predicate).await
        }

        async fn update(
            &self,
            update: crate::table::UpdateBuilder,
        ) -> Result<crate::table::UpdateResult> {
            self.inner.update(update).await
        }

        async fn create_index(&self, index: crate::index::IndexBuilder) -> Result<()> {
            self.inner.create_index(index).await
        }

        async fn create_index_async(
            &self,
            index: crate::index::IndexBuilder,
        ) -> Result<crate::job::Job> {
            self.inner.create_index_async(index).await
        }

        async fn list_indices(&self) -> Result<Vec<crate::index::IndexConfig>> {
            self.inner.list_indices().await
        }

        async fn drop_index(&self, name: &str) -> Result<()> {
            self.inner.drop_index(name).await
        }

        async fn prewarm_index(&self, name: &str) -> Result<()> {
            self.inner.prewarm_index(name).await
        }

        async fn prewarm_data(&self, columns: Option<Vec<String>>) -> Result<()> {
            self.inner.prewarm_data(columns).await
        }

        async fn index_stats(
            &self,
            index_name: &str,
        ) -> Result<Option<crate::index::IndexStatistics>> {
            self.inner.index_stats(index_name).await
        }

        async fn merge_insert(
            &self,
            params: crate::table::merge::MergeInsertBuilder,
            new_data: Box<dyn crate::data::scannable::Scannable>,
        ) -> Result<crate::table::MergeResult> {
            self.inner.merge_insert(params, new_data).await
        }

        async fn tags(&self) -> Result<Box<dyn crate::table::Tags + '_>> {
            self.inner.tags().await
        }

        async fn optimize(
            &self,
            action: crate::table::optimize::OptimizeAction,
        ) -> Result<crate::table::optimize::OptimizeStats> {
            self.inner.optimize(action).await
        }

        async fn add_columns(
            &self,
            transforms: crate::table::NewColumnTransform,
            read_columns: Option<Vec<String>>,
        ) -> Result<crate::table::schema_evolution::AddColumnsResult> {
            self.inner.add_columns(transforms, read_columns).await
        }

        async fn alter_columns(
            &self,
            alterations: &[crate::table::ColumnAlteration],
        ) -> Result<crate::table::schema_evolution::AlterColumnsResult> {
            self.inner.alter_columns(alterations).await
        }

        async fn drop_columns(
            &self,
            columns: &[&str],
        ) -> Result<crate::table::schema_evolution::DropColumnsResult> {
            self.inner.drop_columns(columns).await
        }

        async fn version(&self) -> Result<u64> {
            self.inner.version().await
        }

        async fn checkout_current(&self) -> Result<Arc<dyn BaseTable>> {
            Ok(Arc::new(Self {
                inner: self.inner.checkout_current().await?,
                ..self.clone()
            }))
        }

        async fn checkout(&self, version: u64) -> Result<()> {
            self.inner.checkout(version).await
        }

        async fn checkout_tag(&self, tag: &str) -> Result<()> {
            self.inner.checkout_tag(tag).await
        }

        async fn checkout_latest(&self) -> Result<()> {
            self.inner.checkout_latest().await
        }

        async fn restore(&self) -> Result<()> {
            self.inner.restore().await
        }

        async fn list_versions(&self) -> Result<Vec<crate::table::Version>> {
            self.inner.list_versions().await
        }

        async fn create_branch(
            &self,
            name: &str,
            from: lance::dataset::refs::Ref,
        ) -> Result<Arc<dyn BaseTable>> {
            self.inner.create_branch(name, from).await
        }

        async fn checkout_branch(&self, name: &str) -> Result<Arc<dyn BaseTable>> {
            self.inner.checkout_branch(name).await
        }

        async fn list_branches(&self) -> Result<HashMap<String, crate::table::BranchContents>> {
            self.inner.list_branches().await
        }

        async fn delete_branch(&self, name: &str) -> Result<()> {
            self.inner.delete_branch(name).await
        }

        fn current_branch(&self) -> Option<String> {
            self.inner.current_branch()
        }

        async fn table_definition(&self) -> Result<crate::table::TableDefinition> {
            self.inner.table_definition().await
        }

        async fn uri(&self) -> Result<String> {
            self.inner.uri().await
        }

        async fn storage_options(&self) -> Option<HashMap<String, String>> {
            self.inner.initial_storage_options().await
        }

        async fn initial_storage_options(&self) -> Option<HashMap<String, String>> {
            self.inner.initial_storage_options().await
        }

        async fn latest_storage_options(&self) -> Result<Option<HashMap<String, String>>> {
            self.inner.latest_storage_options().await
        }

        async fn wait_for_index(
            &self,
            index_names: &[&str],
            timeout: std::time::Duration,
        ) -> Result<()> {
            self.inner.wait_for_index(index_names, timeout).await
        }

        async fn stats(&self) -> Result<crate::table::TableStatistics> {
            self.inner.stats().await
        }
    }

    #[tokio::test]
    async fn test_take_offsets_identity_empty_stream_returns_empty_batch() {
        let base_table = lance_datagen::gen_batch()
            .col("id", lance_datagen::array::step::<Int32Type>())
            .col("val", lance_datagen::array::step::<UInt64Type>())
            .into_mem_table("empty_identity", RowCount::from(4), BatchCount::from(1))
            .await;

        let mock = Arc::new(MockBaseTable {
            inner: base_table.base_table().clone(),
            expose_native: false,
            empty_create_plan: true,
            in_flight: None,
            query_delay: std::time::Duration::ZERO,
            reverse: false,
        });
        let reader = PermutationReader::identity(mock).await.unwrap();
        let batch = reader.take_offsets(&[0], Select::All).await.unwrap();
        assert_eq!(batch.num_rows(), 0);
        assert_eq!(batch.num_columns(), 2);
        assert_eq!(batch.schema(), base_table.schema().await.unwrap());
    }

    #[tokio::test]
    async fn null_ids_fail_before_payload_lookup() {
        for expose_native in [false, true] {
            let mut reader = nullable_reader(vec![Some(2), None, Some(1)]).await;
            let peak = Arc::new(AtomicUsize::new(0));
            reader.base_table = Arc::new(MockBaseTable {
                inner: reader.base_table.clone(),
                expose_native,
                empty_create_plan: false,
                in_flight: Some((Arc::new(AtomicUsize::new(0)), peak.clone())),
                query_delay: std::time::Duration::ZERO,
                reverse: false,
            });
            assert_eq!(
                PermutationReader::can_gather_payloads(&reader.base_table, false),
                expose_native
            );
            assert_null_id_error(
                reader
                    .take_offsets(&[0, 1, 2], Select::All)
                    .await
                    .unwrap_err(),
            );
            let result = reader
                .read(Select::All, QueryExecutionOptions::default())
                .await;
            assert_null_id_error(result.err().expect("first batch must fail"));
            assert_eq!(peak.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn embedded_payload_readahead_is_bounded_and_ordered() {
        let (base, _, ids) = setup_permutation_tables(8).await;
        let schema = Arc::new(Schema::new(vec![Field::new(
            SRC_ROW_ID_COL,
            DataType::UInt64,
            false,
        )]));
        let consumed = Arc::new(AtomicUsize::new(0));
        let counter = consumed.clone();
        let batch_schema = schema.clone();
        let expected = ids.iter().map(|&id| id as i32).collect::<Vec<_>>();
        let batches = futures::stream::iter(ids.into_iter().map(move |id| {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(RecordBatch::try_new(
                batch_schema.clone(),
                vec![Arc::new(UInt64Array::from(vec![id]))],
            )
            .unwrap())
        }));
        let row_ids =
            DatasetRecordBatchStream::new(Box::pin(RecordBatchStreamAdapter::new(schema, batches)));
        let stream = PermutationReader::row_ids_to_batches(
            base.base_table().clone(),
            row_ids,
            Select::All,
            false,
            3,
        )
        .await
        .unwrap();
        // Obtaining the first payload should pull exactly one window of IDs.
        assert_eq!(consumed.load(Ordering::SeqCst), 3);
        assert_eq!(
            collect_from_stream::<Int32Type>(stream, "idx").await,
            expected
        );
    }

    #[tokio::test]
    async fn test_permutation_reader_non_native_payloads_stay_sequential() {
        let (base_table, row_ids_table, row_ids) = setup_permutation_tables(16).await;

        // `batch_readahead = Some(0)` must fail validation.
        let reader_zero = PermutationReader::try_from_tables(
            base_table.base_table().clone(),
            row_ids_table.base_table().clone(),
            0,
        )
        .await
        .unwrap();
        let err = reader_zero
            .read(
                Select::All,
                QueryExecutionOptions {
                    batch_readahead: Some(0),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(err, Err(Error::InvalidInput { .. })));

        for (readahead, expected_range) in [
            (None, 1usize..=1usize),
            (Some(1), 1usize..=1usize),
            (Some(4), 1usize..=1usize),
        ] {
            let cur = Arc::new(AtomicUsize::new(0));
            let max = Arc::new(AtomicUsize::new(0));
            let mock = Arc::new(MockBaseTable {
                inner: base_table.base_table().clone(),
                expose_native: false,
                empty_create_plan: false,
                in_flight: Some((cur, max.clone())),
                query_delay: std::time::Duration::from_millis(25),
                reverse: false,
            });
            let reader =
                PermutationReader::try_from_tables(mock, row_ids_table.base_table().clone(), 0)
                    .await
                    .unwrap();

            let stream = reader
                .read(
                    Select::All,
                    QueryExecutionOptions {
                        max_batch_length: 2,
                        batch_readahead: readahead,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let got = collect_from_stream::<Int32Type>(stream, "idx").await;
            let expected: Vec<i32> = row_ids.iter().map(|&id| id as i32).collect();
            assert_eq!(got, expected);

            let peak = max.load(Ordering::SeqCst);
            assert!(
                expected_range.contains(&peak),
                "readahead={readahead:?}: expected peak in {expected_range:?}, got {peak}"
            );
        }
    }

    #[tokio::test]
    async fn test_permutation_reader_diverse_types_metadata_and_bootstrap_duplicates() {
        use arrow_array::{
            BooleanArray, FixedSizeListArray, Float32Array, Float64Array, Int32Array,
            LargeBinaryArray, ListArray, StringArray, StructArray,
        };
        use arrow_buffer::OffsetBuffer;
        use arrow_schema::Fields;
        use lance_arrow::ARROW_EXT_NAME_KEY;
        use lance_arrow::json::ARROW_JSON_EXT_NAME;

        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let struct_fields = Fields::from(vec![Field::new("a", DataType::Int32, false)]);
        let json_field = Field::new("doc", DataType::Utf8, false).with_metadata(HashMap::from([(
            ARROW_EXT_NAME_KEY.into(),
            ARROW_JSON_EXT_NAME.into(),
        )]));
        let schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("id", DataType::Int32, false),
                Field::new("UserId", DataType::Int32, false),
                Field::new("score", DataType::Float64, false),
                Field::new("flag", DataType::Boolean, false),
                Field::new("blob_raw", DataType::LargeBinary, false),
                Field::new("label", DataType::Utf8, false),
                Field::new(
                    "vec",
                    DataType::FixedSizeList(
                        Arc::new(Field::new("item", DataType::Float32, true)),
                        2,
                    ),
                    false,
                ),
                Field::new(
                    "nums",
                    DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                    false,
                ),
                Field::new("nested", DataType::Struct(struct_fields.clone()), false),
                json_field,
            ],
            HashMap::from([("table_meta".into(), "kept".into())]),
        ));

        let n = 4usize;
        let vec_values = Float32Array::from(vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0]);
        let vec_arr = FixedSizeListArray::new(
            Arc::new(Field::new("item", DataType::Float32, true)),
            2,
            Arc::new(vec_values),
            None,
        );
        let nums_arr = ListArray::new(
            Arc::new(Field::new("item", DataType::Int32, true)),
            OffsetBuffer::new(vec![0i32, 1, 2, 3, 4].into()),
            Arc::new(Int32Array::from(vec![10, 20, 30, 40])),
            None,
        );
        let struct_arr = StructArray::new(
            struct_fields,
            vec![Arc::new(Int32Array::from(vec![100, 200, 300, 400]))],
            None,
        );
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![0, 1, 2, 3])),
                Arc::new(Int32Array::from(vec![10, 11, 12, 13])),
                Arc::new(Float64Array::from(vec![0.5, 1.5, 2.5, 3.5])),
                Arc::new(BooleanArray::from(vec![true, false, true, false])),
                Arc::new(LargeBinaryArray::from(vec![
                    b"aa".as_slice(),
                    b"bb".as_slice(),
                    b"cc".as_slice(),
                    b"dd".as_slice(),
                ])),
                Arc::new(StringArray::from(vec!["s0", "s1", "s2", "s3"])),
                Arc::new(vec_arr),
                Arc::new(nums_arr),
                Arc::new(struct_arr),
                Arc::new(StringArray::from(vec![
                    r#"{"k":0}"#,
                    r#"{"k":1}"#,
                    r#"{"k":2}"#,
                    r#"{"k":3}"#,
                ])),
            ],
        )
        .unwrap();
        let base_table = db.create_table("rich_tbl", batch).execute().await.unwrap();
        let base_rids = collect_column::<UInt64Type>(&base_table, "_rowid").await;

        // Bootstrap-sample style permutation with repeated row IDs.
        let perm_rids = vec![
            base_rids[2],
            base_rids[0],
            base_rids[2],
            base_rids[3],
            base_rids[0],
        ];
        let perm_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("row_id", DataType::UInt64, false),
                Field::new(SPLIT_ID_COLUMN, DataType::UInt64, false),
            ])),
            vec![
                Arc::new(UInt64Array::from(perm_rids.clone())),
                Arc::new(UInt64Array::from(vec![0u64; perm_rids.len()])),
            ],
        )
        .unwrap();
        let perm_table = virtual_table("rich_perm", &perm_batch).await;

        let reader = PermutationReader::try_from_tables(
            base_table.base_table().clone(),
            perm_table.base_table().clone(),
            0,
        )
        .await
        .unwrap();

        let dyn_sel = Select::dynamic(&[
            ("UserId", "UserId"),
            ("score", "score"),
            ("flag", "flag"),
            ("blob_raw", "blob_raw"),
            ("label", "label"),
            ("vec", "vec"),
            ("nums", "nums"),
            ("nested", "nested"),
            ("doc", "doc"),
        ]);
        for sel in [Select::All, dyn_sel] {
            let mut stream = reader
                .read(
                    sel.clone(),
                    QueryExecutionOptions {
                        max_batch_length: n as u32 + 1,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let got = stream.try_next().await.unwrap().unwrap();
            assert_eq!(got.num_rows(), 5);
            assert_eq!(
                got.schema()
                    .metadata()
                    .get("table_meta")
                    .map(String::as_str),
                Some("kept")
            );
            let taken = reader.take_offsets(&[0, 1, 2, 3, 4], sel).await.unwrap();
            assert_eq!(taken.schema(), got.schema());
            assert_eq!(
                taken["UserId"]
                    .as_primitive::<Int32Type>()
                    .values()
                    .as_ref(),
                &[12, 10, 12, 13, 10]
            );
        }

        // Dynamic alias for `_rowid` preserves legacy error.
        let bad_sel = Select::dynamic(&[(ROW_ID, "20 - id")]);
        let err = reader.take_offsets(&[0], bad_sel).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("Dynamic column 20 - id cannot be used to select _rowid"),
            "unexpected error: {err}"
        );

        // Missing/deleted row ID preserves legacy error.
        let missing_perm_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("row_id", DataType::UInt64, false),
                Field::new(SPLIT_ID_COLUMN, DataType::UInt64, false),
            ])),
            vec![
                Arc::new(UInt64Array::from(vec![u64::MAX])),
                Arc::new(UInt64Array::from(vec![0u64])),
            ],
        )
        .unwrap();
        let missing_perm = virtual_table("missing_perm", &missing_perm_batch).await;
        let missing_reader = PermutationReader::try_from_tables(
            base_table.base_table().clone(),
            missing_perm.base_table().clone(),
            0,
        )
        .await
        .unwrap();
        let missing_err = missing_reader
            .take_offsets(&[0], Select::All)
            .await
            .unwrap_err();
        assert!(
            missing_err
                .to_string()
                .contains("Base table returned no batches")
                || missing_err
                    .to_string()
                    .contains("Base table returned a different number of rows"),
            "unexpected error: {missing_err}"
        );
    }

    #[tokio::test]
    async fn test_pinned_and_branched_identity_reader_respects_query_table_pushdown() {
        use std::sync::Mutex;

        use arrow_array::Int32Array;
        use lance_namespace::LanceNamespace;
        use lance_namespace::models::{
            CountTableRowsRequest, QueryTableRequest as NamespaceQueryTableRequest,
        };

        type RecordedQuery = (Option<String>, Option<i64>, bool);

        #[derive(Debug)]
        struct SpyQueryNamespace {
            inner: Arc<dyn LanceNamespace>,
            recorded_queries: Arc<Mutex<Vec<RecordedQuery>>>,
        }

        #[async_trait::async_trait]
        impl LanceNamespace for SpyQueryNamespace {
            fn namespace_id(&self) -> String {
                self.inner.namespace_id()
            }

            async fn count_table_rows(
                &self,
                request: CountTableRowsRequest,
            ) -> lance_core::Result<i64> {
                self.inner.count_table_rows(request).await
            }

            async fn query_table(
                &self,
                request: NamespaceQueryTableRequest,
            ) -> lance_core::Result<bytes::Bytes> {
                self.recorded_queries.lock().unwrap().push((
                    request.branch.clone(),
                    request.version,
                    request.filter.is_some(),
                ));
                self.inner.query_table(request).await
            }
        }

        let ns_dir = tempfile::tempdir().unwrap();
        let inner: Arc<dyn LanceNamespace> = Arc::new(
            lance_namespace_impls::DirectoryNamespaceBuilder::new(ns_dir.path().to_str().unwrap())
                .build()
                .await
                .unwrap(),
        );
        let recorded_queries = Arc::new(Mutex::new(Vec::new()));
        let spy: Arc<dyn LanceNamespace> = Arc::new(SpyQueryNamespace {
            inner: inner.clone(),
            recorded_queries: recorded_queries.clone(),
        });

        let db = crate::connect_namespace(
            "dir",
            std::collections::HashMap::from([(
                "root".to_string(),
                ns_dir.path().to_str().unwrap().to_string(),
            )]),
        )
        .execute()
        .await
        .unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let v1_batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![10, 20]))],
        )
        .unwrap();
        let table = db.create_table("events", v1_batch).execute().await.unwrap();
        let v1 = table.version().await.unwrap();

        let v2_batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![30]))])
                .unwrap();
        table.add(v2_batch).execute().await.unwrap();

        // Create a branch at v1
        table.create_branch("dev", v1).await.unwrap();

        // 1) Version-pinned handle with QueryTable pushdown
        let pinned = table.as_native().unwrap().clone();
        pinned.checkout(v1).await.unwrap();
        let mut pinned_pushdown = pinned;
        pinned_pushdown.namespace_client = Some(spy.clone());
        pinned_pushdown
            .pushdown_operations
            .insert(crate::connection::NamespaceClientPushdownOperation::QueryTable);
        let pinned_arc: Arc<dyn BaseTable> = Arc::new(pinned_pushdown);

        recorded_queries.lock().unwrap().clear();
        let pinned_reader = PermutationReader::identity(pinned_arc).await.unwrap();
        let pinned_batches = pinned_reader
            .read(Select::columns(&["id"]), QueryExecutionOptions::default())
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let pinned_rows: usize = pinned_batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(pinned_rows, 2);
        let pinned_calls = recorded_queries.lock().unwrap().clone();
        assert!(
            pinned_calls
                .iter()
                .any(|(_, ver, has_filter)| *ver == Some(v1 as i64) && *has_filter),
            "expected pinned identity reader payload fetch to route through namespace.query_table with version={v1} and row_id filter, got {pinned_calls:?}"
        );

        // 2) Branched handle with QueryTable pushdown
        let branched_table = table.checkout_branch("dev", None).await.unwrap();
        let mut branched = branched_table.as_native().unwrap().clone();
        branched.namespace_client = Some(spy.clone());
        branched
            .pushdown_operations
            .insert(crate::connection::NamespaceClientPushdownOperation::QueryTable);
        let branched_arc: Arc<dyn BaseTable> = Arc::new(branched);

        recorded_queries.lock().unwrap().clear();
        let branched_reader = PermutationReader::identity(branched_arc).await.unwrap();
        let branched_batches = branched_reader
            .read(Select::columns(&["id"]), QueryExecutionOptions::default())
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let branched_rows: usize = branched_batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(branched_rows, 2);
        let branched_calls = recorded_queries.lock().unwrap().clone();
        assert!(
            branched_calls
                .iter()
                .any(|(branch, _, has_filter)| branch.as_deref() == Some("dev") && *has_filter),
            "expected branched identity reader payload fetch to route through namespace.query_table with branch=\"dev\" and row_id filter, got {branched_calls:?}"
        );

        // 3) Builder-created permutation (`base_only = true`) keeps the direct gather
        // fast path because `use_rte = Some(false)` always executes locally anyway.
        let live_table = db.open_table("events").execute().await.unwrap();
        let perm = PermutationBuilder::new(live_table.clone())
            .build()
            .await
            .unwrap();
        let mut live_pushdown = live_table.as_native().unwrap().clone();
        live_pushdown.namespace_client = Some(spy.clone());
        live_pushdown
            .pushdown_operations
            .insert(crate::connection::NamespaceClientPushdownOperation::QueryTable);
        let live_pushdown_arc: Arc<dyn BaseTable> = Arc::new(live_pushdown);
        assert!(PermutationReader::can_gather_payloads(
            &live_pushdown_arc,
            true
        ));
        assert!(!PermutationReader::can_gather_payloads(
            &live_pushdown_arc,
            false
        ));

        recorded_queries.lock().unwrap().clear();
        let perm_reader =
            PermutationReader::try_from_tables(live_pushdown_arc, perm.base_table().clone(), 0)
                .await
                .unwrap();
        let perm_batches = perm_reader
            .read(Select::columns(&["id"]), QueryExecutionOptions::default())
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let perm_rows: usize = perm_batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(perm_rows, 3);
        assert!(
            recorded_queries.lock().unwrap().is_empty(),
            "base_only=true permutation reader should stay on the direct gather fast path"
        );
    }

    /// Runs pushed-down reads, and can replace the table right before one.
    struct ReplacingNamespace {
        inner: Arc<dyn lance_namespace::LanceNamespace>,
        db: crate::Connection,
        requests: AtomicUsize,
        /// The number of requests to answer before the table is replaced.
        replace_after: AtomicUsize,
    }

    impl std::fmt::Debug for ReplacingNamespace {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("ReplacingNamespace")
        }
    }

    fn ids(ids: Vec<i32>) -> RecordBatch {
        RecordBatch::try_from_iter([(
            "id",
            Arc::new(arrow_array::Int32Array::from(ids)) as Arc<dyn Array>,
        )])
        .unwrap()
    }

    impl ReplacingNamespace {
        async fn replace(&self) {
            self.db.drop_table("reused", &[]).await.unwrap();
            let table = self.db.create_table("reused", ids(vec![90, 99]));
            assert_eq!(table.execute().await.unwrap().version().await.unwrap(), 1);
        }

        async fn before_answer(&self) {
            let answered = self.requests.fetch_add(1, Ordering::SeqCst);
            if answered == self.replace_after.load(Ordering::SeqCst) {
                self.replace().await;
            }
        }

        /// How many requests the reads in `read` sent.
        async fn count_requests<T>(&self, read: impl Future<Output = T>) -> (T, usize) {
            let before = self.requests.load(Ordering::SeqCst);
            let result = read.await;
            (result, self.requests.load(Ordering::SeqCst) - before)
        }
    }

    #[async_trait::async_trait]
    impl lance_namespace::LanceNamespace for ReplacingNamespace {
        fn namespace_id(&self) -> String {
            self.inner.namespace_id()
        }

        async fn count_table_rows(
            &self,
            request: lance_namespace::models::CountTableRowsRequest,
        ) -> lance_core::Result<i64> {
            self.before_answer().await;
            self.inner.count_table_rows(request).await
        }

        async fn query_table(
            &self,
            request: lance_namespace::models::QueryTableRequest,
        ) -> lance_core::Result<bytes::Bytes> {
            self.before_answer().await;
            self.inner.query_table(request).await
        }
    }

    /// A table with ids 10 and 20 whose handle is checked out to version 1 of
    /// main and sends its queries to the namespace.
    async fn pushed_down_table(
        dir: &tempfile::TempDir,
    ) -> (Arc<ReplacingNamespace>, Arc<dyn BaseTable>) {
        let root = dir.path().to_str().unwrap();
        let db = crate::connect_namespace(
            "dir",
            HashMap::from([("root".to_string(), root.to_string())]),
        );
        let namespace = Arc::new(ReplacingNamespace {
            inner: Arc::new(
                lance_namespace_impls::DirectoryNamespaceBuilder::new(root)
                    .build()
                    .await
                    .unwrap(),
            ),
            db: db.execute().await.unwrap(),
            requests: AtomicUsize::new(0),
            replace_after: AtomicUsize::new(usize::MAX),
        });
        let table = namespace.db.create_table("reused", ids(vec![10, 20]));
        let table = table.execute().await.unwrap();
        let mut native = table.as_native().unwrap().clone();
        native.checkout(1).await.unwrap();
        native.namespace_client = Some(namespace.clone());
        native
            .pushdown_operations
            .insert(crate::connection::NamespaceClientPushdownOperation::QueryTable);
        (namespace, Arc::new(native))
    }

    async fn read_ids(reader: &PermutationReader) -> Result<Vec<i32>> {
        let batches = reader
            .read(Select::columns(&["id"]), QueryExecutionOptions::default())
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        Ok(batches
            .iter()
            .flat_map(|batch| batch["id"].as_primitive::<Int32Type>().values().to_vec())
            .collect())
    }

    fn assert_replaced<T: std::fmt::Debug>(result: Result<T>) {
        assert!(
            matches!(result, Err(Error::SnapshotVerification { .. })),
            "{result:?}"
        );
    }

    /// A plan from before plans recorded the version of their base table.
    async fn plan_without_version() -> Table {
        let column = |ids: Vec<u64>| Arc::new(UInt64Array::from(ids)) as Arc<dyn Array>;
        let plan = RecordBatch::try_from_iter([
            (SRC_ROW_ID_COL, column(vec![0, 1])),
            (SPLIT_ID_COLUMN, column(vec![0, 0])),
        ]);
        virtual_table("plan", &plan.unwrap()).await
    }

    #[tokio::test]
    async fn pushed_down_identity_reads_of_a_replaced_table_fail() {
        // Replaced before the reader counts the table.
        let dir = tempfile::tempdir().unwrap();
        let (namespace, table) = pushed_down_table(&dir).await;
        namespace.replace().await;
        assert_replaced(PermutationReader::identity(table).await);

        // Replaced between the count and the first read.
        let dir = tempfile::tempdir().unwrap();
        let (namespace, table) = pushed_down_table(&dir).await;
        let (reader, requests) = namespace
            .count_requests(PermutationReader::identity(table))
            .await;
        let reader = reader.unwrap();
        assert!(requests > 0, "the count goes through the namespace");
        let (rows, requests) = namespace.count_requests(read_ids(&reader)).await;
        assert_eq!(rows.unwrap(), [10, 20]);
        assert_eq!(requests, 2, "one for the row ids and one for the rows");
        namespace.replace().await;
        assert_replaced(read_ids(&reader).await);
        // These never go through the namespace, and the old files are gone.
        let select = || Select::columns(&["id"]);
        let (range, requests) = namespace
            .count_requests(reader.take_range(0, 2, select()))
            .await;
        assert!(range.is_err(), "{range:?}");
        assert_eq!(requests, 0);
        let (offsets, requests) = namespace
            .count_requests(reader.take_offsets(&[0, 1], select()))
            .await;
        assert!(offsets.is_err(), "{offsets:?}");
        assert_eq!(requests, 0);

        // Replaced while the namespace runs one of two counts, the row id scan
        // or the read of the rows.
        for (answered, checked_out) in (0..4).flat_map(|n| [(n, true), (n, false)]) {
            let dir = tempfile::tempdir().unwrap();
            let (namespace, table) = pushed_down_table(&dir).await;
            if !checked_out {
                // The reader pins the version itself.
                table.checkout_latest().await.unwrap();
            }
            namespace.replace_after.store(answered, Ordering::SeqCst);
            let rows = async { read_ids(&PermutationReader::identity(table).await?).await };
            assert_replaced(rows.await);
            assert_eq!(namespace.requests.load(Ordering::SeqCst), answered + 1);
        }
    }

    #[tokio::test]
    async fn pushed_down_identity_reads_of_a_replaced_branch_fail() {
        async fn add_branch(main: &Arc<dyn BaseTable>, id: i32) {
            let branch = main.create_branch("exp", 1u64.into()).await.unwrap();
            let branch = Table::from(branch);
            branch.add(ids(vec![id])).execute().await.unwrap();
            assert_eq!(branch.version().await.unwrap(), 2);
        }
        fn assert_branch_replaced<T: std::fmt::Debug>(result: Result<T>) {
            let error = result.unwrap_err();
            assert!(matches!(error, Error::Lance { .. }), "{error:?}");
            assert!(
                error.to_string().contains("deleted and recreated"),
                "{error}"
            );
        }

        let dir = tempfile::tempdir().unwrap();
        let (namespace, table) = pushed_down_table(&dir).await;
        let main = namespace.db.open_table("reused").execute().await.unwrap();
        let main = main.base_table();
        add_branch(main, 30).await;
        let pinned = table.checkout_branch_version("exp", Some(2)).await.unwrap();
        let reader = PermutationReader::identity(pinned.clone()).await.unwrap();
        let (rows, requests) = namespace.count_requests(read_ids(&reader)).await;
        assert_eq!(rows.unwrap(), [10, 20, 30]);
        assert!(requests > 0, "the rows come from the namespace");

        main.delete_branch("exp").await.unwrap();
        add_branch(main, 99).await;
        assert_branch_replaced(read_ids(&reader).await);
        assert_branch_replaced(PermutationReader::identity(pinned).await);
    }

    #[tokio::test]
    async fn pushed_down_reads_of_a_plan_and_a_replaced_table_fail() {
        // The rows of a plan without a version come from the namespace.
        let dir = tempfile::tempdir().unwrap();
        let (namespace, table) = pushed_down_table(&dir).await;
        let plan = plan_without_version().await;
        let reader = PermutationReader::try_from_tables(table, plan.base_table().clone(), 0)
            .await
            .unwrap();
        let (rows, requests) = namespace.count_requests(read_ids(&reader)).await;
        assert_eq!(rows.unwrap(), [10, 20]);
        assert_eq!(requests, 1);
        namespace.replace().await;
        assert_replaced(read_ids(&reader).await);

        // Those of other plans are read directly, and their files are gone.
        let dir = tempfile::tempdir().unwrap();
        let (namespace, table) = pushed_down_table(&dir).await;
        let plan = PermutationBuilder::new(Table::from(table.clone())).build();
        let plan = plan.await.unwrap();
        let reader = PermutationReader::try_from_tables(table, plan.base_table().clone(), 0)
            .await
            .unwrap();
        namespace.replace().await;
        let rows = read_ids(&reader).await;
        assert!(rows.is_err(), "{rows:?}");
        assert_eq!(namespace.requests.load(Ordering::SeqCst), 0);
    }

    /// Requiring a snapshot leaves the namespace in charge of who may read it.
    #[tokio::test]
    async fn required_snapshots_are_still_read_through_the_namespace() {
        let dir = tempfile::tempdir().unwrap();
        let (namespace, table) = pushed_down_table(&dir).await;
        let id = table.snapshot_id().await.unwrap().unwrap();
        let required = table.require_snapshot(1, &id, true).await.unwrap();
        let (rows, requests) = namespace.count_requests(required.count_rows(None)).await;
        assert_eq!((rows.unwrap(), requests), (2, 1));
        namespace.replace().await;
        assert_replaced(required.count_rows(None).await);
    }

    #[tokio::test]
    async fn test_rejects_non_uint64_row_id_column() {
        use arrow_array::{Int32Array, Int64Array, UInt64Array};
        use arrow_schema::{Field, Schema};

        let tmp = tempfile::tempdir().unwrap();
        let db = crate::connect(tmp.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let base_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let base_batch = RecordBatch::try_new(
            base_schema.clone(),
            vec![Arc::new(Int32Array::from(vec![10, 20]))],
        )
        .unwrap();
        let base_table = db.create_table("base", base_batch).execute().await.unwrap();

        let bad_perm_schema = Arc::new(Schema::new(vec![
            Field::new(SRC_ROW_ID_COL, DataType::Int64, false),
            Field::new(SPLIT_ID_COLUMN, DataType::UInt64, false),
        ]));
        let bad_perm_batch = RecordBatch::try_new(
            bad_perm_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![0, 1])),
                Arc::new(UInt64Array::from(vec![0, 0])),
            ],
        )
        .unwrap();
        let bad_perm_table = db
            .create_table("bad_perm", bad_perm_batch)
            .execute()
            .await
            .unwrap();

        let err = match PermutationReader::try_from_tables(
            base_table.base_table().clone(),
            bad_perm_table.base_table().clone(),
            0,
        )
        .await
        {
            Ok(_) => panic!("expected non-UInt64 row_id column to be rejected"),
            Err(err) => err,
        };
        assert!(matches!(err, Error::InvalidInput { .. }));
        assert!(err.to_string().contains("UInt64"));

        // Defense-in-depth: collect_row_ids returns InvalidInput instead of panicking.
        let bad_row_id_schema = Arc::new(Schema::new(vec![Field::new(
            SRC_ROW_ID_COL,
            DataType::Int64,
            false,
        )]));
        let bad_row_id_batch = RecordBatch::try_new(
            bad_row_id_schema.clone(),
            vec![Arc::new(Int64Array::from(vec![0, 1]))],
        )
        .unwrap();
        let stream: SendableRecordBatchStream =
            Box::pin(crate::arrow::SimpleRecordBatchStream::new(
                futures::stream::iter(vec![Ok(bad_row_id_batch)]),
                bad_row_id_schema,
            ));
        let err = PermutationReader::collect_row_ids(stream)
            .await
            .expect_err("expected collect_row_ids to reject non-UInt64 row_id");
        assert!(matches!(err, Error::InvalidInput { .. }));
        assert!(err.to_string().contains("UInt64"));
    }
}
