// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{
    collections::{HashMap, HashSet},
    ops::Range,
    sync::{Arc, Mutex},
};

use crate::{
    arrow::RecordBatchStream, error::PythonErrorExt, runtime::future_into_py, table::Table,
};
use arrow::{
    array::{Array, ArrayData, RecordBatch, UInt64Array},
    datatypes::DataType,
    pyarrow::{PyArrowType, ToPyArrow},
};
use lance_table::{
    format::RowIdMeta,
    rowids::{RowIdSequence, write_row_ids},
    transaction::{Operation, Transaction},
};
use lance_table_runtime::{CommitBuilder, TableSession};
use lancedb::{
    dataloader::permutation::{
        builder::{
            PermutationBuilder as LancePermutationBuilder, PermutationPersistMode,
            PermutationPersistOptions, ShuffleStrategy,
        },
        reader::PermutationReader,
        split::{SplitSizes, SplitStrategy},
        window::{WindowEnds, WindowRows, WindowSpec},
    },
    query::Select,
    table::SnapshotId,
};
use pyo3::{
    Bound, PyAny, PyRef, PyRefMut, PyResult, Python,
    exceptions::{PyRuntimeError, PyValueError},
    pyclass, pymethods,
    types::{PyAnyMethods, PyDict, PyDictMethods, PyType},
};

/// Version, branch, snapshot identity and commit.
type IdentitySnapshot = (u64, Option<String>, String, Option<String>);

fn table_from_py<'a>(table: Bound<'a, PyAny>) -> PyResult<Bound<'a, Table>> {
    if table.hasattr("_inner")? {
        Ok(table.getattr("_inner")?.cast_into::<Table>()?)
    } else if table.hasattr("_table")? {
        Ok(table
            .getattr("_table")?
            .getattr("_inner")?
            .cast_into::<Table>()?)
    } else {
        Err(PyRuntimeError::new_err(
            "Provided table does not appear to be a Table or RemoteTable instance",
        ))
    }
}

/// Create a permutation builder for the given table
#[pyo3::pyfunction]
pub fn async_permutation_builder(table: Bound<'_, PyAny>) -> PyResult<PyAsyncPermutationBuilder> {
    let table = table_from_py(table)?;
    let inner_table = table.borrow().inner_ref()?.clone();
    let inner_builder = LancePermutationBuilder::new(inner_table);

    Ok(PyAsyncPermutationBuilder {
        state: Arc::new(Mutex::new(PyAsyncPermutationBuilderState {
            builder: Some(inner_builder),
        })),
    })
}

/// Convert `(start, length)` pairs from Python.
pub(crate) fn parse_ranges(ranges: Vec<(u64, u64)>) -> PyResult<Vec<Range<u64>>> {
    ranges
        .into_iter()
        .map(|(start, length)| match start.checked_add(length) {
            Some(end) => Ok(start..end),
            None => Err(PyValueError::new_err(format!(
                "range of {length} rows at offset {start} is too long"
            ))),
        })
        .collect()
}

/// Convert the arguments that divide rows across splits. Exactly one must be given.
fn parse_split_sizes(
    ratios: Option<Vec<f64>>,
    counts: Option<Vec<u64>>,
    fixed: Option<u64>,
) -> PyResult<SplitSizes> {
    match (ratios, counts, fixed) {
        (Some(ratios), None, None) => Ok(SplitSizes::Percentages(ratios)),
        (None, Some(counts), None) => Ok(SplitSizes::Counts(counts)),
        (None, None, Some(fixed)) => Ok(SplitSizes::Fixed(fixed)),
        _ => Err(PyValueError::new_err(
            "Exactly one of 'ratios', 'counts', or 'fixed' must be provided",
        )),
    }
}

struct PyAsyncPermutationBuilderState {
    builder: Option<LancePermutationBuilder>,
}

#[pyclass(name = "AsyncPermutationBuilder")]
pub struct PyAsyncPermutationBuilder {
    state: Arc<Mutex<PyAsyncPermutationBuilderState>>,
}

impl PyAsyncPermutationBuilder {
    fn modify(
        &self,
        func: impl FnOnce(LancePermutationBuilder) -> LancePermutationBuilder,
    ) -> PyResult<Self> {
        let mut state = self.state.lock().unwrap();
        let builder = state
            .builder
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("Builder already consumed"))?;
        state.builder = Some(func(builder));
        Ok(Self {
            state: self.state.clone(),
        })
    }
}

#[pymethods]
impl PyAsyncPermutationBuilder {
    #[pyo3(signature = (*, ratios=None, counts=None, fixed=None, seed=None, clump_size=None, split_names=None))]
    pub fn split_random(
        slf: PyRefMut<'_, Self>,
        ratios: Option<Vec<f64>>,
        counts: Option<Vec<u64>>,
        fixed: Option<u64>,
        seed: Option<u64>,
        clump_size: Option<u64>,
        split_names: Option<Vec<String>>,
    ) -> PyResult<Self> {
        let sizes = parse_split_sizes(ratios, counts, fixed)?;

        slf.modify(|builder| {
            builder.with_split_strategy(
                SplitStrategy::Random {
                    seed,
                    sizes,
                    clump_size,
                },
                split_names,
            )
        })
    }

    #[pyo3(signature = (columns, split_weights, *, discard_weight=None, split_names=None))]
    pub fn split_hash(
        slf: PyRefMut<'_, Self>,
        columns: Vec<String>,
        split_weights: Vec<u64>,
        discard_weight: Option<u64>,
        split_names: Option<Vec<String>>,
    ) -> PyResult<Self> {
        let discard_weight = discard_weight.unwrap_or(0);
        slf.modify(|builder| {
            builder.with_split_strategy(
                SplitStrategy::Hash {
                    columns,
                    split_weights,
                    discard_weight,
                },
                split_names,
            )
        })
    }

    #[pyo3(signature = (*, ratios=None, counts=None, fixed=None, split_names=None))]
    pub fn split_sequential(
        slf: PyRefMut<'_, Self>,
        ratios: Option<Vec<f64>>,
        counts: Option<Vec<u64>>,
        fixed: Option<u64>,
        split_names: Option<Vec<String>>,
    ) -> PyResult<Self> {
        let sizes = parse_split_sizes(ratios, counts, fixed)?;

        slf.modify(|builder| {
            builder.with_split_strategy(SplitStrategy::Sequential { sizes }, split_names)
        })
    }

    #[pyo3(signature = (num_samples, *, ratios=None, counts=None, fixed=None, seed=None, split_names=None))]
    pub fn bootstrap_sample(
        slf: PyRefMut<'_, Self>,
        num_samples: u64,
        ratios: Option<Vec<f64>>,
        counts: Option<Vec<u64>>,
        fixed: Option<u64>,
        seed: Option<u64>,
        split_names: Option<Vec<String>>,
    ) -> PyResult<Self> {
        let sizes = parse_split_sizes(ratios, counts, fixed)?;

        slf.modify(|builder| {
            builder.with_split_strategy(
                SplitStrategy::Bootstrap {
                    num_samples,
                    sizes,
                    seed,
                },
                split_names,
            )
        })
    }

    #[pyo3(signature = (num_samples, weight, *, replacement=true, ratios=None, counts=None, fixed=None, seed=None, split_names=None))]
    #[allow(clippy::too_many_arguments)]
    pub fn weighted_sample(
        slf: PyRefMut<'_, Self>,
        num_samples: u64,
        weight: String,
        replacement: bool,
        ratios: Option<Vec<f64>>,
        counts: Option<Vec<u64>>,
        fixed: Option<u64>,
        seed: Option<u64>,
        split_names: Option<Vec<String>>,
    ) -> PyResult<Self> {
        let sizes = parse_split_sizes(ratios, counts, fixed)?;

        slf.modify(|builder| {
            builder.with_split_strategy(
                SplitStrategy::Weighted {
                    weight,
                    num_samples,
                    replacement,
                    sizes,
                    seed,
                },
                split_names,
            )
        })
    }

    pub fn split_calculated(
        slf: PyRefMut<'_, Self>,
        calculation: String,
        split_names: Option<Vec<String>>,
    ) -> PyResult<Self> {
        slf.modify(|builder| {
            builder.with_split_strategy(SplitStrategy::Calculated { calculation }, split_names)
        })
    }

    pub fn shuffle(
        slf: PyRefMut<'_, Self>,
        seed: Option<u64>,
        clump_size: Option<u64>,
    ) -> PyResult<Self> {
        slf.modify(|builder| {
            builder.with_shuffle_strategy(ShuffleStrategy::Random { seed, clump_size })
        })
    }

    /// Make each entry a window, of `length` rows or with `offsets` for each column.
    #[pyo3(signature = (stride, *, length=None, offsets=None, pad=true, key=None, time_column=None))]
    pub fn windows(
        slf: PyRefMut<'_, Self>,
        stride: u64,
        length: Option<u64>,
        offsets: Option<HashMap<String, Vec<i64>>>,
        pad: bool,
        key: Option<String>,
        time_column: Option<String>,
    ) -> PyResult<Self> {
        let mut windows = match (length, offsets) {
            (Some(length), None) => WindowSpec::fixed(length, stride),
            (None, Some(offsets)) => {
                let at_ends = if pad {
                    WindowEnds::Pad
                } else {
                    WindowEnds::Drop
                };
                WindowSpec::offsets(offsets, stride, at_ends)
            }
            _ => {
                return Err(PyValueError::new_err(
                    "windows need either a length or offsets",
                ));
            }
        };
        if let Some(key) = key {
            windows = windows.with_key(key);
        }
        if let Some(time_column) = time_column {
            windows = windows.with_time_column(time_column);
        }
        slf.modify(|builder| builder.with_windows(windows))
    }

    pub fn filter(slf: PyRefMut<'_, Self>, filter: String) -> PyResult<Self> {
        slf.modify(|builder| builder.with_filter(filter))
    }

    pub fn use_scalar_index(slf: PyRefMut<'_, Self>, enabled: bool) -> PyResult<Self> {
        slf.modify(|builder| builder.with_use_scalar_index(enabled))
    }

    pub fn strict_snapshot(slf: PyRefMut<'_, Self>, enabled: bool) -> PyResult<Self> {
        slf.modify(|builder| builder.with_strict_snapshot(enabled))
    }

    /// Store the permutation table in a database.
    ///
    /// This is only supported for embedded databases. The destination table is
    /// created in the selected namespace, and an existing table is replaced only
    /// when ``mode="overwrite"`` is explicit.
    #[pyo3(signature = (db, table_name, *, namespace_path=None, mode="create"))]
    pub fn persist(
        slf: PyRefMut<'_, Self>,
        db: PyRef<'_, crate::connection::Connection>,
        table_name: String,
        namespace_path: Option<Vec<String>>,
        mode: &str,
    ) -> PyResult<Self> {
        let mode = match mode {
            "create" => PermutationPersistMode::Create,
            "overwrite" => PermutationPersistMode::Overwrite,
            other => {
                return Err(PyValueError::new_err(format!(
                    "Invalid mode {other}; expected 'create' or 'overwrite'"
                )));
            }
        };
        let database = db.database()?;
        let options = PermutationPersistOptions {
            namespace_path: namespace_path.unwrap_or_default(),
            mode,
        };

        slf.modify(|builder| builder.persist_with_options(database, table_name, options))
    }

    pub fn execute(slf: PyRefMut<'_, Self>) -> PyResult<Bound<'_, PyAny>> {
        let mut state = slf.state.lock().unwrap();
        let builder = state
            .builder
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("Builder already consumed"))?;

        future_into_py(slf.py(), async move {
            let table = builder.build().await.infer_error()?;
            Ok(Table::new(table))
        })
    }
}

#[pyclass(name = "PermutationReader")]
pub struct PyPermutationReader {
    reader: Arc<PermutationReader>,
}

impl PyPermutationReader {
    fn from_reader(reader: PermutationReader) -> Self {
        Self {
            reader: Arc::new(reader),
        }
    }

    pub(crate) fn parse_selection(selection: Option<Bound<'_, PyAny>>) -> PyResult<Select> {
        let Some(selection) = selection else {
            return Ok(Select::All);
        };
        let selection = selection.cast_into::<PyDict>()?;
        let selection = selection
            .iter()
            .map(|(key, value)| {
                let key = key.extract::<String>()?;
                let value = value.extract::<String>()?;
                Ok((key, value))
            })
            .collect::<PyResult<Vec<_>>>()?;
        Ok(Select::dynamic(&selection))
    }
}

#[pymethods]
impl PyPermutationReader {
    /// Restore the source row IDs on a fresh memory table rebuilt from its
    /// Arrow rows. Use stable IDs so they remain independent of how that
    /// write divided the data into fragments.
    #[staticmethod]
    fn _restore_memory_row_ids<'py>(
        table: Bound<'py, PyAny>,
        row_ids: PyArrowType<ArrayData>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let table = table_from_py(table)?;
        let inner = table.borrow().inner_ref()?.clone();
        if row_ids.0.data_type() != &DataType::UInt64 {
            return Err(PyValueError::new_err("Expected uint64 permutation row IDs"));
        }
        let ids = UInt64Array::from(row_ids.0);
        future_into_py(table.py(), async move {
            let dataset = inner
                .dataset()
                .ok_or_else(|| PyValueError::new_err("Expected a native in-memory table"))?
                .get()
                .await
                .infer_error()?;
            let manifest = dataset.manifest();
            if !dataset.uri().starts_with("memory://")
                || manifest.version != 1
                || manifest.uses_stable_row_ids()
            {
                return Err(PyValueError::new_err(
                    "Can only restore row IDs on a fresh in-memory table",
                ));
            }
            if ids.null_count() != 0 {
                return Err(PyValueError::new_err(
                    "In-memory permutation row IDs must be non-null",
                ));
            }
            let values: &[u64] = ids.values();
            // The ordinary storage-order scan produces ascending IDs. Only
            // allocate a set to validate uniqueness for other row orderings.
            let highest = if values.windows(2).all(|pair| pair[0] < pair[1]) {
                values.last().copied()
            } else {
                let unique = values.iter().copied().collect::<HashSet<_>>();
                if unique.len() != values.len() {
                    return Err(PyValueError::new_err(
                        "In-memory permutation row IDs must be unique",
                    ));
                }
                unique.into_iter().max()
            };
            let next_row_id = match highest {
                Some(id) => id.checked_add(1).ok_or_else(|| {
                    PyValueError::new_err("In-memory permutation row ID is out of range")
                })?,
                None => 0,
            };

            let mut remaining = values;
            let mut fragments = manifest.fragments.as_ref().clone();
            for fragment in &mut fragments {
                let row_count = fragment.physical_rows.ok_or_else(|| {
                    PyValueError::new_err("Missing row count in rebuilt in-memory table")
                })?;
                let (fragment_ids, rest) =
                    remaining.split_at_checked(row_count).ok_or_else(|| {
                        PyValueError::new_err("In-memory table and its row IDs differ in length")
                    })?;
                fragment.row_id_meta = Some(RowIdMeta::Inline(
                    write_row_ids(&RowIdSequence::from(fragment_ids)).into(),
                ));
                remaining = rest;
            }
            if !remaining.is_empty() {
                return Err(PyValueError::new_err(
                    "In-memory table and its row IDs differ in length",
                ));
            }
            let transaction = Transaction::new(
                manifest.version,
                Operation::Merge {
                    fragments,
                    schema: manifest.schema.clone(),
                    preserves_nullability: true,
                },
                None,
            );
            let session = dataset.session();
            let table_session: &TableSession = session.as_ref().as_ref();
            CommitBuilder::new(dataset.uri())
                .with_session(Arc::new(table_session.clone()))
                .with_max_retries(0)
                .with_stable_row_id_migration_activation(next_row_id)
                .execute(transaction)
                .await
                .map_err(lancedb::error::Error::from)
                .infer_error()?;
            inner.base_table().checkout_latest().await.infer_error()
        })
    }

    #[classmethod]
    #[pyo3(signature = (base_table, permutation_table, split, *, strict_snapshot=false, _base_snapshot=None))]
    pub fn from_tables<'py>(
        cls: &Bound<'py, PyType>,
        base_table: Bound<'py, PyAny>,
        permutation_table: Option<Bound<'py, PyAny>>,
        split: u64,
        strict_snapshot: bool,
        _base_snapshot: Option<IdentitySnapshot>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if strict_snapshot && permutation_table.is_none() {
            return Err(PyValueError::new_err(
                "strict_snapshot requires a permutation table",
            ));
        }
        let base_table = table_from_py(base_table)?;
        let permutation_table = permutation_table.map(table_from_py).transpose()?;

        let base_table = base_table.borrow().inner_ref()?.base_table().clone();
        let permutation_table = permutation_table
            .map(|p| PyResult::Ok(p.borrow().inner_ref()?.base_table().clone()))
            .transpose()?;

        future_into_py(cls.py(), async move {
            let reader = if let Some(permutation_table) = permutation_table {
                let reader = if strict_snapshot {
                    PermutationReader::try_from_tables_strict(base_table, permutation_table, split)
                        .await
                } else {
                    PermutationReader::try_from_tables(base_table, permutation_table, split).await
                };
                reader.infer_error()?
            } else if let Some((version, branch, identity, commit)) = _base_snapshot {
                let id = SnapshotId { identity, commit };
                PermutationReader::identity_at(base_table, version, branch.as_deref(), &id)
                    .await
                    .infer_error()?
            } else {
                PermutationReader::identity(base_table)
                    .await
                    .infer_error()?
            };
            Ok(Self::from_reader(reader))
        })
    }

    /// What `from_tables` takes as `_base_snapshot` to read the same rows of a
    /// table without a permutation, or None if nothing identifies them.
    pub fn _identity_snapshot<'py>(slf: PyRef<'py, Self>) -> PyResult<Bound<'py, PyAny>> {
        let reader = slf.reader.clone();
        future_into_py(slf.py(), async move {
            let snapshot = reader.identity_snapshot().await.infer_error()?;
            Ok(snapshot.map(|(version, branch, id)| -> IdentitySnapshot {
                (version, branch, id.identity, id.commit)
            }))
        })
    }

    #[pyo3(signature = (selection=None))]
    pub fn output_schema<'py>(
        slf: PyRef<'py, Self>,
        selection: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let selection = Self::parse_selection(selection)?;
        let reader = slf.reader.clone();
        future_into_py(slf.py(), async move {
            let schema = reader.output_schema(selection).await.infer_error()?;
            Python::attach(|py| schema.to_pyarrow(py).map(|obj| obj.unbind()))
        })
    }

    #[pyo3(signature = ())]
    pub fn count_rows<'py>(slf: PyRef<'py, Self>) -> u64 {
        slf.reader.count_rows()
    }

    #[pyo3(signature = (offset))]
    pub fn with_offset<'py>(slf: PyRef<'py, Self>, offset: u64) -> PyResult<Bound<'py, PyAny>> {
        let reader = slf.reader.as_ref().clone();
        future_into_py(slf.py(), async move {
            let reader = reader.with_offset(offset).await.infer_error()?;
            Ok(Self::from_reader(reader))
        })
    }

    #[pyo3(signature = (limit))]
    pub fn with_limit<'py>(slf: PyRef<'py, Self>, limit: u64) -> PyResult<Bound<'py, PyAny>> {
        let reader = slf.reader.as_ref().clone();
        future_into_py(slf.py(), async move {
            let reader = reader.with_limit(limit).await.infer_error()?;
            Ok(Self::from_reader(reader))
        })
    }

    #[pyo3(signature = (selection=None, *, batch_size=None))]
    pub fn read<'py>(
        slf: PyRef<'py, Self>,
        selection: Option<Bound<'py, PyAny>>,
        batch_size: Option<u32>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let selection = Self::parse_selection(selection)?;
        let reader = slf.reader.clone();
        let batch_size = batch_size.unwrap_or(1024);
        future_into_py(slf.py(), async move {
            use lancedb::query::QueryExecutionOptions;
            let mut execution_options = QueryExecutionOptions::default();
            execution_options.max_batch_length = batch_size;
            let stream = reader
                .read(selection, execution_options)
                .await
                .infer_error()?;
            Ok(RecordBatchStream::new(stream))
        })
    }

    #[pyo3(signature = (indices, *, selection=None))]
    pub fn take_offsets<'py>(
        slf: PyRef<'py, Self>,
        indices: Vec<u64>,
        selection: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let selection = Self::parse_selection(selection)?;
        let reader = slf.reader.clone();
        future_into_py(slf.py(), async move {
            let batch = reader
                .take_offsets(&indices, selection)
                .await
                .infer_error()?;
            Ok(PyArrowType(batch))
        })
    }

    #[pyo3(signature = (start, length, *, selection=None))]
    pub fn take_range<'py>(
        slf: PyRef<'py, Self>,
        start: u64,
        length: u64,
        selection: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let selection = Self::parse_selection(selection)?;
        let reader = slf.reader.clone();
        future_into_py(slf.py(), async move {
            let batch = reader
                .take_range(start, length, selection)
                .await
                .infer_error()?;
            Ok(PyArrowType(batch))
        })
    }

    /// The distinct rows of the windows at `indices`, and a batch with one row per
    /// window: for each column the positions of its rows among them, or a mask.
    #[pyo3(signature = (indices, *, selection=None, _positions=None))]
    pub fn take_window_rows<'py>(
        slf: PyRef<'py, Self>,
        indices: Vec<u64>,
        selection: Option<Bound<'py, PyAny>>,
        _positions: Option<Vec<String>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let selection = Self::parse_selection(selection)?;
        let reader = slf.reader.clone();
        future_into_py(slf.py(), async move {
            let windows = reader
                .take_window_rows_with_positions(
                    &indices,
                    selection,
                    _positions.as_deref().unwrap_or_default(),
                )
                .await
                .infer_error()?;
            Ok((PyArrowType(windows.rows), PyArrowType(windows.windows)))
        })
    }

    /// One row per window, from what `take_window_rows` returns.
    #[staticmethod]
    fn _rows_to_windows(
        py: Python<'_>,
        rows: PyArrowType<RecordBatch>,
        windows: PyArrowType<RecordBatch>,
    ) -> PyResult<PyArrowType<RecordBatch>> {
        let windows = WindowRows {
            rows: rows.0,
            windows: windows.0,
        };
        let batch = py.detach(|| windows.to_windows()).infer_error()?;
        Ok(PyArrowType(batch))
    }
}
