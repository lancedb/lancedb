// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;
use std::time::Duration;

use crate::error::PythonErrorExt;
use crate::runtime::{block_on_interruptible, future_into_py};
use arrow::{
    array::RecordBatch,
    datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef},
    pyarrow::{IntoPyArrow, PyArrowType, Table as PyArrowTable, ToPyArrow},
    record_batch::{RecordBatchIterator, RecordBatchReader as ArrowRecordBatchReader},
};
use futures::{TryStreamExt, stream::StreamExt};
use lance_arrow::{ARROW_EXT_META_KEY, ARROW_EXT_NAME_KEY};
use lancedb::{
    arrow::SendableRecordBatchStream,
    query::{ExecutableQuery, QueryExecutionOptions},
};
use pyo3::{
    Bound, Py, PyAny, PyRef, PyResult, Python,
    exceptions::{PyRuntimeError, PyStopAsyncIteration, PyValueError},
    pyclass, pyfunction, pymethods,
    sync::PyOnceLock,
    types::PyAnyMethods,
};

fn with_extension_metadata(fields: &Fields, registered: &dyn Fn(&str) -> bool) -> Option<Fields> {
    let mut updated = None;
    for (index, field) in fields.iter().enumerate() {
        if let Some(field) = field_with_extension_metadata(field, registered) {
            updated.get_or_insert_with(|| fields.to_vec())[index] = field;
        }
    }
    updated.map(Fields::from)
}

fn field_with_extension_metadata(
    field: &Field,
    registered: &dyn Fn(&str) -> bool,
) -> Option<FieldRef> {
    let data_type = type_with_extension_metadata(field.data_type(), registered);
    let needs_metadata = !field.metadata().contains_key(ARROW_EXT_META_KEY)
        && field
            .metadata()
            .get(ARROW_EXT_NAME_KEY)
            .is_some_and(|name| !name.is_empty() && registered(name));
    if data_type.is_none() && !needs_metadata {
        return None;
    }

    let mut field = field.clone();
    if let Some(data_type) = data_type {
        field = field.with_data_type(data_type);
    }
    if needs_metadata {
        field
            .metadata_mut()
            .insert(ARROW_EXT_META_KEY.to_owned(), String::new());
    }
    Some(Arc::new(field))
}

fn type_with_extension_metadata(
    data_type: &DataType,
    registered: &dyn Fn(&str) -> bool,
) -> Option<DataType> {
    Some(match data_type {
        DataType::Struct(fields) => DataType::Struct(with_extension_metadata(fields, registered)?),
        DataType::List(field) => DataType::List(field_with_extension_metadata(field, registered)?),
        DataType::LargeList(field) => {
            DataType::LargeList(field_with_extension_metadata(field, registered)?)
        }
        DataType::ListView(field) => {
            DataType::ListView(field_with_extension_metadata(field, registered)?)
        }
        DataType::LargeListView(field) => {
            DataType::LargeListView(field_with_extension_metadata(field, registered)?)
        }
        DataType::FixedSizeList(field, size) => {
            DataType::FixedSizeList(field_with_extension_metadata(field, registered)?, *size)
        }
        DataType::Map(field, sorted) => {
            DataType::Map(field_with_extension_metadata(field, registered)?, *sorted)
        }
        DataType::Dictionary(key, value) => DataType::Dictionary(
            key.clone(),
            Box::new(type_with_extension_metadata(value, registered)?),
        ),
        _ => return None,
    })
}

fn schema_with_extension_metadata(
    schema: &Schema,
    registered: &dyn Fn(&str) -> bool,
) -> Option<SchemaRef> {
    with_extension_metadata(schema.fields(), registered)
        .map(|fields| Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())))
}

/// Whether PyArrow has a type registered under this extension name.
fn is_registered_extension(name: &str, py: Python<'_>) -> bool {
    let probe = Field::new("", DataType::Null, true).with_metadata(
        [
            (ARROW_EXT_NAME_KEY.to_owned(), name.to_owned()),
            (ARROW_EXT_META_KEY.to_owned(), String::new()),
        ]
        .into(),
    );
    // PyArrow has no lookup, but it keeps the name in the field's metadata only
    // if no type is registered. A registered type can also reject null storage.
    let kept_name = probe.to_pyarrow(py).and_then(|field| {
        field
            .getattr("metadata")?
            .contains(ARROW_EXT_NAME_KEY.as_bytes())
    });
    !matches!(kept_name, Ok(true))
}

fn pyarrow_export_schema(py: Python<'_>, schema: &Schema) -> PyResult<Option<SchemaRef>> {
    static NEEDS_EXTENSION_METADATA: PyOnceLock<bool> = PyOnceLock::new();
    let needs_metadata = NEEDS_EXTENSION_METADATA.get_or_try_init(py, || {
        let major: u32 = py
            .import("pyarrow")?
            .getattr("cpp_version_info")?
            .getattr("major")?
            .extract()?;
        PyResult::Ok(major == 16)
    })?;
    // PyArrow 16's C importer deletes the missing metadata key of a registered
    // type at index -1. Other types keep their stored metadata, which writes
    // must match.
    Ok(if *needs_metadata {
        schema_with_extension_metadata(schema, &|name| is_registered_extension(name, py))
    } else {
        None
    })
}

pub(crate) fn schema_to_pyarrow<'py>(
    schema: &Schema,
    py: Python<'py>,
) -> PyResult<Bound<'py, PyAny>> {
    let export = pyarrow_export_schema(py, schema)?;
    export.as_deref().unwrap_or(schema).to_pyarrow(py)
}

pub(crate) fn batch_to_pyarrow(batch: RecordBatch, py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
    let batch = match pyarrow_export_schema(py, batch.schema_ref())? {
        Some(schema) => batch
            .with_schema(schema)
            .map_err(|err| PyValueError::new_err(err.to_string()))?,
        None => batch,
    };
    batch.to_pyarrow(py)
}

pub(crate) fn reader_to_pyarrow(
    reader: Box<dyn ArrowRecordBatchReader + Send>,
    py: Python<'_>,
) -> PyResult<Bound<'_, PyAny>> {
    let Some(schema) = pyarrow_export_schema(py, &reader.schema())? else {
        return reader.into_pyarrow(py);
    };
    // The C stream advertises the schema once. Each batch exports only data.
    let reader: Box<dyn ArrowRecordBatchReader + Send> =
        Box::new(RecordBatchIterator::new(reader, schema));
    reader.into_pyarrow(py)
}

pub(crate) fn table_to_pyarrow(table: PyArrowTable, py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
    let Some(schema) = pyarrow_export_schema(py, &table.schema())? else {
        return table.into_pyarrow(py);
    };
    let (batches, _) = table.into_inner();
    let batches = batches
        .into_iter()
        .map(|batch| batch.with_schema(schema.clone()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| PyValueError::new_err(err.to_string()))?;
    PyArrowTable::try_new(batches, schema)
        .map_err(|err| PyValueError::new_err(err.to_string()))?
        .into_pyarrow(py)
}

#[pyfunction]
pub(crate) fn _validate_arrow_extensions(
    source: PyArrowType<Schema>,
    target: PyArrowType<Schema>,
) -> PyResult<()> {
    lancedb::table::datafusion::cast::validate_schema_cast_extensions(&source.0, &target.0)
        .infer_error()
}

#[pyclass]
pub struct RecordBatchStream {
    schema: SchemaRef,
    inner: Arc<tokio::sync::Mutex<Option<SendableRecordBatchStream>>>,
}

impl RecordBatchStream {
    pub fn new(inner: SendableRecordBatchStream) -> Self {
        let schema = inner.schema().clone();
        Self {
            schema,
            inner: Arc::new(tokio::sync::Mutex::new(Some(inner))),
        }
    }

    async fn next_batch(
        inner: &tokio::sync::Mutex<Option<SendableRecordBatchStream>>,
    ) -> PyResult<RecordBatch> {
        let mut slot = inner.lock().await;
        // Serialize reads with the mutex, but let this future own the stream.
        // Cancellation must drop the parked execution and its cache loader guards
        // even if Python keeps the reader alive. An empty slot marks cancellation.
        let mut stream = slot
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("Record batch stream was cancelled"))?;
        let next = stream.next().await;
        *slot = Some(stream);
        drop(slot);
        next.ok_or_else(|| PyStopAsyncIteration::new_err(""))?
            .infer_error()
    }
}

#[pymethods]
impl RecordBatchStream {
    #[getter]
    pub fn schema(&self, py: Python) -> PyResult<Py<PyAny>> {
        schema_to_pyarrow(&self.schema, py).map(Bound::unbind)
    }

    pub fn __aiter__(self_: PyRef<'_, Self>) -> PyRef<'_, Self> {
        self_
    }

    pub fn __anext__(self_: PyRef<'_, Self>) -> PyResult<Bound<'_, PyAny>> {
        let inner = self_.inner.clone();
        future_into_py(self_.py(), async move {
            let batch = Self::next_batch(&inner).await?;
            Python::attach(|py| batch_to_pyarrow(batch, py).map(Bound::unbind))
        })
    }
}

/// Execute `query` and collect every batch in Rust before returning to Python.
///
/// `to_arrow()` needs the complete table, so the default 1024-row output
/// slicing only adds work. Returning an Arrow C Stream reader also avoids a
/// Python future per batch while python materializes the table.
///
/// The stream is collected inside the returned future, so timeout and
/// cancellation keep the same observable behavior as reading the stream from
/// Python: errors surface from the awaited call and dropping the future drops
/// the underlying stream.
pub(crate) fn execute_to_reader<Q>(
    py: Python<'_>,
    query: Q,
    max_batch_length: Option<u32>,
    timeout: Option<Duration>,
    scan_memory: crate::query::ScanMemoryOptions,
) -> PyResult<Bound<'_, PyAny>>
where
    Q: ExecutableQuery + Send + 'static,
{
    future_into_py(py, async move {
        let reader = collect_to_reader(query, max_batch_length, timeout, scan_memory).await?;
        Python::attach(|py| reader_to_pyarrow(reader, py).map(Bound::unbind))
    })
}

/// Synchronous counterpart of [`execute_to_reader`].
///
/// The returned reader owns the collected batches; the caller converts it to
/// Python after reattaching to the interpreter. The wait releases the GIL and
/// keeps Python signal handlers on the calling thread.
pub(crate) fn execute_to_reader_sync<Q>(
    query: Q,
    max_batch_length: Option<u32>,
    timeout: Option<Duration>,
    scan_memory: crate::query::ScanMemoryOptions,
) -> PyResult<Box<dyn ArrowRecordBatchReader + Send>>
where
    Q: ExecutableQuery + Send + 'static,
{
    block_on_interruptible(collect_to_reader(
        query,
        max_batch_length,
        timeout,
        scan_memory,
    ))
}

async fn collect_to_reader<Q>(
    query: Q,
    max_batch_length: Option<u32>,
    timeout: Option<Duration>,
    scan_memory: crate::query::ScanMemoryOptions,
) -> PyResult<Box<dyn ArrowRecordBatchReader + Send>>
where
    Q: ExecutableQuery + Send + 'static,
{
    let mut options = QueryExecutionOptions::default();
    // `None` means the caller wants one eager result, not the core's
    // default batch size. An explicit value is still honored.
    options.max_batch_length = max_batch_length.unwrap_or(0);
    options.timeout = timeout;
    scan_memory.apply_to(&mut options);
    let stream = query.execute_with_options(options).await.infer_error()?;
    let schema = stream.schema();
    let batches = stream.try_collect::<Vec<_>>().await.infer_error()?;
    Ok(Box::new(RecordBatchIterator::new(
        batches.into_iter().map(Ok),
        schema,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{FutureExt, stream};
    use lancedb::arrow::SimpleRecordBatchStream;
    use pyo3::types::{PyDict, PyDictMethods};
    use tokio::sync::oneshot;

    #[test]
    fn extension_metadata_preserves_nested_batch_schema_and_buffers() {
        let schema = |metadata| {
            let item = Field::new("item", DataType::Int8, false).with_metadata(metadata);
            let tuple = DataType::FixedSizeList(Arc::new(item), 2);
            let dictionary = DataType::Dictionary(
                Box::new(DataType::Int8),
                Box::new(DataType::Struct(
                    vec![Field::new("pair", tuple, false)].into(),
                )),
            );
            let list = DataType::List(Arc::new(Field::new("item", dictionary, true)));
            let entries = Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Field::new("key", DataType::Utf8, false),
                        Field::new("value", list, true),
                    ]
                    .into(),
                ),
                false,
            );
            let already_serialized = Field::new("other", DataType::Int32, true).with_metadata(
                [
                    (ARROW_EXT_NAME_KEY.to_owned(), "example.other".to_owned()),
                    (ARROW_EXT_META_KEY.to_owned(), "existing".to_owned()),
                ]
                .into(),
            );
            Schema::new_with_metadata(
                vec![
                    Field::new("labels", DataType::Map(Arc::new(entries), true), false),
                    already_serialized,
                    Field::new("plain", DataType::Int64, true),
                ],
                [("source".to_owned(), "test".to_owned())].into(),
            )
        };
        let mut metadata: std::collections::HashMap<_, _> = [
            (ARROW_EXT_NAME_KEY.to_owned(), "example.tag".to_owned()),
            ("unrelated".to_owned(), "preserved".to_owned()),
        ]
        .into();
        let original = Arc::new(schema(metadata.clone()));
        metadata.insert(ARROW_EXT_META_KEY.to_owned(), String::new());
        let expected = schema(metadata);

        let exported = schema_with_extension_metadata(&original, &|_| true).unwrap();
        assert_eq!(exported.as_ref(), &expected);
        assert!(schema_with_extension_metadata(&expected, &|_| true).is_none());
        assert!(schema_with_extension_metadata(&original, &|_| false).is_none());

        let batch = RecordBatch::new_empty(original);
        let updated = batch.clone().with_schema(exported).unwrap();
        assert_eq!(updated.schema().as_ref(), &expected);
        assert!(Arc::ptr_eq(batch.column(0), updated.column(0)));
        assert_ne!(batch.schema(), updated.schema());
    }

    struct NotifyOnDrop(Py<PyAny>);

    impl Drop for NotifyOnDrop {
        fn drop(&mut self) {
            Python::attach(|py| {
                self.0.bind(py).call_method0("set").unwrap();
            });
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_read_drops_stream_while_reader_is_retained() {
        Python::initialize();
        Python::attach(|py| {
            let threading = py.import("threading").unwrap();
            let polled = threading.call_method0("Event").unwrap();
            let released = threading.call_method0("Event").unwrap();
            let on_poll = polled.clone().unbind();
            let on_drop = NotifyOnDrop(released.clone().unbind());
            // Model a cache loader guard held inside the stream's first poll.
            let stream = stream::once(async move {
                let _guard = on_drop;
                Python::attach(|py| {
                    on_poll.bind(py).call_method0("set").unwrap();
                });
                futures::future::pending::<lancedb::Result<RecordBatch>>().await
            });
            let reader = RecordBatchStream::new(Box::pin(SimpleRecordBatchStream::new(
                stream,
                Arc::new(Schema::empty()),
            )));
            let locals = PyDict::new(py);
            locals
                .set_item("reader", Py::new(py, reader).unwrap())
                .unwrap();
            locals.set_item("polled", polled).unwrap();
            locals.set_item("released", released).unwrap();
            py.run(
                c"import asyncio

async def read():
    return await reader.__anext__()

async def check():
    task = asyncio.create_task(read())
    assert await asyncio.to_thread(polled.wait, 5), 'stream was never polled'
    assert task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    else:
        raise AssertionError('read was not cancelled')
    # Keep both reader and task alive: cancellation must release the parked
    # execution without relying on Python reference counting or collection.
    assert await asyncio.to_thread(released.wait, 5), 'stream was retained after cancellation'
    try:
        await reader.__anext__()
    except RuntimeError as error:
        assert 'cancelled' in str(error)
    else:
        raise AssertionError('cancelled stream did not raise RuntimeError')

asyncio.run(check())",
                Some(&locals),
                None,
            )
            .unwrap();
        });
    }

    #[tokio::test]
    async fn cancelling_a_waiting_read_preserves_the_active_read() {
        let schema = Arc::new(Schema::empty());
        let batch = RecordBatch::new_empty(schema.clone());
        let expected = batch.clone();
        let (send, receive) = oneshot::channel();
        let stream = stream::once(async move {
            receive.await.unwrap();
            Ok(batch)
        });
        let reader = RecordBatchStream::new(Box::pin(SimpleRecordBatchStream::new(stream, schema)));

        let mut active = Box::pin(RecordBatchStream::next_batch(&reader.inner));
        assert!(futures::poll!(active.as_mut()).is_pending());
        let mut waiting = Box::pin(RecordBatchStream::next_batch(&reader.inner));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        drop(waiting);

        send.send(()).unwrap();
        assert_eq!(active.await.unwrap(), expected);
    }

    #[tokio::test]
    async fn completed_reads_preserve_remaining_batches_and_exhaustion() {
        let schema = Arc::new(Schema::empty());
        let batch = RecordBatch::new_empty(schema.clone());
        let stream = stream::iter([Ok(batch.clone()), Ok(batch.clone())]);
        let reader = RecordBatchStream::new(Box::pin(SimpleRecordBatchStream::new(stream, schema)));

        for _ in 0..2 {
            assert_eq!(
                RecordBatchStream::next_batch(&reader.inner).await.unwrap(),
                batch
            );
        }
        Python::initialize();
        for _ in 0..2 {
            let error = RecordBatchStream::next_batch(&reader.inner)
                .now_or_never()
                .expect("an exhausted stream must not wait")
                .unwrap_err();
            Python::attach(|py| assert!(error.is_instance_of::<PyStopAsyncIteration>(py)));
        }
    }
}
