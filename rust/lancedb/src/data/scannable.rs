// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Data source abstraction for LanceDB.
//!
//! This module provides a [`Scannable`] trait that allows input data sources to express
//! capabilities (row count, rescannability) so the insert pipeline can make
//! better decisions about write parallelism and retry strategies.

use std::{collections::HashMap, sync::Arc};

use crate::arrow::{
    SendableRecordBatchStream, SendableRecordBatchStreamExt, SimpleRecordBatchStream,
};
use crate::data::list_cast::cast_with_aligned_lists;
use crate::embeddings::{
    EmbeddingDefinition, EmbeddingFunction, EmbeddingRegistry, compute_embeddings_for_batch_async,
    compute_output_schema,
};
use crate::table::{ColumnDefinition, ColumnKind, TableDefinition};
use crate::{Error, Result};
use arrow_array::{
    ArrayRef, RecordBatch, RecordBatchIterator, RecordBatchOptions, RecordBatchReader,
};
use arrow_schema::{ArrowError, Field, FieldRef, Schema, SchemaRef};
use async_trait::async_trait;
use futures::stream::once;
use futures::{Stream, StreamExt};
use lance_arrow::deepcopy::deep_copy_batch_payload_size;
use lance_datafusion::utils::StreamingWriteSource;

pub trait Scannable: Send {
    /// Returns the schema of the data.
    fn schema(&self) -> SchemaRef;

    /// Read data as a stream of record batches matching [Self::schema].
    ///
    /// For rescannable sources (in-memory data like RecordBatch, Vec<RecordBatch>),
    /// this can be called multiple times and returns cloned data each time.
    ///
    /// For non-rescannable sources (streams, readers), this can only be called once.
    /// Calling it a second time returns a stream whose first item is an error.
    fn scan_as_stream(&mut self) -> SendableRecordBatchStream;

    /// Optional hint about the number of rows.
    ///
    /// When available, this allows the pipeline to estimate total data size
    /// and choose appropriate partitioning.
    fn num_rows(&self) -> Option<usize> {
        None
    }

    /// Whether the source can be re-read from the beginning.
    ///
    /// `true` for in-memory data (Tables, DataFrames) and disk-based sources (Datasets).
    /// `false` for streaming sources (DuckDB results, network streams).
    ///
    /// When true, the pipeline can retry failed writes by rescanning.
    fn rescannable(&self) -> bool {
        false
    }

    /// Split this source into smaller sources with at most `max_rows` rows each.
    ///
    /// Implementations that support splitting preserve the input schema and row
    /// order across the returned chunks using zero-copy slicing where possible.
    ///
    /// Returns [`Error::NotSupported`] if this source cannot be split, or
    /// [`Error::InvalidInput`] if `max_rows` is `0`.
    ///
    /// # Example
    ///
    /// Scan the returned chunks in order, processing each batch as it arrives:
    ///
    /// ```rust
    /// use futures::TryStreamExt;
    /// use lancedb::data::scannable::Scannable;
    ///
    /// async fn count_rows(source: &dyn Scannable) -> lancedb::Result<usize> {
    ///     let mut rows = 0;
    ///     for mut chunk in source.split(1_024)? {
    ///         let mut batches = chunk.scan_as_stream();
    ///         while let Some(batch) = batches.try_next().await? {
    ///             rows += batch.num_rows();
    ///         }
    ///     }
    ///     Ok(rows)
    /// }
    /// ```
    fn split(&self, max_rows: usize) -> Result<Vec<Box<dyn Scannable>>> {
        validate_split_max_rows(max_rows)?;
        Err(Error::NotSupported {
            message: "Splitting this scannable is not supported".to_string(),
        })
    }
}

fn validate_split_max_rows(max_rows: usize) -> Result<()> {
    if max_rows == 0 {
        return Err(Error::InvalidInput {
            message: "max_rows must be greater than 0".to_string(),
        });
    }
    Ok(())
}

impl std::fmt::Debug for dyn Scannable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Scannable")
            .field("schema", &self.schema())
            .field("num_rows", &self.num_rows())
            .field("rescannable", &self.rescannable())
            .finish()
    }
}

impl Scannable for RecordBatch {
    fn schema(&self) -> SchemaRef {
        Self::schema(self)
    }

    fn scan_as_stream(&mut self) -> SendableRecordBatchStream {
        let batch = self.clone();
        let schema = batch.schema();
        Box::pin(SimpleRecordBatchStream {
            schema,
            stream: once(async move { Ok(batch) }),
        })
    }

    fn num_rows(&self) -> Option<usize> {
        Some(Self::num_rows(self))
    }

    fn rescannable(&self) -> bool {
        true
    }

    fn split(&self, max_rows: usize) -> Result<Vec<Box<dyn Scannable>>> {
        validate_split_max_rows(max_rows)?;
        let total_rows = Self::num_rows(self);
        if total_rows <= max_rows {
            return Ok(vec![Box::new(self.clone())]);
        }

        let mut splits: Vec<Box<dyn Scannable>> = Vec::with_capacity(total_rows.div_ceil(max_rows));
        let mut offset = 0;
        while offset < total_rows {
            let len = (total_rows - offset).min(max_rows);
            splits.push(Box::new(self.slice(offset, len)));
            offset += len;
        }
        Ok(splits)
    }
}

/// The write plan binds column expressions to positions in the declared schema.
/// A later batch may list the same fields in another order. Match by name
/// before exposing it to a positional consumer, and reject incompatible fields.
fn align_batch_stream(
    schema: SchemaRef,
    stream: impl Stream<Item = Result<RecordBatch>> + Send + 'static,
) -> SendableRecordBatchStream {
    let expected = schema.clone();
    let stream = stream.enumerate().map(move |(position, item)| {
        item.and_then(|batch| align_batch_to_schema(batch, &expected, position + 1))
    });
    Box::pin(SimpleRecordBatchStream { schema, stream })
}

fn align_batch_to_schema(
    batch: RecordBatch,
    expected: &SchemaRef,
    batch_number: usize,
) -> Result<RecordBatch> {
    let actual = batch.schema_ref();
    if actual == expected {
        return Ok(batch);
    }

    let mismatch = |reason: String| Error::InvalidInput {
        message: format!("Input batch {batch_number} does not match the source schema: {reason}"),
    };
    if actual.fields().len() != expected.fields().len() {
        return Err(mismatch(format!(
            "expected {} fields, found {}",
            expected.fields().len(),
            actual.fields().len(),
        )));
    }
    let mut positions = HashMap::with_capacity(actual.fields().len());
    for (position, field) in actual.fields().iter().enumerate() {
        if positions.insert(field.name().as_str(), position).is_some() {
            return Err(mismatch(format!(
                "field '{}' appears more than once",
                field.name()
            )));
        }
    }
    let columns = expected
        .fields()
        .iter()
        .map(|field| {
            let name = field.name();
            let position = positions
                .remove(name.as_str())
                .ok_or_else(|| mismatch(format!("missing field '{name}'")))?;
            let source_field = actual.field(position);
            if source_field.data_type() != field.data_type()
                || source_field.metadata() != field.metadata()
            {
                return Err(mismatch(format!(
                    "field '{name}' has a different type or metadata"
                )));
            }
            let column = batch.column(position);
            if !field.is_nullable() && column.null_count() != 0 {
                return Err(mismatch(format!(
                    "non-nullable field '{name}' contains nulls"
                )));
            }
            Ok(column.clone())
        })
        .collect::<Result<Vec<_>>>()?;

    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(
        expected.clone(),
        columns,
        &options,
    )?)
}

impl Scannable for Vec<RecordBatch> {
    fn schema(&self) -> SchemaRef {
        if self.is_empty() {
            Arc::new(arrow_schema::Schema::empty())
        } else {
            self[0].schema()
        }
    }

    fn scan_as_stream(&mut self) -> SendableRecordBatchStream {
        if self.is_empty() {
            let schema = Scannable::schema(self);
            return Box::pin(SimpleRecordBatchStream {
                schema,
                stream: once(async {
                    Err(Error::InvalidInput {
                        message: "Cannot scan an empty Vec<RecordBatch>".to_string(),
                    })
                }),
            });
        }
        let schema = Scannable::schema(self);
        let batches = self.clone();
        let stream = futures::stream::iter(batches.into_iter().map(Ok));
        align_batch_stream(schema, stream)
    }

    fn num_rows(&self) -> Option<usize> {
        Some(self.iter().map(|b| b.num_rows()).sum())
    }

    fn rescannable(&self) -> bool {
        true
    }

    fn split(&self, max_rows: usize) -> Result<Vec<Box<dyn Scannable>>> {
        validate_split_max_rows(max_rows)?;
        if self.is_empty() {
            return Ok(Vec::new());
        }

        let schema = Scannable::schema(self);
        let total_rows: usize = self.iter().map(|b| b.num_rows()).sum();
        if total_rows <= max_rows {
            let mut aligned = Self::with_capacity(self.len());
            for (idx, batch) in self.iter().enumerate() {
                aligned.push(align_batch_to_schema(batch.clone(), &schema, idx + 1)?);
            }
            return Ok(vec![Box::new(aligned)]);
        }

        let mut splits: Vec<Box<dyn Scannable>> = Vec::with_capacity(total_rows.div_ceil(max_rows));
        let mut current: Self = Self::new();
        let mut current_rows = 0;

        for (idx, batch) in self.iter().enumerate() {
            let batch = align_batch_to_schema(batch.clone(), &schema, idx + 1)?;
            let batch_rows = batch.num_rows();
            let mut offset = 0;
            while offset < batch_rows {
                let take = (batch_rows - offset).min(max_rows - current_rows);
                current.push(batch.slice(offset, take));
                offset += take;
                current_rows += take;

                if current_rows == max_rows {
                    splits.push(Box::new(std::mem::take(&mut current)));
                    current_rows = 0;
                }
            }
        }

        if !current.is_empty() {
            splits.push(Box::new(current));
        }

        Ok(splits)
    }
}

/// Byte budget for the blocking-reader bridge.
///
/// Bounds the producer plus the channel queue by bytes, not just by batch
/// count: two very large batches would otherwise pin an unbounded amount of
/// memory. The budget is released when the consumer receives a batch, so one
/// batch may be in flight downstream on top of this limit.
const READER_BUFFER_BYTES: usize = 64 * 1024 * 1024;

struct ByteBudget {
    limit: usize,
    used: std::sync::Mutex<usize>,
    available: std::sync::Condvar,
}

impl ByteBudget {
    fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit: limit.max(1),
            used: std::sync::Mutex::new(0),
            available: std::sync::Condvar::new(),
        })
    }

    fn acquire(self: &Arc<Self>, bytes: usize) -> ByteBudgetGuard {
        let oversized = bytes >= self.limit;
        let charge = if oversized { self.limit } else { bytes.max(1) };
        let mut used = self.used.lock().unwrap_or_else(|e| e.into_inner());
        if oversized {
            // A batch larger than the whole budget cannot be admitted alongside
            // anything else: wait for the bridge to drain, then let it through
            // alone instead of deadlocking on an impossible permit.
            while *used > 0 {
                used = self.available.wait(used).unwrap_or_else(|e| e.into_inner());
            }
            *used = self.limit;
        } else {
            while *used + charge > self.limit {
                used = self.available.wait(used).unwrap_or_else(|e| e.into_inner());
            }
            *used += charge;
        }
        ByteBudgetGuard {
            budget: self.clone(),
            charge,
        }
    }
}

struct ByteBudgetGuard {
    budget: Arc<ByteBudget>,
    charge: usize,
}

impl Drop for ByteBudgetGuard {
    fn drop(&mut self) {
        let mut used = self.budget.used.lock().unwrap_or_else(|e| e.into_inner());
        *used = used.saturating_sub(self.charge);
        drop(used);
        self.budget.available.notify_all();
    }
}

pub struct RecordBatchReaderScannable {
    reader: Option<Box<dyn RecordBatchReader + Send>>,
    schema: SchemaRef,
}

impl RecordBatchReaderScannable {
    pub fn new(reader: Box<dyn RecordBatchReader + Send>) -> Self {
        let schema = RecordBatchReader::schema(reader.as_ref());
        Self {
            reader: Some(reader),
            schema,
        }
    }
}

impl Scannable for RecordBatchReaderScannable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn scan_as_stream(&mut self) -> SendableRecordBatchStream {
        let schema = self.schema.clone();
        let Some(reader) = self.reader.take() else {
            return Box::pin(SimpleRecordBatchStream {
                schema,
                stream: once(async {
                    Err(Error::InvalidInput {
                        message: "Reader has already been consumed".to_string(),
                    })
                }),
            });
        };

        // Bridge the blocking RecordBatchReader to an async stream via a channel.
        let (tx, rx) =
            tokio::sync::mpsc::channel::<(crate::Result<RecordBatch>, Option<ByteBudgetGuard>)>(2);
        let budget = ByteBudget::new(READER_BUFFER_BYTES);
        let handle = tokio::task::spawn_blocking(move || {
            let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                for batch in reader {
                    match batch {
                        Ok(batch) => {
                            // Hold a byte permit until this batch leaves the
                            // bridge, so the producer cannot run ahead.
                            let permit = budget.acquire(batch.get_array_memory_size());
                            if tx.blocking_send((Ok(batch), Some(permit))).is_err() {
                                return;
                            }
                        }
                        Err(err) => {
                            if tx.blocking_send((Err(err.into()), None)).is_err() {
                                return;
                            }
                        }
                    }
                }
            }))
            .is_err();
            if panicked {
                // A panic in the reader must not become a clean EOF: the write
                // path would otherwise commit a silently truncated input.
                let _ = tx.blocking_send((
                    Err(Error::Runtime {
                        message: "RecordBatchReader panicked while producing a batch".to_string(),
                    }),
                    None,
                ));
            }
        });
        let stream =
            futures::stream::unfold((rx, Some(handle)), |(mut rx, mut handle)| async move {
                if let Some((item, permit)) = rx.recv().await {
                    // Release the budget once the batch leaves the bridge.
                    drop(permit);
                    return Some((item, (rx, handle)));
                }
                match handle.take() {
                    Some(handle) => match handle.await {
                        Ok(()) => None,
                        Err(join_error) => Some((
                            Err(Error::Runtime {
                                message: format!(
                                    "RecordBatchReader blocking task failed: {join_error}"
                                ),
                            }),
                            (rx, None),
                        )),
                    },
                    None => None,
                }
            })
            .fuse();
        align_batch_stream(schema, stream)
    }
}

// Preserve the existing trait implementation for callers that explicitly use
// `Box<dyn RecordBatchReader + Send>` with APIs other than merge_insert.
impl Scannable for Box<dyn RecordBatchReader + Send> {
    fn schema(&self) -> SchemaRef {
        RecordBatchReader::schema(self.as_ref())
    }

    fn scan_as_stream(&mut self) -> SendableRecordBatchStream {
        let schema = Scannable::schema(self);
        RecordBatchReaderScannable::new(std::mem::replace(
            self,
            Box::new(RecordBatchIterator::new(
                vec![Err(ArrowError::InvalidArgumentError(
                    "Reader has already been consumed".into(),
                ))],
                schema,
            )),
        ))
        .scan_as_stream()
    }
}

pub trait IntoScannable {
    fn into_scannable(self) -> Box<dyn Scannable>;
}

impl IntoScannable for RecordBatch {
    fn into_scannable(self) -> Box<dyn Scannable> {
        Box::new(self)
    }
}

impl IntoScannable for Vec<RecordBatch> {
    fn into_scannable(self) -> Box<dyn Scannable> {
        Box::new(self)
    }
}

impl IntoScannable for SendableRecordBatchStream {
    fn into_scannable(self) -> Box<dyn Scannable> {
        Box::new(self)
    }
}

impl IntoScannable for Box<dyn Scannable> {
    fn into_scannable(self) -> Box<dyn Scannable> {
        self
    }
}

impl<R: RecordBatchReader + Send + 'static> IntoScannable for Box<R> {
    fn into_scannable(self) -> Box<dyn Scannable> {
        let reader: Box<dyn RecordBatchReader + Send> = self;
        Box::new(RecordBatchReaderScannable::new(reader))
    }
}

impl IntoScannable for Box<dyn RecordBatchReader + Send> {
    fn into_scannable(self) -> Box<dyn Scannable> {
        Box::new(RecordBatchReaderScannable::new(self))
    }
}

impl Scannable for SendableRecordBatchStream {
    fn schema(&self) -> SchemaRef {
        self.as_ref().schema()
    }

    fn scan_as_stream(&mut self) -> SendableRecordBatchStream {
        let schema = Scannable::schema(self);

        // Swap self with an error stream so a second call produces a clear error.
        let error_stream = Box::pin(SimpleRecordBatchStream {
            schema: schema.clone(),
            stream: once(async {
                Err(Error::InvalidInput {
                    message: "Stream has already been consumed".to_string(),
                })
            }),
        });
        align_batch_stream(schema, std::mem::replace(self, error_stream))
    }
}

#[cfg(feature = "polars")]
impl Scannable for polars::frame::DataFrame {
    fn schema(&self) -> SchemaRef {
        crate::polars_arrow_convertors::convert_polars_df_schema_to_arrow_rb_schema(
            self.schema().clone(),
        )
        .expect("failed to convert Polars DataFrame schema to Arrow schema")
    }

    fn scan_as_stream(&mut self) -> SendableRecordBatchStream {
        match crate::arrow::PolarsDataFrameRecordBatchReader::new(self.clone()) {
            Ok(reader) if tokio::runtime::Handle::try_current().is_ok() => {
                RecordBatchReaderScannable::new(Box::new(reader)).scan_as_stream()
            }
            // A DataFrame can also be scanned without a Tokio runtime.
            Ok(reader) => Box::pin(SimpleRecordBatchStream {
                schema: RecordBatchReader::schema(&reader),
                stream: futures::stream::iter(reader.map(|batch| batch.map_err(Into::into))),
            }),
            Err(e) => Box::pin(SimpleRecordBatchStream {
                schema: Arc::new(arrow_schema::Schema::empty()),
                stream: once(async move { Err(e) }),
            }),
        }
    }

    fn num_rows(&self) -> Option<usize> {
        Some(self.height())
    }

    fn rescannable(&self) -> bool {
        true
    }

    fn split(&self, max_rows: usize) -> Result<Vec<Box<dyn Scannable>>> {
        validate_split_max_rows(max_rows)?;
        let total_rows = self.height();
        if total_rows <= max_rows {
            return Ok(vec![Box::new(self.clone())]);
        }

        let mut splits: Vec<Box<dyn Scannable>> = Vec::with_capacity(total_rows.div_ceil(max_rows));
        let mut offset = 0usize;
        while offset < total_rows {
            let len = (total_rows - offset).min(max_rows);
            let offset_i64 = i64::try_from(offset).map_err(|_| Error::InvalidInput {
                message: format!("DataFrame split offset {offset} exceeds i64::MAX"),
            })?;
            splits.push(Box::new(self.slice(offset_i64, len)));
            offset += len;
        }
        Ok(splits)
    }
}

#[async_trait]
impl StreamingWriteSource for Box<dyn Scannable> {
    fn arrow_schema(&self) -> SchemaRef {
        self.schema()
    }

    fn into_stream(mut self) -> datafusion_physical_plan::SendableRecordBatchStream {
        self.scan_as_stream().into_df_stream()
    }
}

tokio::task_local! {
    // A blocking worker inherits the runtime flavor even though it can block.
    pub(crate) static BLOCKING_EMBEDDING_WRITE: ();
}

/// A scannable that applies embeddings to the stream.
pub struct WithEmbeddingsScannable {
    inner: Box<dyn Scannable>,
    embeddings: Vec<(EmbeddingDefinition, Arc<dyn EmbeddingFunction>)>,
    output_schema: SchemaRef,
    max_concurrent_batches: usize,
}

impl WithEmbeddingsScannable {
    /// Create a new WithEmbeddingsScannable.
    ///
    /// The embeddings are applied to the inner scannable's data as new columns.
    pub fn try_new(
        inner: Box<dyn Scannable>,
        embeddings: Vec<(EmbeddingDefinition, Arc<dyn EmbeddingFunction>)>,
    ) -> Result<Self> {
        let output_schema = compute_output_schema(&inner.schema(), &embeddings)?;

        // Build column definitions: Physical for base columns, Embedding for new ones
        let base_col_count = inner.schema().fields().len();
        let column_definitions: Vec<ColumnDefinition> = (0..base_col_count)
            .map(|_| ColumnDefinition {
                kind: ColumnKind::Physical,
            })
            .chain(embeddings.iter().map(|(ed, _)| ColumnDefinition {
                kind: ColumnKind::Embedding(ed.clone()),
            }))
            .collect();

        let table_definition = TableDefinition::new(output_schema, column_definitions);
        let output_schema = table_definition.into_rich_schema();

        Self::with_schema(inner, embeddings, output_schema)
    }

    /// Create a WithEmbeddingsScannable with a specific output schema.
    ///
    /// Use this when the stored embedding column types are already known (e.g.
    /// during add) to avoid nullability mismatches between the embedding
    /// function's declared type and the table's stored type.
    pub fn with_schema(
        inner: Box<dyn Scannable>,
        embeddings: Vec<(EmbeddingDefinition, Arc<dyn EmbeddingFunction>)>,
        output_schema: SchemaRef,
    ) -> Result<Self> {
        Ok(Self {
            inner,
            embeddings,
            output_schema,
            // Embeddings are computed before the input is split across write
            // partitions, so this is sized like the partition cap.
            max_concurrent_batches: lance_core::utils::tokio::get_num_compute_intensive_cpus(),
        })
    }
}

impl Scannable for WithEmbeddingsScannable {
    fn schema(&self) -> SchemaRef {
        self.output_schema.clone()
    }

    fn scan_as_stream(&mut self) -> SendableRecordBatchStream {
        let inner_stream = self.inner.scan_as_stream();
        let embeddings = self.embeddings.clone();
        let output_schema = self.output_schema.clone();
        let stream_schema = output_schema.clone();
        let max_concurrent_batches = self.max_concurrent_batches;

        let mapped_stream = inner_stream.map(move |batch_result| {
            let embeddings = embeddings.clone();
            let output_schema = output_schema.clone();
            async move {
                let batch = batch_result?;
                let result = compute_embeddings_for_batch_async(batch, embeddings).await?;
                // Look up columns by name (not position) so the result matches
                // the output schema even when columns appear in a different
                // order — e.g. `add_columns` placed a new column after the
                // embedding column, but the computed batch appends embeddings
                // at the end. Cast per-column because field metadata (e.g.
                // nested nullability) may also differ between the embedding
                // function output and the table.
                let columns: Vec<ArrayRef> = output_schema
                    .fields()
                    .iter()
                    .map(|field| {
                        let col = result.column_by_name(field.name()).ok_or_else(|| {
                            Error::InvalidInput {
                                message: format!(
                                    "Column '{}' required by the table schema was not present in the input batch",
                                    field.name()
                                ),
                            }
                        })?;
                        let target_type = field.data_type();
                        if col.data_type() == target_type {
                            Ok(col.clone())
                        } else {
                            cast_with_aligned_lists(col, target_type).map_err(Error::from)
                        }
                    })
                    .collect::<Result<_>>()?;
                let result = RecordBatch::try_new(output_schema, columns)?;
                Ok(result)
            }
        })
        .buffered(max_concurrent_batches);

        Box::pin(SimpleRecordBatchStream {
            schema: stream_schema,
            stream: mapped_stream,
        })
    }

    fn num_rows(&self) -> Option<usize> {
        self.inner.num_rows()
    }

    fn rescannable(&self) -> bool {
        self.inner.rescannable()
    }

    fn split(&self, max_rows: usize) -> Result<Vec<Box<dyn Scannable>>> {
        let inner_splits = self.inner.split(max_rows)?;
        Ok(inner_splits
            .into_iter()
            .map(|child| {
                Box::new(Self {
                    inner: child,
                    embeddings: self.embeddings.clone(),
                    output_schema: self.output_schema.clone(),
                    max_concurrent_batches: self.max_concurrent_batches,
                }) as Box<dyn Scannable>
            })
            .collect())
    }
}

/// Wrap `inner` so the embedding columns of `table_definition` are computed.
///
/// The output has the columns of `inner` with their own types, plus the
/// embedding columns typed like the table's, in the table's column order. Table
/// columns that `inner` doesn't have are left out. Nothing is cast to the table
/// schema here, [`Table::add`](crate::table::Table::add) does that afterwards.
///
/// Returns `inner` unchanged if there is no registry or no embedding column.
/// Fails if an embedding function is not registered, or if `inner` lacks the
/// source column of an embedding.
pub fn scannable_with_embeddings(
    inner: Box<dyn Scannable>,
    table_definition: &TableDefinition,
    registry: Option<&Arc<dyn EmbeddingRegistry>>,
) -> Result<Box<dyn Scannable>> {
    if let Some(registry) = registry {
        let mut embeddings = Vec::with_capacity(table_definition.column_definitions.len());
        for cd in table_definition.column_definitions.iter() {
            if let ColumnKind::Embedding(embedding_def) = &cd.kind {
                match registry.get(&embedding_def.embedding_name) {
                    Some(func) => {
                        embeddings.push((embedding_def.clone(), func));
                    }
                    None => {
                        return Err(Error::EmbeddingFunctionNotFound {
                            name: embedding_def.embedding_name.clone(),
                            reason: format!(
                                "Table was defined with an embedding column `{}` but no embedding function was found with that name within the registry.",
                                embedding_def.embedding_name
                            ),
                        });
                    }
                }
            }
        }

        if !embeddings.is_empty() {
            let output_schema =
                embedding_output_schema(&inner.schema(), table_definition, &embeddings)?;
            return Ok(Box::new(WithEmbeddingsScannable::with_schema(
                inner,
                embeddings,
                output_schema,
            )?));
        }
    }

    Ok(inner)
}

/// The input columns as they are, plus the embedding columns.
///
/// The input columns are left for the caller to cast to the table schema, as
/// for a table without embeddings. The embedding columns use the table's type
/// so their nested nullability matches what's stored, rather than the
/// embedding function's declared dest_type. Columns follow the table's order,
/// so the column definitions still line up after that cast.
///
/// The embeddings are only computed per batch, so nothing else checks an input
/// without batches before it overwrites the table. It fails here if it lacks
/// the source column of an embedding, and a type it declares for an embedding
/// column is ignored, since the embeddings might not cast to it.
fn embedding_output_schema(
    input_schema: &SchemaRef,
    table_definition: &TableDefinition,
    embeddings: &[(EmbeddingDefinition, Arc<dyn EmbeddingFunction>)],
) -> Result<SchemaRef> {
    for (embedding_def, _) in embeddings {
        let source_column = &embedding_def.source_column;
        if input_schema.field_with_name(source_column).is_err() {
            return Err(Error::InvalidInput {
                message: format!("Source column '{}' not found", source_column),
            });
        }
    }

    let embedding_columns: Vec<_> = embeddings
        .iter()
        .map(|(embedding_def, func)| {
            let name = embedding_def
                .dest_column
                .clone()
                .unwrap_or_else(|| format!("{}_embedding", embedding_def.source_column));
            (name, embedding_def, func)
        })
        .collect();
    let is_embedding = |name: &str| embedding_columns.iter().any(|(dest, ..)| dest == name);
    let table_schema = &table_definition.schema;

    let mut fields: Vec<FieldRef> = Vec::new();
    for table_field in table_schema.fields() {
        if is_embedding(table_field.name()) {
            fields.push(table_field.clone());
        } else if let Some((_, field)) = input_schema.fields().find(table_field.name()) {
            fields.push(field.clone());
        }
    }
    // An overwrite can bring columns the table doesn't have yet.
    for field in input_schema.fields() {
        if table_schema.field_with_name(field.name()).is_err() {
            fields.push(field.clone());
        }
    }
    for (name, _, func) in &embedding_columns {
        if !fields.iter().any(|field| field.name() == name) {
            let field = Field::new(name.clone(), func.dest_type()?.into_owned(), true);
            fields.push(Arc::new(field));
        }
    }

    let column_definitions = fields
        .iter()
        .map(|field| {
            let kind = match embedding_columns
                .iter()
                .find(|(dest, ..)| dest == field.name())
            {
                Some((_, embedding_def, _)) => ColumnKind::Embedding((*embedding_def).clone()),
                None => ColumnKind::Physical,
            };
            ColumnDefinition { kind }
        })
        .collect();
    let schema = Schema::new_with_metadata(fields, input_schema.metadata().clone());
    Ok(TableDefinition::new(Arc::new(schema), column_definitions).into_rich_schema())
}

/// A wrapper that buffers the first RecordBatch from a Scannable so we can
/// inspect it (e.g. to estimate data size) without losing it.
pub(crate) struct PeekedScannable {
    inner: Box<dyn Scannable>,
    peeked: Option<RecordBatch>,
    /// The first item from the stream, if it was an error. Stored so we can
    /// re-emit it from `scan_as_stream` instead of silently dropping it.
    first_error: Option<crate::Error>,
    stream: Option<SendableRecordBatchStream>,
}

impl PeekedScannable {
    pub fn new(inner: Box<dyn Scannable>) -> Self {
        Self {
            inner,
            peeked: None,
            first_error: None,
            stream: None,
        }
    }

    /// Reads and buffers the first batch from the inner scannable.
    /// Returns a clone of it. Subsequent calls return the same batch.
    ///
    /// Returns `None` if the stream is empty or the first item is an error.
    /// Errors are preserved and re-emitted by `scan_as_stream`.
    pub async fn peek(&mut self) -> Option<RecordBatch> {
        if self.peeked.is_some() {
            return self.peeked.clone();
        }
        // Already peeked and got an error or empty stream.
        if self.stream.is_some() || self.first_error.is_some() {
            return None;
        }
        let mut stream = self.inner.scan_as_stream();
        match stream.next().await {
            Some(Ok(batch)) => {
                self.peeked = Some(batch.clone());
                self.stream = Some(stream);
                Some(batch)
            }
            Some(Err(e)) => {
                self.first_error = Some(e);
                self.stream = Some(stream);
                None
            }
            None => {
                self.stream = Some(stream);
                None
            }
        }
    }
}

impl Scannable for PeekedScannable {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn num_rows(&self) -> Option<usize> {
        self.inner.num_rows()
    }

    fn rescannable(&self) -> bool {
        self.inner.rescannable()
    }

    fn split(&self, max_rows: usize) -> Result<Vec<Box<dyn Scannable>>> {
        validate_split_max_rows(max_rows)?;
        if self.peeked.is_some() || self.stream.is_some() || self.first_error.is_some() {
            return Err(Error::NotSupported {
                message: "Cannot split a PeekedScannable after peeking".to_string(),
            });
        }
        self.inner.split(max_rows)
    }

    fn scan_as_stream(&mut self) -> SendableRecordBatchStream {
        let schema = self.inner.schema();

        // If peek() hit an error, prepend it so downstream sees the error.
        let error_item = self.first_error.take().map(Err);

        match (self.peeked.take(), self.stream.take()) {
            (Some(batch), Some(rest)) => {
                let prepend = futures::stream::once(std::future::ready(Ok(batch)));
                Box::pin(SimpleRecordBatchStream {
                    schema,
                    stream: prepend.chain(rest),
                })
            }
            (Some(batch), None) => Box::pin(SimpleRecordBatchStream {
                schema,
                stream: futures::stream::once(std::future::ready(Ok(batch))),
            }),
            (None, Some(rest)) => {
                if let Some(err) = error_item {
                    let stream = futures::stream::once(std::future::ready(err));
                    Box::pin(SimpleRecordBatchStream { schema, stream })
                } else {
                    rest
                }
            }
            (None, None) => {
                // peek() was never called — just delegate
                self.inner.scan_as_stream()
            }
        }
    }
}

/// Bytes of data that the rows of `batch` cover, for [`estimate_write_partitions`].
///
/// [`RecordBatch::get_array_memory_size`] counts the whole allocation behind
/// every buffer. Columns decoded from Arrow IPC share one allocation, and a
/// slice keeps its parent's, so it can report many times the real size.
pub(crate) fn sample_batch_bytes(batch: &RecordBatch) -> usize {
    deep_copy_batch_payload_size(batch).unwrap_or_else(|_| batch.get_array_memory_size())
}

/// Compute the number of write partitions based on data size estimates.
///
/// `sample_bytes` and `sample_rows` come from a representative batch and are
/// used to estimate per-row size. Measure `sample_bytes` with
/// [`sample_batch_bytes`]. `total_rows_hint` is the total row count
/// when known; otherwise `sample_rows` row count is used as a lower bound
/// estimate.
///
/// Targets roughly 1 million rows or 64 MiB per partition, capped at
/// `max_partitions` (typically the number of available CPU cores).
pub(crate) fn estimate_write_partitions(
    sample_bytes: usize,
    sample_rows: usize,
    total_rows_hint: Option<usize>,
    max_partitions: usize,
) -> usize {
    if sample_rows == 0 {
        return 1;
    }
    let bytes_per_row = sample_bytes / sample_rows;
    let total_rows = total_rows_hint.unwrap_or(sample_rows);
    let total_bytes = total_rows * bytes_per_row;
    let by_rows = total_rows.div_ceil(1_000_000);
    let by_bytes = total_bytes.div_ceil(64 * 1024 * 1024);
    by_rows.max(by_bytes).max(1).min(max_partitions)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{RecordBatchIterator, record_batch};
    use futures::TryStreamExt;

    #[tokio::test]
    async fn test_record_batch_rescannable() {
        let mut batch = record_batch!(("id", Int64, [0, 1, 2])).unwrap();

        let stream1 = batch.scan_as_stream();
        let batches1: Vec<RecordBatch> = stream1.try_collect().await.unwrap();
        assert_eq!(batches1.len(), 1);
        assert_eq!(batches1[0], batch);

        assert!(batch.rescannable());
        let stream2 = batch.scan_as_stream();
        let batches2: Vec<RecordBatch> = stream2.try_collect().await.unwrap();
        assert_eq!(batches2.len(), 1);
        assert_eq!(batches2[0], batch);
    }

    #[tokio::test]
    async fn test_vec_batch_rescannable() {
        let mut batches = vec![
            record_batch!(("id", Int64, [0, 1])).unwrap(),
            record_batch!(("id", Int64, [2, 3, 4])).unwrap(),
        ];

        let stream1 = batches.scan_as_stream();
        let result1: Vec<RecordBatch> = stream1.try_collect().await.unwrap();
        assert_eq!(result1.len(), 2);
        assert_eq!(result1[0], batches[0]);
        assert_eq!(result1[1], batches[1]);

        assert!(batches.rescannable());
        let stream2 = batches.scan_as_stream();
        let result2: Vec<RecordBatch> = stream2.try_collect().await.unwrap();
        assert_eq!(result2.len(), 2);
        assert_eq!(result2[0], batches[0]);
        assert_eq!(result2[1], batches[1]);
    }

    #[test]
    fn test_vec_batch_num_rows() {
        let batches = vec![
            record_batch!(("id", Int64, [0, 1])).unwrap(),
            record_batch!(("id", Int64, [2, 3, 4])).unwrap(),
        ];
        assert_eq!(batches.num_rows(), Some(5));
        assert!(batches.rescannable());
    }

    #[tokio::test]
    async fn test_vec_batch_empty_errors() {
        let mut empty: Vec<RecordBatch> = vec![];
        let mut stream = empty.scan_as_stream();
        let result = stream.next().await;
        assert!(result.is_some());
        assert!(result.unwrap().is_err());
    }

    #[tokio::test]
    async fn test_reader_not_rescannable() {
        let batch = record_batch!(("id", Int64, [0, 1, 2])).unwrap();
        let schema = batch.schema();
        let mut reader: Box<dyn arrow_array::RecordBatchReader + Send> = Box::new(
            RecordBatchIterator::new(vec![Ok(batch.clone())], schema.clone()),
        );

        let stream1 = reader.scan_as_stream();
        let result1: Vec<RecordBatch> = stream1.try_collect().await.unwrap();
        assert_eq!(result1.len(), 1);
        assert_eq!(result1[0], batch);

        assert!(!reader.rescannable());
        // Second call returns a stream whose first item is an error
        let mut stream2 = reader.scan_as_stream();
        let result2 = stream2.next().await;
        assert!(result2.is_some());
        assert!(result2.unwrap().is_err());
    }

    #[tokio::test]
    async fn test_record_batch_reader_adapter_preserves_schema_and_errors_once() {
        let batch = record_batch!(("id", Int64, [0, 1])).unwrap();
        let schema = batch.schema();
        let reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            vec![Ok(batch.clone())],
            schema.clone(),
        ));
        let mut source = RecordBatchReaderScannable::new(reader);

        assert_eq!(source.schema(), schema);
        assert!(!source.rescannable());
        assert_eq!(
            source
                .scan_as_stream()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
            vec![batch]
        );

        let error = source
            .scan_as_stream()
            .try_collect::<Vec<_>>()
            .await
            .expect_err("second scan must fail");
        assert!(error.to_string().contains("already been consumed"));
    }

    #[tokio::test]
    async fn test_stream_not_rescannable() {
        let batch = record_batch!(("id", Int64, [0, 1, 2])).unwrap();
        let schema = batch.schema();
        let inner_stream = futures::stream::iter(vec![Ok(batch.clone())]);
        let mut stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream {
            schema: schema.clone(),
            stream: inner_stream,
        });

        let stream1 = stream.scan_as_stream();
        let result1: Vec<RecordBatch> = stream1.try_collect().await.unwrap();
        assert_eq!(result1.len(), 1);
        assert_eq!(result1[0], batch);

        assert!(!stream.rescannable());
        // Second call returns a stream whose first item is an error
        let mut stream2 = stream.scan_as_stream();
        let result2 = stream2.next().await;
        assert!(result2.is_some());
        assert!(result2.unwrap().is_err());
    }

    mod peeked_scannable_tests {
        use crate::test_utils::TestCustomError;

        use super::*;

        #[tokio::test]
        async fn test_peek_returns_first_batch() {
            let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();
            let mut peeked = PeekedScannable::new(Box::new(batch.clone()));

            let first = peeked.peek().await.unwrap();
            assert_eq!(first, batch);
        }

        #[tokio::test]
        async fn test_peek_is_idempotent() {
            let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();
            let mut peeked = PeekedScannable::new(Box::new(batch.clone()));

            let first = peeked.peek().await.unwrap();
            let second = peeked.peek().await.unwrap();
            assert_eq!(first, second);
        }

        #[tokio::test]
        async fn test_scan_after_peek_returns_all_data() {
            let batches = vec![
                record_batch!(("id", Int64, [1, 2])).unwrap(),
                record_batch!(("id", Int64, [3, 4, 5])).unwrap(),
            ];
            let mut peeked = PeekedScannable::new(Box::new(batches.clone()));

            let first = peeked.peek().await.unwrap();
            assert_eq!(first, batches[0]);

            let result: Vec<RecordBatch> = peeked.scan_as_stream().try_collect().await.unwrap();
            assert_eq!(result.len(), 2);
            assert_eq!(result[0], batches[0]);
            assert_eq!(result[1], batches[1]);
        }

        #[tokio::test]
        async fn test_scan_without_peek_passes_through() {
            let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();
            let mut peeked = PeekedScannable::new(Box::new(batch.clone()));

            let result: Vec<RecordBatch> = peeked.scan_as_stream().try_collect().await.unwrap();
            assert_eq!(result.len(), 1);
            assert_eq!(result[0], batch);
        }

        #[tokio::test]
        async fn test_delegates_num_rows() {
            let batches = vec![
                record_batch!(("id", Int64, [1, 2])).unwrap(),
                record_batch!(("id", Int64, [3])).unwrap(),
            ];
            let peeked = PeekedScannable::new(Box::new(batches));
            assert_eq!(peeked.num_rows(), Some(3));
        }

        #[tokio::test]
        async fn test_non_rescannable_stream_data_preserved() {
            let batches = vec![
                record_batch!(("id", Int64, [1, 2])).unwrap(),
                record_batch!(("id", Int64, [3])).unwrap(),
            ];
            let schema = batches[0].schema();
            let inner = futures::stream::iter(batches.clone().into_iter().map(Ok));
            let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream {
                schema,
                stream: inner,
            });

            let mut peeked = PeekedScannable::new(Box::new(stream));
            assert!(!peeked.rescannable());
            assert_eq!(peeked.num_rows(), None);

            let first = peeked.peek().await.unwrap();
            assert_eq!(first, batches[0]);

            // All data is still available via scan_as_stream
            let result: Vec<RecordBatch> = peeked.scan_as_stream().try_collect().await.unwrap();
            assert_eq!(result.len(), 2);
            assert_eq!(result[0], batches[0]);
            assert_eq!(result[1], batches[1]);
        }

        #[tokio::test]
        async fn test_error_in_first_batch_propagates() {
            let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "id",
                arrow_schema::DataType::Int64,
                false,
            )]));
            let inner = futures::stream::iter(vec![Err(Error::External {
                source: Box::new(TestCustomError),
            })]);
            let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream {
                schema,
                stream: inner,
            });

            let mut peeked = PeekedScannable::new(Box::new(stream));

            // peek returns None for errors
            assert!(peeked.peek().await.is_none());

            // But the error should come through when scanning
            let mut stream = peeked.scan_as_stream();
            let first = stream.next().await.unwrap();
            assert!(first.is_err());
            let err = first.unwrap_err();
            assert!(
                matches!(&err, Error::External { source } if source.downcast_ref::<TestCustomError>().is_some()),
                "Expected TestCustomError to be preserved, got: {err}"
            );
        }

        #[tokio::test]
        async fn test_error_in_later_batch_propagates() {
            let good_batch = record_batch!(("id", Int64, [1, 2])).unwrap();
            let schema = good_batch.schema();
            let inner = futures::stream::iter(vec![
                Ok(good_batch.clone()),
                Err(Error::External {
                    source: Box::new(TestCustomError),
                }),
            ]);
            let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream {
                schema,
                stream: inner,
            });

            let mut peeked = PeekedScannable::new(Box::new(stream));

            // peek succeeds with the first batch
            let first = peeked.peek().await.unwrap();
            assert_eq!(first, good_batch);

            // scan_as_stream should yield the first batch, then the error
            let mut stream = peeked.scan_as_stream();
            let batch1 = stream.next().await.unwrap().unwrap();
            assert_eq!(batch1, good_batch);

            let batch2 = stream.next().await.unwrap();
            assert!(batch2.is_err());
            let err = batch2.unwrap_err();
            assert!(
                matches!(&err, Error::External { source } if source.downcast_ref::<TestCustomError>().is_some()),
                "Expected TestCustomError to be preserved, got: {err}"
            );
        }

        #[tokio::test]
        async fn test_empty_stream_returns_none() {
            let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "id",
                arrow_schema::DataType::Int64,
                false,
            )]));
            let inner = futures::stream::empty();
            let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream {
                schema,
                stream: inner,
            });

            let mut peeked = PeekedScannable::new(Box::new(stream));
            assert!(peeked.peek().await.is_none());

            // Scanning an empty (post-peek) stream should yield nothing
            let result: Vec<RecordBatch> = peeked.scan_as_stream().try_collect().await.unwrap();
            assert!(result.is_empty());
        }
    }

    mod estimate_write_partitions_tests {
        use super::*;

        #[test]
        fn test_small_data_single_partition() {
            // 100 rows * 24 bytes/row = 2400 bytes — well under both thresholds
            assert_eq!(estimate_write_partitions(2400, 100, Some(100), 8), 1);
        }

        #[test]
        fn test_scales_by_row_count() {
            // 2.5M rows at 24 bytes/row — row threshold dominates
            // ceil(2_500_000 / 1_000_000) = 3
            assert_eq!(estimate_write_partitions(72, 3, Some(2_500_000), 8), 3);
        }

        #[test]
        fn test_scales_by_byte_size() {
            // 100k rows at 1KB/row exceeds one 64 MiB partition.
            let sample_bytes = 1_000 * 10;
            assert_eq!(
                estimate_write_partitions(sample_bytes, 10, Some(100_000), 8),
                2
            );
        }

        #[test]
        fn test_capped_at_max_partitions() {
            // 10M rows would want 10 partitions, but capped at 4
            assert_eq!(estimate_write_partitions(72, 3, Some(10_000_000), 4), 4);
        }

        #[test]
        fn test_zero_sample_rows_returns_one() {
            assert_eq!(estimate_write_partitions(0, 0, Some(1_000_000), 8), 1);
        }

        #[test]
        fn test_no_row_hint_uses_sample_size() {
            // Without a hint, uses sample_rows (3), which is small
            assert_eq!(estimate_write_partitions(72, 3, None, 8), 1);
        }

        #[test]
        fn test_always_at_least_one() {
            assert_eq!(estimate_write_partitions(24, 1, Some(1), 8), 1);
        }
    }

    mod embedding_tests {
        use super::*;
        use crate::embeddings::MemoryRegistry;
        use crate::table::{ColumnDefinition, ColumnKind};
        use crate::test_utils::embeddings::MockEmbed;
        use arrow_array::Array as _;
        use arrow_array::{ArrayRef, StringArray};
        use arrow_schema::{DataType, Field, Schema};

        #[tokio::test]
        async fn test_with_embeddings_scannable() {
            let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, false)]));
            let text_array = StringArray::from(vec!["hello", "world", "test"]);
            let batch =
                RecordBatch::try_new(schema.clone(), vec![Arc::new(text_array) as ArrayRef])
                    .unwrap();

            let mock_embedding: Arc<dyn EmbeddingFunction> = Arc::new(MockEmbed::new("mock", 4));
            let embedding_def = EmbeddingDefinition::new("text", "mock", Some("text_embedding"));

            let mut scannable = WithEmbeddingsScannable::try_new(
                Box::new(batch.clone()),
                vec![(embedding_def, mock_embedding)],
            )
            .unwrap();

            // Check that schema has the embedding column
            let output_schema = scannable.schema();
            assert_eq!(output_schema.fields().len(), 2);
            assert_eq!(output_schema.field(0).name(), "text");
            assert_eq!(output_schema.field(1).name(), "text_embedding");

            // Check num_rows and rescannable are preserved
            assert_eq!(scannable.num_rows(), Some(3));
            assert!(scannable.rescannable());

            // Read the data
            let stream = scannable.scan_as_stream();
            let results: Vec<RecordBatch> = stream.try_collect().await.unwrap();
            assert_eq!(results.len(), 1);

            let result_batch = &results[0];
            assert_eq!(result_batch.num_rows(), 3);
            assert_eq!(result_batch.num_columns(), 2);

            // Verify the embedding column is present and has the right shape
            let embedding_col = result_batch.column(1);
            assert_eq!(embedding_col.len(), 3);
        }

        #[tokio::test]
        async fn test_maybe_embedded_scannable_no_embeddings() {
            let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();

            // Create a table definition with no embedding columns
            let table_def = TableDefinition::new_from_schema(batch.schema());

            // Even with a registry, if there are no embedding columns, it's a passthrough
            let registry: Arc<dyn EmbeddingRegistry> = Arc::new(MemoryRegistry::new());
            let mut scannable =
                scannable_with_embeddings(Box::new(batch.clone()), &table_def, Some(&registry))
                    .unwrap();

            // Check that data passes through unchanged
            let stream = scannable.scan_as_stream();
            let results: Vec<RecordBatch> = stream.try_collect().await.unwrap();
            assert_eq!(results.len(), 1);
            assert_eq!(results[0], batch);
        }

        #[tokio::test]
        async fn test_maybe_embedded_scannable_with_embeddings() {
            let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, false)]));
            let text_array = StringArray::from(vec!["hello", "world"]);
            let batch =
                RecordBatch::try_new(schema.clone(), vec![Arc::new(text_array) as ArrayRef])
                    .unwrap();

            // Create a table definition with an embedding column
            let embedding_def = EmbeddingDefinition::new("text", "mock", Some("text_embedding"));
            let embedding_schema = Arc::new(Schema::new(vec![
                Field::new("text", DataType::Utf8, false),
                Field::new(
                    "text_embedding",
                    DataType::FixedSizeList(
                        Arc::new(Field::new("item", DataType::Float32, true)),
                        4,
                    ),
                    false,
                ),
            ]));
            let table_def = TableDefinition::new(
                embedding_schema,
                vec![
                    ColumnDefinition {
                        kind: ColumnKind::Physical,
                    },
                    ColumnDefinition {
                        kind: ColumnKind::Embedding(embedding_def.clone()),
                    },
                ],
            );

            // Register the mock embedding function
            let registry: Arc<dyn EmbeddingRegistry> = Arc::new(MemoryRegistry::new());
            let mock_embedding: Arc<dyn EmbeddingFunction> = Arc::new(MockEmbed::new("mock", 4));
            registry.register("mock", mock_embedding).unwrap();

            let mut scannable =
                scannable_with_embeddings(Box::new(batch), &table_def, Some(&registry)).unwrap();

            // Read and verify the data has embeddings
            let stream = scannable.scan_as_stream();
            let results: Vec<RecordBatch> = stream.try_collect().await.unwrap();
            assert_eq!(results.len(), 1);

            let result_batch = &results[0];
            assert_eq!(result_batch.num_columns(), 2);
            assert_eq!(result_batch.schema().field(1).name(), "text_embedding");
        }

        #[tokio::test]
        async fn test_maybe_embedded_scannable_missing_function() {
            let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, false)]));
            let text_array = StringArray::from(vec!["hello"]);
            let batch =
                RecordBatch::try_new(schema.clone(), vec![Arc::new(text_array) as ArrayRef])
                    .unwrap();

            // Create a table definition with an embedding column
            let embedding_def =
                EmbeddingDefinition::new("text", "nonexistent", Some("text_embedding"));
            let embedding_schema = Arc::new(Schema::new(vec![
                Field::new("text", DataType::Utf8, false),
                Field::new(
                    "text_embedding",
                    DataType::FixedSizeList(
                        Arc::new(Field::new("item", DataType::Float32, true)),
                        4,
                    ),
                    false,
                ),
            ]));
            let table_def = TableDefinition::new(
                embedding_schema,
                vec![
                    ColumnDefinition {
                        kind: ColumnKind::Physical,
                    },
                    ColumnDefinition {
                        kind: ColumnKind::Embedding(embedding_def),
                    },
                ],
            );

            // Registry has no embedding functions registered
            let registry: Arc<dyn EmbeddingRegistry> = Arc::new(MemoryRegistry::new());

            let result = scannable_with_embeddings(Box::new(batch), &table_def, Some(&registry));

            // Should fail because the embedding function is not found
            assert!(result.is_err());
            let err = result.err().unwrap();
            assert!(
                matches!(err, Error::EmbeddingFunctionNotFound { .. }),
                "Expected EmbeddingFunctionNotFound"
            );
        }

        /// Regression test for https://github.com/lancedb/lancedb/issues/3136.
        ///
        /// When a column is added to the table after the embedding column via
        /// schema evolution, the table schema becomes
        /// `[..., embedding, extra]`. The input batch (without the embedding)
        /// is `[..., extra]`, and `compute_embeddings_for_batch` appends the
        /// embedding at the end giving `[..., extra, embedding]`. A positional
        /// cast to the output schema would map `extra` onto `embedding` and
        /// fail with a CastError. Columns must be matched by name.
        #[tokio::test]
        async fn test_with_embeddings_scannable_column_added_after_embedding() {
            let input_schema = Arc::new(Schema::new(vec![
                Field::new("text", DataType::Utf8, false),
                Field::new("score", DataType::Float64, true),
            ]));
            let batch = RecordBatch::try_new(
                input_schema.clone(),
                vec![
                    Arc::new(StringArray::from(vec!["hello", "world"])) as ArrayRef,
                    Arc::new(arrow_array::Float64Array::from(vec![1.0, 2.0])) as ArrayRef,
                ],
            )
            .unwrap();

            let mock_embedding: Arc<dyn EmbeddingFunction> = Arc::new(MockEmbed::new("mock", 4));
            let embedding_def = EmbeddingDefinition::new("text", "mock", Some("text_vec"));

            // Table schema: embedding column is BEFORE `score`, as would
            // happen if `score` was added via `add_columns` after creating
            // the table with an embedding on `text`.
            let output_schema = Arc::new(Schema::new(vec![
                Field::new("text", DataType::Utf8, false),
                Field::new(
                    "text_vec",
                    DataType::FixedSizeList(
                        Arc::new(Field::new("item", DataType::Float32, true)),
                        4,
                    ),
                    false,
                ),
                Field::new("score", DataType::Float64, true),
            ]));

            let mut scannable = WithEmbeddingsScannable::with_schema(
                Box::new(batch),
                vec![(embedding_def, mock_embedding)],
                output_schema.clone(),
            )
            .unwrap();

            let stream = scannable.scan_as_stream();
            let results: Vec<RecordBatch> = stream.try_collect().await.unwrap();
            assert_eq!(results.len(), 1);

            let result_batch = &results[0];
            assert_eq!(result_batch.schema(), output_schema);
            assert_eq!(result_batch.num_rows(), 2);
            // Position 1 must actually hold the FixedSizeList embedding —
            // not the score column reinterpreted by a permissive cast.
            let embedding = result_batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow_array::FixedSizeListArray>()
                .expect("position 1 should be a FixedSizeList embedding");
            assert_eq!(embedding.value_length(), 4);
            assert_eq!(embedding.null_count(), 0);
        }

        /// If the input batch is missing a non-embedding column required by
        /// the table schema, we should return a clear error rather than
        /// silently producing a malformed batch.
        #[tokio::test]
        async fn test_with_embeddings_scannable_missing_required_column() {
            let input_schema =
                Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, false)]));
            let batch = RecordBatch::try_new(
                input_schema,
                vec![Arc::new(StringArray::from(vec!["hello", "world"])) as ArrayRef],
            )
            .unwrap();

            let mock_embedding: Arc<dyn EmbeddingFunction> = Arc::new(MockEmbed::new("mock", 4));
            let embedding_def = EmbeddingDefinition::new("text", "mock", Some("text_vec"));

            let output_schema = Arc::new(Schema::new(vec![
                Field::new("text", DataType::Utf8, false),
                Field::new(
                    "text_vec",
                    DataType::FixedSizeList(
                        Arc::new(Field::new("item", DataType::Float32, true)),
                        4,
                    ),
                    false,
                ),
                Field::new("score", DataType::Float64, true),
            ]));

            let mut scannable = WithEmbeddingsScannable::with_schema(
                Box::new(batch),
                vec![(embedding_def, mock_embedding)],
                output_schema,
            )
            .unwrap();

            let stream = scannable.scan_as_stream();
            let results: Result<Vec<RecordBatch>> = stream.try_collect().await;
            let err = results.expect_err("expected an error");
            assert!(
                matches!(&err, Error::InvalidInput { message } if message.contains("score")),
                "expected InvalidInput about missing 'score' column, got: {err:?}"
            );
        }

        /// The input columns are left as they are for the add path to cast
        /// them to the table schema. Only the embedding column is added, with
        /// the table's type. Columns follow the table's order.
        #[tokio::test]
        async fn test_scannable_with_embeddings_keeps_input_columns() {
            let batch = record_batch!(("small", Int64, [1000]), ("text", Utf8, ["hello"])).unwrap();

            let embedding_def = EmbeddingDefinition::new("text", "mock", Some("text_vec"));
            let vector_type =
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 4);
            let table_schema = Arc::new(Schema::new(vec![
                Field::new("text", DataType::Utf8, false),
                Field::new("text_vec", vector_type.clone(), false),
                Field::new("small", DataType::Int8, true),
                Field::new("opt", DataType::Utf8, true),
            ]));
            let physical = || ColumnDefinition {
                kind: ColumnKind::Physical,
            };
            let table_def = TableDefinition::new(
                table_schema,
                vec![
                    physical(),
                    ColumnDefinition {
                        kind: ColumnKind::Embedding(embedding_def),
                    },
                    physical(),
                    physical(),
                ],
            );

            let registry: Arc<dyn EmbeddingRegistry> = Arc::new(MemoryRegistry::new());
            registry
                .register("mock", Arc::new(MockEmbed::new("mock", 4)))
                .unwrap();

            let mut scannable =
                scannable_with_embeddings(Box::new(batch.clone()), &table_def, Some(&registry))
                    .unwrap();
            let schema = scannable.schema();
            let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            assert_eq!(names, ["text", "text_vec", "small"]);
            assert_eq!(schema.field(0), batch.schema().field(1));
            assert_eq!(schema.field(1).data_type(), &vector_type);
            assert_eq!(schema.field(2), batch.schema().field(0));

            // The column definitions follow the output columns.
            let definition = TableDefinition::try_from_rich_schema(schema.clone()).unwrap();
            let kinds: Vec<bool> = definition
                .column_definitions
                .iter()
                .map(|cd| matches!(cd.kind, ColumnKind::Embedding(_)))
                .collect();
            assert_eq!(kinds, [false, true, false]);

            let results: Vec<RecordBatch> = scannable.scan_as_stream().try_collect().await.unwrap();
            assert_eq!(results.len(), 1);
            assert_eq!(results[0].schema(), schema);
            assert_eq!(results[0].column(2), batch.column(0));
            assert_eq!(results[0].column(1).null_count(), 0);
        }

        /// Embeds a Utf8 column after waiting until `wait_for` calls are in
        /// flight (or a deadline passes), recording the peak concurrency seen.
        /// Calls for the row `"0"` also sleep, so a reordering stream would
        /// emit that batch last.
        #[derive(Debug)]
        struct ConcurrencyProbe {
            wait_for: usize,
            in_flight: std::sync::atomic::AtomicUsize,
            peak: std::sync::atomic::AtomicUsize,
        }

        impl ConcurrencyProbe {
            fn new(wait_for: usize) -> Self {
                Self {
                    wait_for,
                    in_flight: Default::default(),
                    peak: Default::default(),
                }
            }

            fn peak(&self) -> usize {
                self.peak.load(std::sync::atomic::Ordering::SeqCst)
            }
        }

        impl EmbeddingFunction for ConcurrencyProbe {
            fn name(&self) -> &str {
                "probe"
            }

            fn source_type(&self) -> Result<std::borrow::Cow<'_, DataType>> {
                Ok(std::borrow::Cow::Owned(DataType::Utf8))
            }

            fn dest_type(&self) -> Result<std::borrow::Cow<'_, DataType>> {
                Ok(std::borrow::Cow::Owned(
                    MockEmbed::new("probe", 2).dest_type()?.into_owned(),
                ))
            }

            fn compute_source_embeddings(&self, source: ArrayRef) -> Result<ArrayRef> {
                use std::sync::atomic::Ordering::SeqCst;
                use std::time::{Duration, Instant};

                let now = self.in_flight.fetch_add(1, SeqCst) + 1;
                self.peak.fetch_max(now, SeqCst);
                let deadline = Instant::now() + Duration::from_secs(5);
                while self.in_flight.load(SeqCst) < self.wait_for && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(1));
                }
                let first = source.as_any().downcast_ref::<StringArray>().unwrap();
                if first.value(0) == "0" {
                    std::thread::sleep(Duration::from_millis(100));
                }
                self.in_flight.fetch_sub(1, SeqCst);
                MockEmbed::new("probe", 2).compute_source_embeddings(source)
            }

            fn compute_query_embeddings(&self, _input: ArrayRef) -> Result<ArrayRef> {
                unimplemented!()
            }
        }

        fn probe_scannable(
            probe: Arc<ConcurrencyProbe>,
            num_batches: usize,
            max_concurrent_batches: usize,
        ) -> WithEmbeddingsScannable {
            let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, false)]));
            let batches: Vec<RecordBatch> = (0..num_batches)
                .map(|i| {
                    RecordBatch::try_new(
                        schema.clone(),
                        vec![Arc::new(StringArray::from(vec![i.to_string()])) as ArrayRef],
                    )
                    .unwrap()
                })
                .collect();
            let embedding_def = EmbeddingDefinition::new("text", "probe", Some("text_vec"));
            let mut scannable =
                WithEmbeddingsScannable::try_new(Box::new(batches), vec![(embedding_def, probe)])
                    .unwrap();
            scannable.max_concurrent_batches = max_concurrent_batches;
            scannable
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn test_with_embeddings_scannable_embeds_batches_concurrently() {
            let probe = Arc::new(ConcurrencyProbe::new(2));
            let mut scannable = probe_scannable(probe.clone(), 4, 2);

            let results: Vec<RecordBatch> = scannable.scan_as_stream().try_collect().await.unwrap();

            assert_eq!(results.len(), 4);
            assert_eq!(probe.peak(), 2);
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn test_with_embeddings_scannable_keeps_batch_order() {
            let probe = Arc::new(ConcurrencyProbe::new(1));
            let mut scannable = probe_scannable(probe.clone(), 4, 4);

            let results: Vec<RecordBatch> = scannable.scan_as_stream().try_collect().await.unwrap();

            let texts: Vec<String> = results
                .iter()
                .map(|batch| {
                    let col = batch.column_by_name("text").unwrap();
                    col.as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap()
                        .value(0)
                        .to_string()
                })
                .collect();
            assert_eq!(texts, ["0", "1", "2", "3"]);
        }

        #[tokio::test]
        async fn test_record_batch_reader_scannable_empty_reader_fused_after_eof() {
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
            let reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
                Vec::<std::result::Result<RecordBatch, ArrowError>>::new(),
                schema.clone(),
            ));
            let mut scannable = RecordBatchReaderScannable::new(reader);
            assert_eq!(scannable.schema(), schema);

            let mut stream = scannable.scan_as_stream();
            assert!(stream.next().await.is_none());
            assert!(stream.next().await.is_none());
        }
    }

    mod split_tests {
        use super::*;
        use crate::embeddings::{EmbeddingDefinition, EmbeddingFunction};
        use crate::test_utils::embeddings::MockEmbed;
        use arrow_array::{ArrayRef, Int64Array, StringArray, cast::AsArray, types::Int64Type};

        async fn collect_ids(scannable: &mut dyn Scannable) -> Vec<i64> {
            let batches: Vec<RecordBatch> = scannable.scan_as_stream().try_collect().await.unwrap();
            batches
                .into_iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_primitive::<Int64Type>()
                        .values()
                        .to_vec()
                })
                .collect()
        }

        #[tokio::test]
        async fn test_record_batch_split() {
            let batch = record_batch!(("id", Int64, [0, 1, 2, 3, 4])).unwrap();

            let err = batch.split(0).unwrap_err();
            assert!(matches!(err, Error::InvalidInput { .. }));

            let single = batch.split(5).unwrap();
            assert_eq!(single.len(), 1);
            assert_eq!(single[0].num_rows(), Some(5));

            let mut splits = batch.split(2).unwrap();
            assert_eq!(splits.len(), 3);
            assert_eq!(splits[0].num_rows(), Some(2));
            assert_eq!(splits[1].num_rows(), Some(2));
            assert_eq!(splits[2].num_rows(), Some(1));
            assert!(splits.iter().all(|s| s.rescannable()));
            assert!(splits.iter().all(|s| s.schema() == batch.schema()));

            let mut ids = Vec::new();
            for split in &mut splits {
                ids.extend(collect_ids(split.as_mut()).await);
            }
            assert_eq!(ids, vec![0, 1, 2, 3, 4]);

            let empty = RecordBatch::new_empty(batch.schema());
            let mut empty_splits = empty.split(2).unwrap();
            assert_eq!(empty_splits.len(), 1);
            assert_eq!(empty_splits[0].num_rows(), Some(0));
            assert_eq!(empty_splits[0].schema(), batch.schema());
            assert!(collect_ids(empty_splits[0].as_mut()).await.is_empty());
        }

        #[tokio::test]
        async fn test_vec_record_batch_split() {
            let empty: Vec<RecordBatch> = Vec::new();
            assert!(empty.split(2).unwrap().is_empty());
            assert!(matches!(
                empty.split(0).unwrap_err(),
                Error::InvalidInput { .. }
            ));

            let batches = vec![
                record_batch!(("id", Int64, [0, 1])).unwrap(),
                RecordBatch::new_empty(Arc::new(arrow_schema::Schema::new(vec![
                    arrow_schema::Field::new("id", arrow_schema::DataType::Int64, true),
                ]))),
                record_batch!(("id", Int64, [2, 3, 4, 5, 6])).unwrap(),
            ];

            let mut splits = batches.split(3).unwrap();
            assert_eq!(splits.len(), 3);
            assert_eq!(splits[0].num_rows(), Some(3));
            assert_eq!(splits[1].num_rows(), Some(3));
            assert_eq!(splits[2].num_rows(), Some(1));

            let mut ids = Vec::new();
            for split in &mut splits {
                assert_eq!(split.schema(), batches[0].schema());
                ids.extend(collect_ids(split.as_mut()).await);
            }
            assert_eq!(ids, vec![0, 1, 2, 3, 4, 5, 6]);
        }

        #[tokio::test]
        async fn test_vec_record_batch_split_aligns_reordered_columns() {
            let schema_ab = Arc::new(arrow_schema::Schema::new(vec![
                arrow_schema::Field::new("a", arrow_schema::DataType::Int64, true),
                arrow_schema::Field::new("b", arrow_schema::DataType::Int64, true),
            ]));
            let reordered_schema = Arc::new(arrow_schema::Schema::new(vec![
                arrow_schema::Field::new("b", arrow_schema::DataType::Int64, true),
                arrow_schema::Field::new("a", arrow_schema::DataType::Int64, true),
            ]));

            let b0 = RecordBatch::try_new(
                schema_ab.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
                    Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef,
                ],
            )
            .unwrap();
            let b1 = RecordBatch::try_new(
                reordered_schema,
                vec![
                    Arc::new(Int64Array::from(vec![30, 40])) as ArrayRef,
                    Arc::new(Int64Array::from(vec![3, 4])) as ArrayRef,
                ],
            )
            .unwrap();

            let mut splits = vec![b0, b1].split(2).unwrap();
            assert_eq!(splits.len(), 2);
            assert_eq!(splits[0].schema(), schema_ab);
            assert_eq!(splits[1].schema(), schema_ab);

            let chunk1: Vec<RecordBatch> = splits[1].scan_as_stream().try_collect().await.unwrap();
            assert_eq!(
                chunk1[0].column(0).as_primitive::<Int64Type>().values(),
                &[3, 4]
            );
            assert_eq!(
                chunk1[0].column(1).as_primitive::<Int64Type>().values(),
                &[30, 40]
            );
        }

        #[tokio::test]
        async fn test_with_embeddings_scannable_split() {
            let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "text",
                arrow_schema::DataType::Utf8,
                false,
            )]));
            let text = StringArray::from(vec!["a", "b", "c", "d", "e"]);
            let batch = RecordBatch::try_new(schema, vec![Arc::new(text) as ArrayRef]).unwrap();

            let mock_embedding: Arc<dyn EmbeddingFunction> = Arc::new(MockEmbed::new("mock", 4));
            let embedding_def = EmbeddingDefinition::new("text", "mock", Some("text_embedding"));
            let scannable = WithEmbeddingsScannable::try_new(
                Box::new(batch),
                vec![(embedding_def, mock_embedding)],
            )
            .unwrap();

            let expected_schema = scannable.schema();
            let mut splits = scannable.split(2).unwrap();
            assert_eq!(splits.len(), 3);

            let mut rows = 0;
            for (idx, split) in splits.iter_mut().enumerate() {
                assert_eq!(split.schema(), expected_schema);
                let out: Vec<RecordBatch> = split.scan_as_stream().try_collect().await.unwrap();
                let split_rows: usize = out.iter().map(|b| b.num_rows()).sum();
                assert_eq!(split_rows, if idx < 2 { 2 } else { 1 });
                assert_eq!(out[0].num_columns(), 2);
                rows += split_rows;
            }
            assert_eq!(rows, 5);
        }

        #[tokio::test]
        async fn test_peeked_and_streaming_scannable_split() {
            let batch = record_batch!(("id", Int64, [1, 2, 3, 4])).unwrap();
            let mut peeked = PeekedScannable::new(Box::new(batch.clone()));
            let splits = peeked.split(2).unwrap();
            assert_eq!(splits.len(), 2);

            peeked.peek().await.unwrap();
            assert!(matches!(
                peeked.split(2).unwrap_err(),
                Error::NotSupported { .. }
            ));

            let reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
                vec![Ok(batch.clone())],
                batch.schema(),
            ));
            let reader_scannable = RecordBatchReaderScannable::new(reader);
            assert!(matches!(
                reader_scannable.split(2).unwrap_err(),
                Error::NotSupported { .. }
            ));

            let stream = batch.clone().scan_as_stream();
            assert!(matches!(
                Scannable::split(&stream, 2).unwrap_err(),
                Error::NotSupported { .. }
            ));
        }
    }

    #[cfg(feature = "polars")]
    mod polars_tests {
        use super::*;
        use crate::arrow::IntoPolars;
        use crate::query::ExecutableQuery;
        use polars::prelude::{DataFrame, NamedFrom, Series};

        fn make_df() -> DataFrame {
            DataFrame::new(vec![
                Series::new("id", &[1i32, 2, 3]),
                Series::new("val", &[1.1f64, 2.2, 3.3]),
            ])
            .unwrap()
        }

        #[tokio::test]
        async fn test_dataframe_scannable_round_trip() {
            let tmp = tempfile::tempdir().unwrap();
            let db = crate::connect(tmp.path().to_str().unwrap())
                .execute()
                .await
                .unwrap();

            let df = make_df();
            let table = db.create_table("t", df.clone()).execute().await.unwrap();

            // Append the same rows again.
            table.add(df.clone()).execute().await.unwrap();

            let result = table
                .query()
                .execute()
                .await
                .unwrap()
                .into_polars()
                .await
                .unwrap();

            assert_eq!(result.height(), df.height() * 2);
            assert_eq!(result.schema(), df.schema());
        }

        #[tokio::test]
        async fn test_dataframe_scannable_rescannable() {
            let mut df = make_df();
            assert!(df.rescannable());

            let batches1: Vec<RecordBatch> = df.scan_as_stream().try_collect().await.unwrap();
            assert_eq!(batches1.iter().map(|b| b.num_rows()).sum::<usize>(), 3);

            // Can be scanned again.
            let batches2: Vec<RecordBatch> = df.scan_as_stream().try_collect().await.unwrap();
            assert_eq!(batches2.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
        }

        #[tokio::test]
        async fn test_dataframe_streams_chunks_and_can_restart() {
            use arrow_array::{cast::AsArray, types::Int32Type};

            let chunk = |id: i32| DataFrame::new(vec![Series::new("id", &[id])]).unwrap();
            let mut df = chunk(0);
            let chunk_count = 64;
            for id in 1..chunk_count {
                df.vstack_mut(&chunk(id)).unwrap();
            }

            let mut stream = df.scan_as_stream();
            let first = stream.try_next().await.unwrap().unwrap();
            assert_eq!(first.column(0).as_primitive::<Int32Type>().values(), &[0]);
            // Each converted batch holds a reference to the reader's schema.
            // A paused consumer should not keep a converted batch for every chunk.
            assert!(Arc::strong_count(&first.schema()) < chunk_count as usize);
            drop(stream);

            let mut stream = df.scan_as_stream();
            for id in 0..chunk_count {
                let batch = stream.try_next().await.unwrap().unwrap();
                assert_eq!(batch.column(0).as_primitive::<Int32Type>().values(), &[id]);
            }
            assert!(stream.try_next().await.unwrap().is_none());
        }

        #[test]
        fn test_dataframe_can_scan_without_tokio() {
            let mut df = make_df();
            let batches: Vec<RecordBatch> =
                futures::executor::block_on(df.scan_as_stream().try_collect()).unwrap();
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].num_rows(), df.height());
        }

        #[tokio::test]
        async fn test_dataframe_split() {
            use arrow_array::{cast::AsArray, types::Int32Type};

            let df = DataFrame::new(vec![
                Series::new("id", &[1i32, 2, 3, 4, 5]),
                Series::new("val", &[1.0f64, 2.0, 3.0, 4.0, 5.0]),
            ])
            .unwrap();

            assert!(matches!(
                df.split(0).unwrap_err(),
                Error::InvalidInput { .. }
            ));

            let mut splits = df.split(2).unwrap();
            assert_eq!(splits.len(), 3);
            assert_eq!(splits[0].num_rows(), Some(2));
            assert_eq!(splits[1].num_rows(), Some(2));
            assert_eq!(splits[2].num_rows(), Some(1));

            let expected_schema = Scannable::schema(&df);
            let mut collected = Vec::new();
            for split in &mut splits {
                assert_eq!(split.schema(), expected_schema);
                let batches: Vec<RecordBatch> = split.scan_as_stream().try_collect().await.unwrap();
                for batch in batches {
                    collected
                        .extend_from_slice(batch.column(0).as_primitive::<Int32Type>().values());
                }
            }
            assert_eq!(collected, vec![1, 2, 3, 4, 5]);
        }
    }
}
