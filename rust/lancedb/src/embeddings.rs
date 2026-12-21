// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

#[cfg(feature = "openai")]
pub mod openai;

#[cfg(feature = "sentence-transformers")]
pub mod sentence_transformers;

#[cfg(feature = "bedrock")]
pub mod bedrock;

use lance_arrow::RecordBatchExt;
use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    sync::{Arc, RwLock},
};

use arrow_array::{Array, RecordBatch, RecordBatchReader};
use arrow_schema::{DataType, Field, SchemaBuilder, SchemaRef};
// use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::{
    Error,
    error::Result,
    table::{ColumnDefinition, ColumnKind, TableDefinition},
};

/// Trait for embedding functions
///
/// An embedding function is a function that is applied to a column of input data
/// to produce an "embedding" of that input.  This embedding is then stored in the
/// database alongside (or instead of) the original input.
///
/// An "embedding" is often a lower-dimensional representation of the input data.
/// For example, sentence-transformers can be used to embed sentences into a 768-dimensional
/// vector space.  This is useful for tasks like similarity search, where we want to find
/// similar sentences to a query sentence.
///
/// To use an embedding function you must first register it with the `EmbeddingsRegistry`.
/// Then you can define it on a column in the table schema. That embedding will then be used
/// to embed the data in that column.
pub trait EmbeddingFunction: std::fmt::Debug + Send + Sync {
    fn name(&self) -> &str;
    /// The type of the input data
    fn source_type(&self) -> Result<Cow<'_, DataType>>;
    /// The type of the output data
    /// This should **always** match the output of the `embed` function
    fn dest_type(&self) -> Result<Cow<'_, DataType>>;
    /// Compute the embeddings for the source column in the database
    ///
    /// # Concurrency
    ///
    /// When data is added to a table, this is called once per input batch,
    /// and calls for several batches can be in flight at the same time. The
    /// number of concurrent batches is capped by Lance's compute concurrency
    /// (`lance_core::utils::tokio::get_num_compute_intensive_cpus`), which
    /// can be lowered with the `LANCE_CPU_THREADS` environment variable.
    /// `write_parallelism` does not limit this stage, because embeddings are
    /// computed before the input is split across write partitions. Results are
    /// written in input order. When a table has several embedding columns, the
    /// columns of one batch are also computed concurrently.
    ///
    /// Implementations must therefore be safe to call concurrently. Up to that
    /// many input batches can be held in memory while their embeddings are
    /// computed; for wide batches or rate-limited providers, use smaller
    /// batches or a lower `LANCE_CPU_THREADS`.
    ///
    /// # Timeouts and retries
    ///
    /// LanceDB applies no timeout or retry around this call. An implementation
    /// that calls a remote provider owns its request timeouts, retries and
    /// rate limiting. If a call fails, the write fails, and calls for up to
    /// that many later batches may already have been made.
    fn compute_source_embeddings(&self, source: Arc<dyn Array>) -> Result<Arc<dyn Array>>;
    /// Compute the embeddings for a given user query
    fn compute_query_embeddings(&self, input: Arc<dyn Array>) -> Result<Arc<dyn Array>>;
}

/// Defines an embedding from input data into a lower-dimensional space
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct EmbeddingDefinition {
    /// The name of the column in the input data
    pub source_column: String,
    /// The name of the embedding column, if not specified
    /// it will be the source column with `_embedding` appended
    pub dest_column: Option<String>,
    /// The name of the embedding function to apply
    pub embedding_name: String,
}

impl EmbeddingDefinition {
    pub fn new<S: Into<String>>(source_column: S, embedding_name: S, dest: Option<S>) -> Self {
        Self {
            source_column: source_column.into(),
            dest_column: dest.map(|d| d.into()),
            embedding_name: embedding_name.into(),
        }
    }
}

/// A registry of embedding
pub trait EmbeddingRegistry: Send + Sync + std::fmt::Debug {
    /// Return the names of all registered embedding functions
    fn functions(&self) -> HashSet<String>;
    /// Register a new [`EmbeddingFunction
    /// Returns an error if the function can not be registered
    fn register(&self, name: &str, function: Arc<dyn EmbeddingFunction>) -> Result<()>;
    /// Get an embedding function by name
    fn get(&self, name: &str) -> Option<Arc<dyn EmbeddingFunction>>;
}

/// A [`EmbeddingRegistry`] that uses in-memory [`HashMap`]s
#[derive(Debug, Default, Clone)]
pub struct MemoryRegistry {
    functions: Arc<RwLock<HashMap<String, Arc<dyn EmbeddingFunction>>>>,
}

impl EmbeddingRegistry for MemoryRegistry {
    fn functions(&self) -> HashSet<String> {
        self.functions.read().unwrap().keys().cloned().collect()
    }
    fn register(&self, name: &str, function: Arc<dyn EmbeddingFunction>) -> Result<()> {
        self.functions
            .write()
            .unwrap()
            .insert(name.to_string(), function);

        Ok(())
    }

    fn get(&self, name: &str) -> Option<Arc<dyn EmbeddingFunction>> {
        self.functions.read().unwrap().get(name).cloned()
    }
}

impl MemoryRegistry {
    /// Create a new `MemoryRegistry`
    pub fn new() -> Self {
        Self::default()
    }
}

/// A record batch reader that has embeddings applied to it
///
/// This is a wrapper around another record batch reader that applies embedding functions
/// when reading from the record batch.
///
/// When multiple embedding functions are defined, they are computed in parallel using
/// scoped OS threads to improve performance. For a single embedding function, computation
/// is done inline without threading overhead.
///
/// Synchronous `WithEmbeddings` reads intentionally do not propagate a Tokio runtime handle
/// into those scoped threads (otherwise synchronous joins on a runtime worker or bounded
/// blocking pool could deadlock). Async table writes (`create_table`, `add`, `merge_insert`)
/// use the asynchronous embedding write pipeline, which preserves the active Tokio runtime
/// handle and blocking-write context without holding Tokio runtime workers or blocking-pool
/// slots.
pub struct WithEmbeddings<R: RecordBatchReader> {
    inner: R,
    embeddings: Vec<(EmbeddingDefinition, Arc<dyn EmbeddingFunction>)>,
}

/// A record batch that might have embeddings applied to it.
pub enum MaybeEmbedded<R: RecordBatchReader> {
    /// The record batch reader has embeddings applied to it
    Yes(WithEmbeddings<R>),
    /// The record batch reader does not have embeddings applied to it
    /// The inner record batch reader is returned as-is
    No(R),
}

impl<R: RecordBatchReader> MaybeEmbedded<R> {
    /// Create a new RecordBatchReader with embeddings applied to it if the table definition
    /// specifies an embedding column and the registry contains an embedding function with that name
    /// Otherwise, this is a no-op and the inner RecordBatchReader is returned.
    pub fn try_new(
        inner: R,
        table_definition: TableDefinition,
        registry: Option<Arc<dyn EmbeddingRegistry>>,
    ) -> Result<Self> {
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
                let wrapped = WithEmbeddings::new(inner, embeddings);
                // Validate source columns and destination types upfront so the
                // infallible `RecordBatchReader::schema()` cannot panic later.
                wrapped.table_definition()?;
                return Ok(Self::Yes(wrapped));
            }
        };

        // No embeddings to apply
        Ok(Self::No(inner))
    }
}

impl<R: RecordBatchReader> WithEmbeddings<R> {
    pub fn new(
        inner: R,
        embeddings: Vec<(EmbeddingDefinition, Arc<dyn EmbeddingFunction>)>,
    ) -> Self {
        Self { inner, embeddings }
    }
}

/// Compute embedding arrays for a batch.
///
/// When multiple embedding functions are defined, they are computed in parallel using
/// scoped threads. For a single embedding function, computation is done inline.
fn compute_embedding_arrays(
    batch: &RecordBatch,
    embeddings: &[(EmbeddingDefinition, Arc<dyn EmbeddingFunction>)],
) -> Result<Vec<Arc<dyn Array>>> {
    let input_columns = embeddings
        .iter()
        .map(|(fld, func)| {
            let src_column =
                batch
                    .column_by_name(&fld.source_column)
                    .ok_or_else(|| Error::InvalidInput {
                        message: format!("Source column '{}' not found", fld.source_column),
                    })?;
            Ok((src_column.clone(), func))
        })
        .collect::<Result<Vec<_>>>()?;

    if batch.num_rows() == 0 {
        return input_columns
            .iter()
            .map(|(_, func)| Ok(arrow_array::new_empty_array(func.dest_type()?.as_ref())))
            .collect();
    }

    if input_columns.len() == 1 {
        let (src_column, func) = &input_columns[0];
        return Ok(vec![func.compute_source_embeddings(src_column.clone())?]);
    }

    // Parallel path: multiple embeddings
    std::thread::scope(|s| {
        let handles: Vec<_> = input_columns
            .iter()
            .map(|(src_column, func)| {
                let handle = s.spawn(move || func.compute_source_embeddings(src_column.clone()));

                Ok(handle)
            })
            .collect::<Result<_>>()?;

        handles
            .into_iter()
            .map(|h| {
                h.join().map_err(|e| Error::Runtime {
                    message: format!("Thread panicked during embedding computation: {:?}", e),
                })?
            })
            .collect()
    })
}

/// Compute the output schema when embeddings are applied to a base schema.
///
/// This returns the schema with embedding columns appended.
pub fn compute_output_schema(
    base_schema: &SchemaRef,
    embeddings: &[(EmbeddingDefinition, Arc<dyn EmbeddingFunction>)],
) -> Result<SchemaRef> {
    let mut sb: SchemaBuilder = base_schema.as_ref().into();

    for (ed, func) in embeddings {
        let src_field = base_schema
            .field_with_name(&ed.source_column)
            .map_err(|_| Error::InvalidInput {
                message: format!("Source column '{}' not found in schema", ed.source_column),
            })?;

        let field_name = ed
            .dest_column
            .clone()
            .unwrap_or_else(|| format!("{}_embedding", ed.source_column));

        sb.push(Field::new(
            field_name,
            func.dest_type()?.into_owned(),
            src_field.is_nullable(),
        ));
    }

    Ok(Arc::new(sb.finish()))
}

fn append_embedding_columns(
    batch: RecordBatch,
    embeddings: &[(EmbeddingDefinition, Arc<dyn EmbeddingFunction>)],
    embedding_arrays: Vec<Arc<dyn Array>>,
) -> Result<RecordBatch> {
    let mut result = batch;
    for ((fld, _), embedding) in embeddings.iter().zip(embedding_arrays.iter()) {
        let src_nullable = result
            .schema_ref()
            .field_with_name(&fld.source_column)
            .map(|f| f.is_nullable())
            .unwrap_or(false);
        let dst_field_name = fld
            .dest_column
            .clone()
            .unwrap_or_else(|| format!("{}_embedding", fld.source_column));

        let dst_field = Field::new(
            dst_field_name,
            embedding.data_type().clone(),
            src_nullable || embedding.nulls().is_some(),
        );

        result = result.try_with_column(dst_field, embedding.clone())?;
    }
    Ok(result)
}

/// Compute embeddings for a batch and append as new columns.
///
/// This function computes embeddings using the provided embedding functions and
/// appends them as new columns to the batch.
pub fn compute_embeddings_for_batch(
    batch: RecordBatch,
    embeddings: &[(EmbeddingDefinition, Arc<dyn EmbeddingFunction>)],
) -> Result<RecordBatch> {
    let embedding_arrays = compute_embedding_arrays(&batch, embeddings)?;
    append_embedding_columns(batch, embeddings, embedding_arrays)
}

/// Async version of [`compute_embeddings_for_batch`] for write pipelines.
///
/// Runs each embedding column on a dedicated OS thread with the active Tokio
/// runtime handle entered and `BLOCKING_EMBEDDING_WRITE` set, then awaits
/// completion asynchronously without holding any slot in Tokio's bounded
/// blocking pool. This prevents deadlocks under small `max_blocking_threads`
/// when async-backed providers (e.g. `reqwest` DNS via `GaiResolver`) schedule
/// `spawn_blocking` tasks on the same runtime.
pub(crate) async fn compute_embeddings_for_batch_async(
    batch: RecordBatch,
    embeddings: Vec<(EmbeddingDefinition, Arc<dyn EmbeddingFunction>)>,
) -> Result<RecordBatch> {
    let input_columns = embeddings
        .iter()
        .map(|(fld, func)| {
            let src_column =
                batch
                    .column_by_name(&fld.source_column)
                    .ok_or_else(|| Error::InvalidInput {
                        message: format!("Source column '{}' not found", fld.source_column),
                    })?;
            Ok((src_column.clone(), Arc::clone(func)))
        })
        .collect::<Result<Vec<_>>>()?;

    let computed = if batch.num_rows() == 0 {
        input_columns
            .iter()
            .map(|(_, func)| Ok(arrow_array::new_empty_array(func.dest_type()?.as_ref())))
            .collect::<Result<Vec<_>>>()?
    } else {
        let rt_handle = tokio::runtime::Handle::try_current().ok();
        let receivers: Vec<_> = input_columns
            .into_iter()
            .map(|(src_column, func)| {
                let rt_handle = rt_handle.clone();
                let (tx, rx) = tokio::sync::oneshot::channel();
                std::thread::Builder::new()
                    .name("lancedb-embed".to_string())
                    .spawn(move || {
                        let _rt_guard = rt_handle.as_ref().map(tokio::runtime::Handle::enter);
                        let res = crate::data::scannable::BLOCKING_EMBEDDING_WRITE
                            .sync_scope((), || func.compute_source_embeddings(src_column));
                        let _ = tx.send(res);
                    })
                    .map_err(|e| Error::Runtime {
                        message: format!("Failed to spawn embedding worker thread: {e}"),
                    })?;
                Ok(rx)
            })
            .collect::<Result<Vec<_>>>()?;

        let mut results = Vec::with_capacity(receivers.len());
        for rx in receivers {
            let col = rx.await.map_err(|_| Error::Runtime {
                message: "Thread panicked during embedding computation".to_string(),
            })??;
            results.push(col);
        }
        results
    };

    append_embedding_columns(batch, &embeddings, computed)
}

impl<R: RecordBatchReader> WithEmbeddings<R> {
    fn dest_fields(&self) -> Result<Vec<Field>> {
        let schema = self.inner.schema();
        self.embeddings
            .iter()
            .map(|(ed, func)| {
                let src_field =
                    schema
                        .field_with_name(&ed.source_column)
                        .map_err(|_| Error::InvalidInput {
                            message: format!(
                                "Source column '{}' not found in schema",
                                ed.source_column
                            ),
                        })?;

                let field_name = ed
                    .dest_column
                    .clone()
                    .unwrap_or_else(|| format!("{}_embedding", ed.source_column));
                Ok(Field::new(
                    field_name,
                    func.dest_type()?.into_owned(),
                    src_field.is_nullable(),
                ))
            })
            .collect()
    }

    fn column_defs(&self) -> Vec<ColumnDefinition> {
        let base_schema = self.inner.schema();
        base_schema
            .fields()
            .iter()
            .map(|_| ColumnDefinition {
                kind: ColumnKind::Physical,
            })
            .chain(self.embeddings.iter().map(|(ed, _)| ColumnDefinition {
                kind: ColumnKind::Embedding(ed.clone()),
            }))
            .collect::<Vec<_>>()
    }

    pub fn table_definition(&self) -> Result<TableDefinition> {
        let base_schema = self.inner.schema();

        let output_fields = self.dest_fields()?;
        let column_definitions = self.column_defs();

        let mut sb: SchemaBuilder = base_schema.as_ref().into();
        sb.extend(output_fields);

        let schema = Arc::new(sb.finish());
        Ok(TableDefinition {
            schema,
            column_definitions,
        })
    }
}

impl<R: RecordBatchReader> Iterator for MaybeEmbedded<R> {
    type Item = std::result::Result<RecordBatch, arrow_schema::ArrowError>;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Yes(inner) => inner.next(),
            Self::No(inner) => inner.next(),
        }
    }
}

impl<R: RecordBatchReader> RecordBatchReader for MaybeEmbedded<R> {
    fn schema(&self) -> Arc<arrow_schema::Schema> {
        match self {
            Self::Yes(inner) => inner.schema(),
            Self::No(inner) => inner.schema(),
        }
    }
}

impl<R: RecordBatchReader> Iterator for WithEmbeddings<R> {
    type Item = std::result::Result<RecordBatch, arrow_schema::ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        let batch = self.inner.next()?;
        match batch {
            Ok(batch) => {
                let output_schema = match self.table_definition() {
                    Ok(table_def) => table_def.into_rich_schema(),
                    Err(e) => {
                        return Some(Err(arrow_schema::ArrowError::ComputeError(format!(
                            "Error computing embedding schema: {}",
                            e
                        ))));
                    }
                };
                let batch_with_embeddings =
                    match compute_embeddings_for_batch(batch, &self.embeddings) {
                        Ok(batch) => batch,
                        Err(e) => {
                            return Some(Err(arrow_schema::ArrowError::ComputeError(format!(
                                "Error computing embedding: {}",
                                e
                            ))));
                        }
                    };
                let columns: std::result::Result<Vec<Arc<dyn Array>>, arrow_schema::ArrowError> =
                    output_schema
                        .fields()
                        .iter()
                        .enumerate()
                        .map(|(idx, field)| {
                            let col = batch_with_embeddings.column(idx);
                            let target_type = field.data_type();
                            if col.data_type() == target_type {
                                Ok(col.clone())
                            } else {
                                crate::data::list_cast::cast_with_aligned_lists(col, target_type)
                            }
                        })
                        .collect();
                Some(columns.and_then(|cols| RecordBatch::try_new(output_schema, cols)))
            }
            Err(e) => Some(Err(e)),
        }
    }
}

impl<R: RecordBatchReader> RecordBatchReader for WithEmbeddings<R> {
    fn schema(&self) -> Arc<arrow_schema::Schema> {
        self.table_definition()
            .expect("table definition should be infallible at this point")
            .into_rich_schema()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use arrow_array::{Array, ArrayRef, FixedSizeListArray, RecordBatch, StringArray};
    use arrow_schema::DataType;

    use super::*;

    #[derive(Debug)]
    struct FailingEmbedding {
        calls: AtomicUsize,
    }

    impl EmbeddingFunction for FailingEmbedding {
        fn name(&self) -> &str {
            "failing"
        }

        fn source_type(&self) -> Result<Cow<'_, DataType>> {
            Ok(Cow::Owned(DataType::Utf8))
        }

        fn dest_type(&self) -> Result<Cow<'_, DataType>> {
            Ok(Cow::Owned(DataType::new_fixed_size_list(
                DataType::Float32,
                3,
                false,
            )))
        }

        fn compute_source_embeddings(&self, _source: Arc<dyn Array>) -> Result<Arc<dyn Array>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Err(Error::Runtime {
                message: "embedding function must not receive an empty batch".to_string(),
            })
        }

        fn compute_query_embeddings(&self, _input: Arc<dyn Array>) -> Result<Arc<dyn Array>> {
            unreachable!("query embeddings are not exercised by this test")
        }
    }

    #[test]
    fn empty_batch_skips_embedding_functions() {
        let embedding_function = Arc::new(FailingEmbedding {
            calls: AtomicUsize::new(0),
        });
        let source: ArrayRef = Arc::new(StringArray::from(Vec::<&str>::new()));
        let batch = RecordBatch::try_from_iter([("text", source)]).unwrap();
        let embeddings = vec![(
            EmbeddingDefinition::new("text", "failing", Some("text_embedding")),
            embedding_function.clone() as Arc<dyn EmbeddingFunction>,
        )];

        let result = compute_embeddings_for_batch(batch, &embeddings).unwrap();

        assert_eq!(embedding_function.calls.load(Ordering::SeqCst), 0);
        assert_eq!(result.num_rows(), 0);

        let embedding = result.column_by_name("text_embedding").unwrap();
        assert_eq!(
            embedding.data_type(),
            &DataType::new_fixed_size_list(DataType::Float32, 3, false)
        );
        assert_eq!(embedding.null_count(), 0);

        let embedding = embedding
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();
        assert_eq!(embedding.len(), 0);
        assert_eq!(embedding.value_length(), 3);
        assert_eq!(embedding.values().len(), 0);
    }

    #[test]
    fn empty_batch_still_validates_source_column() {
        let embedding_function = Arc::new(FailingEmbedding {
            calls: AtomicUsize::new(0),
        });
        let source: ArrayRef = Arc::new(StringArray::from(Vec::<&str>::new()));
        let batch = RecordBatch::try_from_iter([("text", source)]).unwrap();
        let embeddings = vec![(
            EmbeddingDefinition::new("missing_column", "failing", Some("text_embedding")),
            embedding_function.clone() as Arc<dyn EmbeddingFunction>,
        )];

        let result = compute_embeddings_for_batch(batch, &embeddings);
        assert!(result.is_err());
        assert!(
            matches!(result.unwrap_err(), Error::InvalidInput { .. }),
            "expected InvalidInput error when source column is missing"
        );
        assert_eq!(embedding_function.calls.load(Ordering::SeqCst), 0);
    }

    #[derive(Debug)]
    struct FailingDestTypeEmbedding;

    impl EmbeddingFunction for FailingDestTypeEmbedding {
        fn name(&self) -> &str {
            "failing_dest_type"
        }

        fn source_type(&self) -> Result<Cow<'_, DataType>> {
            Ok(Cow::Owned(DataType::Utf8))
        }

        fn dest_type(&self) -> Result<Cow<'_, DataType>> {
            Err(Error::InvalidInput {
                message: "invalid destination type".to_string(),
            })
        }

        fn compute_source_embeddings(&self, _source: Arc<dyn Array>) -> Result<Arc<dyn Array>> {
            unreachable!("dest_type fails before compute_source_embeddings")
        }

        fn compute_query_embeddings(&self, _input: Arc<dyn Array>) -> Result<Arc<dyn Array>> {
            unreachable!("query embeddings are not exercised by this test")
        }
    }

    #[test]
    fn with_embeddings_table_definition_rejects_missing_source_column() {
        let embedding_function = Arc::new(FailingEmbedding {
            calls: AtomicUsize::new(0),
        });
        let schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
            "text",
            DataType::Utf8,
            false,
        )]));
        let reader = arrow_array::RecordBatchIterator::new(vec![], schema);
        let with_embeddings = WithEmbeddings::new(
            reader,
            vec![(
                EmbeddingDefinition::new("missing_column", "failing", Some("text_embedding")),
                embedding_function as Arc<dyn EmbeddingFunction>,
            )],
        );

        let err = with_embeddings
            .table_definition()
            .expect_err("missing source column should return InvalidInput");
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.contains("missing_column")),
            "{err}"
        );
    }

    #[test]
    fn maybe_embedded_try_new_rejects_missing_source_column() {
        let registry = Arc::new(MemoryRegistry::new());
        registry
            .register(
                "failing",
                Arc::new(FailingEmbedding {
                    calls: AtomicUsize::new(0),
                }),
            )
            .unwrap();

        let table_schema = Arc::new(arrow_schema::Schema::new(vec![
            Field::new("missing_column", DataType::Utf8, false),
            Field::new(
                "text_embedding",
                DataType::new_fixed_size_list(DataType::Float32, 3, false),
                false,
            ),
        ]));
        let table_def = TableDefinition::new(
            table_schema,
            vec![
                ColumnDefinition {
                    kind: ColumnKind::Physical,
                },
                ColumnDefinition {
                    kind: ColumnKind::Embedding(EmbeddingDefinition::new(
                        "missing_column",
                        "failing",
                        Some("text_embedding"),
                    )),
                },
            ],
        );

        let input_schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
            "text",
            DataType::Utf8,
            false,
        )]));
        let reader = arrow_array::RecordBatchIterator::new(vec![], input_schema);

        let Err(err) = MaybeEmbedded::try_new(reader, table_def, Some(registry)) else {
            panic!("missing source column should fail in MaybeEmbedded::try_new");
        };
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.contains("missing_column")),
            "{err}"
        );
    }

    #[test]
    fn maybe_embedded_try_new_rejects_failing_dest_type() {
        let registry = Arc::new(MemoryRegistry::new());
        registry
            .register("failing_dest_type", Arc::new(FailingDestTypeEmbedding))
            .unwrap();

        let table_schema = Arc::new(arrow_schema::Schema::new(vec![
            Field::new("text", DataType::Utf8, false),
            Field::new(
                "text_embedding",
                DataType::new_fixed_size_list(DataType::Float32, 3, false),
                false,
            ),
        ]));
        let table_def = TableDefinition::new(
            table_schema,
            vec![
                ColumnDefinition {
                    kind: ColumnKind::Physical,
                },
                ColumnDefinition {
                    kind: ColumnKind::Embedding(EmbeddingDefinition::new(
                        "text",
                        "failing_dest_type",
                        Some("text_embedding"),
                    )),
                },
            ],
        );

        let input_schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
            "text",
            DataType::Utf8,
            false,
        )]));
        let reader = arrow_array::RecordBatchIterator::new(vec![], input_schema);

        let Err(err) = MaybeEmbedded::try_new(reader, table_def, Some(registry)) else {
            panic!("failing dest_type should fail in MaybeEmbedded::try_new");
        };
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.contains("invalid destination type")),
            "{err}"
        );
    }

    #[test]
    fn with_embeddings_batches_match_reader_schema_across_nulls() {
        use arrow_array::Float32Array;
        use arrow_buffer::NullBuffer;

        #[derive(Debug)]
        struct NullableListEmbed;

        impl EmbeddingFunction for NullableListEmbed {
            fn name(&self) -> &str {
                "nullable_list"
            }

            fn source_type(&self) -> Result<Cow<'_, DataType>> {
                Ok(Cow::Owned(DataType::Utf8))
            }

            fn dest_type(&self) -> Result<Cow<'_, DataType>> {
                Ok(Cow::Owned(DataType::new_fixed_size_list(
                    DataType::Float32,
                    2,
                    true,
                )))
            }

            fn compute_source_embeddings(&self, source: Arc<dyn Array>) -> Result<Arc<dyn Array>> {
                let len = source.len();
                let values = Arc::new(Float32Array::from(vec![1.0_f32; len * 2]));
                let nulls = source.nulls().map(|n| NullBuffer::new(n.inner().clone()));
                // Emit non-nullable child field to also verify list item alignment.
                let list = FixedSizeListArray::try_new(
                    Arc::new(Field::new("item", DataType::Float32, false)),
                    2,
                    values,
                    nulls,
                )?;
                Ok(Arc::new(list))
            }

            fn compute_query_embeddings(&self, input: Arc<dyn Array>) -> Result<Arc<dyn Array>> {
                self.compute_source_embeddings(input)
            }
        }

        let input_schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
            "text",
            DataType::Utf8,
            true,
        )]));
        let batch_no_nulls = RecordBatch::try_new(
            input_schema.clone(),
            vec![Arc::new(StringArray::from(vec![Some("a"), Some("b")]))],
        )
        .unwrap();
        let batch_with_null = RecordBatch::try_new(
            input_schema.clone(),
            vec![Arc::new(StringArray::from(vec![Some("c"), None]))],
        )
        .unwrap();

        let embeddings = vec![(
            EmbeddingDefinition::new("text", "nullable_list", None),
            Arc::new(NullableListEmbed) as Arc<dyn EmbeddingFunction>,
        )];

        // compute_embeddings_for_batch must preserve source nullability even when a
        // batch happens to have no nulls.
        let single = compute_embeddings_for_batch(batch_no_nulls.clone(), &embeddings).unwrap();
        assert!(
            single
                .schema()
                .field_with_name("text_embedding")
                .unwrap()
                .is_nullable(),
            "destination embedding field must remain nullable when source field is nullable"
        );

        let reader = arrow_array::RecordBatchIterator::new(
            vec![Ok(batch_no_nulls), Ok(batch_with_null)],
            input_schema,
        );
        let with_embeddings = WithEmbeddings::new(reader, embeddings);
        let declared_schema = with_embeddings.schema();
        let batches: Vec<RecordBatch> = with_embeddings
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(batches.len(), 2);
        for batch in &batches {
            assert_eq!(batch.schema(), declared_schema);
        }

        let mut writer =
            arrow_ipc::writer::StreamWriter::try_new(Vec::new(), &declared_schema).unwrap();
        for batch in &batches {
            writer.write(batch).unwrap();
        }
        writer.finish().unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_parallel_embeddings_propagate_blocking_write_marker() {
        #[derive(Debug)]
        struct MarkerCheckingEmbed(&'static str);

        impl EmbeddingFunction for MarkerCheckingEmbed {
            fn name(&self) -> &str {
                self.0
            }

            fn source_type(&self) -> Result<Cow<'_, DataType>> {
                Ok(Cow::Owned(DataType::Utf8))
            }

            fn dest_type(&self) -> Result<Cow<'_, DataType>> {
                Ok(Cow::Owned(DataType::new_fixed_size_list(
                    DataType::Float32,
                    2,
                    true,
                )))
            }

            fn compute_source_embeddings(&self, source: Arc<dyn Array>) -> Result<Arc<dyn Array>> {
                let handle = tokio::runtime::Handle::try_current().map_err(|e| Error::Runtime {
                    message: format!("missing Tokio runtime: {e}"),
                })?;
                if crate::data::scannable::BLOCKING_EMBEDDING_WRITE
                    .try_with(|_| ())
                    .is_err()
                {
                    return Err(Error::Runtime {
                        message: "BLOCKING_EMBEDDING_WRITE not propagated to parallel worker"
                            .to_string(),
                    });
                }
                let val = tokio::task::block_in_place(|| handle.block_on(async { 1.0_f32 }));
                let len = source.len();
                let values = Arc::new(arrow_array::Float32Array::from(vec![val; len * 2]));
                let list = arrow_array::FixedSizeListArray::try_new(
                    Arc::new(Field::new("item", DataType::Float32, false)),
                    2,
                    values,
                    None,
                )?;
                Ok(Arc::new(list))
            }

            fn compute_query_embeddings(&self, _input: Arc<dyn Array>) -> Result<Arc<dyn Array>> {
                unimplemented!()
            }
        }

        let schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
            "text",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(arrow_array::StringArray::from(vec![
                "hello", "world",
            ]))],
        )
        .unwrap();
        let embeddings = vec![
            (
                EmbeddingDefinition::new("text", "marker_1", Some("emb1")),
                Arc::new(MarkerCheckingEmbed("marker_1")) as Arc<dyn EmbeddingFunction>,
            ),
            (
                EmbeddingDefinition::new("text", "marker_2", Some("emb2")),
                Arc::new(MarkerCheckingEmbed("marker_2")) as Arc<dyn EmbeddingFunction>,
            ),
        ];

        let out = compute_embeddings_for_batch_async(batch, embeddings)
            .await
            .unwrap();
        assert!(out.column_by_name("emb1").is_some());
        assert!(out.column_by_name("emb2").is_some());
    }
}
