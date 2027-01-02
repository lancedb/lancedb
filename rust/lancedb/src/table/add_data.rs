// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema};
use lance::dataset::WriteMode;
use lance_arrow::FieldExt;
use serde::{Deserialize, Serialize};

use crate::data::scannable::Scannable;
use crate::data::scannable::scannable_with_embeddings_for_write;
use crate::embeddings::EmbeddingRegistry;
use crate::table::datafusion::bad_vector_dimensions::handle_bad_vector_dimensions;
use crate::table::datafusion::bad_vector_values::handle_bad_vector_values_for_table;
use crate::table::datafusion::cast::cast_to_table_schema;
use crate::table::datafusion::scannable_exec::ScannableExec;
use crate::table::write_progress::ProgressCallback;
use crate::table::write_progress::WriteProgress;
use crate::table::write_progress::WriteProgressTracker;
use crate::{Error, Result};

use super::{BaseTable, TableDefinition, WriteOptions};

#[derive(Debug, Clone, Default)]
pub enum AddDataMode {
    /// Rows will be appended to the table (the default)
    #[default]
    Append,
    /// The existing table will be overwritten with the new data
    ///
    /// On overwrite, raw binary is not coerced into a blob struct. The input
    /// must declare blob v2 for the column to stay a blob column.
    Overwrite,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct AddResult {
    // The commit version associated with the operation.
    // A version of `0` indicates compatibility with legacy servers that do not return
    /// a commit version.
    #[serde(default)]
    pub version: u64,
}

#[deprecated(
    note = "Use `BadVectorValueHandling` and `AddDataBuilder::on_bad_vector_values` instead"
)]
#[derive(Debug, Clone, Copy)]
pub enum NaNVectorBehavior {
    /// Reject any vectors containing NaN values or null elements (the default).
    /// Whole null vectors are allowed. In a multivector column, null rows,
    /// empty rows, and null inner vectors are allowed; a row is rejected only
    /// if any of its non-null vectors has a NaN or null element.
    Error,
    /// Allow NaN values and null elements to be added, but they will not be indexed
    /// for search.
    Keep,
}

#[allow(deprecated, clippy::derivable_impls)]
impl Default for NaNVectorBehavior {
    fn default() -> Self {
        Self::Error
    }
}

/// How to handle NaN values and null elements in vector and multivector columns.
///
/// Whole-null vectors (where the parent row itself is null), empty
/// multivector rows, and null inner vectors inside a multivector are always
/// preserved when the column is nullable (and null inner vectors are preserved
/// under every policy). In a multivector column (`List` or `LargeList` of
/// fixed-size float vectors), a non-null row is bad only if any non-null inner
/// vector contains a NaN or null element.
#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub enum BadVectorValueHandling {
    /// Reject any vectors containing NaN values or null elements (the default).
    #[default]
    Error,
    /// Drop rows whose vectors (or non-null inner vectors in a multivector row)
    /// contain NaN values or null elements.
    Drop,
    /// Replace bad vectors (or bad multivector rows) with null.
    ///
    /// Returns an error if a bad vector is written to a non-nullable column.
    Null,
    /// Replace NaN values or null elements inside valid vectors with a fill
    /// value. For multivector columns, null inner vectors remain null.
    Fill(f64),
}

/// How to handle vectors whose length does not match the table schema's fixed
/// vector dimension.
#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub enum BadVectorDimensionHandling {
    /// Reject vectors with an unexpected length (the default).
    #[default]
    Error,
    /// Drop rows whose vectors have an unexpected length.
    Drop,
    /// Replace vectors with an unexpected length with a null vector.
    ///
    /// Returns an error if a bad vector is written to a non-nullable column.
    Null,
    /// Replace vectors with an unexpected length with a vector filled with the
    /// given value at the expected dimension.
    Fill(f64),
}

/// A builder for configuring a [`crate::table::Table::add`] operation
pub struct AddDataBuilder {
    pub(crate) parent: Arc<dyn BaseTable>,
    pub(crate) data: Box<dyn Scannable>,
    pub(crate) mode: AddDataMode,
    pub(crate) write_options: WriteOptions,
    #[allow(deprecated)]
    pub(crate) on_nan_vectors: Option<NaNVectorBehavior>,
    pub(crate) on_bad_vector_values: BadVectorValueHandling,
    pub(crate) on_bad_vector_dimensions: BadVectorDimensionHandling,
    pub(crate) embedding_registry: Option<Arc<dyn EmbeddingRegistry>>,
    pub(crate) progress_callback: Option<ProgressCallback>,
    pub(crate) write_parallelism: Option<usize>,
    pub(crate) allow_external_blob_outside_bases: bool,
    pub(crate) retries: Option<u8>,
}

impl std::fmt::Debug for AddDataBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AddDataBuilder")
            .field("parent", &self.parent)
            .field("mode", &self.mode)
            .field("write_options", &self.write_options)
            .finish()
    }
}

impl AddDataBuilder {
    pub(crate) fn new(
        parent: Arc<dyn BaseTable>,
        data: Box<dyn Scannable>,
        embedding_registry: Option<Arc<dyn EmbeddingRegistry>>,
    ) -> Self {
        Self {
            parent,
            data,
            mode: AddDataMode::Append,
            write_options: WriteOptions::default(),
            on_nan_vectors: None,
            on_bad_vector_values: BadVectorValueHandling::default(),
            on_bad_vector_dimensions: BadVectorDimensionHandling::default(),
            embedding_registry,
            progress_callback: None,
            write_parallelism: None,
            allow_external_blob_outside_bases: false,
            retries: None,
        }
    }

    /// Override the remote retry budget for this call. `0` disables retries,
    /// including retries of idempotent multipart parts. Ambiguous commits are
    /// never replayed, regardless of this setting. Ignored by embedded tables.
    pub fn retries(mut self, retries: u8) -> Self {
        self.retries = Some(retries);
        self
    }

    /// Set the write mode for this `add` operation (defaults to [`AddDataMode::Append`]).
    ///
    /// If overwrite is requested via either this method (`AddDataMode::Overwrite`)
    /// or [`WriteOptions::lance_write_params`] (`WriteMode::Overwrite`), the table
    /// is overwritten; otherwise `add` appends, including when
    /// `WriteParams::mode` is left at its default (`WriteMode::Create`).
    pub fn mode(mut self, mode: AddDataMode) -> Self {
        self.mode = mode;
        self
    }

    /// Set advanced write options for this `add` operation.
    ///
    /// If overwrite is requested via either [`Self::mode`] (`AddDataMode::Overwrite`)
    /// or `WriteParams::mode` (`WriteMode::Overwrite`), the table is overwritten;
    /// otherwise `add` appends, including when `WriteParams::mode` is left at its
    /// default (`WriteMode::Create`).
    pub fn write_options(mut self, options: WriteOptions) -> Self {
        self.write_options = options;
        self
    }

    /// Configure how to handle NaN values and null elements in vector columns.
    ///
    /// By default, any vectors containing NaN values or null elements will be
    /// rejected with an error, since these vectors cannot be indexed for search.
    /// Whole null vectors are allowed. In a multivector column, null rows,
    /// empty rows, and null inner vectors are allowed; a row is rejected only
    /// if any of its non-null vectors has a NaN or null element. Setting this
    /// to `Keep` will allow NaN values
    /// and null elements to be added to the table, but these vectors will not be
    /// indexed and will not be searchable.
    #[deprecated(note = "Use `on_bad_vector_values` instead")]
    #[allow(deprecated)]
    pub fn on_nan_vectors(mut self, behavior: NaNVectorBehavior) -> Self {
        self.on_nan_vectors = Some(behavior);
        if matches!(behavior, NaNVectorBehavior::Error) {
            self.on_bad_vector_values = BadVectorValueHandling::Error;
        }
        self
    }

    /// Configure how NaN values and null elements inside vector and multivector
    /// columns are handled.
    ///
    /// Whole-null multivector rows, empty multivector rows, and null inner
    /// vectors are preserved. For a non-null multivector row, only a non-null
    /// inner vector containing a NaN or null element marks the row as bad;
    /// `Drop` removes the row, `Null` replaces the row with null, and `Fill`
    /// repairs each non-null inner vector while keeping null inner vectors null.
    pub fn on_bad_vector_values(mut self, handling: BadVectorValueHandling) -> Self {
        self.on_nan_vectors = None;
        self.on_bad_vector_values = handling;
        self
    }

    /// Configure how vectors with lengths different from the table schema's fixed
    /// vector dimension are handled.
    pub fn on_bad_vector_dimensions(mut self, handling: BadVectorDimensionHandling) -> Self {
        self.on_bad_vector_dimensions = handling;
        self
    }

    /// Set a callback to receive progress updates during the add operation.
    ///
    /// The callback is invoked once per batch written, and once more with
    /// [`WriteProgress::done`] set to `true` when the write completes.
    ///
    /// ```
    /// # use lancedb::Table;
    /// # async fn example(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let batch = arrow_array::record_batch!(("id", Int32, [1, 2, 3])).unwrap();
    /// table.add(batch)
    ///     .progress(|p| println!("{}/{:?} rows", p.output_rows(), p.total_rows()))
    ///     .execute()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn progress(mut self, callback: impl FnMut(&WriteProgress) + Send + 'static) -> Self {
        self.progress_callback = Some(Arc::new(std::sync::Mutex::new(callback)));
        self
    }

    /// Set the number of parallel write streams.
    ///
    /// By default, the number of streams is estimated from the data size.
    /// Setting this to `1` disables parallel writes.
    pub fn write_parallelism(mut self, parallelism: usize) -> Self {
        self.write_parallelism = Some(parallelism);
        self
    }

    /// Store blob URIs that sit outside registered blob bases.
    ///
    /// The row keeps a reference, so the object has to stay readable.
    /// [`crate::table::Table::fetch_blobs`] reads from that location.
    /// Defaults to `false`. LanceDB Embedded only.
    pub fn allow_external_blob_outside_bases(mut self, allow: bool) -> Self {
        self.allow_external_blob_outside_bases = allow;
        self
    }

    pub async fn execute(self) -> Result<AddResult> {
        if self.write_parallelism.map(|p| p == 0).unwrap_or(false) {
            return Err(Error::InvalidInput {
                message: "write_parallelism must be greater than 0".to_string(),
            });
        }

        self.parent.clone().add(self).await
    }

    pub(crate) fn is_overwrite(&self) -> bool {
        self.write_options
            .lance_write_params
            .as_ref()
            .is_some_and(|p| matches!(p.mode, WriteMode::Overwrite))
            || matches!(self.mode, AddDataMode::Overwrite)
    }

    /// Build a DataFusion execution plan that applies embeddings, casts data to
    /// the table schema, and optionally rejects NaN vectors.
    ///
    /// Returns the plan along with whether the input is rescannable (for retry
    /// decisions) and whether this is an overwrite operation.
    pub(crate) fn into_plan(
        mut self,
        table_schema: &Schema,
        table_def: &TableDefinition,
    ) -> Result<PreprocessingOutput> {
        let overwrite = self.is_overwrite();

        if !overwrite {
            validate_schema(&self.data.schema(), table_schema)?;
        }

        self.data = scannable_with_embeddings_for_write(
            self.data,
            table_def,
            self.embedding_registry.as_ref(),
            overwrite,
        )?;

        let rescannable = self.data.rescannable();
        let tracker = self
            .progress_callback
            .map(|cb| Arc::new(WriteProgressTracker::new(cb, self.data.num_rows())));
        let plan: Arc<dyn datafusion_physical_plan::ExecutionPlan> =
            Arc::new(ScannableExec::new(self.data, tracker.clone()));
        let plan = if overwrite {
            plan
        } else {
            handle_bad_vector_dimensions(plan, table_schema, self.on_bad_vector_dimensions)?
        };
        // Skip casting when overwriting — the input schema replaces the table schema.
        let plan = if overwrite {
            plan
        } else {
            cast_to_table_schema(plan, table_schema)?
        };
        #[allow(deprecated)]
        let plan = match self.on_nan_vectors {
            Some(NaNVectorBehavior::Keep) => plan,
            _ => handle_bad_vector_values_for_table(
                plan,
                (!overwrite).then_some(table_schema),
                self.on_bad_vector_values,
            )?,
        };

        Ok(PreprocessingOutput {
            plan,
            overwrite,
            rescannable,
            write_options: self.write_options,
            mode: self.mode,
            tracker,
            allow_external_blob_outside_bases: self.allow_external_blob_outside_bases,
            retries: self.retries,
        })
    }
}

pub struct PreprocessingOutput {
    pub plan: Arc<dyn datafusion_physical_plan::ExecutionPlan>,
    #[cfg_attr(not(feature = "remote"), allow(dead_code))]
    pub overwrite: bool,
    #[cfg_attr(not(feature = "remote"), allow(dead_code))]
    pub rescannable: bool,
    pub write_options: WriteOptions,
    pub mode: AddDataMode,
    pub tracker: Option<Arc<WriteProgressTracker>>,
    pub allow_external_blob_outside_bases: bool,
    pub retries: Option<u8>,
}

/// Check that the input schema is valid for insert.
///
/// Fields can be in different orders, so match by name.
///
/// If a column exists in input but not in table, error (no extra columns allowed).
/// Input field names must be unique within each struct.
///
/// If a column exists in table but not in input, that is okay - it may be filled with nulls.
///
/// If the types are not exactly the same, we will attempt to cast later - so that is also okay at this stage.
///
/// If the nullability is different, that is also okay - we can relax nullability when casting.
fn validate_schema(input: &Schema, table: &Schema) -> Result<()> {
    validate_fields(input.fields(), table.fields())
}

fn validate_fields(input: &Fields, table: &Fields) -> Result<()> {
    let mut names = HashSet::with_capacity(input.len());
    for field in input {
        if !names.insert(field.name()) {
            return Err(Error::InvalidInput {
                message: format!("field '{}' is specified more than once", field.name()),
            });
        }
        match table.iter().find(|f| f.name() == field.name()) {
            None => {
                return Err(Error::InvalidInput {
                    message: format!("field '{}' does not exist in table schema", field.name()),
                });
            }
            Some(table_field) => {
                validate_field(field, table_field)?;
            }
        }
    }
    Ok(())
}

fn validate_field(input: &Field, table: &Field) -> Result<()> {
    // Blob coercion validates its children and permits dropping only
    // all-null range fields when targeting a legacy two-field layout.
    if table.is_blob_v2() {
        return Ok(());
    }
    match (input.data_type(), table.data_type()) {
        (DataType::Struct(input), DataType::Struct(table)) => validate_fields(input, table),
        (
            DataType::List(input) | DataType::LargeList(input) | DataType::FixedSizeList(input, _),
            DataType::List(table) | DataType::LargeList(table) | DataType::FixedSizeList(table, _),
        ) => {
            // Preserve the item's extension metadata, and match nested struct
            // children by name rather than comparing collection item names.
            validate_field(input, table)
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::datatypes::{Float32Type, Float64Type, Int32Type, Int64Type};
    use arrow_array::cast::AsArray;
    use arrow_array::{
        Array, ArrayRef, BinaryArray, FixedSizeListArray, Float32Array, Int32Array, Int64Array,
        LargeListArray, LargeStringArray, ListArray, RecordBatch, RecordBatchIterator, StringArray,
        record_batch,
    };
    use arrow_buffer::{Buffer, OffsetBuffer};
    use arrow_schema::{ArrowError, DataType, Field, Schema};
    use futures::TryStreamExt;
    use lance::dataset::{WriteMode, WriteParams};

    use crate::Error;
    use crate::arrow::{SendableRecordBatchStream, SimpleRecordBatchStream};
    use crate::connect;
    use crate::data::scannable::Scannable;
    use crate::embeddings::{
        EmbeddingDefinition, EmbeddingFunction, EmbeddingRegistry, MemoryRegistry,
    };
    use crate::query::{ExecutableQuery, QueryBase, Select};
    #[allow(deprecated)]
    use crate::table::add_data::NaNVectorBehavior;
    use crate::table::{
        BadVectorDimensionHandling, BadVectorValueHandling, ColumnDefinition, ColumnKind,
        NewColumnTransform, Table, TableDefinition, WriteOptions,
    };
    use crate::test_utils::embeddings::MockEmbed;
    use crate::test_utils::{TestCustomError, wide_ipc_batches};

    use super::AddDataMode;

    async fn create_test_table() -> Table {
        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();
        conn.create_table("test", batch).execute().await.unwrap()
    }

    #[rstest::rstest]
    fn test_validate_append_collection_fields(
        #[values("list", "large_list", "fixed_size_list")] source_kind: &str,
        #[values("list", "large_list", "fixed_size_list")] target_kind: &str,
    ) {
        fn schema(kind: &str, item: Field) -> Schema {
            let item = Arc::new(item);
            let data_type = match kind {
                "list" => DataType::List(item),
                "large_list" => DataType::LargeList(item),
                "fixed_size_list" => DataType::FixedSizeList(item, 1),
                _ => unreachable!(),
            };
            Schema::new(vec![Field::new("items", data_type, true)])
        }
        let image = crate::blob("image", true);
        let legacy_image = lance::blob::blob_field("image", true);
        let caption = Field::new("caption", DataType::Utf8, true);
        let input = schema(
            source_kind,
            Field::new(
                "source_item",
                DataType::Struct(vec![image.clone(), caption.clone()].into()),
                true,
            ),
        );
        let target = schema(
            target_kind,
            Field::new(
                "target_item",
                DataType::Struct(vec![legacy_image.clone()].into()),
                true,
            ),
        );
        let error = super::validate_schema(&input, &target)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("caption") && error.contains("does not exist"),
            "{error}"
        );

        let target = schema(
            target_kind,
            Field::new(
                "target_item",
                DataType::Struct(vec![caption.clone(), legacy_image.clone()].into()),
                true,
            ),
        );
        // Declared siblings can be reordered, but must not occur more than once.
        super::validate_schema(&input, &target).unwrap();
        let duplicate = schema(
            source_kind,
            Field::new(
                "source_item",
                DataType::Struct(vec![image.clone(), caption.clone(), caption].into()),
                true,
            ),
        );
        let error = super::validate_schema(&duplicate, &target)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("caption") && error.contains("specified more than once"),
            "{error}"
        );
        // Item names need not match, and blob children still reach range coercion.
        super::validate_schema(
            &schema(source_kind, image.with_name("source_item")),
            &schema(target_kind, legacy_image.with_name("target_item")),
        )
        .unwrap();
    }

    async fn test_add_with_data<T>(data: T)
    where
        T: Scannable + 'static,
    {
        let table = create_test_table().await;
        let schema = data.schema();
        table.add(data).execute().await.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 5); // 3 initial + 2 added
        assert_eq!(table.schema().await.unwrap(), schema);
    }

    #[tokio::test]
    async fn test_add_with_batch() {
        let batch = record_batch!(("id", Int64, [4, 5])).unwrap();
        test_add_with_data(batch).await;
    }

    #[tokio::test]
    async fn test_add_with_vec_batch() {
        let data = vec![
            record_batch!(("id", Int64, [4])).unwrap(),
            record_batch!(("id", Int64, [5])).unwrap(),
        ];
        test_add_with_data(data).await;
    }

    #[tokio::test]
    async fn test_add_with_record_batch_reader() {
        let data = vec![
            record_batch!(("id", Int64, [4])).unwrap(),
            record_batch!(("id", Int64, [5])).unwrap(),
        ];
        let schema = data[0].schema();
        let reader: Box<dyn arrow_array::RecordBatchReader + Send> = Box::new(
            RecordBatchIterator::new(data.into_iter().map(Ok), schema.clone()),
        );
        test_add_with_data(reader).await;
    }

    #[tokio::test]
    async fn test_add_with_stream() {
        let data = vec![
            record_batch!(("id", Int64, [4])).unwrap(),
            record_batch!(("id", Int64, [5])).unwrap(),
        ];
        let schema = data[0].schema();
        let inner = futures::stream::iter(data.into_iter().map(Ok));
        let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream {
            schema,
            stream: inner,
        });
        test_add_with_data(stream).await;
    }

    #[derive(Clone, Copy)]
    enum ArrowInputKind {
        Batches,
        Reader,
        Stream,
    }

    impl ArrowInputKind {
        fn add(self, table: &crate::Table, batches: Vec<RecordBatch>) -> super::AddDataBuilder {
            let schema = batches[0].schema();
            match self {
                Self::Batches => table.add(batches),
                Self::Reader => {
                    let reader: Box<dyn arrow_array::RecordBatchReader + Send> = Box::new(
                        RecordBatchIterator::new(batches.into_iter().map(Ok), schema),
                    );
                    table.add(reader)
                }
                Self::Stream => {
                    let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
                        futures::stream::iter(batches.into_iter().map(Ok)),
                        schema,
                    ));
                    table.add(stream)
                }
            }
        }
    }

    fn inventory_batch(id: i64, values: [(&str, i32); 2], cast_required: bool) -> RecordBatch {
        let [first, second] = values;
        let as_array = |value| -> ArrayRef {
            if cast_required {
                Arc::new(Int32Array::from(vec![value]))
            } else {
                Arc::new(Int64Array::from(vec![i64::from(value)]))
            }
        };
        RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![id])) as ArrayRef),
            (first.0, as_array(first.1)),
            (second.0, as_array(second.1)),
        ])
        .unwrap()
    }

    async fn create_inventory_table() -> crate::Table {
        connect("memory://")
            .execute()
            .await
            .unwrap()
            .create_table(
                "inventory",
                inventory_batch(0, [("price", 10), ("quantity", 20)], false),
            )
            .execute()
            .await
            .unwrap()
    }

    #[rstest::rstest]
    #[case::batches(ArrowInputKind::Batches, false)]
    #[case::cast_batches(ArrowInputKind::Batches, true)]
    #[case::reader(ArrowInputKind::Reader, true)]
    #[case::stream(ArrowInputKind::Stream, true)]
    #[tokio::test]
    async fn test_append_reordered_batches_keeps_column_values(
        #[case] input_kind: ArrowInputKind,
        #[case] cast_required: bool,
    ) {
        let table = create_inventory_table().await;
        let data = vec![
            inventory_batch(1, [("price", 30), ("quantity", 40)], cast_required),
            inventory_batch(2, [("quantity", 50), ("price", 60)], cast_required),
        ];
        input_kind.add(&table, data).execute().await.unwrap();

        let batches: Vec<RecordBatch> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut rows = Vec::new();
        for batch in batches {
            let col = |name: &str| batch[name].as_primitive::<Int64Type>();
            rows.extend((0..batch.num_rows()).map(|row| {
                (
                    col("id").value(row),
                    col("price").value(row),
                    col("quantity").value(row),
                )
            }));
        }
        rows.sort_unstable();
        assert_eq!(rows, [(0, 10, 20), (1, 30, 40), (2, 60, 50)]);
    }

    #[rstest::rstest]
    #[case::batches(ArrowInputKind::Batches)]
    #[case::reader(ArrowInputKind::Reader)]
    #[case::stream(ArrowInputKind::Stream)]
    #[tokio::test]
    async fn test_append_incompatible_batch_does_not_commit(#[case] input_kind: ArrowInputKind) {
        let table = create_inventory_table().await;
        let version = table.version().await.unwrap();
        let data = vec![
            inventory_batch(1, [("price", 30), ("quantity", 40)], true),
            inventory_batch(2, [("cost", 50), ("quantity", 60)], true),
        ];
        let err = input_kind.add(&table, data).execute().await.unwrap_err();
        let message = err.to_string();
        assert!(
            message.contains("batch 2") && message.contains("price"),
            "{message}"
        );
        assert_eq!(table.version().await.unwrap(), version);
        assert_eq!(table.count_rows(None).await.unwrap(), 1);
    }

    fn assert_preserves_external_error(err: &Error) {
        assert!(
            matches!(err, Error::External { source } if source.downcast_ref::<TestCustomError>().is_some()),
            "Expected Error::External, got: {err:?}"
        );
        // The original TestCustomError message should be preserved through the
        // error chain, even if the error gets wrapped multiple times by
        // lance's insert pipeline.
        assert!(
            err.to_string().contains("TestCustomError occurred"),
            "Expected original error message to be preserved, got: {err}"
        );
    }

    #[tokio::test]
    async fn test_add_preserves_reader_error() {
        let table = create_test_table().await;
        let first_batch = record_batch!(("id", Int64, [4])).unwrap();
        let schema = first_batch.schema();
        let iterator = vec![
            Ok(first_batch),
            Err(ArrowError::ExternalError(Box::new(TestCustomError))),
        ];
        let reader: Box<dyn arrow_array::RecordBatchReader + Send> = Box::new(
            RecordBatchIterator::new(iterator.into_iter(), schema.clone()),
        );

        let result = table.add(reader).execute().await;

        assert_preserves_external_error(&result.unwrap_err());
    }

    #[tokio::test]
    async fn test_add_preserves_stream_error() {
        let table = create_test_table().await;
        let first_batch = record_batch!(("id", Int64, [4])).unwrap();
        let schema = first_batch.schema();
        let iterator = vec![
            Ok(first_batch),
            Err(Error::External {
                source: Box::new(TestCustomError),
            }),
        ];
        let stream = futures::stream::iter(iterator);
        let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream {
            schema: schema.clone(),
            stream,
        });

        let result = table.add(stream).execute().await;

        assert_preserves_external_error(&result.unwrap_err());
    }

    #[tokio::test]
    async fn test_add() {
        let conn = connect("memory://").execute().await.unwrap();

        let batch = record_batch!(("i", Int32, [0, 1, 2])).unwrap();
        let table = conn
            .create_table("test", batch.clone())
            .execute()
            .await
            .unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 3);

        let new_batch = record_batch!(("i", Int32, [3])).unwrap();
        table.add(new_batch).execute().await.unwrap();

        assert_eq!(table.count_rows(None).await.unwrap(), 4);
        assert_eq!(table.schema().await.unwrap(), batch.schema());
    }

    /// Add `batches` to an empty table. Returns the number of writers and of
    /// new fragments.
    async fn add_and_count_writers(
        table_schema: Arc<Schema>,
        batches: Vec<RecordBatch>,
    ) -> (usize, usize) {
        let conn = connect("memory://").execute().await.unwrap();
        let table = conn
            .create_empty_table("test", table_schema)
            .execute()
            .await
            .unwrap();
        let fragments_before = table.as_native().unwrap().count_fragments().await.unwrap();

        let writers = Arc::new(AtomicUsize::new(0));
        let writers_cb = writers.clone();
        table
            .add(batches)
            .progress(move |p| writers_cb.store(p.total_tasks(), Ordering::SeqCst))
            .execute()
            .await
            .unwrap();

        let fragments = table.as_native().unwrap().count_fragments().await.unwrap();
        (writers.load(Ordering::SeqCst), fragments - fragments_before)
    }

    /// A 1 MiB batch cut into 256 slices, which all keep the whole allocation.
    fn slices_of_one_batch() -> Vec<RecordBatch> {
        let batch = RecordBatch::try_from_iter(["a", "b", "c", "d"].map(|name| {
            let column: ArrayRef = Arc::new(Int64Array::from(vec![0; 32_768]));
            (name, column)
        }))
        .unwrap();
        (0..256).map(|i| batch.slice(i * 128, 128)).collect()
    }

    #[rstest::rstest]
    #[case::shared_ipc_buffer(wide_ipc_batches())]
    #[case::slices_of_one_batch(slices_of_one_batch())]
    #[tokio::test]
    async fn test_add_small_input_uses_one_writer(#[case] batches: Vec<RecordBatch>) {
        let counts = add_and_count_writers(batches[0].schema(), batches).await;
        assert_eq!(counts, (1, 1), "(writers, new fragments)");
    }

    #[rstest::rstest]
    #[case::binary(DataType::Binary)]
    #[case::binary_view(DataType::BinaryView)]
    #[tokio::test]
    async fn test_add_large_input_uses_parallel_writers(#[case] input_type: DataType) {
        // Two batches of 36 MiB need more than one 64 MiB partition.
        let values = BinaryArray::new(
            OffsetBuffer::from_lengths([1 << 20; 36]),
            Buffer::from_vec(vec![0u8; 36 << 20]),
            None,
        );
        let values = arrow_cast::cast(&values, &input_type).unwrap();
        let batch = RecordBatch::try_from_iter([("value", values)]).unwrap();
        let table_schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Binary,
            false,
        )]));

        let counts = add_and_count_writers(table_schema, vec![batch.clone(), batch]).await;
        let expected = lance_core::utils::tokio::get_num_compute_intensive_cpus().min(2);
        assert_eq!(counts, (expected, expected), "(writers, new fragments)");
    }

    #[tokio::test]
    async fn test_add_overwrite() {
        let conn = connect("memory://").execute().await.unwrap();

        let batch = record_batch!(("i", Int32, [0, 1, 2])).unwrap();
        let table = conn
            .create_table("test", batch.clone())
            .execute()
            .await
            .unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), batch.num_rows());

        let new_batch = record_batch!(("x", Float32, [0.0, 1.0])).unwrap();
        let res = table
            .add(new_batch.clone())
            .mode(AddDataMode::Overwrite)
            .execute()
            .await
            .unwrap();
        assert_eq!(res.version, table.version().await.unwrap());
        assert_eq!(table.count_rows(None).await.unwrap(), new_batch.num_rows());
        assert_eq!(table.schema().await.unwrap(), new_batch.schema());

        // Can overwrite using underlying WriteParams (which
        // take precedence over AddDataMode)
        let param: WriteParams = WriteParams {
            mode: WriteMode::Overwrite,
            ..Default::default()
        };

        table
            .add(new_batch.clone())
            .write_options(WriteOptions {
                lance_write_params: Some(param),
            })
            .mode(AddDataMode::Append)
            .execute()
            .await
            .unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), new_batch.num_rows());
    }

    #[tokio::test]
    async fn test_add_with_lance_write_params_reconciles_mode() {
        let conn = connect("memory://").execute().await.unwrap();
        let initial = record_batch!(("x", Int32, [1, 2, 3])).unwrap();
        let table = conn
            .create_table("test", initial.clone())
            .execute()
            .await
            .unwrap();

        // WriteParams::default().mode is WriteMode::Create; passing custom
        // WriteParams without setting mode must append rather than failing with
        // DatasetAlreadyExists.
        table
            .add(record_batch!(("x", Int32, [4, 5])).unwrap())
            .write_options(WriteOptions {
                lance_write_params: Some(WriteParams {
                    max_rows_per_file: 100,
                    ..Default::default()
                }),
            })
            .execute()
            .await
            .unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 5);

        // AddDataMode::Overwrite with WriteParams::default() (WriteMode::Create)
        // must overwrite instead of failing with DatasetAlreadyExists.
        let overwrite_batch = record_batch!(("x", Int32, [10, 20])).unwrap();
        table
            .add(overwrite_batch.clone())
            .mode(AddDataMode::Overwrite)
            .write_options(WriteOptions {
                lance_write_params: Some(WriteParams {
                    max_rows_per_file: 100,
                    ..Default::default()
                }),
            })
            .execute()
            .await
            .unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 2);

        // AddDataMode::Overwrite with WriteParams { mode: WriteMode::Append, .. }
        // on a same-schema batch must replace prior rows instead of appending.
        let same_schema_overwrite = record_batch!(("x", Int32, [99])).unwrap();
        table
            .add(same_schema_overwrite.clone())
            .mode(AddDataMode::Overwrite)
            .write_options(WriteOptions {
                lance_write_params: Some(WriteParams {
                    mode: WriteMode::Append,
                    max_rows_per_file: 100,
                    ..Default::default()
                }),
            })
            .execute()
            .await
            .unwrap();
        let batches: Vec<RecordBatch> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0]
                .column_by_name("x")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values(),
            &[99]
        );

        // AddDataMode::Overwrite with WriteParams { mode: WriteMode::Append, .. }
        // must also overwrite when replacing the schema.
        let new_schema_batch = record_batch!(("y", Float32, [1.5])).unwrap();
        table
            .add(new_schema_batch.clone())
            .mode(AddDataMode::Overwrite)
            .write_options(WriteOptions {
                lance_write_params: Some(WriteParams {
                    mode: WriteMode::Append,
                    max_rows_per_file: 100,
                    ..Default::default()
                }),
            })
            .execute()
            .await
            .unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 1);
        assert_eq!(table.schema().await.unwrap(), new_schema_batch.schema());
    }

    #[tokio::test]
    async fn test_add_with_embeddings() {
        let registry = Arc::new(MemoryRegistry::new());
        let mock_embedding: Arc<dyn EmbeddingFunction> = Arc::new(MockEmbed::new("mock", 4));
        registry.register("mock", mock_embedding).unwrap();

        let conn = connect("memory://")
            .embedding_registry(registry)
            .execute()
            .await
            .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("text", DataType::Utf8, false),
            Field::new(
                "text_embedding",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 4),
                false,
            ),
        ]));

        // Add embedding metadata to the schema
        let embedding_def = EmbeddingDefinition::new("text", "mock", Some("text_embedding"));
        let table_def = TableDefinition::new(
            schema.clone(),
            vec![
                ColumnDefinition {
                    kind: ColumnKind::Physical,
                },
                ColumnDefinition {
                    kind: ColumnKind::Embedding(embedding_def),
                },
            ],
        );
        let rich_schema = table_def.into_rich_schema();

        let table = conn
            .create_empty_table("embed_test", rich_schema)
            .execute()
            .await
            .unwrap();

        // Now add new data WITHOUT the embedding column - it should be computed automatically
        let new_batch = record_batch!(("text", Utf8, ["hello", "world"])).unwrap();
        table.add(new_batch).execute().await.unwrap();

        assert_eq!(table.count_rows(None).await.unwrap(), 2);

        // Query to verify the embeddings were computed for the new rows
        let results: Vec<RecordBatch> = table
            .query()
            .select(Select::columns(&["text", "text_embedding"]))
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        let total_rows: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 2);

        // Check that all rows have embedding values (not null)
        for batch in &results {
            let embedding_col = batch.column(1);
            assert_eq!(embedding_col.null_count(), 0);
        }
    }

    /// Not exact in half precision, so a computed vector stored through it differs.
    const COMPUTED: f32 = 0.1;

    /// Records the text it embeds, so tests can check which rows were computed.
    #[derive(Debug)]
    struct RecordingEmbed {
        inner: MockEmbed,
        seen: std::sync::Mutex<Vec<String>>,
    }

    impl EmbeddingFunction for RecordingEmbed {
        fn name(&self) -> &str {
            self.inner.name()
        }

        fn source_type(&self) -> crate::Result<std::borrow::Cow<'_, DataType>> {
            self.inner.source_type()
        }

        fn dest_type(&self) -> crate::Result<std::borrow::Cow<'_, DataType>> {
            self.inner.dest_type()
        }

        fn compute_source_embeddings(&self, source: ArrayRef) -> crate::Result<ArrayRef> {
            let texts = source.as_string::<i32>();
            self.seen
                .lock()
                .unwrap()
                .extend(texts.iter().flatten().map(str::to_string));
            let vectors = texts.iter().map(|_| Some(vec![Some(COMPUTED); 4]));
            Ok(Arc::new(FixedSizeListArray::from_iter_primitive::<
                Float32Type,
                _,
                _,
            >(vectors, 4)))
        }

        fn compute_query_embeddings(&self, input: ArrayRef) -> crate::Result<ArrayRef> {
            self.inner.compute_query_embeddings(input)
        }
    }

    async fn stored_vectors(table: &Table) -> Vec<(String, Vec<f32>)> {
        let batches: Vec<RecordBatch> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut rows = Vec::new();
        for batch in &batches {
            let texts = batch["text"].as_string::<i32>();
            let vectors = batch["text_embedding"].as_fixed_size_list();
            for i in 0..batch.num_rows() {
                let vector = vectors.value(i);
                rows.push((
                    texts.value(i).to_string(),
                    vector.as_primitive::<Float32Type>().values().to_vec(),
                ));
            }
        }
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows
    }

    #[rstest::rstest]
    #[case::all_present("fixed", vec![Some(5.0), Some(6.0)], &[])]
    #[case::some_missing("fixed", vec![Some(5.0), None], &["b"])]
    #[case::integer_list("int_list", vec![Some(5.0), None], &["b"])]
    #[case::half_precision("half", vec![Some(5.0), None], &["b"])]
    #[case::all_missing("null", vec![None, None], &["a", "b"])]
    #[tokio::test]
    async fn test_add_keeps_provided_embeddings(
        #[case] kind: &str,
        #[case] provided: Vec<Option<f32>>,
        #[case] embedded: &[&str],
        #[values(false, true)] create: bool,
    ) {
        let registry = Arc::new(MemoryRegistry::new());
        let func = Arc::new(RecordingEmbed {
            inner: MockEmbed::new("mock", 4),
            seen: Default::default(),
        });
        registry.register("mock", func.clone()).unwrap();
        let conn = connect("memory://")
            .embedding_registry(registry)
            .execute()
            .await
            .unwrap();

        let fixed = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
            provided.iter().map(|v| v.map(|v| vec![Some(v); 4])),
            4,
        );
        let vectors: ArrayRef = match kind {
            "fixed" => Arc::new(fixed),
            "half" => {
                let half = DataType::new_fixed_size_list(DataType::Float16, 4, true);
                arrow_cast::cast(&fixed, &half).unwrap()
            }
            "int_list" => Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
                provided.iter().map(|v| v.map(|v| vec![Some(v as i64); 4])),
            )),
            _ => arrow_array::new_null_array(&DataType::Null, provided.len()),
        };
        let batch = RecordBatch::try_from_iter_with_nullable([
            (
                "text",
                Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
                false,
            ),
            ("text_embedding", vectors, true),
        ])
        .unwrap();

        let def = EmbeddingDefinition::new("text", "mock", Some("text_embedding"));
        let table = if create {
            conn.create_table("t", batch)
                .add_embedding(def)
                .unwrap()
                .execute()
                .await
                .unwrap()
        } else {
            // The table's vectors aren't nullable, because its text isn't.
            let seed = batch.project(&[0]).unwrap();
            let table = conn
                .create_table("t", seed)
                .add_embedding(def)
                .unwrap()
                .execute()
                .await
                .unwrap();
            table.delete("true").await.unwrap();
            func.seen.lock().unwrap().clear();
            table.add(batch).execute().await.unwrap();
            table
        };

        assert_eq!(*func.seen.lock().unwrap(), embedded);
        let expected: Vec<_> = ["a", "b"]
            .into_iter()
            .zip(&provided)
            .map(|(text, v)| (text.to_string(), vec![v.unwrap_or(COMPUTED); 4]))
            .collect();
        assert_eq!(stored_vectors(&table).await, expected);

        // The column is still an embedding column for later adds.
        let more = record_batch!(("text", Utf8, ["c"])).unwrap();
        table.add(more).execute().await.unwrap();
        assert_eq!(
            stored_vectors(&table).await.last(),
            Some(&("c".to_string(), vec![COMPUTED; 4]))
        );
    }

    #[tokio::test]
    async fn test_add_provided_embeddings_with_wrong_dimension() {
        let registry = Arc::new(MemoryRegistry::new());
        registry
            .register("mock", Arc::new(MockEmbed::new("mock", 4)))
            .unwrap();
        let conn = connect("memory://")
            .embedding_registry(registry)
            .execute()
            .await
            .unwrap();
        let def = EmbeddingDefinition::new("text", "mock", Some("text_embedding"));
        let batch = |vectors: ArrayRef| {
            RecordBatch::try_from_iter_with_nullable([
                (
                    "text",
                    Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
                    false,
                ),
                ("text_embedding", vectors, true),
            ])
            .unwrap()
        };
        let short = vec![Some(vec![Some(5.0); 3]), None];
        let fixed = batch(Arc::new(FixedSizeListArray::from_iter_primitive::<
            Float32Type,
            _,
            _,
        >(short.clone(), 3)));
        let variable = batch(Arc::new(
            ListArray::from_iter_primitive::<Float32Type, _, _>(short),
        ));

        for batch in [&fixed, &variable] {
            let err = conn
                .create_table("bad", batch.clone())
                .add_embedding(def.clone())
                .unwrap()
                .execute()
                .await
                .unwrap_err();
            assert!(err.to_string().contains("text_embedding"), "{err}");
        }

        let table = conn
            .create_table("t", record_batch!(("text", Utf8, ["seed"])).unwrap())
            .add_embedding(def)
            .unwrap()
            .execute()
            .await
            .unwrap();
        table.delete("true").await.unwrap();
        for batch in [fixed, variable] {
            table.add(batch.clone()).execute().await.unwrap_err();
            table
                .add(batch)
                .on_bad_vector_dimensions(BadVectorDimensionHandling::Drop)
                .execute()
                .await
                .unwrap();
        }
        let embedded = ("b".to_string(), vec![1.0; 4]);
        assert_eq!(
            stored_vectors(&table).await,
            [embedded.clone(), embedded.clone()]
        );

        // An overwrite keeps the table's vector type.
        let vectors = vec![Some(vec![Some(5.0); 4]), None];
        let list = ListArray::from_iter_primitive::<Float32Type, _, _>(vectors);
        table
            .add(batch(Arc::new(list)))
            .mode(AddDataMode::Overwrite)
            .execute()
            .await
            .unwrap();
        assert_eq!(
            stored_vectors(&table).await,
            [("a".to_string(), vec![5.0; 4]), embedded]
        );
    }

    /// Regression test for https://github.com/lancedb/lancedb/issues/3136.
    ///
    /// When a column is added via `add_columns` AFTER an embedding column,
    /// the table schema becomes `[..., embedding, extra]`. Subsequent
    /// `table.add()` calls used to fail with a CastError because columns
    /// were matched positionally rather than by name.
    #[tokio::test]
    async fn test_add_with_embeddings_after_add_columns() {
        let registry = Arc::new(MemoryRegistry::new());
        let mock_embedding: Arc<dyn EmbeddingFunction> = Arc::new(MockEmbed::new("mock", 4));
        registry.register("mock", mock_embedding).unwrap();

        let conn = connect("memory://")
            .embedding_registry(registry)
            .execute()
            .await
            .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("text", DataType::Utf8, false),
            Field::new(
                "text_vec",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 4),
                false,
            ),
        ]));

        let embedding_def = EmbeddingDefinition::new("text", "mock", Some("text_vec"));
        let table_def = TableDefinition::new(
            schema.clone(),
            vec![
                ColumnDefinition {
                    kind: ColumnKind::Physical,
                },
                ColumnDefinition {
                    kind: ColumnKind::Embedding(embedding_def),
                },
            ],
        );
        let rich_schema = table_def.into_rich_schema();

        let table = conn
            .create_empty_table("embed_evol_test", rich_schema)
            .execute()
            .await
            .unwrap();

        // Seed a row so add_columns has data to compute against.
        let seed_batch = record_batch!(("text", Utf8, ["hello"])).unwrap();
        table.add(seed_batch).execute().await.unwrap();

        // Add a new physical column AFTER the embedding column.
        table
            .add_columns()
            .transform(NewColumnTransform::SqlExpressions(vec![(
                "score".into(),
                "42.0".into(),
            )]))
            .execute()
            .await
            .unwrap();

        // Now add data including the new column but WITHOUT the embedding.
        // The input batch column order is [text, score]; after computing the
        // embedding it becomes [text, score, text_vec], but the table schema
        // is [text, text_vec, score]. Columns must be matched by name.
        let new_schema = Arc::new(Schema::new(vec![
            Field::new("text", DataType::Utf8, false),
            Field::new("score", DataType::Float64, true),
        ]));
        let new_batch = RecordBatch::try_new(
            new_schema,
            vec![
                Arc::new(arrow_array::StringArray::from(vec!["foo", "bar"])),
                Arc::new(arrow_array::Float64Array::from(vec![1.0, 2.0])),
            ],
        )
        .unwrap();
        table.add(new_batch).execute().await.unwrap();

        assert_eq!(table.count_rows(None).await.unwrap(), 3);

        let results: Vec<RecordBatch> = table
            .query()
            .select(Select::columns(&["text", "text_vec", "score"]))
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        let total_rows: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 3);
        for batch in &results {
            // text_vec must be populated for the newly added rows too.
            assert_eq!(batch.column(1).null_count(), 0);
        }
    }

    /// Like `test_add_with_embeddings_after_add_columns`, but the column
    /// added after the embedding is a nested struct rather than a scalar.
    /// Verifies that name-based column matching also works when the
    /// post-embedding column has a complex Arrow type.
    #[tokio::test]
    async fn test_add_with_embeddings_after_add_nested_columns() {
        let registry = Arc::new(MemoryRegistry::new());
        let mock_embedding: Arc<dyn EmbeddingFunction> = Arc::new(MockEmbed::new("mock", 4));
        registry.register("mock", mock_embedding).unwrap();

        let conn = connect("memory://")
            .embedding_registry(registry)
            .execute()
            .await
            .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("text", DataType::Utf8, false),
            Field::new(
                "text_vec",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 4),
                false,
            ),
        ]));

        let embedding_def = EmbeddingDefinition::new("text", "mock", Some("text_vec"));
        let table_def = TableDefinition::new(
            schema,
            vec![
                ColumnDefinition {
                    kind: ColumnKind::Physical,
                },
                ColumnDefinition {
                    kind: ColumnKind::Embedding(embedding_def),
                },
            ],
        );
        let rich_schema = table_def.into_rich_schema();

        let table = conn
            .create_empty_table("embed_nested_test", rich_schema)
            .execute()
            .await
            .unwrap();

        let seed_batch = record_batch!(("text", Utf8, ["hello"])).unwrap();
        table.add(seed_batch).execute().await.unwrap();

        // Add a STRUCT column after the embedding column.
        let meta_struct = DataType::Struct(
            vec![
                Field::new("source", DataType::Utf8, true),
                Field::new("score", DataType::Float64, true),
            ]
            .into(),
        );
        let nested_schema = Arc::new(Schema::new(vec![Field::new(
            "meta",
            meta_struct.clone(),
            true,
        )]));
        table
            .add_columns()
            .transform(NewColumnTransform::AllNulls(nested_schema))
            .execute()
            .await
            .unwrap();

        // Insert with the nested struct present but the embedding column
        // absent. The computed batch is [text, meta, text_vec], but the
        // table schema is [text, text_vec, meta] — only name-based matching
        // can put `meta` (a struct) in the right slot.
        let source = Arc::new(arrow_array::StringArray::from(vec!["foo", "bar"]));
        let score = Arc::new(arrow_array::Float64Array::from(vec![1.0, 2.0]));
        let meta = Arc::new(arrow_array::StructArray::from(vec![
            (
                Arc::new(Field::new("source", DataType::Utf8, true)),
                source as Arc<dyn arrow_array::Array>,
            ),
            (
                Arc::new(Field::new("score", DataType::Float64, true)),
                score as Arc<dyn arrow_array::Array>,
            ),
        ]));
        let new_schema = Arc::new(Schema::new(vec![
            Field::new("text", DataType::Utf8, false),
            Field::new("meta", meta_struct, true),
        ]));
        let new_batch = RecordBatch::try_new(
            new_schema,
            vec![
                Arc::new(arrow_array::StringArray::from(vec!["foo", "bar"])),
                meta,
            ],
        )
        .unwrap();
        table.add(new_batch).execute().await.unwrap();

        assert_eq!(table.count_rows(None).await.unwrap(), 3);

        let results: Vec<RecordBatch> = table
            .query()
            .select(Select::columns(&["text", "text_vec", "meta"]))
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        let total_rows: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 3);
        for batch in &results {
            assert_eq!(batch.schema().field(2).name(), "meta");
            assert!(matches!(
                batch.schema().field(2).data_type(),
                DataType::Struct(_)
            ));
            // text_vec must be populated for the newly added rows too.
            assert_eq!(batch.column(1).null_count(), 0);
        }
    }

    #[tokio::test]
    async fn test_add_casts_to_table_schema() {
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("text", DataType::Utf8, false),
            Field::new(
                "embedding",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 4),
                false,
            ),
        ]));

        let input_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false), // Upcast integer
            Field::new("text", DataType::LargeUtf8, false), // Re-encode string
            // Cast list of float64 to fixed-size list of float32
            // (This will only work if list size is correct. See next test.
            Field::new(
                "embedding",
                DataType::List(Arc::new(Field::new("item", DataType::Float64, true))),
                false,
            ),
        ]));

        let db = connect("memory://").execute().await.unwrap();
        let table = db
            .create_empty_table("cast_test", table_schema.clone())
            .execute()
            .await
            .unwrap();

        let batch = RecordBatch::try_new(
            input_schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(LargeStringArray::from(vec!["hello", "world"])),
                Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(vec![
                    Some(vec![0.1, 0.2, 0.3, 0.4].into_iter().map(Some)),
                    Some(vec![0.5, 0.6, 0.7, 0.8].into_iter().map(Some)),
                ])),
            ],
        )
        .unwrap();
        table.add(batch).execute().await.unwrap();

        let row_count = table.count_rows(None).await.unwrap();
        assert_eq!(row_count, 2);
    }

    #[rstest::rstest]
    #[case::list(false)]
    #[case::large_list(true)]
    #[tokio::test]
    async fn test_add_preserves_sliced_vector_alignment(
        #[case] large: bool,
        #[values(false, true)] with_null: bool,
        #[values(false, true)] with_embeddings: bool,
    ) {
        let registry = Arc::new(MemoryRegistry::new());
        registry
            .register("mock", Arc::new(MockEmbed::new("mock", 4)))
            .unwrap();
        let db = connect("memory://")
            .embedding_registry(registry)
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new_fixed_size_list(
                "vector",
                Field::new("item", DataType::Float32, true),
                2,
                true,
            ),
            Field::new("text", DataType::Utf8, false),
        ]));
        let create = db.create_empty_table("vectors", schema);
        let create = if with_embeddings {
            create
                .add_embedding(EmbeddingDefinition::new("text", "mock", Some("text_vec")))
                .unwrap()
        } else {
            create
        };
        let table = create.execute().await.unwrap();

        let vectors = [
            Some([10.0, 11.0]),
            Some([20.0, 21.0]),
            (!with_null).then_some([30.0, 31.0]),
            Some([40.0, 41.0]),
            Some([50.0, 51.0]),
        ];
        let values = vectors.into_iter().map(|v| v.map(|v| v.map(Some)));
        let lists: ArrayRef = if large {
            let lists = LargeListArray::from_iter_primitive::<Float32Type, _, _>(values);
            assert_eq!(lists.slice(1, 3).value_offsets()[0], 2);
            Arc::new(lists)
        } else {
            let lists = ListArray::from_iter_primitive::<Float32Type, _, _>(values);
            assert_eq!(lists.slice(1, 3).value_offsets()[0], 2);
            Arc::new(lists)
        };
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])) as ArrayRef,
            ),
            ("vector", lists),
            (
                "text",
                Arc::new(StringArray::from(vec![
                    "one", "two", "three", "four", "five",
                ])) as ArrayRef,
            ),
        ])
        .unwrap();

        // The first append starts at child offset zero. The second starts at offset two.
        table.add(batch.slice(0, 1)).execute().await.unwrap();
        table.add(batch.slice(1, 3)).execute().await.unwrap();

        let batches: Vec<RecordBatch> = table
            .query()
            .select(Select::columns(&["id", "vector"]))
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let batch = arrow_select::concat::concat_batches(&batches[0].schema(), &batches).unwrap();
        let ids = batch.column(0).as_primitive::<Int32Type>();
        let vectors = batch.column(1).as_fixed_size_list();
        let mut rows = (0..batch.num_rows())
            .map(|i| {
                let values = vectors.is_valid(i).then(|| {
                    let vector = vectors.value(i);
                    vector.as_primitive::<Float32Type>().values().to_vec()
                });
                (ids.value(i), values)
            })
            .collect::<Vec<_>>();
        rows.sort_unstable_by_key(|(id, _)| *id);
        assert_eq!(
            rows,
            vec![
                (1, Some(vec![10.0, 11.0])),
                (2, Some(vec![20.0, 21.0])),
                (3, (!with_null).then_some(vec![30.0, 31.0])),
                (4, Some(vec![40.0, 41.0])),
            ]
        );
    }

    #[tokio::test]
    async fn test_add_rejects_bad_vector_dimensions() {
        let table_schema = Arc::new(Schema::new(vec![Field::new(
            "embedding",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 4),
            false,
        )]));

        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "embedding",
            DataType::List(Arc::new(Field::new("item", DataType::Float64, true))),
            false,
        )]));

        let db = connect("memory://").execute().await.unwrap();
        let table = db
            .create_empty_table("cast_test", table_schema.clone())
            .execute()
            .await
            .unwrap();

        let batch = RecordBatch::try_new(
            input_schema,
            vec![Arc::new(
                ListArray::from_iter_primitive::<Float64Type, _, _>(vec![
                    Some(vec![0.1, 0.2, 0.3, 0.4].into_iter().map(Some)),
                    Some(vec![0.5, 0.6, 0.8].into_iter().map(Some)),
                ]),
            )],
        )
        .unwrap();
        let res = table.add(batch).execute().await;

        // TODO: to recover the error, we will need fix upstream in Lance.
        // assert!(
        //     matches!(res, Err(Error::Arrow { source: ArrowError::CastError(_) })),
        //     "Expected schema mismatch error due to wrong vector dimensions, but got: {res:?}"
        // );
        assert!(
            res.is_err(),
            "Expected error due to wrong vector dimensions, but got success"
        );
    }

    #[rstest::rstest]
    #[case::nan(Some(f32::NAN))]
    #[case::null(None)]
    #[tokio::test]
    async fn test_add_rejects_nan_or_null_vectors(#[case] bad_value: Option<f32>) {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "embedding",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 4),
            false,
        )]));

        let db = connect("memory://").execute().await.unwrap();
        let table = db
            .create_empty_table("nan_test", schema.clone())
            .execute()
            .await
            .unwrap();

        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(
                FixedSizeListArray::try_new(
                    Arc::new(Field::new("item", DataType::Float32, true)),
                    4,
                    Arc::new(Float32Array::from(vec![
                        Some(0.1),
                        Some(0.2),
                        bad_value,
                        Some(0.4),
                    ])),
                    None,
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let res = table.add(batch.clone()).execute().await;
        let err = res.unwrap_err();
        assert!(
            err.to_string().contains("NaN or null"),
            "Expected error mentioning NaN or null values, but got: {err:?}"
        );

        #[allow(deprecated)]
        table
            .add(batch)
            .on_nan_vectors(NaNVectorBehavior::Keep)
            .execute()
            .await
            .unwrap();

        let row_count = table.count_rows(None).await.unwrap();
        assert_eq!(row_count, 1);
    }

    #[tokio::test]
    async fn test_add_subschema() {
        let data = record_batch!(("id", Int64, [4, 5]), ("text", Utf8, ["foo", "bar"])).unwrap();
        let db = connect("memory://").execute().await.unwrap();
        let table = db
            .create_table("test", data.clone())
            .execute()
            .await
            .unwrap();

        let new_data = record_batch!(("id", Int64, [6, 7])).unwrap();
        table.add(new_data).execute().await.unwrap();

        assert_eq!(table.count_rows(None).await.unwrap(), 4);
        assert_eq!(
            table
                .count_rows(Some("id IS NOT NULL".to_string()))
                .await
                .unwrap(),
            4
        );
        assert_eq!(
            table
                .count_rows(Some("text IS NOT NULL".to_string()))
                .await
                .unwrap(),
            2
        );

        // We can still cast
        let new_data = record_batch!(("text", LargeUtf8, ["baz", "qux"])).unwrap();
        table.add(new_data).execute().await.unwrap();

        assert_eq!(table.count_rows(None).await.unwrap(), 6);
        assert_eq!(
            table
                .count_rows(Some("id IS NOT NULL".to_string()))
                .await
                .unwrap(),
            4
        );
        assert_eq!(
            table
                .count_rows(Some("text IS NOT NULL".to_string()))
                .await
                .unwrap(),
            4
        );

        // Extra columns mean an error
        let new_data =
            record_batch!(("id", Int64, [8, 9]), ("extra", Utf8, ["extra1", "extra2"])).unwrap();
        let res = table.add(new_data).execute().await;
        assert!(
            res.is_err(),
            "Expected error due to extra column, but got: {res:?}"
        );

        // Insert with a subset of struct sub-fields
        let struct_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "metadata",
                DataType::Struct(
                    vec![
                        Field::new("a", DataType::Int64, true),
                        Field::new("b", DataType::Utf8, true),
                    ]
                    .into(),
                ),
                true,
            ),
        ]));
        let db2 = connect("memory://").execute().await.unwrap();
        let table2 = db2
            .create_empty_table("struct_test", struct_schema)
            .execute()
            .await
            .unwrap();

        // Insert with only the "a" sub-field of the struct
        let sub_struct_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "metadata",
                DataType::Struct(vec![Field::new("a", DataType::Int64, true)].into()),
                true,
            ),
        ]));
        let struct_batch = RecordBatch::try_new(
            sub_struct_schema,
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![1, 2])),
                Arc::new(arrow_array::StructArray::from(vec![(
                    Arc::new(Field::new("a", DataType::Int64, true)),
                    Arc::new(arrow_array::Int64Array::from(vec![10, 20]))
                        as Arc<dyn arrow_array::Array>,
                )])),
            ],
        )
        .unwrap();
        table2.add(struct_batch).execute().await.unwrap();
        assert_eq!(table2.count_rows(None).await.unwrap(), 2);
    }

    /// Regression test: appending `arrow.json` (PyArrow `pa.json_()`) data into a table
    /// whose schema was created with `pa.json_()` (internally stored as `lance.json`, backed
    /// by `LargeBinary`) must succeed without a schema-mismatch error.
    ///
    /// Previously `build_field_exprs` would attempt a `Utf8 → LargeBinary` DataFusion cast,
    /// which produced a field whose Arrow extension metadata still read `arrow.json` instead
    /// of `lance.json`.  Lance-core then rejected the append with
    /// `"json vs large_binary" schema mismatch`.
    ///
    /// PyArrow's `pa.json_()` may be backed by either `Utf8` or `LargeUtf8` depending on the
    /// constructor used, so the test is parameterized over the input backing type.
    #[rstest::rstest]
    #[case::utf8(DataType::Utf8)]
    #[case::large_utf8(DataType::LargeUtf8)]
    #[tokio::test]
    async fn test_add_arrow_json_into_lance_json_table(
        #[case] input_type: DataType,
        #[values(false, true)] table_has_serialized_metadata: bool,
        #[values(false, true)] input_has_serialized_metadata: bool,
    ) {
        use arrow_array::{Array, cast::AsArray};
        use lance_arrow::ARROW_EXT_NAME_KEY;
        use lance_arrow::json::{ARROW_JSON_EXT_NAME, JSON_EXT_NAME};

        // Build a table whose "data" column is lance.json (LargeBinary +
        // ARROW:extension:name = "lance.json").
        let mut lance_json_field = lance_arrow::json::json_field("data", true);
        if table_has_serialized_metadata {
            let mut metadata = lance_json_field.metadata().clone();
            metadata.insert(lance_arrow::ARROW_EXT_META_KEY.to_string(), String::new());
            lance_json_field = lance_json_field.with_metadata(metadata);
        }
        let table_schema = Arc::new(Schema::new(vec![lance_json_field]));

        let db = connect("memory://").execute().await.unwrap();
        let table = db
            .create_empty_table("json_test", table_schema)
            .execute()
            .await
            .unwrap();

        // Sanity-check the stored schema.
        let stored_field = table.schema().await.unwrap();
        let data_field = stored_field.field_with_name("data").unwrap();
        assert_eq!(data_field.data_type(), &DataType::LargeBinary);
        assert_eq!(
            data_field
                .metadata()
                .get(ARROW_EXT_NAME_KEY)
                .map(|s| s.as_str()),
            Some(JSON_EXT_NAME),
        );

        // Build an arrow.json input field (Utf8/LargeUtf8 + arrow.json extension).
        // This is what PyArrow produces for pa.json_() arrays.
        let mut arrow_json_metadata = std::collections::HashMap::from([(
            ARROW_EXT_NAME_KEY.to_string(),
            ARROW_JSON_EXT_NAME.to_string(),
        )]);
        if input_has_serialized_metadata {
            arrow_json_metadata.insert(lance_arrow::ARROW_EXT_META_KEY.to_string(), String::new());
        }
        let arrow_json_field =
            Field::new("data", input_type.clone(), true).with_metadata(arrow_json_metadata);
        let arrow_json_schema = Arc::new(Schema::new(vec![arrow_json_field]));

        let rows: Vec<Option<&str>> = vec![None, Some(r#"{"a": 1}"#), Some(r#"{"b": 2}"#)];
        let string_array: Arc<dyn arrow_array::Array> = match input_type {
            DataType::Utf8 => Arc::new(arrow_array::StringArray::from(rows.clone())),
            DataType::LargeUtf8 => Arc::new(arrow_array::LargeStringArray::from(rows.clone())),
            other => panic!("unsupported arrow.json backing type for this test: {other:?}"),
        };
        let batch = RecordBatch::try_new(arrow_json_schema, vec![string_array]).unwrap();

        // This must not fail with a schema-mismatch error.
        table.add(batch).execute().await.unwrap();

        assert_eq!(table.count_rows(None).await.unwrap(), rows.len());

        // A lance.json column is read back as Utf8 carrying arrow.json extension metadata.
        let results: Vec<RecordBatch> = table
            .query()
            .select(Select::columns(&["data"]))
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert_eq!(results.len(), 1);
        let batch = &results[0];
        assert_eq!(batch.num_rows(), rows.len());

        let json_col = batch.column(0);
        assert_eq!(json_col.data_type(), &DataType::Utf8);
        let json_strs = json_col.as_string::<i32>();

        for (i, expected) in rows.iter().enumerate() {
            match expected {
                None => assert!(json_strs.is_null(i), "row {i} expected null"),
                Some(raw) => {
                    assert!(!json_strs.is_null(i), "row {i} expected non-null");
                    let actual: serde_json::Value = serde_json::from_str(json_strs.value(i))
                        .expect("read-back JSON should be valid");
                    let expected: serde_json::Value =
                        serde_json::from_str(raw).expect("expected JSON should be valid");
                    assert_eq!(actual, expected, "row {i} JSON mismatch");
                }
            }
        }
    }

    /// A batch whose json values are all null infers as `DataType::Null` (this is what
    /// pyarrow produces for a one-row insert with no value). The column's lance.json
    /// identity lives in the field metadata, so dropping it while casting used to make
    /// lance-core reject the batch as a schema mismatch.
    #[tokio::test]
    async fn test_add_all_null_json_column() {
        use arrow_array::{Array, cast::AsArray, new_null_array};

        let table_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            lance_arrow::json::json_field("data", true),
        ]));

        let db = connect("memory://").execute().await.unwrap();
        let table = db
            .create_empty_table("json_nulls", table_schema)
            .execute()
            .await
            .unwrap();

        let null_batch = |ids: Vec<i64>| {
            let len = ids.len();
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("data", DataType::Null, true),
                ])),
                vec![
                    Arc::new(arrow_array::Int64Array::from(ids)),
                    new_null_array(&DataType::Null, len),
                ],
            )
            .unwrap()
        };

        // A single all-null row as the very first write, then again after real JSON has
        // been written - both scenarios from the bug report.
        table.add(null_batch(vec![1])).execute().await.unwrap();

        let arrow_json_field = Field::new("data", DataType::Utf8, true).with_metadata(
            std::collections::HashMap::from([(
                lance_arrow::ARROW_EXT_NAME_KEY.to_string(),
                lance_arrow::json::ARROW_JSON_EXT_NAME.to_string(),
            )]),
        );
        let populated = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                arrow_json_field,
            ])),
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![2])),
                Arc::new(arrow_array::StringArray::from(vec![Some(r#"{"a": 1}"#)])),
            ],
        )
        .unwrap();
        table.add(populated).execute().await.unwrap();
        table.add(null_batch(vec![3])).execute().await.unwrap();

        assert_eq!(table.count_rows(None).await.unwrap(), 3);

        let results: Vec<RecordBatch> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let batch = arrow_select::concat::concat_batches(&results[0].schema(), &results).unwrap();
        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_primitive::<arrow::datatypes::Int64Type>();
        let json_strs = batch.column_by_name("data").unwrap().as_string::<i32>();
        for row in 0..batch.num_rows() {
            match ids.value(row) {
                2 => assert_eq!(json_strs.value(row), r#"{"a":1}"#),
                _ => assert!(json_strs.is_null(row), "row {row} expected null"),
            }
        }
    }

    /// A list item may omit a nullable sibling of a non-nullable JSON child, even when the
    /// input infers the supplied JSON child as nullable (as pyarrow does for `pa.json_()`).
    #[tokio::test]
    async fn test_add_list_struct_required_json_child_with_omitted_sibling() {
        use arrow_array::{Array, ListArray, StringArray, StructArray};
        use arrow_schema::Fields;

        let item = Fields::from(vec![
            lance_arrow::json::json_field("doc", false),
            Field::new("name", DataType::Utf8, true),
        ]);
        let table_schema = Arc::new(Schema::new(vec![Field::new(
            "items",
            DataType::List(Arc::new(Field::new_list_field(
                DataType::Struct(item),
                true,
            ))),
            true,
        )]));
        let db = connect("memory://").execute().await.unwrap();
        let table = db
            .create_empty_table("required_json_child", table_schema)
            .execute()
            .await
            .unwrap();

        let doc = Field::new("doc", DataType::Utf8, true).with_metadata(
            std::collections::HashMap::from([(
                lance_arrow::ARROW_EXT_NAME_KEY.to_string(),
                lance_arrow::json::ARROW_JSON_EXT_NAME.to_string(),
            )]),
        );
        let batch_with = |value: Option<&str>| {
            let values = StructArray::from(vec![(
                Arc::new(doc.clone()),
                Arc::new(StringArray::from(vec![value])) as Arc<dyn Array>,
            )]);
            let list = ListArray::try_new(
                Arc::new(Field::new_list_field(values.data_type().clone(), true)),
                OffsetBuffer::from_lengths([1]),
                Arc::new(values),
                None,
            )
            .unwrap();
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new(
                    "items",
                    list.data_type().clone(),
                    true,
                )])),
                vec![Arc::new(list)],
            )
            .unwrap()
        };

        table
            .add(batch_with(Some(r#"{"a": 1}"#)))
            .execute()
            .await
            .unwrap();
        // A null in the required child is still rejected, and nothing is written.
        assert!(table.add(batch_with(None)).execute().await.is_err());
        assert_eq!(table.count_rows(None).await.unwrap(), 1);

        let results: Vec<RecordBatch> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let items = results[0].column(0).as_list::<i32>().values().as_struct();
        let docs = items.column_by_name("doc").unwrap().as_string::<i32>();
        let actual: serde_json::Value = serde_json::from_str(docs.value(0)).unwrap();
        assert_eq!(actual, serde_json::json!({"a": 1}));
        assert!(items.column_by_name("name").unwrap().is_null(0));
    }

    /// JSON text with no arrow.json label - what pyarrow infers for a column of `str` - is
    /// encoded as JSONB rather than stored verbatim, at the top level and inside a struct.
    #[tokio::test]
    async fn test_add_unlabelled_json_strings() {
        use arrow_array::{Array, cast::AsArray};
        use arrow_schema::Fields;

        let table_schema = Arc::new(Schema::new(vec![
            lance_arrow::json::json_field("data", true),
            Field::new(
                "info",
                DataType::Struct(vec![lance_arrow::json::json_field("value", true)].into()),
                true,
            ),
        ]));

        let db = connect("memory://").execute().await.unwrap();
        let table = db
            .create_empty_table("json_strings", table_schema)
            .execute()
            .await
            .unwrap();

        let nested_children: Fields = vec![Field::new("value", DataType::Utf8, true)].into();
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("data", DataType::Utf8, true),
            Field::new("info", DataType::Struct(nested_children.clone()), true),
        ]));
        let batch = RecordBatch::try_new(
            input_schema,
            vec![
                Arc::new(arrow_array::StringArray::from(vec![
                    Some(r#"{"a": 1}"#),
                    None,
                ])),
                Arc::new(arrow_array::StructArray::new(
                    nested_children,
                    vec![Arc::new(arrow_array::StringArray::from(vec![
                        Some(r#"{"b": 2}"#),
                        None,
                    ]))],
                    None,
                )),
            ],
        )
        .unwrap();
        table.add(batch).execute().await.unwrap();

        let results: Vec<RecordBatch> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let batch = arrow_select::concat::concat_batches(&results[0].schema(), &results).unwrap();
        assert_eq!(batch.num_rows(), 2);

        let data = batch.column_by_name("data").unwrap().as_string::<i32>();
        assert_eq!(data.value(0), r#"{"a":1}"#);
        assert!(data.is_null(1));

        let nested = batch
            .column_by_name("info")
            .unwrap()
            .as_struct()
            .column_by_name("value")
            .unwrap()
            .as_string::<i32>();
        assert_eq!(nested.value(0), r#"{"b":2}"#);
        assert!(nested.is_null(1));
    }

    /// A null struct row survives a cast of one of its children, even when that child is
    /// non-nullable. Lance checks a non-nullable child for nulls without applying the
    /// parent's validity, so rebuilding the struct must leave the children untouched.
    #[tokio::test]
    async fn test_add_null_struct_with_non_nullable_child() {
        use arrow_array::{Array, cast::AsArray};
        use arrow_schema::Fields;

        let table_schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Struct(vec![Field::new("x", DataType::Int64, false)].into()),
            true,
        )]));

        let db = connect("memory://").execute().await.unwrap();
        let table = db
            .create_empty_table("null_struct", table_schema)
            .execute()
            .await
            .unwrap();

        // Int32 rather than the table's Int64, so the struct goes through reconstruction.
        let input_children: Fields = vec![Field::new("x", DataType::Int32, false)].into();
        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Struct(input_children.clone()),
            true,
        )]));
        let batch = RecordBatch::try_new(
            input_schema,
            vec![Arc::new(arrow_array::StructArray::new(
                input_children,
                vec![Arc::new(arrow_array::Int32Array::from(vec![0, 6]))],
                Some(arrow::buffer::NullBuffer::from(vec![false, true])),
            ))],
        )
        .unwrap();
        table.add(batch).execute().await.unwrap();

        let results: Vec<RecordBatch> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let batch = arrow_select::concat::concat_batches(&results[0].schema(), &results).unwrap();
        let s = batch.column_by_name("s").unwrap().as_struct();
        assert!(s.is_null(0));
        assert_eq!(
            s.column_by_name("x")
                .unwrap()
                .as_primitive::<arrow::datatypes::Int64Type>()
                .value(1),
            6
        );
    }

    #[tokio::test]
    async fn test_add_bad_vector_values_and_dimensions() {
        use arrow_array::{Float32Array, Int32Array, ListArray};
        use arrow_buffer::OffsetBuffer;

        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("vec", DataType::FixedSizeList(item.clone(), 2), true),
        ]));

        let list_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("vec", DataType::List(item), true),
        ]));
        let make_batch = |ids: Vec<i32>, rows: Vec<Vec<Option<f32>>>| {
            let mut offsets = vec![0i32];
            let mut vals = Vec::new();
            for r in rows {
                vals.extend(r);
                offsets.push(vals.len() as i32);
            }
            let list = ListArray::try_new(
                Arc::new(Field::new("item", DataType::Float32, true)),
                OffsetBuffer::new(offsets.into()),
                Arc::new(Float32Array::from(vals)),
                None,
            )
            .unwrap();
            RecordBatch::try_new(
                list_schema.clone(),
                vec![Arc::new(Int32Array::from(ids)), Arc::new(list)],
            )
            .unwrap()
        };

        let db = connect("memory://").execute().await.unwrap();
        let table = db
            .create_empty_table("bad_vecs", table_schema)
            .execute()
            .await
            .unwrap();

        // Batch with:
        // id=1: [1.0, 2.0] (valid)
        // id=2: [3.0] (bad dimension)
        // id=3: [f32::NAN, 4.0] (bad value)
        // id=4: [5.0, None] (bad value: null element)
        let batch = make_batch(
            vec![1, 2, 3, 4],
            vec![
                vec![Some(1.0), Some(2.0)],
                vec![Some(3.0)],
                vec![Some(f32::NAN), Some(4.0)],
                vec![Some(5.0), None],
            ],
        );

        // Default rejects
        assert!(table.add(batch.clone()).execute().await.is_err());

        // Drop bad dimensions and fill bad values with 0.0 -> 3 rows kept (ids 1, 3, 4)
        table
            .add(batch.clone())
            .on_bad_vector_dimensions(BadVectorDimensionHandling::Drop)
            .on_bad_vector_values(BadVectorValueHandling::Fill(0.0))
            .execute()
            .await
            .unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 3);

        let rows: Vec<RecordBatch> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let out = arrow_select::concat::concat_batches(&rows[0].schema(), &rows).unwrap();
        let ids = out.column(0).as_primitive::<arrow::datatypes::Int32Type>();
        assert_eq!(ids.values(), &[1, 3, 4]);
        let vecs = out.column(1).as_fixed_size_list();
        let floats = vecs
            .values()
            .as_primitive::<arrow::datatypes::Float32Type>();
        assert_eq!(floats.values(), &[1.0, 2.0, 0.0, 4.0, 5.0, 0.0]);

        // Null bad dimensions + Null bad values on a fresh table keeps id=1 valid and nulls ids 2,3,4
        let null_table = db
            .create_empty_table("bad_vecs_null", list_schema_to_table(2, true))
            .execute()
            .await
            .unwrap();
        null_table
            .add(batch.clone())
            .on_bad_vector_dimensions(BadVectorDimensionHandling::Null)
            .on_bad_vector_values(BadVectorValueHandling::Null)
            .execute()
            .await
            .unwrap();
        assert_eq!(null_table.count_rows(None).await.unwrap(), 4);
        let rows: Vec<RecordBatch> = null_table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let out = arrow_select::concat::concat_batches(&rows[0].schema(), &rows).unwrap();
        let vecs = out.column(1).as_fixed_size_list();
        assert!(vecs.is_valid(0));
        assert!(vecs.is_null(1));
        assert!(vecs.is_null(2));
        assert!(vecs.is_null(3));

        // Fill(-1.0) on dimensions + Drop on values keeps id=1 ([1,2]) and id=2 ([-1,-1])
        let fill_drop_table = db
            .create_empty_table("bad_vecs_fill_drop", list_schema_to_table(2, true))
            .execute()
            .await
            .unwrap();
        fill_drop_table
            .add(batch)
            .on_bad_vector_dimensions(BadVectorDimensionHandling::Fill(-1.0))
            .on_bad_vector_values(BadVectorValueHandling::Drop)
            .execute()
            .await
            .unwrap();
        assert_eq!(fill_drop_table.count_rows(None).await.unwrap(), 2);
        let rows: Vec<RecordBatch> = fill_drop_table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let out = arrow_select::concat::concat_batches(&rows[0].schema(), &rows).unwrap();
        let ids = out.column(0).as_primitive::<arrow::datatypes::Int32Type>();
        assert_eq!(ids.values(), &[1, 2]);
        let vecs = out.column(1).as_fixed_size_list();
        let floats = vecs
            .values()
            .as_primitive::<arrow::datatypes::Float32Type>();
        assert_eq!(floats.values(), &[1.0, 2.0, -1.0, -1.0]);
    }

    fn list_schema_to_table(dim: i32, nullable: bool) -> Arc<Schema> {
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("vec", DataType::FixedSizeList(item, dim), nullable),
        ]))
    }

    #[tokio::test]
    async fn test_dimension_reshape_checks_extension_metadata_and_survives_embeddings() {
        use arrow_array::{Float32Array, ListArray};
        use arrow_buffer::OffsetBuffer;
        use std::collections::HashMap;

        let db = connect("memory://").execute().await.unwrap();
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let ext =
            |name: &str| HashMap::from([("ARROW:extension:name".to_string(), name.to_string())]);
        let target = Arc::new(Schema::new(vec![
            Field::new("vector", DataType::FixedSizeList(item.clone(), 2), true)
                .with_metadata(ext("example.destination")),
        ]));
        let array = ListArray::try_new(
            item.clone(),
            OffsetBuffer::new(vec![0_i32, 2].into()),
            Arc::new(Float32Array::from(vec![1.0, 2.0])),
            None,
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("vector", DataType::List(item.clone()), true)
                    .with_metadata(ext("example.source")),
            ])),
            vec![Arc::new(array)],
        )
        .unwrap();

        for (i, policy) in [
            BadVectorDimensionHandling::Error,
            BadVectorDimensionHandling::Drop,
            BadVectorDimensionHandling::Null,
            BadVectorDimensionHandling::Fill(0.0),
        ]
        .into_iter()
        .enumerate()
        {
            let table = db
                .create_empty_table(format!("ext_{i}"), target.clone())
                .execute()
                .await
                .unwrap();
            let err = table
                .add(batch.clone())
                .on_bad_vector_dimensions(policy)
                .execute()
                .await
                .unwrap_err();
            assert!(
                matches!(err, Error::InvalidInput { .. }),
                "{policy:?}: {err}"
            );
        }

        // Physical vector List column on a table that also has an embedding column
        let registry = Arc::new(MemoryRegistry::default());
        registry
            .register("mock_dim", Arc::new(MockEmbed::new("mock_dim", 1)))
            .unwrap();
        let embed_db = connect("memory://")
            .embedding_registry(registry)
            .execute()
            .await
            .unwrap();
        let embed_table_schema = Arc::new(Schema::new(vec![
            Field::new("vector", DataType::FixedSizeList(item.clone(), 2), true),
            Field::new("text", DataType::Utf8, false),
        ]));
        let short_lists = ListArray::try_new(
            item.clone(),
            OffsetBuffer::new(vec![0_i32, 1].into()),
            Arc::new(Float32Array::from(vec![1.0])),
            None,
        )
        .unwrap();
        let embed_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("vector", DataType::List(item), true),
                Field::new("text", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(short_lists),
                Arc::new(arrow_array::StringArray::from(vec!["hello"])),
            ],
        )
        .unwrap();

        for (i, (policy, expected_rows, expected_nulls)) in [
            (BadVectorDimensionHandling::Drop, 0_usize, 0_usize),
            (BadVectorDimensionHandling::Null, 1, 1),
            (BadVectorDimensionHandling::Fill(0.0), 1, 0),
        ]
        .into_iter()
        .enumerate()
        {
            let tbl = embed_db
                .create_empty_table(format!("embed_dim_{i}"), embed_table_schema.clone())
                .add_embedding(EmbeddingDefinition::new(
                    "text",
                    "mock_dim",
                    Some("text_vec"),
                ))
                .unwrap()
                .execute()
                .await
                .unwrap();
            tbl.add(embed_batch.clone())
                .on_bad_vector_dimensions(policy)
                .execute()
                .await
                .unwrap();
            assert_eq!(tbl.count_rows(None).await.unwrap(), expected_rows);
            let out: Vec<RecordBatch> = tbl
                .query()
                .execute()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let nulls: usize = out
                .iter()
                .map(|b| b.column_by_name("vector").unwrap().null_count())
                .sum();
            assert_eq!(nulls, expected_nulls, "{policy:?}");
        }
    }

    #[tokio::test]
    async fn test_on_bad_vector_values_null_uses_table_schema_nullability() {
        let db = connect("memory://").execute().await.unwrap();
        let item = Arc::new(Field::new("item", DataType::Float32, true));

        // 1. Table column is nullable, input batch declares non-nullable FixedSizeList:
        //    replacing a NaN vector with null must succeed.
        let nullable_table_schema = Arc::new(Schema::new(vec![Field::new(
            "vec",
            DataType::FixedSizeList(item.clone(), 2),
            true,
        )]));
        let nullable_table = db
            .create_empty_table("nullable_vec", nullable_table_schema)
            .execute()
            .await
            .unwrap();

        let bad_fsl = FixedSizeListArray::try_new(
            item.clone(),
            2,
            Arc::new(Float32Array::from(vec![1.0, f32::NAN, 2.0, 3.0])),
            None,
        )
        .unwrap();
        let non_nullable_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "vec",
                DataType::FixedSizeList(item.clone(), 2),
                false,
            )])),
            vec![Arc::new(bad_fsl.clone())],
        )
        .unwrap();

        nullable_table
            .add(non_nullable_batch)
            .on_bad_vector_values(BadVectorValueHandling::Null)
            .execute()
            .await
            .expect("nullable table column should accept Null replacement from non-nullable batch");
        assert_eq!(nullable_table.count_rows(None).await.unwrap(), 2);
        let out: Vec<RecordBatch> = nullable_table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let nulls: usize = out
            .iter()
            .map(|b| b.column_by_name("vec").unwrap().null_count())
            .sum();
        assert_eq!(nulls, 1);

        // 2. Table column is non-nullable, input batch declares nullable FixedSizeList:
        //    replacing a NaN vector with null must fail during preprocessing.
        let non_nullable_table_schema = Arc::new(Schema::new(vec![Field::new(
            "vec",
            DataType::FixedSizeList(item.clone(), 2),
            false,
        )]));
        let non_nullable_table = db
            .create_empty_table("non_nullable_vec", non_nullable_table_schema)
            .execute()
            .await
            .unwrap();
        let nullable_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "vec",
                DataType::FixedSizeList(item.clone(), 2),
                true,
            )])),
            vec![Arc::new(bad_fsl)],
        )
        .unwrap();

        let err = non_nullable_table
            .add(nullable_batch)
            .on_bad_vector_values(BadVectorValueHandling::Null)
            .execute()
            .await
            .expect_err("non-nullable table column must reject Null replacement even if input batch is nullable");
        assert!(
            err.to_string().contains("non-nullable"),
            "expected non-nullable error, got: {err}"
        );

        // 3. Clean nullable batch (no bad values, no nulls) still appends to a non-nullable table column.
        let clean_fsl = FixedSizeListArray::try_new(
            item.clone(),
            2,
            Arc::new(Float32Array::from(vec![4.0, 5.0])),
            None,
        )
        .unwrap();
        let clean_nullable_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "vec",
                DataType::FixedSizeList(item, 2),
                true,
            )])),
            vec![Arc::new(clean_fsl)],
        )
        .unwrap();
        non_nullable_table
            .add(clean_nullable_batch)
            .on_bad_vector_values(BadVectorValueHandling::Null)
            .execute()
            .await
            .expect("clean nullable batch should append to non-nullable table column");
        assert_eq!(non_nullable_table.count_rows(None).await.unwrap(), 1);
    }
}
