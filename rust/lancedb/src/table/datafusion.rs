// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! This module contains adapters to allow LanceDB tables to be used as DataFusion table providers.

pub mod bad_vector_dimensions;
pub mod bad_vector_values;
pub mod reject_nan {
    pub use super::bad_vector_values::reject_nan_vectors;
}
pub mod blob_coerce;
pub mod blob_materialize;
pub mod blob_nulls;
pub mod cast;
pub mod insert;
pub mod scannable_exec;
pub mod udtf;

use std::{collections::HashMap, sync::Arc};

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::Schema as ArrowSchema;
use async_trait::async_trait;
use datafusion_catalog::{Session, TableProvider};
use datafusion_common::{DataFusionError, Result as DataFusionResult, Statistics};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_expr::{Expr, TableProviderFilterPushDown, TableType, dml::InsertOp};
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, execution_plan::CardinalityEffect,
    stream::RecordBatchStreamAdapter,
};
use futures::{TryFutureExt, TryStreamExt};
use lance::dataset::{WriteMode, WriteParams};
use lance_core::{
    ROW_ADDR, ROW_ADDR_FIELD, ROW_CREATED_AT_VERSION, ROW_CREATED_AT_VERSION_FIELD, ROW_ID,
    ROW_ID_FIELD, ROW_LAST_UPDATED_AT_VERSION, ROW_LAST_UPDATED_AT_VERSION_FIELD,
    datatypes::{Projection, Schema as LanceSchema},
};
use lance_file::version::ConcreteFileVersion;

use super::{AnyQuery, BaseTable, NativeTableExt};
use crate::{
    Error, Result,
    query::{QueryExecutionOptions, QueryFilter, QueryRequest, Select},
};
use arrow_schema::{DataType, Field};
use lance_index::scalar::{FullTextSearchQuery, inverted::SCORE_COL};

/// An execution plan that erases Arrow schema-level metadata from its input's batches.
///
/// DataFusion attempts to maintain batch metadata. This is needless and it triggers bugs in
/// DF, so [`BaseTableAdapter::scan`] wraps every scan it produces in one of these.
///
/// ```
/// use std::sync::Arc;
///
/// use datafusion_physical_plan::ExecutionPlan;
/// use lancedb::table::datafusion::MetadataEraserExec;
///
/// # fn erase_metadata(scan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
/// Arc::new(MetadataEraserExec::new(scan))
/// # }
/// ```
#[derive(Debug)]
pub struct MetadataEraserExec {
    input: Arc<dyn ExecutionPlan>,
    schema: Arc<ArrowSchema>,
    properties: Arc<PlanProperties>,
}

impl MetadataEraserExec {
    fn compute_properties_from_input(
        input: &Arc<dyn ExecutionPlan>,
        schema: &Arc<ArrowSchema>,
    ) -> Arc<PlanProperties> {
        let input_properties = input.properties();
        let eq_properties = input_properties
            .eq_properties
            .clone()
            .with_new_schema(schema.clone())
            .unwrap();
        Arc::new(
            input_properties
                .as_ref()
                .clone()
                .with_eq_properties(eq_properties),
        )
    }

    /// Wrap `input` in an operator that strips schema-level metadata from its batches.
    pub fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        let schema = Arc::new(
            input
                .schema()
                .as_ref()
                .clone()
                .with_metadata(HashMap::new()),
        );
        Self {
            properties: Self::compute_properties_from_input(&input, &schema),
            input,
            schema,
        }
    }
}

impl DisplayAs for MetadataEraserExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "MetadataEraserExec")
    }
}

impl ExecutionPlan for MetadataEraserExec {
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion_physical_expr::PhysicalExpr>,
        ) -> datafusion_common::Result<
            datafusion_common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion_common::Result<datafusion_common::tree_node::TreeNodeRecursion> {
        Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
    }
    fn name(&self) -> &str {
        "MetadataEraserExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true; self.children().len()]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false; self.children().len()]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        assert_eq!(children.len(), 1);
        Ok(Arc::new(Self::new(children[0].clone())))
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let stream = self.input.execute(partition, context)?;
        let schema = self.schema.clone();
        let stream = stream.map_ok(move |batch| {
            RecordBatch::try_new_with_options(
                schema.clone(),
                batch.columns().to_vec(),
                &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
            )
            .unwrap()
        });
        Ok(
            Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream))
                as SendableRecordBatchStream,
        )
    }

    fn child_stats_requests(
        &self,
        partition: Option<usize>,
    ) -> Vec<datafusion_physical_plan::statistics::ChildStats> {
        vec![datafusion_physical_plan::statistics::ChildStats::At(
            partition,
        )]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &datafusion_physical_plan::statistics::StatisticsArgs,
    ) -> DataFusionResult<Arc<Statistics>> {
        Ok(input_stats[0].clone())
    }

    fn supports_limit_pushdown(&self) -> bool {
        true
    }
}

/// The blob schema exposed by a [`BaseTableAdapter`].
///
/// DataFusion uses one provider schema for both scans and INSERT coercion.
/// Blob descriptors and blob write inputs have different types, so applications
/// that need both can register separate read and write adapters for one table.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum BlobSchema {
    /// Expose Blob v2 descriptors (`kind`, `position`, `size`, `blob_id`, `blob_uri`)
    /// and legacy v1 descriptors (`position`, `size`). Scans support all blob fields;
    /// SQL INSERT SELECT materializes descriptors from a single native-table
    /// snapshot; remote and Realtime/MemWAL sources are not supported.
    #[default]
    Read,
    /// Expose Blob v2 write inputs (`data`, `uri`, `position`, `size`) and legacy
    /// v1 `LargeBinary` inputs for SQL INSERT. Scans must match the projected
    /// provider schema exactly; use [`Self::Read`] to scan blob descriptors or
    /// scalar siblings whose projected parent contains a blob.
    Write,
}

/// A DataFusion provider for a LanceDB table.
///
/// Defaults to [`BlobSchema::Read`], matching the descriptor schema produced by
/// scans without fetching blob bytes. Use [`Self::with_blob_schema`] to enable
/// SQL INSERT with logical blob inputs. In read mode, INSERT SELECT can copy
/// Blob v2 descriptors from a single native-table snapshot into target-owned
/// payloads, including projections, filters, sorting, and limits. JOIN, UNION,
/// aggregation, and computed descriptors fail during planning because their
/// source row addresses cannot be established safely. Legacy v1 blobs expose
/// descriptors in read mode and `LargeBinary` inputs in write mode; write-mode
/// descriptor scans fail with a schema mismatch. Tables without blob columns
/// behave the same in both modes.
/// Descriptor copying requires a native source table; remote and Realtime/MemWAL
/// sources are not supported by this materialization path.
///
/// With read adapters registered as `source` and `target`, copying blobs needs
/// no payload UDF or explicit system columns:
///
/// ```sql
/// INSERT INTO target SELECT * FROM source WHERE id > 10;
/// ```
///
/// The target owns the copied payloads independently of subsequent source
/// compaction or deletion. External URI references retain their external
/// storage semantics and remain subject to the target's registered external
/// bases; copying a descriptor does not authorize a new external location.
///
/// Materialization allocates payload bytes for each input batch outside the
/// DataFusion memory pool. For large blobs, configure a conservative
/// `SessionConfig::with_batch_size`; the pool limit alone does not bound these
/// allocations, and a single blob can still exceed that limit.
#[derive(Debug)]
pub struct BaseTableAdapter {
    table: Arc<dyn BaseTable>,
    supports_row_versions: bool,
    // Only the read schema includes opted-in system/FTS columns.
    schema: Arc<ArrowSchema>,
    write_schema: Arc<ArrowSchema>,
    blob_schema: BlobSchema,
    fts_query: Option<FullTextSearchQuery>,
    use_rte: Option<bool>,
    use_scalar_index: Option<bool>,
    scan_memory_options: QueryExecutionOptions,
}

impl BaseTableAdapter {
    /// Create an adapter whose schema matches default scans, including blob descriptors.
    ///
    /// Deriving the descriptor schema does not execute a query or read blob payloads.
    pub async fn try_new(table: Arc<dyn BaseTable>) -> Result<Self> {
        let (write_schema, supports_row_versions) = match table.as_native() {
            Some(native) => {
                let dataset = native.dataset.get().await?;
                (
                    Arc::new(ArrowSchema::from(dataset.schema())),
                    supports_row_version_columns(&dataset),
                )
            }
            None => (table.schema().await?, false),
        };
        let schema = Projection::full(Arc::new(LanceSchema::try_from(write_schema.as_ref())?))
            .to_arrow_schema();
        let schema = blob_nulls::read_schema(&schema).with_metadata(HashMap::default());
        let write_schema = Arc::new(
            write_schema
                .as_ref()
                .clone()
                .with_metadata(HashMap::default()),
        );

        Ok(Self {
            table,
            supports_row_versions,
            schema: Arc::new(schema),
            write_schema,
            blob_schema: BlobSchema::Read,
            fts_query: None,
            use_rte: None,
            use_scalar_index: None,
            scan_memory_options: QueryExecutionOptions::default(),
        })
    }

    /// Choose the schema used by DataFusion for blob columns.
    ///
    /// [`BlobSchema::Write`] enables INSERT with blob write structs, NULLs, and
    /// omitted nullable blobs. Scans requiring blobs fail with
    /// "Blob v2 scans require BlobSchema::Read" before execution. Legacy v1 blobs
    /// expose `LargeBinary` write inputs, so their descriptor scans fail with a
    /// schema mismatch. Write-mode scans are accepted only when the actual schema
    /// exactly matches the projected provider schema, including metadata and
    /// nullability. No blob payloads are fetched to emulate reads.
    ///
    /// Scalar projections that exclude blob fields, `COUNT(*)`, and scalar filters
    /// remain supported. DataFusion projects whole top-level fields, so selecting
    /// `extra.note` also requests its parent `extra`. If that struct contains a blob,
    /// even this scalar projection requires [`BlobSchema::Read`], as do computed
    /// scalar and window queries that project the same parent.
    ///
    /// Register a separate read adapter for blob descriptor queries and scalar
    /// queries rejected in write mode. A self-insert whose SELECT accesses blobs
    /// also fails before writing any rows.
    /// Other adapter builders preserve the selected mode. Generated row metadata
    /// and `_score` are exposed only in read mode.
    ///
    /// ```
    /// use lancedb::table::datafusion::{BaseTableAdapter, BlobSchema};
    ///
    /// # async fn adapter(table: &lancedb::Table) -> lancedb::Result<BaseTableAdapter> {
    /// Ok(BaseTableAdapter::try_new(table.base_table().clone())
    ///     .await?
    ///     .with_blob_schema(BlobSchema::Write))
    /// # }
    /// ```
    pub fn with_blob_schema(mut self, blob_schema: BlobSchema) -> Self {
        self.blob_schema = blob_schema;
        self
    }

    /// Expose the requested Lance system columns to DataFusion.
    ///
    /// Supports [`ROW_ID`], [`ROW_ADDR`], [`ROW_CREATED_AT_VERSION`], and
    /// [`ROW_LAST_UPDATED_AT_VERSION`], all nullable `UInt64` fields. Row versions
    /// require an Embedded table with stable row IDs, Lance V2 storage, and a
    /// base-table scan. Construct a new adapter after changing the table's
    /// stable row IDs or storage format.
    /// Columns are appended in request order, skipping duplicates. Other names
    /// return [`Error::InvalidInput`].
    ///
    /// System columns are hidden by default so existing `SELECT *` queries keep
    /// their data-only schema. After opting in, `SELECT *` includes these columns
    /// in [`BlobSchema::Read`] mode. The write schema remains data-only for INSERT.
    ///
    /// Embedded SDK queries that request either row version column by name in
    /// the projection column list return an invalid-input error on Lance V1.
    /// For V1 snapshots, omit the two version columns and continue using
    /// ordinary data and identity columns. Use a stable-ID Lance V2 snapshot
    /// when the application needs row versions.
    ///
    /// On tables migrated to stable row IDs, a Lance writer without
    /// [the partial merge fix](https://github.com/lance-format/lance/pull/12729)
    /// can stamp unchanged rows as updated. Use a writer containing the fix for
    /// change tracking on migrated tables. This adapter reads the recorded
    /// values, including stamps from older writers.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use arrow_schema::{DataType, Field, Schema};
    /// use lance_core::{ROW_CREATED_AT_VERSION, ROW_ID, ROW_LAST_UPDATED_AT_VERSION};
    /// use lancedb::connect;
    /// use lancedb::table::datafusion::BaseTableAdapter;
    ///
    /// # #[tokio::main]
    /// # async fn main() -> lancedb::Result<()> {
    /// let db = connect("memory://").execute().await?;
    /// let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    /// let table = db
    ///     .create_empty_table("events", schema)
    ///     .storage_option("new_table_enable_stable_row_ids", "true")
    ///     .storage_option("new_table_data_storage_version", "2.0")
    ///     .execute()
    ///     .await?;
    ///
    /// let _adapter = BaseTableAdapter::try_new(table.base_table().clone())
    ///     .await?
    ///     .with_system_columns(&[ROW_ID, ROW_CREATED_AT_VERSION, ROW_LAST_UPDATED_AT_VERSION])?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_system_columns(mut self, columns: &[impl AsRef<str>]) -> Result<Self> {
        let mut fields = self.schema.fields().to_vec();
        for column in columns {
            let column = column.as_ref();
            if is_row_version_column(column) && !self.supports_row_versions {
                return Err(Error::InvalidInput {
                    message: format!(
                        "{column} requires an Embedded table with stable row IDs and Lance V2 storage"
                    ),
                });
            }
            let field = match column {
                ROW_ID => &*ROW_ID_FIELD,
                ROW_ADDR => &*ROW_ADDR_FIELD,
                ROW_CREATED_AT_VERSION => &*ROW_CREATED_AT_VERSION_FIELD,
                ROW_LAST_UPDATED_AT_VERSION => &*ROW_LAST_UPDATED_AT_VERSION_FIELD,
                _ => {
                    return Err(Error::InvalidInput {
                        message: format!("Unsupported system column: {column}"),
                    });
                }
            };
            if !fields.iter().any(|field| field.name() == column) {
                fields.push(Arc::new(field.clone()));
            }
        }
        self.schema = Arc::new(ArrowSchema::new(fields));
        Ok(self)
    }

    /// Set the RTE read routing of every scan; see [`QueryRequest::use_rte`].
    pub fn with_use_rte(mut self, use_rte: Option<bool>) -> Self {
        self.use_rte = use_rte;
        self
    }

    pub fn with_use_scalar_index(mut self, use_scalar_index: Option<bool>) -> Self {
        self.use_scalar_index = use_scalar_index;
        self
    }

    pub fn with_scan_memory_options(mut self, options: &QueryExecutionOptions) -> Self {
        self.scan_memory_options
            .copy_scan_memory_bounds_from(options);
        self
    }

    /// Create a new adapter with an FTS query applied.
    ///
    /// The generated `_score` column is exposed only in [`BlobSchema::Read`] mode.
    pub fn with_fts_query(&self, fts_query: FullTextSearchQuery) -> Self {
        // Add _score column to the schema
        let score_field = Field::new(SCORE_COL, DataType::Float32, true);
        let mut fields = self.schema.fields().to_vec();
        fields.push(Arc::new(score_field));
        let schema = Arc::new(ArrowSchema::new(fields));

        Self {
            table: self.table.clone(),
            supports_row_versions: self.supports_row_versions,
            schema,
            write_schema: self.write_schema.clone(),
            blob_schema: self.blob_schema,
            fts_query: Some(fts_query),
            use_rte: self.use_rte,
            use_scalar_index: self.use_scalar_index,
            scan_memory_options: self.scan_memory_options.clone(),
        }
    }
}

pub fn blob_scan_error() -> DataFusionError {
    DataFusionError::Plan(
        "Blob v2 scans require BlobSchema::Read; use a separate read adapter for blob fields"
            .into(),
    )
}

pub(super) fn is_row_version_column(name: &str) -> bool {
    matches!(name, ROW_CREATED_AT_VERSION | ROW_LAST_UPDATED_AT_VERSION)
}

pub(super) fn supports_row_version_columns(dataset: &lance::Dataset) -> bool {
    let manifest = dataset.manifest();
    // Legacy indexed reads and search can use a take that drops lineage.
    manifest.uses_stable_row_ids()
        && manifest.data_storage_format.lance_file_format() != ConcreteFileVersion::V1
}

pub(super) fn references_row_version(expr: &Expr) -> bool {
    expr.column_refs()
        .iter()
        .any(|column| is_row_version_column(&column.name))
}

#[async_trait]
impl TableProvider for BaseTableAdapter {
    fn schema(&self) -> Arc<ArrowSchema> {
        match self.blob_schema {
            BlobSchema::Read => self.schema.clone(),
            BlobSchema::Write => self.write_schema.clone(),
        }
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        // Check directly supplied filters too, not just optimizer pushdown calls.
        if self.blob_schema == BlobSchema::Write {
            for filter in filters {
                if blob_nulls::references_descriptor(filter, &self.schema)? {
                    return Err(blob_scan_error());
                }
            }
        }
        // The writer never advertises _score. For readers, an explicit projection
        // controls whether it is included, rather than FTS auto-projection.
        let disable_scoring = self.fts_query.is_some()
            && (projection.is_some() || self.blob_schema == BlobSchema::Write);

        let mut query = QueryRequest {
            full_text_search: self.fts_query.clone(),
            disable_scoring_autoprojection: disable_scoring,
            use_rte: self.use_rte,
            use_scalar_index: self.use_scalar_index,
            ..Default::default()
        };

        let provider_schema = self.schema();
        if let Some(projection) = projection {
            let field_names = projection
                .iter()
                .map(|i| provider_schema.field(*i).name().clone())
                .collect();
            query.select = Select::Columns(field_names);
        } else {
            // Select::All excludes system columns, which may be part of our schema.
            query.select = Select::Columns(
                provider_schema
                    .fields()
                    .iter()
                    .map(|field| field.name().clone())
                    .collect(),
            );
        }
        if !filters.is_empty() {
            let first = filters.first().unwrap().clone();
            let filter = filters[1..]
                .iter()
                .fold(first, |acc, expr| acc.and(expr.clone()));
            query.filter = Some(QueryFilter::Datafusion(filter));
        }
        if let Some(limit) = limit {
            query.limit = Some(limit);
        } else {
            // Need to override the default of 10
            query.limit = None;
        }

        let mut options = QueryExecutionOptions {
            max_batch_length: state.config().batch_size() as u32,
            ..Default::default()
        };
        options.copy_scan_memory_bounds_from(&self.scan_memory_options);

        // The scan and any later INSERT rewrite must use the same snapshot,
        // even if the live table advances between planning and execution.
        let projects_descriptors = match projection {
            Some(indices) => indices
                .iter()
                .any(|index| blob_nulls::has_descriptor(provider_schema.field(*index))),
            None => provider_schema
                .fields()
                .iter()
                .any(|field| blob_nulls::has_descriptor(field)),
        };
        let snapshot = if self.blob_schema == BlobSchema::Read
            && self.table.as_native().is_some()
            && projects_descriptors
        {
            Some(
                self.table
                    .query_snapshot()
                    .await
                    .map_err(|error| DataFusionError::External(Box::new(error)))?,
            )
        } else {
            None
        };
        let source = snapshot.as_ref().unwrap_or(&self.table);
        let plan = source
            .create_plan(&AnyQuery::Query(query.clone()), options.clone())
            .map_err(|err| DataFusionError::External(err.into()))
            .await?;
        let plan = blob_nulls::mask_plan(plan)?;
        let mut plan: Arc<dyn ExecutionPlan> = Arc::new(MetadataEraserExec::new(plan));
        if let Some(snapshot) = snapshot
            && plan
                .schema()
                .fields()
                .iter()
                .any(|field| blob_nulls::has_descriptor(field))
        {
            let dataset = snapshot
                .as_native()
                .unwrap()
                .dataset
                .get()
                .await
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            plan = Arc::new(blob_materialize::BlobScanExec::new(
                plan, snapshot, dataset, query, options,
            ));
        }
        if self.blob_schema == BlobSchema::Write {
            let schema = match projection {
                Some(projection) => Arc::new(provider_schema.project(projection)?),
                None => provider_schema,
            };
            // Compare the full schemas, including field metadata and nullability.
            // A scan must satisfy its advertised contract before it is returned
            // to DataFusion; later projections cannot repair a mismatched scan.
            if plan.schema() != schema {
                if plan
                    .schema()
                    .fields()
                    .iter()
                    .any(|field| blob_nulls::has_descriptor(field))
                {
                    return Err(blob_scan_error());
                }
                return Err(arrow_schema::ArrowError::SchemaError(format!(
                    "Scan schema mismatch: expected {schema:?}, got {:?}",
                    plan.schema()
                ))
                .into());
            }
        }
        Ok(plan)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        // Lance evaluates pushed filters before the descriptor validity mask.
        // Keep predicates touching blobs above that mask, including IS NULL:
        // the stored descriptor's children are not independently nullable.
        filters
            .iter()
            .map(|filter| {
                Ok(
                    if blob_nulls::references_descriptor(filter, &self.schema)? {
                        if self.blob_schema == BlobSchema::Write {
                            return Err(blob_scan_error());
                        }
                        TableProviderFilterPushDown::Unsupported
                    } else if references_row_version(filter) {
                        // Keep the version predicate above the storage plan, whose
                        // distributed filter schema contains only stored columns.
                        TableProviderFilterPushDown::Unsupported
                    } else if self.fts_query.is_some()
                        && self.blob_schema == BlobSchema::Read
                        && filter
                            .column_refs()
                            .iter()
                            .any(|column| column.name == SCORE_COL)
                    {
                        // The scanner evaluates pushed predicates before full-text scoring.
                        TableProviderFilterPushDown::Unsupported
                    } else {
                        TableProviderFilterPushDown::Exact
                    },
                )
            })
            .collect()
    }

    fn statistics(&self) -> Option<Statistics> {
        // TODO
        None
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let has_descriptors = input
            .schema()
            .fields()
            .iter()
            .any(|field| blob_nulls::has_descriptor(field))
            || (blob_materialize::has_source_scan(&input)
                && input
                    .schema()
                    .fields()
                    .iter()
                    .any(|field| blob_materialize::has_descriptor(field)));
        if self.blob_schema == BlobSchema::Read
            && self
                .schema
                .fields()
                .iter()
                .any(|field| blob_nulls::has_descriptor(field))
            && !has_descriptors
        {
            return Err(DataFusionError::NotImplemented(
                "SQL INSERT into Blob v2 tables requires BlobSchema::Write".into(),
            ));
        }
        let input = blob_materialize::materialize(input, self.write_schema.as_ref()).await?;
        let mode = match insert_op {
            InsertOp::Append => WriteMode::Append,
            InsertOp::Overwrite => WriteMode::Overwrite,
            InsertOp::Replace => {
                return Err(DataFusionError::NotImplemented(
                    "Replace mode is not supported for LanceDB tables".to_string(),
                ));
            }
        };

        let write_params = WriteParams {
            mode,
            ..Default::default()
        };

        self.table
            .create_insert_exec(input, write_params)
            .await
            .map_err(|e| DataFusionError::External(e.into()))
    }
}

#[cfg(test)]
pub mod tests {
    use std::{collections::HashMap, sync::Arc};

    use arrow::array::AsArray;
    use arrow_array::{
        BinaryArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray, UInt32Array,
    };
    use arrow_schema::{DataType, Field, Schema};
    use arrow_select::concat::concat_batches;
    use datafusion::{
        datasource::provider_as_source,
        prelude::{SessionConfig, SessionContext},
    };
    use datafusion_catalog::TableProvider;
    use datafusion_common::stats::Precision;
    use datafusion_execution::SendableRecordBatchStream;
    use datafusion_expr::{LogicalPlan, LogicalPlanBuilder, col, lit};
    use futures::{StreamExt, TryStreamExt};
    use lance_core::{
        ROW_ADDR, ROW_ADDR_FIELD, ROW_CREATED_AT_VERSION, ROW_CREATED_AT_VERSION_FIELD, ROW_ID,
        ROW_ID_FIELD, ROW_LAST_UPDATED_AT_VERSION, ROW_LAST_UPDATED_AT_VERSION_FIELD,
    };
    use tempfile::tempdir;

    use crate::{
        connect,
        index::{Index, scalar::BTreeIndexBuilder},
        query::{ExecutableQuery, Query, QueryBase, Select},
        table::datafusion::BaseTableAdapter,
    };

    fn make_test_batches() -> RecordBatch {
        let metadata = HashMap::from_iter(vec![("foo".to_string(), "bar".to_string())]);
        let schema = Arc::new(
            Schema::new(vec![
                Field::new("i", DataType::Int32, false),
                Field::new("indexed", DataType::UInt32, false),
            ])
            .with_metadata(metadata),
        );
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from_iter_values(0..10)),
                Arc::new(UInt32Array::from_iter_values(0..10)),
            ],
        )
        .unwrap()
    }

    fn make_tbl_two_test_batches() -> RecordBatch {
        let metadata = HashMap::from_iter(vec![("foo".to_string(), "bar".to_string())]);
        let schema = Arc::new(
            Schema::new(vec![
                Field::new("ints", DataType::Int64, true),
                Field::new("strings", DataType::Utf8, true),
                Field::new("floats", DataType::Float64, true),
                Field::new("jsons", DataType::Utf8, true),
                Field::new("bins", DataType::Binary, true),
                Field::new("nodates", DataType::Utf8, true),
            ])
            .with_metadata(metadata),
        );
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from_iter_values(0..1000)),
                Arc::new(StringArray::from_iter_values(
                    (0..1000).map(|i| i.to_string()),
                )),
                Arc::new(Float64Array::from_iter_values((0..1000).map(|i| i as f64))),
                Arc::new(StringArray::from_iter_values(
                    (0..1000).map(|i| format!("{{\"i\":{}}}", i)),
                )),
                Arc::new(BinaryArray::from_iter_values(
                    (0..1000).map(|i| (i as u32).to_be_bytes().to_vec()),
                )),
                Arc::new(StringArray::from_iter_values(
                    (0..1000).map(|i| i.to_string()),
                )),
            ],
        )
        .unwrap()
    }

    struct TestFixture {
        _tmp_dir: tempfile::TempDir,
        // An adapter for a table with make_test_batches batches
        adapter: Arc<BaseTableAdapter>,
        // an adapter for a table with make_tbl_two_test_batches batches
        adapter2: Arc<BaseTableAdapter>,
    }

    impl TestFixture {
        async fn new() -> Self {
            let tmp_dir = tempdir().unwrap();
            let dataset_path = tmp_dir.path().join("test.lance");
            let uri = dataset_path.to_str().unwrap();

            let db = connect(uri).execute().await.unwrap();

            let tbl = db
                .create_table("foo", make_test_batches())
                .execute()
                .await
                .unwrap();

            tbl.create_index(&["indexed"], Index::BTree(BTreeIndexBuilder::default()))
                .execute()
                .await
                .unwrap();

            let tbl2 = db
                .create_table("tbl2", make_tbl_two_test_batches())
                .execute()
                .await
                .unwrap();

            let adapter = Arc::new(
                BaseTableAdapter::try_new(tbl.base_table().clone())
                    .await
                    .unwrap(),
            );

            let adapter2 = Arc::new(
                BaseTableAdapter::try_new(tbl2.base_table().clone())
                    .await
                    .unwrap(),
            );

            Self {
                _tmp_dir: tmp_dir,
                adapter,
                adapter2,
            }
        }

        async fn plan_to_stream(plan: LogicalPlan) -> SendableRecordBatchStream {
            Self::plan_to_stream_with_config(plan, SessionConfig::default()).await
        }

        async fn plan_to_stream_with_config(
            plan: LogicalPlan,
            config: SessionConfig,
        ) -> SendableRecordBatchStream {
            SessionContext::new_with_config(config)
                .execute_logical_plan(plan)
                .await
                .unwrap()
                .execute_stream()
                .await
                .unwrap()
        }

        async fn plan_to_explain(plan: LogicalPlan) -> String {
            let mut explain_stream = SessionContext::new()
                .execute_logical_plan(plan)
                .await
                .unwrap()
                .explain(true, false)
                .unwrap()
                .execute_stream()
                .await
                .unwrap();
            let batch = explain_stream.try_next().await.unwrap().unwrap();
            assert!(explain_stream.try_next().await.unwrap().is_none());

            let plan_descs = batch.columns()[0].as_string::<i32>();
            let plans = batch.columns()[1].as_string::<i32>();

            for (desc, plan) in plan_descs.iter().zip(plans.iter()) {
                if desc.unwrap() == "physical_plan" {
                    return plan.unwrap().to_string();
                }
            }
            panic!("No physical plan found in explain output");
        }

        async fn check_plan(plan: LogicalPlan, expected: &str) {
            let physical_plan = Self::plan_to_explain(plan).await;
            let mut lines_checked = 0;
            for (actual_line, expected_line) in physical_plan.lines().zip(expected.lines()) {
                lines_checked += 1;
                let actual_trimmed = actual_line.trim();
                let expected_trimmed = if let Some(ellipsis_pos) = expected_line.find("...") {
                    expected_line[0..ellipsis_pos].trim()
                } else {
                    expected_line.trim()
                };
                assert_eq!(
                    &actual_trimmed[..expected_trimmed.len()],
                    expected_trimmed,
                    "\nactual:\n{physical_plan}\nexpected:\n{expected}"
                );
            }
            assert_eq!(
                lines_checked,
                expected.lines().count(),
                "\nlines_checked:\n{lines_checked}\nexpected:\n{}",
                expected.lines().count()
            );
        }
    }

    fn inline_blob_input(values: Vec<Option<&[u8]>>) -> arrow_array::ArrayRef {
        use arrow_array::{Array, LargeBinaryArray, StructArray, UInt64Array};

        let data = LargeBinaryArray::from(values);
        let len = data.len();
        let nulls = data.nulls().cloned();
        let DataType::Struct(fields) = crate::blob("payload", true).data_type().clone() else {
            unreachable!()
        };
        Arc::new(StructArray::new(
            fields,
            vec![
                Arc::new(data),
                Arc::new(StringArray::new_null(len)),
                Arc::new(UInt64Array::new_null(len)),
                Arc::new(UInt64Array::new_null(len)),
            ],
            nulls,
        ))
    }

    #[tokio::test]
    async fn test_blob_schema_builders_preserve_modes_and_system_columns() {
        use super::BlobSchema;

        let tmp = tempdir().unwrap();
        let db = connect(tmp.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = db
            .create_empty_table(
                "docs",
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    crate::blob("payload", true),
                ])),
            )
            .execute()
            .await
            .unwrap();
        let adapter = BaseTableAdapter::try_new(table.base_table().clone())
            .await
            .unwrap()
            .with_blob_schema(BlobSchema::Write)
            .with_system_columns(&[ROW_ID])
            .unwrap()
            .with_use_rte(Some(false))
            .with_fts_query(lance_index::scalar::FullTextSearchQuery::new(
                "hello".into(),
            ))
            .with_system_columns(&[ROW_ADDR])
            .unwrap();
        assert_eq!(adapter.blob_schema, BlobSchema::Write);
        assert_eq!(adapter.use_rte, Some(false));
        assert!(adapter.fts_query.is_some());
        let names = adapter
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(names, "id,payload");
        let DataType::Struct(fields) = adapter.schema().field(1).data_type().clone() else {
            unreachable!()
        };
        assert!(fields.find("data").is_some());
        let adapter = adapter.with_blob_schema(BlobSchema::Read);
        assert_eq!(
            adapter
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["id", "payload", "_rowid", "_score", "_rowaddr"]
        );
        let DataType::Struct(fields) = adapter.schema().field(1).data_type().clone() else {
            unreachable!()
        };
        assert!(fields.find("kind").is_some());
        assert_eq!(adapter.schema().fields().len(), 5);
    }

    #[tokio::test]
    async fn test_sql_blob_descriptor_nulls() {
        use arrow_array::{UInt8Array, UInt64Array};
        use arrow_select::concat::concat_batches;

        let tmp = tempdir().unwrap();
        let db = connect(tmp.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let blobs = inline_blob_input(vec![Some(b"hello"), Some(b""), None]);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                crate::blob("payload", true),
            ])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3])), blobs],
        )
        .unwrap();
        let table = db.create_table("docs", batch).execute().await.unwrap();
        let adapter = Arc::new(
            BaseTableAdapter::try_new(table.base_table().clone())
                .await
                .unwrap(),
        );
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_batch_size(2));
        ctx.register_table("docs", adapter.clone()).unwrap();

        let batches = ctx
            .sql("SELECT id, payload.kind, payload.position, payload.size, payload.blob_id, payload.blob_uri FROM docs ORDER BY id")
            .await.unwrap().collect().await.unwrap();
        let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(
            batch
                .column(1)
                .as_any()
                .downcast_ref::<UInt8Array>()
                .unwrap(),
            &UInt8Array::from(vec![Some(0), Some(0), None])
        );
        assert_eq!(
            batch
                .column(3)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap(),
            &UInt64Array::from(vec![Some(5), Some(0), None])
        );
        for column in &batch.columns()[1..] {
            assert!(!column.is_null(0));
            assert!(!column.is_null(1));
            assert!(column.is_null(2));
        }

        for (predicate, expected) in [
            ("payload.size = 0", vec![2]),
            ("payload.kind = 0", vec![1, 2]),
            ("payload.blob_uri = ''", vec![1, 2]),
            ("payload.size IS NULL", vec![3]),
            ("payload.size IS NOT NULL", vec![1, 2]),
            ("payload.kind IS NULL", vec![3]),
            ("payload.position IS NULL", vec![3]),
            ("payload.blob_id IS NULL", vec![3]),
            ("payload.blob_uri IS NULL", vec![3]),
            ("payload IS NULL", vec![3]),
            ("payload.size = 0 OR payload.size IS NULL", vec![2, 3]),
            ("id > 1 AND payload.size = 0", vec![2]),
        ] {
            let batches = ctx
                .sql(&format!(
                    "SELECT id FROM docs WHERE {predicate} ORDER BY id"
                ))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let ids: Vec<i32> = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .values()
                        .to_vec()
                })
                .collect();
            assert_eq!(ids, expected, "{predicate}");
        }

        let batches = ctx
            .sql("SELECT id FROM docs WHERE payload.size IS NULL LIMIT 1")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            3
        );
        let batches = ctx
            .sql("SELECT COUNT(*), COUNT(payload.size) FROM docs")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            3
        );
        assert_eq!(
            batches[0]
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            2
        );
        assert!(ctx.sql("SELECT payload.data FROM docs").await.is_err());

        // Whole-struct scans must agree with the declared schema too.
        let plan = adapter.scan(&ctx.state(), None, &[], None).await.unwrap();
        assert_eq!(plan.schema(), adapter.schema());

        // Opted-in system columns must compose with the descriptor schema and mask.
        let adapter = BaseTableAdapter::try_new(table.base_table().clone())
            .await
            .unwrap()
            .with_system_columns(&[ROW_ID, ROW_ADDR])
            .unwrap();
        let plan = adapter.scan(&ctx.state(), None, &[], None).await.unwrap();
        assert_eq!(plan.schema(), adapter.schema());
        let expected = datafusion_physical_plan::collect(plan, ctx.task_ctx())
            .await
            .unwrap();
        let expected = concat_batches(&adapter.schema(), &expected).unwrap();
        ctx.register_table("docs_with_system_columns", Arc::new(adapter))
            .unwrap();
        let batches = ctx
            .sql("SELECT _rowaddr, _rowid, id FROM docs_with_system_columns WHERE payload.size IS NULL")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let actual = concat_batches(&batches[0].schema(), &batches).unwrap();
        let columns =
            [ROW_ADDR, ROW_ID, "id"].map(|name| expected.schema().index_of(name).unwrap());
        assert_eq!(actual, expected.project(&columns).unwrap().slice(2, 1));
    }

    #[tokio::test]
    async fn test_nested_blob_sibling_filter_pushdown() {
        use arrow_array::{Array, StructArray};

        let tmp = tempdir().unwrap();
        let db = connect(tmp.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let blobs = inline_blob_input(vec![Some(b"hello"), None, Some(b"")]);
        let fields = vec![
            Arc::new(Field::new("note", DataType::Utf8, false)),
            Arc::new(crate::blob("clip", true)),
            Arc::new(Field::new("note.with.dot", DataType::Utf8, false)),
        ];
        let extra = StructArray::new(
            fields.into(),
            vec![
                Arc::new(StringArray::from(vec!["note 7", "note 8", "note 9"])),
                blobs,
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("extra", extra.data_type().clone(), false),
            ])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3])), Arc::new(extra)],
        )
        .unwrap();
        let table = db.create_table("docs", batch).execute().await.unwrap();
        let adapter = Arc::new(
            BaseTableAdapter::try_new(table.base_table().clone())
                .await
                .unwrap(),
        );
        let ctx = SessionContext::new();
        ctx.register_table("docs", adapter).unwrap();

        for (predicate, pushed, expected) in [
            ("extra.note = 'note 7'", true, vec![1]),
            ("extra.\"note.with.dot\" = 'b'", true, vec![2]),
            ("extra.clip.size IS NULL", false, vec![2]),
            ("get_field(extra, 'clip', 'size') = 0", false, vec![3]),
            ("extra.clip IS NULL", false, vec![2]),
            (
                "extra.note = 'note 7' OR extra.clip.size IS NULL",
                false,
                vec![1, 2],
            ),
        ] {
            let sql = format!("SELECT id FROM docs WHERE {predicate}");
            let explain = ctx
                .sql(&format!("EXPLAIN {sql}"))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let explain = explain
                .iter()
                .flat_map(|batch| batch.column(1).as_string::<i32>().iter())
                .flatten()
                .collect::<Vec<_>>()
                .join("\n");
            assert_eq!(explain.contains("FilterExec"), !pushed, "{explain}");
            if pushed {
                assert!(explain.contains("full_filters=["), "{explain}");
            }
            let batches = ctx
                .sql(&format!("{sql} ORDER BY id"))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let ids = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_primitive::<arrow_array::types::Int32Type>()
                        .values()
                        .iter()
                        .copied()
                })
                .collect::<Vec<_>>();
            assert_eq!(ids, expected, "{predicate}");
        }
    }

    #[tokio::test]
    async fn test_system_columns_opt_in() {
        let fixture = TestFixture::new().await;
        let ctx = SessionContext::new();
        ctx.register_table("foo", fixture.adapter.clone()).unwrap();

        let batches = ctx
            .sql("SELECT * FROM foo")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches[0].num_columns(), 2);
        assert_eq!(batches[0].schema(), fixture.adapter.schema());
        for column in [ROW_ID, ROW_ADDR] {
            assert!(ctx.sql(&format!("SELECT {column} FROM foo")).await.is_err());
        }

        let adapter = BaseTableAdapter::try_new(fixture.adapter.table.clone())
            .await
            .unwrap()
            .with_system_columns(&[ROW_ADDR, ROW_ADDR])
            .unwrap();
        assert_eq!(adapter.schema().fields().len(), 3);
        assert_eq!(adapter.schema().field(2), &*ROW_ADDR_FIELD);
        assert!(adapter.schema().index_of(ROW_ID).is_err());

        let adapter = adapter
            .with_system_columns(&[ROW_ID.to_string(), ROW_ADDR.to_string()])
            .unwrap();
        assert_eq!(adapter.schema().fields().len(), 4);
        assert_eq!(adapter.schema().field(3), &*ROW_ID_FIELD);
        assert!(adapter.schema().metadata().is_empty());

        let err = adapter.with_system_columns(&["_unknown"]).unwrap_err();
        assert!(matches!(err, crate::Error::InvalidInput { .. }));

        // Default adapters must remain compatible with INSERT ... SELECT *.
        ctx.sql("INSERT INTO foo SELECT * FROM foo")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let batches = ctx
            .sql("SELECT COUNT(*) FROM foo")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches[0]
                .column(0)
                .as_primitive::<arrow_array::types::Int64Type>()
                .value(0),
            20
        );
    }

    #[tokio::test]
    async fn test_system_columns_sql() {
        let fixture = TestFixture::new().await;
        let adapter = BaseTableAdapter::try_new(fixture.adapter.table.clone())
            .await
            .unwrap()
            .with_system_columns(&[ROW_ID, ROW_ADDR])
            .unwrap();
        let ctx = SessionContext::new();
        ctx.register_table("foo", Arc::new(adapter)).unwrap();

        // Compare SQL results with the native query's row IDs and row addresses.
        let native = Query::new(fixture.adapter.table.clone())
            .select(Select::columns(&["i", "indexed", ROW_ADDR]))
            .with_row_id()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let schema = Arc::new(
            native[0]
                .schema()
                .as_ref()
                .clone()
                .with_metadata(HashMap::new()),
        );
        let expected = concat_batches(&schema, &native).unwrap();

        for columns in [
            vec!["i", ROW_ID],
            vec![ROW_ID, "i"],
            vec!["i", ROW_ADDR],
            vec![ROW_ADDR, "i"],
            vec![ROW_ADDR, ROW_ID],
            vec![ROW_ID],
            vec![ROW_ADDR],
            vec!["i", "indexed", ROW_ID, ROW_ADDR],
        ] {
            let sql = format!("SELECT {} FROM foo ORDER BY i", columns.join(", "));
            let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
            let actual = concat_batches(&batches[0].schema(), &batches).unwrap();
            let indices = columns
                .iter()
                .map(|name| schema.index_of(name).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(actual, expected.project(&indices).unwrap(), "{sql}");
        }

        let batches = ctx
            .sql("SELECT * FROM foo ORDER BY i")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let indices = ["i", "indexed", ROW_ID, ROW_ADDR].map(|name| schema.index_of(name).unwrap());
        assert_eq!(batches[0], expected.project(&indices).unwrap());

        // Filtering on the ID must work even when the ID is not in the output.
        let row_id = expected
            .column_by_name(ROW_ID)
            .unwrap()
            .as_primitive::<arrow_array::types::UInt64Type>()
            .value(3);
        let batches = ctx
            .sql(&format!("SELECT i FROM foo WHERE _rowid = {row_id}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches[0], expected.project(&[0]).unwrap().slice(3, 1));
    }

    #[tokio::test]
    async fn test_system_columns_scan_without_projection() {
        let fixture = TestFixture::new().await;
        let adapter = BaseTableAdapter::try_new(fixture.adapter.table.clone())
            .await
            .unwrap()
            .with_system_columns(&[ROW_ADDR, ROW_ID])
            .unwrap();
        let ctx = SessionContext::new();
        let plan = adapter.scan(&ctx.state(), None, &[], None).await.unwrap();
        assert_eq!(plan.schema(), adapter.schema());
        let batches = datafusion_physical_plan::collect(plan, ctx.task_ctx())
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
        for batch in batches {
            assert_eq!(batch.schema(), adapter.schema());
            assert_eq!(
                batch
                    .column(2)
                    .as_primitive::<arrow_array::types::UInt64Type>()
                    .values(),
                batch
                    .column(3)
                    .as_primitive::<arrow_array::types::UInt64Type>()
                    .values()
            );
        }
    }

    #[tokio::test]
    async fn test_row_version_columns_sql() {
        use crate::query::{MetadataRequest, TrackTotalHits};

        let dir = tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = db
            .create_table("tracked", make_test_batches())
            .storage_option("new_table_enable_stable_row_ids", "true")
            .execute()
            .await
            .unwrap();
        let created_at = table.version().await.unwrap();
        table
            .update()
            .only_if("i = 3")
            .column("indexed", "100")
            .execute()
            .await
            .unwrap();
        let updated_at = table.version().await.unwrap();
        table
            .create_index(&["indexed"], Index::BTree(BTreeIndexBuilder::default()))
            .execute()
            .await
            .unwrap();
        let adapter = BaseTableAdapter::try_new(table.base_table().clone())
            .await
            .unwrap();
        let ctx = SessionContext::new();
        assert!(adapter.schema().index_of(ROW_CREATED_AT_VERSION).is_err());
        let adapter = adapter
            .with_system_columns(&[ROW_LAST_UPDATED_AT_VERSION, ROW_CREATED_AT_VERSION])
            .unwrap();
        assert_eq!(
            adapter.schema().field(2),
            &*ROW_LAST_UPDATED_AT_VERSION_FIELD
        );
        assert_eq!(adapter.schema().field(3), &*ROW_CREATED_AT_VERSION_FIELD);
        ctx.register_table("tracked", Arc::new(adapter)).unwrap();

        let batches = ctx
            .sql(&format!(
                "SELECT {ROW_CREATED_AT_VERSION}, i, {ROW_LAST_UPDATED_AT_VERSION} \
                 FROM tracked WHERE i IN (3, 4) ORDER BY i"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
        let versions = |index: usize| {
            batch
                .column(index)
                .as_primitive::<arrow_array::types::UInt64Type>()
        };
        assert_eq!(versions(0).values().as_ref(), &[created_at, created_at]);
        assert_eq!(versions(2).values().as_ref(), &[updated_at, created_at]);
        let batches = ctx
            .sql(&format!(
                "SELECT i FROM tracked WHERE indexed >= 0 AND \
                 {ROW_LAST_UPDATED_AT_VERSION} > {created_at} ORDER BY i LIMIT 1"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches[0]
                .column(0)
                .as_primitive::<arrow_array::types::Int32Type>()
                .values()
                .as_ref(),
            &[3],
        );

        let exact = MetadataRequest::new().track_total_hits(TrackTotalHits::Exact);
        let mut result = table
            .query()
            .only_if("indexed = 100")
            .select(Select::dynamic(&[("updated", ROW_LAST_UPDATED_AT_VERSION)]))
            .execute_with_metadata(Default::default(), exact)
            .await
            .unwrap();
        let batch = result.try_next().await.unwrap().unwrap();
        assert_eq!(
            batch["updated"]
                .as_primitive::<arrow_array::types::UInt64Type>()
                .values()
                .as_ref(),
            &[updated_at]
        );
        assert_eq!(result.finish().await.unwrap().total_hits.unwrap().value, 1);
    }

    #[tokio::test]
    async fn test_row_version_opt_in_requires_stable_row_ids() {
        let fixture = TestFixture::new().await;
        let adapter = BaseTableAdapter::try_new(fixture.adapter.table.clone())
            .await
            .unwrap();
        let error = adapter
            .with_system_columns(&[ROW_CREATED_AT_VERSION])
            .unwrap_err();
        assert!(error.to_string().contains("stable row IDs"));
    }

    #[tokio::test]
    async fn test_row_version_columns_reject_legacy_storage() {
        use crate::connection::LanceFileVersion;
        use crate::query::{MetadataRequest, TrackTotalHits};
        use lance_index::scalar::FullTextSearchQuery;

        let dir = tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let batch = arrow_array::record_batch!(
            ("i", Int32, [0, 1]),
            ("category", Int32, [0, 1]),
            ("text", Utf8, ["alpha", "beta"])
        )
        .unwrap();
        let table = db
            .create_table("legacy", batch)
            .storage_option("new_table_data_storage_version", "legacy")
            .execute()
            .await
            .unwrap();
        let wrapper = table.dataset().unwrap();
        let mut dataset = (*wrapper.get().await.unwrap()).clone();
        dataset.migrate_to_stable_row_ids().await.unwrap();
        assert!(dataset.manifest().uses_stable_row_ids());
        assert_eq!(
            dataset
                .manifest()
                .data_storage_format
                .lance_file_format()
                .to_selector(),
            LanceFileVersion::Legacy
        );
        wrapper.update(dataset);
        table
            .create_index(&["category"], Index::BTree(BTreeIndexBuilder::default()))
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["text"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();

        let adapter = BaseTableAdapter::try_new(table.base_table().clone())
            .await
            .unwrap();
        let fts = FullTextSearchQuery::new("beta".into());
        for column in [ROW_CREATED_AT_VERSION, ROW_LAST_UPDATED_AT_VERSION] {
            let error = adapter
                .with_fts_query(fts.clone())
                .with_system_columns(&[column])
                .unwrap_err();
            assert!(error.to_string().contains("Lance V2 storage"), "{error}");
        }
        let metadata = MetadataRequest::new().track_total_hits(TrackTotalHits::Exact);
        for query in [
            table
                .query()
                .select(Select::columns(&[ROW_CREATED_AT_VERSION])),
            table.query().select(Select::columns(&[
                "`_row_created_at_version`",
                "`_row_last_updated_at_version`",
            ])),
            table.query().select(Select::dynamic(&[(
                "created",
                "CAST(`_row_created_at_version` AS BIGINT)",
            )])),
            table
                .query()
                .only_if("_row_last_updated_at_version == 1")
                .select(Select::columns(&["i"])),
            table
                .query()
                .only_if_expr(col(ROW_CREATED_AT_VERSION).eq(lit(1_u64)))
                .select(Select::columns(&["i"])),
            table
                .query()
                .only_if("category = 1")
                .select(Select::columns(&[
                    "i",
                    ROW_CREATED_AT_VERSION,
                    ROW_LAST_UPDATED_AT_VERSION,
                ])),
            table
                .query()
                .full_text_search(fts)
                .select(Select::columns(&[ROW_LAST_UPDATED_AT_VERSION])),
        ] {
            let error = query
                .execute()
                .await
                .err()
                .expect("legacy lineage scan must fail");
            assert!(error.to_string().contains("Lance V2 storage"), "{error}");
            let error = query
                .execute_with_metadata(Default::default(), metadata)
                .await
                .err()
                .expect("legacy lineage scan with exact hit count must fail");
            assert!(error.to_string().contains("Lance V2 storage"), "{error}");
        }
        let page = table
            .query()
            .select(Select::columns(&["`_row_last_updated_at_version`"]))
            .paginate(1);
        for error in [
            page.output_schema().await.unwrap_err(),
            page.execute_page().await.unwrap_err(),
        ] {
            assert!(error.to_string().contains("Lance V2 storage"), "{error}");
        }

        let ordinary = table
            .query()
            .only_if("text <> '_row_last_updated_at_version'")
            .select(Select::dynamic(&[
                ("i", "i"),
                (ROW_LAST_UPDATED_AT_VERSION, "'_row_created_at_version'"),
            ]))
            .execute_with_metadata(Default::default(), metadata)
            .await
            .unwrap();
        assert_eq!(
            ordinary.finish().await.unwrap().total_hits.unwrap().value,
            2
        );

        let ctx = SessionContext::new();
        let adapter = adapter.with_system_columns(&[ROW_ID, ROW_ADDR]).unwrap();
        ctx.register_table("legacy", Arc::new(adapter)).unwrap();
        let batches = ctx
            .sql("SELECT _rowid, _rowaddr FROM legacy WHERE category = 1")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        for sql in [
            "SELECT i, _row_created_at_version FROM legacy WHERE category = 1",
            "SELECT i FROM legacy WHERE category = 1 AND _row_last_updated_at_version > 0",
        ] {
            let error = ctx.sql(sql).await.unwrap_err();
            assert!(error.to_string().contains("No field named"), "{error}");
        }
    }

    #[tokio::test]
    async fn test_batch_size() {
        let fixture = TestFixture::new().await;

        let plan = LogicalPlanBuilder::scan("foo", provider_as_source(fixture.adapter2), None)
            .unwrap()
            .build()
            .unwrap();

        let config = SessionConfig::default().with_batch_size(100);

        let stream = TestFixture::plan_to_stream_with_config(plan.clone(), config).await;

        let batch_count = stream.count().await;
        assert_eq!(batch_count, 10);

        let config = SessionConfig::default().with_batch_size(250);

        let stream = TestFixture::plan_to_stream_with_config(plan, config).await;

        let batch_count = stream.count().await;
        assert_eq!(batch_count, 4);
    }

    #[tokio::test]
    async fn test_metadata_erased() {
        let fixture = TestFixture::new().await;

        assert!(fixture.adapter.schema().metadata().is_empty());

        let plan = LogicalPlanBuilder::scan("foo", provider_as_source(fixture.adapter), None)
            .unwrap()
            .build()
            .unwrap();

        let mut stream = TestFixture::plan_to_stream(plan).await;

        while let Some(batch) = stream.try_next().await.unwrap() {
            assert!(batch.schema().metadata().is_empty());
        }
    }

    #[tokio::test]
    async fn test_metadata_erased_with_filter() {
        // This is a regression test where the metadata eraser was not properly erasing metadata
        let fixture = TestFixture::new().await;

        assert!(fixture.adapter.schema().metadata().is_empty());

        let plan = LogicalPlanBuilder::scan("foo", provider_as_source(fixture.adapter2), None)
            .unwrap()
            .filter(col("ints").lt(lit(10)))
            .unwrap()
            .build()
            .unwrap();

        let mut stream = TestFixture::plan_to_stream(plan).await;

        while let Some(batch) = stream.try_next().await.unwrap() {
            assert!(batch.schema().metadata().is_empty());
        }
    }

    /// A scan with an EMPTY projection (the shape a filtered `COUNT(*)` feeds in) yields
    /// zero-column batches. `MetadataEraserExec::execute` rebuilt each batch with
    /// `RecordBatch::try_new(schema, cols).unwrap()`; for a column-less batch that errors with
    /// "must either specify a row count or at least one column" and the `.unwrap()` panics.
    #[tokio::test]
    async fn test_metadata_eraser_empty_projection_preserves_row_count() {
        let fixture = TestFixture::new().await;

        // Empty projection => zero output columns over N rows. Table "foo" has 10 rows.
        let plan =
            LogicalPlanBuilder::scan("foo", provider_as_source(fixture.adapter), Some(vec![]))
                .unwrap()
                .build()
                .unwrap();

        let mut stream = TestFixture::plan_to_stream(plan).await;

        let mut rows = 0usize;
        while let Some(batch) = stream.try_next().await.unwrap() {
            assert_eq!(
                batch.num_columns(),
                0,
                "empty projection must yield zero columns"
            );
            rows += batch.num_rows();
        }
        assert_eq!(
            rows, 10,
            "row count must survive MetadataEraserExec on a zero-column batch"
        );

        // End-to-end SQL regression for the previous panic.
        let fixture = TestFixture::new().await;

        let ctx = SessionContext::new();
        ctx.register_table("foo", fixture.adapter.clone()).unwrap();

        let batches = ctx
            .sql("SELECT COUNT(*) FROM foo WHERE i < 5")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(count, 5, "COUNT(*) WHERE i < 5 over 0..10 must be 5");
    }

    #[tokio::test]
    async fn test_filter_pushdown() {
        let fixture = TestFixture::new().await;

        // Basic filter, not much different pushed down than run from DF
        let plan =
            LogicalPlanBuilder::scan("foo", provider_as_source(fixture.adapter.clone()), None)
                .unwrap()
                .filter(col("i").gt_eq(lit(5)))
                .unwrap()
                .build()
                .unwrap();

        TestFixture::check_plan(
            plan,
            "MetadataEraserExec
             ProjectionExec:...
             CooperativeExec...
             LanceRead:...",
        )
        .await;

        // Filter utilizing scalar index, make sure it gets pushed down
        let plan = LogicalPlanBuilder::scan("foo", provider_as_source(fixture.adapter), None)
            .unwrap()
            .filter(col("indexed").eq(lit(5)))
            .unwrap()
            .build()
            .unwrap();

        TestFixture::check_plan(plan, "").await;
    }

    #[tokio::test]
    async fn test_metadata_eraser_propagates_statistics() {
        let fixture = TestFixture::new().await;

        let plan =
            LogicalPlanBuilder::scan("foo", provider_as_source(fixture.adapter.clone()), None)
                .unwrap()
                .build()
                .unwrap();

        let ctx = SessionContext::new();
        let physical_plan = ctx.state().create_physical_plan(&plan).await.unwrap();

        assert_eq!(physical_plan.name(), "MetadataEraserExec");

        let partition_stats = datafusion_physical_plan::statistics::StatisticsContext::new()
            .compute(physical_plan.as_ref(), &Default::default())
            .unwrap();

        assert!(matches!(partition_stats.num_rows, Precision::Exact(10)));
    }

    #[tokio::test]
    async fn test_count_pushdown_through_metadata_eraser() {
        let fixture = TestFixture::new().await;
        let state = datafusion::execution::SessionStateBuilder::new()
            .with_default_features()
            .with_physical_optimizer_rule(Arc::new(lance::io::exec::count_pushdown::CountPushdown))
            .build();
        let ctx = SessionContext::new_with_state(state);
        ctx.register_table("foo", fixture.adapter.clone()).unwrap();

        let df = ctx
            .sql("SELECT COUNT(*) FROM foo WHERE indexed > 2")
            .await
            .unwrap();
        let plan = df.clone().create_physical_plan().await.unwrap();
        let plan = datafusion_physical_plan::displayable(plan.as_ref())
            .indent(true)
            .to_string();
        assert!(plan.contains("CountFromMask"), "{plan}");

        let batches = df.collect().await.unwrap();
        assert_eq!(
            batches[0]
                .column(0)
                .as_primitive::<arrow_array::types::Int64Type>()
                .value(0),
            7
        );
    }

    #[tokio::test]
    async fn test_topk_late_materialization_over_table_adapter() {
        use lance::io::exec::topk_late_materialization::TopKLateMaterialization;

        let fixture = TestFixture::new().await;
        let run = |rule: Option<TopKLateMaterialization>| {
            let adapter = fixture.adapter2.clone();
            async move {
                let mut state =
                    datafusion::execution::SessionStateBuilder::new().with_default_features();
                if let Some(rule) = rule {
                    state = state.with_physical_optimizer_rule(Arc::new(rule));
                }
                let ctx = SessionContext::new_with_state(state.build());
                ctx.register_table("tbl2", adapter).unwrap();
                let df = ctx
                    .sql("SELECT ints, strings, jsons FROM tbl2 WHERE floats > 10 ORDER BY ints DESC LIMIT 5")
                    .await
                    .unwrap();
                let plan = df.clone().create_physical_plan().await.unwrap();
                let plan = datafusion_physical_plan::displayable(plan.as_ref())
                    .indent(true)
                    .to_string();
                (plan, df.collect().await.unwrap())
            }
        };

        let (plan, expected) = run(None).await;
        assert!(!plan.contains("Take"), "{plan}");

        // The sort lands below `MetadataEraserExec`, so the rule needs no
        // certification for it.
        let (plan, batches) = run(Some(TopKLateMaterialization::new())).await;
        assert!(plan.contains("Take"), "{plan}");
        assert_eq!(batches, expected);
        assert!(batches[0].schema().metadata().is_empty());
    }

    #[tokio::test]
    async fn test_metadata_eraser_with_new_children_takes_child_schema() {
        let fixture = TestFixture::new().await;
        let ctx = SessionContext::new();
        let scan = |adapter: Arc<BaseTableAdapter>, name: &str| {
            LogicalPlanBuilder::scan(name, provider_as_source(adapter), None)
                .unwrap()
                .build()
                .unwrap()
        };
        let foo = ctx
            .state()
            .create_physical_plan(&scan(fixture.adapter.clone(), "foo"))
            .await
            .unwrap();
        let tbl2 = ctx
            .state()
            .create_physical_plan(&scan(fixture.adapter2.clone(), "tbl2"))
            .await
            .unwrap();

        let rewired =
            datafusion_physical_plan::replace_children_if_necessary(foo, vec![tbl2.clone()])
                .unwrap();
        assert_eq!(rewired.schema(), tbl2.schema());
    }
}
