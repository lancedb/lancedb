// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Index creation helpers for [`NativeTable`].
//!
//! This module contains methods for building index parameters, validating
//! index types, and resolving index fields. These are used by the
//! [`BaseTable::create_index`](super::BaseTable::create_index) implementation
//! on `NativeTable`.

use std::sync::Arc;

use arrow_schema::{DataType, Field};
use lance::index::DatasetIndexExt;
use lance::index::vector::VectorIndexParams;
use lance::index::vector::utils::infer_vector_dim;
use lance_arrow::json::is_json_field;
use lance_index::IndexType;
use lance_index::scalar::{
    BuiltinIndexType, ScalarIndexParams, bitmap::BitmapIndexPlugin, fmindex::FMIndexPlugin,
    label_list::LabelListIndexPlugin,
};
use lance_index::vector::bq::{
    RABIT_MAX_NUM_BITS, RABIT_MIN_NUM_BITS, RQBuildParams, validate_rq_num_bits,
};
use lance_index::vector::hnsw::builder::HnswBuildParams;
use lance_index::vector::ivf::IvfBuildParams;
use lance_index::vector::pq::PQBuildParams;
use lance_index::vector::sq::builder::SQBuildParams;

use crate::error::{Error, Result};

/// Resolved dataset snapshot, column, index parameters and index type for one build.
pub(super) struct PreparedIndex {
    dataset: Arc<lance::Dataset>,
    column: String,
    params: Box<dyn lance::index::IndexParams>,
    index_type: IndexType,
}
use crate::index::vector::{VectorIndex, suggested_num_sub_vectors};
use crate::index::{AutoIndex, Index};
use crate::utils::{
    resolve_lance_fts_field_path, supported_vector_data_type, supports_btree_field,
    supports_scalar_index, supports_zonemap_field, validate_fts_field,
};

use super::NativeTable;

impl NativeTable {
    pub async fn load_indices(&self) -> Result<Vec<VectorIndex>> {
        let dataset = self.dataset.get().await?;
        let mf = dataset.manifest();
        let indices = dataset.load_indices().await?;
        Ok(indices
            .iter()
            .map(|i| VectorIndex::new_from_format(mf, i))
            .collect())
    }

    // Helper to validate index type compatibility with field data type
    pub(super) fn validate_index_type(
        field: &Field,
        index_name: &str,
        supported_fn: impl Fn(&DataType) -> bool,
    ) -> Result<()> {
        if !supported_fn(field.data_type()) {
            return Err(Error::Schema {
                message: format!(
                    "A {} index cannot be created on the field `{}` which has data type {}",
                    index_name,
                    field.name(),
                    field.data_type()
                ),
            });
        }
        Ok(())
    }

    // Helper to build IVF params honoring table options.
    pub(super) fn build_ivf_params(
        num_partitions: Option<u32>,
        target_partition_size: Option<u32>,
        sample_rate: u32,
        max_iterations: u32,
    ) -> IvfBuildParams {
        let mut ivf_params = match (num_partitions, target_partition_size) {
            (Some(num_partitions), _) => IvfBuildParams::new(num_partitions as usize),
            (None, Some(target_partition_size)) => {
                IvfBuildParams::with_target_partition_size(target_partition_size as usize)
            }
            (None, None) => IvfBuildParams::default(),
        };
        ivf_params.sample_rate = sample_rate as usize;
        ivf_params.max_iters = max_iterations as usize;
        ivf_params
    }

    // Helper to get num_sub_vectors with default calculation
    pub(super) fn get_num_sub_vectors(
        provided: Option<u32>,
        dim: u32,
        num_bits: Option<u32>,
    ) -> u32 {
        if let Some(provided) = provided {
            return provided;
        }
        let suggested = suggested_num_sub_vectors(dim);
        if num_bits.is_some_and(|num_bits| num_bits == 4) && !suggested.is_multiple_of(2) {
            // 4-bit PQ packs two codes per byte, so num_sub_vectors must be
            // even while still dividing `dim`. Doubling an odd suggestion turns
            // dim/16 -> dim/8, dim/8 -> dim/4, and 1 -> 2, all of which are
            // even divisors of any positive even `dim`.
            suggested * 2
        } else {
            suggested
        }
    }

    // Helper to extract vector dimension from field
    pub(super) fn get_vector_dimension(field: &Field) -> Result<u32> {
        match field.data_type() {
            arrow_schema::DataType::FixedSizeList(_, n) => Ok(*n as u32),
            _ => Ok(infer_vector_dim(field.data_type())? as u32),
        }
    }

    /// Resolves the target column and index parameters, erroring on input the
    /// build would reject.
    pub(super) async fn prepare_index(
        &self,
        opts: &crate::index::IndexBuilder,
    ) -> Result<Option<PreparedIndex>> {
        let dataset = self.dataset.writable_dataset().await?;
        if opts.exist_ok
            && let Some(name) = &opts.name
            && dataset
                .load_indices()
                .await?
                .iter()
                .any(|index| &index.name == name)
        {
            return Ok(None);
        }
        if opts.columns.len() != 1 {
            return Err(Error::Schema {
                message: "Multi-column (composite) indices are not yet supported".to_string(),
            });
        }
        let (column, field) = if let Index::FTS(params) = &opts.index {
            let resolved = resolve_lance_fts_field_path(dataset.schema(), &opts.columns[0])?;
            if params.get_document_granularity().is_list_element() && resolved.list_depth == 0 {
                return Err(Error::InvalidInput {
                    message: format!(
                        "FTS field path '{}' has no List layer and cannot use ListElement document granularity",
                        resolved.canonical_path
                    ),
                });
            }
            (resolved.canonical_path, resolved.terminal_field)
        } else {
            Self::resolve_index_field(dataset.schema(), &opts.columns[0])?
        };
        if let Some(name) = Self::guarded_index_name(opts, &column)?
            && dataset
                .load_indices()
                .await?
                .iter()
                .any(|index| index.name == name)
        {
            return Ok(None);
        }
        let index_type = Self::get_index_type_for_field(&field, &opts.index)?;
        let params = Self::make_index_params(&field, opts.index.clone())?;
        if let Index::FTS(fts) = &opts.index
            && let Some(model) = crate::index::tokenizer_model::Model::for_params(fts)?
        {
            model.ensure_async().await?;
        }
        Ok(Some(PreparedIndex {
            dataset,
            column,
            params,
            index_type,
        }))
    }

    fn guarded_index_name(
        opts: &crate::index::IndexBuilder,
        column: &str,
    ) -> Result<Option<String>> {
        opts.exist_ok
            .then(|| Self::index_name(opts, column))
            .transpose()
    }

    pub(super) fn index_name(opts: &crate::index::IndexBuilder, column: &str) -> Result<String> {
        if let Some(name) = &opts.name {
            return Ok(name.clone());
        }
        let names = lance_core::datatypes::parse_field_path(column)?;
        let default_name = if matches!(&opts.index, Index::FTS(_))
            || names.iter().any(|name| name.contains('.'))
        {
            column.to_string()
        } else {
            names.join(".")
        };
        let suffix = if matches!(&opts.index, Index::FTS(params) if params.get_document_granularity().is_list_element())
        {
            "_list_element_idx"
        } else {
            "_idx"
        };
        Ok(format!("{default_name}{suffix}"))
    }

    /// Builds a prepared index and publishes the new dataset version.
    pub(super) async fn build_index(
        &self,
        opts: crate::index::IndexBuilder,
        prepared: PreparedIndex,
    ) -> Result<()> {
        let PreparedIndex {
            dataset,
            column,
            params: lance_idx_params,
            index_type,
        } = prepared;
        let mut dataset = (*dataset).clone();
        let guarded_name = Self::guarded_index_name(&opts, &column)?;
        let read_version = dataset.manifest().version;
        let columns = [column.as_str()];
        let mut builder = dataset
            .create_index_builder(&columns, index_type, lance_idx_params.as_ref())
            .train(opts.train)
            .replace(opts.replace && !opts.exist_ok);

        if let Some(name) = guarded_name.clone().or(opts.name) {
            builder = builder.name(name);
        }
        if let Some(progress) = opts.progress {
            builder = builder.progress(progress);
        }
        if let Err(error) = builder.await {
            if let Some(name) = guarded_name {
                // Lance moves `dataset` to the new version when its commit lands,
                // and can still fail after that. Raise the read-freshness
                // baseline first, so that the refresh carries it.
                if dataset.manifest().version > read_version {
                    self.bump_freshness();
                }
                self.dataset.reload().await?;
                let mut latest = dataset.clone();
                latest.checkout_latest().await?;
                if latest
                    .load_indices()
                    .await?
                    .iter()
                    .any(|index| index.name == name)
                {
                    // The commit can also land without `dataset` moving. Publish
                    // the verified snapshot so unpinned handles observe the
                    // recovered index without calling `checkout_latest()`, while
                    // raising the read-freshness baseline and respecting any
                    // concurrent pin or branch switch.
                    self.dataset.update(latest);
                    return Ok(());
                }
            }
            return Err(error.into());
        }
        // A writer already open was built before this index existed, so it has
        // to pick it up here or a read needing it is refused until it reopens.
        self.dataset
            .shard_writer()
            .refresh_maintained_indexes(&dataset)
            .await;
        self.dataset.update(dataset);
        Ok(())
    }

    pub(super) fn resolve_index_field(
        schema: &lance_core::datatypes::Schema,
        column: &str,
    ) -> Result<(String, Field)> {
        lance_core::datatypes::parse_field_path(column).map_err(|e| Error::InvalidInput {
            message: format!("Invalid field path `{}`: {}", column, e),
        })?;

        let field_path = schema
            .resolve_case_insensitive(column)
            .ok_or_else(|| Error::Schema {
                message: format!(
                    "Field path `{}` not found in schema. Available field paths: {}",
                    column,
                    schema.field_paths().join(", ")
                ),
            })?;
        let field = field_path.last().expect("field path should be non-empty");
        let path_segments = field_path
            .iter()
            .map(|field| field.name.as_str())
            .collect::<Vec<_>>();
        let canonical_path = lance_core::datatypes::format_field_path(&path_segments);

        Ok((canonical_path, Field::from(*field)))
    }

    pub(super) fn resolve_auto_index(field: &Field) -> Result<Index> {
        AutoIndex::resolve(field)
            .map(AutoIndex::into_index)
            .ok_or_else(|| Error::InvalidInput {
                message: AutoIndex::unsupported_message(field),
            })
    }

    // Convert LanceDB Index to Lance IndexParams
    fn make_index_params(
        field: &Field,
        index_opts: Index,
    ) -> Result<Box<dyn lance::index::IndexParams>> {
        match index_opts {
            Index::Auto => Self::make_index_params(field, Self::resolve_auto_index(field)?),
            Index::BTree(_) => Self::scalar_index_params(
                field,
                "BTree",
                BuiltinIndexType::BTree,
                supports_btree_field(field),
            ),
            Index::Bitmap(_) => {
                if is_json_field(field) {
                    return Err(Error::Schema {
                        message: format!(
                            "A BITMAP index cannot be created on the whole-document lance.json field `{}`. Create a JSON-path scalar index for structured equality or range predicates, or use FTS for document search",
                            field.name()
                        ),
                    });
                }
                Self::scalar_index_params(
                    field,
                    "Bitmap",
                    BuiltinIndexType::Bitmap,
                    supports_scalar_index(&BitmapIndexPlugin, field),
                )
            }
            Index::LabelList(_) => Self::scalar_index_params(
                field,
                "LabelList",
                BuiltinIndexType::LabelList,
                supports_scalar_index(&LabelListIndexPlugin, field),
            ),
            Index::Fm(_) => Self::scalar_index_params(
                field,
                "FM",
                BuiltinIndexType::Fm,
                supports_scalar_index(&FMIndexPlugin, field),
            ),
            Index::ZoneMap(_) => Self::scalar_index_params(
                field,
                "ZoneMap",
                BuiltinIndexType::ZoneMap,
                supports_zonemap_field(field),
            ),
            Index::NGram(_) => Ok(Box::new(ScalarIndexParams::for_builtin(
                BuiltinIndexType::NGram,
            ))),
            Index::BloomFilter(params) => {
                let params = serde_json::to_value(params).map_err(|e| Error::InvalidInput {
                    message: format!("failed to serialize index params: {e}"),
                })?;
                Ok(Box::new(
                    ScalarIndexParams::for_builtin(BuiltinIndexType::BloomFilter)
                        .with_params(&params),
                ))
            }
            Index::RTree(params) => {
                let params = serde_json::to_value(params).map_err(|e| Error::InvalidInput {
                    message: format!("failed to serialize index params: {e}"),
                })?;
                Ok(Box::new(
                    ScalarIndexParams::for_builtin(BuiltinIndexType::RTree).with_params(&params),
                ))
            }
            // Lance resolves the plugin by name and the plugin checks the column
            // and the parameters, so there is nothing to validate here.
            Index::Plugin(plugin) => {
                let mut params = ScalarIndexParams::new(plugin.index_type);
                params.params = plugin
                    .params
                    .map(|params| serde_json::Value::Object(params).to_string());
                Ok(Box::new(params))
            }
            Index::FTS(fts_opts) => {
                validate_fts_field(field)?;
                Ok(Box::new(fts_opts))
            }
            Index::IvfFlat(index) => {
                Self::validate_index_type(field, "IVF Flat", supported_vector_data_type)?;
                let ivf_params = Self::build_ivf_params(
                    index.num_partitions,
                    index.target_partition_size,
                    index.sample_rate,
                    index.max_iterations,
                );
                let lance_idx_params =
                    VectorIndexParams::with_ivf_flat_params(index.distance_type.into(), ivf_params);
                Ok(Box::new(lance_idx_params))
            }
            Index::IvfSq(index) => {
                Self::validate_index_type(field, "IVF SQ", supported_vector_data_type)?;
                let ivf_params = Self::build_ivf_params(
                    index.num_partitions,
                    index.target_partition_size,
                    index.sample_rate,
                    index.max_iterations,
                );
                let sq_params = SQBuildParams {
                    sample_rate: index.sample_rate as usize,
                    ..Default::default()
                };
                let lance_idx_params = VectorIndexParams::with_ivf_sq_params(
                    index.distance_type.into(),
                    ivf_params,
                    sq_params,
                );
                Ok(Box::new(lance_idx_params))
            }
            Index::IvfPq(index) => {
                Self::validate_index_type(field, "IVF PQ", supported_vector_data_type)?;
                let dim = Self::get_vector_dimension(field)?;
                let ivf_params = Self::build_ivf_params(
                    index.num_partitions,
                    index.target_partition_size,
                    index.sample_rate,
                    index.max_iterations,
                );
                let num_sub_vectors =
                    Self::get_num_sub_vectors(index.num_sub_vectors, dim, index.num_bits);
                let num_bits = index.num_bits.unwrap_or(8) as usize;
                let mut pq_params = PQBuildParams::new(num_sub_vectors as usize, num_bits);
                pq_params.max_iters = index.max_iterations as usize;
                pq_params.sample_rate = index.sample_rate as usize;
                let lance_idx_params = VectorIndexParams::with_ivf_pq_params(
                    index.distance_type.into(),
                    ivf_params,
                    pq_params,
                );
                Ok(Box::new(lance_idx_params))
            }
            Index::IvfRq(index) => {
                Self::validate_index_type(field, "IVF RQ", supported_vector_data_type)?;
                let ivf_params = Self::build_ivf_params(
                    index.num_partitions,
                    index.target_partition_size,
                    index.sample_rate,
                    index.max_iterations,
                );
                let rq_params = match index.num_bits {
                    Some(num_bits) => {
                        let num_bits = u8::try_from(num_bits).map_err(|_| Error::InvalidInput {
                            message: format!(
                                "IVF_RQ num_bits must be in {}..={}, got {}",
                                RABIT_MIN_NUM_BITS, RABIT_MAX_NUM_BITS, num_bits
                            ),
                        })?;
                        validate_rq_num_bits(num_bits)?;
                        RQBuildParams::new(num_bits)
                    }
                    None => RQBuildParams::default(),
                };
                let lance_idx_params = VectorIndexParams::with_ivf_rq_params(
                    index.distance_type.into(),
                    ivf_params,
                    rq_params,
                );
                Ok(Box::new(lance_idx_params))
            }
            Index::IvfHnswPq(index) => {
                Self::validate_index_type(field, "IVF HNSW PQ", supported_vector_data_type)?;
                let dim = Self::get_vector_dimension(field)?;
                let ivf_params = Self::build_ivf_params(
                    index.num_partitions,
                    index.target_partition_size,
                    index.sample_rate,
                    index.max_iterations,
                );
                let num_sub_vectors =
                    Self::get_num_sub_vectors(index.num_sub_vectors, dim, index.num_bits);
                let hnsw_params = HnswBuildParams::default()
                    .num_edges(index.m as usize)
                    .ef_construction(index.ef_construction as usize);
                let mut pq_params = PQBuildParams::new(
                    num_sub_vectors as usize,
                    index.num_bits.unwrap_or(8) as usize,
                );
                pq_params.max_iters = index.max_iterations as usize;
                pq_params.sample_rate = index.sample_rate as usize;
                let lance_idx_params = VectorIndexParams::with_ivf_hnsw_pq_params(
                    index.distance_type.into(),
                    ivf_params,
                    hnsw_params,
                    pq_params,
                );
                Ok(Box::new(lance_idx_params))
            }
            Index::IvfHnswSq(index) => {
                Self::validate_index_type(field, "IVF HNSW SQ", supported_vector_data_type)?;
                let ivf_params = Self::build_ivf_params(
                    index.num_partitions,
                    index.target_partition_size,
                    index.sample_rate,
                    index.max_iterations,
                );
                let hnsw_params = HnswBuildParams::default()
                    .num_edges(index.m as usize)
                    .ef_construction(index.ef_construction as usize);
                let sq_params = SQBuildParams {
                    sample_rate: index.sample_rate as usize,
                    ..Default::default()
                };
                let lance_idx_params = VectorIndexParams::with_ivf_hnsw_sq_params(
                    index.distance_type.into(),
                    ivf_params,
                    hnsw_params,
                    sq_params,
                );
                Ok(Box::new(lance_idx_params))
            }
            Index::IvfHnswFlat(index) => {
                Self::validate_index_type(field, "IVF HNSW FLAT", supported_vector_data_type)?;
                let ivf_params = Self::build_ivf_params(
                    index.num_partitions,
                    index.target_partition_size,
                    index.sample_rate,
                    index.max_iterations,
                );
                let hnsw_params = HnswBuildParams::default()
                    .num_edges(index.m as usize)
                    .ef_construction(index.ef_construction as usize);
                let lance_idx_params = VectorIndexParams::ivf_hnsw(
                    index.distance_type.into(),
                    ivf_params,
                    hnsw_params,
                );
                Ok(Box::new(lance_idx_params))
            }
        }
    }

    fn scalar_index_params(
        field: &Field,
        index_name: &str,
        index_type: BuiltinIndexType,
        supported: bool,
    ) -> Result<Box<dyn lance::index::IndexParams>> {
        Self::validate_index_type(field, index_name, |_| supported)?;
        Ok(Box::new(ScalarIndexParams::for_builtin(index_type)))
    }

    // Helper method to get the correct IndexType based on the Index variant and field data type
    pub(super) fn get_index_type_for_field(field: &Field, index: &Index) -> Result<IndexType> {
        let index_type = match index {
            Index::Auto => {
                return Self::get_index_type_for_field(field, &Self::resolve_auto_index(field)?);
            }
            Index::BTree(_) => IndexType::BTree,
            Index::Bitmap(_) => IndexType::Bitmap,
            Index::LabelList(_) => IndexType::LabelList,
            Index::Fm(_) => IndexType::Fm,
            Index::ZoneMap(_) => IndexType::ZoneMap,
            Index::NGram(_) => IndexType::NGram,
            Index::BloomFilter(_) => IndexType::BloomFilter,
            Index::RTree(_) => IndexType::RTree,
            Index::Plugin(_) => IndexType::Scalar,
            Index::FTS(_) => IndexType::Inverted,
            Index::IvfFlat(_)
            | Index::IvfSq(_)
            | Index::IvfPq(_)
            | Index::IvfRq(_)
            | Index::IvfHnswPq(_)
            | Index::IvfHnswSq(_)
            | Index::IvfHnswFlat(_) => IndexType::Vector,
        };
        Ok(index_type)
    }
}

#[cfg(test)]
mod tests {
    use lance::index::DatasetIndexExt;
    use std::sync::Arc;
    use std::time::Duration;

    use arrow_array::builder::{LargeListBuilder, ListBuilder, StringBuilder};
    use arrow_array::record_batch;
    use arrow_array::{
        Array, ArrayRef, BinaryArray, BooleanArray, FixedSizeListArray, Float32Array, Int32Array,
        LargeBinaryArray, LargeStringArray, ListArray, NullArray, RecordBatch, StringArray,
        StructArray, UInt8Array, UInt32Array, UInt64Array,
    };
    use arrow_buffer::OffsetBuffer;
    use arrow_data::ArrayDataBuilder;
    use arrow_schema::{DataType, Field, Schema};
    use futures::TryStreamExt;
    use tempfile::tempdir;

    use crate::connect;
    use crate::connection::ConnectBuilder;
    use crate::index::scalar::{
        BTreeIndexBuilder, BitmapIndexBuilder, DocumentGranularity, FmIndexBuilder,
        FtsIndexBuilder, ZoneMapIndexBuilder,
    };
    use crate::index::vector::{
        IvfHnswFlatIndexBuilder, IvfHnswPqIndexBuilder, IvfHnswSqIndexBuilder,
    };
    use crate::index::{Index, IndexDomain};
    use crate::query::{ExecutableQuery, QueryBase};
    use crate::table::optimize::{CompactionOptions, OptimizeAction};
    use lance_index::scalar::FullTextSearchQuery;
    use lance_index::scalar::inverted::query::{FtsQuery, MatchQuery};
    use lance_index::vector::v3::shuffler::ShufflePartitionWindowPlan;

    struct OrderPreservingShuffler;

    struct SinglePartitionReader {
        batches: Vec<RecordBatch>,
    }

    #[async_trait::async_trait]
    impl lance_index::vector::v3::shuffler::Shuffler for OrderPreservingShuffler {
        async fn shuffle(
            &self,
            data: Box<dyn lance_io::stream::RecordBatchStream + Unpin + 'static>,
        ) -> lance_core::Result<Box<dyn lance_index::vector::v3::shuffler::ShuffleReader>> {
            Ok(Box::new(SinglePartitionReader {
                batches: data.try_collect().await?,
            }))
        }
    }

    #[async_trait::async_trait]
    impl lance_index::vector::v3::shuffler::ShuffleReader for SinglePartitionReader {
        async fn read_partition(
            &self,
            partition_id: usize,
        ) -> lance_core::Result<
            Option<Box<dyn lance_io::stream::RecordBatchStream + Unpin + 'static>>,
        > {
            if self.partition_size(partition_id)? == 0 {
                return Ok(None);
            }
            let schema = self.batches[0].schema();
            let stream = futures::stream::iter(self.batches.clone().into_iter().map(Ok));
            Ok(Some(Box::new(
                lance_io::stream::RecordBatchStreamAdapter::new(schema, stream),
            )))
        }

        fn plan_partition_window(
            &self,
            start_partition_id: usize,
            max_decoded_bytes: usize,
        ) -> lance_core::Result<ShufflePartitionWindowPlan> {
            if max_decoded_bytes == 0 {
                return Err(lance_core::Error::invalid_input(
                    "max_decoded_bytes must be greater than 0",
                ));
            }
            let end_partition_id = start_partition_id.checked_add(1).ok_or_else(|| {
                lance_core::Error::invalid_input(format!(
                    "start_partition_id={start_partition_id} cannot be advanced"
                ))
            })?;
            let estimated_decoded_bytes = if self.partition_size(start_partition_id)? == 0 {
                0
            } else {
                self.batches
                    .iter()
                    .map(RecordBatch::get_array_memory_size)
                    .sum()
            };
            Ok(ShufflePartitionWindowPlan {
                partition_range: start_partition_id..end_partition_id,
                estimated_decoded_bytes,
            })
        }

        fn partition_size(&self, partition_id: usize) -> lance_core::Result<usize> {
            Ok(if partition_id == 0 {
                self.batches.iter().map(RecordBatch::num_rows).sum()
            } else {
                0
            })
        }

        fn total_loss(&self) -> Option<f64> {
            Some(0.0)
        }
    }

    fn create_fixed_size_list<T: Array>(
        values: T,
        list_size: i32,
    ) -> crate::error::Result<FixedSizeListArray> {
        let list_type = DataType::FixedSizeList(
            Arc::new(Field::new("item", values.data_type().clone(), true)),
            list_size,
        );
        let data = ArrayDataBuilder::new(list_type)
            .len(values.len() / list_size as usize)
            .add_child_data(values.into_data())
            .build()
            .unwrap();

        Ok(FixedSizeListArray::from(data))
    }

    #[tokio::test]
    async fn test_concurrent_index_exist_ok_preserves_single_identity() {
        let dir = tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let batch = record_batch!(("id", Int32, (0..512).collect::<Vec<_>>())).unwrap();
        let table = db.create_table("t", batch).execute().await.unwrap();
        let second = db.open_table("t").execute().await.unwrap();
        let (left, right) = tokio::join!(
            table
                .create_index(&["id"], Index::BTree(Default::default()))
                .exist_ok(true)
                .execute(),
            second
                .create_index(&["id"], Index::BTree(Default::default()))
                .exist_ok(true)
                .execute()
        );
        left.unwrap();
        right.unwrap();
        table.checkout_latest().await.unwrap();
        let indices = table
            .as_native()
            .unwrap()
            .dataset
            .get()
            .await
            .unwrap()
            .load_indices()
            .await
            .unwrap();
        assert_eq!(indices.len(), 1);
        let original_uuid = indices[0].uuid;
        let version = table.version().await.unwrap();
        table
            .create_index(&["id"], Index::BTree(Default::default()))
            .replace(true)
            .exist_ok(true)
            .execute()
            .await
            .unwrap();
        assert_eq!(table.version().await.unwrap(), version);
        let indices = table
            .as_native()
            .unwrap()
            .dataset
            .get()
            .await
            .unwrap()
            .load_indices()
            .await
            .unwrap();
        assert_eq!(indices[0].uuid, original_uuid);
    }

    /// Lance takes only cosine for multivectors, and only hamming without PQ for
    /// binary vectors. An empty table accepts any index and fails in `optimize`.
    #[rstest::rstest]
    #[tokio::test]
    async fn test_auto_index_on_multivector_and_binary_vector(
        #[values(true, false)] binary: bool,
        #[values(true, false)] start_empty: bool,
    ) {
        use crate::DistanceType;
        use crate::index::IndexType;

        let rows = 300;
        let (column, index_type, distance_type): (ArrayRef, _, _) = if binary {
            let bytes = UInt8Array::from_iter_values((0..rows * 16).map(|i| (i % 251) as u8));
            (
                Arc::new(create_fixed_size_list(bytes, 16).unwrap()),
                IndexType::IvfFlat,
                DistanceType::Hamming,
            )
        } else {
            let values = Float32Array::from_iter_values((0..rows * 2 * 16).map(|i| i as f32));
            let vectors = create_fixed_size_list(values, 16).unwrap();
            let item = Arc::new(Field::new("item", vectors.data_type().clone(), true));
            let offsets = OffsetBuffer::from_lengths(vec![2; rows as usize]);
            (
                Arc::new(ListArray::new(item, offsets, Arc::new(vectors), None)),
                IndexType::IvfPq,
                DistanceType::Cosine,
            )
        };
        let batch = RecordBatch::try_from_iter([("vector", column)]).unwrap();

        let conn = connect("memory://").execute().await.unwrap();
        let initial = if start_empty {
            batch.slice(0, 0)
        } else {
            batch.clone()
        };
        let table = conn.create_table("test", initial).execute().await.unwrap();
        table
            .create_index(&["vector"], Index::Auto)
            .execute()
            .await
            .unwrap();
        table.add(batch).execute().await.unwrap();
        table.optimize(OptimizeAction::All).await.unwrap();

        let stats = table.index_stats("vector_idx").await.unwrap().unwrap();
        assert_eq!(stats.index_type, index_type);
        assert_eq!(stats.distance_type, Some(distance_type));
        assert_eq!(stats.num_unindexed_rows, 0);
    }

    #[tokio::test]
    async fn test_create_index() {
        use std::iter::repeat_with;

        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let conn = connect(uri).execute().await.unwrap();

        let dimension = 16;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "embeddings",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                dimension,
            ),
            false,
        )]));

        let float_arr = Float32Array::from(
            repeat_with(rand::random::<f32>)
                .take(512 * dimension as usize)
                .collect::<Vec<f32>>(),
        );

        let vectors = Arc::new(create_fixed_size_list(float_arr, dimension).unwrap());
        let batch = RecordBatch::try_new(schema.clone(), vec![vectors.clone()]).unwrap();

        let table = conn.create_table("test", batch).execute().await.unwrap();

        assert_eq!(table.index_stats("my_index").await.unwrap(), None);

        table
            .create_index(&["embeddings"], Index::Auto)
            .execute()
            .await
            .unwrap();

        let index_configs = table.list_indices().await.unwrap();
        assert_eq!(index_configs.len(), 1);
        let index = index_configs.into_iter().next().unwrap();
        assert_eq!(index.index_type, crate::index::IndexType::IvfPq);
        assert_eq!(index.columns, vec!["embeddings".to_string()]);
        assert!(index.index_uuid.is_some());
        assert!(index.type_url.is_some());
        assert_eq!(index.num_segments, Some(1));
        assert_eq!(index.num_indexed_rows, Some(512));
        assert_eq!(index.num_unindexed_rows, Some(0));
        assert!(index.created_at.is_some());
        assert!(index.size_bytes.is_some());
        assert!(index.index_version.is_some());
        assert!(index.index_details.is_some());
        assert_eq!(table.count_rows(None).await.unwrap(), 512);
        assert_eq!(table.name(), "test");

        let indices = table.as_native().unwrap().load_indices().await.unwrap();
        let index_name = &indices[0].index_name;
        let stats = table.index_stats(index_name).await.unwrap().unwrap();
        assert_eq!(stats.num_indexed_rows, 512);
        assert_eq!(stats.num_unindexed_rows, 0);
        assert_eq!(stats.index_type, crate::index::IndexType::IvfPq);
        assert_eq!(stats.distance_type, Some(crate::DistanceType::L2));

        table.drop_index(index_name).await.unwrap();
        assert_eq!(table.list_indices().await.unwrap().len(), 0);
    }

    #[rstest::rstest]
    #[case::execute(false)]
    #[case::execute_async(true)]
    #[tokio::test]
    async fn test_create_index_progress(#[case] background: bool) {
        use async_trait::async_trait;
        use lance::index::IndexBuildProgress;
        use lance_core::Result;
        use std::iter::repeat_with;
        use std::sync::Mutex;

        let conn = connect("memory://").execute().await.unwrap();

        let dimension = 16;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "embeddings",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                dimension,
            ),
            false,
        )]));

        let float_arr = Float32Array::from(
            repeat_with(rand::random::<f32>)
                .take(512 * dimension as usize)
                .collect::<Vec<f32>>(),
        );

        let vectors = Arc::new(create_fixed_size_list(float_arr, dimension).unwrap());
        let batch = RecordBatch::try_new(schema.clone(), vec![vectors.clone()]).unwrap();

        let table = conn.create_table("test", batch).execute().await.unwrap();

        #[derive(Debug, PartialEq, Eq)]
        enum TestProgressCall {
            Start(String, Option<u64>, String),
            Progress(String, u64),
            Complete(String),
        }
        #[derive(Debug)]
        struct TestProgress {
            calls: Mutex<Vec<TestProgressCall>>,
        }
        #[async_trait]
        impl IndexBuildProgress for TestProgress {
            async fn stage_start(&self, stage: &str, total: Option<u64>, unit: &str) -> Result<()> {
                self.calls.lock().unwrap().push(TestProgressCall::Start(
                    stage.to_string(),
                    total,
                    unit.to_string(),
                ));
                Ok(())
            }
            async fn stage_progress(&self, stage: &str, completed: u64) -> Result<()> {
                self.calls
                    .lock()
                    .unwrap()
                    .push(TestProgressCall::Progress(stage.to_string(), completed));
                Ok(())
            }
            async fn stage_complete(&self, stage: &str) -> Result<()> {
                self.calls
                    .lock()
                    .unwrap()
                    .push(TestProgressCall::Complete(stage.to_string()));
                Ok(())
            }
        }

        let progress = Arc::new(TestProgress {
            calls: Mutex::new(Vec::new()),
        });
        let builder = table
            .create_index(&["embeddings"], Index::Auto)
            .progress(progress.clone());
        if background {
            let job = builder.execute_async().await.unwrap();
            job.wait().await.unwrap();
        } else {
            builder.execute().await.unwrap();
        }

        let calls = progress.calls.lock().unwrap();
        for stage in [
            "train_ivf",
            "train_quantizer",
            "shuffle",
            "merge_partitions",
        ] {
            assert!(
                calls.iter().any(
                    |call| matches!(call, TestProgressCall::Start(name, _, _) if name == stage)
                ),
                "expected stage_start for {stage}"
            );
            assert!(
                calls
                    .iter()
                    .any(|call| matches!(call, TestProgressCall::Complete(name) if name == stage)),
                "expected stage_complete for {stage}"
            );
        }
    }

    #[tokio::test]
    async fn test_execute_async_job_waits_for_local_build() {
        let tmp_dir = tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let batch = record_batch!(("id", Int32, (0..512).collect::<Vec<_>>())).unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();

        let job = table
            .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
            .execute_async()
            .await
            .unwrap();
        // Local jobs run in this process and have no server id.
        assert_eq!(job.id(), None);
        // The build runs as a task, so the index need not exist yet; it must
        // once the job resolves.
        job.wait().await.unwrap();
        assert_eq!(table.list_indices().await.unwrap().len(), 1);
        // Cancelling a finished job is a no-op.
        job.cancel().await.unwrap();
    }

    #[tokio::test]
    async fn test_execute_async_validates_fts_input_before_starting_job() {
        let conn = connect("memory://").execute().await.unwrap();
        let batch =
            record_batch!(("id", Int32, [1, 2]), ("text", Utf8, ["alpha", "beta"])).unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();

        let missing = table
            .create_index(&["missing"], Index::FTS(FtsIndexBuilder::default()))
            .execute_async()
            .await;
        assert!(missing.is_err());

        let invalid_type = table
            .create_index(&["id"], Index::FTS(FtsIndexBuilder::default()))
            .execute_async()
            .await;
        assert!(invalid_type.is_err());

        let invalid_granularity = table
            .create_index(
                &["text"],
                Index::FTS(
                    FtsIndexBuilder::default()
                        .document_granularity(DocumentGranularity::ListElement),
                ),
            )
            .execute_async()
            .await;
        assert!(invalid_granularity.is_err());
    }

    #[tokio::test]
    async fn test_nested_list_fts_uses_deepest_document_coordinates() {
        let conn = connect("memory://").execute().await.unwrap();
        let mut docs = ListBuilder::new(ListBuilder::new(StringBuilder::new()));

        docs.values().values().append_value("alpha");
        docs.values().values().append_value("beta");
        docs.values().append(true);
        docs.values().values().append_value("gamma");
        docs.values().values().append_value("alpha delta");
        docs.values().append(true);
        docs.append(true);

        docs.values().append(true);
        docs.values().values().append_value("alpha");
        docs.values().append(true);
        docs.append(true);

        let batch = RecordBatch::try_from_iter(vec![
            ("id", Arc::new(Int32Array::from(vec![0, 1])) as ArrayRef),
            ("docs", Arc::new(docs.finish()) as ArrayRef),
        ])
        .unwrap();
        let table = conn.create_table("nested", batch).execute().await.unwrap();

        let job = table
            .create_index(
                &["docs"],
                Index::FTS(
                    FtsIndexBuilder::default()
                        .document_granularity(DocumentGranularity::ListElement),
                ),
            )
            .execute_async()
            .await
            .unwrap();
        job.wait().await.unwrap();

        let query = FullTextSearchQuery::new_query(FtsQuery::Match(
            MatchQuery::new("alpha".to_string())
                .with_column(Some("docs".to_string()))
                .with_document_granularity(DocumentGranularity::ListElement),
        ));
        let batches = table
            .query()
            .full_text_search(query)
            .limit(10)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let mut hits = Vec::new();
        for batch in batches {
            let ids = batch["id"].as_any().downcast_ref::<Int32Array>().unwrap();
            let coordinates = batch["_doc_index"]
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                let coordinate = coordinates.value(row);
                let coordinate = coordinate.as_any().downcast_ref::<UInt32Array>().unwrap();
                hits.push((ids.value(row), coordinate.values().to_vec()));
            }
        }
        hits.sort_unstable();
        assert_eq!(
            hits,
            vec![(0, vec![0, 0]), (0, vec![1, 1]), (1, vec![1, 0])]
        );
    }

    /// Concurrent waiters, and a wait issued after the job settled, all
    /// succeed once the build does.
    #[tokio::test]
    async fn test_execute_async_job_reports_success_to_every_waiter() {
        let tmp_dir = tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let batch = record_batch!(("id", Int32, (0..512).collect::<Vec<_>>())).unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();

        let job = Arc::new(
            table
                .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
                .execute_async()
                .await
                .unwrap(),
        );
        let waiters = (0..4)
            .map(|_| {
                let job = job.clone();
                tokio::spawn(async move { job.wait().await })
            })
            .collect::<Vec<_>>();
        for waiter in waiters {
            waiter.await.unwrap().unwrap();
        }
        // A wait after the job settled still reports the same outcome.
        job.wait().await.unwrap();
        assert_eq!(table.list_indices().await.unwrap().len(), 1);
    }

    /// Every waiter sees a failure, not just the first: a waiter that missed
    /// the outcome would be told the job succeeded.
    #[tokio::test]
    async fn test_execute_async_job_reports_failure_to_every_waiter() {
        let tmp_dir = tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let batch = record_batch!(("id", Int32, (0..512).collect::<Vec<_>>())).unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();
        table
            .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
            .execute()
            .await
            .unwrap();

        // Rebuilding the same index without replace fails once the build
        // starts, so the failure reaches the job rather than execute_async.
        let job = Arc::new(
            table
                .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
                .replace(false)
                .execute_async()
                .await
                .unwrap(),
        );
        let waiters = (0..3)
            .map(|_| {
                let job = job.clone();
                tokio::spawn(async move { job.wait().await })
            })
            .collect::<Vec<_>>();
        for waiter in waiters {
            waiter
                .await
                .unwrap()
                .expect_err("every waiter must see the failure");
        }
        job.wait().await.expect_err("a later wait still fails");
    }

    /// A local failure keeps the error it failed with, so a caller can match on
    /// the original variant rather than parse a message.
    #[tokio::test]
    async fn test_execute_async_failure_keeps_the_source_error() {
        let tmp_dir = tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let batch = record_batch!(("id", Int32, (0..512).collect::<Vec<_>>())).unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();
        table
            .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
            .execute()
            .await
            .unwrap();

        let job = table
            .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
            .replace(false)
            .execute_async()
            .await
            .unwrap();

        let crate::Error::JobFailed { failure, .. } = job.wait().await.unwrap_err() else {
            panic!("a failed job reports JobFailed");
        };
        let source = failure.source.expect("a local failure carries its error");
        assert_eq!(
            failure.message.as_deref(),
            Some(source.to_string()).as_deref()
        );
        // Nothing local can report these, so they must be absent rather than invented.
        assert!(failure.phase.is_none());
        assert!(failure.retryable.is_none());
    }

    /// Every waiter sees the cancellation, including ones that were already
    /// waiting when the cancel landed.
    #[tokio::test]
    async fn test_execute_async_job_reports_cancellation_to_every_waiter() {
        let tmp_dir = tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let batch = record_batch!(("id", Int32, (0..512).collect::<Vec<_>>())).unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();

        let job = Arc::new(
            table
                .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
                .execute_async()
                .await
                .unwrap(),
        );
        // Cancel before yielding, so the build cannot have started and the
        // outcome is always the cancellation.
        job.cancel().await.unwrap();

        let waiters = (0..2)
            .map(|_| {
                let job = job.clone();
                tokio::spawn(async move { job.wait().await })
            })
            .collect::<Vec<_>>();
        for waiter in waiters {
            match waiter.await.unwrap() {
                Err(crate::Error::JobCancelled { .. }) => {}
                other => panic!("expected the cancellation, got {other:?}"),
            }
        }
        match job.wait().await {
            Err(crate::Error::JobCancelled { .. }) => {}
            other => panic!("expected the cancellation, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_execute_async_job_cancel_stops_local_build() {
        let tmp_dir = tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let batch = record_batch!(("id", Int32, (0..512).collect::<Vec<_>>())).unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();

        let job = table
            .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
            .execute_async()
            .await
            .unwrap();
        job.cancel().await.unwrap();
        match job.wait().await {
            Err(crate::Error::JobCancelled { .. }) => {}
            // The build may finish before the abort lands.
            Ok(()) => {}
            other => panic!("unexpected job outcome: {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_ivf_pq_uses_default_partition_size_for_num_partitions() {
        use crate::index::vector::IvfPqIndexBuilder;

        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let conn = connect(uri).execute().await.unwrap();

        const PARTITION_SIZE: usize = 8192;
        let num_rows = PARTITION_SIZE * 2;
        let dimension = 8usize;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "embeddings",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                dimension as i32,
            ),
            false,
        )]));

        let float_arr =
            Float32Array::from_iter_values((0..(num_rows * dimension)).map(|v| v as f32));
        let vectors = Arc::new(create_fixed_size_list(float_arr, dimension as i32).unwrap());
        let batch = RecordBatch::try_new(schema.clone(), vec![vectors]).unwrap();

        let table = conn.create_table("test", batch).execute().await.unwrap();
        let native_table = table.as_native().unwrap();
        let builder = IvfPqIndexBuilder::default();
        table
            .create_index(&["embeddings"], Index::IvfPq(builder))
            .execute()
            .await
            .unwrap();
        table
            .wait_for_index(&["embeddings_idx"], std::time::Duration::from_secs(30))
            .await
            .unwrap();

        use lance::index::DatasetIndexInternalExt;
        use lance::index::vector::ivf::v2::IvfPq as LanceIvfPq;
        use lance_index::metrics::NoOpMetricsCollector;
        use lance_index::vector::VectorIndex as LanceVectorIndex;

        let indices = native_table.load_indices().await.unwrap();
        let index_uuid = uuid::Uuid::parse_str(&indices[0].index_uuid).unwrap();

        let dataset_guard = native_table.dataset.get().await.unwrap();
        let dataset = (*dataset_guard).clone();
        drop(dataset_guard);

        let lance_index = dataset
            .open_vector_index("embeddings", &index_uuid, &NoOpMetricsCollector)
            .await
            .unwrap();
        let ivf_index = lance_index
            .as_any()
            .downcast_ref::<LanceIvfPq>()
            .expect("expected IvfPq index");
        let partition_count = ivf_index.ivf_model().num_partitions();

        let expected_partitions = num_rows / PARTITION_SIZE;
        assert_eq!(partition_count, expected_partitions);
    }

    #[tokio::test]
    async fn test_create_index_ivf_hnsw_sq() {
        use std::iter::repeat_with;

        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let conn = connect(uri).execute().await.unwrap();

        let dimension = 16;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "embeddings",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                dimension,
            ),
            false,
        )]));

        let float_arr = Float32Array::from(
            repeat_with(rand::random::<f32>)
                .take(512 * dimension as usize)
                .collect::<Vec<f32>>(),
        );

        let vectors = Arc::new(create_fixed_size_list(float_arr, dimension).unwrap());
        let batch = RecordBatch::try_new(schema.clone(), vec![vectors.clone()]).unwrap();

        let table = conn.create_table("test", batch).execute().await.unwrap();

        let stats = table.index_stats("my_index").await.unwrap();
        assert!(stats.is_none());

        let index = IvfHnswSqIndexBuilder::default();
        table
            .create_index(&["embeddings"], Index::IvfHnswSq(index))
            .execute()
            .await
            .unwrap();

        let index_configs = table.list_indices().await.unwrap();
        assert_eq!(index_configs.len(), 1);
        let index = index_configs.into_iter().next().unwrap();
        assert_eq!(index.index_type, crate::index::IndexType::IvfHnswSq);
        assert_eq!(index.columns, vec!["embeddings".to_string()]);
        assert_eq!(table.count_rows(None).await.unwrap(), 512);
        assert_eq!(table.name(), "test");

        let indices = table.as_native().unwrap().load_indices().await.unwrap();
        let index_name = &indices[0].index_name;
        let stats = table.index_stats(index_name).await.unwrap().unwrap();
        assert_eq!(stats.num_indexed_rows, 512);
        assert_eq!(stats.num_unindexed_rows, 0);
        assert_eq!(stats.distance_type, Some(crate::DistanceType::L2));
    }

    #[tokio::test]
    async fn test_ivf_hnsw_sq_merge_preserves_shuffled_row_order() {
        use lance::index::vector::builder::IvfIndexBuilder;
        use lance_core::{ROW_ID, ROW_ID_FIELD, cache::LanceCache};
        use lance_encoding::decoder::{DecoderPlugins, FilterExpression};
        use lance_file::reader::{FileReader, FileReaderOptions};
        use lance_index::INDEX_AUXILIARY_FILE_NAME;
        use lance_index::vector::hnsw::{HNSW, builder::HnswBuildParams};
        use lance_index::vector::ivf::IvfBuildParams;
        use lance_index::vector::sq::{ScalarQuantizer, builder::SQBuildParams};
        use lance_io::ReadBatchParams;
        use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
        use lance_io::storage::Storage;
        use lance_io::stream::RecordBatchStreamAdapter;
        use lance_io::utils::CachedFileSize;

        const NUM_ROWS: usize = 64;
        const DIMENSION: i32 = 16;

        let tmp_dir = tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let vector_field = Field::new(
            "embeddings",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                DIMENSION,
            ),
            false,
        );
        let values = Float32Array::from_iter_values(
            (0..NUM_ROWS * DIMENSION as usize).map(|value| (value % 97) as f32),
        );
        let vectors = Arc::new(create_fixed_size_list(values, DIMENSION).unwrap());
        let table_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![vector_field.clone()])),
            vec![vectors.clone()],
        )
        .unwrap();
        let table = conn
            .create_table("test", table_batch)
            .execute()
            .await
            .unwrap();

        let dataset_guard = table.as_native().unwrap().dataset.get().await.unwrap();
        let dataset = (*dataset_guard).clone();
        drop(dataset_guard);

        // Descending row IDs are a small sentinel for the removed merge-time
        // sort. The old sort reordered this batch and used FixedSizeList::take,
        // which overflowed for the large partitions reported in #3126.
        let expected_row_ids = (0..NUM_ROWS as u64).rev().collect::<Vec<_>>();
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![ROW_ID_FIELD.clone(), vector_field])),
            vec![
                Arc::new(UInt64Array::from(expected_row_ids.clone())),
                vectors,
            ],
        )
        .unwrap();
        let input = RecordBatchStreamAdapter::new(
            input_batch.schema(),
            futures::stream::iter(vec![Ok(input_batch)]),
        );

        let index_dir = dataset.indices_dir().join(uuid::Uuid::new_v4().to_string());
        let mut builder = IvfIndexBuilder::<HNSW, ScalarQuantizer>::new(
            dataset,
            "embeddings".to_string(),
            index_dir.clone(),
            lance_linalg::distance::DistanceType::L2,
            Box::new(OrderPreservingShuffler),
            Some(IvfBuildParams::new(1)),
            Some(SQBuildParams::default()),
            HnswBuildParams::default(),
            None,
        )
        .unwrap();
        builder.shuffle_data_input(Some(input));
        builder.build().await.unwrap();

        let object_store = Arc::new(Storage::local());
        let scheduler = ScanScheduler::new(object_store, SchedulerConfig::default_for_testing());
        let auxiliary_path = index_dir.join(INDEX_AUXILIARY_FILE_NAME);
        let reader = FileReader::try_open(
            scheduler
                .open_file(&auxiliary_path, &CachedFileSize::unknown())
                .await
                .unwrap(),
            None,
            Arc::<DecoderPlugins>::default(),
            &LanceCache::no_cache(),
            FileReaderOptions::default(),
        )
        .await
        .unwrap();
        let batches = reader
            .read_stream(
                ReadBatchParams::RangeFull,
                u32::MAX,
                1,
                FilterExpression::no_filter(),
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let stored_row_ids = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name(ROW_ID)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect::<Vec<_>>();

        assert_eq!(stored_row_ids, expected_row_ids);
    }

    #[tokio::test]
    async fn test_create_index_ivf_hnsw_pq() {
        use std::iter::repeat_with;

        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let conn = connect(uri).execute().await.unwrap();

        let dimension = 16;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "embeddings",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                dimension,
            ),
            false,
        )]));

        let float_arr = Float32Array::from(
            repeat_with(rand::random::<f32>)
                .take(512 * dimension as usize)
                .collect::<Vec<f32>>(),
        );

        let vectors = Arc::new(create_fixed_size_list(float_arr, dimension).unwrap());
        let batch = RecordBatch::try_new(schema.clone(), vec![vectors.clone()]).unwrap();

        let table = conn.create_table("test", batch).execute().await.unwrap();
        let stats = table.index_stats("my_index").await.unwrap();
        assert!(stats.is_none());

        let index = IvfHnswPqIndexBuilder::default();
        table
            .create_index(&["embeddings"], Index::IvfHnswPq(index))
            .execute()
            .await
            .unwrap();
        table
            .wait_for_index(&["embeddings_idx"], Duration::from_millis(10))
            .await
            .unwrap();
        let index_configs = table.list_indices().await.unwrap();
        assert_eq!(index_configs.len(), 1);
        let index = index_configs.into_iter().next().unwrap();
        assert_eq!(index.index_type, crate::index::IndexType::IvfHnswPq);
        assert_eq!(index.columns, vec!["embeddings".to_string()]);
        assert_eq!(table.count_rows(None).await.unwrap(), 512);
        assert_eq!(table.name(), "test");

        let indices: Vec<crate::index::vector::VectorIndex> =
            table.as_native().unwrap().load_indices().await.unwrap();
        let index_name = &indices[0].index_name;
        let stats = table.index_stats(index_name).await.unwrap().unwrap();
        assert_eq!(stats.num_indexed_rows, 512);
        assert_eq!(stats.num_unindexed_rows, 0);
        assert_eq!(stats.distance_type, Some(crate::DistanceType::L2));
    }

    #[tokio::test]
    async fn test_create_index_ivf_hnsw_flat() {
        use std::iter::repeat_with;

        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let conn = connect(uri).execute().await.unwrap();

        let dimension = 16;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "embeddings",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                dimension,
            ),
            false,
        )]));

        let float_arr = Float32Array::from(
            repeat_with(rand::random::<f32>)
                .take(512 * dimension as usize)
                .collect::<Vec<f32>>(),
        );

        let vectors = Arc::new(create_fixed_size_list(float_arr, dimension).unwrap());
        let batch = RecordBatch::try_new(schema.clone(), vec![vectors.clone()]).unwrap();

        let table = conn.create_table("test", batch).execute().await.unwrap();

        let index = IvfHnswFlatIndexBuilder::default();
        table
            .create_index(&["embeddings"], Index::IvfHnswFlat(index))
            .execute()
            .await
            .unwrap();

        let index_configs = table.list_indices().await.unwrap();
        assert_eq!(index_configs.len(), 1);
        let index = index_configs.into_iter().next().unwrap();
        assert_eq!(index.index_type, crate::index::IndexType::IvfHnswFlat);
        assert_eq!(index.columns, vec!["embeddings".to_string()]);
        assert_eq!(table.count_rows(None).await.unwrap(), 512);
        let stats = table.index_stats(&index.name).await.unwrap().unwrap();
        assert_eq!(stats.num_indexed_rows, 512);
        assert_eq!(stats.num_unindexed_rows, 0);
        assert_eq!(stats.distance_type, Some(crate::DistanceType::L2));
    }

    #[rstest::rstest]
    #[case("Customer lookup", false)]
    #[case("Customer lookup", true)]
    #[case("café_idx", false)]
    #[case("café_idx", true)]
    #[tokio::test]
    async fn test_custom_index_names_preserve_exist_ok(
        #[case] name: &str,
        #[case] background: bool,
    ) {
        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(("i", Int32, [1])).unwrap();
        let table = conn
            .create_table("my_table", batch)
            .execute()
            .await
            .unwrap();

        let builder = table
            .create_index(&["i"], Index::Auto)
            .name(name.to_string())
            .exist_ok(true);
        if background {
            builder.execute_async().await.unwrap().wait().await.unwrap();
        } else {
            builder.execute().await.unwrap();
        }
        let indices = table.list_indices().await.unwrap();
        assert_eq!(indices.len(), 1);
        assert_eq!(indices[0].name, name);
        let version = table.version().await.unwrap();
        let identity = indices[0].index_uuid.clone();
        // A second call with a different definition must preserve the index.
        let builder = table
            .create_index(&["i"], Index::Bitmap(Default::default()))
            .name(name.to_string())
            .exist_ok(true);
        if background {
            builder.execute_async().await.unwrap().wait().await.unwrap();
        } else {
            builder.execute().await.unwrap();
        }
        assert_eq!(table.version().await.unwrap(), version);
        let indices = table.list_indices().await.unwrap();
        assert_eq!(indices[0].index_uuid, identity);
        assert_eq!(indices[0].index_type, crate::index::IndexType::BTree);
        assert!(table.index_stats(name).await.unwrap().is_some());
        table.drop_index(name).await.unwrap();
        assert!(table.list_indices().await.unwrap().is_empty());
        assert_eq!(table.count_rows(None).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn test_drop_index_with_legacy_index_names() {
        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(("i", Int32, [1])).unwrap();
        let table = conn
            .create_table("my_table", batch)
            .execute()
            .await
            .unwrap();
        let native = table.as_native().unwrap();
        let params = lance_index::scalar::ScalarIndexParams::for_builtin(
            lance_index::scalar::BuiltinIndexType::BTree,
        );

        for name in [".", "..", "old/index", "old\\index"] {
            // Simulate an index written before LanceDB validated custom names.
            let mut dataset = (*native.dataset.get().await.unwrap()).clone();
            dataset
                .create_index_builder(&["i"], lance_index::IndexType::Scalar, &params)
                .name(name.to_string())
                .await
                .unwrap();
            native.dataset.update(dataset);

            assert_eq!(table.list_indices().await.unwrap()[0].name, name);
            table.drop_index(name).await.unwrap();
            assert!(table.list_indices().await.unwrap().is_empty());
            assert_eq!(table.count_rows(None).await.unwrap(), 1);
        }
    }

    #[tokio::test]
    async fn test_create_btree_on_binary() {
        let conn = connect("memory://").execute().await.unwrap();
        let batch = RecordBatch::try_from_iter([
            (
                "bytes",
                Arc::new(BinaryArray::from(vec![b"aa".as_slice(), b"zz".as_slice()])) as ArrayRef,
            ),
            (
                "large_bytes",
                Arc::new(LargeBinaryArray::from(vec![
                    b"aa".as_slice(),
                    b"zz".as_slice(),
                ])) as ArrayRef,
            ),
            (
                "large_text",
                Arc::new(LargeStringArray::from(vec!["aa", "zz"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let table = conn
            .create_table("binary_table", batch)
            .execute()
            .await
            .unwrap();

        for (column, filter) in [
            ("bytes", "bytes = X'6161'"),
            ("large_bytes", "large_bytes = X'6161'"),
            ("large_text", "large_text = 'aa'"),
        ] {
            for index in [Index::BTree(Default::default()), Index::Auto] {
                table
                    .create_index(&[column.to_uppercase()], index)
                    .execute()
                    .await
                    .unwrap();
                let stats = table
                    .index_stats(&format!("{column}_idx"))
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(stats.index_type, crate::index::IndexType::BTree);
                assert_eq!(stats.num_indexed_rows, 2);
            }
            assert_eq!(table.count_rows(Some(filter.to_string())).await.unwrap(), 1);
        }
    }

    #[tokio::test]
    async fn test_create_btree_and_zonemap_reject_null_type() {
        let conn = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Null, true)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(NullArray::new(2))]).unwrap();
        let table = conn
            .create_table("null_values", batch)
            .execute()
            .await
            .unwrap();

        for index in [
            Index::BTree(Default::default()),
            Index::ZoneMap(Default::default()),
            Index::Auto,
        ] {
            let error = table
                .create_index(&["value"], index)
                .execute()
                .await
                .unwrap_err();
            assert!(error.to_string().contains("data type Null"), "{error}");
        }

        assert_eq!(
            table
                .count_rows(Some("value IS NULL".into()))
                .await
                .unwrap(),
            2
        );
    }

    #[tokio::test]
    async fn test_index_domain_per_index() {
        use crate::database::listing::OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS;

        let conn = connect("memory://").execute().await.unwrap();
        for (stable, btree_domain) in [(false, IndexDomain::RowId), (true, IndexDomain::RowAddress)]
        {
            let batch = record_batch!(("id", Int32, [1, 2]), ("value", Int32, [3, 4])).unwrap();
            let table = conn
                .create_table(format!("domains_{stable}"), batch)
                .storage_option(OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS, stable.to_string())
                .execute()
                .await
                .unwrap();
            table
                .create_index(&["id"], Index::Auto)
                .execute()
                .await
                .unwrap();
            table
                .create_index(&["value"], Index::ZoneMap(ZoneMapIndexBuilder::default()))
                .execute()
                .await
                .unwrap();

            let indices = table.list_indices().await.unwrap();
            assert_eq!(indices.len(), 2);
            for (name, domain) in [
                ("id_idx", btree_domain),
                ("value_idx", IndexDomain::RowAddress),
            ] {
                let config = indices.iter().find(|idx| idx.name == name).unwrap();
                let stats = table.index_stats(name).await.unwrap().unwrap();
                assert_eq!(config.index_domain, Some(domain));
                assert_eq!(stats.index_domain, Some(domain));
            }
        }
    }

    #[tokio::test]
    async fn test_create_scalar_index() {
        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(("i", Int32, [1])).unwrap();
        let table = conn
            .create_table("my_table", batch.clone())
            .execute()
            .await
            .unwrap();

        // Can create an index on a scalar column (will default to btree)
        table
            .create_index(&["i"], Index::Auto)
            .execute()
            .await
            .unwrap();
        table
            .wait_for_index(&["i_idx"], Duration::from_millis(10))
            .await
            .unwrap();
        let index_configs = table.list_indices().await.unwrap();
        assert_eq!(index_configs.len(), 1);
        let index = index_configs.into_iter().next().unwrap();
        assert_eq!(index.index_type, crate::index::IndexType::BTree);
        assert_eq!(index.columns, vec!["i".to_string()]);

        // Can also specify btree
        table
            .create_index(&["i"], Index::BTree(BTreeIndexBuilder::default()))
            .execute()
            .await
            .unwrap();

        let index_configs = table.list_indices().await.unwrap();
        assert_eq!(index_configs.len(), 1);
        let index = index_configs.into_iter().next().unwrap();
        assert_eq!(index.index_type, crate::index::IndexType::BTree);
        assert_eq!(index.columns, vec!["i".to_string()]);

        // The richer metadata surfaced from describe_indices should be populated.
        assert!(index.index_uuid.is_some());
        assert!(index.type_url.is_some());
        assert_eq!(index.num_segments, Some(1));
        assert_eq!(index.num_indexed_rows, Some(1));
        assert_eq!(index.num_unindexed_rows, Some(0));
        assert!(index.created_at.is_some());
        assert!(index.size_bytes.is_some());
        assert!(index.index_version.is_some());
        assert!(index.index_details.is_some());

        let indices = table.as_native().unwrap().load_indices().await.unwrap();
        let index_name = &indices[0].index_name;
        let stats = table.index_stats(index_name).await.unwrap().unwrap();
        assert_eq!(stats.num_indexed_rows, 1);
        assert_eq!(stats.num_unindexed_rows, 0);
        assert_eq!(stats.index_type, crate::index::IndexType::BTree);
        assert_eq!(stats.distance_type, None);

        // Rows added after the index was built appear as unindexed.
        let new_batch = record_batch!(("i", Int32, [2])).unwrap();
        table.add(new_batch).execute().await.unwrap();
        let stats = table.index_stats(index_name).await.unwrap().unwrap();
        assert_eq!(stats.num_indexed_rows, 1);
        assert_eq!(stats.num_unindexed_rows, 1);
    }

    #[tokio::test]
    async fn test_create_fm_index() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from(vec!["hello world"]))],
        )
        .unwrap();
        let conn = ConnectBuilder::new(uri).execute().await.unwrap();
        let table = conn
            .create_table("my_table", batch.clone())
            .execute()
            .await
            .unwrap();

        table
            .create_index(&["text"], Index::Fm(FmIndexBuilder::default()))
            .execute()
            .await
            .unwrap();
        table
            .wait_for_index(&["text_idx"], Duration::from_millis(10))
            .await
            .unwrap();

        let index_configs = table.list_indices().await.unwrap();
        assert_eq!(index_configs.len(), 1);
        let index = index_configs.into_iter().next().unwrap();
        assert_eq!(index.index_type, crate::index::IndexType::Fm);
        assert_eq!(index.columns, vec!["text".to_string()]);

        let count = table
            .query()
            .only_if("contains(text, 'world')")
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>();
        assert_eq!(count, 1);

        let stats = table.index_stats("text_idx").await.unwrap().unwrap();
        assert_eq!(stats.num_indexed_rows, 1);
        assert_eq!(stats.num_unindexed_rows, 0);
        assert_eq!(stats.index_type, crate::index::IndexType::Fm);
        assert_eq!(stats.distance_type, None);
    }

    #[tokio::test]
    async fn test_create_zonemap_index() {
        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(("i", Int32, [1, 2, 3, 4, 5])).unwrap();
        let table = conn
            .create_table("zonemap_table", batch)
            .execute()
            .await
            .unwrap();

        table
            .create_index(&["i"], Index::ZoneMap(ZoneMapIndexBuilder::default()))
            .execute()
            .await
            .unwrap();
        table
            .wait_for_index(&["i_idx"], Duration::from_millis(10))
            .await
            .unwrap();

        let index_configs = table.list_indices().await.unwrap();
        assert_eq!(index_configs.len(), 1);
        let index = index_configs.into_iter().next().unwrap();
        assert_eq!(index.index_type, crate::index::IndexType::ZoneMap);
        assert_eq!(index.columns, vec!["i".to_string()]);

        let count = table
            .query()
            .only_if("i >= 2 AND i < 5")
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>();
        assert_eq!(count, 3);

        let stats = table.index_stats("i_idx").await.unwrap().unwrap();
        assert_eq!(stats.num_indexed_rows, 5);
        assert_eq!(stats.num_unindexed_rows, 0);
        assert_eq!(stats.index_type, crate::index::IndexType::ZoneMap);
        assert_eq!(stats.distance_type, None);
    }

    #[tokio::test]
    async fn test_create_zonemap_index_on_wider_scalar_types() {
        let conn = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("large_text", DataType::LargeUtf8, true),
            Field::new("binary", DataType::Binary, true),
            Field::new("large_binary", DataType::LargeBinary, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(LargeStringArray::from(vec![
                    Some("alpha"),
                    None,
                    Some("omega"),
                ])) as ArrayRef,
                Arc::new(BinaryArray::from(vec![
                    Some(b"aa".as_slice()),
                    None,
                    Some(b"zz".as_slice()),
                ])) as ArrayRef,
                Arc::new(LargeBinaryArray::from(vec![
                    Some(b"left".as_slice()),
                    None,
                    Some(b"right".as_slice()),
                ])) as ArrayRef,
            ],
        )
        .unwrap();
        let table = conn
            .create_table("zonemap_wider_scalar_table", batch)
            .execute()
            .await
            .unwrap();

        for column in ["large_text", "binary", "large_binary"] {
            table
                .create_index(&[column], Index::ZoneMap(ZoneMapIndexBuilder::default()))
                .execute()
                .await
                .unwrap();
            let index_name = format!("{column}_idx");
            table
                .wait_for_index(&[&index_name], Duration::from_millis(10))
                .await
                .unwrap();
        }

        let index_configs = table.list_indices().await.unwrap();
        assert_eq!(index_configs.len(), 3);
        for index in index_configs {
            assert_eq!(index.index_type, crate::index::IndexType::ZoneMap);
        }

        let null_count = table
            .query()
            .only_if("large_text IS NULL")
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>();
        assert_eq!(null_count, 1);
    }

    #[tokio::test]
    async fn test_create_btree_index_on_large_utf8() {
        let conn = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("explicit", DataType::LargeUtf8, true),
            Field::new("auto", DataType::LargeUtf8, true),
        ]));
        let values = || {
            Arc::new(LargeStringArray::from(vec![
                Some("alpha"),
                None,
                Some("omega"),
                Some("alpha"),
            ])) as ArrayRef
        };
        let batch = RecordBatch::try_new(schema, vec![values(), values()]).unwrap();
        let table = conn
            .create_table("large_utf8_btree_table", batch)
            .execute()
            .await
            .unwrap();

        table
            .create_index(&["explicit"], Index::BTree(BTreeIndexBuilder::default()))
            .execute()
            .await
            .unwrap();
        // Auto picks BTree for string columns, so LargeUtf8 must get one too.
        table
            .create_index(&["auto"], Index::Auto)
            .execute()
            .await
            .unwrap();
        table
            .wait_for_index(&["explicit_idx", "auto_idx"], Duration::from_millis(10))
            .await
            .unwrap();

        let index_configs = table.list_indices().await.unwrap();
        assert_eq!(index_configs.len(), 2);
        for index in index_configs {
            assert_eq!(index.index_type, crate::index::IndexType::BTree);
        }

        for column in ["explicit", "auto"] {
            for (filter, expected_rows) in [
                (format!("{column} = 'alpha'"), 2),
                (format!("{column} > 'beta'"), 1),
                (format!("{column} IS NULL"), 1),
            ] {
                let query = table.query().only_if(filter.as_str());
                let plan = query.explain_plan(false).await.unwrap();
                assert!(plan.contains("ScalarIndexQuery"), "{filter}: {plan}");
                let num_rows = query
                    .execute()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap()
                    .iter()
                    .map(|b| b.num_rows())
                    .sum::<usize>();
                assert_eq!(num_rows, expected_rows, "{filter}");
            }
        }
    }

    #[tokio::test]
    async fn test_create_builtin_scalar_index() {
        for (index, index_type, predicate, invalid_column) in [
            (
                Index::NGram(Default::default()),
                crate::index::IndexType::NGram,
                "contains(text, 'abc')",
                "id",
            ),
            (
                Index::BloomFilter(Default::default()),
                crate::index::IndexType::BloomFilter,
                "text = 'abc'",
                "flag",
            ),
            (
                Index::BloomFilter(
                    crate::index::scalar::BloomFilterIndexBuilder::default()
                        .number_of_items(2)
                        .unwrap()
                        .probability(0.01)
                        .unwrap(),
                ),
                crate::index::IndexType::BloomFilter,
                "text = 'abc'",
                "flag",
            ),
        ] {
            let conn = connect("memory://").execute().await.unwrap();
            let batch = record_batch!(
                ("id", Int32, [1, 2, 3, 4]),
                ("text", Utf8, [Some("abc"), Some("xyz"), None, Some("")]),
                ("flag", Boolean, [true, false, true, false])
            )
            .unwrap();
            let table = conn
                .create_table("scalar", batch.clone())
                .execute()
                .await
                .unwrap();
            table.add(batch).execute().await.unwrap();

            table
                .create_index(&["text"], index.clone())
                .name("text_search".into())
                .train(false)
                .execute()
                .await
                .unwrap();
            assert_eq!(
                table.list_indices().await.unwrap()[0].index_type,
                index_type
            );
            assert!(
                table
                    .create_index(&["text"], index.clone())
                    .name("text_search".into())
                    .replace(false)
                    .execute()
                    .await
                    .is_err()
            );
            table
                .create_index(&["text"], index.clone())
                .name("text_search".into())
                .execute()
                .await
                .unwrap();

            let stats = table.index_stats("text_search").await.unwrap().unwrap();
            assert_eq!(stats.index_type, index_type);
            assert_eq!(stats.num_indexed_rows, 8);
            if let Index::BloomFilter(params) = &index {
                let expected = serde_json::to_value(params).unwrap();
                let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
                let stats: serde_json::Value =
                    serde_json::from_str(&dataset.index_statistics("text_search").await.unwrap())
                        .unwrap();
                for (key, value) in expected.as_object().unwrap() {
                    assert_eq!(&stats["indices"][0][key], value);
                }
            }
            for (filter, expected_rows) in [(predicate, 2), ("text IS NULL", 2), ("text = ''", 2)] {
                let query = table.query().only_if(filter);
                let plan = query.explain_plan(false).await.unwrap();
                if filter == predicate {
                    assert!(plan.contains("ScalarIndexQuery"), "{plan}");
                }
                let batches = query
                    .execute()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                assert_eq!(
                    batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    expected_rows
                );
            }
            let error = table
                .create_index(&[invalid_column], index)
                .execute()
                .await
                .unwrap_err();
            assert!(
                error.to_string().to_lowercase().contains(
                    if index_type == crate::index::IndexType::NGram {
                        "ngram"
                    } else {
                        "bloom"
                    }
                ),
                "{error}"
            );
        }
    }

    /// Lance's built-in plugins, created by name through the generic path, are
    /// listed with the same type as their dedicated builders and serve filters.
    #[tokio::test]
    async fn test_create_plugin_index() {
        use crate::index::IndexType;
        use crate::index::scalar::PluginIndexBuilder;

        for (name, params, column, index_type, predicate, expected_rows) in [
            (
                "ZoneMap",
                None,
                "id",
                IndexType::ZoneMap,
                "id >= 2 AND id < 4",
                2,
            ),
            (
                "bloomfilter",
                Some(serde_json::json!({"number_of_items": 2, "probability": 0.01})),
                "text",
                IndexType::BloomFilter,
                "text = 'abc'",
                1,
            ),
            ("BTREE", None, "id", IndexType::BTree, "id = 3", 1),
        ] {
            let conn = connect("memory://").execute().await.unwrap();
            let batch = record_batch!(
                ("id", Int32, [1, 2, 3, 4]),
                ("text", Utf8, [Some("abc"), Some("xyz"), None, Some("")])
            )
            .unwrap();
            let table = conn.create_table("plugin", batch).execute().await.unwrap();

            let mut plugin = PluginIndexBuilder::new(name).unwrap();
            if let Some(params) = params.clone() {
                plugin = plugin.params(params).unwrap();
            }
            table
                .create_index(&[column], Index::Plugin(plugin))
                .name("plugin_idx".into())
                .execute()
                .await
                .unwrap();

            let indices = table.list_indices().await.unwrap();
            assert_eq!(indices.len(), 1);
            assert_eq!(indices[0].index_type, index_type, "{name}");
            assert_eq!(indices[0].columns, [column]);
            let stats = table.index_stats("plugin_idx").await.unwrap().unwrap();
            assert_eq!(stats.index_type, index_type);
            assert_eq!(stats.num_indexed_rows, 4);

            // Lance trained the plugin with the given params, not its defaults.
            if let Some(params) = params {
                let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
                let stats: serde_json::Value =
                    serde_json::from_str(&dataset.index_statistics("plugin_idx").await.unwrap())
                        .unwrap();
                for (key, value) in params.as_object().unwrap() {
                    assert_eq!(&stats["indices"][0][key], value, "{key}");
                }
            }

            let query = table.query().only_if(predicate);
            let plan = query.explain_plan(false).await.unwrap();
            assert!(plan.contains("ScalarIndexQuery"), "{name}: {plan}");
            let batches = query
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(
                batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                expected_rows,
                "{name}"
            );
        }
    }

    /// A plugin LanceDB has no type for is listed as `Custom` with the name
    /// the plugin reports.
    #[tokio::test]
    async fn test_create_plugin_index_without_lancedb_type_is_listed_as_custom() {
        use crate::index::IndexType;
        use crate::index::scalar::PluginIndexBuilder;

        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!((
            "value",
            Utf8,
            ["alpha beta", "beta gamma", "gamma delta", "delta alpha"]
        ))
        .unwrap();
        let table = conn.create_table("custom", batch).execute().await.unwrap();
        table
            .create_index(
                &["value"],
                Index::Plugin(PluginIndexBuilder::new("MinHashLSH").unwrap()),
            )
            .execute()
            .await
            .unwrap();

        let indices = table.list_indices().await.unwrap();
        assert_eq!(indices.len(), 1);
        assert_eq!(
            indices[0].index_type,
            IndexType::Custom("MinHashLsh".into())
        );
        assert_eq!(indices[0].index_type.to_string(), "MinHashLsh");
        assert_eq!(indices[0].columns, ["value"]);
    }

    /// Lance's errors for an unknown plugin, a column the plugin cannot index
    /// and params the plugin rejects reach the caller, through both execute
    /// paths, and leave no index behind.
    #[tokio::test]
    async fn test_create_plugin_index_errors() {
        use crate::index::scalar::PluginIndexBuilder;

        let conn = connect("memory://").execute().await.unwrap();
        let batch =
            record_batch!(("id", Int32, [1, 2, 3]), ("text", Utf8, ["a", "b", "c"])).unwrap();
        let table = conn.create_table("errors", batch).execute().await.unwrap();

        let plugin = |name: &str| PluginIndexBuilder::new(name).unwrap();
        for (column, index, expected) in [
            (
                "id",
                plugin("NoSuchPlugin"),
                "No scalar index plugin found for name 'nosuchplugin'",
            ),
            ("id", plugin("ngram"), "ngram"),
            (
                "text",
                plugin("bloomfilter")
                    .params(serde_json::json!({"number_of_items": "many"}))
                    .unwrap(),
                "invalid type: string \"many\", expected u64",
            ),
        ] {
            let error = table
                .create_index(&[column], Index::Plugin(index.clone()))
                .execute()
                .await
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .to_lowercase()
                    .contains(&expected.to_lowercase()),
                "{error}"
            );

            let error = table
                .create_index(&[column], Index::Plugin(index))
                .execute_async()
                .await
                .unwrap()
                .wait()
                .await
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .to_lowercase()
                    .contains(&expected.to_lowercase()),
                "{error}"
            );
        }
        assert!(table.list_indices().await.unwrap().is_empty());

        // A missing column is still caught before any build starts.
        assert!(
            table
                .create_index(&["missing"], Index::Plugin(plugin("zonemap")))
                .execute_async()
                .await
                .is_err()
        );
    }

    #[cfg(feature = "geo")]
    #[tokio::test]
    async fn test_create_rtree_index() {
        let points = StructArray::new(
            vec![
                Field::new("x", DataType::Float64, false),
                Field::new("y", DataType::Float64, false),
            ]
            .into(),
            vec![
                Arc::new(arrow_array::Float64Array::from(vec![0.0, 10.0, 0.0])),
                Arc::new(arrow_array::Float64Array::from(vec![0.0, 10.0, 0.0])),
            ],
            Some(arrow_buffer::NullBuffer::from(vec![true, true, false])),
        );
        let field = Field::new("geometry", points.data_type().clone(), true).with_metadata(
            std::collections::HashMap::from([
                ("ARROW:extension:name".into(), "geoarrow.point".into()),
                ("ARROW:extension:metadata".into(), "{}".into()),
            ]),
        );
        let batch =
            RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::new(points)])
                .unwrap();
        let conn = connect("memory://").execute().await.unwrap();
        let table = conn.create_table("spatial", batch).execute().await.unwrap();
        table
            .create_index(
                &["geometry"],
                Index::RTree(
                    crate::index::scalar::RTreeIndexBuilder::default()
                        .page_size(2)
                        .unwrap(),
                ),
            )
            .name("spatial_idx".into())
            .execute()
            .await
            .unwrap();
        let indices = table.list_indices().await.unwrap();
        assert_eq!(indices.len(), 1);
        assert_eq!(indices[0].index_type, crate::index::IndexType::RTree);
        let stats = table.index_stats("spatial_idx").await.unwrap().unwrap();
        assert_eq!(stats.index_type, crate::index::IndexType::RTree);
        assert_eq!(stats.num_indexed_rows, 3);
        let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
        let stats: serde_json::Value =
            serde_json::from_str(&dataset.index_statistics("spatial_idx").await.unwrap()).unwrap();
        assert_eq!(stats["indices"][0]["page_size"], 2);
        for predicate in [
            "ST_Intersects(geometry, ST_GeomFromText('POLYGON ((-1 -1, 1 -1, 1 1, -1 1, -1 -1))'))",
            "geometry IS NULL",
        ] {
            let query = table.query().only_if(predicate);
            let plan = query.explain_plan(false).await.unwrap();
            assert!(plan.contains("ScalarIndexQuery"), "{plan}");
            let batches = query
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        }
    }

    #[tokio::test]
    async fn test_create_index_nested_field_paths() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let conn = ConnectBuilder::new(uri).execute().await.unwrap();

        let num_rows = 512;
        let dimension = 8;

        let row_id = Arc::new(Int32Array::from_iter_values(0..num_rows)) as ArrayRef;
        let row_dash_id = Arc::new(Int32Array::from_iter_values(0..num_rows)) as ArrayRef;
        let top_user_id = Arc::new(Int32Array::from_iter_values(0..num_rows)) as ArrayRef;

        let metadata = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("user_id", DataType::Int32, false)),
            Arc::new(Int32Array::from_iter_values(0..num_rows)) as ArrayRef,
        )]));

        let mixed_case_metadata = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("userId", DataType::Int32, false)),
            Arc::new(Int32Array::from_iter_values(0..num_rows)) as ArrayRef,
        )]));

        let vector_values = arrow_array::Float32Array::from_iter_values(
            (0..num_rows * dimension).map(|v| v as f32),
        );
        let embeddings =
            Arc::new(create_fixed_size_list(vector_values, dimension).unwrap()) as ArrayRef;
        let image = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new(
                "embedding",
                embeddings.data_type().clone(),
                false,
            )),
            embeddings,
        )]));

        let payload = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("text", DataType::Utf8, false)),
            Arc::new(StringArray::from_iter_values(
                (0..num_rows).map(|i| format!("document {}", i)),
            )) as ArrayRef,
        )]));

        let meta_data = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("user-id", DataType::Int32, false)),
            Arc::new(Int32Array::from_iter_values(0..num_rows)) as ArrayRef,
        )]));

        let literal = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("a.b", DataType::Int32, false)),
            Arc::new(Int32Array::from_iter_values(0..num_rows)) as ArrayRef,
        )]));

        let schema = Arc::new(Schema::new(vec![
            Field::new("rowId", DataType::Int32, false),
            Field::new("row-id", DataType::Int32, false),
            Field::new("userId", DataType::Int32, false),
            Field::new("metadata", metadata.data_type().clone(), false),
            Field::new("MetaData", mixed_case_metadata.data_type().clone(), false),
            Field::new("image", image.data_type().clone(), false),
            Field::new("payload", payload.data_type().clone(), false),
            Field::new("meta-data", meta_data.data_type().clone(), false),
            Field::new("literal", literal.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                row_id,
                row_dash_id,
                top_user_id,
                metadata,
                mixed_case_metadata,
                image,
                payload,
                meta_data,
                literal,
            ],
        )
        .unwrap();

        let table = conn
            .create_table("nested_index_paths", batch)
            .execute()
            .await
            .unwrap();

        table
            .create_index(
                &["metadata.user_id"],
                Index::BTree(BTreeIndexBuilder::default()),
            )
            .name("metadata_user_id_idx".to_string())
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["rowId"], Index::BTree(BTreeIndexBuilder::default()))
            .name("row_id_idx".to_string())
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["`row-id`"], Index::BTree(BTreeIndexBuilder::default()))
            .name("row_dash_id_idx".to_string())
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["userId"], Index::BTree(BTreeIndexBuilder::default()))
            .name("top_user_id_idx".to_string())
            .execute()
            .await
            .unwrap();
        table
            .create_index(
                &["MetaData.userId"],
                Index::BTree(BTreeIndexBuilder::default()),
            )
            .name("mixed_case_metadata_user_id_idx".to_string())
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["image.embedding"], Index::Auto)
            .name("image_embedding_idx".to_string())
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["payload.text"], Index::FTS(Default::default()))
            .name("payload_text_idx".to_string())
            .execute()
            .await
            .unwrap();
        table
            .create_index(
                &["`meta-data`.`user-id`"],
                Index::BTree(BTreeIndexBuilder::default()),
            )
            .name("escaped_names_idx".to_string())
            .execute()
            .await
            .unwrap();
        table
            .create_index(
                &["literal.`a.b`"],
                Index::BTree(BTreeIndexBuilder::default()),
            )
            .name("literal_dot_idx".to_string())
            .execute()
            .await
            .unwrap();

        let mut index_configs = table.list_indices().await.unwrap();
        index_configs.sort_by(|left, right| left.name.cmp(&right.name));

        let indexed_columns = index_configs
            .iter()
            .map(|index| {
                (
                    index.name.as_str(),
                    index.columns.as_slice(),
                    index.index_type.clone(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            indexed_columns,
            vec![
                (
                    "escaped_names_idx",
                    &["`meta-data`.`user-id`".to_string()][..],
                    crate::index::IndexType::BTree,
                ),
                (
                    "image_embedding_idx",
                    &["image.embedding".to_string()][..],
                    crate::index::IndexType::IvfPq,
                ),
                (
                    "literal_dot_idx",
                    &["literal.`a.b`".to_string()][..],
                    crate::index::IndexType::BTree,
                ),
                (
                    "metadata_user_id_idx",
                    &["metadata.user_id".to_string()][..],
                    crate::index::IndexType::BTree,
                ),
                (
                    "mixed_case_metadata_user_id_idx",
                    &["MetaData.userId".to_string()][..],
                    crate::index::IndexType::BTree,
                ),
                (
                    "payload_text_idx",
                    &["payload.text".to_string()][..],
                    crate::index::IndexType::FTS,
                ),
                (
                    "row_dash_id_idx",
                    &["`row-id`".to_string()][..],
                    crate::index::IndexType::BTree,
                ),
                (
                    "row_id_idx",
                    &["rowId".to_string()][..],
                    crate::index::IndexType::BTree,
                ),
                (
                    "top_user_id_idx",
                    &["userId".to_string()][..],
                    crate::index::IndexType::BTree,
                ),
            ]
        );

        let vector_results = table
            .query()
            .nearest_to(&[0.0; 8])
            .unwrap()
            .column("image.embedding")
            .limit(1)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            vector_results
                .iter()
                .map(|batch| batch.num_rows())
                .sum::<usize>(),
            1
        );

        let default_vector_results = table
            .query()
            .nearest_to(&[0.0; 8])
            .unwrap()
            .limit(1)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            default_vector_results
                .iter()
                .map(|batch| batch.num_rows())
                .sum::<usize>(),
            1
        );

        let fts_results = table
            .query()
            .full_text_search(FullTextSearchQuery::new("document".to_string()))
            .limit(5)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(!fts_results.is_empty());

        let filtered_results = table
            .query()
            .only_if("metadata.user_id = 42")
            .limit(1)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            filtered_results
                .iter()
                .map(|batch| batch.num_rows())
                .sum::<usize>(),
            1
        );
    }

    #[tokio::test]
    async fn test_create_bitmap_index() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let conn = ConnectBuilder::new(uri).execute().await.unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("category", DataType::Utf8, true),
            Field::new("large_category", DataType::LargeUtf8, true),
            Field::new("is_active", DataType::Boolean, true),
            Field::new("data", DataType::Binary, true),
            Field::new("large_data", DataType::LargeBinary, true),
        ]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from_iter_values(0..100)),
                Arc::new(StringArray::from_iter_values(
                    (0..100).map(|i| format!("category_{}", i % 5)),
                )),
                Arc::new(LargeStringArray::from_iter_values(
                    (0..100).map(|i| format!("large_category_{}", i % 5)),
                )),
                Arc::new(BooleanArray::from_iter((0..100).map(|i| Some(i % 2 == 0)))),
                Arc::new(BinaryArray::from_iter_values(
                    (0_u32..100).map(|i| i.to_le_bytes()),
                )),
                Arc::new(LargeBinaryArray::from_iter_values(
                    (0_u32..100).map(|i| i.to_le_bytes()),
                )),
            ],
        )
        .unwrap();

        let table = conn
            .create_table("test_bitmap", batch.clone())
            .execute()
            .await
            .unwrap();

        // Create bitmap index on the "category" column
        table
            .create_index(&["category"], Index::Bitmap(Default::default()))
            .execute()
            .await
            .unwrap();

        // Create bitmap index on the "is_active" column
        table
            .create_index(&["is_active"], Index::Bitmap(Default::default()))
            .execute()
            .await
            .unwrap();

        // Create bitmap index on the "data" column
        table
            .create_index(&["data"], Index::Bitmap(Default::default()))
            .execute()
            .await
            .unwrap();

        // Create bitmap index on the "large_data" column
        table
            .create_index(&["large_data"], Index::Bitmap(Default::default()))
            .execute()
            .await
            .unwrap();

        // Create bitmap index on the "large_category" column
        table
            .create_index(&["large_category"], Index::Bitmap(Default::default()))
            .execute()
            .await
            .unwrap();

        // Verify the index was created
        let index_configs = table.list_indices().await.unwrap();
        assert_eq!(index_configs.len(), 5);

        // list_indices returns indices in alphabetical order by name
        let mut configs_iter = index_configs.into_iter();
        let index = configs_iter.next().unwrap();
        assert_eq!(index.index_type, crate::index::IndexType::Bitmap);
        assert_eq!(index.columns, vec!["category".to_string()]);

        let index = configs_iter.next().unwrap();
        assert_eq!(index.index_type, crate::index::IndexType::Bitmap);
        assert_eq!(index.columns, vec!["data".to_string()]);

        let index = configs_iter.next().unwrap();
        assert_eq!(index.index_type, crate::index::IndexType::Bitmap);
        assert_eq!(index.columns, vec!["is_active".to_string()]);

        let index = configs_iter.next().unwrap();
        assert_eq!(index.index_type, crate::index::IndexType::Bitmap);
        assert_eq!(index.columns, vec!["large_category".to_string()]);

        let index = configs_iter.next().unwrap();
        assert_eq!(index.index_type, crate::index::IndexType::Bitmap);
        assert_eq!(index.columns, vec!["large_data".to_string()]);

        let stats = table.index_stats("category_idx").await.unwrap().unwrap();
        assert_eq!(stats.num_indexed_rows, 100);
        assert_eq!(stats.num_unindexed_rows, 0);
        assert_eq!(stats.index_type, crate::index::IndexType::Bitmap);
        assert_eq!(stats.distance_type, None);
    }

    #[tokio::test]
    async fn test_create_bitmap_index_rejects_lance_json() {
        let conn = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![lance_arrow::json::json_field(
            "metadata", true,
        )]));
        let table = conn
            .create_empty_table("json_bitmap", schema)
            .execute()
            .await
            .unwrap();

        let err = table
            .create_index(&["metadata"], Index::Bitmap(Default::default()))
            .execute()
            .await
            .expect_err("a whole-document lance.json field must not support a bitmap index");
        let message = err.to_string();
        assert!(
            message.contains("lance.json"),
            "unexpected error: {message}"
        );
        assert!(
            message.contains("JSON-path scalar index"),
            "unexpected error: {message}"
        );
        assert!(message.contains("FTS"), "unexpected error: {message}");
    }

    #[tokio::test]
    async fn test_create_label_list_index() {
        let conn = connect("memory://").execute().await.unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "tags",
                DataType::List(Field::new("item", DataType::Utf8, true).into()),
                true,
            ),
        ]));

        const TAGS: [&str; 3] = ["cat", "dog", "fish"];

        let values_builder = StringBuilder::new();
        let mut builder = ListBuilder::new(values_builder);
        for i in 0..120 {
            builder.values().append_value(TAGS[i % 3]);
            if i % 3 == 0 {
                builder.append(true)
            }
        }
        let tags = Arc::new(builder.finish());

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from_iter_values(0..40)), tags],
        )
        .unwrap();

        let table = conn
            .create_table("test_bitmap", batch.clone())
            .execute()
            .await
            .unwrap();

        // Can not create btree or bitmap index on list column
        assert!(
            table
                .create_index(&["tags"], Index::BTree(Default::default()))
                .execute()
                .await
                .is_err()
        );
        assert!(
            table
                .create_index(&["tags"], Index::Bitmap(Default::default()))
                .execute()
                .await
                .is_err()
        );

        // Create bitmap index on the "category" column
        table
            .create_index(&["tags"], Index::LabelList(Default::default()))
            .execute()
            .await
            .unwrap();

        // Verify the index was created
        let index_configs = table.list_indices().await.unwrap();
        assert_eq!(index_configs.len(), 1);
        let index = index_configs.into_iter().next().unwrap();
        assert_eq!(index.index_type, crate::index::IndexType::LabelList);
        assert_eq!(index.columns, vec!["tags".to_string()]);

        let stats = table.index_stats("tags_idx").await.unwrap().unwrap();
        assert_eq!(stats.num_indexed_rows, 40);
        assert_eq!(stats.num_unindexed_rows, 0);
        assert_eq!(stats.index_type, crate::index::IndexType::LabelList);
        assert_eq!(stats.distance_type, None);
    }

    #[tokio::test]
    async fn test_create_label_list_index_on_large_list() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let conn = ConnectBuilder::new(uri).execute().await.unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new(
            "tags",
            DataType::LargeList(Field::new("item", DataType::Utf8, true).into()),
            true,
        )]));

        const TAGS: [&str; 3] = ["cat", "dog", "fish"];

        let values_builder = StringBuilder::new();
        let mut builder = LargeListBuilder::new(values_builder);
        for i in 0..120 {
            builder.values().append_value(TAGS[i % 3]);
            if i % 3 == 0 {
                builder.append(true)
            }
        }
        let tags = Arc::new(builder.finish());

        let batch = RecordBatch::try_new(schema, vec![tags]).unwrap();

        let table = conn
            .create_table("test_large_list_label_list", batch)
            .execute()
            .await
            .unwrap();

        table
            .create_index(&["tags"], Index::LabelList(Default::default()))
            .execute()
            .await
            .unwrap();

        let index_configs = table.list_indices().await.unwrap();
        assert_eq!(index_configs.len(), 1);
        let index = index_configs.into_iter().next().unwrap();
        assert_eq!(index.index_type, crate::index::IndexType::LabelList);
        assert_eq!(index.columns, vec!["tags".to_string()]);
    }

    #[tokio::test]
    async fn test_list_indices_with_missing_fts_index_files() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let conn = connect(uri).execute().await.unwrap();
        let batch = record_batch!(
            ("id", Int32, [1, 2, 3]),
            ("text", Utf8, ["alpha", "beta", "gamma"])
        )
        .unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();
        table
            .create_index(&["text"], Index::FTS(FtsIndexBuilder::default()))
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
            .execute()
            .await
            .unwrap();

        let fts_uuid = table
            .list_indices()
            .await
            .unwrap()
            .into_iter()
            .find(|index| index.name == "text_idx")
            .and_then(|index| index.index_uuid)
            .unwrap();
        std::fs::remove_dir_all(tmp_dir.path().join("t.lance/_indices").join(fts_uuid)).unwrap();

        // A new connection, so the index cache cannot serve the deleted files.
        let conn = connect(uri).execute().await.unwrap();
        let table = conn.open_table("t").execute().await.unwrap();
        let mut indices = table.list_indices().await.unwrap();
        indices.sort_by(|a, b| a.name.cmp(&b.name));
        let names = indices.iter().map(|i| i.name.as_str()).collect::<Vec<_>>();
        assert_eq!(names, vec!["id_idx", "text_idx"]);
        assert_eq!(indices[1].index_type, crate::index::IndexType::FTS);
        assert_eq!(indices[1].index_details, None);
        assert!(indices[0].index_details.is_some());
    }

    #[tokio::test]
    async fn test_create_inverted_index() {
        let conn = connect("memory://").execute().await.unwrap();

        let id = Int32Array::from_iter_values(0..120_i32);
        let text = StringArray::from_iter_values((0..120).map(|i| {
            const WORDS: [&str; 3] = ["cat", "dog", "fish"];
            WORDS[i % 3].to_string()
        }));
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("text", DataType::Utf8, true),
            ])),
            vec![Arc::new(id) as ArrayRef, Arc::new(text) as ArrayRef],
        )
        .unwrap();

        let table = conn
            .create_table("test_bitmap", batch.clone())
            .execute()
            .await
            .unwrap();

        table
            .create_index(
                &["text"],
                Index::FTS(
                    FtsIndexBuilder::default()
                        .stem(false)
                        .custom_stop_words(Some(vec!["cat".to_string()]))
                        .block_size(256)
                        .unwrap(),
                ),
            )
            .execute()
            .await
            .unwrap();
        drop(table);
        let table = conn.open_table("test_bitmap").execute().await.unwrap();
        let index_configs = table.list_indices().await.unwrap();
        assert_eq!(index_configs.len(), 1);
        let index = index_configs.into_iter().next().unwrap();
        assert_eq!(index.index_type, crate::index::IndexType::FTS);
        assert_eq!(index.columns, vec!["text".to_string()]);
        assert_eq!(index.name, "text_idx");
        assert_eq!(index.index_version, Some(3));
        let index_params: FtsIndexBuilder =
            serde_json::from_str(index.index_details.as_deref().unwrap()).unwrap();
        assert_eq!(index_params.posting_block_size(), 256);
        assert_eq!(
            serde_json::to_value(&index_params).unwrap()["custom_stop_words"],
            serde_json::json!(["cat"])
        );
        assert_eq!(
            table
                .tokenize("cat dog", "text_idx")
                .await
                .unwrap()
                .into_iter()
                .map(|token| token.text)
                .collect::<Vec<_>>(),
            vec!["dog"]
        );

        let batches = table
            .query()
            .full_text_search(FullTextSearchQuery::new("cat dog".to_string()))
            .limit(120)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 40);

        let num_rows = 120;
        let stats = table.index_stats("text_idx").await.unwrap().unwrap();
        assert_eq!(stats.num_indexed_rows, num_rows);
        assert_eq!(stats.num_unindexed_rows, 0);
        assert_eq!(stats.index_type, crate::index::IndexType::FTS);
        assert_eq!(stats.distance_type, None);

        // Make sure we can call prewarm without error
        table.prewarm_index("text_idx").await.unwrap();
    }

    #[tokio::test]
    async fn test_tokenize_with_column_list_of_struct_fts() {
        let conn = connect("memory://").execute().await.unwrap();
        let struct_fields: arrow_schema::Fields =
            vec![Field::new("text", DataType::Utf8, true)].into();
        let mut docs_builder = ListBuilder::new(arrow_array::builder::StructBuilder::from_fields(
            struct_fields.clone(),
            2,
        ));
        docs_builder
            .values()
            .field_builder::<StringBuilder>(0)
            .unwrap()
            .append_value("cat dog");
        docs_builder.values().append(true);
        docs_builder.append(true);
        docs_builder
            .values()
            .field_builder::<StringBuilder>(0)
            .unwrap()
            .append_value("bird");
        docs_builder.values().append(true);
        docs_builder.append(true);

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "docs",
                DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::Struct(struct_fields),
                    true,
                ))),
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![0, 1])) as ArrayRef,
                Arc::new(docs_builder.finish()) as ArrayRef,
            ],
        )
        .unwrap();

        let table = conn
            .create_table("list_struct_fts_tokenize", batch)
            .execute()
            .await
            .unwrap();
        table
            .create_index(
                &["docs.text"],
                Index::FTS(
                    FtsIndexBuilder::default()
                        .remove_stop_words(true)
                        .custom_stop_words(Some(vec!["cat".to_string()]))
                        .document_granularity(DocumentGranularity::ListElement),
                ),
            )
            .execute()
            .await
            .unwrap();

        let indices = table.list_indices().await.unwrap();
        assert_eq!(indices.len(), 1);
        assert_eq!(indices[0].columns, vec!["docs.text".to_string()]);

        let by_index = table.tokenize("cat dog", &indices[0].name).await.unwrap();
        let by_column = table
            .tokenize_with_column("cat dog", "docs.text")
            .await
            .unwrap();
        assert_eq!(by_column, by_index);
        assert_eq!(
            by_column
                .into_iter()
                .map(|token| token.text)
                .collect::<Vec<_>>(),
            vec!["dog"]
        );
    }

    #[tokio::test]
    pub async fn test_list_indices_skip_frag_reuse() {
        let conn = connect("memory://").execute().await.unwrap();

        let id = Int32Array::from_iter_values(0..100);
        let foo = Int32Array::from_iter_values(0..100);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("foo", DataType::Int32, true),
            ])),
            vec![Arc::new(id) as ArrayRef, Arc::new(foo) as ArrayRef],
        )
        .unwrap();

        let table = conn
            .create_table("test_list_indices_skip_frag_reuse", batch.clone())
            .execute()
            .await
            .unwrap();

        table.add(batch.clone()).execute().await.unwrap();

        table
            .create_index(&["id"], Index::Bitmap(BitmapIndexBuilder {}))
            .execute()
            .await
            .unwrap();

        table
            .optimize(OptimizeAction::Compact {
                options: CompactionOptions {
                    target_rows_per_fragment: 2_000,
                    defer_index_remap: true,
                    ..Default::default()
                },
                remap_options: None,
            })
            .await
            .unwrap();

        let result = table.list_indices().await.unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].index_type, crate::index::IndexType::Bitmap);
    }

    #[tokio::test]
    async fn test_create_ivf_rq_rejects_out_of_range_num_bits() {
        let conn = connect("memory://").execute().await.unwrap();
        let dims = 16;
        let num_rows = 300;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "vector",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), dims),
            false,
        )]));
        let values = Float32Array::from_iter_values((0..(num_rows * dims)).map(|i| i as f32));
        let vectors = FixedSizeListArray::try_new(
            Arc::new(Field::new("item", DataType::Float32, true)),
            dims,
            Arc::new(values),
            None,
        )
        .unwrap();
        let batch = RecordBatch::try_new(schema, vec![Arc::new(vectors)]).unwrap();
        let table = conn
            .create_table("test_ivf_rq_num_bits", batch)
            .execute()
            .await
            .unwrap();

        for num_bits in [0, 10, 256, 257, 261, u32::MAX] {
            let err = table
                .create_index(
                    &["vector"],
                    Index::IvfRq(
                        crate::index::vector::IvfRqIndexBuilder::default()
                            .num_partitions(2)
                            .num_bits(num_bits),
                    ),
                )
                .execute()
                .await
                .expect_err(&format!("num_bits={num_bits} should be rejected"));

            assert!(
                matches!(&err, crate::Error::InvalidInput { message } if message.contains(&format!("got {num_bits}"))),
                "unexpected error for num_bits={num_bits}: {err:?}"
            );
        }

        assert!(table.list_indices().await.unwrap().is_empty());
    }

    #[test]
    fn test_get_num_sub_vectors_4bit_always_divides_even_dimensions() {
        use super::NativeTable;

        for dim in (2..=1024).step_by(2) {
            let m = NativeTable::get_num_sub_vectors(None, dim, Some(4));
            assert!(m > 0, "dim={dim}: num_sub_vectors must be positive");
            assert_eq!(
                m % 2,
                0,
                "dim={dim}: 4-bit PQ num_sub_vectors ({m}) must be even"
            );
            assert_eq!(
                dim % m,
                0,
                "dim={dim}: 4-bit PQ num_sub_vectors ({m}) must divide dim"
            );
        }

        // Specific dimensions that previously produced non-divisors (e.g. 5+1=6 for dim=80, 40)
        assert_eq!(NativeTable::get_num_sub_vectors(None, 80, Some(4)), 10);
        assert_eq!(NativeTable::get_num_sub_vectors(None, 40, Some(4)), 10);
        assert_eq!(NativeTable::get_num_sub_vectors(None, 144, Some(4)), 18);
        assert_eq!(NativeTable::get_num_sub_vectors(None, 400, Some(4)), 50);
        // Even suggested counts stay unchanged
        assert_eq!(NativeTable::get_num_sub_vectors(None, 128, Some(4)), 8);
        assert_eq!(NativeTable::get_num_sub_vectors(None, 32, Some(4)), 2);
        // 8-bit / default behavior stays unchanged
        assert_eq!(NativeTable::get_num_sub_vectors(None, 80, None), 5);
        assert_eq!(NativeTable::get_num_sub_vectors(None, 80, Some(8)), 5);
        // Explicit user value is always preserved
        assert_eq!(NativeTable::get_num_sub_vectors(Some(4), 80, Some(4)), 4);
    }

    #[tokio::test]
    async fn test_create_4bit_pq_indices_with_default_num_sub_vectors() {
        use crate::index::vector::{IvfHnswPqIndexBuilder, IvfPqIndexBuilder};
        use crate::query::ExecutableQuery;

        let conn = connect("memory://").execute().await.unwrap();
        let num_rows = 256;

        for dims in [6_i32, 40_i32, 80_i32] {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new(
                    "vector",
                    DataType::FixedSizeList(
                        Arc::new(Field::new("item", DataType::Float32, true)),
                        dims,
                    ),
                    false,
                ),
            ]));
            let ids = Int32Array::from_iter_values(0..num_rows);
            let values = Float32Array::from_iter_values(
                (0..(num_rows * dims)).map(|i| ((i % 97) as f32) * 0.01),
            );
            let vectors = FixedSizeListArray::try_new(
                Arc::new(Field::new("item", DataType::Float32, true)),
                dims,
                Arc::new(values),
                None,
            )
            .unwrap();
            let batch =
                RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(vectors)]).unwrap();

            let table = conn
                .create_table(format!("test_pq4_dim_{dims}"), batch)
                .execute()
                .await
                .unwrap();

            table
                .create_index(
                    &["vector"],
                    Index::IvfPq(IvfPqIndexBuilder::default().num_partitions(2).num_bits(4)),
                )
                .execute()
                .await
                .unwrap();

            let results = table
                .query()
                .nearest_to(vec![0.1_f32; dims as usize])
                .unwrap()
                .limit(5)
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(results.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);

            // Also verify IVF_HNSW_PQ with 4-bit quantization and default num_sub_vectors
            table
                .create_index(
                    &["vector"],
                    Index::IvfHnswPq(
                        IvfHnswPqIndexBuilder::default()
                            .num_partitions(2)
                            .num_bits(4),
                    ),
                )
                .replace(true)
                .execute()
                .await
                .unwrap();

            let hnsw_results = table
                .query()
                .nearest_to(vec![0.1_f32; dims as usize])
                .unwrap()
                .limit(5)
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(
                hnsw_results
                    .iter()
                    .map(RecordBatch::num_rows)
                    .sum::<usize>(),
                5
            );
        }
    }

    #[test]
    fn test_ivf_hnsw_pq_propagates_max_iterations() {
        let field = Field::new(
            "vec",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 8),
            false,
        );
        let index = IvfHnswPqIndexBuilder::default().max_iterations(77);
        let params = crate::table::NativeTable::make_index_params(&field, Index::IvfHnswPq(index))
            .expect("make_index_params should succeed");
        let vector_params = params
            .as_any()
            .downcast_ref::<lance::index::vector::VectorIndexParams>()
            .expect("expected VectorIndexParams");
        let pq = vector_params
            .stages
            .iter()
            .find_map(|stage| match stage {
                lance::index::vector::StageParams::PQ(pq) => Some(pq),
                _ => None,
            })
            .expect("expected PQ stage in VectorIndexParams");
        assert_eq!(pq.max_iters, 77);
    }

    #[test]
    fn test_ivf_pq_and_ivf_hnsw_pq_propagate_sample_rate() {
        use crate::index::vector::IvfPqIndexBuilder;

        let field = Field::new(
            "vec",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 8),
            false,
        );

        for (index, expected) in [
            (
                Index::IvfPq(IvfPqIndexBuilder::default().sample_rate(64)),
                64usize,
            ),
            (
                Index::IvfHnswPq(IvfHnswPqIndexBuilder::default().sample_rate(512)),
                512usize,
            ),
        ] {
            let params = crate::table::NativeTable::make_index_params(&field, index)
                .expect("make_index_params should succeed");
            let vector_params = params
                .as_any()
                .downcast_ref::<lance::index::vector::VectorIndexParams>()
                .expect("expected VectorIndexParams");
            let ivf = vector_params
                .stages
                .iter()
                .find_map(|stage| match stage {
                    lance::index::vector::StageParams::Ivf(ivf) => Some(ivf),
                    _ => None,
                })
                .expect("expected IVF stage in VectorIndexParams");
            let pq = vector_params
                .stages
                .iter()
                .find_map(|stage| match stage {
                    lance::index::vector::StageParams::PQ(pq) => Some(pq),
                    _ => None,
                })
                .expect("expected PQ stage in VectorIndexParams");
            assert_eq!(ivf.sample_rate, expected);
            assert_eq!(pq.sample_rate, expected);
        }
    }

    #[tokio::test]
    async fn test_create_index_keeps_prepared_dataset_under_concurrent_checkout() {
        let dir = tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let v1 = record_batch!(("id", Int32, (0..100).collect::<Vec<_>>())).unwrap();
        let table = db.create_table("t", v1).execute().await.unwrap();
        let v2 = record_batch!(("id", Int32, (100..300).collect::<Vec<_>>())).unwrap();
        table.add(v2).execute().await.unwrap();

        let opts = table
            .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
            .name("id_idx".into());
        let native = table.as_native().unwrap();
        let prepared = native.prepare_index(&opts).await.unwrap().unwrap();

        table.checkout(1).await.unwrap();
        native.build_index(opts, prepared).await.unwrap();

        // A concurrent checkout stays pinned at v1 while the build still indexes v2.
        assert_eq!(table.version().await.unwrap(), 1);
        table.checkout_latest().await.unwrap();
        assert_eq!(table.version().await.unwrap(), 3);
        let stats = table.index_stats("id_idx").await.unwrap().unwrap();
        assert_eq!(stats.num_indexed_rows, 300);
        assert_eq!(stats.num_unindexed_rows, 0);
    }

    #[tokio::test]
    async fn test_create_index_on_added_column_survives_concurrent_checkout() {
        use lance::dataset::NewColumnTransform;

        let dir = tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let v1 = record_batch!(("id", Int32, (0..100).collect::<Vec<_>>())).unwrap();
        let table = db.create_table("t", v1).execute().await.unwrap();
        table
            .add_columns()
            .transform(NewColumnTransform::SqlExpressions(vec![(
                "extra".into(),
                "id + 1".into(),
            )]))
            .execute()
            .await
            .unwrap();

        let opts = table
            .create_index(&["extra"], Index::BTree(BTreeIndexBuilder::default()))
            .name("extra_idx".into());
        let native = table.as_native().unwrap();
        let prepared = native.prepare_index(&opts).await.unwrap().unwrap();

        table.checkout(1).await.unwrap();
        native.build_index(opts, prepared).await.unwrap();

        assert_eq!(table.version().await.unwrap(), 1);
        table.checkout_latest().await.unwrap();
        let stats = table.index_stats("extra_idx").await.unwrap().unwrap();
        assert_eq!(stats.num_indexed_rows, 100);
        assert_eq!(stats.num_unindexed_rows, 0);
    }

    #[tokio::test]
    async fn test_create_index_exist_ok_recovery_under_concurrent_checkout() {
        let dir = tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let v1 = record_batch!(("id", Int32, (0..100).collect::<Vec<_>>())).unwrap();
        let table = db.create_table("t", v1).execute().await.unwrap();
        let v2 = record_batch!(("id", Int32, (100..200).collect::<Vec<_>>())).unwrap();
        table.add(v2).execute().await.unwrap();

        let opts = table
            .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
            .name("id_idx".into())
            .exist_ok(true);
        let native = table.as_native().unwrap();
        let prepared = native.prepare_index(&opts).await.unwrap().unwrap();

        let other = db.open_table("t").execute().await.unwrap();
        other
            .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
            .name("id_idx".into())
            .execute()
            .await
            .unwrap();

        table.checkout(1).await.unwrap();
        native.build_index(opts, prepared).await.unwrap();

        assert_eq!(table.version().await.unwrap(), 1);
        table.checkout_latest().await.unwrap();
        assert_eq!(table.list_indices().await.unwrap().len(), 1);
        let stats = table.index_stats("id_idx").await.unwrap().unwrap();
        assert_eq!(stats.num_indexed_rows, 200);
        assert_eq!(stats.num_unindexed_rows, 0);
    }

    #[tokio::test]
    async fn test_prepare_index_rejects_pinned_handle() {
        use crate::error::Error;

        let dir = tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let v1 = record_batch!(("id", Int32, (0..10).collect::<Vec<_>>())).unwrap();
        let table = db.create_table("t", v1).execute().await.unwrap();
        let v2 = record_batch!(("id", Int32, (10..20).collect::<Vec<_>>())).unwrap();
        table.add(v2).execute().await.unwrap();
        table.checkout(1).await.unwrap();

        match table
            .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
            .execute_async()
            .await
        {
            Err(Error::InvalidInput { message }) => assert!(
                message.contains("table cannot be modified when a specific version is checked out"),
                "unexpected error message: {message}"
            ),
            other => panic!("expected InvalidInput for pinned execute_async, got {other:?}"),
        }

        let opts = table.create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()));
        match table.as_native().unwrap().prepare_index(&opts).await {
            Err(Error::InvalidInput { message }) => assert!(
                message.contains("table cannot be modified when a specific version is checked out"),
                "unexpected error message: {message}"
            ),
            Err(other) => panic!("expected InvalidInput for pinned prepare_index, got {other:?}"),
            Ok(_) => panic!("expected InvalidInput for pinned prepare_index, got Ok"),
        }
    }

    #[tokio::test]
    async fn test_execute_async_exist_ok_recovery_under_concurrent_checkout() {
        use async_trait::async_trait;
        use lance::index::IndexBuildProgress;
        use std::sync::atomic::{AtomicBool, Ordering};

        use crate::index::vector::IvfFlatIndexBuilder;

        let dim = 8;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "vec",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), dim),
            false,
        )]));
        let make_batch = |start: usize, count: usize| {
            let values = Float32Array::from(
                (0..(count * dim as usize))
                    .map(|i| ((start * dim as usize + i) as f32) * 0.01)
                    .collect::<Vec<_>>(),
            );
            let vectors = Arc::new(create_fixed_size_list(values, dim).unwrap());
            RecordBatch::try_new(schema.clone(), vec![vectors]).unwrap()
        };

        let dir = tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = db
            .create_table("t", make_batch(0, 32))
            .execute()
            .await
            .unwrap();
        table.add(make_batch(32, 32)).execute().await.unwrap();
        let other = db.open_table("t").execute().await.unwrap();

        #[derive(Debug)]
        struct RaceHook {
            triggered: Arc<AtomicBool>,
            table: crate::Table,
            other: crate::Table,
        }

        #[async_trait]
        impl IndexBuildProgress for RaceHook {
            async fn stage_start(
                &self,
                _stage: &str,
                _total: Option<u64>,
                _unit: &str,
            ) -> lance_core::Result<()> {
                if !self.triggered.swap(true, Ordering::AcqRel) {
                    self.other
                        .create_index(
                            &["vec"],
                            Index::IvfFlat(IvfFlatIndexBuilder::default().num_partitions(2)),
                        )
                        .name("vec_idx".into())
                        .execute()
                        .await
                        .map_err(|e| lance_core::Error::io(e.to_string()))?;
                    self.table
                        .checkout(1)
                        .await
                        .map_err(|e| lance_core::Error::io(e.to_string()))?;
                }
                Ok(())
            }

            async fn stage_progress(
                &self,
                _stage: &str,
                _completed: u64,
            ) -> lance_core::Result<()> {
                Ok(())
            }

            async fn stage_complete(&self, _stage: &str) -> lance_core::Result<()> {
                Ok(())
            }
        }

        let triggered = Arc::new(AtomicBool::new(false));
        let hook = Arc::new(RaceHook {
            triggered: triggered.clone(),
            table: table.clone(),
            other,
        });
        let job = table
            .create_index(
                &["vec"],
                Index::IvfFlat(IvfFlatIndexBuilder::default().num_partitions(2)),
            )
            .name("vec_idx".into())
            .exist_ok(true)
            .progress(hook)
            .execute_async()
            .await
            .unwrap();
        job.wait().await.unwrap();

        assert!(
            triggered.load(Ordering::Acquire),
            "progress hook never fired"
        );
        assert_eq!(table.version().await.unwrap(), 1);
        table.checkout_latest().await.unwrap();
        assert_eq!(table.list_indices().await.unwrap().len(), 1);
        let stats = table.index_stats("vec_idx").await.unwrap().unwrap();
        assert_eq!(stats.num_indexed_rows, 64);
        assert_eq!(stats.num_unindexed_rows, 0);
    }

    #[derive(Debug)]
    struct RaceOnReloadNamespace {
        inner: Arc<lance_namespace_impls::DirectoryNamespace>,
        fail_next_commit: Arc<std::sync::atomic::AtomicBool>,
        publish_armed: Arc<std::sync::atomic::AtomicBool>,
        publish_after_reload: Arc<tokio::sync::Mutex<Option<crate::Table>>>,
    }

    #[async_trait::async_trait]
    impl lance_namespace::LanceNamespace for RaceOnReloadNamespace {
        fn namespace_id(&self) -> String {
            self.inner.namespace_id()
        }

        async fn describe_table(
            &self,
            request: lance_namespace::models::DescribeTableRequest,
        ) -> lance_core::Result<lance_namespace::models::DescribeTableResponse> {
            self.inner.describe_table(request).await
        }

        async fn declare_table(
            &self,
            request: lance_namespace::models::DeclareTableRequest,
        ) -> lance_core::Result<lance_namespace::models::DeclareTableResponse> {
            self.inner.declare_table(request).await
        }

        async fn create_table(
            &self,
            request: lance_namespace::models::CreateTableRequest,
            request_data: bytes::Bytes,
        ) -> lance_core::Result<lance_namespace::models::CreateTableResponse> {
            self.inner.create_table(request, request_data).await
        }

        async fn create_table_version(
            &self,
            request: lance_namespace::models::CreateTableVersionRequest,
        ) -> lance_core::Result<lance_namespace::models::CreateTableVersionResponse> {
            if self
                .fail_next_commit
                .swap(false, std::sync::atomic::Ordering::AcqRel)
            {
                self.publish_armed
                    .store(true, std::sync::atomic::Ordering::Release);
                return Err(lance_core::Error::invalid_input(
                    "injected commit failure before recovery".to_string(),
                ));
            }
            self.inner.create_table_version(request).await
        }

        async fn describe_table_version(
            &self,
            request: lance_namespace::models::DescribeTableVersionRequest,
        ) -> lance_core::Result<lance_namespace::models::DescribeTableVersionResponse> {
            self.inner.describe_table_version(request).await
        }

        async fn list_table_versions(
            &self,
            request: lance_namespace::models::ListTableVersionsRequest,
        ) -> lance_core::Result<lance_namespace::models::ListTableVersionsResponse> {
            let response = self.inner.list_table_versions(request).await?;
            if self
                .publish_armed
                .swap(false, std::sync::atomic::Ordering::AcqRel)
                && let Some(other) = self.publish_after_reload.lock().await.take()
            {
                other
                    .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
                    .name("id_idx".into())
                    .execute()
                    .await
                    .map_err(|e| lance_core::Error::io(e.to_string()))?;
            }
            Ok(response)
        }
    }

    #[tokio::test]
    async fn test_exist_ok_recovery_publishes_verified_snapshot_on_lazy_handle() {
        use std::collections::{HashMap, HashSet};
        use std::sync::atomic::{AtomicBool, Ordering};

        use crate::database::namespace::LanceNamespaceDatabase;

        let dir = tempdir().unwrap();
        let inner = Arc::new(
            lance_namespace_impls::DirectoryNamespaceBuilder::new(dir.path().to_str().unwrap())
                .table_version_tracking_enabled(true)
                .build()
                .await
                .unwrap(),
        );
        let direct_db = LanceNamespaceDatabase::from_namespace_client(
            inner.clone(),
            "dir".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        );
        let direct_conn = crate::Connection::new(
            Arc::new(direct_db),
            Arc::new(crate::embeddings::MemoryRegistry::new()),
        );
        let v1 = record_batch!(("id", Int32, (0..100).collect::<Vec<_>>())).unwrap();
        let other = direct_conn.create_table("t", v1).execute().await.unwrap();
        let v2 = record_batch!(("id", Int32, (100..200).collect::<Vec<_>>())).unwrap();
        other.add(v2).execute().await.unwrap();

        let fail_next_commit = Arc::new(AtomicBool::new(false));
        let publish_after_reload = Arc::new(tokio::sync::Mutex::new(Some(other)));
        let race_ns = Arc::new(RaceOnReloadNamespace {
            inner,
            fail_next_commit: fail_next_commit.clone(),
            publish_armed: Arc::new(AtomicBool::new(false)),
            publish_after_reload: publish_after_reload.clone(),
        });

        let lazy_db = LanceNamespaceDatabase::from_namespace_client(
            race_ns,
            "dir".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        );
        let lazy_conn = crate::Connection::new(
            Arc::new(lazy_db),
            Arc::new(crate::embeddings::MemoryRegistry::new()),
        );
        let table = lazy_conn.open_table("t").execute().await.unwrap();
        assert_eq!(table.version().await.unwrap(), 2);

        let opts = table
            .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
            .name("id_idx".into())
            .exist_ok(true);
        let native = table.as_native().unwrap();
        let prepared = native.prepare_index(&opts).await.unwrap().unwrap();

        fail_next_commit.store(true, Ordering::Release);
        native.build_index(opts, prepared).await.unwrap();
        assert!(publish_after_reload.lock().await.is_none());

        // Without calling `checkout_latest()`, the Lazy handle observes v3.
        assert_eq!(table.version().await.unwrap(), 3);
        assert_eq!(table.list_indices().await.unwrap().len(), 1);
        assert_eq!(
            table
                .index_stats("id_idx")
                .await
                .unwrap()
                .unwrap()
                .num_indexed_rows,
            200
        );
    }

    #[tokio::test]
    async fn test_exist_ok_recovery_respects_concurrent_branch_switch() {
        use std::collections::{HashMap, HashSet};
        use std::sync::atomic::{AtomicBool, Ordering};

        use crate::database::namespace::LanceNamespaceDatabase;

        let dir = tempdir().unwrap();
        let inner = Arc::new(
            lance_namespace_impls::DirectoryNamespaceBuilder::new(dir.path().to_str().unwrap())
                .table_version_tracking_enabled(true)
                .build()
                .await
                .unwrap(),
        );
        let direct_db = LanceNamespaceDatabase::from_namespace_client(
            inner.clone(),
            "dir".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        );
        let direct_conn = crate::Connection::new(
            Arc::new(direct_db),
            Arc::new(crate::embeddings::MemoryRegistry::new()),
        );
        let v1 = record_batch!(("id", Int32, (0..100).collect::<Vec<_>>())).unwrap();
        let other = direct_conn.create_table("t", v1).execute().await.unwrap();
        let v2 = record_batch!(("id", Int32, (100..200).collect::<Vec<_>>())).unwrap();
        other.add(v2).execute().await.unwrap();
        other.create_branch("exp", 2).await.unwrap();

        let fail_next_commit = Arc::new(AtomicBool::new(false));
        let publish_after_reload = Arc::new(tokio::sync::Mutex::new(Some(other)));
        let race_ns = Arc::new(RaceOnReloadNamespace {
            inner,
            fail_next_commit: fail_next_commit.clone(),
            publish_armed: Arc::new(AtomicBool::new(false)),
            publish_after_reload: publish_after_reload.clone(),
        });

        let lazy_db = LanceNamespaceDatabase::from_namespace_client(
            race_ns,
            "dir".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        );
        let lazy_conn = crate::Connection::new(
            Arc::new(lazy_db),
            Arc::new(crate::embeddings::MemoryRegistry::new()),
        );
        let table = lazy_conn.open_table("t").execute().await.unwrap();
        assert_eq!(table.version().await.unwrap(), 2);

        let opts = table
            .create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
            .name("id_idx".into())
            .exist_ok(true);
        let native = table.as_native().unwrap();
        let prepared = native.prepare_index(&opts).await.unwrap().unwrap();

        native.dataset.as_branch("exp").await.unwrap();
        fail_next_commit.store(true, Ordering::Release);
        native.build_index(opts, prepared).await.unwrap();
        assert!(publish_after_reload.lock().await.is_none());

        assert_eq!(native.dataset.current_branch().as_deref(), Some("exp"));
        assert!(table.list_indices().await.unwrap().is_empty());
        assert_eq!(table.version().await.unwrap(), 2);
    }
}
