// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;
use std::time::Duration;

use arrow_ipc::writer::StreamWriter;
use arrow_schema::Schema;
use bytes::Bytes;
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::execute_stream;
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::mem_wal::DatasetMemWalExt;
use lance::index::DatasetIndexExt;
use lance_index::scalar::InvertedIndexParams;
use lance_index::vector::{hnsw::builder::HnswBuildParams, ivf::IvfBuildParams, pq::PQBuildParams};
use lance_namespace::LanceNamespace;
use lance_namespace::error::{ErrorCode, NamespaceError};
use lance_namespace::models::{
    CreateTableIndexRequest, DeleteFromTableRequest, InsertIntoTableRequest,
    MergeInsertIntoTableRequest, UpdateTableRequest,
};
use serde_json::{Value, json};

use super::datafusion::cast::cast_to_table_schema_for_merge;
use super::datafusion::scannable_exec::ScannableExec;
use super::merge::{
    DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES, MergeFilter, MergeInsertWriteMode,
    apply_merge_bad_vector_handling, validate_merge_source_fields,
};
use super::{
    AddDataBuilder, AddDataMode, AddResult, DeleteResult, MergeInsertBuilder, MergeResult,
    NativeTable, Predicate, TableDefinition, UpdateBuilder, UpdateResult, computed_columns,
    find_namespace_error, validate_embedded_add,
};
use crate::connection::NamespaceClientPushdownOperation;
use crate::data::scannable::{Scannable, scannable_with_partial_embeddings};
use crate::index::{Index, IndexBuilder};
use crate::utils::resolve_lance_fts_field_path;
use crate::{Error, Result};

/// How long a failed write may wait to learn whether it committed.
const WRITE_ERROR_REFRESH_TIMEOUT: Duration = Duration::from_secs(10);

impl NativeTable {
    pub(super) fn namespace_for_pushdown(
        &self,
        operation: NamespaceClientPushdownOperation,
    ) -> Option<Arc<dyn LanceNamespace>> {
        self.namespace_client
            .as_ref()
            .filter(|_| self.pushdown_operations.contains(&operation))
            .cloned()
    }

    pub(super) fn namespace_table_id(&self) -> Vec<String> {
        let mut id = self.namespace.clone();
        id.push(self.name.clone());
        id
    }

    async fn namespace_row_write_target(&self, operation: &str) -> Result<Arc<Dataset>> {
        let dataset = self.dataset.writable_dataset().await?;
        crate::materialized_view::ensure_not_a_view(
            &self.name,
            &dataset.schema().metadata,
            operation,
        )?;
        Ok(dataset)
    }

    pub(super) async fn namespace_insert(
        &self,
        client: &dyn LanceNamespace,
        add: AddDataBuilder,
    ) -> Result<AddResult> {
        let dataset = self.namespace_row_write_target("add to").await?;
        for (supplied, option) in [
            (
                add.write_options.lance_write_params.is_some(),
                "write_options",
            ),
            (add.progress_callback.is_some(), "progress"),
            (add.write_parallelism.is_some(), "write_parallelism"),
            (
                add.allow_external_blob_outside_bases,
                "allow_external_blob_outside_bases",
            ),
            (add.retries.is_some(), "retries"),
        ] {
            if supplied {
                return Err(unsupported_option("InsertIntoTable", option));
            }
        }
        let table_schema = Arc::new(Schema::from(dataset.schema()));
        validate_embedded_add(&table_schema, &add)?;
        let table_def = TableDefinition::try_from_rich_schema(table_schema.clone())?;
        let output = add.into_plan(&table_schema, &table_def)?;
        let mode = match output.mode {
            AddDataMode::Append => "append",
            AddDataMode::Overwrite => "overwrite",
        };
        let request = InsertIntoTableRequest {
            id: Some(self.namespace_table_id()),
            branch: dataset.manifest().branch.clone(),
            mode: Some(mode.to_string()),
            ..Default::default()
        };
        let stream = execute_stream(output.plan, Arc::new(TaskContext::default()))?;
        let reply = client
            .insert_into_table(request, write_ipc(stream).await?)
            .await;
        let response = self.check_namespace_reply(&dataset, reply).await?;
        let version = response_version(response.version);
        self.refresh_namespace_write(&dataset, version).await;
        Ok(AddResult {
            version: version.unwrap_or_default(),
        })
    }

    pub(super) async fn namespace_delete(
        &self,
        client: &dyn LanceNamespace,
        predicate: Predicate<'_>,
    ) -> Result<DeleteResult> {
        let dataset = self.namespace_row_write_target("delete from").await?;
        let Predicate::String(predicate) = predicate else {
            return Err(unsupported_option(
                "DeleteFromTable",
                "a DataFusion predicate",
            ));
        };
        let reply = client
            .delete_from_table(DeleteFromTableRequest {
                id: Some(self.namespace_table_id()),
                branch: dataset.manifest().branch.clone(),
                predicate: crate::expr::canonicalize_sql_predicate(predicate)?,
                ..Default::default()
            })
            .await;
        let response = self.check_namespace_reply(&dataset, reply).await?;
        let version = response_version(response.version);
        let committed = self.refresh_namespace_write(&dataset, version).await;
        // The namespace response has no row count. Comparing the two versions of
        // this commit excludes concurrent inserts and deletes by other writers.
        let num_deleted_rows = match (version, committed) {
            (Some(version), Some(committed)) if version > 1 => {
                match deleted_rows(&dataset, &committed, version).await {
                    Ok(count) => count,
                    Err(error) => {
                        log::warn!(
                            "Namespace delete committed at version {version} but the deleted row count is unavailable: {error}"
                        );
                        0
                    }
                }
            }
            _ => 0,
        };
        Ok(DeleteResult {
            version: version.unwrap_or_default(),
            num_deleted_rows,
        })
    }

    pub(super) async fn namespace_update(
        &self,
        client: &dyn LanceNamespace,
        update: UpdateBuilder,
    ) -> Result<UpdateResult> {
        let dataset = self.namespace_row_write_target("update").await?;
        if update.retries.is_some() {
            return Err(unsupported_option("UpdateTable", "retries"));
        }
        if update
            .filter
            .as_ref()
            .is_some_and(|filter| filter.trim().is_empty())
        {
            return Err(Error::InvalidInput {
                message: "update predicate must not be empty".into(),
            });
        }
        let schema = Schema::from(dataset.schema());
        computed_columns::ensure_not_written(
            &schema,
            update.columns.iter().map(|(name, _)| name.as_str()),
        )?;
        if !computed_columns::function_bindings(&schema)?.is_empty() {
            return Err(unsupported_option(
                "UpdateTable",
                "tables with Function bindings",
            ));
        }
        let reply = client
            .update_table(UpdateTableRequest {
                id: Some(self.namespace_table_id()),
                branch: dataset.manifest().branch.clone(),
                predicate: update.filter,
                updates: update
                    .columns
                    .into_iter()
                    .map(|(column, value)| vec![column, value])
                    .collect(),
                ..Default::default()
            })
            .await;
        let response = self.check_namespace_reply(&dataset, reply).await?;
        let version = response_version(Some(response.version));
        self.refresh_namespace_write(&dataset, version).await;
        Ok(UpdateResult {
            version: version.unwrap_or_default(),
            rows_updated: nonnegative(response.updated_rows),
        })
    }

    pub(super) async fn namespace_merge_insert(
        &self,
        client: &dyn LanceNamespace,
        params: MergeInsertBuilder,
        data: Box<dyn Scannable>,
    ) -> Result<MergeResult> {
        // Resolving the write target can send a version lookup to the namespace.
        if params.runtime_env.is_some() {
            return Err(unsupported_option("MergeInsertIntoTable", "runtime_env"));
        }
        if params.write_mode.unwrap_or_default() != MergeInsertWriteMode::Auto {
            return Err(unsupported_option("MergeInsertIntoTable", "write_mode"));
        }
        let dataset = self.namespace_row_write_target("merge insert into").await?;
        for (supplied, option) in [
            (params.timeout.is_some(), "timeout"),
            (params.retries.is_some(), "retries"),
            (params.use_rte.is_some(), "use_rte"),
            (!params.validate_single_shard, "validate_single_shard"),
            (
                params.source_collect_threshold_bytes != DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
                "source_collect_threshold_bytes",
            ),
            (
                params.allow_external_blob_outside_bases,
                "allow_external_blob_outside_bases",
            ),
        ] {
            if supplied {
                return Err(unsupported_option("MergeInsertIntoTable", option));
            }
        }
        if dataset.mem_wal_index_details().await?.is_some() {
            return Err(unsupported_option(
                "MergeInsertIntoTable",
                "tables with RTE enabled",
            ));
        }
        let schema = Schema::from(dataset.schema());
        computed_columns::ensure_not_written(
            &schema,
            data.schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str()),
        )?;
        if !computed_columns::function_bindings(&schema)?.is_empty() {
            return Err(unsupported_option(
                "MergeInsertIntoTable",
                "tables with Function bindings",
            ));
        }
        let request = MergeInsertIntoTableRequest {
            id: Some(self.namespace_table_id()),
            branch: dataset.manifest().branch.clone(),
            on: Some(params.on),
            when_matched_update_all: Some(params.when_matched_update_all),
            when_matched_update_all_filt: merge_filter(params.when_matched_update_all_filt)?,
            // Some namespaces default to inserting unmatched rows when omitted.
            when_not_matched_insert_all: Some(params.when_not_matched_insert_all),
            when_not_matched_by_source_delete: Some(params.when_not_matched_by_source_delete),
            when_not_matched_by_source_delete_filt: merge_filter(
                params.when_not_matched_by_source_delete_filt,
            )?,
            use_index: Some(params.use_index),
            ..Default::default()
        };
        validate_merge_source_fields(data.schema().fields(), schema.fields(), "")?;
        let schema = Arc::new(schema);
        let table_def = TableDefinition::try_from_rich_schema(schema.clone())?;
        let data = scannable_with_partial_embeddings(
            data,
            &table_def,
            params.embedding_registry.as_ref(),
        )?;
        let plan = Arc::new(ScannableExec::new(data, None));
        let plan = cast_to_table_schema_for_merge(plan, &schema)?;
        let plan = apply_merge_bad_vector_handling(
            plan,
            Some(schema.as_ref()),
            params.on_bad_vector_values,
        )?;
        let stream = execute_stream(plan, Arc::new(TaskContext::default()))?;
        let reply = client
            .merge_insert_into_table(request, write_ipc(stream).await?)
            .await;
        let response = self.check_namespace_reply(&dataset, reply).await?;
        let version = response_version(response.version);
        self.refresh_namespace_write(&dataset, version).await;
        let num_inserted_rows = nonnegative(response.num_inserted_rows.unwrap_or_default());
        let num_updated_rows = nonnegative(response.num_updated_rows.unwrap_or_default());
        Ok(MergeResult {
            version: version.unwrap_or_default(),
            num_inserted_rows,
            num_updated_rows,
            num_deleted_rows: nonnegative(response.num_deleted_rows.unwrap_or_default()),
            num_rows: num_inserted_rows + num_updated_rows,
            ..Default::default()
        })
    }

    pub(super) async fn prepare_namespace_index(
        &self,
        opts: &IndexBuilder,
    ) -> Result<(Arc<Dataset>, CreateTableIndexRequest)> {
        let dataset = self.dataset.writable_dataset().await?;
        for (supplied, option) in [
            (opts.columns.len() != 1, "multi-column indexes"),
            (opts.exist_ok, "exist_ok"),
            (opts.wait_timeout.is_some(), "wait_timeout"),
            (!opts.train, "train=False"),
            (opts.progress.is_some(), "progress"),
        ] {
            if supplied {
                return Err(unsupported_option("CreateTableIndex", option));
            }
        }
        let (column, field) = if matches!(opts.index, Index::FTS(_)) {
            let resolved = resolve_lance_fts_field_path(dataset.schema(), &opts.columns[0])?;
            (resolved.canonical_path, resolved.terminal_field)
        } else {
            Self::resolve_index_field(dataset.schema(), &opts.columns[0])?
        };
        let name = Self::index_name(opts, &column)?;
        if opts.replace
            && dataset
                .load_indices()
                .await?
                .iter()
                .any(|index| index.name == name)
        {
            return Err(unsupported_option(
                "CreateTableIndex",
                "replacing an existing index",
            ));
        }
        let index = match &opts.index {
            Index::Auto => &Self::resolve_auto_index(&field)?,
            index => index,
        };
        let mut request = match index {
            // `Auto` never gets here, but the compiler cannot tell.
            Index::Auto | Index::BTree(_) => CreateTableIndexRequest::new(column, "BTREE".into()),
            Index::Bitmap(_) => CreateTableIndexRequest::new(column, "BITMAP".into()),
            Index::LabelList(_) => CreateTableIndexRequest::new(column, "LABEL_LIST".into()),
            Index::ZoneMap(_) => CreateTableIndexRequest::new(column, "ZONEMAP".into()),
            Index::NGram(_) => CreateTableIndexRequest::new(column, "NGRAM".into()),
            Index::BloomFilter(params) => build_index_request(
                column,
                "BLOOM_FILTER",
                index_options_json(serde_json::to_value(params))?,
                json!({}),
                &[],
            )?,
            Index::RTree(params) => build_index_request(
                column,
                "RTREE",
                index_options_json(serde_json::to_value(params))?,
                json!({}),
                &[],
            )?,
            Index::FTS(params) => fts_index_request(column, params)?,
            Index::IvfFlat(params) => vector_index_request(column, "IVF_FLAT", &field, params)?,
            Index::IvfPq(params) => vector_index_request(column, "IVF_PQ", &field, params)?,
            Index::IvfSq(params) => vector_index_request(column, "IVF_SQ", &field, params)?,
            Index::IvfRq(params) => vector_index_request(column, "IVF_RQ", &field, params)?,
            Index::IvfHnswFlat(params) => {
                vector_index_request(column, "IVF_HNSW_FLAT", &field, params)?
            }
            Index::IvfHnswPq(params) => {
                vector_index_request(column, "IVF_HNSW_PQ", &field, params)?
            }
            Index::IvfHnswSq(params) => {
                vector_index_request(column, "IVF_HNSW_SQ", &field, params)?
            }
            Index::Fm(_) | Index::Plugin(_) => {
                return Err(unsupported_option(
                    "CreateTableIndex",
                    "FM or custom plugin indexes",
                ));
            }
        };
        request.id = Some(self.namespace_table_id());
        request.name = Some(name);
        request.branch = dataset.manifest().branch.clone();
        Ok((dataset, request))
    }

    pub(super) async fn namespace_create_index(
        &self,
        client: &dyn LanceNamespace,
        dataset: &Dataset,
        request: CreateTableIndexRequest,
    ) -> Result<()> {
        let reply = client.create_table_index(request).await;
        let refreshed = match &reply {
            Ok(_) => self.refresh_namespace_write(dataset, None).await,
            Err(error) => self.refresh_after_write_error(dataset, error).await,
        };
        if let Some(dataset) = refreshed {
            self.dataset
                .shard_writer()
                .refresh_maintained_indexes(&dataset)
                .await;
        }
        reply?;
        Ok(())
    }

    /// Returns the reply to a write. If it is an error but the write may have
    /// committed, this first moves the handle to the latest version.
    async fn check_namespace_reply<T>(
        &self,
        target: &Dataset,
        reply: lance::Result<T>,
    ) -> Result<T> {
        if let Err(error) = &reply {
            self.refresh_after_write_error(target, error).await;
        }
        Ok(reply?)
    }

    /// Moves the handle to the latest version if a write that failed with
    /// `error` may have committed.
    ///
    /// The namespace can commit a write and still answer with an error, for
    /// example when the connection drops before the reply arrives. Without this,
    /// the handle would hide that commit until the next successful write or
    /// `checkout_latest`. The wait is limited because the namespace may be down.
    async fn refresh_after_write_error(
        &self,
        target: &Dataset,
        error: &lance::Error,
    ) -> Option<Dataset> {
        if !may_have_committed(error) {
            return None;
        }
        let refresh = self.refresh_namespace_write(target, None);
        match tokio::time::timeout(WRITE_ERROR_REFRESH_TIMEOUT, refresh).await {
            Ok(refreshed) => refreshed,
            Err(_) => {
                log::warn!(
                    "Table '{}' could not be refreshed within {WRITE_ERROR_REFRESH_TIMEOUT:?} \
                     after a failed namespace write",
                    self.id
                );
                None
            }
        }
    }

    async fn refresh_namespace_write(
        &self,
        target: &Dataset,
        version: Option<u64>,
    ) -> Option<Dataset> {
        self.bump_freshness();
        let refreshed = match version {
            Some(version) => target.checkout_version(version).await,
            None => {
                let mut latest = target.clone();
                latest.checkout_latest().await.map(|()| latest)
            }
        };
        match refreshed {
            Ok(dataset) => {
                // This leaves a concurrent checkout in place and never moves a
                // handle backward if another write has already advanced it.
                self.dataset.update(dataset.clone());
                Some(dataset)
            }
            Err(error) => {
                log::warn!(
                    "Table '{}' could not be refreshed after a namespace write: {error}",
                    self.id
                );
                None
            }
        }
    }
}

/// Whether a write that failed with `error` may still have committed.
///
/// A lost connection or an unreadable reply has no namespace error code, or one
/// of these two. Every other code means that the namespace refused the write.
fn may_have_committed(error: &lance::Error) -> bool {
    find_namespace_error(error)
        .map(NamespaceError::code)
        .is_none_or(|code| matches!(code, ErrorCode::ServiceUnavailable | ErrorCode::Internal))
}

pub(super) fn unsupported_option(operation: &str, option: &str) -> Error {
    Error::NotSupported {
        message: format!("{operation} namespace pushdown does not support {option}"),
    }
}

async fn write_ipc(mut stream: SendableRecordBatchStream) -> Result<Bytes> {
    let mut writer = StreamWriter::try_new(Vec::new(), &stream.schema())?;
    while let Some(batch) = stream.try_next().await? {
        writer.write(&batch)?;
    }
    Ok(writer.into_inner()?.into())
}

fn fts_index_request(
    column: String,
    params: &InvertedIndexParams,
) -> Result<CreateTableIndexRequest> {
    let options = index_options_json(params.to_training_json())?;
    let mut defaults = InvertedIndexParams::default();
    if let Some(base_tokenizer) = options["base_tokenizer"].as_str() {
        defaults = defaults.base_tokenizer(base_tokenizer.to_string());
        // The request cannot carry these two flags. Without split_identifiers they
        // change no token, so accept them when both are off.
        if base_tokenizer == "code"
            && options["split_identifiers"].as_bool() == Some(false)
            && options["split_on_numerics"].as_bool() == Some(false)
            && options["preserve_original"].as_bool() == Some(false)
        {
            defaults = defaults.split_on_numerics(false).preserve_original(false);
        }
    }
    build_index_request(
        column,
        "FTS",
        options,
        index_options_json(defaults.to_training_json())?,
        &[
            "with_position",
            "base_tokenizer",
            "language",
            "max_token_length",
            "lower_case",
            "stem",
            "remove_stop_words",
            "ascii_folding",
        ],
    )
}

fn vector_index_request(
    column: String,
    index_type: &str,
    field: &arrow_schema::Field,
    params: &impl serde::Serialize,
) -> Result<CreateTableIndexRequest> {
    let mut options = index_options_json(serde_json::to_value(params))?;
    let metric = options["metric_type"].take();
    options.as_object_mut().unwrap().remove("metric_type");
    options["distance_type"] = metric;

    // The directory namespace uses Lance's build defaults for IVF, HNSW and
    // PQ tuning even when those fields are present in the request.
    let ivf_defaults = IvfBuildParams::default();
    let mut defaults = json!({
        "sample_rate": ivf_defaults.sample_rate,
        "max_iterations": ivf_defaults.max_iters,
    });
    if index_type.starts_with("IVF_HNSW_") {
        let hnsw_defaults = HnswBuildParams::default();
        defaults["m"] = json!(hnsw_defaults.m);
        defaults["ef_construction"] = json!(hnsw_defaults.ef_construction);
    }
    if matches!(index_type, "IVF_PQ" | "IVF_HNSW_PQ") {
        let pq_defaults = PQBuildParams::default();
        let dim = NativeTable::get_vector_dimension(field)?;
        let num_bits = options["num_bits"].as_u64().map(|value| value as u32);
        let num_sub_vectors = options["num_sub_vectors"]
            .as_u64()
            .map(|value| value as u32);
        let num_sub_vectors = NativeTable::get_num_sub_vectors(num_sub_vectors, dim, num_bits);
        options["num_sub_vectors"] = json!(num_sub_vectors);
        defaults["num_sub_vectors"] = json!(pq_defaults.num_sub_vectors);
        defaults["num_bits"] = json!(pq_defaults.num_bits);
    }
    let supported = if index_type == "IVF_RQ" {
        &["distance_type", "num_bits"][..]
    } else {
        &["distance_type"][..]
    };
    build_index_request(column, index_type, options, defaults, supported)
}

fn build_index_request(
    column: String,
    index_type: &str,
    options: Value,
    defaults: Value,
    supported: &[&str],
) -> Result<CreateTableIndexRequest> {
    let mut request = json!({ "column": column, "index_type": index_type });
    for (key, value) in options
        .as_object()
        .expect("index options are serialized as a map")
    {
        if supported.contains(&key.as_str()) {
            // Omitting max_token_length asks the server to apply its default.
            // A caller who explicitly disabled the limit would get different results.
            if key == "max_token_length" && value.is_null() && !defaults[key].is_null() {
                return Err(unsupported_option(
                    "CreateTableIndex",
                    "unlimited max_token_length",
                ));
            }
            request[key] = value.clone();
        } else if defaults.get(key) != Some(value) {
            return Err(unsupported_option("CreateTableIndex", key));
        }
    }
    index_options_json(serde_json::from_value(request))
}

fn index_options_json<T>(result: serde_json::Result<T>) -> Result<T> {
    result.map_err(|error| Error::InvalidInput {
        message: format!("invalid CreateTableIndex options: {error}"),
    })
}

fn merge_filter(filter: Option<MergeFilter>) -> Result<Option<String>> {
    match filter {
        Some(MergeFilter::Sql(sql)) => Ok(Some(sql)),
        Some(MergeFilter::Expr(_)) => Err(unsupported_option(
            "MergeInsertIntoTable",
            "a DataFusion predicate",
        )),
        None => Ok(None),
    }
}

fn response_version(version: Option<i64>) -> Option<u64> {
    version
        .filter(|version| *version > 0)
        .map(|version| version as u64)
}

fn nonnegative(count: i64) -> u64 {
    u64::try_from(count).unwrap_or_default()
}

async fn deleted_rows(before: &Dataset, committed: &Dataset, version: u64) -> Result<u64> {
    let previous = if before.version().version == version - 1 {
        before.clone()
    } else {
        committed.checkout_version(version - 1).await?
    };
    let (before, after) =
        futures::try_join!(previous.count_rows(None), committed.count_rows(None))?;
    Ok(before.saturating_sub(after) as u64)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::sync::Mutex;

    use arrow_array::cast::AsArray;
    use arrow_array::types::Float32Type;
    use arrow_array::{Array, FixedSizeListArray, Int32Array, RecordBatch, StringArray};
    use arrow_ipc::reader::StreamReader;
    use lance_namespace::models::MergeInsertIntoTableResponse;

    use super::*;
    use crate::Table;
    use crate::embeddings::EmbeddingDefinition;
    use crate::table::{BadVectorValueHandling, BaseTable};
    use crate::test_utils::embeddings::MockEmbed;

    #[derive(Debug, Default)]
    struct MergeNamespace {
        batches: Mutex<Vec<RecordBatch>>,
    }

    #[async_trait::async_trait]
    impl LanceNamespace for MergeNamespace {
        fn namespace_id(&self) -> String {
            "merge-preprocessing".into()
        }

        async fn merge_insert_into_table(
            &self,
            request: MergeInsertIntoTableRequest,
            body: Bytes,
        ) -> lance_core::Result<MergeInsertIntoTableResponse> {
            assert_eq!(request.on, Some(vec!["id".to_string()]));
            let batches = StreamReader::try_new(Cursor::new(body), None)
                .unwrap()
                .collect::<std::result::Result<Vec<_>, _>>()
                .unwrap();
            let num_inserted_rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
            *self.batches.lock().unwrap() = batches;
            Ok(MergeInsertIntoTableResponse {
                num_inserted_rows: Some(num_inserted_rows as i64),
                ..Default::default()
            })
        }
    }

    #[tokio::test]
    async fn namespace_merge_insert_preprocesses_embeddings_and_vectors() {
        let db = crate::connect("memory://").execute().await.unwrap();
        let embedding = Arc::new(MockEmbed::new("mock_embed", 2));
        db.embedding_registry()
            .register("mock_embed", embedding.clone())
            .unwrap();
        let text_batch = |id, text| {
            RecordBatch::try_from_iter([
                ("id", Arc::new(Int32Array::from(vec![id])) as Arc<dyn Array>),
                (
                    "text",
                    Arc::new(StringArray::from(vec![text])) as Arc<dyn Array>,
                ),
            ])
            .unwrap()
        };
        let table = db
            .create_table("namespace_merge", text_batch(1, "old"))
            .add_embedding(EmbeddingDefinition::new(
                "text",
                "mock_embed",
                Some("vector"),
            ))
            .unwrap()
            .execute()
            .await
            .unwrap();

        let namespace = Arc::new(MergeNamespace::default());
        let mut native = table.as_native().unwrap().clone();
        native.namespace_client = Some(namespace.clone());
        native
            .pushdown_operations
            .insert(NamespaceClientPushdownOperation::MergeInsertIntoTable);
        let table = Table::from(Arc::new(native) as Arc<dyn BaseTable>);
        table
            .embedding_registry()
            .register("mock_embed", embedding)
            .unwrap();

        let merge = || {
            let mut merge = table.merge_insert(&["id"]);
            merge.when_not_matched_insert_all();
            merge
        };
        let result = merge().execute(vec![text_batch(2, "new")]).await.unwrap();
        assert_eq!(result.num_inserted_rows, 1);
        let received = std::mem::take(&mut *namespace.batches.lock().unwrap());
        let generated = received[0]
            .column_by_name("vector")
            .unwrap()
            .as_fixed_size_list();
        assert_eq!(
            generated.values().as_primitive::<Float32Type>().values(),
            &[1.0, 1.0]
        );

        let input = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from(vec![3, 4])) as Arc<dyn Array>,
            ),
            (
                "vector",
                Arc::new(
                    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                        [
                            Some([Some(1.0), Some(2.0)]),
                            Some([Some(3.0), Some(f32::NAN)]),
                        ],
                        2,
                    ),
                ) as Arc<dyn Array>,
            ),
        ])
        .unwrap();

        let error = merge().execute(vec![input.clone()]).await.unwrap_err();
        assert!(error.to_string().contains("NaN or null"), "{error}");
        assert!(namespace.batches.lock().unwrap().is_empty());

        let mut drop_bad_vectors = merge();
        drop_bad_vectors.on_bad_vector_values(BadVectorValueHandling::Drop);
        let result = drop_bad_vectors.execute(vec![input.clone()]).await.unwrap();
        assert_eq!(result.num_inserted_rows, 1);
        let received = std::mem::take(&mut *namespace.batches.lock().unwrap());
        assert_eq!(
            received[0]
                .column_by_name("id")
                .unwrap()
                .as_primitive::<arrow_array::types::Int32Type>()
                .values(),
            &[3]
        );

        let mut keep_bad_vectors = merge();
        keep_bad_vectors.keep_bad_vector_values();
        let result = keep_bad_vectors.execute(vec![input]).await.unwrap();
        assert_eq!(result.num_inserted_rows, 2);
        let received = namespace.batches.lock().unwrap();
        let supplied = received[0]
            .column_by_name("vector")
            .unwrap()
            .as_fixed_size_list();
        assert!(
            supplied
                .values()
                .as_primitive::<Float32Type>()
                .value(3)
                .is_nan()
        );
    }
}
