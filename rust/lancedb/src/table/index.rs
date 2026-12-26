// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use lance_index::optimize::OptimizeOptions;
use lance_index::scalar::InvertedIndexParams;

use crate::error::{Error, Result};
use crate::index::{Index, IndexBuilder, IndexConfig, IndexStatistics, IndexType};
use crate::job::Job;
use crate::utils::{public_fts_field_path_by_id, resolve_arrow_fts_field_path};

use super::tokenize::tokenize_with_params;
use super::{
    FtsToken, OptimizeAction, PrewarmDataOptions, PrewarmDataPlan, PrewarmDataResult, Table,
};

impl Table {
    /// Create an index on the provided column(s).
    ///
    /// Indices are used to speed up searches and are often needed when the size of the table
    /// becomes large (the exact size depends on many factors but somewhere between 100K rows
    /// and 1M rows is a good rule of thumb)
    ///
    /// There are a variety of indices available.  They are described more in
    /// [`crate::index::Index`].  The simplest thing to do is to use `index::Index::Auto` which
    /// selects `IvfPq` for vector columns (with cosine distance for multivectors), `IvfFlat`
    /// with hamming distance for binary vector columns and `BTree` for scalar columns supported
    /// by Lance's BTree index, including numeric, temporal, string, and binary columns.
    ///
    /// Once an index is created it will remain until the data is overwritten (e.g. an
    /// add operation with mode overwrite) or the indexed column is dropped.
    ///
    /// Indices are not automatically updated with new data.  If you add new data to the
    /// table then the index will not include the new rows.  However, a table search will
    /// still consider the unindexed rows.  Searches will issue both an indexed search (on
    /// the data covered by the index) and a flat search (on the unindexed data) and the
    /// results will be combined.
    ///
    /// If there is enough unindexed data then the flat search will become slow and the index
    /// should be optimized.  Optimizing an index will add any unindexed data to the existing
    /// index without rerunning the full index creation process.  For more details see
    /// [Table::optimize].
    ///
    /// Note: Multi-column (composite) indices are not currently supported.  However, they will
    /// be supported in the future and the API is designed to be compatible with them.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use std::sync::Arc;
    /// # use arrow_array::{FixedSizeListArray, types::Float32Type, RecordBatch,
    /// #   RecordBatchIterator, Int32Array};
    /// # use arrow_schema::{Schema, Field, DataType};
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// use lancedb::index::Index;
    /// let tmpdir = tempfile::tempdir().unwrap();
    /// let db = lancedb::connect(tmpdir.path().to_str().unwrap())
    ///     .execute()
    ///     .await
    ///     .unwrap();
    /// # let tbl = db.open_table("idx_test").execute().await.unwrap();
    /// // Create IVF PQ index on the "vector" column by default.
    /// tbl.create_index(&["vector"], Index::Auto)
    ///    .execute()
    ///    .await
    ///    .unwrap();
    /// // Create a BTree index on the "id" column.
    /// tbl.create_index(&["id"], Index::Auto)
    ///     .execute()
    ///     .await
    ///     .unwrap();
    /// // Create a LabelList index on the "tags" column.
    /// tbl.create_index(&["tags"], Index::LabelList(Default::default()))
    ///     .execute()
    ///     .await
    ///     .unwrap();
    /// # });
    /// ```
    pub fn create_index(&self, columns: &[impl AsRef<str>], index: Index) -> IndexBuilder {
        IndexBuilder::new(
            self.inner.clone(),
            columns
                .iter()
                .map(|val| val.as_ref().to_string())
                .collect::<Vec<_>>(),
            index,
        )
    }

    /// See [Table::create_index]
    /// In LanceDB Enterprise, this allows an optional wait_timeout to poll until asynchronous indexing is complete
    pub fn create_index_with_timeout(
        &self,
        columns: &[impl AsRef<str>],
        index: Index,
        wait_timeout: Option<std::time::Duration>,
    ) -> IndexBuilder {
        let mut builder = IndexBuilder::new(
            self.inner.clone(),
            columns
                .iter()
                .map(|val| val.as_ref().to_string())
                .collect::<Vec<_>>(),
            index,
        );
        if let Some(timeout) = wait_timeout {
            builder = builder.wait_timeout(timeout);
        }
        builder
    }

    /// Run the index maintenance stage of [`Self::optimize`].
    ///
    /// See [`OptimizeOptions`] for selecting indices, merging segments, and retraining.
    /// LanceDB Enterprise returns [`Error::NotSupported`] for this action.
    ///
    /// ```
    /// use lancedb::{Table, table::OptimizeOptions};
    /// # async fn update_index(table: &Table) -> lancedb::Result<()> {
    /// let mut options = OptimizeOptions::default();
    /// options.index_names = Some(vec!["id_idx".into()]);
    /// table.optimize_indices(options).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn optimize_indices(&self, options: OptimizeOptions) -> Result<()> {
        self.optimize(OptimizeAction::Index(options)).await?;
        Ok(())
    }

    /// List all indices that have been created with [`Self::create_index`].
    ///
    /// On older remote servers, indices named `.`, `..` or the empty string are
    /// omitted because their statistics cannot be requested safely. Enriched
    /// listings include these entries without requesting their statistics.
    pub async fn list_indices(&self) -> Result<Vec<IndexConfig>> {
        self.inner.list_indices().await
    }

    /// Tokenize a full-text search query using the tokenizer configured on an FTS index.
    ///
    /// This runs on the client and downloads supported Jieba and Lindera dictionaries
    /// on first use. For an Enterprise index, the client dictionary must match the
    /// server's dictionary. Set `LANCE_LANGUAGE_MODEL_HOME` to use preinstalled
    /// model files and disable downloads.
    pub async fn tokenize(&self, query: &str, index_name: &str) -> Result<Vec<FtsToken>> {
        let (params, _) = self.fts_params(index_name).await?;
        let selector_description = format!("index name '{}'", index_name);
        let tokenizer = lance_index::pbold::InvertedIndexDetails::try_from(&params)?
            .base_tokenizer
            .unwrap_or_default();
        if let Some(model) = crate::index::tokenizer_model::Model::for_name(&tokenizer) {
            model.ensure_async().await?;
        }
        tokenize_with_params(query, &params).map_err(|err| match err {
            Error::InvalidInput { message } => {
                let mut message = format!(
                    "{} for full text search index '{}' for {}",
                    message, index_name, selector_description
                );
                if tokenizer == "jieba"
                    || tokenizer.starts_with("jieba/")
                    || tokenizer.starts_with("lindera/")
                {
                    message.push_str(&format!(
                        ". tokenize() runs on the client: the '{}' tokenizer is rebuilt \
                         in this process from the index metadata, so its model files must \
                         be available under LANCE_LANGUAGE_MODEL_HOME and, for Enterprise \
                         tables, match the files the server uses",
                        tokenizer
                    ));
                }
                Error::InvalidInput { message }
            }
            err => err,
        })
    }

    /// Create a reusable snippet generator for a named full-text index.
    ///
    /// The client reads the index settings once. Embedded and Enterprise tables
    /// must provide tokenizer details. Supports simple, whitespace, raw and ICU
    /// text analyzers. Supply plain text (up to 128 analyzed terms), without
    /// query syntax. Use [`super::SnippetGenerator::phrase`] for ordered matches.
    /// Rows found by a fuzzy match, by `last_as_prefix` or by a phrase query with
    /// `slop` can have no excerpt. Older unpartitioned indexes can also split words
    /// differently around combining marks. When
    /// [`snippet`](super::SnippetGenerator::snippet) returns `None`, show the
    /// original text and escape it first.
    ///
    /// ```
    /// # async fn example(table: &lancedb::Table) -> lancedb::Result<()> {
    /// let generator = table.snippet_generator("text_idx", "blue").await?;
    /// let html = generator.snippet("blue sky")?;
    /// assert_eq!(html.as_deref(), Some("<mark>blue</mark> sky"));
    /// # Ok(())
    /// # }
    /// ```
    pub async fn snippet_generator(
        &self,
        index_name: &str,
        query: &str,
    ) -> Result<super::SnippetGenerator> {
        let (params, columns) = self.fts_params(index_name).await?;
        // Index details alone may omit the JSON document tokenizer.
        let schema = self.inner.schema().await?;
        for column in columns {
            let (_, field) = resolve_arrow_fts_field_path(&schema, &column)?;
            if lance_arrow::json::is_json_field(&field) {
                return Err(Error::InvalidInput {
                    message: "Snippets require a text index".into(),
                });
            }
        }
        super::SnippetGenerator::new(&params, query)
    }

    async fn fts_params(&self, index_name: &str) -> Result<(InvertedIndexParams, Vec<String>)> {
        let indices = self.inner.list_indices().await?;
        let matches = indices
            .iter()
            .filter(|idx| idx.name == index_name)
            .collect::<Vec<_>>();
        let index = match matches.as_slice() {
            [index] => *index,
            [] => {
                return Err(Error::InvalidInput {
                    message: format!("No index named '{}'", index_name),
                });
            }
            _ => {
                return Err(Error::InvalidInput {
                    message: format!("Index name '{}' is ambiguous", index_name),
                });
            }
        };
        if index.index_type != IndexType::FTS {
            return Err(Error::InvalidInput {
                message: format!("Index '{}' is not a full text search index", index_name),
            });
        }
        let selector_description = format!("index name '{}'", index_name);
        let details = index
            .index_details
            .as_deref()
            .ok_or_else(|| Error::InvalidInput {
                message: format!(
                    "Full text search index '{}' for {} does not include tokenizer details",
                    index.name, selector_description
                ),
            })?;
        let params = serde_json::from_str::<InvertedIndexParams>(details).map_err(|err| {
            Error::InvalidInput {
                message: format!(
                    "Failed to parse tokenizer details for full text search index '{}' for {}: {}",
                    index.name, selector_description, err
                ),
            }
        })?;
        Ok((params, index.columns.clone()))
    }

    /// Tokenize a full-text search query using the tokenizer configured on the
    /// FTS index for a column.
    ///
    /// The column must have exactly one FTS index. See [`Self::tokenize`] for
    /// client dictionary setup and Enterprise requirements.
    pub async fn tokenize_with_column(&self, query: &str, column: &str) -> Result<Vec<FtsToken>> {
        let schema = self.inner.schema().await?;
        let (column, _) = resolve_arrow_fts_field_path(schema.as_ref(), column)?;
        let indices = self.inner.list_indices().await?;
        let matches = indices
            .iter()
            .filter(|idx| {
                idx.index_type == IndexType::FTS
                    && idx.columns.len() == 1
                    && idx.columns[0] == column
            })
            .collect::<Vec<_>>();
        let index = match matches.as_slice() {
            [index] => *index,
            [] => {
                return Err(Error::InvalidInput {
                    message: format!("Column '{}' does not have a full text search index", column),
                });
            }
            _ => {
                return Err(Error::InvalidInput {
                    message: format!(
                        "Column '{}' has multiple full text search indexes; tokenization by column is ambiguous",
                        column
                    ),
                });
            }
        };
        self.tokenize(query, &index.name).await
    }

    /// Get statistics about an index.
    /// Returns None if the index does not exist.
    /// Remote tables reject empty names, `.` and `..` to prevent URL normalization.
    pub async fn index_stats(
        &self,
        index_name: impl AsRef<str>,
    ) -> Result<Option<IndexStatistics>> {
        self.inner.index_stats(index_name.as_ref()).await
    }

    /// Drop an index from the table.
    ///
    /// Remote tables reject empty names, `.` and `..` to prevent URL normalization.
    /// Legacy indices named `.` or `..` can still be dropped through a native
    /// connection with direct access to the dataset. On managed remote tables,
    /// these indices require server-side cleanup. Other existing and generated
    /// names remain addressable.
    ///
    /// This does not delete the index from disk, it just removes it from the table.
    /// To delete the index, run [`Self::optimize()`] after dropping the index.
    ///
    /// On an Embedded table with RTE writes, dropping an index that an open
    /// writer maintains starts a flush of the rows it holds in memory. This
    /// method does not wait for that flush.
    ///
    /// Use [`Self::list_indices()`] to find the names of the indices.
    pub async fn drop_index(&self, name: &str) -> Result<()> {
        self.inner.drop_index(name).await
    }

    /// Prewarm an index in the table.
    ///
    /// This is a hint to the database that the index will be accessed in the
    /// future and should be loaded into memory if possible.  This can reduce
    /// cold-start latency for subsequent queries.
    ///
    /// This call initiates prewarming and returns once the request is accepted.
    /// It is idempotent and safe to call from multiple clients concurrently.
    ///
    /// It is generally wasteful to call this if the index does not fit into the
    /// available cache.  Not all index types support prewarming; unsupported
    /// indices will silently ignore the request.
    ///
    /// Use [`Self::list_indices()`] to find the names of the indices.
    /// Remote tables reject empty names, `.` and `..` to prevent URL normalization.
    pub async fn prewarm_index(&self, name: &str) -> Result<()> {
        self.inner.prewarm_index(name).await
    }

    /// Prewarm data for the table.
    ///
    /// This is a hint to the database that the given columns will be accessed in
    /// the future and the database should prefetch the data if possible.  This
    /// can reduce cold-start latency for subsequent queries.  Currently only
    /// supported in LanceDB Enterprise.
    ///
    /// This call initiates prewarming and returns once the request is accepted.
    /// Remote tables use SQL PREWARM and require Flight SQL connectivity.
    /// Use [`Self::prewarm_data_async`] to retain the durable job handle.
    /// Repeated submissions can create distinct jobs; warming cached data is safe.
    ///
    /// This operation has a large upfront cost but can speed up future queries
    /// that need to fetch the given columns.  Large columns such as embeddings
    /// or binary data may not be practical to prewarm.  This feature is intended
    /// for workloads that issue many queries against the same columns.
    ///
    /// If `columns` is `None`, all columns are prewarmed.
    pub async fn prewarm_data(&self, columns: Option<Vec<String>>) -> Result<()> {
        self.inner.prewarm_data(columns).await
    }

    /// Submit a durable data-cache prewarm job through SQL and return when accepted.
    ///
    /// The handle tracks the warming job, rather than the SQL submission. Use
    /// [`Job::wait`] to wait for warming to finish, or save [`Job::id`] and
    /// reopen it through [`crate::Connection::open_job`]. A wait timeout or
    /// dropping the handle does not cancel the job. Waiting returns the reported
    /// [`PrewarmDataResult`]; unavailable measurements remain `None`.
    ///
    /// Requires a compatible remote server with SQL PREWARM support and Flight
    /// SQL connectivity. Under Standard authorization, submission requires
    /// Select on the table and Usage on its database and namespace hierarchy.
    /// Status and waiting use the generic HTTP job APIs; events and cancellation
    /// retain their separate privileges. Unsupported servers are not retried
    /// through REST or with requested settings removed. Local tables are unsupported.
    /// Historical-version checkouts are unsupported; use `checkout_latest()` first.
    /// After [`Job::refresh`], the pinned source version is in [`Job::spec`].
    ///
    /// ```no_run
    /// # async fn warm(table: &lancedb::Table) -> lancedb::Result<()> {
    /// use lancedb::table::PrewarmDataOptions;
    /// let job = table.prewarm_data_async(PrewarmDataOptions::new()
    ///     .columns(["video"])
    ///     .filter("quality > 0.7")
    ///     .concurrency(4)).await?;
    /// job.wait().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn prewarm_data_async(
        &self,
        options: PrewarmDataOptions,
    ) -> Result<Job<PrewarmDataResult>> {
        self.inner.prewarm_data_async(options).await
    }

    /// Preview data-cache prewarm using the same options as [`Self::prewarm_data_async`].
    ///
    /// Requires LanceDB Enterprise with structured SQL PREWARM previews and
    /// SELECT permission plus database/namespace usage. Reads metadata without
    /// submitting a warming job. A later submission plans its own snapshot.
    /// Historical-version and Embedded handles are unsupported.
    ///
    /// ```no_run
    /// # async fn preview(table: &lancedb::Table) -> lancedb::Result<()> {
    /// use lancedb::table::PrewarmDataOptions;
    /// let plan = table.explain_prewarm_data(PrewarmDataOptions::new()
    ///     .columns(["video"]).filter("quality > 0.7")).await?;
    /// println!("version={}, selected={}", plan.table_version, plan.pruning.selected_fragments);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn explain_prewarm_data(
        &self,
        options: PrewarmDataOptions,
    ) -> Result<PrewarmDataPlan> {
        self.inner.explain_prewarm_data(options).await
    }

    /// Poll until the columns are fully indexed. Will return Error::Timeout if the columns
    /// are not fully indexed within the timeout.
    pub async fn wait_for_index(
        &self,
        index_names: &[&str],
        timeout: std::time::Duration,
    ) -> Result<()> {
        self.inner.wait_for_index(index_names, timeout).await
    }
}

pub(super) fn resolve_visible_index(
    schema: &lance_core::datatypes::Schema,
    idx_desc: &dyn lance_index::traits::IndexDescription,
) -> Option<(IndexType, Vec<String>)> {
    let index_type = IndexType::from_description(idx_desc);
    if index_type == IndexType::Unknown {
        // Internal or future index types that this version doesn't recognize
        // (e.g. Lance's internal FragReuseIndex) are silently excluded from
        // the user-visible index listing.
        log::debug!(
            "Skipping unrecognized index '{}' (type '{}')",
            idx_desc.name(),
            idx_desc.index_type(),
        );
        return None;
    }

    let field_ids = idx_desc.field_ids();
    let mut columns = Vec::with_capacity(field_ids.len());
    for field_id in field_ids {
        let field_path = match if index_type == IndexType::FTS {
            public_fts_field_path_by_id(schema, *field_id as i32)
        } else {
            schema.field_path(*field_id as i32).map_err(Into::into)
        } {
            Ok(field_path) => field_path,
            Err(e) => {
                log::warn!(
                    "Failed to resolve field path for index {} field id {}: {}",
                    idx_desc.name(),
                    field_id,
                    e
                );
                return None;
            }
        };
        columns.push(field_path);
    }
    Some((index_type, columns))
}

pub(super) fn count_visible_indices(
    dataset: &lance::Dataset,
    descriptions: &[Arc<dyn lance_index::traits::IndexDescription>],
) -> usize {
    let schema = dataset.schema();
    descriptions
        .iter()
        .filter(|idx_desc| resolve_visible_index(schema, idx_desc.as_ref()).is_some())
        .count()
}
