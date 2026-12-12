// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Functions to establish a connection to a LanceDB database

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use lance::dataset::ReadParams;
use lance::dataset::refs::MAIN_BRANCH;
use lance_namespace::models::{
    CreateNamespaceRequest, CreateNamespaceResponse, DescribeNamespaceRequest,
    DescribeNamespaceResponse, DropNamespaceRequest, DropNamespaceResponse, ListNamespacesRequest,
    ListTablesRequest,
};
#[cfg(feature = "aws")]
use object_store::aws::AwsCredential;

use crate::Table;
use crate::connection::create_table::CreateTableBuilder;
use crate::data::scannable::Scannable;
use crate::database::listing::ListingDatabase;
use crate::database::{
    CloneTableRequest, Database, DatabaseOptions, ExecuteQueryRequest, JobInfo, JobListFilter,
    OpenTableRequest, PauseJobStatus, ReadConsistency, ResumeJobStatus, TableNamesRequest,
};
use crate::embeddings::{EmbeddingRegistry, MemoryRegistry};
use crate::error::{Error, Result};
use crate::function::GpuClass;
use crate::graph::{PropertyGraphDefinition, PropertyGraphDescription};
use crate::listing::{Listing, ListingOptions, ListingPage};
#[cfg(feature = "remote")]
use crate::remote::{
    client::ClientConfig,
    db::{
        OPT_REMOTE_API_KEY, OPT_REMOTE_HOST_OVERRIDE, OPT_REMOTE_REGION,
        OPT_REMOTE_SQL_HOST_OVERRIDE,
    },
};
use crate::secrets::SecretInfo;
use crate::utils::{
    validate_namespace, validate_property_graph_reference, validate_secret_reference,
    validate_view_reference,
};
use crate::view::ViewDescription;
use lance::io::ObjectStoreParams;
pub use lance_file::version::LanceFileVersion;
#[cfg(feature = "remote")]
use lance_io::object_store::StorageOptions;
use lance_io::object_store::{
    LanceNamespaceStorageOptionsProvider, StorageOptionsAccessor, StorageOptionsProvider,
};

mod create_secret;
mod create_table;
mod create_view;

pub use create_view::CreateViewBuilder;

pub use create_secret::CreateSecretBuilder;

pub(crate) fn merge_storage_options(
    store_params: &mut ObjectStoreParams,
    pairs: impl IntoIterator<Item = (String, String)>,
) {
    let mut options = store_params.storage_options().cloned().unwrap_or_default();
    for (key, value) in pairs {
        options.insert(key, value);
    }
    let provider = store_params
        .storage_options_accessor
        .as_ref()
        .and_then(|accessor| accessor.provider().cloned());
    let accessor = if let Some(provider) = provider {
        StorageOptionsAccessor::with_initial_and_provider(options, provider)
    } else {
        StorageOptionsAccessor::with_static_options(options)
    };
    store_params.storage_options_accessor = Some(Arc::new(accessor));
}

fn set_storage_options_provider(
    store_params: &mut ObjectStoreParams,
    provider: Arc<dyn StorageOptionsProvider>,
) {
    let accessor = match store_params.storage_options().cloned() {
        Some(options) => StorageOptionsAccessor::with_initial_and_provider(options, provider),
        None => StorageOptionsAccessor::with_provider(provider),
    };
    store_params.storage_options_accessor = Some(Arc::new(accessor));
}

/// Preserve caller-supplied options across provider refreshes.
///
/// Namespace providers return a fresh credential map and replace the accessor
/// cache, so a plain initial-options accessor would drop caller-only settings
/// after the first refresh. This wrapper merges the caller options into every
/// provider result, with provider values winning overlapping keys.
#[derive(Debug)]
pub(crate) struct LayeredStorageOptionsProvider {
    caller_options: HashMap<String, String>,
    inner: Arc<dyn StorageOptionsProvider>,
}

impl LayeredStorageOptionsProvider {
    pub(crate) fn new(
        caller_options: HashMap<String, String>,
        inner: Arc<dyn StorageOptionsProvider>,
    ) -> Self {
        Self {
            caller_options,
            inner,
        }
    }

    pub(crate) fn namespace_accessor(
        namespace_client: Arc<dyn lance_namespace::LanceNamespace>,
        table_id: Vec<String>,
        caller_options: HashMap<String, String>,
        initial_namespace_options: Option<HashMap<String, String>>,
    ) -> Arc<StorageOptionsAccessor> {
        let provider = Self::new(
            caller_options,
            Arc::new(LanceNamespaceStorageOptionsProvider::new(
                namespace_client,
                table_id,
            )),
        );
        let initial_options = provider.layer(initial_namespace_options);
        let provider = Arc::new(provider);
        Arc::new(match initial_options {
            Some(options) => StorageOptionsAccessor::with_initial_and_provider(options, provider),
            None => StorageOptionsAccessor::with_provider(provider),
        })
    }

    fn layer(
        &self,
        mut options: Option<HashMap<String, String>>,
    ) -> Option<HashMap<String, String>> {
        let mut merged = self.caller_options.clone();
        match options.take() {
            Some(options) => {
                merged.extend(options);
                Some(merged)
            }
            None if merged.is_empty() => None,
            None => Some(merged),
        }
    }
}

#[async_trait::async_trait]
impl StorageOptionsProvider for LayeredStorageOptionsProvider {
    async fn fetch_storage_options(&self) -> lance_core::Result<Option<HashMap<String, String>>> {
        Ok(self.layer(self.inner.fetch_storage_options().await?))
    }

    async fn force_fetch_storage_options(
        &self,
    ) -> lance_core::Result<Option<HashMap<String, String>>> {
        Ok(self.layer(self.inner.force_fetch_storage_options().await?))
    }

    fn provider_id(&self) -> String {
        use std::hash::{Hash, Hasher};

        let mut entries: Vec<_> = self.caller_options.iter().collect();
        entries.sort_by_key(|(key, _)| *key);
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        for (key, value) in entries {
            key.hash(&mut hasher);
            value.hash(&mut hasher);
        }
        format!(
            "layered(caller_options={:x},{})",
            hasher.finish(),
            self.inner.provider_id()
        )
    }
}

/// Filter a table-level [`StorageOptionsProvider`] down to base-scoped keys
/// (`base_<id>.<key>`) only, layering caller static base-scoped options
/// underneath so primary-store credentials never enter external base scopes.
#[derive(Debug)]
pub(crate) struct BaseScopedOnlyStorageOptionsProvider {
    caller_base_scoped_options: HashMap<String, String>,
    inner: Arc<dyn StorageOptionsProvider>,
}

impl BaseScopedOnlyStorageOptionsProvider {
    pub(crate) fn new(
        caller_base_scoped_options: HashMap<String, String>,
        inner: Arc<dyn StorageOptionsProvider>,
    ) -> Self {
        Self {
            caller_base_scoped_options: Self::filter_base_scoped(&caller_base_scoped_options),
            inner,
        }
    }

    pub(crate) fn filter_base_scoped(options: &HashMap<String, String>) -> HashMap<String, String> {
        options
            .iter()
            .filter(|(key, _)| lance_io::object_store::parse_base_scoped_key(key).is_some())
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    }

    pub(crate) fn parent_accessor(
        caller_base_scoped_options: HashMap<String, String>,
        initial_namespace_options: &HashMap<String, String>,
        inner: Arc<dyn StorageOptionsProvider>,
    ) -> Arc<StorageOptionsAccessor> {
        let provider = Self::new(caller_base_scoped_options, inner);
        let mut initial = provider.caller_base_scoped_options.clone();
        initial.extend(Self::filter_base_scoped(initial_namespace_options));
        Arc::new(StorageOptionsAccessor::with_initial_and_provider(
            initial,
            Arc::new(provider),
        ))
    }

    fn layer(&self, options: Option<HashMap<String, String>>) -> Option<HashMap<String, String>> {
        let options = options?;
        let mut merged = self.caller_base_scoped_options.clone();
        merged.extend(Self::filter_base_scoped(&options));
        Some(merged)
    }
}

#[async_trait::async_trait]
impl StorageOptionsProvider for BaseScopedOnlyStorageOptionsProvider {
    async fn fetch_storage_options(&self) -> lance_core::Result<Option<HashMap<String, String>>> {
        Ok(self.layer(self.inner.fetch_storage_options().await?))
    }

    async fn force_fetch_storage_options(
        &self,
    ) -> lance_core::Result<Option<HashMap<String, String>>> {
        Ok(self.layer(self.inner.force_fetch_storage_options().await?))
    }

    fn provider_id(&self) -> String {
        use std::hash::{Hash, Hasher};

        let mut entries: Vec<_> = self.caller_base_scoped_options.iter().collect();
        entries.sort_by_key(|(key, _)| *key);
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        for (key, value) in entries {
            key.hash(&mut hasher);
            value.hash(&mut hasher);
        }
        format!(
            "base-scoped-only(caller_options={:x},{})",
            hasher.finish(),
            self.inner.provider_id()
        )
    }
}

/// A builder for configuring a [`Connection::table_names`] operation
pub struct TableNamesBuilder {
    parent: Arc<dyn Database>,
    request: TableNamesRequest,
}

impl TableNamesBuilder {
    fn new(parent: Arc<dyn Database>) -> Self {
        Self {
            parent,
            request: TableNamesRequest::default(),
        }
    }

    /// If present, only return names that come lexicographically after the supplied
    /// value.
    ///
    /// This can be combined with limit to implement pagination by setting this to
    /// the last table name from the previous page.
    pub fn start_after(mut self, start_after: impl Into<String>) -> Self {
        self.request.start_after = Some(start_after.into());
        self
    }

    /// The maximum number of table names to return.
    ///
    /// Without a limit, all names are returned. Zero returns an empty list.
    pub fn limit(mut self, limit: u32) -> Self {
        self.request.limit = Some(limit);
        self
    }

    /// Set the namespace path to list tables from
    pub fn namespace(mut self, namespace_path: Vec<String>) -> Self {
        self.request.namespace_path = namespace_path;
        self
    }

    /// Execute the table names operation
    #[allow(deprecated)]
    pub async fn execute(self) -> Result<Vec<String>> {
        self.parent.clone().table_names(self.request).await
    }
}

#[derive(Clone)]
pub struct OpenTableBuilder {
    parent: Arc<dyn Database>,
    request: OpenTableRequest,
    base_store_params: HashMap<String, ObjectStoreParams>,
    embedding_registry: Arc<dyn EmbeddingRegistry>,
    source_collect_threshold_bytes: usize,
    branch: Option<String>,
    version: Option<u64>,
}

impl std::fmt::Debug for OpenTableBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenTableBuilder")
            .field("parent", &self.parent)
            .field("request", &self.request)
            .field(
                "base_store_params",
                &self.base_store_params.keys().collect::<Vec<_>>(),
            )
            .field("embedding_registry", &self.embedding_registry)
            .field(
                "source_collect_threshold_bytes",
                &self.source_collect_threshold_bytes,
            )
            .field("branch", &self.branch)
            .field("version", &self.version)
            .finish()
    }
}

impl OpenTableBuilder {
    pub(crate) fn new(
        parent: Arc<dyn Database>,
        name: String,
        embedding_registry: Arc<dyn EmbeddingRegistry>,
    ) -> Self {
        Self {
            parent,
            request: OpenTableRequest {
                name,
                namespace_path: vec![],
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: None,
                managed_versioning: None,
            },
            base_store_params: HashMap::new(),
            embedding_registry,
            source_collect_threshold_bytes:
                crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
            branch: None,
            version: None,
        }
    }

    pub(crate) fn with_source_collect_threshold_bytes(mut self, bytes: usize) -> Self {
        self.source_collect_threshold_bytes = bytes;
        self
    }

    /// Set the size of the index cache, specified as a number of entries
    ///
    /// The default value is 256
    ///
    /// The exact meaning of an "entry" will depend on the type of index:
    /// * IVF - there is one entry for each IVF partition
    /// * BTREE - there is one entry for the entire index
    ///
    /// This cache applies to the entire opened table, across all indices.
    /// Setting this value higher will increase performance on larger datasets
    /// at the expense of more RAM
    pub fn index_cache_size(mut self, index_cache_size: u32) -> Self {
        self.request.index_cache_size = Some(index_cache_size);
        self
    }

    /// Advanced parameters that can be used to customize table reads
    ///
    /// LanceDB Enterprise connections reject these parameters with [`Error::NotSupported`].
    ///
    /// If set, these will take precedence over any overlapping `OpenTableOptions` options
    pub fn lance_read_params(mut self, params: ReadParams) -> Self {
        self.request.lance_read_params = Some(params);
        self
    }

    /// Authorize an external storage prefix and its independent store parameters
    /// when opening a shallow clone or multi-base table.
    ///
    /// LanceDB Enterprise connections reject this parameter with [`Error::NotSupported`].
    pub fn with_base_store_params(
        mut self,
        base_path: impl Into<String>,
        store_params: ObjectStoreParams,
    ) -> Self {
        self.base_store_params
            .insert(base_path.into(), store_params);
        self
    }

    /// Authorize an external storage prefix with independent static storage
    /// options when opening a shallow clone or multi-base table.
    ///
    /// Unlike [`Self::storage_options`], these options apply only to the
    /// matching external base and never inherit primary table credentials.
    /// LanceDB Enterprise connections reject this parameter with [`Error::NotSupported`].
    pub fn with_base_storage_options(
        self,
        base_path: impl Into<String>,
        storage_options: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        let options: HashMap<String, String> = storage_options
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect();
        let store_params = ObjectStoreParams {
            storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
                options,
            ))),
            ..Default::default()
        };
        self.with_base_store_params(base_path, store_params)
    }

    /// Authorize multiple external storage prefixes and their independent store
    /// parameters when opening a shallow clone or multi-base table.
    ///
    /// LanceDB Enterprise connections reject this parameter with [`Error::NotSupported`].
    pub fn base_store_params(
        mut self,
        base_store_params: impl IntoIterator<Item = (impl Into<String>, ObjectStoreParams)>,
    ) -> Self {
        self.base_store_params.extend(
            base_store_params
                .into_iter()
                .map(|(prefix, params)| (prefix.into(), params)),
        );
        self
    }

    /// Allow reading unregistered External Blob references (`base_id = 0`) and
    /// ungranted storage bases from trusted legacy tables.
    ///
    /// Prefer [`Self::with_base_store_params`] for tables with registered storage bases.
    /// LanceDB Enterprise connections reject this parameter with [`Error::NotSupported`].
    pub fn allow_external_blob_outside_bases(mut self, allow: bool) -> Self {
        self.request
            .lance_read_params
            .get_or_insert_with(Default::default)
            .allow_external_blob_outside_bases = allow;
        self
    }

    /// Set an option for the storage layer.
    ///
    /// Options already set on the connection will be inherited by the table,
    /// but can be overridden here.
    ///
    /// See available options at <https://docs.lancedb.com/storage/>
    pub fn storage_option(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        let store_params = self
            .request
            .lance_read_params
            .get_or_insert(Default::default())
            .store_options
            .get_or_insert(Default::default());
        merge_storage_options(store_params, [(key.into(), value.into())]);
        self
    }

    /// Set multiple options for the storage layer.
    ///
    /// Options already set on the connection will be inherited by the table,
    /// but can be overridden here.
    ///
    /// See available options at <https://docs.lancedb.com/storage/>
    pub fn storage_options(
        mut self,
        pairs: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        let store_params = self
            .request
            .lance_read_params
            .get_or_insert(Default::default())
            .store_options
            .get_or_insert(Default::default());
        let updates = pairs
            .into_iter()
            .map(|(key, value)| (key.into(), value.into()));
        merge_storage_options(store_params, updates);
        self
    }

    /// Set the namespace path for the table
    pub fn namespace(mut self, namespace_path: Vec<String>) -> Self {
        self.request.namespace_path = namespace_path;
        self
    }

    /// Set a custom location for the table.
    ///
    /// If not set, the database will derive a location from its URI and the table name.
    /// This is useful when integrating with namespace systems that manage table locations.
    pub fn location(mut self, location: impl Into<String>) -> Self {
        self.request.location = Some(location.into());
        self
    }

    /// Set a storage options provider for automatic credential refresh.
    ///
    /// This allows tables to automatically refresh cloud storage credentials
    /// when they expire, enabling long-running operations on remote storage.
    pub fn storage_options_provider(mut self, provider: Arc<dyn StorageOptionsProvider>) -> Self {
        let store_params = self
            .request
            .lance_read_params
            .get_or_insert(Default::default())
            .store_options
            .get_or_insert(Default::default());
        set_storage_options_provider(store_params, provider);
        self
    }

    /// Set a namespace client for storage options and managed versioning.
    ///
    /// The namespace can vend and refresh storage options when there is no
    /// explicit storage options provider. Vended values override caller options
    /// for matching keys.
    ///
    /// When a namespace client is provided and the table has `managed_versioning` enabled,
    /// the table will use the namespace's commit handler to notify the namespace of
    /// version changes. This enables features like event emission for table modifications.
    pub fn namespace_client(mut self, client: Arc<dyn lance_namespace::LanceNamespace>) -> Self {
        self.request.namespace_client = Some(client);
        self
    }

    /// Set whether managed versioning is enabled for this table.
    ///
    /// When set to `Some(true)`, the table will use namespace-managed commits.
    /// When set to `Some(false)`, the table will use local commits even if namespace_client is set.
    /// When set to `None` (default), the value will be fetched from the namespace if namespace_client is set.
    ///
    /// A known value skips managed-versioning discovery. Opening can still fetch
    /// storage options from the namespace when no explicit provider is set.
    pub fn managed_versioning(mut self, enabled: bool) -> Self {
        self.request.managed_versioning = Some(enabled);
        self
    }

    /// Open the table scoped to the given branch instead of the default branch.
    ///
    /// Reads and writes on the returned table operate in the branch's context.
    pub fn branch(mut self, branch: impl Into<String>) -> Self {
        self.branch = Some(branch.into());
        self
    }

    /// Open the table pinned to a specific version, producing a read-only "view".
    ///
    /// Composes with [`Self::branch`]: when a branch is also set, this opens that
    /// branch at the given version; otherwise it opens `main` at that version.
    /// The returned table is a detached head, so operations that modify the table
    /// will fail until [`Table::checkout_latest`] is called.
    ///
    /// ```
    /// # use lancedb::Connection;
    /// # async fn f(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    /// let table = conn.open_table("t").branch("exp").version(3).execute().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn version(mut self, version: u64) -> Self {
        self.version = Some(version);
        self
    }

    /// Open the table
    pub async fn execute(self) -> Result<Table> {
        // "main" is the default branch, so treat it as no branch.
        let branch = self.branch.filter(|b| b.as_str() != MAIN_BRANCH);
        let table = if branch.is_some() || self.version.is_some() {
            self.parent
                .open_table_at_snapshot(self.request, self.base_store_params, branch, self.version)
                .await?
        } else if self.base_store_params.is_empty() {
            self.parent.open_table(self.request).await?
        } else {
            self.parent
                .open_table_with_base_store_params(self.request, self.base_store_params)
                .await?
        };
        Ok(
            Table::new_with_embedding_registry(table, self.parent, self.embedding_registry)
                .with_source_collect_threshold_bytes(self.source_collect_threshold_bytes),
        )
    }
}

/// Builder for cloning a table.
///
/// A shallow clone creates a new table that shares the underlying data files
/// with the source table but has its own independent manifest. Both the source
/// and cloned tables can evolve independently while initially sharing the same
/// data, deletion, and index files.
///
/// Use this builder to configure the clone operation before executing it.
pub struct CloneTableBuilder {
    parent: Arc<dyn Database>,
    embedding_registry: Arc<dyn EmbeddingRegistry>,
    request: CloneTableRequest,
    source_collect_threshold_bytes: usize,
}

/// Builder for asynchronously executing a SQL statement on a LanceDB Enterprise database.
pub struct ExecuteQueryAsyncBuilder {
    parent: Arc<dyn Database>,
    request: ExecuteQueryRequest,
}

impl ExecuteQueryAsyncBuilder {
    fn new(parent: Arc<dyn Database>, query: String) -> Self {
        Self {
            parent,
            request: ExecuteQueryRequest::new(query),
        }
    }

    /// Limit this execution from submission through result consumption.
    ///
    /// Expiry stops result reads and attempts to cancel Flight execution, even
    /// if no reader was opened. It does not cancel durable server-side jobs.
    /// Without this option, the connection's existing timeout settings apply.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.request.options.timeout = Some(timeout);
        self
    }

    /// Override the connection's timeout for each server read on this query.
    pub fn read_timeout(mut self, timeout: Duration) -> Self {
        self.request.options.read_timeout = Some(timeout);
        self
    }

    /// Cancel deferred Flight execution when its unread handle or reader is dropped.
    ///
    /// This is best effort and requires the submitting Tokio runtime to remain
    /// alive. Defaults to false, allowing deferred queries to be detached.
    /// Directly streamed queries already stop on drop. Durable jobs require
    /// explicit job cancellation regardless of this setting.
    pub fn cancel_on_drop(mut self, cancel: bool) -> Self {
        self.request.options.cancel_on_drop = cancel;
        self
    }

    /// Set the namespace used for unqualified table names.
    ///
    /// An empty path is treated as `public`, which is the SQL name for the
    /// root Lance namespace.
    pub fn default_namespace_path<I, S>(mut self, path: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.request.default_namespace_path = path.into_iter().map(Into::into).collect();
        self
    }

    /// Bind values to the statement's placeholders.
    ///
    /// `parameters` is a single-row batch. Column `i` binds `$<i + 1>`, and a
    /// column whose name is not a number also binds `$<name>`, so
    /// `WHERE id = $1` and `WHERE id = $id` both work. The values travel as
    /// Arrow rather than as SQL text, so a float keeps its exact bits and type
    /// and a vector stays a compact `FixedSizeList`.
    ///
    /// Every placeholder needs a value and every parameter must be used by a
    /// placeholder. Parameters are supported in queries (`SELECT`, and
    /// `EXPLAIN` of one) and, on compatible Enterprise servers, filter values in
    /// `PREWARM` and `EXPLAIN PREWARM`. Prewarm bindings must be scalars.
    /// Support for other statements depends on the server; table-function
    /// arguments do not accept parameters.
    /// Do not follow a named placeholder directly with `$`: `$a$` starts a
    /// dollar-quoted string.
    ///
    /// With or without parameters, the server may stream rows on the initial
    /// call or return a polling continuation. The reader follows either path
    /// transparently. Open it directly instead of waiting for `Finished`:
    /// directly streamed queries need their reader to make progress.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use std::sync::Arc;
    /// # use arrow_array::{ArrayRef, FixedSizeListArray, Int64Array, RecordBatch};
    /// # use arrow_array::types::Float32Type;
    /// # async fn query(db: &lancedb::Connection) -> lancedb::Result<()> {
    /// let vector = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
    ///     [Some([0.1_f32, 0.2, 0.3].map(Some))],
    ///     3,
    /// );
    /// let parameters = RecordBatch::try_from_iter([
    ///     ("vector", Arc::new(vector) as ArrayRef),
    ///     ("k", Arc::new(Int64Array::from(vec![10])) as ArrayRef),
    /// ])?;
    /// let query = db
    ///     .execute_query_async("SELECT id FROM docs ORDER BY distance(vector, $vector) LIMIT $k")
    ///     .parameters(parameters)
    ///     .execute()
    ///     .await?;
    /// let rows = query.reader().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn parameters(mut self, parameters: RecordBatch) -> Self {
        self.request.parameters = Some(parameters);
        self
    }

    /// Start the statement and return its asynchronous query handle.
    pub async fn execute(self) -> Result<crate::sql::Query> {
        self.parent.execute_query_async(self.request).await
    }
}

impl CloneTableBuilder {
    fn new(
        parent: Arc<dyn Database>,
        embedding_registry: Arc<dyn EmbeddingRegistry>,
        target_table_name: String,
        source_uri: String,
    ) -> Self {
        Self {
            parent,
            embedding_registry,
            request: CloneTableRequest::new(target_table_name, source_uri),
            source_collect_threshold_bytes:
                crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
        }
    }

    pub(crate) fn with_source_collect_threshold_bytes(mut self, bytes: usize) -> Self {
        self.source_collect_threshold_bytes = bytes;
        self
    }

    /// Preserve an existing target without reading or cloning the source.
    /// Defaults to false, which reports a duplicate-name error.
    ///
    /// ```no_run
    /// # async fn example(db: &lancedb::Connection) -> lancedb::Result<()> {
    /// let table = db.clone_table("snapshot", "s3://bucket/source.lance")
    ///     .exist_ok(true).execute().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn exist_ok(mut self, exist_ok: bool) -> Self {
        self.request.exist_ok = exist_ok;
        self
    }

    /// Set the source version to clone from
    pub fn source_version(mut self, version: u64) -> Self {
        self.request.source_version = Some(version);
        self
    }

    /// Set the source tag to clone from
    pub fn source_tag(mut self, tag: impl Into<String>) -> Self {
        self.request.source_tag = Some(tag.into());
        self
    }

    /// Set the target namespace path for the cloned table
    pub fn target_namespace(mut self, namespace_path: Vec<String>) -> Self {
        self.request.target_namespace_path = namespace_path;
        self
    }

    /// Set whether to perform a shallow clone (default: true)
    ///
    /// When true, the cloned table shares data files with the source table.
    /// When false, performs a deep clone (not yet implemented).
    pub fn is_shallow(mut self, is_shallow: bool) -> Self {
        self.request.is_shallow = is_shallow;
        self
    }

    /// Set a namespace client for storage options and managed versioning when
    /// opening the cloned table.
    pub fn namespace_client(mut self, client: Arc<dyn lance_namespace::LanceNamespace>) -> Self {
        self.request.namespace_client = Some(client);
        self
    }

    /// Execute the clone operation
    pub async fn execute(self) -> Result<Table> {
        let parent = self.parent.clone();
        let threshold = self.source_collect_threshold_bytes;
        let table = parent.clone_table(self.request).await?;
        Ok(
            Table::new_with_embedding_registry(table, parent, self.embedding_registry)
                .with_source_collect_threshold_bytes(threshold),
        )
    }
}

/// A connection to LanceDB
#[derive(Clone)]
pub struct Connection {
    internal: Arc<dyn Database>,
    embedding_registry: Arc<dyn EmbeddingRegistry>,
    source_collect_threshold_bytes: usize,
}

impl std::fmt::Display for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.internal)
    }
}

impl Connection {
    pub fn new(
        internal: Arc<dyn Database>,
        embedding_registry: Arc<dyn EmbeddingRegistry>,
    ) -> Self {
        Self {
            internal,
            embedding_registry,
            source_collect_threshold_bytes:
                crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
        }
    }

    /// Get the default non-rescannable merge source collection threshold in bytes.
    pub fn source_collect_threshold_bytes(&self) -> usize {
        self.source_collect_threshold_bytes
    }

    /// Get the URI of the connection
    pub fn uri(&self) -> &str {
        self.internal.uri()
    }

    /// Get access to the underlying database
    pub fn database(&self) -> &Arc<dyn Database> {
        &self.internal
    }

    /// Start executing SQL on a LanceDB Enterprise database.
    ///
    /// The query can reference tables in other databases with SQL dot notation.
    /// Use [`ExecuteQueryAsyncBuilder::default_namespace_path`] to avoid qualifying
    /// tables in the default namespace, and [`ExecuteQueryAsyncBuilder::parameters`]
    /// to bind Arrow values to `$1` / `$name` placeholders instead of writing them
    /// into the SQL text. LanceDB Embedded connections return [`Error::NotSupported`].
    ///
    /// # Example
    ///
    /// ```no_run
    /// # async fn query(db: &lancedb::Connection) -> lancedb::Result<()> {
    /// use futures::TryStreamExt;
    ///
    /// let query = db
    ///     .execute_query_async("SELECT * FROM events LIMIT 10")
    ///     .default_namespace_path(["public"])
    ///     .execute()
    ///     .await?;
    /// println!("query id: {}", query.id());
    /// let mut batches = query.reader().await?;
    /// while let Some(batch) = batches.try_next().await? {
    ///     println!("received {} rows", batch.num_rows());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn execute_query_async(&self, query: impl Into<String>) -> ExecuteQueryAsyncBuilder {
        ExecuteQueryAsyncBuilder::new(self.internal.clone(), query.into())
    }

    /// Establish the remote SQL transport and wait for one reply from the
    /// server, without executing a statement.
    ///
    /// This checks connectivity, TLS, and that the server answers within the
    /// connect timeout (`ClientConfig::timeout_config.connect_timeout`), so a
    /// server that accepts connections but never responds is reported here
    /// rather than stalling the first query. Authentication is checked by
    /// subsequent requests.
    pub async fn check_sql_connection(&self) -> Result<()> {
        self.internal.check_sql_connection().await
    }

    /// Describe a submitted SQL query by its connection-scoped id.
    ///
    /// This performs one bounded status poll using state retained by this
    /// connection. Running state with a live query handle is not evicted;
    /// abandoned state has bounded retention, and server expiration is
    /// honored. Terminal state is retained briefly.
    /// Query ids are not portable to another connection. LanceDB Embedded
    /// connections return [`Error::NotSupported`].
    pub async fn describe_query(
        &self,
        query_id: uuid::Uuid,
    ) -> Result<crate::sql::QueryDescription> {
        self.internal.describe_query(query_id).await
    }

    /// Get the names of all tables in the database
    ///
    /// The names will be returned in lexicographical order (ascending)
    ///
    /// Listing databases discover physical `*.lance` entries without opening every
    /// dataset. The result is a point-in-time discovery snapshot: an entry may still be
    /// under creation, may contain only uncommitted storage, or may be concurrently
    /// dropped before it is opened.
    ///
    /// Without a limit, all names are returned. The parameters `start_after` and
    /// `limit` can be used to paginate the results.
    pub fn table_names(&self) -> TableNamesBuilder {
        TableNamesBuilder::new(self.internal.clone())
    }

    /// Create a new table from an iterator of data
    ///
    /// # Parameters
    ///
    /// * `name` - The name of the table
    /// * `initial_data` - The initial data to write to the table
    pub fn create_table<T: Scannable + 'static>(
        &self,
        name: impl Into<String>,
        initial_data: T,
    ) -> CreateTableBuilder {
        let initial_data = Box::new(initial_data);
        CreateTableBuilder::new(
            self.internal.clone(),
            self.embedding_registry.clone(),
            name.into(),
            initial_data,
        )
        .with_source_collect_threshold_bytes(self.source_collect_threshold_bytes)
    }

    /// Create an empty table with a given schema
    ///
    /// # Parameters
    ///
    /// * `name` - The name of the table
    /// * `schema` - The schema of the table
    pub fn create_empty_table(
        &self,
        name: impl Into<String>,
        schema: SchemaRef,
    ) -> CreateTableBuilder {
        let empty_batch = RecordBatch::new_empty(schema);
        self.create_table(name, empty_batch)
    }

    /// Open an existing table in the database
    ///
    /// # Arguments
    /// * `name` - The name of the table
    ///
    /// # Returns
    /// Created [`TableRef`], or [`Error::TableNotFound`] if the table does not exist.
    /// On listing databases, a committed Lance manifest is authoritative for table
    /// existence. Uncommitted files or a physical `<name>.lance` directory alone do not
    /// make a table openable.
    pub fn open_table(&self, name: impl Into<String>) -> OpenTableBuilder {
        OpenTableBuilder::new(
            self.internal.clone(),
            name.into(),
            self.embedding_registry.clone(),
        )
        .with_source_collect_threshold_bytes(self.source_collect_threshold_bytes)
    }

    /// Clone a table in the database
    ///
    /// Creates a new table by cloning from an existing source table.
    /// By default, this performs a shallow clone where the new table shares
    /// the underlying data files with the source table.
    /// The target table name must be unused by default. Use
    /// [`CloneTableBuilder::exist_ok`] to open an existing target unchanged.
    ///
    /// # Parameters
    /// - `target_table_name`: The name of the new table to create
    /// - `source_uri`: The URI of the source table to clone from
    ///
    /// # Returns
    /// A [`CloneTableBuilder`] that can be used to configure the clone operation
    pub fn clone_table(
        &self,
        target_table_name: impl Into<String>,
        source_uri: impl Into<String>,
    ) -> CloneTableBuilder {
        CloneTableBuilder::new(
            self.internal.clone(),
            self.embedding_registry.clone(),
            target_table_name.into(),
            source_uri.into(),
        )
        .with_source_collect_threshold_bytes(self.source_collect_threshold_bytes)
    }

    /// Build and register a Python callable as an immutable Function version
    /// in `namespace_path`, which is empty for the root namespace.
    ///
    /// The server-side job builds the OCI image, then registers the completed
    /// artifact. The returned job has type `query` and the SQL query UUID as its
    /// ID. Waiting on the returned typed job yields the durable
    /// [`crate::function::FunctionVersion`]. Creation is remote-only.
    /// Local databases return [`Error::NotSupported`].
    ///
    pub async fn create_function_async(
        &self,
        request: crate::function::FunctionRegistrationRequest,
        namespace_path: &[String],
    ) -> Result<crate::job::Job<crate::function::FunctionVersion>> {
        self.internal
            .create_function_async(request, namespace_path)
            .await
    }

    /// Build and register a Function with an optional result stability declaration.
    /// See [`Self::create_function_async`] for job and namespace semantics.
    #[doc(hidden)]
    pub async fn create_function_async_with_result_stability(
        &self,
        request: crate::function::FunctionRegistrationRequest,
        namespace_path: &[String],
        result_stability: Option<crate::function::FunctionResultStability>,
    ) -> Result<crate::job::Job<crate::function::FunctionVersion>> {
        self.internal
            .create_function_async_with_result_stability(request, namespace_path, result_stability)
            .await
    }

    /// Look up one exact immutable Function version in the remote catalog.
    ///
    /// Both the logical name and server-assigned version id are required.
    /// Use [`Self::get_function_latest`] when the caller wants the latest
    /// currently visible revision. LanceDB Embedded databases return
    /// [`Error::NotSupported`].
    pub async fn get_function(
        &self,
        name: impl AsRef<str>,
        version: impl AsRef<str>,
        namespace_path: &[String],
    ) -> Result<crate::function::FunctionVersion> {
        self.internal
            .get_function(name.as_ref(), version.as_ref(), namespace_path)
            .await
    }

    /// Look up the latest currently visible immutable Function version.
    ///
    /// The server resolves and returns one exact version document. This is a
    /// resolution point, not a mutable alias: later registrations do not
    /// change the returned object. LanceDB Embedded databases return
    /// [`Error::NotSupported`].
    pub async fn get_function_latest(
        &self,
        name: impl AsRef<str>,
        namespace_path: &[String],
    ) -> Result<crate::function::FunctionVersion> {
        self.internal
            .get_function_latest(name.as_ref(), namespace_path)
            .await
    }

    /// List every published immutable Function version in `namespace_path` of
    /// the remote catalog. Functions in child namespaces are not included.
    ///
    /// Results are ordered by Function name then numeric version, using
    /// `SHOW FUNCTIONS HISTORY`. LanceDB Embedded databases return [`Error::NotSupported`].
    ///
    /// # Example
    ///
    /// ```no_run
    /// # async fn list_functions(
    /// #     connection: &lancedb::Connection,
    /// # ) -> Result<(), Box<dyn std::error::Error>> {
    /// use futures::TryStreamExt;
    /// let mut functions = connection.list_functions(&[], Default::default());
    /// while let Some(function) = functions.try_next().await? {
    ///     println!("{} {}", function.name(), function.version());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Results are fetched lazily, one page at a time. See [`Listing`]
    /// for cached-result and continuation-token semantics. Errors terminate iteration.
    ///
    pub fn list_functions(
        &self,
        namespace_path: &[String],
        options: ListingOptions,
    ) -> Listing<crate::function::FunctionVersion> {
        let database = self.database().clone();
        let namespace_path = namespace_path.to_vec();
        Listing::new(options, move |options| {
            let database = database.clone();
            let namespace_path = namespace_path.clone();
            async move { database.list_functions(&namespace_path, options).await }
        })
    }

    /// Remove one published Function revision, preserving sibling revisions and their grants.
    ///
    /// Returns `true` when the requested revision was removed and `false` for
    /// a repeated drop or a missing name. A revision never published under an
    /// existing name is an error. Only the last visible revision's removal
    /// releases the name and schedules object cleanup. LanceDB Embedded databases
    /// return [`Error::NotSupported`].
    pub async fn drop_function(
        &self,
        name: impl AsRef<str>,
        version: impl AsRef<str>,
        namespace_path: &[String],
    ) -> Result<bool> {
        self.internal
            .drop_function(name.as_ref(), version.as_ref(), namespace_path)
            .await
    }

    /// Internal bridge for the Python binding to preserve the public bool API
    /// while forwarding advisory SQL warnings to Python's existing warning
    /// mechanism.
    #[doc(hidden)]
    pub async fn drop_function_with_warnings(
        &self,
        name: impl AsRef<str>,
        version: impl AsRef<str>,
        namespace_path: &[String],
    ) -> Result<(bool, Vec<String>)> {
        self.internal
            .drop_function_with_warnings(name.as_ref(), version.as_ref(), namespace_path)
            .await
    }

    /// Drop one Function revision and return its SQL query handle.
    ///
    /// The boolean reports removal of the requested revision from the catalog.
    /// Sibling revisions and their grants remain available. The query job retains
    /// its query ID, and repeated waits confirm that revision's removal. Dropping
    /// the last visible revision releases the name and schedules background object
    /// cleanup. Local databases return [`Error::NotSupported`].
    pub async fn drop_function_async(
        &self,
        name: impl AsRef<str>,
        version: impl AsRef<str>,
        namespace_path: &[String],
    ) -> Result<(bool, crate::job::Job)> {
        self.internal
            .drop_function_async(name.as_ref(), version.as_ref(), namespace_path)
            .await
    }

    /// Register storage access in this database. Names follow Secret namespace rules.
    ///
    /// ```
    /// # async fn example(db: &lancedb::Connection) -> lancedb::Result<()> {
    /// use lancedb::storage_integration::CreateStorageIntegrationRequest;
    /// let info = db.create_storage_integration("raw", CreateStorageIntegrationRequest::s3("s3://customer-bucket/raw/", "arn:aws:iam::123456789012:role/access"), &[]).await?;
    /// println!("{}", info.configuration_instructions);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn create_storage_integration(
        &self,
        name: impl AsRef<str>,
        request: crate::storage_integration::CreateStorageIntegrationRequest,
        namespace_path: &[String],
    ) -> Result<crate::storage_integration::StorageIntegrationInfo> {
        validate_secret_reference(name.as_ref(), namespace_path)?;
        self.internal
            .create_storage_integration(name.as_ref(), request, namespace_path)
            .await
    }
    /// Describe a storage integration, returning secret references without credential values.
    pub async fn describe_storage_integration(
        &self,
        name: impl AsRef<str>,
        namespace_path: &[String],
    ) -> Result<crate::storage_integration::StorageIntegrationInfo> {
        validate_secret_reference(name.as_ref(), namespace_path)?;
        self.internal
            .describe_storage_integration(name.as_ref(), namespace_path)
            .await
    }
    /// Lazily list storage integrations in a namespace of this database.
    pub fn list_storage_integrations(
        &self,
        namespace_path: &[String],
        options: ListingOptions,
    ) -> Listing<String> {
        let database = self.database().clone();
        let namespace_path = namespace_path.to_vec();
        Listing::new(options, move |options| {
            let database = database.clone();
            let namespace_path = namespace_path.clone();
            async move {
                validate_namespace(&namespace_path)?;
                database
                    .list_storage_integrations(&namespace_path, options)
                    .await
            }
        })
    }
    /// Drop an integration with ownership permission; integrations in use cannot be dropped.
    pub async fn drop_storage_integration(
        &self,
        name: impl AsRef<str>,
        namespace_path: &[String],
    ) -> Result<()> {
        validate_secret_reference(name.as_ref(), namespace_path)?;
        self.internal
            .drop_storage_integration(name.as_ref(), namespace_path)
            .await
    }

    /// Create a named Secret in this database.
    ///
    /// Fails if the name is taken unless [`CreateSecretBuilder::exist_ok`] is true,
    /// in which case the existing value is left unchanged. There is no API that
    /// reads a stored credential back; the only
    /// consumer is a Function that binds the Secret by name. LanceDB Embedded databases
    /// return [`Error::NotSupported`].
    ///
    /// ```
    /// # async fn example(connection: &lancedb::Connection) -> lancedb::Result<()> {
    /// connection.create_secret("api-key", "credential", &[]).exist_ok(true).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn create_secret(
        &self,
        name: impl AsRef<str>,
        value: impl AsRef<str>,
        namespace_path: &[String],
    ) -> CreateSecretBuilder {
        CreateSecretBuilder::new(
            self.internal.clone(),
            name.as_ref().to_owned(),
            value.as_ref().to_owned(),
            namespace_path.to_vec(),
        )
    }

    /// Replace the credential behind an existing Secret.
    ///
    /// Fails if it does not exist. Every Function bound to the Secret resolves
    /// the new value from its next execution, and no new Function version is
    /// minted -- which is what lets a rotation reach columns pinned to a
    /// version registered before it. LanceDB Embedded databases return
    /// [`Error::NotSupported`].
    pub async fn alter_secret(
        &self,
        name: impl AsRef<str>,
        value: impl AsRef<str>,
        namespace_path: &[String],
    ) -> Result<()> {
        validate_secret_reference(name.as_ref(), namespace_path)?;
        self.internal
            .alter_secret(name.as_ref(), value.as_ref(), namespace_path)
            .await
    }

    /// The names of every Secret in this database.
    ///
    /// Names only. No path in this API returns a stored credential, by
    /// construction rather than by policy. LanceDB Embedded databases return
    /// [`Error::NotSupported`].
    ///
    /// Results are fetched lazily, one page at a time. See [`Listing`]
    /// for cached-result and continuation-token semantics. Errors terminate iteration.
    ///
    /// ```
    /// # async fn example(connection: &lancedb::Connection) -> lancedb::Result<()> {
    /// use futures::TryStreamExt;
    /// let mut items = connection.list_secrets(&[], Default::default());
    /// while let Some(item) = items.try_next().await? {
    ///     println!("{item:?}");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn list_secrets(
        &self,
        namespace_path: &[String],
        options: ListingOptions,
    ) -> Listing<String> {
        let database = self.database().clone();
        let namespace_path = namespace_path.to_vec();
        Listing::new(options, move |options| {
            let database = database.clone();
            let namespace_path = namespace_path.clone();
            async move {
                validate_namespace(&namespace_path)?;
                database.list_secrets(&namespace_path, options).await
            }
        })
    }

    /// Drop a Secret.
    ///
    /// Functions bound to it fail at their next job, naming the Secret; that
    /// is the revocation path. The name becomes free to reuse, and a new
    /// Secret under it is picked up by everything still bound to that name.
    /// LanceDB Embedded databases return [`Error::NotSupported`].
    pub async fn drop_secret(
        &self,
        name: impl AsRef<str>,
        namespace_path: &[String],
    ) -> Result<()> {
        validate_secret_reference(name.as_ref(), namespace_path)?;
        self.internal
            .drop_secret(name.as_ref(), namespace_path)
            .await
    }

    /// What this database records about one Secret: its name and timestamps.
    ///
    /// Never the value. The type it returns has no field for one, so this is a
    /// property of the API rather than of what the caller chooses to read.
    /// LanceDB Embedded databases return [`Error::NotSupported`].
    pub async fn describe_secret(
        &self,
        name: impl AsRef<str>,
        namespace_path: &[String],
    ) -> Result<SecretInfo> {
        validate_secret_reference(name.as_ref(), namespace_path)?;
        self.internal
            .describe_secret(name.as_ref(), namespace_path)
            .await
    }

    /// Create a view: a named query the database plans on every read.
    ///
    /// The query is planned once, here, so one that cannot be planned is
    /// refused now rather than at the first read. A view holds no rows, and
    /// its readers see its sources as they are at read time.
    ///
    /// A name already taken is an error unless [`CreateViewBuilder::exist_ok`] is
    /// true, which returns the stored definition and schema without changing them.
    /// Changing a view is a drop followed by a create, each authorized against what
    /// it actually touches. LanceDB Embedded databases return [`Error::NotSupported`].
    ///
    /// # Example
    ///
    /// ```no_run
    /// # async fn view_lifecycle(
    /// #     connection: &lancedb::Connection,
    /// # ) -> Result<(), Box<dyn std::error::Error>> {
    /// let namespace = vec!["analytics".to_string()];
    ///
    /// let view = connection
    ///     .create_view(
    ///         "recent_orders",
    ///         "SELECT id, total FROM orders WHERE total > 100",
    ///         &namespace,
    ///     )
    ///     .await?;
    /// println!("{} has {} columns", view.name, view.schema.fields().len());
    ///
    /// // The query comes back as it was recorded, with the defaults its
    /// // unqualified names resolve against.
    /// let described = connection.describe_view("recent_orders", &namespace).await?;
    /// println!("{} in {:?}", described.query, described.default_namespace_path);
    ///
    /// use futures::TryStreamExt;
    /// let names: Vec<_> = connection.list_views(&namespace, Default::default()).try_collect().await?;
    /// assert!(names.iter().any(|name| name == "recent_orders"));
    ///
    /// // Dropping the view leaves `orders` untouched.
    /// connection.drop_view("recent_orders", &namespace).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn create_view(
        &self,
        name: impl AsRef<str>,
        query: impl AsRef<str>,
        namespace_path: &[String],
    ) -> CreateViewBuilder {
        CreateViewBuilder::new(
            self.internal.clone(),
            name.as_ref().to_owned(),
            query.as_ref().to_owned(),
            namespace_path.to_vec(),
        )
    }

    /// What this database records about one view: its defining query and the
    /// schema that query resolved to.
    ///
    /// The schema is the one recorded at creation. A source altered since then
    /// shows up when the view is read, not here. LanceDB Embedded databases return
    /// [`Error::NotSupported`].
    pub async fn describe_view(
        &self,
        name: impl AsRef<str>,
        namespace_path: &[String],
    ) -> Result<ViewDescription> {
        validate_view_reference(name.as_ref(), namespace_path)?;
        self.internal
            .describe_view(name.as_ref(), namespace_path)
            .await
    }

    /// Drop a view and wait for catalog removal.
    ///
    /// The tables it reads are untouched: a view holds no rows of its own.
    /// Use [`Connection::drop_view_async`] to retain its SQL query job.
    /// Completion confirms catalog removal; physical cleanup continues
    /// separately. LanceDB Embedded databases return [`Error::NotSupported`].
    pub async fn drop_view(&self, name: impl AsRef<str>, namespace_path: &[String]) -> Result<()> {
        validate_view_reference(name.as_ref(), namespace_path)?;
        self.internal.drop_view(name.as_ref(), namespace_path).await
    }

    /// Drop a view and return its SQL query job.
    ///
    /// The job has type `query` and its ID is the SQL query UUID. Await
    /// [`Job::wait`][crate::job::Job::wait] to confirm catalog removal; physical
    /// cleanup continues separately. LanceDB Embedded databases return
    /// [`Error::NotSupported`].
    pub async fn drop_view_async(
        &self,
        name: impl AsRef<str>,
        namespace_path: &[String],
    ) -> Result<crate::job::Job> {
        validate_view_reference(name.as_ref(), namespace_path)?;
        self.internal
            .drop_view_async(name.as_ref(), namespace_path)
            .await
    }

    /// The names of the views in one namespace.
    ///
    /// Names only; a definition is query metadata and comes from
    /// [`Self::describe_view`]. LanceDB Embedded databases return [`Error::NotSupported`].
    ///
    /// Results are fetched lazily, one page at a time. See [`Listing`]
    /// for cached-result and continuation-token semantics. Errors terminate iteration.
    ///
    /// ```
    /// # async fn example(connection: &lancedb::Connection) -> lancedb::Result<()> {
    /// use futures::TryStreamExt;
    /// let mut items = connection.list_views(&[], Default::default());
    /// while let Some(item) = items.try_next().await? {
    ///     println!("{item:?}");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn list_views(
        &self,
        namespace_path: &[String],
        options: ListingOptions,
    ) -> Listing<String> {
        let database = self.database().clone();
        let namespace_path = namespace_path.to_vec();
        Listing::new(options, move |options| {
            let database = database.clone();
            let namespace_path = namespace_path.clone();
            async move {
                validate_namespace(&namespace_path)?;
                database.list_views(&namespace_path, options).await
            }
        })
    }

    /// Create a property graph over tables in its namespace.
    ///
    /// The definition names the tables that hold its nodes, with each one's
    /// key column and label, and the tables that hold its edges, with the node
    /// keys each one's source and destination columns reference -- the shape
    /// of SQL/PGQ's `CREATE PROPERTY GRAPH`. The graph stores nothing else: a
    /// query reads its tables through SQL `GRAPH_TABLE`, as they are when it
    /// runs.
    ///
    /// The database checks the definition against the tables now, so one they
    /// cannot satisfy is refused here rather than at the first query. The
    /// returned description lists each table's properties as they resolved.
    /// A name another property graph holds is an error. Local databases return
    /// [`Error::NotSupported`].
    ///
    /// # Example
    ///
    /// ```no_run
    /// use futures::TryStreamExt;
    /// use lancedb::graph::{EdgeTable, Endpoint, NodeTable, PropertyGraphDefinition};
    ///
    /// # async fn graph_lifecycle(
    /// #     connection: &lancedb::Connection,
    /// # ) -> Result<(), Box<dyn std::error::Error>> {
    /// let namespace = vec!["analytics".to_string()];
    ///
    /// let definition = PropertyGraphDefinition {
    ///     nodes: vec![NodeTable::new("person", "person_id", "Person").properties(["name"])],
    ///     edges: vec![EdgeTable::new(
    ///         "knows",
    ///         "KNOWS",
    ///         Endpoint::new("src_id", "person", "person_id"),
    ///         Endpoint::new("dst_id", "person", "person_id"),
    ///     )],
    /// };
    /// let graph = connection
    ///     .create_property_graph("social", &definition, &namespace)
    ///     .await?;
    /// // The key is always a property, beside the columns asked for.
    /// println!("{:?}", graph.definition.nodes[0].properties);
    ///
    /// let names: Vec<_> = connection
    ///     .list_property_graphs(&namespace, Default::default())
    ///     .try_collect()
    ///     .await?;
    /// assert!(names.iter().any(|name| name == "social"));
    ///
    /// // Dropping the graph leaves `person` and `knows` untouched.
    /// connection.drop_property_graph("social", &namespace).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn create_property_graph(
        &self,
        name: impl AsRef<str>,
        definition: &PropertyGraphDefinition,
        namespace_path: &[String],
    ) -> Result<PropertyGraphDescription> {
        validate_property_graph_reference(name.as_ref(), namespace_path)?;
        self.internal
            .create_property_graph(name.as_ref(), definition, namespace_path)
            .await
    }

    /// What this database records about one property graph: its node and edge
    /// tables, with each table's properties as create resolved them.
    ///
    /// Local databases return [`Error::NotSupported`].
    pub async fn describe_property_graph(
        &self,
        name: impl AsRef<str>,
        namespace_path: &[String],
    ) -> Result<PropertyGraphDescription> {
        validate_property_graph_reference(name.as_ref(), namespace_path)?;
        self.internal
            .describe_property_graph(name.as_ref(), namespace_path)
            .await
    }

    /// Drop a property graph and wait for its definition to be deleted.
    ///
    /// The tables it reads are untouched: a property graph holds no rows of
    /// its own. Local databases return [`Error::NotSupported`].
    pub async fn drop_property_graph(
        &self,
        name: impl AsRef<str>,
        namespace_path: &[String],
    ) -> Result<()> {
        validate_property_graph_reference(name.as_ref(), namespace_path)?;
        self.internal
            .drop_property_graph(name.as_ref(), namespace_path)
            .await
    }

    /// The names of the property graphs in one namespace.
    ///
    /// Names only; a definition comes from [`Self::describe_property_graph`].
    /// Local databases return [`Error::NotSupported`].
    ///
    /// Results are fetched lazily, one page at a time. See [`Listing`]
    /// for cached-result and continuation-token semantics. Errors terminate iteration.
    ///
    /// ```
    /// use futures::TryStreamExt;
    ///
    /// # async fn example(connection: &lancedb::Connection) -> lancedb::Result<()> {
    /// let mut items = connection.list_property_graphs(&[], Default::default());
    /// while let Some(item) = items.try_next().await? {
    ///     println!("{item:?}");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn list_property_graphs(
        &self,
        namespace_path: &[String],
        options: ListingOptions,
    ) -> Listing<String> {
        let database = self.database().clone();
        let namespace_path = namespace_path.to_vec();
        Listing::new(options, move |options| {
            let database = database.clone();
            let namespace_path = namespace_path.clone();
            async move {
                validate_namespace(&namespace_path)?;
                database
                    .list_property_graphs(&namespace_path, options)
                    .await
            }
        })
    }

    /// Rename a table in the database.
    ///
    /// Supported in LanceDB Enterprise and by namespace backends that implement
    /// renaming. Directory namespaces support renaming tables resolved through
    /// their manifest, including tables within or across child namespaces.
    /// Directory-listing root tables cannot be renamed.
    pub async fn rename_table(
        &self,
        old_name: impl AsRef<str>,
        new_name: impl AsRef<str>,
        cur_namespace_path: &[String],
        new_namespace_path: &[String],
    ) -> Result<()> {
        self.internal
            .rename_table(
                old_name.as_ref(),
                new_name.as_ref(),
                cur_namespace_path,
                new_namespace_path,
            )
            .await
    }

    /// Get the read consistency of the connection
    pub async fn read_consistency(&self) -> Result<ReadConsistency> {
        self.internal.read_consistency().await
    }

    /// Open a server-side job by id, returning a handle with its record
    /// already populated. Fails with [`crate::Error::JobNotFound`] when the
    /// server has no such job, the way [`Connection::open_table`] does for a
    /// missing table.
    ///
    /// This is the one way in: the returned [`crate::job::Job`] answers for
    /// its own state, specification, result, failure and event history, so
    /// there is no separate connection-level call for any of them.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use lancedb::job::JobEventsRequest;
    /// # async fn open_job(
    /// #     connection: &lancedb::Connection,
    /// #     job_id: &str,
    /// # ) -> Result<(), Box<dyn std::error::Error>> {
    /// let job = connection.open_job(job_id).await?;
    /// println!("{:?} {:?}", job.state(), job.result());
    /// let done = job
    ///     .events(JobEventsRequest::default().filter("state = 'claim_complete'"))
    ///     .await?;
    /// println!("{} completions", done.iter().map(|b| b.num_rows()).sum::<usize>());
    /// # Ok(())
    /// # }
    /// ```
    pub async fn open_job(&self, job_id: impl AsRef<str>) -> Result<crate::job::Job> {
        self.internal.open_job(job_id.as_ref()).await
    }

    /// List the operator-configured GPU classes available to Function workers.
    ///
    /// The result describes configured hardware, not current free capacity.
    /// The principal needs System Usage permission. LanceDB Embedded and
    /// older Enterprise servers without `GET /v1/gpu/classes` return
    /// [`Error::NotSupported`].
    pub async fn list_gpu_classes(&self) -> Result<Vec<GpuClass>> {
        self.database().list_gpu_classes().await
    }

    /// Read the responding server's build and Function runtime information.
    ///
    /// This request does not submit a query, Function, or job. It requires
    /// System Usage permission. Embedded databases and older servers without
    /// `GET /v1/server/info` return [`Error::NotSupported`]. During a rolling
    /// upgrade, separate requests can report different query-node builds.
    ///
    /// ```no_run
    /// # async fn example(db: &lancedb::Connection) -> lancedb::Result<()> {
    /// let info = db.server_info().await?;
    /// println!("{:?}", info.query_node);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn server_info(&self) -> Result<crate::server_info::ServerInfo> {
        self.database().server_info().await
    }

    /// List server-side jobs across the database's tables.
    ///
    /// Results are fetched lazily, one page at a time. See [`Listing`]
    /// for cached-result and continuation-token semantics. Errors terminate iteration.
    ///
    /// ```
    /// # async fn example(connection: &lancedb::Connection) -> lancedb::Result<()> {
    /// use futures::TryStreamExt;
    /// let mut items = connection.list_jobs(Default::default());
    /// while let Some(item) = items.try_next().await? {
    ///     println!("{item:?}");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn list_jobs(&self, options: ListingOptions) -> Listing<JobInfo> {
        let database = self.database().clone();
        Listing::new(options, move |options| {
            let database = database.clone();
            async move { database.list_jobs(options).await }
        })
    }

    /// List jobs using server-side filters, without scanning all history in the client.
    ///
    /// Filters are preserved on every page, including when resuming with a saved
    /// token. Requests and errors occur during iteration, as with [`Self::list_jobs`].
    ///
    /// ```
    /// # async fn example(connection: &lancedb::Connection) -> lancedb::Result<()> {
    /// use futures::TryStreamExt;
    /// use lancedb::{database::JobListFilter, listing::ListingOptions};
    /// let mut filter = JobListFilter::default();
    /// filter.table = Some("events".into());
    /// let mut jobs = connection.list_jobs_filtered(filter, ListingOptions::default().page_limit(5));
    /// if let Some(job) = jobs.try_next().await? {
    ///     println!("{}", job.job_id);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn list_jobs_filtered(
        &self,
        filter: JobListFilter,
        options: ListingOptions,
    ) -> Listing<JobInfo> {
        let database = self.database().clone();
        Listing::new(options, move |options| {
            let database = database.clone();
            let filter = filter.clone();
            async move { database.list_jobs_filtered(filter, options).await }
        })
    }

    /// Request cancellation of a server-side job by id. Returns true if the
    /// server accepted the cancellation, false if no such job exists.
    pub async fn cancel_job(&self, job_id: impl AsRef<str>) -> Result<bool> {
        self.internal.cancel_job(job_id.as_ref()).await
    }

    /// Pause a server-side job by id. Its workers drain and it stays parked
    /// until resumed; see [`PauseJobStatus`] for the outcomes.
    pub async fn pause_job(&self, job_id: impl AsRef<str>) -> Result<PauseJobStatus> {
        self.internal.pause_job(job_id.as_ref()).await
    }

    /// Resume a paused server-side job by id. Its workers pick their work
    /// back up from checkpoints; see [`ResumeJobStatus`] for the outcomes.
    pub async fn resume_job(&self, job_id: impl AsRef<str>) -> Result<ResumeJobStatus> {
        self.internal.resume_job(job_id.as_ref()).await
    }

    /// Drop a table in the database.
    ///
    /// # Arguments
    /// * `name` - The name of the table to drop
    /// * `namespace_path` - The namespace path to drop the table from
    pub async fn drop_table(&self, name: impl AsRef<str>, namespace_path: &[String]) -> Result<()> {
        self.internal
            .drop_table(name.as_ref(), namespace_path)
            .await
    }

    /// Start dropping a table and return a handle to the cleanup job.
    ///
    /// The table may become unavailable before its physical data is removed.
    /// Call [`crate::job::Job::wait`] to wait for cleanup to finish. Local
    /// backends may complete the drop before returning the handle.
    pub async fn drop_table_async(
        &self,
        name: impl AsRef<str>,
        namespace_path: &[String],
    ) -> Result<crate::job::Job> {
        self.internal
            .drop_table_async(name.as_ref(), namespace_path)
            .await
    }

    /// Drop the database
    ///
    /// This is the same as dropping all of the tables
    #[deprecated(since = "0.15.1", note = "Use `drop_all_tables` instead")]
    pub async fn drop_db(&self) -> Result<()> {
        self.internal.drop_all_tables(&[]).await
    }

    /// Drops all tables in the database
    ///
    /// # Arguments
    /// * `namespace_path` - The namespace path to drop all tables from. Empty slice represents root namespace.
    pub async fn drop_all_tables(&self, namespace_path: &[String]) -> Result<()> {
        self.internal.drop_all_tables(namespace_path).await
    }

    /// Lazily list immediate child namespace names. Each request asks for at
    /// most 100 names unless `options.page_limit` is set.
    ///
    /// ```
    /// # async fn example(connection: &lancedb::Connection) -> lancedb::Result<()> {
    /// use futures::TryStreamExt;
    /// let names: Vec<String> = connection.list_namespaces(&[], Default::default())
    ///     .try_collect().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn list_namespaces(
        &self,
        namespace_path: &[String],
        options: ListingOptions,
    ) -> Listing<String> {
        let database = self.database().clone();
        let namespace_path = namespace_path.to_vec();
        Listing::new(options, move |options| {
            let database = database.clone();
            let namespace_path = namespace_path.clone();
            async move {
                validate_namespace(&namespace_path)?;
                let response = database
                    .list_namespaces(ListNamespacesRequest {
                        id: Some(namespace_path),
                        page_token: options.page_token,
                        limit: Some(options.page_limit.unwrap_or(100) as i32),
                        ..Default::default()
                    })
                    .await?;
                Ok(ListingPage {
                    items: response.namespaces,
                    page_token: response.page_token,
                })
            }
        })
    }

    /// Create a new namespace
    pub async fn create_namespace(
        &self,
        request: CreateNamespaceRequest,
    ) -> Result<CreateNamespaceResponse> {
        self.internal.create_namespace(request).await
    }

    /// Drop a namespace
    pub async fn drop_namespace(
        &self,
        request: DropNamespaceRequest,
    ) -> Result<DropNamespaceResponse> {
        self.internal.drop_namespace(request).await
    }

    /// Describe a namespace
    pub async fn describe_namespace(
        &self,
        request: DescribeNamespaceRequest,
    ) -> Result<DescribeNamespaceResponse> {
        self.internal.describe_namespace(request).await
    }

    /// Get the equivalent namespace client in the database of this connection.
    /// For LanceNamespaceDatabase, it is the underlying LanceNamespace.
    /// For ListingDatabase, it is the equivalent DirectoryNamespace.
    /// For RemoteDatabase, it is the equivalent RestNamespace.
    ///
    /// LanceDB Enterprise connections using dynamic headers forward them through the
    /// namespace client's per-request context provider.
    pub async fn namespace_client(&self) -> Result<Arc<dyn lance_namespace::LanceNamespace>> {
        self.internal.namespace_client().await
    }

    /// Get the configuration for constructing an equivalent namespace client.
    /// Returns (impl_type, properties) where:
    /// - impl_type: "dir" for DirectoryNamespace, "rest" for RestNamespace
    /// - properties: configuration properties for the namespace
    ///
    /// LanceDB Enterprise connections using dynamic headers cannot be exported because the
    /// namespace client config only carries static headers.
    pub async fn namespace_client_config(
        &self,
    ) -> Result<(String, std::collections::HashMap<String, String>)> {
        self.internal.namespace_client_config().await
    }

    /// Lazily list tables. Each request asks for at most 100 names unless
    /// `options.page_limit` is set.
    ///
    /// ```
    /// # async fn example(connection: &lancedb::Connection) -> lancedb::Result<()> {
    /// use futures::TryStreamExt;
    /// let names: Vec<String> = connection.list_tables(&[], Default::default())
    ///     .try_collect().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn list_tables(
        &self,
        namespace_path: &[String],
        options: ListingOptions,
    ) -> Listing<String> {
        let database = self.database().clone();
        let namespace_path = namespace_path.to_vec();
        Listing::new(options, move |options| {
            let database = database.clone();
            let namespace_path = namespace_path.clone();
            async move {
                validate_namespace(&namespace_path)?;
                let response = database
                    .list_tables(ListTablesRequest {
                        id: Some(namespace_path),
                        page_token: options.page_token,
                        limit: Some(options.page_limit.unwrap_or(100) as i32),
                        ..Default::default()
                    })
                    .await?;
                Ok(ListingPage {
                    items: response.tables,
                    page_token: response.page_token,
                })
            }
        })
    }

    /// Get the in-memory embedding registry.
    /// It's important to note that the embedding registry is not persisted across connections.
    /// So if a table contains embeddings, you will need to make sure that you are using a connection that has the same embedding functions registered
    pub fn embedding_registry(&self) -> &dyn EmbeddingRegistry {
        self.embedding_registry.as_ref()
    }
}

/// A request to connect to a database
#[derive(Clone, Debug)]
pub struct ConnectRequest {
    /// Database URI
    ///
    /// ### Accepted URI formats
    ///
    /// - `/path/to/database` - database on the local file system.
    /// - `s3://bucket/path/to/database` or `gs://bucket/path/to/database` - database on cloud object store
    /// - `db://dbname` - LanceDB Enterprise or LanceDB Cloud (legacy)
    /// - `db://` with a host override - LanceDB Enterprise tables in the storage root
    pub uri: String,

    #[cfg(feature = "remote")]
    pub client_config: ClientConfig,

    /// Database specific options
    pub options: HashMap<String, String>,

    /// Extra properties for the equivalent namespace client.
    ///
    /// For a local [`ListingDatabase`], these are merged into the backing
    /// `DirectoryNamespace` properties. This is useful for namespace-specific
    /// settings such as `table_version_tracking_enabled` that are distinct from
    /// storage options.
    pub namespace_client_properties: HashMap<String, String>,

    /// Use directory namespace manifests as the source of truth for native
    /// LanceDB table metadata.
    ///
    /// When enabled for a local/native connection, LanceDB returns a
    /// namespace-backed database directly. Directory listing fallback remains
    /// enabled for migration, and directory-listing-to-manifest migration is
    /// forced on.
    pub manifest_enabled: bool,

    /// The interval at which to check for updates from other processes.
    ///
    /// If None, then consistency is not checked. For performance
    /// reasons, this is the default. For strong consistency, set this to
    /// zero seconds. Then every read will check for updates from other
    /// processes. As a compromise, you can set this to a non-zero timedelta
    /// for eventual consistency. If more than that interval has passed since
    /// the last check, then the table will be checked for updates. Note: this
    /// consistency only applies to read operations. Write operations are
    /// always consistent.
    pub read_consistency_interval: Option<std::time::Duration>,

    /// Optional session for object stores and caching
    ///
    /// If provided, this session will be used instead of creating a default one.
    /// This allows for custom configuration of object store registries, caching, etc.
    pub session: Option<Arc<lance::session::Session>>,
}

#[derive(Debug)]
pub struct ConnectBuilder {
    request: ConnectRequest,
    embedding_registry: Option<Arc<dyn EmbeddingRegistry>>,
    source_collect_threshold_bytes: usize,
    #[cfg(feature = "remote")]
    oauth_config: Option<crate::remote::OAuthConfig>,
}

#[cfg(feature = "remote")]
const ENV_VARS_TO_STORAGE_OPTS: [(&str, &str); 1] =
    [("AZURE_STORAGE_ACCOUNT_NAME", "azure_storage_account_name")];

impl ConnectBuilder {
    /// Create a new [`ConnectOptions`] with the given database URI.
    pub fn new(uri: &str) -> Self {
        Self {
            request: ConnectRequest {
                uri: uri.to_string(),
                #[cfg(feature = "remote")]
                client_config: Default::default(),
                read_consistency_interval: None,
                options: HashMap::new(),
                namespace_client_properties: HashMap::new(),
                manifest_enabled: false,
                session: None,
            },
            embedding_registry: None,
            source_collect_threshold_bytes:
                crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
            #[cfg(feature = "remote")]
            oauth_config: None,
        }
    }

    /// Set the API key for LanceDB Enterprise or LanceDB Cloud (legacy).
    ///
    /// This option is only used for `db://` URIs
    /// and will be ignored for other URIs.
    ///
    /// If omitted, `db://` connections read `LANCEDB_API_KEY`. An explicit key
    /// takes precedence. An empty variable is present and sends no `x-api-key`
    /// header. The variable is not read when [`Self::oauth_config`] is set.
    ///
    /// # Arguments
    ///
    /// * `api_key` - The API key to use for the connection
    #[cfg(feature = "remote")]
    pub fn api_key(mut self, api_key: &str) -> Self {
        self.request
            .options
            .insert(OPT_REMOTE_API_KEY.to_string(), api_key.to_string());
        self
    }

    /// Set the LanceDB Cloud (legacy) region.
    ///
    /// This option is only used when connecting to LanceDB Cloud (`db://` URIs)
    /// and will be ignored for other URIs.
    ///
    /// # Arguments
    ///
    /// * `region` - The region to use for the connection
    #[cfg(feature = "remote")]
    pub fn region(mut self, region: &str) -> Self {
        self.request
            .options
            .insert(OPT_REMOTE_REGION.to_string(), region.to_string());
        self
    }

    /// Set the host override, used to connect to LanceDB Enterprise.
    ///
    /// This option is only used for `db://` URIs
    /// and will be ignored for other URIs.
    /// Use the URI `db://` together with a host override to connect to
    /// LanceDB Enterprise tables stored directly in the storage root.
    ///
    /// # Arguments
    ///
    /// * `host_override` - The host override to use for the connection
    #[cfg(feature = "remote")]
    pub fn host_override(mut self, host_override: &str) -> Self {
        self.request.options.insert(
            OPT_REMOTE_HOST_OVERRIDE.to_string(),
            host_override.to_string(),
        );
        self
    }

    /// Set the SQL service host override for a LanceDB Enterprise connection.
    ///
    /// The SQL client is initialized lazily when the connection first executes
    /// SQL and is retained for the connection's lifetime.
    #[cfg(feature = "remote")]
    pub fn sql_host_override(mut self, sql_host_override: &str) -> Self {
        self.request.options.insert(
            OPT_REMOTE_SQL_HOST_OVERRIDE.to_string(),
            sql_host_override.to_string(),
        );
        self
    }

    /// Set the database specific options
    ///
    /// See [crate::database::listing::ListingDatabaseOptions] for the options available for
    /// native LanceDB databases.
    ///
    /// See [crate::remote::db::RemoteDatabaseOptions] for the options available for
    /// LanceDB Enterprise and LanceDB Cloud (legacy).
    pub fn database_options(mut self, database_options: &dyn DatabaseOptions) -> Self {
        database_options.serialize_into_map(&mut self.request.options);
        self
    }

    /// Set the HTTP client configuration for LanceDB Enterprise or LanceDB Cloud (legacy).
    ///
    /// ```no_run
    /// # use lancedb::connect;
    /// # use lancedb::remote::*;
    /// connect("db://my_database")
    ///    .client_config(ClientConfig {
    ///      timeout_config: TimeoutConfig {
    ///        connect_timeout: Some(std::time::Duration::from_secs(5)),
    ///        ..Default::default()
    ///      },
    ///      retry_config: RetryConfig {
    ///        retries: Some(5),
    ///        ..Default::default()
    ///      },
    ///      ..Default::default()
    ///    });
    /// ```
    #[cfg(feature = "remote")]
    pub fn client_config(mut self, config: ClientConfig) -> Self {
        self.request.client_config = config;
        self
    }

    /// Configure OAuth authentication for LanceDB Enterprise.
    ///
    /// This creates an [`OAuthHeaderProvider`](crate::remote::OAuthHeaderProvider)
    /// from the given config and sets it as the header provider. OAuth cannot
    /// be combined with an API key or another header provider.
    ///
    /// Token acquisition and refresh are handled in Rust.
    #[cfg(feature = "remote")]
    pub fn oauth_config(mut self, config: crate::remote::OAuthConfig) -> Self {
        self.oauth_config = Some(config);
        self
    }

    /// Provide a custom [`EmbeddingRegistry`] to use for this connection.
    pub fn embedding_registry(mut self, registry: Arc<dyn EmbeddingRegistry>) -> Self {
        self.embedding_registry = Some(registry);
        self
    }

    /// [`AwsCredential`] to use when connecting to S3.
    #[cfg(feature = "aws")]
    #[deprecated(note = "Pass through storage_options instead")]
    pub fn aws_creds(mut self, aws_creds: AwsCredential) -> Self {
        self.request
            .options
            .insert("aws_access_key_id".into(), aws_creds.key_id.clone());
        self.request
            .options
            .insert("aws_secret_access_key".into(), aws_creds.secret_key.clone());
        if let Some(token) = &aws_creds.token {
            self.request
                .options
                .insert("aws_session_token".into(), token.clone());
        }
        self
    }

    /// Set an option for the storage layer.
    ///
    /// See available options at <https://docs.lancedb.com/storage/>
    pub fn storage_option(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.request.options.insert(key.into(), value.into());
        self
    }

    /// Set multiple options for the storage layer.
    ///
    /// See available options at <https://docs.lancedb.com/storage/>
    pub fn storage_options(
        mut self,
        pairs: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        for (key, value) in pairs {
            self.request.options.insert(key.into(), value.into());
        }
        self
    }

    /// Set an additional property for the equivalent namespace client.
    pub fn namespace_client_property(
        mut self,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        self.request
            .namespace_client_properties
            .insert(key.into(), value.into());
        self
    }

    /// Set multiple additional properties for the equivalent namespace client.
    pub fn namespace_client_properties(
        mut self,
        pairs: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        for (key, value) in pairs {
            self.request
                .namespace_client_properties
                .insert(key.into(), value.into());
        }
        self
    }

    /// Enable or disable manifest-backed directory namespace mode for local
    /// native connections.
    /// LanceDB Enterprise connections reject enabling this option with [`Error::NotSupported`].
    ///
    /// When enabled, the connection uses the directory namespace database
    /// directly for all table operations and forces
    /// `dir_listing_to_manifest_migration_enabled=true`.
    pub fn manifest_enabled(mut self, enabled: bool) -> Self {
        self.request.manifest_enabled = enabled;
        self
    }

    /// The interval at which to check for updates from other processes.
    ///
    /// If left unset, consistency is not checked. For maximum read
    /// performance, this is the default. For strong consistency, set this to
    /// zero seconds. Then every read will check for updates from other processes.
    /// As a compromise, set this to a non-zero duration for eventual consistency.
    /// If more than that duration has passed since the last read, the read will
    /// check for updates from other processes.
    ///
    /// This only affects read operations. Write operations are always
    /// consistent.
    ///
    /// # Cost
    ///
    /// Stronger consistency is not free. The smaller the interval, the more
    /// often each read pays the cost of checking for updates against object
    /// storage, raising per-read latency and cost.
    pub fn read_consistency_interval(
        mut self,
        read_consistency_interval: std::time::Duration,
    ) -> Self {
        self.request.read_consistency_interval = Some(read_consistency_interval);
        self
    }

    /// Set a custom session for object stores and caching.
    /// LanceDB Enterprise connections reject this option with [`Error::NotSupported`].
    ///
    /// By default, a new session with default configuration will be created.
    /// This method allows you to provide a custom session with your own
    /// configuration for object store registries, caching, etc.
    ///
    /// # Arguments
    ///
    /// * `session` - A custom session to use for this connection
    pub fn session(mut self, session: Arc<lance::session::Session>) -> Self {
        self.request.session = Some(session);
        self
    }

    /// Set the default non-rescannable merge source collection threshold in bytes.
    ///
    /// Defaults to 64 MiB. Tables opened or created from this connection inherit
    /// this threshold for `merge_insert`, and [`MergeInsertBuilder::source_collect_threshold_bytes`]
    /// can override it per operation.
    pub fn source_collect_threshold_bytes(mut self, bytes: usize) -> Self {
        self.source_collect_threshold_bytes = bytes;
        self
    }

    #[cfg(feature = "remote")]
    fn apply_env_defaults(
        env_var_to_remote_storage_option: &[(&str, &str)],
        options: &mut HashMap<String, String>,
    ) {
        for (env_key, opt_key) in env_var_to_remote_storage_option {
            if let Ok(env_value) = std::env::var(env_key)
                && !options.contains_key(*opt_key)
            {
                options.insert((*opt_key).to_string(), env_value);
            }
        }
    }

    #[cfg(feature = "remote")]
    fn execute_remote(self) -> Result<Connection> {
        use crate::remote::db::RemoteDatabaseOptions;

        for (option, provided) in [
            ("session", self.request.session.is_some()),
            ("manifest_enabled", self.request.manifest_enabled),
            (
                "namespace_client_properties",
                !self.request.namespace_client_properties.is_empty(),
            ),
        ] {
            if provided {
                return Err(Error::NotSupported {
                    message: format!(
                        "{option} is not supported for LanceDB Enterprise connections"
                    ),
                });
            }
        }

        let mut merged_options = self.request.options.clone();
        Self::apply_env_defaults(&ENV_VARS_TO_STORAGE_OPTS, &mut merged_options);
        let sql_host_override = merged_options.get(OPT_REMOTE_SQL_HOST_OVERRIDE).cloned();
        let options = RemoteDatabaseOptions::parse_from_map(&merged_options)?;

        let region = options.region.ok_or_else(|| Error::InvalidInput {
            message: "A region is required when connecting to LanceDB Cloud".to_string(),
        })?;
        // Match the Python client: an omitted key falls back to LANCEDB_API_KEY.
        // Leave OAuth alone so an ambient key cannot collide with oauth_config.
        let api_key = match (&self.oauth_config, &options.api_key) {
            (Some(_), None) => String::new(),
            (Some(_), Some(_)) => {
                return Err(Error::InvalidInput {
                    message:
                        "api_key and oauth_config cannot both be set when connecting to LanceDB Enterprise or LanceDB Cloud"
                            .to_string(),
                });
            }
            (None, Some(key)) => key.clone(),
            (None, None) => match std::env::var("LANCEDB_API_KEY") {
                Ok(key) => key,
                Err(_) => {
                    return Err(Error::InvalidInput {
                        message:
                            "An api_key or oauth_config is required when connecting to LanceDB Enterprise or LanceDB Cloud"
                                .to_string(),
                    });
                }
            },
        };

        if self.oauth_config.is_some() && self.request.client_config.header_provider.is_some() {
            return Err(Error::InvalidInput {
                message:
                    "oauth_config and client_config.header_provider cannot both be set when connecting to LanceDB Enterprise or LanceDB Cloud"
                        .to_string(),
            });
        }

        let mut client_config = self.request.client_config;

        if let Some(oauth_config) = self.oauth_config {
            let provider = crate::remote::OAuthHeaderProvider::new(oauth_config)?;
            client_config.header_provider =
                Some(Arc::new(provider) as Arc<dyn crate::remote::HeaderProvider>);
        }

        let storage_options = StorageOptions(options.storage_options.clone());
        let host_overrides = crate::remote::db::RemoteHostOverrides {
            rest: options.host_override,
            sql: sql_host_override,
        };
        let internal = Arc::new(crate::remote::db::RemoteDatabase::try_new(
            &self.request.uri,
            &api_key,
            &region,
            host_overrides,
            client_config,
            storage_options.into(),
            self.request.read_consistency_interval,
        )?);
        Ok(Connection {
            internal,
            embedding_registry: self
                .embedding_registry
                .unwrap_or_else(|| Arc::new(MemoryRegistry::new())),
            source_collect_threshold_bytes: self.source_collect_threshold_bytes,
        })
    }

    #[cfg(not(feature = "remote"))]
    fn execute_remote(self) -> Result<Connection> {
        Err(Error::Runtime {
            message: "cannot connect to LanceDB Enterprise or LanceDB Cloud unless the 'remote' feature is enabled"
                .to_string(),
        })
    }

    /// Establishes a connection to the database
    pub async fn execute(self) -> Result<Connection> {
        if self.request.uri.starts_with("db://") {
            self.execute_remote()
        } else if self.request.manifest_enabled {
            let internal = Arc::new(
                ListingDatabase::connect_manifest_enabled_namespace_database(&self.request).await?,
            );
            Ok(Connection {
                internal,
                embedding_registry: self
                    .embedding_registry
                    .unwrap_or_else(|| Arc::new(MemoryRegistry::new())),
                source_collect_threshold_bytes: self.source_collect_threshold_bytes,
            })
        } else {
            let internal = Arc::new(ListingDatabase::connect_with_options(&self.request).await?);
            Ok(Connection {
                internal,
                embedding_registry: self
                    .embedding_registry
                    .unwrap_or_else(|| Arc::new(MemoryRegistry::new())),
                source_collect_threshold_bytes: self.source_collect_threshold_bytes,
            })
        }
    }
}

/// Connect to a LanceDB database.
///
/// # Arguments
///
/// * `uri` - URI where the database is located, can be a local directory, supported remote cloud storage,
///   or a LanceDB Enterprise or LanceDB Cloud (legacy) database.  See [ConnectOptions::uri] for a list of accepted formats
pub fn connect(uri: &str) -> ConnectBuilder {
    ConnectBuilder::new(uri)
}

use std::collections::HashSet;

/// Operations that can be pushed down to the namespace server.
///
/// These operations will be executed on the namespace server instead of locally
/// when enabled via [`ConnectNamespaceBuilder::pushdown_operations`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NamespaceClientPushdownOperation {
    /// Execute queries on the namespace server via `query_table()` instead of locally.
    ///
    /// Queries with a nonempty `order_by` execute locally and require client access
    /// to the table storage.
    QueryTable,
    /// Execute table creation on the namespace server via `create_table()`
    /// instead of using `declare_table` + local write.
    CreateTable,
    /// Execute appends and overwrites via `namespace.insert_into_table()`.
    ///
    /// The complete input is buffered in client memory as one Arrow IPC payload.
    /// See [`ConnectNamespaceBuilder::pushdown_operation`] for input sizing
    /// and commit behavior.
    InsertIntoTable,
    /// Execute deletes with a SQL predicate via `namespace.delete_from_table()`.
    DeleteFromTable,
    /// Execute updates via `namespace.update_table()`.
    UpdateTable,
    /// Execute merge inserts via `namespace.merge_insert_into_table()`.
    ///
    /// The complete input is buffered in client memory as one Arrow IPC payload.
    /// See [`ConnectNamespaceBuilder::pushdown_operation`] for input sizing
    /// and merge semantics.
    MergeInsertIntoTable,
    /// Create indexes via `namespace.create_table_index()`.
    CreateTableIndex,
}

pub struct ConnectNamespaceBuilder {
    ns_impl: String,
    properties: HashMap<String, String>,
    storage_options: HashMap<String, String>,
    namespace_client_properties: HashMap<String, String>,
    read_consistency_interval: Option<std::time::Duration>,
    embedding_registry: Option<Arc<dyn EmbeddingRegistry>>,
    session: Option<Arc<lance::session::Session>>,
    source_collect_threshold_bytes: usize,
    pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
}

impl ConnectNamespaceBuilder {
    fn new(ns_impl: &str, properties: HashMap<String, String>) -> Self {
        Self {
            ns_impl: ns_impl.to_string(),
            properties,
            storage_options: HashMap::new(),
            namespace_client_properties: HashMap::new(),
            read_consistency_interval: None,
            embedding_registry: None,
            session: None,
            source_collect_threshold_bytes:
                crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
            pushdown_operations: HashSet::new(),
        }
    }

    /// Set an option for the storage layer.
    ///
    /// See available options at <https://docs.lancedb.com/storage/>
    pub fn storage_option(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.storage_options.insert(key.into(), value.into());
        self
    }

    /// Set multiple options for the storage layer.
    ///
    /// See available options at <https://docs.lancedb.com/storage/>
    pub fn storage_options(
        mut self,
        pairs: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        for (key, value) in pairs {
            self.storage_options.insert(key.into(), value.into());
        }
        self
    }

    /// Set an additional namespace client property.
    pub fn namespace_client_property(
        mut self,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        self.namespace_client_properties
            .insert(key.into(), value.into());
        self
    }

    /// Set multiple additional namespace client properties.
    pub fn namespace_client_properties(
        mut self,
        pairs: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        for (key, value) in pairs {
            self.namespace_client_properties
                .insert(key.into(), value.into());
        }
        self
    }

    /// The interval at which to check for updates from other processes.
    ///
    /// If left unset, consistency is not checked. For maximum read
    /// performance, this is the default. For strong consistency, set this to
    /// zero seconds. Then every read will check for updates from other processes.
    /// As a compromise, set this to a non-zero duration for eventual consistency.
    pub fn read_consistency_interval(
        mut self,
        read_consistency_interval: std::time::Duration,
    ) -> Self {
        self.read_consistency_interval = Some(read_consistency_interval);
        self
    }

    /// Provide a custom [`EmbeddingRegistry`] to use for this connection.
    pub fn embedding_registry(mut self, registry: Arc<dyn EmbeddingRegistry>) -> Self {
        self.embedding_registry = Some(registry);
        self
    }

    /// Set a custom session for object stores and caching.
    ///
    /// By default, a new session with default configuration will be created.
    /// This method allows you to provide a custom session with your own
    /// configuration for object store registries, caching, etc.
    pub fn session(mut self, session: Arc<lance::session::Session>) -> Self {
        self.session = Some(session);
        self
    }

    /// Set the default non-rescannable merge source collection threshold in bytes.
    pub fn source_collect_threshold_bytes(mut self, bytes: usize) -> Self {
        self.source_collect_threshold_bytes = bytes;
        self
    }

    /// Add operations to push down to the namespace server.
    ///
    /// When operations are added, they will be executed on the namespace server
    /// instead of locally. This can improve performance by reducing data transfer
    /// and leveraging server-side compute resources.
    ///
    /// Available operations:
    /// - [`NamespaceClientPushdownOperation::QueryTable`]: Execute queries via `namespace.query_table()`
    /// - [`NamespaceClientPushdownOperation::CreateTable`]: Execute table creation via `namespace.create_table()`
    /// - [`NamespaceClientPushdownOperation::InsertIntoTable`]: Execute appends and overwrites
    /// - [`NamespaceClientPushdownOperation::DeleteFromTable`]: Execute SQL deletes
    /// - [`NamespaceClientPushdownOperation::UpdateTable`]: Execute updates
    /// - [`NamespaceClientPushdownOperation::MergeInsertIntoTable`]: Execute merge inserts
    /// - [`NamespaceClientPushdownOperation::CreateTableIndex`]: Execute index creation
    ///
    /// Mutations with unsupported namespace options return an error before the write.
    /// Mutations target the handle's branch, and version-pinned handles are read-only.
    ///
    /// Insert and merge pushdown buffer the complete Arrow IPC payload in client
    /// memory before sending a single request, even with a `RecordBatchReader`.
    /// Use a bounded input whose encoded size fits comfortably in client memory
    /// and within any server request size limit. For larger sources, omit the
    /// corresponding pushdown option and use direct LanceDB Embedded ingestion
    /// on a connection with write access to the table storage.
    ///
    /// Splitting an append across calls creates separate commits. Readers can see
    /// partial results, and earlier appends remain committed if a later call fails.
    /// Each merge treats its input as the entire source. Splitting it can change
    /// the result. For example, `when_not_matched_by_source_delete` can delete
    /// a row whose match appears in another call.
    ///
    /// Queries with a nonempty `order_by` or a dynamic projection
    /// (`Select::dynamic`) run in Embedded. This also applies to vector and
    /// full-text searches with `disable_scoring_autoprojection` set.
    /// These queries require the client to have read access to the table storage.
    ///
    /// By default, no operations are pushed down (all executed locally).
    pub fn pushdown_operation(mut self, operation: NamespaceClientPushdownOperation) -> Self {
        self.pushdown_operations.insert(operation);
        self
    }

    /// Add multiple operations to push down to the namespace server.
    ///
    /// See [`Self::pushdown_operation`] for details.
    pub fn pushdown_operations(
        mut self,
        operations: impl IntoIterator<Item = NamespaceClientPushdownOperation>,
    ) -> Self {
        self.pushdown_operations.extend(operations);
        self
    }

    /// Execute the connection
    pub async fn execute(self) -> Result<Connection> {
        use crate::database::namespace::LanceNamespaceDatabase;

        let mut properties = self.properties;
        properties.extend(self.namespace_client_properties);

        let internal = Arc::new(
            LanceNamespaceDatabase::connect(
                &self.ns_impl,
                properties,
                self.storage_options,
                self.read_consistency_interval,
                self.session,
                self.pushdown_operations,
            )
            .await?,
        );

        Ok(Connection {
            internal,
            embedding_registry: self
                .embedding_registry
                .unwrap_or_else(|| Arc::new(MemoryRegistry::new())),
            source_collect_threshold_bytes: self.source_collect_threshold_bytes,
        })
    }
}

/// Connect to a LanceDB database through a namespace.
///
/// See [`ConnectNamespaceBuilder::pushdown_operation`] for execution options
/// and input size guidance for pushed-down writes.
///
/// # Arguments
///
/// * `ns_impl` - The namespace implementation to use (e.g., "dir" for directory-based, "rest" for REST API)
/// * `properties` - Configuration properties for the namespace implementation
pub fn connect_namespace(
    ns_impl: &str,
    properties: HashMap<String, String>,
) -> ConnectNamespaceBuilder {
    ConnectNamespaceBuilder::new(ns_impl, properties)
}

#[cfg(all(test, feature = "remote"))]
mod test_utils {
    use super::*;
    impl Connection {
        pub fn new_with_handler<T>(
            handler: impl Fn(reqwest::Request) -> http::Response<T> + Clone + Send + Sync + 'static,
        ) -> Self
        where
            T: Into<reqwest::Body>,
        {
            let internal = Arc::new(crate::remote::db::RemoteDatabase::new_mock(handler));
            Self {
                internal,
                embedding_registry: Arc::new(MemoryRegistry::new()),
                source_collect_threshold_bytes:
                    crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
            }
        }

        pub fn new_with_handler_and_config<T>(
            handler: impl Fn(reqwest::Request) -> http::Response<T> + Clone + Send + Sync + 'static,
            config: crate::remote::ClientConfig,
        ) -> Self
        where
            T: Into<reqwest::Body>,
        {
            let internal = Arc::new(crate::remote::db::RemoteDatabase::new_mock_with_config(
                handler, config,
            ));
            Self {
                internal,
                embedding_registry: Arc::new(MemoryRegistry::new()),
                source_collect_threshold_bytes:
                    crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::{DataType, Field, Schema};
    use lance_testing::datagen::{BatchGenerator, IncrementingInt32};
    use tempfile::tempdir;

    use crate::database::listing::{ListingDatabaseOptions, OPT_NEW_TABLE_V2_MANIFEST_PATHS};
    use crate::database::namespace::LanceNamespaceDatabase;
    use crate::table::NativeTable;
    use crate::test_utils::connection::new_test_connection;

    use super::*;

    #[tokio::test]
    async fn test_connect() {
        let tc = new_test_connection().await.unwrap();
        assert_eq!(tc.connection.uri(), tc.uri);
    }

    #[tokio::test]
    async fn test_connect_relative_path_starting_with_db() {
        struct DirCleanup(std::path::PathBuf);
        impl Drop for DirCleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        let dir_name = format!("db_connect_test_{}", uuid::Uuid::new_v4());
        let _cleanup = DirCleanup(std::path::PathBuf::from(&dir_name));

        let conn = connect(&dir_name).execute().await.expect(
            "relative local path starting with 'db' should not be treated as a remote db:// URI",
        );
        assert_eq!(conn.uri(), dir_name);
        assert!(conn.table_names().execute().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_local_connection_rejects_sql_queries() {
        let directory = tempdir().unwrap();
        let connection = connect(directory.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        assert!(matches!(
            connection.execute_query_async("SELECT 1").execute().await,
            Err(Error::NotSupported { .. })
        ));
        assert!(matches!(
            connection.describe_query(uuid::Uuid::nil()).await,
            Err(Error::NotSupported { .. })
        ));
    }

    /// Marker for a re-exec of this test binary. The value is the libtest name.
    #[cfg(feature = "remote")]
    const LANCEDB_API_KEY_TEST_CHILD: &str = "LANCEDB_API_KEY_TEST_CHILD";

    #[cfg(feature = "remote")]
    fn lancedb_api_key_libtest_name(function: &str) -> String {
        let module_path = module_path!();
        let prefix = concat!(env!("CARGO_PKG_NAME"), "::");
        let relative = module_path.strip_prefix(prefix).unwrap_or(module_path);
        format!("{relative}::{function}")
    }

    /// Applies `LANCEDB_API_KEY` on a child process, then runs one test case.
    ///
    /// `std::env::set_var` and `remove_var` are unsound once other threads in
    /// this process exist. A `serial_test` lock does not cover those threads,
    /// and restoring the variable from `Drop` has the same race. The child is
    /// this test binary filtered to the one case, with the variable set or
    /// removed before spawn.
    #[cfg(feature = "remote")]
    fn run_lancedb_api_key_child(test_name: &str, api_key: Option<&str>) {
        let executable = std::env::current_exe().expect("current test executable");
        let mut command = std::process::Command::new(executable);
        command
            .args(["--exact", test_name, "--nocapture", "--test-threads=1"])
            .env(LANCEDB_API_KEY_TEST_CHILD, test_name)
            .env("CARGO_TERM_COLOR", "never");
        match api_key {
            Some(api_key) => {
                command.env("LANCEDB_API_KEY", api_key);
            }
            None => {
                command.env_remove("LANCEDB_API_KEY");
            }
        }
        let output = command
            .output()
            .unwrap_or_else(|error| panic!("failed to spawn {test_name}: {error}"));
        let combined = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        let completed = format!("LANCEDB_API_KEY_CASE_OK {test_name}");
        assert!(
            output.status.success()
                && combined.contains("test result: ok. 1 passed;")
                && combined.contains(&completed),
            "child {test_name} failed ({})\n{combined}",
            output.status,
        );
    }

    #[cfg(feature = "remote")]
    fn lancedb_api_key_case_entered(function: &str, api_key: Option<&str>) -> bool {
        let test_name = lancedb_api_key_libtest_name(function);
        if std::env::var(LANCEDB_API_KEY_TEST_CHILD).ok().as_deref() == Some(test_name.as_str()) {
            true
        } else {
            run_lancedb_api_key_child(&test_name, api_key);
            false
        }
    }

    #[cfg(feature = "remote")]
    fn lancedb_api_key_case_ok(function: &str) {
        use std::io::Write;

        let test_name = lancedb_api_key_libtest_name(function);
        let mut stderr = std::io::stderr().lock();
        writeln!(stderr, "LANCEDB_API_KEY_CASE_OK {test_name}")
            .expect("write LANCEDB_API_KEY case marker");
        stderr.flush().expect("flush LANCEDB_API_KEY case marker");
    }

    #[cfg(feature = "remote")]
    macro_rules! lancedb_api_key_test {
        ($name:ident, $api_key:expr, $body:block) => {
            #[tokio::test]
            async fn $name() {
                const CASE: &str = stringify!($name);
                if !lancedb_api_key_case_entered(CASE, $api_key) {
                    return;
                }
                $body
                lancedb_api_key_case_ok(CASE);
            }
        };
    }

    #[cfg(feature = "remote")]
    async fn remote_api_key_header(api_key: Option<&str>) -> Result<Option<String>> {
        let mut builder = connect("db://my-db")
            .region("us-east-1")
            .host_override("https://example.com");
        if let Some(api_key) = api_key {
            builder = builder.api_key(api_key);
        }
        let connection = builder.execute().await?;
        let (_namespace, properties) = connection.namespace_client_config().await?;
        Ok(properties.get("header.x-api-key").cloned())
    }

    #[cfg(feature = "remote")]
    lancedb_api_key_test!(
        test_connect_remote_lancedb_api_key_from_env,
        Some("env-api-key"),
        {
            let header = remote_api_key_header(None)
                .await
                .expect("LANCEDB_API_KEY should satisfy a remote connection");
            assert_eq!(header.as_deref(), Some("env-api-key"));
        }
    );

    #[cfg(feature = "remote")]
    lancedb_api_key_test!(
        test_connect_remote_lancedb_api_key_explicit_wins,
        Some("env-api-key"),
        {
            let header = remote_api_key_header(Some("explicit-api-key"))
                .await
                .expect("explicit api_key should still connect");
            assert_eq!(header.as_deref(), Some("explicit-api-key"));
        }
    );

    #[cfg(feature = "remote")]
    lancedb_api_key_test!(
        test_connect_remote_empty_lancedb_api_key_sends_no_header,
        Some(""),
        {
            // Python uses `api_key is None`, so an empty LANCEDB_API_KEY is present.
            let header = remote_api_key_header(None)
                .await
                .expect("an empty LANCEDB_API_KEY should still connect");
            assert_eq!(header, None);
        }
    );

    #[cfg(feature = "remote")]
    lancedb_api_key_test!(
        test_connect_remote_lancedb_api_key_required_when_unset,
        None,
        {
            let result = connect("db://my-db").region("us-east-1").execute().await;
            match result {
                Err(Error::InvalidInput { message })
                    if message
                        == "An api_key or oauth_config is required when connecting to LanceDB Enterprise or LanceDB Cloud" =>
                    {}
                Err(err) => panic!("expected missing api key error, got {err:?}"),
                Ok(_) => panic!("expected missing api key error, got a connection"),
            }
        }
    );

    #[cfg(feature = "remote")]
    lancedb_api_key_test!(
        test_connect_remote_lancedb_api_key_ignored_for_oauth,
        Some("env-api-key"),
        {
            let oauth_config = crate::remote::OAuthConfig {
                issuer_url: "https://issuer.example.com".to_string(),
                client_id: "client-id".to_string(),
                client_secret: Some("secret".to_string()),
                scopes: vec!["scope".to_string()],
                flow: crate::remote::OAuthFlow::ClientCredentials,
                client_auth_method: None,
                refresh_buffer_secs: None,
                resource: None,
                audience: None,
                token_cache: None,
            };

            connect("db://my-db")
                .region("us-east-1")
                .host_override("https://example.com")
                .oauth_config(oauth_config)
                .execute()
                .await
                .expect("oauth_config should connect without consuming LANCEDB_API_KEY");
        }
    );

    #[cfg(feature = "remote")]
    #[test]
    fn test_apply_env_defaults() {
        let env_key = "PATH";
        let env_val = std::env::var(env_key).expect("PATH should be set in test environment");
        let opts_key = "test_apply_env_defaults_environment_variable_opts_key";

        let mut options = HashMap::new();
        ConnectBuilder::apply_env_defaults(&[(env_key, opts_key)], &mut options);
        assert_eq!(Some(&env_val), options.get(opts_key));

        options.insert(opts_key.to_string(), "EXPLICIT-VALUE".to_string());
        ConnectBuilder::apply_env_defaults(&[(env_key, opts_key)], &mut options);
        assert_eq!(Some(&"EXPLICIT-VALUE".to_string()), options.get(opts_key));
    }

    #[cfg(feature = "remote")]
    #[tokio::test]
    async fn test_connect_rejects_api_key_with_oauth_config() {
        let oauth_config = crate::remote::OAuthConfig {
            issuer_url: "https://issuer.example.com".to_string(),
            client_id: "client-id".to_string(),
            client_secret: Some("secret".to_string()),
            scopes: vec!["scope".to_string()],
            flow: crate::remote::OAuthFlow::ClientCredentials,
            client_auth_method: None,
            refresh_buffer_secs: None,
            resource: None,
            audience: None,
            token_cache: None,
        };

        let result = ConnectBuilder::new("db://my-container/my-prefix")
            .region("us-east-1")
            .api_key("my-api-key")
            .oauth_config(oauth_config)
            .execute()
            .await;

        match result {
            Err(Error::InvalidInput { message })
                if message
                    == "api_key and oauth_config cannot both be set when connecting to LanceDB Enterprise or LanceDB Cloud" =>
                {}
            Err(err) => panic!("expected InvalidInput, got {err:?}"),
            Ok(_) => panic!("expected api_key and oauth_config to be rejected"),
        }
    }

    #[cfg(feature = "remote")]
    #[tokio::test]
    async fn test_connect_remote_storage_root() {
        let conn = ConnectBuilder::new("db://")
            .region("us-east-1")
            .api_key("my-api-key")
            .host_override("https://example.com")
            .execute()
            .await
            .unwrap();

        let (impl_name, properties) = conn.namespace_client_config().await.unwrap();
        assert_eq!(impl_name, "rest");
        assert_eq!(properties["uri"], "https://example.com");
        assert!(
            !properties.contains_key("header.x-lancedb-database"),
            "storage-root connections must not send the x-lancedb-database header"
        );

        let result = ConnectBuilder::new("db://")
            .region("us-east-1")
            .api_key("my-api-key")
            .execute()
            .await;
        assert!(matches!(
            result,
            Err(Error::InvalidInput { message })
                if message.contains("A host override is required")
        ));
    }

    #[cfg(feature = "remote")]
    #[tokio::test]
    async fn test_connect_rejects_header_provider_with_oauth_config() {
        #[derive(Debug)]
        struct TestHeaderProvider;

        #[async_trait::async_trait]
        impl crate::remote::HeaderProvider for TestHeaderProvider {
            async fn get_headers(&self) -> Result<HashMap<String, String>> {
                Ok(HashMap::from([(
                    "authorization".to_string(),
                    "Bearer token".to_string(),
                )]))
            }
        }

        let oauth_config = crate::remote::OAuthConfig {
            issuer_url: "https://issuer.example.com".to_string(),
            client_id: "client-id".to_string(),
            client_secret: Some("secret".to_string()),
            scopes: vec!["scope".to_string()],
            flow: crate::remote::OAuthFlow::ClientCredentials,
            client_auth_method: None,
            refresh_buffer_secs: None,
            resource: None,
            audience: None,
            token_cache: None,
        };
        let client_config = crate::remote::ClientConfig {
            header_provider: Some(
                Arc::new(TestHeaderProvider) as Arc<dyn crate::remote::HeaderProvider>
            ),
            ..Default::default()
        };

        let result = ConnectBuilder::new("db://my-container/my-prefix")
            .region("us-east-1")
            .client_config(client_config)
            .oauth_config(oauth_config)
            .execute()
            .await;

        match result {
            Err(Error::InvalidInput { message })
                if message
                    == "oauth_config and client_config.header_provider cannot both be set when connecting to LanceDB Enterprise or LanceDB Cloud" =>
                {}
            Err(err) => panic!("expected InvalidInput, got {err:?}"),
            Ok(_) => panic!("expected header_provider and oauth_config to be rejected"),
        }
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_connect_relative() {
        let tmp_dir = tempdir().unwrap();
        let uri = std::fs::canonicalize(tmp_dir.path().to_str().unwrap()).unwrap();

        let current_dir = std::env::current_dir().unwrap();
        let ancestors = current_dir.ancestors();
        let relative_ancestors = vec![".."; ancestors.count()];

        let relative_root = std::path::PathBuf::from(relative_ancestors.join("/"));
        let relative_uri = relative_root.join(&uri);

        let db = connect(relative_uri.to_str().unwrap())
            .execute()
            .await
            .unwrap();

        assert_eq!(db.uri(), relative_uri.to_str().unwrap().to_string());
    }

    #[tokio::test]
    async fn test_connect_with_namespace_client_properties() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let db = connect(uri)
            .namespace_client_property("table_version_tracking_enabled", "true")
            .namespace_client_property("manifest_enabled", "true")
            .execute()
            .await
            .unwrap();

        let (ns_impl, properties) = db.namespace_client_config().await.unwrap();
        assert_eq!(ns_impl, "dir");
        assert_eq!(properties.get("root"), Some(&uri.to_string()));
        assert_eq!(
            properties.get("table_version_tracking_enabled"),
            Some(&"true".to_string())
        );
        assert_eq!(
            properties.get("manifest_enabled"),
            Some(&"true".to_string())
        );
    }

    #[tokio::test]
    async fn test_connect_with_manifest_enabled_uses_directory_namespace() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let db = connect(uri)
            .manifest_enabled(true)
            .storage_option("timeout", "30s")
            .namespace_client_property("manifest_enabled", "false")
            .namespace_client_property("dir_listing_to_manifest_migration_enabled", "false")
            .execute()
            .await
            .unwrap();

        assert!(
            db.database()
                .as_any()
                .downcast_ref::<LanceNamespaceDatabase>()
                .is_some()
        );
        assert_eq!(db.uri(), uri);

        let (ns_impl, properties) = db.namespace_client_config().await.unwrap();
        assert_eq!(ns_impl, "dir");
        assert_eq!(properties.get("root"), Some(&uri.to_string()));
        assert_eq!(
            properties.get("manifest_enabled"),
            Some(&"true".to_string())
        );
        assert_eq!(
            properties.get("dir_listing_to_manifest_migration_enabled"),
            Some(&"true".to_string())
        );
        assert_eq!(properties.get("storage.timeout"), Some(&"30s".to_string()));
    }

    #[tokio::test]
    async fn test_manifest_enabled_rejects_commit_engine_uri() {
        let Err(err) = connect("s3+ddb://bucket/db?ddbTableName=manifest")
            .manifest_enabled(true)
            .execute()
            .await
        else {
            panic!("expected manifest-enabled s3+ddb connection to fail");
        };
        assert!(
            matches!(err, Error::NotSupported { message } if message.contains("commit engine URI schemes"))
        );

        let Err(err) = connect("s3://bucket/db?engine=ddb&ddbTableName=manifest")
            .manifest_enabled(true)
            .execute()
            .await
        else {
            panic!("expected manifest-enabled engine query connection to fail");
        };
        assert!(
            matches!(err, Error::NotSupported { message } if message.contains("commit engine"))
        );
    }

    #[tokio::test]
    async fn test_manifest_enabled_connection_migrates_root_listing_table() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));

        connect(uri)
            .execute()
            .await
            .unwrap()
            .create_empty_table("legacy", schema)
            .execute()
            .await
            .unwrap();

        let db = connect(uri).manifest_enabled(true).execute().await.unwrap();
        let tables = db.table_names().execute().await.unwrap();
        assert_eq!(tables, vec!["legacy".to_string()]);
        db.open_table("legacy").execute().await.unwrap();
    }

    #[tokio::test]
    async fn test_manifest_enabled_preserves_new_table_options() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let options = ListingDatabaseOptions::builder()
            .enable_v2_manifest_paths(true)
            .build();
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));

        let table = connect(uri)
            .manifest_enabled(true)
            .database_options(&options)
            .execute()
            .await
            .unwrap()
            .create_empty_table("v1_manifest", schema)
            .storage_option(OPT_NEW_TABLE_V2_MANIFEST_PATHS, "false")
            .execute()
            .await
            .unwrap();

        let native_table = table
            .base_table()
            .as_any()
            .downcast_ref::<NativeTable>()
            .unwrap();
        assert!(!native_table.uses_v2_manifest_paths().await.unwrap());
    }

    #[tokio::test]
    async fn test_manifest_enabled_vend_input_storage_options() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));

        let table = connect(uri)
            .manifest_enabled(true)
            .storage_option("test_storage_option", "test_value")
            .namespace_client_property("vend_input_storage_options", "true")
            .namespace_client_property(
                "vend_input_storage_options_refresh_interval_millis",
                "60000",
            )
            .execute()
            .await
            .unwrap()
            .create_empty_table("vended", schema)
            .execute()
            .await
            .unwrap();

        let storage_options = table.latest_storage_options().await.unwrap().unwrap();
        assert_eq!(
            storage_options.get("test_storage_option"),
            Some(&"test_value".to_string())
        );
        assert!(storage_options.contains_key("expires_at_millis"));
    }

    #[tokio::test]
    async fn test_table_names() {
        let tc = new_test_connection().await.unwrap();
        let db = tc.connection;
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
        let mut names = Vec::with_capacity(100);
        for _ in 0..100 {
            let name = uuid::Uuid::new_v4().to_string();
            names.push(name.clone());
            db.create_empty_table(name, schema.clone())
                .execute()
                .await
                .unwrap();
        }
        names.sort();
        let tables = db.table_names().limit(100).execute().await.unwrap();

        assert_eq!(tables, names);

        let tables = db
            .table_names()
            .start_after(&names[30])
            .limit(100)
            .execute()
            .await
            .unwrap();

        assert_eq!(tables, names[31..]);

        let tables = db
            .table_names()
            .start_after(&names[30])
            .limit(7)
            .execute()
            .await
            .unwrap();

        assert_eq!(tables, names[31..38]);

        let tables = db.table_names().limit(7).execute().await.unwrap();

        assert_eq!(tables, names[..7]);
    }

    #[tokio::test]
    async fn test_list_tables_walks_page_boundaries() {
        let tc = new_test_connection().await.unwrap();
        if tc.is_remote {
            // What resumes a page is the server's to decide, and asserting it here would be
            // asserting the server's contract rather than this one.
            return;
        }
        let db = tc.connection;
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
        let mut names = Vec::with_capacity(5);
        for _ in 0..5 {
            let name = uuid::Uuid::new_v4().to_string();
            names.push(name.clone());
            db.create_empty_table(name, schema.clone())
                .execute()
                .await
                .unwrap();
        }
        names.sort();

        let seen = futures::TryStreamExt::try_collect::<Vec<_>>(
            db.list_tables(&[], ListingOptions::default().page_limit(2)),
        )
        .await
        .unwrap();
        assert_eq!(seen, names);
    }

    #[tokio::test]
    async fn test_table_listing_defaults_and_zero_limit() {
        let tempdir = tempfile::tempdir().unwrap();
        // Listing discovers physical entries without opening the datasets.
        let names: Vec<_> = (0..130).map(|i| format!("t{i:03}")).collect();
        for name in &names {
            std::fs::create_dir(tempdir.path().join(format!("{name}.lance"))).unwrap();
        }
        let db = connect(tempdir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        assert_eq!(db.table_names().execute().await.unwrap(), names);
        assert!(
            db.table_names()
                .limit(0)
                .execute()
                .await
                .unwrap()
                .is_empty()
        );

        let mut listing = db.list_tables(&[], ListingOptions::default());
        assert_eq!(listing.num_page_results(), 0);
        let first = listing.next_page().await.unwrap().unwrap();
        assert_eq!(first.items, names[..100]);
        assert!(first.page_token.is_some());
        let second = listing.next_page().await.unwrap().unwrap();
        assert_eq!(second.items, names[100..]);
        assert!(second.page_token.is_none());
        assert!(listing.next_page().await.unwrap().is_none());

        let mut all = db.list_tables(&[], ListingOptions::default().page_limit(200));
        assert_eq!(all.next_page().await.unwrap().unwrap().items, names);
        let mut invalid = db.list_tables(&[], ListingOptions::default().page_limit(0));
        assert!(invalid.next_page().await.is_err());
    }

    #[tokio::test]
    async fn test_open_table() {
        let tc = new_test_connection().await.unwrap();
        let db = tc.connection;

        assert_eq!(db.table_names().execute().await.unwrap().len(), 0);
        // open non-exist table
        assert!(matches!(
            db.open_table("invalid_table").execute().await,
            Err(crate::Error::TableNotFound { .. })
        ));

        assert_eq!(db.table_names().execute().await.unwrap().len(), 0);

        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
        db.create_empty_table("table1", schema)
            .execute()
            .await
            .unwrap();
        db.open_table("table1").execute().await.unwrap();
        let tables = db.table_names().execute().await.unwrap();
        assert_eq!(tables, vec!["table1".to_owned()]);
    }

    #[tokio::test]
    async fn drop_table() {
        let tc = new_test_connection().await.unwrap();
        let db = tc.connection;

        if tc.is_remote {
            // All the typical endpoints such as s3:///, file-object-store:///, etc. treat drop_table
            // as idempotent.
            assert!(db.drop_table("invalid_table", &[]).await.is_ok());
        } else {
            // The behavior of drop_table when using a file:/// endpoint differs from all other
            // object providers, in that it returns an error when deleting a non-existent table.
            assert!(matches!(
                db.drop_table("invalid_table", &[]).await,
                Err(crate::Error::TableNotFound { .. }),
            ));
        }

        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
        db.create_empty_table("table1", schema.clone())
            .execute()
            .await
            .unwrap();
        db.drop_table("table1", &[]).await.unwrap();

        let tables = db.table_names().execute().await.unwrap();
        assert_eq!(tables.len(), 0);
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_clone_table_target_already_exists(
        #[values("source", "target")] target: &str,
        #[values(false, true)] enable_v2_manifest_paths: bool,
    ) {
        use crate::query::ExecutableQuery;
        use futures::TryStreamExt;

        let tmp_dir = tempdir().unwrap();
        let options = ListingDatabaseOptions::builder()
            .enable_v2_manifest_paths(enable_v2_manifest_paths)
            .build();
        let db = connect(tmp_dir.path().to_str().unwrap())
            .database_options(&options)
            .execute()
            .await
            .unwrap();
        let source_data = arrow_array::record_batch!(("id", Int32, [0, 1, 2])).unwrap();
        let target_data = arrow_array::record_batch!(("id", Int32, [10, 11])).unwrap();
        db.create_table("source", source_data.clone())
            .execute()
            .await
            .unwrap();
        db.create_table("target", target_data.clone())
            .execute()
            .await
            .unwrap();

        let source_uri = tmp_dir.path().join("source.lance");
        let err = db
            .clone_table(target, source_uri.to_str().unwrap())
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::TableAlreadyExists { name } if name == target),
            "unexpected clone error: {err:?}"
        );

        let preserved = db
            .clone_table(target, "missing-source.lance")
            .exist_ok(true)
            .execute()
            .await
            .unwrap();
        assert_eq!(preserved.name(), target);

        // Reopen both tables to verify that the failed clone left their data and versions intact.
        for (name, expected_data) in [("source", source_data), ("target", target_data)] {
            let table = db.open_table(name).execute().await.unwrap();
            assert_eq!(table.version().await.unwrap(), 1);
            assert_eq!(table.list_versions().await.unwrap().len(), 1);
            let batches = table
                .query()
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(batches, vec![expected_data]);
        }
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_clone_table(#[values(false, true)] exist_ok: bool) {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let db = connect(uri).execute().await.unwrap();

        // Create a source table with some data
        let mut batch_gen = BatchGenerator::new()
            .col(Box::new(IncrementingInt32::new().named("id")))
            .col(Box::new(IncrementingInt32::new().named("value")));
        let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
            Box::new(batch_gen.batches(5, 100));

        let source_table = db
            .create_table("source_table", reader)
            .execute()
            .await
            .unwrap();

        // Get the source table URI
        let source_table_path = tmp_dir.path().join("source_table.lance");
        let source_uri = source_table_path.to_str().unwrap();

        // Clone the table
        let cloned_table = db
            .clone_table("cloned_table", source_uri)
            .exist_ok(exist_ok)
            .execute()
            .await
            .unwrap();

        // Verify the cloned table exists
        let table_names = db.table_names().execute().await.unwrap();
        assert!(table_names.contains(&"source_table".to_string()));
        assert!(table_names.contains(&"cloned_table".to_string()));

        // Verify the cloned table has the same schema
        assert_eq!(
            source_table.schema().await.unwrap(),
            cloned_table.schema().await.unwrap()
        );

        // Verify the cloned table has the same data
        let source_count = source_table.count_rows(None).await.unwrap();
        let cloned_count = cloned_table.count_rows(None).await.unwrap();
        assert_eq!(source_count, cloned_count);
    }

    #[tokio::test]
    async fn test_clone_table_preserves_embedding_registry() {
        use crate::embeddings::{EmbeddingDefinition, EmbeddingFunction};
        use crate::test_utils::embeddings::MockEmbed;
        use arrow_array::record_batch;

        let registry = Arc::new(MemoryRegistry::new());
        let mock_embed: Arc<dyn EmbeddingFunction> = Arc::new(MockEmbed::new("mock", 4));
        registry.register("mock", mock_embed).unwrap();

        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let db = connect(uri)
            .embedding_registry(registry)
            .execute()
            .await
            .unwrap();

        let initial = record_batch!(("text", Utf8, ["hello", "world"])).unwrap();
        db.create_table("source_table", initial)
            .add_embedding(EmbeddingDefinition::new("text", "mock", Some("vec")))
            .unwrap()
            .execute()
            .await
            .unwrap();

        let source_table_path = tmp_dir.path().join("source_table.lance");
        let cloned_table = db
            .clone_table("cloned_table", source_table_path.to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let extra = record_batch!(("text", Utf8, ["cloned"])).unwrap();
        cloned_table.add(extra).execute().await.unwrap();
        assert_eq!(cloned_table.count_rows(None).await.unwrap(), 3);
    }

    #[tokio::test]
    async fn base_scoped_only_provider_isolates_scopes_refreshes_expired_and_propagates_force() {
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct ControlledProvider {
            next: Mutex<Option<HashMap<String, String>>>,
            fetch_calls: AtomicUsize,
            force_calls: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl StorageOptionsProvider for ControlledProvider {
            async fn fetch_storage_options(
                &self,
            ) -> lance_core::Result<Option<HashMap<String, String>>> {
                self.fetch_calls.fetch_add(1, Ordering::SeqCst);
                Ok(self.next.lock().unwrap().clone())
            }

            async fn force_fetch_storage_options(
                &self,
            ) -> lance_core::Result<Option<HashMap<String, String>>> {
                self.force_calls.fetch_add(1, Ordering::SeqCst);
                Ok(self.next.lock().unwrap().clone())
            }

            fn provider_id(&self) -> String {
                "controlled-base-scoped-spy".to_string()
            }
        }

        let future_expiry = (std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            + 3_600_000)
            .to_string();

        let initial_ns = HashMap::from([
            ("primary_marker".to_string(), "primary-only".to_string()),
            ("expires_at_millis".to_string(), future_expiry.clone()),
            ("base_1.marker".to_string(), "expired-b1".to_string()),
            ("base_1.expires_at_millis".to_string(), "1".to_string()),
            ("base_2.marker".to_string(), "valid-b2".to_string()),
            (
                "base_2.expires_at_millis".to_string(),
                future_expiry.clone(),
            ),
        ]);
        let caller_static = HashMap::from([
            ("primary_caller".to_string(), "drop-me".to_string()),
            ("base_1.caller_opt".to_string(), "keep-b1".to_string()),
        ]);

        let inner = Arc::new(ControlledProvider {
            next: Mutex::new(Some(HashMap::from([
                (
                    "primary_marker".to_string(),
                    "primary-refreshed".to_string(),
                ),
                ("base_1.marker".to_string(), "fresh-b1".to_string()),
                (
                    "base_1.expires_at_millis".to_string(),
                    future_expiry.clone(),
                ),
                ("base_2.marker".to_string(), "fresh-b2".to_string()),
                (
                    "base_2.expires_at_millis".to_string(),
                    future_expiry.clone(),
                ),
            ]))),
            fetch_calls: AtomicUsize::new(0),
            force_calls: AtomicUsize::new(0),
        });

        let parent = BaseScopedOnlyStorageOptionsProvider::parent_accessor(
            caller_static,
            &initial_ns,
            inner.clone(),
        );
        let base1 = parent.scoped_to_base(Some(1));
        let base2 = parent.scoped_to_base(Some(2));

        // Initial options must be isolated per base and drop all primary keys.
        let init1 = base1.initial_storage_options().unwrap();
        assert_eq!(init1.get("marker").map(String::as_str), Some("expired-b1"));
        assert_eq!(init1.get("caller_opt").map(String::as_str), Some("keep-b1"));
        assert!(!init1.contains_key("primary_marker"));
        assert!(!init1.contains_key("primary_caller"));

        // Reading fresh base_2 must hit initial cache without refreshing.
        let b2_opts = base2.get_storage_options().await.unwrap().0;
        assert_eq!(b2_opts.get("marker").map(String::as_str), Some("valid-b2"));
        assert!(!b2_opts.contains_key("primary_marker"));
        assert!(!b2_opts.contains_key("caller_opt"));
        assert_eq!(inner.fetch_calls.load(Ordering::SeqCst), 0);

        // Reading expired base_1 triggers a single refresh and preserves caller_opt.
        let b1_opts = base1.get_storage_options().await.unwrap().0;
        assert_eq!(b1_opts.get("marker").map(String::as_str), Some("fresh-b1"));
        assert_eq!(
            b1_opts.get("caller_opt").map(String::as_str),
            Some("keep-b1")
        );
        assert!(!b1_opts.contains_key("primary_marker"));
        assert_eq!(inner.fetch_calls.load(Ordering::SeqCst), 1);

        // Second read of now-fresh base_1 hits cache.
        let b1_cached = base1.get_storage_options().await.unwrap().0;
        assert_eq!(
            b1_cached.get("marker").map(String::as_str),
            Some("fresh-b1")
        );
        assert_eq!(inner.fetch_calls.load(Ordering::SeqCst), 1);

        // Forced refresh propagates through scoped provider -> BaseScopedOnly -> inner,
        // and omitting base_1.* in the response must never fall back to primary or base_2.
        *inner.next.lock().unwrap() = Some(HashMap::from([
            ("primary_marker".to_string(), "must-not-leak".to_string()),
            ("base_2.marker".to_string(), "only-b2".to_string()),
        ]));
        let forced = base1
            .provider()
            .unwrap()
            .force_fetch_storage_options()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(inner.force_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            forced.get("caller_opt").map(String::as_str),
            Some("keep-b1")
        );
        assert!(!forced.contains_key("marker"));
        assert!(!forced.contains_key("primary_marker"));

        // If the inner provider returns None while base_1's initial credentials are expired,
        // a fresh accessor must reject instead of serving expired credentials.
        let expired_inner = Arc::new(ControlledProvider {
            next: Mutex::new(None),
            fetch_calls: AtomicUsize::new(0),
            force_calls: AtomicUsize::new(0),
        });
        let expired_parent = BaseScopedOnlyStorageOptionsProvider::parent_accessor(
            HashMap::new(),
            &initial_ns,
            expired_inner,
        );
        let err = expired_parent
            .scoped_to_base(Some(1))
            .get_storage_options()
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("expired"),
            "expected expiration error when provider returns None, got: {err}"
        );
    }
}
