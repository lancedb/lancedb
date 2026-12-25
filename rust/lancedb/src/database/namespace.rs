// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Namespace-based database implementation that delegates table management to lance-namespace

use lance_datafusion::utils::StreamingWriteSource;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use lance::dataset::{ReadParams, WriteMode, builder::DatasetBuilder};
use lance::io::commit::namespace_manifest::LanceNamespaceExternalManifestStore;
use lance_io::storage::{
    LanceNamespaceStorageOptionsProvider, StorageOptionsAccessor, StorageOptionsProvider,
    StorageParams,
};
use lance_namespace::{
    LanceNamespace,
    error::{ErrorCode, NamespaceError},
    models::{
        CreateNamespaceRequest, CreateNamespaceResponse, DeclareTableRequest,
        DescribeNamespaceRequest, DescribeNamespaceResponse, DescribeTableRequest,
        DescribeTableResponse, DropNamespaceRequest, DropNamespaceResponse, DropTableRequest,
        ListNamespacesRequest, ListNamespacesResponse, ListTablesRequest, ListTablesResponse,
        RenameTableRequest,
    },
};
use lance_namespace_impls::ConnectBuilder;
use lance_table::io::commit::CommitHandler;
use lance_table::io::commit::external_manifest::ExternalManifestCommitHandler;

use crate::blob::ensure_blob_storage_version;
use crate::connection::{
    LayeredStorageOptionsProvider, NamespaceClientPushdownOperation, merge_storage_options,
};
use crate::database::ReadConsistency;
use crate::database::listing::{
    ListingDatabaseOptions, NewTableConfig, take_request_creation_overrides,
};
use crate::database::read_freshness::{
    FreshnessBaselines, ReadFreshnessContextProvider, TableFreshness,
};
use crate::error::{Error, Result};
use crate::table::{NativeTable, map_namespace_lance_error};

use super::{
    BaseTable, CloneTableRequest, CreateTableMode, CreateTableRequest as DbCreateTableRequest,
    Database, OpenTableRequest, TableNamesRequest,
};

/// Returns true if the given `lance::Error` (anywhere in its source chain) is a
/// `NamespaceError` with the requested `ErrorCode`.
fn has_namespace_error_code(err: &lance::Error, target: ErrorCode) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = current {
        if let Some(ns_err) = e.downcast_ref::<NamespaceError>() {
            return ns_err.code() == target;
        }
        current = e.source();
    }
    false
}

/// Returns true if the given `lance::Error` (anywhere in its source chain) is a
/// `NamespaceError::TableAlreadyExists`.
fn is_table_already_exists_namespace_error(err: &lance::Error) -> bool {
    has_namespace_error_code(err, ErrorCode::TableAlreadyExists)
}

/// Returns true if the given `lance::Error` (anywhere in its source chain) is a
/// `NamespaceError::TableNotFound`.
fn is_table_not_found_namespace_error(err: &lance::Error) -> bool {
    has_namespace_error_code(err, ErrorCode::TableNotFound)
}

/// Disambiguates whether a `describe_table` response represents a declared-only
/// stub (no realized manifest yet) vs an existing materialized table.
fn is_declared_only_describe(desc: &DescribeTableResponse, from_declare_conflict: bool) -> bool {
    match desc.is_only_declared {
        Some(only_declared) => only_declared,
        None if from_declare_conflict => !(desc.version.is_some() && desc.schema.is_some()),
        None => false,
    }
}

/// Object-id delimiter default (matches `RestNamespaceBuilder`'s); overridable
/// via the `delimiter` property.
const DEFAULT_NAMESPACE_DELIMITER: &str = "$";

/// A database implementation that uses lance-namespace for table management
pub struct LanceNamespaceDatabase {
    namespace: Arc<dyn LanceNamespace>,
    // Storage options to be inherited by tables
    storage_options: HashMap<String, String>,
    // Read consistency interval for tables
    read_consistency_interval: Option<std::time::Duration>,
    // Optional session for object stores and caching
    session: Option<Arc<lance::session::Session>>,
    // database URI
    uri: String,
    // Operations to push down to the namespace server
    pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
    // Namespace implementation type (e.g., "dir", "rest")
    ns_impl: String,
    // Namespace properties used to construct the namespace client
    ns_properties: HashMap<String, String>,
    // Options for tables created by this connection
    new_table_config: NewTableConfig,
    // Per-table read-freshness baselines, shared with the context provider.
    freshness_baselines: FreshnessBaselines,
    // Delimiter for building freshness keys; see `table_freshness`.
    delimiter: String,
}

fn resolve_delimiter(ns_properties: &HashMap<String, String>) -> String {
    ns_properties
        .get("delimiter")
        .cloned()
        .unwrap_or_else(|| DEFAULT_NAMESPACE_DELIMITER.to_string())
}

impl LanceNamespaceDatabase {
    pub fn from_namespace_client(
        namespace_client: Arc<dyn LanceNamespace>,
        namespace_client_impl: String,
        namespace_client_properties: HashMap<String, String>,
        storage_options: HashMap<String, String>,
        read_consistency_interval: Option<std::time::Duration>,
        session: Option<Arc<lance::session::Session>>,
        namespace_client_pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
    ) -> Self {
        // Client is pre-built, so we can't install the freshness provider here;
        // baselines are still tracked for a uniform bump path.
        let delimiter = resolve_delimiter(&namespace_client_properties);
        Self {
            namespace: namespace_client,
            storage_options,
            read_consistency_interval,
            session,
            uri: format!("namespace://{}", namespace_client_impl),
            pushdown_operations: namespace_client_pushdown_operations,
            ns_impl: namespace_client_impl,
            ns_properties: namespace_client_properties,
            new_table_config: NewTableConfig::default(),
            freshness_baselines: Arc::new(Mutex::new(HashMap::new())),
            delimiter,
        }
    }

    pub(crate) fn with_uri(mut self, uri: impl Into<String>) -> Self {
        self.uri = uri.into();
        self
    }

    pub async fn connect(
        ns_impl: &str,
        ns_properties: HashMap<String, String>,
        storage_options: HashMap<String, String>,
        read_consistency_interval: Option<std::time::Duration>,
        session: Option<Arc<lance::session::Session>>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
    ) -> Result<Self> {
        let options = ListingDatabaseOptions::parse_from_map(&storage_options)?;
        Self::connect_with_new_table_config(
            ns_impl,
            ns_properties,
            options.storage_options,
            read_consistency_interval,
            session,
            pushdown_operations,
            options.new_table_config,
        )
        .await
    }

    pub(crate) async fn connect_with_new_table_config(
        ns_impl: &str,
        ns_properties: HashMap<String, String>,
        storage_options: HashMap<String, String>,
        read_consistency_interval: Option<std::time::Duration>,
        session: Option<Arc<lance::session::Session>>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
        new_table_config: NewTableConfig,
    ) -> Result<Self> {
        let mut builder = ConnectBuilder::new(ns_impl);
        for (key, value) in ns_properties.clone() {
            builder = builder.property(key, value);
        }
        if let Some(ref sess) = session {
            builder = builder.session(sess.clone());
        }

        // Install the read-freshness provider before building the client.
        let freshness_baselines: FreshnessBaselines = Arc::new(Mutex::new(HashMap::new()));
        builder = builder.context_provider(Arc::new(ReadFreshnessContextProvider::new(
            freshness_baselines.clone(),
            read_consistency_interval,
        )));

        let namespace = builder.connect().await.map_err(|e| Error::InvalidInput {
            message: format!("Failed to connect to namespace: {:?}", e),
        })?;

        let delimiter = resolve_delimiter(&ns_properties);
        Ok(Self {
            namespace,
            storage_options,
            read_consistency_interval,
            session,
            uri: format!("namespace://{}", ns_impl),
            pushdown_operations,
            ns_impl: ns_impl.to_string(),
            ns_properties,
            new_table_config,
            freshness_baselines,
            delimiter,
        })
    }

    /// Build a table's freshness handle, keyed to match the `object_id` the
    /// namespace client sends on reads (table-id parts joined by the delimiter).
    fn table_freshness(&self, namespace_path: &[String], name: &str) -> TableFreshness {
        let mut parts = namespace_path.to_vec();
        parts.push(name.to_string());
        let key = parts.join(&self.delimiter);
        TableFreshness::new(self.freshness_baselines.clone(), key)
    }

    fn apply_new_table_config(
        &self,
        params: &mut lance::dataset::WriteParams,
        request: &DbCreateTableRequest,
    ) -> Result<()> {
        let overrides = take_request_creation_overrides(params)?;

        params.data_storage_version = overrides
            .data_storage_version
            .or(params.data_storage_version)
            .or(self.new_table_config.data_storage_version);

        if let Some(enable_v2_manifest_paths) = overrides
            .enable_v2_manifest_paths
            .or(self.new_table_config.enable_v2_manifest_paths)
        {
            params.enable_v2_manifest_paths = enable_v2_manifest_paths;
        }

        let data_schema = request.data.schema();
        if let Some(enable_stable_row_ids) = overrides
            .enable_stable_row_ids
            .or(self.new_table_config.enable_stable_row_ids)
        {
            params.enable_stable_row_ids = enable_stable_row_ids;
        }

        super::listing::apply_auto_cleanup(
            params,
            overrides
                .auto_cleanup_interval
                .or(self.new_table_config.auto_cleanup_interval),
            overrides
                .auto_cleanup_older_than_secs
                .or(self.new_table_config.auto_cleanup_older_than_secs),
        )?;

        ensure_blob_storage_version(data_schema.as_ref(), params);

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn open_existing_for_exist_ok(
        &self,
        name: &str,
        namespace_path: &[String],
        callback: crate::database::TableBuilderCallback,
        request_schema: &arrow_schema::Schema,
        write_params: Option<&lance::dataset::WriteParams>,
        table_uri: &str,
        storage_options: Option<&HashMap<String, String>>,
    ) -> Result<Arc<dyn BaseTable>> {
        let req = OpenTableRequest {
            name: name.to_string(),
            namespace_path: namespace_path.to_vec(),
            index_cache_size: None,
            lance_read_params: None,
            location: None,
            namespace_client: None,
            managed_versioning: None,
        };
        let mut req = (callback)(req);
        if req
            .lance_read_params
            .as_ref()
            .and_then(|params| params.store_params.as_ref())
            .is_none()
            && let Some(write_store_params) = write_params.and_then(|wp| wp.store_params.as_ref())
        {
            req.lance_read_params
                .get_or_insert_with(ReadParams::default)
                .store_params = Some(write_store_params.clone());
        }
        let mut merged_storage_options = self.storage_options.clone();
        if let Some(opts) = storage_options {
            merged_storage_options.extend(opts.clone());
        }
        let exist_ok_grants = crate::database::exist_ok_base_store_params(
            table_uri,
            (!merged_storage_options.is_empty()).then_some(&merged_storage_options),
            write_params,
        );
        let table = if exist_ok_grants.is_empty() {
            self.open_table(req).await?
        } else {
            self.open_table_with_base_store_params(req, exist_ok_grants)
                .await?
        };
        let table_schema = table.schema().await?;
        let table_lance_schema = lance_core::datatypes::Schema::try_from(table_schema.as_ref())
            .map_err(|e| Error::Schema {
                message: e.to_string(),
            })?;
        let request_schema = super::inherit_managed_blob_policy(request_schema, &table_schema);
        let request_lance_schema = lance_core::datatypes::Schema::try_from(request_schema.as_ref())
            .map_err(|e| Error::Schema {
                message: e.to_string(),
            })?;
        let compare_options = lance_core::datatypes::SchemaCompareOptions {
            compare_metadata: true,
            ..Default::default()
        };
        if !table_lance_schema.compare_with_options(&request_lance_schema, &compare_options) {
            return Err(Error::Schema {
                message: "Provided schema does not match existing table schema".to_string(),
            });
        }
        Ok(table)
    }

    fn namespace_storage_root(&self) -> Option<&str> {
        self.ns_properties
            .get("root")
            .map(String::as_str)
            .or_else(|| (!self.uri.starts_with("namespace://")).then_some(self.uri.as_str()))
    }

    fn source_is_under_namespace(&self, source_uri: &str) -> bool {
        self.namespace_storage_root().is_some_and(|root| {
            lance_io::storage::storage_prefix_match(root, source_uri)
                .ok()
                .flatten()
                .is_some()
        })
    }

    fn build_clone_source_read_params(&self, source_under_ns: bool) -> ReadParams {
        let store_options = if source_under_ns && !self.storage_options.is_empty() {
            StorageParams {
                storage_options_accessor: Some(Arc::new(
                    StorageOptionsAccessor::with_static_options(self.storage_options.clone()),
                )),
                ..Default::default()
            }
        } else {
            StorageParams::default()
        };
        ReadParams {
            store_params: Some(store_options),
            session: self.session.clone(),
            ..Default::default()
        }
    }

    fn build_clone_target_store_params(
        &self,
        table_id: &[String],
        initial_storage_options: Option<HashMap<String, String>>,
    ) -> StorageParams {
        let mut store_params = StorageParams::default();
        let caller_storage_options = self.storage_options.clone();
        if !caller_storage_options.is_empty() {
            merge_storage_options(&mut store_params, caller_storage_options.clone());
        }
        if let Some(storage_opts) = initial_storage_options {
            merge_storage_options(&mut store_params, storage_opts);
        }
        if let Some(initial_options) = store_params
            .storage_options()
            .cloned()
            .filter(|options| !options.is_empty())
        {
            let namespace_provider: Arc<dyn StorageOptionsProvider> =
                Arc::new(LanceNamespaceStorageOptionsProvider::new(
                    self.namespace.clone(),
                    table_id.to_vec(),
                ));
            let provider: Arc<dyn StorageOptionsProvider> = Arc::new(
                LayeredStorageOptionsProvider::new(caller_storage_options, namespace_provider),
            );
            store_params.storage_options_accessor = Some(Arc::new(
                StorageOptionsAccessor::with_initial_and_provider(initial_options, provider),
            ));
        }
        store_params
    }

    async fn open_existing_for_clone_exist_ok(
        &self,
        target_table_name: String,
        target_namespace_path: Vec<String>,
        source_uri: String,
        source_under_ns: bool,
    ) -> Result<Arc<dyn BaseTable>> {
        let mut extra_base_store_params = HashMap::new();
        if !source_under_ns {
            extra_base_store_params.insert(source_uri, StorageParams::default());
        }
        self.open_table_with_base_store_params(
            OpenTableRequest {
                name: target_table_name,
                namespace_path: target_namespace_path,
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: None,
                managed_versioning: None,
            },
            extra_base_store_params,
        )
        .await
    }
}

impl std::fmt::Debug for LanceNamespaceDatabase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LanceNamespaceDatabase")
            .field("storage_options", &self.storage_options)
            .field("read_consistency_interval", &self.read_consistency_interval)
            .field("pushdown_operations", &self.pushdown_operations)
            .finish()
    }
}

impl std::fmt::Display for LanceNamespaceDatabase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LanceNamespaceDatabase")
    }
}

#[async_trait]
impl Database for LanceNamespaceDatabase {
    fn uri(&self) -> &str {
        &self.uri
    }

    fn session(&self) -> Option<Arc<lance::session::Session>> {
        self.session.clone()
    }

    async fn read_consistency(&self) -> Result<ReadConsistency> {
        if let Some(interval) = self.read_consistency_interval {
            if interval.is_zero() {
                Ok(ReadConsistency::Strong)
            } else {
                Ok(ReadConsistency::Eventual(interval))
            }
        } else {
            Ok(ReadConsistency::Manual)
        }
    }

    async fn list_namespaces(
        &self,
        request: ListNamespacesRequest,
    ) -> Result<ListNamespacesResponse> {
        Ok(self.namespace.list_namespaces(request).await?)
    }

    async fn create_namespace(
        &self,
        request: CreateNamespaceRequest,
    ) -> Result<CreateNamespaceResponse> {
        Ok(self.namespace.create_namespace(request).await?)
    }

    async fn drop_namespace(&self, request: DropNamespaceRequest) -> Result<DropNamespaceResponse> {
        Ok(self.namespace.drop_namespace(request).await?)
    }

    async fn describe_namespace(
        &self,
        request: DescribeNamespaceRequest,
    ) -> Result<DescribeNamespaceResponse> {
        Ok(self.namespace.describe_namespace(request).await?)
    }

    async fn table_names(&self, request: TableNamesRequest) -> Result<Vec<String>> {
        self.table_names_with_prefix(request, None).await
    }

    async fn table_names_with_prefix(
        &self,
        request: TableNamesRequest,
        prefix: Option<&str>,
    ) -> Result<Vec<String>> {
        let prefix = prefix.filter(|p| !p.is_empty());
        if request.limit == Some(0) {
            return Ok(Vec::new());
        }
        if let Some(prefix) = prefix
            && crate::database::prefix_past_start_after(prefix, request.start_after.as_deref())
        {
            return Ok(Vec::new());
        }

        // Namespace tokens are opaque, and pages need not arrive in name order.
        // Collect the listing before applying the name cursor and overall limit.
        let mut names = Vec::new();
        let mut page_token = None;
        let mut seen_tokens = HashSet::new();
        loop {
            let response = self
                .namespace
                .list_tables(ListTablesRequest {
                    id: Some(request.namespace_path.clone()),
                    page_token,
                    ..Default::default()
                })
                .await?;
            names.extend(response.tables.into_iter().filter(|name| {
                prefix.is_none_or(|p| name.starts_with(p))
                    && request
                        .start_after
                        .as_deref()
                        .is_none_or(|start_after| name.as_str() > start_after)
            }));
            let Some(token) = response.page_token.filter(|token| !token.is_empty()) else {
                break;
            };
            if !seen_tokens.insert(token.clone()) {
                return Err(Error::Runtime {
                    message: "Namespace table listing response repeated a page_token".into(),
                });
            }
            page_token = Some(token);
        }

        names.sort();
        if let Some(limit) = request.limit {
            names.truncate(limit as usize);
        }
        Ok(names)
    }

    async fn list_tables(&self, request: ListTablesRequest) -> Result<ListTablesResponse> {
        Ok(self.namespace.list_tables(request).await?)
    }

    async fn create_table(&self, request: DbCreateTableRequest) -> Result<Arc<dyn BaseTable>> {
        let request_schema = request.data.arrow_schema();
        // Refuse a bad declaration before the namespace records a table.
        crate::table::computed_columns::ensure_declarations_are_planned(
            &request_schema,
            self.session
                .as_deref()
                .and_then(lance::session::Session::datafusion_session),
        )?;
        let mut table_id = request.namespace_path.clone();
        table_id.push(request.name.clone());
        let mut existing_table = None;

        let mut request = request;
        match &request.mode {
            CreateTableMode::Create => {}
            CreateTableMode::Overwrite => {
                let describe_request = DescribeTableRequest {
                    id: Some(table_id.clone()),
                    ..Default::default()
                };
                existing_table = self.namespace.describe_table(describe_request).await.ok();
            }
            CreateTableMode::ExistOk(_) => {
                let describe_request = DescribeTableRequest {
                    id: Some(table_id.clone()),
                    check_declared: Some(true),
                    ..Default::default()
                };
                let describe_result = self.namespace.describe_table(describe_request).await;
                if let Ok(desc) = describe_result
                    && desc.is_only_declared != Some(true)
                {
                    let CreateTableMode::ExistOk(callback) =
                        std::mem::replace(&mut request.mode, CreateTableMode::Create)
                    else {
                        unreachable!();
                    };
                    return self
                        .open_existing_for_exist_ok(
                            &request.name,
                            &request.namespace_path,
                            callback,
                            &request_schema,
                            request.write_options.lance_write_params.as_ref(),
                            desc.location.as_deref().unwrap_or(""),
                            desc.storage_options.as_ref(),
                        )
                        .await;
                }
            }
        }

        let mut table_id = request.namespace_path.clone();
        table_id.push(request.name.clone());

        let declare_request = DeclareTableRequest {
            id: Some(table_id.clone()),
            ..Default::default()
        };

        let (location, namespace_storage_options, managed_versioning) = {
            if let Some(response) = existing_table {
                let loc = response.location.ok_or_else(|| Error::Runtime {
                    message: "Table location is missing from describe_table response".to_string(),
                })?;
                let opts = response.storage_options.filter(|o| !o.is_empty());
                (loc, opts, response.managed_versioning)
            } else {
                match self.namespace.declare_table(declare_request).await {
                    Ok(response) => {
                        let loc = response.location.ok_or_else(|| Error::Runtime {
                            message: "Table location is missing from declare_table response"
                                .to_string(),
                        })?;
                        let opts = response
                            .storage_options
                            .filter(|o: &HashMap<String, String>| !o.is_empty());
                        (loc, opts, response.managed_versioning)
                    }
                    Err(e)
                        if matches!(
                            request.mode,
                            CreateTableMode::Create | CreateTableMode::ExistOk(_)
                        ) && is_table_already_exists_namespace_error(&e) =>
                    {
                        // A declare conflict can either mean (a) the table was previously
                        // *declared* but never written (in which case we should proceed and
                        // create it), or (b) the table is fully realized (in which case the
                        // user is creating something that already exists and we should
                        // surface TableAlreadyExists or open it for ExistOk). Ask the
                        // namespace to check whether the table is declared-only, falling
                        // back to version+schema presence for legacy servers.
                        let response = self
                            .namespace
                            .describe_table(DescribeTableRequest {
                                id: Some(table_id.clone()),
                                check_declared: Some(true),
                                ..Default::default()
                            })
                            .await
                            .map_err(|describe_err| {
                                map_namespace_lance_error(describe_err, &request.name)
                            })?;

                        if !is_declared_only_describe(&response, true) {
                            if matches!(request.mode, CreateTableMode::ExistOk(_)) {
                                let CreateTableMode::ExistOk(callback) =
                                    std::mem::replace(&mut request.mode, CreateTableMode::Create)
                                else {
                                    unreachable!();
                                };
                                return self
                                    .open_existing_for_exist_ok(
                                        &request.name,
                                        &request.namespace_path,
                                        callback,
                                        &request_schema,
                                        request.write_options.lance_write_params.as_ref(),
                                        response.location.as_deref().unwrap_or(""),
                                        response.storage_options.as_ref(),
                                    )
                                    .await;
                            }
                            return Err(Error::TableAlreadyExists {
                                name: request.name.clone(),
                            });
                        }

                        let loc = response.location.ok_or_else(|| Error::Runtime {
                            message: "Table location is missing from describe_table response"
                                .to_string(),
                        })?;
                        let opts = response
                            .storage_options
                            .filter(|o: &HashMap<String, String>| !o.is_empty());
                        (loc, opts, response.managed_versioning)
                    }
                    Err(e) => {
                        return Err(map_namespace_lance_error(e, &request.name));
                    }
                }
            }
        };

        // Build write params with storage options and commit handler
        let mut params = request
            .write_options
            .lance_write_params
            .clone()
            .unwrap_or_default();
        self.apply_new_table_config(&mut params, &request)?;

        if matches!(request.mode, CreateTableMode::Overwrite) {
            params.mode = WriteMode::Overwrite;
        }

        // Set up storage options with precedence: connection < table < namespace.
        let store_params = params
            .store_params
            .get_or_insert_with(StorageParams::default);
        let table_storage_options = store_params.storage_options().cloned().unwrap_or_default();
        let mut caller_storage_options = self.storage_options.clone();
        caller_storage_options.extend(table_storage_options);
        let exist_ok_storage_options = if matches!(request.mode, CreateTableMode::ExistOk(_)) {
            namespace_storage_options.clone()
        } else {
            None
        };
        if !caller_storage_options.is_empty() {
            merge_storage_options(store_params, caller_storage_options.clone());
        }
        if let Some(storage_opts) = namespace_storage_options {
            merge_storage_options(store_params, storage_opts);
        }
        if let Some(initial_options) = store_params
            .storage_options()
            .cloned()
            .filter(|options| !options.is_empty())
        {
            let namespace_provider: Arc<dyn StorageOptionsProvider> = Arc::new(
                LanceNamespaceStorageOptionsProvider::new(self.namespace.clone(), table_id.clone()),
            );
            let provider: Arc<dyn StorageOptionsProvider> = Arc::new(
                LayeredStorageOptionsProvider::new(caller_storage_options, namespace_provider),
            );
            store_params.storage_options_accessor = Some(Arc::new(
                StorageOptionsAccessor::with_initial_and_provider(initial_options, provider),
            ));
        }

        let location = NativeTable::canonicalize_namespace_table_uri(&location);

        // Set up commit handler when managed_versioning is enabled
        if managed_versioning == Some(true) {
            let registry = self
                .session
                .as_ref()
                .map(|s| s.store_registry())
                .unwrap_or_default();
            let table_root =
                lance_io::storage::Storage::extract_path_from_uri(registry, &location)?;
            let external_store = LanceNamespaceExternalManifestStore::new(
                self.namespace.clone(),
                table_id.clone(),
                table_root,
            );
            let commit_handler: Arc<dyn CommitHandler> = Arc::new(ExternalManifestCommitHandler {
                external_manifest_store: Arc::new(external_store),
            });
            params.commit_handler = Some(commit_handler);
        }

        let write_params = Some(params);

        let create_result = NativeTable::create_from_namespace(
            self.namespace.clone(),
            &location,
            &request.name,
            request.namespace_path.clone(),
            request.data,
            None, // write_store_wrapper not used for namespace connections
            write_params,
            self.read_consistency_interval,
            self.pushdown_operations.clone(),
            self.session.clone(),
        )
        .await;

        match create_result {
            Ok(native_table) => {
                let freshness = self.table_freshness(&request.namespace_path, &request.name);
                freshness.bump();
                Ok(Arc::new(native_table.with_freshness(freshness)))
            }
            Err(Error::TableAlreadyExists { .. })
                if matches!(request.mode, CreateTableMode::ExistOk(_)) =>
            {
                let CreateTableMode::ExistOk(callback) =
                    std::mem::replace(&mut request.mode, CreateTableMode::Create)
                else {
                    unreachable!();
                };
                self.open_existing_for_exist_ok(
                    &request.name,
                    &request.namespace_path,
                    callback,
                    &request_schema,
                    request.write_options.lance_write_params.as_ref(),
                    &location,
                    exist_ok_storage_options.as_ref(),
                )
                .await
            }
            Err(err) => Err(err),
        }
    }

    async fn open_table(&self, request: OpenTableRequest) -> Result<Arc<dyn BaseTable>> {
        self.open_table_with_base_store_params(request, HashMap::new())
            .await
    }

    async fn open_table_with_base_store_params(
        &self,
        request: OpenTableRequest,
        base_store_params: HashMap<String, StorageParams>,
    ) -> Result<Arc<dyn BaseTable>> {
        self.open_table_at_snapshot(request, base_store_params, None, None)
            .await
    }

    async fn open_table_at_snapshot(
        &self,
        request: OpenTableRequest,
        base_store_params: HashMap<String, StorageParams>,
        branch: Option<String>,
        version: Option<u64>,
    ) -> Result<Arc<dyn BaseTable>> {
        let mut read_params = crate::table::read_params::resolve_open_table_read_params(
            request.lance_read_params,
            request.index_cache_size,
        );
        if !self.storage_options.is_empty() {
            let store_options = read_params
                .store_params
                .get_or_insert_with(StorageParams::default);
            let existing_accessor = store_options.get_accessor();
            let existing_provider = existing_accessor
                .as_ref()
                .and_then(|accessor| accessor.provider().cloned());
            let existing_initial = existing_accessor
                .as_ref()
                .and_then(|accessor| accessor.initial_storage_options().cloned())
                .or_else(|| store_options.storage_options().cloned());
            let accessor = match (existing_initial, existing_provider) {
                // Provider-only caller accessor: eagerly fetch once through the
                // layered provider so initial_storage_options is populated for
                // ObjectStore construction (e.g., block_size, S3 endpoint/region)
                // and namespace-seed overlays while preserving the caller
                // provider's initial fetch and layered refreshes.
                (None, Some(provider)) => {
                    let layered: Arc<dyn StorageOptionsProvider> = Arc::new(
                        LayeredStorageOptionsProvider::new(self.storage_options.clone(), provider),
                    );
                    let initial = layered
                        .fetch_storage_options()
                        .await?
                        .unwrap_or_else(|| self.storage_options.clone());
                    StorageOptionsAccessor::with_initial_and_provider(initial, layered)
                }
                // Caller supplied both initial options and a provider: layer connection
                // defaults beneath both the initial options and future refreshes.
                (Some(table_options), Some(provider)) => {
                    let mut merged = self.storage_options.clone();
                    merged.extend(table_options);
                    let layered: Arc<dyn StorageOptionsProvider> = Arc::new(
                        LayeredStorageOptionsProvider::new(self.storage_options.clone(), provider),
                    );
                    StorageOptionsAccessor::with_initial_and_provider(merged, layered)
                }
                // Static caller options (or none): layer connection < table; NativeTable
                // wraps this in LayeredStorageOptionsProvider beneath namespace options.
                (table_options, None) => {
                    let mut merged = self.storage_options.clone();
                    if let Some(table_options) = table_options {
                        merged.extend(table_options);
                    }
                    StorageOptionsAccessor::with_static_options(merged)
                }
            };
            store_options.storage_options_accessor = Some(Arc::new(accessor));
        }
        let native_table = NativeTable::open_from_namespace_at_snapshot_with_base_store_params(
            self.namespace.clone(),
            &request.name,
            request.namespace_path.clone(),
            None, // write_store_wrapper not used for namespace connections
            Some(read_params),
            self.read_consistency_interval,
            self.pushdown_operations.clone(),
            self.session.clone(),
            branch.as_deref(),
            version,
            base_store_params,
        )
        .await?
        .with_freshness(self.table_freshness(&request.namespace_path, &request.name));

        Ok(Arc::new(native_table))
    }

    async fn clone_table(&self, request: CloneTableRequest) -> Result<Arc<dyn BaseTable>> {
        if request.namespace_client.is_some() {
            return Err(Error::NotSupported {
                message: "Cannot override the namespace client when cloning into a namespace"
                    .to_string(),
            });
        }
        if request.source_version.is_some() && request.source_tag.is_some() {
            return Err(Error::InvalidInput {
                message: "Cannot specify both source_version and source_tag".to_string(),
            });
        }
        crate::utils::validate_table_name(&request.target_table_name)?;

        let mut table_id = request.target_namespace_path.clone();
        table_id.push(request.target_table_name.clone());
        let source_under_ns = self.source_is_under_namespace(&request.source_uri);

        // Pre-probe the target before reading the source or declaring anything.
        let pre_declared = match self
            .namespace
            .describe_table(DescribeTableRequest {
                id: Some(table_id.clone()),
                check_declared: Some(true),
                ..Default::default()
            })
            .await
        {
            Ok(desc) if !is_declared_only_describe(&desc, false) => {
                if !request.exist_ok {
                    return Err(Error::TableAlreadyExists {
                        name: request.target_table_name,
                    });
                }
                return self
                    .open_existing_for_clone_exist_ok(
                        request.target_table_name,
                        request.target_namespace_path,
                        request.source_uri,
                        source_under_ns,
                    )
                    .await;
            }
            Ok(desc) => {
                if desc.managed_versioning == Some(true) {
                    return Err(Error::NotSupported {
                        message: "clone_table is not supported for namespace tables with managed versioning enabled".to_string(),
                    });
                }
                Some(desc)
            }
            Err(err) if is_table_not_found_namespace_error(&err) => None,
            Err(err) => {
                return Err(map_namespace_lance_error(err, &request.target_table_name));
            }
        };

        // Load the source snapshot before calling declare_table so invalid source
        // URIs, versions, or tags do not mutate the namespace. Never forward
        // destination or target-vended storage options to an external source.
        let mut source_builder = DatasetBuilder::from_uri(&request.source_uri)
            .with_read_params(self.build_clone_source_read_params(source_under_ns));
        if let Some(version) = request.source_version {
            source_builder = source_builder.with_version(version);
        } else if let Some(ref tag) = request.source_tag {
            source_builder = source_builder.with_tag(tag);
        }
        let mut source_dataset = source_builder
            .load()
            .await
            .map_err(|e| -> Error { e.into() })?;

        let version_ref = super::checked_clone_version(&source_dataset).await?;

        // A declaration is shared. Another writer can materialize it before our
        // clone fails, so dropping the target by name could delete their data.
        let (location, initial_storage_options, managed_versioning) =
            if let Some(desc) = pre_declared {
                let loc = desc.location.ok_or_else(|| Error::Runtime {
                    message: "Table location is missing from describe_table response".to_string(),
                })?;
                let opts = desc.storage_options.filter(|o| !o.is_empty());
                (loc, opts, desc.managed_versioning)
            } else {
                match self
                    .namespace
                    .declare_table(DeclareTableRequest {
                        id: Some(table_id.clone()),
                        ..Default::default()
                    })
                    .await
                {
                    Ok(resp) => {
                        let Some(loc) = resp.location else {
                            return Err(Error::Runtime {
                                message: "Table location is missing from declare_table response"
                                    .to_string(),
                            });
                        };
                        let opts = resp.storage_options.filter(|o| !o.is_empty());
                        (loc, opts, resp.managed_versioning)
                    }
                    Err(e) if is_table_already_exists_namespace_error(&e) => {
                        let desc = self
                            .namespace
                            .describe_table(DescribeTableRequest {
                                id: Some(table_id.clone()),
                                check_declared: Some(true),
                                ..Default::default()
                            })
                            .await
                            .map_err(|describe_err| {
                                map_namespace_lance_error(describe_err, &request.target_table_name)
                            })?;
                        if !is_declared_only_describe(&desc, true) {
                            if request.exist_ok {
                                return self
                                    .open_existing_for_clone_exist_ok(
                                        request.target_table_name,
                                        request.target_namespace_path,
                                        request.source_uri,
                                        source_under_ns,
                                    )
                                    .await;
                            }
                            return Err(Error::TableAlreadyExists {
                                name: request.target_table_name,
                            });
                        }
                        let loc = desc.location.ok_or_else(|| Error::Runtime {
                            message: "Table location is missing from describe_table response"
                                .to_string(),
                        })?;
                        let opts = desc.storage_options.filter(|o| !o.is_empty());
                        (loc, opts, desc.managed_versioning)
                    }
                    Err(e) => {
                        return Err(map_namespace_lance_error(e, &request.target_table_name));
                    }
                }
            };

        if managed_versioning == Some(true) {
            return Err(Error::NotSupported {
                message: "clone_table is not supported for namespace tables with managed versioning enabled".to_string(),
            });
        }

        let location = NativeTable::canonicalize_namespace_table_uri(&location);
        let target_store_params =
            self.build_clone_target_store_params(&table_id, initial_storage_options);

        let clone_result = if request.is_shallow {
            source_dataset
                .shallow_clone(&location, version_ref, Some(target_store_params))
                .await
        } else {
            source_dataset
                .deep_clone(&location, version_ref, Some(target_store_params))
                .await
        };

        match clone_result {
            Ok(cloned_dataset) => {
                let freshness = self
                    .table_freshness(&request.target_namespace_path, &request.target_table_name);
                freshness.bump();
                let stored_namespace_client =
                    (!self.pushdown_operations.is_empty()).then_some(self.namespace.clone());
                let native_table = NativeTable::from_dataset(
                    cloned_dataset,
                    &request.target_table_name,
                    request.target_namespace_path.clone(),
                    self.read_consistency_interval,
                    stored_namespace_client,
                    self.pushdown_operations.clone(),
                )
                .await
                .with_freshness(freshness);
                Ok(Arc::new(native_table))
            }
            Err(ref err) if NativeTable::is_dataset_already_exists_lance_error(err) => {
                if request.exist_ok {
                    self.open_existing_for_clone_exist_ok(
                        request.target_table_name,
                        request.target_namespace_path,
                        request.source_uri,
                        source_under_ns,
                    )
                    .await
                } else {
                    Err(Error::TableAlreadyExists {
                        name: request.target_table_name,
                    })
                }
            }
            Err(err) => Err(err.into()),
        }
    }

    async fn rename_table(
        &self,
        cur_name: &str,
        new_name: &str,
        cur_namespace_path: &[String],
        new_namespace_path: &[String],
    ) -> Result<()> {
        let mut cur_table_id = cur_namespace_path.to_vec();
        cur_table_id.push(cur_name.to_string());

        // An omitted `new_namespace_id` keeps the table in its current
        // namespace per the Lance Namespace spec, whereas `Some(vec![])`
        // explicitly moves it to the root namespace.
        let new_namespace_id = if new_namespace_path == cur_namespace_path {
            None
        } else {
            Some(new_namespace_path.to_vec())
        };

        let rename_request = RenameTableRequest {
            id: Some(cur_table_id),
            new_table_name: new_name.to_string(),
            new_namespace_id,
            ..Default::default()
        };
        self.namespace
            .rename_table(rename_request)
            .await
            .map_err(|e| match map_namespace_lance_error(e, cur_name) {
                // A conflict here means the destination name is taken.
                Error::TableAlreadyExists { .. } => Error::TableAlreadyExists {
                    name: new_name.to_string(),
                },
                other => other,
            })?;

        Ok(())
    }

    async fn drop_table(&self, name: &str, namespace_path: &[String]) -> Result<()> {
        let mut table_id = namespace_path.to_vec();
        table_id.push(name.to_string());

        let drop_request = DropTableRequest {
            id: Some(table_id),
            ..Default::default()
        };
        self.namespace
            .drop_table(drop_request)
            .await
            .map_err(|e| map_namespace_lance_error(e, name))?;

        Ok(())
    }

    #[allow(deprecated)]
    async fn drop_all_tables(&self, namespace_path: &[String]) -> Result<()> {
        let tables = self
            .table_names(TableNamesRequest {
                namespace_path: namespace_path.to_vec(),
                start_after: None,
                limit: None,
            })
            .await?;

        for table in tables {
            self.drop_table(&table, namespace_path).await?;
        }

        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn namespace_client(&self) -> Result<Arc<dyn LanceNamespace>> {
        Ok(self.namespace.clone())
    }

    async fn namespace_client_config(&self) -> Result<(String, HashMap<String, String>)> {
        Ok((self.ns_impl.clone(), self.ns_properties.clone()))
    }
}

#[cfg(test)]
#[cfg(not(windows))] // TODO: support windows for lance-namespace
mod tests {
    use super::*;
    use crate::connect_namespace;
    use crate::query::ExecutableQuery;
    use arrow_array::{Int32Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use futures::TryStreamExt;
    use lance::io::BackendWrapper;
    use lance_io::storage::{Path, StorageBackend, StorageOptionsAccessor};
    use lance_io::utils::testing::{ProxyBackend, ProxyBackendPolicy};
    use tempfile::tempdir;

    #[derive(Debug)]
    struct ScriptedNamespace {
        pages: Vec<ListTablesResponse>,
        requests: Mutex<Vec<ListTablesRequest>>,
    }

    #[async_trait]
    impl LanceNamespace for ScriptedNamespace {
        fn namespace_id(&self) -> String {
            "scripted".into()
        }

        async fn list_tables(
            &self,
            request: ListTablesRequest,
        ) -> lance_core::Result<ListTablesResponse> {
            let mut requests = self.requests.lock().unwrap();
            let page = self.pages[requests.len()].clone();
            requests.push(request);
            Ok(page)
        }
    }

    #[tokio::test]
    async fn test_merge_pushdown_rejects_runtime_env_before_any_request() {
        let dir = tempdir().unwrap();
        let namespace = Arc::new(
            lance_namespace_impls::DirectoryNamespaceBuilder::new(dir.path().to_str().unwrap())
                .table_version_tracking_enabled(true)
                .ops_metrics_enabled(true)
                .build()
                .await
                .unwrap(),
        );
        let db = LanceNamespaceDatabase::from_namespace_client(
            namespace.clone(),
            "dir".into(),
            HashMap::new(),
            HashMap::new(),
            Some(std::time::Duration::ZERO),
            None,
            HashSet::from([NamespaceClientPushdownOperation::MergeInsertIntoTable]),
        );
        let conn = crate::Connection::new(
            Arc::new(db),
            Arc::new(crate::embeddings::MemoryRegistry::new()),
        );
        let data = create_test_data();
        conn.create_table("items", data.slice(0, 1))
            .execute()
            .await
            .unwrap();
        let table = conn.open_table("items").execute().await.unwrap();
        namespace.reset_ops_metrics();

        let mut merge = table.merge_insert(&["id"]);
        merge.when_not_matched_insert_all();
        let mut unsupported = merge.clone();
        unsupported.runtime_env(Arc::default());
        let err = unsupported.execute(data.clone()).await.unwrap_err();
        assert!(
            matches!(err, Error::NotSupported { ref message } if message.contains("runtime_env")),
            "{err}"
        );
        assert_eq!(namespace.retrieve_ops_metrics(), HashMap::new());

        // Strong consistency requires a version lookup before a supported merge.
        let result = merge.execute(data).await.unwrap();
        assert_eq!(result.num_inserted_rows, 4);
        let requests = namespace.retrieve_ops_metrics();
        assert!(requests["list_table_versions"] > 0);
        assert_eq!(requests["merge_insert_into_table"], 1);
    }

    /// A read after a write must ask the server for a snapshot at least as new
    /// as the write. Writes that store their version in the handle without
    /// raising the floor let a caching server answer with the version before.
    #[tokio::test]
    async fn test_every_write_raises_the_read_freshness_floor() {
        use crate::index::Index;
        use crate::table::{CompactionOptions, OptimizeAction};

        let dir = tempdir().unwrap();
        let namespace = Arc::new(
            lance_namespace_impls::DirectoryNamespaceBuilder::new(dir.path().to_str().unwrap())
                .table_version_tracking_enabled(true)
                .build()
                .await
                .unwrap(),
        );
        let db = LanceNamespaceDatabase::from_namespace_client(
            namespace,
            "dir".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        );
        let baselines = db.freshness_baselines.clone();
        let conn = crate::Connection::new(
            Arc::new(db),
            Arc::new(crate::embeddings::MemoryRegistry::new()),
        );
        let table = conn
            .create_table("items", create_test_data())
            .execute()
            .await
            .unwrap();
        // A second fragment gives the compaction something to commit.
        table.add(create_test_data()).execute().await.unwrap();

        let mut not_raised = Vec::new();
        macro_rules! check {
            ($name:literal, $write:expr) => {
                check!($name, table, $write)
            };
            ($name:literal, $handle:ident, $write:expr) => {{
                let version = $handle.version().await.unwrap();
                // Forget earlier writes, so only this one can set the floor.
                baselines.lock().unwrap().clear();
                $write;
                if !baselines.lock().unwrap().contains_key("items") {
                    not_raised.push($name);
                }
                assert!(
                    $handle.version().await.unwrap() > version,
                    "{} did not commit",
                    $name
                );
            }};
        }

        check!(
            "create_index",
            table
                .create_index(&["id"], Index::BTree(Default::default()))
                .name("id_idx".to_string())
                .execute()
                .await
                .unwrap()
        );
        check!(
            "optimize",
            table
                .optimize(OptimizeAction::Compact {
                    options: CompactionOptions::default(),
                    remap_options: None,
                })
                .await
                .unwrap()
        );
        check!("drop_index", table.drop_index("id_idx").await.unwrap());
        check!(
            "set_unenforced_primary_key",
            table.set_unenforced_primary_key(["id"]).await.unwrap()
        );
        check!(
            "add",
            table.add(create_test_data()).execute().await.unwrap()
        );
        // A handle that was pinned to a snapshot and then follows the table again.
        let reattached = table.checkout_current().await.unwrap();
        reattached.checkout_latest().await.unwrap();
        check!(
            "optimize on a reattached snapshot",
            reattached,
            reattached
                .optimize(OptimizeAction::Compact {
                    options: CompactionOptions::default(),
                    remap_options: None,
                })
                .await
                .unwrap()
        );

        assert!(
            not_raised.is_empty(),
            "the read freshness floor was not raised by: {not_raised:?}"
        );
    }

    /// Creates, clones and new branches commit before there is a handle to
    /// update, so each has to raise the floor itself. Calls that commit nothing
    /// must leave it alone.
    #[tokio::test]
    async fn test_new_tables_and_branches_raise_the_read_freshness_floor() {
        use lance_namespace_impls::{DynamicContextProvider, OperationInfo};

        let data = create_test_data();
        let mut wrong = Vec::new();
        for managed_versioning in [true, false] {
            let dir = tempdir().unwrap();
            let namespace = Arc::new(
                lance_namespace_impls::DirectoryNamespaceBuilder::new(dir.path().to_str().unwrap())
                    .table_version_tracking_enabled(managed_versioning)
                    .build()
                    .await
                    .unwrap(),
            );
            let db = LanceNamespaceDatabase::from_namespace_client(
                namespace,
                "dir".into(),
                HashMap::new(),
                HashMap::new(),
                None,
                None,
                HashSet::new(),
            );
            // The floor that `connect_namespace` sends with the next read of a table.
            let provider = ReadFreshnessContextProvider::new(db.freshness_baselines.clone(), None);
            let floor = |table: &str| {
                provider
                    .provide_context(&OperationInfo::new("describe_table", table))
                    .remove("headers.x-lancedb-min-timestamp")
                    .map(|floor| chrono::DateTime::parse_from_rfc3339(&floor).unwrap())
            };
            let conn = crate::Connection::new(
                Arc::new(db),
                Arc::new(crate::embeddings::MemoryRegistry::new()),
            );
            macro_rules! check {
                ($name:literal, $table:literal, raises: $raises:literal, $call:expr) => {{
                    let before = floor($table);
                    let result = $call;
                    if (floor($table) > before) != $raises {
                        wrong.push(format!(
                            "{} (managed versioning: {managed_versioning})",
                            $name
                        ));
                    }
                    result
                }};
            }

            check!(
                "create",
                "items",
                raises: true,
                conn.create_table("items", data.clone())
                    .execute()
                    .await
                    .unwrap()
            );
            check!(
                "create of an existing table",
                "items",
                raises: false,
                conn.create_table("items", data.clone())
                    .execute()
                    .await
                    .unwrap_err()
            );
            check!(
                "exist_ok on an existing table",
                "items",
                raises: false,
                conn.create_table("items", data.clone())
                    .mode(CreateTableMode::exist_ok(|request| request))
                    .execute()
                    .await
                    .unwrap()
            );
            let failing: Box<dyn arrow_array::RecordBatchReader + Send> =
                Box::new(arrow_array::RecordBatchIterator::new(
                    [Err(arrow_schema::ArrowError::ComputeError(
                        "no data".into(),
                    ))],
                    data.schema(),
                ));
            check!(
                "failed overwrite",
                "items",
                raises: false,
                conn.create_table("items", failing)
                    .mode(CreateTableMode::Overwrite)
                    .execute()
                    .await
                    .unwrap_err()
            );
            let table = check!(
                "overwrite",
                "items",
                raises: true,
                conn.create_table("items", data.clone())
                    .mode(CreateTableMode::Overwrite)
                    .execute()
                    .await
                    .unwrap()
            );
            assert_eq!(table.version().await.unwrap(), 2);
            check!(
                "create_branch",
                "items",
                raises: true,
                table.create_branch("exp", 2).await.unwrap()
            );

            // Clones into a table with managed versioning are not supported.
            if managed_versioning {
                continue;
            }
            let source = dir.path().join("items.lance");
            let source = source.to_str().unwrap();
            let source_floor = floor("items");
            check!(
                "clone",
                "copy",
                raises: true,
                conn.clone_table("copy", source).execute().await.unwrap()
            );
            check!(
                "clone onto an existing table",
                "copy",
                raises: false,
                conn.clone_table("copy", source)
                    .execute()
                    .await
                    .unwrap_err()
            );
            check!(
                "clone with exist_ok onto an existing table",
                "copy",
                raises: false,
                conn.clone_table("copy", source)
                    .exist_ok(true)
                    .execute()
                    .await
                    .unwrap()
            );
            assert_eq!(floor("items"), source_floor, "a clone writes no source");
        }

        assert!(
            wrong.is_empty(),
            "the read freshness floor is wrong after: {wrong:?}"
        );
    }

    #[derive(Debug)]
    struct FaultWrapper(Arc<Mutex<ProxyBackendPolicy>>);

    impl BackendWrapper for FaultWrapper {
        fn wrap(&self, _: &str, inner: Arc<dyn StorageBackend>) -> Arc<dyn StorageBackend> {
            Arc::new(ProxyBackend::new(inner, self.0.clone()))
        }
    }

    /// Lance still reads from storage after an index commit lands. If such a
    /// read fails, `exist_ok` finds the index and reports success, so this path
    /// has to raise the floor too, and before it refreshes the handle.
    #[tokio::test]
    async fn test_recovered_create_index_raises_the_read_freshness_floor() {
        use std::path::PathBuf;

        use crate::index::Index;
        use lance::dataset::ReadParams;
        use lance::io::StorageParams;

        let dir = tempdir().unwrap();
        let namespace = Arc::new(
            lance_namespace_impls::DirectoryNamespaceBuilder::new(dir.path().to_str().unwrap())
                .table_version_tracking_enabled(true)
                .build()
                .await
                .unwrap(),
        );
        let db = LanceNamespaceDatabase::from_namespace_client(
            namespace,
            "dir".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        );
        let baselines = db.freshness_baselines.clone();
        let raised = || baselines.lock().unwrap().contains_key("items");
        let conn = crate::Connection::new(
            Arc::new(db),
            Arc::new(crate::embeddings::MemoryRegistry::new()),
        );
        conn.create_table("items", create_test_data())
            .execute()
            .await
            .unwrap();
        let policy = Arc::new(Mutex::new(ProxyBackendPolicy::new()));
        let main = conn
            .open_table("items")
            // Without an index cache, Lance reads the committed index list back.
            .index_cache_size(0)
            .lance_read_params(ReadParams {
                store_params: Some(StorageParams {
                    backend_wrappers: vec![Arc::new(FaultWrapper(policy.clone()))],
                    ..Default::default()
                }),
                ..Default::default()
            })
            .execute()
            .await
            .unwrap();
        let branch = main.create_branch("exp", 1).await.unwrap();

        // Fail the first `failures` accesses to `target` once `after` exists.
        // Returns whether the floor was raised at each such access.
        let inject = |target: &'static str, after: PathBuf, failures: usize| {
            let seen = Arc::new(Mutex::new(Vec::new()));
            let (log, floor) = (seen.clone(), baselines.clone());
            floor.lock().unwrap().clear();
            policy.lock().unwrap().set_before_policy(
                "fault",
                Arc::new(move |_: &str, path: &Path| {
                    if !path.as_ref().contains(target) || !after.exists() {
                        return Ok(());
                    }
                    let mut log = log.lock().unwrap();
                    log.push(floor.lock().unwrap().contains_key("items"));
                    if log.len() <= failures {
                        return Err(lance_core::Error::io("injected failure"));
                    }
                    Ok(())
                }),
            );
            seen
        };
        let create = async |table: &crate::Table, column: &str| {
            table
                .create_index(&[column], Index::BTree(Default::default()))
                .exist_ok(true)
                .execute()
                .await
        };
        let root = dir.path().join("items.lance");

        let mut not_raised = Vec::new();
        // On `main` the read of the committed index list fails after Lance has
        // moved the dataset. On a branch the check that the branch still exists
        // fails inside the commit and uses Lance's four-attempt reader.
        for (name, table, table_root, target, failures) in [
            ("main", &main, root.clone(), ".manifest", 1),
            (
                "branch",
                &branch,
                root.join("tree/exp"),
                "_refs/branches",
                4,
            ),
        ] {
            let version = table.version().await.unwrap();
            let manifest = table_root
                .join("_versions")
                .join(format!("{:020}.manifest", u64::MAX - (version + 1)));
            let seen = inject(target, manifest.clone(), failures);
            create(table, "id").await.unwrap_or_else(|error| {
                panic!("{name}: could not recover index creation: {error}")
            });
            assert!(manifest.exists(), "{name}: the index was not committed");
            assert_eq!(table.version().await.unwrap(), version + 1, "{name}");
            let seen = seen.lock().unwrap().clone();
            assert!(
                seen.len() > failures,
                "{name}: the call did not recover: {seen:?}"
            );
            let (failed, refresh) = seen.split_at(failures);
            assert!(failed.iter().all(|raised| !raised), "{name}: {seen:?}");
            if !raised() {
                not_raised.push(name);
            } else if name == "main" {
                assert!(
                    refresh.iter().all(|raised| *raised),
                    "the floor rose after the refresh: {seen:?}"
                );
            }

            // The index exists now, so this call writes nothing.
            baselines.lock().unwrap().clear();
            create(table, "id").await.unwrap();
            assert!(!raised(), "{name}: an existing index raised the floor");
        }

        // A build that fails before its commit reports the error and writes nothing.
        let seen = inject("_indices/", root, usize::MAX);
        let version = main.version().await.unwrap();
        let error = create(&main, "name").await.unwrap_err();
        assert!(error.to_string().contains("injected failure"), "{error}");
        assert!(!seen.lock().unwrap().is_empty());
        assert_eq!(main.version().await.unwrap(), version);
        assert!(!raised(), "a failed build raised the floor");

        assert!(
            not_raised.is_empty(),
            "the read freshness floor was not raised by a recovered create_index on: {not_raised:?}"
        );
    }

    /// A retryable conflict means that another commit landed. The reload that
    /// follows has to carry a floor, or a server that caches versions can answer
    /// it with the version that just lost. If the reload fails, the caller still
    /// gets the conflict.
    #[tokio::test]
    async fn test_conflict_raises_the_read_freshness_floor_before_the_reload() {
        use crate::index::Index;
        use crate::table::{CompactionOptions, OptimizeAction};
        use lance::dataset::ReadParams;
        use lance::io::StorageParams;

        for exist_ok in [false, true] {
            let dir = tempdir().unwrap();
            let namespace = Arc::new(
                lance_namespace_impls::DirectoryNamespaceBuilder::new(dir.path().to_str().unwrap())
                    .table_version_tracking_enabled(true)
                    .build()
                    .await
                    .unwrap(),
            );
            let db = LanceNamespaceDatabase::from_namespace_client(
                namespace,
                "dir".into(),
                HashMap::new(),
                HashMap::new(),
                None,
                None,
                HashSet::new(),
            );
            let baselines = db.freshness_baselines.clone();
            let conn = crate::Connection::new(
                Arc::new(db),
                Arc::new(crate::embeddings::MemoryRegistry::new()),
            );
            let other = conn
                .create_table("items", create_test_data())
                .execute()
                .await
                .unwrap();
            // A second fragment gives the compaction something to commit.
            other.add(create_test_data()).execute().await.unwrap();
            let policy = Arc::new(Mutex::new(ProxyBackendPolicy::new()));
            let table = conn
                .open_table("items")
                .lance_read_params(ReadParams {
                    store_params: Some(StorageParams {
                        backend_wrappers: vec![Arc::new(FaultWrapper(policy.clone()))],
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .execute()
                .await
                .unwrap();
            let version = table.version().await.unwrap();
            other
                .optimize(OptimizeAction::Compact {
                    options: CompactionOptions::default(),
                    remap_options: None,
                })
                .await
                .unwrap();
            // Forget the other handle's writes, so only the conflict can set the floor.
            baselines.lock().unwrap().clear();

            // Log whether the floor is up at each manifest access, and fail the
            // access if it is. The reload is the last one.
            let seen = Arc::new(Mutex::new(Vec::new()));
            let (log, floor) = (seen.clone(), baselines.clone());
            policy.lock().unwrap().set_before_policy(
                "fault",
                Arc::new(move |_: &str, path: &Path| {
                    if !path.as_ref().contains(".manifest") {
                        return Ok(());
                    }
                    let raised = floor.lock().unwrap().contains_key("items");
                    log.lock().unwrap().push(raised);
                    if raised {
                        return Err(lance_core::Error::io("injected failure"));
                    }
                    Ok(())
                }),
            );
            let create = || {
                table
                    .create_index(&["id"], Index::BTree(Default::default()))
                    .exist_ok(exist_ok)
                    .execute()
            };
            let is_conflict = |error: &Error| {
                matches!(
                    error,
                    Error::Lance { source } if matches!(
                        source.find_root(),
                        lance::Error::RetryableCommitConflict { .. }
                    )
                )
            };
            let error = create().await.unwrap_err();
            assert_eq!(
                seen.lock().unwrap().last(),
                Some(&true),
                "exist_ok={exist_ok}: the reload did not carry the floor"
            );
            assert!(is_conflict(&error), "exist_ok={exist_ok}: {error:?}");
            assert_eq!(table.version().await.unwrap(), version);

            // That reload failed, so the handle is still behind and conflicts once
            // more. This time the reload works.
            policy.lock().unwrap().clear_before_policy("fault");
            let error = create().await.unwrap_err();
            assert!(is_conflict(&error), "exist_ok={exist_ok}: {error:?}");
            create().await.unwrap();
        }
    }

    fn namespace_with_pages(
        pages: Vec<ListTablesResponse>,
    ) -> (LanceNamespaceDatabase, Arc<ScriptedNamespace>) {
        let namespace = Arc::new(ScriptedNamespace {
            pages,
            requests: Mutex::new(Vec::new()),
        });
        let db = LanceNamespaceDatabase::from_namespace_client(
            namespace.clone(),
            "scripted".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        );
        (db, namespace)
    }

    fn listing_page(names: &[&str], token: Option<&str>) -> ListTablesResponse {
        ListTablesResponse {
            tables: names.iter().map(|name| (*name).into()).collect(),
            page_token: token.map(String::from),
            ..Default::default()
        }
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn test_table_names_collects_namespace_pages() {
        for namespace_path in [vec![], vec!["child".into()]] {
            for (start_after, limit, expected) in [
                (None, None, vec!["a", "b", "c", "d"]),
                (Some("a".into()), Some(2), vec!["b", "c"]),
            ] {
                let (db, namespace) = namespace_with_pages(vec![
                    listing_page(&["d", "b"], Some("opaque-1")),
                    listing_page(&[], Some("opaque-2")),
                    listing_page(&["c", "a"], None),
                ]);
                let names = db
                    .table_names(TableNamesRequest {
                        namespace_path: namespace_path.clone(),
                        start_after,
                        limit,
                    })
                    .await
                    .unwrap();
                assert_eq!(names, expected);

                let requests = namespace.requests.lock().unwrap();
                assert_eq!(requests.len(), 3);
                for request in requests.iter() {
                    assert_eq!(request.id.as_ref(), Some(&namespace_path));
                    assert_eq!(request.limit, None);
                }
                assert_eq!(requests[0].page_token, None);
                assert_eq!(requests[1].page_token.as_deref(), Some("opaque-1"));
                assert_eq!(requests[2].page_token.as_deref(), Some("opaque-2"));
            }
        }
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn test_table_names_zero_limit_skips_namespace_request() {
        let (db, namespace) = namespace_with_pages(vec![]);
        assert!(
            db.table_names(TableNamesRequest {
                limit: Some(0),
                ..Default::default()
            })
            .await
            .unwrap()
            .is_empty()
        );
        assert!(namespace.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_table_names_with_prefix_filters_and_short_circuits() {
        for namespace_path in [vec![], vec!["child".into()]] {
            let (db, namespace) = namespace_with_pages(vec![
                listing_page(&["zeta", "prod_users", "alpha"], Some("opaque-1")),
                listing_page(&["prod_events", "prod", "prod_metrics"], None),
            ]);
            let names = db
                .table_names_with_prefix(
                    TableNamesRequest {
                        namespace_path: namespace_path.clone(),
                        start_after: Some("prod".into()),
                        limit: Some(2),
                    },
                    Some("prod_"),
                )
                .await
                .unwrap();
            assert_eq!(names, vec!["prod_events", "prod_metrics"]);
            assert_eq!(namespace.requests.lock().unwrap().len(), 2);
        }

        // start_after past prefix range skips namespace RPCs entirely.
        let (db, namespace) = namespace_with_pages(vec![]);
        let names = db
            .table_names_with_prefix(
                TableNamesRequest {
                    namespace_path: vec!["child".into()],
                    start_after: Some("staging_1".into()),
                    limit: Some(10),
                },
                Some("prod_"),
            )
            .await
            .unwrap();
        assert!(names.is_empty());
        assert!(namespace.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn test_table_names_stops_on_empty_namespace_token() {
        let (db, namespace) = namespace_with_pages(vec![listing_page(&["a"], Some(""))]);
        assert_eq!(
            db.table_names(TableNamesRequest::default()).await.unwrap(),
            vec!["a"]
        );
        assert_eq!(namespace.requests.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn test_table_names_rejects_namespace_token_cycle() {
        let (db, namespace) = namespace_with_pages(vec![
            listing_page(&["a"], Some("one")),
            listing_page(&["b"], Some("two")),
            listing_page(&["c"], Some("one")),
        ]);
        let error = db
            .table_names(TableNamesRequest::default())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("repeated a page_token"));
        assert_eq!(namespace.requests.lock().unwrap().len(), 3);
    }

    /// Helper function to create test data
    fn create_test_data() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        let id_array = Int32Array::from(vec![1, 2, 3, 4, 5]);
        let name_array = StringArray::from(vec!["Alice", "Bob", "Charlie", "David", "Eve"]);

        RecordBatch::try_new(schema, vec![Arc::new(id_array), Arc::new(name_array)]).unwrap()
    }

    /// The shared parse-and-sanitize boundary is wired into this path: the
    /// request-level creation key must act as an override (the strip itself
    /// is covered by the listing tests).
    #[tokio::test]
    async fn request_level_creation_keys_are_taken_as_overrides() {
        use crate::database::listing::{
            OPT_AUTO_CLEANUP_INTERVAL, OPT_AUTO_CLEANUP_OLDER_THAN_SECS,
            OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS,
        };

        let tmp_dir = tempdir().unwrap();
        let mut properties = HashMap::new();
        properties.insert(
            "root".to_string(),
            tmp_dir.path().to_str().unwrap().to_string(),
        );
        let db = connect_namespace("dir", properties)
            .execute()
            .await
            .unwrap();

        let store_params = StorageParams {
            storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
                HashMap::from([
                    (
                        OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS.to_string(),
                        "true".to_string(),
                    ),
                    (OPT_AUTO_CLEANUP_INTERVAL.to_string(), "7".to_string()),
                    (
                        OPT_AUTO_CLEANUP_OLDER_THAN_SECS.to_string(),
                        "3600".to_string(),
                    ),
                ]),
            ))),
            ..Default::default()
        };
        let table = db
            .create_table("t", create_test_data())
            .write_options(crate::table::WriteOptions {
                lance_write_params: Some(lance::dataset::WriteParams {
                    store_params: Some(store_params),
                    ..Default::default()
                }),
            })
            .execute()
            .await
            .unwrap();
        let native = table.as_native().unwrap();
        let manifest = &native.dataset.get().await.unwrap().manifest;
        assert!(
            manifest.uses_stable_row_ids(),
            "the creation key must be honored as an override"
        );
        assert_eq!(
            manifest.config.get("lance.auto_cleanup.interval"),
            Some(&"7".to_string())
        );
        assert_eq!(
            manifest.config.get("lance.auto_cleanup.older_than"),
            Some(&"1h".to_string())
        );

        let table = db.open_table("t").execute().await.unwrap();
        let rows: usize = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert_eq!(rows, 5);
    }

    /// Sanitation on this path: apply must strip the creation keys from the
    /// store options while genuine options and the provider survive.
    #[tokio::test]
    async fn apply_new_table_config_sanitizes_request_store_options() {
        use crate::database::listing::{
            OPT_AUTO_CLEANUP_INTERVAL, OPT_AUTO_CLEANUP_OLDER_THAN_SECS,
            OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS,
        };
        use lance_io::storage::StorageOptionsProvider;

        #[derive(Debug)]
        struct EmptyProvider;

        #[async_trait::async_trait]
        impl StorageOptionsProvider for EmptyProvider {
            async fn fetch_storage_options(
                &self,
            ) -> lance_core::Result<Option<HashMap<String, String>>> {
                Ok(Some(HashMap::new()))
            }

            fn provider_id(&self) -> String {
                "empty-test-provider".into()
            }
        }

        let tmp_dir = tempdir().unwrap();
        let mut properties = HashMap::new();
        properties.insert(
            "root".to_string(),
            tmp_dir.path().to_str().unwrap().to_string(),
        );
        let db = LanceNamespaceDatabase::connect_with_new_table_config(
            "dir",
            properties,
            HashMap::new(),
            None,
            None,
            HashSet::new(),
            NewTableConfig::default(),
        )
        .await
        .unwrap();

        let request = DbCreateTableRequest::new("t".to_string(), Box::new(create_test_data()));
        let mut params = lance::dataset::WriteParams {
            store_params: Some(StorageParams {
                storage_options_accessor: Some(Arc::new(
                    StorageOptionsAccessor::with_initial_and_provider(
                        HashMap::from([
                            ("region".to_string(), "us-west-2".to_string()),
                            (
                                OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS.to_string(),
                                "true".to_string(),
                            ),
                            (OPT_AUTO_CLEANUP_INTERVAL.to_string(), "7".to_string()),
                            (
                                OPT_AUTO_CLEANUP_OLDER_THAN_SECS.to_string(),
                                "3600".to_string(),
                            ),
                        ]),
                        Arc::new(EmptyProvider),
                    ),
                )),
                ..Default::default()
            }),
            ..Default::default()
        };
        db.apply_new_table_config(&mut params, &request).unwrap();

        assert!(params.enable_stable_row_ids);
        let store_params = params.store_params.unwrap();
        let options = store_params.storage_options().cloned().unwrap();
        assert!(!options.contains_key(OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS));
        assert!(!options.contains_key(OPT_AUTO_CLEANUP_INTERVAL));
        assert!(!options.contains_key(OPT_AUTO_CLEANUP_OLDER_THAN_SECS));
        assert_eq!(options.get("region").map(String::as_str), Some("us-west-2"));
        assert!(
            store_params
                .storage_options_accessor
                .unwrap()
                .has_provider()
        );
    }

    #[tokio::test]
    async fn test_connect_namespace_parses_and_sanitizes_new_table_config() {
        use crate::database::listing::{
            OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS, OPT_NEW_TABLE_STORAGE_VERSION,
            OPT_NEW_TABLE_V2_MANIFEST_PATHS,
        };

        let tmp_dir = tempdir().unwrap();
        let root_path = tmp_dir.path().to_str().unwrap().to_string();
        let properties = HashMap::from([("root".to_string(), root_path.clone())]);

        // Public `connect_namespace` entrypoint must apply `new_table_*` options
        // to created tables instead of dropping them.
        let conn = connect_namespace("dir", properties.clone())
            .storage_option(OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS, "true")
            .storage_option(OPT_NEW_TABLE_V2_MANIFEST_PATHS, "false")
            .storage_option(OPT_NEW_TABLE_STORAGE_VERSION, "2.0")
            .storage_option("region", "us-west-2")
            .execute()
            .await
            .unwrap();

        let table = conn
            .create_table("items", create_test_data())
            .execute()
            .await
            .unwrap();
        let native = table.as_native().unwrap();
        let dataset = native.dataset.get().await.unwrap();
        assert!(dataset.manifest.uses_stable_row_ids());
        assert!(!native.uses_v2_manifest_paths().await.unwrap());
        assert_eq!(
            dataset.manifest.data_storage_format.version.to_string(),
            "2.0"
        );

        // `LanceNamespaceDatabase::connect` must also strip `new_table_*` keys
        // from `storage_options` while preserving genuine storage options.
        let ns_db = LanceNamespaceDatabase::connect(
            "dir",
            properties.clone(),
            HashMap::from([
                (
                    OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS.to_string(),
                    "true".to_string(),
                ),
                ("region".to_string(), "us-west-2".to_string()),
            ]),
            None,
            None,
            HashSet::new(),
        )
        .await
        .unwrap();
        assert_eq!(ns_db.new_table_config.enable_stable_row_ids, Some(true));
        assert!(
            !ns_db
                .storage_options
                .contains_key(OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS)
        );
        assert_eq!(
            ns_db.storage_options.get("region").map(String::as_str),
            Some("us-west-2")
        );

        // Invalid `new_table_*` option values must fail fast at connect time.
        let Err(err) = connect_namespace("dir", properties)
            .storage_option(OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS, "notabool")
            .execute()
            .await
        else {
            panic!("expected invalid enable_stable_row_ids to fail");
        };
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.contains("enable_stable_row_ids")),
            "expected InvalidInput for invalid enable_stable_row_ids, got: {err}"
        );
    }

    #[tokio::test]
    async fn test_namespace_connection_simple() {
        // Test that namespace connections work with simple connect_namespace(impl_type, properties)
        let tmp_dir = tempdir().unwrap();
        let root_path = tmp_dir.path().to_str().unwrap().to_string();

        let mut properties = HashMap::new();
        properties.insert("root".to_string(), root_path);

        // This should succeed with directory-based namespace
        let result = connect_namespace("dir", properties).execute().await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_namespace_connection_with_storage_options() {
        // Test namespace connections with storage options
        let tmp_dir = tempdir().unwrap();
        let root_path = tmp_dir.path().to_str().unwrap().to_string();

        let mut properties = HashMap::new();
        properties.insert("root".to_string(), root_path);

        // This should succeed with directory-based namespace and storage options
        let result = connect_namespace("dir", properties)
            .storage_option("timeout", "30s")
            .execute()
            .await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_namespace_connection_with_all_options() {
        use crate::embeddings::MemoryRegistry;
        use std::time::Duration;

        // Test namespace connections with all configuration options
        let tmp_dir = tempdir().unwrap();
        let root_path = tmp_dir.path().to_str().unwrap().to_string();

        let mut properties = HashMap::new();
        properties.insert("root".to_string(), root_path);

        let embedding_registry = Arc::new(MemoryRegistry::new());
        let session = Arc::new(lance::session::Session::default());

        // Test with all options set
        let result = connect_namespace("dir", properties)
            .storage_option("timeout", "30s")
            .storage_options([("cache_size", "1gb"), ("region", "us-east-1")])
            .read_consistency_interval(Duration::from_secs(5))
            .embedding_registry(embedding_registry.clone())
            .session(session.clone())
            .execute()
            .await;

        assert!(result.is_ok());

        let conn = result.unwrap();

        // Verify embedding registry is set correctly
        assert!(std::ptr::eq(
            conn.embedding_registry() as *const _,
            embedding_registry.as_ref() as *const _
        ));
    }

    #[tokio::test]
    async fn test_namespace_connection_with_namespace_client_properties() {
        let tmp_dir = tempdir().unwrap();
        let root_path = tmp_dir.path().to_str().unwrap().to_string();

        let mut properties = HashMap::new();
        properties.insert("root".to_string(), root_path);

        let conn = connect_namespace("dir", properties)
            .namespace_client_property("table_version_tracking_enabled", "true")
            .namespace_client_property("manifest_enabled", "true")
            .execute()
            .await
            .expect("Failed to connect to namespace");

        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["test_ns".into()]),
            ..Default::default()
        })
        .await
        .expect("Failed to create namespace");

        let test_data = create_test_data();
        conn.create_table("test_table", test_data)
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to create table");

        let namespace_client = conn.namespace_client().await.unwrap();
        let describe = namespace_client
            .describe_table(DescribeTableRequest {
                id: Some(vec!["test_ns".into(), "test_table".into()]),
                ..Default::default()
            })
            .await
            .expect("Failed to describe table");

        assert_eq!(describe.managed_versioning, Some(true));
    }

    #[tokio::test]
    async fn test_namespace_create_table_basic() {
        // Setup: Create a temporary directory for the namespace
        let tmp_dir = tempdir().unwrap();
        let root_path = tmp_dir.path().to_str().unwrap().to_string();

        // Connect to namespace using DirectoryNamespace
        let mut properties = HashMap::new();
        properties.insert("root".to_string(), root_path);

        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        // Create a child namespace first
        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["test_ns".into()]),
            ..Default::default()
        })
        .await
        .expect("Failed to create namespace");

        // Test: Create a table in the child namespace
        let test_data = create_test_data();
        let table = conn
            .create_table("test_table", test_data)
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to create table");

        // Verify: Table was created and can be queried
        let results = table
            .query()
            .execute()
            .await
            .expect("Failed to query table")
            .try_collect::<Vec<_>>()
            .await
            .expect("Failed to collect results");

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].num_rows(), 5);

        // Verify: Table namespace is correct
        assert_eq!(table.namespace(), &["test_ns"]);
        assert_eq!(table.name(), "test_table");
        assert_eq!(table.id(), "test_ns$test_table");

        // Verify: Table appears in table_names for the child namespace
        let table_names = conn
            .table_names()
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to list tables");
        assert!(table_names.contains(&"test_table".to_string()));
    }

    #[tokio::test]
    async fn test_namespace_branch_query_under_pushdown_stays_local() {
        // With QueryTable pushdown enabled, a query on the main branch routes to
        // the namespace server, but a branch handle must run locally: the
        // server-side request carries no branch and would return main's rows.
        let tmp_dir = tempdir().unwrap();
        let root_path = tmp_dir.path().to_str().unwrap().to_string();

        let mut properties = HashMap::new();
        properties.insert("root".to_string(), root_path);

        let conn = connect_namespace("dir", properties)
            .pushdown_operation(NamespaceClientPushdownOperation::QueryTable)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["test_ns".into()]),
            ..Default::default()
        })
        .await
        .expect("Failed to create namespace");

        // main has 5 rows
        let table = conn
            .create_table("ref_test", create_test_data())
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to create table");
        let main_version = table.version().await.unwrap();

        // fork a branch off main, then add 5 more rows so it differs from main
        let branch = table
            .create_branch("exp", main_version)
            .await
            .expect("Failed to create branch");
        branch
            .add(create_test_data())
            .execute()
            .await
            .expect("Failed to append to branch");

        // the branch query must run locally and see the branch's 10 rows --
        // not get routed to the server (which carries no branch) and see main's 5
        let results = branch
            .query()
            .execute()
            .await
            .expect("Failed to query branch")
            .try_collect::<Vec<_>>()
            .await
            .expect("Failed to collect results");
        let count: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(count, 10);
    }

    #[tokio::test]
    async fn test_namespace_describe_table() {
        // Setup: Create a temporary directory for the namespace
        let tmp_dir = tempdir().unwrap();
        let root_path = tmp_dir.path().to_str().unwrap().to_string();

        // Connect to namespace
        let mut properties = HashMap::new();
        properties.insert("root".to_string(), root_path);

        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        // Create a child namespace first
        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["test_ns".into()]),
            ..Default::default()
        })
        .await
        .expect("Failed to create namespace");

        // Create a table in child namespace
        let test_data = create_test_data();
        let _table = conn
            .create_table("describe_test", test_data)
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to create table");

        // Test: Open the table (which internally uses describe_table)
        let opened_table = conn
            .open_table("describe_test")
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to open table");

        // Verify: Can query the opened table
        let results = opened_table
            .query()
            .execute()
            .await
            .expect("Failed to query table")
            .try_collect::<Vec<_>>()
            .await
            .expect("Failed to collect results");

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].num_rows(), 5);

        // Verify schema matches
        let schema = opened_table.schema().await.expect("Failed to get schema");
        assert_eq!(schema.fields.len(), 2);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(1).name(), "name");

        // Verify namespace and id
        assert_eq!(opened_table.namespace(), &["test_ns"]);
        assert_eq!(opened_table.id(), "test_ns$describe_test");
    }

    #[tokio::test]
    async fn test_namespace_create_table_overwrite_mode() {
        // Setup: Create a temporary directory for the namespace
        let tmp_dir = tempdir().unwrap();
        let root_path = tmp_dir.path().to_str().unwrap().to_string();

        let mut properties = HashMap::new();
        properties.insert("root".to_string(), root_path);

        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        // Create a child namespace first
        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["test_ns".into()]),
            ..Default::default()
        })
        .await
        .expect("Failed to create namespace");

        // Create initial table with 5 rows in child namespace
        let test_data1 = create_test_data();
        let _table1 = conn
            .create_table("overwrite_test", test_data1)
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to create table");

        // Create new data with 3 rows
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let id_array = Int32Array::from(vec![10, 20, 30]);
        let name_array = StringArray::from(vec!["New1", "New2", "New3"]);
        let test_data2 = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(id_array), Arc::new(name_array)],
        )
        .unwrap();

        // Test: Overwrite the table
        let table2 = conn
            .create_table("overwrite_test", test_data2)
            .namespace(vec!["test_ns".into()])
            .mode(CreateTableMode::Overwrite)
            .execute()
            .await
            .expect("Failed to overwrite table");

        // Verify: Table has new data (3 rows instead of 5)
        let results = table2
            .query()
            .execute()
            .await
            .expect("Failed to query table")
            .try_collect::<Vec<_>>()
            .await
            .expect("Failed to collect results");

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].num_rows(), 3);

        // Verify the data is actually the new data
        let id_col = results[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(id_col.value(0), 10);
        assert_eq!(id_col.value(1), 20);
        assert_eq!(id_col.value(2), 30);
    }

    #[tokio::test]
    async fn test_namespace_create_table_after_declare_conflict() {
        let tmp_dir = tempdir().unwrap();
        let root_path = tmp_dir.path().to_str().unwrap().to_string();

        let mut properties = HashMap::new();
        properties.insert("root".to_string(), root_path);

        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["test_ns".into()]),
            ..Default::default()
        })
        .await
        .expect("Failed to create namespace");

        let namespace_client = conn.namespace_client().await.unwrap();
        namespace_client
            .declare_table(DeclareTableRequest {
                id: Some(vec!["test_ns".into(), "declared_test".into()]),
                ..Default::default()
            })
            .await
            .expect("Failed to declare table");

        let test_data = create_test_data();
        let table = conn
            .create_table("declared_test", test_data)
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to create table after declare conflict");

        let results = table
            .query()
            .execute()
            .await
            .expect("Failed to query table")
            .try_collect::<Vec<_>>()
            .await
            .expect("Failed to collect results");

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].num_rows(), 5);
        assert_eq!(table.namespace(), &["test_ns"]);
        assert_eq!(table.id(), "test_ns$declared_test");
    }

    #[tokio::test]
    async fn test_namespace_create_table_exist_ok_mode() {
        // Setup: Create a temporary directory for the namespace
        let tmp_dir = tempdir().unwrap();
        let root_path = tmp_dir.path().to_str().unwrap().to_string();

        let mut properties = HashMap::new();
        properties.insert("root".to_string(), root_path);

        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        // Create a child namespace first
        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["test_ns".into()]),
            ..Default::default()
        })
        .await
        .expect("Failed to create namespace");

        // Create initial table with test data in child namespace
        let test_data1 = create_test_data();
        let _table1 = conn
            .create_table("exist_ok_test", test_data1)
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to create table");

        // Try to create again with exist_ok mode
        let test_data2 = create_test_data();
        let table2 = conn
            .create_table("exist_ok_test", test_data2)
            .namespace(vec!["test_ns".into()])
            .mode(CreateTableMode::exist_ok(|req| req))
            .execute()
            .await
            .expect("Failed with exist_ok mode");

        // Verify: Table still has original data (5 rows)
        let results = table2
            .query()
            .execute()
            .await
            .expect("Failed to query table")
            .try_collect::<Vec<_>>()
            .await
            .expect("Failed to collect results");

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].num_rows(), 5);
    }

    #[tokio::test]
    async fn test_namespace_create_table_exist_ok_mismatched_schema_and_callback() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let tmp_dir = tempdir().unwrap();
        let mut properties = HashMap::new();
        properties.insert(
            "root".to_string(),
            tmp_dir.path().to_str().unwrap().to_string(),
        );

        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        conn.create_table("exist_ok_schema_test", create_test_data())
            .execute()
            .await
            .expect("Failed to create table");

        // Create a second table with the same schema and a distinct row so we verify
        // that the handle returned by the ExistOk callback is actually used.
        let alt_schema = create_test_data().schema();
        let alt_batch = RecordBatch::try_new(
            alt_schema,
            vec![
                Arc::new(Int32Array::from(vec![99])),
                Arc::new(StringArray::from(vec!["Alt"])),
            ],
        )
        .unwrap();
        let alt_table = conn
            .create_table("exist_ok_alt_table", alt_batch)
            .execute()
            .await
            .expect("Failed to create alt table");
        let alt_uri = conn
            .open_table("exist_ok_alt_table")
            .execute()
            .await
            .unwrap()
            .uri()
            .await
            .unwrap();
        assert_eq!(
            alt_table.uri().await.unwrap().trim_start_matches("file://"),
            alt_uri.trim_start_matches("file://")
        );

        // Matching schema should succeed and return the callback-selected table
        let callback_called = Arc::new(AtomicBool::new(false));
        let callback_flag = callback_called.clone();
        let table = conn
            .create_table("exist_ok_schema_test", create_test_data())
            .mode(CreateTableMode::exist_ok(move |mut req| {
                callback_flag.store(true, Ordering::SeqCst);
                req.name = "exist_ok_alt_table".to_string();
                req
            }))
            .execute()
            .await
            .expect("Expected matching schema exist_ok to succeed");
        assert!(callback_called.load(Ordering::SeqCst));
        assert_eq!(table.name(), "exist_ok_alt_table");
        assert_eq!(table.uri().await.unwrap(), alt_uri);
        assert_eq!(table.count_rows(None).await.unwrap(), 1);
        assert_eq!(table.version().await.unwrap(), 1);
        let rows = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            rows[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values(),
            &[99]
        );

        // Mismatched schema via create_table should return Error::Schema
        let mismatched_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let mismatched_batch = RecordBatch::try_new(
            mismatched_schema.clone(),
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["Alice"])),
            ],
        )
        .unwrap();
        let err = conn
            .create_table("exist_ok_schema_test", mismatched_batch)
            .mode(CreateTableMode::exist_ok(|req| req))
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                Error::Schema { ref message } if message == "Provided schema does not match existing table schema"
            ),
            "unexpected error: {err:?}"
        );

        // Mismatched schema via create_empty_table should also return Error::Schema
        let err_empty = conn
            .create_empty_table("exist_ok_schema_test", mismatched_schema)
            .mode(CreateTableMode::exist_ok(|req| req))
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(
                err_empty,
                Error::Schema { ref message } if message == "Provided schema does not match existing table schema"
            ),
            "unexpected error: {err_empty:?}"
        );
    }

    #[tokio::test]
    async fn test_namespace_create_table_exist_ok_fixed_size_list_persistence_rules() {
        use arrow_array::{FixedSizeListArray, Float32Array, Float64Array};

        let tmp_dir = tempdir().unwrap();
        let mut properties = HashMap::new();
        properties.insert(
            "root".to_string(),
            tmp_dir.path().to_str().unwrap().to_string(),
        );

        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["test_ns".into()]),
            ..Default::default()
        })
        .await
        .expect("Failed to create child namespace");

        let make_f32_batch = |id_val: i32, coords: [f32; 2]| {
            let coord_field = Arc::new(Field::new("coordinate", DataType::Float32, false));
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new(
                    "vec",
                    DataType::FixedSizeList(coord_field.clone(), 2),
                    false,
                ),
            ]));
            let values = Float32Array::from(coords.to_vec());
            let vec_array =
                FixedSizeListArray::try_new(coord_field, 2, Arc::new(values), None).unwrap();
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int32Array::from(vec![id_val])),
                    Arc::new(vec_array),
                ],
            )
            .unwrap()
        };

        let created = conn
            .create_table("fsl_table", make_f32_batch(1, [1.0, 2.0]))
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to create initial fixed-size-list table");
        let expected_uri = created.uri().await.unwrap();
        let expected_version = created.version().await.unwrap();

        // Confirm Lance reopened the FixedSizeList child with normalized name/nullability.
        let reopened_schema = created.schema().await.unwrap();
        let DataType::FixedSizeList(reopened_child, 2) =
            reopened_schema.field_with_name("vec").unwrap().data_type()
        else {
            panic!("expected FixedSizeList");
        };
        assert_eq!(reopened_child.name(), "item");
        assert!(reopened_child.is_nullable());

        // Retrying exist_ok with the original non-nullable "coordinate" declaration must succeed
        // and preserve the selected handle's URI, rows, and version.
        let retried = conn
            .create_table("fsl_table", make_f32_batch(2, [3.0, 4.0]))
            .namespace(vec!["test_ns".into()])
            .mode(CreateTableMode::exist_ok(|req| req))
            .execute()
            .await
            .expect("Expected exist_ok retry with original FixedSizeList declaration to succeed");
        assert_eq!(retried.uri().await.unwrap(), expected_uri);
        assert_eq!(retried.version().await.unwrap(), expected_version);
        assert_eq!(retried.count_rows(None).await.unwrap(), 1);
        let rows = retried
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            rows[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values(),
            &[1]
        );

        // Materially different element type (Float64 vs Float32) must still be rejected.
        let coord_f64 = Arc::new(Field::new("coordinate", DataType::Float64, false));
        let f64_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("vec", DataType::FixedSizeList(coord_f64.clone(), 2), false),
        ]));
        let f64_values = Float64Array::from(vec![1.0, 2.0]);
        let f64_vec =
            FixedSizeListArray::try_new(coord_f64, 2, Arc::new(f64_values), None).unwrap();
        let f64_batch = RecordBatch::try_new(
            f64_schema,
            vec![Arc::new(Int32Array::from(vec![2])), Arc::new(f64_vec)],
        )
        .unwrap();

        let err = conn
            .create_table("fsl_table", f64_batch)
            .namespace(vec!["test_ns".into()])
            .mode(CreateTableMode::exist_ok(|req| req))
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                Error::Schema { ref message } if message == "Provided schema does not match existing table schema"
            ),
            "unexpected error: {err:?}"
        );
    }

    #[tokio::test]
    async fn test_namespace_create_table_exist_ok_embedding_metadata_mismatch() {
        let tmp_dir = tempdir().unwrap();
        let mut properties = HashMap::new();
        properties.insert(
            "root".to_string(),
            tmp_dir.path().to_str().unwrap().to_string(),
        );

        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["test_ns".into()]),
            ..Default::default()
        })
        .await
        .expect("Failed to create child namespace");

        let make_batch = |id_val: i32, axis: i32| {
            let embedding_meta = serde_json::json!([{
                "source_column": "name",
                "vector_column": "vector",
                "name": "test_embedder",
                "model": { "axis": axis }
            }]);
            let schema = Arc::new(
                Schema::new(vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("name", DataType::Utf8, false),
                ])
                .with_metadata(HashMap::from([(
                    "embedding_functions".to_string(),
                    embedding_meta.to_string(),
                )])),
            );
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int32Array::from(vec![id_val])),
                    Arc::new(StringArray::from(vec!["Alice"])),
                ],
            )
            .unwrap()
        };

        let created = conn
            .create_table("embed_table", make_batch(1, 0))
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to create table with embedding metadata");
        let expected_uri = created.uri().await.unwrap();
        let expected_version = created.version().await.unwrap();

        // Retrying exist_ok with the original embedding configuration should reopen the selected table.
        let reopened = conn
            .create_table("embed_table", make_batch(2, 0))
            .namespace(vec!["test_ns".into()])
            .mode(CreateTableMode::exist_ok(|req| req))
            .execute()
            .await
            .expect("Expected exist_ok retry with matching embedding metadata to succeed");
        assert_eq!(reopened.uri().await.unwrap(), expected_uri);
        assert_eq!(reopened.version().await.unwrap(), expected_version);
        assert_eq!(reopened.count_rows(None).await.unwrap(), 1);

        // Changing only the embedding configuration must be rejected as a schema mismatch.
        let err = conn
            .create_table("embed_table", make_batch(2, 1))
            .namespace(vec!["test_ns".into()])
            .mode(CreateTableMode::exist_ok(|req| req))
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                Error::Schema { ref message } if message == "Provided schema does not match existing table schema"
            ),
            "unexpected error: {err:?}"
        );
    }

    #[tokio::test]
    async fn test_namespace_create_multiple_tables() {
        // Setup: Create a temporary directory for the namespace
        let tmp_dir = tempdir().unwrap();
        let root_path = tmp_dir.path().to_str().unwrap().to_string();

        let mut properties = HashMap::new();
        properties.insert("root".to_string(), root_path);

        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        // Create a child namespace first
        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["test_ns".into()]),
            ..Default::default()
        })
        .await
        .expect("Failed to create namespace");

        // Create first table in child namespace
        let test_data1 = create_test_data();
        let _table1 = conn
            .create_table("table1", test_data1)
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to create first table");

        // Create second table in child namespace
        let test_data2 = create_test_data();
        let _table2 = conn
            .create_table("table2", test_data2)
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to create second table");

        // Verify: Both tables appear in table list for the child namespace
        let table_names = conn
            .table_names()
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to list tables");

        assert!(table_names.contains(&"table1".to_string()));
        assert!(table_names.contains(&"table2".to_string()));

        // Verify: Can open both tables
        let opened_table1 = conn
            .open_table("table1")
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to open table1");

        let opened_table2 = conn
            .open_table("table2")
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to open table2");

        // Verify both tables work
        let count1 = opened_table1
            .count_rows(None)
            .await
            .expect("Failed to count rows in table1");
        assert_eq!(count1, 5);

        let count2 = opened_table2
            .count_rows(None)
            .await
            .expect("Failed to count rows in table2");
        assert_eq!(count2, 5);
    }

    #[tokio::test]
    async fn test_namespace_table_not_found() {
        // Setup: Create a temporary directory for the namespace
        let tmp_dir = tempdir().unwrap();
        let root_path = tmp_dir.path().to_str().unwrap().to_string();

        let mut properties = HashMap::new();
        properties.insert("root".to_string(), root_path);

        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        // Create a child namespace first
        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["test_ns".into()]),
            ..Default::default()
        })
        .await
        .expect("Failed to create namespace");

        // Test: Try to open a non-existent table in the child namespace
        let result = conn
            .open_table("non_existent_table")
            .namespace(vec!["test_ns".into()])
            .execute()
            .await;

        // Verify: Should return TableNotFound — not a generic Runtime/internal error
        // (regression test for ENT-1235: open_table on missing table previously surfaced as
        // a generic 500/Runtime error rather than TableNotFound).
        match result {
            Err(Error::TableNotFound { name, .. }) => {
                assert_eq!(name, "non_existent_table");
            }
            Err(other) => panic!("Expected TableNotFound, got: {:?}", other),
            Ok(_) => panic!("Expected open_table to fail, but it succeeded"),
        }
    }

    #[tokio::test]
    async fn test_namespace_open_table_not_found_at_root() {
        // Same as above, but at the root namespace (no parent namespace creation).
        // Covers the common code path used by `db.open_table("foo")` without a namespace.
        let tmp_dir = tempdir().unwrap();
        let root_path = tmp_dir.path().to_str().unwrap().to_string();

        let mut properties = HashMap::new();
        properties.insert("root".to_string(), root_path);

        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        let result = conn.open_table("missing_at_root").execute().await;

        match result {
            Err(Error::TableNotFound { name, .. }) => {
                assert_eq!(name, "missing_at_root");
            }
            Err(other) => panic!("Expected TableNotFound, got: {:?}", other),
            Ok(_) => panic!("Expected open_table to fail, but it succeeded"),
        }
    }

    #[tokio::test]
    async fn test_namespace_create_table_already_exists() {
        // Regression test for ENT-1235: create_table on an existing table (in default
        // Create mode) should return TableAlreadyExists, not a generic Runtime/500 error.
        let tmp_dir = tempdir().unwrap();
        let root_path = tmp_dir.path().to_str().unwrap().to_string();

        let mut properties = HashMap::new();
        properties.insert("root".to_string(), root_path);

        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["test_ns".into()]),
            ..Default::default()
        })
        .await
        .expect("Failed to create namespace");

        // Create the table once.
        conn.create_table("dup_table", create_test_data())
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to create table the first time");

        // Try to create it again with the default Create mode.
        let result = conn
            .create_table("dup_table", create_test_data())
            .namespace(vec!["test_ns".into()])
            .execute()
            .await;

        match result {
            Err(Error::TableAlreadyExists { name }) => {
                assert_eq!(name, "dup_table");
            }
            Err(other) => panic!("Expected TableAlreadyExists, got: {:?}", other),
            Ok(_) => panic!("Expected create_table to fail, but it succeeded"),
        }
    }

    #[tokio::test]
    async fn test_namespace_create_table_already_exists_at_root() {
        // Same as above, but at the root namespace.
        let tmp_dir = tempdir().unwrap();
        let root_path = tmp_dir.path().to_str().unwrap().to_string();

        let mut properties = HashMap::new();
        properties.insert("root".to_string(), root_path);

        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        conn.create_table("dup_root", create_test_data())
            .execute()
            .await
            .expect("Failed to create table the first time");

        let result = conn
            .create_table("dup_root", create_test_data())
            .execute()
            .await;

        match result {
            Err(Error::TableAlreadyExists { name }) => {
                assert_eq!(name, "dup_root");
            }
            Err(other) => panic!("Expected TableAlreadyExists, got: {:?}", other),
            Ok(_) => panic!("Expected create_table to fail, but it succeeded"),
        }
    }

    #[tokio::test]
    async fn test_namespace_drop_table() {
        // Setup: Create a temporary directory for the namespace
        let tmp_dir = tempdir().unwrap();
        let root_path = tmp_dir.path().to_str().unwrap().to_string();

        let mut properties = HashMap::new();
        properties.insert("root".to_string(), root_path);

        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        // Create a child namespace first
        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["test_ns".into()]),
            ..Default::default()
        })
        .await
        .expect("Failed to create namespace");

        // Create a table in child namespace
        let test_data = create_test_data();
        let _table = conn
            .create_table("drop_test", test_data)
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to create table");

        // Verify table exists in child namespace
        let table_names_before = conn
            .table_names()
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to list tables");
        assert!(table_names_before.contains(&"drop_test".to_string()));

        // Test: Drop the table
        conn.drop_table("drop_test", &["test_ns".into()])
            .await
            .expect("Failed to drop table");

        // Verify: Table no longer exists
        let table_names_after = conn
            .table_names()
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to list tables");
        assert!(!table_names_after.contains(&"drop_test".to_string()));

        let error = conn
            .drop_table("drop_test", &["test_ns".into()])
            .await
            .expect_err("dropping a missing table should fail");
        assert!(
            matches!(error, Error::TableNotFound { ref name, .. } if name == "drop_test"),
            "expected TableNotFound, got: {error:?}"
        );

        // Verify: Cannot open dropped table
        let open_result = conn.open_table("drop_test").execute().await;
        assert!(open_result.is_err());
    }

    #[tokio::test]
    async fn test_namespace_rename_missing_table_returns_not_found() {
        let tmp_dir = tempdir().unwrap();
        let mut properties = HashMap::new();
        properties.insert(
            "root".to_string(),
            tmp_dir.path().to_str().unwrap().to_string(),
        );
        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["test_ns".into()]),
            ..Default::default()
        })
        .await
        .expect("Failed to create namespace");

        let error = conn
            .rename_table(
                "missing",
                "renamed",
                &["test_ns".into()],
                &["test_ns".into()],
            )
            .await
            .expect_err("renaming a missing table should fail");
        assert!(
            matches!(error, Error::TableNotFound { ref name, .. } if name == "missing"),
            "expected TableNotFound, got: {error:?}"
        );
    }

    #[tokio::test]
    async fn test_namespace_rename_to_existing_table_returns_already_exists() {
        let tmp_dir = tempdir().unwrap();
        let mut properties = HashMap::new();
        properties.insert(
            "root".to_string(),
            tmp_dir.path().to_str().unwrap().to_string(),
        );
        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["test_ns".into()]),
            ..Default::default()
        })
        .await
        .expect("Failed to create namespace");

        for name in ["source", "taken"] {
            conn.create_table(name, create_test_data())
                .namespace(vec!["test_ns".into()])
                .execute()
                .await
                .expect("Failed to create table");
        }

        let error = conn
            .rename_table("source", "taken", &["test_ns".into()], &["test_ns".into()])
            .await
            .expect_err("renaming onto an existing table should fail");
        assert!(
            matches!(error, Error::TableAlreadyExists { ref name } if name == "taken"),
            "expected TableAlreadyExists for the destination, got: {error:?}"
        );
    }

    #[tokio::test]
    async fn test_namespace_rename_table_from_child_to_root() {
        let tmp_dir = tempdir().unwrap();
        let mut properties = HashMap::new();
        properties.insert(
            "root".to_string(),
            tmp_dir.path().to_str().unwrap().to_string(),
        );
        properties.insert("manifest_enabled".to_string(), "true".to_string());
        properties.insert("dir_listing_enabled".to_string(), "false".to_string());
        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["test_ns".into()]),
            ..Default::default()
        })
        .await
        .expect("Failed to create namespace");

        conn.create_table("src", create_test_data())
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .expect("Failed to create table");

        // Move table from child namespace ["test_ns"] to root namespace [].
        conn.rename_table("src", "dst", &["test_ns".into()], &[])
            .await
            .expect("Failed to rename table from child namespace to root");

        let root_tables = conn.table_names().execute().await.unwrap();
        assert_eq!(root_tables, vec!["dst".to_string()]);
        let child_tables = conn
            .table_names()
            .namespace(vec!["test_ns".into()])
            .execute()
            .await
            .unwrap();
        assert!(
            child_tables.is_empty(),
            "expected table to leave child namespace, found: {child_tables:?}"
        );
        let root_table = conn
            .open_table("dst")
            .execute()
            .await
            .expect("moved table should open in root namespace");
        assert_eq!(root_table.count_rows(None).await.unwrap(), 5);

        // Moving back from root [] to child ["test_ns"] and renaming in place still work.
        conn.rename_table("dst", "moved_back", &[], &["test_ns".into()])
            .await
            .expect("Failed to move table back to child namespace");
        conn.rename_table(
            "moved_back",
            "final_name",
            &["test_ns".into()],
            &["test_ns".into()],
        )
        .await
        .expect("Failed to rename table in place within child namespace");
        assert!(conn.table_names().execute().await.unwrap().is_empty());
        assert_eq!(
            conn.table_names()
                .namespace(vec!["test_ns".into()])
                .execute()
                .await
                .unwrap(),
            vec!["final_name".to_string()]
        );
    }

    #[tokio::test]
    async fn test_namespace_create_table_exist_ok_after_declare_only() {
        let tmp_dir = tempdir().unwrap();
        let mut properties = HashMap::new();
        properties.insert(
            "root".to_string(),
            tmp_dir.path().to_str().unwrap().to_string(),
        );
        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["test_ns".into()]),
            ..Default::default()
        })
        .await
        .expect("Failed to create namespace");

        // Declared but never written to storage.
        let namespace_client = conn.namespace_client().await.unwrap();
        namespace_client
            .declare_table(DeclareTableRequest {
                id: Some(vec!["test_ns".into(), "declared_only".into()]),
                ..Default::default()
            })
            .await
            .expect("Failed to declare table");

        let table = conn
            .create_table("declared_only", create_test_data())
            .namespace(vec!["test_ns".into()])
            .mode(CreateTableMode::exist_ok(|req| req))
            .execute()
            .await
            .expect("exist_ok should create a table that was only declared");
        assert_eq!(table.count_rows(None).await.unwrap(), 5);
    }

    #[tokio::test]
    async fn test_table_names_at_root() {
        // Test that table_names at root (empty namespace) works correctly
        // This is a regression test for a bug where empty namespace was converted to None
        let tmp_dir = tempdir().unwrap();
        let root_path = tmp_dir.path().to_str().unwrap().to_string();

        let mut properties = HashMap::new();
        properties.insert("root".to_string(), root_path);

        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");

        // Create multiple tables at root namespace
        let test_data1 = create_test_data();
        let _table1 = conn
            .create_table("table1", test_data1)
            .execute()
            .await
            .expect("Failed to create table1 at root");

        let test_data2 = create_test_data();
        let _table2 = conn
            .create_table("table2", test_data2)
            .execute()
            .await
            .expect("Failed to create table2 at root");

        // List tables at root using table_names (empty namespace means root)
        let table_names = conn
            .table_names()
            .execute()
            .await
            .expect("Failed to list tables at root");

        assert!(table_names.contains(&"table1".to_string()));
        assert!(table_names.contains(&"table2".to_string()));
        assert_eq!(table_names.len(), 2);
    }

    #[derive(Debug)]
    struct StaticLocationNamespace {
        location: String,
        managed_version: Option<lance_namespace::models::TableVersion>,
    }

    #[async_trait]
    impl LanceNamespace for StaticLocationNamespace {
        fn namespace_id(&self) -> String {
            "static-location".into()
        }

        async fn describe_table(
            &self,
            _request: DescribeTableRequest,
        ) -> lance_core::Result<lance_namespace::models::DescribeTableResponse> {
            Ok(lance_namespace::models::DescribeTableResponse {
                location: Some(self.location.clone()),
                managed_versioning: self.managed_version.is_some().then_some(true),
                ..Default::default()
            })
        }

        async fn declare_table(
            &self,
            _request: DeclareTableRequest,
        ) -> lance_core::Result<lance_namespace::models::DeclareTableResponse> {
            Ok(lance_namespace::models::DeclareTableResponse {
                location: Some(self.location.clone()),
                managed_versioning: self.managed_version.is_some().then_some(true),
                ..Default::default()
            })
        }

        async fn list_table_versions(
            &self,
            _request: lance_namespace::models::ListTableVersionsRequest,
        ) -> lance_core::Result<lance_namespace::models::ListTableVersionsResponse> {
            Ok(lance_namespace::models::ListTableVersionsResponse {
                versions: self.managed_version.clone().into_iter().collect(),
                ..Default::default()
            })
        }
    }

    #[tokio::test]
    async fn test_namespace_open_registered_local_branch_preserves_suffix() {
        let tmp_dir = tempdir().unwrap();
        let db = crate::connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![0, 1]))]).unwrap();
        let table = db.create_table("t", batch).execute().await.unwrap();
        table.create_branch("exp", 1u64).await.unwrap();

        let branch_dir = tmp_dir.path().join("t.lance").join("tree").join("exp");
        assert!(branch_dir.is_dir());
        let plain_branch_path = branch_dir.to_str().unwrap().to_string();
        let file_url_with_slash = format!(
            "{}/",
            url::Url::from_file_path(&branch_dir)
                .unwrap()
                .as_str()
                .trim_end_matches('/')
        );

        let parent_table_uri = tmp_dir.path().join("t.lance").to_str().unwrap().to_string();
        for location in [plain_branch_path, file_url_with_slash] {
            let ns = Arc::new(StaticLocationNamespace {
                location,
                managed_version: None,
            });
            let db = LanceNamespaceDatabase::from_namespace_client(
                ns,
                "static-branch".into(),
                HashMap::new(),
                HashMap::new(),
                None,
                None,
                HashSet::new(),
            );
            // Direct `<table>/tree/<branch>` opens in Lance v16 require granting
            // the parent table prefix to read inherited base data.
            let opened = db
                .open_table_with_base_store_params(
                    OpenTableRequest {
                        name: "exp".into(),
                        namespace_path: vec![],
                        index_cache_size: None,
                        lance_read_params: None,
                        location: None,
                        namespace_client: None,
                        managed_versioning: None,
                    },
                    HashMap::from([(parent_table_uri.clone(), StorageParams::default())]),
                )
                .await
                .expect("registered local branch should open without trailing-slash mismatch");
            let req = crate::table::AnyQuery::Query(crate::query::QueryRequest::default());
            let batches: Vec<RecordBatch> = opened
                .query(&req, crate::query::QueryExecutionOptions::default())
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let ids: Vec<i32> = batches
                .iter()
                .flat_map(|b| {
                    b.column_by_name("id")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied()
                })
                .collect();
            assert_eq!(ids, vec![0, 1]);
        }
    }

    #[tokio::test]
    async fn test_namespace_open_managed_table_uses_session_store_registry() {
        use lance_io::storage::StorageRegistry;

        let registry = Arc::new(StorageRegistry::default());
        let mem_provider = registry
            .get_provider("memory")
            .expect("default registry should have memory provider");
        registry.insert("custom-managed", mem_provider);
        let session = Arc::new(lance::session::Session::new(
            1024 * 1024,
            1024 * 1024,
            registry,
        ));

        let table_uri = "custom-managed://bucket/events.lance";
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![10, 20]))],
        )
        .unwrap();
        let write_params = lance::dataset::WriteParams {
            session: Some(session.clone()),
            ..Default::default()
        };
        let reader = arrow_array::RecordBatchIterator::new(vec![Ok(batch)], schema);
        let written = lance::Dataset::write(reader, table_uri, Some(write_params))
            .await
            .unwrap();
        let version = written.version().version;
        let manifest_path = written.manifest_location().path.to_string();

        let ns = Arc::new(StaticLocationNamespace {
            location: table_uri.to_string(),
            managed_version: Some(lance_namespace::models::TableVersion::new(
                version as i64,
                manifest_path,
            )),
        });
        let db = LanceNamespaceDatabase::from_namespace_client(
            ns,
            "static-managed".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            Some(session),
            HashSet::new(),
        );
        let opened = db
            .open_table(OpenTableRequest {
                name: "events".into(),
                namespace_path: vec![],
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: None,
                managed_versioning: None,
            })
            .await
            .expect("managed table with custom session scheme must open via session registry");
        assert_eq!(opened.count_rows(None).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn test_namespace_open_managed_table_rejects_mismatched_branch() {
        let tmp_dir = tempdir().unwrap();
        let db = crate::connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch1 =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1]))])
                .unwrap();
        let table = db.create_table("items", batch1).execute().await.unwrap();
        table.create_branch("exp", 1u64).await.unwrap();
        let exp_table = table.checkout_branch("exp", None).await.unwrap();
        let batch2 =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![2]))]).unwrap();
        exp_table.add(batch2).execute().await.unwrap();

        let exp_dataset = exp_table.as_native().unwrap().dataset.get().await.unwrap();
        assert_eq!(exp_dataset.manifest().branch.as_deref(), Some("exp"));
        let exp_version = exp_dataset.version().version;
        let exp_manifest_path = exp_dataset.manifest_location().path.to_string();

        let ns = Arc::new(StaticLocationNamespace {
            location: tmp_dir
                .path()
                .join("items.lance")
                .join("tree")
                .join("exp")
                .to_str()
                .unwrap()
                .to_string(),
            managed_version: Some(lance_namespace::models::TableVersion::new(
                exp_version as i64,
                exp_manifest_path,
            )),
        });
        let ns_db = LanceNamespaceDatabase::from_namespace_client(
            ns,
            "static-managed-branch-mismatch".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        );
        let parent_table_uri = tmp_dir
            .path()
            .join("items.lance")
            .to_str()
            .unwrap()
            .to_string();
        let Err(err) = ns_db
            .open_table_with_base_store_params(
                OpenTableRequest {
                    name: "items".into(),
                    namespace_path: vec![],
                    index_cache_size: None,
                    lance_read_params: None,
                    location: None,
                    namespace_client: None,
                    managed_versioning: None,
                },
                HashMap::from([(parent_table_uri, StorageParams::default())]),
            )
            .await
        else {
            panic!("managed table default open must reject manifest belonging to another branch")
        };
        assert!(
            err.to_string()
                .contains("open of branch 'main' resolved a manifest belonging to branch 'exp'"),
            "unexpected error: {err:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_namespace_create_percent_encoded_query_path_enforces_atomic_initial_version() {
        use crate::database::listing_staging::test_hooks;
        use tokio::sync::Notify;

        let tmp_dir = tempdir().unwrap();
        let parent_dir = tmp_dir.path().join("data?set");
        std::fs::create_dir_all(&parent_dir).unwrap();

        // Pause a V2-named namespace create inside `AtomicInitialVersionCommitHandler`
        // on a `%3F` file URL while a concurrent V1-named Lance writer commits
        // `1.manifest`. If the atomic initial-version handler were skipped, the
        // pause hook would never fire and V2 would publish a duplicate logical v1.
        let conflict_dir = parent_dir.join("conflict.lance");
        let conflict_file_url = url::Url::from_file_path(&conflict_dir).unwrap().to_string();
        assert!(
            conflict_file_url.contains("data%3Fset"),
            "expected percent-encoded %3F in file URL: {conflict_file_url}"
        );

        let ns = Arc::new(StaticLocationNamespace {
            location: conflict_file_url.clone(),
            managed_version: None,
        });
        let ns_db = Arc::new(LanceNamespaceDatabase::from_namespace_client(
            ns,
            "static-percent-query".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        ));

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![10, 20]))],
        )
        .unwrap();
        let v2_params = lance::dataset::WriteParams {
            enable_v2_manifest_paths: true,
            ..Default::default()
        };

        let v2_entered = Arc::new(Notify::new());
        let v2_release = Arc::new(Notify::new());
        let _hook = test_hooks::arm_before_atomic_v1_commit(
            &conflict_dir,
            test_hooks::StagePauseHook {
                entered: v2_entered.clone(),
                release: v2_release.clone(),
            },
        );

        let ns_db_v2 = ns_db.clone();
        let batch_v2 = batch.clone();
        let v2_params_task = v2_params.clone();
        let v2_task = tokio::spawn(async move {
            ns_db_v2
                .create_table(crate::database::CreateTableRequest {
                    name: "conflict".into(),
                    namespace_path: vec![],
                    data: Box::new(batch_v2),
                    mode: crate::database::CreateTableMode::Create,
                    write_options: crate::table::WriteOptions {
                        lance_write_params: Some(v2_params_task),
                    },
                    location: None,
                    namespace_client: None,
                })
                .await
        });

        tokio::time::timeout(std::time::Duration::from_secs(10), v2_entered.notified())
            .await
            .expect("AtomicInitialVersionCommitHandler must be installed on %3F file URL");

        // Concurrent V1-named Lance writer commits `1.manifest`.
        let v1_params = lance::dataset::WriteParams {
            enable_v2_manifest_paths: false,
            ..Default::default()
        };
        let v1_reader =
            arrow_array::RecordBatchIterator::new(vec![Ok(batch.clone())], schema.clone());
        lance::Dataset::write(v1_reader, &conflict_file_url, Some(v1_params))
            .await
            .expect("concurrent V1 writer should succeed");

        v2_release.notify_one();
        let Err(err) = v2_task.await.unwrap() else {
            panic!("V2 create over concurrent V1 1.manifest must fail atomically on %3F path")
        };
        assert!(
            matches!(err, crate::Error::TableAlreadyExists { .. }),
            "expected TableAlreadyExists from atomic initial-version guard, got {err:?}"
        );
        let versions_dir = conflict_dir.join("_versions");
        let manifest_files: Vec<String> = std::fs::read_dir(&versions_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.ends_with(".manifest"))
            .collect();
        assert_eq!(
            manifest_files,
            vec!["1.manifest".to_string()],
            "atomic initial-version guard must prevent publishing a duplicate V2 manifest"
        );

        // Fresh create on a `%3F` file URL must still succeed and read back cleanly.
        let fresh_dir = parent_dir.join("fresh.lance");
        let fresh_file_url = url::Url::from_file_path(&fresh_dir).unwrap().to_string();
        assert!(fresh_file_url.contains("data%3Fset"));
        let fresh_ns = Arc::new(StaticLocationNamespace {
            location: fresh_file_url,
            managed_version: None,
        });
        let fresh_db = LanceNamespaceDatabase::from_namespace_client(
            fresh_ns,
            "static-percent-query-fresh".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        );
        let created = fresh_db
            .create_table(crate::database::CreateTableRequest {
                name: "fresh".into(),
                namespace_path: vec![],
                data: Box::new(batch),
                mode: crate::database::CreateTableMode::Create,
                write_options: crate::table::WriteOptions {
                    lance_write_params: Some(v2_params),
                },
                location: None,
                namespace_client: None,
            })
            .await
            .expect("fresh create on %3F path must succeed");
        assert_eq!(created.count_rows(None).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn namespace_create_table_exist_ok_reuses_initial_base_authority() {
        let ns_dir = tempfile::tempdir().unwrap();
        let base_dir = tempfile::tempdir().unwrap();
        let base_uri = url::Url::from_directory_path(base_dir.path())
            .unwrap()
            .to_string();

        let ns = Arc::new(
            lance_namespace_impls::DirectoryNamespaceBuilder::new(ns_dir.path().to_str().unwrap())
                .build()
                .await
                .unwrap(),
        );
        let db = LanceNamespaceDatabase::from_namespace_client(
            ns,
            "exist-ok-initial-base".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        );

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch1 = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![10, 20]))],
        )
        .unwrap();
        let batch2 =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![99]))]).unwrap();
        let initial_bases = vec![lance_table::format::BasePath {
            id: 1,
            name: Some("media".to_string()),
            path: base_uri,
            is_dataset_root: false,
        }];
        let make_write_options = || crate::table::WriteOptions {
            lance_write_params: Some(lance::dataset::WriteParams {
                initial_bases: Some(initial_bases.clone()),
                ..Default::default()
            }),
        };

        let created = db
            .create_table(crate::database::CreateTableRequest {
                name: "items".into(),
                namespace_path: vec![],
                data: Box::new(batch1),
                mode: crate::database::CreateTableMode::Create,
                write_options: make_write_options(),
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap();
        let created_version = created.version().await.unwrap();

        let retried = db
            .create_table(crate::database::CreateTableRequest {
                name: "items".into(),
                namespace_path: vec![],
                data: Box::new(batch2),
                mode: crate::database::CreateTableMode::exist_ok(|req| req),
                write_options: make_write_options(),
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert_eq!(retried.version().await.unwrap(), created_version);
        assert_eq!(retried.count_rows(None).await.unwrap(), 2);

        let mismatched_schema = Arc::new(Schema::new(vec![Field::new(
            "other",
            DataType::Int32,
            false,
        )]));
        let mismatched_batch =
            RecordBatch::try_new(mismatched_schema, vec![Arc::new(Int32Array::from(vec![1]))])
                .unwrap();
        let err = db
            .create_table(crate::database::CreateTableRequest {
                name: "items".into(),
                namespace_path: vec![],
                data: Box::new(mismatched_batch),
                mode: crate::database::CreateTableMode::exist_ok(|req| req),
                write_options: make_write_options(),
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap_err();
        assert!(matches!(err, crate::Error::Schema { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn namespace_create_table_exist_ok_authorizes_cross_authority_initial_bases() {
        let dir = tempfile::tempdir().unwrap();
        let namespace = Arc::new(
            lance_namespace_impls::DirectoryNamespaceBuilder::new(dir.path().to_str().unwrap())
                .build()
                .await
                .unwrap(),
        );
        let db = LanceNamespaceDatabase::from_namespace_client(
            namespace,
            "exist-ok-cross-authority".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        );
        let make_batch = || {
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1]))]).unwrap()
        };
        let make_write_options = || crate::table::WriteOptions {
            lance_write_params: Some(lance::dataset::WriteParams {
                initial_bases: Some(vec![lance_table::format::BasePath::new(
                    0,
                    "s3://other-authority/media".to_string(),
                    None,
                    false,
                )]),
                ..Default::default()
            }),
        };

        let created = db
            .create_table(crate::database::CreateTableRequest {
                name: "items".into(),
                namespace_path: vec![],
                data: Box::new(make_batch()),
                mode: crate::database::CreateTableMode::exist_ok(|req| req),
                write_options: make_write_options(),
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert_eq!(created.count_rows(None).await.unwrap(), 1);

        let retried = db
            .create_table(crate::database::CreateTableRequest {
                name: "items".into(),
                namespace_path: vec![],
                data: Box::new(make_batch()),
                mode: crate::database::CreateTableMode::exist_ok(|req| req),
                write_options: make_write_options(),
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert_eq!(retried.count_rows(None).await.unwrap(), 1);

        // An unrelated cross-authority base not requested by the retry stays rejected.
        let err = db
            .create_table(crate::database::CreateTableRequest {
                name: "items".into(),
                namespace_path: vec![],
                data: Box::new(make_batch()),
                mode: crate::database::CreateTableMode::exist_ok(|req| req),
                write_options: crate::table::WriteOptions {
                    lance_write_params: Some(lance::dataset::WriteParams {
                        initial_bases: Some(vec![lance_table::format::BasePath::new(
                            0,
                            "s3://unrelated-authority/media".to_string(),
                            None,
                            false,
                        )]),
                        ..Default::default()
                    }),
                },
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("base_store_params"),
            "expected cross-authority rejection for unrelated base, got: {err}"
        );
    }

    #[tokio::test]
    async fn test_namespace_open_table_honors_index_cache_size() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let mut props = HashMap::new();
        props.insert(
            "root".to_string(),
            tmp_dir.path().to_str().unwrap().to_string(),
        );
        let conn = crate::connect_namespace("dir", props)
            .execute()
            .await
            .unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1]))]).unwrap();
        conn.create_table("items", batch).execute().await.unwrap();

        let disabled = conn
            .open_table("items")
            .index_cache_size(0)
            .execute()
            .await
            .unwrap();
        let disabled_diag = disabled
            .as_native()
            .unwrap()
            .dataset
            .get()
            .await
            .unwrap()
            .session()
            .cache_diagnostics();
        assert_eq!(disabled_diag.index.backend.capacity_bytes, Some(0));
        assert_eq!(disabled_diag.index.backend.enabled, Some(false));

        let mut expected_params = lance::dataset::ReadParams::default();
        #[allow(deprecated)]
        expected_params.index_cache_size(2);
        let sized = conn
            .open_table("items")
            .storage_option("table_opt", "true")
            .index_cache_size(2)
            .execute()
            .await
            .unwrap();
        let sized_diag = sized
            .as_native()
            .unwrap()
            .dataset
            .get()
            .await
            .unwrap()
            .session()
            .cache_diagnostics();
        assert_eq!(
            sized_diag.index.backend.capacity_bytes,
            Some(expected_params.index_cache_size_bytes as u64)
        );
    }

    #[derive(Debug)]
    struct RacingExistOkNamespace {
        inner: Arc<dyn LanceNamespace>,
        /// When true, simulates the table becoming realized between upfront
        /// `describe_table(check_declared=true)` and `declare_table`.
        /// When false, simulates two writers racing past `declare_table` against
        /// a declared-only table into `NativeTable::create_from_namespace`.
        fail_at_declare: bool,
        saw_declare: std::sync::atomic::AtomicBool,
        injected_initial_check: std::sync::atomic::AtomicBool,
        injected_re_describe: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl LanceNamespace for RacingExistOkNamespace {
        fn namespace_id(&self) -> String {
            self.inner.namespace_id()
        }

        async fn declare_table(
            &self,
            request: DeclareTableRequest,
        ) -> lance_core::Result<lance_namespace::models::DeclareTableResponse> {
            self.saw_declare
                .store(true, std::sync::atomic::Ordering::SeqCst);
            self.inner.declare_table(request).await
        }

        async fn describe_table(
            &self,
            request: DescribeTableRequest,
        ) -> lance_core::Result<lance_namespace::models::DescribeTableResponse> {
            use std::sync::atomic::Ordering;
            if !self.saw_declare.load(Ordering::SeqCst)
                && request.check_declared == Some(true)
                && !self.injected_initial_check.swap(true, Ordering::SeqCst)
            {
                if self.fail_at_declare {
                    return Err(lance_core::Error::namespace(
                        "simulated race: table not yet visible",
                    ));
                }
                let mut desc = self.inner.describe_table(request).await?;
                desc.is_only_declared = Some(true);
                return Ok(desc);
            }

            if self.saw_declare.load(Ordering::SeqCst)
                && !self.fail_at_declare
                && !self.injected_re_describe.swap(true, Ordering::SeqCst)
            {
                let mut desc = self.inner.describe_table(request).await?;
                desc.is_only_declared = Some(true);
                desc.version = None;
                desc.schema = None;
                return Ok(desc);
            }

            self.inner.describe_table(request).await
        }
    }

    #[tokio::test]
    async fn test_namespace_create_table_exist_ok_handles_concurrent_create_races() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let tmp_dir = tempdir().unwrap();
        let mut properties = HashMap::new();
        properties.insert(
            "root".to_string(),
            tmp_dir.path().to_str().unwrap().to_string(),
        );
        let setup_conn = connect_namespace("dir", properties)
            .execute()
            .await
            .expect("Failed to connect to namespace");
        setup_conn
            .create_table("items", create_test_data())
            .execute()
            .await
            .expect("Failed to seed existing table");
        let inner_ns = setup_conn.namespace_client().await.unwrap();

        let mismatched_schema = Arc::new(Schema::new(vec![Field::new(
            "other_col",
            DataType::Utf8,
            true,
        )]));
        let mismatched_batch = RecordBatch::try_new(
            mismatched_schema,
            vec![Arc::new(arrow_array::StringArray::from(vec!["x"]))],
        )
        .unwrap();

        for fail_at_declare in [true, false] {
            // ExistOk with matching schema invokes callback and opens the existing table.
            let ns = Arc::new(RacingExistOkNamespace {
                inner: inner_ns.clone(),
                fail_at_declare,
                saw_declare: AtomicBool::new(false),
                injected_initial_check: AtomicBool::new(false),
                injected_re_describe: AtomicBool::new(false),
            });
            let db = LanceNamespaceDatabase::from_namespace_client(
                ns,
                "racing-exist-ok".into(),
                HashMap::new(),
                HashMap::new(),
                None,
                None,
                HashSet::new(),
            );
            let callback_called = Arc::new(AtomicBool::new(false));
            let callback_called_flag = callback_called.clone();
            let table = db
                .create_table(DbCreateTableRequest {
                    name: "items".into(),
                    namespace_path: vec![],
                    data: Box::new(create_test_data()),
                    mode: CreateTableMode::exist_ok(move |req| {
                        callback_called_flag.store(true, Ordering::SeqCst);
                        req
                    }),
                    write_options: Default::default(),
                    location: None,
                    namespace_client: None,
                })
                .await
                .expect("ExistOk should open existing table on concurrent create conflict");
            assert!(
                callback_called.load(Ordering::SeqCst),
                "ExistOk callback should run (fail_at_declare={fail_at_declare})"
            );
            assert_eq!(table.count_rows(None).await.unwrap(), 5);

            // ExistOk with mismatched schema still returns Error::Schema.
            let ns = Arc::new(RacingExistOkNamespace {
                inner: inner_ns.clone(),
                fail_at_declare,
                saw_declare: AtomicBool::new(false),
                injected_initial_check: AtomicBool::new(false),
                injected_re_describe: AtomicBool::new(false),
            });
            let db = LanceNamespaceDatabase::from_namespace_client(
                ns,
                "racing-exist-ok-mismatch".into(),
                HashMap::new(),
                HashMap::new(),
                None,
                None,
                HashSet::new(),
            );
            let err = db
                .create_table(DbCreateTableRequest {
                    name: "items".into(),
                    namespace_path: vec![],
                    data: Box::new(mismatched_batch.clone()),
                    mode: CreateTableMode::exist_ok(|req| req),
                    write_options: Default::default(),
                    location: None,
                    namespace_client: None,
                })
                .await
                .unwrap_err();
            assert!(
                matches!(err, Error::Schema { .. }),
                "expected Error::Schema on mismatch (fail_at_declare={fail_at_declare}), got {err:?}"
            );

            // CreateTableMode::Create still surfaces Error::TableAlreadyExists.
            let ns = Arc::new(RacingExistOkNamespace {
                inner: inner_ns.clone(),
                fail_at_declare,
                saw_declare: AtomicBool::new(false),
                injected_initial_check: AtomicBool::new(false),
                injected_re_describe: AtomicBool::new(false),
            });
            let db = LanceNamespaceDatabase::from_namespace_client(
                ns,
                "racing-create".into(),
                HashMap::new(),
                HashMap::new(),
                None,
                None,
                HashSet::new(),
            );
            let err = db
                .create_table(DbCreateTableRequest {
                    name: "items".into(),
                    namespace_path: vec![],
                    data: Box::new(create_test_data()),
                    mode: CreateTableMode::Create,
                    write_options: Default::default(),
                    location: None,
                    namespace_client: None,
                })
                .await
                .unwrap_err();
            assert!(
                matches!(err, Error::TableAlreadyExists { .. }),
                "expected TableAlreadyExists for Create (fail_at_declare={fail_at_declare}), got {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_namespace_clone_table_root_and_child_shallow_and_deep() {
        for manifest_enabled in [false, true] {
            let tmp_dir = tempdir().unwrap();
            let root = tmp_dir.path().to_str().unwrap().to_string();
            let props = HashMap::from([
                ("root".to_string(), root.clone()),
                ("manifest_enabled".to_string(), manifest_enabled.to_string()),
            ]);

            let conn = connect_namespace("dir", props).execute().await.unwrap();
            conn.create_table("source", create_test_data())
                .execute()
                .await
                .unwrap();
            let source_uri = tmp_dir
                .path()
                .join("source.lance")
                .to_str()
                .unwrap()
                .to_string();

            let shallow = conn
                .clone_table("root_shallow", &source_uri)
                .is_shallow(true)
                .execute()
                .await
                .unwrap();
            assert_eq!(shallow.count_rows(None).await.unwrap(), 5);

            let deep = conn
                .clone_table("root_deep", &source_uri)
                .is_shallow(false)
                .execute()
                .await
                .unwrap();
            assert!(deep.list_bases().await.unwrap().is_empty());
            assert_eq!(deep.count_rows(None).await.unwrap(), 5);

            if manifest_enabled {
                conn.create_namespace(CreateNamespaceRequest {
                    id: Some(vec!["parent".into()]),
                    ..Default::default()
                })
                .await
                .unwrap();
                conn.create_namespace(CreateNamespaceRequest {
                    id: Some(vec!["parent".into(), "child".into()]),
                    ..Default::default()
                })
                .await
                .unwrap();
                let child_ns = vec!["parent".to_string(), "child".to_string()];
                let child_deep = conn
                    .clone_table("child_deep", &source_uri)
                    .target_namespace(child_ns.clone())
                    .is_shallow(false)
                    .execute()
                    .await
                    .unwrap();
                assert!(child_deep.list_bases().await.unwrap().is_empty());
                assert_eq!(child_deep.count_rows(None).await.unwrap(), 5);

                conn.drop_table("source", &[]).await.unwrap();
                let reopened_child = conn
                    .open_table("child_deep")
                    .namespace(child_ns.clone())
                    .execute()
                    .await
                    .unwrap();
                assert_eq!(reopened_child.count_rows(None).await.unwrap(), 5);
                let child_tables: Vec<String> = conn
                    .list_tables(&child_ns, Default::default())
                    .try_collect()
                    .await
                    .unwrap();
                assert_eq!(child_tables, vec!["child_deep"]);
            } else {
                conn.drop_table("source", &[]).await.unwrap();
            }

            let reopened_root = conn.open_table("root_deep").execute().await.unwrap();
            assert_eq!(reopened_root.count_rows(None).await.unwrap(), 5);
            let root_tables: Vec<String> = conn
                .list_tables(&[], Default::default())
                .try_collect()
                .await
                .unwrap();
            assert!(root_tables.contains(&"root_deep".to_string()));
            assert!(root_tables.contains(&"root_shallow".to_string()));
        }
    }

    #[tokio::test]
    async fn test_namespace_clone_table_version_tag_and_mutual_exclusion() {
        let tmp_dir = tempdir().unwrap();
        let props = HashMap::from([(
            "root".to_string(),
            tmp_dir.path().to_str().unwrap().to_string(),
        )]);
        let conn = connect_namespace("dir", props).execute().await.unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let v1_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["a", "b"])),
            ],
        )
        .unwrap();
        let source = conn
            .create_table("source", v1_batch)
            .execute()
            .await
            .unwrap();
        let v1 = source.version().await.unwrap();
        source.tags().await.unwrap().create("v1", v1).await.unwrap();
        let v2_batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![3])),
                Arc::new(StringArray::from(vec!["c"])),
            ],
        )
        .unwrap();
        source.add(v2_batch).execute().await.unwrap();
        let source_uri = tmp_dir
            .path()
            .join("source.lance")
            .to_str()
            .unwrap()
            .to_string();

        let err = conn
            .clone_table("bad_both", &source_uri)
            .source_version(v1)
            .source_tag("v1")
            .execute()
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "got {err:?}");
        let tables: Vec<String> = conn
            .list_tables(&[], Default::default())
            .try_collect()
            .await
            .unwrap();
        assert!(!tables.contains(&"bad_both".to_string()));

        let by_ver = conn
            .clone_table("by_ver", &source_uri)
            .source_version(v1)
            .is_shallow(false)
            .execute()
            .await
            .unwrap();
        assert_eq!(by_ver.count_rows(None).await.unwrap(), 2);

        let by_tag = conn
            .clone_table("by_tag", &source_uri)
            .source_tag("v1")
            .is_shallow(false)
            .execute()
            .await
            .unwrap();
        assert_eq!(by_tag.count_rows(None).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn test_namespace_clone_table_exist_ok_and_pre_declared_target() {
        let tmp_dir = tempdir().unwrap();
        let props = HashMap::from([(
            "root".to_string(),
            tmp_dir.path().to_str().unwrap().to_string(),
        )]);
        let conn = connect_namespace("dir", props).execute().await.unwrap();
        conn.create_table("source", create_test_data())
            .execute()
            .await
            .unwrap();
        let source_uri = tmp_dir
            .path()
            .join("source.lance")
            .to_str()
            .unwrap()
            .to_string();

        // An override must not silently create a table in the connection's namespace.
        let other_dir = tempdir().unwrap();
        let other = connect_namespace(
            "dir",
            HashMap::from([("root".to_string(), other_dir.path().display().to_string())]),
        )
        .execute()
        .await
        .unwrap();
        let err = conn
            .clone_table("target", &source_uri)
            .namespace_client(other.namespace_client().await.unwrap())
            .execute()
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotSupported { .. }));
        assert_eq!(conn.table_names().execute().await.unwrap(), vec!["source"]);

        conn.clone_table("target", &source_uri)
            .is_shallow(false)
            .execute()
            .await
            .unwrap();
        let err = conn
            .clone_table("target", &source_uri)
            .is_shallow(false)
            .execute()
            .await
            .unwrap_err();
        assert!(matches!(err, Error::TableAlreadyExists { name } if name == "target"));

        let preserved = conn
            .clone_table("target", "missing-source.lance")
            .is_shallow(false)
            .exist_ok(true)
            .execute()
            .await
            .unwrap();
        assert_eq!(preserved.count_rows(None).await.unwrap(), 5);

        // Pre-declared stub: failed clone must NOT drop the stub; valid clone materializes it.
        let ns_client = conn.namespace_client().await.unwrap();
        ns_client
            .declare_table(DeclareTableRequest {
                id: Some(vec!["predeclared".into()]),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            conn.clone_table("predeclared", &source_uri)
                .source_version(999)
                .is_shallow(false)
                .execute()
                .await
                .is_err()
        );
        let desc = ns_client
            .describe_table(DescribeTableRequest {
                id: Some(vec!["predeclared".into()]),
                check_declared: Some(true),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(desc.is_only_declared, Some(true));

        let materialized = conn
            .clone_table("predeclared", &source_uri)
            .is_shallow(false)
            .execute()
            .await
            .unwrap();
        assert_eq!(materialized.count_rows(None).await.unwrap(), 5);
    }

    #[tokio::test]
    async fn test_failed_clone_preserves_concurrent_writer() {
        #[derive(Debug)]
        struct RacingNamespace {
            inner: Arc<dyn LanceNamespace>,
        }

        #[async_trait]
        impl LanceNamespace for RacingNamespace {
            fn namespace_id(&self) -> String {
                self.inner.namespace_id()
            }

            async fn describe_table(
                &self,
                request: DescribeTableRequest,
            ) -> lance_core::Result<DescribeTableResponse> {
                self.inner.describe_table(request).await
            }

            async fn declare_table(
                &self,
                request: DeclareTableRequest,
            ) -> lance_core::Result<lance_namespace::models::DeclareTableResponse> {
                let mut resp = self.inner.declare_table(request).await?;
                // Materialize the reservation before the clone receives its
                // response, then fail the clone's own write deterministically.
                let batch = create_test_data().slice(0, 2);
                let schema = batch.schema();
                let reader = arrow_array::RecordBatchIterator::new(vec![Ok(batch)], schema);
                lance::Dataset::write(reader, resp.location.as_deref().unwrap(), None)
                    .await
                    .unwrap();
                resp.location = Some("invalid-scheme://clone-fail".to_string());
                Ok(resp)
            }

            async fn drop_table(
                &self,
                request: DropTableRequest,
            ) -> lance_core::Result<lance_namespace::models::DropTableResponse> {
                self.inner.drop_table(request).await
            }
        }

        for manifest_enabled in [false, true] {
            let tmp_dir = tempdir().unwrap();
            let props = HashMap::from([
                (
                    "root".to_string(),
                    tmp_dir.path().to_str().unwrap().to_string(),
                ),
                ("manifest_enabled".to_string(), manifest_enabled.to_string()),
            ]);
            let conn = connect_namespace("dir", props.clone())
                .execute()
                .await
                .unwrap();
            conn.create_table("source", create_test_data())
                .execute()
                .await
                .unwrap();
            let db = LanceNamespaceDatabase::from_namespace_client(
                Arc::new(RacingNamespace {
                    inner: conn.namespace_client().await.unwrap(),
                }),
                "dir".into(),
                props,
                HashMap::new(),
                None,
                None,
                HashSet::new(),
            );
            let result = db
                .clone_table(CloneTableRequest {
                    exist_ok: false,
                    target_table_name: "target".into(),
                    target_namespace_path: vec![],
                    source_uri: tmp_dir
                        .path()
                        .join("source.lance")
                        .to_str()
                        .unwrap()
                        .to_string(),
                    source_version: None,
                    source_tag: None,
                    is_shallow: false,
                    namespace_client: None,
                })
                .await;
            assert!(result.is_err());
            let winner = conn.open_table("target").execute().await.unwrap();
            assert_eq!(winner.count_rows(None).await.unwrap(), 2);
        }
    }

    #[tokio::test]
    async fn test_namespace_clone_table_rejects_managed_versioning() {
        let tmp_dir = tempdir().unwrap();
        let props = HashMap::from([(
            "root".to_string(),
            tmp_dir.path().to_str().unwrap().to_string(),
        )]);
        let conn = connect_namespace("dir", props)
            .namespace_client_property("table_version_tracking_enabled", "true")
            .namespace_client_property("manifest_enabled", "true")
            .execute()
            .await
            .unwrap();
        conn.create_table("source", create_test_data())
            .execute()
            .await
            .unwrap();
        let source_uri = tmp_dir
            .path()
            .join("source.lance")
            .to_str()
            .unwrap()
            .to_string();

        for is_shallow in [true, false] {
            let err = conn
                .clone_table("mv_target", &source_uri)
                .is_shallow(is_shallow)
                .execute()
                .await
                .unwrap_err();
            assert!(
                matches!(err, Error::NotSupported { .. }),
                "expected NotSupported for managed_versioning (is_shallow={is_shallow}), got {err:?}"
            );
            let desc = conn
                .namespace_client()
                .await
                .unwrap()
                .describe_table(DescribeTableRequest {
                    id: Some(vec!["mv_target".into()]),
                    check_declared: Some(true),
                    ..Default::default()
                })
                .await
                .unwrap();
            assert_eq!(desc.is_only_declared, Some(true));
        }

        // Existing realized table with exist_ok: true still opens cleanly.
        let existing = conn
            .clone_table("source", "missing-source.lance")
            .exist_ok(true)
            .execute()
            .await
            .unwrap();
        assert_eq!(existing.count_rows(None).await.unwrap(), 5);

        // Also test a spy namespace returning managed_versioning: Some(true) only on declare_table.
        #[derive(Debug)]
        struct ManagedDeclareNamespace {
            inner: Arc<dyn LanceNamespace>,
            drop_calls: Mutex<Vec<Vec<String>>>,
        }

        #[async_trait]
        impl LanceNamespace for ManagedDeclareNamespace {
            fn namespace_id(&self) -> String {
                self.inner.namespace_id()
            }

            async fn describe_table(
                &self,
                request: DescribeTableRequest,
            ) -> lance_core::Result<DescribeTableResponse> {
                self.inner.describe_table(request).await
            }

            async fn declare_table(
                &self,
                request: DeclareTableRequest,
            ) -> lance_core::Result<lance_namespace::models::DeclareTableResponse> {
                let mut resp = self.inner.declare_table(request).await?;
                resp.managed_versioning = Some(true);
                Ok(resp)
            }

            async fn drop_table(
                &self,
                request: DropTableRequest,
            ) -> lance_core::Result<lance_namespace::models::DropTableResponse> {
                self.drop_calls
                    .lock()
                    .unwrap()
                    .push(request.id.clone().unwrap_or_default());
                self.inner.drop_table(request).await
            }
        }

        let spy_dir = tempdir().unwrap();
        let inner: Arc<dyn LanceNamespace> = Arc::new(
            lance_namespace_impls::DirectoryNamespaceBuilder::new(spy_dir.path().to_str().unwrap())
                .build()
                .await
                .unwrap(),
        );
        let spy = Arc::new(ManagedDeclareNamespace {
            inner,
            drop_calls: Mutex::new(Vec::new()),
        });
        let db = LanceNamespaceDatabase::from_namespace_client(
            spy.clone(),
            "dir".into(),
            HashMap::from([(
                "root".to_string(),
                spy_dir.path().to_str().unwrap().to_string(),
            )]),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        );
        let err = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "mv_spy".into(),
                target_namespace_path: vec![],
                source_uri,
                source_version: None,
                source_tag: None,
                is_shallow: false,
                namespace_client: None,
            })
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotSupported { .. }));
        assert!(spy.drop_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_namespace_clone_table_cross_store_isolates_credentials() {
        #[derive(Debug)]
        struct SpySourceStoreProvider {
            inner: Arc<dyn lance_io::storage::StorageProvider>,
            observed_options: Arc<Mutex<Vec<HashMap<String, String>>>>,
        }

        #[async_trait]
        impl lance_io::storage::StorageProvider for SpySourceStoreProvider {
            async fn new_backend(
                &self,
                base_path: url::Url,
                params: &StorageParams,
            ) -> lance::Result<lance_io::storage::BackendConfig> {
                self.observed_options
                    .lock()
                    .unwrap()
                    .push(params.storage_options().cloned().unwrap_or_default());
                self.inner.new_backend(base_path, params).await
            }

            fn extract_path(&self, url: &url::Url) -> lance::Result<lance_io::storage::Path> {
                self.inner.extract_path(url)
            }

            fn calculate_storage_prefix(
                &self,
                url: &url::Url,
                storage_options: Option<&HashMap<String, String>>,
            ) -> lance::Result<String> {
                self.inner.calculate_storage_prefix(url, storage_options)
            }
        }

        #[derive(Debug)]
        struct VendedCredentialNamespace {
            inner: Arc<dyn LanceNamespace>,
        }

        #[async_trait]
        impl LanceNamespace for VendedCredentialNamespace {
            fn namespace_id(&self) -> String {
                self.inner.namespace_id()
            }

            async fn describe_table(
                &self,
                request: DescribeTableRequest,
            ) -> lance_core::Result<DescribeTableResponse> {
                self.inner.describe_table(request).await
            }

            async fn declare_table(
                &self,
                request: DeclareTableRequest,
            ) -> lance_core::Result<lance_namespace::models::DeclareTableResponse> {
                let mut resp = self.inner.declare_table(request).await?;
                resp.storage_options = Some(HashMap::from([(
                    "vended_target_secret".to_string(),
                    "must-not-leak-to-source".to_string(),
                )]));
                Ok(resp)
            }
        }

        let observed_options = Arc::new(Mutex::new(Vec::new()));
        let make_session = || {
            let registry = lance_io::storage::StorageRegistry::default();
            let base_provider = registry
                .get_provider("shared-memory")
                .expect("shared-memory provider should be registered");
            registry.insert(
                "spy-source",
                Arc::new(SpySourceStoreProvider {
                    inner: base_provider,
                    observed_options: observed_options.clone(),
                }),
            );
            Arc::new(lance::session::Session::new(0, 0, Arc::new(registry)))
        };

        let source_root = format!("spy-source://ns-clone-src-{}", uuid::Uuid::new_v4());
        let source_conn = crate::connect(&source_root)
            .session(make_session())
            .execute()
            .await
            .unwrap();
        source_conn
            .create_table("source", create_test_data())
            .execute()
            .await
            .unwrap();
        let source_uri = format!("{source_root}/source.lance");

        observed_options.lock().unwrap().clear();

        let ns_dir = tempdir().unwrap();
        let inner: Arc<dyn LanceNamespace> = Arc::new(
            lance_namespace_impls::DirectoryNamespaceBuilder::new(ns_dir.path().to_str().unwrap())
                .build()
                .await
                .unwrap(),
        );
        let db = LanceNamespaceDatabase::from_namespace_client(
            Arc::new(VendedCredentialNamespace { inner }),
            "dir".into(),
            HashMap::from([(
                "root".to_string(),
                ns_dir.path().to_str().unwrap().to_string(),
            )]),
            HashMap::from([(
                "aws_secret_access_key".to_string(),
                "dest-secret-must-not-leak".to_string(),
            )]),
            None,
            Some(make_session()),
            HashSet::new(),
        );

        let cloned = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "isolated".into(),
                target_namespace_path: vec![],
                source_uri,
                source_version: None,
                source_tag: None,
                is_shallow: false,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert!(cloned.list_bases().await.unwrap().is_empty());
        assert_eq!(cloned.count_rows(None).await.unwrap(), 5);

        let recorded = observed_options.lock().unwrap().clone();
        assert!(!recorded.is_empty(), "expected spy-source to be invoked");
        for opts in &recorded {
            assert!(
                !opts.contains_key("aws_secret_access_key"),
                "destination options leaked to external source: {opts:?}"
            );
            assert!(
                !opts.contains_key("vended_target_secret"),
                "vended target options leaked to external source: {opts:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_namespace_storage_options_precedence_and_refresh_on_create_and_open() {
        use crate::table::NativeTableExt;
        use lance_namespace::models::DeclareTableResponse;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct VendedOptionsNamespace {
            inner: Arc<dyn LanceNamespace>,
            vended_options: Option<HashMap<String, String>>,
            describe_calls: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl LanceNamespace for VendedOptionsNamespace {
            fn namespace_id(&self) -> String {
                self.inner.namespace_id()
            }

            async fn list_tables(
                &self,
                request: ListTablesRequest,
            ) -> lance_core::Result<ListTablesResponse> {
                self.inner.list_tables(request).await
            }

            async fn declare_table(
                &self,
                request: DeclareTableRequest,
            ) -> lance_core::Result<DeclareTableResponse> {
                let mut resp = self.inner.declare_table(request).await?;
                resp.storage_options = self.vended_options.clone();
                Ok(resp)
            }

            async fn describe_table(
                &self,
                request: DescribeTableRequest,
            ) -> lance_core::Result<DescribeTableResponse> {
                let call = self.describe_calls.fetch_add(1, Ordering::SeqCst);
                let mut resp = self.inner.describe_table(request).await?;
                resp.storage_options = self.vended_options.as_ref().map(|opts| {
                    let mut out = opts.clone();
                    out.insert("ns_refresh_gen".to_string(), format!("gen-{call}"));
                    out
                });
                Ok(resp)
            }
        }

        // Case 1: With vended namespace options -> connection < table < namespace on create, open, and refresh
        let ns_dir = tempdir().unwrap();
        let inner: Arc<dyn LanceNamespace> = Arc::new(
            lance_namespace_impls::DirectoryNamespaceBuilder::new(ns_dir.path().to_str().unwrap())
                .build()
                .await
                .unwrap(),
        );
        let describe_calls = Arc::new(AtomicUsize::new(0));
        let vended = HashMap::from([
            ("ns_only".to_string(), "from_ns".to_string()),
            ("shared_all".to_string(), "from_ns".to_string()),
            ("conn_and_ns".to_string(), "from_ns".to_string()),
        ]);
        let conn_opts = HashMap::from([
            ("conn_only".to_string(), "from_conn".to_string()),
            ("conn_and_table".to_string(), "from_conn".to_string()),
            ("conn_and_ns".to_string(), "from_conn".to_string()),
            ("shared_all".to_string(), "from_conn".to_string()),
        ]);
        let db = LanceNamespaceDatabase::from_namespace_client(
            Arc::new(VendedOptionsNamespace {
                inner: inner.clone(),
                vended_options: Some(vended),
                describe_calls: describe_calls.clone(),
            }),
            "dir".into(),
            HashMap::from([(
                "root".to_string(),
                ns_dir.path().to_str().unwrap().to_string(),
            )]),
            conn_opts.clone(),
            None,
            None,
            HashSet::new(),
        );

        let table_opts = HashMap::from([
            ("table_only".to_string(), "from_table".to_string()),
            ("conn_and_table".to_string(), "from_table".to_string()),
            ("shared_all".to_string(), "from_table".to_string()),
        ]);
        let mut create_req =
            DbCreateTableRequest::new("layered".to_string(), Box::new(create_test_data()));
        create_req.write_options.lance_write_params = Some(lance::dataset::WriteParams {
            store_params: Some(StorageParams {
                storage_options_accessor: Some(Arc::new(
                    StorageOptionsAccessor::with_static_options(table_opts.clone()),
                )),
                ..Default::default()
            }),
            ..Default::default()
        });
        let created = db.create_table(create_req).await.unwrap();
        let created_ds = created.as_native().unwrap().dataset.get().await.unwrap();
        let created_accessor = created_ds
            .storage_options_accessor()
            .expect("created table should have storage_options_accessor");
        let created_initial = created_accessor
            .initial_storage_options()
            .expect("created table should have initial storage options");
        assert_eq!(
            created_initial.get("conn_only").map(String::as_str),
            Some("from_conn")
        );
        assert_eq!(
            created_initial.get("table_only").map(String::as_str),
            Some("from_table")
        );
        assert_eq!(
            created_initial.get("conn_and_table").map(String::as_str),
            Some("from_table")
        );
        assert_eq!(
            created_initial.get("conn_and_ns").map(String::as_str),
            Some("from_ns")
        );
        assert_eq!(
            created_initial.get("shared_all").map(String::as_str),
            Some("from_ns")
        );
        assert_eq!(
            created_initial.get("ns_only").map(String::as_str),
            Some("from_ns")
        );

        // Verify refresh keeps connection < table < namespace
        let refreshed = created_accessor
            .provider()
            .expect("created table should have refresh provider")
            .fetch_storage_options()
            .await
            .unwrap()
            .expect("refresh should return options");
        assert_eq!(
            refreshed.get("conn_only").map(String::as_str),
            Some("from_conn")
        );
        assert_eq!(
            refreshed.get("table_only").map(String::as_str),
            Some("from_table")
        );
        assert_eq!(
            refreshed.get("conn_and_table").map(String::as_str),
            Some("from_table")
        );
        assert_eq!(
            refreshed.get("shared_all").map(String::as_str),
            Some("from_ns")
        );
        assert!(refreshed.contains_key("ns_refresh_gen"));

        // Verify open_table preserves connection < table < namespace (initial + refresh)
        let opened = db
            .open_table(OpenTableRequest {
                name: "layered".to_string(),
                namespace_path: vec![],
                index_cache_size: None,
                lance_read_params: Some(ReadParams {
                    store_params: Some(StorageParams {
                        storage_options_accessor: Some(Arc::new(
                            StorageOptionsAccessor::with_static_options(table_opts.clone()),
                        )),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                location: None,
                namespace_client: None,
                managed_versioning: None,
            })
            .await
            .unwrap();
        let opened_ds = opened.as_native().unwrap().dataset.get().await.unwrap();
        let opened_accessor = opened_ds
            .storage_options_accessor()
            .expect("opened table should have storage_options_accessor");
        let opened_initial = opened_accessor
            .initial_storage_options()
            .expect("opened table should have initial storage options");
        assert_eq!(
            opened_initial.get("conn_only").map(String::as_str),
            Some("from_conn")
        );
        assert_eq!(
            opened_initial.get("table_only").map(String::as_str),
            Some("from_table")
        );
        assert_eq!(
            opened_initial.get("conn_and_table").map(String::as_str),
            Some("from_table")
        );
        assert_eq!(
            opened_initial.get("shared_all").map(String::as_str),
            Some("from_ns")
        );
        let opened_refreshed = opened_accessor
            .provider()
            .expect("opened table should have refresh provider")
            .fetch_storage_options()
            .await
            .unwrap()
            .expect("refresh should return options");
        assert_eq!(
            opened_refreshed.get("conn_only").map(String::as_str),
            Some("from_conn")
        );
        assert_eq!(
            opened_refreshed.get("conn_and_table").map(String::as_str),
            Some("from_table")
        );
        assert_eq!(
            opened_refreshed.get("shared_all").map(String::as_str),
            Some("from_ns")
        );

        // Case 2: Without vended namespace options -> table overrides connection (not inverted)
        let ns_dir2 = tempdir().unwrap();
        let inner2: Arc<dyn LanceNamespace> = Arc::new(
            lance_namespace_impls::DirectoryNamespaceBuilder::new(ns_dir2.path().to_str().unwrap())
                .build()
                .await
                .unwrap(),
        );
        let db_no_vended = LanceNamespaceDatabase::from_namespace_client(
            Arc::new(VendedOptionsNamespace {
                inner: inner2,
                vended_options: None,
                describe_calls: Arc::new(AtomicUsize::new(0)),
            }),
            "dir".into(),
            HashMap::from([(
                "root".to_string(),
                ns_dir2.path().to_str().unwrap().to_string(),
            )]),
            conn_opts,
            None,
            None,
            HashSet::new(),
        );
        let mut create_req2 =
            DbCreateTableRequest::new("no_vended".to_string(), Box::new(create_test_data()));
        create_req2.write_options.lance_write_params = Some(lance::dataset::WriteParams {
            store_params: Some(StorageParams {
                storage_options_accessor: Some(Arc::new(
                    StorageOptionsAccessor::with_static_options(table_opts),
                )),
                ..Default::default()
            }),
            ..Default::default()
        });
        let created2 = db_no_vended.create_table(create_req2).await.unwrap();
        let created2_ds = created2.as_native().unwrap().dataset.get().await.unwrap();
        let created2_accessor = created2_ds.storage_options_accessor().unwrap();
        let created2_initial = created2_accessor.initial_storage_options().unwrap();
        assert_eq!(
            created2_initial.get("conn_only").map(String::as_str),
            Some("from_conn")
        );
        assert_eq!(
            created2_initial.get("conn_and_table").map(String::as_str),
            Some("from_table")
        );
        assert_eq!(
            created2_initial.get("shared_all").map(String::as_str),
            Some("from_table")
        );

        // Case 3: exist_ok reopen with a no-op callback preserves table-level options over connection defaults
        let mut exist_ok_req =
            DbCreateTableRequest::new("no_vended".to_string(), Box::new(create_test_data()));
        exist_ok_req.mode = CreateTableMode::ExistOk(Box::new(|req| req));
        exist_ok_req.write_options.lance_write_params = Some(lance::dataset::WriteParams {
            store_params: Some(StorageParams {
                storage_options_accessor: Some(Arc::new(
                    StorageOptionsAccessor::with_static_options(HashMap::from([
                        (
                            "conn_and_table".to_string(),
                            "from_exist_ok_table".to_string(),
                        ),
                        ("table_only".to_string(), "from_exist_ok_table".to_string()),
                    ])),
                )),
                ..Default::default()
            }),
            ..Default::default()
        });
        let reopened = db_no_vended.create_table(exist_ok_req).await.unwrap();
        let reopened_ds = reopened.as_native().unwrap().dataset.get().await.unwrap();
        let reopened_accessor = reopened_ds.storage_options_accessor().unwrap();
        let reopened_initial = reopened_accessor.initial_storage_options().unwrap();
        assert_eq!(
            reopened_initial.get("conn_only").map(String::as_str),
            Some("from_conn")
        );
        assert_eq!(
            reopened_initial.get("conn_and_table").map(String::as_str),
            Some("from_exist_ok_table")
        );
        assert_eq!(
            reopened_initial.get("table_only").map(String::as_str),
            Some("from_exist_ok_table")
        );
    }

    #[tokio::test]
    async fn test_namespace_open_table_provider_only_preserves_initial_fetch_with_connection_options()
     {
        use crate::table::NativeTableExt;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct LocationNamespace {
            location: String,
            storage_options: Option<HashMap<String, String>>,
        }

        #[async_trait]
        impl LanceNamespace for LocationNamespace {
            fn namespace_id(&self) -> String {
                self.location.clone()
            }

            async fn describe_table(
                &self,
                _: DescribeTableRequest,
            ) -> lance_core::Result<DescribeTableResponse> {
                Ok(DescribeTableResponse {
                    location: Some(self.location.clone()),
                    storage_options: self.storage_options.clone(),
                    ..Default::default()
                })
            }
        }

        #[derive(Debug)]
        struct CallerProvider {
            calls: Arc<AtomicUsize>,
            id: String,
        }

        #[async_trait]
        impl StorageOptionsProvider for CallerProvider {
            async fn fetch_storage_options(
                &self,
            ) -> lance_core::Result<Option<HashMap<String, String>>> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Ok(Some(HashMap::from([
                    ("provider_marker".into(), "fetched".into()),
                    ("shared_key".into(), "from_provider".into()),
                ])))
            }

            fn provider_id(&self) -> String {
                self.id.clone()
            }
        }

        let dir = tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        crate::connect(root)
            .execute()
            .await
            .unwrap()
            .create_table("t", create_test_data())
            .execute()
            .await
            .unwrap();
        let namespace = Arc::new(LocationNamespace {
            location: format!("{root}/t.lance"),
            storage_options: None,
        });

        for with_connection_options in [false, true] {
            let calls = Arc::new(AtomicUsize::new(0));
            let conn_options = if with_connection_options {
                HashMap::from([
                    ("block_size".into(), "12345".into()),
                    ("shared_key".into(), "from_conn".into()),
                ])
            } else {
                HashMap::new()
            };
            let db = LanceNamespaceDatabase::from_namespace_client(
                namespace.clone(),
                "gate".into(),
                HashMap::new(),
                conn_options,
                None,
                None,
                HashSet::new(),
            );
            let opened = db
                .open_table(OpenTableRequest {
                    name: "t".into(),
                    namespace_path: vec![],
                    index_cache_size: None,
                    lance_read_params: Some(ReadParams {
                        store_params: Some(StorageParams {
                            storage_options_accessor: Some(Arc::new(
                                StorageOptionsAccessor::with_provider(Arc::new(CallerProvider {
                                    calls: calls.clone(),
                                    id: format!("provider-only-open-{with_connection_options}"),
                                })),
                            )),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    location: None,
                    namespace_client: None,
                    managed_versioning: None,
                })
                .await
                .unwrap();
            let options = opened.latest_storage_options().await.unwrap().unwrap();
            assert_eq!(
                options.get("provider_marker").map(String::as_str),
                Some("fetched"),
                "connection options must not suppress provider-only fetching: with_connection_options={with_connection_options}"
            );
            assert_eq!(
                options.get("shared_key").map(String::as_str),
                Some("from_provider")
            );
            if with_connection_options {
                assert_eq!(options.get("block_size").map(String::as_str), Some("12345"));
                let ds = opened.as_native().unwrap().dataset.get().await.unwrap();
                let store = ds.storage(None).await.unwrap();
                assert_eq!(
                    store.block_size(),
                    12345,
                    "ObjectStore construction must observe layered connection defaults"
                );
                let refreshed = ds
                    .storage_options_accessor()
                    .unwrap()
                    .provider()
                    .unwrap()
                    .fetch_storage_options()
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    refreshed.get("block_size").map(String::as_str),
                    Some("12345")
                );
                assert_eq!(
                    refreshed.get("provider_marker").map(String::as_str),
                    Some("fetched")
                );
                assert_eq!(
                    refreshed.get("shared_key").map(String::as_str),
                    Some("from_provider")
                );
            }
            assert!(calls.load(Ordering::SeqCst) > 0);
        }

        // Also verify namespace-seeded open with a provider-only caller accessor:
        // precedence must be connection < provider < namespace and ObjectStore must
        // observe connection defaults.
        let seeded_namespace = Arc::new(LocationNamespace {
            location: format!("{root}/t.lance"),
            storage_options: Some(HashMap::from([
                ("shared_key".into(), "from_ns".into()),
                ("ns_only".into(), "vended".into()),
            ])),
        });
        let seeded_calls = Arc::new(AtomicUsize::new(0));
        let seeded_db = LanceNamespaceDatabase::from_namespace_client(
            seeded_namespace,
            "gate-seeded".into(),
            HashMap::new(),
            HashMap::from([
                ("block_size".into(), "12345".into()),
                ("conn_only".into(), "from_conn".into()),
                ("shared_key".into(), "from_conn".into()),
            ]),
            None,
            None,
            HashSet::new(),
        );
        let seeded_opened = seeded_db
            .open_table(OpenTableRequest {
                name: "t".into(),
                namespace_path: vec![],
                index_cache_size: None,
                lance_read_params: Some(ReadParams {
                    store_params: Some(StorageParams {
                        storage_options_accessor: Some(Arc::new(
                            StorageOptionsAccessor::with_provider(Arc::new(CallerProvider {
                                calls: seeded_calls.clone(),
                                id: "provider-only-open-seeded".into(),
                            })),
                        )),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                location: None,
                namespace_client: None,
                managed_versioning: None,
            })
            .await
            .unwrap();
        let seeded_ds = seeded_opened
            .as_native()
            .unwrap()
            .dataset
            .get()
            .await
            .unwrap();
        assert_eq!(seeded_ds.storage(None).await.unwrap().block_size(), 12345);
        let seeded_accessor = seeded_ds.storage_options_accessor().unwrap();
        let seeded_initial = seeded_accessor.initial_storage_options().unwrap();
        assert_eq!(
            seeded_initial.get("conn_only").map(String::as_str),
            Some("from_conn")
        );
        assert_eq!(
            seeded_initial.get("provider_marker").map(String::as_str),
            Some("fetched")
        );
        assert_eq!(
            seeded_initial.get("shared_key").map(String::as_str),
            Some("from_ns")
        );
        assert_eq!(
            seeded_initial.get("ns_only").map(String::as_str),
            Some("vended")
        );
        assert!(seeded_calls.load(Ordering::SeqCst) > 0);
    }

    #[tokio::test]
    async fn test_namespace_create_table_declare_conflict_checks_is_only_declared() {
        use std::sync::atomic::{AtomicBool, Ordering};

        // 1. Real DirectoryNamespace: Create conflict on an existing materialized
        //    table must return TableAlreadyExists without writing orphaned data files.
        let dir = tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        let props = HashMap::from([("root".to_string(), root.to_string())]);
        let db = crate::connect_namespace("dir", props)
            .execute()
            .await
            .unwrap();
        db.create_table("existing", create_test_data())
            .execute()
            .await
            .unwrap();

        let data_dir = dir.path().join("existing.lance").join("data");
        let files_before: Vec<_> = std::fs::read_dir(&data_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert!(!files_before.is_empty());

        let err = db
            .create_table("existing", create_test_data())
            .execute()
            .await
            .unwrap_err();
        assert!(matches!(err, Error::TableAlreadyExists { .. }));
        let files_after: Vec<_> = std::fs::read_dir(&data_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(
            files_before, files_after,
            "create_table declare conflict must not write orphaned data files"
        );

        // 2. Mock namespace returning is_only_declared=Some(true) alongside version+schema
        //    on declare conflict: Create must proceed and materialize the table.
        #[derive(Debug)]
        struct ConflictDescribeNamespace {
            location: String,
            is_only_declared: Option<bool>,
            include_version_and_schema: bool,
            saw_check_declared: Arc<AtomicBool>,
        }

        #[async_trait]
        impl LanceNamespace for ConflictDescribeNamespace {
            fn namespace_id(&self) -> String {
                self.location.clone()
            }

            async fn declare_table(
                &self,
                _: DeclareTableRequest,
            ) -> lance_core::Result<lance_namespace::models::DeclareTableResponse> {
                Err(lance_core::Error::namespace_source(Box::new(
                    lance_namespace::error::NamespaceError::TableAlreadyExists {
                        message: "already declared".to_string(),
                    },
                )))
            }

            async fn describe_table(
                &self,
                request: DescribeTableRequest,
            ) -> lance_core::Result<DescribeTableResponse> {
                if request.check_declared == Some(true) {
                    self.saw_check_declared.store(true, Ordering::SeqCst);
                }
                Ok(DescribeTableResponse {
                    location: Some(self.location.clone()),
                    is_only_declared: self.is_only_declared,
                    version: self.include_version_and_schema.then_some(0),
                    schema: self
                        .include_version_and_schema
                        .then(|| Box::new(lance_namespace::models::JsonArrowSchema::default())),
                    ..Default::default()
                })
            }
        }

        let dir2 = tempdir().unwrap();
        let stub_loc = format!("{}/stub.lance", dir2.path().to_str().unwrap());
        let saw_check_declared = Arc::new(AtomicBool::new(false));
        let stub_ns = Arc::new(ConflictDescribeNamespace {
            location: stub_loc,
            is_only_declared: Some(true),
            include_version_and_schema: true,
            saw_check_declared: saw_check_declared.clone(),
        });
        let stub_db = LanceNamespaceDatabase::from_namespace_client(
            stub_ns,
            "stub".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        );
        let created = stub_db
            .create_table(DbCreateTableRequest::new(
                "stub".into(),
                Box::new(create_test_data()),
            ))
            .await
            .unwrap();
        assert!(saw_check_declared.load(Ordering::SeqCst));
        assert_eq!(created.count_rows(None).await.unwrap(), 5);

        // 3. Mock namespace returning is_only_declared=Some(false) with version=None, schema=None:
        //    Create must return TableAlreadyExists instead of treating it as declared-only.
        let saw_check_declared2 = Arc::new(AtomicBool::new(false));
        let realized_ns = Arc::new(ConflictDescribeNamespace {
            location: format!("{}/existing.lance", root),
            is_only_declared: Some(false),
            include_version_and_schema: false,
            saw_check_declared: saw_check_declared2.clone(),
        });
        let realized_db = LanceNamespaceDatabase::from_namespace_client(
            realized_ns,
            "realized".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        );
        let err = realized_db
            .create_table(DbCreateTableRequest::new(
                "existing".into(),
                Box::new(create_test_data()),
            ))
            .await
            .unwrap_err();
        assert!(saw_check_declared2.load(Ordering::SeqCst));
        assert!(matches!(err, Error::TableAlreadyExists { .. }));
    }
}
