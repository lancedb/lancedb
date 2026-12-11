// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Namespace-based database implementation that delegates table management to lance-namespace

use lance_datafusion::utils::StreamingWriteSource;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use lance::io::commit::namespace_manifest::LanceNamespaceExternalManifestStore;
use lance_io::object_store::{
    LanceNamespaceStorageOptionsProvider, ObjectStoreParams, StorageOptionsAccessor,
    StorageOptionsProvider,
};
use lance_namespace::{
    LanceNamespace,
    error::{ErrorCode, NamespaceError},
    models::{
        CreateNamespaceRequest, CreateNamespaceResponse, DeclareTableRequest,
        DescribeNamespaceRequest, DescribeNamespaceResponse, DescribeTableRequest,
        DropNamespaceRequest, DropNamespaceResponse, DropTableRequest, ListNamespacesRequest,
        ListNamespacesResponse, ListTablesRequest, ListTablesResponse, RenameTableRequest,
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
use crate::database::listing::{NewTableConfig, take_request_creation_overrides};
use crate::database::read_freshness::{
    FreshnessBaselines, ReadFreshnessContextProvider, TableFreshness,
};
use crate::error::{Error, Result};
use crate::table::{NativeTable, map_namespace_lance_error};
use lance::dataset::WriteMode;

use super::{
    BaseTable, CloneTableRequest, CreateTableMode, CreateTableRequest as DbCreateTableRequest,
    Database, OpenTableRequest, TableNamesRequest,
};

/// Returns true if the given `lance::Error` (anywhere in its source chain) is a
/// `NamespaceError::TableAlreadyExists`.
fn is_table_already_exists_namespace_error(err: &lance::Error) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = current {
        if let Some(ns_err) = e.downcast_ref::<NamespaceError>() {
            return ns_err.code() == ErrorCode::TableAlreadyExists;
        }
        current = e.source();
    }
    false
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
        Self::connect_with_new_table_config(
            ns_impl,
            ns_properties,
            storage_options,
            read_consistency_interval,
            session,
            pushdown_operations,
            NewTableConfig::default(),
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

        ensure_blob_storage_version(data_schema.as_ref(), params);

        Ok(())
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

fn is_namespace_not_found(error: &lance::Error) -> bool {
    matches!(
        crate::table::find_namespace_error(error).map(NamespaceError::code),
        Some(ErrorCode::NamespaceNotFound)
    )
}

/// LanceDB has no missing-namespace error, so a missing namespace is reported as a runtime
/// error, never as a missing table.
fn namespace_lookup_error(error: lance::Error) -> Error {
    match error {
        lance::Error::Namespace { source, .. } => Error::Runtime {
            message: format!("Namespace error: {source}"),
        },
        other => other.into(),
    }
}

#[async_trait]
impl Database for LanceNamespaceDatabase {
    fn uri(&self) -> &str {
        &self.uri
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
        if request.limit == Some(0) {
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
            names.extend(response.tables);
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
        if let Some(ref start_after) = request.start_after {
            names.retain(|name| name > start_after);
        }
        if let Some(limit) = request.limit {
            names.truncate(limit as usize);
        }
        Ok(names)
    }

    async fn list_tables(&self, request: ListTablesRequest) -> Result<ListTablesResponse> {
        Ok(self.namespace.list_tables(request).await?)
    }

    async fn create_table(&self, request: DbCreateTableRequest) -> Result<Arc<dyn BaseTable>> {
        // Refuse a bad declaration before the namespace records a table.
        crate::table::computed_columns::ensure_declarations_are_planned(
            &request.data.arrow_schema(),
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
                // A table that was only declared has no data on storage yet, so
                // fall through and create it instead of trying to open it.
                let is_realized = describe_result
                    .as_ref()
                    .is_ok_and(|r| r.is_only_declared != Some(true));
                if is_realized {
                    let namespace_returned_options = describe_result
                        .ok()
                        .and_then(|r| r.storage_options)
                        .is_some();
                    let CreateTableMode::ExistOk(callback) =
                        std::mem::replace(&mut request.mode, CreateTableMode::Create)
                    else {
                        unreachable!();
                    };
                    let req = OpenTableRequest {
                        name: request.name.clone(),
                        namespace_path: request.namespace_path.clone(),
                        index_cache_size: None,
                        lance_read_params: None,
                        location: None,
                        namespace_client: None,
                        managed_versioning: None,
                    };
                    let mut req = (callback)(req);
                    // Separate path authorization from credential resolution:
                    // authorize explicit caller prefix grants (preserving their
                    // params intact) plus bare path grants for requested
                    // initial_bases without guessing manifest IDs from the new
                    // request order. Forward caller static base_<id>.* options
                    // so open_from_namespace binds both caller and fresh
                    // namespace base_<id>.* strictly by authoritative existing
                    // manifest base IDs.
                    let exist_ok_grants = if let Some(write_params) =
                        request.write_options.lance_write_params.as_ref()
                    {
                        let mut caller_scoped_opts: HashMap<String, String> = write_params
                            .store_params
                            .as_ref()
                            .and_then(ObjectStoreParams::storage_options)
                            .into_iter()
                            .flatten()
                            .filter(|(k, _)| {
                                lance_io::object_store::parse_base_scoped_key(k).is_some()
                            })
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect();
                        if !namespace_returned_options {
                            for (k, v) in &self.storage_options {
                                if lance_io::object_store::parse_base_scoped_key(k).is_some() {
                                    caller_scoped_opts.insert(k.clone(), v.clone());
                                }
                            }
                        }
                        if !caller_scoped_opts.is_empty() {
                            let store_options = req
                                .lance_read_params
                                .get_or_insert_with(Default::default)
                                .store_options
                                .get_or_insert_with(ObjectStoreParams::default);
                            let mut merged =
                                store_options.storage_options().cloned().unwrap_or_default();
                            for (k, v) in caller_scoped_opts {
                                merged.entry(k).or_insert(v);
                            }
                            let provider = store_options
                                .get_accessor()
                                .and_then(|a| a.provider().cloned());
                            store_options.storage_options_accessor =
                                Some(Arc::new(match provider {
                                    Some(provider) => {
                                        StorageOptionsAccessor::with_initial_and_provider(
                                            merged, provider,
                                        )
                                    }
                                    None => StorageOptionsAccessor::with_static_options(merged),
                                }));
                        }

                        let caller_grants =
                            write_params.base_store_params.clone().unwrap_or_default();
                        crate::database::authorize_initial_base_paths(
                            &caller_grants,
                            write_params.initial_bases.as_deref(),
                        )
                    } else {
                        HashMap::new()
                    };
                    let table = if exist_ok_grants.is_empty() {
                        self.open_table(req).await?
                    } else {
                        self.open_table_with_base_store_params(req, exist_ok_grants)
                            .await?
                    };
                    let table_schema = table.schema().await?;
                    let table_lance_schema = lance_core::datatypes::Schema::try_from(
                        table_schema.as_ref(),
                    )
                    .map_err(|e| Error::Schema {
                        message: e.to_string(),
                    })?;
                    let request_lance_schema = lance_core::datatypes::Schema::try_from(
                        request.data.arrow_schema().as_ref(),
                    )
                    .map_err(|e| Error::Schema {
                        message: e.to_string(),
                    })?;
                    let compare_options = lance_core::datatypes::SchemaCompareOptions {
                        compare_metadata: true,
                        ..Default::default()
                    };
                    if !table_lance_schema
                        .compare_with_options(&request_lance_schema, &compare_options)
                    {
                        return Err(Error::Schema {
                            message: "Provided schema does not match existing table schema"
                                .to_string(),
                        });
                    }
                    return Ok(table);
                }
            }
        }

        let mut table_id = request.namespace_path.clone();
        table_id.push(request.name.clone());

        let declare_request = DeclareTableRequest {
            id: Some(table_id.clone()),
            ..Default::default()
        };

        let (location, initial_storage_options, managed_versioning) = {
            if let Some(response) = existing_table {
                let loc = response.location.ok_or_else(|| Error::Runtime {
                    message: "Table location is missing from describe_table response".to_string(),
                })?;
                let opts = response
                    .storage_options
                    .or_else(|| Some(self.storage_options.clone()))
                    .filter(|o| !o.is_empty());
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
                            .or_else(|| Some(self.storage_options.clone()))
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
                        // surface TableAlreadyExists). Disambiguate by describing the table
                        // and checking whether it has both a version and a schema.
                        let response = self
                            .namespace
                            .describe_table(DescribeTableRequest {
                                id: Some(table_id.clone()),
                                ..Default::default()
                            })
                            .await
                            .map_err(|describe_err| {
                                map_namespace_lance_error(describe_err, &request.name)
                            })?;

                        if response.version.is_some() && response.schema.is_some() {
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
                            .or_else(|| Some(self.storage_options.clone()))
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

        // Set up storage options if provided. Namespace options take
        // precedence for overlapping keys, but must not discard caller-only
        // options supplied with the create request.
        let store_params = params
            .store_params
            .get_or_insert_with(ObjectStoreParams::default);
        let caller_storage_options = store_params.storage_options().cloned().unwrap_or_default();
        if let Some(storage_opts) = initial_storage_options {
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
                lance_io::object_store::ObjectStore::extract_path_from_uri(registry, &location)?;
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

        let native_table = NativeTable::create_from_namespace(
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
        .await?
        .with_freshness(self.table_freshness(&request.namespace_path, &request.name));

        Ok(Arc::new(native_table))
    }

    async fn open_table(&self, request: OpenTableRequest) -> Result<Arc<dyn BaseTable>> {
        self.open_table_with_base_store_params(request, HashMap::new())
            .await
    }

    async fn open_table_with_base_store_params(
        &self,
        request: OpenTableRequest,
        base_store_params: HashMap<String, ObjectStoreParams>,
    ) -> Result<Arc<dyn BaseTable>> {
        self.open_table_at_snapshot(request, base_store_params, None, None)
            .await
    }

    async fn open_table_at_snapshot(
        &self,
        request: OpenTableRequest,
        base_store_params: HashMap<String, ObjectStoreParams>,
        branch: Option<String>,
        version: Option<u64>,
    ) -> Result<Arc<dyn BaseTable>> {
        let native_table = NativeTable::open_from_namespace_at_snapshot_with_base_store_params(
            self.namespace.clone(),
            &request.name,
            request.namespace_path.clone(),
            None, // write_store_wrapper not used for namespace connections
            request.lance_read_params,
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

    async fn clone_table(&self, _request: CloneTableRequest) -> Result<Arc<dyn BaseTable>> {
        Err(Error::NotSupported {
            message: "clone_table is not supported for namespace connections".to_string(),
        })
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

        let new_namespace_id = if new_namespace_path.is_empty() {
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
        match self
            .namespace
            .drop_table(drop_request)
            .await
            .map_err(|e| map_namespace_lance_error(e, name))
        {
            // Lance's Embedded directory backend can report a missing parent namespace
            // as TableNotFound. Check the parent before allowing ignore_missing to suppress it.
            Err(error @ Error::TableNotFound { .. }) if !namespace_path.is_empty() => {
                match self
                    .namespace
                    .describe_namespace(DescribeNamespaceRequest {
                        id: Some(namespace_path.to_vec()),
                        ..Default::default()
                    })
                    .await
                {
                    Err(lookup) if is_namespace_not_found(&lookup) => {
                        Err(namespace_lookup_error(lookup))
                    }
                    // Only a lookup that finds no namespace explains the missing table. A backend
                    // that cannot describe namespaces, a denied lookup or a failed one does not.
                    _ => Err(error),
                }
            }
            result => result.map(|_| ()),
        }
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
            // Another caller may have dropped a listed table since the listing was read.
            self.drop_table_if_exists(&table, namespace_path).await?;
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
    use lance_io::object_store::StorageOptionsAccessor;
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
        use crate::database::listing::OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS;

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

        let store_params = ObjectStoreParams {
            storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
                HashMap::from([(
                    OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS.to_string(),
                    "true".to_string(),
                )]),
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
        assert!(
            native
                .dataset
                .get()
                .await
                .unwrap()
                .manifest
                .uses_stable_row_ids(),
            "the creation key must be honored as an override"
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
        use crate::database::listing::OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS;
        use lance_io::object_store::StorageOptionsProvider;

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
            store_params: Some(ObjectStoreParams {
                storage_options_accessor: Some(Arc::new(
                    StorageOptionsAccessor::with_initial_and_provider(
                        HashMap::from([
                            ("region".to_string(), "us-west-2".to_string()),
                            (
                                OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS.to_string(),
                                "true".to_string(),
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
        assert_eq!(options.get("region").map(String::as_str), Some("us-west-2"));
        assert!(
            store_params
                .storage_options_accessor
                .unwrap()
                .has_provider()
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

    /// Drops through another namespace but leaves `describe_namespace` unimplemented, as the
    /// trait allows.
    #[derive(Debug)]
    struct CannotDescribeNamespaces {
        inner: Arc<dyn LanceNamespace>,
    }

    #[async_trait]
    impl LanceNamespace for CannotDescribeNamespaces {
        fn namespace_id(&self) -> String {
            self.inner.namespace_id()
        }

        async fn drop_table(
            &self,
            request: DropTableRequest,
        ) -> lance_core::Result<lance_namespace::models::DropTableResponse> {
            self.inner.drop_table(request).await
        }
    }

    #[tokio::test]
    async fn test_drop_missing_table_without_namespace_lookup_is_table_not_found() {
        let tmp_dir = tempdir().unwrap();
        let properties = HashMap::from([(
            "root".to_string(),
            tmp_dir.path().to_str().unwrap().to_string(),
        )]);
        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .unwrap();
        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["ns".into()]),
            ..Default::default()
        })
        .await
        .unwrap();
        let db = LanceNamespaceDatabase::from_namespace_client(
            Arc::new(CannotDescribeNamespaces {
                inner: conn.database().namespace_client().await.unwrap(),
            }),
            "dir".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        );

        let error = db.drop_table("t", &["ns".into()]).await.unwrap_err();
        assert!(matches!(error, Error::TableNotFound { .. }), "{error:?}");
        db.drop_table_if_exists("t", &["ns".into()]).await.unwrap();
    }

    /// Drops through another namespace but denies every namespace lookup.
    #[derive(Debug)]
    struct DeniesNamespaceLookups {
        inner: Arc<dyn LanceNamespace>,
    }

    #[async_trait]
    impl LanceNamespace for DeniesNamespaceLookups {
        fn namespace_id(&self) -> String {
            self.inner.namespace_id()
        }

        async fn drop_table(
            &self,
            request: DropTableRequest,
        ) -> lance_core::Result<lance_namespace::models::DropTableResponse> {
            self.inner.drop_table(request).await
        }

        async fn describe_namespace(
            &self,
            _request: DescribeNamespaceRequest,
        ) -> lance_core::Result<DescribeNamespaceResponse> {
            Err(NamespaceError::PermissionDenied {
                message: "no describe grant".into(),
            }
            .into())
        }
    }

    #[tokio::test]
    async fn test_drop_missing_table_with_a_denied_namespace_lookup_is_table_not_found() {
        let tmp_dir = tempdir().unwrap();
        let properties = HashMap::from([(
            "root".to_string(),
            tmp_dir.path().to_str().unwrap().to_string(),
        )]);
        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .unwrap();
        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["ns".into()]),
            ..Default::default()
        })
        .await
        .unwrap();
        let db = LanceNamespaceDatabase::from_namespace_client(
            Arc::new(DeniesNamespaceLookups {
                inner: conn.database().namespace_client().await.unwrap(),
            }),
            "dir".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        );

        let error = db.drop_table("t", &["ns".into()]).await.unwrap_err();
        assert!(matches!(error, Error::TableNotFound { .. }), "{error:?}");
        db.drop_table_if_exists("t", &["ns".into()]).await.unwrap();
    }

    /// Lists one more table than the namespace holds, as if another caller had dropped it
    /// after the listing was read. Its name sorts before every real table, so the drop that
    /// finds it missing comes first.
    #[derive(Debug)]
    struct ListsAVanishedTable {
        inner: Arc<dyn LanceNamespace>,
    }

    #[async_trait]
    impl LanceNamespace for ListsAVanishedTable {
        fn namespace_id(&self) -> String {
            self.inner.namespace_id()
        }

        async fn list_tables(
            &self,
            request: ListTablesRequest,
        ) -> lance_core::Result<ListTablesResponse> {
            let mut response = self.inner.list_tables(request).await?;
            response.tables.push("0_vanished".into());
            Ok(response)
        }

        async fn drop_table(
            &self,
            request: DropTableRequest,
        ) -> lance_core::Result<lance_namespace::models::DropTableResponse> {
            self.inner.drop_table(request).await
        }
    }

    /// The manifest-backed directory namespace reports a table in a missing namespace as a
    /// missing table, so `ignore_missing` must not hide a mistyped namespace.
    #[tokio::test]
    async fn test_drop_table_in_a_missing_namespace_is_not_a_missing_table() {
        let tmp_dir = tempdir().unwrap();
        let properties = HashMap::from([(
            "root".to_string(),
            tmp_dir.path().to_str().unwrap().to_string(),
        )]);
        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .unwrap();
        conn.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["ns".into()]),
            ..Default::default()
        })
        .await
        .unwrap();

        for ignore_missing in [false, true] {
            let error = conn
                .drop_table("t", &["absent".into()])
                .ignore_missing(ignore_missing)
                .await
                .unwrap_err();
            assert!(!matches!(error, Error::TableNotFound { .. }), "{error:?}");
        }
        let error = conn.drop_table("t", &["ns".into()]).await.unwrap_err();
        assert!(matches!(error, Error::TableNotFound { .. }), "{error:?}");
        conn.drop_table("t", &["ns".into()])
            .ignore_missing(true)
            .await
            .unwrap();
    }

    /// A table dropped by another caller after the listing was read does not stop the
    /// tables after it from being dropped.
    #[tokio::test]
    async fn test_drop_all_tables_skips_a_table_dropped_since_listing() {
        let tmp_dir = tempdir().unwrap();
        let properties = HashMap::from([(
            "root".to_string(),
            tmp_dir.path().to_str().unwrap().to_string(),
        )]);
        let conn = connect_namespace("dir", properties)
            .execute()
            .await
            .unwrap();
        for name in ["a", "b"] {
            conn.create_table(name, create_test_data())
                .execute()
                .await
                .unwrap();
        }
        let db = LanceNamespaceDatabase::from_namespace_client(
            Arc::new(ListsAVanishedTable {
                inner: conn.database().namespace_client().await.unwrap(),
            }),
            "dir".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        );

        db.drop_all_tables(&[]).await.unwrap();

        assert!(conn.table_names().execute().await.unwrap().is_empty());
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
                    HashMap::from([(parent_table_uri.clone(), ObjectStoreParams::default())]),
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
        use lance_io::object_store::ObjectStoreRegistry;

        let registry = Arc::new(ObjectStoreRegistry::default());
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
                HashMap::from([(parent_table_uri, ObjectStoreParams::default())]),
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
    async fn namespace_exist_ok_reordered_initial_bases_binds_by_manifest_id_and_preserves_explicit_grant()
     {
        use lance_namespace::models::{
            DeclareTableRequest, DeclareTableResponse, DescribeTableRequest, DescribeTableResponse,
        };

        #[derive(Debug)]
        struct VendingBaseNamespace {
            inner: Arc<dyn LanceNamespace>,
            vended_options: HashMap<String, String>,
        }

        #[async_trait::async_trait]
        impl LanceNamespace for VendingBaseNamespace {
            fn namespace_id(&self) -> String {
                format!("vending:{}", self.inner.namespace_id())
            }

            async fn declare_table(
                &self,
                request: DeclareTableRequest,
            ) -> lance_core::Result<DeclareTableResponse> {
                let mut resp = self.inner.declare_table(request).await?;
                resp.storage_options = Some(self.vended_options.clone());
                Ok(resp)
            }

            async fn describe_table(
                &self,
                request: DescribeTableRequest,
            ) -> lance_core::Result<DescribeTableResponse> {
                let mut resp = self.inner.describe_table(request).await?;
                resp.storage_options = Some(self.vended_options.clone());
                Ok(resp)
            }
        }

        let ns_dir = tempfile::tempdir().unwrap();
        let base_a = tempfile::tempdir().unwrap();
        let base_b = tempfile::tempdir().unwrap();
        let uri_a = url::Url::from_directory_path(base_a.path())
            .unwrap()
            .to_string();
        let uri_b = url::Url::from_directory_path(base_b.path())
            .unwrap()
            .to_string();

        let inner_ns = Arc::new(
            lance_namespace_impls::DirectoryNamespaceBuilder::new(ns_dir.path().to_str().unwrap())
                .build()
                .await
                .unwrap(),
        );
        let ns: Arc<dyn LanceNamespace> = Arc::new(VendingBaseNamespace {
            inner: inner_ns,
            vended_options: HashMap::from([
                ("base_1.only_for_a".to_string(), "token-a".to_string()),
                ("base_1.shared".to_string(), "ns-a".to_string()),
                ("base_2.only_for_b".to_string(), "token-b".to_string()),
                ("base_2.shared".to_string(), "ns-b".to_string()),
            ]),
        });
        let db = LanceNamespaceDatabase::from_namespace_client(
            ns,
            "reordered-exist-ok".into(),
            HashMap::new(),
            HashMap::new(),
            None,
            None,
            HashSet::new(),
        );

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![10, 20]))]).unwrap();

        // First create registers auto-IDs: base_1 = uri_a, base_2 = uri_b.
        db.create_table(crate::database::CreateTableRequest {
            name: "items".into(),
            namespace_path: vec![],
            data: Box::new(batch.clone()),
            mode: crate::database::CreateTableMode::Create,
            write_options: crate::table::WriteOptions {
                lance_write_params: Some(lance::dataset::WriteParams {
                    initial_bases: Some(vec![
                        lance_table::format::BasePath {
                            id: 0,
                            name: Some("a".to_string()),
                            path: uri_a.clone(),
                            is_dataset_root: false,
                        },
                        lance_table::format::BasePath {
                            id: 0,
                            name: Some("b".to_string()),
                            path: uri_b.clone(),
                            is_dataset_root: false,
                        },
                    ]),
                    ..Default::default()
                }),
            },
            location: None,
            namespace_client: None,
        })
        .await
        .unwrap();

        // Retry with SWAPPED auto-ID order [uri_b, uri_a] AND an explicit
        // caller grant for uri_a with `shared = "caller-explicit"`.
        let retried = db
            .create_table(crate::database::CreateTableRequest {
                name: "items".into(),
                namespace_path: vec![],
                data: Box::new(batch),
                mode: crate::database::CreateTableMode::exist_ok(|req| req),
                write_options: crate::table::WriteOptions {
                    lance_write_params: Some(lance::dataset::WriteParams {
                        initial_bases: Some(vec![
                            lance_table::format::BasePath {
                                id: 0,
                                name: Some("b".to_string()),
                                path: uri_b.clone(),
                                is_dataset_root: false,
                            },
                            lance_table::format::BasePath {
                                id: 0,
                                name: Some("a".to_string()),
                                path: uri_a.clone(),
                                is_dataset_root: false,
                            },
                        ]),
                        base_store_params: Some(HashMap::from([(
                            uri_a.clone(),
                            ObjectStoreParams {
                                storage_options_accessor: Some(Arc::new(
                                    StorageOptionsAccessor::with_static_options(HashMap::from([(
                                        "shared".to_string(),
                                        "caller-explicit".to_string(),
                                    )])),
                                )),
                                ..Default::default()
                            },
                        )])),
                        ..Default::default()
                    }),
                },
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap();

        let opts = retried.base_storage_options().await.unwrap();
        let opts_a = opts.get(&uri_a).expect("uri_a should be bound");
        let opts_b = opts.get(&uri_b).expect("uri_b should be bound");

        // Authoritative manifest IDs must bind base_2.* to bare uri_b (never
        // cross-bound despite swapped request order), while the explicit caller
        // static grant on uri_a stays authoritative in its entirety (matching
        // Lance first-create semantics: no namespace keys overlaid onto it).
        assert_eq!(
            opts_a,
            &HashMap::from([("shared".to_string(), "caller-explicit".to_string())])
        );

        assert_eq!(
            opts_b.get("only_for_b").map(String::as_str),
            Some("token-b")
        );
        assert!(!opts_b.contains_key("only_for_a"));
        assert_eq!(opts_b.get("shared").map(String::as_str), Some("ns-b"));
        assert_eq!(retried.count_rows(None).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn namespace_explicit_provider_only_and_parent_prefix_grants_stay_authoritative() {
        use lance_io::object_store::StorageOptionsProvider;
        use lance_namespace::models::{
            DeclareTableRequest, DeclareTableResponse, DescribeTableRequest, DescribeTableResponse,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct SpyStoreProvider {
            inner: Arc<dyn lance_io::object_store::ObjectStoreProvider>,
            observed_options: Arc<std::sync::Mutex<Vec<HashMap<String, String>>>>,
        }

        #[async_trait::async_trait]
        impl lance_io::object_store::ObjectStoreProvider for SpyStoreProvider {
            async fn new_store(
                &self,
                base_path: url::Url,
                params: &ObjectStoreParams,
            ) -> lance::Result<lance_io::object_store::ObjectStore> {
                let resolved = if let Some(accessor) = params.get_accessor() {
                    accessor.get_storage_options().await?.0
                } else {
                    HashMap::new()
                };
                self.observed_options.lock().unwrap().push(resolved);
                self.inner.new_store(base_path, params).await
            }

            fn extract_path(&self, url: &url::Url) -> lance::Result<object_store::path::Path> {
                self.inner.extract_path(url)
            }

            fn calculate_object_store_prefix(
                &self,
                url: &url::Url,
                storage_options: Option<&HashMap<String, String>>,
            ) -> lance::Result<String> {
                self.inner
                    .calculate_object_store_prefix(url, storage_options)
            }
        }

        #[derive(Debug)]
        struct SpyProvider {
            calls: Arc<AtomicUsize>,
        }

        #[async_trait::async_trait]
        impl StorageOptionsProvider for SpyProvider {
            async fn fetch_storage_options(
                &self,
            ) -> lance_core::Result<Option<HashMap<String, String>>> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Ok(Some(HashMap::from([(
                    "provider_key".to_string(),
                    "from-spy-provider".to_string(),
                )])))
            }

            fn provider_id(&self) -> String {
                "spy-provider".to_string()
            }
        }

        #[derive(Debug)]
        struct ChildVendingNamespace {
            inner: Arc<dyn LanceNamespace>,
        }

        #[async_trait::async_trait]
        impl LanceNamespace for ChildVendingNamespace {
            fn namespace_id(&self) -> String {
                format!("child-vending:{}", self.inner.namespace_id())
            }

            async fn declare_table(
                &self,
                request: DeclareTableRequest,
            ) -> lance_core::Result<DeclareTableResponse> {
                let mut resp = self.inner.declare_table(request).await?;
                resp.storage_options = Some(HashMap::from([(
                    "base_1.vended_key".to_string(),
                    "from-namespace".to_string(),
                )]));
                Ok(resp)
            }

            async fn describe_table(
                &self,
                request: DescribeTableRequest,
            ) -> lance_core::Result<DescribeTableResponse> {
                let mut resp = self.inner.describe_table(request).await?;
                resp.storage_options = Some(HashMap::from([(
                    "base_1.vended_key".to_string(),
                    "from-namespace".to_string(),
                )]));
                Ok(resp)
            }
        }

        let observed_options = Arc::new(std::sync::Mutex::new(Vec::new()));
        let make_session = || {
            let registry = lance_io::object_store::ObjectStoreRegistry::default();
            let base_provider = registry
                .get_provider("shared-memory")
                .expect("shared-memory provider should be registered");
            registry.insert(
                "spy-base",
                Arc::new(SpyStoreProvider {
                    inner: base_provider,
                    observed_options: observed_options.clone(),
                }),
            );
            Arc::new(lance::session::Session::new(0, 0, Arc::new(registry)))
        };

        let ns_dir = tempfile::tempdir().unwrap();
        let inner_ns = Arc::new(
            lance_namespace_impls::DirectoryNamespaceBuilder::new(ns_dir.path().to_str().unwrap())
                .build()
                .await
                .unwrap(),
        );
        let ns: Arc<dyn LanceNamespace> = Arc::new(ChildVendingNamespace { inner: inner_ns });
        let parent_uri = format!("spy-base://parent-{}", uuid::Uuid::new_v4());
        let child_uri = format!("{parent_uri}/child");

        let make_db = || {
            LanceNamespaceDatabase::from_namespace_client(
                ns.clone(),
                "provider-and-parent-grant".into(),
                HashMap::new(),
                HashMap::new(),
                None,
                Some(make_session()),
                HashSet::new(),
            )
        };

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![41, 42]))]).unwrap();

        // Write actual data files into the external child base (base_id = 1)
        // so reading rows exercises the base object store end-to-end.
        make_db()
            .create_table(crate::database::CreateTableRequest {
                name: "items".into(),
                namespace_path: vec![],
                data: Box::new(batch.clone()),
                mode: crate::database::CreateTableMode::Create,
                write_options: crate::table::WriteOptions {
                    lance_write_params: Some(lance::dataset::WriteParams {
                        initial_bases: Some(vec![lance_table::format::BasePath {
                            id: 1,
                            name: Some("child".to_string()),
                            path: child_uri.clone(),
                            is_dataset_root: false,
                        }]),
                        target_bases: Some(vec![1]),
                        ..Default::default()
                    }),
                },
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap();

        let read_ids = |table: Arc<dyn BaseTable>| async move {
            let mut stream = table
                .query(
                    &crate::table::AnyQuery::Query(Default::default()),
                    Default::default(),
                )
                .await
                .unwrap();
            let mut ids = Vec::new();
            while let Some(batch) = stream.try_next().await.unwrap() {
                let col = batch
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                ids.extend(col.values().iter().copied());
            }
            ids.sort();
            ids
        };

        // (A) Provider-only explicit grant on ExistOk: namespace `base_1.vended_key`
        // must NOT be injected as non-expiring initial options that bypass SpyProvider.
        observed_options.lock().unwrap().clear();
        let provider_calls = Arc::new(AtomicUsize::new(0));
        let provider_grant = ObjectStoreParams {
            storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_provider(
                Arc::new(SpyProvider {
                    calls: provider_calls.clone(),
                }),
            ))),
            ..Default::default()
        };
        let via_provider = make_db()
            .create_table(crate::database::CreateTableRequest {
                name: "items".into(),
                namespace_path: vec![],
                data: Box::new(batch),
                mode: crate::database::CreateTableMode::exist_ok(|req| req),
                write_options: crate::table::WriteOptions {
                    lance_write_params: Some(lance::dataset::WriteParams {
                        initial_bases: Some(vec![lance_table::format::BasePath {
                            id: 1,
                            name: Some("child".to_string()),
                            path: child_uri.clone(),
                            is_dataset_root: false,
                        }]),
                        base_store_params: Some(HashMap::from([(
                            child_uri.clone(),
                            provider_grant,
                        )])),
                        ..Default::default()
                    }),
                },
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert_eq!(read_ids(via_provider).await, vec![41, 42]);
        assert!(
            provider_calls.load(Ordering::SeqCst) > 0,
            "provider-only explicit grant must invoke StorageOptionsProvider"
        );
        let provider_observed = observed_options.lock().unwrap().clone();
        assert!(!provider_observed.is_empty());
        assert!(
            provider_observed
                .iter()
                .all(|opts| opts.get("provider_key").map(String::as_str)
                    == Some("from-spy-provider")
                    && !opts.contains_key("vended_key")),
            "namespace static options must not override or bypass caller provider: {provider_observed:?}"
        );

        // (B) Explicit parent prefix static grant: must NOT synthesize a narrower
        // child binding for child_uri, and reads must observe only the parent grant.
        observed_options.lock().unwrap().clear();
        let via_parent = make_db()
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
                HashMap::from([(
                    parent_uri.clone(),
                    ObjectStoreParams {
                        storage_options_accessor: Some(Arc::new(
                            StorageOptionsAccessor::with_static_options(HashMap::from([(
                                "parent_key".to_string(),
                                "from-parent".to_string(),
                            )])),
                        )),
                        ..Default::default()
                    },
                )]),
            )
            .await
            .unwrap();
        let parent_opts = via_parent.base_storage_options().await.unwrap();
        assert_eq!(
            parent_opts,
            HashMap::from([(
                parent_uri,
                HashMap::from([("parent_key".to_string(), "from-parent".to_string())]),
            )]),
            "must not synthesize a narrower child binding under an explicit parent grant"
        );
        assert_eq!(read_ids(via_parent).await, vec![41, 42]);
        let parent_observed = observed_options.lock().unwrap().clone();
        assert!(!parent_observed.is_empty());
        assert!(
            parent_observed
                .iter()
                .all(
                    |opts| opts.get("parent_key").map(String::as_str) == Some("from-parent")
                        && !opts.contains_key("vended_key")
                ),
            "child base read must use parent grant without namespace overlay: {parent_observed:?}"
        );
    }

    type ObservedStoreOptions = Arc<std::sync::Mutex<Vec<(String, HashMap<String, String>)>>>;

    #[tokio::test]
    async fn namespace_open_refreshes_expired_base_scoped_credentials_without_primary_fallback() {
        use arrow_array::{Int32Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema};
        use futures::TryStreamExt;
        use lance_namespace::models::{
            DeclareTableRequest, DeclareTableResponse, DescribeTableRequest, DescribeTableResponse,
        };
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct SpyStoreProvider {
            inner: Arc<dyn lance_io::object_store::ObjectStoreProvider>,
            observed: ObservedStoreOptions,
        }

        #[async_trait::async_trait]
        impl lance_io::object_store::ObjectStoreProvider for SpyStoreProvider {
            async fn new_store(
                &self,
                base_path: url::Url,
                params: &ObjectStoreParams,
            ) -> lance::Result<lance_io::object_store::ObjectStore> {
                let resolved = if let Some(accessor) = params.get_accessor() {
                    accessor.get_storage_options().await?.0
                } else {
                    HashMap::new()
                };
                self.observed
                    .lock()
                    .unwrap()
                    .push((base_path.to_string(), resolved));
                self.inner.new_store(base_path, params).await
            }

            fn extract_path(&self, url: &url::Url) -> lance::Result<object_store::path::Path> {
                self.inner.extract_path(url)
            }

            fn calculate_object_store_prefix(
                &self,
                url: &url::Url,
                storage_options: Option<&HashMap<String, String>>,
            ) -> lance::Result<String> {
                self.inner
                    .calculate_object_store_prefix(url, storage_options)
            }
        }

        #[derive(Debug)]
        struct ExpiringBaseVendingNamespace {
            inner: Arc<dyn LanceNamespace>,
            base1_token: Mutex<String>,
            base1_expiry: Mutex<String>,
            base2_expiry: String,
            describe_calls: AtomicUsize,
        }

        impl ExpiringBaseVendingNamespace {
            fn current_options(&self) -> HashMap<String, String> {
                HashMap::from([
                    ("primary_marker".to_string(), "primary-only".to_string()),
                    ("expires_at_millis".to_string(), self.base2_expiry.clone()),
                    (
                        "base_1.session_marker".to_string(),
                        self.base1_token.lock().unwrap().clone(),
                    ),
                    (
                        "base_1.expires_at_millis".to_string(),
                        self.base1_expiry.lock().unwrap().clone(),
                    ),
                    ("base_2.session_marker".to_string(), "valid-b2".to_string()),
                    (
                        "base_2.expires_at_millis".to_string(),
                        self.base2_expiry.clone(),
                    ),
                ])
            }
        }

        #[async_trait::async_trait]
        impl LanceNamespace for ExpiringBaseVendingNamespace {
            fn namespace_id(&self) -> String {
                format!("expiring-base-vending:{}", self.inner.namespace_id())
            }

            async fn declare_table(
                &self,
                request: DeclareTableRequest,
            ) -> lance_core::Result<DeclareTableResponse> {
                let mut resp = self.inner.declare_table(request).await?;
                resp.storage_options = Some(self.current_options());
                Ok(resp)
            }

            async fn describe_table(
                &self,
                request: DescribeTableRequest,
            ) -> lance_core::Result<DescribeTableResponse> {
                self.describe_calls.fetch_add(1, Ordering::SeqCst);
                let mut resp = self.inner.describe_table(request).await?;
                resp.storage_options = Some(self.current_options());
                Ok(resp)
            }
        }

        let future_expiry = (std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            + 3_600_000)
            .to_string();

        let observed = Arc::new(Mutex::new(Vec::new()));
        let make_session = || {
            let registry = lance_io::object_store::ObjectStoreRegistry::default();
            let base_provider = registry
                .get_provider("shared-memory")
                .expect("shared-memory provider should be registered");
            registry.insert(
                "spy-refresh",
                Arc::new(SpyStoreProvider {
                    inner: base_provider,
                    observed: observed.clone(),
                }),
            );
            Arc::new(lance::session::Session::new(0, 0, Arc::new(registry)))
        };

        let ns_dir = tempfile::tempdir().unwrap();
        let inner_ns = Arc::new(
            lance_namespace_impls::DirectoryNamespaceBuilder::new(ns_dir.path().to_str().unwrap())
                .build()
                .await
                .unwrap(),
        );
        let ns = Arc::new(ExpiringBaseVendingNamespace {
            inner: inner_ns,
            base1_token: Mutex::new("expired-b1".to_string()),
            base1_expiry: Mutex::new("1".to_string()),
            base2_expiry: future_expiry.clone(),
            describe_calls: AtomicUsize::new(0),
        });
        let ns_client: Arc<dyn LanceNamespace> = ns.clone();

        let run_id = uuid::Uuid::new_v4();
        let base1_uri = format!("spy-refresh://bucket-a-{run_id}/media");
        let base2_uri = format!("spy-refresh://bucket-b-{run_id}/archive");

        let make_db = || {
            LanceNamespaceDatabase::from_namespace_client(
                ns_client.clone(),
                "expiring-base-refresh".into(),
                HashMap::new(),
                HashMap::new(),
                None,
                Some(make_session()),
                HashSet::new(),
            )
        };

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch1 = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![10, 11]))],
        )
        .unwrap();
        let batch2 =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![20, 21]))]).unwrap();

        let created = make_db()
            .create_table(crate::database::CreateTableRequest {
                name: "items".into(),
                namespace_path: vec![],
                data: Box::new(batch1),
                mode: crate::database::CreateTableMode::Create,
                write_options: crate::table::WriteOptions {
                    lance_write_params: Some(lance::dataset::WriteParams {
                        initial_bases: Some(vec![
                            lance_table::format::BasePath {
                                id: 1,
                                name: Some("media".to_string()),
                                path: base1_uri.clone(),
                                is_dataset_root: false,
                            },
                            lance_table::format::BasePath {
                                id: 2,
                                name: Some("archive".to_string()),
                                path: base2_uri.clone(),
                                is_dataset_root: false,
                            },
                        ]),
                        target_bases: Some(vec![1]),
                        ..Default::default()
                    }),
                },
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap();
        crate::table::AddDataBuilder::new(created.clone(), Box::new(batch2), None)
            .write_options(crate::table::WriteOptions {
                lance_write_params: Some(lance::dataset::WriteParams {
                    mode: lance::dataset::WriteMode::Append,
                    target_bases: Some(vec![2]),
                    session: Some(make_session()),
                    ..Default::default()
                }),
            })
            .execute()
            .await
            .unwrap();

        // Open with bare exact-path grants while base_1 is initially expired.
        observed.lock().unwrap().clear();
        let opened = make_db()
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
                HashMap::from([
                    (base1_uri.clone(), ObjectStoreParams::default()),
                    (base2_uri.clone(), ObjectStoreParams::default()),
                ]),
            )
            .await
            .unwrap();

        // Rotate base_1 to fresh credentials before the first read.
        let calls_before_read = ns.describe_calls.load(Ordering::SeqCst);
        *ns.base1_token.lock().unwrap() = "fresh-b1".to_string();
        *ns.base1_expiry.lock().unwrap() = future_expiry;
        observed.lock().unwrap().clear();

        let mut stream = opened
            .query(
                &crate::table::AnyQuery::Query(Default::default()),
                Default::default(),
            )
            .await
            .unwrap();
        let mut ids = Vec::new();
        while let Some(batch) = stream.try_next().await.unwrap() {
            let col = batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            ids.extend(col.values().iter().copied());
        }
        ids.sort();
        assert_eq!(ids, vec![10, 11, 20, 21]);
        assert!(
            ns.describe_calls.load(Ordering::SeqCst) > calls_before_read,
            "expired base_1 credentials must trigger namespace describe_table refresh"
        );

        let recorded = observed.lock().unwrap().clone();
        let b1_seen: Vec<_> = recorded
            .iter()
            .filter(|(uri, _)| uri.starts_with(&base1_uri))
            .collect();
        let b2_seen: Vec<_> = recorded
            .iter()
            .filter(|(uri, _)| uri.starts_with(&base2_uri))
            .collect();
        assert!(
            !b1_seen.is_empty(),
            "expected base_1 store opens: {recorded:?}"
        );
        assert!(
            !b2_seen.is_empty(),
            "expected base_2 store opens: {recorded:?}"
        );
        assert!(
            b1_seen.iter().all(|(_, opts)| {
                opts.get("session_marker").map(String::as_str) == Some("fresh-b1")
                    && !opts.contains_key("primary_marker")
            }),
            "base_1 must refresh to fresh-b1 without leaking primary keys: {b1_seen:?}"
        );
        assert!(
            b2_seen.iter().all(|(_, opts)| {
                opts.get("session_marker").map(String::as_str) == Some("valid-b2")
                    && !opts.contains_key("primary_marker")
            }),
            "base_2 must remain isolated to valid-b2 without leaking primary keys: {b2_seen:?}"
        );
    }

    #[tokio::test]
    async fn namespace_open_trailing_slash_grant_canonicalizes_key_without_primary_fallback() {
        use arrow_array::{Int32Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema};
        use futures::TryStreamExt;
        use lance_io::object_store::StorageOptionsProvider;
        use lance_namespace::models::{
            DeclareTableRequest, DeclareTableResponse, DescribeTableRequest, DescribeTableResponse,
        };
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct SpyStoreProvider {
            inner: Arc<dyn lance_io::object_store::ObjectStoreProvider>,
            observed: ObservedStoreOptions,
        }

        #[async_trait::async_trait]
        impl lance_io::object_store::ObjectStoreProvider for SpyStoreProvider {
            async fn new_store(
                &self,
                base_path: url::Url,
                params: &ObjectStoreParams,
            ) -> lance::Result<lance_io::object_store::ObjectStore> {
                let resolved = if let Some(accessor) = params.get_accessor() {
                    accessor.get_storage_options().await?.0
                } else {
                    HashMap::new()
                };
                self.observed
                    .lock()
                    .unwrap()
                    .push((base_path.to_string(), resolved));
                self.inner.new_store(base_path, params).await
            }

            fn extract_path(&self, url: &url::Url) -> lance::Result<object_store::path::Path> {
                self.inner.extract_path(url)
            }

            fn calculate_object_store_prefix(
                &self,
                url: &url::Url,
                storage_options: Option<&HashMap<String, String>>,
            ) -> lance::Result<String> {
                self.inner
                    .calculate_object_store_prefix(url, storage_options)
            }
        }

        #[derive(Debug)]
        struct ExplicitSpyProvider {
            calls: Arc<AtomicUsize>,
        }

        #[async_trait::async_trait]
        impl StorageOptionsProvider for ExplicitSpyProvider {
            async fn fetch_storage_options(
                &self,
            ) -> lance_core::Result<Option<HashMap<String, String>>> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Ok(Some(HashMap::from([(
                    "provider_key".to_string(),
                    "from-explicit-spy".to_string(),
                )])))
            }

            fn provider_id(&self) -> String {
                "trailing-slash-explicit-spy".to_string()
            }
        }

        #[derive(Debug)]
        struct SlashVendingNamespace {
            inner: Arc<dyn LanceNamespace>,
            base1_token: Mutex<String>,
            base1_expiry: Mutex<String>,
            primary_expiry: String,
            describe_calls: AtomicUsize,
        }

        impl SlashVendingNamespace {
            fn current_options(&self) -> HashMap<String, String> {
                HashMap::from([
                    ("primary_marker".to_string(), "primary-only".to_string()),
                    ("expires_at_millis".to_string(), self.primary_expiry.clone()),
                    (
                        "base_1.session_marker".to_string(),
                        self.base1_token.lock().unwrap().clone(),
                    ),
                    (
                        "base_1.expires_at_millis".to_string(),
                        self.base1_expiry.lock().unwrap().clone(),
                    ),
                ])
            }
        }

        #[async_trait::async_trait]
        impl LanceNamespace for SlashVendingNamespace {
            fn namespace_id(&self) -> String {
                format!("slash-vending:{}", self.inner.namespace_id())
            }

            async fn declare_table(
                &self,
                request: DeclareTableRequest,
            ) -> lance_core::Result<DeclareTableResponse> {
                let mut resp = self.inner.declare_table(request).await?;
                resp.storage_options = Some(self.current_options());
                Ok(resp)
            }

            async fn describe_table(
                &self,
                request: DescribeTableRequest,
            ) -> lance_core::Result<DescribeTableResponse> {
                self.describe_calls.fetch_add(1, Ordering::SeqCst);
                let mut resp = self.inner.describe_table(request).await?;
                resp.storage_options = Some(self.current_options());
                Ok(resp)
            }
        }

        let future_expiry = (std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            + 3_600_000)
            .to_string();

        let observed = Arc::new(Mutex::new(Vec::new()));
        let make_session = || {
            let registry = lance_io::object_store::ObjectStoreRegistry::default();
            let base_provider = registry
                .get_provider("shared-memory")
                .expect("shared-memory provider should be registered");
            registry.insert(
                "spy-slash",
                Arc::new(SpyStoreProvider {
                    inner: base_provider,
                    observed: observed.clone(),
                }),
            );
            Arc::new(lance::session::Session::new(0, 0, Arc::new(registry)))
        };

        let ns_dir = tempfile::tempdir().unwrap();
        let inner_ns = Arc::new(
            lance_namespace_impls::DirectoryNamespaceBuilder::new(ns_dir.path().to_str().unwrap())
                .build()
                .await
                .unwrap(),
        );
        let ns = Arc::new(SlashVendingNamespace {
            inner: inner_ns,
            base1_token: Mutex::new("expired-b1".to_string()),
            base1_expiry: Mutex::new("1".to_string()),
            primary_expiry: future_expiry.clone(),
            describe_calls: AtomicUsize::new(0),
        });
        let ns_client: Arc<dyn LanceNamespace> = ns.clone();

        let run_id = uuid::Uuid::new_v4();
        let parent_uri = format!("spy-slash://bucket-a-{run_id}");
        let base1_without_slash = format!("{parent_uri}/media");
        let base1_with_slash = format!("{base1_without_slash}/");

        let make_db = || {
            LanceNamespaceDatabase::from_namespace_client(
                ns_client.clone(),
                "trailing-slash-isolation".into(),
                HashMap::new(),
                HashMap::new(),
                None,
                Some(make_session()),
                HashSet::new(),
            )
        };

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![7, 8]))]).unwrap();

        // Register base_1 WITH a trailing slash in the manifest.
        make_db()
            .create_table(crate::database::CreateTableRequest {
                name: "items".into(),
                namespace_path: vec![],
                data: Box::new(batch),
                mode: crate::database::CreateTableMode::Create,
                write_options: crate::table::WriteOptions {
                    lance_write_params: Some(lance::dataset::WriteParams {
                        initial_bases: Some(vec![lance_table::format::BasePath {
                            id: 1,
                            name: Some("media".to_string()),
                            path: base1_with_slash.clone(),
                            is_dataset_root: false,
                        }]),
                        target_bases: Some(vec![1]),
                        ..Default::default()
                    }),
                },
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap();

        let read_ids = |table: Arc<dyn BaseTable>| async move {
            let mut stream = table
                .query(
                    &crate::table::AnyQuery::Query(Default::default()),
                    Default::default(),
                )
                .await
                .unwrap();
            let mut ids = Vec::new();
            while let Some(batch) = stream.try_next().await.unwrap() {
                let col = batch
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                ids.extend(col.values().iter().copied());
            }
            ids.sort();
            ids
        };

        // (A) Bare exact grant WITHOUT trailing slash vs manifest WITH trailing slash:
        // key must be canonicalized to `base1_with_slash` (so Lance `store_params_for_base`
        // exact string lookup hits without primary fallback, and `matching_base_params`
        // sees no duplicate prefix), and expired base_1 credentials must refresh cleanly.
        observed.lock().unwrap().clear();
        let opened_bare = make_db()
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
                HashMap::from([(base1_without_slash.clone(), ObjectStoreParams::default())]),
            )
            .await
            .unwrap();
        let bare_opts = opened_bare.base_storage_options().await.unwrap();
        assert!(
            bare_opts.contains_key(&base1_with_slash)
                && !bare_opts.contains_key(&base1_without_slash),
            "bare exact grant key must canonicalize to manifest base.path: {bare_opts:?}"
        );
        assert!(
            !bare_opts[&base1_with_slash].contains_key("primary_marker"),
            "primary options must not enter canonicalized base binding: {bare_opts:?}"
        );
        let calls_before = ns.describe_calls.load(Ordering::SeqCst);
        *ns.base1_token.lock().unwrap() = "fresh-b1".to_string();
        *ns.base1_expiry.lock().unwrap() = future_expiry.clone();
        observed.lock().unwrap().clear();
        assert_eq!(read_ids(opened_bare.clone()).await, vec![7, 8]);
        assert!(ns.describe_calls.load(Ordering::SeqCst) > calls_before);
        let bare_seen = observed.lock().unwrap().clone();
        assert!(!bare_seen.is_empty());
        assert!(
            bare_seen.iter().all(|(_, opts)| {
                opts.get("session_marker").map(String::as_str) == Some("fresh-b1")
                    && !opts.contains_key("primary_marker")
            }),
            "canonicalized bare base must refresh to fresh-b1 without primary keys: {bare_seen:?}"
        );

        // (B) Explicit caller provider grant WITHOUT trailing slash:
        // key canonicalizes to manifest `base1_with_slash` while keeping the caller's
        // provider authoritative (no namespace overlay, no primary fallback).
        observed.lock().unwrap().clear();
        let provider_calls = Arc::new(AtomicUsize::new(0));
        let opened_provider = make_db()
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
                HashMap::from([(
                    base1_without_slash.clone(),
                    ObjectStoreParams {
                        storage_options_accessor: Some(Arc::new(
                            StorageOptionsAccessor::with_provider(Arc::new(ExplicitSpyProvider {
                                calls: provider_calls.clone(),
                            })),
                        )),
                        ..Default::default()
                    },
                )]),
            )
            .await
            .unwrap();
        let provider_opts = opened_provider.base_storage_options().await.unwrap();
        assert!(
            provider_opts.contains_key(&base1_with_slash)
                && !provider_opts.contains_key(&base1_without_slash),
            "explicit provider grant key must canonicalize without losing authority: {provider_opts:?}"
        );
        assert_eq!(read_ids(opened_provider).await, vec![7, 8]);
        assert!(provider_calls.load(Ordering::SeqCst) > 0);
        let provider_seen = observed.lock().unwrap().clone();
        assert!(!provider_seen.is_empty());
        assert!(
            provider_seen.iter().all(|(_, opts)| {
                opts.get("provider_key").map(String::as_str) == Some("from-explicit-spy")
                    && !opts.contains_key("session_marker")
                    && !opts.contains_key("primary_marker")
            }),
            "explicit provider grant must stay authoritative: {provider_seen:?}"
        );

        // (C) Explicit parent prefix grant remains untouched (no child key synthesized).
        observed.lock().unwrap().clear();
        let opened_parent = make_db()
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
                HashMap::from([(
                    parent_uri.clone(),
                    ObjectStoreParams {
                        storage_options_accessor: Some(Arc::new(
                            StorageOptionsAccessor::with_static_options(HashMap::from([(
                                "parent_key".to_string(),
                                "from-parent".to_string(),
                            )])),
                        )),
                        ..Default::default()
                    },
                )]),
            )
            .await
            .unwrap();
        let parent_opts = opened_parent.base_storage_options().await.unwrap();
        assert_eq!(
            parent_opts,
            HashMap::from([(
                parent_uri,
                HashMap::from([("parent_key".to_string(), "from-parent".to_string())]),
            )]),
            "parent prefix grant must not synthesize a child binding: {parent_opts:?}"
        );
        assert_eq!(read_ids(opened_parent).await, vec![7, 8]);
        let parent_seen = observed.lock().unwrap().clone();
        assert!(!parent_seen.is_empty());
        assert!(
            parent_seen.iter().all(|(_, opts)| {
                opts.get("parent_key").map(String::as_str) == Some("from-parent")
                    && !opts.contains_key("session_marker")
                    && !opts.contains_key("primary_marker")
            }),
            "parent prefix grant must stay authoritative without primary or namespace keys: {parent_seen:?}"
        );

        // (D) Two equivalent spellings with distinct caller options/provider:
        // the exact string key matching manifest `base.path` (`base1_with_slash`)
        // must always win deterministically over `base1_without_slash`.
        for _ in 0..8 {
            observed.lock().unwrap().clear();
            let exact_provider_calls = Arc::new(AtomicUsize::new(0));
            let opened_both = make_db()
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
                    HashMap::from([
                        (
                            base1_with_slash.clone(),
                            ObjectStoreParams {
                                storage_options_accessor: Some(Arc::new(
                                    StorageOptionsAccessor::with_provider(Arc::new(
                                        ExplicitSpyProvider {
                                            calls: exact_provider_calls.clone(),
                                        },
                                    )),
                                )),
                                ..Default::default()
                            },
                        ),
                        (
                            base1_without_slash.clone(),
                            ObjectStoreParams {
                                storage_options_accessor: Some(Arc::new(
                                    StorageOptionsAccessor::with_static_options(HashMap::from([(
                                        "slashless_key".to_string(),
                                        "wrong-spelling".to_string(),
                                    )])),
                                )),
                                ..Default::default()
                            },
                        ),
                    ]),
                )
                .await
                .unwrap();
            assert_eq!(read_ids(opened_both).await, vec![7, 8]);
            assert!(exact_provider_calls.load(Ordering::SeqCst) > 0);
            let both_seen = observed.lock().unwrap().clone();
            assert!(!both_seen.is_empty());
            assert!(
                both_seen.iter().all(|(_, opts)| {
                    opts.get("provider_key").map(String::as_str) == Some("from-explicit-spy")
                        && !opts.contains_key("slashless_key")
                        && !opts.contains_key("session_marker")
                        && !opts.contains_key("primary_marker")
                }),
                "exact manifest spelling must beat slashless equivalent deterministically: {both_seen:?}"
            );
        }

        // (E) Normalized-key reload on a latest open (`version = None`) must pin
        // the exact snapshot version resolved by the first load even when a
        // concurrent same-branch write advances head from v1 to v2 before reload.
        #[derive(Debug)]
        struct AdvanceOnFirstLatestResolve {
            inner: Arc<dyn lance_table::io::commit::CommitHandler>,
            latest_calls: Arc<AtomicUsize>,
            writer_table: Arc<dyn BaseTable>,
            advance_batch: RecordBatch,
            advance_session: Arc<lance::session::Session>,
        }

        #[async_trait::async_trait]
        impl lance_table::io::commit::CommitHandler for AdvanceOnFirstLatestResolve {
            async fn resolve_latest_location(
                &self,
                base_path: &object_store::path::Path,
                object_store: &lance_io::object_store::ObjectStore,
            ) -> lance_core::Result<lance_table::io::commit::ManifestLocation> {
                let location = self
                    .inner
                    .resolve_latest_location(base_path, object_store)
                    .await?;
                if self.latest_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    crate::table::AddDataBuilder::new(
                        self.writer_table.clone(),
                        Box::new(self.advance_batch.clone()),
                        None,
                    )
                    .write_options(crate::table::WriteOptions {
                        lance_write_params: Some(lance::dataset::WriteParams {
                            mode: lance::dataset::WriteMode::Append,
                            target_bases: Some(vec![1]),
                            session: Some(self.advance_session.clone()),
                            ..Default::default()
                        }),
                    })
                    .execute()
                    .await
                    .expect("concurrent v2 append must succeed");
                }
                Ok(location)
            }

            async fn resolve_version_location(
                &self,
                base_path: &object_store::path::Path,
                version: u64,
                object_store: &dyn object_store::ObjectStore,
            ) -> lance_core::Result<lance_table::io::commit::ManifestLocation> {
                self.inner
                    .resolve_version_location(base_path, version, object_store)
                    .await
            }

            async fn commit(
                &self,
                manifest: &mut lance_table::format::Manifest,
                indices: Option<Vec<lance_table::format::IndexMetadata>>,
                base_path: &object_store::path::Path,
                object_store: &lance_io::object_store::ObjectStore,
                manifest_writer: lance_table::io::commit::ManifestWriter,
                naming_scheme: lance_table::io::commit::ManifestNamingScheme,
                transaction: Option<lance_table::format::Transaction>,
            ) -> std::result::Result<
                lance_table::io::commit::ManifestLocation,
                lance_table::io::commit::CommitError,
            > {
                self.inner
                    .commit(
                        manifest,
                        indices,
                        base_path,
                        object_store,
                        manifest_writer,
                        naming_scheme,
                        transaction,
                    )
                    .await
            }
        }

        let latest_calls = Arc::new(AtomicUsize::new(0));
        let advance_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let advance_batch =
            RecordBatch::try_new(advance_schema, vec![Arc::new(Int32Array::from(vec![99]))])
                .unwrap();
        let commit_handler: Arc<dyn lance_table::io::commit::CommitHandler> =
            Arc::new(AdvanceOnFirstLatestResolve {
                inner: Arc::new(lance_table::io::commit::RenameCommitHandler),
                latest_calls: latest_calls.clone(),
                writer_table: opened_bare.clone(),
                advance_batch,
                advance_session: make_session(),
            });
        let opened_pinned_reload = make_db()
            .open_table_with_base_store_params(
                OpenTableRequest {
                    name: "items".into(),
                    namespace_path: vec![],
                    index_cache_size: None,
                    lance_read_params: Some(lance::dataset::ReadParams {
                        commit_handler: Some(commit_handler),
                        ..Default::default()
                    }),
                    location: None,
                    namespace_client: None,
                    managed_versioning: None,
                },
                HashMap::from([(base1_without_slash.clone(), ObjectStoreParams::default())]),
            )
            .await
            .unwrap();
        assert_eq!(
            latest_calls.load(Ordering::SeqCst),
            1,
            "normalized-key reload must load the exact first-resolved version without re-resolving latest"
        );
        assert_eq!(opened_pinned_reload.version().await.unwrap(), 1);
        assert_eq!(read_ids(opened_pinned_reload.clone()).await, vec![7, 8]);
        let pinned_reload_opts = opened_pinned_reload.base_storage_options().await.unwrap();
        assert!(
            pinned_reload_opts.contains_key(&base1_with_slash)
                && !pinned_reload_opts.contains_key(&base1_without_slash),
            "reloaded snapshot must carry canonicalized base key: {pinned_reload_opts:?}"
        );
        // Handle was opened in latest mode (version = None), so checkout_latest
        // advances cleanly to v2 committed concurrently.
        opened_pinned_reload.checkout_latest().await.unwrap();
        assert_eq!(opened_pinned_reload.version().await.unwrap(), 2);
        assert_eq!(read_ids(opened_pinned_reload).await, vec![7, 8, 99]);
    }
}
