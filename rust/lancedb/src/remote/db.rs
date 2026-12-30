// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use crate::storage_integration::{CreateStorageIntegrationRequest, StorageIntegrationInfo};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use http::StatusCode;
use lance_io::storage::{StorageOptions, StorageParams};
use lance_namespace_impls::{DynamicContextProvider, OperationInfo};
use reqwest::Response;
use reqwest::header::CONTENT_TYPE;

use lance_namespace::models::{
    CreateNamespaceRequest, CreateNamespaceResponse, DescribeNamespaceRequest,
    DescribeNamespaceResponse, DropNamespaceRequest, DropNamespaceResponse, ListNamespacesRequest,
    ListNamespacesResponse, ListTablesRequest, ListTablesResponse,
};

use crate::Error;
use crate::database::{
    CloneTableRequest, CreateTableMode, CreateTableRequest, Database, DatabaseOptions,
    ExecuteQueryRequest, JobInfo, JobListFilter, OpenTableRequest, ReadConsistency,
    TableNamesRequest, align_blobs_with_existing, matches_existing_schema,
};
use crate::error::Result;
use crate::function::{
    FunctionRegistrationOptions, FunctionRegistrationRequest, FunctionResultStability,
    FunctionVersion, GpuClass,
};
use crate::graph::{PropertyGraphDefinition, PropertyGraphDescription};
use crate::job::Job;
use crate::listing::{ListingOptions, ListingPage};
use crate::materialized_view::CreateMaterializedViewRequest;
use crate::remote::job::{PauseJobResponse, RemoteJob, ResumeJobResponse, job_state_to_client};
use crate::remote::util::create_body;
use crate::secrets::SecretInfo;
use crate::table::BaseTable;
use crate::utils::{
    validate_database_name, validate_function_name, validate_namespace,
    validate_property_graph_name, validate_table_name, validate_view_name,
};
use crate::view::ViewDescription;

use super::client::{
    ClientConfig, HeaderProvider, HttpSend, ID_DELIMITER, RequestResultExt, RestfulLanceDbClient,
    Sender,
};
use super::sql::materialized_view::quote_identifier;
use super::sql::{SecretWriteOperation, SqlClient};
use super::storage_integration as integration_sql;
use super::table::RemoteTable;
use super::util::parse_server_version;
use super::{ARROW_STREAM_CONTENT_TYPE, extract_job_id};
use futures::TryStreamExt;

#[cfg(feature = "remote")]
fn direct_catalog_resource_error(error: Error) -> Error {
    let Error::JobFailed { failure, .. } = &error else {
        return error;
    };
    let Some(Error::Sql {
        message,
        request_id,
        grpc_code,
        metadata,
    }) = failure.source.as_deref()
    else {
        return error;
    };
    let named_catalog_resource = metadata.resource.as_ref().is_some_and(|resource| {
        matches!(resource.kind.as_str(), "function" | "namespace" | "secret")
    });
    if !named_catalog_resource {
        return error;
    }
    Error::Sql {
        message: message.clone(),
        request_id: request_id.clone(),
        grpc_code: *grpc_code,
        metadata: metadata.clone(),
    }
}

// Request structure for the remote clone table API
#[derive(serde::Serialize)]
struct RemoteCloneTableRequest {
    source_location: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_version: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_tag: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    is_shallow: Option<bool>,
}

// the versions of the server that we support
// for any new feature that we need to change the SDK behavior, we should bump the server version,
// and add a feature flag as method of `ServerVersion` here.
pub const DEFAULT_SERVER_VERSION: semver::Version = semver::Version::new(0, 1, 0);
#[derive(Debug, Clone)]
pub struct ServerVersion(pub semver::Version);

impl Default for ServerVersion {
    fn default() -> Self {
        Self(DEFAULT_SERVER_VERSION.clone())
    }
}

impl ServerVersion {
    pub fn parse(version: &str) -> Result<Self> {
        let version = Self(
            semver::Version::parse(version).map_err(|e| Error::InvalidInput {
                message: e.to_string(),
            })?,
        );
        Ok(version)
    }

    pub fn support_multivector(&self) -> bool {
        self.0 >= semver::Version::new(0, 2, 0)
    }

    pub fn support_structural_fts(&self) -> bool {
        self.0 >= semver::Version::new(0, 3, 0)
    }

    pub fn support_multipart_write(&self) -> bool {
        self.0 >= semver::Version::new(0, 4, 0)
    }

    pub fn support_blobs(&self) -> bool {
        self.0 >= semver::Version::new(0, 5, 0)
    }

    pub fn support_fts_document_granularity(&self) -> bool {
        self.0 >= semver::Version::new(0, 6, 0)
    }
}

pub const OPT_REMOTE_PREFIX: &str = "remote_database_";
pub const OPT_REMOTE_API_KEY: &str = "remote_database_api_key";
pub const OPT_REMOTE_REGION: &str = "remote_database_region";
pub const OPT_REMOTE_HOST_OVERRIDE: &str = "remote_database_host_override";
pub const OPT_REMOTE_SQL_HOST_OVERRIDE: &str = "remote_database_sql_host_override";
// TODO: add support for configuring client config via key/value options

#[derive(Clone, Debug, Default)]
pub struct RemoteDatabaseOptions {
    /// The LanceDB Enterprise or LanceDB Cloud (legacy) API key
    pub api_key: Option<String>,
    /// The LanceDB Cloud region
    pub region: Option<String>,
    /// The LanceDB Enterprise host override
    ///
    /// This is required when connecting to LanceDB Enterprise and should be
    /// provided if using an on-premises LanceDB Enterprise instance.
    pub host_override: Option<String>,
    /// Storage options configure the storage layer (e.g. S3, GCS, Azure, etc.)
    ///
    /// See available options at <https://docs.lancedb.com/storage/>
    ///
    /// These options are only used for LanceDB Enterprise and only a subset of options
    /// are supported.
    pub storage_options: HashMap<String, String>,
}

impl RemoteDatabaseOptions {
    pub fn builder() -> RemoteDatabaseOptionsBuilder {
        RemoteDatabaseOptionsBuilder::new()
    }

    pub(crate) fn parse_from_map(map: &HashMap<String, String>) -> Result<Self> {
        let api_key = map.get(OPT_REMOTE_API_KEY).cloned();
        let region = map.get(OPT_REMOTE_REGION).cloned();
        let host_override = map.get(OPT_REMOTE_HOST_OVERRIDE).cloned();
        let storage_options = map
            .iter()
            .filter(|(key, _)| !key.starts_with(OPT_REMOTE_PREFIX))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        Ok(Self {
            api_key,
            region,
            host_override,
            storage_options,
        })
    }
}

impl DatabaseOptions for RemoteDatabaseOptions {
    fn serialize_into_map(&self, map: &mut HashMap<String, String>) {
        for (key, value) in &self.storage_options {
            map.insert(key.clone(), value.clone());
        }
        if let Some(api_key) = &self.api_key {
            map.insert(OPT_REMOTE_API_KEY.to_string(), api_key.clone());
        }
        if let Some(region) = &self.region {
            map.insert(OPT_REMOTE_REGION.to_string(), region.clone());
        }
        if let Some(host_override) = &self.host_override {
            map.insert(OPT_REMOTE_HOST_OVERRIDE.to_string(), host_override.clone());
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct RemoteDatabaseOptionsBuilder {
    options: RemoteDatabaseOptions,
}

impl RemoteDatabaseOptionsBuilder {
    pub fn new() -> Self {
        Self {
            options: RemoteDatabaseOptions::default(),
        }
    }

    /// Set the LanceDB Enterprise or LanceDB Cloud (legacy) API key
    ///
    /// # Arguments
    ///
    /// * `api_key` - The API key
    pub fn api_key(mut self, api_key: String) -> Self {
        self.options.api_key = Some(api_key);
        self
    }

    /// Set the LanceDB Cloud region
    ///
    /// # Arguments
    ///
    /// * `region` - The LanceDB Cloud region
    pub fn region(mut self, region: String) -> Self {
        self.options.region = Some(region);
        self
    }

    /// Set the LanceDB Enterprise host override
    ///
    /// # Arguments
    ///
    /// * `host_override` - The LanceDB Enterprise host override
    pub fn host_override(mut self, host_override: String) -> Self {
        self.options.host_override = Some(host_override);
        self
    }
}

#[derive(Debug)]
pub struct RemoteDatabase<S: HttpSend = Sender> {
    pub(super) client: RestfulLanceDbClient<S>,
    db_name: String,
    uri: String,
    /// Headers to pass to the namespace client for authentication
    namespace_headers: HashMap<String, String>,
    namespace_context_provider: Option<Arc<dyn DynamicContextProvider>>,
    /// TLS configuration for mTLS support
    tls_config: Option<super::client::TlsConfig>,
    sql_client: Option<SqlClient>,
    is_catalog_root: bool,
}

#[derive(Clone)]
struct NamespaceHeaderProviderContext {
    header_provider: Arc<dyn HeaderProvider>,
}

impl std::fmt::Debug for NamespaceHeaderProviderContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NamespaceHeaderProviderContext")
            .field("header_provider", &"Some(...)")
            .finish()
    }
}

impl DynamicContextProvider for NamespaceHeaderProviderContext {
    fn provide_context(&self, _info: &OperationInfo) -> HashMap<String, String> {
        let header_provider = Arc::clone(&self.header_provider);
        let handle = match std::thread::Builder::new()
            .name("lancedb-namespace-headers".to_string())
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| Error::Runtime {
                        message: format!(
                            "Failed to create runtime for namespace header provider: {e}"
                        ),
                    })?
                    .block_on(header_provider.get_headers())
            }) {
            Ok(handle) => handle,
            Err(err) => {
                log::warn!("Failed to spawn dynamic namespace header provider thread: {err}");
                return HashMap::new();
            }
        };

        let headers = handle.join();

        match headers {
            Ok(Ok(headers)) => headers
                .into_iter()
                .map(|(key, value)| (format!("headers.{key}"), value))
                .collect(),
            Ok(Err(err)) => {
                log::warn!("Failed to get dynamic namespace headers: {err}");
                HashMap::new()
            }
            Err(_) => {
                log::warn!("Dynamic namespace header provider panicked");
                HashMap::new()
            }
        }
    }
}

pub struct RemoteHostOverrides {
    pub rest: Option<String>,
    pub sql: Option<String>,
}

impl RemoteDatabase {
    pub(crate) fn authz(&self) -> Arc<dyn crate::authz::Authorization> {
        Arc::new(super::authz::RemoteAuthorization {
            client: self.client.clone(),
        })
    }

    pub(crate) fn try_new(
        uri: &str,
        api_key: &str,
        region: &str,
        host_overrides: RemoteHostOverrides,
        client_config: ClientConfig,
        options: RemoteOptions,
        read_consistency_interval: Option<std::time::Duration>,
    ) -> Result<Self> {
        let parsed = super::client::parse_db_url(uri)?;
        if parsed.db_name.is_empty() && host_overrides.rest.is_none() {
            return Err(Error::InvalidInput {
                message:
                    "A host override is required when connecting to the storage root with 'db://'"
                        .to_string(),
            });
        }
        Self::try_new_with_identity(
            uri,
            api_key,
            region,
            host_overrides,
            client_config,
            options,
            read_consistency_interval,
            parsed,
        )
    }

    pub(crate) fn for_catalog(
        endpoint: &str,
        name: Option<&str>,
        options: &super::catalog::RemoteCatalogOptions,
    ) -> Result<Self> {
        if let Some(name) = name {
            validate_database_name(name)?;
        }
        let scope = super::catalog::ScopedHeaderProvider {
            provider: options.client_config.header_provider.clone(),
            database: name.map(str::to_string),
        };
        let mut config = options.client_config.clone();
        scope.apply(&mut config.extra_headers);
        config.header_provider = Some(Arc::new(scope));
        let uri = name
            .map(|name| format!("db://{}", urlencoding::encode(name)))
            .unwrap_or_else(|| endpoint.to_string());
        let mut db = Self::try_new_with_identity(
            &uri,
            options.api_key.as_deref().unwrap_or(""),
            "us-east-1",
            RemoteHostOverrides {
                rest: Some(endpoint.to_string()),
                sql: options.sql_host_override.clone(),
            },
            config,
            StorageOptions(options.storage_options.clone()).into(),
            options.read_consistency_interval,
            super::client::ParsedDbUrl {
                db_name: name.unwrap_or("").to_string(),
                db_prefix: None,
            },
        )?;
        if name.is_none() {
            db.sql_client = None;
            db.is_catalog_root = true;
        }
        Ok(db)
    }

    #[allow(clippy::too_many_arguments)]
    fn try_new_with_identity(
        uri: &str,
        api_key: &str,
        region: &str,
        host_overrides: RemoteHostOverrides,
        client_config: ClientConfig,
        options: RemoteOptions,
        read_consistency_interval: Option<std::time::Duration>,
        parsed: super::client::ParsedDbUrl,
    ) -> Result<Self> {
        let header_map = RestfulLanceDbClient::<Sender>::default_headers(
            api_key,
            region,
            &parsed.db_name,
            host_overrides.rest.is_some() && !parsed.db_name.is_empty(),
            &options,
            parsed.db_prefix.as_deref(),
            &client_config,
        )?;

        // Preserve the resolved source-account hint when table operations use SQL.
        let mut sql_config = client_config.clone();
        if let Some(account) = header_map.get("x-azure-storage-account-name") {
            sql_config.extra_headers.insert(
                "x-azure-storage-account-name".into(),
                account
                    .to_str()
                    .map_err(|error| Error::InvalidInput {
                        message: error.to_string(),
                    })?
                    .into(),
            );
        }
        let sql_client = SqlClient::new(
            parsed.db_name.clone(),
            parsed.db_prefix.clone(),
            api_key.to_string(),
            host_overrides.rest.clone(),
            host_overrides.sql,
            sql_config,
        );
        let namespace_headers: HashMap<String, String> = header_map
            .iter()
            .filter_map(|(k, v)| {
                v.to_str()
                    .ok()
                    .map(|val| (k.as_str().to_string(), val.to_string()))
            })
            .collect();

        let namespace_context_provider =
            client_config
                .header_provider
                .as_ref()
                .map(|header_provider| {
                    Arc::new(NamespaceHeaderProviderContext {
                        header_provider: Arc::clone(header_provider),
                    }) as Arc<dyn DynamicContextProvider>
                });

        let client = RestfulLanceDbClient::try_new(
            &parsed,
            region,
            host_overrides.rest,
            header_map,
            client_config.clone(),
            read_consistency_interval,
        )?;

        Ok(Self {
            client,
            db_name: parsed.db_name,
            uri: uri.to_owned(),
            namespace_headers,
            namespace_context_provider,
            tls_config: client_config.tls_config,
            sql_client: Some(sql_client),
            is_catalog_root: false,
        })
    }
}

impl<S: HttpSend> RemoteDatabase<S> {
    // A catalog's root namespaces are database names, which may contain slashes.
    fn namespace_identifier(&self, namespace: &[String]) -> Result<String> {
        match namespace.first() {
            None => Ok(ID_DELIMITER.to_string()),
            Some(first) => {
                if self.is_catalog_root {
                    // When dealing with the catalog root, the first component is a
                    // database name. Those need to be validated differently because
                    // they can contain slashes. Also, we need to use percent encoding
                    // for the slashes.
                    validate_database_name(first)?;
                    validate_namespace(&namespace[1..])?;
                    Ok(namespace
                        .iter()
                        .map(|component| urlencoding::encode(component).into_owned())
                        .collect::<Vec<_>>()
                        .join(ID_DELIMITER))
                } else {
                    // If we're not dealing with the catalog root, build the namespace identifier in the
                    // usual way.
                    build_namespace_identifier(namespace)
                }
            }
        }
    }

    fn sql_client(&self) -> Result<&SqlClient> {
        self.sql_client.as_ref().ok_or_else(|| Error::NotSupported {
            message: "SQL is unavailable for this remote database client".into(),
        })
    }

    async fn submit_drop_table(
        &self,
        name: &str,
        namespace_path: &[String],
    ) -> Result<(String, Response)> {
        let identifier = build_table_identifier(name, namespace_path)?;
        let req = self.client.post(&format!("/v1/table/{}/drop/", identifier));
        let (request_id, resp) = self.client.send(req).await?;
        let resp = self.client.check_response(&request_id, resp).await?;
        Ok((request_id, resp))
    }

    /// Collect the tables of a namespace in name order, for `table_names`.
    ///
    /// `table_names` promises name order and resumes after a table name, but the namespace
    /// route's `page_token` is opaque -- it belongs to the store the listing walks, and a
    /// token this client invented would resume from the wrong place. So the whole namespace is
    /// walked by handing each response's token straight back, and the name semantics are
    /// applied here. Constructing no token is what makes this work against a server on either
    /// side of the change: it only ever repeats what the server said.
    ///
    /// This is the cost `table_names` already paid -- the server used to enumerate and sort the
    /// namespace on every request -- and it is why `list_tables` replaces it.
    async fn table_names_in_namespace(
        &self,
        request: &TableNamesRequest,
        prefix: Option<&str>,
    ) -> Result<Vec<String>> {
        let namespace_id = build_namespace_identifier(&request.namespace_path)?;
        let path = format!("/v1/namespace/{}/table/list", namespace_id);

        let mut names = Vec::new();
        let mut page_token: Option<String> = None;
        let mut seen_tokens = HashSet::new();
        loop {
            let mut req = self.client.get(&path);
            if let Some(ref token) = page_token {
                req = req.query(&[("page_token", token)]);
            }
            let (request_id, rsp) = self.client.send_with_retry(req, None, true).await?;
            let rsp = self.client.check_response(&request_id, rsp).await?;
            let response: ListTablesResponse = rsp.json().await.err_to_http(request_id)?;
            names.extend(response.tables.into_iter().filter(|name| {
                prefix.is_none_or(|p| name.starts_with(p))
                    && request
                        .start_after
                        .as_deref()
                        .is_none_or(|start_after| name.as_str() > start_after)
            }));
            // An empty token is the end of the listing, not a token to send back: a server
            // that reads an empty token as "start from the beginning" would hand back the
            // first page again.
            match response.page_token.filter(|token| !token.is_empty()) {
                // A server that repeated any earlier token would never finish; treat that as
                // the end rather than looping on it.
                Some(token) if seen_tokens.insert(token.clone()) => page_token = Some(token),
                _ => break,
            }
        }

        names.sort();
        if let Some(limit) = request.limit {
            names.truncate(limit as usize);
        }
        Ok(names)
    }
}

#[cfg(all(test, feature = "remote"))]
mod test_utils {
    use super::*;
    use crate::remote::ClientConfig;
    use crate::remote::client::test_utils::MockSender;
    use crate::remote::client::test_utils::{client_with_handler, client_with_handler_and_config};

    impl RemoteDatabase<MockSender> {
        pub fn new_mock<F, T>(handler: F) -> Self
        where
            F: Fn(reqwest::Request) -> http::Response<T> + Send + Sync + 'static,
            T: Into<reqwest::Body>,
        {
            let client = client_with_handler(handler);
            Self {
                client,
                db_name: "default".to_string(),
                uri: "http://localhost".to_string(),
                namespace_headers: HashMap::new(),
                namespace_context_provider: None,
                tls_config: None,
                sql_client: None,
                is_catalog_root: false,
            }
        }

        pub(in crate::remote) fn with_sql_client(mut self, client: SqlClient) -> Self {
            self.sql_client = Some(client);
            self
        }

        pub fn new_mock_with_config<F, T>(handler: F, config: ClientConfig) -> Self
        where
            F: Fn(reqwest::Request) -> http::Response<T> + Send + Sync + 'static,
            T: Into<reqwest::Body>,
        {
            let client = client_with_handler_and_config(handler, config.clone());
            let namespace_context_provider =
                config.header_provider.as_ref().map(|header_provider| {
                    Arc::new(NamespaceHeaderProviderContext {
                        header_provider: Arc::clone(header_provider),
                    }) as Arc<dyn DynamicContextProvider>
                });
            Self {
                client,
                db_name: "default".to_string(),
                uri: "http://localhost".to_string(),
                namespace_headers: config.extra_headers.clone(),
                namespace_context_provider,
                tls_config: config.tls_config.clone(),
                sql_client: None,
                is_catalog_root: false,
            }
        }
    }
}

impl<S: HttpSend> std::fmt::Display for RemoteDatabase<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RemoteDatabase(host={})", self.client.host())
    }
}

impl From<&CreateTableMode> for &'static str {
    fn from(val: &CreateTableMode) -> Self {
        match val {
            CreateTableMode::Create => "create",
            CreateTableMode::Overwrite => "overwrite",
            CreateTableMode::ExistOk(_) => "exist_ok",
        }
    }
}

fn build_compound_identifier(name: &str, namespace: &[String]) -> Result<String> {
    validate_namespace(namespace)?;
    let mut identifier = namespace.join("$");
    if !namespace.is_empty() {
        identifier.push('$');
    }
    identifier.push_str(name);
    Ok(identifier)
}

/// Build a full path to a table. Note that we do not need to percent-encode
/// this when using it in a URL because the validation functions ensure that
/// only URL-safe characters are present.
fn build_table_identifier(name: &str, namespace: &[String]) -> Result<String> {
    validate_table_name(name)?;
    build_compound_identifier(name, namespace)
}

/// Translate an array of namespace components into a namespace string.
/// Note that we do not need to percent-encode this when using it in a URL
/// because validate_namespace ensures that only URL-safe characters are
/// present.
fn build_namespace_identifier(namespace: &[String]) -> Result<String> {
    validate_namespace(namespace)?;
    if namespace.is_empty() {
        // According to the namespace spec, use delimiter to represent root namespace
        Ok(ID_DELIMITER.to_string())
    } else {
        Ok(namespace.join(ID_DELIMITER))
    }
}

/// Build a full path to a property graph. Note that we do not need to
/// percent-encode this when using it in a URL because the validation functions
/// ensure that only URL-safe characters are present.
fn build_property_graph_identifier(name: &str, namespace: &[String]) -> Result<String> {
    validate_property_graph_name(name)?;
    build_compound_identifier(name, namespace)
}

#[derive(serde::Deserialize)]
struct RemoteListJobRow {
    job_id: String,
    #[serde(default)]
    table: String,
    #[serde(default)]
    job_type: String,
    #[serde(default)]
    state: String,
    #[serde(default)]
    created_at_millis: i64,
    #[serde(default)]
    completed_at_millis: Option<i64>,
    #[serde(default)]
    duration_millis: Option<i64>,
    #[serde(default)]
    columns: Vec<String>,
    #[serde(default)]
    function_name: Option<String>,
    #[serde(default)]
    function_version: Option<String>,
    #[serde(default)]
    failure: Option<crate::error::JobFailure>,
    #[serde(default)]
    progress: Option<serde_json::Value>,
    #[serde(default)]
    phase: Option<String>,
    #[serde(default)]
    paused: bool,
}

#[derive(serde::Deserialize)]
struct RemoteListJobsResponse {
    #[serde(default)]
    jobs: Vec<RemoteListJobRow>,
    #[serde(default)]
    page_token: Option<String>,
}

#[derive(serde::Deserialize)]
struct RemoteListPropertyGraphsResponse {
    #[serde(default)]
    property_graphs: Vec<String>,
    #[serde(default)]
    page_token: Option<String>,
}

#[async_trait]
impl<S: HttpSend> Database for RemoteDatabase<S> {
    fn uri(&self) -> &str {
        &self.uri
    }

    async fn read_consistency(&self) -> Result<ReadConsistency> {
        Err(Error::NotSupported {
            message: "Getting the read consistency is not yet supported in LanceDB Enterprise"
                .to_string(),
        })
    }

    async fn create_materialized_view_async(
        &self,
        request: CreateMaterializedViewRequest,
    ) -> Result<Job> {
        if request.with_no_data {
            return Err(Error::NotSupported {
                message:
                    "materialized views in LanceDB Enterprise must be populated during creation"
                        .to_string(),
            });
        }
        if let Some(seconds) = request.auto_refresh_interval_seconds
            && (!seconds.is_finite() || seconds <= 0.0)
        {
            return Err(Error::InvalidInput {
                message: "auto_refresh_interval_seconds must be positive, finite seconds".into(),
            });
        }
        validate_table_name(&request.name)?;
        validate_namespace(&request.namespace_path)?;
        let client = self
            .sql_client
            .as_ref()
            .ok_or_else(|| Error::NotSupported {
                message: "SQL is unavailable for this remote database client".into(),
            })?;
        let mut options = Vec::new();
        if let Some(enabled) = request.auto_refresh_enabled {
            options.push(format!("auto_refresh_enabled = {enabled}"));
        }
        if let Some(seconds) = request.auto_refresh_interval_seconds {
            options.push(format!("auto_refresh_interval_seconds = {seconds}"));
        }
        if request.total_cpu_millis == Some(0) || request.total_memory_bytes == Some(0) {
            return Err(Error::InvalidInput {
                message: "total_cpu_millis and total_memory_bytes must be positive integers".into(),
            });
        }
        for (key, value) in [
            ("total_cpu_millis", request.total_cpu_millis),
            ("total_memory_bytes", request.total_memory_bytes),
            ("total_gpu_count", request.total_gpu_count.map(u64::from)),
        ] {
            if let Some(value) = value {
                options.push(format!("{key} = {value}"));
            }
        }

        if let Some(class) = &request.gpu_class {
            crate::function::validate_gpu_class_name(class)?;
            options.push(format!("gpu_class = '{class}'"));
        }
        if let Some(count) = request.gpu_count {
            if count == 0 {
                return Err(Error::InvalidInput {
                    message: "gpu_count must be positive".into(),
                });
            }
            options.push(format!("gpu_count = {count}"));
        }
        let name = request.name.replace('"', "\"\"");
        let options = if options.is_empty() {
            String::new()
        } else {
            format!(" WITH ({})", options.join(", "))
        };
        let if_not_exists = if request.exist_ok {
            " IF NOT EXISTS"
        } else {
            ""
        };
        let submission = client
            .submit_materialized_view_job(
                format!(
                    "CREATE MATERIALIZED VIEW{if_not_exists} \"{name}\"{options} AS {}",
                    request.query
                ),
                request.namespace_path,
            )
            .await?;
        match submission {
            crate::remote::sql::materialized_view::MaterializedViewJobSubmission::AlreadyExists => {
                Ok(Job::new_done())
            }
            crate::remote::sql::materialized_view::MaterializedViewJobSubmission::Registry {
                job_id,
            } => Ok(Job::new(Box::new(RemoteJob::new(
                self.client.clone(),
                job_id,
            )))),
            crate::remote::sql::materialized_view::MaterializedViewJobSubmission::Query(query) => {
                Ok(client.query_job(query, || async { Ok(()) }))
            }
        }
    }

    async fn drop_materialized_view_async(
        &self,
        name: &str,
        namespace_path: &[String],
    ) -> Result<Job> {
        validate_table_name(name)?;
        validate_namespace(namespace_path)?;
        let client = self
            .sql_client
            .as_ref()
            .ok_or_else(|| Error::NotSupported {
                message: "SQL is unavailable for this remote database client".into(),
            })?;
        client
            .submit_as_job(
                format!("DROP MATERIALIZED VIEW {}", quote_identifier(name)),
                namespace_path.to_vec(),
                || async { Ok(()) },
            )
            .await
    }

    async fn list_materialized_views(
        &self,
        namespace_path: &[String],
        options: ListingOptions,
    ) -> Result<ListingPage<String>> {
        self.sql_client
            .as_ref()
            .ok_or_else(|| Error::NotSupported {
                message: "SQL is unavailable for this remote database client".into(),
            })?
            .list_materialized_views(namespace_path, options)
            .await
    }

    async fn create_function_async(
        &self,
        request: FunctionRegistrationRequest,
        namespace_path: &[String],
    ) -> Result<Job<FunctionVersion>> {
        self.create_function_async_with_result_stability(request, namespace_path, None)
            .await
    }

    async fn create_function_async_with_result_stability(
        &self,
        request: FunctionRegistrationRequest,
        namespace_path: &[String],
        result_stability: Option<FunctionResultStability>,
    ) -> Result<Job<FunctionVersion>> {
        self.create_function_async_with_options(
            request,
            namespace_path,
            FunctionRegistrationOptions {
                result_stability,
                ..Default::default()
            },
        )
        .await
    }

    async fn create_function_async_with_options(
        &self,
        request: FunctionRegistrationRequest,
        namespace_path: &[String],
        options: FunctionRegistrationOptions,
    ) -> Result<Job<FunctionVersion>> {
        validate_function_name(&request.name)?;
        validate_namespace(namespace_path)?;
        self.sql_client()?
            .register_function(request, namespace_path, options, None)
            .await
    }

    async fn create_checkout_function_async(
        &self,
        request: FunctionRegistrationRequest,
        namespace_path: &[String],
        options: FunctionRegistrationOptions,
        checkout: crate::function::FunctionCheckoutLock,
    ) -> Result<Job<FunctionVersion>> {
        self.sql_client()?
            .register_function(request, namespace_path, options, Some(checkout))
            .await
    }

    async fn get_function(
        &self,
        name: &str,
        version: &str,
        namespace_path: &[String],
    ) -> Result<FunctionVersion> {
        validate_function_name(name)?;
        validate_namespace(namespace_path)?;
        self.sql_client()?
            .describe_function(name, Some(version), namespace_path)
            .await
            .map_err(direct_catalog_resource_error)
    }

    async fn get_function_latest(
        &self,
        name: &str,
        namespace_path: &[String],
    ) -> Result<FunctionVersion> {
        validate_function_name(name)?;
        validate_namespace(namespace_path)?;
        self.sql_client()?
            .describe_function(name, None, namespace_path)
            .await
            .map_err(direct_catalog_resource_error)
    }

    async fn list_functions(
        &self,
        namespace_path: &[String],
        options: ListingOptions,
    ) -> Result<ListingPage<FunctionVersion>> {
        validate_namespace(namespace_path)?;
        self.sql_client()?
            .list_functions(namespace_path, options)
            .await
    }

    async fn drop_function(
        &self,
        name: &str,
        version: &str,
        namespace_path: &[String],
    ) -> Result<bool> {
        validate_function_name(name)?;
        validate_namespace(namespace_path)?;
        let (dropped, job) = self
            .sql_client()?
            .drop_function(name, version, namespace_path)
            .await?;
        job.wait().await?;
        Ok(dropped)
    }

    async fn drop_function_async(
        &self,
        name: &str,
        version: &str,
        namespace_path: &[String],
    ) -> Result<(bool, Job)> {
        validate_function_name(name)?;
        validate_namespace(namespace_path)?;
        self.sql_client()?
            .drop_function(name, version, namespace_path)
            .await
    }

    #[doc(hidden)]
    async fn drop_function_with_warnings(
        &self,
        name: &str,
        version: &str,
        namespace_path: &[String],
    ) -> Result<(bool, Vec<String>)> {
        validate_function_name(name)?;
        validate_namespace(namespace_path)?;
        let (outcome, job) = self
            .sql_client()?
            .drop_function_outcome(name, version, namespace_path)
            .await?;
        job.wait().await?;
        Ok((outcome.dropped, outcome.warnings))
    }

    async fn create_storage_integration(
        &self,
        name: &str,
        request: CreateStorageIntegrationRequest,
        namespace_path: &[String],
    ) -> Result<StorageIntegrationInfo> {
        let sql = integration_sql::create_sql(name, namespace_path, &request)?;
        let result = self
            .execute_query_async(ExecuteQueryRequest {
                query: sql,
                default_namespace_path: namespace_path.to_vec(),
                parameters: None,
                options: Default::default(),
            })
            .await?;
        integration_sql::decode_info(&result.reader().await?.try_collect::<Vec<_>>().await?)
    }

    async fn describe_storage_integration(
        &self,
        name: &str,
        namespace_path: &[String],
    ) -> Result<StorageIntegrationInfo> {
        let name = integration_sql::object_name(name, namespace_path)?;
        let result = self
            .execute_query_async(ExecuteQueryRequest {
                query: format!("DESCRIBE STORAGE INTEGRATION {name} FORMAT JSON"),
                default_namespace_path: namespace_path.to_vec(),
                parameters: None,
                options: Default::default(),
            })
            .await?;
        super::sql::description(result.reader().await?.try_collect::<Vec<_>>().await?)
    }

    async fn list_storage_integrations(
        &self,
        namespace_path: &[String],
        options: ListingOptions,
    ) -> Result<ListingPage<String>> {
        self.sql_client()?
            .list_names("SHOW STORAGE INTEGRATIONS", namespace_path, options)
            .await
    }

    async fn drop_storage_integration(&self, name: &str, namespace_path: &[String]) -> Result<()> {
        let name = integration_sql::object_name(name, namespace_path)?;
        let result = self
            .execute_query_async(ExecuteQueryRequest {
                query: format!("DROP STORAGE INTEGRATION {name}"),
                default_namespace_path: namespace_path.to_vec(),
                parameters: None,
                options: Default::default(),
            })
            .await?;
        result.reader().await?.try_collect::<Vec<_>>().await?;
        Ok(())
    }

    async fn create_secret(
        &self,
        name: &str,
        value: &str,
        namespace_path: &[String],
        exist_ok: bool,
    ) -> Result<()> {
        crate::utils::validate_secret_name(name)?;
        validate_namespace(namespace_path)?;
        self.sql_client()?
            .write_secret(
                name,
                value,
                namespace_path,
                SecretWriteOperation::Create { exist_ok },
            )
            .await
            .map_err(direct_catalog_resource_error)
    }
    async fn alter_secret(&self, name: &str, value: &str, namespace_path: &[String]) -> Result<()> {
        crate::utils::validate_secret_name(name)?;
        validate_namespace(namespace_path)?;
        self.sql_client()?
            .write_secret(name, value, namespace_path, SecretWriteOperation::Alter)
            .await
            .map_err(direct_catalog_resource_error)
    }
    async fn list_secrets(
        &self,
        namespace_path: &[String],
        options: ListingOptions,
    ) -> Result<ListingPage<String>> {
        validate_namespace(namespace_path)?;
        self.sql_client()?
            .list_secrets(namespace_path, options)
            .await
            .map_err(direct_catalog_resource_error)
    }
    async fn drop_secret(&self, name: &str, namespace_path: &[String]) -> Result<()> {
        crate::utils::validate_secret_name(name)?;
        validate_namespace(namespace_path)?;
        self.sql_client()?
            .drop_secret(name, namespace_path)
            .await
            .map_err(direct_catalog_resource_error)
    }
    async fn describe_secret(&self, name: &str, namespace_path: &[String]) -> Result<SecretInfo> {
        crate::utils::validate_secret_name(name)?;
        validate_namespace(namespace_path)?;
        self.sql_client()?
            .describe_secret(name, namespace_path)
            .await
            .map_err(direct_catalog_resource_error)
    }

    async fn create_view(
        &self,
        name: &str,
        query: &str,
        namespace_path: &[String],
        exist_ok: bool,
    ) -> Result<ViewDescription> {
        validate_view_name(name)?;
        validate_namespace(namespace_path)?;
        self.sql_client()?
            .create_view(name, query, namespace_path, exist_ok)
            .await
    }
    async fn describe_view(
        &self,
        name: &str,
        namespace_path: &[String],
    ) -> Result<ViewDescription> {
        validate_view_name(name)?;
        validate_namespace(namespace_path)?;
        self.sql_client()?.describe_view(name, namespace_path).await
    }
    async fn drop_view(&self, name: &str, namespace_path: &[String]) -> Result<()> {
        self.drop_view_async(name, namespace_path)
            .await?
            .wait()
            .await
    }
    async fn drop_view_async(&self, name: &str, namespace_path: &[String]) -> Result<Job> {
        validate_view_name(name)?;
        validate_namespace(namespace_path)?;
        self.sql_client()?
            .submit_as_job(
                format!("DROP VIEW {}", quote_identifier(name)),
                namespace_path.to_vec(),
                || async { Ok(()) },
            )
            .await
    }
    async fn list_views(
        &self,
        namespace_path: &[String],
        options: ListingOptions,
    ) -> Result<ListingPage<String>> {
        validate_namespace(namespace_path)?;
        self.sql_client()?.list_views(namespace_path, options).await
    }

    async fn create_property_graph(
        &self,
        name: &str,
        definition: &PropertyGraphDefinition,
        namespace_path: &[String],
    ) -> Result<PropertyGraphDescription> {
        let graph_id = build_property_graph_identifier(name, namespace_path)?;
        let req = self
            .client
            .post(&format!("/v1/property_graph/{graph_id}/create"))
            .json(definition);
        let (request_id, response) = self.client.send(req).await?;
        let response = self.client.check_response(&request_id, response).await?;
        response.json().await.err_to_http(request_id)
    }

    async fn describe_property_graph(
        &self,
        name: &str,
        namespace_path: &[String],
    ) -> Result<PropertyGraphDescription> {
        let graph_id = build_property_graph_identifier(name, namespace_path)?;
        let req = self
            .client
            .post(&format!("/v1/property_graph/{graph_id}/describe"))
            .json(&serde_json::json!({}));
        let (request_id, response) = self.client.send(req).await?;
        let response = self.client.check_response(&request_id, response).await?;
        response.json().await.err_to_http(request_id)
    }

    async fn drop_property_graph(&self, name: &str, namespace_path: &[String]) -> Result<()> {
        self.drop_property_graph_async(name, namespace_path)
            .await?
            .wait()
            .await
    }

    async fn drop_property_graph_async(
        &self,
        name: &str,
        namespace_path: &[String],
    ) -> Result<Job> {
        let graph_id = build_property_graph_identifier(name, namespace_path)?;
        let req = self
            .client
            .post(&format!("/v1/property_graph/{graph_id}/drop"));
        let (request_id, response) = self.client.send(req).await?;
        let response = self.client.check_response(&request_id, response).await?;
        let status = response.status();
        let body = response.text().await.err_to_http(request_id.clone())?;
        match status {
            // Nothing was bound to the name, so nothing is being deleted.
            StatusCode::OK => Ok(Job::new_done()),
            StatusCode::ACCEPTED => {
                let job_id = extract_job_id(&body).ok_or_else(|| Error::Http {
                    source: "property graph drop response did not contain a valid job_id".into(),
                    request_id,
                    status_code: Some(status),
                })?;
                Ok(Job::new(Box::new(RemoteJob::new(
                    self.client.clone(),
                    job_id,
                ))))
            }
            _ => Err(Error::Http {
                source: "property graph drop must return 200 OK or 202 Accepted".into(),
                request_id,
                status_code: Some(status),
            }),
        }
    }

    async fn list_property_graphs(
        &self,
        namespace_path: &[String],
        options: ListingOptions,
    ) -> Result<ListingPage<String>> {
        let namespace_id = build_namespace_identifier(namespace_path)?;
        let path = format!("/v1/namespace/{namespace_id}/property_graph/list");
        let mut req = self.client.get(&path);
        if let Some(token) = options.page_token {
            req = req.query(&[("page_token", token)]);
        }
        if let Some(limit) = options.page_limit {
            req = req.query(&[("limit", limit)]);
        }
        let (request_id, response) = self.client.send(req).await?;
        let response = self.client.check_response(&request_id, response).await?;
        let response: RemoteListPropertyGraphsResponse =
            response.json().await.err_to_http(request_id)?;
        Ok(ListingPage {
            items: response.property_graphs,
            page_token: response.page_token,
        })
    }

    async fn open_job(&self, job_id: &str) -> Result<Job> {
        let handle = super::job::RemoteJob::new(self.client.clone(), job_id.to_string());
        match crate::job::JobHandle::describe(&handle).await {
            Ok(description) => {
                let handle = if description.job_type == "function_refresh" {
                    handle.with_function_refresh_wait()
                } else {
                    handle
                };
                Ok(Job::opened(Box::new(handle), description))
            }
            Err(
                error @ Error::Http {
                    status_code: Some(StatusCode::NOT_FOUND),
                    ..
                },
            ) => Err(Error::JobNotFound {
                job_id: job_id.to_string(),
                source: Box::new(error),
            }),
            Err(err) => Err(err),
        }
    }

    async fn server_info(&self) -> Result<crate::server_info::ServerInfo> {
        let req = self.client.get("/v1/server/info");
        let (request_id, response) = self.client.send(req).await?;
        let response = match self.client.check_response(&request_id, response).await {
            Ok(response) => response,
            Err(Error::Http {
                status_code: Some(StatusCode::NOT_FOUND),
                ..
            }) => {
                return Err(Error::NotSupported {
                    message: "Server build discovery requires a newer LanceDB server; \
                              GET /v1/server/info returned 404 Not Found"
                        .into(),
                });
            }
            Err(error) => return Err(error),
        };
        response.json().await.err_to_http(request_id)
    }

    async fn list_gpu_classes(&self) -> Result<Vec<GpuClass>> {
        #[derive(serde::Deserialize)]
        struct Response {
            gpu_classes: Vec<GpuClass>,
        }

        let req = self.client.get("/v1/gpu/classes");
        let (request_id, response) = self.client.send(req).await?;
        let response = match self.client.check_response(&request_id, response).await {
            Ok(response) => response,
            Err(Error::Http {
                status_code: Some(StatusCode::NOT_FOUND),
                ..
            }) => {
                return Err(Error::NotSupported {
                    message: "GPU class discovery requires a newer LanceDB server; \
                              GET /v1/gpu/classes returned 404 Not Found"
                        .to_string(),
                });
            }
            Err(error) => return Err(error),
        };
        let response: Response = response.json().await.err_to_http(request_id)?;
        Ok(response.gpu_classes)
    }

    async fn list_jobs(&self, options: ListingOptions) -> Result<ListingPage<JobInfo>> {
        self.list_jobs_filtered(JobListFilter::default(), options)
            .await
    }

    async fn list_jobs_filtered(
        &self,
        filter: JobListFilter,
        options: ListingOptions,
    ) -> Result<ListingPage<JobInfo>> {
        if self.db_name.is_empty() {
            return Err(Error::InvalidInput {
                message: "list_jobs requires a connected database".into(),
            });
        }
        if filter.table.is_none() && !filter.namespace_path.is_empty() {
            return Err(Error::InvalidInput {
                message: "namespace_path requires a table filter".into(),
            });
        }
        if let (Some(start), Some(end)) =
            (filter.created_at_gte_millis, filter.created_at_lt_millis)
            && start >= end
        {
            return Err(Error::InvalidInput {
                message: "created_at_gte_millis must be less than created_at_lt_millis".into(),
            });
        }
        let mut body = serde_json::json!({"database": self.db_name});
        if let Some(table) = filter.table {
            validate_table_name(&table)?;
            validate_namespace(&filter.namespace_path)?;
            body["table_ref"] = serde_json::json!({
                "db_name": self.db_name,
                "table_id": {"namespace_path": filter.namespace_path, "table_name": table},
            });
        }
        if let Some(state) = filter.state {
            body["state"] = serde_json::json!(state);
        }
        if !filter.job_types.is_empty() {
            body["job_types"] = serde_json::json!(filter.job_types);
        }
        if let Some(start) = filter.created_at_gte_millis {
            body["created_at_gte_millis"] = start.into();
        }
        if let Some(end) = filter.created_at_lt_millis {
            body["created_at_lt_millis"] = end.into();
        }
        if let Some(token) = options.page_token {
            body["page_token"] = token.into();
        }
        if let Some(limit) = options.page_limit {
            body["limit"] = limit.into();
        }
        let req = self.client.post("/v1/jobs/list").json(&body);
        let (request_id, rsp) = self.client.send(req).await?;
        let rsp = self.client.check_response(&request_id, rsp).await?;
        let response: RemoteListJobsResponse = rsp.json().await.err_to_http(request_id)?;
        let items = response
            .jobs
            .into_iter()
            .map(|row| JobInfo {
                job_id: row.job_id,
                table: row.table,
                job_type: row.job_type,
                state: job_state_to_client(&row.state),
                created_at_millis: row.created_at_millis,
                completed_at_millis: row.completed_at_millis,
                duration_millis: row.duration_millis,
                columns: row.columns,
                function_name: row.function_name,
                function_version: row.function_version,
                failure: row.failure,
                progress: row.progress,
                phase: row.phase,
                paused: row.paused,
            })
            .collect();
        Ok(ListingPage {
            items,
            page_token: response.page_token,
        })
    }

    async fn cancel_job(&self, job_id: &str) -> Result<bool> {
        let req = self
            .client
            .post("/v1/jobs/cancel")
            .json(&serde_json::json!({ "job_id": job_id }));
        let (request_id, rsp) = self.client.send(req).await?;
        match self.client.check_response(&request_id, rsp).await {
            Ok(_) => Ok(true),
            Err(Error::Http {
                status_code: Some(StatusCode::NOT_FOUND),
                ..
            }) => Ok(false),
            Err(err) => Err(err),
        }
    }

    async fn pause_job(&self, job_id: &str) -> Result<crate::database::PauseJobStatus> {
        let req = self
            .client
            .post("/v1/jobs/pause")
            .json(&serde_json::json!({ "job_id": job_id }));
        let (request_id, rsp) = self.client.send(req).await?;
        let rsp = self.client.check_response(&request_id, rsp).await?;
        let body: PauseJobResponse = rsp.json().await.err_to_http(request_id)?;
        Ok(if body.paused {
            crate::database::PauseJobStatus::Pausing
        } else if body.committing {
            crate::database::PauseJobStatus::Committing
        } else {
            crate::database::PauseJobStatus::AlreadyPaused
        })
    }

    async fn resume_job(&self, job_id: &str) -> Result<crate::database::ResumeJobStatus> {
        let req = self
            .client
            .post("/v1/jobs/resume")
            .json(&serde_json::json!({ "job_id": job_id }));
        let (request_id, rsp) = self.client.send(req).await?;
        let rsp = self.client.check_response(&request_id, rsp).await?;
        let body: ResumeJobResponse = rsp.json().await.err_to_http(request_id)?;
        Ok(if body.resumed {
            crate::database::ResumeJobStatus::Resumed
        } else if body.still_pausing {
            crate::database::ResumeJobStatus::StillPausing
        } else {
            crate::database::ResumeJobStatus::NotPaused
        })
    }

    async fn check_sql_connection(&self) -> Result<()> {
        self.sql_client
            .as_ref()
            .ok_or_else(|| Error::NotSupported {
                message: "SQL is unavailable for this remote database client".into(),
            })?
            .check_connection()
            .await
    }

    async fn execute_query_async(&self, request: ExecuteQueryRequest) -> Result<crate::sql::Query> {
        let client = self
            .sql_client
            .as_ref()
            .ok_or_else(|| Error::NotSupported {
                message: "SQL is unavailable for this remote database client".to_string(),
            })?;
        client.execute(request).await
    }

    async fn describe_query(&self, query_id: uuid::Uuid) -> Result<crate::sql::QueryDescription> {
        let client = self
            .sql_client
            .as_ref()
            .ok_or_else(|| Error::NotSupported {
                message: "SQL is unavailable for this remote database client".to_string(),
            })?;
        client.describe(query_id).await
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
        // A zero limit is an empty listing, even on servers that reject limit=0.
        if request.limit == Some(0) {
            return Ok(Vec::new());
        }
        if let Some(prefix) = prefix
            && crate::database::prefix_past_start_after(prefix, request.start_after.as_deref())
        {
            return Ok(Vec::new());
        }
        if request.namespace_path.is_empty() {
            // The flat route resumes after a table name and orders by name, which is exactly
            // what `start_after` means. Subsequent cursors come from the server and may be
            // opaque. Follow them until the requested limit or the end of the listing.
            let mut tables = Vec::new();
            let mut page_token = request.start_after.clone();
            let mut seen_tokens = HashSet::new();
            if let Some(ref token) = page_token {
                seen_tokens.insert(token.clone());
            }
            loop {
                let mut req = self.client.get("/v1/table/");
                if prefix.is_none()
                    && let Some(limit) = request.limit
                {
                    req = req.query(&[("limit", limit as usize - tables.len())]);
                }
                if let Some(ref token) = page_token {
                    req = req.query(&[("page_token", token)]);
                }
                let (request_id, rsp) = self.client.send_with_retry(req, None, true).await?;
                let rsp = self.client.check_response(&request_id, rsp).await?;
                let response: ListTablesResponse = rsp.json().await.err_to_http(request_id)?;
                let mut passed_prefix = false;
                if let Some(prefix) = prefix {
                    for name in response.tables {
                        if let Some(start_after) = request.start_after.as_deref()
                            && name.as_str() <= start_after
                        {
                            continue;
                        }
                        if name.starts_with(prefix) {
                            tables.push(name);
                        } else if name.as_str() > prefix {
                            passed_prefix = true;
                            break;
                        }
                    }
                } else {
                    tables.extend(response.tables);
                }
                if let Some(limit) = request.limit
                    && tables.len() >= limit as usize
                {
                    tables.truncate(limit as usize);
                    break;
                }
                if passed_prefix {
                    break;
                }
                // Empty or repeated tokens must not restart the listing or loop forever.
                match response.page_token.filter(|token| !token.is_empty()) {
                    Some(token) if seen_tokens.insert(token.clone()) => page_token = Some(token),
                    _ => break,
                }
            }
            Ok(tables)
        } else {
            self.table_names_in_namespace(&request, prefix).await
        }
    }

    async fn list_tables(&self, request: ListTablesRequest) -> Result<ListTablesResponse> {
        let namespace_parts = request.id.as_deref().unwrap_or(&[]);
        let namespace_id = self.namespace_identifier(namespace_parts)?;
        let mut req = self
            .client
            .get(&format!("/v1/namespace/{}/table/list", namespace_id));

        if let Some(limit) = request.limit {
            req = req.query(&[("limit", limit)]);
        }
        if let Some(ref page_token) = request.page_token {
            req = req.query(&[("page_token", page_token)]);
        }

        let (request_id, rsp) = self.client.send_with_retry(req, None, true).await?;
        let rsp = self.client.check_response(&request_id, rsp).await?;
        rsp.json().await.err_to_http(request_id)
    }

    async fn create_table(&self, mut request: CreateTableRequest) -> Result<Arc<dyn BaseTable>> {
        // The remote create endpoint does not transmit Lance write parameters.
        // Reject them before consuming data or issuing a request, especially
        // for overwrite: silently using the server's format can lose intent.
        //
        // Name the blob-base options specifically: they carry data placement
        // and URI-resolution semantics the server cannot honor, and a generic
        // "write_options" message would not tell the caller which input to drop.
        if let Some(params) = request.write_options.lance_write_params.as_ref() {
            let unsupported = if params
                .initial_bases
                .as_ref()
                .is_some_and(|bases| !bases.is_empty())
            {
                Some("initial_bases")
            } else if params.allow_external_blob_outside_bases {
                Some("allow_external_blob_outside_bases")
            } else {
                None
            };
            if let Some(option) = unsupported {
                return Err(Error::NotSupported {
                    message: format!(
                        "{option} is not supported for table creation in LanceDB Enterprise"
                    ),
                });
            }
        }
        for (option, provided) in [
            (
                "write_options (including storage_options)",
                request.write_options.lance_write_params.is_some(),
            ),
            ("location", request.location.is_some()),
            ("namespace_client", request.namespace_client.is_some()),
        ] {
            if provided {
                return Err(Error::NotSupported {
                    message: format!(
                        "{option} is not supported for table creation in LanceDB Enterprise"
                    ),
                });
            }
        }
        let data_schema = request.data.schema();
        let body = create_body(request.data.scan_as_stream()).await?;

        let identifier = build_table_identifier(&request.name, &request.namespace_path)?;
        let req = self
            .client
            .post(&format!("/v1/table/{}/create/", identifier))
            .query(&[("mode", Into::<&str>::into(&request.mode))])
            .body(body)
            .header(CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE);

        let (request_id, rsp) = self.client.send(req).await?;

        if rsp.status() == StatusCode::BAD_REQUEST {
            let body = rsp.text().await.err_to_http(request_id.clone())?;
            if body.contains("already exists") {
                return match request.mode {
                    CreateTableMode::Create => {
                        Err(crate::Error::TableAlreadyExists { name: request.name })
                    }
                    CreateTableMode::ExistOk(callback) => {
                        let req = OpenTableRequest {
                            name: request.name.clone(),
                            namespace_path: request.namespace_path.clone(),
                            index_cache_size: None,
                            lance_read_params: None,
                            location: None,
                            namespace_client: None,
                            managed_versioning: None,
                        };
                        let req = (callback)(req);
                        let table = self.open_table(req).await?;
                        let table_schema = table.schema().await?;
                        let data_schema = align_blobs_with_existing(&data_schema, &table_schema)?;

                        if !matches_existing_schema(&data_schema, &table_schema) {
                            return Err(Error::Schema {
                                message: "Provided schema does not match existing table schema"
                                    .to_string(),
                            });
                        }

                        Ok(table)
                    }

                    // This should not happen, as we explicitly set the mode to overwrite and the server
                    // shouldn't return an error if the table already exists.
                    //
                    // However if the server is an older version that doesn't support the mode parameter,
                    // then we'll get the 400 response.
                    CreateTableMode::Overwrite => Err(crate::Error::Http {
                        source: format!(
                            "unexpected response from server for create mode overwrite: {}",
                            body
                        )
                        .into(),
                        request_id,
                        status_code: Some(StatusCode::BAD_REQUEST),
                    }),
                };
            } else {
                return Err(crate::Error::InvalidInput { message: body });
            }
        }
        let rsp = self.client.check_response(&request_id, rsp).await?;
        let version = parse_server_version(&request_id, &rsp)?;
        let table = Arc::new(RemoteTable::new_with_sql_client(
            self.client.clone(),
            self.db_name.clone(),
            request.name,
            request.namespace_path,
            identifier,
            version,
            self.sql_client.clone(),
        ));
        // A query node may still cache the table this one replaced. Ask for a time,
        // not a version, because a table that was dropped can start over at 1.
        table.checkout_latest().await?;
        Ok(table)
    }

    async fn clone_table(&self, request: CloneTableRequest) -> Result<Arc<dyn BaseTable>> {
        if request.namespace_client.is_some() {
            return Err(Error::NotSupported {
                message:
                    "namespace_client is not supported for table cloning in LanceDB Enterprise"
                        .to_string(),
            });
        }
        if request.source_version.is_some() && request.source_tag.is_some() {
            return Err(Error::InvalidInput {
                message: "Cannot specify both source_version and source_tag".to_string(),
            });
        }
        let table_identifier =
            build_table_identifier(&request.target_table_name, &request.target_namespace_path)?;

        let remote_request = RemoteCloneTableRequest {
            source_location: request.source_uri,
            source_version: request.source_version,
            source_tag: request.source_tag,
            is_shallow: Some(request.is_shallow),
        };

        let mut req = self
            .client
            .post(&format!("/v1/table/{}/clone", table_identifier))
            .json(&remote_request);
        if request.exist_ok {
            req = req.query(&[("exist_ok", true)]);
        }

        let (request_id, rsp) = self.client.send(req).await?;

        let status = rsp.status();
        if status != StatusCode::OK {
            let body = rsp.text().await.err_to_http(request_id.clone())?;
            return Err(crate::Error::Http {
                source: format!("Failed to clone table: {}", body).into(),
                request_id,
                status_code: Some(status),
            });
        }

        let version = parse_server_version(&request_id, &rsp)?;
        let table = Arc::new(RemoteTable::new_with_sql_client(
            self.client.clone(),
            self.db_name.clone(),
            request.target_table_name,
            request.target_namespace_path,
            table_identifier,
            version,
            self.sql_client.clone(),
        ));
        // As in `create_table`: the target name may have held another table.
        table.checkout_latest().await?;
        Ok(table)
    }

    async fn open_table(&self, request: OpenTableRequest) -> Result<Arc<dyn BaseTable>> {
        // Validate options before sending HTTP.
        for (option, provided) in [
            ("index_cache_size", request.index_cache_size.is_some()),
            (
                "lance_read_params (including storage_options)",
                request.lance_read_params.is_some(),
            ),
            ("location", request.location.is_some()),
            ("namespace_client", request.namespace_client.is_some()),
            ("managed_versioning", request.managed_versioning.is_some()),
        ] {
            if provided {
                return Err(Error::NotSupported {
                    message: format!(
                        "{option} is not supported for table access in LanceDB Enterprise"
                    ),
                });
            }
        }
        let identifier = build_table_identifier(&request.name, &request.namespace_path)?;

        // Check existence and seed each new handle with the live server's
        // capabilities and table metadata. Checkout and freshness are per handle.
        // The Lance Namespace REST adapter requires a JSON body for describe.
        let req = self
            .client
            .post(&format!("/v1/table/{}/describe/", identifier))
            .header(CONTENT_TYPE, "application/json")
            .body("{}");
        let (request_id, rsp) = self.client.send_with_retry(req, None, true).await?;
        let rsp = RemoteTable::<S>::handle_table_not_found(&request.name, rsp, &request_id).await?;
        let rsp = self.client.check_response(&request_id, rsp).await?;
        let version = parse_server_version(&request_id, &rsp)?;
        let table = Arc::new(RemoteTable::new_with_sql_client(
            self.client.clone(),
            self.db_name.clone(),
            request.name,
            request.namespace_path,
            identifier,
            version,
            self.sql_client.clone(),
        ));
        table.seed_from_describe_headers(rsp.headers());
        // Drain even an unparsable body so the HTTP connection can be reused.
        if let Ok(body) = rsp.text().await {
            table.seed_schema(&body);
        }
        Ok(table)
    }

    async fn open_table_with_base_store_params(
        &self,
        request: OpenTableRequest,
        base_store_params: HashMap<String, StorageParams>,
    ) -> Result<Arc<dyn BaseTable>> {
        if !base_store_params.is_empty() {
            return Err(Error::NotSupported {
                message:
                    "base_store_params is not supported for table access in LanceDB Enterprise"
                        .to_string(),
            });
        }
        self.open_table(request).await
    }

    async fn rename_table(
        &self,
        current_name: &str,
        new_name: &str,
        cur_namespace_path: &[String],
        new_namespace_path: &[String],
    ) -> Result<()> {
        let current_identifier = build_table_identifier(current_name, cur_namespace_path)?;

        let mut body = serde_json::json!({ "new_table_name": new_name });
        if new_namespace_path != cur_namespace_path {
            body["new_namespace"] = serde_json::Value::Array(
                new_namespace_path
                    .iter()
                    .map(|s| serde_json::Value::String(s.clone()))
                    .collect(),
            );
        }
        let req = self
            .client
            .post(&format!("/v1/table/{}/rename/", current_identifier))
            .json(&body);
        let (request_id, resp) = self.client.send(req).await?;
        self.client.check_response(&request_id, resp).await?;
        Ok(())
    }

    async fn drop_table(&self, name: &str, namespace_path: &[String]) -> Result<()> {
        self.submit_drop_table(name, namespace_path)
            .await
            .map(|_| ())
    }

    async fn drop_table_async(&self, name: &str, namespace_path: &[String]) -> Result<Job> {
        let (request_id, response) = self.submit_drop_table(name, namespace_path).await?;
        let status = response.status();
        let body = response.text().await.err_to_http(request_id.clone())?;
        let job_id = extract_job_id(&body);
        Ok(match job_id {
            Some(job_id) => Job::new(Box::new(RemoteJob::new(self.client.clone(), job_id))),
            None if status == StatusCode::ACCEPTED => {
                return Err(Error::Http {
                    source: "asynchronous drop-table response did not contain a valid job_id"
                        .into(),
                    request_id,
                    status_code: Some(status),
                });
            }
            None => Job::new_done(),
        })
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

    async fn list_namespaces(
        &self,
        request: ListNamespacesRequest,
    ) -> Result<ListNamespacesResponse> {
        let namespace_parts = request.id.as_deref().unwrap_or(&[]);
        let namespace_id = self.namespace_identifier(namespace_parts)?;
        let mut req = self
            .client
            .get(&format!("/v1/namespace/{}/list", namespace_id));
        if let Some(limit) = request.limit {
            req = req.query(&[("limit", limit)]);
        }
        if let Some(ref page_token) = request.page_token {
            req = req.query(&[("page_token", page_token)]);
        }

        let (request_id, resp) = self.client.send(req).await?;
        let resp = self.client.check_response(&request_id, resp).await?;

        resp.json().await.err_to_http(request_id)
    }

    async fn create_namespace(
        &self,
        request: CreateNamespaceRequest,
    ) -> Result<CreateNamespaceResponse> {
        let namespace_parts = request.id.as_deref().unwrap_or(&[]);
        let namespace_id = self.namespace_identifier(namespace_parts)?;
        let mut req = self
            .client
            .post(&format!("/v1/namespace/{}/create", namespace_id));

        // Build request body with mode and properties if present
        #[derive(serde::Serialize)]
        struct CreateNamespaceRequestBody {
            #[serde(skip_serializing_if = "Option::is_none")]
            mode: Option<String>,
            #[serde(skip_serializing_if = "Option::is_none")]
            properties: Option<HashMap<String, String>>,
        }

        let body = CreateNamespaceRequestBody {
            mode: request.mode,
            properties: request.properties,
        };

        req = req.json(&body);
        let (request_id, resp) = self.client.send(req).await?;
        let resp = self.client.check_response(&request_id, resp).await?;

        if resp.status() == StatusCode::NO_CONTENT {
            return Ok(CreateNamespaceResponse::default());
        }
        resp.json().await.err_to_http(request_id)
    }

    async fn drop_namespace(&self, request: DropNamespaceRequest) -> Result<DropNamespaceResponse> {
        let namespace_parts = request.id.as_deref().unwrap_or(&[]);
        let namespace_id = self.namespace_identifier(namespace_parts)?;
        let mut req = self
            .client
            .post(&format!("/v1/namespace/{}/drop", namespace_id));

        // Build request body with mode and behavior if present
        #[derive(serde::Serialize)]
        struct DropNamespaceRequestBody {
            #[serde(skip_serializing_if = "Option::is_none")]
            mode: Option<String>,
            #[serde(skip_serializing_if = "Option::is_none")]
            behavior: Option<String>,
        }

        let body = DropNamespaceRequestBody {
            mode: request.mode,
            behavior: request.behavior,
        };

        req = req.json(&body);
        let (request_id, resp) = self.client.send(req).await?;
        let resp = self.client.check_response(&request_id, resp).await?;

        if resp.status() == StatusCode::NO_CONTENT {
            return Ok(DropNamespaceResponse::default());
        }
        resp.json().await.err_to_http(request_id)
    }

    async fn describe_namespace(
        &self,
        request: DescribeNamespaceRequest,
    ) -> Result<DescribeNamespaceResponse> {
        let namespace_parts = request.id.as_deref().unwrap_or(&[]);
        let namespace_id = self.namespace_identifier(namespace_parts)?;
        let req = self
            .client
            .post(&format!("/v1/namespace/{}/describe", namespace_id))
            .json(&DescribeNamespaceRequest::default());

        let (request_id, resp) = self.client.send(req).await?;
        let resp = self.client.check_response(&request_id, resp).await?;

        resp.json().await.err_to_http(request_id)
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn namespace_client(&self) -> Result<Arc<dyn lance_namespace::LanceNamespace>> {
        // Create a RestNamespace pointing to the same remote host with the same authentication headers
        let mut builder = lance_namespace_impls::RestNamespaceBuilder::new(self.client.host())
            .delimiter(ID_DELIMITER)
            .headers(self.namespace_headers.clone());

        if let Some(context_provider) = &self.namespace_context_provider {
            builder = builder.context_provider(Arc::clone(context_provider));
        }

        // Apply mTLS configuration if present
        if let Some(tls_config) = &self.tls_config {
            if let Some(cert_file) = &tls_config.cert_file {
                builder = builder.cert_file(cert_file);
            }
            if let Some(key_file) = &tls_config.key_file {
                builder = builder.key_file(key_file);
            }
            if let Some(ssl_ca_cert) = &tls_config.ssl_ca_cert {
                builder = builder.ssl_ca_cert(ssl_ca_cert);
            }
            builder = builder.assert_hostname(tls_config.assert_hostname);
        }

        let namespace = builder.build();
        Ok(Arc::new(namespace) as Arc<dyn lance_namespace::LanceNamespace>)
    }

    async fn namespace_client_config(&self) -> Result<(String, HashMap<String, String>)> {
        if self.namespace_context_provider.is_some() {
            return Err(Error::NotSupported {
                message:
                    "Cannot export a namespace client config when dynamic headers are configured; use LanceDB connection namespace methods instead"
                        .to_string(),
            });
        }

        let mut properties = HashMap::new();
        properties.insert("uri".to_string(), self.client.host().to_string());
        properties.insert("delimiter".to_string(), ID_DELIMITER.to_string());
        for (key, value) in &self.namespace_headers {
            properties.insert(format!("header.{}", key), value.clone());
        }
        // Add TLS configuration if present
        if let Some(tls_config) = &self.tls_config {
            if let Some(cert_file) = &tls_config.cert_file {
                properties.insert("tls.cert_file".to_string(), cert_file.clone());
            }
            if let Some(key_file) = &tls_config.key_file {
                properties.insert("tls.key_file".to_string(), key_file.clone());
            }
            if let Some(ssl_ca_cert) = &tls_config.ssl_ca_cert {
                properties.insert("tls.ssl_ca_cert".to_string(), ssl_ca_cert.clone());
            }
            properties.insert(
                "tls.assert_hostname".to_string(),
                tls_config.assert_hostname.to_string(),
            );
        }
        Ok(("rest".to_string(), properties))
    }
}

/// RemoteOptions contains a subset of StorageOptions that are compatible with Remote LanceDB connections
#[derive(Clone, Debug, Default)]
pub struct RemoteOptions(pub HashMap<String, String>);

impl RemoteOptions {
    pub fn new(options: HashMap<String, String>) -> Self {
        Self(options)
    }
}

impl From<StorageOptions> for RemoteOptions {
    fn from(options: StorageOptions) -> Self {
        let supported_opts = vec!["account_name", "azure_storage_account_name"];
        let mut filtered = HashMap::new();
        for opt in supported_opts {
            if let Some(v) = options.0.get(opt) {
                filtered.insert(opt.to_string(), v.clone());
            }
        }
        Self::new(filtered)
    }
}

#[cfg(test)]
mod tests {
    use super::NamespaceHeaderProviderContext;
    use crate::listing::{Listing, ListingOptions};
    use futures::TryStreamExt;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, OnceLock};

    use arrow_array::{Int32Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use lance_namespace::error::ErrorCode;
    use lance_namespace_impls::{DynamicContextProvider, OperationInfo};
    use rstest::rstest;

    use crate::connection::ConnectBuilder;
    use crate::database::{Database, JobListFilter, JobListState};
    use crate::error::{JobFailure, RemoteErrorMetadata, RemoteResourceIdentity};
    use crate::graph::{EdgeTable, Endpoint, NodeTable, PropertyGraphDefinition};
    use crate::materialized_view::CreateMaterializedViewRequest;
    use crate::{
        Connection, Error,
        database::CreateTableMode,
        job::JobEventsRequest,
        remote::{ARROW_STREAM_CONTENT_TYPE, ClientConfig, HeaderProvider, JSON_CONTENT_TYPE},
    };

    #[test]
    fn catalog_helpers_unwrap_only_a_named_resource_job_failure() {
        let job_failed = |source: Error| Error::JobFailed {
            job_id: Some("job-1".into()),
            failure: Box::new(JobFailure {
                sql_job_id: Some("job-1".into()),
                source: Some(Arc::new(source)),
                ..Default::default()
            }),
        };

        for (kind, name) in [
            ("function", "missing"),
            ("namespace", "missing_ns"),
            ("secret", "missing_secret"),
        ] {
            let resource = RemoteResourceIdentity::new(kind, name, vec!["ns".into()]);
            let sql = Error::Sql {
                message: format!("{kind} '{name}' was not found"),
                request_id: "worker-request".into(),
                grpc_code: 5,
                metadata: Box::new(RemoteErrorMetadata {
                    error_code: Some("not_found".into()),
                    job_id: Some("job-1".into()),
                    resource: Some(resource.clone()),
                    ..Default::default()
                }),
            };
            let Error::Sql { metadata, .. } = super::direct_catalog_resource_error(job_failed(sql))
            else {
                panic!("catalog helper must surface the {kind} resource failure");
            };
            assert_eq!(metadata.resource, Some(resource));
        }

        let generic = Error::Sql {
            message: "query failed".into(),
            request_id: "worker-request".into(),
            grpc_code: 3,
            metadata: Box::new(RemoteErrorMetadata::default()),
        };
        assert!(matches!(
            super::direct_catalog_resource_error(job_failed(generic)),
            Error::JobFailed { .. }
        ));
    }

    #[tokio::test]
    async fn test_catalog_namespace_identifier_validates_all_namespace_components() {
        let mut db = super::RemoteDatabase::new_mock(|_| -> http::Response<String> {
            panic!("identifier validation must not send a request")
        });
        db.is_catalog_root = true;

        for (path, expected) in [
            (vec![], "$"),
            (vec!["team/search"], "team%2Fsearch"),
            (vec!["team/search", "ns"], "team%2Fsearch$ns"),
            (vec!["team/search", "ns", "child"], "team%2Fsearch$ns$child"),
        ] {
            let path = path.into_iter().map(String::from).collect::<Vec<_>>();
            assert_eq!(db.namespace_identifier(&path).unwrap(), expected);
        }

        for path in [
            vec!["../search"],
            vec!["team/search", "bad/name"],
            vec!["team/search", "ns", "bad/name"],
            vec!["team/search", "public", "child"],
        ] {
            let path = path.into_iter().map(String::from).collect::<Vec<_>>();
            assert!(
                matches!(
                    db.namespace_identifier(&path),
                    Err(Error::InvalidInput { .. })
                ),
                "accepted {path:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_retries() {
        // We'll record the request_id here, to check it matches the one in the error.
        let seen_request_id = Arc::new(OnceLock::new());
        let seen_request_id_ref = seen_request_id.clone();
        let conn = Connection::new_with_handler(move |request| {
            // Request id should be the same on each retry.
            let request_id = request.headers()["x-request-id"]
                .to_str()
                .unwrap()
                .to_string();
            let seen_id = seen_request_id_ref.get_or_init(|| request_id.clone());
            assert_eq!(&request_id, seen_id);

            http::Response::builder()
                .status(500)
                .body("internal server error")
                .unwrap()
        });
        let result = conn.table_names().execute().await;
        if let Err(Error::Retry {
            request_id,
            request_failures,
            max_request_failures,
            source,
            ..
        }) = result
        {
            let expected_id = seen_request_id.get().unwrap();
            assert_eq!(&request_id, expected_id);
            assert_eq!(request_failures, max_request_failures);
            assert!(
                source.to_string().contains("internal server error"),
                "source: {:?}",
                source
            );
        } else {
            panic!("unexpected result: {:?}", result);
        };
    }

    #[tokio::test]
    async fn test_table_names() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::GET);
            assert_eq!(request.url().path(), "/v1/table/");
            assert_eq!(request.url().query(), None);

            http::Response::builder()
                .status(200)
                .body(r#"{"tables": ["table1", "table2"]}"#)
                .unwrap()
        });
        let names = conn.table_names().execute().await.unwrap();
        assert_eq!(names, vec!["table1", "table2"]);
    }

    #[tokio::test]
    async fn test_table_names_prefix_stops_early_and_filters_namespace() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        // 1. Flat route stops paging once table names pass the prefix range.
        let requests = Arc::new(AtomicUsize::new(0));
        let requests_clone = requests.clone();
        let conn = Connection::new_with_handler(move |request| {
            let call = requests_clone.fetch_add(1, Ordering::SeqCst);
            assert_eq!(request.url().path(), "/v1/table/");
            let body = match call {
                0 => r#"{"tables": ["alpha", "beta"], "page_token": "p2"}"#,
                1 => r#"{"tables": ["prod_a", "prod_b", "staging_a"], "page_token": "p3"}"#,
                other => {
                    panic!("unexpected page request #{other}: should stop after passing prefix")
                }
            };
            http::Response::builder().status(200).body(body).unwrap()
        });
        let names = conn
            .table_names()
            .prefix("prod_")
            .limit(10)
            .execute()
            .await
            .unwrap();
        assert_eq!(names, vec!["prod_a", "prod_b"]);
        assert_eq!(requests.load(Ordering::SeqCst), 2);

        // 2. start_after past prefix range makes zero HTTP calls.
        let zero_requests = Arc::new(AtomicUsize::new(0));
        let zero_clone = zero_requests.clone();
        let conn = Connection::new_with_handler(move |_request| -> http::Response<&'static str> {
            zero_clone.fetch_add(1, Ordering::SeqCst);
            panic!("should not issue HTTP request when start_after is past prefix");
        });
        let names = conn
            .table_names()
            .prefix("prod_")
            .start_after("staging_a")
            .execute()
            .await
            .unwrap();
        assert!(names.is_empty());
        assert_eq!(zero_requests.load(Ordering::SeqCst), 0);

        // 3. Namespace route filters and respects start_after + limit.
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.url().path(), "/v1/namespace/ns1/table/list");
            http::Response::builder()
                .status(200)
                .body(r#"{"tables": ["zeta", "prod_c", "prod_a", "prod_b", "alpha"]}"#)
                .unwrap()
        });
        let names = conn
            .table_names()
            .namespace(vec!["ns1".into()])
            .prefix("prod_")
            .start_after("prod_a")
            .limit(1)
            .execute()
            .await
            .unwrap();
        assert_eq!(names, vec!["prod_b"]);
    }

    #[rstest::rstest]
    #[case(None, None)]
    #[case(Some("t009"), None)]
    #[case(None, Some(200))]
    #[case(Some("t009"), Some(15))]
    #[tokio::test]
    async fn test_table_names_follows_server_pages(
        #[case] start_after: Option<&str>,
        #[case] limit: Option<u32>,
    ) {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::GET);
            assert_eq!(request.url().path(), "/v1/table/");
            let query: HashMap<_, _> = request.url().query_pairs().collect();
            let start = query
                .get("page_token")
                .map(|token| token[1..4].parse::<usize>().unwrap() + 1)
                .unwrap_or(0);
            let limit = query
                .get("limit")
                .map(|limit| limit.parse::<usize>().unwrap())
                .unwrap_or(10);
            // A server may return a short page even when more tables remain.
            let end = (start + limit.min(10)).min(130);
            let tables: Vec<_> = (start..end).map(|i| format!("t{i:03}")).collect();
            let page_token = (end < 130).then(|| format!("t{:03}.lance/", end - 1));
            http::Response::builder()
                .status(200)
                .body(serde_json::json!({"tables": tables, "page_token": page_token}).to_string())
                .unwrap()
        });
        let mut op = conn.table_names();
        if let Some(start_after) = start_after {
            op = op.start_after(start_after);
        }
        if let Some(limit) = limit {
            op = op.limit(limit);
        }
        let start = if start_after.is_some() { 10 } else { 0 };
        let end = limit.map(|limit| (start + limit).min(130)).unwrap_or(130);
        let expected: Vec<_> = (start..end).map(|i| format!("t{i:03}")).collect();
        assert_eq!(op.execute().await.unwrap(), expected);
    }

    #[rstest::rstest]
    #[case(vec![])]
    #[case(vec!["ns".to_string()])]
    #[tokio::test]
    async fn test_table_listing_zero_limit_never_sends_a_request(#[case] namespace: Vec<String>) {
        let conn = Connection::new_with_handler(|_| -> http::Response<String> {
            panic!("a zero limit must not be sent to the server")
        });
        assert!(
            conn.table_names()
                .namespace(namespace.clone())
                .limit(0)
                .execute()
                .await
                .unwrap()
                .is_empty()
        );
        let mut listing = conn.list_tables(&namespace, ListingOptions::default().page_limit(0));
        assert!(listing.next_page().await.is_err());
    }

    #[rstest::rstest]
    #[case(vec![], "/v1/namespace/$/table/list")]
    #[case(vec!["ns".to_string()], "/v1/namespace/ns/table/list")]
    #[tokio::test]
    async fn test_list_tables_default_page_size(
        #[case] namespace: Vec<String>,
        #[case] path: &'static str,
    ) {
        let conn = Connection::new_with_handler(move |request| {
            assert_eq!(request.url().path(), path);
            let query: HashMap<_, _> = request.url().query_pairs().collect();
            assert_eq!(query.get("limit").map(|limit| limit.as_ref()), Some("100"));
            let start = match query.get("page_token") {
                None => 0,
                Some(token) => {
                    assert_eq!(token, "opaque-token");
                    100
                }
            };
            let end = (start + 100).min(130);
            let tables: Vec<_> = (start..end).map(|i| format!("t{i:03}")).collect();
            http::Response::builder()
                .status(200)
                .body(
                    serde_json::json!({
                        "tables": tables,
                        "page_token": (end < 130).then_some("opaque-token")
                    })
                    .to_string(),
                )
                .unwrap()
        });
        let mut first_listing = conn.list_tables(&namespace, ListingOptions::default());
        let first = first_listing.next_page().await.unwrap().unwrap();
        assert_eq!(first.items.len(), 100);
        assert_eq!(first.page_token.as_deref(), Some("opaque-token"));
        let mut second_listing = conn.list_tables(
            &namespace,
            ListingOptions::default().page_token(first.page_token.unwrap()),
        );
        let second = second_listing.next_page().await.unwrap().unwrap();
        let expected: Vec<_> = (100..130).map(|i| format!("t{i:03}")).collect();
        assert_eq!(second.items, expected);
        assert!(second.page_token.is_none());
    }

    #[tokio::test]
    async fn test_table_names_in_a_namespace_never_invents_a_page_token() {
        // The namespace route's token belongs to the store, so `table_names` cannot build one
        // from `start_after`. It walks the namespace on the server's own tokens and applies the
        // name semantics itself, which is what keeps it working either side of the change.
        let page = Arc::new(AtomicUsize::new(0));
        let conn = Connection::new_with_handler(move |request| {
            assert_eq!(request.url().path(), "/v1/namespace/ns/table/list");
            let query = request.url().query().unwrap_or("");
            assert!(
                !query.contains("page_token=users"),
                "a table name must never be sent as a page token: {query}"
            );
            match page.fetch_add(1, Ordering::SeqCst) {
                0 => {
                    assert!(
                        !query.contains("page_token"),
                        "the walk starts with no token"
                    );
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"tables": ["users", "orders"], "page_token": "opaque-1"}"#)
                        .unwrap()
                }
                _ => {
                    assert!(query.contains("page_token=opaque-1"));
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"tables": ["widgets"]}"#)
                        .unwrap()
                }
            }
        });

        let names = conn
            .table_names()
            .namespace(vec!["ns".to_string()])
            .start_after("users")
            .execute()
            .await
            .unwrap();
        // Name order, resumed after "users": "orders" sorts before it and is dropped.
        assert_eq!(names, vec!["widgets"]);
    }

    #[rstest::rstest]
    #[case(vec![])]
    #[case(vec!["ns".to_string()])]
    #[tokio::test]
    async fn test_table_names_stops_on_a_repeated_token(#[case] namespace: Vec<String>) {
        // A server that handed back the token it was given would never finish the walk.
        let conn = Connection::new_with_handler(|_request| {
            http::Response::builder()
                .status(200)
                .body(r#"{"tables": ["a"], "page_token": "same"}"#)
                .unwrap()
        });

        let names = conn
            .table_names()
            .namespace(namespace)
            .execute()
            .await
            .unwrap();
        // The guard bounds the walk instead of letting it run forever. The repeat is the
        // server breaking the token contract and is not papered over here.
        assert_eq!(names, vec!["a", "a"]);
    }

    #[rstest::rstest]
    #[case(vec![])]
    #[case(vec!["ns".to_string()])]
    #[tokio::test]
    async fn test_table_names_stops_on_a_multi_step_token_cycle(#[case] namespace: Vec<String>) {
        // A server cycling tok-a -> tok-b -> tok-a must terminate instead of looping forever.
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_handler = calls.clone();
        let conn = Connection::new_with_handler(move |request| {
            let step = calls_for_handler.fetch_add(1, Ordering::SeqCst);
            let token = request
                .url()
                .query_pairs()
                .find(|(k, _)| k == "page_token")
                .map(|(_, v)| v.into_owned());
            let body = match (step, token.as_deref()) {
                (0, None) => r#"{"tables": ["a"], "page_token": "tok-a"}"#,
                (1, Some("tok-a")) => r#"{"tables": ["b"], "page_token": "tok-b"}"#,
                (2, Some("tok-b")) => r#"{"tables": ["c"], "page_token": "tok-a"}"#,
                other => panic!("unexpected pagination step: {other:?}"),
            };
            http::Response::builder().status(200).body(body).unwrap()
        });

        let names = conn
            .table_names()
            .namespace(namespace)
            .execute()
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert_eq!(names, vec!["a", "b", "c"]);
    }

    #[rstest::rstest]
    #[case(vec![])]
    #[case(vec!["ns".to_string()])]
    #[tokio::test]
    async fn test_table_names_stops_on_an_empty_token(#[case] namespace: Vec<String>) {
        // An empty token ends the listing. Sending it back would ask a server that reads it
        // as "start from the beginning" for the first page a second time, and every name on
        // that page would be collected twice.
        let requests = Arc::new(AtomicUsize::new(0));
        let seen = requests.clone();
        let conn = Connection::new_with_handler(move |request| {
            seen.fetch_add(1, Ordering::SeqCst);
            assert!(
                !request.url().query().unwrap_or("").contains("page_token"),
                "an empty token must never be sent back"
            );
            http::Response::builder()
                .status(200)
                .body(r#"{"tables": ["a"], "page_token": ""}"#)
                .unwrap()
        });

        let names = conn
            .table_names()
            .namespace(namespace)
            .execute()
            .await
            .unwrap();
        assert_eq!(names, vec!["a"]);
        assert_eq!(requests.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_table_names_pagination() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::GET);
            assert_eq!(request.url().path(), "/v1/table/");
            assert!(request.url().query().unwrap().contains("limit=2"));
            assert!(request.url().query().unwrap().contains("page_token=table2"));

            http::Response::builder()
                .status(200)
                .body(r#"{"tables": ["table3", "table4"], "page_token": "token"}"#)
                .unwrap()
        });
        let names = conn
            .table_names()
            .start_after("table2")
            .limit(2)
            .execute()
            .await
            .unwrap();
        assert_eq!(names, vec!["table3", "table4"]);
    }

    #[tokio::test]
    async fn test_open_table() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/table/table1/describe/");
            assert_eq!(request.url().query(), None);

            http::Response::builder()
                .status(200)
                .body(r#"{"table": "table1"}"#)
                .unwrap()
        });
        let table = conn.open_table("table1").execute().await.unwrap();
        assert_eq!(table.name(), "table1");

        // Per-table storage options must not be silently ignored.
        let result = conn
            .open_table("table1")
            .storage_option("key", "value")
            .execute()
            .await;
        assert!(matches!(result, Err(Error::NotSupported { message })
            if message.contains("storage_options")));
    }

    #[tokio::test]
    async fn test_open_table_rechecks_existence_on_every_open() {
        let describe_calls = Arc::new(AtomicUsize::new(0));
        let calls = describe_calls.clone();
        let db = super::RemoteDatabase::new_mock(move |request| {
            assert_eq!(request.url().path(), "/v1/table/table1/describe/");
            match calls.fetch_add(1, Ordering::SeqCst) {
                0 => http::Response::builder()
                    .status(200)
                    .body(r#"{"version": 1}"#.to_string())
                    .unwrap(),
                1 => http::Response::builder()
                    .status(404)
                    .body("table not found".to_string())
                    .unwrap(),
                call => panic!("unexpected describe call: {call}"),
            }
        });
        let conn = Connection::new(
            Arc::new(db),
            Arc::new(crate::embeddings::MemoryRegistry::new()),
        );

        conn.open_table("table1").execute().await.unwrap();
        let result = conn.open_table("table1").execute().await;

        assert!(matches!(result, Err(Error::TableNotFound { .. })));
        assert_eq!(describe_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_open_table_checkout_is_independent_per_handle() {
        let latest = Arc::new(AtomicUsize::new(2));
        let current = latest.clone();
        let db = super::RemoteDatabase::new_mock(move |request| {
            let body = match request.url().path() {
                "/v1/table/table1/describe/" => {
                    let requested_version = request
                        .body()
                        .and_then(|body| body.as_bytes())
                        .and_then(|body| serde_json::from_slice::<serde_json::Value>(body).ok())
                        .and_then(|body| body["version"].as_u64());
                    let version =
                        requested_version.unwrap_or_else(|| current.load(Ordering::SeqCst) as u64);
                    serde_json::json!({
                        "version": version,
                        "schema": {"fields": [
                            {"name": "id", "type": {"type": "int32"}, "nullable": false}
                        ]}
                    })
                    .to_string()
                }
                "/v1/table/table1/insert/" => {
                    let version = current.fetch_add(1, Ordering::SeqCst) + 1;
                    serde_json::json!({"version": version}).to_string()
                }
                path => panic!("unexpected request path: {path}"),
            };
            http::Response::builder().status(200).body(body).unwrap()
        });
        let conn = Connection::new(
            Arc::new(db),
            Arc::new(crate::embeddings::MemoryRegistry::new()),
        );

        let writer = conn.open_table("table1").execute().await.unwrap();
        let reader = conn.open_table("table1").execute().await.unwrap();
        reader.checkout(1).await.unwrap();

        assert_eq!(reader.version().await.unwrap(), 1);
        assert_eq!(writer.version().await.unwrap(), 2);

        let data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![3]))],
        )
        .unwrap();
        assert_eq!(writer.add(data).execute().await.unwrap().version, 3);
        assert_eq!(writer.version().await.unwrap(), 3);
        assert_eq!(reader.version().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn test_open_table_repeated_opens_seed_schema_location_watermark_and_server_version() {
        use arrow_array::LargeBinaryArray;

        let schema = Arc::new(Schema::new(vec![Field::new(
            "image",
            DataType::LargeBinary,
            false,
        )]));
        let location = "s3://bucket/table1";
        let description = serde_json::json!({
            "version": 7,
            "schema": lance::arrow::json::JsonSchema::try_from(schema.as_ref()).unwrap(),
            "location": location,
        })
        .to_string();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(LargeBinaryArray::from(vec![Some(&b"data"[..])]))],
        )
        .unwrap();
        let mut ipc = Vec::new();
        {
            let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut ipc, &schema).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }

        let describe_calls = Arc::new(AtomicUsize::new(0));
        let counted = describe_calls.clone();
        let conn = Connection::new_with_handler(move |request| {
            let mut response = http::Response::builder().status(200);
            let body = match request.url().path() {
                "/v1/table/" => {
                    response = response.header("phalanx-version", "0.1.0");
                    br#"{"tables":["table1"]}"#.to_vec()
                }
                "/v1/table/table1/describe/" => {
                    let version = if counted.fetch_add(1, Ordering::SeqCst) == 0 {
                        "0.1.0"
                    } else {
                        "0.5.0"
                    };
                    response = response.header("phalanx-version", version);
                    description.as_bytes().to_vec()
                }
                "/v1/table/table1/count_rows/" => {
                    assert_eq!(request.headers()["x-lancedb-min-read-version"], "7");
                    b"1".to_vec()
                }
                "/v1/table/table1/fetch_blobs/" => {
                    response =
                        response.header(reqwest::header::CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE);
                    ipc.clone()
                }
                path => panic!("unexpected path: {path}"),
            };
            response.body(body).unwrap()
        });

        assert_eq!(conn.table_names().execute().await.unwrap(), ["table1"]);
        let first = conn.open_table("table1").execute().await.unwrap();
        let second = conn.open_table("table1").execute().await.unwrap();
        for table in [&first, &second] {
            assert_eq!(table.schema().await.unwrap(), schema);
            assert_eq!(table.uri().await.unwrap(), location);
            assert_eq!(table.count_rows(None).await.unwrap(), 1);
        }
        assert!(matches!(
            first.fetch_blobs("image", &[0]).await,
            Err(Error::NotSupported { .. })
        ));
        assert_eq!(
            second.fetch_blobs("image", &[0]).await.unwrap().value(0),
            b"data"
        );
        assert_eq!(describe_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_open_table_reuses_http11_keep_alive_connection() {
        use std::time::Duration;
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        const VALID: &[u8] = br#"{"version":7,"schema":{"fields":[
            {"name":"id","type":{"type":"int64"},"nullable":false}]}}"#;
        const INVALID: &[u8] = br#"{"table":"table1"}"#;
        const PADDING: &[u8] = &[b' '; 64 * 1024];

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let db = super::RemoteDatabase::try_new(
            "db://test",
            "fake",
            "us-east-1",
            super::RemoteHostOverrides {
                rest: Some(format!("http://{}", listener.local_addr().unwrap())),
                sql: None,
            },
            ClientConfig::default(),
            Default::default(),
            None,
        )
        .unwrap();
        let conn = Connection::new(
            Arc::new(db),
            Arc::new(crate::embeddings::MemoryRegistry::new()),
        );

        let serve = async {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            let responses = async {
                for body in [VALID, VALID, INVALID, VALID] {
                    line.clear();
                    socket.read_line(&mut line).await.unwrap();
                    assert_eq!(line.trim_end(), "POST /v1/table/table1/describe/ HTTP/1.1");

                    let mut content_length = 0;
                    loop {
                        line.clear();
                        assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                        if line == "\r\n" {
                            break;
                        }
                        if let Some((name, value)) = line.split_once(':')
                            && name.eq_ignore_ascii_case("content-length")
                        {
                            content_length = value.trim().parse().unwrap();
                        }
                    }
                    let drained = tokio::io::copy(
                        &mut (&mut socket).take(content_length),
                        &mut tokio::io::sink(),
                    )
                    .await
                    .unwrap();
                    assert_eq!(drained, content_length);

                    let header = format!(
                        "HTTP/1.1 200 OK\r\nConnection: keep-alive\r\nContent-Length: {}\r\n\r\n",
                        body.len() + 2 * PADDING.len()
                    );
                    socket.write_all(header.as_bytes()).await.unwrap();
                    socket.flush().await.unwrap();
                    // The padding cannot fit in Hyper's read buffer.
                    socket.write_all(PADDING).await.unwrap();
                    socket.write_all(PADDING).await.unwrap();
                    socket.write_all(body).await.unwrap();
                }
            };
            tokio::select! {
                () = responses => {}
                _ = listener.accept() => panic!("opening the table created a second TCP connection"),
            }
        };
        let opens = async {
            for valid in [true, true, false, true] {
                let table = conn.open_table("table1").execute().await.unwrap();
                if valid {
                    assert_eq!(table.schema().await.unwrap().field(0).name(), "id");
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(serve, opens) })
            .await
            .expect("all four describe requests must complete on one connection");
    }

    #[tokio::test]
    async fn test_open_table_survives_a_describe_body_it_cannot_parse() {
        let conn = Connection::new_with_handler(|request| match request.url().path() {
            "/v1/table/table1/describe/" => http::Response::builder()
                .status(200)
                .header("x-lancedb-version", "7")
                .body(r#"{"table": "table1"}"#)
                .unwrap(),
            "/v1/table/table1/count_rows/" => {
                assert_eq!(request.headers()["x-lancedb-min-read-version"], "7");
                http::Response::builder().status(200).body("1").unwrap()
            }
            path => panic!("unexpected path: {path}"),
        });

        let table = conn.open_table("table1").execute().await.unwrap();

        assert_eq!(table.name(), "table1");
        assert_eq!(table.count_rows(None).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn test_open_table_branch_and_version() {
        let conn = Connection::new_with_handler(|request| {
            let body = if request.url().path() == "/v1/table/t/branches/list/" {
                // checkout_branch validates the branch exists via list_branches.
                r#"{"branches":{"exp":{"parentVersion":1,"createAt":1,"manifestSize":1}}}"#
            } else {
                // describe (table open + version/branch validation)
                r#"{"table": "t", "version": 2, "schema": {"fields": [
                    {"name": "a", "type": { "type": "int32" }, "nullable": false}
                ]}}"#
            };
            http::Response::builder().status(200).body(body).unwrap()
        });

        // version-only (and "main" + version) time-travel the main chain
        let v2 = conn.open_table("t").version(2).execute().await.unwrap();
        assert_eq!(v2.current_branch(), None);
        let main_v2 = conn
            .open_table("t")
            .branch("main")
            .version(2)
            .execute()
            .await
            .unwrap();
        assert_eq!(main_v2.current_branch(), None);

        // a non-main branch opens a handle scoped to that branch
        let exp = conn.open_table("t").branch("exp").execute().await.unwrap();
        assert_eq!(exp.current_branch(), Some("exp".to_string()));
        let exp_v2 = conn
            .open_table("t")
            .branch("exp")
            .version(2)
            .execute()
            .await
            .unwrap();
        assert_eq!(exp_v2.current_branch(), Some("exp".to_string()));
    }

    #[tokio::test]
    async fn test_open_table_not_found() {
        let conn = Connection::new_with_handler(|_| {
            http::Response::builder()
                .status(404)
                .body("table not found")
                .unwrap()
        });
        let result = conn.open_table("table1").execute().await;
        assert!(result.is_err());
        assert!(matches!(result, Err(crate::Error::TableNotFound { .. })));
    }

    #[tokio::test]
    async fn test_create_table() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/table/table1/create/");
            assert_eq!(
                request
                    .headers()
                    .get(reqwest::header::CONTENT_TYPE)
                    .unwrap(),
                ARROW_STREAM_CONTENT_TYPE.as_bytes()
            );

            http::Response::builder().status(200).body("").unwrap()
        });
        let data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let table = conn.create_table("table1", data).execute().await.unwrap();
        assert_eq!(table.name(), "table1");
    }

    /// The mock query node still caches the table or branch that had this name before. As
    /// with `checkout_latest`, only a time floor later than the call makes it refresh.
    #[rstest]
    #[tokio::test]
    async fn test_new_table_reads_skip_older_cached_table(
        #[values("create", "overwrite", "exist_ok", "empty", "clone", "branch")] operation: &str,
    ) {
        use lance::dataset::refs::Ref;

        let created_at = Arc::new(OnceLock::new());
        let floors = Arc::new(Mutex::new(Vec::new()));
        let seen = floors.clone();
        let conn = Connection::new_with_handler(move |request| {
            let body = match request.url().path() {
                "/v1/table/table1/describe/" => r#"{"version":1,"schema":{"fields":[]}}"#,
                "/v1/table/table1/create/"
                | "/v1/table/table1/clone"
                | "/v1/table/table1/branches/create/" => {
                    created_at.set(std::time::SystemTime::now()).unwrap();
                    ""
                }
                "/v1/table/table1/count_rows/" => {
                    let floor = request
                        .headers()
                        .get("x-lancedb-min-timestamp")
                        .map(|time| {
                            let time = chrono::DateTime::parse_from_rfc3339(time.to_str().unwrap());
                            std::time::SystemTime::from(time.unwrap())
                        });
                    seen.lock().unwrap().push(floor);
                    let refreshed = floor.is_some_and(|floor| floor >= *created_at.get().unwrap());
                    if refreshed { "1" } else { "3" }
                }
                path => panic!("unexpected request path: {path}"),
            };
            http::Response::builder().status(200).body(body).unwrap()
        });

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let data = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1]))])
            .unwrap();
        let create = |mode| conn.create_table("table1", data).mode(mode).execute();
        let table = match operation {
            "empty" => conn.create_empty_table("table1", schema).execute().await,
            "clone" => {
                conn.clone_table("table1", "s3://bucket/source")
                    .execute()
                    .await
            }
            "branch" => {
                let main = conn.open_table("table1").execute().await.unwrap();
                main.create_branch("exp", Ref::Version(None, None)).await
            }
            "overwrite" => create(CreateTableMode::Overwrite).await,
            "exist_ok" => create(CreateTableMode::exist_ok(|request| request)).await,
            _ => create(CreateTableMode::Create).await,
        }
        .unwrap();

        assert_eq!(table.count_rows(None).await.unwrap(), 1);
        assert_eq!(table.count_rows(None).await.unwrap(), 1);
        // A floor that moved with each read would make every read refresh.
        let floors = floors.lock().unwrap();
        assert_eq!(floors.len(), 2);
        assert_eq!(floors[0], floors[1]);
    }

    #[tokio::test]
    async fn test_create_table_rejects_nan_vectors_before_http() {
        use arrow_array::{FixedSizeListArray, Float32Array};

        let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = requests.clone();
        let conn = Connection::new_with_handler(move |_| {
            seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            http::Response::builder().status(200).body("").unwrap()
        });

        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("vec", DataType::FixedSizeList(item.clone(), 2), true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(
                    FixedSizeListArray::try_new(
                        item,
                        2,
                        Arc::new(Float32Array::from(vec![1.0, f32::NAN])),
                        None,
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();

        let err = conn
            .create_table("nan_tbl", batch.clone())
            .execute()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("NaN or null"));
        assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 0);

        conn.create_table("nan_tbl", batch)
            .keep_bad_vector_values()
            .execute()
            .await
            .unwrap();
        assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_create_table_over_budget_never_reaches_server() {
        use rand::{RngCore, SeedableRng, rngs::SmallRng};
        let mut bytes = vec![0u8; 8 * 1024 * 1024];
        SmallRng::seed_from_u64(42).fill_bytes(&mut bytes);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "payload",
                DataType::LargeBinary,
                true,
            )])),
            vec![Arc::new(arrow_array::LargeBinaryArray::from(vec![Some(
                bytes.as_slice(),
            )]))],
        )
        .unwrap();
        for overwrite in [false, true] {
            let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let seen = requests.clone();
            let conn = Connection::new_with_handler(move |_| {
                seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                http::Response::builder().status(200).body("").unwrap()
            });
            let input: Box<dyn arrow_array::RecordBatchReader + Send> =
                Box::new(arrow_array::RecordBatchIterator::new(
                    (0..34).map(|_| Ok(batch.clone())).collect::<Vec<_>>(),
                    batch.schema(),
                ));
            let mut create = conn.create_table("table1", input);
            if overwrite {
                create = create.mode(CreateTableMode::Overwrite);
            }
            let error = create.execute().await.unwrap_err();
            let message = error.to_string();
            assert!(message.contains("single-request budget"), "{message}");
            assert!(
                message.contains("schema=") && message.contains("progress=True"),
                "{message}"
            );
            // The same assertion covers a new half-table and damage to an
            // existing table under overwrite: neither mode sends a request.
            assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn test_create_table_slices_large_batches_in_one_atomic_request() {
        let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = requests.clone();
        let conn = Connection::new_with_handler(move |request| {
            seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let bytes = request.body().unwrap().as_bytes().unwrap();
            let batches =
                arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
                    .unwrap()
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .unwrap();
            assert!(batches.len() > 1);
            assert_eq!(
                batches.iter().map(|b| b.num_rows()).sum::<usize>(),
                4_000_000
            );
            http::Response::builder().status(200).body("").unwrap()
        });
        let input = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from_iter_values(0..4_000_000))],
        )
        .unwrap();
        conn.create_table("table1", input).execute().await.unwrap();
        assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_create_table_compacts_dictionary_slices_in_one_atomic_request() {
        use arrow_array::{Array, DictionaryArray, StringArray, cast::AsArray, types::Int32Type};
        use rand::{RngCore, SeedableRng, rngs::SmallRng};

        let mut bytes = vec![0; 128 * 72 * 1024];
        SmallRng::seed_from_u64(4977).fill_bytes(&mut bytes);
        let strings: Vec<String> = bytes
            .as_chunks::<{ 72 * 1024 }>()
            .0
            .iter()
            .map(|chunk| chunk.iter().map(|b| char::from(b'!' + b % 90)).collect())
            .collect();
        let mut batches = Vec::new();
        for values in [strings.clone(), strings.iter().rev().cloned().collect()] {
            let dict = DictionaryArray::<Int32Type>::new(
                Int32Array::from_iter_values(0..128),
                Arc::new(StringArray::from(values)),
            );
            let schema = Arc::new(Schema::new(vec![Field::new(
                "category",
                dict.data_type().clone(),
                false,
            )]));
            batches.push(RecordBatch::try_new(schema, vec![Arc::new(dict)]).unwrap());
        }
        let schema = batches[0].schema();
        let expected = strings
            .iter()
            .chain(strings.iter().rev())
            .cloned()
            .collect::<Vec<_>>();
        let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = requests.clone();
        let wire_schema = schema.clone();
        let conn = Connection::new_with_handler(move |request| {
            assert_eq!(request.url().path(), "/v1/table/table1/create/");
            seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let body = request.body().unwrap().as_bytes().unwrap();
            let reader =
                arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(body), None).unwrap();
            assert_eq!(reader.schema(), wire_schema);
            let batches = reader.collect::<std::result::Result<Vec<_>, _>>().unwrap();
            assert!(
                (2..=8).contains(&batches.len()),
                "dictionary produced {} encoding slices",
                batches.len()
            );
            let actual = batches
                .iter()
                .flat_map(|batch| {
                    let values = arrow_cast::cast(batch.column(0), &DataType::Utf8).unwrap();
                    values
                        .as_string::<i32>()
                        .iter()
                        .map(|s| s.unwrap().to_owned())
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            assert_eq!(actual, expected);
            assert!(body.len() < 2 * bytes.len() + 64 * 1024);
            http::Response::builder().status(200).body("").unwrap()
        });
        let input: Box<dyn arrow_array::RecordBatchReader + Send> = Box::new(
            arrow_array::RecordBatchIterator::new(batches.into_iter().map(Ok), schema),
        );
        conn.create_table("table1", input).execute().await.unwrap();
        assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_create_table_already_exists() {
        let conn = Connection::new_with_handler(|_| {
            http::Response::builder()
                .status(400)
                .body("table table1 already exists")
                .unwrap()
        });
        let data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let result = conn.create_table("table1", data).execute().await;
        assert!(result.is_err());
        assert!(
            matches!(result, Err(crate::Error::TableAlreadyExists { name }) if name == "table1")
        );
    }

    #[rstest]
    #[case("new_table_data_storage_version", "2.0")]
    #[case("new_table_enable_v2_manifest_paths", "false")]
    #[case("bogus_option_xyz", "1")]
    #[tokio::test]
    async fn test_create_rejects_local_storage_options(#[case] key: &str, #[case] value: &str) {
        let conn = Connection::new_with_handler(|_| -> http::Response<&'static str> {
            panic!("must not send a create request")
        });
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let data = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        for builder in [
            conn.create_table("table1", data),
            conn.create_empty_table("table1", schema),
        ] {
            let result = builder
                .mode(CreateTableMode::Overwrite)
                .storage_option(key, value)
                .execute()
                .await;
            assert!(matches!(result, Err(Error::NotSupported { message })
                if message.contains("write_options") && message.contains("LanceDB Enterprise")));
        }
    }

    #[tokio::test]
    async fn test_create_rejects_local_write_params_and_location() {
        let conn = Connection::new_with_handler(|_| -> http::Response<&'static str> {
            panic!("must not send a create request")
        });
        let schema = Arc::new(Schema::empty());
        for builder in [
            conn.create_empty_table("table1", schema.clone())
                .write_options(crate::table::WriteOptions {
                    lance_write_params: Some(lance::dataset::WriteParams::default()),
                }),
            conn.create_empty_table("table1", schema)
                .location("/tmp/elsewhere"),
        ] {
            assert!(matches!(
                builder.execute().await,
                Err(Error::NotSupported { .. })
            ));
        }
    }

    #[tokio::test]
    async fn test_create_rejects_blob_base_options_before_reading_input() {
        let conn = Connection::new_with_handler(|_| -> http::Response<&'static str> {
            panic!("must not send a create request")
        });
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let base = crate::BasePath::new(1, "s3://bucket/prefix".to_string(), None, false);

        let reads = Arc::new(AtomicUsize::new(0));
        let data: Box<dyn arrow_array::RecordBatchReader + Send> = Box::new(CountingReader {
            schema: schema.clone(),
            reads: reads.clone(),
        });
        let err = conn
            .create_table("table1", data)
            .initial_bases(vec![base])
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::NotSupported { ref message } if message.contains("initial_bases")),
            "got {err:?}"
        );
        assert_eq!(reads.load(Ordering::SeqCst), 0);

        let err = conn
            .create_empty_table("table1", schema)
            .allow_external_blob_outside_bases(true)
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::NotSupported { ref message } if message.contains("allow_external_blob_outside_bases")),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn test_create_accepts_empty_blob_base_options() {
        // Empty bases and the explicit opt-out are not customization: the remote
        // create must stay an ordinary request.
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.url().path(), "/v1/table/table1/create/");
            http::Response::builder().status(200).body("").unwrap()
        });
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let data = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        for builder in [
            conn.create_table("table1", data)
                .initial_bases(Vec::new())
                .allow_external_blob_outside_bases(false),
            conn.create_empty_table("table1", schema)
                .initial_bases(Vec::new())
                .allow_external_blob_outside_bases(false),
        ] {
            assert!(builder.execute().await.is_ok());
        }
    }

    struct CountingReader {
        schema: Arc<Schema>,
        reads: Arc<AtomicUsize>,
    }

    impl Iterator for CountingReader {
        type Item = Result<RecordBatch, arrow_schema::ArrowError>;

        fn next(&mut self) -> Option<Self::Item> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            None
        }
    }

    impl arrow_array::RecordBatchReader for CountingReader {
        fn schema(&self) -> arrow_schema::SchemaRef {
            self.schema.clone()
        }
    }

    #[rstest]
    #[tokio::test]
    async fn test_open_rejects_embedded_options_even_after_create(
        #[values(false, true)] after_create: bool,
    ) {
        let db = super::RemoteDatabase::new_mock(|request| {
            assert_eq!(request.url().path(), "/v1/table/table1/create/");
            http::Response::builder().status(200).body("").unwrap()
        });
        let conn = Connection::new(
            Arc::new(db),
            Arc::new(crate::embeddings::MemoryRegistry::new()),
        );
        if after_create {
            conn.create_empty_table("table1", Arc::new(Schema::empty()))
                .execute()
                .await
                .unwrap();
        }
        for (option, builder) in [
            (
                "index_cache_size",
                conn.open_table("table1").index_cache_size(10),
            ),
            (
                "storage_options",
                conn.open_table("table1").storage_option("x", "y"),
            ),
            ("location", conn.open_table("table1").location("/tmp/zzz")),
            (
                "managed_versioning",
                conn.open_table("table1").managed_versioning(false),
            ),
            (
                "lance_read_params",
                conn.open_table("table1")
                    .lance_read_params(Default::default()),
            ),
        ] {
            let result = builder.execute().await;
            assert!(matches!(result, Err(Error::NotSupported { message })
                if message.contains(option) && message.contains("LanceDB Enterprise")));
        }
    }

    #[tokio::test]
    async fn test_connect_rejects_local_options() {
        for (option, builder) in [
            (
                "manifest_enabled",
                ConnectBuilder::new("db://dev").manifest_enabled(true),
            ),
            (
                "namespace_client_properties",
                ConnectBuilder::new("db://dev").namespace_client_properties([("root", "/tmp/db")]),
            ),
        ] {
            let result = builder.api_key("fake").region("us-east-1").execute().await;
            assert!(matches!(result, Err(Error::NotSupported { message })
                if message.contains(option) && message.contains("LanceDB Enterprise")));
        }
    }

    #[rstest]
    #[case::matching(Field::new("a", DataType::Int32, false), true)]
    #[case::different_name(Field::new("x", DataType::Int32, false), false)]
    #[case::different_type(Field::new("a", DataType::Int64, false), false)]
    #[case::different_nullability(Field::new("a", DataType::Int32, true), false)]
    #[tokio::test]
    async fn test_create_table_exist_ok_validates_schema(
        #[case] existing_field: Field,
        #[case] matches: bool,
        #[values(false, true)] empty: bool,
        #[values(false, true)] previously_opened: bool,
    ) {
        let existing_schema = Schema::new(vec![existing_field]);
        let description = serde_json::json!({
            "version": 1,
            "schema": lance::arrow::json::JsonSchema::try_from(&existing_schema).unwrap(),
        })
        .to_string();
        let describe_calls = Arc::new(AtomicUsize::new(0));
        let calls = describe_calls.clone();
        let db = super::RemoteDatabase::new_mock(move |request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            match request.url().path() {
                "/v1/table/table1/create/" => {
                    assert_eq!(request.url().query(), Some("mode=exist_ok"));
                    http::Response::builder()
                        .status(400)
                        .body("Table table1 already exists".to_string())
                        .unwrap()
                }
                "/v1/table/table1/describe/" => {
                    calls.fetch_add(1, Ordering::SeqCst);
                    http::Response::builder()
                        .status(200)
                        .body(description.clone())
                        .unwrap()
                }
                path => panic!("unexpected path: {path}"),
            }
        });
        let conn = Connection::new(
            Arc::new(db),
            Arc::new(crate::embeddings::MemoryRegistry::new()),
        );
        if previously_opened {
            conn.open_table("table1").execute().await.unwrap();
        }

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let builder = if empty {
            conn.create_empty_table("table1", schema.clone())
        } else {
            let data = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            )
            .unwrap();
            conn.create_table("table1", data)
        };
        let result = builder
            .mode(CreateTableMode::exist_ok(|b| b))
            .execute()
            .await;
        if matches {
            let table = result.unwrap();
            assert_eq!(table.name(), "table1");
            assert_eq!(table.schema().await.unwrap(), schema);
        } else {
            assert!(matches!(result, Err(Error::Schema { message })
                if message == "Provided schema does not match existing table schema"));
        }
        assert_eq!(
            describe_calls.load(Ordering::SeqCst),
            1 + usize::from(previously_opened)
        );
    }

    /// Lance stores these types as a different Arrow type, which is what describe returns.
    #[rstest]
    #[case::non_nullable_list_item(
        DataType::new_fixed_size_list(DataType::Float32, 2, false),
        DataType::new_fixed_size_list(DataType::Float32, 2, true)
    )]
    #[case::renamed_list_item(
        DataType::FixedSizeList(Arc::new(Field::new("element", DataType::Float32, true)), 2),
        DataType::new_fixed_size_list(DataType::Float32, 2, true)
    )]
    #[case::string_view(DataType::Utf8View, DataType::Utf8)]
    #[tokio::test]
    async fn test_create_table_exist_ok_with_lance_normalized_type(
        #[case] requested_type: DataType,
        #[case] stored_type: DataType,
    ) {
        let stored_schema = Schema::new(vec![Field::new("x", stored_type, false)]);
        let description = serde_json::json!({
            "version": 1,
            "schema": lance::arrow::json::JsonSchema::try_from(&stored_schema).unwrap(),
        })
        .to_string();
        let db = super::RemoteDatabase::new_mock(move |request| {
            let (status, body) = match request.url().path() {
                "/v1/table/table1/create/" => (400, "Table table1 already exists".to_string()),
                "/v1/table/table1/describe/" => (200, description.clone()),
                path => panic!("unexpected path: {path}"),
            };
            http::Response::builder().status(status).body(body).unwrap()
        });
        let conn = Connection::new(
            Arc::new(db),
            Arc::new(crate::embeddings::MemoryRegistry::new()),
        );
        let open = |nullable| {
            let field = Field::new("x", requested_type.clone(), nullable);
            conn.create_empty_table("table1", Arc::new(Schema::new(vec![field])))
                .mode(CreateTableMode::exist_ok(|b| b))
                .execute()
        };

        let table = open(false).await.unwrap();
        assert_eq!(*table.schema().await.unwrap(), stored_schema);

        assert!(matches!(open(true).await, Err(Error::Schema { message })
            if message == "Provided schema does not match existing table schema"));
    }

    #[tokio::test]
    async fn test_create_table_exist_ok_with_legacy_blob_column() {
        let image = Field::new("image", DataType::LargeBinary, true);
        let legacy = image
            .clone()
            .with_metadata([("lance-encoding:blob".to_string(), "true".to_string())].into());
        let mut stored = lance::datatypes::Field::try_from(&legacy).unwrap();
        stored.promote_blob_v2().unwrap();
        let description = serde_json::json!({
            "version": 1,
            "schema": lance::arrow::json::JsonSchema::try_from(&Schema::new(vec![
                Field::from(&stored),
            ])).unwrap(),
        })
        .to_string();
        let db = super::RemoteDatabase::new_mock(move |request| {
            let (status, body) = match request.url().path() {
                "/v1/table/table1/create/" => (400, "Table table1 already exists".to_string()),
                "/v1/table/table1/describe/" => (200, description.clone()),
                path => panic!("unexpected path: {path}"),
            };
            http::Response::builder().status(status).body(body).unwrap()
        });
        let conn = Connection::new(
            Arc::new(db),
            Arc::new(crate::embeddings::MemoryRegistry::new()),
        );
        let open = |field| {
            conn.create_empty_table("table1", Arc::new(Schema::new(vec![field])))
                .mode(CreateTableMode::exist_ok(|b| b))
                .execute()
        };

        open(legacy).await.unwrap();
        assert!(matches!(open(image).await, Err(Error::Schema { .. })));
    }

    #[tokio::test]
    async fn test_create_table_modes() {
        let test_cases = [
            (None, "mode=create"),
            (Some(CreateTableMode::Create), "mode=create"),
            (Some(CreateTableMode::Overwrite), "mode=overwrite"),
            (
                Some(CreateTableMode::ExistOk(Box::new(|b| b))),
                "mode=exist_ok",
            ),
        ];

        for (mode, expected_query_string) in test_cases {
            let conn = Connection::new_with_handler(move |request| {
                assert_eq!(request.method(), &reqwest::Method::POST);
                assert_eq!(request.url().path(), "/v1/table/table1/create/");
                assert_eq!(request.url().query(), Some(expected_query_string));

                http::Response::builder().status(200).body("").unwrap()
            });

            let data = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
                vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            )
            .unwrap();
            let mut builder = conn.create_table("table1", data.clone());
            if let Some(mode) = mode {
                builder = builder.mode(mode);
            }
            builder.execute().await.unwrap();
        }

        // check that the open table callback is called with exist_ok
        let conn = Connection::new_with_handler(|request| match request.url().path() {
            "/v1/table/table1/create/" => http::Response::builder()
                .status(400)
                .body("Table table1 already exists")
                .unwrap(),
            "/v1/table/table1/describe/" => http::Response::builder()
                .status(200)
                .body(
                    r#"{"version": 1, "schema": {"fields": [
                        {"name": "a", "type": {"type": "int32"}, "nullable": false}
                    ]}}"#,
                )
                .unwrap(),
            _ => {
                panic!("unexpected path: {:?}", request.url().path());
            }
        });
        let data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();

        let called: Arc<OnceLock<bool>> = Arc::new(OnceLock::new());
        let called_in_cb = called.clone();
        conn.create_table("table1", data)
            .mode(CreateTableMode::ExistOk(Box::new(move |b| {
                called_in_cb.clone().set(true).unwrap();
                b
            })))
            .execute()
            .await
            .unwrap();

        let called = *called.get().unwrap_or(&false);
        assert!(called);
    }

    #[tokio::test]
    async fn test_create_table_empty() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/table/table1/create/");
            assert_eq!(
                request
                    .headers()
                    .get(reqwest::header::CONTENT_TYPE)
                    .unwrap(),
                ARROW_STREAM_CONTENT_TYPE.as_bytes()
            );

            http::Response::builder().status(200).body("").unwrap()
        });
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        conn.create_empty_table("table1", schema)
            .execute()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_drop_table() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/table/table1/drop/");
            assert_eq!(request.url().query(), None);
            assert!(request.body().is_none());

            http::Response::builder().status(200).body("").unwrap()
        });
        conn.drop_table("table1", &[]).await.unwrap();
        // NOTE: the API will return 200 even if the table does not exist. So we shouldn't expect 404.
    }

    #[tokio::test]
    async fn test_drop_all_tables() {
        let dropped_paths = Arc::new(Mutex::new(Vec::new()));
        let dropped_paths_in_handler = Arc::clone(&dropped_paths);
        let conn = Connection::new_with_handler(move |request| match request.url().path() {
            "/v1/table/" => {
                assert_eq!(request.method(), &reqwest::Method::GET);
                assert_eq!(request.url().query(), None);
                http::Response::builder()
                    .status(200)
                    .body(r#"{"tables":["table1","table2"]}"#.to_string())
                    .unwrap()
            }
            "/v1/table/table1/drop/" | "/v1/table/table2/drop/" => {
                assert_eq!(request.method(), &reqwest::Method::POST);
                assert_eq!(request.url().query(), None);
                assert!(request.body().is_none());
                dropped_paths_in_handler
                    .lock()
                    .unwrap()
                    .push(request.url().path().to_string());
                http::Response::builder()
                    .status(200)
                    .body(String::new())
                    .unwrap()
            }
            path => panic!("unexpected request path: {path}"),
        });

        conn.drop_all_tables(&[]).await.unwrap();

        let mut actual = dropped_paths.lock().unwrap().clone();
        actual.sort();
        assert_eq!(
            actual,
            vec!["/v1/table/table1/drop/", "/v1/table/table2/drop/"]
        );
    }

    #[tokio::test]
    async fn test_drop_all_tables_with_namespace() {
        let dropped_paths = Arc::new(Mutex::new(Vec::new()));
        let dropped_paths_in_handler = Arc::clone(&dropped_paths);
        let conn = Connection::new_with_handler(move |request| match request.url().path() {
            "/v1/namespace/ns1$ns2/table/list" => {
                assert_eq!(request.method(), &reqwest::Method::GET);
                assert_eq!(request.url().query(), None);
                http::Response::builder()
                    .status(200)
                    .body(r#"{"tables":["table1","table2"]}"#.to_string())
                    .unwrap()
            }
            "/v1/table/ns1$ns2$table1/drop/" | "/v1/table/ns1$ns2$table2/drop/" => {
                assert_eq!(request.method(), &reqwest::Method::POST);
                assert_eq!(request.url().query(), None);
                assert!(request.body().is_none());
                dropped_paths_in_handler
                    .lock()
                    .unwrap()
                    .push(request.url().path().to_string());
                http::Response::builder()
                    .status(200)
                    .body(String::new())
                    .unwrap()
            }
            path => panic!("unexpected request path: {path}"),
        });

        conn.drop_all_tables(&["ns1".to_string(), "ns2".to_string()])
            .await
            .unwrap();

        let mut actual = dropped_paths.lock().unwrap().clone();
        actual.sort();
        assert_eq!(
            actual,
            vec![
                "/v1/table/ns1$ns2$table1/drop/",
                "/v1/table/ns1$ns2$table2/drop/"
            ]
        );
    }

    #[tokio::test]
    async fn test_drop_all_tables_follows_server_pages() {
        let listing_page = Arc::new(AtomicUsize::new(0));
        let listing_page_in_handler = Arc::clone(&listing_page);
        let dropped_paths = Arc::new(Mutex::new(Vec::new()));
        let dropped_paths_in_handler = Arc::clone(&dropped_paths);
        let conn = Connection::new_with_handler(move |request| match request.url().path() {
            "/v1/table/" => {
                assert_eq!(request.method(), &reqwest::Method::GET);
                match listing_page_in_handler.fetch_add(1, Ordering::SeqCst) {
                    0 => {
                        assert_eq!(request.url().query(), None);
                        http::Response::builder()
                            .status(200)
                            .body(
                                r#"{"tables":["table1"],"page_token":"opaque-token"}"#.to_string(),
                            )
                            .unwrap()
                    }
                    1 => {
                        let query: HashMap<_, _> = request.url().query_pairs().collect();
                        assert_eq!(
                            query.get("page_token").map(|token| token.as_ref()),
                            Some("opaque-token")
                        );
                        http::Response::builder()
                            .status(200)
                            .body(r#"{"tables":["table2"]}"#.to_string())
                            .unwrap()
                    }
                    _ => panic!("table listing requested too many pages"),
                }
            }
            "/v1/table/table1/drop/" | "/v1/table/table2/drop/" => {
                assert_eq!(request.method(), &reqwest::Method::POST);
                dropped_paths_in_handler
                    .lock()
                    .unwrap()
                    .push(request.url().path().to_string());
                http::Response::builder()
                    .status(200)
                    .body(String::new())
                    .unwrap()
            }
            path => panic!("unexpected request path: {path}"),
        });

        conn.drop_all_tables(&[]).await.unwrap();

        assert_eq!(listing_page.load(Ordering::SeqCst), 2);
        assert_eq!(
            *dropped_paths.lock().unwrap(),
            vec!["/v1/table/table1/drop/", "/v1/table/table2/drop/"]
        );
    }

    #[tokio::test]
    async fn test_drop_all_tables_propagates_listing_error() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::GET);
            assert_eq!(request.url().path(), "/v1/table/");
            http::Response::builder()
                .status(500)
                .body("internal server error".to_string())
                .unwrap()
        });

        let error = conn.drop_all_tables(&[]).await.unwrap_err();
        assert!(matches!(error, Error::Retry { .. }));
    }

    #[tokio::test]
    async fn test_drop_all_tables_with_no_tables() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::GET);
            assert_eq!(request.url().path(), "/v1/table/");
            http::Response::builder()
                .status(200)
                .body(r#"{"tables":[]}"#.to_string())
                .unwrap()
        });

        conn.drop_all_tables(&[]).await.unwrap();
    }

    #[tokio::test]
    async fn test_drop_table_does_not_read_response_body() {
        let conn = Connection::new_with_handler(|_| {
            http::Response::builder()
                .status(200)
                .body(vec![0xff])
                .unwrap()
        });

        conn.drop_table("table1", &[]).await.unwrap();
    }

    #[tokio::test]
    async fn test_drop_table_async_returns_job() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/table/table1/drop/");
            http::Response::builder()
                .status(202)
                .body(r#"{"job_id":"drop-job-123"}"#)
                .unwrap()
        });

        let job = conn.drop_table_async("table1", &[]).await.unwrap();
        assert_eq!(job.id(), Some("drop-job-123"));
    }

    #[tokio::test]
    async fn test_drop_table_async_old_server_returns_done_job() {
        let conn = Connection::new_with_handler(|_| {
            http::Response::builder().status(200).body("").unwrap()
        });

        let job = conn.drop_table_async("table1", &[]).await.unwrap();
        assert_eq!(job.id(), None);
        assert_eq!(job.status().await.unwrap(), "finished");
    }

    #[tokio::test]
    async fn test_drop_table_async_rejects_accepted_response_without_job_id() {
        let conn = Connection::new_with_handler(|_| {
            http::Response::builder().status(202).body("{}").unwrap()
        });

        let error = conn.drop_table_async("table1", &[]).await.err().unwrap();
        assert!(error.to_string().contains("valid job_id"));
    }

    #[tokio::test]
    async fn test_drop_table_async_rejects_empty_job_id() {
        let conn = Connection::new_with_handler(|_| {
            http::Response::builder()
                .status(202)
                .body(r#"{"job_id":""}"#)
                .unwrap()
        });

        let error = conn.drop_table_async("table1", &[]).await.err().unwrap();
        assert!(error.to_string().contains("valid job_id"));
    }

    #[tokio::test]
    async fn test_rename_table() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/table/table1/rename/");
            assert_eq!(
                request.headers().get("Content-Type").unwrap(),
                JSON_CONTENT_TYPE
            );

            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(body["new_table_name"], "table2");

            http::Response::builder().status(200).body("").unwrap()
        });
        conn.rename_table("table1", "table2", &[], &[])
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_connect_remote_options() {
        let db_uri = "db://my-container/my-prefix";
        let _ = ConnectBuilder::new(db_uri)
            .region("us-east-1")
            .api_key("my-api-key")
            .storage_options(vec![("azure_storage_account_name", "my-storage-account")])
            .execute()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_table_names_with_root_namespace() {
        // When namespace is empty (root namespace), should use /v1/table/ for backwards compatibility
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::GET);
            assert_eq!(request.url().path(), "/v1/table/");
            assert_eq!(request.url().query(), None);

            http::Response::builder()
                .status(200)
                .body(r#"{"tables": ["table1", "table2"]}"#)
                .unwrap()
        });
        let names = conn
            .table_names()
            .namespace(vec![])
            .execute()
            .await
            .unwrap();
        assert_eq!(names, vec!["table1", "table2"]);
    }

    #[tokio::test]
    async fn test_table_names_with_namespace() {
        // When namespace is non-empty, should use /v1/namespace/{id}/table/list
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::GET);
            assert_eq!(request.url().path(), "/v1/namespace/test/table/list");
            assert_eq!(request.url().query(), None);

            http::Response::builder()
                .status(200)
                .body(r#"{"tables": ["table1", "table2"]}"#)
                .unwrap()
        });
        let names = conn
            .table_names()
            .namespace(vec!["test".to_string()])
            .execute()
            .await
            .unwrap();
        assert_eq!(names, vec!["table1", "table2"]);
    }

    #[tokio::test]
    async fn test_table_names_with_nested_namespace() {
        // When namespace is vec!["ns1", "ns2"], should use /v1/namespace/ns1$ns2/table/list
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::GET);
            assert_eq!(request.url().path(), "/v1/namespace/ns1$ns2/table/list");
            assert_eq!(request.url().query(), None);

            http::Response::builder()
                .status(200)
                // A namespace listing names the tables in that namespace; the
                // namespace is the route, not part of each name. The client
                // joins the two itself to build each table's identifier, so a
                // listing that repeated the namespace would be joined twice.
                .body(r#"{"tables": ["table1", "table2"]}"#)
                .unwrap()
        });
        let names = conn
            .table_names()
            .namespace(vec!["ns1".to_string(), "ns2".to_string()])
            .execute()
            .await
            .unwrap();
        assert_eq!(names, vec!["table1", "table2"]);
    }

    #[tokio::test]
    async fn test_open_table_with_namespace() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/table/ns1$ns2$table1/describe/");
            assert_eq!(request.url().query(), None);

            http::Response::builder()
                .status(200)
                .body(r#"{"table": "table1"}"#)
                .unwrap()
        });
        let table = conn
            .open_table("table1")
            .namespace(vec!["ns1".to_string(), "ns2".to_string()])
            .execute()
            .await
            .unwrap();
        assert_eq!(table.name(), "table1");
    }

    #[tokio::test]
    async fn test_create_table_with_namespace() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/table/ns1$table1/create/");
            assert_eq!(
                request
                    .headers()
                    .get(reqwest::header::CONTENT_TYPE)
                    .unwrap(),
                ARROW_STREAM_CONTENT_TYPE.as_bytes()
            );

            http::Response::builder().status(200).body("").unwrap()
        });
        let data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let table = conn
            .create_table("table1", data)
            .namespace(vec!["ns1".to_string()])
            .execute()
            .await
            .unwrap();
        assert_eq!(table.name(), "table1");
    }

    #[tokio::test]
    async fn test_drop_table_with_namespace() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/table/ns1$ns2$table1/drop/");
            assert_eq!(request.url().query(), None);
            assert!(request.body().is_none());

            http::Response::builder().status(200).body("").unwrap()
        });
        conn.drop_table("table1", &["ns1".to_string(), "ns2".to_string()])
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_rename_table_with_namespace() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/table/ns1$table1/rename/");
            assert_eq!(
                request.headers().get("Content-Type").unwrap(),
                JSON_CONTENT_TYPE
            );

            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(body["new_table_name"], "table2");
            assert_eq!(body["new_namespace"], serde_json::json!(["ns2"]));

            http::Response::builder().status(200).body("").unwrap()
        });
        conn.rename_table(
            "table1",
            "table2",
            &["ns1".to_string()],
            &["ns2".to_string()],
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_rename_table_same_child_namespace_and_move_to_root() {
        let same_ns_conn = Connection::new_with_handler(|request| {
            assert_eq!(request.url().path(), "/v1/table/ns1$table1/rename/");
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            assert_eq!(body, serde_json::json!({ "new_table_name": "table2" }));
            http::Response::builder().status(200).body("").unwrap()
        });
        same_ns_conn
            .rename_table(
                "table1",
                "table2",
                &["ns1".to_string()],
                &["ns1".to_string()],
            )
            .await
            .unwrap();

        let to_root_conn = Connection::new_with_handler(|request| {
            assert_eq!(request.url().path(), "/v1/table/ns1$table1/rename/");
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            assert_eq!(
                body,
                serde_json::json!({ "new_table_name": "table2", "new_namespace": [] })
            );
            http::Response::builder().status(200).body("").unwrap()
        });
        to_root_conn
            .rename_table("table1", "table2", &["ns1".to_string()], &[])
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_create_empty_table_with_namespace() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/table/prod$data$metrics/create/");
            assert_eq!(
                request
                    .headers()
                    .get(reqwest::header::CONTENT_TYPE)
                    .unwrap(),
                ARROW_STREAM_CONTENT_TYPE.as_bytes()
            );

            http::Response::builder().status(200).body("").unwrap()
        });
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        conn.create_empty_table("metrics", schema)
            .namespace(vec!["prod".to_string(), "data".to_string()])
            .execute()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_header_provider_in_request() {
        // Test HeaderProvider implementation that adds custom headers
        #[derive(Debug, Clone)]
        struct TestHeaderProvider {
            headers: HashMap<String, String>,
        }

        #[async_trait::async_trait]
        impl HeaderProvider for TestHeaderProvider {
            async fn get_headers(&self) -> crate::Result<HashMap<String, String>> {
                Ok(self.headers.clone())
            }
        }

        // Create a test header provider with custom headers
        let mut headers = HashMap::new();
        headers.insert("X-Custom-Auth".to_string(), "test-token".to_string());
        headers.insert("X-Request-Id".to_string(), "test-123".to_string());
        let provider = Arc::new(TestHeaderProvider { headers }) as Arc<dyn HeaderProvider>;

        // Create client config with the header provider
        let client_config = ClientConfig {
            header_provider: Some(provider),
            ..Default::default()
        };

        // Create connection with handler that verifies the headers are present
        let conn = Connection::new_with_handler_and_config(
            move |request| {
                // Verify that our custom headers are present
                assert_eq!(
                    request.headers().get("X-Custom-Auth").unwrap(),
                    "test-token"
                );
                assert_eq!(request.headers().get("X-Request-Id").unwrap(), "test-123");

                // Also check standard headers are still there
                assert_eq!(request.method(), &reqwest::Method::GET);
                assert_eq!(request.url().path(), "/v1/table/");

                http::Response::builder()
                    .status(200)
                    .body(r#"{"tables": ["table1", "table2"]}"#)
                    .unwrap()
            },
            client_config,
        );

        // Make a request that should include the custom headers
        let names = conn.table_names().execute().await.unwrap();
        assert_eq!(names, vec!["table1", "table2"]);
    }

    #[tokio::test]
    async fn test_header_provider_error_handling() {
        // Test HeaderProvider that returns an error
        #[derive(Debug)]
        struct ErrorHeaderProvider;

        #[async_trait::async_trait]
        impl HeaderProvider for ErrorHeaderProvider {
            async fn get_headers(&self) -> crate::Result<HashMap<String, String>> {
                Err(crate::Error::Runtime {
                    message: "Failed to fetch auth token".to_string(),
                })
            }
        }

        let provider = Arc::new(ErrorHeaderProvider) as Arc<dyn HeaderProvider>;
        let client_config = ClientConfig {
            header_provider: Some(provider),
            ..Default::default()
        };

        // Create connection - handler won't be called because header provider fails
        let conn = Connection::new_with_handler_and_config(
            move |_request| -> http::Response<&'static str> {
                panic!("Handler should not be called when header provider fails");
            },
            client_config,
        );

        // Request should fail due to header provider error
        let result = conn.table_names().execute().await;
        assert!(result.is_err());

        match result.unwrap_err() {
            crate::Error::Runtime { message } => {
                assert_eq!(message, "Failed to fetch auth token");
            }
            _ => panic!("Expected Runtime error from header provider"),
        }
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_clone_table(#[values(false, true)] exist_ok: bool) {
        let conn = Connection::new_with_handler(move |request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/table/cloned_table/clone");
            assert_eq!(
                request.headers().get("Content-Type").unwrap(),
                JSON_CONTENT_TYPE
            );

            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(body["source_location"], "s3://bucket/source_table");
            assert_eq!(body["is_shallow"], true);
            if exist_ok {
                assert_eq!(request.url().query(), Some("exist_ok=true"));
            } else {
                assert!(request.url().query().is_none());
            }

            http::Response::builder().status(200).body("").unwrap()
        });

        let table = conn
            .clone_table("cloned_table", "s3://bucket/source_table")
            .exist_ok(exist_ok)
            .execute()
            .await
            .unwrap();
        assert_eq!(table.name(), "cloned_table");
    }

    #[tokio::test]
    async fn test_clone_table_with_version() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/table/cloned_table/clone");

            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(body["source_location"], "s3://bucket/source_table");
            assert_eq!(body["source_version"], 42);
            assert_eq!(body["is_shallow"], true);

            http::Response::builder().status(200).body("").unwrap()
        });

        let table = conn
            .clone_table("cloned_table", "s3://bucket/source_table")
            .source_version(42)
            .execute()
            .await
            .unwrap();
        assert_eq!(table.name(), "cloned_table");
    }

    #[tokio::test]
    async fn test_clone_table_with_tag() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/table/cloned_table/clone");

            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(body["source_location"], "s3://bucket/source_table");
            assert_eq!(body["source_tag"], "v1.0");
            assert_eq!(body["is_shallow"], true);

            http::Response::builder().status(200).body("").unwrap()
        });

        let table = conn
            .clone_table("cloned_table", "s3://bucket/source_table")
            .source_tag("v1.0")
            .execute()
            .await
            .unwrap();
        assert_eq!(table.name(), "cloned_table");
    }

    #[tokio::test]
    async fn test_clone_table_rejects_both_source_version_and_source_tag() {
        let conn = Connection::new_with_handler(|_| -> http::Response<&'static str> {
            panic!("must not send a clone request when both source_version and source_tag are set");
        });

        let err = conn
            .clone_table("cloned_table", "s3://bucket/source_table")
            .source_version(42)
            .source_tag("v1.0")
            .execute()
            .await
            .unwrap_err();

        assert!(matches!(
            err,
            Error::InvalidInput { message }
                if message == "Cannot specify both source_version and source_tag"
        ));
    }

    #[tokio::test]
    async fn test_clone_table_deep_clone() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/table/cloned_table/clone");

            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(body["source_location"], "s3://bucket/source_table");
            assert_eq!(body["is_shallow"], false);

            http::Response::builder().status(200).body("").unwrap()
        });

        let table = conn
            .clone_table("cloned_table", "s3://bucket/source_table")
            .is_shallow(false)
            .execute()
            .await
            .unwrap();
        assert_eq!(table.name(), "cloned_table");
    }

    #[tokio::test]
    async fn test_clone_table_with_namespace() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/table/ns1$ns2$cloned_table/clone");

            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(body["source_location"], "s3://bucket/source_table");
            assert_eq!(body["is_shallow"], true);

            http::Response::builder().status(200).body("").unwrap()
        });

        let table = conn
            .clone_table("cloned_table", "s3://bucket/source_table")
            .target_namespace(vec!["ns1".to_string(), "ns2".to_string()])
            .execute()
            .await
            .unwrap();
        assert_eq!(table.name(), "cloned_table");
    }

    #[tokio::test]
    async fn test_clone_table_error() {
        let conn = Connection::new_with_handler(|_| {
            http::Response::builder()
                .status(500)
                .body("Internal server error")
                .unwrap()
        });

        let result = conn
            .clone_table("cloned_table", "s3://bucket/source_table")
            .execute()
            .await;

        assert!(result.is_err());
        if let Err(crate::Error::Http { source, .. }) = result {
            assert!(source.to_string().contains("Failed to clone table"));
        } else {
            panic!("Expected HTTP error");
        }
    }

    #[tokio::test]
    async fn test_clone_table_rejects_namespace_client() {
        let conn = Connection::new_with_handler(|_| -> http::Response<&'static str> {
            panic!("must not send a clone request")
        });
        let namespace_client = conn.namespace_client().await.unwrap();

        let result = conn
            .clone_table("cloned_table", "s3://bucket/source_table")
            .namespace_client(namespace_client)
            .execute()
            .await;

        assert!(
            matches!(
                result,
                Err(Error::NotSupported { ref message })
                    if message.contains("namespace_client")
                        && message.contains("LanceDB Enterprise")
            ),
            "expected NotSupported mentioning namespace_client and LanceDB Enterprise, got {result:?}"
        );
    }

    #[tokio::test]
    async fn test_namespace_client() {
        let conn = Connection::new_with_handler(|_| {
            http::Response::builder()
                .status(200)
                .body(r#"{"tables": []}"#)
                .unwrap()
        });

        // Get the namespace client from the connection's internal database
        let namespace_client = conn.namespace_client().await;
        assert!(namespace_client.is_ok());
    }

    #[tokio::test]
    async fn test_namespace_client_with_tls_config() {
        use crate::remote::client::TlsConfig;

        let tls_config = TlsConfig {
            cert_file: Some("/path/to/cert.pem".to_string()),
            key_file: Some("/path/to/key.pem".to_string()),
            ssl_ca_cert: Some("/path/to/ca.pem".to_string()),
            assert_hostname: true,
        };

        let client_config = ClientConfig {
            tls_config: Some(tls_config),
            ..Default::default()
        };

        let conn = Connection::new_with_handler_and_config(
            |_| {
                http::Response::builder()
                    .status(200)
                    .body(r#"{"tables": []}"#)
                    .unwrap()
            },
            client_config,
        );

        // Get the namespace client - it should be created with the TLS config
        let namespace_client = conn.namespace_client().await;
        assert!(namespace_client.is_ok());
    }

    #[tokio::test]
    async fn test_namespace_client_with_headers() {
        let mut extra_headers = HashMap::new();
        extra_headers.insert("X-Custom-Header".to_string(), "custom-value".to_string());

        let client_config = ClientConfig {
            extra_headers,
            ..Default::default()
        };

        let conn = Connection::new_with_handler_and_config(
            |_| {
                http::Response::builder()
                    .status(200)
                    .body(r#"{"tables": []}"#)
                    .unwrap()
            },
            client_config,
        );

        // Get the namespace client - it should be created with the extra headers
        let namespace_client = conn.namespace_client().await;
        assert!(namespace_client.is_ok());
    }

    #[test]
    fn test_namespace_header_provider_context_maps_headers() {
        #[derive(Debug)]
        struct TestHeaderProvider;

        #[async_trait::async_trait]
        impl HeaderProvider for TestHeaderProvider {
            async fn get_headers(&self) -> crate::Result<HashMap<String, String>> {
                Ok(HashMap::from([(
                    "authorization".to_string(),
                    "Bearer token".to_string(),
                )]))
            }
        }

        let context_provider = NamespaceHeaderProviderContext {
            header_provider: Arc::new(TestHeaderProvider) as Arc<dyn HeaderProvider>,
        };

        let context =
            context_provider.provide_context(&OperationInfo::new("list_tables", "namespace"));

        assert_eq!(
            context.get("headers.authorization"),
            Some(&"Bearer token".to_string())
        );
    }

    #[tokio::test]
    async fn test_namespace_client_supports_dynamic_headers() {
        #[derive(Debug)]
        struct TestHeaderProvider;

        #[async_trait::async_trait]
        impl HeaderProvider for TestHeaderProvider {
            async fn get_headers(&self) -> crate::Result<HashMap<String, String>> {
                Ok(HashMap::from([(
                    "authorization".to_string(),
                    "Bearer token".to_string(),
                )]))
            }
        }

        let client_config = ClientConfig {
            header_provider: Some(Arc::new(TestHeaderProvider) as Arc<dyn HeaderProvider>),
            ..Default::default()
        };

        let conn = Connection::new_with_handler_and_config(
            |_| {
                http::Response::builder()
                    .status(200)
                    .body(r#"{"tables": []}"#)
                    .unwrap()
            },
            client_config,
        );

        let namespace_client = conn.namespace_client().await;
        assert!(namespace_client.is_ok());

        match conn.namespace_client_config().await {
            Err(Error::NotSupported { message })
                if message.contains("dynamic headers are configured") => {}
            Err(err) => panic!("expected NotSupported, got {err:?}"),
            Ok(_) => panic!("expected namespace_client_config to reject dynamic headers"),
        }
    }

    /// Integration tests using RestAdapter to run RemoteDatabase against a real namespace server
    mod rest_adapter_integration {
        use super::*;
        use lance_namespace::models::ListTablesRequest;
        use lance_namespace_impls::{DirectoryNamespaceBuilder, RestAdapter, RestAdapterConfig};
        use std::sync::Arc;
        use tempfile::TempDir;

        /// Test fixture that manages a REST server backed by DirectoryNamespace
        struct RestServerFixture {
            _temp_dir: TempDir,
            server_handle: lance_namespace_impls::RestAdapterHandle,
            server_url: String,
        }

        impl RestServerFixture {
            async fn new() -> Self {
                let temp_dir = TempDir::new().unwrap();
                let temp_path = temp_dir.path().to_str().unwrap().to_string();

                // Create DirectoryNamespace backend
                let backend = DirectoryNamespaceBuilder::new(&temp_path)
                    .build()
                    .await
                    .unwrap();
                let backend = Arc::new(backend);

                // Start REST server with port 0 (OS assigns available port)
                let config = RestAdapterConfig {
                    port: 0,
                    ..Default::default()
                };

                let server = RestAdapter::new(backend, config);
                let server_handle = server.start().await.unwrap();

                // Get the actual port assigned by OS
                let actual_port = server_handle.port();
                let server_url = format!("http://127.0.0.1:{}", actual_port);

                Self {
                    _temp_dir: temp_dir,
                    server_handle,
                    server_url,
                }
            }
        }

        impl Drop for RestServerFixture {
            fn drop(&mut self) {
                self.server_handle.shutdown();
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn test_remote_database_with_rest_adapter() {
            use lance_namespace::models::CreateNamespaceRequest;

            let fixture = RestServerFixture::new().await;

            // Connect to the REST server using lancedb Connection
            // Use db://dummy as URI and set actual server URL via host_override
            let conn = ConnectBuilder::new("db://dummy")
                .api_key("test-api-key")
                .region("us-east-1")
                .host_override(&fixture.server_url)
                .execute()
                .await
                .unwrap();

            // Create a child namespace first
            let namespace = vec!["test_ns".to_string()];
            conn.create_namespace(CreateNamespaceRequest {
                id: Some(namespace.clone()),
                ..Default::default()
            })
            .await
            .expect("Failed to create namespace");

            // Create a table in the child namespace
            let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
            let data = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            )
            .unwrap();
            let table = conn
                .create_table("test_table", data)
                .namespace(namespace.clone())
                .execute()
                .await;
            assert!(table.is_ok(), "Failed to create table: {:?}", table.err());

            // List tables in the child namespace
            let list_response = conn.list_tables(&namespace, ListingOptions::default());
            let names = list_response.try_collect::<Vec<_>>().await.unwrap();
            assert_eq!(names, vec!["test_table"]);

            // Get namespace client and verify it can also list tables
            let namespace_client = conn.namespace_client().await.unwrap();
            let list_response = namespace_client
                .list_tables(ListTablesRequest {
                    id: Some(namespace.clone()),
                    ..Default::default()
                })
                .await
                .unwrap();
            assert_eq!(list_response.tables, vec!["test_table"]);

            // Open the table from the child namespace
            let opened_table = conn
                .open_table("test_table")
                .namespace(namespace.clone())
                .execute()
                .await;
            assert!(
                opened_table.is_ok(),
                "Failed to open table: {:?}",
                opened_table.err()
            );
            assert_eq!(opened_table.unwrap().name(), "test_table");
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn test_remote_database_with_multiple_tables() {
            use lance_namespace::models::CreateNamespaceRequest;

            let fixture = RestServerFixture::new().await;

            // Connect to the REST server
            // Use db://dummy as URI and set actual server URL via host_override
            let conn = ConnectBuilder::new("db://dummy")
                .api_key("test-api-key")
                .region("us-east-1")
                .host_override(&fixture.server_url)
                .execute()
                .await
                .unwrap();

            // Create a child namespace first
            let namespace = vec!["multi_table_ns".to_string()];
            conn.create_namespace(CreateNamespaceRequest {
                id: Some(namespace.clone()),
                ..Default::default()
            })
            .await
            .expect("Failed to create namespace");

            // Create multiple tables in the child namespace
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

            for i in 1..=3 {
                let data =
                    RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![i]))])
                        .unwrap();
                conn.create_table(format!("table{}", i), data)
                    .namespace(namespace.clone())
                    .execute()
                    .await
                    .unwrap_or_else(|e| panic!("Failed to create table{}: {:?}", i, e));
            }

            // List tables in the child namespace
            let list_response = conn.list_tables(&namespace, ListingOptions::default());
            let names = list_response.try_collect::<Vec<_>>().await.unwrap();
            assert_eq!(names.len(), 3);
            assert!(names.contains(&"table1".to_string()));
            assert!(names.contains(&"table2".to_string()));
            assert!(names.contains(&"table3".to_string()));
        }
    }

    #[tokio::test]
    async fn test_resource_listings_are_lazy_and_forward_pagination() {
        async fn check<T: Unpin + std::fmt::Debug>(mut items: Listing<T>, count: Arc<AtomicUsize>) {
            assert_eq!(count.load(Ordering::SeqCst), 0);
            assert_eq!(items.num_page_results(), 0);
            assert_eq!(items.page_token(), Some("start/token"));
            assert!(items.try_next().await.unwrap().is_some());
            assert_eq!(items.num_page_results(), 1);
            assert_eq!(items.page_token(), Some("empty"));
            assert!(items.try_next().await.unwrap().is_some());
            assert_eq!(count.load(Ordering::SeqCst), 1);
            assert!(items.try_next().await.unwrap().is_some());
            assert_eq!(count.load(Ordering::SeqCst), 3);
            assert_eq!(items.num_page_results(), 1);
            assert_eq!(items.page_token(), None);
            assert!(items.try_next().await.unwrap().is_some());
            assert!(items.try_next().await.unwrap().is_none());
            assert!(items.try_next().await.unwrap().is_none());
        }
        for resource in ["property_graph", "jobs"] {
            let count = Arc::new(AtomicUsize::new(0));
            let conn = Connection::new_with_handler({
                let count = count.clone();
                move |request| {
                    let page = count.fetch_add(1, Ordering::SeqCst);
                    assert!(page < 3);
                    let token = ["start/token", "empty", "last"][page];
                    if resource == "jobs" {
                        assert_eq!(request.url().path(), "/v1/jobs/list");
                        let body: serde_json::Value =
                            serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                                .unwrap();
                        assert_eq!(
                            body,
                            serde_json::json!({"database": "default", "page_token": token, "limit": 2})
                        );
                    } else {
                        let ns = "team";
                        assert_eq!(
                            request.url().path(),
                            format!("/v1/namespace/{ns}/{resource}/list")
                        );
                        let query = request.url().query_pairs().collect::<HashMap<_, _>>();
                        assert_eq!(query.get("page_token").unwrap(), token);
                        assert_eq!(query.get("limit").unwrap(), "2");
                    }
                    let (key, item) = match resource {
                        "secret" => ("secrets", serde_json::json!({"name": "a"})),
                        "property_graph" => ("property_graphs", serde_json::json!("a")),
                        "jobs" => (
                            "jobs",
                            serde_json::json!({"job_id": "a", "table": "t", "job_type": "create_index", "state": "in_progress", "created_at_millis": 1}),
                        ),
                        _ => ("views", serde_json::json!("a")),
                    };
                    let items = if page == 1 {
                        vec![]
                    } else {
                        vec![item.clone(), item]
                    };
                    http::Response::builder().status(200).body(serde_json::json!({key: items, "page_token": (["empty", "last", ""][page])}).to_string()).unwrap()
                }
            });
            let options = ListingOptions::default()
                .page_token("start/token")
                .page_limit(2);
            let namespace = vec!["team".to_owned()];
            match resource {
                "secret" => check(conn.list_secrets(&namespace, options), count).await,
                "view" => check(conn.list_views(&namespace, options), count).await,
                "property_graph" => {
                    check(conn.list_property_graphs(&namespace, options), count).await
                }
                _ => check(conn.list_jobs(options), count).await,
            }
        }
    }

    #[tokio::test]
    async fn test_server_info_preserves_remote_provenance() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::GET);
            assert_eq!(request.url().path(), "/v1/server/info");
            http::Response::builder().status(200).body(serde_json::json!({
                "query_node": { "release": "1.2.3", "git_sha": "0123456789ab", "build_date": "2024-01-01T00:00:00Z" },
                "lance_version": "5.0.0",
                "lancedb_version": "0.42.0",
                "function_worker_protocol_version": 25,
                "configured_gpu_worker_image": "example.invalid/worker:configured",
                "future_component": "ignored"
            }).to_string()).unwrap()
        });
        let info = conn.server_info().await.unwrap();
        let build = info.query_node.unwrap();
        assert_eq!(build.release, "1.2.3");
        assert_eq!(build.git_sha, "0123456789ab");
        assert_eq!(build.build_date.as_deref(), Some("2024-01-01T00:00:00Z"));
        assert_eq!(info.function_worker_protocol_version, 25);
        assert_eq!(
            info.configured_gpu_worker_image.as_deref(),
            Some("example.invalid/worker:configured")
        );
    }

    #[tokio::test]
    async fn test_server_info_error_provenance_survives_classification() {
        for target in ["table", "job", "masked"] {
            let conn = Connection::new_with_handler(move |_| {
                let server = serde_json::json!({
                    "release": "1.2.3", "git_sha": "0123456789ab",
                    "build_date": "2024-01-01T00:00:00Z",
                });
                if target == "masked" {
                    http::Response::builder()
                        .status(500)
                        .header("x-lancedb-server-build", server.to_string())
                        .body("Internal server error".to_string())
                        .unwrap()
                } else {
                    http::Response::builder()
                        .status(404)
                        .body(serde_json::json!({"error": "missing", "server": server}).to_string())
                        .unwrap()
                }
            });
            let error = match target {
                "table" => conn.open_table("missing").execute().await.unwrap_err(),
                "job" => conn.open_job("missing").await.unwrap_err(),
                _ => conn.server_info().await.unwrap_err(),
            };
            match target {
                "table" => assert!(matches!(&error, Error::TableNotFound { .. })),
                "job" => assert!(matches!(&error, Error::JobNotFound { .. })),
                _ => assert_eq!(
                    error.status_code(),
                    Some(http::StatusCode::INTERNAL_SERVER_ERROR)
                ),
            }
            let server = error
                .remote_error_metadata()
                .unwrap()
                .server
                .as_ref()
                .unwrap();
            assert_eq!(server.git_sha, "0123456789ab");
            assert_eq!(server.release, "1.2.3");
            let message = error.to_string();
            assert!(message.contains("0123456789ab"), "{message}");
            assert!(message.contains("2024-01-01T00:00:00Z"), "{message}");
        }
    }

    #[tokio::test]
    async fn test_server_info_distinguishes_unsupported_from_denied() {
        for status in [404, 403] {
            let conn = Connection::new_with_handler(move |_| {
                http::Response::builder()
                    .status(status)
                    .body("unavailable")
                    .unwrap()
            });
            let error = conn.server_info().await.unwrap_err();
            if status == 404 {
                assert!(
                    matches!(error, Error::NotSupported { message } if message.contains("/v1/server/info"))
                );
            } else {
                assert!(matches!(
                    error,
                    Error::Http {
                        status_code: Some(http::StatusCode::FORBIDDEN),
                        ..
                    }
                ));
            }
        }
    }

    #[tokio::test]
    async fn test_list_gpu_classes_reports_configured_hardware() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::GET);
            assert_eq!(request.url().path(), "/v1/gpu/classes");
            http::Response::builder()
                .status(200)
                .body(
                    serde_json::json!({
                        "gpu_classes": [
                            {
                                "name": "default",
                                "resource_name": "nvidia.com/gpu",
                                "gpu_model": "NVIDIA A10G",
                                "gpu_memory_bytes": 25_769_803_776_u64,
                                "max_gpu_count_per_worker": 1,
                                "cpu_millis": 4000,
                                "memory_bytes": 25_769_803_776_u64,
                                "ephemeral_storage_bytes": 1_073_741_824_u64,
                            },
                            {
                                "name": "h100",
                                "resource_name": "nvidia.com/gpu",
                                "gpu_model": "NVIDIA H100",
                                "gpu_memory_bytes": 85_899_345_920_u64,
                                "max_gpu_count_per_worker": 8,
                            }
                        ]
                    })
                    .to_string(),
                )
                .unwrap()
        });

        let classes = conn.list_gpu_classes().await.unwrap();
        assert_eq!(classes.len(), 2);
        assert_eq!(classes[0].name, "default");
        assert_eq!(classes[0].gpu_model.as_deref(), Some("NVIDIA A10G"));
        assert_eq!(classes[0].gpu_memory_bytes, Some(25_769_803_776));
        assert_eq!(classes[1].max_gpu_count_per_worker, Some(8));
        assert_eq!(classes[1].cpu_millis, None);
    }

    #[tokio::test]
    async fn test_list_gpu_classes_explains_older_server_404() {
        let conn = Connection::new_with_handler(|_| {
            http::Response::builder()
                .status(404)
                .body("not found")
                .unwrap()
        });
        let error = conn.list_gpu_classes().await.unwrap_err();
        assert!(matches!(
            error,
            Error::NotSupported { message }
                if message.contains("newer LanceDB server")
                    && message.contains("/v1/gpu/classes")
        ));
    }

    #[tokio::test]
    async fn test_list_jobs_filters_every_page_without_eager_fetching() {
        let count = Arc::new(AtomicUsize::new(0));
        let seen = count.clone();
        let conn = Connection::new_with_handler(move |request| {
            let page = seen.fetch_add(1, Ordering::SeqCst);
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            let mut expected = serde_json::json!({
                "database": "default",
                "table_ref": {
                    "db_name": "default",
                    "table_id": {"namespace_path": ["team", "project"], "table_name": "events"},
                },
                "state": "in_progress",
                "job_types": ["column_refresh", "materialized_view_refresh"],
                "created_at_gte_millis": 100,
                "created_at_lt_millis": 200,
                "limit": 1,
            });
            if page > 0 {
                expected["page_token"] = "next".into();
            }
            assert_eq!(body, expected);
            http::Response::builder().status(200).body(serde_json::json!({
                "jobs": [{"job_id": format!("job-{page}"), "table": "events", "job_type": "column_refresh", "state": "in_progress", "created_at_millis": 100}],
                "page_token": (page == 0).then_some("next"),
            }).to_string()).unwrap()
        });
        let filter = JobListFilter {
            table: Some("events".into()),
            namespace_path: vec!["team".into(), "project".into()],
            state: Some(JobListState::InProgress),
            job_types: vec!["column_refresh".into(), "materialized_view_refresh".into()],
            created_at_gte_millis: Some(100),
            created_at_lt_millis: Some(200),
        };
        let mut jobs =
            conn.list_jobs_filtered(filter.clone(), ListingOptions::default().page_limit(1));
        assert_eq!(count.load(Ordering::SeqCst), 0);
        assert_eq!(jobs.try_next().await.unwrap().unwrap().job_id, "job-0");
        assert_eq!(count.load(Ordering::SeqCst), 1);
        let resumed = conn.list_jobs_filtered(
            filter,
            ListingOptions::default()
                .page_limit(1)
                .page_token(jobs.page_token().unwrap()),
        );
        let remaining = resumed.try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].job_id, "job-1");
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_list_jobs_invalid_filters_never_reach_server() {
        let conn = Connection::new_with_handler(|_| -> http::Response<String> {
            panic!("invalid filters must not reach the server")
        });
        let namespace_only = JobListFilter {
            namespace_path: vec!["team".into()],
            ..Default::default()
        };
        let invalid_time = JobListFilter {
            created_at_gte_millis: Some(200),
            created_at_lt_millis: Some(100),
            ..Default::default()
        };
        for filter in [namespace_only, invalid_time] {
            let mut jobs = conn.list_jobs_filtered(filter, ListingOptions::default());
            assert!(matches!(
                jobs.try_next().await,
                Err(Error::InvalidInput { .. })
            ));
            assert!(jobs.try_next().await.unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn test_list_jobs_does_not_truncate_after_100_pages() {
        let conn = Connection::new_with_handler(|request| {
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            let page: u32 = body["page_token"].as_str().unwrap_or("0").parse().unwrap();
            http::Response::builder().status(200).body(serde_json::json!({
                "jobs": [{"job_id": page.to_string(), "table": "t", "job_type": "create_index", "state": "in_progress", "created_at_millis": 1}],
                "page_token": (page < 110).then(|| (page + 1).to_string()),
            }).to_string()).unwrap()
        });
        let jobs = conn
            .list_jobs(Default::default())
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(jobs.len(), 111);
        assert_eq!(jobs.last().unwrap().job_id, "110");
    }

    #[tokio::test]
    async fn test_list_jobs_paginates() {
        let page = Arc::new(AtomicUsize::new(0));
        let conn = Connection::new_with_handler(move |request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/jobs/list");
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            match page.fetch_add(1, Ordering::SeqCst) {
                0 => {
                    assert!(body.get("page_token").is_none());
                    http::Response::builder()
                        .status(200)
                        .body(
                            r#"{"jobs": [{"job_id": "job-1", "table": "t1", "job_type": "create_index", "state": "in_progress", "created_at_millis": 1000, "progress": {"rows_planned": 10, "rows_computed": 4}, "phase": "running", "paused": true}], "page_token": "next"}"#,
                        )
                        .unwrap()
                }
                _ => {
                    assert_eq!(body["page_token"], "next");
                    http::Response::builder()
                        .status(200)
                        .body(
                            r#"{"jobs": [{"job_id": "job-2", "table": "t2", "job_type": "create_index", "state": "succeeded", "created_at_millis": 2000}, {"job_id": "job-3", "table": "t3", "job_type": "create_index", "state": "timed_out", "created_at_millis": 3000, "completed_at_millis": 3000, "duration_millis": 0, "columns": ["embedding"], "function_name": "features$embed", "function_version": "7", "failure": {"phase": "execute", "message": "worker failed", "retryable": false}}]}"#,
                        )
                        .unwrap()
                }
            }
        });
        let jobs = conn
            .list_jobs(Default::default())
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(jobs.len(), 3);
        assert_eq!(jobs[0].job_id, "job-1");
        assert_eq!(jobs[0].table, "t1");
        assert_eq!(jobs[0].state, "running");
        assert_eq!(jobs[0].progress.as_ref().unwrap()["rows_computed"], 4);
        assert_eq!(jobs[0].phase.as_deref(), Some("running"));
        assert!(jobs[0].paused);
        assert_eq!(jobs[0].completed_at_millis, None);
        assert_eq!(jobs[0].duration_millis, None);
        assert!(jobs[0].columns.is_empty());
        assert_eq!(jobs[0].function_name, None);
        assert_eq!(jobs[0].function_version, None);
        assert_eq!(jobs[0].failure, None);
        assert_eq!(jobs[1].job_id, "job-2");
        assert_eq!(jobs[1].state, "finished");
        assert_eq!(jobs[1].created_at_millis, 2000);
        assert_eq!(jobs[2].job_id, "job-3");
        assert_eq!(jobs[2].state, "failed");
        assert_eq!(jobs[2].completed_at_millis, Some(3000));
        assert_eq!(jobs[2].duration_millis, Some(0));
        assert_eq!(jobs[2].columns, ["embedding"]);
        assert_eq!(jobs[2].function_name.as_deref(), Some("features$embed"));
        assert_eq!(jobs[2].function_version.as_deref(), Some("7"));
        let failure = jobs[2].failure.as_ref().unwrap();
        assert_eq!(failure.message.as_deref(), Some("worker failed"));
        assert_eq!(failure.retryable, Some(false));
        assert_eq!(failure.traceback, None);
    }

    #[tokio::test]
    async fn test_list_jobs_rejects_a_page_token_cycle() {
        let requests = Arc::new(AtomicUsize::new(0));
        let seen = requests.clone();
        let conn = Connection::new_with_handler(move |request| {
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            match seen.fetch_add(1, Ordering::SeqCst) {
                0 => assert!(body.get("page_token").is_none()),
                _ => assert_eq!(body["page_token"], "loop"),
            }
            http::Response::builder()
                .status(200)
                .body(r#"{"jobs": [], "page_token": "loop"}"#)
                .unwrap()
        });

        let mut items = conn.list_jobs(Default::default());
        let error = (&mut items).try_collect::<Vec<_>>().await.unwrap_err();
        assert!(
            matches!(&error, Error::Runtime { message } if message.contains("repeated a page_token")),
            "got {error:?}"
        );
        assert!(items.page_token().is_some());
        assert!(items.try_next().await.unwrap().is_none());
        assert_eq!(requests.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_open_job() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/jobs/describe");
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            assert_eq!(body["job_id"], "job-1");
            http::Response::builder()
                .status(200)
                .body(
                    r#"{"job_id": "job-1", "job_type": "create_index", "job_state": "FAILED", "creation_ms": 1000, "spec": {"column": "vec"}, "failure": {"phase": "execute", "message": "worker died", "retryable": true}}"#,
                )
                .unwrap()
        });
        // Opening populates the handle, so the accessors answer without a
        // second round trip.
        let job = conn.open_job("job-1").await.unwrap();
        assert_eq!(job.id(), Some("job-1"));
        assert_eq!(job.job_type().as_deref(), Some("create_index"));
        assert_eq!(job.state().as_deref(), Some("failed"));
        assert_eq!(job.creation_ms(), Some(1000));
        assert_eq!(job.spec().unwrap()["column"], "vec");
        assert!(job.result().is_none());
        let failure = job.failure().unwrap();
        assert_eq!(failure.phase.as_deref(), Some("execute"));
        assert_eq!(failure.message.as_deref(), Some("worker died"));
        assert_eq!(failure.retryable, Some(true));
    }

    #[tokio::test]
    async fn test_open_job_reports_the_terminal_result() {
        let conn = Connection::new_with_handler(|_| {
            http::Response::builder()
                .status(200)
                .body(
                    r#"{"job_id": "job-1", "job_type": "refresh_column", "job_state": "DONE", "creation_ms": 1000, "result": {"rows_assigned": 1000000, "rows_failed": 0}}"#,
                )
                .unwrap()
        });
        let job = conn.open_job("job-1").await.unwrap();
        assert_eq!(job.state().as_deref(), Some("finished"));
        let result = job.result().unwrap();
        assert_eq!(result["rows_assigned"], 1_000_000);
        assert_eq!(result["rows_failed"], 0);
    }

    #[tokio::test]
    async fn test_open_job_missing_fails() {
        let conn = Connection::new_with_handler(|_| {
            http::Response::builder()
                .status(404)
                .body("no such job")
                .unwrap()
        });
        let err = conn.open_job("nope").await.unwrap_err();
        assert!(
            matches!(&err, Error::JobNotFound { job_id, .. } if job_id == "nope"),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn test_pause_and_resume_job() {
        use crate::database::{PauseJobStatus, ResumeJobStatus};
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.url().path(), "/v1/jobs/pause");
            http::Response::builder()
                .status(200)
                .body(r#"{"job_id": "job-1", "paused": true}"#)
                .unwrap()
        });
        assert_eq!(
            conn.pause_job("job-1").await.unwrap(),
            PauseJobStatus::Pausing
        );

        let conn = Connection::new_with_handler(|_| {
            http::Response::builder()
                .status(200)
                .body(r#"{"job_id": "job-1", "paused": false, "committing": true}"#)
                .unwrap()
        });
        assert_eq!(
            conn.pause_job("job-1").await.unwrap(),
            PauseJobStatus::Committing
        );

        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.url().path(), "/v1/jobs/resume");
            http::Response::builder()
                .status(200)
                .body(r#"{"job_id": "job-1", "resumed": false, "still_pausing": true}"#)
                .unwrap()
        });
        assert_eq!(
            conn.resume_job("job-1").await.unwrap(),
            ResumeJobStatus::StillPausing
        );
    }

    #[tokio::test]
    async fn test_job_timeline_fetches_recorded_trace_without_waiting() {
        let conn = Connection::new_with_handler(|request| {
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            assert_eq!(body["job_id"], "job-1");
            let body = match request.url().path() {
                "/v1/jobs/describe" => {
                    r#"{"job_id":"job-1","job_type":"function_refresh","job_state":"IN_PROGRESS","creation_ms":1}"#
                }
                "/v1/jobs/timeline" => {
                    r#"{"traceEvents":[{"ph":"X","pid":1,"tid":1,"ts":0,"dur":1000,"name":"Split 1"}],"metadata":{"partial":true}}"#
                }
                path => panic!("Unexpected request: {path}"),
            };
            http::Response::builder().status(200).body(body).unwrap()
        });
        let job = conn.open_job("job-1").await.unwrap();
        let trace = job.timeline().await.unwrap();
        assert_eq!(trace["traceEvents"][0]["dur"], 1000);
        assert_eq!(trace["metadata"]["partial"], true);
    }

    #[tokio::test]
    async fn test_job_timeline_rejects_an_unrelated_json_response() {
        let conn = Connection::new_with_handler(|request| {
            let body = if request.url().path() == "/v1/jobs/describe" {
                r#"{"job_id":"job-1","job_type":"function_refresh","job_state":"SUCCEEDED","creation_ms":1}"#
            } else {
                r#"{"message":"not a trace"}"#
            };
            http::Response::builder().status(200).body(body).unwrap()
        });
        let job = conn.open_job("job-1").await.unwrap();
        assert!(
            job.timeline()
                .await
                .unwrap_err()
                .to_string()
                .contains("not Chrome Trace Event JSON")
        );
    }

    #[tokio::test]
    async fn test_job_events_scope_to_that_job() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "state",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow_array::StringArray::from(vec![
                "claim_complete",
            ]))],
        )
        .unwrap();
        let mut events = Vec::new();
        {
            let mut writer =
                arrow_ipc::writer::StreamWriter::try_new(&mut events, &schema).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        let conn = Connection::new_with_handler(move |request| {
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            if request.url().path() == "/v1/jobs/describe" {
                return http::Response::builder()
                    .status(200)
                    .body(
                        r#"{"job_id": "job-1", "job_type": "refresh_column", "job_state": "IN_PROGRESS", "creation_ms": 1}"#
                            .as_bytes()
                            .to_vec(),
                    )
                    .unwrap();
            }
            assert_eq!(request.url().path(), "/v1/jobs/query_events");
            // The handle supplies job_id; the caller only narrows the query.
            assert_eq!(body["job_id"], "job-1");
            assert_eq!(body["limit"], 500);
            assert_eq!(body["filter"], "state = 'claim_complete'");
            http::Response::builder()
                .status(200)
                .body(events.clone())
                .unwrap()
        });
        let job = conn.open_job("job-1").await.unwrap();
        let batches = job
            .events(
                JobEventsRequest::default()
                    .limit(500)
                    .filter("state = 'claim_complete'"),
            )
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
    }

    #[tokio::test]
    async fn test_job_events_keep_the_schema_when_nothing_matches() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "state",
            DataType::Utf8,
            false,
        )]));
        let mut events = Vec::new();
        {
            let mut writer =
                arrow_ipc::writer::StreamWriter::try_new(&mut events, &schema).unwrap();
            writer.finish().unwrap();
        }
        let conn = Connection::new_with_handler(move |request| {
            if request.url().path() == "/v1/jobs/describe" {
                return http::Response::builder()
                    .status(200)
                    .body(
                        r#"{"job_id": "job-1", "job_type": "refresh_column", "job_state": "IN_PROGRESS", "creation_ms": 1}"#
                            .as_bytes()
                            .to_vec(),
                    )
                    .unwrap();
            }
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            // Only the job id when the caller narrows nothing.
            assert_eq!(body, serde_json::json!({ "job_id": "job-1" }));
            http::Response::builder()
                .status(200)
                .body(events.clone())
                .unwrap()
        });
        let job = conn.open_job("job-1").await.unwrap();
        let batches = job.events(JobEventsRequest::default()).await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 0);
        assert_eq!(batches[0].schema(), schema);
    }

    /// A component that is not a legal Secret component never reaches a
    /// transport. Before the identifier was checked here, each of these decided
    /// the route instead of the name: `a/b` and `../jobs` left `/v1/secret/`
    /// entirely, carrying a create body that holds a credential, and `a$b` read
    /// as the namespace `a` and the name `b`.
    #[tokio::test]
    async fn test_an_illegal_component_never_reaches_the_transport() {
        use std::sync::{Arc, Mutex};
        for name in [
            "../jobs",
            "a/b",
            "a$b",
            "with space",
            "q?x",
            "a#b",
            "a%2Fb",
            "",
        ] {
            let reached = Arc::new(Mutex::new(false));
            let flag = reached.clone();
            let conn = Connection::new_with_handler(move |_| {
                *flag.lock().unwrap() = true;
                http::Response::builder().status(200).body("{}").unwrap()
            });
            let error = conn
                .create_secret(name, "sk-live-0001", &[])
                .await
                .expect_err("an illegal component must be refused");
            assert!(!*reached.lock().unwrap(), "{name:?} reached the transport");
            assert!(
                error.to_string().contains("secret name"),
                "{name:?}: {error}"
            );
        }
    }

    /// `.` and `..` pass the character set and still cannot address anything:
    /// URL parsing resolves them as relative segments, and after
    /// percent-decoding, so no spelling of either survives.
    #[tokio::test]
    async fn test_a_relative_segment_component_is_refused() {
        use std::sync::{Arc, Mutex};
        // The percent-encoded spellings are caught a step earlier, by the
        // character set: `%` is not a character a Secret component may hold.
        // They reach the relative-segment rule only where there is no charset
        // to catch them first -- see the Function case below.
        for component in [".", ".."] {
            let reached = Arc::new(Mutex::new(false));
            let flag = reached.clone();
            let conn = Connection::new_with_handler(move |_| {
                *flag.lock().unwrap() = true;
                http::Response::builder()
                    .status(200)
                    .body(r#"{"secrets":[]}"#)
                    .unwrap()
            });
            let by_name = conn
                .drop_secret(component, &[])
                .await
                .expect_err("a dot-only name must be refused");
            assert!(
                by_name.to_string().contains("Illegal secret name"),
                "{by_name}"
            );

            let by_segment = conn
                .list_secrets(&[component.to_string()], Default::default())
                .try_collect::<Vec<_>>()
                .await
                .expect_err("a dot-only namespace segment must be refused");
            assert!(
                by_segment
                    .to_string()
                    .contains("Illegal namespace component"),
                "{by_segment}"
            );
            assert!(
                !*reached.lock().unwrap(),
                "{component:?} reached the transport"
            );
        }
    }

    /// A table name is joined into the route the same way a Secret's is, so the
    /// same two failures are reachable: a dot-only name leaves the table route
    /// entirely, and a name holding the delimiter is indistinguishable from a
    /// namespace boundary.
    #[tokio::test]
    async fn test_a_table_name_cannot_choose_its_own_route() {
        use std::sync::{Arc, Mutex};
        for name in ["..", ".", "../jobs", "a/b", "a$b"] {
            let reached = Arc::new(Mutex::new(false));
            let flag = reached.clone();
            let conn = Connection::new_with_handler(move |_| {
                *flag.lock().unwrap() = true;
                http::Response::builder().status(200).body("{}").unwrap()
            });
            let error = conn
                .drop_table(name, &[])
                .await
                .expect_err("an unaddressable table name must be refused");
            assert!(!*reached.lock().unwrap(), "{name:?} reached the transport");
            assert!(!error.to_string().is_empty(), "{name:?}");
        }
    }

    /// The namespace half of the same join.
    #[tokio::test]
    async fn test_a_namespace_segment_cannot_choose_its_own_route() {
        use std::sync::{Arc, Mutex};
        for segment in ["..", "a$b", ""] {
            let reached = Arc::new(Mutex::new(false));
            let flag = reached.clone();
            let conn = Connection::new_with_handler(move |_| {
                *flag.lock().unwrap() = true;
                http::Response::builder().status(200).body("{}").unwrap()
            });
            let error = conn
                .drop_table("t", &[segment.to_string()])
                .await
                .expect_err("an unaddressable namespace segment must be refused");
            assert!(
                !*reached.lock().unwrap(),
                "{segment:?} reached the transport"
            );
            assert!(!error.to_string().is_empty(), "{segment:?}");
        }
    }

    /// Slashes belong to catalog database names, not table namespace segments.
    #[tokio::test]
    async fn test_a_namespace_segment_outside_the_charset_is_refused() {
        let conn = Connection::new_with_handler(|_| -> http::Response<String> {
            panic!("invalid namespace reached the transport")
        });
        assert!(matches!(
            conn.drop_table("t", &["team/search".to_string()]).await,
            Err(Error::InvalidInput { .. })
        ));
    }

    #[tokio::test]
    async fn function_refresh_status_tracks_capacity_and_wait_uses_long_poll() {
        let polls = Arc::new(AtomicUsize::new(0));
        let count = polls.clone();
        let conn = Connection::new_with_handler(move |request| {
            let (path, state, phase) = match count.fetch_add(1, Ordering::SeqCst) {
                0 | 1 => ("/v1/jobs/describe", "IN_PROGRESS", "waiting_for_capacity"),
                2 => ("/v1/jobs/describe", "IN_PROGRESS", "running"),
                3 => ("/v1/jobs/wait", "SUCCEEDED", "waiting_for_capacity"),
                4 => ("/v1/jobs/describe", "SUCCEEDED", "waiting_for_capacity"),
                _ => panic!("unexpected job request"),
            };
            assert_eq!(request.url().path(), path);
            http::Response::builder()
                .status(200)
                .body(
                    serde_json::json!({
                        "job_id": "job-1", "job_type": "function_refresh",
                        "job_state": state, "phase": phase, "creation_ms": 1
                    })
                    .to_string(),
                )
                .unwrap()
        });
        let job = conn.open_job("job-1").await.unwrap();
        assert_eq!(job.status().await.unwrap(), "waiting_for_capacity");
        assert_eq!(job.state().as_deref(), Some("running"));
        assert_eq!(job.status().await.unwrap(), "running");
        job.wait().await.unwrap();
        assert_eq!(job.status().await.unwrap(), "finished");
        assert_eq!(polls.load(Ordering::SeqCst), 5);
    }

    #[rstest]
    #[case::older_enterprise(404, Some(ErrorCode::Unsupported), true)]
    #[case::older_proxy(404, None, true)]
    #[case::method_not_allowed(405, None, true)]
    #[case::not_implemented(501, None, true)]
    #[case::missing_or_hidden(404, Some(ErrorCode::TableNotFound), false)]
    #[case::unauthorized(401, None, false)]
    #[case::forbidden(403, None, false)]
    #[case::server_error(500, None, false)]
    #[tokio::test]
    async fn function_refresh_wait_preserves_errors_and_falls_back_for_missing_routes(
        #[case] status: u16,
        #[case] code: Option<ErrorCode>,
        #[case] falls_back: bool,
    ) {
        let requests = Arc::new(AtomicUsize::new(0));
        let count = requests.clone();
        let conn = Connection::new_with_handler(move |request| {
            let (path, status, response) = match count.fetch_add(1, Ordering::SeqCst) {
                0 => (
                    "/v1/jobs/describe",
                    200,
                    r#"{"job_id":"job-1","job_type":"function_refresh","job_state":"IN_PROGRESS"}"#.to_string(),
                ),
                1 => (
                    "/v1/jobs/wait",
                    status,
                    code.as_ref().map_or_else(String::new, |code| {
                        serde_json::json!({"code": code.as_u32(), "error": "Unable to wait for job"})
                            .to_string()
                    }),
                ),
                2 if falls_back => (
                    "/v1/jobs/describe",
                    200,
                    r#"{"job_id":"job-1","job_type":"function_refresh","job_state":"DONE","result":8}"#.to_string(),
                ),
                _ => panic!("unexpected job request"),
            };
            assert_eq!(request.url().path(), path);
            let payload: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            assert_eq!(payload["job_id"], "job-1");
            http::Response::builder()
                .status(status)
                .body(response)
                .unwrap()
        });
        let job = conn
            .open_job("job-1")
            .await
            .unwrap()
            .into_typed::<u64>()
            .unwrap();
        let result = job.wait().await;
        if falls_back {
            assert_eq!(result.unwrap(), 8);
            assert_eq!(requests.load(Ordering::SeqCst), 3);
        } else {
            assert!(matches!(
                result,
                Err(Error::Http { status_code: Some(actual), .. }) if actual.as_u16() == status
            ));
            assert_eq!(requests.load(Ordering::SeqCst), 2);
        }
    }

    #[tokio::test]
    async fn capacity_status_requires_an_active_function_refresh() {
        for (job_type, lifecycle, phase, paused_at) in [
            (
                "create_index",
                "in_progress",
                Some("waiting_for_capacity"),
                None,
            ),
            (
                "function_refresh",
                "in_progress",
                Some("waiting_for_capacity"),
                Some(42),
            ),
            (
                "function_refresh",
                "queued",
                Some("waiting_for_capacity"),
                None,
            ),
            ("function_refresh", "in_progress", None, None),
        ] {
            let conn = Connection::new_with_handler(move |_| {
                http::Response::builder().status(200).body(
                    serde_json::json!({
                        "job_id": "job-1", "job_type": job_type, "job_state": "IN_PROGRESS",
                        "lifecycle_state": lifecycle, "phase": phase, "paused_at_millis": paused_at
                    }).to_string()
                ).unwrap()
            });
            let job = conn.open_job("job-1").await.unwrap();
            assert_eq!(job.status().await.unwrap(), "running");
        }
    }

    #[tokio::test]
    async fn test_conn_job_waits_to_done() {
        let polls = Arc::new(AtomicUsize::new(0));
        let polls_ref = polls.clone();
        let conn = Connection::new_with_handler(move |request| {
            assert_eq!(request.url().path(), "/v1/jobs/describe");
            // Two in-progress answers: one for the load, one for the first
            // status poll.
            let state = if polls_ref.fetch_add(1, Ordering::SeqCst) < 2 {
                "IN_PROGRESS"
            } else {
                "DONE"
            };
            http::Response::builder()
                .status(200)
                .body(format!(
                    r#"{{"job_id": "job-1", "job_type": "create_function", "job_state": "{}", "creation_ms": 1, "result": {{"name": "embed", "version": "1"}}}}"#,
                    state
                ))
                .unwrap()
        });
        let job = conn.open_job("job-1").await.unwrap();
        assert_eq!(job.id(), Some("job-1"));
        // Opening already answered the state; no extra call needed for it.
        assert_eq!(job.state().as_deref(), Some("running"));
        assert_eq!(job.status().await.unwrap(), "running");
        job.wait().await.unwrap();
        assert_eq!(job.status().await.unwrap(), "finished");
        assert!(polls.load(Ordering::SeqCst) >= 4);
    }
    #[tokio::test]
    async fn test_create_materialized_view_validates_before_submission() {
        let db = super::RemoteDatabase::new_mock(|_| -> http::Response<String> {
            panic!("materialized-view creation must not send REST requests")
        });
        for seconds in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            let result = db
                .create_materialized_view_async(CreateMaterializedViewRequest {
                    gpu_class: Default::default(),
                    gpu_count: Default::default(),
                    total_cpu_millis: None,
                    total_memory_bytes: None,
                    total_gpu_count: None,

                    exist_ok: false,
                    name: "adults".into(),
                    namespace_path: vec![],
                    query: "SELECT * FROM people".into(),
                    with_no_data: false,
                    auto_refresh_enabled: None,
                    auto_refresh_interval_seconds: Some(seconds),
                })
                .await;
            assert!(matches!(result, Err(Error::InvalidInput { .. })));
        }
    }

    /// The node table names its properties and the edge table leaves them
    /// out, which means every column.
    fn social_graph() -> PropertyGraphDefinition {
        PropertyGraphDefinition {
            nodes: vec![NodeTable::new("person", "person_id", "Person").properties(["name"])],
            edges: vec![EdgeTable::new(
                "knows",
                "KNOWS",
                Endpoint::new("src_id", "person", "person_id"),
                Endpoint::new("dst_id", "person", "person_id"),
            )],
        }
    }

    /// `social_graph` as create resolves it: each table's properties listed,
    /// the key and endpoint columns among them.
    fn resolved_social_graph() -> PropertyGraphDefinition {
        let mut graph = social_graph();
        graph.nodes[0].properties = Some(vec!["person_id".into(), "name".into()]);
        graph.edges[0].properties = Some(vec!["src_id".into(), "dst_id".into(), "since".into()]);
        graph
    }

    fn property_graph_body(name: &str, namespace: &[&str]) -> String {
        let mut body = serde_json::to_value(resolved_social_graph()).unwrap();
        let fields = body.as_object_mut().unwrap();
        fields.insert("name".into(), name.into());
        fields.insert("namespace".into(), namespace.into());
        body.to_string()
    }

    #[tokio::test]
    async fn test_create_property_graph_posts_the_definition_and_returns_the_resolved_one() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(
                request.url().path(),
                "/v1/property_graph/analytics$social/create"
            );
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            // The name and its namespace address the graph in the path, so the
            // body is the definition alone.
            assert_eq!(
                body,
                serde_json::json!({
                    "nodes": [{"table": "person", "key": "person_id", "label": "Person",
                               "properties": ["name"]}],
                    "edges": [{"table": "knows", "label": "KNOWS",
                               "source": {"column": "src_id",
                                          "references": {"table": "person",
                                                         "column": "person_id"}},
                               "destination": {"column": "dst_id",
                                               "references": {"table": "person",
                                                              "column": "person_id"}}}]
                })
            );
            http::Response::builder()
                .status(200)
                .body(property_graph_body("social", &["analytics"]))
                .unwrap()
        });
        let graph = conn
            .create_property_graph("social", &social_graph(), &["analytics".into()])
            .await
            .unwrap();
        assert_eq!(graph.name, "social");
        assert_eq!(graph.namespace_path, vec!["analytics".to_string()]);
        assert_eq!(graph.definition, resolved_social_graph());
    }

    #[tokio::test]
    async fn test_describe_and_drop_address_the_property_graph_in_the_path() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/property_graph/social/describe");
            assert_eq!(request.body().unwrap().as_bytes().unwrap(), b"{}");
            http::Response::builder()
                .status(200)
                .body(property_graph_body("social", &[]))
                .unwrap()
        });
        let graph = conn.describe_property_graph("social", &[]).await.unwrap();
        assert!(graph.namespace_path.is_empty());
        assert_eq!(graph.definition, resolved_social_graph());

        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::POST);
            assert_eq!(
                request.url().path(),
                "/v1/property_graph/analytics$social/drop"
            );
            assert!(request.body().is_none(), "{:?}", request.body());
            http::Response::builder().status(200).body("{}").unwrap()
        });
        conn.drop_property_graph("social", &["analytics".into()])
            .await
            .unwrap();
    }

    /// An accepted drop hands back the job deleting the definition, and the
    /// waiting `drop_property_graph` waits on it.
    #[tokio::test]
    async fn test_drop_property_graph_waits_for_the_cleanup_job() {
        let db = super::RemoteDatabase::new_mock(|_| {
            http::Response::builder()
                .status(202)
                .body(r#"{"job_id":"j1-pg-drop"}"#)
                .unwrap()
        });
        let job = db.drop_property_graph_async("social", &[]).await.unwrap();
        assert_eq!(job.id(), Some("j1-pg-drop"));

        let requests = Arc::new(AtomicUsize::new(0));
        let conn = Connection::new_with_handler({
            let requests = requests.clone();
            move |request| match (
                requests.fetch_add(1, Ordering::SeqCst),
                request.url().path(),
            ) {
                (0, "/v1/property_graph/social/drop") => http::Response::builder()
                    .status(202)
                    .body(r#"{"job_id":"j1-pg-drop"}"#)
                    .unwrap(),
                (1, "/v1/jobs/describe") => {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body, serde_json::json!({"job_id": "j1-pg-drop"}));
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"job_id":"j1-pg-drop","job_state":"DONE"}"#)
                        .unwrap()
                }
                (n, path) => panic!("unexpected request {n}: {path}"),
            }
        });
        conn.drop_property_graph("social", &[]).await.unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_drop_property_graph_rejects_an_unexpected_response() {
        let db = super::RemoteDatabase::new_mock(|_| {
            http::Response::builder().status(200).body("{}").unwrap()
        });
        let job = db.drop_property_graph_async("social", &[]).await.unwrap();
        assert_eq!(job.id(), None);
        job.wait().await.unwrap();

        for (status, body, expected) in [
            (202, "{}", "valid job_id"),
            (202, r#"{"job_id":""}"#, "valid job_id"),
            (204, "", "200 OK or 202 Accepted"),
        ] {
            let db = super::RemoteDatabase::new_mock(move |_| {
                http::Response::builder().status(status).body(body).unwrap()
            });
            let error = db
                .drop_property_graph_async("social", &[])
                .await
                .err()
                .unwrap();
            assert!(error.to_string().contains(expected), "{error}");
        }
    }

    /// A graph the database does not hold is the service's 404, kept as the
    /// status of the error so a caller can tell it from a refused request.
    #[tokio::test]
    async fn test_a_missing_property_graph_reports_not_found() {
        let conn = Connection::new_with_handler(|_| {
            http::Response::builder()
                .status(404)
                .body("property graph 'social' not found")
                .unwrap()
        });
        let not_found = |error: Error| {
            assert!(
                matches!(
                    error,
                    Error::Http {
                        status_code: Some(http::StatusCode::NOT_FOUND),
                        ..
                    }
                ),
                "{error:?}"
            );
        };
        not_found(
            conn.describe_property_graph("social", &[])
                .await
                .unwrap_err(),
        );
        not_found(conn.drop_property_graph("social", &[]).await.unwrap_err());
    }

    #[tokio::test]
    async fn test_list_property_graphs_walks_pages() {
        let conn = Connection::new_with_handler(|request| {
            assert_eq!(request.method(), &reqwest::Method::GET);
            assert_eq!(request.url().path(), "/v1/namespace/$/property_graph/list");
            let page = request
                .url()
                .query_pairs()
                .find(|(key, _)| key == "page_token")
                .map(|(_, value)| value.into_owned());
            let body = match page.as_deref() {
                None => r#"{"property_graphs":["social"],"page_token":"p2"}"#,
                Some("p2") => r#"{"property_graphs":["payments"]}"#,
                Some(other) => panic!("unexpected page token: {other}"),
            };
            http::Response::builder().status(200).body(body).unwrap()
        });
        assert_eq!(
            conn.list_property_graphs(&[], Default::default())
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
            vec!["social".to_string(), "payments".to_string()]
        );
    }

    /// A name carrying the delimiter would split back apart as a different
    /// graph, so it is refused before it reaches a route.
    #[tokio::test]
    async fn test_property_graph_names_that_would_resplit_are_refused() {
        let conn = Connection::new_with_handler(|_| -> http::Response<String> {
            panic!("an invalid identifier must not reach the service")
        });
        for (name, namespace) in [
            ("analytics$social", vec![]),
            ("social", vec!["ana$lytics".to_string()]),
            ("", vec![]),
            ("..", vec![]),
        ] {
            let error = match conn.describe_property_graph(name, &namespace).await {
                Ok(_) => panic!("accepted {name:?} in {namespace:?}"),
                Err(error) => error.to_string(),
            };
            assert!(
                error.contains("property graph name") || error.contains("namespace component"),
                "{error}"
            );
        }
    }
}
