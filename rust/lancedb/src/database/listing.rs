// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Provides the `ListingDatabase`, a simple database where tables are folders in a directory

use std::collections::HashSet;
use std::fs::create_dir_all;
use std::{collections::HashMap, sync::Arc};

use lance::dataset::{FeatureChange, FeatureSet, ReadParams, WriteMode, builder::DatasetBuilder};
use lance::io::{ObjectStore, ObjectStoreParams, WrappingObjectStore};
use lance_datafusion::utils::StreamingWriteSource;
use lance_file::version::LanceFileVersion;
use lance_io::object_store::{ReadDirOptions, StorageOptionsAccessor, StorageOptionsProvider};
use lance_table::io::commit::commit_handler_from_url;
use object_store::local::LocalFileSystem;
use snafu::ResultExt;

use crate::blob::ensure_blob_storage_version;
use crate::connection::ConnectRequest;
use crate::database::ReadConsistency;
use crate::database::namespace::LanceNamespaceDatabase;
use crate::error::{BoxError, CreateDirSnafu, Error, Result, TableNotFoundHint};
use crate::io::object_store::MirroringObjectStoreWrapper;
use crate::table::NativeTable;
use crate::utils::{PatchStoreParam, validate_table_name};

use lance_namespace::models::{
    CreateNamespaceRequest, CreateNamespaceResponse, DescribeNamespaceRequest,
    DescribeNamespaceResponse, DropNamespaceRequest, DropNamespaceResponse, ListNamespacesRequest,
    ListNamespacesResponse, ListTablesRequest, ListTablesResponse,
};

use super::{
    BaseTable, CloneTableRequest, CreateTableMode, CreateTableRequest, Database, DatabaseOptions,
    OpenTableRequest, TableNamesRequest,
};

/// File extension to indicate a lance table
pub const LANCE_FILE_EXTENSION: &str = "lance";

pub const OPT_NEW_TABLE_STORAGE_VERSION: &str = "new_table_data_storage_version";
pub const OPT_NEW_TABLE_V2_MANIFEST_PATHS: &str = "new_table_enable_v2_manifest_paths";
pub const OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS: &str = "new_table_enable_stable_row_ids";
pub const OPT_AUTO_CLEANUP_INTERVAL: &str = "auto_cleanup_interval";
pub const OPT_AUTO_CLEANUP_OLDER_THAN_SECS: &str = "auto_cleanup_older_than_secs";

/// Controls how new tables should be created
#[derive(Clone, Debug, Default)]
pub struct NewTableConfig {
    /// The storage version to use for new tables
    ///
    /// If unset, then the latest stable version will be used
    pub data_storage_version: Option<LanceFileVersion>,
    /// Whether to enable V2 manifest paths for new tables
    ///
    /// V2 manifest paths are more efficient than V2 manifest paths but are not
    /// supported by old clients.
    pub enable_v2_manifest_paths: Option<bool>,
    /// Whether to enable stable row IDs for new tables
    ///
    /// When enabled, row IDs remain stable after compaction, update, delete,
    /// and merges. This is useful for materialized views and other use cases
    /// that need to track source rows across these operations.
    pub enable_stable_row_ids: Option<bool>,
    /// The auto cleanup interval for new tables
    ///
    /// Set to 0 to disable auto cleanup. If unset, the Lance default is used.
    pub auto_cleanup_interval: Option<u64>,
    /// The minimum age of versions to clean up, in seconds
    pub auto_cleanup_older_than_secs: Option<u64>,
}

impl NewTableConfig {
    /// Set the features and the data file version of a new table. A version that the
    /// request names wins over its edition, and its edition wins over this config.
    pub(crate) fn apply_features(
        &self,
        request: &CreateTableRequest,
        params: &mut lance::dataset::WriteParams,
    ) -> Result<()> {
        params.features = requested_features(request)?;
        // The caller's write params may name the edition instead of the request.
        if params.features.edition().is_none() {
            params.data_storage_version = params.data_storage_version.or(self.data_storage_version);
        }
        Ok(())
    }
}

/// The edition and features that a request names, in its own fields or in its write
/// params.
pub(crate) fn requested_features(request: &CreateTableRequest) -> Result<FeatureChange> {
    let in_params = request
        .write_options
        .lance_write_params
        .as_ref()
        .map(|params| &params.features)
        .filter(|features| !features.is_empty());
    if request.edition.is_none() && request.features.is_empty() {
        return Ok(in_params.cloned().unwrap_or_default());
    }
    if in_params.is_some() {
        return Err(Error::InvalidInput {
            message: "Set the edition and features on the request or in its write params, not both"
                .to_string(),
        });
    }
    let none: &[String] = &[];
    Ok(FeatureChange::parse(
        request.edition.as_deref(),
        &request.features,
        none,
    )?)
}

/// Opening an existing table does not change its features, so refuse a create in
/// `exist_ok` mode that asks for one the table lacks.
pub(crate) async fn ensure_existing_has_features(
    table: &Arc<dyn BaseTable>,
    requested: &FeatureChange,
) -> Result<()> {
    let Some(table) = table.as_native() else {
        return Ok(());
    };
    let wanted: Vec<_> = requested.apply(FeatureSet::default())?.known().collect();
    let dataset = table.dataset.get().await?;
    let operation = format!("Creating table '{}', which already exists,", table.name());
    Ok(dataset.features().ensure_enabled(&wanted, operation)?)
}

/// Options specific to the listing database
#[derive(Debug, Default, Clone)]
pub struct ListingDatabaseOptions {
    /// Controls what kind of Lance tables will be created by this database
    pub new_table_config: NewTableConfig,
    /// Storage options configure the storage layer (e.g. S3, GCS, Azure, etc.)
    ///
    /// These are used to create/list tables and they are inherited by all tables
    /// opened by this database.
    ///
    /// See available options at <https://docs.lancedb.com/storage/>
    pub storage_options: HashMap<String, String>,
}

impl ListingDatabaseOptions {
    /// Create a new builder for the listing database options
    pub fn builder() -> ListingDatabaseOptionsBuilder {
        ListingDatabaseOptionsBuilder::new()
    }

    pub(crate) fn parse_from_map(map: &HashMap<String, String>) -> Result<Self> {
        let new_table_config = NewTableConfig {
            data_storage_version: map
                .get(OPT_NEW_TABLE_STORAGE_VERSION)
                .map(|s| s.parse())
                .transpose()?,
            enable_v2_manifest_paths: map
                .get(OPT_NEW_TABLE_V2_MANIFEST_PATHS)
                .map(|s| {
                    s.parse::<bool>().map_err(|_| Error::InvalidInput {
                        message: format!(
                            "enable_v2_manifest_paths must be a boolean, received {}",
                            s
                        ),
                    })
                })
                .transpose()?,
            enable_stable_row_ids: map
                .get(OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS)
                .map(|s| {
                    s.parse::<bool>().map_err(|_| Error::InvalidInput {
                        message: format!("enable_stable_row_ids must be a boolean, received {}", s),
                    })
                })
                .transpose()?,
            auto_cleanup_interval: map
                .get(OPT_AUTO_CLEANUP_INTERVAL)
                .map(|s| {
                    s.parse::<u64>().map_err(|_| Error::InvalidInput {
                        message: format!(
                            "auto_cleanup_interval must be a non-negative integer, received {}",
                            s
                        ),
                    })
                })
                .transpose()?,
            auto_cleanup_older_than_secs: map
                .get(OPT_AUTO_CLEANUP_OLDER_THAN_SECS)
                .map(|s| {
                    s.parse::<u64>().map_err(|_| Error::InvalidInput {
                        message: format!(
                            "auto_cleanup_older_than_secs must be a non-negative integer, received {}",
                            s
                        ),
                    })
                })
                .transpose()?,
        };
        // We just assume that any options that are not new table config options are storage options
        let storage_options = map
            .iter()
            .filter(|(key, _)| {
                key.as_str() != OPT_NEW_TABLE_STORAGE_VERSION
                    && key.as_str() != OPT_NEW_TABLE_V2_MANIFEST_PATHS
                    && key.as_str() != OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS
                    && key.as_str() != OPT_AUTO_CLEANUP_INTERVAL
                    && key.as_str() != OPT_AUTO_CLEANUP_OLDER_THAN_SECS
            })
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        Ok(Self {
            new_table_config,
            storage_options,
        })
    }
}

impl DatabaseOptions for ListingDatabaseOptions {
    fn serialize_into_map(&self, map: &mut HashMap<String, String>) {
        for (key, value) in &self.storage_options {
            map.insert(key.clone(), value.clone());
        }
        if let Some(storage_version) = &self.new_table_config.data_storage_version {
            map.insert(
                OPT_NEW_TABLE_STORAGE_VERSION.to_string(),
                storage_version.to_string(),
            );
        }
        if let Some(enable_v2_manifest_paths) = self.new_table_config.enable_v2_manifest_paths {
            map.insert(
                OPT_NEW_TABLE_V2_MANIFEST_PATHS.to_string(),
                enable_v2_manifest_paths.to_string(),
            );
        }
        if let Some(enable_stable_row_ids) = self.new_table_config.enable_stable_row_ids {
            map.insert(
                OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS.to_string(),
                enable_stable_row_ids.to_string(),
            );
        }
        if let Some(auto_cleanup_interval) = self.new_table_config.auto_cleanup_interval {
            map.insert(
                OPT_AUTO_CLEANUP_INTERVAL.to_string(),
                auto_cleanup_interval.to_string(),
            );
        }
        if let Some(auto_cleanup_older_than_secs) =
            self.new_table_config.auto_cleanup_older_than_secs
        {
            map.insert(
                OPT_AUTO_CLEANUP_OLDER_THAN_SECS.to_string(),
                auto_cleanup_older_than_secs.to_string(),
            );
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct ListingDatabaseOptionsBuilder {
    options: ListingDatabaseOptions,
}

impl ListingDatabaseOptionsBuilder {
    pub fn new() -> Self {
        Self {
            options: ListingDatabaseOptions::default(),
        }
    }
}

impl ListingDatabaseOptionsBuilder {
    /// Set the storage version to use for new tables
    ///
    /// # Arguments
    ///
    /// * `data_storage_version` - The storage version to use for new tables
    pub fn data_storage_version(mut self, data_storage_version: LanceFileVersion) -> Self {
        self.options.new_table_config.data_storage_version = Some(data_storage_version);
        self
    }

    /// Enable V2 manifest paths for new tables
    ///
    /// # Arguments
    ///
    /// * `enable_v2_manifest_paths` - Whether to enable V2 manifest paths for new tables
    pub fn enable_v2_manifest_paths(mut self, enable_v2_manifest_paths: bool) -> Self {
        self.options.new_table_config.enable_v2_manifest_paths = Some(enable_v2_manifest_paths);
        self
    }

    /// Set the auto cleanup interval for new tables.
    pub fn auto_cleanup_interval(mut self, interval: u64) -> Self {
        self.options.new_table_config.auto_cleanup_interval = Some(interval);
        self
    }

    /// Set the minimum age in seconds for auto cleanup.
    pub fn auto_cleanup_older_than_secs(mut self, older_than_secs: u64) -> Self {
        self.options.new_table_config.auto_cleanup_older_than_secs = Some(older_than_secs);
        self
    }

    /// Set an option for the storage layer.
    ///
    /// See available options at <https://docs.lancedb.com/storage/>
    pub fn storage_option(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.options
            .storage_options
            .insert(key.into(), value.into());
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
            self.options
                .storage_options
                .insert(key.into(), value.into());
        }
        self
    }

    /// Build the options
    pub fn build(self) -> ListingDatabaseOptions {
        self.options
    }
}

/// A database that stores tables in a flat directory structure
///
/// Tables are stored as directories in the base path of the object store.
///
/// It is called a "listing database" because we use a "list directory" operation
/// to discover what tables are available.  Table names are determined from the directory
/// names.
///
/// For example, given the following directory structure:
///
/// ```text
/// /data
///  /table1.lance
///  /table2.lance
/// ```
///
/// We will have two tables named `table1` and `table2`.
#[derive(Debug)]
pub struct ListingDatabase {
    object_store: Arc<ObjectStore>,
    query_string: Option<String>,

    pub(crate) uri: String,
    pub(crate) base_path: object_store::path::Path,

    // the object store wrapper to use on write path
    pub(crate) store_wrapper: Option<Arc<dyn WrappingObjectStore>>,

    read_consistency_interval: Option<std::time::Duration>,

    // Storage options to be inherited by tables created from this connection
    storage_options: HashMap<String, String>,

    // Dynamic storage options provider for automatic credential refresh
    pub(crate) storage_options_provider: Option<Arc<dyn StorageOptionsProvider>>,

    // Options for tables created by this connection
    new_table_config: NewTableConfig,

    // Session for object stores and caching
    session: Arc<lance::session::Session>,

    // Namespace-backed database for child namespace operations
    namespace_database: Arc<LanceNamespaceDatabase>,
}

impl std::fmt::Display for ListingDatabase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ListingDatabase(uri={}, read_consistency_interval={})",
            self.uri,
            match self.read_consistency_interval {
                None => {
                    "None".to_string()
                }
                Some(duration) => {
                    format!("{}s", duration.as_secs_f64())
                }
            }
        )
    }
}

const LANCE_EXTENSION: &str = "lance";

/// The table a listed child of the database names, or `None` if the child is not a table.
///
/// A table is the directory `<name>.lance`; a loose file or any other directory under the
/// database prefix belongs to something else. `dir_suffix` is `.lance`, built once by the
/// caller rather than per child.
/// The table a listed child directory holds, or `None` if it is not a table at all.
///
/// Only directories are considered, so a loose object named like a table is not one.
fn table_name<'a>(location: &'a object_store::path::Path, dir_suffix: &str) -> Option<&'a str> {
    location
        .filename()?
        .strip_suffix(dir_suffix)
        .filter(|name| !name.is_empty())
}
const ENGINE: &str = "engine";
const MIRRORED_STORE: &str = "mirroredStore";

/// A connection to LanceDB
impl ListingDatabase {
    pub(crate) fn build_namespace_client_properties(
        uri: &str,
        storage_options: &HashMap<String, String>,
        namespace_client_properties: HashMap<String, String>,
    ) -> HashMap<String, String> {
        let mut properties = namespace_client_properties;
        properties.insert("root".to_string(), uri.to_string());
        for (key, value) in storage_options {
            properties.insert(format!("storage.{}", key), value.clone());
        }
        properties
    }

    pub(crate) fn build_manifest_enabled_namespace_client_properties(
        uri: &str,
        storage_options: &HashMap<String, String>,
        namespace_client_properties: HashMap<String, String>,
    ) -> HashMap<String, String> {
        let mut properties = Self::build_namespace_client_properties(
            uri,
            storage_options,
            namespace_client_properties,
        );
        properties.insert("manifest_enabled".to_string(), "true".to_string());
        properties.insert(
            "dir_listing_to_manifest_migration_enabled".to_string(),
            "true".to_string(),
        );
        properties
    }

    async fn connect_namespace_database(
        uri: &str,
        storage_options: HashMap<String, String>,
        namespace_client_properties: HashMap<String, String>,
        read_consistency_interval: Option<std::time::Duration>,
        session: Arc<lance::session::Session>,
        new_table_config: NewTableConfig,
    ) -> Result<Arc<LanceNamespaceDatabase>> {
        let ns_properties = Self::build_namespace_client_properties(
            uri,
            &storage_options,
            namespace_client_properties,
        );
        Ok(Arc::new(
            LanceNamespaceDatabase::connect_with_new_table_config(
                "dir",
                ns_properties,
                storage_options,
                read_consistency_interval,
                Some(session),
                HashSet::new(),
                new_table_config,
            )
            .await?,
        ))
    }

    fn storage_base_uri(uri: &str) -> String {
        let Ok(mut url) = url::Url::parse(uri) else {
            return uri.to_string();
        };
        url.set_query(None);
        let Some((storage_scheme, _commit_scheme)) = url.scheme().split_once('+') else {
            return url.to_string();
        };
        let storage_scheme = storage_scheme.to_string();
        let _ = url.set_scheme(&storage_scheme);
        url.to_string()
    }

    fn build_object_store_params(storage_options: &HashMap<String, String>) -> ObjectStoreParams {
        ObjectStoreParams {
            storage_options_accessor: if storage_options.is_empty() {
                None
            } else {
                Some(Arc::new(StorageOptionsAccessor::with_static_options(
                    storage_options.clone(),
                )))
            },
            ..Default::default()
        }
    }

    async fn prepare_namespace_root(
        uri: &str,
        storage_options: &HashMap<String, String>,
        session: Arc<lance::session::Session>,
    ) -> Result<String> {
        let os_params = Self::build_object_store_params(storage_options);
        match url::Url::parse(uri) {
            Ok(url) if url.scheme().len() == 1 && cfg!(windows) => {
                let (object_store, _) =
                    ObjectStore::from_uri_and_params(session.store_registry(), uri, &os_params)
                        .await?;
                if object_store.is_local() {
                    Self::try_create_dir(uri).context(CreateDirSnafu { path: uri })?;
                }
                Ok(uri.to_string())
            }
            Ok(mut url) => {
                if url.scheme().contains('+') {
                    return Err(Error::NotSupported {
                        message: "commit engine URI schemes are not supported for manifest-enabled namespace connections".to_string(),
                    });
                }

                for (key, value) in url.query_pairs() {
                    if key == ENGINE {
                        return Err(Error::NotSupported {
                            message: format!(
                                "commit engine '{}' is not supported for manifest-enabled namespace connections",
                                value
                            ),
                        });
                    } else if key == MIRRORED_STORE {
                        return Err(Error::NotSupported {
                            message: "mirrored store is not supported for manifest-enabled namespace connections"
                                .to_string(),
                        });
                    }
                }

                url.set_query(None);
                let plain_uri = url.to_string();

                let (object_store, _) = ObjectStore::from_uri_and_params(
                    session.store_registry(),
                    &plain_uri,
                    &os_params,
                )
                .await?;
                if object_store.is_local() {
                    Self::try_create_dir(&plain_uri).context(CreateDirSnafu {
                        path: plain_uri.clone(),
                    })?;
                }

                Ok(plain_uri)
            }
            Err(_) => {
                let (object_store, _) =
                    ObjectStore::from_uri_and_params(session.store_registry(), uri, &os_params)
                        .await?;
                if object_store.is_local() {
                    Self::try_create_dir(uri).context(CreateDirSnafu { path: uri })?;
                }
                Ok(uri.to_string())
            }
        }
    }

    pub(crate) async fn connect_manifest_enabled_namespace_database(
        request: &ConnectRequest,
    ) -> Result<LanceNamespaceDatabase> {
        let options = ListingDatabaseOptions::parse_from_map(&request.options)?;
        let session = request
            .session
            .clone()
            .unwrap_or_else(|| Arc::new(lance::session::Session::default()));
        let namespace_root =
            Self::prepare_namespace_root(&request.uri, &options.storage_options, session.clone())
                .await?;
        let ns_properties = Self::build_manifest_enabled_namespace_client_properties(
            &namespace_root,
            &options.storage_options,
            request.namespace_client_properties.clone(),
        );

        LanceNamespaceDatabase::connect_with_new_table_config(
            "dir",
            ns_properties,
            options.storage_options,
            request.read_consistency_interval,
            Some(session),
            HashSet::new(),
            options.new_table_config,
        )
        .await
        .map(|db| db.with_uri(request.uri.clone()))
    }

    /// Connect to a listing database
    ///
    /// The URI should be a path to a directory where the tables are stored.
    ///
    /// See [`ListingDatabaseOptions`] for options that can be set on the connection (via
    /// `storage_options`).
    pub async fn connect_with_options(request: &ConnectRequest) -> Result<Self> {
        let uri = &request.uri;
        let parse_res = url::Url::parse(uri);

        let options = ListingDatabaseOptions::parse_from_map(&request.options)?;

        // TODO: pass params regardless of OS
        match parse_res {
            Ok(url) if url.scheme().len() == 1 && cfg!(windows) => {
                Self::open_path(
                    uri,
                    request.read_consistency_interval,
                    options.new_table_config,
                    options.storage_options,
                    request.namespace_client_properties.clone(),
                    request.session.clone(),
                )
                .await
            }
            Ok(mut url) => {
                // iter thru the query params and extract the commit store param
                let mut engine = None;
                let mut mirrored_store = None;
                let mut filtered_queries = vec![];

                // WARNING: specifying engine is NOT a publicly supported feature in lancedb yet
                // THE API WILL CHANGE
                for (key, value) in url.query_pairs() {
                    if key == ENGINE {
                        engine = Some(value.to_string());
                    } else if key == MIRRORED_STORE {
                        if cfg!(windows) {
                            return Err(Error::NotSupported {
                                message: "mirrored store is not supported on windows".into(),
                            });
                        }
                        mirrored_store = Some(value.to_string());
                    } else {
                        // to owned so we can modify the url
                        filtered_queries.push((key.to_string(), value.to_string()));
                    }
                }

                // Filter out the commit store query param -- it's a lancedb param
                url.query_pairs_mut().clear();
                url.query_pairs_mut().extend_pairs(filtered_queries);
                // Take a copy of the query string so we can propagate it to lance.
                // `query_pairs_mut()` leaves the URL with `Some("")` even when no
                // pairs survive (or none existed in the first place), so an empty
                // string here must be treated the same as "no query" — otherwise
                // every table URI ends up with a trailing `?`, which makes downstream
                // sub-paths (e.g. RTE gen paths) re-parse as path=<base table> +
                // query=<sub-path>, causing Lance to find the base table dataset
                // when looking up the sub-path.
                let query_string = url.query().filter(|q| !q.is_empty()).map(|s| s.to_string());
                // clear the query string so we can use the url as the base uri
                // use .set_query(None) instead of .set_query("") because the latter
                // will add a trailing '?' to the url
                url.set_query(None);

                let storage_base_uri = Self::storage_base_uri(url.as_str());

                let table_base_uri = if let Some(store) = engine {
                    static WARN_ONCE: std::sync::Once = std::sync::Once::new();
                    WARN_ONCE.call_once(|| {
                        log::warn!("Specifying engine is not a publicly supported feature in lancedb yet. THE API WILL CHANGE");
                    });
                    let old_scheme = url.scheme().to_string();
                    let new_scheme = format!("{}+{}", old_scheme, store);
                    url.to_string().replacen(&old_scheme, &new_scheme, 1)
                } else {
                    url.to_string()
                };

                let session = request
                    .session
                    .clone()
                    .unwrap_or_else(|| Arc::new(lance::session::Session::default()));
                let os_params = Self::build_object_store_params(&options.storage_options);
                let (object_store, base_path) = ObjectStore::from_uri_and_params(
                    session.store_registry(),
                    &storage_base_uri,
                    &os_params,
                )
                .await?;
                if object_store.is_local() {
                    Self::try_create_dir(&storage_base_uri).context(CreateDirSnafu {
                        path: storage_base_uri.clone(),
                    })?;
                }

                let write_store_wrapper = match mirrored_store {
                    Some(path) => {
                        let mirrored_store = LocalFileSystem::new_with_prefix(path)?;
                        let wrapper = MirroringObjectStoreWrapper::new_local(mirrored_store);
                        Some(Arc::new(wrapper) as Arc<dyn WrappingObjectStore>)
                    }
                    None => None,
                };

                let namespace_database = Self::connect_namespace_database(
                    &storage_base_uri,
                    options.storage_options.clone(),
                    request.namespace_client_properties.clone(),
                    request.read_consistency_interval,
                    session.clone(),
                    options.new_table_config.clone(),
                )
                .await?;

                Ok(Self {
                    uri: table_base_uri,
                    query_string,
                    base_path,
                    object_store,
                    store_wrapper: write_store_wrapper,
                    read_consistency_interval: request.read_consistency_interval,
                    storage_options: options.storage_options,
                    storage_options_provider: None,
                    new_table_config: options.new_table_config,
                    session,
                    namespace_database,
                })
            }
            Err(_) => {
                Self::open_path(
                    uri,
                    request.read_consistency_interval,
                    options.new_table_config,
                    options.storage_options,
                    request.namespace_client_properties.clone(),
                    request.session.clone(),
                )
                .await
            }
        }
    }

    async fn open_path(
        path: &str,
        read_consistency_interval: Option<std::time::Duration>,
        new_table_config: NewTableConfig,
        storage_options: HashMap<String, String>,
        namespace_client_properties: HashMap<String, String>,
        session: Option<Arc<lance::session::Session>>,
    ) -> Result<Self> {
        let session = session.unwrap_or_else(|| Arc::new(lance::session::Session::default()));
        let os_params = Self::build_object_store_params(&storage_options);
        let (object_store, base_path) =
            ObjectStore::from_uri_and_params(session.store_registry(), path, &os_params).await?;
        if object_store.is_local() {
            Self::try_create_dir(path).context(CreateDirSnafu { path })?;
        }

        let namespace_database = Self::connect_namespace_database(
            path,
            storage_options.clone(),
            namespace_client_properties,
            read_consistency_interval,
            session.clone(),
            new_table_config.clone(),
        )
        .await?;

        Ok(Self {
            uri: path.to_string(),
            query_string: None,
            base_path,
            object_store,
            store_wrapper: None,
            read_consistency_interval,
            storage_options,
            storage_options_provider: None,
            new_table_config,
            session,
            namespace_database,
        })
    }

    /// Try to create a local directory to store the lancedb dataset
    fn try_create_dir(path: &str) -> core::result::Result<(), std::io::Error> {
        let local_path = url::Url::parse(path)
            .ok()
            .filter(|url| url.scheme() == "file")
            .and_then(|url| url.to_file_path().ok())
            .unwrap_or_else(|| {
                // Strip file:// or file:/ scheme if present to get the actual filesystem path
                // Note: file:///path becomes file:/path after url.to_string(), so we need to handle both
                let fs_path = if let Some(stripped) = path.strip_prefix("file://") {
                    stripped
                } else if let Some(stripped) = path.strip_prefix("file:") {
                    stripped
                } else {
                    path
                };
                #[cfg(windows)]
                let fs_path = if fs_path.len() >= 3
                    && fs_path.starts_with('/')
                    && fs_path.as_bytes()[1].is_ascii_alphabetic()
                    && fs_path.as_bytes()[2] == b':'
                {
                    &fs_path[1..]
                } else {
                    fs_path
                };
                std::path::PathBuf::from(fs_path)
            });

        if !local_path.try_exists()? {
            create_dir_all(&local_path)?;
        }
        Ok(())
    }

    /// Explain a miss caused by connecting to a Lance dataset as if it were a
    /// database directory. The connection URI is enough to name the parent and
    /// table stem, so this needs no storage probe.
    fn lance_dataset_path_hint(&self) -> Option<String> {
        let uri = self.uri.trim_end_matches(['/', '\\']);
        let (parent, file_name) = uri.rsplit_once(['/', '\\'])?;
        let stem = file_name.strip_suffix(".lance")?;
        if stem.is_empty() {
            return None;
        }
        let parent = if parent.is_empty() { "." } else { parent };
        Some(format!(
            ". The connection URI ends with '.lance', which points to a Lance dataset rather than a database directory. Connect to the parent directory '{parent}' and open table '{stem}' instead."
        ))
    }

    /// Get the URI of a table in the database.
    fn table_uri(&self, name: &str) -> Result<String> {
        validate_table_name(name)?;

        let mut uri = self.uri.clone();
        // If the URI does not end with a path separator, add one
        // Use forward slash for URIs (http://, s3://, gs://, file://, etc.)
        // Use platform-specific separator for local paths without scheme
        let has_scheme = uri.contains("://");
        let ends_with_separator = uri.ends_with('/') || uri.ends_with('\\');

        if !ends_with_separator {
            if has_scheme {
                // URIs always use forward slash
                uri.push('/');
            } else {
                // Local path without scheme - use platform separator
                uri.push(std::path::MAIN_SEPARATOR);
            }
        }
        // Append the table name with the lance file extension
        uri.push_str(&format!("{}.{}", name, LANCE_FILE_EXTENSION));

        // If there are query string set on the connection, propagate to lance
        if let Some(query) = self.query_string.as_ref() {
            uri.push('?');
            uri.push_str(query.as_str());
        }

        Ok(uri)
    }

    fn namespace_database(&self) -> Arc<LanceNamespaceDatabase> {
        self.namespace_database.clone()
    }

    async fn drop_tables(&self, names: Vec<String>) -> Result<()> {
        let object_store_params = Self::build_object_store_params(&self.storage_options);
        let mut uri = self.uri.clone();
        if let Some(query_string) = &self.query_string {
            uri.push_str(&format!("?{}", query_string));
        }
        let commit_handler = commit_handler_from_url(&uri, &Some(object_store_params)).await?;
        // Apply the write mirror to drops that Lance routes through the object
        // store. Native local directory removal goes through Lance's filesystem path.
        let drop_store = self.store_wrapper.as_ref().map(|wrapper| {
            let mut store = self.object_store.as_ref().clone();
            store.apply_wrapper(wrapper.as_ref());
            store
        });
        let drop_store = drop_store.as_ref().unwrap_or(self.object_store.as_ref());

        // One name that cannot be dropped must not strand the names after it: a caller
        // dropping every table would otherwise be left with a partly dropped database that
        // the same call cannot finish. Every name is attempted and the first failure is
        // still what the call reports, so a caller matching on the error sees what it saw
        // before.
        let mut first_error = None;
        for name in names {
            let dir_name = format!("{}.{}", name, LANCE_EXTENSION);
            let full_path = self.base_path.clone().join(dir_name.clone());

            let dropped: Result<()> = async {
                commit_handler.delete(&full_path).await?;

                drop_store
                    .remove_dir_all(full_path.clone())
                    .await
                    .map_err(|err| match err {
                        // this error is not lance::Error::DatasetNotFound, as the method
                        // `remove_dir_all` may be used to remove something not be a dataset
                        lance::Error::NotFound { .. } => Error::TableNotFound {
                            name: name.clone(),
                            source: Box::new(err),
                        },
                        _ => Error::from(err),
                    })
            }
            .await;

            if let Err(err) = dropped {
                first_error.get_or_insert(err);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Inherit storage options from the connection into the target map
    fn inherit_storage_options(&self, target: &mut HashMap<String, String>) {
        for (key, value) in self.storage_options.iter() {
            if !target.contains_key(key) {
                target.insert(key.clone(), value.clone());
            }
        }
    }

    /// Prepare write parameters for table creation
    fn prepare_write_params(
        &self,
        request: &CreateTableRequest,
        mut write_params: lance::dataset::WriteParams,
        overrides: NewTableConfig,
    ) -> Result<lance::dataset::WriteParams> {
        // Only modify the storage options if we actually have something to
        // inherit. There is a difference between storage_options=None and
        // storage_options=Some({}). Using storage_options=None will cause the
        // connection's session store registry to be used. Supplying Some({})
        // will cause a new connection to be created, and that connection will
        // be dropped from the cache when python GCs the table object, which
        // confounds reuse across tables.
        if !self.storage_options.is_empty() || self.storage_options_provider.is_some() {
            let store_params = write_params
                .store_params
                .get_or_insert_with(Default::default);
            let mut storage_options = store_params.storage_options().cloned().unwrap_or_default();
            if !self.storage_options.is_empty() {
                self.inherit_storage_options(&mut storage_options);
            }
            // Preserve request-level provider if no connection-level provider exists
            let request_provider = store_params
                .storage_options_accessor
                .as_ref()
                .and_then(|a| a.provider().cloned());
            let provider = self.storage_options_provider.clone().or(request_provider);
            let accessor = if let Some(provider) = provider {
                StorageOptionsAccessor::with_initial_and_provider(storage_options, provider)
            } else {
                StorageOptionsAccessor::with_static_options(storage_options)
            };
            store_params.storage_options_accessor = Some(Arc::new(accessor));
        }

        write_params.data_storage_version = overrides
            .data_storage_version
            .or(write_params.data_storage_version);
        self.new_table_config
            .apply_features(request, &mut write_params)?;

        if let Some(enable_v2_manifest_paths) = overrides
            .enable_v2_manifest_paths
            .or(self.new_table_config.enable_v2_manifest_paths)
        {
            write_params.enable_v2_manifest_paths = enable_v2_manifest_paths;
        }

        let data_schema = request.data.arrow_schema();
        if let Some(enable_stable_row_ids) = overrides
            .enable_stable_row_ids
            .or(self.new_table_config.enable_stable_row_ids)
        {
            write_params.enable_stable_row_ids = enable_stable_row_ids;
        }

        // An interval of 0 explicitly disables auto cleanup and takes precedence
        // over older_than, including values already present in the request.
        apply_auto_cleanup(
            &mut write_params,
            overrides
                .auto_cleanup_interval
                .or(self.new_table_config.auto_cleanup_interval),
            overrides
                .auto_cleanup_older_than_secs
                .or(self.new_table_config.auto_cleanup_older_than_secs),
        )?;

        ensure_blob_storage_version(&data_schema, &mut write_params);

        if matches!(&request.mode, CreateTableMode::Overwrite) {
            write_params.mode = WriteMode::Overwrite;
        }

        write_params.session = Some(self.session.clone());

        Ok(write_params)
    }

    /// Handle the case where table already exists based on the create mode
    async fn handle_table_exists(
        &self,
        table_name: &str,
        namespace_path: Vec<String>,
        location: Option<String>,
        mode: CreateTableMode,
        data_schema: &arrow_schema::Schema,
        requested_features: &FeatureChange,
        base_store_params: HashMap<String, ObjectStoreParams>,
    ) -> Result<Arc<dyn BaseTable>> {
        match mode {
            CreateTableMode::Create | CreateTableMode::Overwrite => {
                Err(Error::TableAlreadyExists {
                    name: table_name.to_string(),
                })
            }
            CreateTableMode::ExistOk(callback) => {
                let req = OpenTableRequest {
                    name: table_name.to_string(),
                    namespace_path: namespace_path.clone(),
                    index_cache_size: None,
                    lance_read_params: None,
                    location,
                    namespace_client: None,
                    managed_versioning: None,
                };
                let req = (callback)(req);
                let table = if base_store_params.is_empty() {
                    self.open_table(req).await?
                } else {
                    self.open_table_with_base_store_params(req, base_store_params)
                        .await?
                };

                let table_schema = table.schema().await?;
                let data_schema = super::inherit_managed_blob_policy(data_schema, &table_schema);
                // Lance doesn't store every Arrow detail (such as the name and nullability of a
                // fixed-size list's child), so also accept a schema that it stores as this one.
                let matches = table_schema.as_ref() == data_schema.as_ref()
                    || lance::datatypes::Schema::try_from(data_schema.as_ref())
                        .is_ok_and(|schema| arrow_schema::Schema::from(&schema) == *table_schema);

                if !matches {
                    return Err(Error::Schema {
                        message: "Provided schema does not match existing table schema".to_string(),
                    });
                }
                ensure_existing_has_features(&table, requested_features).await?;

                Ok(table)
            }
        }
    }

    async fn open_table_internal(
        &self,
        mut request: OpenTableRequest,
        base_store_params: HashMap<String, ObjectStoreParams>,
        branch: Option<&str>,
        version: Option<u64>,
    ) -> Result<Arc<dyn BaseTable>> {
        if !request.namespace_path.is_empty() {
            return if branch.is_some() || version.is_some() {
                self.namespace_database()
                    .open_table_at_snapshot(
                        request,
                        base_store_params,
                        branch.map(str::to_owned),
                        version,
                    )
                    .await
            } else if base_store_params.is_empty() {
                self.namespace_database().open_table(request).await
            } else {
                self.namespace_database()
                    .open_table_with_base_store_params(request, base_store_params)
                    .await
            };
        }
        let derived_location = request.location.is_none();
        // Use provided location if available, otherwise derive from table name
        let table_uri = match request.location.clone() {
            Some(location) => location,
            None => self.table_uri(&request.name)?,
        };

        // Only modify the storage options if we actually have something to
        // inherit. There is a difference between storage_options=None and
        // storage_options=Some({}). Using storage_options=None will cause the
        // connection's session store registry to be used. Supplying Some({})
        // will cause a new connection to be created, and that connection will
        // be dropped from the cache when python GCs the table object, which
        // confounds reuse across tables.
        if !self.storage_options.is_empty() || self.storage_options_provider.is_some() {
            let store_params = request
                .lance_read_params
                .get_or_insert_with(Default::default)
                .store_options
                .get_or_insert_with(Default::default);
            let mut storage_options = store_params.storage_options().cloned().unwrap_or_default();
            if !self.storage_options.is_empty() {
                self.inherit_storage_options(&mut storage_options);
            }
            // Preserve request-level provider if no connection-level provider exists
            let request_provider = store_params
                .storage_options_accessor
                .as_ref()
                .and_then(|a| a.provider().cloned());
            let provider = self.storage_options_provider.clone().or(request_provider);
            let accessor = if let Some(provider) = provider {
                StorageOptionsAccessor::with_initial_and_provider(storage_options, provider)
            } else {
                StorageOptionsAccessor::with_static_options(storage_options)
            };
            store_params.storage_options_accessor = Some(Arc::new(accessor));
        }

        // Some ReadParams are exposed in the OpenTableBuilder, but we also
        // let the user provide their own ReadParams.
        //
        // Explicit `lance_read_params` cache/session overrides take precedence,
        // while `index_cache_size` still applies when `lance_read_params` was
        // only initialized for storage options or other unrelated settings.
        let mut read_params = crate::table::read_params::resolve_open_table_read_params(
            request.lance_read_params,
            request.index_cache_size,
        );
        crate::table::read_params::apply_session_to_read_params(
            &mut read_params,
            self.session.clone(),
        );

        let native_table = match NativeTable::open_at_snapshot_with_base_store_params(
            &table_uri,
            &request.name,
            request.namespace_path,
            self.store_wrapper.clone(),
            Some(read_params),
            self.read_consistency_interval,
            request.namespace_client,
            HashSet::new(), // listing database doesn't support server-side queries
            request.managed_versioning, // Pass through managed_versioning from request
            branch,
            version,
            base_store_params,
        )
        .await
        {
            Ok(table) => Arc::new(table),
            Err(Error::TableNotFound { name, source }) if derived_location => {
                let source: BoxError = match self.lance_dataset_path_hint() {
                    Some(hint) => Box::new(TableNotFoundHint::new(hint, source)),
                    None => source,
                };
                return Err(Error::TableNotFound { name, source });
            }
            Err(error) => return Err(error),
        };
        Ok(native_table)
    }
}

#[async_trait::async_trait]
impl Database for ListingDatabase {
    async fn list_namespaces(
        &self,
        request: ListNamespacesRequest,
    ) -> Result<ListNamespacesResponse> {
        self.namespace_database().list_namespaces(request).await
    }

    fn uri(&self) -> &str {
        &self.uri
    }

    fn session(&self) -> Option<Arc<lance::session::Session>> {
        Some(self.session.clone())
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

    async fn create_namespace(
        &self,
        request: CreateNamespaceRequest,
    ) -> Result<CreateNamespaceResponse> {
        self.namespace_database().create_namespace(request).await
    }

    async fn drop_namespace(&self, request: DropNamespaceRequest) -> Result<DropNamespaceResponse> {
        self.namespace_database().drop_namespace(request).await
    }

    async fn describe_namespace(
        &self,
        request: DescribeNamespaceRequest,
    ) -> Result<DescribeNamespaceResponse> {
        self.namespace_database().describe_namespace(request).await
    }

    #[allow(deprecated)]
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
        if !request.namespace_path.is_empty() {
            return self
                .namespace_database()
                .table_names_with_prefix(request, prefix)
                .await;
        }
        // Only child directories can be tables, the same rule `list_tables` lists by: a
        // loose object named like a table is not one, and a name handed back for it is a
        // name the caller can neither open nor drop.
        let dir_suffix = format!(".{LANCE_EXTENSION}");
        let listing = self
            .object_store
            .list_with_delimiter(Some(&self.base_path))
            .await?;
        let mut f = listing
            .common_prefixes
            .iter()
            .filter_map(|location| table_name(location, &dir_suffix))
            .filter(|name| prefix.is_none_or(|p| name.starts_with(p)))
            .filter(|name| {
                request
                    .start_after
                    .as_deref()
                    .is_none_or(|start_after| *name > start_after)
            })
            .map(String::from)
            .collect::<Vec<String>>();
        f.sort();
        if let Some(limit) = request.limit {
            f.truncate(limit as usize);
        }
        Ok(f)
    }

    /// List the tables in the database, a page at a time.
    ///
    /// The page_token is opaque, unlike the `start_after` parameter of [`Self::table_names()`].
    ///
    /// When there are no more results, the returned page_token will be None.
    ///
    /// `limit` is the maximum number of tables to return in the response. But it is possible
    /// for the response to contain fewer than `limit` tables, even when there are more tables
    /// to return. Clients should check the returned page_token to determine if there are
    /// more results, rather than relying on the number of tables returned.
    ///
    /// The order that results are returned in not guaranteed to be stable across calls,
    /// so clients should not rely on it.
    async fn list_tables(&self, request: ListTablesRequest) -> Result<ListTablesResponse> {
        if request.id.as_ref().map(|v| !v.is_empty()).unwrap_or(false) {
            return self.namespace_database().list_tables(request).await;
        }
        let limit = request.limit.map(|limit| limit.max(0) as usize);
        let dir_suffix = format!(".{LANCE_EXTENSION}");
        let mut tables = Vec::new();
        let mut page_token = request.page_token.filter(|token| !token.is_empty());

        // A page of nothing: the store rejects a limit of zero, and no table was handed over
        // for a token to resume after.
        if limit == Some(0) {
            return Ok(ListTablesResponse {
                context: None,
                tables,
                page_token: None,
            });
        }

        loop {
            // Ask only for what the page still has room for, so a database holding more
            // than one page costs one request per page rather than one per table.
            let listing = self
                .object_store
                .read_dir_page(
                    self.base_path.clone(),
                    ReadDirOptions {
                        page_token: page_token.take(),
                        limit: limit.map(|limit| limit - tables.len()),
                    },
                )
                .await?;
            page_token = listing.page_token;
            // Only child directories can be tables, and the store already separates them
            // out, so the objects in the page are not looked at.
            tables.extend(
                listing
                    .result
                    .common_prefixes
                    .iter()
                    .filter_map(|location| table_name(location, &dir_suffix).map(String::from)),
            );
            // Children that are not tables leave the page short of the limit, so keep
            // going until the page is full or the database runs out.
            if page_token.is_none() || limit.is_none_or(|limit| tables.len() >= limit) {
                break;
            }
        }

        Ok(ListTablesResponse {
            context: None,
            tables,
            page_token,
        })
    }

    async fn create_table(&self, request: CreateTableRequest) -> Result<Arc<dyn BaseTable>> {
        if !request.namespace_path.is_empty() {
            return self.namespace_database().create_table(request).await;
        }
        // Use provided location if available, otherwise derive from table name
        let table_uri = match request.location.clone() {
            Some(location) => location,
            None => self.table_uri(&request.name)?,
        };

        let mut write_params = request
            .write_options
            .lance_write_params
            .clone()
            .unwrap_or_default();
        let overrides = take_request_creation_overrides(&mut write_params)?;
        let mut write_params = self.prepare_write_params(&request, write_params, overrides)?;
        let requested_features = write_params.features.clone();
        let initial_storage_options = write_params
            .store_params
            .as_ref()
            .and_then(|params| params.storage_options_accessor.as_ref())
            .and_then(|accessor| accessor.initial_storage_options());
        let exist_ok_base_store_params = if matches!(request.mode, CreateTableMode::ExistOk(_)) {
            let grants = crate::database::exist_ok_base_store_params(
                &table_uri,
                initial_storage_options,
                Some(&write_params),
            );
            if !grants.is_empty() {
                write_params.base_store_params = Some(grants.clone());
            }
            grants
        } else {
            HashMap::new()
        };

        let data_schema = request.data.arrow_schema();

        // When `ExistOk` is combined with `initial_bases`, check manifest existence via
        // the commit handler before `NativeTable::create` would validate existing bases,
        // so the caller's `ExistOk` callback can supply read configuration for an
        // existing table (while keeping `TableAlreadyExists` fallback for concurrent creates).
        if matches!(request.mode, CreateTableMode::ExistOk(_))
            && write_params.initial_bases.is_some()
        {
            let probe_store_params = match self.store_wrapper.clone() {
                Some(wrapper) => Some(write_params.store_params.clone().unwrap_or_default())
                    .patch_with_store_wrapper(wrapper)?
                    .expect("patching Some(ObjectStoreParams) returns Some"),
                None => write_params.store_params.clone().unwrap_or_default(),
            };
            let (probe_store, probe_base_path) = ObjectStore::from_uri_and_params(
                self.session.store_registry(),
                &table_uri,
                &probe_store_params,
            )
            .await?;
            let commit_handler = match write_params.commit_handler.clone() {
                Some(handler) => handler,
                None => {
                    lance_table::io::commit::commit_handler_from_url_and_store(
                        &table_uri,
                        &Some(probe_store_params),
                        &probe_store,
                    )
                    .await?
                }
            };
            match commit_handler
                .resolve_latest_location(&probe_base_path, &probe_store)
                .await
            {
                Ok(_) => {
                    return self
                        .handle_table_exists(
                            &request.name,
                            request.namespace_path.clone(),
                            request.location,
                            request.mode,
                            &data_schema,
                            &requested_features,
                            exist_ok_base_store_params,
                        )
                        .await;
                }
                Err(lance::Error::NotFound { .. } | lance::Error::DatasetNotFound { .. }) => {}
                Err(err) => return Err(err.into()),
            }
        }

        let create_result = if let Some(target) =
            super::listing_staging::resolve_stageable_local_target(
                &self.uri,
                &self.base_path,
                &self.object_store,
                &self.session,
                self.store_wrapper.is_some(),
                self.query_string.is_some(),
                &request.name,
                request.location.as_deref(),
                &table_uri,
                &write_params,
            )
            .await?
        {
            let create_only = !matches!(request.mode, CreateTableMode::Overwrite);
            super::listing_staging::execute_staged_local_create(
                target,
                request.name.clone(),
                request.data,
                create_only,
                write_params,
                self.session.clone(),
                self.read_consistency_interval,
                request.namespace_client,
            )
            .await
        } else {
            NativeTable::create(
                &table_uri,
                &request.name,
                request.namespace_path.clone(),
                request.data,
                self.store_wrapper.clone(),
                Some(write_params),
                self.read_consistency_interval,
                request.namespace_client,
                HashSet::new(), // listing database doesn't support server-side queries
            )
            .await
        };

        match create_result {
            Ok(table) => Ok(Arc::new(table)),
            Err(Error::TableAlreadyExists { .. }) => {
                self.handle_table_exists(
                    &request.name,
                    request.namespace_path.clone(),
                    request.location,
                    request.mode,
                    &data_schema,
                    &requested_features,
                    exist_ok_base_store_params,
                )
                .await
            }
            Err(err) => Err(err),
        }
    }

    async fn clone_table(&self, request: CloneTableRequest) -> Result<Arc<dyn BaseTable>> {
        if !request.target_namespace_path.is_empty() {
            return self.namespace_database().clone_table(request).await;
        }

        if request.source_version.is_some() && request.source_tag.is_some() {
            return Err(Error::InvalidInput {
                message: "Cannot specify both source_version and source_tag".to_string(),
            });
        }

        validate_table_name(&request.target_table_name)?;

        use crate::utils::PatchStoreParam;
        let mut storage_params = ObjectStoreParams {
            storage_options_accessor: if !self.storage_options.is_empty()
                || self.storage_options_provider.is_some()
            {
                Some(Arc::new(match self.storage_options_provider.clone() {
                    Some(provider) => StorageOptionsAccessor::with_initial_and_provider(
                        self.storage_options.clone(),
                        provider,
                    ),
                    None => {
                        StorageOptionsAccessor::with_static_options(self.storage_options.clone())
                    }
                }))
            } else {
                None
            },
            ..Default::default()
        };
        if let Some(wrapper) = self.store_wrapper.clone() {
            storage_params = Some(storage_params)
                .patch_with_store_wrapper(wrapper)?
                .expect("patching Some(ObjectStoreParams) returns Some");
        }
        let read_params = ReadParams {
            store_options: Some(storage_params.clone()),
            session: Some(self.session.clone()),
            ..Default::default()
        };

        let request_source_under_db =
            lance_io::object_store::storage_prefix_match(&self.uri, &request.source_uri)
                .ok()
                .flatten()
                .is_some();
        let mut external_source_store_params = ObjectStoreParams::default();
        if let Some(wrapper) = self.store_wrapper.clone() {
            external_source_store_params = Some(external_source_store_params)
                .patch_with_store_wrapper(wrapper)?
                .expect("patching Some(ObjectStoreParams) returns Some");
        }
        let target_uri = self.table_uri(&request.target_table_name)?;
        let mut target_check =
            DatasetBuilder::from_uri(&target_uri).with_read_params(read_params.clone());
        if !request_source_under_db {
            target_check = target_check
                .with_base_store_params(&request.source_uri, external_source_store_params.clone());
        }
        let existing_dataset = match target_check.load().await {
            Ok(_) if !request.exist_ok => {
                return Err(Error::TableAlreadyExists {
                    name: request.target_table_name,
                });
            }
            Ok(dataset) => Some(dataset),
            Err(lance::Error::DatasetNotFound { .. }) => None,
            Err(err) => return Err(err.into()),
        };

        if let Some(dataset) = existing_dataset {
            if request.namespace_client.is_none() {
                return Ok(Arc::new(
                    NativeTable::from_dataset(
                        dataset,
                        &request.target_table_name,
                        request.target_namespace_path,
                        self.read_consistency_interval,
                        None,
                        HashSet::new(),
                    )
                    .await,
                ));
            }
        } else {
            // Never forward the destination database's storage options/credentials
            // when opening an external clone source outside this database root.
            let mut source_builder = if request_source_under_db {
                DatasetBuilder::from_uri(&request.source_uri).with_read_params(read_params.clone())
            } else {
                DatasetBuilder::from_uri(&request.source_uri).with_read_params(ReadParams {
                    store_options: Some(external_source_store_params.clone()),
                    session: Some(self.session.clone()),
                    ..Default::default()
                })
            };
            // Select the requested historical snapshot on initial load so an
            // unrelated external base added after that version/tag cannot block it.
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

            let clone_result = if request.is_shallow {
                source_dataset
                    .shallow_clone(&target_uri, version_ref, Some(storage_params))
                    .await
            } else {
                source_dataset
                    .deep_clone(&target_uri, version_ref, Some(storage_params))
                    .await
            };
            match clone_result {
                Ok(cloned_dataset) => {
                    if request.namespace_client.is_none() {
                        return Ok(Arc::new(
                            NativeTable::from_dataset(
                                cloned_dataset,
                                &request.target_table_name,
                                request.target_namespace_path,
                                self.read_consistency_interval,
                                None,
                                HashSet::new(),
                            )
                            .await,
                        ));
                    }
                    // For a deep clone without external Blob v2 bases, `base_paths` is empty
                    // so `extra_base_store_params` is empty (no unnecessary source-root grant).
                    let extra_base_store_params: HashMap<String, ObjectStoreParams> =
                        if request_source_under_db {
                            HashMap::new()
                        } else {
                            cloned_dataset
                                .manifest()
                                .base_paths
                                .values()
                                .map(|base| (base.path.clone(), ObjectStoreParams::default()))
                                .collect()
                        };
                    return self
                        .open_table_internal(
                            OpenTableRequest {
                                name: request.target_table_name,
                                namespace_path: request.target_namespace_path,
                                index_cache_size: None,
                                lance_read_params: None,
                                location: None,
                                namespace_client: request.namespace_client,
                                managed_versioning: None,
                            },
                            extra_base_store_params,
                            None,
                            None,
                        )
                        .await;
                }
                Err(ref error) if NativeTable::is_dataset_already_exists_lance_error(error) => {
                    if !request.exist_ok {
                        return Err(Error::TableAlreadyExists {
                            name: request.target_table_name,
                        });
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }

        let mut extra_base_store_params = HashMap::new();
        if !request_source_under_db {
            extra_base_store_params.insert(request.source_uri, ObjectStoreParams::default());
        }

        self.open_table_internal(
            OpenTableRequest {
                name: request.target_table_name,
                namespace_path: request.target_namespace_path,
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: request.namespace_client,
                managed_versioning: None,
            },
            extra_base_store_params,
            None,
            None,
        )
        .await
    }

    async fn open_table(&self, request: OpenTableRequest) -> Result<Arc<dyn BaseTable>> {
        self.open_table_internal(request, HashMap::new(), None, None)
            .await
    }

    async fn open_table_with_base_store_params(
        &self,
        request: OpenTableRequest,
        base_store_params: HashMap<String, ObjectStoreParams>,
    ) -> Result<Arc<dyn BaseTable>> {
        self.open_table_internal(request, base_store_params, None, None)
            .await
    }

    async fn open_table_at_snapshot(
        &self,
        request: OpenTableRequest,
        base_store_params: HashMap<String, ObjectStoreParams>,
        branch: Option<String>,
        version: Option<u64>,
    ) -> Result<Arc<dyn BaseTable>> {
        self.open_table_internal(request, base_store_params, branch.as_deref(), version)
            .await
    }

    async fn rename_table(
        &self,
        _cur_name: &str,
        _new_name: &str,
        cur_namespace_path: &[String],
        new_namespace_path: &[String],
    ) -> Result<()> {
        if !cur_namespace_path.is_empty() {
            return Err(Error::NotSupported {
                message: "Namespace parameter is not supported for listing database.".into(),
            });
        }
        if !new_namespace_path.is_empty() {
            return Err(Error::NotSupported {
                message: "Namespace parameter is not supported for listing database.".into(),
            });
        }
        Err(Error::NotSupported {
            message: "rename_table is not supported in LanceDB Embedded".into(),
        })
    }

    async fn drop_table(&self, name: &str, namespace_path: &[String]) -> Result<()> {
        if !namespace_path.is_empty() {
            return self
                .namespace_database()
                .drop_table(name, namespace_path)
                .await;
        }
        // The name becomes a path under the database root and is removed recursively,
        // so a name that could escape its directory must be refused before the drop.
        validate_table_name(name)?;
        self.drop_tables(vec![name.to_string()]).await
    }

    #[allow(deprecated)]
    async fn drop_all_tables(&self, namespace_path: &[String]) -> Result<()> {
        // Check if namespace parameter is provided
        if !namespace_path.is_empty() {
            return self
                .namespace_database()
                .drop_all_tables(namespace_path)
                .await;
        }
        // Listing returns every `<name>.lance` directory, including ones no table could be
        // created under (`has space.lance`). Those are not this database's tables, so they are
        // left alone, as `drop_table` refuses their names.
        let tables = self
            .table_names(TableNamesRequest::default())
            .await?
            .into_iter()
            .filter(|name| validate_table_name(name).is_ok())
            .collect();
        self.drop_tables(tables).await
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn namespace_client(&self) -> Result<Arc<dyn lance_namespace::LanceNamespace>> {
        self.namespace_database.namespace_client().await
    }

    async fn namespace_client_config(&self) -> Result<(String, HashMap<String, String>)> {
        self.namespace_database.namespace_client_config().await
    }
}

/// Apply auto cleanup settings to write parameters.
///
/// An interval of zero disables cleanup and takes precedence over the age.
pub(crate) fn apply_auto_cleanup(
    params: &mut lance::dataset::WriteParams,
    interval: Option<u64>,
    older_than_secs: Option<u64>,
) -> Result<()> {
    if interval == Some(0) {
        params.auto_cleanup = None;
        return Ok(());
    }

    if let Some(interval) = interval {
        let interval = usize::try_from(interval).map_err(|_| Error::InvalidInput {
            message: format!("auto_cleanup_interval={} is out of range", interval),
        })?;
        let auto_cleanup = params.auto_cleanup.get_or_insert_with(Default::default);
        auto_cleanup.interval = interval;
    }
    if let Some(older_than_secs) = older_than_secs {
        let older_than = i64::try_from(older_than_secs)
            .ok()
            .and_then(chrono::TimeDelta::try_seconds)
            .ok_or_else(|| Error::InvalidInput {
                message: format!(
                    "auto_cleanup_older_than_secs={} is out of range",
                    older_than_secs
                ),
            })?;
        let auto_cleanup = params.auto_cleanup.get_or_insert_with(Default::default);
        auto_cleanup.older_than = older_than;
    }
    Ok(())
}

/// Parse the request-level `new_table_*` creation keys into overrides and
/// strip them from the store options in one step: every create path that
/// honors them must also keep them out of the object store.
pub(crate) fn take_request_creation_overrides(
    params: &mut lance::dataset::WriteParams,
) -> Result<NewTableConfig> {
    let storage_options = params
        .store_params
        .as_ref()
        .and_then(|sp| sp.storage_options());
    let overrides = NewTableConfig {
        data_storage_version: storage_options
            .and_then(|opts| opts.get(OPT_NEW_TABLE_STORAGE_VERSION))
            .map(|s| s.parse::<LanceFileVersion>())
            .transpose()?,
        enable_v2_manifest_paths: storage_options
            .and_then(|opts| opts.get(OPT_NEW_TABLE_V2_MANIFEST_PATHS))
            .map(|s| s.parse::<bool>())
            .transpose()
            .map_err(|_| Error::InvalidInput {
                message: "enable_v2_manifest_paths must be a boolean".to_string(),
            })?,
        enable_stable_row_ids: storage_options
            .and_then(|opts| opts.get(OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS))
            .map(|s| s.parse::<bool>())
            .transpose()
            .map_err(|_| Error::InvalidInput {
                message: "enable_stable_row_ids must be a boolean".to_string(),
            })?,
        auto_cleanup_interval: storage_options
            .and_then(|opts| opts.get(OPT_AUTO_CLEANUP_INTERVAL))
            .map(|s| s.parse::<u64>())
            .transpose()
            .map_err(|_| Error::InvalidInput {
                message: "auto_cleanup_interval must be a non-negative integer".to_string(),
            })?,
        auto_cleanup_older_than_secs: storage_options
            .and_then(|opts| opts.get(OPT_AUTO_CLEANUP_OLDER_THAN_SECS))
            .map(|s| s.parse::<u64>())
            .transpose()
            .map_err(|_| Error::InvalidInput {
                message: "auto_cleanup_older_than_secs must be a non-negative integer".to_string(),
            })?,
    };
    if let Some(store_params) = params.store_params.as_mut() {
        strip_new_table_creation_keys(store_params);
    }
    Ok(overrides)
}

/// Strip the `new_table_*` creation keys from request store options: they are
/// creation config, not credentials, and left in place they fork a fresh
/// store connection for the request.
fn strip_new_table_creation_keys(store_params: &mut ObjectStoreParams) {
    let mut options = store_params.storage_options().cloned().unwrap_or_default();
    let mut removed = false;
    for key in [
        OPT_NEW_TABLE_STORAGE_VERSION,
        OPT_NEW_TABLE_V2_MANIFEST_PATHS,
        OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS,
        OPT_AUTO_CLEANUP_INTERVAL,
        OPT_AUTO_CLEANUP_OLDER_THAN_SECS,
    ] {
        removed |= options.remove(key).is_some();
    }
    if !removed {
        return;
    }
    let provider = store_params
        .storage_options_accessor
        .as_ref()
        .and_then(|accessor| accessor.provider().cloned());
    store_params.storage_options_accessor = match (options.is_empty(), provider) {
        (true, None) => None,
        (true, Some(provider)) => Some(Arc::new(StorageOptionsAccessor::with_provider(provider))),
        (false, Some(provider)) => Some(Arc::new(
            StorageOptionsAccessor::with_initial_and_provider(options, provider),
        )),
        (false, None) => Some(Arc::new(StorageOptionsAccessor::with_static_options(
            options,
        ))),
    };
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn request_level_creation_keys_do_not_fork_the_store() {
        use crate::query::ExecutableQuery;
        use futures::TryStreamExt;

        let db = crate::connect("memory://").execute().await.unwrap();
        let batch = arrow_array::record_batch!(("x", Int32, [1, 2])).unwrap();
        let store_params = ObjectStoreParams {
            storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
                HashMap::from([(
                    OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS.to_string(),
                    "true".to_string(),
                )]),
            ))),
            ..Default::default()
        };
        db.create_table("t", batch)
            .write_options(crate::table::WriteOptions {
                lance_write_params: Some(lance::dataset::WriteParams {
                    store_params: Some(store_params),
                    ..Default::default()
                }),
            })
            .execute()
            .await
            .unwrap();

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
        assert_eq!(rows, 2, "the table must live in the session's store");
    }

    #[test]
    fn request_cleanup_overrides_are_applied_and_removed_from_storage_options() {
        let mut params = lance::dataset::WriteParams {
            store_params: Some(ObjectStoreParams {
                storage_options_accessor: Some(Arc::new(
                    StorageOptionsAccessor::with_static_options(HashMap::from([
                        (OPT_AUTO_CLEANUP_INTERVAL.to_string(), "7".to_string()),
                        (
                            OPT_AUTO_CLEANUP_OLDER_THAN_SECS.to_string(),
                            "3600".to_string(),
                        ),
                        ("region".to_string(), "us-west-2".to_string()),
                    ])),
                )),
                ..Default::default()
            }),
            ..Default::default()
        };
        let overrides = take_request_creation_overrides(&mut params).unwrap();
        apply_auto_cleanup(
            &mut params,
            overrides.auto_cleanup_interval,
            overrides.auto_cleanup_older_than_secs,
        )
        .unwrap();
        assert_eq!(params.auto_cleanup.as_ref().unwrap().interval, 7);
        assert_eq!(
            params.auto_cleanup.as_ref().unwrap().older_than,
            chrono::TimeDelta::try_hours(1).unwrap()
        );
        let options = params
            .store_params
            .unwrap()
            .storage_options()
            .cloned()
            .unwrap();
        assert_eq!(options.get("region").map(String::as_str), Some("us-west-2"));
        assert!(!options.contains_key(OPT_AUTO_CLEANUP_INTERVAL));
        assert!(!options.contains_key(OPT_AUTO_CLEANUP_OLDER_THAN_SECS));
    }

    #[test]
    fn zero_cleanup_interval_overrides_request_age() {
        let mut params = lance::dataset::WriteParams {
            auto_cleanup: Some(Default::default()),
            ..Default::default()
        };
        apply_auto_cleanup(&mut params, Some(0), Some(u64::MAX)).unwrap();
        assert!(params.auto_cleanup.is_none());
    }

    #[tokio::test]
    async fn request_cleanup_overrides_connection_defaults_on_create() {
        let (_tempdir, mut db) = setup_database().await;
        db.new_table_config = NewTableConfig {
            auto_cleanup_interval: Some(10),
            auto_cleanup_older_than_secs: Some(7200),
            ..Default::default()
        };
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let store_params = ObjectStoreParams {
            storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
                HashMap::from([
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
            .create_table(CreateTableRequest {
                name: "overrides".to_string(),
                namespace_path: vec![],
                data: Box::new(RecordBatch::new_empty(schema)) as Box<dyn Scannable>,
                mode: CreateTableMode::Create,
                write_options: WriteOptions {
                    lance_write_params: Some(lance::dataset::WriteParams {
                        store_params: Some(store_params),
                        ..Default::default()
                    }),
                },
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();
        let table = table.as_any().downcast_ref::<NativeTable>().unwrap();
        let config = &table.manifest().await.unwrap().config;
        assert_eq!(
            config.get("lance.auto_cleanup.interval"),
            Some(&"7".to_string())
        );
        assert_eq!(
            config.get("lance.auto_cleanup.older_than"),
            Some(&"1h".to_string())
        );
    }

    mod strip_new_table_creation_keys {
        use super::super::*;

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

        fn params_with_static(options: &[(&str, &str)]) -> ObjectStoreParams {
            ObjectStoreParams {
                storage_options_accessor: Some(Arc::new(
                    StorageOptionsAccessor::with_static_options(
                        options
                            .iter()
                            .map(|(k, v)| (k.to_string(), v.to_string()))
                            .collect(),
                    ),
                )),
                ..Default::default()
            }
        }

        #[test]
        fn creation_keys_are_removed_and_store_keys_kept() {
            let mut params = params_with_static(&[
                ("region", "us-west-2"),
                (OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS, "true"),
            ]);
            strip_new_table_creation_keys(&mut params);
            let options = params.storage_options().cloned().unwrap();
            assert_eq!(options.get("region").map(String::as_str), Some("us-west-2"));
            assert!(!options.contains_key(OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS));

            // Creation keys alone: no accessor survives to fork a store.
            let mut params = params_with_static(&[(OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS, "true")]);
            strip_new_table_creation_keys(&mut params);
            assert!(params.storage_options_accessor.is_none());
        }

        /// A provider must survive every shape of strip: untouched accessors
        /// keep their identity, emptied ones still fetch, and residual
        /// statics ride along.
        #[test]
        fn provider_accessors_survive_the_strip() {
            let accessor = Arc::new(StorageOptionsAccessor::with_provider(Arc::new(
                EmptyProvider,
            )));
            let mut params = ObjectStoreParams {
                storage_options_accessor: Some(accessor.clone()),
                ..Default::default()
            };
            strip_new_table_creation_keys(&mut params);
            assert!(Arc::ptr_eq(
                params.storage_options_accessor.as_ref().unwrap(),
                &accessor
            ));

            let mut params = ObjectStoreParams {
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
            };
            strip_new_table_creation_keys(&mut params);
            let accessor = params.storage_options_accessor.unwrap();
            assert!(accessor.has_provider());
            assert_eq!(
                accessor
                    .initial_storage_options()
                    .and_then(|o| o.get("region").cloned())
                    .as_deref(),
                Some("us-west-2")
            );

            // Emptied entirely: a first-fetch accessor, not one caching {}.
            let mut params = ObjectStoreParams {
                storage_options_accessor: Some(Arc::new(
                    StorageOptionsAccessor::with_initial_and_provider(
                        HashMap::from([(
                            OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS.to_string(),
                            "true".to_string(),
                        )]),
                        Arc::new(EmptyProvider),
                    ),
                )),
                ..Default::default()
            };
            strip_new_table_creation_keys(&mut params);
            let accessor = params.storage_options_accessor.unwrap();
            assert!(accessor.has_provider());
            assert!(accessor.initial_storage_options().is_none());
        }
    }

    use super::*;
    use crate::Table;
    use crate::arrow::{SendableRecordBatchStream, SimpleRecordBatchStream};
    use crate::connection::ConnectRequest;
    use crate::data::scannable::Scannable;
    use crate::database::{CreateTableMode, CreateTableRequest};
    use crate::query::QueryRequest;
    use crate::table::{AnyQuery, WriteOptions};
    use arrow_array::{Int32Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema, SchemaRef};
    use futures::{TryStreamExt, future::try_join_all, stream::once};
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::Duration;
    use tempfile::tempdir;
    use tokio::sync::Barrier;
    use tokio::time::timeout;

    async fn create_tables(db: &ListingDatabase, names: &[&str]) {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        for name in names {
            db.create_table(CreateTableRequest {
                name: name.to_string(),
                namespace_path: vec![],
                data: Box::new(RecordBatch::new_empty(schema.clone())) as Box<dyn Scannable>,
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();
        }
    }

    /// Every table in the database, taken `limit` at a time, which is how a caller walks a
    /// listing: the token ends the walk, never a short page.
    async fn walk(db: &ListingDatabase, limit: Option<i32>) -> Vec<String> {
        let mut seen = Vec::new();
        let mut page_token = None;
        loop {
            let page = db
                .list_tables(ListTablesRequest {
                    limit,
                    page_token,
                    ..Default::default()
                })
                .await
                .unwrap();
            seen.extend(page.tables);
            page_token = page.page_token;
            if page_token.is_none() {
                return seen;
            }
            assert!(
                seen.len() < 100,
                "the walk is serving tables more than once"
            );
        }
    }

    /// Paging with the returned token has to visit every table exactly once, whatever the
    /// page size, with nothing lost or repeated at a boundary.
    #[rstest::rstest]
    #[tokio::test]
    async fn test_list_tables_pages_over_every_table_once(#[values(1, 2, 3, 5, 10)] limit: i32) {
        let (_tempdir, db) = setup_database().await;
        create_tables(&db, &["a", "b", "c", "d", "e"]).await;

        assert_eq!(walk(&db, Some(limit)).await, vec!["a", "b", "c", "d", "e"]);
    }

    /// The token is opaque: it is whatever resumes the store the database sits on, not a
    /// table name. Callers hand it back and nothing else.
    ///
    /// Nothing validates a token, so one invented by a caller is read as a position rather
    /// than refused — which is why the token has to come back from a previous page.
    #[tokio::test]
    async fn test_the_page_token_is_not_a_table_name() {
        let (_tempdir, db) = setup_database().await;
        create_tables(&db, &["a", "b", "c"]).await;

        let page = db
            .list_tables(ListTablesRequest {
                limit: Some(1),
                ..Default::default()
            })
            .await
            .unwrap();

        assert_eq!(page.tables, vec!["a"]);
        let token = page.page_token.expect("two tables are still to come");
        assert_ne!(token, "a");

        // Handing it back is the only thing a caller does with it, and it resumes.
        let rest = db
            .list_tables(ListTablesRequest {
                page_token: Some(token),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(rest.tables, vec!["b", "c"]);
    }

    /// A limit the listing does not fill leaves no token behind, so a caller paging by token
    /// stops without asking for an empty page.
    #[tokio::test]
    async fn test_a_listing_that_runs_out_has_no_token() {
        let (_tempdir, db) = setup_database().await;
        create_tables(&db, &["a", "b"]).await;

        let page = db
            .list_tables(ListTablesRequest {
                limit: Some(10),
                ..Default::default()
            })
            .await
            .unwrap();

        assert_eq!(page.tables, vec!["a", "b"]);
        assert_eq!(page.page_token, None);
    }

    /// An empty page token means "from the start", which is how a client looping on a token
    /// spells its first request.
    #[tokio::test]
    async fn test_an_empty_page_token_lists_from_the_start() {
        let (_tempdir, db) = setup_database().await;
        create_tables(&db, &["a", "b"]).await;

        let page = db
            .list_tables(ListTablesRequest {
                page_token: Some(String::new()),
                ..Default::default()
            })
            .await
            .unwrap();

        assert_eq!(page.tables, vec!["a", "b"]);
    }

    /// Listing follows the order the object store lists directories in, so a name that
    /// extends another comes first: the `-` of `users-archive.lance` sorts below the `.` of
    /// `users.lance`. Pagination pushes its cursor into the list request, so it cannot report
    /// an order other than the one it resumes in.
    #[tokio::test]
    async fn test_listing_order_follows_the_store_not_the_table_name() {
        let (_tempdir, db) = setup_database().await;
        create_tables(&db, &["users", "users-archive", "users.old"]).await;

        assert_eq!(
            walk(&db, None).await,
            vec!["users-archive", "users", "users.old"]
        );
        // And paging reports the same order, so a walk sees each table once.
        assert_eq!(
            walk(&db, Some(1)).await,
            vec!["users-archive", "users", "users.old"]
        );
    }

    /// Only directories named `<name>.lance` are tables; loose files and other directories
    /// under the database prefix are not. A page spent on them is filled from the next one,
    /// so a page holding only non-tables does not read as an empty database.
    #[tokio::test]
    async fn test_listing_ignores_non_table_children() {
        let (tempdir, db) = setup_database().await;
        create_tables(&db, &["real"]).await;
        std::fs::write(tempdir.path().join("aaa-loose.lance"), b"not a table").unwrap();
        create_dir_all(tempdir.path().join("aaa-scratch")).unwrap();

        let page = db
            .list_tables(ListTablesRequest {
                limit: Some(1),
                ..Default::default()
            })
            .await
            .unwrap();

        assert_eq!(page.tables, vec!["real"]);

        // The deprecated name listing answers the same question and so follows the same
        // rule: a name it hands back has to be one a caller can open and drop.
        #[allow(deprecated)]
        let names = db.table_names(TableNamesRequest::default()).await.unwrap();
        assert_eq!(names, vec!["real"]);
    }

    /// Dropping the database drops its tables and leaves everything else alone. A loose
    /// `*.lance` object under the database prefix is not a table, so it is neither dropped
    /// nor allowed to strand the tables that are.
    #[tokio::test]
    async fn test_drop_all_tables_leaves_loose_lance_files() {
        let (tempdir, db) = setup_database().await;
        create_tables(&db, &["a", "b"]).await;
        // Sorts between the two tables, so a drop that stops at the first failure would
        // leave `b` behind.
        let loose = tempdir.path().join("aaa-loose.lance");
        std::fs::write(&loose, b"not a table").unwrap();

        db.drop_all_tables(&[]).await.unwrap();

        #[allow(deprecated)]
        let names = db.table_names(TableNamesRequest::default()).await.unwrap();
        assert!(names.is_empty(), "a table survived the drop: {names:?}");
        assert!(!tempdir.path().join("a.lance").exists());
        assert!(!tempdir.path().join("b.lance").exists());
        assert!(
            loose.exists(),
            "a loose object was dropped as if it were a table"
        );
    }

    /// A name that cannot be dropped does not strand the names after it: every name is
    /// attempted, and the failure is still what the call reports.
    #[tokio::test]
    async fn test_drop_tables_attempts_every_name() {
        let (tempdir, db) = setup_database().await;
        create_tables(&db, &["a", "b"]).await;

        let result = db
            .drop_tables(vec![
                "a".to_string(),
                "missing".to_string(),
                "b".to_string(),
            ])
            .await;

        assert!(
            matches!(result, Err(Error::TableNotFound { .. })),
            "dropping a table that is not there did not report it: {result:?}"
        );
        assert!(!tempdir.path().join("a.lance").exists());
        assert!(
            !tempdir.path().join("b.lance").exists(),
            "the table after the failing name was left behind"
        );
    }

    #[tokio::test]
    async fn listing_ignores_empty_table_name() {
        let (tempdir, db) = setup_database().await;
        create_dir_all(tempdir.path().join(".lance")).unwrap();
        let page = db.list_tables(ListTablesRequest::default()).await.unwrap();
        assert!(
            page.tables.is_empty(),
            "invalid empty table name was listed"
        );
    }

    /// The names a table cannot have. A name is what the database builds the table's
    /// location out of, so one it cannot build a location from is refused rather than
    /// turned into some other path.
    const INVALID_TABLE_NAMES: [&str; 4] = ["", "has space", "bad/name", "a!b"];

    /// Creating a table under an invalid name is an error the caller can handle, not a
    /// panic: the name comes from the caller, and the bindings turn the error into their
    /// own (`ValueError` in Python).
    #[tokio::test]
    async fn test_create_table_rejects_invalid_names() {
        let (_tempdir, db) = setup_database().await;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

        for name in INVALID_TABLE_NAMES {
            let result = db
                .create_table(CreateTableRequest {
                    name: name.to_string(),
                    namespace_path: vec![],
                    data: Box::new(RecordBatch::new_empty(schema.clone())) as Box<dyn Scannable>,
                    mode: CreateTableMode::Create,
                    write_options: Default::default(),
                    location: None,
                    namespace_client: None,
                    edition: None,
                    features: Vec::new(),
                })
                .await;

            assert!(
                matches!(result, Err(Error::InvalidTableName { .. })),
                "creating {name:?} did not report an invalid table name"
            );
        }
    }

    /// Opening a table under an invalid name is likewise an error rather than a panic.
    #[tokio::test]
    async fn test_open_table_rejects_invalid_names() {
        let (_tempdir, db) = setup_database().await;

        for name in INVALID_TABLE_NAMES {
            let result = db
                .open_table(OpenTableRequest {
                    name: name.to_string(),
                    namespace_path: vec![],
                    index_cache_size: None,
                    lance_read_params: None,
                    location: None,
                    namespace_client: None,
                    managed_versioning: None,
                })
                .await;

            assert!(
                matches!(result, Err(Error::InvalidTableName { .. })),
                "opening {name:?} did not report an invalid table name"
            );
        }
    }

    /// Dropping a table under an invalid name is refused too. The name is joined onto
    /// the database root and removed recursively, so `bad/name` or an empty name would
    /// otherwise reach a directory outside the table it names.
    #[tokio::test]
    async fn test_drop_table_rejects_invalid_names() {
        let (tempdir, db) = setup_database().await;
        let traversed = tempdir.path().join("bad").join("name.lance");
        let root_lance = tempdir.path().join(".lance");
        create_dir_all(&traversed).unwrap();
        create_dir_all(&root_lance).unwrap();

        for name in INVALID_TABLE_NAMES {
            let result = db.drop_table(name, &[]).await;

            assert!(
                matches!(result, Err(Error::InvalidTableName { .. })),
                "dropping {name:?} did not report an invalid table name"
            );
        }
        assert!(traversed.exists(), "a drop escaped into a subdirectory");
        assert!(root_lance.exists(), "a drop removed the root .lance dir");
    }

    /// Dropping every table leaves a `.lance` directory whose name no table could have, as
    /// `drop_table` refuses that name. Listing still returns it, so without the filter in
    /// `drop_all_tables` it would be removed with the tables.
    #[tokio::test]
    async fn test_drop_all_tables_keeps_directories_with_invalid_names() {
        let (tempdir, db) = setup_database().await;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        db.create_table(CreateTableRequest {
            name: "users".to_string(),
            namespace_path: vec![],
            data: Box::new(RecordBatch::new_empty(schema.clone())) as Box<dyn Scannable>,
            mode: CreateTableMode::Create,
            write_options: Default::default(),
            location: None,
            namespace_client: None,
            edition: None,
            features: Vec::new(),
        })
        .await
        .unwrap();
        let invalid = tempdir.path().join("has space.lance");
        create_dir_all(&invalid).unwrap();
        std::fs::write(invalid.join("data"), b"not this database's table").unwrap();

        db.drop_all_tables(&[]).await.unwrap();

        assert!(
            !tempdir.path().join("users.lance").exists(),
            "the table was not dropped"
        );
        assert!(
            invalid.join("data").exists(),
            "a directory with an invalid table name was removed"
        );
    }

    /// A connection made to a dataset path cannot also be a database directory. The
    /// miss names the parent and table stem so the caller can fix the connection.
    #[tokio::test]
    async fn test_open_table_dataset_path_hint() {
        let tempdir = tempdir().unwrap();
        let data_dir = tempdir.path().join("data");
        let data_db = setup_database_at(data_dir.to_str().unwrap()).await;
        create_tables(&data_db, &["embeddings"]).await;

        let dataset_path = data_dir.join("embeddings.lance");
        let dataset_db = setup_database_at(dataset_path.to_str().unwrap()).await;
        let error = dataset_db
            .open_table(OpenTableRequest {
                name: "embeddings".to_string(),
                namespace_path: vec![],
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: None,
                managed_versioning: None,
            })
            .await
            .unwrap_err();

        assert!(
            matches!(&error, Error::TableNotFound { name, .. } if name == "embeddings"),
            "the dataset path miss changed classification: {error:?}"
        );
        let message = error.to_string();
        assert!(
            message.contains("points to a Lance dataset rather than a database directory"),
            "the hint did not explain the dataset path: {message}"
        );
        assert!(
            message.contains(&format!("parent directory '{}'", data_dir.display())),
            "the hint did not name the parent directory: {message}"
        );
        assert!(
            message.contains("open table 'embeddings' instead"),
            "the hint did not name the table stem: {message}"
        );
    }

    /// The hint belongs only to a derived URI. An explicit location is the caller's
    /// own choice, so a miss there keeps the original message.
    #[tokio::test]
    async fn test_open_table_explicit_location_skips_dataset_path_hint() {
        let tempdir = tempdir().unwrap();
        let data_dir = tempdir.path().join("data");
        let data_db = setup_database_at(data_dir.to_str().unwrap()).await;
        create_tables(&data_db, &["embeddings"]).await;
        let dataset_path = data_dir.join("embeddings.lance");
        let dataset_db = setup_database_at(dataset_path.to_str().unwrap()).await;

        let table = dataset_db
            .open_table(OpenTableRequest {
                name: "alias".to_string(),
                namespace_path: vec![],
                index_cache_size: None,
                lance_read_params: None,
                location: Some(dataset_path.to_str().unwrap().to_string()),
                namespace_client: None,
                managed_versioning: None,
            })
            .await
            .unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 0);

        let missing_path = tempdir.path().join("missing.lance");
        let error = dataset_db
            .open_table(OpenTableRequest {
                name: "missing".to_string(),
                namespace_path: vec![],
                index_cache_size: None,
                lance_read_params: None,
                location: Some(missing_path.to_str().unwrap().to_string()),
                namespace_client: None,
                managed_versioning: None,
            })
            .await
            .unwrap_err();
        assert!(
            matches!(&error, Error::TableNotFound { name, .. } if name == "missing"),
            "the explicit location miss changed classification: {error:?}"
        );
        assert!(
            !error
                .to_string()
                .contains("points to a Lance dataset rather than a database directory"),
            "an explicit location still received the connection hint: {error}"
        );
    }

    async fn setup_database_at(uri: &str) -> ListingDatabase {
        let request = ConnectRequest {
            uri: uri.to_string(),
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: Default::default(),
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: None,
        };
        ListingDatabase::connect_with_options(&request)
            .await
            .unwrap()
    }

    async fn setup_database() -> (tempfile::TempDir, ListingDatabase) {
        let tempdir = tempdir().unwrap();
        let db = setup_database_at(tempdir.path().to_str().unwrap()).await;
        (tempdir, db)
    }

    struct BarrierScannable {
        batch: RecordBatch,
        barrier: Arc<Barrier>,
    }

    impl Scannable for BarrierScannable {
        fn schema(&self) -> SchemaRef {
            self.batch.schema()
        }

        fn scan_as_stream(&mut self) -> SendableRecordBatchStream {
            let batch = self.batch.clone();
            let schema = batch.schema();
            let barrier = self.barrier.clone();
            Box::pin(SimpleRecordBatchStream {
                schema,
                stream: once(async move {
                    barrier.wait().await;
                    Ok(batch)
                }),
            })
        }
    }

    fn create_request(name: &str, data: Box<dyn Scannable>) -> CreateTableRequest {
        CreateTableRequest {
            name: name.to_string(),
            namespace_path: vec![],
            data,
            mode: CreateTableMode::Create,
            write_options: Default::default(),
            location: None,
            namespace_client: None,
            edition: None,
            features: Vec::new(),
        }
    }

    #[tokio::test]
    async fn test_create_ignores_uncommitted_storage_without_manifest() {
        let (tmp_dir, db) = setup_database().await;
        let data_dir = tmp_dir.path().join("test.lance/data");
        std::fs::create_dir_all(&data_dir).unwrap();
        std::fs::write(data_dir.join("orphan.lance"), b"uncommitted").unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1]))]).unwrap();

        let table = db
            .create_table(create_request("test", Box::new(batch)))
            .await
            .unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn test_concurrent_create_is_arbitrated_by_manifest_commit() {
        let uri = format!("memory:///concurrent-create-{}", uuid::Uuid::new_v4());
        let db = crate::connect(&uri).execute().await.unwrap();
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let table_url = url::Url::parse(&format!("{uri}/test.lance")).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1]))]).unwrap();
        let barrier = Arc::new(Barrier::new(2));

        #[allow(deprecated)]
        let request = |batch, barrier| {
            let mut request = create_request("test", Box::new(BarrierScannable { batch, barrier }));
            request.write_options = WriteOptions {
                lance_write_params: Some(lance::dataset::WriteParams {
                    store_params: Some(ObjectStoreParams {
                        object_store: Some((store.clone(), table_url.clone())),
                        ..Default::default()
                    }),
                    commit_handler: Some(Arc::new(
                        lance_table::io::commit::ConditionalPutCommitHandler,
                    )),
                    ..Default::default()
                }),
            };
            request
        };

        let left = db
            .database()
            .create_table(request(batch.clone(), barrier.clone()));
        let right = db.database().create_table(request(batch, barrier));
        let (left, right) = timeout(Duration::from_secs(30), async { tokio::join!(left, right) })
            .await
            .expect("concurrent creates deadlocked");

        let results = [left, right];
        assert_eq!(
            results.iter().filter(|result| result.is_ok()).count(),
            1,
            "expected one successful create, got {results:?}"
        );
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, Err(Error::TableAlreadyExists { .. })))
                .count(),
            1,
            "expected one manifest conflict, got {results:?}"
        );
    }

    #[tokio::test]
    async fn test_concurrent_open_table_reuses_connection_object_store() {
        let tempdir = tempdir().unwrap();
        let uri = tempdir.path().to_str().unwrap();
        let session = Arc::new(lance::session::Session::default());
        let request = ConnectRequest {
            uri: uri.to_string(),
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: Default::default(),
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: Some(session.clone()),
        };
        let db = ListingDatabase::connect_with_options(&request)
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        db.create_table(CreateTableRequest {
            name: "test".to_string(),
            namespace_path: vec![],
            data: Box::new(RecordBatch::new_empty(schema)) as Box<dyn Scannable>,
            mode: CreateTableMode::Create,
            write_options: Default::default(),
            location: None,
            namespace_client: None,
            edition: None,
            features: Vec::new(),
        })
        .await
        .unwrap();

        let before = session.store_registry().stats();
        let opened_tables = try_join_all((0..32).map(|_| {
            db.open_table(OpenTableRequest {
                name: "test".to_string(),
                namespace_path: vec![],
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: None,
                managed_versioning: None,
            })
        }))
        .await
        .unwrap();
        let after = session.store_registry().stats();

        assert_eq!(opened_tables.len(), 32);
        assert_eq!(after.misses, before.misses);
        assert_eq!(after.active_stores, before.active_stores);
        assert!(after.hits >= before.hits + 32);
    }

    #[tokio::test]
    async fn test_listing_database_root_ops_do_not_create_manifest() {
        let tempdir = tempdir().unwrap();
        let uri = tempdir.path().to_str().unwrap();

        let request = ConnectRequest {
            uri: uri.to_string(),
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: Default::default(),
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: None,
        };

        let db = ListingDatabase::connect_with_options(&request)
            .await
            .unwrap();

        assert!(!tempdir.path().join("__manifest").exists());

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        db.create_table(CreateTableRequest {
            name: "root_table".to_string(),
            namespace_path: vec![],
            data: Box::new(RecordBatch::new_empty(schema)) as Box<dyn Scannable>,
            mode: CreateTableMode::Create,
            write_options: Default::default(),
            location: None,
            namespace_client: None,
            edition: None,
            features: Vec::new(),
        })
        .await
        .unwrap();

        db.open_table(OpenTableRequest {
            name: "root_table".to_string(),
            namespace_path: vec![],
            index_cache_size: None,
            lance_read_params: None,
            location: None,
            namespace_client: None,
            managed_versioning: None,
        })
        .await
        .unwrap();

        #[allow(deprecated)]
        let table_names = db.table_names(TableNamesRequest::default()).await.unwrap();

        assert_eq!(table_names, vec!["root_table".to_string()]);
        assert!(!tempdir.path().join("__manifest").exists());
    }

    /// Regression test for https://github.com/lancedb/lancedb/issues/1600.
    ///
    /// Opening a table used to create a separate object-store client instead of
    /// reusing the one that successfully connected to the database.  Repeating
    /// credential discovery made S3 table opens intermittent, especially in AWS
    /// Lambda, and the failed open was reported as `TableNotFound`.
    #[tokio::test]
    async fn test_open_table_reuses_connection_object_store() {
        let tempdir = tempdir().unwrap();
        let uri = tempdir.path().to_str().unwrap();
        let registry = Arc::new(lance_io::object_store::ObjectStoreRegistry::default());
        let session = Arc::new(lance::session::Session::new(16, 16, registry.clone()));

        let request = ConnectRequest {
            uri: uri.to_string(),
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: Default::default(),
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: Some(session),
        };
        let db = ListingDatabase::connect_with_options(&request)
            .await
            .unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        db.create_table(CreateTableRequest {
            name: "test".to_string(),
            namespace_path: vec![],
            data: Box::new(RecordBatch::new_empty(schema)) as Box<dyn Scannable>,
            mode: CreateTableMode::Create,
            write_options: Default::default(),
            location: None,
            namespace_client: None,
            edition: None,
            features: Vec::new(),
        })
        .await
        .unwrap();

        let before_open = registry.stats();
        let mut opened_tables = Vec::with_capacity(3);
        for _ in 0..3 {
            let table = db
                .open_table(OpenTableRequest {
                    name: "test".to_string(),
                    namespace_path: vec![],
                    index_cache_size: None,
                    lance_read_params: None,
                    location: None,
                    namespace_client: None,
                    managed_versioning: None,
                })
                .await
                .unwrap();
            assert_eq!(table.count_rows(None).await.unwrap(), 0);
            opened_tables.push(table);
        }

        let after_open = registry.stats();
        assert_eq!(after_open.misses, before_open.misses);
        assert_eq!(after_open.active_stores, before_open.active_stores);
        assert!(after_open.hits >= before_open.hits + 3);
        drop(opened_tables);
    }

    /// Regression test for https://github.com/lancedb/lancedb/issues/3197.
    #[cfg(unix)]
    #[tokio::test]
    async fn test_open_table_follows_hugging_face_symlinks() {
        use std::path::Path;

        let (tempdir, db) = setup_database().await;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        db.create_table(CreateTableRequest {
            name: "test".to_string(),
            namespace_path: vec![],
            data: Box::new(
                RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1, 2, 3]))])
                    .unwrap(),
            ) as Box<dyn Scannable>,
            mode: CreateTableMode::Create,
            write_options: Default::default(),
            location: None,
            namespace_client: None,
            edition: None,
            features: Vec::new(),
        })
        .await
        .unwrap();

        let table_dir = tempdir.path().join("test.lance");
        let versions_dir = table_dir.join("_versions");
        let manifest_path = std::fs::read_dir(&versions_dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().is_some_and(|ext| ext == "manifest"))
            .unwrap();
        let data_path = std::fs::read_dir(table_dir.join("data"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().is_some_and(|ext| ext == "lance"))
            .unwrap();

        // Hugging Face snapshots keep dataset objects in a separate blob directory and
        // expose them through relative symlinks.
        let blobs_dir = tempdir.path().join("blobs");
        std::fs::create_dir(&blobs_dir).unwrap();
        let manifest_blob = "9b603c63d0e692e05d58be25605f2f2064cc781e5ff94fe983a405059547b816";
        let data_blob = "be64f20e5723bd0a27cfdbdb41cf7d6fad94cd572a71973b717fb8340f4310c5";
        std::fs::rename(&manifest_path, blobs_dir.join(manifest_blob)).unwrap();
        std::fs::rename(&data_path, blobs_dir.join(data_blob)).unwrap();
        std::os::unix::fs::symlink(Path::new("../../blobs").join(manifest_blob), &manifest_path)
            .unwrap();
        std::os::unix::fs::symlink(Path::new("../../blobs").join(data_blob), &data_path).unwrap();
        let symlink_len = std::fs::symlink_metadata(&manifest_path).unwrap().len();
        let target_len = std::fs::metadata(&manifest_path).unwrap().len();
        assert_ne!(symlink_len, target_len);

        drop(db);
        let db = ListingDatabase::connect_with_options(&ConnectRequest {
            uri: tempdir.path().to_str().unwrap().to_string(),
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: Default::default(),
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: None,
        })
        .await
        .unwrap();

        let table = db
            .open_table(OpenTableRequest {
                name: "test".to_string(),
                namespace_path: vec![],
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: None,
                managed_versioning: None,
            })
            .await
            .unwrap();
        let batches = table
            .query(
                &AnyQuery::Query(QueryRequest::default()),
                Default::default(),
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    }

    #[tokio::test]
    async fn test_clone_table_basic() {
        let (_tempdir, db) = setup_database().await;

        // Create a source table with schema
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        let source_table = db
            .create_table(CreateTableRequest {
                name: "source_table".to_string(),
                namespace_path: vec![],
                data: Box::new(RecordBatch::new_empty(schema.clone())) as Box<dyn Scannable>,
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();

        // Get the source table URI
        let source_uri = db.table_uri("source_table").unwrap();

        // Clone the table
        let cloned_table = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "cloned_table".to_string(),
                target_namespace_path: vec![],
                source_uri: source_uri.clone(),
                source_version: None,
                source_tag: None,
                is_shallow: true,
                namespace_client: None,
            })
            .await
            .unwrap();

        // Verify both tables exist
        #[allow(deprecated)]
        let table_names = db.table_names(TableNamesRequest::default()).await.unwrap();
        assert!(table_names.contains(&"source_table".to_string()));
        assert!(table_names.contains(&"cloned_table".to_string()));

        // Verify schemas match
        assert_eq!(
            source_table.schema().await.unwrap(),
            cloned_table.schema().await.unwrap()
        );
    }

    #[tokio::test]
    async fn test_clone_table_with_data() {
        let (_tempdir, db) = setup_database().await;

        // Create a source table with actual data
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
        )
        .unwrap();

        let source_table = db
            .create_table(CreateTableRequest {
                name: "source_with_data".to_string(),
                namespace_path: vec![],
                data: Box::new(batch) as Box<dyn Scannable>,
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();

        let source_uri = db.table_uri("source_with_data").unwrap();

        // Clone the table
        let cloned_table = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "cloned_with_data".to_string(),
                target_namespace_path: vec![],
                source_uri,
                source_version: None,
                source_tag: None,
                is_shallow: true,
                namespace_client: None,
            })
            .await
            .unwrap();

        // Verify data counts match
        let source_count = source_table.count_rows(None).await.unwrap();
        let cloned_count = cloned_table.count_rows(None).await.unwrap();
        assert_eq!(source_count, cloned_count);
        assert_eq!(source_count, 3);
    }

    #[tokio::test]
    async fn test_clone_table_with_storage_options() {
        let tempdir = tempdir().unwrap();
        let uri = tempdir.path().to_str().unwrap();

        // Create database with storage options
        let mut options = HashMap::new();
        options.insert("test_option".to_string(), "test_value".to_string());

        let request = ConnectRequest {
            uri: uri.to_string(),
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: options.clone(),
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: None,
        };

        let db = ListingDatabase::connect_with_options(&request)
            .await
            .unwrap();

        // Create source table
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

        db.create_table(CreateTableRequest {
            name: "source".to_string(),
            namespace_path: vec![],
            data: Box::new(RecordBatch::new_empty(schema)) as Box<dyn Scannable>,
            mode: CreateTableMode::Create,
            write_options: Default::default(),
            location: None,
            namespace_client: None,
            edition: None,
            features: Vec::new(),
        })
        .await
        .unwrap();

        let source_uri = db.table_uri("source").unwrap();

        // Clone should work with storage options
        let cloned = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "cloned".to_string(),
                target_namespace_path: vec![],
                source_uri,
                source_version: None,
                source_tag: None,
                is_shallow: true,
                namespace_client: None,
            })
            .await;

        assert!(cloned.is_ok());
    }

    #[tokio::test]
    async fn test_clone_table_deep_independent_after_source_mutation_and_drop() {
        let (_tempdir, db) = setup_database().await;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let initial = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();

        let source = db
            .create_table(CreateTableRequest {
                name: "source".to_string(),
                namespace_path: vec![],
                data: Box::new(initial) as Box<dyn Scannable>,
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();

        let source_uri = db.table_uri("source").unwrap();

        let cloned = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "deep_cloned".to_string(),
                target_namespace_path: vec![],
                source_uri: source_uri.clone(),
                source_version: None,
                source_tag: None,
                is_shallow: false,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert!(
            cloned.list_bases().await.unwrap().is_empty(),
            "deep clone without external bases should have empty list_bases()"
        );

        // Chain: source -> shallow -> deep
        let shallow = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "shallow_cloned".to_string(),
                target_namespace_path: vec![],
                source_uri,
                source_version: None,
                source_tag: None,
                is_shallow: true,
                namespace_client: None,
            })
            .await
            .unwrap();
        let shallow_uri = db.table_uri("shallow_cloned").unwrap();
        let deep_from_shallow = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "deep_from_shallow".to_string(),
                target_namespace_path: vec![],
                source_uri: shallow_uri,
                source_version: None,
                source_tag: None,
                is_shallow: false,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert!(deep_from_shallow.list_bases().await.unwrap().is_empty());

        // Mutate source (append + delete + overwrite), then drop source and shallow.
        let conn = crate::connect(db.uri()).execute().await.unwrap();
        let source_handle = conn.open_table("source").execute().await.unwrap();
        let extra =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![4, 5]))])
                .unwrap();
        source_handle.add(extra).execute().await.unwrap();
        source_handle.delete("id = 1").await.unwrap();
        let overwrite_batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![99]))])
                .unwrap();
        source_handle
            .add(overwrite_batch)
            .mode(crate::table::AddDataMode::Overwrite)
            .execute()
            .await
            .unwrap();
        drop(source_handle);
        drop(source);
        drop(shallow);

        db.drop_table("source", &[]).await.unwrap();
        db.drop_table("shallow_cloned", &[]).await.unwrap();

        let read_ids = |table: crate::Table| async move {
            use crate::query::ExecutableQuery;
            let batches = table
                .query()
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let mut ids = Vec::new();
            for batch in batches {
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

        for name in ["deep_cloned", "deep_from_shallow"] {
            let reopened = conn.open_table(name).execute().await.unwrap();
            assert_eq!(read_ids(reopened).await, vec![1, 2, 3]);
            let writable = conn.open_table(name).execute().await.unwrap();
            let appended =
                RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![42]))])
                    .unwrap();
            writable.add(appended).execute().await.unwrap();
            assert_eq!(read_ids(writable).await, vec![1, 2, 3, 42]);
        }
    }

    #[tokio::test]
    async fn test_clone_table_with_child_namespace() {
        let (_tempdir, db) = setup_database().await;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![10, 20]))]).unwrap();

        db.create_table(CreateTableRequest {
            name: "source".to_string(),
            namespace_path: vec![],
            data: Box::new(batch) as Box<dyn Scannable>,
            mode: CreateTableMode::Create,
            write_options: Default::default(),
            location: None,
            namespace_client: None,
            edition: None,
            features: Vec::new(),
        })
        .await
        .unwrap();

        let source_uri = db.table_uri("source").unwrap();

        // Cloning into a non-existent child namespace must fail cleanly.
        let missing_ns = vec!["missing_parent".to_string(), "child".to_string()];
        let err = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "cloned_missing".to_string(),
                target_namespace_path: missing_ns.clone(),
                source_uri: source_uri.clone(),
                source_version: None,
                source_tag: None,
                is_shallow: false,
                namespace_client: None,
            })
            .await;
        assert!(err.is_err());

        db.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["parent".to_string()]),
            ..Default::default()
        })
        .await
        .unwrap();
        let child_ns = vec!["parent".to_string(), "child".to_string()];
        db.create_namespace(CreateNamespaceRequest {
            id: Some(child_ns.clone()),
            ..Default::default()
        })
        .await
        .unwrap();

        let shallow = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "shallow_child".to_string(),
                target_namespace_path: child_ns.clone(),
                source_uri: source_uri.clone(),
                source_version: None,
                source_tag: None,
                is_shallow: true,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert_eq!(shallow.count_rows(None).await.unwrap(), 2);

        let deep = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "deep_child".to_string(),
                target_namespace_path: child_ns.clone(),
                source_uri,
                source_version: None,
                source_tag: None,
                is_shallow: false,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert!(deep.list_bases().await.unwrap().is_empty());

        let tables = db
            .list_tables(ListTablesRequest {
                id: Some(child_ns.clone()),
                ..Default::default()
            })
            .await
            .unwrap()
            .tables;
        assert!(tables.contains(&"shallow_child".to_string()));
        assert!(tables.contains(&"deep_child".to_string()));

        db.drop_table("source", &[]).await.unwrap();

        let reopened_deep = db
            .open_table(OpenTableRequest {
                name: "deep_child".to_string(),
                namespace_path: child_ns,
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: None,
                managed_versioning: None,
            })
            .await
            .unwrap();
        assert_eq!(reopened_deep.count_rows(None).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn test_clone_table_deep_preserves_deletions_index_and_blobs() {
        use crate::query::{ExecutableQuery, QueryBase};

        let tempdir = tempdir().unwrap();
        let db = crate::connect(tempdir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let blob_field = crate::blob::blob("payload", true);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            blob_field,
        ]));
        let b0 = vec![0xAAu8; 4096];
        let b1 = vec![0xBBu8; 4096];
        let b2 = vec![0xCCu8; 4096];
        let source = db
            .create_empty_table("source", schema)
            .execute()
            .await
            .unwrap();
        let batch = arrow_array::record_batch!(
            ("id", Int32, [1, 2, 3]),
            (
                "payload",
                Binary,
                [b0.as_slice(), b1.as_slice(), b2.as_slice()]
            )
        )
        .unwrap();
        source.add(batch).execute().await.unwrap();
        source.delete("id = 2").await.unwrap();
        source
            .create_index(&["id"], crate::index::Index::BTree(Default::default()))
            .execute()
            .await
            .unwrap();

        let source_uri = tempdir
            .path()
            .join("source.lance")
            .to_str()
            .unwrap()
            .to_string();
        db.clone_table("deep_cloned", &source_uri)
            .is_shallow(false)
            .execute()
            .await
            .unwrap();
        drop(source);

        db.drop_table("source", &[]).await.unwrap();

        let cloned = db.open_table("deep_cloned").execute().await.unwrap();
        assert!(cloned.list_bases().await.unwrap().is_empty());
        assert_eq!(cloned.count_rows(None).await.unwrap(), 2);

        let indices = cloned.list_indices().await.unwrap();
        assert!(!indices.is_empty(), "expected BTree index to be preserved");

        let filtered = cloned
            .query()
            .only_if("id = 3")
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let ids: Vec<i32> = filtered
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
        assert_eq!(ids, vec![3]);

        let files = cloned.take_blob_files("payload", &[0, 1]).await.unwrap();
        let f0 = files[0].as_ref().unwrap();
        let f1 = files[1].as_ref().unwrap();
        assert_eq!(f0.read_range(0..f0.size()).await.unwrap().as_ref(), &b0[..]);
        assert_eq!(f1.read_range(0..f1.size()).await.unwrap().as_ref(), &b2[..]);
        f0.close().await.unwrap();
        f1.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_clone_table_invalid_target_name() {
        let (_tempdir, db) = setup_database().await;

        // Create a source table
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

        db.create_table(CreateTableRequest {
            name: "source".to_string(),
            namespace_path: vec![],
            data: Box::new(RecordBatch::new_empty(schema)) as Box<dyn Scannable>,
            mode: CreateTableMode::Create,
            write_options: Default::default(),
            location: None,
            namespace_client: None,
            edition: None,
            features: Vec::new(),
        })
        .await
        .unwrap();

        let source_uri = db.table_uri("source").unwrap();

        // Try clone with invalid target name
        let result = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "invalid/name".to_string(), // Invalid name with slash
                target_namespace_path: vec![],
                source_uri,
                source_version: None,
                source_tag: None,
                is_shallow: true,
                namespace_client: None,
            })
            .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_clone_table_source_not_found() {
        let (_tempdir, db) = setup_database().await;

        // Try to clone from non-existent source
        let result = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "cloned".to_string(),
                target_namespace_path: vec![],
                source_uri: "/nonexistent/table.lance".to_string(),
                source_version: None,
                source_tag: None,
                is_shallow: true,
                namespace_client: None,
            })
            .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_clone_table_with_version_and_tag_error() {
        let (_tempdir, db) = setup_database().await;

        // Create a source table
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

        db.create_table(CreateTableRequest {
            name: "source".to_string(),
            namespace_path: vec![],
            data: Box::new(RecordBatch::new_empty(schema)) as Box<dyn Scannable>,
            mode: CreateTableMode::Create,
            write_options: Default::default(),
            location: None,
            namespace_client: None,
            edition: None,
            features: Vec::new(),
        })
        .await
        .unwrap();

        let source_uri = db.table_uri("source").unwrap();

        // Try clone with both version and tag (should fail)
        let result = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "cloned".to_string(),
                target_namespace_path: vec![],
                source_uri,
                source_version: Some(1),
                source_tag: Some("v1.0".to_string()),
                is_shallow: true,
                namespace_client: None,
            })
            .await;

        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            Error::InvalidInput { message } if message.contains("Cannot specify both source_version and source_tag")
        ));
    }

    #[tokio::test]
    async fn test_clone_table_with_specific_version() {
        let (_tempdir, db) = setup_database().await;

        // Create a source table with initial data
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, false),
        ]));

        let batch1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["a", "b"])),
            ],
        )
        .unwrap();

        let source_table = db
            .create_table(CreateTableRequest {
                name: "versioned_source".to_string(),
                namespace_path: vec![],
                data: Box::new(batch1) as Box<dyn Scannable>,
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();

        // Get the initial version
        let initial_version = source_table.version().await.unwrap();

        // Add more data to create a new version
        let batch2 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![3, 4])),
                Arc::new(StringArray::from(vec!["c", "d"])),
            ],
        )
        .unwrap();

        let db = Arc::new(db);
        let source_table_obj = Table::new(source_table.clone(), db.clone());
        source_table_obj.add(batch2).execute().await.unwrap();

        // Verify source table now has 4 rows
        assert_eq!(source_table.count_rows(None).await.unwrap(), 4);

        let source_uri = db.table_uri("versioned_source").unwrap();

        // Clone from the initial version (should have only 2 rows)
        let cloned_table = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "cloned_from_version".to_string(),
                target_namespace_path: vec![],
                source_uri,
                source_version: Some(initial_version),
                source_tag: None,
                is_shallow: true,
                namespace_client: None,
            })
            .await
            .unwrap();

        // Verify cloned table has only the initial 2 rows
        assert_eq!(cloned_table.count_rows(None).await.unwrap(), 2);

        // Source table should still have 4 rows
        assert_eq!(source_table.count_rows(None).await.unwrap(), 4);
    }

    #[tokio::test]
    async fn test_clone_table_with_tag() {
        let (_tempdir, db) = setup_database().await;

        // Create a source table with initial data
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, false),
        ]));

        let batch1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["a", "b"])),
            ],
        )
        .unwrap();

        let source_table = db
            .create_table(CreateTableRequest {
                name: "tagged_source".to_string(),
                namespace_path: vec![],
                data: Box::new(batch1),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();

        // Create a tag for the current version
        let db = Arc::new(db);
        let source_table_obj = Table::new(source_table.clone(), db.clone());
        let mut tags = source_table_obj.tags().await.unwrap();
        tags.create("v1.0", source_table.version().await.unwrap())
            .await
            .unwrap();

        // Add more data after the tag
        let batch2 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![3, 4])),
                Arc::new(StringArray::from(vec!["c", "d"])),
            ],
        )
        .unwrap();

        let source_table_obj = Table::new(source_table.clone(), db.clone());
        source_table_obj.add(batch2).execute().await.unwrap();

        // Source table should have 4 rows
        assert_eq!(source_table.count_rows(None).await.unwrap(), 4);

        let source_uri = db.table_uri("tagged_source").unwrap();

        // Clone from the tag (should have only 2 rows)
        let cloned_table = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "cloned_from_tag".to_string(),
                target_namespace_path: vec![],
                source_uri,
                source_version: None,
                source_tag: Some("v1.0".to_string()),
                is_shallow: true,
                namespace_client: None,
            })
            .await
            .unwrap();

        // Verify cloned table has only the tagged version's 2 rows
        assert_eq!(cloned_table.count_rows(None).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn test_clone_table_shallow_rejects_rte_source() {
        let (_tempdir, db) = setup_database().await;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["a", "b"])),
            ],
        )
        .unwrap();

        let source_table = db
            .create_table(CreateTableRequest {
                name: "rte_source".to_string(),
                namespace_path: vec![],
                data: Box::new(batch),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();
        let pre_rte_version = source_table.version().await.unwrap();

        source_table
            .set_unenforced_primary_key(&["id"])
            .await
            .unwrap();
        source_table
            .enable_rte(crate::table::RTEWriteSpec::unsharded())
            .await
            .unwrap();
        let rte_version = source_table.version().await.unwrap();

        let db = Arc::new(db);
        let source_table_obj = Table::new(source_table.clone(), db.clone());
        let mut tags = source_table_obj.tags().await.unwrap();
        tags.create("rte_tag", rte_version).await.unwrap();

        let source_uri = db.table_uri("rte_source").unwrap();

        // Latest shallow clone of an RTE-enabled snapshot must be rejected.
        let err = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "shallow_rte_latest".to_string(),
                target_namespace_path: vec![],
                source_uri: source_uri.clone(),
                source_version: None,
                source_tag: None,
                is_shallow: true,
                namespace_client: None,
            })
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::NotSupported { ref message } if message.contains("RTE-enabled")),
            "expected NotSupported for RTE shallow clone, got: {err:?}"
        );

        // Tagged shallow clone pointing at an RTE-enabled snapshot must also be rejected.
        let err = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "shallow_rte_tag".to_string(),
                target_namespace_path: vec![],
                source_uri: source_uri.clone(),
                source_version: None,
                source_tag: Some("rte_tag".to_string()),
                is_shallow: true,
                namespace_client: None,
            })
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::NotSupported { ref message } if message.contains("RTE-enabled")),
            "expected NotSupported for tagged RTE shallow clone, got: {err:?}"
        );

        // Shallow-cloning a historical pre-RTE snapshot must still succeed.
        let cloned = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "shallow_pre_rte".to_string(),
                target_namespace_path: vec![],
                source_uri,
                source_version: Some(pre_rte_version),
                source_tag: None,
                is_shallow: true,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert_eq!(cloned.count_rows(None).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn test_cloned_tables_evolve_independently() {
        let (_tempdir, db) = setup_database().await;

        // Create a source table with initial data
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, false),
        ]));

        let batch1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["a", "b"])),
            ],
        )
        .unwrap();

        let source_table = db
            .create_table(CreateTableRequest {
                name: "independent_source".to_string(),
                namespace_path: vec![],
                data: Box::new(batch1),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();

        let source_uri = db.table_uri("independent_source").unwrap();

        // Clone the table
        let cloned_table = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "independent_clone".to_string(),
                target_namespace_path: vec![],
                source_uri,
                source_version: None,
                source_tag: None,
                is_shallow: true,
                namespace_client: None,
            })
            .await
            .unwrap();

        // Both should start with 2 rows
        assert_eq!(source_table.count_rows(None).await.unwrap(), 2);
        assert_eq!(cloned_table.count_rows(None).await.unwrap(), 2);

        // Add data to the cloned table
        let batch_clone = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![3, 4, 5])),
                Arc::new(StringArray::from(vec!["c", "d", "e"])),
            ],
        )
        .unwrap();

        let db = Arc::new(db);
        let cloned_table_obj = Table::new(cloned_table.clone(), db.clone());
        cloned_table_obj.add(batch_clone).execute().await.unwrap();

        // Add different data to the source table
        let batch_source = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![10, 11])),
                Arc::new(StringArray::from(vec!["x", "y"])),
            ],
        )
        .unwrap();

        let source_table_obj = Table::new(source_table.clone(), db);
        source_table_obj.add(batch_source).execute().await.unwrap();

        // Verify they have evolved independently
        assert_eq!(source_table.count_rows(None).await.unwrap(), 4); // 2 + 2
        assert_eq!(cloned_table.count_rows(None).await.unwrap(), 5); // 2 + 3
    }

    #[tokio::test]
    async fn test_clone_latest_version() {
        let (_tempdir, db) = setup_database().await;

        // Create a source table with initial data
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

        let batch1 =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1, 2]))])
                .unwrap();

        let source_table = db
            .create_table(CreateTableRequest {
                name: "latest_version_source".to_string(),
                namespace_path: vec![],
                data: Box::new(batch1),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();

        // Add more data to create new versions
        let db = Arc::new(db);
        for i in 0..3 {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int32Array::from(vec![i * 10, i * 10 + 1]))],
            )
            .unwrap();

            let source_table_obj = Table::new(source_table.clone(), db.clone());
            source_table_obj.add(batch).execute().await.unwrap();
        }

        // Source should have 8 rows total (2 + 2 + 2 + 2)
        let source_count = source_table.count_rows(None).await.unwrap();
        assert_eq!(source_count, 8);

        let source_uri = db.table_uri("latest_version_source").unwrap();

        // Clone without specifying version or tag (should get latest)
        let cloned_table = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "cloned_latest".to_string(),
                target_namespace_path: vec![],
                source_uri,
                source_version: None,
                source_tag: None,
                is_shallow: true,
                namespace_client: None,
            })
            .await
            .unwrap();

        // Cloned table should have all 8 rows from the latest version
        assert_eq!(cloned_table.count_rows(None).await.unwrap(), 8);
    }

    #[tokio::test]
    async fn test_create_table_with_stable_row_ids_connection_level() {
        let tempdir = tempdir().unwrap();
        let uri = tempdir.path().to_str().unwrap();

        // Create database with stable row IDs enabled at connection level
        let mut options = HashMap::new();
        options.insert(
            OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS.to_string(),
            "true".to_string(),
        );

        let request = ConnectRequest {
            uri: uri.to_string(),
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options,
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: None,
        };

        let db = ListingDatabase::connect_with_options(&request)
            .await
            .unwrap();

        // Verify the config was parsed correctly
        assert_eq!(db.new_table_config.enable_stable_row_ids, Some(true));

        // Create a table - it should inherit the stable row IDs setting
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();

        let table = db
            .create_table(CreateTableRequest {
                name: "test_stable".to_string(),
                namespace_path: vec![],
                data: Box::new(batch),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();

        // Verify table was created successfully
        assert_eq!(table.count_rows(None).await.unwrap(), 3);
    }

    #[tokio::test]
    async fn test_create_table_with_stable_row_ids_table_level() {
        let (_tempdir, db) = setup_database().await;

        // Verify connection has no stable row IDs config
        assert_eq!(db.new_table_config.enable_stable_row_ids, None);

        // Create a table with stable row IDs enabled at table level via storage_options
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();

        let mut storage_options = HashMap::new();
        storage_options.insert(
            OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS.to_string(),
            "true".to_string(),
        );

        let write_options = WriteOptions {
            lance_write_params: Some(lance::dataset::WriteParams {
                store_params: Some(lance::io::ObjectStoreParams {
                    storage_options_accessor: Some(Arc::new(
                        StorageOptionsAccessor::with_static_options(storage_options),
                    )),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        };

        let table = db
            .create_table(CreateTableRequest {
                name: "test_stable_table_level".to_string(),
                namespace_path: vec![],
                data: Box::new(batch),
                mode: CreateTableMode::Create,
                write_options,
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();

        // Verify table was created successfully
        assert_eq!(table.count_rows(None).await.unwrap(), 3);
    }

    #[tokio::test]
    async fn test_create_table_stable_row_ids_table_overrides_connection() {
        let tempdir = tempdir().unwrap();
        let uri = tempdir.path().to_str().unwrap();

        // Create database with stable row IDs enabled at connection level
        let mut options = HashMap::new();
        options.insert(
            OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS.to_string(),
            "true".to_string(),
        );

        let request = ConnectRequest {
            uri: uri.to_string(),
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options,
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: None,
        };

        let db = ListingDatabase::connect_with_options(&request)
            .await
            .unwrap();

        assert_eq!(db.new_table_config.enable_stable_row_ids, Some(true));

        // Create table with stable row IDs disabled at table level (overrides connection)
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();

        let mut storage_options = HashMap::new();
        storage_options.insert(
            OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS.to_string(),
            "false".to_string(),
        );

        let write_options = WriteOptions {
            lance_write_params: Some(lance::dataset::WriteParams {
                store_params: Some(lance::io::ObjectStoreParams {
                    storage_options_accessor: Some(Arc::new(
                        StorageOptionsAccessor::with_static_options(storage_options),
                    )),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        };

        let table = db
            .create_table(CreateTableRequest {
                name: "test_override".to_string(),
                namespace_path: vec![],
                data: Box::new(batch),
                mode: CreateTableMode::Create,
                write_options,
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();

        // Verify table was created successfully
        assert_eq!(table.count_rows(None).await.unwrap(), 3);
    }

    #[tokio::test]
    async fn test_stable_row_ids_invalid_value() {
        let tempdir = tempdir().unwrap();
        let uri = tempdir.path().to_str().unwrap();

        // Try to create database with invalid stable row IDs value
        let mut options = HashMap::new();
        options.insert(
            OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS.to_string(),
            "not_a_boolean".to_string(),
        );

        let request = ConnectRequest {
            uri: uri.to_string(),
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options,
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: None,
        };

        let result = ListingDatabase::connect_with_options(&request).await;

        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            Error::InvalidInput { message } if message.contains("enable_stable_row_ids must be a boolean")
        ));
    }

    #[test]
    fn test_stable_row_ids_config_serialization() {
        // Test that ListingDatabaseOptions correctly serializes stable_row_ids
        let mut options = HashMap::new();
        options.insert(
            OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS.to_string(),
            "true".to_string(),
        );

        // Parse the options
        let db_options = ListingDatabaseOptions::parse_from_map(&options).unwrap();
        assert_eq!(
            db_options.new_table_config.enable_stable_row_ids,
            Some(true)
        );

        // Serialize back to map
        let mut serialized = HashMap::new();
        db_options.serialize_into_map(&mut serialized);

        assert_eq!(
            serialized.get(OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS),
            Some(&"true".to_string())
        );
    }

    #[tokio::test]
    async fn test_listing_database_options_serializes_storage_options() {
        let opts = ListingDatabaseOptions::builder()
            .storage_option("timeout", "30s")
            .storage_options([("allow_http", "true")])
            .enable_v2_manifest_paths(true)
            .build();

        let mut serialized = HashMap::new();
        opts.serialize_into_map(&mut serialized);
        assert_eq!(serialized.get("timeout").map(String::as_str), Some("30s"));
        assert_eq!(
            serialized.get("allow_http").map(String::as_str),
            Some("true")
        );

        let parsed = ListingDatabaseOptions::parse_from_map(&serialized).unwrap();
        assert_eq!(
            parsed.storage_options.get("timeout").map(String::as_str),
            Some("30s")
        );
        assert_eq!(
            parsed.storage_options.get("allow_http").map(String::as_str),
            Some("true")
        );
        assert_eq!(parsed.new_table_config.enable_v2_manifest_paths, Some(true));

        // End-to-end via connect(...).database_options(&opts)
        let db = crate::connect("memory://")
            .database_options(&opts)
            .execute()
            .await
            .unwrap();
        let batch = arrow_array::record_batch!(("id", Int32, [1, 2])).unwrap();
        let table = db.create_table("tbl", batch).execute().await.unwrap();
        let inherited = table
            .initial_storage_options()
            .await
            .expect("storage options passed via database_options should be inherited by tables");
        assert_eq!(inherited.get("timeout").map(String::as_str), Some("30s"));
        assert_eq!(
            inherited.get("allow_http").map(String::as_str),
            Some("true")
        );
    }

    #[test]
    fn test_stable_row_ids_config_parse_false() {
        let mut options = HashMap::new();
        options.insert(
            OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS.to_string(),
            "false".to_string(),
        );

        let db_options = ListingDatabaseOptions::parse_from_map(&options).unwrap();
        assert_eq!(
            db_options.new_table_config.enable_stable_row_ids,
            Some(false)
        );
    }

    #[test]
    fn test_stable_row_ids_config_not_set() {
        let options = HashMap::new();

        let db_options = ListingDatabaseOptions::parse_from_map(&options).unwrap();
        assert_eq!(db_options.new_table_config.enable_stable_row_ids, None);
    }

    #[tokio::test]
    async fn test_table_uri() {
        let (_tempdir, mut db) = setup_database().await;

        let mut pb = PathBuf::new();
        pb.push(db.uri.clone());
        pb.push("test.lance");

        let expected = pb.to_str().unwrap();
        let uri = db.table_uri("test").ok().unwrap();
        assert_eq!(uri, expected);

        // URI paths always use forward slashes, even on Windows. Using
        // `Path::join` here used to produce `az://container/prefix\\test.lance`,
        // which Azure treated as a different object from the table returned by
        // `table_names` (https://github.com/lancedb/lancedb/issues/1072).
        for base_uri in ["az://container/prefix", "az://container/prefix/"] {
            db.uri = base_uri.to_string();
            assert_eq!(
                db.table_uri("test").unwrap(),
                "az://container/prefix/test.lance"
            );
        }
    }

    /// Regression test for https://github.com/lancedb/lancedb/issues/2283.
    ///
    /// Object-store URIs must use `/` on every platform. In particular, joining
    /// with `std::path::Path` used to insert a `\\` into Azure blob keys on
    /// Windows.
    #[tokio::test]
    async fn test_table_uri_uses_forward_slashes_for_azure() {
        let (_tempdir, mut db) = setup_database().await;
        db.uri = "az://test/db/test".to_string();

        let uri = db.table_uri("test").unwrap();

        assert_eq!(uri, "az://test/db/test/test.lance");
    }

    /// Regression: connecting via a URL-style URI (which goes through
    /// `url::Url::parse` and the `query_pairs_mut()` path) must not
    /// append a trailing `?` to per-table URIs when the input URI has
    /// no query string.
    ///
    /// Earlier, `query_pairs_mut().clear()` left the URL with
    /// `query=Some("")`, which then propagated as a trailing `?` on
    /// every table URI. Sub-path lookups against that URI (e.g. RTE
    /// `<table_uri>/_mem_wal/<shard>/<rand>_gen_<n>`) re-parsed as
    /// `path=<base table>` + `query=/_mem_wal/...`, causing
    /// `Dataset::write` to find the base table dataset and falsely
    /// report `Dataset already exists`.
    /// Mirrors the URL-mutation step from
    /// [`ListingDatabase::connect_with_options`] so we can assert the
    /// fix without going through filesystem setup (which is awkward
    /// across platforms — see the `file://` test below).
    fn capture_query_like_connect(input_uri: &str) -> Option<String> {
        let mut url = url::Url::parse(input_uri).unwrap();
        let mut filtered_queries = Vec::new();
        for (key, value) in url.query_pairs() {
            if key == ENGINE || key == MIRRORED_STORE {
                continue;
            }
            filtered_queries.push((key.to_string(), value.to_string()));
        }
        url.query_pairs_mut().clear();
        url.query_pairs_mut().extend_pairs(filtered_queries);
        url.query().filter(|q| !q.is_empty()).map(|s| s.to_string())
    }

    #[test]
    fn test_capture_query_treats_empty_as_none() {
        // No query at all. With the bug, `query_pairs_mut()` left the
        // URL with `query=Some("")` and we used to propagate that.
        assert_eq!(
            capture_query_like_connect("s3://bucket/prefix/"),
            None,
            "empty query after mutation must be treated as no query"
        );

        // Real query is propagated.
        assert_eq!(
            capture_query_like_connect("s3://bucket/prefix/?foo=bar"),
            Some("foo=bar".to_string())
        );

        // lancedb-internal `engine=` is stripped; nothing remains, so
        // query_string is None — not Some("").
        assert_eq!(
            capture_query_like_connect(&format!("s3://bucket/prefix/?{}=mem", ENGINE)),
            None
        );

        // Mixed: drop `engine=`, keep the rest.
        let captured =
            capture_query_like_connect(&format!("s3://bucket/prefix/?{}=mem&foo=bar", ENGINE));
        assert_eq!(captured.as_deref(), Some("foo=bar"));
    }

    #[test]
    fn test_storage_base_uri_strips_commit_engine_scheme() {
        assert_eq!(
            ListingDatabase::storage_base_uri("s3+ddb://bucket/prefix?ddbTableName=commit_table"),
            "s3://bucket/prefix"
        );

        assert_eq!(
            ListingDatabase::storage_base_uri("s3://bucket/prefix?foo=bar"),
            "s3://bucket/prefix"
        );

        assert_eq!(
            ListingDatabase::storage_base_uri("/tmp/lancedb"),
            "/tmp/lancedb"
        );
    }

    /// Regression: connecting via a URL-style URI (which goes through
    /// `url::Url::parse` and the `query_pairs_mut()` path) must not
    /// append a trailing `?` to per-table URIs when the input URI has
    /// no query string. Sub-path lookups against such a URI (e.g.
    /// RTE `<table_uri>/_mem_wal/<shard>/<rand>_gen_<n>`) re-parse
    /// as `path=<base table>` + `query=/_mem_wal/...`, causing
    /// `Dataset::write` to find the base table dataset and falsely
    /// report `Dataset already exists`.
    ///
    /// Skipped on Windows: `try_create_dir` does not understand
    /// `file:///C:/…` paths so `connect_with_options` fails before
    /// even reaching the URL-mutation logic. The pure URL-mutation
    /// invariant is covered by
    /// `test_capture_query_treats_empty_as_none` above, which runs
    /// on all platforms.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_table_uri_url_path_has_no_trailing_question_mark() {
        let tempdir = tempdir().unwrap();
        let uri = format!("file://{}", tempdir.path().to_str().unwrap());

        let request = ConnectRequest {
            uri: uri.clone(),
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: Default::default(),
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: None,
        };
        let db = ListingDatabase::connect_with_options(&request)
            .await
            .unwrap();

        assert_eq!(
            db.query_string, None,
            "no input query → no captured query_string"
        );

        let table_uri = db.table_uri("test").unwrap();
        assert!(
            !table_uri.ends_with('?'),
            "table_uri must not have a trailing `?`: {}",
            table_uri
        );
        assert_eq!(table_uri, format!("{}/test.lance", uri));

        // A real query string should still be propagated.
        let with_query = format!("{}?foo=bar", uri);
        let request_with_query = ConnectRequest {
            uri: with_query,
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: Default::default(),
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: None,
        };
        let db_with_query = ListingDatabase::connect_with_options(&request_with_query)
            .await
            .unwrap();
        assert_eq!(db_with_query.query_string.as_deref(), Some("foo=bar"));
        let table_uri = db_with_query.table_uri("test").unwrap();
        assert_eq!(table_uri, format!("{}/test.lance?foo=bar", uri));
    }

    #[test]
    fn test_try_create_dir_handles_file_uri() {
        let tmp_dir = tempdir().unwrap();
        let target = tmp_dir.path().join("db with spaces");
        let file_uri = url::Url::from_file_path(&target).unwrap();
        ListingDatabase::try_create_dir(file_uri.as_str()).unwrap();
        assert!(target.is_dir());
        assert!(!tmp_dir.path().join("db%20with%20spaces").exists());
    }

    #[tokio::test]
    async fn test_namespace_client() {
        let (_tempdir, db) = setup_database().await;

        // Create some tables first
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        db.create_table(CreateTableRequest {
            name: "table1".to_string(),
            namespace_path: vec![],
            data: Box::new(RecordBatch::new_empty(schema.clone())) as Box<dyn Scannable>,
            mode: CreateTableMode::Create,
            write_options: Default::default(),
            location: None,
            namespace_client: None,
            edition: None,
            features: Vec::new(),
        })
        .await
        .unwrap();

        db.create_table(CreateTableRequest {
            name: "table2".to_string(),
            namespace_path: vec![],
            data: Box::new(RecordBatch::new_empty(schema)) as Box<dyn Scannable>,
            mode: CreateTableMode::Create,
            write_options: Default::default(),
            location: None,
            namespace_client: None,
            edition: None,
            features: Vec::new(),
        })
        .await
        .unwrap();

        // Get the namespace client
        let namespace_client = db.namespace_client().await;
        assert!(namespace_client.is_ok());
        let namespace_client = namespace_client.unwrap();

        // Verify the namespace client can list the tables we created
        // Use empty vec for root namespace
        let list_result = namespace_client
            .list_tables(lance_namespace::models::ListTablesRequest {
                id: Some(vec![]),
                ..Default::default()
            })
            .await;
        assert!(
            list_result.is_ok(),
            "list_tables failed: {:?}",
            list_result.err()
        );

        let tables = list_result.unwrap().tables;
        assert_eq!(tables.len(), 2);
        assert!(tables.contains(&"table1".to_string()));
        assert!(tables.contains(&"table2".to_string()));
    }

    #[tokio::test]
    async fn test_listing_database_namespace_operations() {
        let (_tempdir, db) = setup_database().await;

        db.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["parent".to_string()]),
            ..Default::default()
        })
        .await
        .unwrap();

        db.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["parent".to_string(), "child".to_string()]),
            ..Default::default()
        })
        .await
        .unwrap();

        let root_namespaces = db
            .list_namespaces(ListNamespacesRequest {
                id: Some(vec![]),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(root_namespaces.namespaces.contains(&"parent".to_string()));

        let child_namespaces = db
            .list_namespaces(ListNamespacesRequest {
                id: Some(vec!["parent".to_string()]),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(child_namespaces.namespaces.contains(&"child".to_string()));

        db.describe_namespace(DescribeNamespaceRequest {
            id: Some(vec!["parent".to_string(), "child".to_string()]),
            ..Default::default()
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[cfg(not(windows))] // TODO: support Windows once directory namespace-backed listing DB tests are supported.
    async fn test_listing_database_with_namespace_client_properties() {
        let tempdir = tempdir().unwrap();
        let uri = tempdir.path().to_str().unwrap();

        let mut namespace_client_properties = HashMap::new();
        namespace_client_properties.insert(
            "table_version_tracking_enabled".to_string(),
            "true".to_string(),
        );
        namespace_client_properties.insert("manifest_enabled".to_string(), "true".to_string());

        let request = ConnectRequest {
            uri: uri.to_string(),
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: Default::default(),
            namespace_client_properties,
            manifest_enabled: false,
            read_consistency_interval: None,
            session: None,
        };

        let db = ListingDatabase::connect_with_options(&request)
            .await
            .unwrap();
        let namespace_path = vec!["test_ns".to_string()];

        db.create_namespace(CreateNamespaceRequest {
            id: Some(namespace_path.clone()),
            ..Default::default()
        })
        .await
        .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        db.create_table(CreateTableRequest {
            name: "managed_table".to_string(),
            namespace_path: namespace_path.clone(),
            data: Box::new(RecordBatch::new_empty(schema)) as Box<dyn Scannable>,
            mode: CreateTableMode::Create,
            write_options: Default::default(),
            location: None,
            namespace_client: None,
            edition: None,
            features: Vec::new(),
        })
        .await
        .unwrap();

        let namespace_client = db.namespace_client().await.unwrap();
        let describe = namespace_client
            .describe_table(lance_namespace::models::DescribeTableRequest {
                id: Some(vec!["test_ns".to_string(), "managed_table".to_string()]),
                ..Default::default()
            })
            .await
            .unwrap();

        assert_eq!(describe.managed_versioning, Some(true));
    }

    #[tokio::test]
    async fn test_listing_database_nested_namespace_table_ops() {
        let (_tempdir, db) = setup_database().await;
        let namespace_path = vec!["parent".to_string(), "child".to_string()];

        db.create_namespace(CreateNamespaceRequest {
            id: Some(vec!["parent".to_string()]),
            ..Default::default()
        })
        .await
        .unwrap();
        db.create_namespace(CreateNamespaceRequest {
            id: Some(namespace_path.clone()),
            ..Default::default()
        })
        .await
        .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        db.create_table(CreateTableRequest {
            name: "nested_table".to_string(),
            namespace_path: namespace_path.clone(),
            data: Box::new(RecordBatch::new_empty(schema)) as Box<dyn Scannable>,
            mode: CreateTableMode::Create,
            write_options: Default::default(),
            location: None,
            namespace_client: None,
            edition: None,
            features: Vec::new(),
        })
        .await
        .unwrap();

        let namespace_client = db.namespace_client().await.unwrap();
        let describe = namespace_client
            .describe_table(lance_namespace::models::DescribeTableRequest {
                id: Some(vec![
                    "parent".to_string(),
                    "child".to_string(),
                    "nested_table".to_string(),
                ]),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(describe.location.is_some());

        let table = db
            .open_table(OpenTableRequest {
                name: "nested_table".to_string(),
                namespace_path: namespace_path.clone(),
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: None,
                managed_versioning: None,
            })
            .await
            .unwrap();
        assert_eq!(table.name(), "nested_table");

        #[allow(deprecated)]
        let table_names = db
            .table_names(TableNamesRequest {
                namespace_path: namespace_path.clone(),
                start_after: None,
                limit: None,
            })
            .await
            .unwrap();
        assert_eq!(table_names, vec!["nested_table".to_string()]);

        let list_tables = db
            .list_tables(ListTablesRequest {
                id: Some(namespace_path.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(list_tables.tables, vec!["nested_table".to_string()]);

        db.drop_table("nested_table", &namespace_path)
            .await
            .unwrap();

        let post_drop = db
            .list_tables(ListTablesRequest {
                id: Some(namespace_path),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(post_drop.tables.is_empty());
    }

    #[tokio::test]
    async fn test_clone_table_cross_store_isolates_destination_storage_options() {
        #[derive(Debug)]
        struct SpySourceStoreProvider {
            inner: Arc<dyn lance_io::object_store::ObjectStoreProvider>,
            observed_options: Arc<std::sync::Mutex<Vec<HashMap<String, String>>>>,
        }

        #[async_trait::async_trait]
        impl lance_io::object_store::ObjectStoreProvider for SpySourceStoreProvider {
            async fn new_store(
                &self,
                base_path: url::Url,
                params: &ObjectStoreParams,
            ) -> lance::Result<lance_io::object_store::ObjectStore> {
                self.observed_options
                    .lock()
                    .unwrap()
                    .push(params.storage_options().cloned().unwrap_or_default());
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

        let observed_options = Arc::new(std::sync::Mutex::new(Vec::new()));
        let make_session = || {
            let registry = lance_io::object_store::ObjectStoreRegistry::default();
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

        let source_root = format!("spy-source://clone-src-{}", uuid::Uuid::new_v4());
        let source_db = ListingDatabase::connect_with_options(&ConnectRequest {
            uri: source_root,
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: HashMap::new(),
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: Some(make_session()),
        })
        .await
        .unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![10, 20, 30]))])
                .unwrap();
        source_db
            .create_table(CreateTableRequest {
                name: "source".to_string(),
                namespace_path: vec![],
                data: Box::new(batch),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();
        let source_uri = source_db.table_uri("source").unwrap();

        // Clear setup reads and give dest_db a fresh session so clone_table must
        // instantiate the spy-source store rather than reusing source_db's cache.
        observed_options.lock().unwrap().clear();

        let dest_uri = "memory://dest-db".to_string();
        let dest_options = HashMap::from([(
            "aws_secret_access_key".to_string(),
            "dest-secret-must-not-leak".to_string(),
        )]);
        let dest_db = ListingDatabase::connect_with_options(&ConnectRequest {
            uri: dest_uri,
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: dest_options,
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: Some(make_session()),
        })
        .await
        .unwrap();
        assert_eq!(
            dest_db
                .storage_options
                .get("aws_secret_access_key")
                .map(String::as_str),
            Some("dest-secret-must-not-leak"),
            "destination database must retain test storage options so leak assertions are effective"
        );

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

        let cloned = dest_db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "cloned".to_string(),
                target_namespace_path: vec![],
                source_uri: source_uri.clone(),
                source_version: None,
                source_tag: None,
                is_shallow: true,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert_eq!(read_ids(cloned).await, vec![10, 20, 30]);

        // exist_ok reopen of the cross-store clone must also succeed without
        // forwarding destination storage options to the external source.
        let cloned_again = dest_db
            .clone_table(CloneTableRequest {
                exist_ok: true,
                target_table_name: "cloned".to_string(),
                target_namespace_path: vec![],
                source_uri: source_uri.clone(),
                source_version: None,
                source_tag: None,
                is_shallow: true,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert_eq!(read_ids(cloned_again).await, vec![10, 20, 30]);

        let recorded = observed_options.lock().unwrap().clone();
        assert!(
            !recorded.is_empty(),
            "expected spy-source provider to be invoked during clone"
        );
        for opts in recorded.iter() {
            assert!(
                !opts.contains_key("aws_secret_access_key"),
                "destination storage options must not leak to external clone source: {opts:?}"
            );
        }

        // ListingDatabase::open_table only authorizes the database root, so an
        // external clone source must fail closed without explicit base grants.
        let reopen_err = dest_db
            .open_table(OpenTableRequest {
                name: "cloned".to_string(),
                namespace_path: vec![],
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: None,
                managed_versioning: None,
            })
            .await
            .unwrap_err();
        assert!(
            matches!(reopen_err, Error::InvalidInput { ref message } if message.contains("base_store_params")),
            "open_table must not implicitly grant external bases: {reopen_err:?}"
        );

        let granted_reopen = dest_db
            .open_table_with_base_store_params(
                OpenTableRequest {
                    name: "cloned".to_string(),
                    namespace_path: vec![],
                    index_cache_size: None,
                    lance_read_params: None,
                    location: None,
                    namespace_client: None,
                    managed_versioning: None,
                },
                HashMap::from([(source_uri, ObjectStoreParams::default())]),
            )
            .await
            .unwrap();
        assert_eq!(read_ids(granted_reopen).await, vec![10, 20, 30]);
    }

    #[tokio::test]
    async fn test_listing_same_db_clone_reopen_overwrite_and_outside_location_isolation() {
        let (_dir, db) = setup_database().await;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch1 =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1, 2]))])
                .unwrap();
        db.create_table(CreateTableRequest {
            name: "source".to_string(),
            namespace_path: vec![],
            data: Box::new(batch1),
            mode: CreateTableMode::Create,
            write_options: Default::default(),
            location: None,
            namespace_client: None,
            edition: None,
            features: Vec::new(),
        })
        .await
        .unwrap();
        let source_uri = db.table_uri("source").unwrap();

        db.clone_table(CloneTableRequest {
            exist_ok: false,
            target_table_name: "cloned".to_string(),
            target_namespace_path: vec![],
            source_uri: source_uri.clone(),
            source_version: None,
            source_tag: None,
            is_shallow: true,
            namespace_client: None,
        })
        .await
        .unwrap();

        // Same-DB shallow clone reopens cleanly via ListingDatabase::open_table.
        let reopened = db
            .open_table(OpenTableRequest {
                name: "cloned".to_string(),
                namespace_path: vec![],
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: None,
                managed_versioning: None,
            })
            .await
            .unwrap();
        assert_eq!(reopened.count_rows(None).await.unwrap(), 2);

        // Chained same-DB shallow clone (source -> cloned -> chained_clone) must
        // authorize self.uri when loading `cloned` as the clone source.
        let cloned_uri = db.table_uri("cloned").unwrap();
        let chained = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "chained_clone".to_string(),
                target_namespace_path: vec![],
                source_uri: cloned_uri,
                source_version: None,
                source_tag: None,
                is_shallow: true,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert_eq!(chained.count_rows(None).await.unwrap(), 2);
        let chained_reopened = db
            .open_table(OpenTableRequest {
                name: "chained_clone".to_string(),
                namespace_path: vec![],
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: None,
                managed_versioning: None,
            })
            .await
            .unwrap();
        assert_eq!(chained_reopened.count_rows(None).await.unwrap(), 2);

        // Duplicate Create must report TableAlreadyExists (not missing
        // base_store_params), and ExistOk must open the existing same-DB clone
        // while still enforcing schema equality.
        let dup_batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![99]))])
                .unwrap();
        let dup_err = db
            .create_table(CreateTableRequest {
                name: "cloned".to_string(),
                namespace_path: vec![],
                data: Box::new(dup_batch.clone()),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap_err();
        assert!(
            matches!(dup_err, Error::TableAlreadyExists { .. }),
            "expected TableAlreadyExists on existing same-DB clone, got {dup_err:?}"
        );

        let exist_ok_table = db
            .create_table(CreateTableRequest {
                name: "cloned".to_string(),
                namespace_path: vec![],
                data: Box::new(dup_batch),
                mode: CreateTableMode::exist_ok(|req| req),
                write_options: Default::default(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();
        assert_eq!(exist_ok_table.count_rows(None).await.unwrap(), 2);

        let wrong_schema = Arc::new(Schema::new(vec![Field::new(
            "label",
            DataType::Utf8,
            false,
        )]));
        let wrong_batch = RecordBatch::try_new(
            wrong_schema,
            vec![Arc::new(StringArray::from(vec!["mismatch"]))],
        )
        .unwrap();
        let exist_ok_mismatch = db
            .create_table(CreateTableRequest {
                name: "cloned".to_string(),
                namespace_path: vec![],
                data: Box::new(wrong_batch),
                mode: CreateTableMode::exist_ok(|req| req),
                write_options: Default::default(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap_err();
        assert!(
            matches!(exist_ok_mismatch, Error::Schema { .. }),
            "ExistOk must still reject mismatched schema on existing same-DB clone: {exist_ok_mismatch:?}"
        );

        // Overwrite on the same-DB shallow clone must authorize self.uri and
        // remain reopenable afterwards.
        let batch2 =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![10, 20, 30]))])
                .unwrap();
        db.create_table(CreateTableRequest {
            name: "cloned".to_string(),
            namespace_path: vec![],
            data: Box::new(batch2),
            mode: CreateTableMode::Overwrite,
            write_options: Default::default(),
            location: None,
            namespace_client: None,
            edition: None,
            features: Vec::new(),
        })
        .await
        .unwrap();
        let reopened_after_overwrite = db
            .open_table(OpenTableRequest {
                name: "cloned".to_string(),
                namespace_path: vec![],
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: None,
                managed_versioning: None,
            })
            .await
            .unwrap();
        assert_eq!(reopened_after_overwrite.count_rows(None).await.unwrap(), 3);
    }

    #[tokio::test]
    async fn clone_table_historical_version_and_tag_ignores_later_external_base() {
        let source_dir = tempdir().unwrap();
        let dest_dir = tempdir().unwrap();
        let source_db = ListingDatabase::connect_with_options(&ConnectRequest {
            uri: source_dir.path().to_str().unwrap().to_string(),
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: HashMap::new(),
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: None,
        })
        .await
        .unwrap();
        let dest_db = ListingDatabase::connect_with_options(&ConnectRequest {
            uri: dest_dir.path().to_str().unwrap().to_string(),
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: HashMap::new(),
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: None,
        })
        .await
        .unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch_v1 =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1, 2]))])
                .unwrap();
        let source_table = source_db
            .create_table(CreateTableRequest {
                name: "source".to_string(),
                namespace_path: vec![],
                data: Box::new(batch_v1),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();
        let v1 = source_table.version().await.unwrap();
        source_table
            .tags()
            .await
            .unwrap()
            .create("v1", v1)
            .await
            .unwrap();

        // Register an unrelated cross-authority external base in v2 so loading
        // latest without granting it fails closed.
        let extra_base_uri = "s3://later-external-bucket/base".to_string();
        source_table
            .add_bases(vec![lance_table::format::BasePath {
                id: 0,
                name: Some("later_external".to_string()),
                path: extra_base_uri,
                is_dataset_root: false,
            }])
            .await
            .unwrap();

        let source_uri = source_db.table_uri("source").unwrap();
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

        let by_version = dest_db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "by_version".to_string(),
                target_namespace_path: vec![],
                source_uri: source_uri.clone(),
                source_version: Some(v1),
                source_tag: None,
                is_shallow: true,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert_eq!(read_ids(by_version).await, vec![1, 2]);

        let by_tag = dest_db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "by_tag".to_string(),
                target_namespace_path: vec![],
                source_uri: source_uri.clone(),
                source_version: None,
                source_tag: Some("v1".to_string()),
                is_shallow: true,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert_eq!(read_ids(by_tag).await, vec![1, 2]);

        // Local file:// source and destination share storage authority, so the
        // historical shallow clone reopens directly without base_store_params.
        let reopened = dest_db
            .open_table(OpenTableRequest {
                name: "by_tag".to_string(),
                namespace_path: vec![],
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: None,
                managed_versioning: None,
            })
            .await
            .unwrap();
        assert_eq!(read_ids(reopened).await, vec![1, 2]);
    }

    #[tokio::test]
    async fn test_clone_table_deep_historical_version_and_tag_ignores_later_external_base() {
        let source_dir = tempdir().unwrap();
        let dest_dir = tempdir().unwrap();
        let source_db = ListingDatabase::connect_with_options(&ConnectRequest {
            uri: source_dir.path().to_str().unwrap().to_string(),
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: HashMap::new(),
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: None,
        })
        .await
        .unwrap();
        let dest_db = ListingDatabase::connect_with_options(&ConnectRequest {
            uri: dest_dir.path().to_str().unwrap().to_string(),
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: HashMap::new(),
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: None,
        })
        .await
        .unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch_v1 =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1, 2]))]).unwrap();
        let source_table = source_db
            .create_table(CreateTableRequest {
                name: "source".to_string(),
                namespace_path: vec![],
                data: Box::new(batch_v1),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();
        let v1 = source_table.version().await.unwrap();
        source_table
            .tags()
            .await
            .unwrap()
            .create("v1", v1)
            .await
            .unwrap();
        source_table
            .add_bases(vec![lance_table::format::BasePath {
                id: 0,
                name: Some("later_external".to_string()),
                path: "s3://later-external-bucket/base".to_string(),
                is_dataset_root: false,
            }])
            .await
            .unwrap();

        let source_uri = source_db.table_uri("source").unwrap();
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

        let by_version = dest_db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "deep_by_version".to_string(),
                target_namespace_path: vec![],
                source_uri: source_uri.clone(),
                source_version: Some(v1),
                source_tag: None,
                is_shallow: false,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert!(by_version.list_bases().await.unwrap().is_empty());
        assert_eq!(read_ids(by_version).await, vec![1, 2]);

        let by_tag = dest_db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "deep_by_tag".to_string(),
                target_namespace_path: vec![],
                source_uri,
                source_version: None,
                source_tag: Some("v1".to_string()),
                is_shallow: false,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert!(by_tag.list_bases().await.unwrap().is_empty());
        assert_eq!(read_ids(by_tag).await, vec![1, 2]);

        drop(source_table);
        source_db.drop_table("source", &[]).await.unwrap();

        for name in ["deep_by_version", "deep_by_tag"] {
            let reopened = dest_db
                .open_table(OpenTableRequest {
                    name: name.to_string(),
                    namespace_path: vec![],
                    index_cache_size: None,
                    lance_read_params: None,
                    location: None,
                    namespace_client: None,
                    managed_versioning: None,
                })
                .await
                .unwrap();
            assert_eq!(read_ids(reopened).await, vec![1, 2]);
        }
    }

    #[tokio::test]
    async fn test_clone_table_deep_cross_store_isolates_destination_storage_options() {
        #[derive(Debug)]
        struct SpySourceStoreProvider {
            inner: Arc<dyn lance_io::object_store::ObjectStoreProvider>,
            observed_options: Arc<std::sync::Mutex<Vec<HashMap<String, String>>>>,
        }

        #[async_trait::async_trait]
        impl lance_io::object_store::ObjectStoreProvider for SpySourceStoreProvider {
            async fn new_store(
                &self,
                base_path: url::Url,
                params: &ObjectStoreParams,
            ) -> lance::Result<lance_io::object_store::ObjectStore> {
                self.observed_options
                    .lock()
                    .unwrap()
                    .push(params.storage_options().cloned().unwrap_or_default());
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

        let observed_options = Arc::new(std::sync::Mutex::new(Vec::new()));
        let make_session = || {
            let registry = lance_io::object_store::ObjectStoreRegistry::default();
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

        let source_root = format!("spy-source://deep-clone-src-{}", uuid::Uuid::new_v4());
        let source_db = ListingDatabase::connect_with_options(&ConnectRequest {
            uri: source_root,
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: HashMap::new(),
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: Some(make_session()),
        })
        .await
        .unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![10, 20, 30]))])
                .unwrap();
        source_db
            .create_table(CreateTableRequest {
                name: "source".to_string(),
                namespace_path: vec![],
                data: Box::new(batch),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();
        let source_uri = source_db.table_uri("source").unwrap();

        observed_options.lock().unwrap().clear();

        let dest_db = ListingDatabase::connect_with_options(&ConnectRequest {
            uri: format!("memory://deep-dest-db-{}", uuid::Uuid::new_v4()),
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: HashMap::from([(
                "aws_secret_access_key".to_string(),
                "dest-secret-must-not-leak".to_string(),
            )]),
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: Some(make_session()),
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

        let cloned = dest_db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "cloned".to_string(),
                target_namespace_path: vec![],
                source_uri: source_uri.clone(),
                source_version: None,
                source_tag: None,
                is_shallow: false,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert!(cloned.list_bases().await.unwrap().is_empty());
        assert_eq!(read_ids(cloned).await, vec![10, 20, 30]);

        let recorded = observed_options.lock().unwrap().clone();
        assert!(
            !recorded.is_empty(),
            "expected spy-source provider to be invoked during deep clone"
        );
        for opts in &recorded {
            assert!(
                !opts.contains_key("aws_secret_access_key"),
                "destination storage options must not leak to external clone source: {opts:?}"
            );
        }

        // Deep clone reopens directly without base_store_params.
        let reopened = dest_db
            .open_table(OpenTableRequest {
                name: "cloned".to_string(),
                namespace_path: vec![],
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: None,
                managed_versioning: None,
            })
            .await
            .unwrap();
        assert_eq!(read_ids(reopened).await, vec![10, 20, 30]);

        // exist_ok: true preserves the existing target without touching spy-source.
        observed_options.lock().unwrap().clear();
        let kept = dest_db
            .clone_table(CloneTableRequest {
                exist_ok: true,
                target_table_name: "cloned".to_string(),
                target_namespace_path: vec![],
                source_uri,
                source_version: None,
                source_tag: None,
                is_shallow: false,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert_eq!(read_ids(kept).await, vec![10, 20, 30]);
        assert!(
            observed_options.lock().unwrap().is_empty(),
            "exist_ok: true should not access spy-source when target exists"
        );
    }

    #[tokio::test]
    async fn create_table_exist_ok_reuses_initial_base_authority() {
        let db_dir = tempdir().unwrap();
        let base_dir = tempdir().unwrap();
        let base_uri = url::Url::from_directory_path(base_dir.path())
            .unwrap()
            .to_string();

        let db = ListingDatabase::connect_with_options(&ConnectRequest {
            uri: db_dir.path().to_str().unwrap().to_string(),
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: HashMap::new(),
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: None,
        })
        .await
        .unwrap();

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
            .create_table(CreateTableRequest {
                name: "items".to_string(),
                namespace_path: vec![],
                data: Box::new(batch1),
                mode: CreateTableMode::Create,
                write_options: make_write_options(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();
        let created_version = created.version().await.unwrap();

        let retried = db
            .create_table(CreateTableRequest {
                name: "items".to_string(),
                namespace_path: vec![],
                data: Box::new(batch2),
                mode: CreateTableMode::exist_ok(|req| req),
                write_options: make_write_options(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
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
            .create_table(CreateTableRequest {
                name: "items".to_string(),
                namespace_path: vec![],
                data: Box::new(mismatched_batch),
                mode: CreateTableMode::exist_ok(|req| req),
                write_options: make_write_options(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Schema { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn open_table_at_snapshot_branch_ignores_later_main_external_base() {
        let (_dir, db) = setup_database().await;
        let extra_base_uri = "s3://later-external-bucket/base".to_string();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1, 2]))]).unwrap();
        let created = db
            .create_table(CreateTableRequest {
                name: "branched".to_string(),
                namespace_path: vec![],
                data: Box::new(batch),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
                edition: None,
                features: Vec::new(),
            })
            .await
            .unwrap();
        let v1 = created.version().await.unwrap();
        created
            .create_branch("feature", lance::dataset::refs::Ref::from((None, Some(v1))))
            .await
            .unwrap();

        // Mutate `main` to register an external base that default opens do not grant.
        let main_native = created
            .as_any()
            .downcast_ref::<NativeTable>()
            .expect("listing table should be native");
        main_native
            .add_bases(vec![lance_table::format::BasePath {
                id: 0,
                name: Some("later_external".to_string()),
                path: extra_base_uri,
                is_dataset_root: false,
            }])
            .await
            .unwrap();

        // Opening latest `main` without grants must fail closed.
        let main_err = db
            .open_table(OpenTableRequest {
                name: "branched".to_string(),
                namespace_path: vec![],
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: None,
                managed_versioning: None,
            })
            .await
            .unwrap_err();
        assert!(matches!(
            main_err,
            Error::InvalidInput { ref message } if message.contains("base_store_params")
        ));

        // Opening the `feature` branch at snapshot must load the branch directly
        // without touching latest `main`.
        let branch_table = db
            .open_table_at_snapshot(
                OpenTableRequest {
                    name: "branched".to_string(),
                    namespace_path: vec![],
                    index_cache_size: None,
                    lance_read_params: None,
                    location: None,
                    namespace_client: None,
                    managed_versioning: None,
                },
                HashMap::new(),
                Some("feature".to_string()),
                Some(v1),
            )
            .await
            .unwrap();
        assert_eq!(branch_table.count_rows(None).await.unwrap(), 2);
        assert_eq!(branch_table.version().await.unwrap(), v1);
    }

    #[tokio::test]
    async fn test_open_path_preserves_storage_options() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let path_str = tmp_dir.path().to_str().unwrap();

        let db = crate::connect(path_str)
            .storage_options([("custom_key", "custom_val")])
            .execute()
            .await
            .unwrap();

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int32,
            false,
        )]));
        let table = db
            .create_empty_table("path_opts_table", schema)
            .execute()
            .await
            .unwrap();
        assert_eq!(
            table
                .initial_storage_options()
                .await
                .as_ref()
                .and_then(|opts| opts.get("custom_key"))
                .map(String::as_str),
            Some("custom_val")
        );

        let reopened = db.open_table("path_opts_table").execute().await.unwrap();
        assert_eq!(
            reopened
                .initial_storage_options()
                .await
                .as_ref()
                .and_then(|opts| opts.get("custom_key"))
                .map(String::as_str),
            Some("custom_val")
        );
    }

    #[tokio::test]
    async fn create_table_exist_ok_authorizes_cross_authority_initial_bases() {
        let dir = tempdir().unwrap();
        let db = crate::connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let make_batch = || {
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1]))]).unwrap()
        };
        let cross_base = "s3://other-authority/media".to_string();
        let make_bases = || {
            vec![lance_table::format::BasePath::new(
                0,
                cross_base.clone(),
                None,
                false,
            )]
        };

        let created = db
            .create_table("items", make_batch())
            .initial_bases(make_bases())
            .mode(CreateTableMode::exist_ok(|req| req))
            .execute()
            .await
            .unwrap();
        assert_eq!(created.count_rows(None).await.unwrap(), 1);

        let callback_ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let callback_flag = callback_ran.clone();
        let retried = db
            .create_table("items", make_batch())
            .initial_bases(make_bases())
            .mode(CreateTableMode::exist_ok(move |req| {
                callback_flag.store(true, std::sync::atomic::Ordering::SeqCst);
                req
            }))
            .execute()
            .await
            .unwrap();
        assert!(callback_ran.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(retried.count_rows(None).await.unwrap(), 1);

        // An unrelated cross-authority base not requested by the retry stays rejected.
        let err = db
            .create_table("items", make_batch())
            .initial_bases(vec![lance_table::format::BasePath::new(
                0,
                "s3://unrelated-authority/media".to_string(),
                None,
                false,
            )])
            .mode(CreateTableMode::exist_ok(|req| req))
            .execute()
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("base_store_params"),
            "expected cross-authority rejection for unrelated base, got: {err}"
        );
    }

    #[rstest::rstest]
    #[case::listing(false)]
    #[case::namespace(true)]
    #[tokio::test]
    async fn create_table_exist_ok_callback_authorizes_later_added_cross_authority_base(
        #[case] use_namespace: bool,
    ) {
        let dir = tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        let db = if use_namespace {
            let mut props = HashMap::new();
            props.insert("root".to_string(), root.to_string());
            crate::connect_namespace("dir", props)
                .execute()
                .await
                .unwrap()
        } else {
            crate::connect(root).execute().await.unwrap()
        };
        let make_batch = || {
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1]))]).unwrap()
        };
        let initial_base = url::Url::from_directory_path(dir.path().join("media"))
            .unwrap()
            .to_string();
        let make_bases = || {
            vec![lance_table::format::BasePath::new(
                0,
                initial_base.clone(),
                None,
                false,
            )]
        };

        let created = db
            .create_table("items", make_batch())
            .initial_bases(make_bases())
            .execute()
            .await
            .unwrap();
        assert_eq!(created.count_rows(None).await.unwrap(), 1);
        created
            .add_bases(vec![lance_table::format::BasePath::new(
                0,
                "s3://later-added-authority/media".to_string(),
                None,
                false,
            )])
            .await
            .unwrap();
        let expected_version = created.version().await.unwrap();

        // Default retry without authorizing the later-added cross-authority base stays rejected.
        let default_err = db
            .create_table("items", make_batch())
            .initial_bases(make_bases())
            .mode(CreateTableMode::exist_ok(|req| req))
            .execute()
            .await
            .unwrap_err();
        assert!(
            default_err.to_string().contains("base_store_params"),
            "expected cross-authority rejection without callback grant, got: {default_err}"
        );

        // Custom ExistOk callback is invoked and can configure ReadParams to open the table
        // without changing its version or row count.
        let callback_ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let callback_flag = callback_ran.clone();
        let reopened = db
            .create_table("items", make_batch())
            .initial_bases(make_bases())
            .mode(CreateTableMode::exist_ok(move |mut req| {
                callback_flag.store(true, std::sync::atomic::Ordering::SeqCst);
                let mut params = req.lance_read_params.unwrap_or_default();
                params.allow_external_blob_outside_bases = true;
                req.lance_read_params = Some(params);
                req
            }))
            .execute()
            .await
            .unwrap();
        assert!(callback_ran.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(reopened.version().await.unwrap(), expected_version);
        assert_eq!(reopened.count_rows(None).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn test_listing_database_child_namespace_inherits_new_table_config() {
        for use_url_uri in [false, true] {
            let tmp_dir = tempdir().unwrap();
            let uri = if use_url_uri {
                "memory://child_namespace_inherits_new_table_config".to_string()
            } else {
                tmp_dir.path().to_str().unwrap().to_string()
            };

            let db = crate::connect(&uri)
                .storage_option(OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS, "true")
                .storage_option(OPT_NEW_TABLE_V2_MANIFEST_PATHS, "false")
                .storage_option(OPT_NEW_TABLE_STORAGE_VERSION, "2.0")
                .execute()
                .await
                .unwrap();

            let namespace_path = vec!["child".to_string()];
            db.create_namespace(CreateNamespaceRequest {
                id: Some(namespace_path.clone()),
                ..Default::default()
            })
            .await
            .unwrap();

            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
            let batch =
                RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1, 2]))]).unwrap();

            let table = db
                .create_table("items", batch)
                .namespace(namespace_path)
                .execute()
                .await
                .unwrap();
            let native = table.as_native().unwrap();
            let dataset = native.dataset.get().await.unwrap();
            assert!(
                dataset.manifest.uses_stable_row_ids(),
                "child namespace table must inherit enable_stable_row_ids (use_url_uri={use_url_uri})"
            );
            assert!(
                !native.uses_v2_manifest_paths().await.unwrap(),
                "child namespace table must inherit enable_v2_manifest_paths (use_url_uri={use_url_uri})"
            );
            assert_eq!(
                dataset.manifest.data_storage_format.version.to_string(),
                "2.0",
                "child namespace table must inherit data_storage_version (use_url_uri={use_url_uri})"
            );
        }
    }

    #[tokio::test]
    async fn test_open_table_index_cache_size_with_storage_options() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let db = crate::connect(uri)
            .storage_option("custom_test_option", "1")
            .execute()
            .await
            .unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1]))]).unwrap();
        db.create_table("items", batch).execute().await.unwrap();

        // Connection-level storage options populate `request.lance_read_params`
        // before resolving `ReadParams`; `index_cache_size` must still apply.
        let disabled = db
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

        // Table-level storage options also initialize `lance_read_params`.
        let mut expected_params = ReadParams::default();
        #[allow(deprecated)]
        expected_params.index_cache_size(2);
        let sized = db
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

        // Explicit `lance_read_params` index cache override still takes precedence.
        let mut explicit_params = ReadParams::default();
        explicit_params.index_cache_size_bytes(4096);
        let explicit = db
            .open_table("items")
            .lance_read_params(explicit_params)
            .index_cache_size(0)
            .execute()
            .await
            .unwrap();
        let explicit_diag = explicit
            .as_native()
            .unwrap()
            .dataset
            .get()
            .await
            .unwrap()
            .session()
            .cache_diagnostics();
        assert_eq!(explicit_diag.index.backend.capacity_bytes, Some(4096));
    }

    #[tokio::test]
    async fn test_create_table_preserves_request_storage_options_provider() {
        #[derive(Debug)]
        struct TestProvider;

        #[async_trait::async_trait]
        impl StorageOptionsProvider for TestProvider {
            async fn fetch_storage_options(
                &self,
            ) -> lance_core::Result<Option<HashMap<String, String>>> {
                Ok(Some(HashMap::from([(
                    "provider_key".into(),
                    "provider_val".into(),
                )])))
            }

            fn provider_id(&self) -> String {
                "test-create-table-provider".into()
            }
        }

        let dir = tempdir().unwrap();
        let db = crate::connect(dir.path().to_str().unwrap())
            .storage_option("conn_key", "conn_val")
            .storage_option("expires_at_millis", "1")
            .execute()
            .await
            .unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1]))]).unwrap();
        let table = db
            .create_table("items", batch)
            .storage_options_provider(Arc::new(TestProvider))
            .execute()
            .await
            .unwrap();

        let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
        let accessor = dataset
            .storage_options_accessor()
            .expect("table should have storage options accessor");
        assert_eq!(
            accessor.provider().map(|p| p.provider_id()),
            Some("test-create-table-provider".to_string()),
            "request-level storage_options_provider must not be discarded when connection has static storage_options"
        );
        assert_eq!(
            accessor
                .initial_storage_options()
                .and_then(|opts| opts.get("conn_key").cloned()),
            Some("conn_val".to_string()),
            "connection-level storage_options must still be inherited"
        );

        let opts = table
            .latest_storage_options()
            .await
            .unwrap()
            .expect("table should refresh storage options from provider");
        assert_eq!(
            opts.get("provider_key").map(String::as_str),
            Some("provider_val"),
        );
    }
}
