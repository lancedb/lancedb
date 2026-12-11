// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Provides the `ListingDatabase`, a simple database where tables are folders in a directory

use std::collections::HashSet;
use std::fs::create_dir_all;
use std::path::Path;
use std::{collections::HashMap, sync::Arc};

use lance::dataset::refs::Ref;
use lance::dataset::{ReadParams, WriteMode, builder::DatasetBuilder};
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
use crate::utils::validate_table_name;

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
        };
        // We just assume that any options that are not new table config options are storage options
        let storage_options = map
            .iter()
            .filter(|(key, _)| {
                key.as_str() != OPT_NEW_TABLE_STORAGE_VERSION
                    && key.as_str() != OPT_NEW_TABLE_V2_MANIFEST_PATHS
                    && key.as_str() != OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS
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

#[derive(Default)]
struct ExistOkBaseAuthorization {
    base_store_params: HashMap<String, ObjectStoreParams>,
    base_scoped_options: HashMap<String, String>,
}

/// The table a listed child of the database names, or `None` if the child is not a table.
///
/// A table is the directory `<name>.lance`; a loose file or any other directory under the
/// database prefix belongs to something else. `dir_suffix` is `.lance`, built once by the
/// caller rather than per child.
/// The table a listed child directory holds, or `None` if it is not a table at all.
///
/// Only directories are considered, so a loose object named like a table is not one.
fn table_name(location: &object_store::path::Path, dir_suffix: &str) -> Option<String> {
    location
        .filename()?
        .strip_suffix(dir_suffix)
        .map(String::from)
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
    ) -> Result<Arc<LanceNamespaceDatabase>> {
        let ns_properties = Self::build_namespace_client_properties(
            uri,
            &storage_options,
            namespace_client_properties,
        );
        Ok(Arc::new(
            LanceNamespaceDatabase::connect(
                "dir",
                ns_properties,
                storage_options,
                read_consistency_interval,
                Some(session),
                HashSet::new(),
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

    async fn prepare_namespace_root(
        uri: &str,
        storage_options: &HashMap<String, String>,
        session: Arc<lance::session::Session>,
    ) -> Result<String> {
        match url::Url::parse(uri) {
            Ok(url) if url.scheme().len() == 1 && cfg!(windows) => {
                let (object_store, _) = ObjectStore::from_uri_and_params(
                    session.store_registry(),
                    uri,
                    &ObjectStoreParams::default(),
                )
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

                let os_params = ObjectStoreParams {
                    storage_options_accessor: if storage_options.is_empty() {
                        None
                    } else {
                        Some(Arc::new(StorageOptionsAccessor::with_static_options(
                            storage_options.clone(),
                        )))
                    },
                    ..Default::default()
                };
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
                let (object_store, _) = ObjectStore::from_uri_and_params(
                    session.store_registry(),
                    uri,
                    &ObjectStoreParams::default(),
                )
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
                let os_params = ObjectStoreParams {
                    storage_options_accessor: if options.storage_options.is_empty() {
                        None
                    } else {
                        Some(Arc::new(StorageOptionsAccessor::with_static_options(
                            options.storage_options.clone(),
                        )))
                    },
                    ..Default::default()
                };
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
                        let mirrored_store = Arc::new(LocalFileSystem::new_with_prefix(path)?);
                        let wrapper = MirroringObjectStoreWrapper::new(mirrored_store);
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
        namespace_client_properties: HashMap<String, String>,
        session: Option<Arc<lance::session::Session>>,
    ) -> Result<Self> {
        let session = session.unwrap_or_else(|| Arc::new(lance::session::Session::default()));
        let (object_store, base_path) = ObjectStore::from_uri_and_params(
            session.store_registry(),
            path,
            &ObjectStoreParams::default(),
        )
        .await?;
        if object_store.is_local() {
            Self::try_create_dir(path).context(CreateDirSnafu { path })?;
        }

        let namespace_database = Self::connect_namespace_database(
            path,
            HashMap::new(),
            namespace_client_properties,
            read_consistency_interval,
            session.clone(),
        )
        .await?;

        Ok(Self {
            uri: path.to_string(),
            query_string: None,
            base_path,
            object_store,
            store_wrapper: None,
            read_consistency_interval,
            storage_options: HashMap::new(),
            storage_options_provider: None,
            new_table_config,
            session,
            namespace_database,
        })
    }

    /// Try to create a local directory to store the lancedb dataset
    fn try_create_dir(path: &str) -> core::result::Result<(), std::io::Error> {
        // Strip file:// or file:/ scheme if present to get the actual filesystem path
        // Note: file:///path becomes file:/path after url.to_string(), so we need to handle both
        let fs_path = if let Some(stripped) = path.strip_prefix("file://") {
            // file:///path or file://host/path format
            stripped
        } else if let Some(stripped) = path.strip_prefix("file:") {
            // file:/path format (from url.to_string() on file:///path)
            // The path after "file:" should already start with "/" for absolute paths
            stripped
        } else {
            path
        };

        let path = Path::new(fs_path);
        if !path.try_exists()? {
            create_dir_all(path)?;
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

    /// Drop each of `names`. With `ignore_missing`, a name with no table counts as
    /// dropped, which is what a bulk drop needs when another caller removed a table
    /// after it was listed, and what a single drop asks for with
    /// [`Database::drop_table_if_exists`].
    async fn drop_tables(&self, names: Vec<String>, ignore_missing: bool) -> Result<()> {
        let object_store_params = ObjectStoreParams {
            storage_options_accessor: if self.storage_options.is_empty() {
                None
            } else {
                Some(Arc::new(StorageOptionsAccessor::with_static_options(
                    self.storage_options.clone(),
                )))
            },
            ..Default::default()
        };
        let mut uri = self.uri.clone();
        if let Some(query_string) = &self.query_string {
            uri.push_str(&format!("?{}", query_string));
        }
        let commit_handler = commit_handler_from_url(&uri, &Some(object_store_params)).await?;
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
                // Deleting a prefix that holds nothing succeeds on an object store, so
                // without this a missing table would only be reported on local disk,
                // where `remove_dir_all` already fails with `NotFound`. It runs before
                // anything is deleted, so a listing that fails leaves the table as it was.
                // A caller that ignores missing tables has no use for the answer, so skips
                // the listing.
                if !ignore_missing
                    && !self.object_store.has_direct_local_paths()
                    && futures::TryStreamExt::try_next(
                        &mut self.object_store.list(Some(full_path.clone())),
                    )
                    .await?
                    .is_none()
                {
                    // An external manifest store such as DynamoDB can still hold the
                    // table's versions after its objects were removed, and those would
                    // shadow a table recreated at the same path.
                    commit_handler.delete(&full_path).await?;
                    return Err(Error::TableNotFound {
                        name: name.clone(),
                        source: format!("no objects found under {full_path}").into(),
                    });
                }

                commit_handler.delete(&full_path).await?;

                self.object_store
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

            match dropped {
                Ok(()) => {}
                Err(Error::TableNotFound { .. }) if ignore_missing => {}
                Err(err) => {
                    first_error.get_or_insert(err);
                }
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
    ) -> lance::dataset::WriteParams {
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
            let accessor = if let Some(ref provider) = self.storage_options_provider {
                StorageOptionsAccessor::with_initial_and_provider(storage_options, provider.clone())
            } else {
                StorageOptionsAccessor::with_static_options(storage_options)
            };
            store_params.storage_options_accessor = Some(Arc::new(accessor));
        }

        write_params.data_storage_version = overrides
            .data_storage_version
            .or(write_params.data_storage_version)
            .or(self.new_table_config.data_storage_version);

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

        ensure_blob_storage_version(&data_schema, &mut write_params);

        if matches!(&request.mode, CreateTableMode::Overwrite) {
            write_params.mode = WriteMode::Overwrite;
        }
        let derived_location = request.location.is_none();
        let table_under_db_root = derived_location
            || request.location.as_deref().is_some_and(|location| {
                lance_io::object_store::storage_prefix_match(
                    &self.uri,
                    location,
                    write_params
                        .store_params
                        .as_ref()
                        .and_then(|o| o.storage_options()),
                )
                .ok()
                .flatten()
                .is_some()
            });
        if table_under_db_root {
            write_params
                .base_store_params
                .get_or_insert_with(HashMap::new)
                .entry(self.uri.clone())
                .or_insert_with(|| write_params.store_params.clone().unwrap_or_default());
        }

        write_params.session = Some(self.session.clone());

        write_params
    }

    /// Handle the case where table already exists based on the create mode
    async fn handle_table_exists(
        &self,
        table_name: &str,
        namespace_path: Vec<String>,
        location: Option<String>,
        mode: CreateTableMode,
        data_schema: &arrow_schema::Schema,
        base_auth: ExistOkBaseAuthorization,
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
                let mut req = (callback)(req);
                // Forward caller static base_<id>.* options without overwriting
                // any options or provider supplied by the ExistOk callback so
                // NativeTable resolves them strictly against the verified
                // existing manifest's (id, path) pairs.
                if !base_auth.base_scoped_options.is_empty() {
                    let store_options = req
                        .lance_read_params
                        .get_or_insert_with(Default::default)
                        .store_options
                        .get_or_insert_with(ObjectStoreParams::default);
                    let mut merged = store_options.storage_options().cloned().unwrap_or_default();
                    for (k, v) in base_auth.base_scoped_options {
                        merged.entry(k).or_insert(v);
                    }
                    let provider = store_options
                        .get_accessor()
                        .and_then(|a| a.provider().cloned());
                    store_options.storage_options_accessor = Some(Arc::new(match provider {
                        Some(provider) => {
                            StorageOptionsAccessor::with_initial_and_provider(merged, provider)
                        }
                        None => StorageOptionsAccessor::with_static_options(merged),
                    }));
                }
                let table = if base_auth.base_store_params.is_empty() {
                    self.open_table(req).await?
                } else {
                    self.open_table_with_base_store_params(req, base_auth.base_store_params)
                        .await?
                };

                let table_schema = table.schema().await?;
                // Lance doesn't store every Arrow detail (such as the name and nullability of a
                // fixed-size list's child), so also accept a schema that it stores as this one.
                let matches = table_schema.as_ref() == data_schema
                    || lance::datatypes::Schema::try_from(data_schema)
                        .is_ok_and(|schema| arrow_schema::Schema::from(&schema) == *table_schema);

                if !matches {
                    return Err(Error::Schema {
                        message: "Provided schema does not match existing table schema".to_string(),
                    });
                }

                Ok(table)
            }
        }
    }

    async fn open_table_with_base_grants(
        &self,
        mut request: OpenTableRequest,
        explicit_base_store_params: HashMap<String, ObjectStoreParams>,
        fallback_base_store_params: HashMap<String, ObjectStoreParams>,
        branch: Option<&str>,
        version: Option<u64>,
    ) -> Result<Arc<dyn BaseTable>> {
        if !request.namespace_path.is_empty() {
            return if branch.is_some() || version.is_some() {
                self.namespace_database()
                    .open_table_at_snapshot(
                        request,
                        explicit_base_store_params,
                        branch.map(str::to_owned),
                        version,
                    )
                    .await
            } else if explicit_base_store_params.is_empty() {
                self.namespace_database().open_table(request).await
            } else {
                self.namespace_database()
                    .open_table_with_base_store_params(request, explicit_base_store_params)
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
        // If we have a user provided ReadParams use that
        // If we don't then start with the default ReadParams and customize it with
        // the options from the OpenTableBuilder
        let mut read_params = request.lance_read_params.unwrap_or_else(|| {
            let mut default_params = ReadParams::default();
            if let Some(index_cache_size) = request.index_cache_size {
                #[allow(deprecated)]
                default_params.index_cache_size(index_cache_size as usize);
            }
            default_params
        });
        read_params.session(self.session.clone());

        let table_under_db_root = derived_location
            || lance_io::object_store::storage_prefix_match(
                &self.uri,
                &table_uri,
                read_params
                    .store_options
                    .as_ref()
                    .and_then(|o| o.storage_options()),
            )
            .ok()
            .flatten()
            .is_some();
        let mut base_store_params = if table_under_db_root {
            HashMap::from([(
                self.uri.clone(),
                read_params.store_options.clone().unwrap_or_default(),
            )])
        } else {
            HashMap::new()
        };
        base_store_params.extend(explicit_base_store_params);
        for (prefix, params) in fallback_base_store_params {
            base_store_params.entry(prefix).or_insert(params);
        }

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
        if !request.namespace_path.is_empty() {
            return self.namespace_database().table_names(request).await;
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
            .collect::<Vec<String>>();
        f.sort();
        if let Some(start_after) = request.start_after {
            let index = f
                .iter()
                .position(|name| name.as_str() > start_after.as_str())
                .unwrap_or(f.len());
            f.drain(0..index);
        }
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
                    .filter_map(|location| table_name(location, &dir_suffix)),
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
        let caller_had_db_root_grant = write_params
            .base_store_params
            .as_ref()
            .is_some_and(|grants| grants.contains_key(&self.uri));
        let overrides = take_request_creation_overrides(&mut write_params)?;
        let write_params = self.prepare_write_params(&request, write_params, overrides);
        let exist_ok_base_auth = if matches!(request.mode, CreateTableMode::ExistOk(_)) {
            // Separate path authorization from credential resolution:
            // authorize requested initial_bases against effective_grants
            // (including the implicit DB-root grant when the table lives
            // under the DB root) as bare exact-path grants, without
            // guessing manifest IDs from the retry's initial_bases order.
            // Static base_<id>.* options are forwarded to open_table and
            // bound strictly by the verified existing manifest's (id, path).
            let effective_grants = write_params.base_store_params.clone().unwrap_or_default();
            let mut grants = crate::database::authorize_initial_base_paths(
                &effective_grants,
                write_params.initial_bases.as_deref(),
            );
            // If the DB-root entry was synthesized by prepare_write_params
            // rather than supplied explicitly by the caller, let
            // open_table_with_base_grants synthesize it from the reopened
            // ReadParams so ExistOk callback read params take effect.
            if !caller_had_db_root_grant {
                grants.remove(&self.uri);
            }
            let scoped_options = write_params
                .store_params
                .as_ref()
                .and_then(ObjectStoreParams::storage_options)
                .map(crate::connection::BaseScopedOnlyStorageOptionsProvider::filter_base_scoped)
                .unwrap_or_default();
            ExistOkBaseAuthorization {
                base_store_params: grants,
                base_scoped_options: scoped_options,
            }
        } else {
            ExistOkBaseAuthorization::default()
        };

        let data_schema = request.data.arrow_schema();

        // When initial_bases are present in Create/ExistOk mode, check table
        // existence via the commit handler's latest-location lookup rather than
        // opening the dataset: this avoids validating external bases before an
        // ExistOk callback can supply OpenTableRequest read params, while
        // keeping fresh-create write_params unmodified for Lance to assign IDs.
        if !matches!(request.mode, CreateTableMode::Overwrite)
            && write_params.initial_bases.is_some()
        {
            use crate::utils::PatchStoreParam;

            let probe_store_params = match self.store_wrapper.clone() {
                Some(wrapper) => Some(write_params.store_params.clone().unwrap_or_default())
                    .patch_with_store_wrapper(wrapper)?
                    .unwrap_or_default(),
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
                            exist_ok_base_auth,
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
                    exist_ok_base_auth,
                )
                .await
            }
            Err(err) => Err(err),
        }
    }

    async fn clone_table(&self, request: CloneTableRequest) -> Result<Arc<dyn BaseTable>> {
        if !request.target_namespace_path.is_empty() {
            return Err(Error::NotSupported {
                message: "Namespace parameter is not supported for listing database. Only root namespace is supported.".into(),
            });
        }

        // TODO: support deep clone
        if !request.is_shallow {
            return Err(Error::NotSupported {
                message: "Deep clone is not yet implemented".to_string(),
            });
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

        let db_store_params = read_params.store_options.clone().unwrap_or_default();
        let request_source_under_db = lance_io::object_store::storage_prefix_match(
            &self.uri,
            &request.source_uri,
            db_store_params.storage_options(),
        )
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
        let mut target_check = DatasetBuilder::from_uri(&target_uri)
            .with_read_params(read_params.clone())
            .with_base_store_params(&self.uri, db_store_params.clone());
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
                DatasetBuilder::from_uri(&request.source_uri)
                    .with_read_params(read_params.clone())
                    .with_base_store_params(&self.uri, db_store_params.clone())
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

            let version_ref = match (request.source_version, request.source_tag) {
                (Some(v), None) => Ref::Version(None, Some(v)),
                (None, Some(tag)) => Ref::Tag(tag),
                (None, None) => Ref::Version(None, Some(source_dataset.version().version)),
                (Some(_), Some(_)) => unreachable!("validated above"),
            };

            match source_dataset
                .shallow_clone(&target_uri, version_ref, Some(storage_params))
                .await
            {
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
                    let extra_base_store_params: HashMap<String, ObjectStoreParams> =
                        cloned_dataset
                            .base_storage_options()
                            .into_iter()
                            .filter(|(prefix, _)| prefix != &self.uri)
                            .map(|(prefix, options)| {
                                let params = ObjectStoreParams {
                                    storage_options_accessor: (!options.is_empty()).then(|| {
                                        Arc::new(StorageOptionsAccessor::with_static_options(
                                            options,
                                        ))
                                    }),
                                    ..Default::default()
                                };
                                (prefix, params)
                            })
                            .collect();
                    return self
                        .open_table_with_base_grants(
                            OpenTableRequest {
                                name: request.target_table_name,
                                namespace_path: request.target_namespace_path,
                                index_cache_size: None,
                                lance_read_params: None,
                                location: None,
                                namespace_client: request.namespace_client,
                                managed_versioning: None,
                            },
                            HashMap::new(),
                            extra_base_store_params,
                            None,
                            None,
                        )
                        .await;
                }
                Err(lance::Error::DatasetAlreadyExists { .. }) if request.exist_ok => {}
                Err(error) => return Err(error.into()),
            }
        }

        let mut extra_base_store_params = HashMap::new();
        if !request_source_under_db {
            extra_base_store_params.insert(request.source_uri, ObjectStoreParams::default());
        }

        self.open_table_with_base_grants(
            OpenTableRequest {
                name: request.target_table_name,
                namespace_path: request.target_namespace_path,
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: request.namespace_client,
                managed_versioning: None,
            },
            HashMap::new(),
            extra_base_store_params,
            None,
            None,
        )
        .await
    }

    async fn open_table(&self, request: OpenTableRequest) -> Result<Arc<dyn BaseTable>> {
        self.open_table_with_base_grants(request, HashMap::new(), HashMap::new(), None, None)
            .await
    }

    async fn open_table_with_base_store_params(
        &self,
        request: OpenTableRequest,
        base_store_params: HashMap<String, ObjectStoreParams>,
    ) -> Result<Arc<dyn BaseTable>> {
        self.open_table_with_base_grants(request, base_store_params, HashMap::new(), None, None)
            .await
    }

    async fn open_table_at_snapshot(
        &self,
        request: OpenTableRequest,
        base_store_params: HashMap<String, ObjectStoreParams>,
        branch: Option<String>,
        version: Option<u64>,
    ) -> Result<Arc<dyn BaseTable>> {
        self.open_table_with_base_grants(
            request,
            base_store_params,
            HashMap::new(),
            branch.as_deref(),
            version,
        )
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
        self.drop_tables(vec![name.to_string()], false).await
    }

    async fn drop_table_if_exists(&self, name: &str, namespace_path: &[String]) -> Result<()> {
        if !namespace_path.is_empty() {
            return self
                .namespace_database()
                .drop_table_if_exists(name, namespace_path)
                .await;
        }
        self.drop_tables(vec![name.to_string()], true).await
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
        let tables = self.table_names(TableNamesRequest::default()).await?;
        self.drop_tables(tables, true).await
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
            .drop_tables(
                vec!["a".to_string(), "missing".to_string(), "b".to_string()],
                false,
            )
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

    /// A bulk drop treats a table that is already gone as dropped -- another caller may have
    /// removed it after the listing was read -- on local disk and on an object store alike,
    /// while still dropping the rest.
    #[rstest::rstest]
    #[case::local_disk(None)]
    #[case::object_store(Some(format!("memory:///drop-vanished-{}", uuid::Uuid::new_v4())))]
    #[tokio::test]
    async fn test_bulk_drop_skips_a_table_that_is_already_gone(#[case] uri: Option<String>) {
        let tempdir = tempdir().unwrap();
        let uri = uri.unwrap_or_else(|| tempdir.path().to_str().unwrap().to_string());
        let db = setup_database_at(&uri).await;
        create_tables(&db, &["a", "b"]).await;

        db.drop_tables(
            vec!["a".to_string(), "vanished".to_string(), "b".to_string()],
            true,
        )
        .await
        .unwrap();

        #[allow(deprecated)]
        let remaining = db.table_names(TableNamesRequest::default()).await.unwrap();
        assert!(remaining.is_empty(), "{remaining:?}");
        db.drop_all_tables(&[]).await.unwrap();
    }

    /// A missing table is reported the same way on local disk and on an object store, where
    /// deleting a prefix that holds nothing would otherwise succeed.
    #[rstest::rstest]
    #[case::local_disk(None)]
    #[case::object_store(Some(format!("memory:///drop-missing-{}", uuid::Uuid::new_v4())))]
    #[tokio::test]
    async fn test_drop_missing_table_reports_table_not_found(#[case] uri: Option<String>) {
        let tempdir = tempdir().unwrap();
        let uri = uri.unwrap_or_else(|| tempdir.path().to_str().unwrap().to_string());
        let db = setup_database_at(&uri).await;

        let result = db.drop_table("missing", &[]).await;
        assert!(
            matches!(&result, Err(Error::TableNotFound { name, .. }) if name == "missing"),
            "{result:?}"
        );

        create_tables(&db, &["present"]).await;
        db.drop_table("present", &[]).await.unwrap();
        let result = db.drop_table("present", &[]).await;
        assert!(
            matches!(&result, Err(Error::TableNotFound { name, .. }) if name == "present"),
            "a second drop of the same table must report it missing: {result:?}"
        );

        let conn = crate::connect(&uri).execute().await.unwrap();
        conn.drop_table("missing", &[])
            .ignore_missing(true)
            .await
            .unwrap();
        let result = conn.drop_table("missing", &[]).ignore_missing(false).await;
        assert!(
            matches!(result, Err(Error::TableNotFound { .. })),
            "{result:?}"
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
        // Lance v16 scopes each local table store to its table root (distinct from
        // the unscoped connection store), so concurrent opens incur one table-scoped
        // miss and reuse that single live store across all 32 handles.
        assert_eq!(after.misses, before.misses + 1);
        assert_eq!(after.active_stores, before.active_stores + 1);
        assert!(after.hits >= before.hits + 31);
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
        // Lance v16 confines each local table store to its table root; holding live
        // handles reuses the single table-scoped store after the initial table miss.
        assert_eq!(after_open.misses, before_open.misses + 1);
        assert_eq!(after_open.active_stores, before_open.active_stores + 1);
        assert!(after_open.hits >= before_open.hits + 2);
        drop(opened_tables);
    }

    /// Lance v16 confines local table reads to the bound table directory and
    /// rejects symlinks escaping outside the table root (such as local Hugging
    /// Face blob-cache symlink layouts); remote `hf://` handling is unaffected.
    #[cfg(unix)]
    #[tokio::test]
    async fn test_open_table_rejects_escaping_hugging_face_symlinks() {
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
        })
        .await
        .unwrap();

        // Control read: ordinary local dataset opens and reads all rows before
        // replacing its files with symlinks escaping the table directory.
        let control = db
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
        let control_batches = control
            .query(
                &AnyQuery::Query(QueryRequest::default()),
                Default::default(),
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            control_batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            3
        );
        drop(control);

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

        // Hugging Face local snapshots store dataset objects in a sibling blob
        // directory outside the table root and link to them via relative symlinks.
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

        let err = db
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
            .expect_err("escaping symlinks outside table root must be rejected in Lance v16");
        assert!(
            matches!(err, Error::TableNotFound { ref name, .. } if name == "test")
                || matches!(err, Error::Lance { .. } | Error::InvalidInput { .. }),
            "expected confinement rejection when opening escaping symlink fixture, got: {err:?}"
        );
        let detail = format!("{err:?}");
        assert!(
            detail.contains("test.lance")
                || detail.contains("_versions")
                || detail.contains("symlink"),
            "unexpected diagnostic for escaping symlink fixture: {detail}"
        );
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
    async fn test_clone_table_deep_not_supported() {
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
        })
        .await
        .unwrap();

        let source_uri = db.table_uri("source").unwrap();

        // Try deep clone (should fail)
        let result = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "cloned".to_string(),
                target_namespace_path: vec![],
                source_uri,
                source_version: None,
                source_tag: None,
                is_shallow: false, // Request deep clone
                namespace_client: None,
            })
            .await;

        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            Error::NotSupported { message } if message.contains("Deep clone")
        ));
    }

    #[tokio::test]
    async fn test_clone_table_with_namespace_not_supported() {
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
        })
        .await
        .unwrap();

        let source_uri = db.table_uri("source").unwrap();

        // Try clone with namespace (should fail for listing database)
        let result = db
            .clone_table(CloneTableRequest {
                exist_ok: false,
                target_table_name: "cloned".to_string(),
                target_namespace_path: vec!["namespace".to_string()], // Non-empty namespace
                source_uri,
                source_version: None,
                source_tag: None,
                is_shallow: true,
                namespace_client: None,
            })
            .await;

        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            Error::NotSupported { message } if message.contains("Namespace parameter is not supported")
        ));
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

        // A table located OUTSIDE db.uri that shallow-clones `source` (inside
        // db.uri) must NOT receive an implicit `self.uri` grant when opened via
        // an explicit outside `location`.
        let outside_dir = tempdir().unwrap();
        let outside_uri = outside_dir
            .path()
            .join("outside.lance")
            .to_str()
            .unwrap()
            .to_string();
        let mut source_ds = DatasetBuilder::from_uri(&source_uri).load().await.unwrap();
        let source_version = source_ds.version().version;
        source_ds
            .shallow_clone(
                &outside_uri,
                lance::dataset::refs::Ref::Version(None, Some(source_version)),
                None,
            )
            .await
            .unwrap();

        let outside_err = db
            .open_table(OpenTableRequest {
                name: "outside".to_string(),
                namespace_path: vec![],
                index_cache_size: None,
                lance_read_params: None,
                location: Some(outside_uri.clone()),
                namespace_client: None,
                managed_versioning: None,
            })
            .await
            .unwrap_err();
        assert!(
            matches!(outside_err, Error::InvalidInput { ref message } if message.contains("base_store_params")),
            "explicit location outside database root must not inherit db root grant: {outside_err:?}"
        );

        let granted_outside = db
            .open_table_with_base_store_params(
                OpenTableRequest {
                    name: "outside".to_string(),
                    namespace_path: vec![],
                    index_cache_size: None,
                    lance_read_params: None,
                    location: Some(outside_uri),
                    namespace_client: None,
                    managed_versioning: None,
                },
                HashMap::from([(source_uri, ObjectStoreParams::default())]),
            )
            .await
            .unwrap();
        assert_eq!(granted_outside.count_rows(None).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn clone_table_historical_version_and_tag_ignores_later_external_base() {
        let source_dir = tempdir().unwrap();
        let dest_dir = tempdir().unwrap();
        let extra_base_dir = tempdir().unwrap();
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

        // Register an unrelated external base in v2 so loading latest without
        // granting extra_base_dir fails closed.
        let extra_base_uri = url::Url::from_directory_path(extra_base_dir.path())
            .unwrap()
            .to_string();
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

        let reopen_err = dest_db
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
            .unwrap_err();
        assert!(matches!(
            reopen_err,
            Error::InvalidInput { ref message } if message.contains("base_store_params")
        ));

        let granted = dest_db
            .open_table_with_base_store_params(
                OpenTableRequest {
                    name: "by_tag".to_string(),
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
        assert_eq!(read_ids(granted).await, vec![1, 2]);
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
            })
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Schema { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn open_table_at_snapshot_branch_ignores_later_main_external_base() {
        let (_dir, db) = setup_database().await;
        let extra_base_dir = tempdir().unwrap();
        let extra_base_uri = url::Url::from_directory_path(extra_base_dir.path())
            .unwrap()
            .to_string();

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
    async fn create_table_exist_ok_preserves_db_root_grant_and_runs_callback_with_initial_bases() {
        let db_uri = "memory://exist-ok-db-root".to_string();
        let under_root_uri = format!("{db_uri}/shared_media");
        let extra_external_uri = "memory://exist-ok-external/extra".to_string();

        let db = ListingDatabase::connect_with_options(&ConnectRequest {
            uri: db_uri,
            #[cfg(feature = "remote")]
            client_config: Default::default(),
            options: HashMap::from([("db_root_opt".to_string(), "from-db-root".to_string())]),
            namespace_client_properties: Default::default(),
            manifest_enabled: false,
            read_consistency_interval: None,
            session: Some(Arc::new(lance::session::Session::default())),
        })
        .await
        .unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1, 2]))])
                .unwrap();
        let initial_bases = vec![lance_table::format::BasePath {
            id: 1,
            name: Some("under_root".to_string()),
            path: under_root_uri.clone(),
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
                data: Box::new(batch.clone()),
                mode: CreateTableMode::Create,
                write_options: make_write_options(),
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap();
        let created_native = created.as_any().downcast_ref::<NativeTable>().unwrap();
        let created_base_opts = created_native.base_storage_options().await.unwrap();
        assert!(
            !created_base_opts.contains_key(&under_root_uri),
            "under-root initial_base should rely on DB root grant on first create: {created_base_opts:?}"
        );

        // Retry with ExistOk must also inherit the DB root grant without
        // shadowing under_root_uri with a narrower empty binding.
        let retried = db
            .create_table(CreateTableRequest {
                name: "items".to_string(),
                namespace_path: vec![],
                data: Box::new(batch.clone()),
                mode: CreateTableMode::exist_ok(|req| req),
                write_options: make_write_options(),
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap();
        let retried_native = retried.as_any().downcast_ref::<NativeTable>().unwrap();
        let retried_base_opts = retried_native.base_storage_options().await.unwrap();
        assert!(
            !retried_base_opts.contains_key(&under_root_uri),
            "ExistOk must not shadow DB root grant with a narrower empty binding: {retried_base_opts:?}"
        );
        assert_eq!(
            retried_base_opts
                .get(&db.uri)
                .and_then(|opts| opts.get("db_root_opt"))
                .map(String::as_str),
            Some("from-db-root")
        );

        // Now attach an external base that the initial_bases request does NOT
        // authorize; ExistOk callback must still be invoked so it can supply
        // ReadParams (e.g. allow_external_blob_outside_bases) to open the table.
        created_native
            .add_bases(vec![lance_table::format::BasePath {
                id: 0,
                name: Some("later_external".to_string()),
                path: extra_external_uri,
                is_dataset_root: false,
            }])
            .await
            .unwrap();

        let callback_invoked = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = callback_invoked.clone();
        let reopened_via_callback = db
            .create_table(CreateTableRequest {
                name: "items".to_string(),
                namespace_path: vec![],
                data: Box::new(batch),
                mode: CreateTableMode::exist_ok(move |mut req| {
                    flag.store(true, std::sync::atomic::Ordering::SeqCst);
                    let mut read_params = req.lance_read_params.unwrap_or_default();
                    read_params.allow_external_blob_outside_bases = true;
                    req.lance_read_params = Some(read_params);
                    req
                }),
                write_options: make_write_options(),
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap();
        assert!(
            callback_invoked.load(std::sync::atomic::Ordering::SeqCst),
            "ExistOk callback must run before opening an existing table"
        );
        assert_eq!(reopened_via_callback.count_rows(None).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn exist_ok_reordered_initial_bases_binds_by_manifest_id_and_preserves_precedence() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct SpyProvider {
            calls: Arc<AtomicUsize>,
        }

        #[async_trait::async_trait]
        impl lance_io::object_store::StorageOptionsProvider for SpyProvider {
            async fn fetch_storage_options(
                &self,
            ) -> lance_core::Result<Option<HashMap<String, String>>> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Ok(Some(HashMap::from([(
                    "region".to_string(),
                    "from-explicit-provider".to_string(),
                )])))
            }

            fn provider_id(&self) -> String {
                "listing-exist-ok-spy-provider".to_string()
            }
        }

        let db_dir = tempdir().unwrap();
        let ext_root = tempdir().unwrap();
        let base_a = ext_root.path().join("base_a");
        let base_b = ext_root.path().join("base_b");
        std::fs::create_dir_all(&base_a).unwrap();
        std::fs::create_dir_all(&base_b).unwrap();

        let ext_root_uri = url::Url::from_directory_path(ext_root.path())
            .unwrap()
            .to_string();
        let base_a_uri = url::Url::from_directory_path(&base_a).unwrap().to_string();
        let base_b_uri = url::Url::from_directory_path(&base_b).unwrap().to_string();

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
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1, 2]))]).unwrap();

        let make_base = |path: &str| lance_table::format::BasePath {
            id: 0,
            name: None,
            path: path.to_string(),
            is_dataset_root: false,
        };
        let scoped_store_params = || {
            Some(ObjectStoreParams {
                storage_options_accessor: Some(Arc::new(
                    StorageOptionsAccessor::with_static_options(HashMap::from([
                        ("primary_marker".to_string(), "primary-only".to_string()),
                        ("base_1.region".to_string(), "region-a".to_string()),
                        ("base_2.region".to_string(), "region-b".to_string()),
                    ])),
                )),
                ..Default::default()
            })
        };

        // (1) Fresh create with [A, B] assigns manifest IDs 1 -> A, 2 -> B.
        let created = db
            .create_table(CreateTableRequest {
                name: "reordered".to_string(),
                namespace_path: vec![],
                data: Box::new(batch.clone()),
                mode: CreateTableMode::Create,
                write_options: crate::table::WriteOptions {
                    lance_write_params: Some(lance::dataset::WriteParams {
                        initial_bases: Some(vec![make_base(&base_a_uri), make_base(&base_b_uri)]),
                        store_params: scoped_store_params(),
                        ..Default::default()
                    }),
                },
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap();
        let created_native = created.as_any().downcast_ref::<NativeTable>().unwrap();
        let created_manifest: HashMap<u32, String> = created_native
            .list_bases()
            .await
            .unwrap()
            .into_iter()
            .map(|b| (b.id, b.path))
            .collect();
        assert_eq!(
            created_manifest,
            HashMap::from([(1, base_a_uri.clone()), (2, base_b_uri.clone())])
        );

        // (2) ExistOk retry with reversed [B, A] must bind base_1.* -> A and base_2.* -> B
        // using the verified manifest IDs, never request order, and never leak primary keys.
        let retried = db
            .create_table(CreateTableRequest {
                name: "reordered".to_string(),
                namespace_path: vec![],
                data: Box::new(batch.clone()),
                mode: CreateTableMode::exist_ok(|req| req),
                write_options: crate::table::WriteOptions {
                    lance_write_params: Some(lance::dataset::WriteParams {
                        initial_bases: Some(vec![make_base(&base_b_uri), make_base(&base_a_uri)]),
                        store_params: scoped_store_params(),
                        ..Default::default()
                    }),
                },
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap();
        let retried_native = retried.as_any().downcast_ref::<NativeTable>().unwrap();
        let retried_opts = retried_native.base_storage_options().await.unwrap();
        assert_eq!(
            retried_opts
                .get(&base_a_uri)
                .and_then(|o| o.get("region"))
                .map(String::as_str),
            Some("region-a"),
            "base 1 (A) must keep base_1.region even when retry reorders [B, A]: {retried_opts:?}"
        );
        assert_eq!(
            retried_opts
                .get(&base_b_uri)
                .and_then(|o| o.get("region"))
                .map(String::as_str),
            Some("region-b"),
            "base 2 (B) must keep base_2.region even when retry reorders [B, A]: {retried_opts:?}"
        );
        for uri in [&base_a_uri, &base_b_uri] {
            assert!(
                !retried_opts[uri].contains_key("primary_marker"),
                "primary options must never leak into external base {uri}: {retried_opts:?}"
            );
        }

        // (3) ExistOk callback options win over request base_<id>.* options.
        let via_callback = db
            .create_table(CreateTableRequest {
                name: "reordered".to_string(),
                namespace_path: vec![],
                data: Box::new(batch.clone()),
                mode: CreateTableMode::exist_ok(|mut req| {
                    let read_params = req.lance_read_params.get_or_insert_with(Default::default);
                    read_params.store_options = Some(ObjectStoreParams {
                        storage_options_accessor: Some(Arc::new(
                            StorageOptionsAccessor::with_static_options(HashMap::from([(
                                "base_1.region".to_string(),
                                "from-callback".to_string(),
                            )])),
                        )),
                        ..Default::default()
                    });
                    req
                }),
                write_options: crate::table::WriteOptions {
                    lance_write_params: Some(lance::dataset::WriteParams {
                        initial_bases: Some(vec![make_base(&base_b_uri), make_base(&base_a_uri)]),
                        store_params: scoped_store_params(),
                        ..Default::default()
                    }),
                },
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap();
        let cb_opts = via_callback
            .as_any()
            .downcast_ref::<NativeTable>()
            .unwrap()
            .base_storage_options()
            .await
            .unwrap();
        assert_eq!(
            cb_opts
                .get(&base_a_uri)
                .and_then(|o| o.get("region"))
                .map(String::as_str),
            Some("from-callback")
        );
        assert_eq!(
            cb_opts
                .get(&base_b_uri)
                .and_then(|o| o.get("region"))
                .map(String::as_str),
            Some("region-b")
        );

        // (4) Explicit parent prefix grant and explicit provider grant stay authoritative.
        let via_parent = db
            .create_table(CreateTableRequest {
                name: "reordered".to_string(),
                namespace_path: vec![],
                data: Box::new(batch.clone()),
                mode: CreateTableMode::exist_ok(|req| req),
                write_options: crate::table::WriteOptions {
                    lance_write_params: Some(lance::dataset::WriteParams {
                        initial_bases: Some(vec![make_base(&base_b_uri), make_base(&base_a_uri)]),
                        store_params: scoped_store_params(),
                        base_store_params: Some(HashMap::from([(
                            ext_root_uri.clone(),
                            ObjectStoreParams {
                                storage_options_accessor: Some(Arc::new(
                                    StorageOptionsAccessor::with_static_options(HashMap::from([(
                                        "region".to_string(),
                                        "from-parent-grant".to_string(),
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
        let parent_opts = via_parent
            .as_any()
            .downcast_ref::<NativeTable>()
            .unwrap()
            .base_storage_options()
            .await
            .unwrap();
        assert!(!parent_opts.contains_key(&base_a_uri));
        assert!(!parent_opts.contains_key(&base_b_uri));
        assert_eq!(
            parent_opts
                .get(&ext_root_uri)
                .and_then(|o| o.get("region"))
                .map(String::as_str),
            Some("from-parent-grant")
        );

        let provider_calls = Arc::new(AtomicUsize::new(0));
        let via_provider = db
            .create_table(CreateTableRequest {
                name: "reordered".to_string(),
                namespace_path: vec![],
                data: Box::new(batch.clone()),
                mode: CreateTableMode::exist_ok(|req| req),
                write_options: crate::table::WriteOptions {
                    lance_write_params: Some(lance::dataset::WriteParams {
                        initial_bases: Some(vec![make_base(&base_b_uri), make_base(&base_a_uri)]),
                        store_params: scoped_store_params(),
                        base_store_params: Some(HashMap::from([(
                            base_a_uri.clone(),
                            ObjectStoreParams {
                                storage_options_accessor: Some(Arc::new(
                                    StorageOptionsAccessor::with_provider(Arc::new(SpyProvider {
                                        calls: provider_calls.clone(),
                                    })),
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
        let provider_opts = via_provider
            .as_any()
            .downcast_ref::<NativeTable>()
            .unwrap()
            .base_storage_options()
            .await
            .unwrap();
        assert!(
            !provider_opts.contains_key(&base_a_uri)
                || !provider_opts[&base_a_uri].contains_key("region"),
            "explicit provider grant must not be overwritten by static base_1.*: {provider_opts:?}"
        );
        assert_eq!(
            provider_opts
                .get(&base_b_uri)
                .and_then(|o| o.get("region"))
                .map(String::as_str),
            Some("region-b")
        );

        // (5) Fresh create with [B, A] still assigns IDs in request order (1 -> B, 2 -> A).
        let fresh = db
            .create_table(CreateTableRequest {
                name: "fresh_reordered_bases".to_string(),
                namespace_path: vec![],
                data: Box::new(batch),
                mode: CreateTableMode::Create,
                write_options: crate::table::WriteOptions {
                    lance_write_params: Some(lance::dataset::WriteParams {
                        initial_bases: Some(vec![make_base(&base_b_uri), make_base(&base_a_uri)]),
                        store_params: scoped_store_params(),
                        ..Default::default()
                    }),
                },
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap();
        let fresh_native = fresh.as_any().downcast_ref::<NativeTable>().unwrap();
        let fresh_manifest: HashMap<u32, String> = fresh_native
            .list_bases()
            .await
            .unwrap()
            .into_iter()
            .map(|b| (b.id, b.path))
            .collect();
        assert_eq!(
            fresh_manifest,
            HashMap::from([(1, base_b_uri), (2, base_a_uri)])
        );
    }
}
