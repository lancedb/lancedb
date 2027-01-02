// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::{HashMap, HashSet};
use std::format;
use std::path::Path;
use std::sync::{Arc, OnceLock};

use arrow_array::{LargeBinaryArray, RecordBatch, RecordBatchReader};
use arrow_schema::{Schema, SchemaRef};
use chrono::{DateTime, Utc};
use datafusion_execution::TaskContext;
use datafusion_physical_plan::ExecutionPlan;
use futures::StreamExt;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::mem_wal::MemIndexRegistry;
use lance::dataset::refs::BranchContents;
use lance::dataset::scanner::DatasetRecordBatchStream;
use lance::dataset::{
    ColumnAlteration, InsertBuilder, NewColumnTransform, ReadParams, Version, VersionTransaction,
    WriteMode, WriteParams,
};
use lance::index::DatasetIndexExt;
use lance::index::scalar::load_segment_params;
use lance::io::commit::namespace_manifest::LanceNamespaceExternalManifestStore;
use lance::io::{BackendWrapper, StorageParams};
use lance_datafusion::utils::StreamingWriteSource;
use lance_index::IndexCriteria;
use lance_io::storage::{
    LanceNamespaceStorageOptionsProvider, StorageOptionsAccessor, StorageOptionsProvider,
};
use lance_namespace::LanceNamespace;
use lance_namespace::models::DescribeTableRequest;
use lance_table::format::{BasePath, Manifest};
use lance_table::io::commit::ManifestNamingScheme;
use lance_table::io::commit::external_manifest::ExternalManifestCommitHandler;

use crate::DistanceType;
use crate::arrow::SendableRecordBatchStream;
use crate::blob::{BlobDescriptor, BlobFile, BlobRangeRequest};
use crate::connection::{LayeredStorageOptionsProvider, NamespaceClientPushdownOperation};
use crate::data::scannable::{
    PeekedScannable, Scannable, estimate_write_partitions, sample_batch_bytes,
};
use crate::database::read_freshness::TableFreshness;
use crate::docs::DocLink;
use crate::error::{Error, Result};
use crate::index::waiter::wait_for_index;
use crate::index::{IndexBuilder, IndexConfig, IndexStatistics, IndexStatisticsImpl};
use crate::job::Job;
use crate::query::QueryExecutionOptions;
use crate::table::datafusion::insert::InsertExec;
use crate::utils::{PatchReadParam, PatchStoreParam, PatchWriteParam};

use super::add_data::{AddDataBuilder, AddDataMode, AddResult};
use super::base::BaseTable;
use super::count::CountRowsOptions;
use super::dataset::DatasetConsistencyWrapper;
use super::definition::{COLUMN_DEFINITIONS_META_KEY, TableDefinition};
use super::delete::DeleteResult;
use super::delta::{DeltaRef, TableDelta};
use super::merge::{MergeInsertBuilder, MergeResult};
use super::optimize::{OptimizeAction, OptimizeStats};
use super::query::AnyQuery;
use super::refresh::RefreshColumnResult;
use super::rte::RTEWriteSpec;
use super::schema_evolution::{
    AddColumnsResult, AlterColumnsResult, DropColumnsResult, FieldMetadataUpdate, MetadataUpdate,
    UpdateFieldMetadataResult,
};
use super::staged_write::StagedWriteId;
use super::stats::TableStatistics;
use super::tags::{NativeTags, Tags};
use super::take_ranges::{TakeRangesRequest, take_ranges_native};
use super::update::{UpdateBuilder, UpdateResult};
use super::{
    Filter, Predicate, add_columns, computed_columns, datafusion, dataset, delete, delta,
    map_namespace_lance_error, merge, optimize, primary_key, query, read_params, refresh,
    schema_evolution, staged_write, stats, update, write_progress,
};

pub trait NativeTableExt {
    /// Cast as [`NativeTable`], or return None it if is not a [`NativeTable`].
    fn as_native(&self) -> Option<&NativeTable>;
}

impl NativeTableExt for Arc<dyn BaseTable> {
    fn as_native(&self) -> Option<&NativeTable> {
        self.as_any().downcast_ref::<NativeTable>()
    }
}

/// A table in a LanceDB database.
#[derive(Clone)]
pub struct NativeTable {
    pub(super) name: String,
    pub(super) namespace: Vec<String>,
    pub(super) id: String,
    pub(super) uri: String,
    pub(crate) dataset: dataset::DatasetConsistencyWrapper,
    // This comes from the connection options. We store here so we can pass down
    // to the dataset when we recreate it (for example, in checkout_latest).
    pub(super) read_consistency_interval: Option<std::time::Duration>,
    // Optional namespace client for namespace operations (e.g., managed versioning).
    // pub(crate) so query.rs can access the field for server-side query execution.
    pub(crate) namespace_client: Option<Arc<dyn LanceNamespace>>,
    // Operations to push down to the namespace server.
    // pub(crate) so query.rs can access the field for server-side query execution.
    pub(crate) pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
    // Read-freshness baseline; `Some` only for namespace-backed tables.
    pub(super) freshness: Option<TableFreshness>,
    // Memtable index kinds this handle's LSM writes maintain, shared with its
    // clones and branch handles.
    pub(super) mem_index_registry: Arc<std::sync::RwLock<MemIndexRegistry>>,
}

impl std::fmt::Debug for NativeTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeTable")
            .field("name", &self.name)
            .field("namespace", &self.namespace)
            .field("id", &self.id)
            .field("uri", &self.uri)
            .field("read_consistency_interval", &self.read_consistency_interval)
            .field("namespace_client", &self.namespace_client)
            .field("pushdown_operations", &self.pushdown_operations)
            .finish()
    }
}

impl std::fmt::Display for NativeTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "NativeTable({}, uri={}, read_consistency_interval={})",
            self.name,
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

/// Validates a branch name using Lance's `check_valid_branch` before constructing a
/// direct `{uri}/tree/{branch}` URI. Returns `Ok(true)` for a valid non-main branch
/// (including nested branches such as `"team/exp"`), `Ok(false)` for `"main"`, and
/// `Err(...)` for malformed branch names.
fn validate_direct_branch_name(branch: &str) -> Result<bool> {
    if branch == "main" {
        return Ok(false);
    }
    lance::dataset::refs::check_valid_branch(branch)?;
    Ok(true)
}

/// Whether a load failed because the table or the requested version is missing.
/// A namespace that tracks versions reports the latter as `NotFound`.
fn is_not_found(error: &lance::Error) -> bool {
    matches!(
        error,
        lance::Error::DatasetNotFound { .. } | lance::Error::NotFound { .. }
    )
}

/// The error for a table that opens fine, but not at the requested version.
fn missing_version_error(name: &str, branch: Option<&str>, version: u64) -> Error {
    let branch = branch
        .map(|branch| format!(" on branch '{branch}'"))
        .unwrap_or_default();
    Error::InvalidInput {
        message: format!("version {version} of table '{name}' does not exist{branch}"),
    }
}

impl NativeTable {
    /// Opens an existing Table
    ///
    /// # Arguments
    ///
    /// * `uri` - The uri to a [NativeTable]
    /// * `name` - The table name
    ///
    /// # Returns
    ///
    /// * A [NativeTable] object.
    pub async fn open(uri: &str) -> Result<Self> {
        let name = Self::get_table_name(uri)?;
        Self::open_with_params(
            uri,
            &name,
            vec![],
            None,
            None,
            None,
            None,
            HashSet::new(),
            None,
        )
        .await
    }

    /// Open a native table at a retained version of the dataset at `uri`.
    ///
    /// The version is selected during the dataset open. The returned handle is
    /// read-only until it checks out the latest version. `params` supplies the
    /// session, storage options, and commit handler for the dataset.
    ///
    /// ```
    /// use lancedb::table::{BaseTable, NativeTable};
    ///
    /// async fn count_snapshot(uri: &str, version: u64) -> lancedb::Result<usize> {
    ///     let table = NativeTable::open_at_version(uri, "events", version, Default::default()).await?;
    ///     let rows = table.count_rows(None).await?;
    ///     table.checkout_latest().await?;
    ///     Ok(rows)
    /// }
    /// ```
    pub async fn open_at_version(
        uri: &str,
        name: &str,
        version: u64,
        params: ReadParams,
    ) -> Result<Self> {
        Self::open_at_version_with_base_store_params(uri, name, version, params, HashMap::new())
            .await
    }

    /// Open a native table at a retained version with explicit external base grants.
    ///
    /// ```
    /// use std::collections::HashMap;
    /// use lance_io::storage::StorageParams;
    /// use lancedb::table::{BaseTable, NativeTable};
    ///
    /// # async fn count_snapshot(
    /// #     uri: &str,
    /// #     version: u64,
    /// #     base_uri: String,
    /// # ) -> lancedb::Result<usize> {
    /// let base_store_params = HashMap::from([(base_uri, StorageParams::default())]);
    /// let table = NativeTable::open_at_version_with_base_store_params(
    ///     uri,
    ///     "events",
    ///     version,
    ///     Default::default(),
    ///     base_store_params,
    /// )
    /// .await?;
    /// table.count_rows(None).await
    /// # }
    /// ```
    pub async fn open_at_version_with_base_store_params(
        uri: &str,
        name: &str,
        version: u64,
        params: ReadParams,
        base_store_params: HashMap<String, StorageParams>,
    ) -> Result<Self> {
        Self::open_native(
            uri,
            name,
            Vec::new(),
            None,
            Some(params),
            None,
            None,
            HashSet::new(),
            None,
            None,
            Some(version),
            base_store_params,
        )
        .await
    }

    /// Opens an existing Table
    ///
    /// # Arguments
    ///
    /// * `uri` - The physical URI of the table
    /// * `name` The Table name
    /// * `params` The [ReadParams] to use when opening the table
    /// * `namespace_client` - Optional namespace client for storage options and managed commits.
    ///   An explicit storage options provider in `params` takes precedence.
    /// * `pushdown_operations` - Operations to push down to the namespace server
    /// * `managed_versioning` - Whether managed versioning is enabled. If None and namespace_client
    ///   is provided, the value will be fetched via describe_table.
    ///
    /// # Returns
    ///
    /// * A [NativeTable] object.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_with_params(
        uri: &str,
        name: &str,
        namespace: Vec<String>,
        write_store_wrapper: Option<Arc<dyn BackendWrapper>>,
        params: Option<ReadParams>,
        read_consistency_interval: Option<std::time::Duration>,
        namespace_client: Option<Arc<dyn LanceNamespace>>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
        managed_versioning: Option<bool>,
    ) -> Result<Self> {
        Self::open_with_base_store_params(
            uri,
            name,
            namespace,
            write_store_wrapper,
            params,
            read_consistency_interval,
            namespace_client,
            pushdown_operations,
            managed_versioning,
            HashMap::new(),
        )
        .await
    }

    /// Opens an existing Table with explicit external base grants.
    ///
    /// ```
    /// use std::collections::{HashMap, HashSet};
    /// use lance_io::storage::StorageParams;
    /// use lancedb::table::{BaseTable, NativeTable};
    ///
    /// # async fn open_clone(uri: &str, source_uri: String) -> lancedb::Result<usize> {
    /// let base_store_params = HashMap::from([(source_uri, StorageParams::default())]);
    /// let table = NativeTable::open_with_base_store_params(
    ///     uri,
    ///     "cloned",
    ///     Vec::new(),
    ///     None,
    ///     None,
    ///     None,
    ///     None,
    ///     HashSet::new(),
    ///     None,
    ///     base_store_params,
    /// )
    /// .await?;
    /// table.count_rows(None).await
    /// # }
    /// ```
    #[allow(clippy::too_many_arguments)]
    pub async fn open_with_base_store_params(
        uri: &str,
        name: &str,
        namespace: Vec<String>,
        write_store_wrapper: Option<Arc<dyn BackendWrapper>>,
        params: Option<ReadParams>,
        read_consistency_interval: Option<std::time::Duration>,
        namespace_client: Option<Arc<dyn LanceNamespace>>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
        managed_versioning: Option<bool>,
        base_store_params: HashMap<String, StorageParams>,
    ) -> Result<Self> {
        Self::open_native(
            uri,
            name,
            namespace,
            write_store_wrapper,
            params,
            read_consistency_interval,
            namespace_client,
            pushdown_operations,
            managed_versioning,
            None,
            None,
            base_store_params,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn open_at_snapshot_with_base_store_params(
        uri: &str,
        name: &str,
        namespace: Vec<String>,
        write_store_wrapper: Option<Arc<dyn BackendWrapper>>,
        params: Option<ReadParams>,
        read_consistency_interval: Option<std::time::Duration>,
        namespace_client: Option<Arc<dyn LanceNamespace>>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
        managed_versioning: Option<bool>,
        branch: Option<&str>,
        version: Option<u64>,
        base_store_params: HashMap<String, StorageParams>,
    ) -> Result<Self> {
        Self::open_native(
            uri,
            name,
            namespace,
            write_store_wrapper,
            params,
            read_consistency_interval,
            namespace_client,
            pushdown_operations,
            managed_versioning,
            branch,
            version,
            base_store_params,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn open_native(
        uri: &str,
        name: &str,
        namespace: Vec<String>,
        write_store_wrapper: Option<Arc<dyn BackendWrapper>>,
        params: Option<ReadParams>,
        read_consistency_interval: Option<std::time::Duration>,
        namespace_client: Option<Arc<dyn LanceNamespace>>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
        managed_versioning: Option<bool>,
        branch: Option<&str>,
        version: Option<u64>,
        base_store_params: HashMap<String, StorageParams>,
    ) -> Result<Self> {
        let params = params.unwrap_or_default();
        let mut params = match write_store_wrapper.clone() {
            Some(wrapper) => params.patch_with_store_wrapper(wrapper)?,
            None => params,
        };

        if let Some(namespace_client) = &namespace_client {
            let mut table_id = namespace.clone();
            table_id.push(name.to_string());
            let explicit_provider = params
                .store_params
                .as_ref()
                .and_then(|options| options.storage_options_accessor.as_deref())
                .is_some_and(StorageOptionsAccessor::has_provider);

            // Vending needs a seed even when managed versioning is known.
            // Share the describe response when both are needed.
            let (managed_versioning, initial_namespace_options) = match managed_versioning {
                Some(value) if explicit_provider => (value, None),
                _ => {
                    let response = namespace_client
                        .describe_table(DescribeTableRequest {
                            id: Some(table_id.clone()),
                            vend_credentials: (!explicit_provider).then_some(true),
                            ..Default::default()
                        })
                        .await
                        .map_err(|e| Error::Runtime {
                            message: format!("Failed to describe table via namespace client: {e}"),
                        })?;
                    (
                        managed_versioning
                            .or(response.managed_versioning)
                            .unwrap_or(false),
                        response.storage_options,
                    )
                }
            };

            if managed_versioning {
                let external_store = LanceNamespaceExternalManifestStore::for_table_uri(
                    namespace_client.clone(),
                    table_id.clone(),
                    uri,
                )?;
                params.commit_handler = Some(Arc::new(ExternalManifestCommitHandler {
                    external_manifest_store: Arc::new(external_store),
                }));
            }
            if !explicit_provider {
                let store_options = params.store_params.get_or_insert_with(Default::default);
                let caller_options = store_options.storage_options().cloned().unwrap_or_default();
                store_options.storage_options_accessor =
                    Some(LayeredStorageOptionsProvider::namespace_accessor(
                        namespace_client.clone(),
                        table_id,
                        caller_options,
                        initial_namespace_options,
                    ));
            }
        }

        if let Some(branch) = branch {
            Self::validate_branch_name(branch, "branch name")?;
        }
        let build_dataset = |target_uri: &str,
                             use_branch: Option<&str>,
                             version: Option<u64>|
         -> Result<DatasetBuilder> {
            let mut builder = DatasetBuilder::from_uri(target_uri).with_read_params(params.clone());
            for (base_path, store_params) in &base_store_params {
                let store_params = match write_store_wrapper.clone() {
                    Some(wrapper) => Some(store_params.clone())
                        .patch_with_store_wrapper(wrapper)?
                        .expect("patching Some(StorageParams) returns Some"),
                    None => store_params.clone(),
                };
                builder = builder.with_base_store_params(base_path.clone(), store_params);
            }
            if let Some(branch) = use_branch {
                builder = builder.with_branch(branch, version);
            } else if let Some(version) = version {
                builder = builder.with_version(version);
            }
            Ok(builder)
        };

        let direct_branch = match branch {
            Some(branch) if validate_direct_branch_name(branch)? => Some(branch),
            _ => None,
        };
        let load_result = if let Some(branch) = direct_branch
            && params.commit_handler.is_none()
            && !uri.contains('?')
        {
            let branch_uri = format!("{}/tree/{branch}", uri.trim_end_matches('/'));
            match build_dataset(&branch_uri, None, version)?.load().await {
                Err(lance::Error::DatasetNotFound { .. }) => {
                    build_dataset(uri, Some(branch), version)?.load().await
                }
                other => other,
            }
        } else {
            build_dataset(uri, branch, version)?.load().await
        };

        let dataset = match load_result {
            Ok(dataset) => dataset,
            Err(e) => {
                if is_not_found(&e)
                    && let Some(version) = version
                    && build_dataset(uri, branch, None)?.load().await.is_ok()
                {
                    return Err(missing_version_error(name, branch, version));
                }
                // The manifest load is the existence check. A physical prefix may be
                // from a concurrent or abandoned create, so it cannot refine this error.
                return Err(match e {
                    e @ lance::Error::DatasetNotFound { .. } => Error::TableNotFound {
                        name: name.to_string(),
                        source: Box::new(e),
                    },
                    e => e.into(),
                });
            }
        };

        let dataset = if version.is_some() {
            DatasetConsistencyWrapper::new_time_travel(dataset, read_consistency_interval)
        } else {
            crate::docs::check_table_maintenance_warnings(&dataset, uri).await;
            DatasetConsistencyWrapper::new_latest(dataset, read_consistency_interval)
        };
        let id = Self::build_id(&namespace, name);

        Ok(Self {
            name: name.to_string(),
            namespace,
            id,
            uri: uri.to_string(),
            dataset,
            read_consistency_interval,
            namespace_client,
            pushdown_operations,
            freshness: None,
            mem_index_registry: Default::default(),
        })
    }

    /// Wrap an already-opened Lance [`Dataset`] as a [`NativeTable`] while
    /// preserving its resolved snapshot and per-base store bindings.
    pub(crate) async fn from_dataset(
        dataset: lance::Dataset,
        name: &str,
        namespace: Vec<String>,
        read_consistency_interval: Option<std::time::Duration>,
        namespace_client: Option<Arc<dyn LanceNamespace>>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
    ) -> Self {
        let uri = dataset.uri().to_string();
        crate::docs::check_table_maintenance_warnings(&dataset, &uri).await;
        let dataset = DatasetConsistencyWrapper::new_latest(dataset, read_consistency_interval);
        let id = Self::build_id(&namespace, name);
        Self {
            name: name.to_string(),
            namespace,
            id,
            uri,
            dataset,
            read_consistency_interval,
            namespace_client,
            pushdown_operations,
            freshness: None,
            mem_index_registry: Default::default(),
        }
    }

    /// Maintain the memtable index kinds in `registry` when this table writes
    /// through its [`RTEWriteSpec`], and accept them when
    /// [`RTEWriteSpec::with_maintained_indexes`] names one.
    ///
    /// The registry belongs to this handle, its clones and its branch handles,
    /// and is not stored with the table: a handle opened separately starts from
    /// Lance's built-ins. Set it before the handle's first LSM write; writers
    /// already open keep the registry they were opened with. LanceDB Embedded only,
    /// reached through [`super::Table::as_native`].
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use lancedb::Table;
    /// # use lancedb::table::{RTEWriteSpec, MemIndexRegistry, mem_index::MemIndexPlugin};
    /// # async fn example(
    /// #     table: &Table,
    /// #     plugin: Arc<dyn MemIndexPlugin>,
    /// # ) -> Result<(), Box<dyn std::error::Error>> {
    /// let registry = MemIndexRegistry::default().with_plugin(plugin)?;
    /// if let Some(native) = table.as_native() {
    ///     native.set_mem_index_registry(registry);
    /// }
    /// let spec = RTEWriteSpec::unsharded().with_maintained_indexes(vec!["region_bitmap".to_string()]);
    /// table.enable_rte(spec).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn set_mem_index_registry(&self, registry: MemIndexRegistry) {
        *self
            .mem_index_registry
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = registry;
    }

    pub(crate) fn mem_index_registry(&self) -> MemIndexRegistry {
        self.mem_index_registry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Set the namespace client for server-side query execution.
    ///
    /// When set, queries will be executed on the namespace server instead of locally.
    pub fn with_namespace_client(mut self, namespace_client: Arc<dyn LanceNamespace>) -> Self {
        self.namespace_client = Some(namespace_client);
        self
    }

    /// Attach the read-freshness baseline handle (namespace connections only).
    pub(crate) fn with_freshness(mut self, freshness: TableFreshness) -> Self {
        self.dataset = self.dataset.with_freshness(Some(freshness.clone()));
        self.freshness = Some(freshness);
        self
    }

    /// Build a sibling `NativeTable` with the same identity but a different
    /// (independent) dataset wrapper — used to hand out branch-scoped handles.
    pub(crate) fn with_dataset(&self, dataset: dataset::DatasetConsistencyWrapper) -> Self {
        Self {
            name: self.name.clone(),
            namespace: self.namespace.clone(),
            id: self.id.clone(),
            uri: self.uri.clone(),
            dataset: dataset.with_freshness(self.freshness.clone()),
            read_consistency_interval: self.read_consistency_interval,
            namespace_client: self.namespace_client.clone(),
            pushdown_operations: self.pushdown_operations.clone(),
            freshness: self.freshness.clone(),
            mem_index_registry: self.mem_index_registry.clone(),
        }
    }

    /// Bump the read-freshness baseline; no-op for non-namespace tables.
    pub(super) fn bump_freshness(&self) {
        if let Some(freshness) = &self.freshness {
            freshness.bump();
        }
    }

    fn validate_branch_name(name: &str, field: &str) -> Result<()> {
        if name.is_empty() {
            return Err(Error::InvalidInput {
                message: format!("{field} must be a non-empty string"),
            });
        }
        Ok(())
    }

    /// Canonicalize local namespace table locations to a normalized local path
    /// without a trailing separator so `create_from_namespace` (`declare_table`)
    /// and `open_from_namespace` (`describe_table`) agree on `Dataset::uri()` and
    /// `SnapshotIdentity`, while preserving branch suffixes (e.g. `.../tree/<branch>`).
    pub(crate) fn canonicalize_namespace_table_uri(uri: &str) -> String {
        fn normalize_local_path(path: &std::path::Path) -> Option<String> {
            let normalized: std::path::PathBuf = path.components().collect();
            normalized.to_str().map(str::to_owned)
        }

        match url::Url::parse(uri) {
            Ok(url)
                if url.scheme() == "file" && url.query().is_none() && url.fragment().is_none() =>
            {
                url.to_file_path()
                    .ok()
                    .and_then(|path| {
                        path.to_str()
                            .and_then(|s| lance_io::storage::uri_to_url(s).ok())
                            .and_then(|u| u.to_file_path().ok())
                            .or(Some(path))
                    })
                    .and_then(|path| normalize_local_path(&path))
                    .unwrap_or_else(|| uri.to_string())
            }
            Ok(url) if url.scheme().len() == 1 && cfg!(windows) => {
                lance_io::storage::uri_to_url(uri)
                    .ok()
                    .and_then(|u| u.to_file_path().ok())
                    .and_then(|path| normalize_local_path(&path))
                    .unwrap_or_else(|| uri.to_string())
            }
            Ok(_) => uri.to_string(),
            Err(_) => lance_io::storage::uri_to_url(uri)
                .ok()
                .and_then(|u| u.to_file_path().ok())
                .and_then(|path| normalize_local_path(&path))
                .unwrap_or_else(|| uri.to_string()),
        }
    }

    /// Opens an existing Table using a namespace client.
    ///
    /// This method uses `DatasetBuilder::from_namespace` to open the table, which
    /// automatically fetches the table location and storage options from the namespace.
    /// This eliminates the need to pre-fetch and merge storage options before opening.
    ///
    /// # Arguments
    ///
    /// * `namespace_client` - The namespace client to use for fetching table metadata
    /// * `name` - The table name
    /// * `namespace` - The namespace path (e.g., vec!["parent", "child"])
    /// * `write_store_wrapper` - Optional wrapper for the object store on write path
    /// * `params` - Optional read parameters
    /// * `read_consistency_interval` - Optional interval for read consistency
    /// * `pushdown_operations` - Operations to push down to the namespace server.
    ///   When `QueryTable` is included, queries will be executed on the namespace server.
    /// * `session` - Optional session for object stores and caching
    ///
    /// # Returns
    ///
    /// * A [NativeTable] object.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_from_namespace(
        namespace_client: Arc<dyn LanceNamespace>,
        name: &str,
        namespace: Vec<String>,
        write_store_wrapper: Option<Arc<dyn BackendWrapper>>,
        params: Option<ReadParams>,
        read_consistency_interval: Option<std::time::Duration>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
        session: Option<Arc<lance::session::Session>>,
    ) -> Result<Self> {
        Self::open_from_namespace_with_base_store_params(
            namespace_client,
            name,
            namespace,
            write_store_wrapper,
            params,
            read_consistency_interval,
            pushdown_operations,
            session,
            HashMap::new(),
        )
        .await
    }

    /// Opens a table from a Lance namespace with explicit external base grants.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_from_namespace_with_base_store_params(
        namespace_client: Arc<dyn LanceNamespace>,
        name: &str,
        namespace: Vec<String>,
        write_store_wrapper: Option<Arc<dyn BackendWrapper>>,
        params: Option<ReadParams>,
        read_consistency_interval: Option<std::time::Duration>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
        session: Option<Arc<lance::session::Session>>,
        base_store_params: HashMap<String, StorageParams>,
    ) -> Result<Self> {
        Self::open_from_namespace_at_snapshot_with_base_store_params(
            namespace_client,
            name,
            namespace,
            write_store_wrapper,
            params,
            read_consistency_interval,
            pushdown_operations,
            session,
            None,
            None,
            base_store_params,
        )
        .await
    }

    /// Opens a table from a Lance namespace directly at an optional `(branch, version)`
    /// snapshot with explicit external base grants.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn open_from_namespace_at_snapshot_with_base_store_params(
        namespace_client: Arc<dyn LanceNamespace>,
        name: &str,
        namespace: Vec<String>,
        write_store_wrapper: Option<Arc<dyn BackendWrapper>>,
        params: Option<ReadParams>,
        read_consistency_interval: Option<std::time::Duration>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
        session: Option<Arc<lance::session::Session>>,
        branch: Option<&str>,
        version: Option<u64>,
        base_store_params: HashMap<String, StorageParams>,
    ) -> Result<Self> {
        let mut params = params.unwrap_or_default();

        // Set the session in read params
        if let Some(sess) = session {
            read_params::apply_session_to_read_params(&mut params, sess);
        }

        // patch the params if we have a write store wrapper
        let mut params = match write_store_wrapper.clone() {
            Some(wrapper) => params.patch_with_store_wrapper(wrapper)?,
            None => params,
        };

        // Build table_id from namespace + name
        let mut table_id = namespace.clone();
        table_id.push(name.to_string());

        // Fetch table location, storage options, and managed versioning from
        // the namespace, then canonicalize local file locations so
        // `open_from_namespace` and `create_from_namespace` agree on
        // `dataset.uri()` and `SnapshotIdentity`.
        let response = namespace_client
            .describe_table(DescribeTableRequest {
                id: Some(table_id.clone()),
                vend_credentials: Some(true),
                ..Default::default()
            })
            .await
            .map_err(|e| {
                map_namespace_lance_error(lance::Error::namespace_source(Box::new(e)), name)
            })?;

        let raw_location = response.location.ok_or_else(|| {
            map_namespace_lance_error(
                lance::Error::namespace_source(Box::new(std::io::Error::other(
                    "Table location not found in namespace response",
                ))),
                name,
            )
        })?;
        let table_uri = Self::canonicalize_namespace_table_uri(&raw_location);

        let managed_store_active =
            response.managed_versioning == Some(true) && params.commit_handler.is_none();
        let managed_commit_handler: Option<Arc<dyn lance_table::io::commit::CommitHandler>> =
            if managed_store_active {
                let storage_registry = params
                    .session
                    .as_ref()
                    .map(|s| s.store_registry())
                    .unwrap_or_default();
                let table_root = lance_io::storage::Storage::extract_path_from_uri(
                    storage_registry,
                    &table_uri,
                )?;
                let external_store = LanceNamespaceExternalManifestStore::new(
                    namespace_client.clone(),
                    table_id.clone(),
                    table_root,
                );
                Some(Arc::new(ExternalManifestCommitHandler {
                    external_manifest_store: Arc::new(external_store),
                }))
            } else {
                None
            };

        let namespace_storage_options = response.storage_options;

        // Preserve an explicit caller provider/accessor; otherwise layer static
        // caller options onto the live namespace provider so refresh keeps
        // working and namespace values retain precedence over caller options.
        let store_options = match params.store_params.take() {
            Some(mut store_options) => {
                if let Some(accessor) = store_options.get_accessor() {
                    if let Some(provider) = accessor.provider().cloned() {
                        if let Some(ns_opts) = namespace_storage_options.filter(|o| !o.is_empty()) {
                            let mut merged = accessor
                                .initial_storage_options()
                                .cloned()
                                .unwrap_or_default();
                            merged.extend(ns_opts);
                            store_options.storage_options_accessor = Some(Arc::new(
                                StorageOptionsAccessor::with_initial_and_provider(merged, provider),
                            ));
                        }
                    } else {
                        let caller_options = accessor
                            .initial_storage_options()
                            .cloned()
                            .unwrap_or_default();
                        store_options.storage_options_accessor =
                            Some(LayeredStorageOptionsProvider::namespace_accessor(
                                namespace_client.clone(),
                                table_id.clone(),
                                caller_options,
                                namespace_storage_options,
                            ));
                    }
                } else if let Some(ns_opts) = namespace_storage_options {
                    store_options.storage_options_accessor =
                        Some(LayeredStorageOptionsProvider::namespace_accessor(
                            namespace_client.clone(),
                            table_id.clone(),
                            HashMap::new(),
                            Some(ns_opts),
                        ));
                }
                Some(store_options)
            }
            None => namespace_storage_options.map(|ns_opts| StorageParams {
                storage_options_accessor: Some(LayeredStorageOptionsProvider::namespace_accessor(
                    namespace_client.clone(),
                    table_id.clone(),
                    HashMap::new(),
                    Some(ns_opts),
                )),
                ..Default::default()
            }),
        };
        if let Some(branch) = branch {
            Self::validate_branch_name(branch, "branch name")?;
        }
        let build_dataset = |target_uri: &str,
                             use_branch: Option<&str>,
                             version: Option<u64>|
         -> Result<DatasetBuilder> {
            let mut builder = DatasetBuilder::from_uri(target_uri);
            if let Some(commit_handler) = managed_commit_handler.clone() {
                builder = builder.with_commit_handler(commit_handler);
            }
            if let Some(store_options) = store_options.clone() {
                builder = builder.with_store_params(store_options);
            }
            for (base_path, store_params) in &base_store_params {
                let store_params = match write_store_wrapper.clone() {
                    Some(wrapper) => Some(store_params.clone())
                        .patch_with_store_wrapper(wrapper)?
                        .expect("patching Some(StorageParams) returns Some"),
                    None => store_params.clone(),
                };
                builder = builder.with_base_store_params(base_path.clone(), store_params);
            }
            if let Some(branch) = use_branch {
                builder = builder.with_branch(branch, version);
            } else if let Some(version) = version {
                builder = builder.with_version(version);
            }
            Ok(builder.with_read_params(params.clone()))
        };

        let direct_branch = match branch {
            Some(branch) if validate_direct_branch_name(branch)? => Some(branch),
            _ => None,
        };
        let load_result = if let Some(branch) = direct_branch
            && !managed_store_active
            && !table_uri.contains('?')
        {
            let branch_uri = format!("{}/tree/{branch}", table_uri.trim_end_matches('/'));
            match build_dataset(&branch_uri, None, version)?.load().await {
                Err(lance::Error::DatasetNotFound { .. }) => {
                    build_dataset(&table_uri, Some(branch), version)?
                        .load()
                        .await
                }
                other => other,
            }
        } else {
            build_dataset(&table_uri, branch, version)?.load().await
        };

        let dataset = match load_result {
            Ok(dataset) => dataset,
            Err(e) => {
                if is_not_found(&e)
                    && let Some(version) = version
                    && build_dataset(&table_uri, branch, None)?
                        .load()
                        .await
                        .is_ok()
                {
                    return Err(missing_version_error(name, branch, version));
                }
                return Err(match e {
                    e @ lance::Error::DatasetNotFound { .. } => Error::TableNotFound {
                        name: name.to_string(),
                        source: Box::new(e),
                    },
                    e => e.into(),
                });
            }
        };

        if branch.is_none()
            && managed_store_active
            && let Some(resolved_branch) = dataset.manifest().branch.as_deref()
        {
            return Err(lance::Error::internal(format!(
                "open of branch 'main' resolved a manifest belonging to branch '{resolved_branch}'"
            ))
            .into());
        }

        // Retain the catalog-resolved table root URI (matching listing opens and
        // checkout_branch), rather than dataset.uri() which carries `/tree/<branch>`.
        let uri = table_uri;
        let dataset = if version.is_some() {
            DatasetConsistencyWrapper::new_time_travel(dataset, read_consistency_interval)
        } else {
            DatasetConsistencyWrapper::new_latest(dataset, read_consistency_interval)
        };
        let id = Self::build_id(&namespace, name);

        let stored_namespace_client = (!pushdown_operations.is_empty()).then_some(namespace_client);

        Ok(Self {
            name: name.to_string(),
            namespace,
            id,
            uri,
            dataset,
            read_consistency_interval,
            namespace_client: stored_namespace_client,
            pushdown_operations,
            freshness: None,
            mem_index_registry: Default::default(),
        })
    }

    fn get_table_name(uri: &str) -> Result<String> {
        let path = Path::new(uri);
        let name = path
            .file_stem()
            .ok_or(Error::TableNotFound {
                name: uri.to_string(),
                source: format!("Could not extract table name from URI: '{}'", uri).into(),
            })?
            .to_str()
            .ok_or(Error::InvalidTableName {
                name: uri.to_string(),
                reason: "Table name is not valid URL".to_string(),
            })?;
        Ok(name.to_string())
    }

    fn build_id(namespace: &[String], name: &str) -> String {
        if namespace.is_empty() {
            name.to_string()
        } else {
            let mut parts = namespace.to_vec();
            parts.push(name.to_string());
            parts.join("$")
        }
    }

    /// Returns whether this native table has an installed RTE / MemWAL write spec.
    ///
    /// When `version` is `Some(v)`, checks that exact dataset version so callers
    /// validating an already-opened snapshot cannot race with concurrent `enable_rte`.
    #[doc(hidden)]
    pub async fn has_rte_spec(&self, version: Option<u64>) -> Result<bool> {
        use lance::dataset::mem_wal::DatasetMemWalExt;
        let dataset = self.dataset.get().await?;
        let checked = match version {
            Some(v) if dataset.version().version != v => {
                Arc::new(dataset.checkout_version(v).await?)
            }
            _ => dataset,
        };
        Ok(checked.mem_wal_index_details().await?.is_some())
    }

    /// Returns whether `version` is a compaction that kept every row at the
    /// same scan position.
    #[doc(hidden)]
    pub async fn compaction_keeps_row_order(&self, version: u64) -> Result<bool> {
        let dataset = self.dataset.get().await?;
        super::freshness::compaction_keeps_row_order(&dataset, version).await
    }

    pub(crate) fn is_dataset_already_exists_lance_error(err: &lance::Error) -> bool {
        if matches!(err, lance::Error::DatasetAlreadyExists { .. }) {
            return true;
        }
        // In Lance v16.0.0-beta.11+, when a local CommitHandler returns
        // `CommitError::OtherError(DatasetAlreadyExists)` after another writer
        // committed version 1 under the opposite manifest naming scheme (V1 vs V2),
        // `verify_commit_outcome` sees a scheme mismatch and wraps the handler's
        // `DatasetAlreadyExists` inside `CommitStatusUnknownError`. Unwrap only
        // when the underlying source is explicitly `DatasetAlreadyExists` so
        // genuinely ambiguous I/O failures remain `CommitStatusUnknownError`.
        if err.is_commit_status_unknown() {
            let mut source: Option<&(dyn std::error::Error + 'static)> =
                std::error::Error::source(err);
            while let Some(cur) = source {
                if let Some(lance_err) = cur.downcast_ref::<lance::Error>()
                    && matches!(lance_err, lance::Error::DatasetAlreadyExists { .. })
                {
                    return true;
                }
                source = cur.source();
            }
        }
        false
    }

    fn map_create_insert_error(name: &str, err: lance::Error) -> Error {
        if Self::is_dataset_already_exists_lance_error(&err) {
            return Error::TableAlreadyExists {
                name: name.to_string(),
            };
        }
        err.into()
    }

    /// Creates a new Table
    ///
    /// # Arguments
    ///
    /// * `uri` - The URI to the table. When namespace is not empty, the caller must
    ///   provide an explicit URI (location) rather than deriving it from the table name.
    /// * `name` The Table name
    /// * `namespace` - The namespace path. When non-empty, an explicit URI must be provided.
    /// * `batches` RecordBatch to be saved in the database.
    /// * `params` - Write parameters.
    /// * `namespace_client` - Optional namespace client for namespace operations
    /// * `pushdown_operations` - Operations to push down to the namespace server
    ///
    /// # Returns
    ///
    /// * A [NativeTable] object.
    #[allow(clippy::too_many_arguments)]
    pub async fn create(
        uri: &str,
        name: &str,
        namespace: Vec<String>,
        batches: impl StreamingWriteSource,
        write_store_wrapper: Option<Arc<dyn BackendWrapper>>,
        params: Option<WriteParams>,
        read_consistency_interval: Option<std::time::Duration>,
        namespace_client: Option<Arc<dyn LanceNamespace>>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
    ) -> Result<Self> {
        let session = params.as_ref().and_then(|p| p.session.as_deref());
        let batches = computed_columns::admit_create_source(
            batches,
            session.and_then(lance::session::Session::datafusion_session),
        )?;
        // Default params uses format v1.
        let params = params.unwrap_or(WriteParams {
            ..Default::default()
        });
        // patch the params if we have a write store wrapper
        let mut params = match write_store_wrapper.clone() {
            Some(wrapper) => params.patch_with_store_wrapper(wrapper)?,
            None => params,
        };
        if write_store_wrapper.is_none() {
            crate::database::listing_staging::maybe_attach_atomic_initial_version_commit_handler(
                uri,
                &mut params,
            )
            .await?;
        }

        let insert_builder = InsertBuilder::new(uri).with_params(&params);
        let dataset = insert_builder
            .execute_stream(batches)
            .await
            .map_err(|e| Self::map_create_insert_error(name, e))?;

        let id = Self::build_id(&namespace, name);

        Ok(Self {
            name: name.to_string(),
            namespace,
            id,
            uri: uri.to_string(),
            dataset: DatasetConsistencyWrapper::new_latest(dataset, read_consistency_interval),
            read_consistency_interval,
            namespace_client,
            pushdown_operations,
            freshness: None,
            mem_index_registry: Default::default(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create_empty(
        uri: &str,
        name: &str,
        namespace: Vec<String>,
        schema: SchemaRef,
        write_store_wrapper: Option<Arc<dyn BackendWrapper>>,
        params: Option<WriteParams>,
        read_consistency_interval: Option<std::time::Duration>,
        namespace_client: Option<Arc<dyn LanceNamespace>>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
    ) -> Result<Self> {
        let data: Box<dyn Scannable> = Box::new(RecordBatch::new_empty(schema));
        Self::create(
            uri,
            name,
            namespace,
            data,
            write_store_wrapper,
            params,
            read_consistency_interval,
            namespace_client,
            pushdown_operations,
        )
        .await
    }

    /// Creates a new Table using a namespace client for storage options.
    ///
    /// This method sets up a `StorageOptionsProvider` from the namespace client,
    /// enabling automatic credential refresh for cloud storage. The namespace
    /// is used for:
    /// 1. Setting up storage options provider for credential vending
    /// 2. Optionally enabling server-side query execution
    ///
    /// # Arguments
    ///
    /// * `namespace_client` - The namespace client to use for storage options
    /// * `uri` - The URI to the table (obtained from create_empty_table response)
    /// * `name` - The table name
    /// * `namespace` - The namespace path (e.g., vec!["parent", "child"])
    /// * `batches` - RecordBatch to be saved in the database
    /// * `write_store_wrapper` - Optional wrapper for the object store on write path
    /// * `params` - Optional write parameters
    /// * `read_consistency_interval` - Optional interval for read consistency
    /// * `pushdown_operations` - Operations to push down to the namespace server
    ///
    /// # Returns
    ///
    /// * A [NativeTable] object.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_from_namespace(
        namespace_client: Arc<dyn LanceNamespace>,
        uri: &str,
        name: &str,
        namespace: Vec<String>,
        batches: impl StreamingWriteSource,
        write_store_wrapper: Option<Arc<dyn BackendWrapper>>,
        params: Option<WriteParams>,
        read_consistency_interval: Option<std::time::Duration>,
        pushdown_operations: HashSet<NamespaceClientPushdownOperation>,
        session: Option<Arc<lance::session::Session>>,
    ) -> Result<Self> {
        let batches = computed_columns::admit_create_source(
            batches,
            session
                .as_deref()
                .and_then(lance::session::Session::datafusion_session),
        )?;
        // Build table_id from namespace + name for the storage options provider
        let mut table_id = namespace.clone();
        table_id.push(name.to_string());

        // Set up storage options provider from namespace
        let namespace_provider: Arc<dyn StorageOptionsProvider> = Arc::new(
            LanceNamespaceStorageOptionsProvider::new(namespace_client.clone(), table_id),
        );

        // Start with provided params or defaults
        let mut params = params.unwrap_or_default();

        // Set the session in write params
        if let Some(sess) = session {
            params.session = Some(sess);
        }

        // Ensure store_params exists and preserve an already-layered provider
        // from create_table, or attach the namespace provider to the caller's
        // initial options for other callers.
        let store_params = params
            .store_params
            .get_or_insert_with(StorageParams::default);
        let accessor = match store_params.storage_options_accessor.take() {
            Some(existing)
                if existing.provider().is_some()
                    && existing.initial_storage_options().is_some() =>
            {
                existing
            }
            Some(existing) => {
                let options = existing
                    .initial_storage_options()
                    .cloned()
                    .unwrap_or_default();
                let provider: Arc<dyn StorageOptionsProvider> = Arc::new(
                    LayeredStorageOptionsProvider::new(options.clone(), namespace_provider),
                );
                if options.is_empty() {
                    Arc::new(StorageOptionsAccessor::with_provider(provider))
                } else {
                    Arc::new(StorageOptionsAccessor::with_initial_and_provider(
                        options, provider,
                    ))
                }
            }
            None => Arc::new(StorageOptionsAccessor::with_provider(Arc::new(
                LayeredStorageOptionsProvider::new(HashMap::new(), namespace_provider),
            ))),
        };
        store_params.storage_options_accessor = Some(accessor);

        // Patch the params if we have a write store wrapper
        let mut params = match write_store_wrapper.clone() {
            Some(wrapper) => params.patch_with_store_wrapper(wrapper)?,
            None => params,
        };
        let uri = Self::canonicalize_namespace_table_uri(uri);
        if write_store_wrapper.is_none() {
            let staging_uri = url::Url::from_file_path(&uri)
                .map(|u| u.to_string())
                .unwrap_or_else(|_| uri.clone());
            crate::database::listing_staging::maybe_attach_atomic_initial_version_commit_handler(
                &staging_uri,
                &mut params,
            )
            .await?;
        }

        let insert_builder = InsertBuilder::new(&uri).with_params(&params);
        let dataset = insert_builder
            .execute_stream(batches)
            .await
            .map_err(|e| Self::map_create_insert_error(name, e))?;

        let id = Self::build_id(&namespace, name);

        let stored_namespace_client = (!pushdown_operations.is_empty()).then_some(namespace_client);

        Ok(Self {
            name: name.to_string(),
            namespace,
            id,
            uri,
            dataset: DatasetConsistencyWrapper::new_latest(dataset, read_consistency_interval),
            read_consistency_interval,
            namespace_client: stored_namespace_client,
            pushdown_operations,
            freshness: None,
            mem_index_registry: Default::default(),
        })
    }

    /// Merge new data into this table.
    pub async fn merge(
        &mut self,
        batches: impl RecordBatchReader + Send + 'static,
        left_on: &str,
        right_on: &str,
    ) -> Result<()> {
        let dataset = self.dataset.writable_dataset().await?;
        crate::materialized_view::ensure_not_a_view(
            &self.name,
            &dataset.schema().metadata,
            "merge into",
        )?;
        let mut dataset = (*dataset).clone();
        dataset.merge(batches, left_on, right_on).await?;
        self.dataset.update(dataset);
        Ok(())
    }

    // TODO: why are these individual methods and not some single "get_stats" method?
    pub async fn count_fragments(&self) -> Result<usize> {
        Ok(self.dataset.get().await?.count_fragments())
    }

    pub async fn count_deleted_rows(&self) -> Result<usize> {
        Ok(self.dataset.get().await?.count_deleted_rows().await?)
    }

    pub async fn num_small_files(&self, max_rows_per_group: usize) -> Result<usize> {
        Ok(self
            .dataset
            .get()
            .await?
            .num_small_files(max_rows_per_group)
            .await)
    }
    /// Check whether the table uses V2 manifest paths.
    ///
    /// See [Self::migrate_manifest_paths_v2] and [ManifestNamingScheme] for
    /// more information.
    pub async fn uses_v2_manifest_paths(&self) -> Result<bool> {
        let dataset = self.dataset.get().await?;
        Ok(dataset.manifest_location().naming_scheme == ManifestNamingScheme::V2)
    }

    /// Migrate the table to use the new manifest path scheme.
    ///
    /// This function will rename all V1 manifests to V2 manifest paths.
    /// These paths provide more efficient opening of datasets with many versions
    /// on object stores.
    ///
    /// This function is idempotent, and can be run multiple times without
    /// changing the state of the object store.
    ///
    /// However, it should not be run while other concurrent operations are happening.
    /// And it should also run until completion before resuming other operations.
    ///
    /// You can use [Self::uses_v2_manifest_paths] to check if the table is already
    /// using V2 manifest paths.
    pub async fn migrate_manifest_paths_v2(&self) -> Result<()> {
        let mut dataset = (*self.dataset.writable_dataset().await?).clone();
        dataset.migrate_manifest_paths_v2().await?;
        self.dataset.update(dataset);
        Ok(())
    }

    /// Get the table manifest
    pub async fn manifest(&self) -> Result<Manifest> {
        let dataset = self.dataset.get().await?;
        Ok(dataset.manifest().clone())
    }

    /// Update key-value pairs in config.
    pub async fn update_config(
        &self,
        upsert_values: impl IntoIterator<Item = (String, String)>,
    ) -> Result<()> {
        let upsert_values = upsert_values.into_iter().collect::<Vec<_>>();
        let mut dataset = (*self.dataset.writable_dataset().await?).clone();
        self.dataset
            .commit_and_update(async move {
                dataset.update_config(upsert_values).await?;
                Ok::<_, Error>((dataset, ()))
            })
            .await
    }

    /// Delete keys from the config
    pub async fn delete_config_keys(&self, delete_keys: &[&str]) -> Result<()> {
        let removals = delete_keys
            .iter()
            .map(|key| (key.to_string(), None::<String>))
            .collect::<Vec<_>>();
        let mut dataset = (*self.dataset.writable_dataset().await?).clone();
        self.dataset
            .commit_and_update(async move {
                dataset.update_config(removals).await?;
                Ok::<_, Error>((dataset, ()))
            })
            .await
    }

    /// Update schema metadata
    pub async fn replace_schema_metadata(
        &self,
        upsert_values: impl IntoIterator<Item = (String, String)>,
    ) -> Result<()> {
        let upsert_values = upsert_values.into_iter().collect::<Vec<_>>();
        let mut dataset = (*self.dataset.writable_dataset().await?).clone();
        self.dataset
            .commit_and_update(async move {
                dataset
                    .update_schema_metadata(upsert_values)
                    .replace()
                    .await?;
                Ok::<_, Error>((dataset, ()))
            })
            .await
    }

    /// Update field metadata
    ///
    /// # Arguments:
    /// * `new_values` - An iterator of tuples where the first element is the
    ///   field id and the second element is a hashmap of metadata key-value
    ///   pairs.
    ///
    #[deprecated(since = "0.33.1", note = "Use `update_field_metadata` instead")]
    pub async fn replace_field_metadata(
        &self,
        new_values: impl IntoIterator<Item = (u32, HashMap<String, String>)>,
    ) -> Result<()> {
        let new_values = new_values.into_iter().collect::<Vec<_>>();
        let mut dataset = (*self.dataset.writable_dataset().await?).clone();
        self.dataset
            .commit_and_update(async move {
                dataset.replace_field_metadata(new_values).await?;
                Ok::<_, Error>((dataset, ()))
            })
            .await
    }
}

pub fn validate_embedded_add(table_schema: &Schema, add: &AddDataBuilder) -> Result<()> {
    computed_columns::ensure_supported_function_metadata(table_schema)?;
    let input_schema = add.data.schema();
    computed_columns::ensure_not_written(
        table_schema,
        input_schema
            .fields()
            .iter()
            .map(|field| field.name().as_str()),
    )?;
    if add.is_overwrite() {
        computed_columns::ensure_no_foreign_declarations(input_schema.fields())?;
    }
    Ok(())
}

/// Count the rows of `dataset` that match `filter`, a canonical SQL predicate,
/// planning the filter with `options`.
pub async fn count_dataset_rows(
    dataset: &lance::Dataset,
    filter: Option<&str>,
    options: &CountRowsOptions,
) -> Result<usize> {
    query::validate_ignored_scalar_indices(dataset, &options.ignored_scalar_indices).await?;
    let Some(filter) = filter else {
        return Ok(dataset.count_rows(None).await?);
    };
    let mut scanner = dataset.scan();
    scanner
        .filter(filter)?
        .project::<String>(&[])?
        .with_row_id();
    if let Some(enabled) = options.use_scalar_index {
        scanner.use_scalar_index(enabled);
    }
    if !options.ignored_scalar_indices.is_empty() {
        scanner.with_ignored_scalar_indices(options.ignored_scalar_indices.iter().cloned());
    }
    Ok(scanner.count_rows().await? as usize)
}

#[async_trait::async_trait]
impl BaseTable for NativeTable {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    /// Lance scans fragments in order at one dataset version (`Scanner::ordered`
    /// defaults to true, and we never clear it), so repeated scans of a local
    /// handle agree. A handle that may push its query to a namespace server
    /// does not: the QueryTable request carries no order. Branch and pinned
    /// handles push down with their selectors, so they count here too.
    fn scan_order_is_deterministic(&self) -> bool {
        let may_push_down_namespace_query = self.namespace_client.is_some()
            && self
                .pushdown_operations
                .contains(&NamespaceClientPushdownOperation::QueryTable);
        !may_push_down_namespace_query
    }

    fn name(&self) -> &str {
        self.name.as_str()
    }

    fn namespace(&self) -> &[String] {
        &self.namespace
    }

    fn id(&self) -> &str {
        &self.id
    }

    async fn query_snapshot(&self) -> Result<Arc<dyn BaseTable>> {
        let snapshot = self.dataset.new_query_snapshot().await?;
        let mut table = self.with_dataset(snapshot);
        // Internal query snapshots stay Embedded: callers rely on the local
        // snapshot's exact contents and scan order across the operations
        // they coordinate, which a namespace response does not guarantee.
        table
            .pushdown_operations
            .remove(&NamespaceClientPushdownOperation::QueryTable);
        Ok(Arc::new(table))
    }

    async fn version(&self) -> Result<u64> {
        Ok(self.dataset.get().await?.version().version)
    }

    async fn delta(
        &self,
        from_version: DeltaRef,
        to_version: Option<DeltaRef>,
    ) -> Result<TableDelta> {
        let visible = self.dataset.get().await?;
        TableDelta::from_visible_snapshot(&visible, from_version, to_version).await
    }

    async fn version_transaction(&self, version: u64) -> Result<VersionTransaction> {
        let visible = self.dataset.get().await?;
        delta::read_version_transaction(&visible, version).await
    }

    async fn checkout_current(&self) -> Result<Arc<dyn BaseTable>> {
        let dataset = self
            .dataset
            .new_snapshot(self.read_consistency_interval)
            .await?;
        Ok(Arc::new(Self {
            dataset,
            ..self.clone()
        }))
    }

    async fn snapshot_at_current_version(&self) -> Result<Option<Arc<dyn BaseTable>>> {
        // A native handle can advance between requests when read consistency
        // refreshes. Hand the caller an independent pinned handle so one
        // multi-request operation sees one dataset. Like query snapshots,
        // this internal handle stays Embedded: its callers coordinate count,
        // scan order, and version against the local snapshot, which a
        // namespace response does not guarantee. (User-facing pinned
        // handles from checkout_current keep pushdown and carry their
        // version selector.)
        let snapshot = self.checkout_current().await?;
        let mut table = snapshot
            .as_any()
            .downcast_ref::<Self>()
            .expect("checkout_current returns a NativeTable")
            .clone();
        table
            .pushdown_operations
            .remove(&NamespaceClientPushdownOperation::QueryTable);
        Ok(Some(Arc::new(table)))
    }

    async fn checkout(&self, version: u64) -> Result<()> {
        self.dataset.as_time_travel(version).await
    }

    async fn checkout_as_of(&self, timestamp: DateTime<Utc>) -> Result<()> {
        self.dataset.as_of(timestamp).await
    }

    async fn checkout_tag(&self, tag: &str) -> Result<()> {
        self.dataset.as_time_travel(tag).await
    }

    async fn checkout_latest(&self) -> Result<()> {
        // Bump before resolving "latest" so that request carries the floor.
        self.bump_freshness();
        self.dataset.as_latest().await?;
        self.dataset.reload().await
    }

    async fn create_branch(
        &self,
        name: &str,
        from: lance::dataset::refs::Ref,
    ) -> Result<Arc<dyn BaseTable>> {
        Self::validate_branch_name(name, "branch name")?;
        if let lance::dataset::refs::Ref::Version(Some(from_branch), _) = &from {
            Self::validate_branch_name(from_branch, "from_ref")?;
        }
        let mut ds = (*self.dataset.get().await?).clone();
        let branch_ds = ds.create_branch(name, from, None).await?;
        self.bump_freshness();
        let dataset = dataset::DatasetConsistencyWrapper::new_latest(
            branch_ds,
            self.read_consistency_interval,
        );
        Ok(Arc::new(self.with_dataset(dataset)))
    }

    async fn checkout_branch(&self, name: &str) -> Result<Arc<dyn BaseTable>> {
        Self::validate_branch_name(name, "branch name")?;
        let branch_ds = self.dataset.get().await?.checkout_branch(name).await?;
        let dataset = dataset::DatasetConsistencyWrapper::new_latest(
            branch_ds,
            self.read_consistency_interval,
        );
        Ok(Arc::new(self.with_dataset(dataset)))
    }

    async fn checkout_branch_version(
        &self,
        name: &str,
        version: Option<u64>,
    ) -> Result<Arc<dyn BaseTable>> {
        let Some(version) = version else {
            return self.checkout_branch(name).await;
        };
        Self::validate_branch_name(name, "branch name")?;
        // Resolve (branch, version) in a single manifest read.
        let branch_ds = self
            .dataset
            .get()
            .await?
            .checkout_version((name, version))
            .await?;
        let dataset = dataset::DatasetConsistencyWrapper::new_time_travel(
            branch_ds,
            self.read_consistency_interval,
        );
        Ok(Arc::new(self.with_dataset(dataset)))
    }

    async fn list_branches(&self) -> Result<HashMap<String, BranchContents>> {
        Ok(self.dataset.get().await?.list_branches().await?)
    }

    async fn delete_branch(&self, name: &str) -> Result<()> {
        Self::validate_branch_name(name, "branch name")?;
        let mut ds = (*self.dataset.get().await?).clone();
        ds.delete_branch(name).await?;
        Ok(())
    }

    fn current_branch(&self) -> Option<String> {
        self.dataset.current_branch()
    }

    async fn list_versions(&self) -> Result<Vec<Version>> {
        Ok(self.dataset.get().await?.versions().await?)
    }

    async fn restore(&self) -> Result<()> {
        // Restore is the only write allowed in time travel mode. Validate the
        // snapshot's branch before Lance can publish any restore transaction.
        let mut dataset = self.dataset.restore_target().await?.as_ref().clone();
        dataset.restore().await?;
        // Restore moves "latest", so bump before resolving it (as RemoteTable does).
        self.bump_freshness();
        self.dataset.as_latest().await?;
        Ok(())
    }

    async fn schema(&self) -> Result<SchemaRef> {
        let lance_schema = self.dataset.get().await?.schema().clone();
        Ok(Arc::new(Schema::from(&lance_schema)))
    }

    async fn table_definition(&self) -> Result<TableDefinition> {
        let schema = self.schema().await?;
        TableDefinition::try_from_rich_schema(schema)
    }

    async fn count_rows(&self, filter: Option<Filter>) -> Result<usize> {
        use lance::dataset::mem_wal::DatasetMemWalExt;

        // With QueryTable pushdown configured, count through the namespace
        // server so the count is authorized on the handle's branch/pinned
        // snapshot. Filters that require Embedded execution fall through
        // to the dataset count below.
        let sql = match &filter {
            None => None,
            Some(Filter::Sql(sql)) => Some(crate::expr::canonicalize_sql_predicate(sql)?),
            Some(Filter::Datafusion(_)) => None,
        };
        if !matches!(filter, Some(Filter::Datafusion(_)))
            && let Some(count) =
                super::query::count_rows_via_namespace(self, sql.as_deref()).await?
        {
            return Ok(count);
        }
        let dataset = self.dataset.get().await?;
        // Queries on an RTE table return the rows that are not in the base
        // table yet, so the count has to include them too. A handle checked out
        // to a version keeps counting the base table at that version.
        if !matches!(filter, Some(Filter::Datafusion(_)))
            && self.dataset.time_travel_version().is_none()
            && let Some(details) = dataset.mem_wal_index_details().await?
        {
            let filter = sql.map(crate::query::QueryFilter::Sql);
            let count = super::query::lsm::count_lsm_rows(self, &dataset, &details, filter).await?;
            return Ok(count as usize);
        }
        match filter {
            None => Ok(dataset.count_rows(None).await?),
            Some(Filter::Sql(_)) => Ok(dataset.count_rows(sql).await?),
            Some(Filter::Datafusion(_)) => Err(Error::NotSupported {
                message: "Datafusion filters are not yet supported".to_string(),
            }),
        }
    }

    async fn count_rows_with_options(
        &self,
        filter: Option<Filter>,
        options: CountRowsOptions,
    ) -> Result<usize> {
        use lance::dataset::mem_wal::DatasetMemWalExt;

        if options.is_default() {
            return self.count_rows(filter).await;
        }
        // A namespace server cannot carry the options, so this count runs on
        // the dataset, as a query with them does.
        let sql = match &filter {
            None => None,
            Some(Filter::Sql(sql)) => Some(crate::expr::canonicalize_sql_predicate(sql)?),
            Some(Filter::Datafusion(_)) => {
                return Err(Error::NotSupported {
                    message: "Datafusion filters are not yet supported".to_string(),
                });
            }
        };
        let dataset = self.dataset.get().await?;
        // The RTE count ignores the options, as an RTE query does.
        if self.dataset.time_travel_version().is_none()
            && let Some(details) = dataset.mem_wal_index_details().await?
        {
            query::validate_ignored_scalar_indices(&dataset, &options.ignored_scalar_indices)
                .await?;
            let filter = sql.map(crate::query::QueryFilter::Sql);
            let count = query::lsm::count_lsm_rows(self, &dataset, &details, filter).await?;
            return Ok(count as usize);
        }
        count_dataset_rows(&dataset, sql.as_deref(), &options).await
    }

    async fn begin_staged_write(&self, mode: AddDataMode) -> Result<StagedWriteId> {
        staged_write::native::NativeStagedWrite::begin(self, mode).await
    }

    async fn open_staged_write(&self, id: &StagedWriteId) -> Result<()> {
        staged_write::native::NativeStagedWrite::open(self, id).await?;
        Ok(())
    }

    async fn staged_write_schema(&self, id: &StagedWriteId) -> Result<SchemaRef> {
        staged_write::native::NativeStagedWrite::open(self, id)
            .await?
            .schema()
            .await
    }

    async fn stage_add(
        &self,
        id: &StagedWriteId,
        add: AddDataBuilder,
        key: uuid::Uuid,
    ) -> Result<()> {
        staged_write::native::NativeStagedWrite::open(self, id)
            .await?
            .add(self, add, key)
            .await
    }

    async fn commit_staged_write(&self, id: &StagedWriteId) -> Result<AddResult> {
        staged_write::native::NativeStagedWrite::open(self, id)
            .await?
            .commit(self)
            .await
    }

    async fn abort_staged_write(&self, id: &StagedWriteId) -> Result<()> {
        staged_write::native::NativeStagedWrite::open(self, id)
            .await?
            .abort()
            .await
    }

    async fn add(&self, mut add: AddDataBuilder) -> Result<AddResult> {
        if let Some(client) =
            self.namespace_for_pushdown(NamespaceClientPushdownOperation::InsertIntoTable)
        {
            return self.namespace_insert(client.as_ref(), add).await;
        }
        let ds_wrapper = self.dataset.clone();
        let ds = self.dataset.writable_dataset().await?;
        crate::materialized_view::ensure_not_a_view(&self.name, &ds.schema().metadata, "add to")?;

        let table_schema = Schema::from(&ds.schema().clone());
        let table_def = TableDefinition::try_from_rich_schema(Arc::new(table_schema.clone()))?;
        validate_embedded_add(&table_schema, &add)?;

        let num_partitions = if let Some(parallelism) = add.write_parallelism {
            parallelism
        } else {
            // Peek at the first batch to estimate a good partition count for
            // write parallelism.
            let mut peeked = PeekedScannable::new(add.data);
            let n = if let Some(first_batch) = peeked.peek().await {
                let max_partitions = lance_core::utils::tokio::get_num_compute_intensive_cpus();
                estimate_write_partitions(
                    sample_batch_bytes(&first_batch),
                    first_batch.num_rows(),
                    peeked.num_rows(),
                    max_partitions,
                )
            } else {
                1
            };
            add.data = Box::new(peeked);
            n
        };

        let output = add.into_plan(&table_schema, &table_def)?;

        let mut lance_params = output.write_options.lance_write_params.unwrap_or_default();
        lance_params.mode = if output.overwrite {
            WriteMode::Overwrite
        } else {
            WriteMode::Append
        };
        if output.allow_external_blob_outside_bases {
            lance_params.allow_external_blob_outside_bases = true;
        }

        // Repartition for write parallelism if beneficial.
        let plan = if num_partitions > 1 {
            Arc::new(
                datafusion_physical_plan::repartition::RepartitionExec::try_new(
                    output.plan,
                    datafusion_physical_plan::Partitioning::RoundRobinBatch(num_partitions),
                )?,
            ) as Arc<dyn ExecutionPlan>
        } else {
            output.plan
        };

        let committed_version = Arc::new(OnceLock::new());
        let insert_exec = Arc::new(InsertExec::new_with_tracker(
            ds_wrapper,
            ds,
            plan,
            lance_params,
            output.tracker.clone(),
        ));

        let tracker_for_tasks = output.tracker.clone();
        if let Some(ref t) = tracker_for_tasks {
            t.set_total_tasks(num_partitions);
        }
        let _finish = write_progress::FinishOnDrop(output.tracker);

        // Execute all partitions in parallel. `JoinSet` owns the tasks: dropping
        // the future aborts them instead of detaching them, and an error cancels
        // the remaining partitions before the commit barrier can be reached.
        let task_ctx = Arc::new(TaskContext::default());
        let mut handles = tokio::task::JoinSet::new();
        for partition in 0..num_partitions {
            let exec = insert_exec.clone();
            let committed_version = committed_version.clone();
            let ctx = task_ctx.clone();
            let tracker = tracker_for_tasks.clone();
            // Register the partition before it is scheduled: a partition that is
            // queued but never polled still counts as an unfinished writer, so
            // completion cannot fire while it is pending.
            let guard = tracker.as_ref().map(|t| t.track_task());
            #[cfg(feature = "test-fixtures")]
            let lifecycle = datafusion::insert::commit_hook::partition_guard(&self.uri, partition);
            handles.spawn(async move {
                // Signal exit after the progress guard drops (reverse declaration order).
                #[cfg(feature = "test-fixtures")]
                let _lifecycle = lifecycle;
                let _guard = guard;
                let mut stream = exec
                    .execute_with_commit_version(partition, ctx, Some(committed_version))
                    .map_err(|e| -> Error { e.into() })?;
                while let Some(batch) = stream.next().await {
                    batch.map_err(|e| -> Error { e.into() })?;
                }
                Ok::<_, Error>(())
            });
        }
        while let Some(joined) = handles.join_next().await {
            let error = match joined {
                Ok(Ok(())) => continue,
                Ok(Err(error)) => error,
                Err(join_error) => Error::Runtime {
                    message: format!("Insert task panicked: {join_error}"),
                },
            };
            handles.shutdown().await;
            insert_exec.abort().await;
            return Err(error);
        }

        // A concurrent append or checkout may have moved the shared table handle.
        let version = committed_version
            .get()
            .copied()
            .ok_or_else(|| Error::Runtime {
                message: "insert completed without a commit version".into(),
            })?;
        self.bump_freshness();
        Ok(AddResult { version })
    }

    async fn create_index(&self, opts: IndexBuilder) -> Result<()> {
        if let Some(client) =
            self.namespace_for_pushdown(NamespaceClientPushdownOperation::CreateTableIndex)
        {
            let (dataset, request) = self.prepare_namespace_index(&opts).await?;
            return self
                .namespace_create_index(client.as_ref(), &dataset, request)
                .await;
        }
        let Some(prepared) = self.prepare_index(&opts).await? else {
            return Ok(());
        };
        self.build_index(opts, prepared).await
    }

    async fn create_index_async(&self, opts: IndexBuilder) -> Result<Job> {
        if let Some(client) =
            self.namespace_for_pushdown(NamespaceClientPushdownOperation::CreateTableIndex)
        {
            let (dataset, request) = self.prepare_namespace_index(&opts).await?;
            let table = self.clone();
            return Ok(Job::spawned(tokio::spawn(async move {
                table
                    .namespace_create_index(client.as_ref(), &dataset, request)
                    .await
            })));
        }
        // Prepare before spawning so bad input is reported by this call rather
        // than only by the job.
        let Some(prepared) = self.prepare_index(&opts).await? else {
            return Ok(Job::new_done());
        };
        let table = self.clone();
        Ok(Job::spawned(tokio::spawn(async move {
            table.build_index(opts, prepared).await
        })))
    }

    async fn drop_index(&self, index_name: &str) -> Result<()> {
        let mut dataset = (*self.dataset.writable_dataset().await?).clone();
        dataset.drop_index(index_name).await?;
        self.dataset.update(dataset.clone());
        // A writer already open keeps building index files for the dropped index
        // on every later flush unless its maintained index set is refreshed.
        // Do not wait for the outgoing memtable flush: it still holds every
        // surviving index, so dropping cannot make reads wait on flush retries.
        self.dataset
            .shard_writer()
            .refresh_maintained_indexes_no_wait(&dataset)
            .await;
        Ok(())
    }

    async fn prewarm_index(&self, index_name: &str) -> Result<()> {
        let dataset = self.dataset.get().await?;
        Ok(dataset.prewarm_index(index_name).await?)
    }

    async fn prewarm_data(&self, _columns: Option<Vec<String>>) -> Result<()> {
        Err(Error::NotSupported {
            message: DocLink::PrewarmData
                .append_to("prewarm_data is currently only supported in LanceDB Enterprise."),
        })
    }

    async fn update(&self, update: UpdateBuilder) -> Result<UpdateResult> {
        if let Some(client) =
            self.namespace_for_pushdown(NamespaceClientPushdownOperation::UpdateTable)
        {
            return self.namespace_update(client.as_ref(), update).await;
        }
        // Delegate to the submodule implementation
        let result = update::execute_update(self, update).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn create_plan(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        query::create_plan(self, query, options).await
    }

    async fn query(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
    ) -> Result<DatasetRecordBatchStream> {
        query::execute_query(self, query, options).await
    }

    async fn query_with_metadata(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
        fields: crate::query::MetadataRequest,
    ) -> Result<crate::query::QueryResult> {
        match query {
            AnyQuery::Query(_) => query::execute_with_metadata(self, query, options, fields).await,
            AnyQuery::VectorQuery(_) => {
                if query.base().pagination.is_some() {
                    return query::execute_with_metadata(self, query, options, fields).await;
                }
                if fields.total_hits != crate::query::TrackTotalHits::Off {
                    return Err(Error::metadata_unsupported(
                        "this query does not support total_hits",
                    ));
                }
                Ok(crate::query::QueryResult::from_batches(
                    query::execute_query(self, query, options).await?.into(),
                ))
            }
        }
    }

    async fn paginated_output_schema(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
    ) -> Result<SchemaRef> {
        query::paginated_output_schema(self, query, options).await
    }

    async fn analyze_plan(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
    ) -> Result<String> {
        query::analyze_query_plan(self, query, options).await
    }

    async fn take_ranges(&self, request: TakeRangesRequest) -> Result<SendableRecordBatchStream> {
        take_ranges_native(self, request).await
    }

    async fn merge_insert(
        &self,
        params: MergeInsertBuilder,
        new_data: Box<dyn Scannable>,
    ) -> Result<MergeResult> {
        if let Some(client) =
            self.namespace_for_pushdown(NamespaceClientPushdownOperation::MergeInsertIntoTable)
        {
            return self
                .namespace_merge_insert(client.as_ref(), params, new_data)
                .await;
        }
        let source_schema = new_data.schema();
        let dataset = self.dataset.writable_dataset().await?;
        crate::materialized_view::ensure_not_a_view(
            &self.name,
            &dataset.schema().metadata,
            "merge insert into",
        )?;
        computed_columns::ensure_not_written(
            &Schema::from(dataset.schema()),
            source_schema.fields().iter().map(|f| f.name().as_str()),
        )?;
        let result = merge::execute_merge_insert(self, dataset, params, new_data).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn set_unenforced_primary_key(&self, columns: &[&str]) -> Result<()> {
        primary_key::set_unenforced_primary_key(self, columns).await
    }

    async fn enable_rte(&self, spec: RTEWriteSpec) -> Result<()> {
        merge::lsm::enable_rte(self, spec).await
    }

    async fn disable_rte(&self) -> Result<()> {
        merge::lsm::disable_rte(self).await
    }

    async fn get_rte_spec(&self) -> Result<Option<RTEWriteSpec>> {
        merge::lsm::get_rte_spec(self).await
    }

    async fn close_rte_writers(&self) -> Result<()> {
        merge::lsm::close_rte_writers(self).await
    }

    async fn blob_columns(&self) -> Result<Vec<String>> {
        let schema = self.schema().await?;
        Ok(crate::blob::blob_column_names(schema.as_ref()))
    }

    async fn add_bases(&self, bases: Vec<BasePath>) -> Result<()> {
        if bases.is_empty() {
            return self.dataset.ensure_mutable();
        }
        if bases.iter().any(|base| base.path.is_empty()) {
            return Err(Error::InvalidInput {
                message: "Storage base path must not be empty".into(),
            });
        }
        let dataset = self.dataset.writable_dataset().await?;
        let updated = dataset.add_bases(bases, None).await?;
        self.dataset.update(updated);
        Ok(())
    }

    async fn list_bases(&self) -> Result<Vec<BasePath>> {
        let dataset = self.dataset.get().await?;
        Ok(dataset.manifest().base_paths.values().cloned().collect())
    }

    async fn fetch_blobs(&self, column: &str, row_ids: &[u64]) -> Result<LargeBinaryArray> {
        let dataset = self.dataset.get().await?;
        crate::blob::take_blobs_aligned(&dataset, column, row_ids).await
    }

    async fn fetch_blob_ranges(
        &self,
        column: &str,
        requests: &[BlobRangeRequest],
    ) -> Result<LargeBinaryArray> {
        let dataset = self.dataset.get().await?;
        crate::blob::take_blob_ranges_aligned(&dataset, column, requests).await
    }

    async fn fetch_blob_files(
        &self,
        column: &str,
        row_ids: &[u64],
    ) -> Result<Vec<Option<BlobFile>>> {
        let dataset = self.dataset.get().await?;
        crate::blob::take_blob_files_aligned(&dataset, column, row_ids).await
    }

    async fn take_blob_files(
        &self,
        column: &str,
        offsets: &[u64],
    ) -> Result<Vec<Option<BlobFile>>> {
        if offsets.is_empty() {
            return Ok(Vec::new());
        }
        let dataset = self.dataset.get().await?;
        crate::blob::take_blob_files_by_offsets(&dataset, column, offsets).await
    }

    async fn open_blob_file(&self, descriptor: &BlobDescriptor) -> Result<BlobFile> {
        let dataset = self.dataset.get().await?;
        crate::blob::open_native_blob_file(&dataset, descriptor).await
    }

    /// Delete rows from the table
    async fn delete(&self, predicate: Predicate<'_>) -> Result<DeleteResult> {
        if let Some(client) =
            self.namespace_for_pushdown(NamespaceClientPushdownOperation::DeleteFromTable)
        {
            return self.namespace_delete(client.as_ref(), predicate).await;
        }
        let result = delete::execute_delete(self, predicate).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn tags(&self) -> Result<Box<dyn Tags + '_>> {
        Ok(Box::new(NativeTags {
            dataset: self.dataset.clone(),
        }))
    }

    async fn optimize(&self, action: OptimizeAction) -> Result<OptimizeStats> {
        // Delegate to the submodule implementation
        optimize::execute_optimize(self, action).await
    }

    async fn add_columns(
        &self,
        transforms: NewColumnTransform,
        read_columns: Option<Vec<String>>,
    ) -> Result<AddColumnsResult> {
        let result = schema_evolution::execute_add_columns(self, transforms, read_columns).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn add_computed_columns(
        &self,
        columns: &[(String, String)],
        options: computed_columns::ComputedColumnOptions,
    ) -> Result<AddColumnsResult> {
        let result = schema_evolution::execute_declare(self, columns, options, None).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn add_computed_output_group(
        &self,
        columns: &[(String, String)],
        options: computed_columns::ComputedColumnOptions,
    ) -> Result<AddColumnsResult> {
        let group = uuid::Uuid::new_v4().to_string();
        let result =
            schema_evolution::execute_declare(self, columns, options, Some(&group)).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn add_mixed_columns(
        &self,
        columns: add_columns::MixedColumns,
    ) -> Result<AddColumnsResult> {
        let result = schema_evolution::execute_add_mixed(self, columns).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn refresh_column(&self, column: &str) -> Result<RefreshColumnResult> {
        let result = refresh::execute_refresh_column(self, column).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn refresh_column_async(
        &self,
        column: &str,
    ) -> Result<Job<crate::function::RefreshColumnResult>> {
        refresh::execute_refresh_column_async(self, column).await
    }

    async fn alter_columns(&self, alterations: &[ColumnAlteration]) -> Result<AlterColumnsResult> {
        let result = schema_evolution::execute_alter_columns(self, alterations).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn update_field_metadata(
        &self,
        updates: &[FieldMetadataUpdate],
    ) -> Result<UpdateFieldMetadataResult> {
        let result = schema_evolution::execute_update_field_metadata(self, updates).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn metadata(&self) -> Result<HashMap<String, String>> {
        let dataset = self.dataset.get().await?;
        Ok(dataset.metadata().clone())
    }

    async fn config(&self) -> Result<HashMap<String, String>> {
        let dataset = self.dataset.get().await?;
        Ok(dataset.config().clone())
    }

    async fn update_metadata(&self, update: MetadataUpdate) -> Result<HashMap<String, String>> {
        let dataset = self.dataset.writable_dataset().await?;
        crate::materialized_view::ensure_not_a_view(
            &self.name,
            &dataset.schema().metadata,
            "update metadata on",
        )?;
        let mut dataset = (*dataset).clone();
        let updated = self
            .dataset
            .commit_and_update(async move {
                let builder = dataset.update_metadata(update.metadata);
                let updated = if update.replace {
                    builder.replace().await?
                } else {
                    builder.await?
                };
                Ok::<_, Error>((dataset, updated))
            })
            .await?;
        self.bump_freshness();
        Ok(updated)
    }

    async fn update_config(&self, update: MetadataUpdate) -> Result<HashMap<String, String>> {
        let dataset = self.dataset.writable_dataset().await?;
        crate::materialized_view::ensure_not_a_view(
            &self.name,
            &dataset.schema().metadata,
            "update config on",
        )?;
        let mut dataset = (*dataset).clone();
        let updated = self
            .dataset
            .commit_and_update(async move {
                let builder = dataset.update_config(update.metadata);
                let updated = if update.replace {
                    builder.replace().await?
                } else {
                    builder.await?
                };
                Ok::<_, Error>((dataset, updated))
            })
            .await?;
        self.bump_freshness();
        Ok(updated)
    }

    async fn update_schema_metadata(
        &self,
        mut update: MetadataUpdate,
    ) -> Result<HashMap<String, String>> {
        let dataset = self.dataset.writable_dataset().await?;
        crate::materialized_view::ensure_not_a_view(
            &self.name,
            &dataset.schema().metadata,
            "update schema metadata on",
        )?;
        let mut dataset = (*dataset).clone();
        for key in [
            computed_columns::FUNCTION_BINDINGS_META_KEY,
            COLUMN_DEFINITIONS_META_KEY,
            crate::materialized_view::DEFINITION_META_KEY,
        ] {
            if update.metadata.contains_key(key) {
                return Err(Error::InvalidInput {
                    message: format!("cannot edit reserved schema metadata key '{key}'"),
                });
            }
            if update.replace
                && let Some(value) = dataset.schema().metadata.get(key)
            {
                update.metadata.insert(key.to_owned(), Some(value.clone()));
            }
        }
        let updated = self
            .dataset
            .commit_and_update(async move {
                let builder = dataset.update_schema_metadata(update.metadata);
                let updated = if update.replace {
                    builder.replace().await?
                } else {
                    builder.await?
                };
                Ok::<_, Error>((dataset, updated))
            })
            .await?;
        self.bump_freshness();
        Ok(updated)
    }

    async fn drop_columns(&self, columns: &[&str]) -> Result<DropColumnsResult> {
        let result = schema_evolution::execute_drop_columns(self, columns).await?;
        self.bump_freshness();
        Ok(result)
    }

    async fn list_indices(&self) -> Result<Vec<IndexConfig>> {
        let dataset = self.dataset.get().await?;
        let total_rows = dataset.count_rows(None).await? as u64;
        let descriptions = dataset.describe_indices(None).await?;
        let schema = dataset.schema();
        let mut indices = Vec::with_capacity(descriptions.len());
        let mut fts_loads = Vec::new();
        let mut has_external_base = false;
        for idx_desc in &descriptions {
            let Some((index_type, columns)) =
                super::index::resolve_visible_index(schema, idx_desc.as_ref())
            else {
                continue;
            };

            let segments = idx_desc.segments();
            let index_uuid = segments.first().map(|seg| seg.uuid.to_string());
            let created_at = segments.iter().filter_map(|seg| seg.created_at).min();
            let index_version = segments.first().map(|seg| seg.index_version);
            let num_indexed_rows = idx_desc.rows_indexed();

            let index_pos = indices.len();
            if index_type == crate::index::IndexType::FTS
                && let Some(segment) = segments.first()
            {
                has_external_base |= segment.base_id.is_some();
                let dataset_ref = dataset.as_ref();
                fts_loads.push(async move {
                    (index_pos, load_segment_params(dataset_ref, segment).await)
                });
            }

            indices.push(IndexConfig {
                name: idx_desc.name().to_string(),
                index_type,
                columns,
                index_uuid,
                type_url: Some(idx_desc.type_url().to_string()),
                created_at,
                num_indexed_rows: Some(num_indexed_rows),
                num_unindexed_rows: Some(total_rows.saturating_sub(num_indexed_rows)),
                size_bytes: idx_desc.total_size_bytes(),
                num_segments: Some(segments.len() as u32),
                index_version,
                index_details: idx_desc.details().ok(),
            });
        }

        if !fts_loads.is_empty() {
            // Shallow clones can reference a store with a lower limit. Keep
            // those reads serial and let each lookup handle missing files.
            let io_parallelism = if has_external_base {
                1
            } else {
                dataset.storage(None).await?.io_parallelism().max(1)
            };
            let mut stream = futures::stream::iter(fts_loads).buffered(io_parallelism);

            while let Some((index_pos, params_result)) = stream.next().await {
                let index = &mut indices[index_pos];
                // The listing itself only needs the manifest. Missing index files must
                // not hide every other index, or callers cannot find the one to repair.
                let params = match params_result {
                    Ok(params) => params,
                    Err(err) => {
                        log::warn!(
                            "Failed to read full text search configuration for index '{}': {}",
                            index.name,
                            err
                        );
                        index.index_details = None;
                        continue;
                    }
                };
                let details = serde_json::to_string(&params).map_err(|source| Error::Other {
                    message: format!(
                        "Failed to serialize full text search configuration for index '{}'",
                        index.name
                    ),
                    source: Some(Box::new(source)),
                })?;
                index.index_details = Some(details);
            }
        }
        Ok(indices)
    }

    async fn uri(&self) -> Result<String> {
        Ok(self.uri.clone())
    }

    async fn storage_options(&self) -> Option<HashMap<String, String>> {
        self.initial_storage_options().await
    }

    async fn initial_storage_options(&self) -> Option<HashMap<String, String>> {
        self.dataset
            .get()
            .await
            .ok()
            .and_then(|dataset| dataset.initial_storage_options().cloned())
    }

    async fn latest_storage_options(&self) -> Result<Option<HashMap<String, String>>> {
        let dataset = self.dataset.get().await?;
        Ok(dataset.latest_storage_options().await?.map(|o| o.0))
    }

    async fn index_stats(&self, index_name: &str) -> Result<Option<IndexStatistics>> {
        // describe_indices() reads only manifest-level metadata (no index file I/O).
        // VectorIndexDetails in the manifest carries distance_type for indices written
        // by recent Lance versions. For older datasets that didn't write those details
        // we fall back to index_statistics() for vector index types.
        let dataset = self.dataset.get().await?;

        let mut descriptions = dataset
            .describe_indices(Some(IndexCriteria::default().with_name(index_name)))
            .await?;
        let Some(description) = descriptions.pop() else {
            return Ok(None);
        };

        let index_type = crate::index::IndexType::from_description(description.as_ref());

        let is_vector = matches!(
            index_type,
            crate::index::IndexType::IvfFlat
                | crate::index::IndexType::IvfSq
                | crate::index::IndexType::IvfPq
                | crate::index::IndexType::IvfRq
                | crate::index::IndexType::IvfHnswPq
                | crate::index::IndexType::IvfHnswSq
                | crate::index::IndexType::IvfHnswFlat
        );

        // details() serializes VectorIndexDetails to JSON with an uppercase "metric_type"
        // field (e.g. "L2", "COSINE"). Parse it with a case-insensitive match.
        let distance_type = description.details().ok().and_then(|json| {
            #[derive(serde::Deserialize)]
            struct Details {
                metric_type: Option<String>,
            }
            serde_json::from_str::<Details>(&json)
                .ok()
                .and_then(|d| d.metric_type)
                .and_then(|m| match m.to_uppercase().as_str() {
                    "L2" => Some(DistanceType::L2),
                    "COSINE" => Some(DistanceType::Cosine),
                    "DOT" => Some(DistanceType::Dot),
                    "HAMMING" => Some(DistanceType::Hamming),
                    _ => None,
                })
        });

        // Older Lance datasets didn't write VectorIndexDetails, so distance_type won't
        // be in the manifest. Fall back to index_statistics() only in that case.
        if is_vector && distance_type.is_none() {
            let stats = dataset.index_statistics(index_name).await?;
            let mut stats: IndexStatisticsImpl =
                serde_json::from_str(&stats).map_err(|e| Error::InvalidInput {
                    message: format!("error deserializing index statistics: {}", e),
                })?;
            let first_index = stats.indices.pop().ok_or_else(|| Error::InvalidInput {
                message: "index statistics is empty".to_string(),
            })?;
            return Ok(Some(IndexStatistics {
                num_indexed_rows: stats.num_indexed_rows,
                num_unindexed_rows: stats.num_unindexed_rows,
                index_type,
                distance_type: first_index.metric_type,
                num_indices: stats.num_indices,
            }));
        }

        let num_indexed_rows = description.rows_indexed() as usize;
        let total_rows = dataset.count_rows(None).await?;
        let num_unindexed_rows = total_rows.saturating_sub(num_indexed_rows);
        Ok(Some(IndexStatistics {
            num_indexed_rows,
            num_unindexed_rows,
            index_type,
            distance_type,
            num_indices: Some(description.metadata().len() as u32),
        }))
    }

    /// Poll until the columns are fully indexed. Will return Error::Timeout if the columns
    /// are not fully indexed within the timeout.
    async fn wait_for_index(
        &self,
        index_names: &[&str],
        timeout: std::time::Duration,
    ) -> Result<()> {
        wait_for_index(self, index_names, timeout).await
    }

    async fn stats(&self) -> Result<TableStatistics> {
        stats::stats(self).await
    }

    async fn create_insert_exec(
        &self,
        input: Arc<dyn datafusion_physical_plan::ExecutionPlan>,
        write_params: WriteParams,
    ) -> Result<Arc<dyn datafusion_physical_plan::ExecutionPlan>> {
        let dataset = self.dataset.writable_dataset().await?;
        crate::materialized_view::ensure_not_a_view(
            &self.name,
            &dataset.schema().metadata,
            "insert into",
        )?;
        Ok(Arc::new(datafusion::insert::InsertExec::new(
            self.dataset.clone(),
            dataset,
            input,
            write_params,
        )))
    }
}
