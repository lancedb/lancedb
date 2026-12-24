// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! The database module defines the `Database` trait and related types.
//!
//! A "database" is a generic concept for something that manages tables and their metadata.
//!
//! We provide a basic implementation of a database that requires no additional infrastructure
//! and is based off listing directories in a filesystem.
//!
//! Users may want to provider their own implementations for a variety of reasons:
//!  * Tables may be arranged in a different order on the S3 filesystem
//!  * Tables may be managed by some kind of independent application (e.g. some database)
//!  * Tables may be managed by a database system (e.g. Postgres)
//!  * A custom table implementation (e.g. remote table, etc.) may be used

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use lance::dataset::{FeatureChange, ReadParams};
use lance_io::object_store::ObjectStoreParams;
use lance_namespace::LanceNamespace;
use lance_namespace::models::{
    CreateNamespaceRequest, CreateNamespaceResponse, DescribeNamespaceRequest,
    DescribeNamespaceResponse, DropNamespaceRequest, DropNamespaceResponse, ListNamespacesRequest,
    ListNamespacesResponse, ListTablesRequest, ListTablesResponse,
};
use lance_table::feature_flags::MANAGED_BLOBS_META_KEY;

use crate::data::scannable::Scannable;
use crate::docs::DocLink;
use crate::error::{Error, Result};
use crate::function::GpuClass;
use crate::graph::{PropertyGraphDefinition, PropertyGraphDescription};
use crate::job::Job;
use crate::listing::{ListingOptions, ListingPage};
use crate::materialized_view::CreateMaterializedViewRequest;
use crate::secrets::SecretInfo;
use crate::table::{BaseTable, NativeTableExt, WriteOptions};
use crate::view::ViewDescription;

pub mod listing;
pub(crate) mod listing_staging;
pub mod namespace;
pub(crate) mod read_freshness;

pub trait DatabaseOptions {
    fn serialize_into_map(&self, map: &mut HashMap<String, String>);
}

/// Returns `true` when `start_after` is strictly past every possible string
/// starting with `prefix`, so an ascending lexicographical listing can return
/// empty without querying the backend.
pub(crate) fn prefix_past_start_after(prefix: &str, start_after: Option<&str>) -> bool {
    start_after.is_some_and(|start_after| !start_after.starts_with(prefix) && start_after > prefix)
}

/// A request to list names of tables in the database (deprecated, use ListTablesRequest)
#[derive(Clone, Debug, Default)]
pub struct TableNamesRequest {
    /// The namespace path to list tables in. Empty list represents root namespace.
    pub namespace_path: Vec<String>,
    /// If present, only return names that come lexicographically after the supplied
    /// value.
    ///
    /// This can be combined with limit to implement pagination by setting this to
    /// the last table name from the previous page.
    pub start_after: Option<String>,
    /// The maximum number of table names to return
    pub limit: Option<u32>,
}

/// A request to open a table
#[derive(Clone)]
pub struct OpenTableRequest {
    pub name: String,
    /// The namespace path to open the table from. Empty list represents root namespace.
    pub namespace_path: Vec<String>,
    pub index_cache_size: Option<u32>,
    pub lance_read_params: Option<ReadParams>,
    /// Optional custom location for the table. If not provided, the database will
    /// derive a location based on its URI and the table name.
    pub location: Option<String>,
    /// Optional namespace client for server-side query execution.
    /// When set, queries will be executed on the namespace server instead of locally.
    pub namespace_client: Option<Arc<dyn LanceNamespace>>,
    /// Whether managed versioning is enabled for this table.
    /// When Some(true), the table will use namespace-managed commits instead of local commits.
    /// When None and namespace_client is provided, the value will be fetched from the namespace.
    pub managed_versioning: Option<bool>,
}

impl std::fmt::Debug for OpenTableRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenTableRequest")
            .field("name", &self.name)
            .field("namespace_path", &self.namespace_path)
            .field("index_cache_size", &self.index_cache_size)
            .field("lance_read_params", &self.lance_read_params)
            .field("location", &self.location)
            .field("namespace_client", &self.namespace_client)
            .field("managed_versioning", &self.managed_versioning)
            .finish()
    }
}

pub type TableBuilderCallback = Box<dyn FnOnce(OpenTableRequest) -> OpenTableRequest + Send>;

/// Describes what happens when creating a table and a table with
/// the same name already exists
#[derive(Default)]
pub enum CreateTableMode {
    /// If the table already exists, an error is returned
    #[default]
    Create,
    /// If the table already exists, it is opened.  Any provided data is
    /// ignored.  The function will be passed an OpenTableBuilder to customize
    /// how the table is opened
    ExistOk(TableBuilderCallback),
    /// If the table already exists, it is overwritten
    Overwrite,
}

impl CreateTableMode {
    pub fn exist_ok(
        callback: impl FnOnce(OpenTableRequest) -> OpenTableRequest + Send + 'static,
    ) -> Self {
        Self::ExistOk(Box::new(callback))
    }
}

/// A request to create a table
pub struct CreateTableRequest {
    /// The name of the new table
    pub name: String,
    /// The namespace path to create the table in. Empty list represents root namespace.
    pub namespace_path: Vec<String>,
    /// Initial data to write to the table, can be empty.
    pub data: Box<dyn Scannable>,
    /// The mode to use when creating the table
    pub mode: CreateTableMode,
    /// Options to use when writing data (only used if `data` is not None)
    pub write_options: WriteOptions,
    /// Optional custom location for the table. If not provided, the database will
    /// derive a location based on its URI and the table name.
    pub location: Option<String>,
    /// Optional namespace client for server-side query execution.
    /// When set, queries will be executed on the namespace server instead of locally.
    pub namespace_client: Option<Arc<dyn LanceNamespace>>,
    /// The edition of the new table, such as `"15"`. See
    /// [`CreateTableBuilder::edition`](crate::connection::CreateTableBuilder::edition).
    pub edition: Option<String>,
    /// Table features to enable in addition to those of the edition.
    pub features: Vec<String>,
}

impl CreateTableRequest {
    /// The edition and features that this request names, in its own fields or in its
    /// write params.
    pub(crate) fn requested_features(&self) -> Result<FeatureChange> {
        let in_params = self
            .write_options
            .lance_write_params
            .as_ref()
            .map(|params| &params.features)
            .filter(|features| !features.is_empty());
        if self.edition.is_none() && self.features.is_empty() {
            return Ok(in_params.cloned().unwrap_or_default());
        }
        if in_params.is_some() {
            return Err(Error::InvalidInput {
                message:
                    "Set the edition and features on the request or in its write params, not both"
                        .to_string(),
            });
        }
        let none: &[String] = &[];
        Ok(FeatureChange::parse(
            self.edition.as_deref(),
            &self.features,
            none,
        )?)
    }

    pub fn new(name: String, data: Box<dyn Scannable>) -> Self {
        Self {
            name,
            namespace_path: vec![],
            data,
            mode: CreateTableMode::default(),
            write_options: WriteOptions::default(),
            location: None,
            namespace_client: None,
            edition: None,
            features: Vec::new(),
        }
    }
}

/// Request to clone a table from a source table.
///
/// A shallow clone creates a new table that shares the underlying data files
/// with the source table but has its own independent manifest. A deep clone
/// copies the data, deletion, index, and managed blob files into an
/// independent table.
#[derive(Clone, Debug)]
pub struct CloneTableRequest {
    /// Preserve an existing target rather than returning a duplicate-name error.
    pub exist_ok: bool,
    /// The name of the target table to create
    pub target_table_name: String,
    /// The namespace path for the target table. Empty list represents root namespace.
    pub target_namespace_path: Vec<String>,
    /// The URI of the source table to clone from.
    pub source_uri: String,
    /// Optional version of the source table to clone.
    pub source_version: Option<u64>,
    /// Optional tag of the source table to clone.
    pub source_tag: Option<String>,
    /// Whether to perform a shallow clone (true) or deep clone (false). Defaults to true.
    pub is_shallow: bool,
    /// Optional namespace client for managed versioning support.
    /// When set, enables the commit handler to track table versions through the namespace.
    pub namespace_client: Option<Arc<dyn LanceNamespace>>,
}

// The pinned Lance version copies MemWAL compaction progress but starts the
// clone's writers at generation one. New writes could silently disappear.
async fn checked_clone_version(source: &lance::Dataset) -> Result<lance::dataset::refs::Ref> {
    use lance::dataset::mem_wal::DatasetMemWalExt;
    if source.mem_wal_index_details().await?.is_some() {
        return Err(crate::error::Error::NotSupported {
            message: "Cloning an RTE-enabled source snapshot is not supported".into(),
        });
    }
    // Do not resolve a mutable tag again after checking its snapshot.
    Ok(lance::dataset::refs::Ref::Version(
        source.manifest().branch.clone(),
        Some(source.version().version),
    ))
}

impl CloneTableRequest {
    pub fn new(target_table_name: String, source_uri: String) -> Self {
        Self {
            exist_ok: false,
            target_table_name,
            target_namespace_path: vec![],
            source_uri,
            source_version: None,
            source_tag: None,
            is_shallow: true,
            namespace_client: None,
        }
    }
}

/// A request to start a SQL statement on a LanceDB Enterprise database.
#[derive(Clone, Debug)]
pub struct ExecuteQueryRequest {
    /// The SQL text.
    pub query: String,
    /// The namespace unqualified table names resolve in. Empty is `public`,
    /// the SQL name of the root namespace.
    pub default_namespace_path: Vec<String>,
    /// Values for the statement's placeholders, as a single-row batch.
    ///
    /// Column `i` binds `$<i + 1>`, and a column whose name is not a number
    /// also binds `$<name>`. See
    /// [`ExecuteQueryAsyncBuilder::parameters`](crate::connection::ExecuteQueryAsyncBuilder::parameters).
    pub parameters: Option<RecordBatch>,
    /// Execution limits and cancellation behavior for this statement.
    pub options: crate::sql::QueryOptions,
}

impl ExecuteQueryRequest {
    pub fn new(query: impl Into<String>) -> Self {
        Self {
            query: query.into(),
            default_namespace_path: vec!["public".to_string()],
            parameters: None,
            options: Default::default(),
        }
    }
}

/// How long until a change is reflected from one Table instance to another
///
/// Tables are always internally consistent.  If a write method is called on
/// a table instance it will be immediately visible in that same table instance.
pub enum ReadConsistency {
    /// Changes will not be automatically propagated until the checkout_latest
    /// method is called on the target table
    Manual,
    /// Changes will be propagated automatically within the given duration
    Eventual(Duration),
    /// Changes are immediately visible in target tables
    Strong,
}

/// Registry lifecycle states accepted when filtering jobs.
#[derive(Clone, Copy, Debug, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobListState {
    /// A job that has not reached a terminal state.
    InProgress,
    /// A job that completed successfully.
    Succeeded,
    /// A job that failed.
    Failed,
    /// A job that was canceled.
    Canceled,
    /// A job that exceeded its timeout.
    TimedOut,
}

/// Server-side filters applied before job pagination.
///
/// Continuation tokens must be resumed with the same filters. Creation times
/// are Unix timestamps in milliseconds; the lower bound is inclusive and the
/// upper bound is exclusive.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct JobListFilter {
    /// Table name within `namespace_path`, including all its branches; absent means all tables.
    pub table: Option<String>,
    /// Namespace of `table`; requires a table name.
    pub namespace_path: Vec<String>,
    /// Registry state, such as `in_progress`, `succeeded`, or `failed`.
    /// These are server states, rather than the labels in [`JobInfo::state`].
    pub state: Option<JobListState>,
    /// Include jobs of any of these types; empty means all types.
    pub job_types: Vec<String>,
    /// Inclusive creation-time lower bound.
    pub created_at_gte_millis: Option<i64>,
    /// Exclusive creation-time upper bound.
    pub created_at_lt_millis: Option<i64>,
}

/// A row from [`Database::list_jobs`]: one server-side job (index build,
/// compaction, column refresh, ...).
#[derive(Debug, Clone)]
pub struct JobInfo {
    /// The job id -- what [`Database::open_job`] and
    /// [`Database::cancel_job`] accept.
    pub job_id: String,
    /// The table the job runs against, without URI or namespace.
    pub table: String,
    pub job_type: String,
    /// Lifecycle state: "running", "finished", "failed", or "cancelled".
    pub state: String,
    /// When the job was created, in milliseconds since the epoch.
    pub created_at_millis: i64,
    /// Terminal timestamp, in milliseconds since the epoch; unknown on older servers.
    pub completed_at_millis: Option<i64>,
    /// Creation-to-completion wall time, including queueing and pauses.
    /// Absent for unfinished jobs or when the server cannot establish the duration.
    pub duration_millis: Option<i64>,
    /// Columns affected by this job. Empty when unavailable or not column-scoped.
    pub columns: Vec<String>,
    /// Pinned Function catalog name, with namespace segments joined by `$`.
    /// Present for computed column refreshes when supplied by the server.
    pub function_name: Option<String>,
    /// Pinned Function version, when supplied by the server.
    pub function_version: Option<String>,
    /// Durable failure summary; absent when unavailable or the job did not fail.
    pub failure: Option<crate::error::JobFailure>,
    /// Latest progress sample for a job type that reports structured progress.
    pub progress: Option<serde_json::Value>,
    /// Coarse server-derived phase, including phases introduced by newer
    /// servers.
    pub phase: Option<String>,
    /// Whether an operator has parked this job.
    pub paused: bool,
}

impl JobInfo {
    /// A flat progress mapping for list callers. Lifecycle and pause metadata
    /// remain available when a job type or older server has no counters.
    pub fn progress_snapshot(&self) -> serde_json::Value {
        let mut snapshot = serde_json::Map::new();
        snapshot.insert("job_type".to_string(), self.job_type.clone().into());
        snapshot.insert("state".to_string(), self.state.clone().into());
        snapshot.insert("creation_ms".to_string(), self.created_at_millis.into());
        snapshot.insert("paused".to_string(), self.paused.into());
        if let Some(phase) = &self.phase {
            snapshot.insert("phase".to_string(), phase.clone().into());
        }
        if let Some(serde_json::Value::Object(progress)) = &self.progress {
            for (key, value) in progress {
                snapshot.insert(key.clone(), value.clone());
            }
        }
        serde_json::Value::Object(snapshot)
    }
}

/// The server-side record behind a [`crate::job::Job`] handle: lifecycle
/// state plus the job-type-specific specification and result.
#[derive(Debug, Clone)]
pub struct JobDescription {
    pub job_id: String,
    /// Exact selected attempt when job_id is a durable operation handle.
    pub attempt_job_id: Option<String>,
    /// Root identity shared by the explicit retry lineage, when reported.
    pub operation_id: Option<String>,
    /// One-based attempt ordinal, when reported.
    pub attempt: Option<u32>,
    /// Immediate predecessor attempt, when reported.
    pub retry_of: Option<String>,
    /// Detailed state before folding it into legacy client labels.
    pub lifecycle_state: Option<crate::job::JobState>,
    /// Pinned source snapshot, when reported.
    pub source_table_version: Option<u64>,
    /// Most recent execution's fencing token, when reported.
    pub execution_epoch: Option<i64>,
    pub job_type: String,
    /// Lifecycle state: "running", "finished", "failed", or "cancelled".
    pub state: String,
    /// When the job was created, in milliseconds since the epoch.
    pub creation_ms: i64,
    /// Latest progress sample for a job type that reports structured progress.
    pub progress: Option<serde_json::Value>,
    /// Coarse server-derived phase, including phases introduced by newer
    /// servers.
    pub phase: Option<String>,
    /// Why this job is queued before execution. Absent once work can start.
    pub queue_reason: Option<String>,
    /// Maintenance job this queued job is waiting for, if any.
    pub waiting_for_job_id: Option<String>,
    /// When the job was paused, if it is.
    pub paused_at_millis: Option<i64>,
    /// The job-type-specific specification. Null when the server omits it.
    pub spec: serde_json::Value,
    /// The job-type-specific terminal result, for job types that define one.
    /// `None` until the job succeeds, so a job that never terminates reports
    /// its progress through [`crate::job::Job::events`] instead.
    pub result: Option<serde_json::Value>,
    /// Why the job failed, when the job is failed and the server reports a
    /// reason.
    pub failure: Option<crate::error::JobFailure>,
}

impl JobDescription {
    /// A flat, job-type-neutral progress snapshot for SDK callers.
    ///
    /// Lifecycle metadata is always available. Queue metadata and structured
    /// progress fields are included when supplied by the server; older servers
    /// simply omit those fields.
    pub fn progress_snapshot(&self) -> serde_json::Value {
        let mut snapshot = serde_json::Map::new();
        snapshot.insert("job_type".to_string(), self.job_type.clone().into());
        snapshot.insert("state".to_string(), self.state.clone().into());
        snapshot.insert("creation_ms".to_string(), self.creation_ms.into());
        if let Some(phase) = &self.phase {
            snapshot.insert("phase".to_string(), phase.clone().into());
        }
        if let Some(queue_reason) = &self.queue_reason {
            snapshot.insert("queue_reason".to_string(), queue_reason.clone().into());
        }
        if let Some(waiting_for_job_id) = &self.waiting_for_job_id {
            snapshot.insert(
                "waiting_for_job_id".to_string(),
                waiting_for_job_id.clone().into(),
            );
        }
        snapshot.insert("paused".to_string(), self.paused_at_millis.is_some().into());
        if let Some(paused_at_millis) = self.paused_at_millis {
            snapshot.insert("paused_at_millis".to_string(), paused_at_millis.into());
        }
        if let Some(serde_json::Value::Object(progress)) = &self.progress {
            for (key, value) in progress {
                snapshot.insert(key.clone(), value.clone());
            }
        }
        if let Some(operation_id) = &self.operation_id {
            snapshot.insert("operation_id".to_string(), operation_id.clone().into());
        }
        snapshot.insert("job_id".to_string(), self.job_id.clone().into());
        if let Some(attempt_job_id) = &self.attempt_job_id {
            snapshot.insert("attempt_job_id".to_string(), attempt_job_id.clone().into());
        }
        if let Some(attempt) = self.attempt {
            snapshot.insert("attempt".to_string(), attempt.into());
        }
        if let Some(retry_of) = &self.retry_of {
            snapshot.insert("retry_of".to_string(), retry_of.clone().into());
        }
        if let Some(state) = &self.lifecycle_state {
            snapshot.insert("lifecycle_state".to_string(), state.as_str().into());
        }
        if let Some(version) = self.source_table_version {
            snapshot.insert("source_table_version".to_string(), version.into());
        }
        if let Some(epoch) = self.execution_epoch {
            snapshot.insert("execution_epoch".to_string(), epoch.into());
        }
        serde_json::Value::Object(snapshot)
    }
}

/// The server's answer to a pause request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PauseJobStatus {
    /// The pause was accepted; workers drain and the job stays parked.
    Pausing,
    /// The job was already paused, so a repeated pause changed nothing.
    AlreadyPaused,
    /// The job is finalizing its results and cannot be parked right now.
    /// The commit is the short tail of a long job; retry shortly.
    Committing,
}

/// The server's answer to a resume request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResumeJobStatus {
    /// The job re-entered the queue and will run again.
    Resumed,
    /// The pause's worker drain is not confirmed yet; retry shortly.
    StillPausing,
    /// The job was not paused, so there was nothing to resume.
    NotPaused,
}

fn job_op_not_supported<T>(what: &str) -> Result<T> {
    Err(crate::error::Error::NotSupported {
        message: DocLink::Jobs.append_to(format!("{what} is not supported by this database")),
    })
}

fn materialized_view_op_not_supported<T>(what: &str) -> Result<T> {
    Err(crate::error::Error::NotSupported {
        message: DocLink::MaterializedViews
            .append_to(format!("{what} is not supported by this database")),
    })
}

fn function_catalog_not_supported<T>() -> Result<T> {
    Err(crate::error::Error::NotSupported {
        message: DocLink::Functions
            .append_to("Function catalog operations are not supported by this database"),
    })
}

fn gpu_class_catalog_not_supported<T>() -> Result<T> {
    Err(crate::error::Error::NotSupported {
        message: DocLink::GpuClasses
            .append_to("GPU class discovery is supported only by LanceDB Enterprise"),
    })
}

fn secret_catalog_not_supported<T>() -> Result<T> {
    Err(crate::error::Error::NotSupported {
        message: DocLink::Secrets.append_to("Secret operations are not supported by this database"),
    })
}

fn view_ops_not_supported<T>() -> Result<T> {
    Err(crate::error::Error::NotSupported {
        message: DocLink::Views.append_to("View operations are not supported by this database"),
    })
}

fn property_graph_ops_not_supported<T>() -> Result<T> {
    Err(crate::error::Error::NotSupported {
        message: "Property graph operations are not supported by this database".to_string(),
    })
}

fn sql_not_supported<T>() -> Result<T> {
    Err(crate::error::Error::NotSupported {
        message: DocLink::Sql.append_to("SQL is not supported by this database"),
    })
}

/// The `Database` trait defines the interface for database implementations.
///
/// A database is responsible for managing tables and their metadata.
#[async_trait::async_trait]
pub trait Database:
    Send + Sync + std::any::Any + std::fmt::Debug + std::fmt::Display + 'static
{
    /// Get the uri of the database
    fn uri(&self) -> &str;
    /// Return the connection's shared Lance session, if any.
    fn session(&self) -> Option<Arc<lance::session::Session>> {
        None
    }
    /// Get the read consistency of the database
    async fn read_consistency(&self) -> Result<ReadConsistency>;
    /// List immediate child namespace names in the given namespace
    async fn list_namespaces(
        &self,
        request: ListNamespacesRequest,
    ) -> Result<ListNamespacesResponse>;
    /// Create a new namespace
    async fn create_namespace(
        &self,
        request: CreateNamespaceRequest,
    ) -> Result<CreateNamespaceResponse>;
    /// Drop a namespace
    async fn drop_namespace(&self, request: DropNamespaceRequest) -> Result<DropNamespaceResponse>;
    /// Describe a namespace (get its properties)
    async fn describe_namespace(
        &self,
        request: DescribeNamespaceRequest,
    ) -> Result<DescribeNamespaceResponse>;
    /// List the names of tables in the database
    ///
    /// # Deprecated
    /// Use `list_tables` instead for pagination support
    #[deprecated(note = "Use list_tables instead")]
    async fn table_names(&self, request: TableNamesRequest) -> Result<Vec<String>>;
    /// List the names of tables in the database, optionally filtering to names
    /// starting with `prefix`.
    ///
    /// An empty prefix (`Some("")`) is treated the same as `None`.
    #[allow(deprecated)]
    async fn table_names_with_prefix(
        &self,
        request: TableNamesRequest,
        prefix: Option<&str>,
    ) -> Result<Vec<String>> {
        let Some(prefix) = prefix.filter(|p| !p.is_empty()) else {
            return self.table_names(request).await;
        };
        if request.limit == Some(0)
            || prefix_past_start_after(prefix, request.start_after.as_deref())
        {
            return Ok(Vec::new());
        }
        let limit = request.limit;
        let mut names = self
            .table_names(TableNamesRequest {
                limit: None,
                ..request
            })
            .await?;
        names.retain(|name| name.starts_with(prefix));
        if let Some(limit) = limit {
            names.truncate(limit as usize);
        }
        Ok(names)
    }
    /// List tables in the database with pagination support
    async fn list_tables(&self, request: ListTablesRequest) -> Result<ListTablesResponse>;
    /// Create a table in the database
    async fn create_table(&self, request: CreateTableRequest) -> Result<Arc<dyn BaseTable>>;
    /// Clone a table in the database.
    ///
    /// Creates a shallow clone of the source table, sharing underlying data files
    /// but with an independent manifest. Both tables can evolve separately after cloning.
    ///
    /// See [`CloneTableRequest`] for detailed documentation and examples.
    async fn clone_table(&self, request: CloneTableRequest) -> Result<Arc<dyn BaseTable>>;
    /// Submit a Function creation job that builds an image and registers it
    /// in `namespace_path`.
    async fn create_function_async(
        &self,
        _request: crate::function::FunctionRegistrationRequest,
        _namespace_path: &[String],
    ) -> Result<crate::job::Job<crate::function::FunctionVersion>> {
        function_catalog_not_supported()
    }
    /// Submit a Function creation job with a result stability declaration.
    #[doc(hidden)]
    async fn create_function_async_with_result_stability(
        &self,
        request: crate::function::FunctionRegistrationRequest,
        namespace_path: &[String],
        result_stability: Option<crate::function::FunctionResultStability>,
    ) -> Result<crate::job::Job<crate::function::FunctionVersion>> {
        if result_stability.is_some() {
            return function_catalog_not_supported();
        }
        self.create_function_async(request, namespace_path).await
    }

    /// Submit a Function creation job with optional version settings.
    async fn create_function_async_with_options(
        &self,
        request: crate::function::FunctionRegistrationRequest,
        namespace_path: &[String],
        options: crate::function::FunctionRegistrationOptions,
    ) -> Result<crate::job::Job<crate::function::FunctionVersion>> {
        if options.error_classification.is_some() {
            return function_catalog_not_supported();
        }
        self.create_function_async_with_result_stability(
            request,
            namespace_path,
            options.result_stability,
        )
        .await
    }

    #[doc(hidden)]
    async fn create_checkout_function_async(
        &self,
        _request: crate::function::FunctionRegistrationRequest,
        _namespace_path: &[String],
        _options: crate::function::FunctionRegistrationOptions,
        _checkout: crate::function::FunctionCheckoutLock,
    ) -> Result<crate::job::Job<crate::function::FunctionVersion>> {
        function_catalog_not_supported()
    }

    /// List the operator-configured GPU classes available to Function workers.
    async fn list_gpu_classes(&self) -> Result<Vec<GpuClass>> {
        gpu_class_catalog_not_supported()
    }

    /// Read the responding remote server's build identity.
    async fn server_info(&self) -> Result<crate::server_info::ServerInfo> {
        Err(crate::Error::NotSupported {
            message: "Server build discovery requires a remote LanceDB connection".into(),
        })
    }
    /// Create a materialized view through a remote catalog and return its
    /// initial-population job. Local connections use the native declaration
    /// path directly.
    #[doc(hidden)]
    async fn create_materialized_view_async(
        &self,
        _request: CreateMaterializedViewRequest,
    ) -> Result<Job> {
        materialized_view_op_not_supported("remote materialized-view creation")
    }
    /// Drop a materialized view through its resource endpoint and return its
    /// cleanup job. Local connections validate the view and use table drop.
    #[doc(hidden)]
    async fn drop_materialized_view_async(
        &self,
        _name: &str,
        _namespace_path: &[String],
    ) -> Result<Job> {
        materialized_view_op_not_supported("remote materialized-view drop")
    }
    /// Fetch one page of materialized-view names in a namespace.
    /// Local backends filter a page of table names, so an empty result may
    /// still have a continuation token.
    #[doc(hidden)]
    async fn list_materialized_views(
        &self,
        namespace_path: &[String],
        options: ListingOptions,
    ) -> Result<ListingPage<String>> {
        let response = self
            .list_tables(ListTablesRequest {
                id: Some(namespace_path.to_vec()),
                page_token: options.page_token,
                limit: options.page_limit.map(|limit| limit as i32),
                ..Default::default()
            })
            .await?;
        let mut names = Vec::new();
        for name in response.tables {
            let Ok(table) = self
                .open_table(OpenTableRequest {
                    name: name.clone(),
                    namespace_path: namespace_path.to_vec(),
                    index_cache_size: None,
                    lance_read_params: None,
                    location: None,
                    namespace_client: None,
                    managed_versioning: None,
                })
                .await
            else {
                continue;
            };
            let schema = table.schema().await?;
            if crate::materialized_view::read_definition(schema.metadata())?.is_some() {
                names.push(name);
            }
        }

        Ok(ListingPage {
            items: names,
            page_token: response.page_token,
        })
    }
    /// Look up one exact immutable Function version.
    async fn get_function(
        &self,
        _name: &str,
        _version: &str,
        _namespace_path: &[String],
    ) -> Result<crate::function::FunctionVersion> {
        function_catalog_not_supported()
    }
    /// Look up the latest currently visible immutable Function version.
    async fn get_function_latest(
        &self,
        _name: &str,
        _namespace_path: &[String],
    ) -> Result<crate::function::FunctionVersion> {
        function_catalog_not_supported()
    }
    /// Fetch one page of published immutable Function versions in one namespace.
    async fn list_functions(
        &self,
        _namespace_path: &[String],
        _options: ListingOptions,
    ) -> Result<ListingPage<crate::function::FunctionVersion>> {
        function_catalog_not_supported()
    }
    /// Remove the current Function name binding, retaining the object history.
    async fn drop_function(
        &self,
        _name: &str,
        _version: &str,
        _namespace_path: &[String],
    ) -> Result<bool> {
        function_catalog_not_supported()
    }
    /// Drop a Function binding and return its completion handle.
    /// SQL backends return a query job confirming catalog removal; physical
    /// cleanup continues separately.
    async fn drop_function_async(
        &self,
        name: &str,
        version: &str,
        namespace_path: &[String],
    ) -> Result<(bool, crate::job::Job)> {
        let dropped = self.drop_function(name, version, namespace_path).await?;
        Ok((dropped, crate::job::Job::new_done()))
    }
    /// Internal bridge for the Python binding to preserve the public bool API
    /// while making advisory SQL warnings available to the wrapper.
    #[doc(hidden)]
    async fn drop_function_with_warnings(
        &self,
        name: &str,
        version: &str,
        namespace_path: &[String],
    ) -> Result<(bool, Vec<String>)> {
        let dropped = self.drop_function(name, version, namespace_path).await?;
        Ok((dropped, Vec::new()))
    }
    /// Create a database-owned storage integration in a namespace.
    async fn create_storage_integration(
        &self,
        _name: &str,
        _request: crate::storage_integration::CreateStorageIntegrationRequest,
        _namespace_path: &[String],
    ) -> Result<crate::storage_integration::StorageIntegrationInfo> {
        secret_catalog_not_supported()
    }
    /// Describe a database-owned storage integration.
    async fn describe_storage_integration(
        &self,
        _name: &str,
        _namespace_path: &[String],
    ) -> Result<crate::storage_integration::StorageIntegrationInfo> {
        secret_catalog_not_supported()
    }
    /// List one namespace of storage integrations.
    async fn list_storage_integrations(
        &self,
        _namespace_path: &[String],
        _options: ListingOptions,
    ) -> Result<ListingPage<String>> {
        secret_catalog_not_supported()
    }
    /// Drop a database-owned storage integration.
    async fn drop_storage_integration(
        &self,
        _name: &str,
        _namespace_path: &[String],
    ) -> Result<()> {
        secret_catalog_not_supported()
    }

    /// Create a named Secret in this database. If the name is taken, fail unless
    /// `exist_ok` is true, in which case the stored value is left unchanged.
    async fn create_secret(
        &self,
        _name: &str,
        _value: &str,
        _namespace_path: &[String],
        _exist_ok: bool,
    ) -> Result<()> {
        secret_catalog_not_supported()
    }
    /// Replace the credential behind an existing Secret. Fails if it does not
    /// exist. Every Function bound to it resolves the new value from its next
    /// execution, with no new Function version.
    async fn alter_secret(
        &self,
        _name: &str,
        _value: &str,
        _namespace_path: &[String],
    ) -> Result<()> {
        secret_catalog_not_supported()
    }
    /// Fetch one page of Secret names in this database.
    ///
    /// Names only. No API path returns a stored credential, by construction
    /// rather than by policy.
    async fn list_secrets(
        &self,
        _namespace_path: &[String],
        _options: ListingOptions,
    ) -> Result<ListingPage<String>> {
        secret_catalog_not_supported()
    }
    /// Drop a Secret. Functions bound to it fail at their next job, which is
    /// the revocation path.
    async fn drop_secret(&self, _name: &str, _namespace_path: &[String]) -> Result<()> {
        secret_catalog_not_supported()
    }
    /// What the database records about one Secret: its name and timestamps,
    /// never its value.
    async fn describe_secret(&self, _name: &str, _namespace_path: &[String]) -> Result<SecretInfo> {
        secret_catalog_not_supported()
    }
    /// Create a view from a defining query. The query is planned once, by the
    /// database, so one that cannot be planned is refused now rather than at
    /// the first read.
    async fn create_view(
        &self,
        _name: &str,
        _query: &str,
        _namespace_path: &[String],
        _exist_ok: bool,
    ) -> Result<ViewDescription> {
        view_ops_not_supported()
    }
    /// What the database records about one view: its defining query and the
    /// schema that query resolved to.
    async fn describe_view(
        &self,
        _name: &str,
        _namespace_path: &[String],
    ) -> Result<ViewDescription> {
        view_ops_not_supported()
    }
    /// Drop a view and wait for its definition to be deleted. Its sources are
    /// untouched -- a view holds no rows of its own.
    async fn drop_view(&self, _name: &str, _namespace_path: &[String]) -> Result<()> {
        view_ops_not_supported()
    }
    /// Drop a view and return the job deleting its definition, without waiting.
    #[doc(hidden)]
    async fn drop_view_async(&self, _name: &str, _namespace_path: &[String]) -> Result<Job> {
        view_ops_not_supported()
    }
    /// Fetch one page of view names in one namespace.
    async fn list_views(
        &self,
        _namespace_path: &[String],
        _options: ListingOptions,
    ) -> Result<ListingPage<String>> {
        view_ops_not_supported()
    }
    /// Create a property graph over tables in its namespace. The tables are
    /// checked against the definition, and each table's properties resolved,
    /// once, by the database, so a definition they cannot satisfy is refused
    /// now rather than at the first query.
    async fn create_property_graph(
        &self,
        _name: &str,
        _definition: &PropertyGraphDefinition,
        _namespace_path: &[String],
    ) -> Result<PropertyGraphDescription> {
        property_graph_ops_not_supported()
    }
    /// What the database records about one property graph: its node and edge
    /// tables, with the properties create resolved.
    async fn describe_property_graph(
        &self,
        _name: &str,
        _namespace_path: &[String],
    ) -> Result<PropertyGraphDescription> {
        property_graph_ops_not_supported()
    }
    /// Drop a property graph and wait for its definition to be deleted. The
    /// tables it reads are untouched.
    async fn drop_property_graph(&self, _name: &str, _namespace_path: &[String]) -> Result<()> {
        property_graph_ops_not_supported()
    }
    /// Drop a property graph and return the job deleting its definition,
    /// without waiting.
    #[doc(hidden)]
    async fn drop_property_graph_async(
        &self,
        _name: &str,
        _namespace_path: &[String],
    ) -> Result<Job> {
        property_graph_ops_not_supported()
    }
    /// Fetch one page of property graph names in one namespace.
    async fn list_property_graphs(
        &self,
        _namespace_path: &[String],
        _options: ListingOptions,
    ) -> Result<ListingPage<String>> {
        property_graph_ops_not_supported()
    }
    /// Open a job by id, returning a handle with its record already
    /// populated. Fails with [`crate::Error::JobNotFound`] when the server has
    /// no such job.
    async fn open_job(&self, _job_id: &str) -> Result<crate::job::Job> {
        job_op_not_supported("open_job")
    }
    /// Fetch one page of server-side jobs across the database's tables.
    async fn list_jobs(&self, _options: ListingOptions) -> Result<ListingPage<JobInfo>> {
        job_op_not_supported("list_jobs")
    }
    /// Fetch one page of jobs matching server-side filters.
    async fn list_jobs_filtered(
        &self,
        _filter: JobListFilter,
        _options: ListingOptions,
    ) -> Result<ListingPage<JobInfo>> {
        job_op_not_supported("list_jobs_filtered")
    }
    /// Request cancellation of a job by id. Returns true if the server
    /// accepted the cancellation, false if no such job exists. Cancelling an
    /// already-terminal job is a no-op success.
    async fn cancel_job(&self, _job_id: &str) -> Result<bool> {
        job_op_not_supported("cancel_job")
    }
    /// Pause a job by id. The job's workers drain and it stays parked until
    /// resumed; see [`PauseJobStatus`] for the outcomes.
    async fn pause_job(&self, _job_id: &str) -> Result<PauseJobStatus> {
        job_op_not_supported("pause_job")
    }
    /// Resume a paused job by id. It re-enters the queue and its workers pick
    /// their work back up from checkpoints; see [`ResumeJobStatus`].
    async fn resume_job(&self, _job_id: &str) -> Result<ResumeJobStatus> {
        job_op_not_supported("resume_job")
    }
    /// Establish the SQL transport without executing a statement.
    async fn check_sql_connection(&self) -> Result<()> {
        sql_not_supported()
    }
    /// Start executing a SQL statement on a LanceDB Enterprise database.
    async fn execute_query_async(
        &self,
        _request: ExecuteQueryRequest,
    ) -> Result<crate::sql::Query> {
        sql_not_supported()
    }
    /// Describe a submitted SQL query by its connection-scoped id.
    async fn describe_query(&self, _query_id: uuid::Uuid) -> Result<crate::sql::QueryDescription> {
        sql_not_supported()
    }
    /// Open a table in the database
    async fn open_table(&self, request: OpenTableRequest) -> Result<Arc<dyn BaseTable>>;
    /// Open a table with explicit external base storage grants.
    ///
    /// Implementations that do not support explicit base grants reject
    /// non-empty `base_store_params` with [`Error::NotSupported`] and delegate
    /// empty grants to [`Self::open_table`].
    async fn open_table_with_base_store_params(
        &self,
        request: OpenTableRequest,
        base_store_params: HashMap<String, ObjectStoreParams>,
    ) -> Result<Arc<dyn BaseTable>> {
        if !base_store_params.is_empty() {
            return Err(crate::Error::NotSupported {
                message: "base_store_params is not supported by this database implementation"
                    .to_string(),
            });
        }
        self.open_table(request).await
    }
    /// Open a table directly at an optional `(branch, version)` snapshot with
    /// explicit external base storage grants.
    ///
    /// The default implementation opens via [`Self::open_table`] or
    /// [`Self::open_table_with_base_store_params`] and checks out the requested
    /// branch/version. Local and namespace backends override this to resolve
    /// the target snapshot on initial load without touching `main`.
    async fn open_table_at_snapshot(
        &self,
        request: OpenTableRequest,
        base_store_params: HashMap<String, ObjectStoreParams>,
        branch: Option<String>,
        version: Option<u64>,
    ) -> Result<Arc<dyn BaseTable>> {
        let table = if base_store_params.is_empty() {
            self.open_table(request).await?
        } else {
            self.open_table_with_base_store_params(request, base_store_params)
                .await?
        };
        match branch {
            Some(branch) => table.checkout_branch_version(&branch, version).await,
            None => {
                if let Some(version) = version {
                    table.checkout(version).await?;
                }
                Ok(table)
            }
        }
    }
    /// Rename a table in the database
    async fn rename_table(
        &self,
        cur_name: &str,
        new_name: &str,
        cur_namespace_path: &[String],
        new_namespace_path: &[String],
    ) -> Result<()>;
    /// Drop a table in the database
    async fn drop_table(&self, name: &str, namespace_path: &[String]) -> Result<()>;
    /// Start dropping a table and return a handle to the cleanup job.
    ///
    /// Backends without asynchronous cleanup complete the drop before
    /// returning an already-finished job.
    async fn drop_table_async(
        &self,
        name: &str,
        namespace_path: &[String],
    ) -> Result<crate::job::Job> {
        self.drop_table(name, namespace_path).await?;
        Ok(crate::job::Job::new_done())
    }
    /// Drop all tables in the database
    async fn drop_all_tables(&self, namespace_path: &[String]) -> Result<()>;
    fn as_any(&self) -> &dyn std::any::Any;

    /// Get the equivalent namespace client of this database
    /// For LanceNamespaceDatabase, it is the underlying LanceNamespace.
    /// For ListingDatabase, it is the equivalent DirectoryNamespace.
    /// For RemoteDatabase, it is the equivalent RestNamespace.
    async fn namespace_client(&self) -> Result<Arc<dyn LanceNamespace>>;

    /// Get the configuration for constructing an equivalent namespace client.
    /// Returns (impl_type, properties) where:
    /// - impl_type: "dir" for DirectoryNamespace, "rest" for RestNamespace
    /// - properties: configuration properties for the namespace
    ///
    /// This is useful for Python bindings where we want to return a Python
    /// namespace object rather than a Rust trait object.
    async fn namespace_client_config(&self) -> Result<(String, HashMap<String, String>)>;
}

/// Inherit the committed Managed Blob policy when an exist-ok request omits it.
fn inherit_managed_blob_policy<'a>(requested: &'a Schema, existing: &Schema) -> Cow<'a, Schema> {
    if let (None, Some(policy)) = (
        requested.metadata().get(MANAGED_BLOBS_META_KEY),
        existing.metadata().get(MANAGED_BLOBS_META_KEY),
    ) {
        let mut schema = requested.clone();
        schema
            .metadata
            .insert(MANAGED_BLOBS_META_KEY.to_owned(), policy.clone());
        Cow::Owned(schema)
    } else {
        Cow::Borrowed(requested)
    }
}

/// Opening an existing table does not change its features, so refuse a create in
/// `exist_ok` mode that asks for one the table lacks.
async fn ensure_existing_has_features(
    table: &Arc<dyn BaseTable>,
    requested: &FeatureChange,
) -> Result<()> {
    if requested.is_empty() {
        return Ok(());
    }
    let operation = format!("Creating table '{}', which already exists,", table.name());
    let Some(table) = table.as_native() else {
        return Err(Error::NotSupported {
            message: format!("{operation} cannot check its features"),
        });
    };
    let dataset = table.dataset.get().await?;
    let features = dataset.features();
    let wanted: Vec<_> = requested.apply((*features).clone())?.known().collect();
    Ok(features.ensure_enabled(&wanted, operation)?)
}

/// Build base-store grants for idempotent `create_table(..., exist_ok=True)` retries.
///
/// Preserves explicit caller `base_store_params` (including parent-prefix grants) and
/// authorizes any cross-authority `initial_bases` requested by the caller without adding
/// empty bindings for same-authority bases (which use primary / `base_<id>.*` options).
pub(crate) fn exist_ok_base_store_params(
    table_uri: &str,
    storage_options: Option<&HashMap<String, String>>,
    write_params: Option<&lance::dataset::WriteParams>,
) -> HashMap<String, ObjectStoreParams> {
    let Some(write_params) = write_params else {
        return HashMap::new();
    };
    let mut grants = write_params.base_store_params.clone().unwrap_or_default();
    let Some(initial_bases) = write_params.initial_bases.as_ref() else {
        return grants;
    };
    for base in initial_bases {
        if base.path.is_empty() {
            continue;
        }
        if grants.contains_key(&base.path)
            || grants.keys().any(|prefix| {
                lance_io::object_store::storage_prefix_match(prefix, &base.path)
                    .ok()
                    .flatten()
                    .is_some()
            })
        {
            continue;
        }
        if lance_io::object_store::is_same_registered_base_authority(
            table_uri,
            storage_options,
            &base.path,
        )
        .unwrap_or(false)
        {
            continue;
        }
        grants.insert(base.path.clone(), ObjectStoreParams::default());
    }
    grants
}
