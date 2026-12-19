// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

pub mod blobs;
mod cleanup;
pub mod insert;
mod ipc_stream;
mod optimize;
#[cfg(test)]
mod pagination_tests;
mod prewarm;
#[cfg(test)]
mod profile_tests;
mod receipt;
#[cfg(test)]
mod staged_write_tests;
#[cfg(test)]
mod write_tests;

use self::insert::{RemoteWriteExec, WriteOp};
use self::receipt::JobReceipt;
use super::client::RequestResultExt;
use super::client::{HttpSend, RestfulLanceDbClient, Sender};
use super::db::ServerVersion;
use super::sql::SqlClient;
use super::{ARROW_FILE_CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE, extract_job_id};
use crate::blob::BlobFile;
#[cfg(test)]
use crate::data::scannable::RecordBatchReaderScannable;
use crate::data::scannable::{PeekedScannable, Scannable, estimate_write_partitions};
use crate::error::{HttpErrorSource, RemoteErrorMetadata};
use crate::expr::expr_to_sql_string;
use crate::index::IndexStatistics;
use crate::index::scalar::{FtsQuery, Operator};
use crate::index::waiter::{MAX_WAIT, wait_for_any_index, wait_for_index};
use crate::job::{FunctionProfile, FunctionProfileOptions, Job};
use crate::materialized_view::{MaterializedViewInfo, RefreshMaterializedViewResult};
use crate::query::wal_fusion::PkFusionMemory; // WAL-PK-FUSION: delete.
use crate::query::{QueryFilter, QueryRequest, Select, ValidatedPagination, VectorQueryRequest};
use crate::remote::job::RemoteJob;
use crate::table::AddColumnsResult;
use crate::table::AddResult;
use crate::table::BranchDiff;
use crate::table::CherryPickResult;
use crate::table::DeleteResult;
use crate::table::DropColumnsResult;
use crate::table::MergeResult;
use crate::table::RTEStats;
use crate::table::RTEWriteSpec;
use crate::table::Tags;
use crate::table::UpdateResult;
use crate::table::checkpoint::{CheckpointRequest, CheckpointStats};
use crate::table::merge::MergeFilter;
use crate::table::primary_key;
use crate::table::query::create_multi_vector_plan;
use crate::table::rte_stats::GetRTEStatsResponse;
use crate::table::write_progress::FinishOnDrop;
use crate::table::{
    AlterColumnsResult, FieldMetadataUpdate, FunctionColumnStatus, RefreshColumnResult,
    UpdateFieldMetadataResult,
};
use crate::table::{AnyQuery, Filter, Predicate, PreprocessingOutput, TableStatistics};
use crate::utils::background_cache::BackgroundCache;
use crate::utils::{
    MaxBatchLengthStream, TimeoutStream, public_fts_field_path_by_id, resolve_arrow_field_path,
    resolve_arrow_fts_field_path, validate_fts_field,
};
use crate::{DistanceType, Error};
use crate::{
    error::Result,
    index::{AutoIndex, Index, IndexBuilder, IndexConfig},
    query::{AnalyzePlanDistributedMetrics, QueryExecutionOptions},
    table::{
        AddDataBuilder, AddDataMode, BaseTable, OptimizeAction, OptimizeStats, StagedWriteId,
        TableDefinition, UpdateBuilder, merge::MergeInsertBuilder,
    },
};
#[cfg(test)]
use arrow_array::RecordBatchReader;
use arrow_array::{LargeBinaryArray, RecordBatch};
use arrow_ipc::reader::FileReader;
use arrow_schema::{DataType, SchemaRef};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use datafusion_common::DataFusionError;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{ExecutionPlan, RecordBatchStream, SendableRecordBatchStream};
use futures::{StreamExt, TryStreamExt};
use http::header::{ACCEPT, CONTENT_TYPE};
use http::{HeaderMap, HeaderName, StatusCode};
use lance::arrow::json::{JsonDataType, JsonSchema};
use lance::dataset::refs::TagContents;
use lance::dataset::scanner::DatasetRecordBatchStream;
use lance::dataset::{ColumnAlteration, NewColumnTransform, Version, WriteParams};
use lance_core::datatypes::Schema as LanceSchema;
use lance_datafusion::exec::{OneShotExec, execute_plan};
use reqwest::{RequestBuilder, Response};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::io::Cursor;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use tokio::sync::RwLock;

const REQUEST_TIMEOUT_HEADER: HeaderName = HeaderName::from_static("x-request-timeout-ms");
const MIN_VERSION_HEADER: HeaderName = HeaderName::from_static("x-lancedb-min-version");
const MIN_TIMESTAMP_HEADER: HeaderName = HeaderName::from_static("x-lancedb-min-timestamp");
const MIN_READ_VERSION_HEADER: HeaderName = HeaderName::from_static("x-lancedb-min-read-version");
const VERSION_HEADER: HeaderName = HeaderName::from_static("x-lancedb-version");
const QUERY_SNAPSHOT_HEADER: &str = "x-lancedb-query-snapshot";
const PAGINATION_VERSION_HEADER: HeaderName =
    HeaderName::from_static("x-lancedb-pagination-version");
const NEXT_PAGE_TOKEN_HEADER: HeaderName = HeaderName::from_static("x-lancedb-next-page-token");

/// Encode an index name as one safe path segment.
fn encode_index_name(name: &str) -> Result<Cow<'_, str>> {
    // Percent-encoding preserves dot segments, which URL parsing would normalize
    // into another route. All other name characters are safe after encoding.
    if matches!(name, "" | "." | "..") {
        return Err(Error::InvalidInput {
            message: format!("Illegal index name '{name}' in remote route."),
        });
    }
    Ok(urlencoding::encode(name))
}

fn default_index_name_candidates(canonical_column: &str) -> Vec<String> {
    let mut candidates = vec![format!("{canonical_column}_idx")];
    if let Ok(parts) = lance_core::datatypes::parse_field_path(canonical_column) {
        let unquoted = format!("{}_idx", parts.join("."));
        if unquoted != candidates[0] {
            candidates.push(unquoted);
        }
    }
    candidates
}

fn valid_query_snapshot_identity(value: &str) -> bool {
    value.strip_prefix("v1:").is_some_and(|digest| {
        digest.len() == 64
            && digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

fn check_query_snapshot_response(
    expected: Option<&str>,
    response: &reqwest::Response,
) -> Result<()> {
    if let Some(expected) = expected
        && response
            .headers()
            .get(QUERY_SNAPSHOT_HEADER)
            .and_then(|value| value.to_str().ok())
            != Some(expected)
    {
        return Err(Error::NotSupported { message: "Blob response did not verify the query snapshot identity; upgrade every serving node".into() });
    }
    Ok(())
}

const QUERY_VERSION_HEADER: HeaderName = HeaderName::from_static("x-lancedb-query-version");

fn query_response_snapshot(headers: &HeaderMap) -> (Option<u64>, Option<&str>) {
    let version = headers
        .get(&QUERY_VERSION_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|version| *version > 0);
    let identity = headers
        .get(QUERY_SNAPSHOT_HEADER)
        .and_then(|value| value.to_str().ok())
        .filter(|value| valid_query_snapshot_identity(value));
    (version, identity)
}

/// Asks for stream framing, which is decoded as it arrives. Servers that do not
/// stream query results ignore this and answer with file framing.
const QUERY_ACCEPT: &str =
    "application/vnd.apache.arrow.stream, application/vnd.apache.arrow.file;q=0.9";
const METRIC_TYPE_KEY: &str = "metric_type";
const INDEX_TYPE_KEY: &str = "index_type";
const SCHEMA_CACHE_TTL: Duration = Duration::from_secs(30);
const SCHEMA_CACHE_REFRESH_WINDOW: Duration = Duration::from_secs(5);
const SCHEMA_SELECTOR_CHANGED: &str = "table selector changed while fetching schema";

fn fts_query_requires_document_granularity_support(query: &FtsQuery) -> bool {
    match query {
        // Combined-fields queries do not expose a document granularity option.
        FtsQuery::CombinedFields(_) => false,
        FtsQuery::Match(query) => query
            .document_granularity
            .is_some_and(|granularity| granularity.is_list_element()),
        FtsQuery::Phrase(query) => query
            .document_granularity
            .is_some_and(|granularity| granularity.is_list_element()),
        FtsQuery::Boost(query) => {
            fts_query_requires_document_granularity_support(&query.positive)
                || fts_query_requires_document_granularity_support(&query.negative)
        }
        FtsQuery::MultiMatch(query) => query.match_queries.iter().any(|query| {
            query
                .document_granularity
                .is_some_and(|granularity| granularity.is_list_element())
        }),
        FtsQuery::Boolean(query) => query
            .must
            .iter()
            .chain(&query.should)
            .chain(&query.must_not)
            .any(fts_query_requires_document_granularity_support),
    }
}

fn contains_combined_fields(query: &FtsQuery) -> bool {
    match query {
        FtsQuery::CombinedFields(_) => true,
        FtsQuery::Boost(query) => {
            contains_combined_fields(&query.positive) || contains_combined_fields(&query.negative)
        }
        FtsQuery::Boolean(query) => query
            .must
            .iter()
            .chain(&query.should)
            .chain(&query.must_not)
            .any(contains_combined_fields),
        FtsQuery::Match(_) | FtsQuery::MultiMatch(_) | FtsQuery::Phrase(_) => false,
    }
}

/// Per-table state driving the freshness headers (`x-lancedb-min-version`,
/// `x-lancedb-min-timestamp`, and `x-lancedb-min-read-version`) sent on table
/// requests.
#[derive(Debug, Default, Clone, Copy)]
struct FreshnessState {
    /// Identifies the handle timeline that produced this state. Explicit
    /// checkout operations advance the generation so responses from older
    /// in-flight requests cannot repopulate the new timeline's constraints.
    generation: u64,
    /// Exact-version, tag, and snapshot handles must not carry latest-timeline
    /// constraints. Their request body already selects the precise version.
    pinned: bool,
    /// Provides read-your-write within a single handle: writes that return a
    /// version update this, and reads send it as `x-lancedb-min-version`.
    min_version: Option<u64>,
    /// Highest committed dataset version advertised by a successful table
    /// response on this handle. Later requests send it as
    /// `x-lancedb-min-read-version` so a load-balanced query
    /// node whose cache is behind this version must refresh before serving,
    /// giving monotonic reads across nodes regardless of which one the load
    /// balancer routes to. Unlike write result bodies, this is sourced only
    /// from the server's committed dataset-version response header or other
    /// typed dataset-version fields, so WAL entry ids cannot enter it.
    min_read_version: Option<u64>,
    /// Wall-clock time captured at the last [`BaseTable::checkout_latest`]
    /// call. Subsequent reads send
    /// `max(baseline, now - read_consistency_interval)` as
    /// `x-lancedb-min-timestamp`.
    ///
    /// Without this, `checkout_latest()` would have no effect on subsequent
    /// reads when `read_consistency_interval` is unset (the default): a
    /// server-side cache could still serve a snapshot older than the moment
    /// the user explicitly asked for "latest". The baseline forces the
    /// server to skip any cache entry older than the checkout time, so the
    /// `checkout_latest()` signal is preserved across reads on the same
    /// handle regardless of the configured consistency interval.
    checkout_baseline: Option<SystemTime>,
}

/// Snapshot of the headers that should be attached to a single table request.
#[derive(Debug, Default, Clone, Copy)]
struct FreshnessHeaders {
    generation: u64,
    min_version: Option<u64>,
    min_timestamp: Option<SystemTime>,
    min_read_version: Option<u64>,
}

#[derive(Debug, Default, Clone, Copy)]
struct ReadSnapshot {
    version: Option<u64>,
    freshness_state: FreshnessState,
    freshness: FreshnessHeaders,
}

impl FreshnessHeaders {
    fn apply(self, mut request: RequestBuilder) -> RequestBuilder {
        if let Some(v) = self.min_version {
            request = request.header(MIN_VERSION_HEADER, v.to_string());
        }
        // SystemTime can be pre-epoch or exceed Chrono's range. Omit an unrepresentable floor.
        if let Some(dt) = self
            .min_timestamp
            .and_then(|ts| ts.duration_since(SystemTime::UNIX_EPOCH).ok())
            .and_then(|d| {
                chrono::DateTime::from_timestamp(d.as_secs().try_into().ok()?, d.subsec_nanos())
            })
        {
            request = request.header(MIN_TIMESTAMP_HEADER, dt.to_rfc3339());
        }
        if let Some(v) = self.min_read_version {
            request = request.header(MIN_READ_VERSION_HEADER, v.to_string());
        }
        request
    }

    fn observe_version(self, freshness: &Mutex<FreshnessState>, version: u64) {
        track_read_version_for_generation(freshness, self.generation, version);
    }

    pub(super) fn observe_write_version(self, freshness: &Mutex<FreshnessState>, version: u64) {
        if version == 0 {
            return;
        }
        self.update_if_current(freshness, |state| {
            state.min_version = Some(state.min_version.map_or(version, |v| v.max(version)));
        });
    }

    fn observe_headers(
        self,
        freshness: &Mutex<FreshnessState>,
        headers: &reqwest::header::HeaderMap,
    ) {
        if let Some(version) = headers
            .get(&VERSION_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
        {
            self.observe_version(freshness, version);
        }
    }

    fn update_if_current(
        self,
        freshness: &Mutex<FreshnessState>,
        update: impl FnOnce(&mut FreshnessState),
    ) {
        let mut state = freshness.lock().unwrap();
        if state.generation == self.generation {
            update(&mut state);
        }
    }

    fn is_current(self, freshness: &Mutex<FreshnessState>) -> bool {
        freshness.lock().unwrap().generation == self.generation
    }
}

fn track_read_version(freshness: &Mutex<FreshnessState>, version: u64) {
    if version == 0 {
        return;
    }
    let mut state = freshness.lock().unwrap();
    state.min_read_version = Some(state.min_read_version.map_or(version, |v| v.max(version)));
}

fn track_read_version_for_generation(
    freshness: &Mutex<FreshnessState>,
    generation: u64,
    version: u64,
) {
    if version == 0 {
        return;
    }
    let mut state = freshness.lock().unwrap();
    if state.generation == generation {
        state.min_read_version = Some(state.min_read_version.map_or(version, |v| v.max(version)));
    }
}

/// A backfill job whose successful wait establishes a read-freshness
/// baseline on the submitting handle, so a later read cannot be served
/// from a cache older than the completed fill. A handle pinned by checkout
/// at completion keeps its time-travel view instead.
struct FreshnessJob<S: HttpSend> {
    inner: RemoteJob<S>,
    freshness: Arc<Mutex<FreshnessState>>,
    version: Arc<RwLock<Option<u64>>>,
    tracked_result: TrackedJobResult,
    freshness_request: FreshnessHeaders,
}

#[derive(Clone, Copy)]
enum TrackedJobResult {
    None,
    RefreshColumn,
    RefreshColumns,
}

#[async_trait]
impl<S: HttpSend> crate::job::JobHandle for FreshnessJob<S> {
    fn id(&self) -> Option<&str> {
        crate::job::JobHandle::id(&self.inner)
    }

    async fn status(&self) -> Result<String> {
        crate::job::JobHandle::status(&self.inner).await
    }

    async fn describe(&self) -> Result<crate::database::JobDescription> {
        crate::job::JobHandle::describe(&self.inner).await
    }

    async fn timeline(&self) -> Result<serde_json::Value> {
        crate::job::JobHandle::timeline(&self.inner).await
    }

    async fn stack(&self, worker_id: &str) -> Result<serde_json::Value> {
        crate::job::JobHandle::stack(&self.inner, worker_id).await
    }

    async fn capture_profile(
        &self,
        worker_id: &str,
        options: FunctionProfileOptions,
    ) -> Result<FunctionProfile> {
        crate::job::JobHandle::capture_profile(&self.inner, worker_id, options).await
    }

    async fn profile_status(&self, profile_id: &str) -> Result<FunctionProfile> {
        crate::job::JobHandle::profile_status(&self.inner, profile_id).await
    }

    async fn profile_artifact(&self, profile_id: &str) -> Result<serde_json::Value> {
        crate::job::JobHandle::profile_artifact(&self.inner, profile_id).await
    }

    async fn events(
        &self,
        request: crate::job::JobEventsRequest,
    ) -> Result<Vec<arrow_array::RecordBatch>> {
        crate::job::JobHandle::events(&self.inner, request).await
    }

    async fn stats(&self) -> Result<Option<String>> {
        crate::job::JobHandle::stats(&self.inner).await
    }

    async fn wait(&self) -> Result<crate::job::TerminalResult> {
        self.wait_for_terminal(None, false).await
    }

    async fn wait_with_progress(
        &self,
        progress: Option<crate::job::JobProgressCallback>,
    ) -> Result<crate::job::TerminalResult> {
        self.wait_for_terminal(progress, true).await
    }

    async fn wait_with_observer(
        &self,
        observer: crate::job::JobProgressCallback,
    ) -> Result<crate::job::TerminalResult> {
        self.wait_for_terminal(Some(observer), false).await
    }

    async fn cancel(&self) -> Result<()> {
        crate::job::JobHandle::cancel(&self.inner).await
    }

    async fn retry(&self) -> Result<Box<dyn crate::job::JobHandle>> {
        Ok(Box::new(Self {
            inner: self.inner.retry_attempt().await?,
            freshness: self.freshness.clone(),
            version: self.version.clone(),
            tracked_result: self.tracked_result,
            freshness_request: self.freshness_request,
        }))
    }
}

impl<S: HttpSend> FreshnessJob<S> {
    async fn wait_for_terminal(
        &self,
        observer: Option<crate::job::JobProgressCallback>,
        reports_progress: bool,
    ) -> Result<crate::job::TerminalResult> {
        let result = if reports_progress {
            crate::job::JobHandle::wait_with_progress(&self.inner, observer).await?
        } else {
            self.inner.wait_for_completion(observer).await?
        };
        let version = self.version.read().await;
        if version.is_none() {
            let result_version = match self.tracked_result {
                TrackedJobResult::None => None,
                TrackedJobResult::RefreshColumn => result.value().and_then(|value| {
                    serde_json::from_value::<crate::function::RefreshColumnResult>(value.clone())
                        .ok()
                        .map(|result| {
                            result
                                .published_version
                                .map_or(result.source_version, |version| {
                                    version.max(result.source_version)
                                })
                        })
                }),
                TrackedJobResult::RefreshColumns => result
                    .value()
                    .and_then(|value| value.get("published_version"))
                    .and_then(serde_json::Value::as_u64),
            }
            .filter(|version| *version != 0);
            if let Some(version) = result_version {
                self.freshness_request
                    .observe_version(&self.freshness, version);
            } else {
                self.freshness_request
                    .update_if_current(&self.freshness, |state| {
                        state.checkout_baseline = Some(SystemTime::now());
                    });
            }
        }
        Ok(result)
    }
}

/// A registry-backed materialized-view refresh. Registry completion is only
/// the first half of `wait`; the submitting handle still has to observe the
/// committed table version before reporting the typed refresh result.
struct MaterializedViewRefreshJob<S: HttpSend> {
    inner: RemoteJob<S>,
    client: RestfulLanceDbClient<S>,
    db_name: String,
    name: String,
    namespace: Vec<String>,
    identifier: String,
    server_version: ServerVersion,
    sql_client: Option<SqlClient>,
    freshness: Arc<Mutex<FreshnessState>>,
    freshness_request: FreshnessHeaders,
}

#[async_trait]
impl<S: HttpSend> crate::job::JobHandle for MaterializedViewRefreshJob<S> {
    fn id(&self) -> Option<&str> {
        crate::job::JobHandle::id(&self.inner)
    }

    async fn status(&self) -> Result<String> {
        crate::job::JobHandle::status(&self.inner).await
    }

    async fn describe(&self) -> Result<crate::database::JobDescription> {
        crate::job::JobHandle::describe(&self.inner).await
    }

    async fn timeline(&self) -> Result<serde_json::Value> {
        crate::job::JobHandle::timeline(&self.inner).await
    }

    async fn stack(&self, worker_id: &str) -> Result<serde_json::Value> {
        crate::job::JobHandle::stack(&self.inner, worker_id).await
    }

    async fn capture_profile(
        &self,
        worker_id: &str,
        options: FunctionProfileOptions,
    ) -> Result<FunctionProfile> {
        crate::job::JobHandle::capture_profile(&self.inner, worker_id, options).await
    }

    async fn profile_status(&self, profile_id: &str) -> Result<FunctionProfile> {
        crate::job::JobHandle::profile_status(&self.inner, profile_id).await
    }

    async fn profile_artifact(&self, profile_id: &str) -> Result<serde_json::Value> {
        crate::job::JobHandle::profile_artifact(&self.inner, profile_id).await
    }

    async fn events(
        &self,
        request: crate::job::JobEventsRequest,
    ) -> Result<Vec<arrow_array::RecordBatch>> {
        crate::job::JobHandle::events(&self.inner, request).await
    }

    async fn stats(&self) -> Result<Option<String>> {
        crate::job::JobHandle::stats(&self.inner).await
    }

    async fn wait(&self) -> Result<crate::job::TerminalResult> {
        crate::job::JobHandle::wait_with_progress(self, None).await
    }

    async fn wait_with_progress(
        &self,
        progress: Option<crate::job::JobProgressCallback>,
    ) -> Result<crate::job::TerminalResult> {
        let result = crate::job::JobHandle::wait_with_progress(&self.inner, progress).await?;
        let table = RemoteTable::new_with_sql_client(
            self.client.clone(),
            self.db_name.clone(),
            self.name.clone(),
            self.namespace.clone(),
            self.identifier.clone(),
            self.server_version.clone(),
            self.sql_client.clone(),
        );
        table.checkout_latest().await?;
        let version = table.version().await?;
        self.freshness_request
            .observe_version(&self.freshness, version);
        let refresh = RefreshMaterializedViewResult {
            mode: None,
            rows_written: None,
            source_version: None,
            version,
        };
        let value = serde_json::to_value(refresh).map_err(|error| Error::Runtime {
            message: format!("failed to encode materialized-view refresh result: {error}"),
        })?;
        Ok(result.with_value(value))
    }

    async fn cancel(&self) -> Result<()> {
        crate::job::JobHandle::cancel(&self.inner).await
    }
}

fn compute_min_timestamp(
    state: &FreshnessState,
    interval: Option<Duration>,
    now: SystemTime,
) -> Option<SystemTime> {
    let interval_based = match interval {
        None => None,
        Some(d) if d.is_zero() => Some(now),
        Some(d) => now.checked_sub(d).filter(|t| *t >= SystemTime::UNIX_EPOCH),
    };
    match (interval_based, state.checkout_baseline) {
        (None, None) => None,
        (Some(t), None) | (None, Some(t)) => Some(t),
        (Some(a), Some(b)) => Some(a.max(b)),
    }
}

fn quote_sql_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn quote_sql_string(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn freshness_headers_snapshot(
    freshness: &Mutex<FreshnessState>,
    interval: Option<Duration>,
) -> FreshnessHeaders {
    freshness_state_snapshot(freshness, interval).1
}

fn freshness_state_snapshot(
    freshness: &Mutex<FreshnessState>,
    interval: Option<Duration>,
) -> (FreshnessState, FreshnessHeaders) {
    let state = *freshness.lock().unwrap();
    if state.pinned {
        return (
            state,
            FreshnessHeaders {
                generation: state.generation,
                ..FreshnessHeaders::default()
            },
        );
    }
    (
        state,
        FreshnessHeaders {
            generation: state.generation,
            min_version: state.min_version,
            min_timestamp: compute_min_timestamp(&state, interval, SystemTime::now()),
            min_read_version: state.min_read_version,
        },
    )
}

/// Normalize a branch selector: trim whitespace and treat `""` or `"main"` as
/// the (absent) main branch, matching the server's convention.
fn normalize_branch(branch: Option<String>) -> Option<String> {
    branch
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty() && value != "main")
}

pub struct RemoteTags<'a, S: HttpSend = Sender> {
    inner: &'a RemoteTable<S>,
}

#[async_trait]
impl<S: HttpSend + 'static> Tags for RemoteTags<'_, S> {
    async fn list(&self) -> Result<HashMap<String, TagContents>> {
        let request = self
            .inner
            .client
            .post(&format!("/v1/table/{}/tags/list/", self.inner.identifier));
        let (request_id, response) = self.inner.send_unfenced(request, true).await?;
        let response = self
            .inner
            .check_table_response(&request_id, response)
            .await?;

        match response.text().await {
            Ok(body) => {
                // Explicitly tell serde_json what type we want to deserialize into
                let tags_map: HashMap<String, TagContents> =
                    serde_json::from_str(&body).map_err(|e| Error::Http {
                        source: format!("Failed to parse tags list: {}", e).into(),
                        request_id,
                        status_code: None,
                    })?;

                Ok(tags_map)
            }
            Err(err) => {
                let status_code = err.status();
                Err(Error::Http {
                    source: Box::new(err),
                    request_id,
                    status_code,
                })
            }
        }
    }

    async fn get_version(&self, tag: &str) -> Result<u64> {
        let request = self.inner.client.post(&format!(
            "/v1/table/{}/tags/version/",
            self.inner.identifier
        ));
        self.inner
            .resolve_tag_version_with_request(tag, request, false)
            .await
    }

    async fn create(&mut self, tag: &str, version: u64) -> Result<()> {
        let mut body = serde_json::json!({
            "tag": tag,
            "version": version
        });
        self.inner.apply_branch_body(&mut body);
        let request = self
            .inner
            .client
            .post(&format!("/v1/table/{}/tags/create/", self.inner.identifier))
            .json(&body);

        let (request_id, response) = self.inner.send(request, true).await?;
        self.inner
            .check_table_response(&request_id, response)
            .await?;
        Ok(())
    }

    async fn delete(&mut self, tag: &str) -> Result<()> {
        let request = self
            .inner
            .client
            .post(&format!("/v1/table/{}/tags/delete/", self.inner.identifier))
            .json(&serde_json::json!({ "tag": tag }));

        let (request_id, response) = self.inner.send_unfenced(request, true).await?;
        self.inner
            .check_table_response(&request_id, response)
            .await?;
        Ok(())
    }

    async fn update(&mut self, tag: &str, version: u64) -> Result<()> {
        let mut body = serde_json::json!({
            "tag": tag,
            "version": version
        });
        self.inner.apply_branch_body(&mut body);
        let request = self
            .inner
            .client
            .post(&format!("/v1/table/{}/tags/update/", self.inner.identifier))
            .json(&body);

        let (request_id, response) = self.inner.send(request, true).await?;
        self.inner
            .check_table_response(&request_id, response)
            .await?;
        Ok(())
    }
}

pub struct RemoteTable<S: HttpSend = Sender> {
    client: RestfulLanceDbClient<S>,
    db_name: String,
    name: String,
    namespace: Vec<String>,
    identifier: String,
    server_version: ServerVersion,
    sql_client: Option<SqlClient>,

    version: Arc<RwLock<Option<u64>>>,
    location: RwLock<Option<String>>,
    schema_cache: BackgroundCache<SchemaRef, Error>,
    // Only a successful describe can opt into the batched range protocol.
    blob_ranges_supported: Arc<AtomicBool>,
    // Only a successful describe can opt into presigned direct Blob reads.
    blob_locations_supported: Arc<AtomicBool>,
    blob_metadata_retry_at: Arc<Mutex<Option<tokio::time::Instant>>>,
    // WAL-PK-FUSION: delete, with its initializers below.
    wal_pk_fusion: PkFusionMemory,
    freshness: Arc<Mutex<FreshnessState>>,
    /// The branch this handle is scoped to, or `None` for the main branch.
    /// Stamped onto every branch-accepting request so reads and writes resolve
    /// on the branch's own version chain rather than main's.
    branch: Option<String>,
    expected_query_snapshot: Option<String>,
}

impl<S: HttpSend> std::fmt::Debug for RemoteTable<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteTable")
            .field("name", &self.name)
            .field("identifier", &self.identifier)
            .finish_non_exhaustive()
    }
}

impl<S: HttpSend> RemoteTable<S> {
    fn table_overrides_query(&self) -> Vec<(&str, &str)> {
        let mut query = Vec::with_capacity(3 + self.namespace.len());
        query.push(("db", self.db_name.as_str()));
        query.push(("table", self.name.as_str()));
        for namespace in &self.namespace {
            query.push(("namespace", namespace.as_str()));
        }
        if let Some(branch) = self.branch.as_deref() {
            query.push(("branch", branch));
        }
        query
    }

    fn table_overrides_set_body(&self, overrides: serde_json::Value) -> serde_json::Value {
        let mut body = serde_json::json!({
            "db": &self.db_name,
            "namespace": &self.namespace,
            "table": &self.name,
            "overrides": overrides,
        });
        if let Some(branch) = &self.branch {
            body["branch"] = serde_json::Value::String(branch.clone());
        }
        body
    }

    fn merge_table_overrides(
        target: &mut serde_json::Map<String, serde_json::Value>,
        patch: serde_json::Map<String, serde_json::Value>,
    ) {
        for (key, value) in patch {
            match (target.get_mut(&key), value) {
                (Some(serde_json::Value::Object(existing)), serde_json::Value::Object(patch)) => {
                    Self::merge_table_overrides(existing, patch);
                }
                (_, value) => {
                    target.insert(key, value);
                }
            }
        }
    }

    async fn submit_create_index(&self, mut index: IndexBuilder) -> Result<Option<String>> {
        self.check_mutable().await?;
        if index.progress.is_some() {
            return Err(Error::NotSupported {
                message: "IndexBuilder::progress is only supported for LanceDB Embedded tables. For LanceDB Enterprise, use execute_async() and Job::wait_with_progress()."
                    .into(),
            });
        }
        if let Some(wait_timeout) = index.wait_timeout
            && wait_timeout > MAX_WAIT
        {
            return Err(Error::InvalidInput {
                message: format!("timeout must be less than {:?}", MAX_WAIT),
            });
        }
        let mut request = self
            .client
            .post(&format!("/v1/table/{}/create_index/", self.identifier));
        if index.exist_ok {
            request = request.query(&[("exist_ok", true)]);
            index.replace = false;
        }

        let column = match index.columns.len() {
            0 => {
                return Err(Error::InvalidInput {
                    message: "No columns specified".into(),
                });
            }
            1 => index.columns.pop().unwrap(),
            _ => {
                return Err(Error::NotSupported {
                    message: "Indices over multiple columns not yet supported".into(),
                });
            }
        };
        if matches!(
            &index.index,
            Index::FTS(params) if params.get_document_granularity().is_list_element()
        ) && !self.server_version.support_fts_document_granularity()
        {
            return Err(Error::NotSupported {
                message: "FTS document granularity requires LanceDB Enterprise server version 0.6.0 or later"
                    .into(),
            });
        }
        let schema = self.schema().await?;
        let (canonical_column, field) = match &index.index {
            Index::FTS(_) => resolve_arrow_fts_field_path(&schema, &column)?,
            _ => resolve_arrow_field_path(&schema, &column)?,
        };
        let mut body = serde_json::json!({
            "column": canonical_column
        });

        if !index.replace {
            body["replace"] = false.into();
        }

        // Add name parameter if provided (for backwards compatibility, only include if Some)
        if let Some(ref name) = index.name {
            body["name"] = serde_json::Value::String(name.clone());
        }

        // Warn if train=false is specified since it's not meaningful
        if !index.train {
            log::warn!(
                "train=false has no effect in LanceDB Enterprise. The index will be created empty and automatically populated in the background."
            );
        }

        fn to_json(params: &impl serde::Serialize) -> crate::Result<serde_json::Value> {
            serde_json::to_value(params).map_err(|e| Error::InvalidInput {
                message: format!("failed to serialize index params {:?}", e),
            })
        }

        // Map each Index variant to its wire type name and serializable params.
        // Auto is special-cased since it needs schema inspection.
        let (index_type_str, params) = match &index.index {
            Index::IvfFlat(p) => ("IVF_FLAT", Some(to_json(p)?)),
            Index::IvfPq(p) => ("IVF_PQ", Some(to_json(p)?)),
            Index::IvfSq(p) => ("IVF_SQ", Some(to_json(p)?)),
            Index::IvfHnswSq(p) => ("IVF_HNSW_SQ", Some(to_json(p)?)),
            Index::IvfHnswFlat(p) => ("IVF_HNSW_FLAT", Some(to_json(p)?)),
            Index::IvfRq(p) => ("IVF_RQ", Some(to_json(p)?)),
            Index::BTree(p) => ("BTREE", Some(to_json(p)?)),
            Index::Bitmap(p) => ("BITMAP", Some(to_json(p)?)),
            Index::LabelList(p) => ("LABEL_LIST", Some(to_json(p)?)),
            Index::Fm(p) => ("FM", Some(to_json(p)?)),
            Index::ZoneMap(p) => ("ZONEMAP", Some(to_json(p)?)),
            Index::NGram(p) => ("NGRAM", Some(to_json(p)?)),
            Index::BloomFilter(p) => ("BLOOM_FILTER", Some(to_json(p)?)),
            Index::RTree(p) => ("RTREE", Some(to_json(p)?)),
            // Keep generic plugin requests distinct from built-in index handling.
            // The plugin's params are nested below rather than flattened.
            Index::Plugin(p) => {
                body["plugin_type"] = p.index_type().to_uppercase().into();
                ("PLUGIN", None)
            }
            Index::FTS(p) => {
                validate_fts_field(&field)?;
                let mut params = to_json(p)?;
                if p.get_document_granularity().is_list_element() {
                    params["document_granularity"] = "list_element".into();
                }
                ("FTS", Some(params))
            }
            Index::Auto => match AutoIndex::resolve(&field) {
                Some(AutoIndex::IvfPq) => {
                    body[METRIC_TYPE_KEY] =
                        serde_json::Value::String(DistanceType::L2.to_string().to_lowercase());
                    ("IVF_PQ", None)
                }
                Some(AutoIndex::BTree) => ("BTREE", None),
                None => {
                    return Err(Error::NotSupported {
                        message: AutoIndex::unsupported_message(&field),
                    });
                }
            },
            Index::IvfHnswPq(_) => {
                return Err(Error::NotSupported {
                    message: "IVF_HNSW_PQ is not supported in LanceDB Enterprise. Please use IVF_HNSW_SQ instead.".into(),
                });
            }
        };

        body[INDEX_TYPE_KEY] = index_type_str.into();
        if let Some(params) = params {
            for (key, value) in params.as_object().expect("params should be a JSON object") {
                body[key] = value.clone();
            }
        }
        // A plugin's params are arbitrary, so they go under a single `params`
        // key. Flattened, they could overwrite request fields such as `column`,
        // `name`, `replace` or `branch`.
        if let Index::Plugin(plugin) = &index.index
            && let Some(params) = plugin.parameters()
        {
            body["params"] = serde_json::Value::Object(params.clone());
        }
        self.apply_branch_body(&mut body);

        let request = request.json(&body);

        let (request_id, response) = self.send(request, true).await?;

        let response = self.check_table_response(&request_id, response).await?;
        let job_id = response
            .text()
            .await
            .ok()
            .and_then(|body| extract_job_id(&body));

        if let Some(wait_timeout) = index.wait_timeout {
            if let Some(job_id) = &job_id {
                // An older same-named index may still be ready while its
                // replacement is building. Wait for this submission instead.
                tokio::time::timeout(wait_timeout, self.index_job(job_id.clone()).wait())
                    .await
                    .map_err(|_| Error::Timeout {
                        message: format!(
                            "timed out waiting for index job {:?} after {:?}",
                            job_id, wait_timeout
                        ),
                    })??;
            } else if let Some(index_name) = index.name {
                // Older servers do not return a job ID.
                self.wait_for_index(&[&index_name], wait_timeout).await?;
            } else {
                // Older servers do not return a job ID, and may either preserve or
                // strip backticks in the generated default index name.
                let candidates = default_index_name_candidates(&canonical_column);
                let candidate_refs: Vec<&str> = candidates.iter().map(String::as_str).collect();
                if candidate_refs.len() == 1 {
                    self.wait_for_index(&candidate_refs, wait_timeout).await?;
                } else {
                    wait_for_any_index(self, &candidate_refs, wait_timeout).await?;
                }
            }
        }

        Ok(job_id)
    }

    async fn submit_refresh(
        &self,
        operation: &str,
        body: serde_json::Value,
    ) -> Result<Job<crate::function::RefreshColumnResult>> {
        let handle = self
            .submit_refresh_handle(operation, body, TrackedJobResult::RefreshColumn)
            .await?;
        Ok(Job::new_typed(Box::new(handle)))
    }

    async fn submit_refresh_handle(
        &self,
        operation: &str,
        mut body: serde_json::Value,
        tracked_result: TrackedJobResult,
    ) -> Result<FreshnessJob<S>> {
        self.apply_branch_body(&mut body);
        let request = self
            .client
            .post(&format!("/v1/table/{}/{operation}", self.identifier))
            .json(&body);
        // A lost batch submission response can hide an accepted job. Sending
        // the request again could create another job after the first finishes.
        let retry = !matches!(tracked_result, TrackedJobResult::RefreshColumns);
        let (request_id, response) = self.send(request, retry).await?;
        // Preserve dependency errors: a deleted bound Function also returns 404.
        let response = self
            .client
            .check_response(&request_id, response)
            .await
            .inspect_err(|error| self.handle_error_invalidation(error))?;
        let body = response.text().await.err_to_http(request_id.clone())?;

        #[derive(serde::Deserialize)]
        struct RefreshJobResponse {
            job_id: String,
        }
        let response: RefreshJobResponse =
            serde_json::from_str(&body).map_err(|e| Error::Http {
                source: format!("Failed to parse {operation} response: {}", e).into(),
                request_id,
                status_code: None,
            })?;

        Ok(FreshnessJob {
            inner: RemoteJob::new(self.client.clone(), response.job_id)
                .with_function_refresh_wait(),
            freshness: self.freshness.clone(),
            version: self.version.clone(),
            tracked_result,
            freshness_request: self.snapshot_freshness_headers(),
        })
    }

    fn index_job(&self, job_id: String) -> Job {
        Job::new(Box::new(FreshnessJob {
            inner: RemoteJob::new(self.client.clone(), job_id),
            freshness: self.freshness.clone(),
            version: self.version.clone(),
            tracked_result: TrackedJobResult::None,
            freshness_request: self.snapshot_freshness_headers(),
        }))
    }

    pub(super) fn new_with_sql_client(
        client: RestfulLanceDbClient<S>,
        db_name: String,
        name: String,
        namespace: Vec<String>,
        identifier: String,
        server_version: ServerVersion,
        sql_client: Option<SqlClient>,
    ) -> Self {
        Self {
            client,
            db_name,
            name,
            namespace,
            identifier,
            server_version,
            sql_client,
            version: Arc::new(RwLock::new(None)),
            location: RwLock::new(None),
            schema_cache: BackgroundCache::new(SCHEMA_CACHE_TTL, SCHEMA_CACHE_REFRESH_WINDOW),
            blob_ranges_supported: Arc::new(AtomicBool::new(false)),
            blob_locations_supported: Arc::new(AtomicBool::new(false)),
            blob_metadata_retry_at: Default::default(),
            wal_pk_fusion: PkFusionMemory::default(),
            freshness: Arc::new(Mutex::new(FreshnessState::default())),
            branch: None,
            expected_query_snapshot: None,
        }
    }

    pub(super) fn seed_blob_ranges_capability(&self, headers: &http::HeaderMap) {
        self.blob_ranges_supported.store(
            headers
                .get("x-lancedb-blob-ranges")
                .is_some_and(|value| value == "1"),
            AtomicOrdering::Relaxed,
        );
    }

    pub(super) fn seed_blob_locations_capability(&self, headers: &http::HeaderMap) {
        self.blob_locations_supported.store(
            headers
                .get("x-lancedb-blob-locations")
                .is_some_and(|value| value == "1"),
            AtomicOrdering::Relaxed,
        );
    }

    fn seed_blob_capabilities(&self, headers: &http::HeaderMap) {
        self.seed_blob_ranges_capability(headers);
        self.seed_blob_locations_capability(headers);
    }

    pub(super) fn seed_from_describe_headers(&self, headers: &http::HeaderMap) {
        self.seed_blob_capabilities(headers);
        FreshnessHeaders::default().observe_headers(&self.freshness, headers);
    }

    /// Seed cached metadata from an already-fetched `describe` body.
    ///
    /// Best effort: opening a table does not require a valid schema. If
    /// decoding fails, the next schema read fetches it and reports errors.
    pub(crate) fn seed_schema(&self, describe_body: &str) {
        let Ok(description) = serde_json::from_str::<TableDescription>(describe_body) else {
            return;
        };
        self.track_read_version(description.version);
        if let Some(location) = description.location
            && let Ok(mut cached) = self.location.try_write()
        {
            cached.get_or_insert(location);
        }
        if let Ok(schema) = schema_from_description(description.schema) {
            self.schema_cache.seed(schema);
        }
    }

    /// Return a new handle scoped to `branch`, sharing the client but with fresh
    /// caches and version/freshness state (the branch tracks its own latest).
    /// Mirrors `NativeTable`'s handle-per-branch model.
    pub(super) fn with_branch(&self, branch: Option<String>) -> Self {
        Self {
            client: self.client.clone(),
            db_name: self.db_name.clone(),
            name: self.name.clone(),
            namespace: self.namespace.clone(),
            identifier: self.identifier.clone(),
            server_version: self.server_version.clone(),
            sql_client: self.sql_client.clone(),
            version: Arc::new(RwLock::new(None)),
            location: RwLock::new(None),
            schema_cache: BackgroundCache::new(SCHEMA_CACHE_TTL, SCHEMA_CACHE_REFRESH_WINDOW),
            blob_ranges_supported: self.blob_ranges_supported.clone(),
            blob_locations_supported: self.blob_locations_supported.clone(),
            blob_metadata_retry_at: self.blob_metadata_retry_at.clone(),
            wal_pk_fusion: PkFusionMemory::default(),
            freshness: Arc::new(Mutex::new(FreshnessState::default())),
            branch,
            expected_query_snapshot: None,
        }
    }

    /// Stamp the branch onto a request as a `?branch=` query param (used for
    /// Arrow-body / query-only ops). `None` (main) leaves the request unchanged,
    /// keeping it byte-identical to the non-branch path.
    fn apply_branch_query(&self, request: RequestBuilder) -> RequestBuilder {
        match &self.branch {
            Some(branch) => request.query(&[("branch", branch.as_str())]),
            None => request,
        }
    }

    /// Stamp the branch into a JSON request body under `"branch"` (used for JSON
    /// ops). `None` (main) leaves the body unchanged.
    fn apply_branch_body(&self, body: &mut serde_json::Value) {
        if let Some(branch) = &self.branch {
            body["branch"] = serde_json::Value::String(branch.clone());
        }
    }

    async fn submit_function_declarations(
        &self,
        plans: Vec<crate::table::computed_columns::FunctionDeclarationPlan>,
        options: crate::table::computed_columns::ComputedColumnOptions,
    ) -> Result<AddColumnsResult> {
        let new_columns = plans
            .iter()
            .flat_map(|plan| &plan.outputs)
            .map(|output| serde_json::json!({"name": output.output_name, "all_null": true}))
            .collect::<Vec<_>>();
        let mut body = serde_json::json!({
            "new_columns": new_columns,
            "auto_refresh_enabled": options.auto_refresh_enabled,
        });
        if let [plan] = plans.as_slice() {
            body["function"] = serde_json::json!(plan);
        } else {
            body["functions"] = serde_json::json!(plans);
        }
        if let Some(interval) = options.auto_refresh_interval_seconds {
            body["auto_refresh_interval_seconds"] = serde_json::json!(interval);
        }
        for (key, value) in [
            ("total_cpu_millis", options.total_cpu_millis),
            ("total_memory_bytes", options.total_memory_bytes),
            ("total_gpu_count", options.total_gpu_count.map(u64::from)),
        ] {
            if let Some(value) = value {
                body[key] = serde_json::json!(value);
            }
        }
        if let Some(class) = &options.gpu_class {
            body["gpu_class"] = serde_json::json!(class);
        }
        if let Some(count) = options.gpu_count {
            body["gpu_count"] = serde_json::json!(count);
        }
        self.apply_branch_body(&mut body);
        let request = self
            .client
            .post(&format!("/v1/table/{}/add_columns/", self.identifier))
            .json(&body);
        let freshness_request = self.snapshot_freshness_headers();
        let (request_id, response) = self
            .send_with_freshness(request, true, freshness_request)
            .await?;
        // A Function declaration can return 404 for the Function rather than the table.
        let response = self
            .client
            .check_response(&request_id, response)
            .await
            .inspect_err(|error| self.handle_error_invalidation(error))?;
        let body = response.text().await.err_to_http(request_id.clone())?;

        let result: AddColumnsResult = if body.trim().is_empty() {
            AddColumnsResult { version: 0 }
        } else {
            serde_json::from_str(&body).map_err(|e| Error::Http {
                source: format!("Failed to parse add Function columns response: {e}").into(),
                request_id,
                status_code: None,
            })?
        };

        self.invalidate_schema_cache();
        self.track_write_version(freshness_request, result.version);
        Ok(result)
    }

    async fn require_function_failure_workflow(&self) -> Result<()> {
        let mut body = serde_json::json!({"limit": 1});
        self.apply_branch_body(&mut body);
        let request = self
            .client
            .post(&format!("/v1/table/{}/errors", self.identifier))
            .json(&body);
        let (request_id, response) = self.send(request, true).await?;
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;
        let value: serde_json::Value =
            serde_json::from_str(&body).map_err(|error| Error::Http {
                source: error.into(),
                request_id,
                status_code: None,
            })?;
        if value
            .get("workflow_version")
            .and_then(serde_json::Value::as_u64)
            .is_some_and(|version| version >= 1)
        {
            Ok(())
        } else {
            Err(Error::NotSupported { message: "The server does not support the Function row-failure workflow; upgrade the server before retrying, upgrading, or quarantining rows".into() })
        }
    }

    async fn describe(&self) -> Result<TableDescription> {
        self.describe_read_snapshot(self.snapshot_read_state().await)
            .await
    }

    async fn describe_read_snapshot(
        &self,
        read_snapshot: ReadSnapshot,
    ) -> Result<TableDescription> {
        let request = self
            .client
            .post(&format!("/v1/table/{}/describe/", self.identifier));
        self.describe_with_request(
            request,
            read_snapshot.version,
            Some(read_snapshot.freshness),
        )
        .await
    }

    fn cached_schema_read_snapshot(&self, read_snapshot: ReadSnapshot) -> Option<SchemaRef> {
        if read_snapshot.freshness.is_current(&self.freshness)
            && let Some(schema) = self.schema_cache.try_get()
            && read_snapshot.freshness.is_current(&self.freshness)
        {
            return Some(schema);
        }
        None
    }

    async fn describe_schema_read_snapshot(
        &self,
        read_snapshot: ReadSnapshot,
    ) -> Result<SchemaRef> {
        let description = self.describe_read_snapshot(read_snapshot).await?;
        schema_from_description(description.schema)
    }

    async fn cache_schema_read_snapshot(
        &self,
        read_snapshot: ReadSnapshot,
        schema_cache_generation: u64,
        schema: &SchemaRef,
    ) {
        // Serialize with checkout; the cache generation also fences schema
        // mutations and refreshes that do not change the selector.
        let _version = self.version.read().await;
        if read_snapshot.freshness.is_current(&self.freshness) {
            self.schema_cache
                .seed_if_generation(schema_cache_generation, schema.clone());
        }
    }

    async fn resolve_tag_version_with_request(
        &self,
        tag: &str,
        request: RequestBuilder,
        fenced: bool,
    ) -> Result<u64> {
        let request = request.json(&serde_json::json!({ "tag": tag }));

        let (request_id, response) = if fenced {
            self.send(request, true).await?
        } else {
            self.send_unfenced(request, true).await?
        };
        if response.status() == StatusCode::NOT_FOUND {
            self.invalidate_schema_cache();
            return Err(Self::table_lookup_404(&self.name, response, &request_id, Some(tag)).await);
        }
        let response = self.check_table_response(&request_id, response).await?;

        match response.text().await {
            Ok(body) => {
                let value: serde_json::Value =
                    serde_json::from_str(&body).map_err(|e| Error::Http {
                        source: format!("Failed to parse tag version: {}", e).into(),
                        request_id: request_id.clone(),
                        status_code: None,
                    })?;

                value
                    .get("version")
                    .and_then(|v| v.as_u64())
                    .ok_or_else(|| Error::Http {
                        source: format!("Invalid tag version response: {}", body).into(),
                        request_id,
                        status_code: None,
                    })
            }
            Err(err) => {
                let status_code = err.status();
                Err(Error::Http {
                    source: Box::new(err),
                    request_id,
                    status_code,
                })
            }
        }
    }

    /// Resolve a tag to its `(branch, version)` coordinate via the `tags/version`
    /// endpoint.
    async fn resolve_tag_ref(&self, tag: &str) -> Result<(Option<String>, u64)> {
        let request = self
            .client
            .post(&format!("/v1/table/{}/tags/version/", self.identifier))
            .json(&serde_json::json!({ "tag": tag }));
        let (request_id, response) = self.send_unfenced(request, true).await?;
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;
        let value: serde_json::Value = serde_json::from_str(&body).map_err(|e| Error::Http {
            source: format!("Failed to parse tag version: {}", e).into(),
            request_id: request_id.clone(),
            status_code: None,
        })?;
        let version = value
            .get("version")
            .and_then(|v| v.as_u64())
            .ok_or_else(|| Error::Http {
                source: format!("Invalid tag version response: {}", body).into(),
                request_id,
                status_code: None,
            })?;
        let branch = value
            .get("branch")
            .and_then(|v| v.as_str())
            .map(String::from);
        Ok((normalize_branch(branch), version))
    }

    async fn describe_with_request(
        &self,
        request: RequestBuilder,
        version: Option<u64>,
        freshness_request: Option<FreshnessHeaders>,
    ) -> Result<TableDescription> {
        let mut body = serde_json::json!({ "version": version });
        self.apply_branch_body(&mut body);
        let request = request.json(&body);

        let (request_id, response) = if let Some(freshness_request) = freshness_request {
            self.send_with_freshness(request, true, freshness_request)
                .await?
        } else {
            self.send_unfenced(request, true).await?
        };

        let response = self.check_table_response(&request_id, response).await?;
        self.seed_blob_capabilities(response.headers());
        let batch_function_declaration = response
            .headers()
            .get("x-lancedb-batch-function-declaration")
            .is_some_and(|value| value == "1");
        let batch_function_refresh = response
            .headers()
            .get("x-lancedb-batch-function-refresh")
            .is_some_and(|value| value == "1");

        match response.text().await {
            Ok(body) => {
                let mut description: TableDescription =
                    serde_json::from_str(&body).map_err(|e| Error::Http {
                        source: format!("Failed to parse table description: {}", e).into(),
                        request_id,
                        status_code: None,
                    })?;
                if let Some(freshness_request) = freshness_request {
                    freshness_request.observe_version(&self.freshness, description.version);
                }
                description.batch_function_declaration = batch_function_declaration;
                description.batch_function_refresh = batch_function_refresh;
                Ok(description)
            }
            Err(err) => {
                let status_code = err.status();
                Err(Error::Http {
                    source: Box::new(err),
                    request_id,
                    status_code,
                })
            }
        }
    }

    async fn send(&self, req: RequestBuilder, with_retry: bool) -> Result<(String, Response)> {
        let freshness_request = self.snapshot_freshness_headers();
        self.send_with_freshness(req, with_retry, freshness_request)
            .await
    }

    async fn send_with_freshness(
        &self,
        req: RequestBuilder,
        with_retry: bool,
        freshness_request: FreshnessHeaders,
    ) -> Result<(String, Response)> {
        let req = freshness_request.apply(req);
        let res = if with_retry {
            self.client.send_with_retry(req, None, true).await?
        } else {
            self.client.send(req).await?
        };
        if res.1.status().is_success() {
            freshness_request.observe_headers(&self.freshness, res.1.headers());
        }
        Ok(res)
    }

    async fn send_unfenced(
        &self,
        req: RequestBuilder,
        with_retry: bool,
    ) -> Result<(String, Response)> {
        if with_retry {
            self.client.send_with_retry(req, None, true).await
        } else {
            self.client.send(req).await
        }
    }

    pub(super) async fn handle_table_not_found(
        table_name: &str,
        response: reqwest::Response,
        request_id: &str,
    ) -> Result<reqwest::Response> {
        if response.status() == StatusCode::NOT_FOUND {
            return Err(Self::table_lookup_404(table_name, response, request_id, None).await);
        }
        Ok(response)
    }

    async fn table_lookup_404(
        table_name: &str,
        response: reqwest::Response,
        request_id: &str,
        tag: Option<&str>,
    ) -> Error {
        let metadata = RemoteErrorMetadata::from_headers(response.headers());
        let body = response.text().await.unwrap_or_default();
        // Older servers report a missing tag through a legacy JSON diagnostic.
        // Surface that diagnostic without synthesizing a server error code.
        let tag_diagnostic = if let Some(tag) = tag
            && metadata.error_code.is_none()
            && let Ok(json) = serde_json::from_str::<serde_json::Value>(&body)
            && json.get("error_code").is_none()
            && json.get("code").and_then(|code| code.as_i64()) == Some(4)
            && let Some(error) = json.get("error").and_then(|value| value.as_str())
            && error == format!("Not found: tag {tag} does not exist")
        {
            Some(error.to_owned())
        } else {
            None
        };
        let request_error = Error::Http {
            source: Box::new(HttpErrorSource::new(
                tag_diagnostic.as_deref().unwrap_or(&body).to_owned(),
                Some(&body),
                metadata,
            )),
            request_id: request_id.into(),
            status_code: Some(StatusCode::NOT_FOUND),
        };
        if tag_diagnostic.is_some() {
            return request_error;
        }
        Error::TableNotFound {
            name: table_name.to_string(),
            source: Box::new(request_error),
        }
    }

    /// Check if a status code should trigger schema cache invalidation
    fn should_invalidate_cache_for_status(status: StatusCode) -> bool {
        // Only invalidate for errors that could be schema-related
        // Don't invalidate for auth errors (401, 403) or temporary failures (503, 502)
        matches!(
            status,
            StatusCode::BAD_REQUEST // 400 - could be schema mismatch
            | StatusCode::NOT_FOUND // 404 - table might have been recreated
            | StatusCode::UNPROCESSABLE_ENTITY // 422 - schema validation error
            | StatusCode::INTERNAL_SERVER_ERROR // 500 - could be schema issue on server
        )
    }

    async fn check_bases_response(
        &self,
        request_id: &str,
        response: reqwest::Response,
        operation: &str,
    ) -> Result<reqwest::Response> {
        if matches!(
            response.status(),
            StatusCode::METHOD_NOT_ALLOWED | StatusCode::NOT_IMPLEMENTED
        ) {
            return Err(Error::NotSupported {
                message: format!("{operation} is not supported by this server version"),
            });
        }
        match self.client.check_response(request_id, response).await {
            Err(Error::Http {
                status_code: Some(StatusCode::NOT_FOUND),
                ref source,
                ..
            }) if source
                .downcast_ref::<HttpErrorSource>()
                .is_some_and(|source| {
                    // Enterprise distinguishes an unsupported route (ErrorCode::Unsupported)
                    // from a missing table (ErrorCode::TableNotFound). Older servers and
                    // proxies can also send a bare 404 without a namespace error code.
                    source.namespace_error_code().is_none_or(|code| {
                        code == u64::from(lance_namespace::error::ErrorCode::Unsupported.as_u32())
                    })
                }) =>
            {
                Err(Error::NotSupported {
                    message: format!("{operation} is not supported by this server version"),
                })
            }
            Err(
                err @ Error::Http {
                    status_code: Some(StatusCode::NOT_FOUND),
                    ..
                },
            ) => {
                self.invalidate_schema_cache();
                Err(Error::TableNotFound {
                    name: self.name.clone(),
                    source: Box::new(err),
                })
            }
            Err(err) => {
                if let Error::Http {
                    status_code: Some(status),
                    ..
                } = &err
                    && Self::should_invalidate_cache_for_status(*status)
                {
                    self.invalidate_schema_cache();
                }
                Err(err)
            }
            Ok(response) => Ok(response),
        }
    }

    async fn check_table_response(
        &self,
        request_id: &str,
        response: reqwest::Response,
    ) -> Result<reqwest::Response> {
        let status = response.status();
        let not_found_result = Self::handle_table_not_found(&self.name, response, request_id).await;

        // Check if we should invalidate cache for 404 errors
        if not_found_result.is_err() && Self::should_invalidate_cache_for_status(status) {
            self.invalidate_schema_cache();
        }

        let response = not_found_result?;
        let result = self.client.check_response(request_id, response).await;

        // Invalidate schema cache on errors that could be schema-related
        if result.is_err() && Self::should_invalidate_cache_for_status(status) {
            self.invalidate_schema_cache();
        }

        result
    }

    async fn read_arrow_response(
        &self,
        request_id: &str,
        response: reqwest::Response,
    ) -> Result<SendableRecordBatchStream> {
        let response = self.check_table_response(request_id, response).await?;
        self.read_arrow_response_body(request_id, response).await
    }

    async fn read_arrow_response_body(
        &self,
        request_id: &str,
        response: reqwest::Response,
    ) -> Result<SendableRecordBatchStream> {
        // The header has to be read before the body, which consumes the response.
        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let framing = resolve_arrow_ipc_framing(content_type.as_deref(), request_id)?;
        let table_version = response
            .headers()
            .get(&VERSION_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|version| *version > 0);

        // Legacy version headers are freshness watermarks, not proof that the
        // query and a later Blob read use the same immutable dataset.
        let (query_version, query_identity) = query_response_snapshot(response.headers());
        let query_identity = query_identity.map(str::to_owned);

        let stream = match framing {
            ArrowIpcFraming::Stream => {
                ipc_stream::read_ipc_stream(
                    response.bytes_stream(),
                    request_id.to_string(),
                    table_version,
                )
                .await?
            }
            ArrowIpcFraming::File => {
                // File framing keeps its footer at the end, so the whole body is
                // needed before anything can be decoded.
                let body = response.bytes().await.err_to_http(request_id.into())?;
                let reader = FileReader::try_new(Cursor::new(body), None)?;
                let schema = reader.schema();
                let stream = futures::stream::iter(reader).map_err(DataFusionError::from);
                Box::pin(RecordBatchStreamAdapter::new(schema, stream)) as SendableRecordBatchStream
            }
        };
        // Bind subsequent blob reads to the response's snapshot, never to a
        // version sampled from the live table before or after the query.
        let mut metadata = stream.schema().metadata().clone();
        metadata.remove("lancedb:query_version");
        metadata.remove("lancedb:query_snapshot");
        if let Some(identity) = query_identity {
            metadata.insert("lancedb:query_snapshot".into(), identity);
        }
        if let Some(version) = query_version {
            metadata.insert("lancedb:query_version".into(), version.to_string());
        }
        Ok(with_stream_metadata(stream, metadata))
    }

    pub(crate) async fn count_rows_with_rte(
        &self,
        filter: Option<Filter>,
        use_rte: Option<bool>,
    ) -> Result<usize> {
        let mut request = self
            .client
            .post(&format!("/v1/table/{}/count_rows/", self.identifier));

        let read_snapshot = self.snapshot_read_state().await;

        let mut body = if let Some(filter) = filter {
            let filter_sql = match filter {
                Filter::Sql(sql) => crate::expr::canonicalize_sql_predicate(&sql)?,
                Filter::Datafusion(expr) => expr_to_sql_string(&expr)?,
            };
            serde_json::json!({ "predicate": filter_sql, "version": read_snapshot.version })
        } else {
            serde_json::json!({ "version": read_snapshot.version })
        };
        self.apply_branch_body(&mut body);
        if let Some(use_rte) = use_rte {
            body["use_rte"] = use_rte.into();
        }
        request = request.json(&body);

        let (request_id, response) = match self
            .send_with_freshness(request, true, read_snapshot.freshness)
            .await
        {
            Ok((id, resp)) => {
                // check_table_response now handles error-based invalidation
                let response = self.check_table_response(&id, resp).await?;
                (id, response)
            }
            Err(e) => {
                self.handle_error_invalidation(&e);
                return Err(e);
            }
        };

        let body = response.text().await.err_to_http(request_id.clone())?;

        serde_json::from_str(&body).map_err(|e| Error::Http {
            source: format!("Failed to parse row count: {}", e).into(),
            request_id,
            status_code: None,
        })
    }

    fn apply_query_params(
        &self,
        body: &mut serde_json::Value,
        params: &QueryRequest,
        pagination: Option<&ValidatedPagination>,
    ) -> Result<()> {
        params.check_filter()?;
        if params.scan_in_order == Some(true) {
            return Err(Error::NotSupported {
                message: "scan_in_order(true) requires an ordered scan of Embedded storage; \
                          LanceDB Enterprise tables do not support storage-order scans yet"
                    .to_string(),
            });
        }
        if params.use_scalar_index == Some(false) {
            return Err(Error::NotSupported {
                message: "use_scalar_index(false) is not supported for LanceDB Enterprise \
                          tables yet; remove it to let the server choose how to \
                          evaluate the filter"
                    .to_string(),
            });
        }
        body["prefilter"] = params.prefilter.into();
        if !params.ordered_results {
            body["ordered"] = serde_json::Value::Bool(false);
        }
        // Only forward use_rte when explicitly set; a server that predates it
        // ignores the field and routes as it would by default.
        if let Some(use_rte) = params.use_rte {
            body["use_rte"] = serde_json::Value::Bool(use_rte);
        }
        if let Some(offset) = params.offset {
            body["offset"] = serde_json::Value::Number(serde_json::Number::from(offset));
        }

        if let Some(pagination) = pagination {
            // Paginated Enterprise requests omit `k` and send explicit cursor fields.
            body["page_size"] =
                serde_json::Value::Number(serde_json::Number::from(pagination.page_size.get()));
            if let Some(page_token) = &pagination.page_token {
                body["page_token"] = serde_json::Value::String(page_token.clone());
            }
            if let Some(max_results) = pagination.max_results {
                body["max_results"] =
                    serde_json::Value::Number(serde_json::Number::from(max_results));
            }
        } else {
            // Server requires k for non-paginated queries.
            // use isize::MAX as usize to avoid overflow: https://github.com/lancedb/lancedb/issues/2211
            let limit = params.limit.unwrap_or(isize::MAX as usize);
            body["k"] = serde_json::Value::Number(serde_json::Number::from(limit));
        }

        if let Some(filter) = &params.filter {
            let filter_sql = match filter {
                QueryFilter::Sql(sql) => sql.clone(),
                QueryFilter::Datafusion(expr) => expr_to_sql_string(expr)?,
                QueryFilter::Substrait(_) => {
                    return Err(Error::NotSupported {
                        message: "Substrait filters are not supported in LanceDB Enterprise"
                            .to_string(),
                    });
                }
            };
            body["filter"] = serde_json::Value::String(filter_sql);
        }

        match &params.select {
            Select::All => {}
            Select::Columns(columns) => {
                body["columns"] = serde_json::Value::Array(
                    columns
                        .iter()
                        .map(|s| serde_json::Value::String(s.clone()))
                        .collect(),
                );
            }
            Select::Dynamic(pairs) => {
                // Keep the caller's alias order in the JSON object sent to the server.
                // serde_json's preserve_order feature is required here.
                let alias_map =
                    serde_json::Map::from_iter(pairs.iter().map(|(name, expr)| {
                        (name.clone(), serde_json::Value::String(expr.clone()))
                    }));
                body["columns"] = alias_map.into();
            }
            Select::Expr(pairs) => {
                let alias_map: Result<serde_json::Map<String, serde_json::Value>> = pairs
                    .iter()
                    .map(|(name, expr)| {
                        expr_to_sql_string(expr)
                            .map(|sql| (name.clone(), serde_json::Value::String(sql)))
                    })
                    .collect();
                body["columns"] = alias_map?.into();
            }
        }

        if let Some(fast_search) = params.fast_search_override() {
            body["fast_search"] = serde_json::Value::Bool(fast_search);
        }

        if params.with_row_id {
            body["with_row_id"] = serde_json::Value::Bool(true);
        }

        if let Some(full_text_search) = &params.full_text_search {
            if full_text_search.wand_factor.is_some() {
                return Err(Error::NotSupported {
                    message: "Wand factor is not supported in LanceDB Enterprise.".into(),
                });
            }
            if full_text_search.limit.is_some() {
                return Err(Error::NotSupported {
                    message: "FullTextSearchQuery.limit is not supported in LanceDB Enterprise; use Query.limit() instead."
                        .into(),
                });
            }

            let requires_document_granularity_support =
                fts_query_requires_document_granularity_support(&full_text_search.query);
            if requires_document_granularity_support
                && !self.server_version.support_fts_document_granularity()
            {
                return Err(Error::NotSupported {
                    message:
                        "FTS document granularity requires LanceDB Enterprise server version 0.6.0 or later"
                            .into(),
                });
            }

            if self.server_version.support_structural_fts() {
                body["full_text_query"] = serde_json::json!({
                    "query": full_text_search.query.clone(),
                });
            } else {
                if contains_combined_fields(&full_text_search.query) {
                    return Err(Error::NotSupported {
                        message: "CombinedFields queries require LanceDB Enterprise server version 0.3.0 or later"
                            .into(),
                    });
                }
                match &full_text_search.query {
                    FtsQuery::Boolean(_) => {
                        return Err(Error::NotSupported {
                            message: "Boolean full-text queries require LanceDB Enterprise server version 0.3.0 or later"
                                .into(),
                        });
                    }
                    FtsQuery::Boost(_) => {
                        return Err(Error::NotSupported {
                            message: "Boost full-text queries require LanceDB Enterprise server version 0.3.0 or later"
                                .into(),
                        });
                    }
                    FtsQuery::Match(query) if query.operator == Operator::And => {
                        return Err(Error::NotSupported {
                            message: "AND full-text queries require server version 0.3.0 or later"
                                .into(),
                        });
                    }
                    FtsQuery::MultiMatch(query)
                        if query
                            .match_queries
                            .iter()
                            .any(|query| query.operator == Operator::And) =>
                    {
                        return Err(Error::NotSupported {
                            message: "AND full-text queries require server version 0.3.0 or later"
                                .into(),
                        });
                    }
                    FtsQuery::Match(_) | FtsQuery::Phrase(_) | FtsQuery::MultiMatch(_) => {}
                    FtsQuery::CombinedFields(_) => unreachable!("checked above"),
                }
                body["full_text_query"] = serde_json::json!({
                    "columns": full_text_search.columns().into_iter().collect::<Vec<_>>(),
                    "query": full_text_search.query.query(),
                })
            }
        }

        if let Some(order_by) = &params.order_by {
            body["order_by"] = serde_json::Value::Array(
                order_by
                    .iter()
                    .map(|o| {
                        serde_json::json!({
                            "column_name": o.column_name,
                            "ascending": o.ascending,
                            "nulls_first": o.nulls_first,
                        })
                    })
                    .collect(),
            );
        }

        Ok(())
    }

    fn validate_vector_query_options(query: &VectorQueryRequest) -> Result<()> {
        query.validate_search_effort()?;
        query.validate_query_parallelism()?;
        if query.query_parallelism.is_some() {
            return Err(Error::NotSupported {
                message: "Enterprise vector search does not support query_parallelism".into(),
            });
        }
        Ok(())
    }

    fn apply_vector_query_params(
        &self,
        mut body: serde_json::Value,
        query: &VectorQueryRequest,
        pagination: Option<&ValidatedPagination>,
    ) -> Result<Vec<serde_json::Value>> {
        Self::validate_vector_query_options(query)?;
        self.apply_query_params(&mut body, &query.base, pagination)?;

        // Apply general parameters, before we dispatch based on number of query vectors.
        if let Some(distance_type) = query.distance_type {
            body["distance_type"] = serde_json::json!(distance_type);
        }
        if let Some(approx_mode) = query.approx_mode {
            body["approx_mode"] = serde_json::json!(approx_mode);
        }
        if let Some(nprobes) = query.nprobes {
            body["nprobes"] = nprobes.into();
        }
        if let Some(minimum_nprobes) = query.minimum_nprobes {
            body["minimum_nprobes"] = minimum_nprobes.into();
        }
        if let Some(maximum_nprobes) = query.maximum_nprobes {
            body["maximum_nprobes"] = maximum_nprobes.into();
        }
        if let Some(search_effort) = query.search_effort {
            body["search_effort"] = search_effort.into();
        }
        body["lower_bound"] = query.lower_bound.into();
        body["upper_bound"] = query.upper_bound.into();
        body["ef"] = query.ef.into();
        body["refine_factor"] = query.refine_factor.into();
        if let Some(vector_column) = query.column.as_ref() {
            body["vector_column"] = serde_json::Value::String(vector_column.clone());
        }
        if !query.use_index {
            body["bypass_vector_index"] = serde_json::Value::Bool(true);
        }

        fn vector_to_json(vector: &arrow_array::ArrayRef) -> Result<serde_json::Value> {
            match vector.data_type() {
                DataType::Float32 => {
                    if vector.null_count() > 0 {
                        return Err(Error::InvalidInput {
                            message: "query vector must not contain null values".into(),
                        });
                    }
                    let array = vector
                        .as_any()
                        .downcast_ref::<arrow_array::Float32Array>()
                        .unwrap();
                    Ok(serde_json::Value::Array(
                        array
                            .values()
                            .iter()
                            .map(|v| {
                                serde_json::Number::from_f64(*v as f64)
                                    .map(serde_json::Value::Number)
                                    .ok_or_else(|| Error::InvalidInput {
                                        message: "query vector must contain only finite values"
                                            .into(),
                                    })
                            })
                            .collect::<Result<Vec<_>>>()?,
                    ))
                }
                _ => Err(Error::InvalidInput {
                    message: "VectorQuery vector must be of type Float32".into(),
                }),
            }
        }

        let bodies = match query.query_vector.len() {
            0 => {
                // Server takes empty vector, not null or undefined.
                body["vector"] = serde_json::Value::Array(Vec::new());
                vec![body]
            }
            1 => {
                body["vector"] = vector_to_json(&query.query_vector[0])?;
                vec![body]
            }
            _ => {
                if self.server_version.support_multivector() {
                    let vectors = query
                        .query_vector
                        .iter()
                        .map(vector_to_json)
                        .collect::<Result<Vec<_>>>()?;
                    body["vector"] = serde_json::Value::Array(vectors);
                    vec![body]
                } else {
                    // Server does not support multiple vectors in a single query.
                    // We need to send multiple requests.
                    let mut bodies = Vec::with_capacity(query.query_vector.len());
                    for vector in &query.query_vector {
                        let mut body = body.clone();
                        body["vector"] = vector_to_json(vector)?;
                        bodies.push(body);
                    }
                    bodies
                }
            }
        };

        Ok(bodies)
    }

    async fn check_staged_write_available(&self) -> Result<()> {
        self.check_mutable().await?;
        if !self.server_version.support_multipart_write() {
            return Err(Error::NotSupported {
                message: "staged writes require multipart write support on LanceDB Enterprise"
                    .into(),
            });
        }
        Ok(())
    }

    fn staged_write_scope(&self) -> uuid::Uuid {
        let address = serde_json::json!([
            self.client.host(),
            self.db_name,
            self.client.database_prefix,
            self.namespace,
            self.name,
            self.branch,
        ]);
        uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_URL, address.to_string().as_bytes())
    }

    async fn create_multipart_write(&self, retries: Option<u8>) -> Result<String> {
        let request = self.apply_branch_query(self.client.post(&format!(
            "/v1/table/{}/multipart_write/create",
            self.identifier
        )));
        let client = self.client.with_retries(retries);
        let freshness_request = self.snapshot_freshness_headers();
        let (request_id, response) = client
            .send_with_retry(freshness_request.apply(request), None, true)
            .await?;
        let response = self.check_table_response(&request_id, response).await?;
        freshness_request.observe_headers(&self.freshness, response.headers());
        let body = response.text().await.err_to_http(request_id.clone())?;
        let parsed: serde_json::Value = serde_json::from_str(&body).map_err(|e| Error::Http {
            source: format!("Failed to parse multipart create response: {}", e).into(),
            request_id: request_id.clone(),
            status_code: None,
        })?;
        parsed["upload_id"]
            .as_str()
            .map(|s| s.to_string())
            .ok_or_else(|| Error::Http {
                source: "Missing upload_id in multipart create response".into(),
                request_id,
                status_code: None,
            })
    }

    async fn complete_multipart_write(&self, upload_id: &str) -> Result<AddResult> {
        let request = self.apply_branch_query(
            self.client
                .post(&format!(
                    "/v1/table/{}/multipart_write/complete",
                    self.identifier
                ))
                .query(&[("upload_id", upload_id)]),
        );
        let (request_id, response) = self.send(request, false).await?;
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;
        let parsed: serde_json::Value = serde_json::from_str(&body).map_err(|e| Error::Http {
            source: format!("Failed to parse multipart complete response: {}", e).into(),
            request_id: request_id.clone(),
            status_code: None,
        })?;
        let version = parsed["version"].as_u64().ok_or_else(|| Error::Http {
            source: "Missing version in multipart complete response".into(),
            request_id,
            status_code: None,
        })?;
        Ok(AddResult { version })
    }

    async fn abort_multipart_write(&self, upload_id: &str, retries: Option<u8>) -> Result<()> {
        let request = self.apply_branch_query(
            self.client
                .post(&format!(
                    "/v1/table/{}/multipart_write/abort",
                    self.identifier
                ))
                .query(&[("upload_id", upload_id)]),
        );
        let freshness = self.snapshot_freshness_headers();
        let client = self.client.with_retries(retries);
        let (request_id, response) = client
            .send_with_retry(freshness.apply(request), None, true)
            .await?;
        if response.status().is_success() {
            freshness.observe_headers(&self.freshness, response.headers());
        }
        self.check_table_response(&request_id, response).await?;
        Ok(())
    }

    async fn check_mutable(&self) -> Result<()> {
        let read_guard = self.version.read().await;
        match *read_guard {
            None => Ok(()),
            Some(version) => Err(Error::NotSupported {
                message: format!(
                    "Cannot mutate table reference fixed at version {}. Call checkout_latest() to get a mutable table reference.",
                    version
                ),
            }),
        }
    }

    async fn snapshot_read_state(&self) -> ReadSnapshot {
        let version = self.version.read().await;
        self.read_state_for_version(*version)
    }

    async fn snapshot_read_state_with_schema_generation(&self) -> (ReadSnapshot, u64) {
        let version = self.version.read().await;
        (
            self.read_state_for_version(*version),
            self.schema_cache.generation(),
        )
    }

    fn read_state_for_version(&self, version: Option<u64>) -> ReadSnapshot {
        // The caller holds the selector lock while sampling freshness.
        let (freshness_state, freshness) =
            freshness_state_snapshot(&self.freshness, self.client.read_consistency_interval);
        ReadSnapshot {
            version,
            freshness_state,
            freshness,
        }
    }

    /// Snapshot the freshness headers to attach to a single table request.
    /// Computed at call time so that retries reuse the same snapshot.
    fn snapshot_freshness_headers(&self) -> FreshnessHeaders {
        freshness_headers_snapshot(&self.freshness, self.client.read_consistency_interval)
    }

    fn reset_freshness(&self, checkout_baseline: Option<SystemTime>, pinned: bool) {
        let mut state = self.freshness.lock().unwrap();
        let generation = state.generation.wrapping_add(1);
        *state = FreshnessState {
            generation,
            pinned,
            checkout_baseline,
            ..FreshnessState::default()
        };
    }

    /// Send an LSM operator request with the transport retry layer **off**.
    ///
    /// Retry policy on these routes belongs to the checkpoint loop, which
    /// reads the status and can tell contention from a lost claim. Leaving the
    /// transport layer on would re-ask on its own schedule first, and surface
    /// an `Error::Retry` whose status the loop would then have to unwrap.
    async fn send_lsm_route(&self, request: RequestBuilder) -> Result<(String, reqwest::Response)> {
        let (request_id, response) = self.send(request, false).await?;
        let response = self.check_table_response(&request_id, response).await?;
        Ok((request_id, response))
    }

    pub(crate) async fn fetch_rte_stats(
        &self,
        include_sstable_rows: bool,
        checkpoint: Option<CheckpointRequest<'_>>,
    ) -> Result<Option<CheckpointStats>> {
        let mut body = serde_json::json!({ "include_sstable_rows": include_sstable_rows });
        if let Some(checkpoint) = checkpoint {
            body["checkpoint"] = serde_json::json!(checkpoint);
        }
        let request = self
            .client
            .post(&format!("/v1/table/{}/get_rte_stats/", self.identifier))
            .json(&body);
        let (request_id, response) = self.send_lsm_route(request).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;
        let parsed: GetRTEStatsResponse = serde_json::from_str(&body).map_err(|e| Error::Http {
            source: format!("Failed to parse get_rte_stats response: {e}").into(),
            request_id,
            status_code: None,
        })?;
        Ok(parsed.rte_stats.map(|stats| CheckpointStats {
            stats,
            checkpoint: parsed.checkpoint,
        }))
    }

    /// Record a version returned by a write so subsequent reads can request at
    /// least that version via `x-lancedb-min-version`. A returned `0` from a
    /// backward-compatible old server is ignored.
    fn track_write_version(&self, freshness_request: FreshnessHeaders, version: u64) {
        freshness_request.observe_write_version(&self.freshness, version);
    }

    /// Record a committed dataset version observed in a table response so
    /// subsequent requests ask for at least this version via
    /// `x-lancedb-min-read-version`,
    /// giving monotonic reads across load-balanced query nodes. A returned `0`
    /// (or absent header from an old server) is ignored.
    fn track_read_version(&self, version: u64) {
        track_read_version(&self.freshness, version);
    }

    async fn execute_paginated_query(
        &self,
        query: &AnyQuery,
        options: &QueryExecutionOptions,
    ) -> Result<crate::query::QueryResult> {
        let validated = crate::query::validate_pagination_request(query)?
            .expect("execute_paginated_query requires pagination");

        let mut request = self
            .client
            .post(&format!("/v1/table/{}/query/", self.identifier))
            .header(ACCEPT, QUERY_ACCEPT);

        let deadline = options
            .timeout
            .and_then(|timeout| Some((tokio::time::Instant::now().checked_add(timeout)?, timeout)));
        if let Some(timeout) = options.timeout
            && let Ok(timeout_ms) = u64::try_from(timeout.as_millis())
        {
            request = request.header(REQUEST_TIMEOUT_HEADER, timeout_ms);
        }

        let read_snapshot = self.snapshot_read_state().await;
        let mut query_bodies = self.prepare_query_bodies(query, read_snapshot.version)?;
        let body = query_bodies
            .pop()
            .expect("validated paginated query produces one request body");
        let req = request.json(&body);

        // When resuming from a page_token, suppress ALL THREE freshness headers
        // (`x-lancedb-min-version`, `x-lancedb-min-read-version`, and
        // `x-lancedb-min-timestamp`) and do NOT update FreshnessState from
        // historical paginated responses.
        let suppress_freshness = validated.page_token.is_some();
        let fut = async move {
            let (request_id, response) = if suppress_freshness {
                self.send_unfenced(req, true).await?
            } else {
                self.send_with_freshness(req, true, read_snapshot.freshness)
                    .await?
            };

            let response = match self.check_table_response(&request_id, response).await {
                Ok(response) => response,
                Err(error) => {
                    if is_old_server_missing_k_error(&error) {
                        return Err(Error::pagination_unsupported(
                            "server does not support cursor pagination; upgrade serving nodes",
                        ));
                    }
                    return Err(error);
                }
            };

            let pagination_version = response
                .headers()
                .get(&PAGINATION_VERSION_HEADER)
                .and_then(|value| value.to_str().ok());
            if pagination_version != Some("1") {
                return Err(Error::pagination_unsupported(
                    "server response did not confirm cursor pagination support (missing x-lancedb-pagination-version: 1); upgrade serving nodes",
                ));
            }

            let next_page_token = response
                .headers()
                .get(&NEXT_PAGE_TOKEN_HEADER)
                .and_then(|value| value.to_str().ok())
                .filter(|value| !value.is_empty())
                .map(str::to_owned);

            let stream = self.read_arrow_response_body(&request_id, response).await?;
            Ok((stream, next_page_token))
        };

        let (stream, next_page_token) = if let Some((deadline, timeout)) = deadline {
            tokio::time::timeout_at(deadline, fut)
                .await
                .map_err(|_| Error::Timeout {
                    message: format!("Query timeout after {} ms", timeout.as_millis()),
                })??
        } else {
            fut.await?
        };

        let stream = restore_projection_order(stream, &query.base().select);
        let stream = self
            .strip_disabled_scoring_autoprojection(stream, query, deadline)
            .await?;
        let stream: SendableRecordBatchStream =
            if options.use_server_batch_length || options.max_batch_length == 0 {
                stream
            } else {
                MaxBatchLengthStream::new_boxed(stream, options.max_batch_length as usize)
            };
        let stream: SendableRecordBatchStream = if let Some((deadline, timeout)) = deadline {
            Box::pin(TimeoutStream::with_deadline(stream, timeout, deadline))
        } else {
            stream
        };

        let stream = DatasetRecordBatchStream::new(stream).into();
        Ok(crate::query::QueryResult::from_remote(
            stream,
            next_page_token,
        ))
    }

    async fn execute_query(
        &self,
        query: &AnyQuery,
        options: &QueryExecutionOptions,
    ) -> Result<(
        Vec<SendableRecordBatchStream>,
        Option<(tokio::time::Instant, Duration)>,
    )> {
        if let AnyQuery::VectorQuery(query) = query
            && query.query_vector.len() > 1
            && query.base.reranker.is_some()
            && query.base.full_text_search.is_none()
        {
            // Reject unsupported options before fetching the vector column schema.
            Self::validate_vector_query_options(query)?;
            // Older servers execute one independent search per vector.
            query.validate_rerank_batch(!self.server_version.support_multivector())?;
            let schema = self.schema().await?;
            let schema = lance_core::datatypes::Schema::try_from(schema.as_ref())?;
            let (_, vector_type, _) =
                query.resolve_vector_column(&schema, query.query_vector[0].len())?;
            query.validate_rerank_batch(!matches!(vector_type, DataType::List(_)))?;
        }

        let mut request = self
            .client
            .post(&format!("/v1/table/{}/query/", self.identifier))
            .header(ACCEPT, QUERY_ACCEPT);

        // The timeout bounds the whole query, including reading the response, as
        // the server's own deadline for this request does. A deadline too far
        // away to represent is never reached.
        let deadline = options
            .timeout
            .and_then(|timeout| Some((tokio::time::Instant::now().checked_add(timeout)?, timeout)));
        if let Some(timeout) = options.timeout {
            // Also send to server, so it can abort the query if it takes too long.
            // (If it doesn't fit into u64, it's not worth sending anyways.)
            if let Ok(timeout_ms) = u64::try_from(timeout.as_millis()) {
                request = request.header(REQUEST_TIMEOUT_HEADER, timeout_ms);
            }
        }

        let read_snapshot = self.snapshot_read_state().await;
        let query_bodies = self.prepare_query_bodies(query, read_snapshot.version)?;
        let requests: Vec<reqwest::RequestBuilder> = query_bodies
            .into_iter()
            .map(|body| request.try_clone().unwrap().json(&body))
            .collect();

        let futures = requests.into_iter().map(|req| async move {
            let (request_id, response) = self
                .send_with_freshness(req, true, read_snapshot.freshness)
                .await?;
            self.read_arrow_response(&request_id, response).await
        });
        let streams = futures::future::try_join_all(futures);

        let streams = if let Some((deadline, timeout)) = deadline {
            tokio::time::timeout_at(deadline, streams)
                .await
                .map_err(|_| Error::Other {
                    message: format!("Query timeout after {} ms", timeout.as_millis()),
                    source: None,
                })??
        } else {
            streams.await?
        };

        if let Some(first) = streams.first() {
            let schema = first.schema();
            if streams.iter().skip(1).any(|stream| {
                stream.schema().metadata().get("lancedb:query_version")
                    != schema.metadata().get("lancedb:query_version")
            }) {
                return Err(Error::Runtime {
                    message: "Remote query responses refer to different table snapshots; retry the query against a fixed version".into(),
                });
            }
        }

        let identities_agree = streams.first().is_none_or(|first| {
            streams.iter().skip(1).all(|stream| {
                stream.schema().metadata().get("lancedb:query_snapshot")
                    == first.schema().metadata().get("lancedb:query_snapshot")
            })
        });
        let (drop_distance, drop_score) = self
            .disabled_scoring_autoprojection_flags(query, deadline)
            .await?;
        let streams = streams
            .into_iter()
            .map(|stream| {
                // Ordinary descriptor queries remain usable during an upgrade.
                // Deferred bytes require every leg's identity, so never preserve
                // the first leg's capability when another leg lacks or differs.
                let stream = if identities_agree {
                    stream
                } else {
                    let mut metadata = stream.schema().metadata().clone();
                    metadata.remove("lancedb:query_snapshot");
                    with_stream_metadata(stream, metadata)
                };
                let stream = restore_projection_order(stream, &query.base().select);
                let stream = strip_scoring_columns(stream, drop_distance, drop_score);
                match deadline {
                    Some((deadline, timeout)) => {
                        Box::pin(TimeoutStream::with_deadline(stream, timeout, deadline))
                    }
                    None => stream,
                }
            })
            .collect();
        Ok((streams, deadline))
    }

    async fn fetch_schema_at_version_unfenced(&self, version: Option<u64>) -> Result<SchemaRef> {
        let mut body = serde_json::json!({ "version": version });
        self.apply_branch_body(&mut body);
        let request = self
            .client
            .post(&format!("/v1/table/{}/describe/", self.identifier))
            .json(&body);
        let (request_id, response) = self.send_unfenced(request, true).await?;
        let response = Self::handle_table_not_found(&self.name, response, &request_id).await?;
        let response = self.client.check_response(&request_id, response).await?;
        let body = response.text().await.map_err(|e| {
            let status_code = e.status();
            Error::Http {
                source: Box::new(e),
                request_id: request_id.clone(),
                status_code,
            }
        })?;
        let description: TableDescription =
            serde_json::from_str(&body).map_err(|e| Error::Http {
                source: format!("Failed to parse table description: {}", e).into(),
                request_id,
                status_code: None,
            })?;
        schema_from_description(description.schema)
    }

    async fn disabled_scoring_autoprojection_flags(
        &self,
        query: &AnyQuery,
        deadline: Option<(tokio::time::Instant, Duration)>,
    ) -> Result<(bool, bool)> {
        let base = query.base();
        if !base.disable_scoring_autoprojection {
            return Ok((false, false));
        }
        let is_vector = matches!(query, AnyQuery::VectorQuery(vq) if !vq.query_vector.is_empty());
        let is_fts = base.full_text_search.is_some();
        if !is_vector && !is_fts {
            return Ok((false, false));
        }
        let want_distance = is_vector && !select_explicitly_includes(&base.select, "_distance");
        let want_score = is_fts && !select_explicitly_includes(&base.select, "_score");
        if !want_distance && !want_score {
            return Ok((false, false));
        }
        // When the caller explicitly chose projected columns/expressions that omit
        // `_distance`/`_score`, any scoring column in the server response is
        // guaranteed to be server auto-projection — no `/describe` call needed.
        if !matches!(base.select, Select::All) {
            return Ok((want_distance, want_score));
        }

        let continuation_token = base
            .pagination
            .as_ref()
            .and_then(|p| p.page_token.as_deref())
            .filter(|t| !t.is_empty());

        let schema_fut = async {
            if let Some(token) = continuation_token {
                let version = lance::dataset::scanner::decode_page_token_snapshot_version(token)
                    .map_err(|err| Error::pagination(err.into()))?;
                self.fetch_schema_at_version_unfenced(version).await
            } else {
                self.schema().await
            }
        };
        let table_schema = match deadline {
            Some((deadline, timeout)) => tokio::time::timeout_at(deadline, schema_fut)
                .await
                .map_err(|_| Error::Timeout {
                    message: format!("Query timeout after {} ms", timeout.as_millis()),
                })??,
            None => schema_fut.await?,
        };
        let drop_distance = want_distance && table_schema.field_with_name("_distance").is_err();
        let drop_score = want_score && table_schema.field_with_name("_score").is_err();
        Ok((drop_distance, drop_score))
    }

    async fn strip_disabled_scoring_autoprojection(
        &self,
        stream: Pin<Box<dyn RecordBatchStream + Send>>,
        query: &AnyQuery,
        deadline: Option<(tokio::time::Instant, Duration)>,
    ) -> Result<Pin<Box<dyn RecordBatchStream + Send>>> {
        let (drop_distance, drop_score) = self
            .disabled_scoring_autoprojection_flags(query, deadline)
            .await?;
        Ok(strip_scoring_columns(stream, drop_distance, drop_score))
    }

    fn prepare_query_bodies(
        &self,
        query: &AnyQuery,
        version: Option<u64>,
    ) -> Result<Vec<serde_json::Value>> {
        let pagination = crate::query::validate_pagination_request(query)?;
        let query = query.canonicalized()?;
        let mut base_body = serde_json::json!({ "version": version });
        self.apply_branch_body(&mut base_body);

        match query.as_ref() {
            AnyQuery::Query(query) => {
                let mut body = base_body.clone();
                self.apply_query_params(&mut body, query, pagination.as_ref())?;
                // Empty vector can be passed if no vector search is performed.
                body["vector"] = serde_json::Value::Array(Vec::new());
                Ok(vec![body])
            }
            AnyQuery::VectorQuery(query) => {
                self.apply_vector_query_params(base_body, query, pagination.as_ref())
            }
        }
    }

    fn invalidate_schema_cache(&self) {
        self.schema_cache.invalidate();
    }

    fn handle_error_invalidation(&self, error: &Error) {
        let status_code = match error {
            Error::Http { status_code, .. } => *status_code,
            Error::Retry { status_code, .. } => *status_code,
            _ => None,
        };
        if let Some(status_code) = status_code
            && Self::should_invalidate_cache_for_status(status_code)
        {
            self.invalidate_schema_cache();
        }
    }
}

fn is_old_server_missing_k_error(error: &Error) -> bool {
    let Some(status) = error.status_code() else {
        return false;
    };
    if status != StatusCode::BAD_REQUEST {
        return false;
    }
    if error
        .remote_error_metadata()
        .is_some_and(|metadata| metadata.error_code.is_some())
    {
        return false;
    }
    let message = error.to_string().to_ascii_lowercase();
    message.contains("missing field")
        && (message.contains("`k`") || message.contains("'k'") || message.contains("\"k\""))
}

fn with_stream_metadata(
    stream: SendableRecordBatchStream,
    metadata: HashMap<String, String>,
) -> SendableRecordBatchStream {
    let schema = Arc::new(
        stream
            .schema()
            .as_ref()
            .clone()
            .with_metadata(metadata.clone()),
    );
    let batches = stream.map(move |batch| {
        batch.map(|mut batch| {
            batch.schema_metadata_mut().clone_from(&metadata);
            batch
        })
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, batches))
}

fn select_explicitly_includes(select: &Select, name: &str) -> bool {
    match select {
        Select::All => false,
        Select::Columns(cols) => cols
            .iter()
            .any(|col| col == name || col.trim_matches('`') == name),
        Select::Dynamic(pairs) => pairs.iter().any(|(col, _)| col == name),
        Select::Expr(pairs) => pairs.iter().any(|(col, _)| col == name),
    }
}

fn strip_scoring_columns(
    stream: Pin<Box<dyn RecordBatchStream + Send>>,
    drop_distance: bool,
    drop_score: bool,
) -> Pin<Box<dyn RecordBatchStream + Send>> {
    if !drop_distance && !drop_score {
        return stream;
    }
    let schema = stream.schema();
    let indices: Vec<usize> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| {
            let name = field.name();
            !(drop_distance && name == "_distance") && !(drop_score && name == "_score")
        })
        .map(|(idx, _)| idx)
        .collect();
    if indices.len() == schema.fields().len() {
        return stream;
    }
    let fields = indices
        .iter()
        .map(|&idx| schema.field(idx).clone())
        .collect::<Vec<_>>();
    let new_schema = Arc::new(arrow_schema::Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    ));
    let batches = stream.map(move |batch| {
        batch.and_then(|batch| batch.project(&indices).map_err(DataFusionError::from))
    });
    Box::pin(RecordBatchStreamAdapter::new(new_schema, batches))
}

fn restore_projection_order(
    stream: Pin<Box<dyn RecordBatchStream + Send>>,
    select: &Select,
) -> Pin<Box<dyn RecordBatchStream + Send>> {
    let pairs = match select {
        Select::Dynamic(pairs) => pairs.iter().map(|(name, _)| name).collect::<Vec<_>>(),
        Select::Expr(pairs) => pairs.iter().map(|(name, _)| name).collect::<Vec<_>>(),
        _ => return stream,
    };

    let schema = stream.schema();
    let mut remaining = (0..schema.fields().len()).collect::<Vec<_>>();
    let mut indices = Vec::with_capacity(remaining.len());
    for name in pairs {
        if let Some(position) = remaining
            .iter()
            .position(|&index| schema.field(index).name() == name)
        {
            indices.push(remaining.remove(position));
        }
    }
    indices.extend(remaining);
    if indices
        .iter()
        .enumerate()
        .all(|(index, &field)| index == field)
    {
        return stream;
    }

    // Older servers may sort alias maps even when the request preserves their
    // order. Reorder the schema and every batch while keeping server-added fields.
    let fields = indices
        .iter()
        .map(|&index| schema.field(index).clone())
        .collect::<Vec<_>>();
    let schema = Arc::new(arrow_schema::Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    ));
    let batches = stream.map(move |batch| {
        batch.and_then(|batch| batch.project(&indices).map_err(DataFusionError::from))
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, batches))
}

#[derive(Deserialize)]
struct TableDescription {
    version: u64,
    schema: JsonSchema,
    location: Option<String>,
    #[serde(skip)]
    batch_function_declaration: bool,
    #[serde(skip)]
    batch_function_refresh: bool,
}

/// Keep server-owned Function assignment columns out of client schemas.
fn schema_from_description(schema: JsonSchema) -> Result<SchemaRef> {
    let schema: arrow_schema::Schema = schema.try_into()?;
    // Reading a schema must remain possible with newer binding metadata.
    let bindings = crate::table::computed_columns::function_bindings(&schema).unwrap_or_default();
    let assignments = bindings
        .iter()
        .filter_map(|binding| {
            binding
                .assignment()
                .map(|assignment| assignment.output_name.as_str())
        })
        .collect::<HashSet<_>>();
    if assignments.is_empty() {
        return Ok(Arc::new(schema));
    }
    let fields = schema
        .fields()
        .iter()
        .filter(|field| !assignments.contains(field.name().as_str()))
        .cloned()
        .collect::<Vec<_>>();
    Ok(Arc::new(arrow_schema::Schema::new_with_metadata(
        fields,
        schema.metadata,
    )))
}

/// How a response body frames its Arrow IPC payload. `fetch_blobs` answers with stream
/// framing, and `/query` with stream framing only on servers that stream query results,
/// so the reader is picked per response.
enum ArrowIpcFraming {
    File,
    Stream,
}

/// A response with no `Content-Type` uses file framing, preserving this helper's
/// behavior before `fetch_blobs` introduced stream responses.
fn resolve_arrow_ipc_framing(
    content_type: Option<&str>,
    request_id: &str,
) -> Result<ArrowIpcFraming> {
    let Some(media_type) = content_type.map(base_media_type) else {
        return Ok(ArrowIpcFraming::File);
    };
    if media_type.eq_ignore_ascii_case(ARROW_STREAM_CONTENT_TYPE) {
        return Ok(ArrowIpcFraming::Stream);
    }
    if media_type.eq_ignore_ascii_case(ARROW_FILE_CONTENT_TYPE) {
        return Ok(ArrowIpcFraming::File);
    }
    Err(Error::Http {
        source: format!(
            "Expected an Arrow IPC response with Content-Type '{ARROW_STREAM_CONTENT_TYPE}' \
            or '{ARROW_FILE_CONTENT_TYPE}', got '{media_type}'"
        )
        .into(),
        request_id: request_id.into(),
        status_code: None,
    })
}

/// An Arrow IPC stream carrying `schema` and no batches.
///
/// The body of an all-null `add_columns`: the server reads the fields to
/// add straight off the schema message, so nothing but the field list is
/// worth sending.
fn write_ipc_schema(schema: &arrow_schema::Schema) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    {
        let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut body, schema)?;
        writer.finish()?;
    }
    Ok(body)
}

/// Strip media-type parameters before matching against the Arrow content types.
fn base_media_type(content_type: &str) -> &str {
    match content_type.split_once(';') {
        Some((media_type, _parameters)) => media_type.trim(),
        None => content_type.trim(),
    }
}

/// Extract an Error from Arc<Error>, reconstructing if the Arc is shared.
/// This is needed because `Shared` futures cache results internally, so
/// `Arc::try_unwrap` typically fails.
fn unwrap_shared_error(arc: Arc<Error>) -> Error {
    match Arc::try_unwrap(arc) {
        Ok(err) => err,
        Err(arc) => arc.clone_shared().unwrap_or_else(|| match &*arc {
            Error::TableNotFound { name, source } => Error::TableNotFound {
                name: name.clone(),
                source: source.to_string().into(),
            },
            _ => Error::Runtime {
                message: arc.to_string(),
            },
        }),
    }
}

#[allow(clippy::too_many_arguments)]
async fn fetch_schema<S: HttpSend>(
    client: &RestfulLanceDbClient<S>,
    identifier: &str,
    table_name: &str,
    read_snapshot: ReadSnapshot,
    branch: Option<String>,
    freshness: Arc<Mutex<FreshnessState>>,
    blob_ranges_supported: Arc<AtomicBool>,
    blob_locations_supported: Arc<AtomicBool>,
) -> Result<SchemaRef> {
    let mut body = serde_json::json!({ "version": read_snapshot.version });
    if let Some(branch) = &branch {
        body["branch"] = serde_json::Value::String(branch.clone());
    }
    let freshness_headers = read_snapshot.freshness;
    let request = freshness_headers
        .apply(client.post(&format!("/v1/table/{}/describe/", identifier)))
        .json(&body);

    let (request_id, response) = client.send_with_retry(request, None, true).await?;

    let response =
        RemoteTable::<S>::handle_table_not_found(table_name, response, &request_id).await?;

    let response = client.check_response(&request_id, response).await?;
    freshness_headers.observe_headers(&freshness, response.headers());
    blob_ranges_supported.store(
        response
            .headers()
            .get("x-lancedb-blob-ranges")
            .is_some_and(|value| value == "1"),
        AtomicOrdering::Relaxed,
    );
    blob_locations_supported.store(
        response
            .headers()
            .get("x-lancedb-blob-locations")
            .is_some_and(|value| value == "1"),
        AtomicOrdering::Relaxed,
    );
    let body = response.text().await.map_err(|e| {
        let status_code = e.status();
        Error::Http {
            source: Box::new(e),
            request_id: request_id.clone(),
            status_code,
        }
    })?;

    let description: TableDescription = serde_json::from_str(&body).map_err(|e| Error::Http {
        source: format!("Failed to parse table description: {}", e).into(),
        request_id,
        status_code: None,
    })?;
    freshness_headers.observe_version(&freshness, description.version);
    if !freshness_headers.is_current(&freshness) {
        return Err(Error::Runtime {
            message: SCHEMA_SELECTOR_CHANGED.to_string(),
        });
    }

    schema_from_description(description.schema)
}

impl<S: HttpSend> std::fmt::Display for RemoteTable<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RemoteTable({})", self.identifier)
    }
}

#[cfg(all(test, feature = "remote"))]
mod test_utils {
    use super::*;
    use crate::remote::ClientConfig;
    use crate::remote::client::test_utils::client_with_handler;
    use crate::remote::client::test_utils::{
        MockSender, client_with_handler_and_config, client_with_handler_and_interval,
    };

    impl RemoteTable<MockSender> {
        pub fn new_mock<F, T>(name: String, handler: F, version: Option<semver::Version>) -> Self
        where
            F: Fn(reqwest::Request) -> http::Response<T> + Send + Sync + 'static,
            T: Into<reqwest::Body>,
        {
            let client = client_with_handler(handler);
            Self {
                client,
                db_name: "default".to_string(),
                name: name.clone(),
                namespace: vec![],
                identifier: name,
                server_version: version.map(ServerVersion).unwrap_or_default(),
                sql_client: None,
                version: Arc::new(RwLock::new(None)),
                location: RwLock::new(None),
                schema_cache: BackgroundCache::new(SCHEMA_CACHE_TTL, SCHEMA_CACHE_REFRESH_WINDOW),
                blob_ranges_supported: Arc::new(AtomicBool::new(false)),
                blob_locations_supported: Arc::new(AtomicBool::new(false)),
                blob_metadata_retry_at: Default::default(),
                wal_pk_fusion: PkFusionMemory::default(),
                freshness: Arc::new(Mutex::new(FreshnessState::default())),
                branch: None,
                expected_query_snapshot: None,
            }
        }

        pub fn new_mock_with_consistency_interval<F, T>(
            name: String,
            handler: F,
            read_consistency_interval: Option<Duration>,
        ) -> Self
        where
            F: Fn(reqwest::Request) -> http::Response<T> + Send + Sync + 'static,
            T: Into<reqwest::Body>,
        {
            let client = client_with_handler_and_interval(handler, read_consistency_interval);
            Self {
                client,
                db_name: "default".to_string(),
                name: name.clone(),
                namespace: vec![],
                identifier: name,
                server_version: ServerVersion::default(),
                sql_client: None,
                version: Arc::new(RwLock::new(None)),
                location: RwLock::new(None),
                schema_cache: BackgroundCache::new(SCHEMA_CACHE_TTL, SCHEMA_CACHE_REFRESH_WINDOW),
                blob_ranges_supported: Arc::new(AtomicBool::new(false)),
                blob_locations_supported: Arc::new(AtomicBool::new(false)),
                blob_metadata_retry_at: Default::default(),
                wal_pk_fusion: PkFusionMemory::default(),
                freshness: Arc::new(Mutex::new(FreshnessState::default())),
                branch: None,
                expected_query_snapshot: None,
            }
        }

        pub fn new_mock_with_config<F, T>(name: String, handler: F, config: ClientConfig) -> Self
        where
            F: Fn(reqwest::Request) -> http::Response<T> + Send + Sync + 'static,
            T: Into<reqwest::Body>,
        {
            Self::new_mock_with_version_and_config(name, handler, None, config)
        }

        pub fn new_mock_with_version_and_config<F, T>(
            name: String,
            handler: F,
            version: Option<semver::Version>,
            config: ClientConfig,
        ) -> Self
        where
            F: Fn(reqwest::Request) -> http::Response<T> + Send + Sync + 'static,
            T: Into<reqwest::Body>,
        {
            let client = client_with_handler_and_config(handler, config);
            Self {
                client,
                db_name: "default".to_string(),
                name: name.clone(),
                namespace: vec![],
                identifier: name,
                server_version: version.map(ServerVersion).unwrap_or_default(),
                sql_client: None,
                version: Arc::new(RwLock::new(None)),
                location: RwLock::new(None),
                schema_cache: BackgroundCache::new(SCHEMA_CACHE_TTL, SCHEMA_CACHE_REFRESH_WINDOW),
                blob_ranges_supported: Arc::new(AtomicBool::new(false)),
                blob_locations_supported: Arc::new(AtomicBool::new(false)),
                blob_metadata_retry_at: Default::default(),
                wal_pk_fusion: PkFusionMemory::default(),
                freshness: Arc::new(Mutex::new(FreshnessState::default())),
                branch: None,
                expected_query_snapshot: None,
            }
        }
    }
}

#[derive(Debug)]
struct UnknownWriteOutcome {
    upload_id: String,
    source: Error,
}

impl std::fmt::Display for UnknownWriteOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Multipart write {} commit outcome unknown; no abort or replay was attempted. Check the table before retrying: {}",
            self.upload_id, self.source
        )
    }
}

impl std::error::Error for UnknownWriteOutcome {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

fn multipart_outcome_error(upload_id: &str, err: Error) -> Error {
    let (request_id, status_code) = match &err {
        Error::Http {
            request_id,
            status_code,
            ..
        }
        | Error::Retry {
            request_id,
            status_code,
            ..
        } => (request_id.clone(), *status_code),
        _ => return err,
    };
    if status_code.is_some_and(|status| !status.is_server_error()) {
        return err;
    }
    log::warn!(
        "Multipart write {upload_id} completion failed; commit outcome may be unknown: {err}. Check the table before retrying."
    );
    Error::Http {
        request_id,
        status_code,
        source: Box::new(UnknownWriteOutcome {
            upload_id: upload_id.to_owned(),
            source: err,
        }),
    }
}

impl<S: HttpSend + 'static> RemoteTable<S> {
    fn is_retryable_write_error(&self, err: &Error) -> bool {
        // Transaction conflicts and explicit rate limits reject the write.
        // A gateway 5xx says nothing about whether its manifest was committed.
        let safe_status = |status| {
            matches!(status, StatusCode::CONFLICT | StatusCode::TOO_MANY_REQUESTS)
                && self.client.retry_config.statuses.contains(&status)
        };
        match err {
            Error::Http {
                source,
                status_code,
                ..
            } => {
                source
                    .downcast_ref::<reqwest::Error>()
                    .is_some_and(|e| e.is_connect())
                    || status_code.is_some_and(safe_status)
            }
            Error::Retry { status_code, .. } => status_code.is_some_and(safe_status),
            _ => false,
        }
    }

    async fn send_write_request(
        &self,
        request: RequestBuilder,
        freshness: FreshnessHeaders,
        retries: Option<u8>,
    ) -> Result<(String, Response)> {
        let client = self.client.with_retries(retries);
        let mut counter = crate::remote::retry::RetryCounter::new(
            &client.retry_config,
            uuid::Uuid::new_v4().to_string(),
        );
        loop {
            let req = request.try_clone().ok_or_else(|| Error::Runtime {
                message: "Write request cannot be replayed".into(),
            })?;
            let result = async {
                let (id, response) = client.send(freshness.apply(req)).await?;
                let response = self.check_table_response(&id, response).await?;
                freshness.observe_headers(&self.freshness, response.headers());
                Ok((id, response))
            }
            .await;
            match result {
                Err(err) if self.is_retryable_write_error(&err) => {
                    counter.increment_from_error(err)?;
                    tokio::time::sleep(counter.next_sleep_time()).await;
                }
                result => return result,
            }
        }
    }

    async fn add_single_partition(&self, output: PreprocessingOutput) -> Result<AddResult> {
        use crate::remote::retry::RetryCounter;

        let _guard = output.tracker.as_ref().map(|t| t.track_task());
        let client = self.client.with_retries(output.retries);
        let freshness_request = self.snapshot_freshness_headers();

        let mut insert: Arc<dyn ExecutionPlan> = Arc::new(
            RemoteWriteExec::new(
                self.name.clone(),
                self.identifier.clone(),
                client.clone(),
                output.plan,
                WriteOp::Insert {
                    overwrite: output.overwrite,
                },
                output.tracker.clone(),
                self.branch.clone(),
            )
            .with_freshness(
                self.freshness.clone(),
                self.client.read_consistency_interval,
            ),
        );

        let mut retry_counter =
            RetryCounter::new(&client.retry_config, uuid::Uuid::new_v4().to_string());

        loop {
            let stream = execute_plan(insert.clone(), Default::default())?;
            let result: Result<Vec<_>> = stream.try_collect().await.map_err(Error::from);

            match result {
                Ok(_) => {
                    let add_result = (insert.as_ref() as &dyn std::any::Any)
                        .downcast_ref::<RemoteWriteExec<S>>()
                        .and_then(|i| i.add_result())
                        .unwrap_or(AddResult { version: 0 });

                    if output.overwrite {
                        self.invalidate_schema_cache();
                    }
                    self.track_write_version(freshness_request, add_result.version);

                    return Ok(add_result);
                }
                Err(err) if output.rescannable && self.is_retryable_write_error(&err) => {
                    retry_counter.increment_from_error(err)?;
                    tokio::time::sleep(retry_counter.next_sleep_time()).await;
                    insert = insert.reset_state()?;
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
    }

    async fn add_multipart(
        &self,
        output: PreprocessingOutput,
        num_partitions: usize,
    ) -> Result<AddResult> {
        if let Some(tracker) = &output.tracker {
            tracker.use_acknowledged_parts();
        }
        let freshness_request = self.snapshot_freshness_headers();
        let upload_id = self.create_multipart_write(output.retries).await?;
        if let Err(err) = self
            .execute_multipart_inserts(&upload_id, &output, num_partitions)
            .await
        {
            if let Err(abort_err) = self.abort_multipart_write(&upload_id, output.retries).await {
                log::warn!(
                    "Failed to abort multipart write {}: {}",
                    upload_id,
                    abort_err
                );
            }
            return Err(err);
        }
        // A lost complete response can mean a successful commit. Neither repeat
        // complete nor start a new upload session without a server commit token.
        let result = match self.complete_multipart_write(&upload_id).await {
            Ok(result) => result,
            Err(err) => {
                let status_code = match &err {
                    Error::Http { status_code, .. } | Error::Retry { status_code, .. } => {
                        *status_code
                    }
                    _ => return Err(err),
                };
                // These responses positively reject the commit. Cleanup remains
                // best effort and must not replace the original write error.
                if matches!(
                    status_code,
                    Some(StatusCode::CONFLICT | StatusCode::TOO_MANY_REQUESTS)
                ) {
                    if let Err(abort_err) =
                        self.abort_multipart_write(&upload_id, output.retries).await
                    {
                        log::warn!(
                            "Failed to abort rejected multipart write {}: {}",
                            upload_id,
                            abort_err
                        );
                    }
                    return Err(err);
                }
                let outcome_err = multipart_outcome_error(&upload_id, err);
                if output.overwrite
                    && matches!(
                        &outcome_err,
                        Error::Http { source, .. }
                            if source.downcast_ref::<UnknownWriteOutcome>().is_some()
                    )
                {
                    self.invalidate_schema_cache();
                }
                return Err(outcome_err);
            }
        };
        if output.overwrite {
            self.invalidate_schema_cache();
        }
        self.track_write_version(freshness_request, result.version);
        Ok(result)
    }

    async fn execute_multipart_inserts(
        &self,
        upload_id: &str,
        output: &PreprocessingOutput,
        num_partitions: usize,
    ) -> Result<()> {
        let client = self.client.with_retries(output.retries);

        let plan = Arc::new(
            datafusion_physical_plan::repartition::RepartitionExec::try_new(
                output.plan.clone(),
                datafusion_physical_plan::Partitioning::RoundRobinBatch(num_partitions),
            )?,
        ) as Arc<dyn ExecutionPlan>;

        let insert = Arc::new(
            RemoteWriteExec::new_multipart(
                self.name.clone(),
                self.identifier.clone(),
                client,
                plan,
                output.overwrite,
                upload_id.to_string(),
                output.tracker.clone(),
                self.branch.clone(),
                self.client.max_bytes_per_request(),
                self.client.max_request_duration(),
            )
            .with_freshness(
                self.freshness.clone(),
                self.client.read_consistency_interval,
            ),
        );

        let task_ctx = Arc::new(datafusion_execution::TaskContext::default());
        let tracker = output.tracker.clone();
        let mut join_set = tokio::task::JoinSet::new();
        for partition in 0..num_partitions {
            let exec = insert.clone();
            let ctx = task_ctx.clone();
            let tracker = tracker.clone();
            // Register the partition before it is scheduled: a partition that is
            // queued but never polled still counts as an unfinished writer, so
            // completion cannot fire while it is pending.
            let guard = tracker.as_ref().map(|t| t.track_task());
            join_set.spawn(async move {
                let _guard = guard;
                let mut stream = exec
                    .execute(partition, ctx)
                    .map_err(|e| -> Error { e.into() })?;
                while let Some(batch) = stream.next().await {
                    batch.map_err(|e| -> Error { e.into() })?;
                }
                Ok::<_, Error>(())
            });
        }

        // JoinSet aborts all remaining tasks when dropped, so if we return
        // early on error the orphaned tasks are automatically cancelled.
        while let Some(result) = join_set.join_next().await {
            result.map_err(|e| Error::Runtime {
                message: format!("Insert task panicked: {}", e),
            })??;
        }

        Ok(())
    }
}

/// Deserialize an index's `created_at` field.
///
/// The server returns this as an RFC 3339 string (e.g. `"2026-06-18T21:37:36.637Z"`),
/// but older deployments sent a unix timestamp in milliseconds. Accept both so the
/// client works against any server version.
fn deserialize_created_at<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<DateTime<Utc>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error as _;

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum CreatedAt {
        Rfc3339(String),
        Millis(i64),
    }

    match Option::<CreatedAt>::deserialize(deserializer)? {
        None => Ok(None),
        Some(CreatedAt::Rfc3339(s)) => DateTime::parse_from_rfc3339(&s)
            .map(|dt| Some(dt.with_timezone(&Utc)))
            .map_err(D::Error::custom),
        Some(CreatedAt::Millis(ms)) => Ok(DateTime::from_timestamp_millis(ms)),
    }
}

impl<S: HttpSend + 'static> RemoteTable<S> {
    async fn index_stats_read_snapshot(
        &self,
        index_name: &str,
        read_snapshot: ReadSnapshot,
    ) -> Result<Option<IndexStatistics>> {
        // This also guards the stats requests made while listing indices on legacy servers.
        let encoded_name = encode_index_name(index_name)?;
        let mut body = serde_json::json!({ "version": read_snapshot.version });
        self.apply_branch_body(&mut body);
        let request = self
            .client
            .post(&format!(
                "/v1/table/{}/index/{encoded_name}/stats/",
                self.identifier
            ))
            .json(&body);

        let (request_id, response) = self
            .send_with_freshness(request, true, read_snapshot.freshness)
            .await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;
        let stats = serde_json::from_str(&body).map_err(|e| Error::Http {
            source: format!("Failed to parse index statistics: {}", e).into(),
            request_id,
            status_code: None,
        })?;
        Ok(Some(stats))
    }

    /// Parse the response from `/index/list/` into `IndexConfig` entries.
    ///
    /// When the server returns `index_type` inline, no stats calls are needed.
    /// For legacy responses, a `/index/{name}/stats/` call is made for each
    /// addressable index to retrieve the type. Unsafe legacy names are omitted
    /// because their type cannot be retrieved without changing the URL route.
    async fn parse_index_list_response(
        &self,
        body: &str,
        request_id: &str,
        read_snapshot: ReadSnapshot,
        schema_cache_generation: u64,
        list_read_version: Option<u64>,
    ) -> Result<Vec<IndexConfig>> {
        use crate::index::IndexType;

        #[derive(Deserialize)]
        struct ListIndicesResponse {
            indexes: Vec<IndexListEntry>,
        }

        #[derive(Deserialize)]
        struct IndexListEntry {
            index_name: String,
            columns: Vec<String>,
            // Present on enriched responses; absent on legacy servers.
            // Used as the sentinel to decide whether to skip the stats call.
            index_type: Option<IndexType>,
            index_uuid: Option<String>,
            #[serde(default, deserialize_with = "deserialize_created_at")]
            created_at: Option<DateTime<Utc>>,
            num_indexed_rows: Option<u64>,
            num_unindexed_rows: Option<u64>,
            size_bytes: Option<u64>,
            num_segments: Option<u32>,
            index_version: Option<i32>,
            index_details: Option<String>,
            type_url: Option<String>,
        }

        let mut response: ListIndicesResponse =
            serde_json::from_str(body).map_err(|err| Error::Http {
                source: format!(
                    "Failed to parse list_indices response: {}, body: {}",
                    err, body
                )
                .into(),
                request_id: request_id.to_string(),
                status_code: None,
            })?;

        // Legacy entries need an addressable name to look up their type.
        response.indexes.retain(|entry| {
            entry.index_type.is_some() || encode_index_name(&entry.index_name).is_ok()
        });
        let resolve_columns = |schema: &SchemaRef| {
            response
                .indexes
                .iter()
                .map(|entry| {
                    entry
                        .columns
                        .iter()
                        .map(|column| {
                            resolve_arrow_field_path(schema, column)
                                .map(|(canonical_column, _)| canonical_column)
                        })
                        .collect::<Result<Vec<_>>>()
                })
                .collect::<Result<Vec<_>>>()
        };

        let columns_match_wire_paths = |columns: &[Vec<String>]| {
            use lance_core::datatypes::parse_field_path;

            response
                .indexes
                .iter()
                .zip(columns)
                .all(|(entry, columns)| {
                    entry.columns.iter().zip(columns).all(|(wire, resolved)| {
                        wire == resolved
                            || parse_field_path(wire)
                                .ok()
                                .zip(parse_field_path(resolved).ok())
                                .is_some_and(|(wire, resolved)| wire == resolved)
                    })
                })
        };
        let cached = self
            .cached_schema_read_snapshot(read_snapshot)
            .map(|schema| resolve_columns(&schema).map(|columns| (schema, columns)));
        let (schema, columns) = match cached {
            Some(Ok((schema, columns))) if columns_match_wire_paths(&columns) => (schema, columns),
            Some(Err(error)) if !matches!(error, Error::Schema { .. }) => return Err(error),
            _ => {
                // A cached schema can miss a new column or resolve it to a different
                // column by case. Keep the original selector and use the list response
                // version as a lower bound for latest reads.
                let mut schema_snapshot = read_snapshot;
                if schema_snapshot.version.is_none() {
                    schema_snapshot.freshness.min_read_version = schema_snapshot
                        .freshness
                        .min_read_version
                        .max(list_read_version);
                }
                let schema = self.describe_schema_read_snapshot(schema_snapshot).await?;
                let columns = resolve_columns(&schema)?;
                // A legacy or lagging node can resolve a path only by case.
                // Return that result, but don't cache its schema.
                if columns_match_wire_paths(&columns) {
                    self.cache_schema_read_snapshot(
                        read_snapshot,
                        schema_cache_generation,
                        &schema,
                    )
                    .await;
                }
                (schema, columns)
            }
        };

        let mut futures = Vec::with_capacity(response.indexes.len());
        for (entry, columns) in response.indexes.into_iter().zip(columns) {
            let future = async move {
                if let Some(index_type) = entry.index_type {
                    // Enriched response: all fields available, no stats call needed.
                    Ok(Some(IndexConfig {
                        name: entry.index_name,
                        index_type,
                        columns,
                        index_uuid: entry.index_uuid,
                        type_url: entry.type_url,
                        created_at: entry.created_at,
                        num_indexed_rows: entry.num_indexed_rows,
                        num_unindexed_rows: entry.num_unindexed_rows,
                        size_bytes: entry.size_bytes,
                        num_segments: entry.num_segments,
                        index_version: entry.index_version,
                        index_details: entry.index_details,
                    }))
                } else {
                    // Legacy response: fetch index type via stats endpoint.
                    match self
                        .index_stats_read_snapshot(&entry.index_name, read_snapshot)
                        .await
                    {
                        Ok(Some(stats)) => Ok(Some(IndexConfig {
                            name: entry.index_name,
                            index_type: stats.index_type,
                            columns,
                            index_uuid: None,
                            type_url: None,
                            created_at: None,
                            num_indexed_rows: None,
                            num_unindexed_rows: None,
                            size_bytes: None,
                            num_segments: None,
                            index_version: None,
                            index_details: None,
                        })),
                        Ok(None) => Ok(None), // Index deleted since we listed it.
                        Err(e) => Err(e),
                    }
                }
            };
            futures.push(future);
        }

        let results = futures::future::try_join_all(futures).await?;
        let mut indices: Vec<IndexConfig> = results.into_iter().flatten().collect();
        let lance_schema = lance_core::datatypes::Schema::try_from(schema.as_ref())?;
        for index in &mut indices {
            if index.index_type == IndexType::FTS {
                // The wire format uses physical paths for schema resolution. Match
                // native tables by exposing list-transparent paths to callers.
                for column in &mut index.columns {
                    let field_id = lance_schema.field_id(column)?;
                    *column = public_fts_field_path_by_id(&lance_schema, field_id)?;
                }
            }
        }
        Ok(indices)
    }
}

/// Reject per-write layout options that the remote insert protocol cannot carry.
///
/// Remote inserts only transmit `mode`; file and row-group sizing is managed by
/// the server. Silently dropping these values would produce a different layout
/// than the caller requested.
fn ensure_remote_add_supports_write_params(write_params: Option<&WriteParams>) -> Result<()> {
    let Some(write_params) = write_params else {
        return Ok(());
    };
    let defaults = WriteParams::default();
    let unsupported: Vec<&str> = [
        (
            "max_rows_per_file",
            write_params.max_rows_per_file != defaults.max_rows_per_file,
        ),
        (
            "max_rows_per_group",
            write_params.max_rows_per_group != defaults.max_rows_per_group,
        ),
        (
            "max_bytes_per_file",
            write_params.max_bytes_per_file != defaults.max_bytes_per_file,
        ),
    ]
    .into_iter()
    .filter_map(|(name, differs)| differs.then_some(name))
    .collect();
    if unsupported.is_empty() {
        return Ok(());
    }
    Err(Error::NotSupported {
        message: format!(
            "write_options.lance_write_params layout options are not supported when adding data to a LanceDB Enterprise table: {}; only mode=overwrite is supported",
            unsupported.join(", ")
        ),
    })
}

#[async_trait]
impl<S: HttpSend> BaseTable for RemoteTable<S> {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn analyze_plan_is_remote(&self) -> bool {
        true
    }
    fn name(&self) -> &str {
        &self.name
    }

    fn namespace(&self) -> &[String] {
        &self.namespace
    }

    fn id(&self) -> &str {
        &self.identifier
    }
    async fn materialized_view_info(&self) -> Result<MaterializedViewInfo> {
        self.sql_client
            .as_ref()
            .ok_or_else(|| Error::NotSupported {
                message: "SQL is unavailable for this remote table client".into(),
            })?
            .describe_materialized_view(&self.name, &self.namespace)
            .await
    }

    async fn refresh_materialized_view_async(
        &self,
        source_version: Option<u64>,
        full: bool,
    ) -> Result<Job<RefreshMaterializedViewResult>> {
        self.refresh_materialized_view_async_with_options(source_version, full, Default::default())
            .await
    }

    async fn refresh_materialized_view_async_with_options(
        &self,
        source_version: Option<u64>,
        full: bool,
        options: crate::materialized_view::RefreshMaterializedViewOptions,
    ) -> Result<Job<RefreshMaterializedViewResult>> {
        let with_clause = options.sql_clause(full)?;
        self.check_mutable().await?;
        if source_version.is_some() {
            return Err(Error::NotSupported {
                message: "source-version pinning is available only for local materialized views"
                    .to_string(),
            });
        }
        let sql_client = self.sql_client.clone().ok_or_else(|| Error::NotSupported {
            message: "SQL is unavailable for this remote table client".to_string(),
        })?;
        let statement = format!(
            "REFRESH MATERIALIZED VIEW {}{}",
            quote_sql_identifier(&self.name),
            with_clause,
        );
        let namespace = self.namespace.clone();
        let client = self.client.clone();
        let db_name = self.db_name.clone();
        let name = self.name.clone();
        let identifier = self.identifier.clone();
        let server_version = self.server_version.clone();
        let freshness = self.freshness.clone();
        let freshness_request = self.snapshot_freshness_headers();
        let job_sql_client = sql_client.clone();
        let submission = sql_client
            .submit_materialized_view_job(statement, self.namespace.clone())
            .await?;
        match submission {
            crate::remote::sql::materialized_view::MaterializedViewJobSubmission::AlreadyExists => {
                Err(Error::Runtime {
                    message:
                        "REFRESH MATERIALIZED VIEW returned a create-only already_exists status"
                            .into(),
                })
            }
            crate::remote::sql::materialized_view::MaterializedViewJobSubmission::Registry {
                job_id,
            } => Ok(Job::new_typed(Box::new(MaterializedViewRefreshJob {
                inner: RemoteJob::new(self.client.clone(), job_id),
                client: self.client.clone(),
                db_name: self.db_name.clone(),
                name: self.name.clone(),
                namespace: self.namespace.clone(),
                identifier: self.identifier.clone(),
                server_version: self.server_version.clone(),
                sql_client: self.sql_client.clone(),
                freshness: self.freshness.clone(),
                freshness_request: self.snapshot_freshness_headers(),
            }))),
            crate::remote::sql::materialized_view::MaterializedViewJobSubmission::Query(query) => {
                Ok(sql_client.query_job(query, move || async move {
                    let table = Self::new_with_sql_client(
                        client,
                        db_name,
                        name,
                        namespace,
                        identifier,
                        server_version,
                        Some(job_sql_client),
                    );
                    table.checkout_latest().await?;
                    let version = table.version().await?;
                    freshness_request.observe_version(&freshness, version);
                    Ok(RefreshMaterializedViewResult {
                        // The SQL job adapter does not expose refresh metrics. Table
                        // metadata cannot tell us what this refresh actually did.
                        mode: None,
                        rows_written: None,
                        source_version: None,
                        version,
                    })
                }))
            }
        }
    }
    async fn query_snapshot_with_identity(
        &self,
        version: u64,
        identity: &str,
    ) -> Result<Arc<dyn BaseTable>> {
        if version == 0 || !valid_query_snapshot_identity(identity) {
            return Err(Error::InvalidInput {
                message: "invalid or unsupported query snapshot identity".into(),
            });
        }
        let mut snapshot = self.with_branch(self.branch.clone());
        *snapshot.version.write().await = Some(version);
        snapshot.reset_freshness(None, true);
        snapshot.expected_query_snapshot = Some(identity.to_owned());
        Ok(Arc::new(snapshot))
    }

    async fn query_snapshot(&self) -> Result<Arc<dyn BaseTable>> {
        let description = self.describe().await?;
        let TableDescription {
            version,
            schema,
            location,
            ..
        } = description;
        let schema = schema_from_description(schema)?;
        let snapshot = self.with_branch(self.branch.clone());
        *snapshot.version.write().await = Some(version);
        snapshot.reset_freshness(None, true);
        *snapshot.location.write().await = location;
        snapshot.schema_cache.seed(schema);
        Ok(Arc::new(snapshot))
    }
    async fn version(&self) -> Result<u64> {
        self.describe().await.map(|desc| desc.version)
    }

    async fn checkout_current(&self) -> Result<Arc<dyn BaseTable>> {
        let description = self.describe().await?;
        let TableDescription {
            version,
            schema,
            location,
            ..
        } = description;
        let schema = schema_from_description(schema)?;
        let snapshot = self.with_branch(self.branch.clone());
        *snapshot.version.write().await = Some(version);
        snapshot.reset_freshness(None, true);
        *snapshot.location.write().await = location;
        snapshot.schema_cache.seed(schema);
        Ok(Arc::new(snapshot))
    }

    async fn checkout(&self, version: u64) -> Result<()> {
        // Validate the version exists. The describe is sent without freshness
        // headers so a stale `min_version` from a previous write doesn't ride
        // along on an explicit time-travel request.
        let request = self
            .client
            .post(&format!("/v1/table/{}/describe/", self.identifier));
        let description = self
            .describe_with_request(request, Some(version), None)
            .await
            .map_err(|e| match e {
                // try to map the error to a more user-friendly error telling them
                // specifically that the version does not exist
                Error::TableNotFound { name, source } => Error::TableNotFound {
                    name: format!("{} (version: {})", name, version),
                    source,
                },
                e => e,
            })?;

        let schema = schema_from_description(description.schema).ok();
        if let Some(location) = description.location {
            self.location.write().await.get_or_insert(location);
        }

        let mut write_guard = self.version.write().await;
        // Commit the selector, freshness mode, and cache together, without
        // a cancellation point between the updates.
        self.reset_freshness(None, true);
        *write_guard = Some(version);
        match schema {
            Some(schema) => self.schema_cache.seed(schema),
            None => self.invalidate_schema_cache(),
        }
        drop(write_guard);

        Ok(())
    }
    async fn checkout_latest(&self) -> Result<()> {
        let mut write_guard = self.version.write().await;
        // Drop any per-handle read/write tracking; subsequent reads use the
        // baseline timestamp captured now to guarantee freshness.
        self.reset_freshness(Some(SystemTime::now()), false);
        *write_guard = None;
        self.invalidate_schema_cache();
        drop(write_guard);

        Ok(())
    }
    async fn checkout_latest_if_latest(&self) -> Result<()> {
        let write_guard = self.version.write().await;
        if write_guard.is_some() || self.expected_query_snapshot.is_some() {
            return Ok(());
        }
        // Poll within the same timeline: in-flight writes must still advance
        // its watermarks. Only an explicit checkout changes the generation.
        let mut state = self.freshness.lock().unwrap();
        let now = SystemTime::now();
        state.checkout_baseline = Some(state.checkout_baseline.map_or(now, |t| t.max(now)));
        drop(state);
        self.invalidate_schema_cache();
        Ok(())
    }
    async fn snapshot_at_current_version(&self) -> Result<Option<Arc<dyn BaseTable>>> {
        // A checked-out handle already names its snapshot. Otherwise resolve
        // latest exactly once before creating the independent pinned handle.
        let read_snapshot = self.snapshot_read_state().await;
        let (version, schema, location) = match read_snapshot.version {
            Some(version) => (
                version,
                self.cached_schema_read_snapshot(read_snapshot),
                self.location.read().await.clone(),
            ),
            None => {
                let description = self.describe_read_snapshot(read_snapshot).await?;
                let schema = schema_from_description(description.schema).ok();
                (description.version, schema, description.location)
            }
        };

        let snapshot = self.with_branch(self.branch.clone());
        *snapshot.version.write().await = Some(version);
        *snapshot.location.write().await = location;
        snapshot.reset_freshness(None, true);
        if let Some(schema) = schema {
            snapshot.schema_cache.seed(schema);
        }
        Ok(Some(Arc::new(snapshot)))
    }
    async fn restore(&self) -> Result<()> {
        let read_snapshot = self.snapshot_read_state().await;
        let version = read_snapshot.version.ok_or_else(|| Error::InvalidInput {
            message: "you must run checkout before running restore".to_string(),
        })?;
        let mut request = self
            .client
            .post(&format!("/v1/table/{}/restore/", self.identifier));
        let mut body = serde_json::json!({ "version": version });
        self.apply_branch_body(&mut body);
        request = request.json(&body);

        let (request_id, response) = self
            .send_with_freshness(request, true, read_snapshot.freshness)
            .await?;
        self.check_table_response(&request_id, response).await?;
        self.checkout_latest().await?;
        Ok(())
    }

    async fn list_versions(&self) -> Result<Vec<Version>> {
        // Servers report the creation time either as an RFC 3339 `timestamp`
        // (direct-table path) or as `timestamp_millis` in milliseconds since
        // epoch (namespace-backed path), and may omit `metadata`.
        #[derive(Deserialize)]
        struct VersionEntry {
            version: u64,
            timestamp: Option<DateTime<Utc>>,
            timestamp_millis: Option<i64>,
            manifest_size: Option<u64>,
            #[serde(default)]
            metadata: std::collections::BTreeMap<String, String>,
        }

        #[derive(Deserialize)]
        struct ListVersionsResponse {
            versions: Vec<VersionEntry>,
            page_token: Option<String>,
        }

        let path = format!("/v1/table/{}/version/list/", self.identifier);
        let mut versions = Vec::new();
        let mut page_token: Option<String> = None;
        let mut seen_tokens = HashSet::new();
        loop {
            let mut request = self.apply_branch_query(self.client.post(&path));
            if let Some(token) = &page_token {
                request = request.query(&[("page_token", token)]);
            }
            let (request_id, response) = self.send(request, true).await?;
            let response = self.check_table_response(&request_id, response).await?;
            let body = response.text().await.err_to_http(request_id.clone())?;
            let page: ListVersionsResponse =
                serde_json::from_str(&body).map_err(|err| Error::Http {
                    source: format!("Failed to parse list_versions response: {err}, body: {body}")
                        .into(),
                    request_id: request_id.clone(),
                    status_code: None,
                })?;

            for entry in page.versions {
                let timestamp = entry
                    .timestamp
                    .or_else(|| {
                        entry
                            .timestamp_millis
                            .and_then(DateTime::<Utc>::from_timestamp_millis)
                    })
                    .ok_or_else(|| Error::Http {
                        source: format!(
                            "list_versions response for version {} has neither a valid \
                             `timestamp` nor `timestamp_millis` field",
                            entry.version
                        )
                        .into(),
                        request_id: request_id.clone(),
                        status_code: None,
                    })?;
                versions.push(Version {
                    version: entry.version,
                    timestamp,
                    metadata: entry.metadata,
                    manifest_size: entry.manifest_size,
                });
            }

            let Some(next) = page.page_token.filter(|token| !token.is_empty()) else {
                return Ok(versions);
            };
            if !seen_tokens.insert(next.clone()) {
                return Err(Error::Http {
                    source: "list_versions response repeated a page_token".into(),
                    request_id,
                    status_code: None,
                });
            }
            page_token = Some(next);
        }
    }

    async fn schema(&self) -> Result<SchemaRef> {
        loop {
            let read_snapshot = self.snapshot_read_state().await;
            if let Some(schema) = self.schema_cache.try_get() {
                return Ok(schema);
            }

            let client = self.client.clone();
            let identifier = self.identifier.clone();
            let table_name = self.name.clone();
            let branch = self.branch.clone();
            let freshness = self.freshness.clone();
            let blob_ranges_supported = self.blob_ranges_supported.clone();
            let blob_locations_supported = self.blob_locations_supported.clone();

            match self
                .schema_cache
                .get(move || async move {
                    fetch_schema(
                        &client,
                        &identifier,
                        &table_name,
                        read_snapshot,
                        branch,
                        freshness,
                        blob_ranges_supported,
                        blob_locations_supported,
                    )
                    .await
                })
                .await
            {
                Ok(schema) => return Ok(schema),
                Err(error)
                    if matches!(
                        &*error,
                        Error::Runtime { message } if message == SCHEMA_SELECTOR_CHANGED
                    ) => {}
                Err(error) => return Err(unwrap_shared_error(error)),
            }
        }
    }

    async fn create_branch(
        &self,
        name: &str,
        from: lance::dataset::refs::Ref,
    ) -> Result<Arc<dyn BaseTable>> {
        use lance::dataset::refs::Ref;

        if name.trim().is_empty() {
            return Err(Error::InvalidInput {
                message: "branch name must be a non-empty string".into(),
            });
        }

        // Translate the source ref into the `from_branch` / `from_version` the
        // `/branches/create` contract accepts (it has no `from_tag`).
        let (from_branch, from_version) = match from {
            Ref::Version(branch, version) => (normalize_branch(branch), version),
            Ref::VersionNumber(version) => (normalize_branch(self.branch.clone()), Some(version)),
            Ref::Tag(tag) => {
                let (branch, version) = self.resolve_tag_ref(&tag).await?;
                (branch, Some(version))
            }
        };

        let mut body = serde_json::json!({ "name": name });
        if let Some(from_branch) = &from_branch {
            body["from_branch"] = serde_json::Value::String(from_branch.clone());
        }
        if let Some(from_version) = from_version {
            body["from_version"] = serde_json::json!(from_version);
        }

        let request = self
            .client
            .post(&format!("/v1/table/{}/branches/create/", self.identifier))
            .json(&body);

        // Send without retry so the expected 409 (branch already exists) is
        // surfaced as a response we can map, rather than being retried.
        let (request_id, response) = self.send_unfenced(request, false).await?;
        match response.status() {
            StatusCode::CONFLICT => {
                return Err(Error::TableAlreadyExists {
                    name: format!("{} (branch: {})", self.name, name),
                });
            }
            StatusCode::BAD_REQUEST => {
                let body = response.text().await.unwrap_or_default();
                return Err(Error::InvalidInput {
                    message: format!("invalid create_branch request: {}", body),
                });
            }
            StatusCode::NOT_FOUND => {
                // 404 covers both a missing table and a missing source ref; name
                // the source coordinate so the error isn't misattributed to the table.
                let body = response.text().await.unwrap_or_default();
                let source_desc = match (&from_branch, from_version) {
                    (Some(b), Some(v)) => format!(" (source: branch '{b}' version {v})"),
                    (Some(b), None) => format!(" (source: branch '{b}')"),
                    (None, Some(v)) => format!(" (source: version {v})"),
                    (None, None) => String::new(),
                };
                return Err(Error::TableNotFound {
                    name: format!("{}{}", self.name, source_desc),
                    source: Box::new(Error::Http {
                        source: body.into(),
                        request_id,
                        status_code: Some(StatusCode::NOT_FOUND),
                    }),
                });
            }
            _ => {}
        }
        self.check_table_response(&request_id, response).await?;

        Ok(Arc::new(self.with_branch(Some(name.to_string()))))
    }

    async fn checkout_branch(&self, name: &str) -> Result<Arc<dyn BaseTable>> {
        // `main` / empty normalizes to the main-branch handle.
        let Some(branch) = normalize_branch(Some(name.to_string())) else {
            return Ok(Arc::new(self.with_branch(None)));
        };

        // Validate via listing -- the cheapest check that distinguishes a missing
        // branch from a missing table.
        let branches = self.list_branches().await?;
        if !branches.contains_key(&branch) {
            return Err(Error::TableNotFound {
                name: format!("{} (branch: {})", self.name, branch),
                source: format!("branch '{}' does not exist", branch).into(),
            });
        }

        Ok(Arc::new(self.with_branch(Some(branch))))
    }

    async fn list_branches(&self) -> Result<HashMap<String, lance::dataset::refs::BranchContents>> {
        use lance::dataset::refs::BranchContents;

        let request = self
            .client
            .post(&format!("/v1/table/{}/branches/list/", self.identifier));
        let (request_id, response) = self.send_unfenced(request, true).await?;
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;

        #[derive(Deserialize)]
        struct ListBranchesResponse {
            branches: HashMap<String, BranchContents>,
        }

        let parsed: ListBranchesResponse =
            serde_json::from_str(&body).map_err(|err| Error::Http {
                source: format!(
                    "Failed to parse list_branches response: {}, body: {}",
                    err, body
                )
                .into(),
                request_id,
                status_code: None,
            })?;

        Ok(parsed.branches)
    }

    async fn delete_branch(&self, name: &str) -> Result<()> {
        if name.trim().is_empty() {
            return Err(Error::InvalidInput {
                message: "branch name must be a non-empty string".into(),
            });
        }
        let request = self
            .client
            .post(&format!("/v1/table/{}/branches/delete/", self.identifier))
            .json(&serde_json::json!({ "name": name }));
        // Deletion is not idempotent: preserve conflicts and partial failures
        // instead of replaying a request that may already have removed the ref.
        let (request_id, response) = self.send(request, false).await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Err(Error::TableNotFound {
                name: format!("{} (branch: {})", self.name, name),
                source: format!("branch '{}' does not exist", name).into(),
            });
        }
        self.check_table_response(&request_id, response).await?;
        Ok(())
    }

    async fn diff_branch(&self, from_branch: &str) -> Result<BranchDiff> {
        if from_branch.trim().is_empty() {
            return Err(Error::InvalidInput {
                message: "Branch name cannot be empty.".into(),
            });
        }
        let request = self
            .client
            .post(&format!("/v1/table/{}/branches/diff/", self.identifier))
            .json(&serde_json::json!({ "from_branch": from_branch }));
        let (request_id, response) = self.send_unfenced(request, true).await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Err(Error::TableNotFound {
                name: format!("{} (branch: {})", self.name, from_branch),
                source: format!("branch '{}' does not exist", from_branch).into(),
            });
        }
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;
        serde_json::from_str(&body).map_err(|err| Error::Http {
            source: format!(
                "Failed to parse diff_branch response: {}, body: {}",
                err, body
            )
            .into(),
            request_id,
            status_code: None,
        })
    }

    async fn cherry_pick(&self, from_branch: &str, dry_run: bool) -> Result<CherryPickResult> {
        if from_branch.trim().is_empty() {
            return Err(Error::InvalidInput {
                message: "Branch name cannot be empty.".into(),
            });
        }
        let read_snapshot = self.snapshot_read_state().await;
        let target_freshness = if self.branch.is_none() && read_snapshot.version.is_none() {
            Some(read_snapshot.freshness)
        } else {
            None
        };
        let request = self
            .client
            .post(&format!(
                "/v1/table/{}/branches/cherry_pick/",
                self.identifier
            ))
            .json(&serde_json::json!({
                "from_branch": from_branch,
                "dry_run": dry_run,
            }));
        // No retry. HTTP 409 is CherryPickStatus::Failed with a body, not a transport error.
        let (request_id, response) = self.send_unfenced(request, false).await?;
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            return Err(Error::TableNotFound {
                name: format!("{} (branch: {})", self.name, from_branch),
                source: format!("branch '{}' does not exist", from_branch).into(),
            });
        }
        // 200 and 409 both carry CherryPickResult.
        if status != StatusCode::OK && status != StatusCode::CONFLICT {
            let body = response.text().await.unwrap_or_default();
            return Err(Error::Http {
                source: format!("unexpected status {status} from cherry_pick: {body}").into(),
                request_id,
                status_code: Some(status),
            });
        }
        let body = response.text().await.err_to_http(request_id.clone())?;
        let result: CherryPickResult = serde_json::from_str(&body).map_err(|err| Error::Http {
            source: format!(
                "Failed to parse cherry_pick response: {}, body: {}",
                err, body
            )
            .into(),
            request_id,
            status_code: Some(status),
        })?;
        if !dry_run
            && status == StatusCode::OK
            && result.status == crate::table::CherryPickStatus::CherryPicked
            && let Some(freshness) = target_freshness
        {
            if freshness.is_current(&self.freshness) {
                self.invalidate_schema_cache();
            }
            if let Some(version) = result.main_version_after {
                freshness.observe_version(&self.freshness, version);
            }
        }
        Ok(result)
    }

    fn current_branch(&self) -> Option<String> {
        self.branch.clone()
    }

    async fn count_rows(&self, filter: Option<Filter>) -> Result<usize> {
        self.count_rows_with_rte(filter, None).await
    }

    async fn begin_staged_write(&self, mode: AddDataMode) -> Result<StagedWriteId> {
        self.check_staged_write_available().await?;
        let upload = self.create_multipart_write(None).await?;
        let upload = uuid::Uuid::parse_str(&upload).map_err(|error| Error::Runtime {
            message: format!("invalid upload ID returned by LanceDB Enterprise: {error}"),
        })?;
        Ok(StagedWriteId {
            upload,
            mode,
            enterprise_scope: Some(self.staged_write_scope()),
        })
    }

    async fn open_staged_write(&self, id: &StagedWriteId) -> Result<()> {
        self.check_staged_write_available().await?;
        id.validate_scope(Some(self.staged_write_scope()))
    }

    async fn staged_write_schema(&self, id: &StagedWriteId) -> Result<SchemaRef> {
        self.open_staged_write(id).await?;
        self.schema().await
    }

    async fn stage_add(
        &self,
        id: &StagedWriteId,
        add: AddDataBuilder,
        key: uuid::Uuid,
    ) -> Result<()> {
        self.open_staged_write(id).await?;
        if add.data.num_rows() == Some(0) {
            return Ok(());
        }
        let table_schema = self.schema().await?;
        crate::table::computed_columns::ensure_supported_function_metadata(&table_schema)?;
        let table_def = TableDefinition::try_from_rich_schema(table_schema.clone())?;
        let output = add.into_plan(&table_schema, &table_def)?;
        let result = self.send_staged_parts(id.upload, output, key).await;
        if let Err(error) = &result {
            self.handle_error_invalidation(error);
        }
        result
    }

    async fn commit_staged_write(&self, id: &StagedWriteId) -> Result<AddResult> {
        self.open_staged_write(id).await?;
        let upload_id = id.upload.to_string();
        let freshness = self.snapshot_freshness_headers();
        // Completion is sent once. In particular, a timeout or 5xx can occur
        // after the manifest was published. Only the caller can reconcile it.
        let result = self
            .complete_multipart_write(&upload_id)
            .await
            .map_err(|error| multipart_outcome_error(&upload_id, error));
        if matches!(id.mode, AddDataMode::Overwrite)
            && (result.is_ok()
                || matches!(&result, Err(Error::Http { source, .. })
                    if source.downcast_ref::<UnknownWriteOutcome>().is_some()))
        {
            self.invalidate_schema_cache();
        }
        let result = result?;
        self.track_write_version(freshness, result.version);
        Ok(result)
    }

    async fn abort_staged_write(&self, id: &StagedWriteId) -> Result<()> {
        self.open_staged_write(id).await?;
        self.abort_multipart_write(&id.upload.to_string(), None)
            .await
    }

    async fn add(&self, mut add: AddDataBuilder) -> Result<AddResult> {
        self.check_mutable().await?;
        ensure_remote_add_supports_write_params(add.write_options.lance_write_params.as_ref())?;

        if add.allow_external_blob_outside_bases {
            return Err(Error::NotSupported {
                message: "allow_external_blob_outside_bases is only supported in LanceDB Embedded"
                    .to_string(),
            });
        }
        // String blob values still coerce to the uri child in into_plan.
        // Remote and local share that input shape.

        let table_schema = self.schema().await?;
        crate::table::computed_columns::ensure_supported_function_metadata(table_schema.as_ref())?;
        let table_def = TableDefinition::try_from_rich_schema(table_schema.clone())?;

        let mut use_multipart = false;
        let num_partitions = if self.server_version.support_multipart_write() {
            // Peek at the first batch to estimate write partitions (same as
            // NativeTable) and, regardless of `write_parallelism`, to detect a
            // fully empty input. A multipart write creates its upload session
            // before any partition executes; if the input turns out to have no
            // batches at all, no partition ever stages a part (see
            // `send_multipart_chunked`), so completing the write has nothing to
            // commit and e.g. `mode=overwrite` would be silently dropped. Route
            // empty input through the single-request path instead, which always
            // sends one schema-only request.
            let mut peeked = PeekedScannable::new(add.data);
            let n = match peeked.peek().await {
                Some(first_batch) => {
                    let estimated_bytes = peeked.num_rows().map(|rows| {
                        first_batch.get_array_memory_size().saturating_mul(rows)
                            / first_batch.num_rows().max(1)
                    });
                    // Unknown-length streams also need bounded requests, even
                    // when they cannot be rescanned or only use one writer.
                    use_multipart = estimated_bytes.is_none_or(|bytes| bytes > 64 * 1024 * 1024);
                    match add.write_parallelism {
                        Some(parallelism) if parallelism > 1 => parallelism,
                        Some(_) => 1,
                        None => {
                            let max_partitions =
                                lance_core::utils::tokio::get_num_compute_intensive_cpus();
                            estimate_write_partitions(
                                first_batch.get_array_memory_size(),
                                first_batch.num_rows(),
                                peeked.num_rows(),
                                max_partitions,
                            )
                        }
                    }
                }
                None => 1,
            };
            add.data = Box::new(peeked);
            n
        } else {
            1
        };

        let output = add.into_plan(&table_schema, &table_def)?;

        if let Some(ref t) = output.tracker {
            t.set_total_tasks(num_partitions);
        }
        let _finish = FinishOnDrop(output.tracker.clone());

        if use_multipart || num_partitions > 1 {
            self.add_multipart(output, num_partitions).await
        } else {
            self.add_single_partition(output).await
        }
    }

    async fn create_plan(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        options.reject_scan_memory_bounds_for(
            "LanceDB Enterprise (remote) tables; scan memory bounds apply only to local Embedded scans",
        )?;
        if query.base().pagination.is_some() {
            let _ = crate::query::validate_pagination_request(query)?;
            return Err(Error::pagination_unsupported(
                "create_plan(), explain_plan(), and analyze_plan() do not support cursor-paginated queries; use execute_page() or execute_with_metadata()",
            ));
        }
        if let AnyQuery::Query(request) = query
            && request.has_take()
        {
            return crate::query::create_take_plan(self, request, options, request.preserve_order)
                .await;
        }

        let (streams, _) = self.execute_query(query, &options).await?;
        if streams.len() == 1 {
            let stream = streams.into_iter().next().unwrap();
            Ok(Arc::new(OneShotExec::new(stream)))
        } else {
            let stream_execs = streams
                .into_iter()
                .map(|stream| Arc::new(OneShotExec::new(stream)) as Arc<dyn ExecutionPlan>)
                .collect();
            create_multi_vector_plan(stream_execs)
        }
    }

    async fn query(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
    ) -> Result<DatasetRecordBatchStream> {
        options.reject_scan_memory_bounds_for(
            "LanceDB Enterprise (remote) tables; scan memory bounds apply only to local Embedded scans",
        )?;
        if query.base().pagination.is_some() {
            return Err(Error::InvalidInput {
                message: "paginated queries require execute_page() or execute_with_metadata() to receive next_page_token".to_string(),
            });
        }
        if let AnyQuery::Query(request) = query
            && request.has_take()
        {
            let plan = crate::query::create_take_plan(
                self,
                request,
                options.clone(),
                request.preserve_order,
            )
            .await?;
            let inner = execute_plan(plan, Default::default())?;
            let inner = MaxBatchLengthStream::new_boxed(inner, options.max_batch_length as usize);
            let inner = if let Some(timeout) = options.timeout {
                TimeoutStream::new_boxed(inner, timeout)
            } else {
                inner
            };
            return Ok(DatasetRecordBatchStream::new(inner));
        }

        let (streams, deadline) = self.execute_query(query, &options).await?;
        let stream = if streams.len() == 1 {
            streams.into_iter().next().unwrap()
        } else {
            let stream_execs = streams
                .into_iter()
                .map(|stream| Arc::new(OneShotExec::new(stream)) as Arc<dyn ExecutionPlan>)
                .collect();
            let plan = create_multi_vector_plan(stream_execs)?;
            execute_plan(plan, Default::default())?
        };

        if options.use_server_batch_length || options.max_batch_length == 0 {
            return Ok(DatasetRecordBatchStream::new(stream));
        }

        // A multi-vector plan can coalesce batches, so cap the final output.
        let stream = MaxBatchLengthStream::new_boxed(stream, options.max_batch_length as usize);
        // Keep the original deadline when the consumer reads buffered slices.
        let stream: SendableRecordBatchStream = if let Some((deadline, timeout)) = deadline {
            Box::pin(TimeoutStream::with_deadline(stream, timeout, deadline))
        } else {
            stream
        };
        Ok(DatasetRecordBatchStream::new(stream))
    }

    async fn query_with_metadata(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
        fields: crate::query::MetadataRequest,
    ) -> Result<crate::query::QueryResult> {
        options.reject_scan_memory_bounds_for(
            "LanceDB Enterprise (remote) tables; scan memory bounds apply only to local Embedded scans",
        )?;
        if fields.total_hits != crate::query::TrackTotalHits::Off {
            return Err(Error::metadata_unsupported(
                "this table does not support total_hits",
            ));
        }
        if query.base().pagination.is_some() {
            return self.execute_paginated_query(query, &options).await;
        }
        Ok(crate::query::QueryResult::from_batches(
            self.query(query, options).await?.into(),
        ))
    }

    async fn blob_columns(&self) -> Result<Vec<String>> {
        self.blob_columns_impl().await
    }

    async fn add_bases(&self, bases: Vec<crate::BasePath>) -> Result<()> {
        self.check_mutable().await?;
        if bases.is_empty() {
            return Ok(());
        }
        for base in &bases {
            if base.path.is_empty() {
                return Err(Error::InvalidInput {
                    message: "Storage base path must not be empty".into(),
                });
            }
            if base.id != 0 {
                return Err(Error::InvalidInput {
                    message: "Registering table bases in LanceDB Enterprise does not accept explicit base IDs; set id to 0".into(),
                });
            }
            if base.is_dataset_root {
                return Err(Error::InvalidInput {
                    message: "Registering dataset root bases is not supported through add_bases in LanceDB Enterprise".into(),
                });
            }
        }

        #[derive(Serialize)]
        struct RemoteBasePathInput<'a> {
            path: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            name: Option<&'a str>,
            is_dataset_root: bool,
        }

        let mut body = serde_json::json!({
            "bases": bases
                .iter()
                .map(|base| RemoteBasePathInput {
                    path: &base.path,
                    name: base.name.as_deref(),
                    is_dataset_root: base.is_dataset_root,
                })
                .collect::<Vec<_>>(),
        });
        self.apply_branch_body(&mut body);

        let request = self
            .client
            .post(&format!("/v1/table/{}/bases/add/", self.identifier))
            .json(&body);
        let freshness_request = self.snapshot_freshness_headers();
        // Base registration mutates manifest metadata and is non-idempotent on
        // duplicate names/paths, so avoid blind replay on ambiguous responses.
        let (request_id, response) = self
            .send_with_freshness(request, false, freshness_request)
            .await?;
        let response = self
            .check_bases_response(&request_id, response, "Registering table bases")
            .await?;
        let text = response.text().await.err_to_http(request_id.clone())?;

        #[derive(Deserialize)]
        struct AddBasesResponse {
            #[serde(default)]
            version: Option<u64>,
        }

        if !text.trim().is_empty() {
            let parsed: AddBasesResponse =
                serde_json::from_str(&text).map_err(|err| Error::Http {
                    source: format!(
                        "Failed to parse add_bases response: {}, body: {}",
                        err, text
                    )
                    .into(),
                    request_id,
                    status_code: None,
                })?;
            if let Some(version) = parsed.version {
                self.track_write_version(freshness_request, version);
            }
        }
        Ok(())
    }

    async fn list_bases(&self) -> Result<Vec<crate::BasePath>> {
        let mut body = serde_json::json!({});
        if let Some(version) = *self.version.read().await {
            body["version"] = serde_json::Value::from(version);
        }
        self.apply_branch_body(&mut body);

        let request = self
            .client
            .post(&format!("/v1/table/{}/bases/list/", self.identifier))
            .json(&body);
        let (request_id, response) = self.send(request, true).await?;
        let response = self
            .check_bases_response(&request_id, response, "Listing table bases")
            .await?;
        let text = response.text().await.err_to_http(request_id.clone())?;

        #[derive(Deserialize)]
        struct RemoteBasePath {
            id: u32,
            path: String,
            #[serde(default)]
            name: Option<String>,
            #[serde(default)]
            is_dataset_root: bool,
        }

        #[derive(Deserialize)]
        struct ListBasesResponse {
            bases: Vec<RemoteBasePath>,
        }

        let parsed: ListBasesResponse = serde_json::from_str(&text).map_err(|err| Error::Http {
            source: format!(
                "Failed to parse list_bases response: {}, body: {}",
                err, text
            )
            .into(),
            request_id,
            status_code: None,
        })?;
        Ok(parsed
            .bases
            .into_iter()
            .map(|base| crate::BasePath::new(base.id, base.path, base.name, base.is_dataset_root))
            .collect())
    }

    async fn fetch_blobs(&self, column: &str, row_ids: &[u64]) -> Result<LargeBinaryArray> {
        self.fetch_blobs_impl(column, row_ids).await
    }

    async fn fetch_blob_ranges(
        &self,
        column: &str,
        requests: &[crate::blob::BlobRangeRequest],
    ) -> Result<LargeBinaryArray> {
        self.fetch_blob_ranges_impl(column, requests).await
    }

    async fn fetch_blob_files(
        &self,
        column: &str,
        row_ids: &[u64],
    ) -> Result<Vec<Option<BlobFile>>> {
        self.fetch_blob_files_impl(column, row_ids).await
    }

    async fn take_blob_files(
        &self,
        column: &str,
        offsets: &[u64],
    ) -> Result<Vec<Option<BlobFile>>> {
        self.take_blob_files_impl(column, offsets).await
    }

    async fn open_blob_file(&self, descriptor: &crate::blob::BlobDescriptor) -> Result<BlobFile> {
        self.open_blob_file_impl(descriptor).await
    }

    async fn explain_plan(&self, query: &AnyQuery, verbose: bool) -> Result<String> {
        self.explain_plan_with_options(query, verbose, QueryExecutionOptions::default())
            .await
    }

    async fn explain_plan_with_options(
        &self,
        query: &AnyQuery,
        verbose: bool,
        options: QueryExecutionOptions,
    ) -> Result<String> {
        options.reject_scan_memory_bounds_for(
            "LanceDB Enterprise (remote) tables; scan memory bounds apply only to local Embedded scans",
        )?;
        if query.base().pagination.is_some() {
            let _ = crate::query::validate_pagination_request(query)?;
            return Err(Error::pagination_unsupported(
                "create_plan(), explain_plan(), and analyze_plan() do not support cursor-paginated queries; use execute_page() or execute_with_metadata()",
            ));
        }
        if let AnyQuery::Query(request) = query
            && request.has_take()
        {
            return crate::query::explain_take_plan(self, request, verbose, request.preserve_order)
                .await;
        }

        let base_request = self
            .client
            .post(&format!("/v1/table/{}/explain_plan/", self.identifier));

        let read_snapshot = self.snapshot_read_state().await;
        let query_bodies = self.prepare_query_bodies(query, read_snapshot.version)?;
        let requests: Vec<reqwest::RequestBuilder> = query_bodies
            .into_iter()
            .map(|query_body| {
                let explain_request = serde_json::json!({
                    "verbose": verbose,
                    "query": query_body
                });

                base_request.try_clone().unwrap().json(&explain_request)
            })
            .collect::<Vec<_>>();

        let futures = requests.into_iter().map(|req| async move {
            let (request_id, response) = self
                .send_with_freshness(req, true, read_snapshot.freshness)
                .await?;
            let response = self.check_table_response(&request_id, response).await?;
            let body = response.text().await.err_to_http(request_id.clone())?;

            serde_json::from_str(&body).map_err(|e| Error::Http {
                source: format!("Failed to parse explain plan: {}", e).into(),
                request_id,
                status_code: None,
            })
        });

        let plan_texts = futures::future::try_join_all(futures).await?;
        let final_plan = if plan_texts.len() > 1 {
            plan_texts
                .into_iter()
                .enumerate()
                .map(|(i, plan)| format!("--- Plan #{} ---\n{}", i + 1, plan))
                .collect::<Vec<_>>()
                .join("\n\n")
        } else {
            plan_texts.into_iter().next().unwrap_or_default()
        };

        Ok(final_plan)
    }

    async fn analyze_plan(
        &self,
        query: &AnyQuery,
        options: QueryExecutionOptions,
    ) -> Result<String> {
        options.reject_scan_memory_bounds_for(
            "LanceDB Enterprise (remote) tables; scan memory bounds apply only to local Embedded scans",
        )?;
        if query.base().pagination.is_some() {
            let _ = crate::query::validate_pagination_request(query)?;
            return Err(Error::pagination_unsupported(
                "create_plan(), explain_plan(), and analyze_plan() do not support cursor-paginated queries; use execute_page() or execute_with_metadata()",
            ));
        }
        let prepared_query = if let AnyQuery::Query(request) = query
            && request.has_take()
        {
            Some(AnyQuery::Query(
                crate::query::prepare_take_request(self, request).await?,
            ))
        } else {
            None
        };
        let query = prepared_query.as_ref().unwrap_or(query);

        let mut request = self
            .client
            .post(&format!("/v1/table/{}/analyze_plan/", self.identifier));

        if options.analyze_plan_distributed_metrics != AnalyzePlanDistributedMetrics::Aggregate {
            request = request.query(&[(
                "distributed_metrics",
                options.analyze_plan_distributed_metrics.as_query_param(),
            )]);
        }

        let read_snapshot = self.snapshot_read_state().await;
        let query_bodies = self.prepare_query_bodies(query, read_snapshot.version)?;
        let requests: Vec<reqwest::RequestBuilder> = query_bodies
            .into_iter()
            .map(|body| request.try_clone().unwrap().json(&body))
            .collect();

        let futures = requests.into_iter().map(|req| async move {
            let (request_id, response) = self
                .send_with_freshness(req, true, read_snapshot.freshness)
                .await?;
            let response = self.check_table_response(&request_id, response).await?;
            let body = response.text().await.err_to_http(request_id.clone())?;

            serde_json::from_str(&body).map_err(|e| Error::Http {
                source: format!("Failed to execute analyze plan: {}", e).into(),
                request_id,
                status_code: None,
            })
        });

        let analyze_result_texts = futures::future::try_join_all(futures).await?;
        let final_analyze = if analyze_result_texts.len() > 1 {
            analyze_result_texts
                .into_iter()
                .enumerate()
                .map(|(i, plan)| format!("--- Query #{} ---\n{}", i + 1, plan))
                .collect::<Vec<_>>()
                .join("\n\n")
        } else {
            analyze_result_texts.into_iter().next().unwrap_or_default()
        };

        Ok(final_analyze)
    }

    async fn update(&self, mut update: UpdateBuilder) -> Result<UpdateResult> {
        update.canonicalize_filter()?;
        self.check_mutable().await?;
        let request = self
            .client
            .post(&format!("/v1/table/{}/update/", self.identifier));

        let mut updates = Vec::new();
        for (column, expression) in update.columns {
            updates.push(vec![column, expression]);
        }

        let mut body = serde_json::json!({
            "updates": updates,
            "predicate": update.filter,
        });
        self.apply_branch_body(&mut body);
        let request = request.json(&body);

        let freshness_request = self.snapshot_freshness_headers();
        let (request_id, response) = self
            .send_write_request(request, freshness_request, update.retries)
            .await?;
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;

        if body.trim().is_empty() {
            // Backward compatible with old servers
            return Ok(UpdateResult {
                rows_updated: 0,
                version: 0,
            });
        }

        let update_response: UpdateResult =
            serde_json::from_str(&body).map_err(|e| Error::Http {
                source: format!("Failed to parse update response: {}", e).into(),
                request_id,
                status_code: None,
            })?;

        self.track_write_version(freshness_request, update_response.version);
        Ok(update_response)
    }

    async fn delete(&self, predicate: Predicate<'_>) -> Result<DeleteResult> {
        self.check_mutable().await?;
        let predicate_sql = match predicate {
            Predicate::String(s) => crate::expr::canonicalize_sql_predicate(s)?,
            Predicate::Expr(expr) => expr_to_sql_string(expr)?,
        };
        let mut body = serde_json::json!({ "predicate": predicate_sql });
        self.apply_branch_body(&mut body);
        let request = self
            .client
            .post(&format!("/v1/table/{}/delete/", self.identifier))
            .json(&body);
        let freshness_request = self.snapshot_freshness_headers();
        let (request_id, response) = self
            .send_write_request(request, freshness_request, None)
            .await?;
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;
        if body.trim().is_empty() {
            // Backward compatible with old servers
            return Ok(DeleteResult {
                num_deleted_rows: 0,
                version: 0,
            });
        }
        let delete_response: DeleteResult =
            serde_json::from_str(&body).map_err(|e| Error::Http {
                source: format!("Failed to parse delete response: {}", e).into(),
                request_id,
                status_code: None,
            })?;
        self.track_write_version(freshness_request, delete_response.version);
        Ok(delete_response)
    }

    async fn create_index(&self, index: IndexBuilder) -> Result<()> {
        self.submit_create_index(index).await.map(|_| ())
    }

    async fn create_index_async(&self, index: IndexBuilder) -> Result<Job> {
        Ok(match self.submit_create_index(index).await? {
            Some(job_id) => self.index_job(job_id),
            None => Job::new_done(),
        })
    }

    /// Poll until the columns are fully indexed. Will return Error::Timeout if the columns
    /// are not fully indexed within the timeout.
    async fn wait_for_index(&self, index_names: &[&str], timeout: Duration) -> Result<()> {
        wait_for_index(self, index_names, timeout).await
    }

    async fn merge_insert(
        &self,
        mut params: MergeInsertBuilder,
        mut new_data: Box<dyn Scannable>,
    ) -> Result<MergeResult> {
        params.canonicalize_filters()?;
        self.check_mutable().await?;

        if params.allow_external_blob_outside_bases {
            return Err(Error::NotSupported {
                message: "allow_external_blob_outside_bases is only supported in LanceDB Embedded"
                    .to_string(),
            });
        }

        let timeout = params.timeout;
        let client = self.client.with_retries(params.retries);
        let query = MergeInsertRequest::try_from(params)?;

        // Drive merge_insert through the same RemoteWriteExec streaming path as
        // add(). This routes the request body through the error side-channel so
        // an input stream error (e.g. NaN rejection) surfaces with its original
        // message instead of the masked HTTP error Hyper produces when a request
        // body stream fails under HTTP2 (issue #2339). The branch, request
        // timeout header, and merge query params are all applied inside the exec.
        //
        // The public merge_insert API only accepts a `RecordBatchReader`, which
        // is not rescannable and so could not be retried directly. To preserve
        // the previous retry-on-retryable-status behaviour, buffer the reader
        // into memory first: a `Vec<RecordBatch>` is rescannable, so the outer
        // loop can re-execute the plan (and re-stream the body) on each retry.
        // This mirrors the old `send_streaming(with_retry=true)` path, which
        // likewise buffered the reader to support retries.
        let schema = new_data.schema();
        let mut batches = new_data.scan_as_stream().try_collect::<Vec<_>>().await?;
        // An empty reader still carries a schema. Keep it in an empty batch so
        // the buffered source remains scannable and can be replayed on retries.
        if batches.is_empty() {
            batches.push(RecordBatch::new_empty(schema));
        }
        let source: Box<dyn Scannable> = Box::new(batches);
        let rescannable = source.rescannable();
        let input: Arc<dyn ExecutionPlan> =
            Arc::new(crate::table::datafusion::scannable_exec::ScannableExec::new(source, None));
        let table_schema = self.schema().await?;
        let needs_cast = crate::blob::has_blob_columns(&table_schema)
            || table_schema
                .fields()
                .iter()
                .any(|field| lance_arrow::json::has_json_fields(field));
        let input = if needs_cast {
            crate::table::merge::validate_merge_source_fields(
                input.schema().fields(),
                table_schema.fields(),
                "",
            )?;
            crate::table::datafusion::cast::cast_to_table_schema(input, &table_schema)?
        } else {
            input
        };
        let freshness_request = self.snapshot_freshness_headers();

        let mut merge: Arc<dyn ExecutionPlan> = Arc::new(
            RemoteWriteExec::new(
                self.name.clone(),
                self.identifier.clone(),
                client.clone(),
                input,
                WriteOp::MergeInsert { query, timeout },
                None,
                self.branch.clone(),
            )
            .with_freshness(
                self.freshness.clone(),
                self.client.read_consistency_interval,
            ),
        );

        let mut retry_counter = crate::remote::retry::RetryCounter::new(
            &client.retry_config,
            uuid::Uuid::new_v4().to_string(),
        );

        loop {
            let stream = execute_plan(merge.clone(), Default::default())?;
            let result: Result<Vec<_>> = stream.try_collect().await.map_err(Error::from);

            match result {
                Ok(_) => {
                    let merge_result = (merge.as_ref() as &dyn std::any::Any)
                        .downcast_ref::<RemoteWriteExec<S>>()
                        .and_then(|m| m.merge_result())
                        .unwrap_or_default();

                    self.track_write_version(freshness_request, merge_result.version);
                    return Ok(merge_result);
                }
                Err(err) if rescannable && self.is_retryable_write_error(&err) => {
                    let status = err.status_code();
                    retry_counter.increment_from_error(err)?;
                    log::warn!(
                        "Retrying merge insert {} after status {:?}; attempt {}",
                        retry_counter.request_id,
                        status.map(|s| s.as_u16()),
                        u16::from(retry_counter.request_failures)
                            + u16::from(retry_counter.connect_failures)
                            + u16::from(retry_counter.read_failures)
                            + 1,
                    );
                    tokio::time::sleep(retry_counter.next_sleep_time()).await;
                    merge = merge.reset_state()?;
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// The unenforced primary key is Lance schema field metadata, so this
    /// installs it through the `update_field_metadata` endpoint. The commit
    /// layer behind that endpoint is what actually installs and validates the
    /// key, exactly as on a native table; the checks here only fail fast with
    /// the same messages a native table gives.
    async fn set_unenforced_primary_key(&self, columns: &[&str]) -> Result<()> {
        self.check_mutable().await?;

        let arrow_schema = self.schema().await?;
        let schema = LanceSchema::try_from(arrow_schema.as_ref()).map_err(|e| Error::Schema {
            message: format!("Invalid schema: {}", e),
        })?;
        primary_key::validate(&schema, columns)?;

        self.update_field_metadata(&[FieldMetadataUpdate {
            path: columns[0].to_string(),
            metadata: primary_key::install_edit(),
            replace: false,
        }])
        .await?;
        Ok(())
    }

    async fn flush_rte(&self) -> Result<()> {
        self.check_mutable().await?;
        let request = self
            .client
            .post(&format!("/v1/table/{}/flush_rte/", self.identifier));
        self.send_lsm_route(request).await?;
        Ok(())
    }

    async fn compact_rte(&self) -> Result<()> {
        self.check_mutable().await?;
        let request = self
            .client
            .post(&format!("/v1/table/{}/compact_rte/", self.identifier));
        self.send_lsm_route(request).await?;
        Ok(())
    }

    async fn get_rte_stats(&self, include_sstable_rows: bool) -> Result<Option<RTEStats>> {
        Ok(self
            .fetch_rte_stats(include_sstable_rows, None)
            .await?
            .map(|response| response.stats))
    }

    async fn enable_rte(&self, spec: RTEWriteSpec) -> Result<()> {
        self.check_mutable().await?;

        // Map the spec onto the server's request DTO. `sharding` is internally
        // tagged on `mode` to mirror sophon's `Sharding` enum. A null
        // `maintained_indexes` asks the server to resolve every maintainable
        // index at HEAD; a list is verbatim, an empty one meaning none.
        let sharding = match &spec {
            RTEWriteSpec::Bucket {
                column,
                num_buckets,
                ..
            } => serde_json::json!({
                "mode": "bucket",
                "column": column,
                "num_buckets": num_buckets,
            }),
            RTEWriteSpec::Identity { column, .. } => serde_json::json!({
                "mode": "identity",
                "column": column,
            }),
            RTEWriteSpec::Unsharded { .. } => serde_json::json!({ "mode": "unsharded" }),
        };
        let body = serde_json::json!({
            "sharding": sharding,
            "maintained_indexes": spec.maintained_indexes(),
            "writer_config_defaults": spec.writer_config_defaults(),
        });

        let request = self
            .client
            .post(&format!("/v1/table/{}/enable_rte/", self.identifier))
            .json(&body);
        let (request_id, response) = self.send(request, true).await?;
        self.check_table_response(&request_id, response).await?;
        Ok(())
    }

    async fn disable_rte(&self) -> Result<()> {
        self.check_mutable().await?;
        let request = self
            .client
            .post(&format!("/v1/table/{}/disable_rte/", self.identifier));
        let (request_id, response) = self.send(request, true).await?;
        self.check_table_response(&request_id, response).await?;
        self.wal_pk_fusion.forget(); // WAL-PK-FUSION: delete.
        Ok(())
    }

    async fn get_rte_spec(&self) -> Result<Option<RTEWriteSpec>> {
        // Read counterpart to set/unset, resolved server-side against HEAD. The
        // server reads the spec from the `__lance_mem_wal` system index (shard
        // column mapped from its Lance field id against the current schema) and
        // re-encodes it into the same sophon-owned shape the set endpoint
        // accepts — no lance/lancedb types cross the wire. `rte_spec` is
        // null when the RTE write path is not enabled for the table.
        let request = self
            .client
            .post(&format!("/v1/table/{}/get_rte_spec/", self.identifier));
        let (request_id, response) = self.send(request, true).await?;
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;

        // Mirror of sophon's `Sharding` (internally tagged on `mode`) and
        // `RTEWriteSpecBody` / `GetRTESpecResponse`.
        #[derive(Deserialize)]
        #[serde(tag = "mode", rename_all = "snake_case")]
        enum Sharding {
            Unsharded,
            Bucket { column: String, num_buckets: u32 },
            Identity { column: String },
        }
        #[derive(Deserialize)]
        struct RTEWriteSpecBody {
            sharding: Sharding,
            /// `null` selects every index the table has; `[]` selects none.
            #[serde(default)]
            maintained_indexes: Option<Vec<String>>,
            #[serde(default)]
            writer_config_defaults: std::collections::HashMap<String, String>,
        }
        #[derive(Deserialize)]
        struct GetRTESpecResponse {
            rte_spec: Option<RTEWriteSpecBody>,
        }

        let parsed: GetRTESpecResponse = serde_json::from_str(&body).map_err(|e| Error::Http {
            source: format!("Failed to parse get_rte_spec response: {}", e).into(),
            request_id,
            status_code: None,
        })?;

        let Some(body) = parsed.rte_spec else {
            // The RTE write path is not enabled for this table.
            return Ok(None);
        };

        let spec = match body.sharding {
            Sharding::Bucket {
                column,
                num_buckets,
            } => RTEWriteSpec::bucket(column, num_buckets),
            Sharding::Identity { column } => RTEWriteSpec::identity(column),
            Sharding::Unsharded => RTEWriteSpec::unsharded(),
        }
        .with_maintained_indexes(body.maintained_indexes)
        .with_writer_config_defaults(body.writer_config_defaults);

        Ok(Some(spec))
    }

    async fn get_table_overrides(&self) -> Result<serde_json::Value> {
        let request = self
            .client
            .get("/admin/table/overrides")
            .query(&self.table_overrides_query());
        let (request_id, response) = self.send(request, true).await?;
        let response = self.client.check_response(&request_id, response).await?;
        response.json().await.err_to_http(request_id)
    }

    async fn update_table_overrides(
        &self,
        overrides: serde_json::Value,
    ) -> Result<serde_json::Value> {
        self.check_mutable().await?;
        let serde_json::Value::Object(patch) = overrides else {
            return Err(Error::InvalidInput {
                message: "table overrides update must be a JSON object".into(),
            });
        };

        let current = self.get_table_overrides().await?;
        let mut current = match current {
            serde_json::Value::Object(current) => current,
            other => {
                return Err(Error::InvalidInput {
                    message: format!("table overrides response must be an object, got {other}"),
                });
            }
        };
        if patch.is_empty() {
            return Ok(serde_json::Value::Object(current));
        }
        Self::merge_table_overrides(&mut current, patch);
        let merged = serde_json::Value::Object(current);
        let body = self.table_overrides_set_body(merged);
        let request = self.client.put("/admin/table/overrides").json(&body);
        let (request_id, response) = self.send(request, true).await?;
        let response = self.client.check_response(&request_id, response).await?;
        response.json().await.err_to_http(request_id)
    }

    async fn reset_table_overrides(&self) -> Result<serde_json::Value> {
        self.check_mutable().await?;
        let request = self
            .client
            .post("/admin/table/overrides/reset")
            .query(&self.table_overrides_query());
        let (request_id, response) = self.send(request, true).await?;
        let response = self.client.check_response(&request_id, response).await?;
        response.json().await.err_to_http(request_id)
    }

    // WAL-PK-FUSION: delete both.
    fn hybrid_pk_fusion_learned(&self) -> bool {
        self.wal_pk_fusion.learned()
    }

    fn note_hybrid_pk_fusion(&self) {
        self.wal_pk_fusion.note();
    }

    async fn tags(&self) -> Result<Box<dyn Tags + '_>> {
        Ok(Box::new(RemoteTags { inner: self }))
    }
    async fn checkout_tag(&self, tag: &str) -> Result<()> {
        // Resolve the tag without attaching freshness headers; a stale
        // `min_version` from a previous write should not ride along on an
        // explicit time-travel request.
        let (branch, version) = self.resolve_tag_ref(tag).await?;
        if branch != self.branch {
            return Err(Error::InvalidInput {
                message: format!(
                    "Tag '{tag}' belongs to branch '{}', but this table handle is scoped to branch '{}'. Check out the tag's branch first.",
                    branch.as_deref().unwrap_or("main"),
                    self.branch.as_deref().unwrap_or("main"),
                ),
            });
        }

        // Validate the version before pinning the handle.
        self.checkout(version).await
    }
    /// Only `OptimizeAction::Compact` with supported `options` and no custom
    /// `remap_options` is supported remotely: it submits a durable
    /// compaction job through the server's `OPTIMIZE ... REWRITE DATA`
    /// SQL statement, the same atomic, single-worker, index-safe path the
    /// server uses for its own automatic compaction. `.wait()` below waits
    /// for that SQL statement's own execution to finish, which only confirms
    /// the compaction job was accepted into the server's job registry; the
    /// compaction job itself then runs asynchronously on the server, so this
    /// call can return well before the table is actually compacted.
    /// `OptimizeStats::compaction` is `Some(CompactionMetrics::default())`,
    /// a placeholder rather than `None` -- callers (including the
    /// Python/Node bindings) unwrap it unconditionally on success -- because
    /// the SQL job adapter does not expose per-job compaction metrics.
    /// `OptimizeAction::All`, `::Prune`, and `::Index` remain unsupported
    /// remotely: there is no SQL statement yet for version pruning or index
    /// optimization. A branch-scoped table handle submits a
    /// `WITH (branch = '<branch>')` clause; the server resolves and validates
    /// the selected target. Per-job
    /// `target_rows_per_fragment`, `max_source_rows`, `io_buffer_size`, and
    /// `batch_size` are forwarded in the SQL `WITH` clause. Other non-default
    /// options are rejected before submission. Servers must support these
    /// SQL options. Parser errors and unknown optimize option errors become
    /// `NotSupported` with the server diagnostic after one SQL submission.
    /// No settings are removed and the operation is never resubmitted.
    async fn optimize(&self, action: OptimizeAction) -> Result<OptimizeStats> {
        self.check_mutable().await?;
        let OptimizeAction::Compact {
            options,
            remap_options,
        } = &action
        else {
            return Err(Error::NotSupported {
                message: "optimize is only supported in LanceDB Enterprise for \
                          OptimizeAction::Compact; version pruning and index \
                          optimization are not yet supported remotely."
                    .into(),
            });
        };
        if remap_options.is_some() {
            return Err(Error::NotSupported {
                message: "a custom index remap strategy is not supported in LanceDB \
                          Enterprise; omit remap_options to use the server's managed, \
                          index-safe compaction path."
                    .into(),
            });
        }
        let mut overrides = crate::table::optimize::CompactionOverrides::try_from(options.clone())?;
        // The legacy Lance options type has no presence bit for this field.
        // Use Table::compact to explicitly send a target equal to Lance's default.
        if options.target_rows_per_fragment
            == crate::table::CompactionOptions::default().target_rows_per_fragment
        {
            overrides.target_rows_per_fragment = None;
        }
        self.compact(overrides).await
    }

    async fn compact(
        &self,
        options: crate::table::optimize::CompactionOverrides,
    ) -> Result<OptimizeStats> {
        self.check_mutable().await?;
        let statement = optimize::statement(&self.name, self.branch.as_deref(), &options)?;
        let sql_client = self.sql_client.clone().ok_or_else(|| Error::NotSupported {
            message: "SQL is unavailable for this remote table client".to_string(),
        })?;
        // `OptimizeStats` carries `lance::dataset::optimize` metric types that
        // are not `Serialize`/`Deserialize`/`Clone`, which `Job<T>` requires,
        // so the job itself only signals completion; the real (placeholder)
        // value is built afterward.
        sql_client
            .submit_as_job(statement, self.namespace.clone(), || async { Ok(()) })
            .await
            .map_err(optimize::map_optimize_error)?
            .wait()
            .await
            .map_err(optimize::map_optimize_error)?;
        Ok(OptimizeStats {
            compaction: Some(lance::dataset::optimize::CompactionMetrics::default()),
            prune: None,
        })
    }
    async fn explain_cleanup(
        &self,
        options: crate::table::CleanupOptions,
    ) -> Result<crate::table::CleanupPlan> {
        self.check_mutable().await?;
        let statement = format!(
            "EXPLAIN (FORMAT JSON) {}",
            cleanup::statement(&self.name, self.branch.as_deref(), &options)?
        );
        let client = self.sql_client.as_ref().ok_or_else(|| Error::NotSupported {
            message: "cleanup previews require a Flight SQL endpoint with EXPLAIN (FORMAT JSON) VACUUM support".into(),
        })?;
        let query = client
            .execute(crate::database::ExecuteQueryRequest {
                query: statement,
                default_namespace_path: self.namespace.clone(),
                parameters: None,
                options: Default::default(),
            })
            .await
            .map_err(cleanup::map_error)?;
        let mut reader = query.reader().await.map_err(cleanup::map_error)?;
        let mut batches = Vec::new();
        while let Some(batch) = reader.try_next().await.map_err(cleanup::map_error)? {
            batches.push(batch);
        }
        cleanup::plan(&batches)
    }

    async fn cleanup_async(
        &self,
        options: crate::table::CleanupOptions,
    ) -> Result<Job<crate::table::CleanupResult>> {
        self.check_mutable().await?;
        let statement = cleanup::statement(&self.name, self.branch.as_deref(), &options)?;
        let client = self
            .sql_client
            .as_ref()
            .ok_or_else(|| Error::NotSupported {
                message: "manual cleanup requires a Flight SQL endpoint and SQL VACUUM support"
                    .into(),
            })?;
        let submission = client
            .execute(crate::database::ExecuteQueryRequest {
                query: statement,
                default_namespace_path: self.namespace.clone(),
                parameters: None,
                options: Default::default(),
            })
            .await;
        JobReceipt::Cleanup.accept(submission, &self.client).await
    }

    async fn compact_async(
        &self,
        options: crate::table::optimize::CompactionOverrides,
    ) -> Result<Job<crate::table::CompactionResult>> {
        self.check_mutable().await?;
        let statement = optimize::statement(&self.name, self.branch.as_deref(), &options)?;
        let client = self
            .sql_client
            .as_ref()
            .ok_or_else(|| Error::NotSupported {
                message: "compaction jobs require a Flight SQL endpoint".into(),
            })?;
        let submission = client
            .execute(crate::database::ExecuteQueryRequest {
                query: statement,
                default_namespace_path: self.namespace.clone(),
                parameters: None,
                options: Default::default(),
            })
            .await;
        JobReceipt::Compact.accept(submission, &self.client).await
    }

    async fn add_columns(
        &self,
        transforms: NewColumnTransform,
        _read_columns: Option<Vec<String>>,
    ) -> Result<AddColumnsResult> {
        self.check_mutable().await?;
        crate::table::computed_columns::ensure_not_function_bound(
            self.schema().await?.as_ref(),
            "schema evolution",
            crate::table::schema_evolution::new_column_names(&transforms),
        )?;
        let path = format!("/v1/table/{}/add_columns/", self.identifier);
        let request = match transforms {
            NewColumnTransform::SqlExpressions(expressions) => {
                let body = expressions
                    .into_iter()
                    .map(|(name, expression)| {
                        serde_json::json!({
                            "name": name,
                            "expression": expression,
                        })
                    })
                    .collect::<Vec<_>>();
                let mut body = serde_json::json!({ "new_columns": body });
                self.apply_branch_body(&mut body);
                self.client.post(&path).json(&body)
            }
            // Every field becomes a column that reads null for existing
            // rows. The schema goes over the wire as Arrow IPC rather than
            // a JSON description of the types: that is what the server
            // takes, and it is the only encoding that round-trips a field
            // whole, including decimal precision and a timestamp's unit and
            // timezone. With no JSON envelope the branch rides the query
            // string, as it does for the other binary-bodied endpoints.
            NewColumnTransform::AllNulls(schema) => {
                let body = write_ipc_schema(schema.as_ref())?;
                self.apply_branch_query(
                    self.client
                        .post(&path)
                        .header(CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE)
                        .body(body),
                )
            }
            _ => {
                return Err(Error::NotSupported {
                    message: "Only SQL expressions and all-null column schemas are supported \
                              for adding columns"
                        .into(),
                });
            }
        };

        let freshness_request = self.snapshot_freshness_headers();
        let (request_id, response) = self
            .send_with_freshness(request, true, freshness_request)
            .await?;
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;

        let result: AddColumnsResult = if body.trim().is_empty() {
            // Backward compatible with old servers
            AddColumnsResult { version: 0 }
        } else {
            serde_json::from_str(&body).map_err(|e| Error::Http {
                source: format!("Failed to parse add_columns response: {}", e).into(),
                request_id,
                status_code: None,
            })?
        };

        self.invalidate_schema_cache();
        self.track_write_version(freshness_request, result.version);

        Ok(result)
    }

    async fn add_computed_output_group(
        &self,
        _columns: &[(String, String)],
        _options: crate::table::computed_columns::ComputedColumnOptions,
    ) -> Result<AddColumnsResult> {
        // A server that does not know the group would declare the columns
        // without it, so refuse rather than drop it silently.
        Err(Error::NotSupported {
            message: "computed output groups are not yet supported by LanceDB Enterprise".into(),
        })
    }

    async fn add_computed_columns(
        &self,
        columns: &[(String, String)],
        options: crate::table::computed_columns::ComputedColumnOptions,
    ) -> Result<AddColumnsResult> {
        self.check_mutable().await?;
        crate::table::computed_columns::ensure_not_function_bound(
            self.schema().await?.as_ref(),
            "schema evolution",
            columns.iter().map(|(name, _)| name),
        )?;
        // The server plans the declaration against its table schema, including
        // Blob v2 semantics inherited by a direct field projection.
        let entries = columns
            .iter()
            .map(
                |(name, expression)| lance_namespace::models::AddColumnsEntry {
                    name: name.clone(),
                    computed: Some(Some(expression.clone())),
                    ..Default::default()
                },
            )
            .collect::<Vec<_>>();
        let mut body = serde_json::json!({ "new_columns": entries, "auto_refresh_enabled": options.auto_refresh_enabled });
        if let Some(interval) = options.auto_refresh_interval_seconds {
            body["auto_refresh_interval_seconds"] = serde_json::json!(interval);
        }
        self.apply_branch_body(&mut body);
        let request = self
            .client
            .post(&format!("/v1/table/{}/add_columns/", self.identifier))
            .json(&body);
        let freshness_request = self.snapshot_freshness_headers();
        let (request_id, response) = self
            .send_with_freshness(request, true, freshness_request)
            .await?;
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;

        let result: AddColumnsResult = if body.trim().is_empty() {
            // Backward compatible with old servers
            AddColumnsResult { version: 0 }
        } else {
            serde_json::from_str(&body).map_err(|e| Error::Http {
                source: format!("Failed to parse add_columns response: {}", e).into(),
                request_id,
                status_code: None,
            })?
        };

        self.invalidate_schema_cache();
        self.track_write_version(freshness_request, result.version);

        Ok(result)
    }

    async fn add_function_columns(
        &self,
        application: &crate::function::FunctionApplication,
        output_name: Option<&str>,
        options: crate::table::computed_columns::ComputedColumnOptions,
    ) -> Result<AddColumnsResult> {
        self.check_mutable().await?;
        let schema = self.schema().await?;
        let plan = crate::table::computed_columns::plan_function_application(
            schema.as_ref(),
            application,
            output_name,
        )?;
        self.submit_function_declarations(vec![plan], options).await
    }

    async fn add_function_bindings(
        &self,
        bindings: &[(crate::function::FunctionApplication, Option<String>)],
        options: crate::table::computed_columns::ComputedColumnOptions,
    ) -> Result<AddColumnsResult> {
        self.check_mutable().await?;
        let description = self.describe().await?;
        if !description.batch_function_declaration {
            return Err(Error::NotSupported {
                message: "This LanceDB Enterprise server does not support declaring multiple Function bindings in one call".into(),
            });
        }
        let schema = schema_from_description(description.schema)?;
        let plans = crate::table::computed_columns::plan_function_bindings(&schema, bindings)?;
        self.submit_function_declarations(plans, options).await
    }

    async fn refresh_column(&self, _column: &str) -> Result<RefreshColumnResult> {
        // The server runs a refresh as a job and does not report a fill
        // count, so the blocking form has no honest result to return.
        Err(Error::NotSupported {
            message: "a remote refresh runs as a server job; use refresh_column_async and \
                      wait on the returned handle"
                .into(),
        })
    }

    async fn refresh_column_async(
        &self,
        column: &str,
    ) -> Result<Job<crate::function::RefreshColumnResult>> {
        self.refresh_column_async_with_options(column, Default::default())
            .await
    }

    async fn refresh_column_async_with_options(
        &self,
        column: &str,
        options: crate::table::RefreshColumnOptions,
    ) -> Result<Job<crate::function::RefreshColumnResult>> {
        options.validate()?;
        self.check_mutable().await?;
        if options.retry_errors == Some(true) || options.function_version.is_some() {
            self.require_function_failure_workflow().await?;
        }
        let mut body = serde_json::to_value(&options).map_err(|e| Error::Runtime {
            message: format!("failed to serialize refresh options: {e}"),
        })?;
        body["column"] = serde_json::json!(column);
        self.submit_refresh("backfill_column", body).await
    }

    async fn refresh_columns(&self, columns: &[String]) -> Result<Job> {
        self.check_mutable().await?;
        if !self.describe().await?.batch_function_refresh {
            return Err(Error::NotSupported {
                message: crate::docs::DocLink::Functions
                    .append_to("Batch Function refresh requires a compatible Enterprise server"),
            });
        }
        let handle = self
            .submit_refresh_handle(
                "refresh_columns",
                serde_json::json!({ "columns": columns }),
                TrackedJobResult::RefreshColumns,
            )
            .await?;
        Ok(Job::new(Box::new(handle)))
    }

    async fn resume_refresh(
        &self,
        job_id: &str,
    ) -> Result<Job<crate::function::RefreshColumnResult>> {
        self.check_mutable().await?;
        self.submit_refresh("resume_refresh", serde_json::json!({ "job_id": job_id }))
            .await
    }

    async fn function_errors(
        &self,
        request: &crate::function::FunctionErrorsRequest,
    ) -> Result<crate::function::FunctionErrors> {
        if request.history {
            self.require_function_failure_workflow().await?;
        }
        let paged = request.page_token.is_some();
        let mut body = serde_json::json!({});
        if request.history || paged {
            body["history"] = serde_json::json!(true);
        }
        if let Some(job_id) = &request.job_id {
            body["job_id"] = serde_json::json!(job_id);
        }
        if let Some(column) = &request.column {
            body["column"] = serde_json::json!(column);
        }
        if let Some(limit) = request.limit {
            body["limit"] = serde_json::json!(limit);
        }
        if let Some(token) = &request.page_token {
            body["page_token"] = serde_json::json!(token);
        }
        self.apply_branch_body(&mut body);
        let request = self
            .client
            .post(&format!("/v1/table/{}/errors", self.identifier))
            .json(&body);
        let (request_id, response) = self.send(request, true).await?;
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;
        let errors: crate::function::FunctionErrors =
            serde_json::from_str(&body).map_err(|e| Error::Http {
                source: format!("Failed to parse errors response: {}", e).into(),
                request_id,
                status_code: None,
            })?;
        if paged && errors.truncated && errors.page_token.is_none() {
            return Err(Error::NotSupported {message: "server truncated Function errors without a page token; paged errors require server support".to_string()});
        }
        Ok(errors)
    }

    async fn quarantine_function_errors(
        &self,
        column: &str,
        options: &crate::function::FunctionQuarantineOptions,
    ) -> Result<u64> {
        self.require_function_failure_workflow().await?;
        self.check_mutable().await?;
        if options.after_attempts == Some(0) {
            return Err(Error::InvalidInput {
                message: "after_attempts must be at least 1".into(),
            });
        }
        let mut body = serde_json::json!({"column": column, "quarantined": options.quarantined,
            "job_id": options.job_id, "error_type": options.error_type, "after_attempts": options.after_attempts});
        self.apply_branch_body(&mut body);
        let request = self
            .client
            .post(&format!("/v1/table/{}/errors/quarantine", self.identifier))
            .json(&body);
        let (request_id, response) = self.send(request, false).await?;
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;
        let value: serde_json::Value =
            serde_json::from_str(&body).map_err(|error| Error::Http {
                source: error.into(),
                request_id: request_id.clone(),
                status_code: None,
            })?;
        value
            .get("rows_affected")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| Error::Http {
                source: "Function quarantine response has no rows_affected".into(),
                request_id,
                status_code: None,
            })
    }

    async fn function_provenance(
        &self,
        column: &str,
        options: &crate::function::FunctionProvenanceOptions,
    ) -> Result<crate::function::FunctionProvenance> {
        self.require_function_failure_workflow().await?;
        let mut body = serde_json::json!(options);
        body["column"] = column.into();
        if options.version.is_none() {
            body["version"] = self.version().await?.into();
        }
        self.apply_branch_body(&mut body);
        let request = self
            .client
            .post(&format!(
                "/v1/table/{}/function_provenance",
                self.identifier
            ))
            .json(&body);
        let (request_id, response) = self.send(request, true).await?;
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;
        let result: crate::function::FunctionProvenance =
            serde_json::from_str(&body).map_err(|error| Error::Http {
                source: error.into(),
                request_id,
                status_code: None,
            })?;
        if let Some(ids) = &options.row_ids
            && !result
                .records
                .iter()
                .map(|record| record.row_id)
                .eq(ids.iter().copied())
        {
            return Err(Error::Runtime {
                message: "Function provenance response does not match the requested row IDs".into(),
            });
        }
        Ok(result)
    }

    async fn function_column_statuses(
        &self,
        column: Option<&str>,
    ) -> Result<Vec<FunctionColumnStatus>> {
        let mut request = self.apply_branch_query(self.client.get(&format!(
            "/v1/table/{}/function_columns/status",
            self.identifier
        )));
        if let Some(column) = column {
            request = request.query(&[("column", column)]);
        }
        let read_snapshot = self.snapshot_read_state().await;
        if let Some(version) = read_snapshot.version {
            request = request.query(&[("version", version)]);
        }
        let request = read_snapshot.freshness.apply(request);
        // A typed finalization-pending 503 is a domain result. Let the caller's
        // bounded wait policy handle it instead of a generic 5xx retry loop.
        let (request_id, response) = self.client.send_with_retry(request, None, false).await?;
        if response.status().is_success() {
            read_snapshot
                .freshness
                .observe_headers(&self.freshness, response.headers());
        }
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;
        let statuses: Vec<FunctionColumnStatus> =
            serde_json::from_str(&body).map_err(|error| Error::Http {
                source: format!("failed to parse Function column status response: {error}").into(),
                request_id,
                status_code: None,
            })?;
        crate::table::function_column_status::validate_statuses(&statuses)?;
        if let Some(requested_version) = read_snapshot.version
            && let Some(returned_version) = statuses
                .iter()
                .map(|status| status.table_version)
                .find(|version| *version != requested_version)
        {
            return Err(Error::Runtime {
                message: format!(
                    "Function column status response returned table version {returned_version}, but the table handle is pinned to version {requested_version}"
                ),
            });
        }
        Ok(statuses)
    }

    async fn alter_columns(&self, alterations: &[ColumnAlteration]) -> Result<AlterColumnsResult> {
        self.check_mutable().await?;
        let body = alterations
            .iter()
            .map(|alteration| {
                let mut value = serde_json::json!({
                    "path": alteration.path,
                });
                if let Some(rename) = &alteration.rename {
                    value["rename"] = serde_json::Value::String(rename.clone());
                }
                if let Some(data_type) = &alteration.data_type {
                    let json_data_type =
                        JsonDataType::try_from(data_type).map_err(|err| Error::InvalidInput {
                            message: format!(
                                "Cannot serialize data type for column '{}': {err}",
                                alteration.path
                            ),
                        })?;
                    value["data_type"] = serde_json::to_value(&json_data_type).map_err(|err| {
                        Error::InvalidInput {
                            message: format!("Cannot serialize column alteration: {err}"),
                        }
                    })?;
                }
                if let Some(nullable) = &alteration.nullable {
                    value["nullable"] = serde_json::Value::Bool(*nullable);
                }
                Ok(value)
            })
            .collect::<Result<Vec<_>>>()?;
        let mut body = serde_json::json!({ "alterations": body });
        self.apply_branch_body(&mut body);
        let request = self
            .client
            .post(&format!("/v1/table/{}/alter_columns/", self.identifier))
            .json(&body);
        let freshness_request = self.snapshot_freshness_headers();
        let (request_id, response) = self
            .send_with_freshness(request, true, freshness_request)
            .await?;
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;

        let result: AlterColumnsResult = if body.trim().is_empty() {
            // Backward compatible with old servers
            AlterColumnsResult { version: 0 }
        } else {
            serde_json::from_str(&body).map_err(|e| Error::Http {
                source: format!("Failed to parse alter_columns response: {}", e).into(),
                request_id,
                status_code: None,
            })?
        };

        self.invalidate_schema_cache();
        self.track_write_version(freshness_request, result.version);

        Ok(result)
    }

    async fn update_field_metadata(
        &self,
        updates: &[FieldMetadataUpdate],
    ) -> Result<UpdateFieldMetadataResult> {
        self.check_mutable().await?;
        let mut body = serde_json::json!({ "updates": updates });
        self.apply_branch_body(&mut body);
        let request = self
            .client
            .post(&format!(
                "/v1/table/{}/update_field_metadata/",
                self.identifier
            ))
            .json(&body);
        let freshness_request = self.snapshot_freshness_headers();
        let (request_id, response) = self
            .send_with_freshness(request, true, freshness_request)
            .await?;
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;

        let result: UpdateFieldMetadataResult =
            serde_json::from_str(&body).map_err(|e| Error::Http {
                source: format!("Failed to parse update_field_metadata response: {}", e).into(),
                request_id,
                status_code: None,
            })?;

        self.invalidate_schema_cache();
        self.track_write_version(freshness_request, result.version);
        Ok(result)
    }

    async fn drop_columns(&self, columns: &[&str]) -> Result<DropColumnsResult> {
        self.check_mutable().await?;
        let mut body = serde_json::json!({ "columns": columns });
        self.apply_branch_body(&mut body);
        let request = self
            .client
            .post(&format!("/v1/table/{}/drop_columns/", self.identifier))
            .json(&body);
        let freshness_request = self.snapshot_freshness_headers();
        let (request_id, response) = self
            .send_with_freshness(request, true, freshness_request)
            .await?;
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;

        let result: DropColumnsResult = if body.trim().is_empty() {
            // Backward compatible with old servers
            DropColumnsResult { version: 0 }
        } else {
            serde_json::from_str(&body).map_err(|e| Error::Http {
                source: format!("Failed to parse drop_columns response: {}", e).into(),
                request_id,
                status_code: None,
            })?
        };

        self.invalidate_schema_cache();
        self.track_write_version(freshness_request, result.version);

        Ok(result)
    }

    async fn list_indices(&self) -> Result<Vec<IndexConfig>> {
        let mut request = self
            .client
            .post(&format!("/v1/table/{}/index/list/", self.identifier));
        let (read_snapshot, schema_cache_generation) =
            self.snapshot_read_state_with_schema_generation().await;
        let mut body = serde_json::json!({ "version": read_snapshot.version });
        self.apply_branch_body(&mut body);
        request = request.json(&body);

        let (request_id, response) = self
            .send_with_freshness(request, true, read_snapshot.freshness)
            .await?;
        let response = self.check_table_response(&request_id, response).await?;
        let list_read_version = response
            .headers()
            .get(&VERSION_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|version| *version > 0);
        let body = response.text().await.err_to_http(request_id.clone())?;

        self.parse_index_list_response(
            &body,
            &request_id,
            read_snapshot,
            schema_cache_generation,
            list_read_version,
        )
        .await
    }

    async fn index_stats(&self, index_name: &str) -> Result<Option<IndexStatistics>> {
        self.index_stats_read_snapshot(index_name, self.snapshot_read_state().await)
            .await
    }

    async fn drop_index(&self, index_name: &str) -> Result<()> {
        self.check_mutable().await?;
        let encoded_name = encode_index_name(index_name)?;
        let request = self.apply_branch_query(self.client.post(&format!(
            "/v1/table/{}/index/{encoded_name}/drop/",
            self.identifier
        )));
        let (request_id, response) = self.send(request, true).await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Err(Error::IndexNotFound {
                name: index_name.to_string(),
            });
        };
        self.client.check_response(&request_id, response).await?;
        Ok(())
    }

    async fn prewarm_index(&self, index_name: &str) -> Result<()> {
        let encoded_name = encode_index_name(index_name)?;
        let request = self.apply_branch_query(self.client.post(&format!(
            "/v1/table/{}/index/{encoded_name}/prewarm/",
            self.identifier
        )));
        let (request_id, response) = self.send(request, true).await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Err(Error::IndexNotFound {
                name: index_name.to_string(),
            });
        }
        self.check_table_response(&request_id, response).await?;
        Ok(())
    }

    async fn prewarm_data(&self, columns: Option<Vec<String>>) -> Result<()> {
        self.prewarm_data_async(
            crate::table::PrewarmDataOptions::new().columns(columns.unwrap_or_default()),
        )
        .await?;
        Ok(())
    }

    async fn prewarm_data_async(
        &self,
        options: crate::table::PrewarmDataOptions,
    ) -> Result<Job<crate::table::PrewarmDataResult>> {
        if let Some(version) = *self.version.read().await {
            return Err(Error::NotSupported {
                message: format!(
                    "SQL PREWARM does not support historical version {version}; use checkout_latest() to prewarm the current branch"
                ),
            });
        }
        let statement = prewarm::statement(&self.name, self.branch.as_deref(), &options)?;
        let client = self
            .sql_client
            .as_ref()
            .ok_or_else(|| Error::NotSupported {
                message: "data prewarm requires a Flight SQL endpoint and SQL PREWARM support"
                    .into(),
            })?;
        let submission = client
            .execute_prewarm(crate::database::ExecuteQueryRequest {
                query: statement,
                default_namespace_path: self.namespace.clone(),
                parameters: options.parameters,
                options: Default::default(),
            })
            .await;
        JobReceipt::Prewarm.accept(submission, &self.client).await
    }

    async fn explain_prewarm_data(
        &self,
        options: crate::table::PrewarmDataOptions,
    ) -> Result<crate::table::PrewarmDataPlan> {
        if let Some(version) = *self.version.read().await {
            return Err(Error::NotSupported {
                message: format!(
                    "SQL PREWARM does not support historical version {version}; use checkout_latest() to preview the current branch"
                ),
            });
        }
        let statement = format!(
            "EXPLAIN (FORMAT JSON) {}",
            prewarm::statement(&self.name, self.branch.as_deref(), &options)?
        );
        let client = self.sql_client.as_ref().ok_or_else(|| Error::NotSupported {
            message: "data prewarm previews require a Flight SQL endpoint supporting EXPLAIN (FORMAT JSON) PREWARM".into(),
        })?;
        let query = client
            .execute_prewarm(crate::database::ExecuteQueryRequest {
                query: statement,
                default_namespace_path: self.namespace.clone(),
                parameters: options.parameters,
                options: Default::default(),
            })
            .await
            .map_err(prewarm::map_explain_error)?;
        let mut reader = query.reader().await.map_err(prewarm::map_explain_error)?;
        let mut batches = Vec::new();
        while let Some(batch) = reader
            .try_next()
            .await
            .map_err(prewarm::map_explain_error)?
        {
            batches.push(batch);
        }
        prewarm::plan(&batches)
    }

    async fn table_definition(&self) -> Result<TableDefinition> {
        let schema = self.schema().await?;
        TableDefinition::try_from_rich_schema(schema)
    }
    async fn uri(&self) -> Result<String> {
        // Check if we already have the location cached
        {
            let location = self.location.read().await;
            if let Some(ref loc) = *location {
                return Ok(loc.clone());
            }
        }

        // Fetch from server via describe
        let description = self.describe().await?;
        let location = description.location.ok_or_else(|| Error::NotSupported {
            message: "Table URI not supported by the server".into(),
        })?;

        // Cache the location for future use
        {
            let mut cached_location = self.location.write().await;
            *cached_location = Some(location.clone());
        }

        Ok(location)
    }

    async fn storage_options(&self) -> Option<HashMap<String, String>> {
        None
    }

    async fn initial_storage_options(&self) -> Option<HashMap<String, String>> {
        None
    }

    async fn latest_storage_options(&self) -> Result<Option<HashMap<String, String>>> {
        Ok(None)
    }

    async fn stats(&self) -> Result<TableStatistics> {
        let read_snapshot = self.snapshot_read_state().await;
        let mut request = self
            .client
            .post(&format!("/v1/table/{}/stats/", self.identifier));
        if let Some(version) = read_snapshot.version {
            let mut body = serde_json::json!({ "version": version });
            self.apply_branch_body(&mut body);
            request = request.json(&body);
        } else if let Some(branch) = &self.branch {
            request = request.json(&serde_json::json!({ "branch": branch }));
        }
        let (request_id, response) = self
            .send_with_freshness(request, true, read_snapshot.freshness)
            .await?;
        let response = self.check_table_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;

        let stats = serde_json::from_str(&body).map_err(|e| Error::Http {
            source: format!("Failed to parse table statistics: {}", e).into(),
            request_id,
            status_code: None,
        })?;
        Ok(stats)
    }

    async fn create_insert_exec(
        &self,
        input: Arc<dyn ExecutionPlan>,
        write_params: lance::dataset::WriteParams,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.check_mutable().await?;
        let overwrite = matches!(write_params.mode, lance::dataset::WriteMode::Overwrite);
        Ok(Arc::new(
            insert::RemoteWriteExec::new(
                self.name.clone(),
                self.identifier.clone(),
                self.client.clone(),
                input,
                WriteOp::Insert { overwrite },
                None,
                self.branch.clone(),
            )
            .with_freshness(
                self.freshness.clone(),
                self.client.read_consistency_interval,
            )
            .with_schema_cache(self.schema_cache.clone()),
        ))
    }
}

#[derive(Serialize, Clone, Debug)]
pub struct MergeInsertRequest {
    // Sent as one repeated `on` query parameter per column, which is how the
    // namespace spec encodes an array-valued `on`. serde_urlencoded (which
    // reqwest's `query()` uses) cannot serialize a sequence nested in a struct,
    // so this field is emitted separately by [`Self::on_query_params`].
    #[serde(skip_serializing)]
    on: Vec<String>,
    when_matched_update_all: bool,
    when_matched_update_all_filt: Option<String>,
    when_not_matched_insert_all: bool,
    when_not_matched_by_source_delete: bool,
    when_not_matched_by_source_delete_filt: Option<String>,
    // For backwards compatibility, only serialize use_index when it's false
    // (the default is true)
    #[serde(skip_serializing_if = "is_true")]
    use_index: bool,
    // Only serialize use_rte when explicitly set (Some); a server that predates
    // it ignores the field and routes as it would by default.
    #[serde(skip_serializing_if = "Option::is_none")]
    use_rte: Option<bool>,
}

impl MergeInsertRequest {
    /// The `on` columns as repeated query parameters: `?on=a&on=b`.
    ///
    /// A single column serializes to `?on=a`, exactly what clients sent before
    /// `on` became a list, so a server that predates composite keys sees no
    /// change from a single-column caller.
    pub(crate) fn on_query_params(&self) -> Vec<(&str, &str)> {
        self.on.iter().map(|col| ("on", col.as_str())).collect()
    }
}

fn is_true(b: &bool) -> bool {
    *b
}

impl TryFrom<MergeInsertBuilder> for MergeInsertRequest {
    type Error = Error;

    fn try_from(value: MergeInsertBuilder) -> Result<Self> {
        if value.on.is_empty() {
            return Err(Error::InvalidInput {
                message: "MergeInsertBuilder missing required 'on' field".into(),
            });
        }
        // The server rejects a repeated column with a 400; catching it here
        // names the offending column and costs no round trip.
        let mut seen = HashSet::with_capacity(value.on.len());
        if let Some(dup) = value.on.iter().find(|col| !seen.insert(*col)) {
            return Err(Error::InvalidInput {
                message: format!("MergeInsertBuilder 'on' column '{dup}' is repeated"),
            });
        }

        let when_matched_update_all_filt = match value.when_matched_update_all_filt {
            Some(MergeFilter::Sql(sql)) => Some(sql),
            Some(MergeFilter::Expr(expr)) => Some(expr_to_sql_string(&expr)?),
            None => None,
        };

        let when_not_matched_by_source_delete_filt =
            match value.when_not_matched_by_source_delete_filt {
                Some(MergeFilter::Sql(sql)) => Some(sql),
                Some(MergeFilter::Expr(expr)) => Some(expr_to_sql_string(&expr)?),
                None => None,
            };

        Ok(Self {
            on: value.on,
            when_matched_update_all: value.when_matched_update_all,
            when_matched_update_all_filt,
            when_not_matched_insert_all: value.when_not_matched_insert_all,
            when_not_matched_by_source_delete: value.when_not_matched_by_source_delete,
            when_not_matched_by_source_delete_filt,
            // Only serialize use_index when it's false for backwards compatibility
            use_index: value.use_index,
            use_rte: value.use_rte,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use std::{collections::HashMap, pin::Pin};

    use super::*;

    use crate::remote::client::test_utils::client_with_handler;
    use crate::remote::client::{ClientConfig, RetryConfig};
    use crate::table::{AddDataMode, FieldMetadataUpdate, FtsToken};

    use arrow::{array::AsArray, compute::concat_batches, datatypes::Int32Type};
    use arrow_array::Array;
    use arrow_array::builder::LargeBinaryBuilder;
    use arrow_array::{
        BinaryArray, Int32Array, Int64Array, RecordBatch, RecordBatchIterator, StringArray,
        StructArray, record_batch,
    };
    use arrow_ipc::reader::StreamReader;
    use arrow_schema::{DataType, Field, Schema};
    use chrono::{DateTime, Utc};
    use futures::{StreamExt, TryFutureExt, TryStreamExt, future::BoxFuture};
    use lance_index::scalar::inverted::{DocumentGranularity, query::MatchQuery};
    use lance_index::scalar::{FullTextSearchQuery, InvertedIndexParams};
    use reqwest::Body;
    use rstest::rstest;
    use serde_json::json;

    use crate::index::vector::{
        IvfFlatIndexBuilder, IvfHnswFlatIndexBuilder, IvfHnswSqIndexBuilder, IvfRqIndexBuilder,
        IvfSqIndexBuilder,
    };
    use crate::remote::JSON_CONTENT_TYPE;
    use crate::remote::db::DEFAULT_SERVER_VERSION;
    use crate::utils::background_cache::clock;
    use crate::{
        DistanceType, Error, Table,
        index::{Index, IndexStatistics, IndexType, vector::IvfPqIndexBuilder},
        query::{
            AnalyzePlanDistributedMetrics, ColumnOrdering, ExecutableQuery, QueryBase,
            QueryExecutionOptions,
        },
    };

    fn refresh_done(job_id: &str) -> String {
        json!({
            "job_id": job_id,
            "job_state": "DONE",
            "result": {
                "rows_assigned": 12,
                "rows_failed": 0,
                "rows_remaining": 0,
                "source_version": 7,
                "published_version": 8,
            }
        })
        .to_string()
    }

    #[tokio::test]
    async fn test_not_found() {
        let table = Table::new_with_handler("my_table", |_| {
            http::Response::builder()
                .status(404)
                .body("table my_table not found")
                .unwrap()
        });

        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let example_data_for_add = || batch.clone();
        let example_data_for_merge = || -> Box<dyn RecordBatchReader + Send> {
            Box::new(RecordBatchIterator::new(
                [Ok(batch.clone())],
                batch.schema(),
            ))
        };

        // These table operations should translate 404 to TableNotFound.
        let results: Vec<BoxFuture<'_, Result<()>>> = vec![
            Box::pin(table.version().map_ok(|_| ())),
            Box::pin(table.schema().map_ok(|_| ())),
            Box::pin(table.count_rows(None).map_ok(|_| ())),
            Box::pin(table.update().column("a", "a + 1").execute().map_ok(|_| ())),
            Box::pin(table.add(example_data_for_add()).execute().map_ok(|_| ())),
            Box::pin(
                table
                    .merge_insert(&["test"])
                    .execute(example_data_for_merge())
                    .map_ok(|_| ()),
            ),
            Box::pin(table.delete("false").map_ok(|_| ())),
            Box::pin(
                table
                    .add_columns()
                    .transform(NewColumnTransform::SqlExpressions(vec![(
                        "x".into(),
                        "y".into(),
                    )]))
                    .execute()
                    .map_ok(|_| ()),
            ),
            Box::pin(async {
                let alterations = vec![ColumnAlteration::new("x".into()).rename("y".into())];
                table.alter_columns(&alterations).await.map(|_| ())
            }),
            Box::pin(table.drop_columns(&["a"]).map_ok(|_| ())),
            // TODO: other endpoints.
        ];

        for result in results {
            let result = result.await;
            assert!(result.is_err());
            assert!(
                matches!(&result, &Err(Error::TableNotFound { ref name, .. }) if name == "my_table")
            );
            let full_error_report = snafu::Report::from_error(result.unwrap_err()).to_string();
            assert!(full_error_report.contains("table my_table not found"));
        }
    }

    #[tokio::test]
    async fn test_delta_not_supported() {
        let table = Table::new_with_handler("my_table", |_| -> http::Response<String> {
            panic!("table.delta must not send a remote request")
        });

        let error = table.delta(1u64, None).await.unwrap_err();
        assert!(
            matches!(error, Error::NotSupported { .. }),
            "expected NotSupported, got {error:?}"
        );
    }

    #[tokio::test]
    async fn test_version_transaction_not_supported() {
        let table = Table::new_with_handler("my_table", |_| -> http::Response<String> {
            panic!("table.version_transaction must not send a remote request")
        });

        let error = table.version_transaction(1).await.unwrap_err();
        assert!(
            matches!(error, Error::NotSupported { .. }),
            "expected NotSupported, got {error:?}"
        );
    }

    #[tokio::test]
    async fn test_version() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/describe/");

            http::Response::builder()
                .status(200)
                .body(r#"{"version": 42, "schema": { "fields": [] }}"#)
                .unwrap()
        });

        let version = table.version().await.unwrap();
        assert_eq!(version, 42);
    }

    #[tokio::test]
    async fn test_schema() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/describe/");

            http::Response::builder()
                .status(200)
                .body(
                    r#"{"version": 42, "schema": {"fields": [
                    {"name": "a", "type": { "type": "int32" }, "nullable": false},
                    {"name": "b", "type": { "type": "string" }, "nullable": true}
                ], "metadata": {"key": "value"}}}"#,
                )
                .unwrap()
        });

        let expected = Arc::new(
            Schema::new(vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Utf8, true),
            ])
            .with_metadata([("key".into(), "value".into())].into()),
        );

        let schema = table.schema().await.unwrap();
        assert_eq!(schema, expected);
    }

    #[tokio::test]
    async fn test_server_info_survives_schema_cache_errors() {
        let expected = crate::server_info::ServerBuildInfo {
            release: "1.2.3".into(),
            git_sha: "0123456789ab".into(),
            build_date: Some("2024-01-01T00:00:00Z".into()),
        };
        for header_only in [false, true] {
            let table = Table::new_with_handler("my_table", move |request| {
                assert_eq!(request.url().path(), "/v1/table/my_table/describe/");
                let server = serde_json::json!({
                    "release": "1.2.3", "git_sha": "0123456789ab",
                    "build_date": "2024-01-01T00:00:00Z",
                });
                let response = http::Response::builder().status(404);
                if header_only {
                    response
                        .header("x-lancedb-server-build", server.to_string())
                        .body("missing".to_string())
                        .unwrap()
                } else {
                    response
                        .body(serde_json::json!({"error": "missing", "server": server}).to_string())
                        .unwrap()
                }
            });
            let original = Arc::new(table.schema().await.unwrap_err());
            // Keep another reader's reference alive to exercise the shared result.
            let shared = unwrap_shared_error(original.clone());
            for error in [original.as_ref(), &shared] {
                assert!(matches!(error, Error::TableNotFound { name, .. } if name == "my_table"));
                assert_eq!(error.status_code(), Some(StatusCode::NOT_FOUND));
                assert_eq!(
                    error
                        .remote_error_metadata()
                        .and_then(|metadata| metadata.server.as_ref()),
                    Some(&expected),
                );
                assert!(error.to_string().contains("0123456789ab"));
            }
        }
    }

    #[tokio::test]
    async fn test_count_rows() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/count_rows/");
            assert_eq!(
                request.headers().get("Content-Type").unwrap(),
                JSON_CONTENT_TYPE
            );
            assert_eq!(
                request.body().unwrap().as_bytes().unwrap(),
                br#"{"version":null}"#
            );

            http::Response::builder().status(200).body("42").unwrap()
        });

        let count = table.count_rows(None).await.unwrap();
        assert_eq!(count, 42);

        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/count_rows/");
            assert_eq!(
                request.headers().get("Content-Type").unwrap(),
                JSON_CONTENT_TYPE
            );
            assert_eq!(
                request.body().unwrap().as_bytes().unwrap(),
                br#"{"predicate":"`A` > 10","version":null}"#
            );

            http::Response::builder().status(200).body("42").unwrap()
        });

        let count = table
            .base_table()
            .count_rows(Some(Filter::Sql(r#""A" > 10"#.into())))
            .await
            .unwrap();
        assert_eq!(count, 42);

        let table = Table::new_with_handler("my_table", |request| {
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            assert_eq!(body["predicate"], "(`\\````` = 'v')");
            http::Response::builder().status(200).body("42").unwrap()
        });
        let expr = crate::expr::col("\\``").eq(crate::expr::lit("v"));
        let count = table
            .base_table()
            .count_rows(Some(Filter::Datafusion(expr)))
            .await
            .unwrap();
        assert_eq!(count, 42);
    }

    async fn collect_body(body: Body) -> Vec<u8> {
        use http_body::Body;
        let mut body = body;
        let mut data = Vec::new();
        let mut body_pin = Pin::new(&mut body);
        futures::stream::poll_fn(|cx| body_pin.as_mut().poll_frame(cx))
            .for_each(|frame| {
                data.extend_from_slice(frame.unwrap().data_ref().unwrap());
                futures::future::ready(())
            })
            .await;
        data
    }

    fn write_ipc_stream(data: &RecordBatch) -> Vec<u8> {
        let mut body = Vec::new();
        {
            let options = arrow_ipc::writer::IpcWriteOptions::default()
                .try_with_compression(Some(arrow_ipc::CompressionType::LZ4_FRAME))
                .expect("Failed to create IPC write options");
            let mut writer = arrow_ipc::writer::StreamWriter::try_new_with_options(
                &mut body,
                &data.schema(),
                options,
            )
            .expect("Failed to create writer");
            writer.write(data).expect("Failed to write data");
            writer.finish().expect("Failed to finish");
        }
        body
    }

    fn write_ipc_stream_uncompressed(data: &RecordBatch) -> Vec<u8> {
        let mut body = Vec::new();
        {
            let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut body, &data.schema())
                .expect("Failed to create writer");
            writer.write(data).expect("Failed to write data");
            writer.finish().expect("Failed to finish");
        }
        body
    }

    fn write_ipc_file(data: &RecordBatch) -> Vec<u8> {
        let mut body = Vec::new();
        {
            let mut writer = arrow_ipc::writer::FileWriter::try_new(&mut body, &data.schema())
                .expect("Failed to create writer");
            writer.write(data).expect("Failed to write data");
            writer.finish().expect("Failed to finish");
        }
        body
    }

    /// Build a JSON describe response for the given schema.
    fn describe_response(schema: &Schema) -> String {
        let json_schema = JsonSchema::try_from(schema).unwrap();
        serde_json::to_string(&json!({
            "version": 1,
            "schema": json_schema,
        }))
        .unwrap()
    }

    fn nested_index_schema() -> Schema {
        let vector_type =
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 8);
        Schema::new(vec![
            Field::new("rowId", DataType::Int32, false),
            Field::new("row-id", DataType::Int32, false),
            Field::new("userId", DataType::Int32, false),
            Field::new(
                "metadata",
                DataType::Struct(vec![Field::new("user_id", DataType::Int32, false)].into()),
                false,
            ),
            Field::new(
                "MetaData",
                DataType::Struct(vec![Field::new("userId", DataType::Int32, false)].into()),
                false,
            ),
            Field::new(
                "image",
                DataType::Struct(vec![Field::new("embedding", vector_type, false)].into()),
                false,
            ),
            Field::new(
                "payload",
                DataType::Struct(
                    vec![
                        Field::new("text", DataType::Utf8, false),
                        Field::new("bytes", DataType::Binary, false),
                    ]
                    .into(),
                ),
                false,
            ),
            Field::new(
                "docs",
                DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::Struct(vec![Field::new("content", DataType::Utf8, true)].into()),
                    true,
                ))),
                true,
            ),
            Field::new(
                "meta-data",
                DataType::Struct(vec![Field::new("user-id", DataType::Int32, false)].into()),
                false,
            ),
            Field::new(
                "literal",
                DataType::Struct(vec![Field::new("a.b", DataType::Int32, false)].into()),
                false,
            ),
        ])
    }

    #[rstest]
    #[case("", 0)]
    #[case("{}", 0)]
    #[case(r#"{"request_id": "test-request-id"}"#, 0)]
    #[case(r#"{"version": 43}"#, 43)]
    #[tokio::test]
    async fn test_add_append(#[case] response_body: &str, #[case] expected_version: u64) {
        let data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();

        // Clone response_body to give it 'static lifetime for the closure
        let response_body = response_body.to_string();

        let describe_body = describe_response(&data.schema());
        let (sender, receiver) = std::sync::mpsc::channel();
        let table =
            Table::new_with_handler("my_table", move |mut request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_body.clone())
                    .unwrap(),
                "/v1/table/my_table/insert/" => {
                    assert_eq!(request.method(), "POST");
                    assert!(
                        request
                            .url()
                            .query_pairs()
                            .filter(|(k, _)| k == "mode")
                            .all(|(_, v)| v == "append")
                    );
                    assert_eq!(
                        request.headers().get("Content-Type").unwrap(),
                        ARROW_STREAM_CONTENT_TYPE
                    );
                    let mut body_out = reqwest::Body::from(Vec::new());
                    std::mem::swap(request.body_mut().as_mut().unwrap(), &mut body_out);
                    sender.send(body_out).unwrap();
                    http::Response::builder()
                        .status(200)
                        .body(response_body.clone())
                        .unwrap()
                }
                path => panic!("Unexpected request path: {}", path),
            });
        let result = table.add(data.clone()).execute().await.unwrap();

        // Check version matches expected value
        assert_eq!(result.version, expected_version);

        let body = receiver.recv().unwrap();
        let body = collect_body(body).await;
        let expected_body = write_ipc_stream(&data);
        assert_eq!(&body, &expected_body);
    }

    #[tokio::test]
    async fn add_rejects_external_blob_flag_before_any_request() {
        let table = Table::new_with_handler::<String>("my_table", |request| {
            panic!("Unexpected request: {}", request.url().path())
        });
        let data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();

        let err = table
            .add(data)
            .allow_external_blob_outside_bases(true)
            .execute()
            .await
            .unwrap_err();

        assert!(matches!(err, Error::NotSupported { .. }), "got {err:?}");
        assert!(err.to_string().contains("LanceDB Embedded"));
    }

    #[tokio::test]
    async fn merge_insert_rejects_external_blob_flag_before_any_request() {
        let table = Table::new_with_handler::<String>("my_table", |request| {
            panic!("Unexpected request: {}", request.url().path())
        });
        let data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();

        let mut merge = table.merge_insert(&["a"]);
        merge
            .when_not_matched_insert_all()
            .allow_external_blob_outside_bases(true);
        let err = merge.execute(data).await.unwrap_err();

        assert!(matches!(err, Error::NotSupported { .. }), "got {err:?}");
        assert!(err.to_string().contains("LanceDB Embedded"));
    }

    #[rstest]
    #[case("max_rows_per_file")]
    #[case("max_rows_per_group")]
    #[case("max_bytes_per_file")]
    #[tokio::test]
    async fn add_rejects_layout_write_params_before_any_request(#[case] field: &str) {
        for write_parallelism in [None, Some(2)] {
            let table = Table::new_with_handler::<String>("my_table", |request| {
                panic!("Unexpected request: {}", request.url().path())
            });
            let data = record_batch!(("a", Int32, [1, 2, 3])).unwrap();
            let mut params = WriteParams::default();
            match field {
                "max_rows_per_file" => params.max_rows_per_file = 50_000,
                "max_rows_per_group" => params.max_rows_per_group = 100,
                "max_bytes_per_file" => params.max_bytes_per_file = 64 * 1024 * 1024,
                other => panic!("unexpected field: {other}"),
            }

            let mut add = table.add(data).write_options(crate::table::WriteOptions {
                lance_write_params: Some(params),
            });
            if let Some(write_parallelism) = write_parallelism {
                add = add.write_parallelism(write_parallelism);
            }

            let err = add.execute().await.unwrap_err();
            assert!(
                matches!(err, Error::NotSupported { .. }),
                "{field}: {err:?}"
            );
            let message = err.to_string();
            assert!(message.contains(field), "{field}: {message}");
            assert!(
                message.contains("only mode=overwrite is supported"),
                "{field}: {message}"
            );
        }
    }

    #[rstest]
    #[case(None, false)]
    #[case(Some(lance::dataset::WriteMode::Create), false)]
    #[case(Some(lance::dataset::WriteMode::Append), false)]
    #[case(Some(lance::dataset::WriteMode::Overwrite), true)]
    #[tokio::test]
    async fn add_preserves_supported_write_params(
        #[case] mode: Option<lance::dataset::WriteMode>,
        #[case] expect_overwrite: bool,
    ) {
        let data = record_batch!(("a", Int32, [1, 2, 3])).unwrap();
        let describe_body = describe_response(&data.schema());
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_body.clone())
                    .unwrap(),
                "/v1/table/my_table/insert/" => {
                    let mode = request
                        .url()
                        .query_pairs()
                        .find(|(k, _)| k == "mode")
                        .map(|(_, v)| v.into_owned());
                    assert_eq!(
                        mode.as_deref(),
                        expect_overwrite.then_some("overwrite"),
                        "unexpected insert mode for {mode:?}"
                    );
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 9}"#.to_string())
                        .unwrap()
                }
                path => panic!("Unexpected request path: {}", path),
            });

        let mut add = table.add(data);
        if let Some(mode) = mode {
            add = add.write_options(crate::table::WriteOptions {
                lance_write_params: Some(WriteParams {
                    mode,
                    ..Default::default()
                }),
            });
        }

        assert_eq!(add.execute().await.unwrap().version, 9);
    }

    #[tokio::test]
    async fn add_string_blob_becomes_uri_struct_without_the_local_flag() {
        let table_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            crate::blob("image", true),
        ]);
        let describe_body = describe_response(&table_schema);
        let input = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("image", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringArray::from(vec![Some("s3://bucket/key")])),
            ],
        )
        .unwrap();

        let (sender, receiver) = std::sync::mpsc::channel();
        let table =
            Table::new_with_handler("my_table", move |mut request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_body.clone())
                    .unwrap(),
                "/v1/table/my_table/insert/" => {
                    let mut body_out = reqwest::Body::from(Vec::new());
                    std::mem::swap(request.body_mut().as_mut().unwrap(), &mut body_out);
                    sender.send(body_out).unwrap();
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 2}"#.to_string())
                        .unwrap()
                }
                path => panic!("Unexpected path: {path}"),
            });

        table.add(input).execute().await.unwrap();

        let body = collect_body(receiver.recv().unwrap()).await;
        let mut reader =
            arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(body), None).unwrap();
        let batch = reader.next().unwrap().unwrap();
        let image = batch
            .column_by_name("image")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("remote add should send the coerced blob struct");
        let uri: &StringArray = image
            .column_by_name("uri")
            .unwrap()
            .as_any()
            .downcast_ref()
            .unwrap();
        assert_eq!(uri.value(0), "s3://bucket/key");
        assert!(image.column_by_name("data").unwrap().is_null(0));
    }

    #[tokio::test]
    async fn add_external_blob_ranges_preserves_remote_wire_values() {
        let field = crate::blob("image", true);
        let DataType::Struct(children) = field.data_type().clone() else {
            unreachable!();
        };
        let schema = Arc::new(Schema::new(vec![field]));
        // Registered external bases are enforced by the server, so remote
        // clients send the URI and range without the local-only opt-in.
        let uri = "s3://registered/payload.bin";
        let image = StructArray::new(
            children,
            vec![
                arrow_array::new_null_array(&DataType::LargeBinary, 2),
                Arc::new(StringArray::from(vec![uri, uri])),
                Arc::new(arrow_array::UInt64Array::from(vec![0, 4])),
                Arc::new(arrow_array::UInt64Array::from(vec![6, 6])),
            ],
            None,
        );
        let input = RecordBatch::try_new(schema.clone(), vec![Arc::new(image)]).unwrap();
        let describe_body = describe_response(&schema).into_bytes();
        let payload = b"0123456789abcdef";
        let fetched = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "image",
                DataType::LargeBinary,
                true,
            )])),
            vec![Arc::new(LargeBinaryArray::from(vec![
                &payload[..6],
                &payload[4..10],
            ]))],
        )
        .unwrap();
        let fetched_body = write_ipc_stream_uncompressed(&fetched);
        let (sender, receiver) = std::sync::mpsc::channel();
        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 5, 0),
            move |mut request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_body.clone())
                    .unwrap(),
                "/v1/table/my_table/insert/" => {
                    sender.send(request.body_mut().take().unwrap()).unwrap();
                    http::Response::builder()
                        .status(200)
                        .body(br#"{"version": 2}"#.to_vec())
                        .unwrap()
                }
                "/v1/table/my_table/fetch_blobs/" => {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["column"], "image");
                    assert_eq!(body["row_ids"], json!([0, 1]));
                    http::Response::builder()
                        .status(200)
                        .header(CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE)
                        .body(fetched_body.clone())
                        .unwrap()
                }
                path => panic!("unexpected path: {path}"),
            },
        );
        table.add(input).execute().await.unwrap();
        let body = collect_body(receiver.recv().unwrap()).await;
        let batch = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(body), None)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(batch.schema(), schema);
        let image = batch.column(0).as_struct();
        let positions = image
            .column(2)
            .as_primitive::<arrow::datatypes::UInt64Type>();
        let sizes = image
            .column(3)
            .as_primitive::<arrow::datatypes::UInt64Type>();
        assert_eq!(positions.values().as_ref(), &[0, 4]);
        assert_eq!(sizes.values().as_ref(), &[6, 6]);
        assert_eq!(image.column(1).as_string::<i32>().value(0), uri);
        assert_eq!(image.column(1).as_string::<i32>().value(1), uri);
        let bytes = table.fetch_blobs("image", &[0, 1]).await.unwrap();
        assert_eq!(bytes.value(0), &payload[..6]);
        assert_eq!(bytes.value(1), &payload[4..10]);
    }

    #[tokio::test]
    async fn remote_blob_layout_normalization_and_overwrite() {
        use arrow_array::{ArrayRef, UInt64Array};
        for wide_target in [false, true] {
            let field = |wide| {
                if wide {
                    crate::blob("image", true)
                } else {
                    lance::blob::blob_field("image", true)
                }
            };
            let target = Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                field(wide_target),
            ]);
            for operation in ["add", "merge", "overwrite"] {
                for range in [
                    None,
                    Some((Some(4), None)),
                    Some((None, Some(6))),
                    Some((Some(4), Some(6))),
                ] {
                    if range.is_some() && (wide_target || operation == "overwrite") {
                        continue;
                    }
                    // Range input always uses the full layout. Otherwise use the
                    // opposite layout to exercise both normalization directions.
                    let wide_input = range.is_some() || !wide_target;
                    let schema = Arc::new(Schema::new(vec![
                        Field::new("id", DataType::Int64, false),
                        field(wide_input),
                    ]));
                    let DataType::Struct(children) = schema.field(1).data_type().clone() else {
                        unreachable!()
                    };
                    let mut arrays: Vec<ArrayRef> = vec![
                        Arc::new(LargeBinaryArray::from(vec![Some(b"inline".as_slice())])),
                        Arc::new(StringArray::from(vec![None::<&str>])),
                    ];
                    if wide_input {
                        arrays.push(Arc::new(UInt64Array::from(vec![range.and_then(|r| r.0)])));
                        arrays.push(Arc::new(UInt64Array::from(vec![range.and_then(|r| r.1)])));
                    }
                    let image = Arc::new(StructArray::new(children, arrays, None));
                    let batch = RecordBatch::try_new(
                        schema.clone(),
                        vec![Arc::new(Int64Array::from(vec![1])), image],
                    )
                    .unwrap();
                    let describe = describe_response(&target);
                    let (sender, receiver) = std::sync::mpsc::channel();
                    let table = Table::new_with_handler("my_table", move |mut request| {
                        if request.url().path().ends_with("/describe/") {
                            return http::Response::builder()
                                .status(200)
                                .body(describe.clone())
                                .unwrap();
                        }
                        assert!(
                            request.url().path().ends_with("/insert/")
                                || request.url().path().ends_with("/merge_insert/")
                        );
                        if operation == "overwrite" {
                            assert!(
                                request
                                    .url()
                                    .query_pairs()
                                    .any(|(k, v)| k == "mode" && v == "overwrite")
                            );
                        }
                        sender.send(request.body_mut().take().unwrap()).unwrap();
                        http::Response::builder()
                            .status(200)
                            .body(r#"{"version": 2, "num_inserted_rows": 1}"#.to_string())
                            .unwrap()
                    });
                    // A bad later batch must abort the request, including after
                    // an earlier valid batch was encoded. No write handler runs.
                    let mut batches = Vec::new();
                    if range.is_some() {
                        let empty_range_arrays: Vec<ArrayRef> = vec![
                            Arc::new(LargeBinaryArray::from(vec![Some(b"first".as_slice())])),
                            Arc::new(StringArray::from(vec![None::<&str>])),
                            Arc::new(UInt64Array::new_null(1)),
                            Arc::new(UInt64Array::new_null(1)),
                        ];
                        let DataType::Struct(children) = schema.field(1).data_type().clone() else {
                            unreachable!()
                        };
                        batches.push(Ok(RecordBatch::try_new(
                            schema.clone(),
                            vec![
                                Arc::new(Int64Array::from(vec![0])),
                                Arc::new(StructArray::new(children, empty_range_arrays, None)),
                            ],
                        )
                        .unwrap()));
                    }
                    batches.push(Ok(batch));
                    let reader: Box<dyn RecordBatchReader + Send> =
                        Box::new(RecordBatchIterator::new(batches, schema.clone()));
                    let result = match operation {
                        "merge" => {
                            let mut merge = table.merge_insert(&["id"]);
                            merge
                                .when_matched_update_all(None)
                                .when_not_matched_insert_all();
                            merge.execute(reader).await.map(|_| ())
                        }
                        "overwrite" => table
                            .add(reader)
                            .mode(AddDataMode::Overwrite)
                            .execute()
                            .await
                            .map(|_| ()),
                        _ => table.add(reader).execute().await.map(|_| ()),
                    };
                    if !wide_target && range.is_some() && operation != "overwrite" {
                        assert!(
                            result
                                .unwrap_err()
                                .to_string()
                                .contains("cannot store byte ranges")
                        );
                        assert!(
                            receiver.try_recv().is_err(),
                            "invalid stream must not reach a committed write"
                        );
                        continue;
                    }
                    result.unwrap();
                    let body = collect_body(receiver.recv().unwrap()).await;
                    let reader = StreamReader::try_new(Cursor::new(body), None).unwrap();
                    let expected = if operation == "overwrite" {
                        schema.as_ref()
                    } else {
                        &target
                    };
                    assert_eq!(reader.schema().as_ref(), expected);
                    for batch in reader {
                        let batch = batch.unwrap();
                        let image = batch.column(1).as_struct();
                        assert!(
                            image.column(0).as_binary::<i64>().value(0) == b"inline"
                                || image.column(0).as_binary::<i64>().value(0) == b"first"
                        );
                        if image.num_columns() == 4 && range.is_none() {
                            assert!(image.column(2).is_null(0));
                            assert!(image.column(3).is_null(0));
                        }
                    }
                }
            }
        }
    }

    #[rstest]
    #[case(true)]
    #[case(false)]
    #[tokio::test]
    async fn test_add_overwrite(#[case] old_server: bool) {
        let data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();

        let describe_body = describe_response(&data.schema());
        let (sender, receiver) = std::sync::mpsc::channel();
        let table =
            Table::new_with_handler("my_table", move |mut request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_body.clone())
                    .unwrap(),
                "/v1/table/my_table/insert/" => {
                    assert_eq!(request.method(), "POST");
                    assert_eq!(
                        request
                            .url()
                            .query_pairs()
                            .find(|(k, _)| k == "mode")
                            .map(|kv| kv.1)
                            .as_deref(),
                        Some("overwrite"),
                        "Expected mode=overwrite"
                    );

                    assert_eq!(
                        request.headers().get("Content-Type").unwrap(),
                        ARROW_STREAM_CONTENT_TYPE
                    );

                    let mut body_out = reqwest::Body::from(Vec::new());
                    std::mem::swap(request.body_mut().as_mut().unwrap(), &mut body_out);
                    sender.send(body_out).unwrap();

                    if old_server {
                        http::Response::builder()
                            .status(200)
                            .body("".to_string())
                            .unwrap()
                    } else {
                        http::Response::builder()
                            .status(200)
                            .body(r#"{"version": 43}"#.to_string())
                            .unwrap()
                    }
                }
                path => panic!("Unexpected request path: {}", path),
            });

        let result = table
            .add(data.clone())
            .mode(AddDataMode::Overwrite)
            .execute()
            .await
            .unwrap();

        assert_eq!(result.version, if old_server { 0 } else { 43 });

        let body = receiver.recv().unwrap();
        let body = collect_body(body).await;
        let expected_body = write_ipc_stream(&data);
        assert_eq!(&body, &expected_body);
    }

    #[tokio::test]
    async fn test_add_preprocessing() {
        use crate::table::NaNVectorBehavior;
        use arrow_array::{FixedSizeListArray, Float32Array, Int64Array};

        // The table schema: {id: Int64, vec: FixedSizeList<Float32>[3]}
        let table_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "vec",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 3),
                false,
            ),
        ]);
        let json_schema = JsonSchema::try_from(&table_schema).unwrap();
        let describe_body = serde_json::to_string(&json!({
            "version": 1,
            "schema": json_schema,
        }))
        .unwrap();

        // ---- Part 1: NaN vectors should be rejected by default ----
        let nan_data = RecordBatch::try_new(
            Arc::new(table_schema.clone()),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(
                    FixedSizeListArray::try_new(
                        Arc::new(Field::new("item", DataType::Float32, true)),
                        3,
                        Arc::new(Float32Array::from(vec![1.0, f32::NAN, 3.0])),
                        None,
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();

        let describe_body_clone = describe_body.clone();
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_body_clone.clone())
                    .unwrap(),
                "/v1/table/my_table/insert/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"version": 2}"#.to_string())
                    .unwrap(),
                path => panic!("Unexpected path: {path}"),
            });

        let result = table.add(nan_data).execute().await;
        assert!(result.is_err(), "NaN vectors should be rejected by default");
        assert!(
            result.unwrap_err().to_string().contains("NaN"),
            "error should mention NaN"
        );

        // ---- Part 2: With Keep, should handle casting and missing columns ----
        // Input: {id: Int32 (needs cast to Int64), vec: FixedSizeList<Float32>[3] with NaN}
        // Table expects Int64 for id; NaN should be kept.
        let input_schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "vec",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 3),
                false,
            ),
        ]);
        let cast_data = RecordBatch::try_new(
            Arc::new(input_schema),
            vec![
                Arc::new(Int32Array::from(vec![42])),
                Arc::new(
                    FixedSizeListArray::try_new(
                        Arc::new(Field::new("item", DataType::Float32, true)),
                        3,
                        Arc::new(Float32Array::from(vec![1.0, f32::NAN, 3.0])),
                        None,
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();

        let (sender, receiver) = std::sync::mpsc::channel();
        let table =
            Table::new_with_handler("my_table", move |mut request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_body.clone())
                    .unwrap(),
                "/v1/table/my_table/insert/" => {
                    let mut body_out = reqwest::Body::from(Vec::new());
                    std::mem::swap(request.body_mut().as_mut().unwrap(), &mut body_out);
                    sender.send(body_out).unwrap();
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 2}"#.to_string())
                        .unwrap()
                }
                path => panic!("Unexpected path: {path}"),
            });

        table
            .add(cast_data)
            .on_nan_vectors(NaNVectorBehavior::Keep)
            .execute()
            .await
            .unwrap();

        // Verify the data sent to the server was cast to the table schema.
        let body = receiver.recv().unwrap();
        let body = collect_body(body).await;
        let cursor = std::io::Cursor::new(body);
        let mut reader = arrow_ipc::reader::StreamReader::try_new(cursor, None).unwrap();
        let batch = reader.next().unwrap().unwrap();
        assert_eq!(batch.schema().field(0).data_type(), &DataType::Int64);
        let ids: &Int64Array = batch.column(0).as_any().downcast_ref().unwrap();
        assert_eq!(ids.value(0), 42);
    }

    #[rstest]
    #[case::old_server("", 0, 0)]
    #[case::rows_updated(r#"{"rows_updated": 5, "version": 43}"#, 5, 43)]
    #[case::updated_rows(r#"{"updated_rows": 5, "version": 43}"#, 5, 43)]
    #[case::zero_updated_rows(r#"{"updated_rows": 0, "version": 43}"#, 0, 43)]
    #[case::missing_row_count(r#"{"version": 43}"#, 0, 43)]
    #[tokio::test]
    async fn test_update(
        #[case] response_body: &'static str,
        #[case] expected_rows_updated: u64,
        #[case] expected_version: u64,
        #[values(true, false)] filtered: bool,
    ) {
        let table = Table::new_with_handler("my_table", move |request| {
            if request.url().path() == "/v1/table/my_table/update/" {
                assert_eq!(request.method(), "POST");
                assert_eq!(
                    request.headers().get("Content-Type").unwrap(),
                    JSON_CONTENT_TYPE
                );

                if let Some(body) = request.body().unwrap().as_bytes() {
                    let body = std::str::from_utf8(body).unwrap();
                    let value: serde_json::Value = serde_json::from_str(body).unwrap();
                    let updates = value.get("updates").unwrap().as_array().unwrap();
                    assert!(updates.len() == 2);

                    let col_name = updates[0][0].as_str().unwrap();
                    let expression = updates[0][1].as_str().unwrap();
                    assert_eq!(col_name, "a");
                    assert_eq!(expression, "a + 1");

                    let col_name = updates[1][0].as_str().unwrap();
                    let expression = updates[1][1].as_str().unwrap();
                    assert_eq!(col_name, "b");
                    assert_eq!(expression, "b - 1");

                    assert_eq!(
                        value.get("predicate").unwrap(),
                        &serde_json::json!(if filtered { Some("`B` > 10") } else { None })
                    );
                }

                http::Response::builder()
                    .status(200)
                    .body(response_body)
                    .unwrap()
            } else {
                panic!("Unexpected request path: {}", request.url().path());
            }
        });

        let mut update = table.update().column("a", "a + 1").column("b", "b - 1");
        if filtered {
            update = update.only_if(r#""B" > 10"#);
        }
        let result = table.base_table().update(update).await.unwrap();

        assert_eq!(result.version, expected_version);
        assert_eq!(result.rows_updated, expected_rows_updated);
    }

    #[tokio::test]
    async fn test_alter_columns_rejects_missing_changes_before_request() {
        let table = Table::new_with_handler::<String>("my_table", |request| {
            panic!("Unexpected request: {}", request.url().path())
        });

        for alterations in [
            vec![ColumnAlteration::new("id".into())],
            vec![
                ColumnAlteration::new("id".into()).rename("new_id".into()),
                ColumnAlteration::new("id".into()),
            ],
        ] {
            let err = table.alter_columns(&alterations).await.unwrap_err();
            assert!(matches!(err, Error::InvalidInput { .. }), "got {err:?}");
            assert!(err.to_string().contains("path 'id'"));
        }
    }

    #[tokio::test]
    async fn test_alter_columns_rejects_unserializable_type_before_request() {
        let table = Table::new_with_handler("my_table", |_| -> http::Response<String> {
            panic!("an unserializable alteration must not reach the server")
        });
        let data_type = DataType::ListView(Arc::new(Field::new("item", DataType::Int32, true)));
        let err = table
            .alter_columns(&[ColumnAlteration::new("value".into()).cast_to(data_type)])
            .await
            .unwrap_err();
        let Error::InvalidInput { message } = err else {
            panic!("expected an invalid input error, got {err:?}");
        };
        assert!(message.contains("Cannot serialize data type for column 'value'"));
        assert!(message.contains("Unsupported type"));
    }

    #[rstest]
    #[case(true)]
    #[case(false)]
    #[tokio::test]
    async fn test_alter_columns(#[case] old_server: bool) {
        let table = Table::new_with_handler("my_table", move |request| {
            if request.url().path() == "/v1/table/my_table/alter_columns/" {
                assert_eq!(request.method(), "POST");
                assert_eq!(
                    request.headers().get("Content-Type").unwrap(),
                    JSON_CONTENT_TYPE
                );

                let body = request.body().unwrap().as_bytes().unwrap();
                let body = std::str::from_utf8(body).unwrap();
                let value: serde_json::Value = serde_json::from_str(body).unwrap();
                let alterations = value.get("alterations").unwrap().as_array().unwrap();
                assert_eq!(alterations.len(), 3);

                let path = alterations[0]["path"].as_str().unwrap();
                let data_type = alterations[0]["data_type"]["type"].as_str().unwrap();
                assert_eq!(path, "b.c");
                assert_eq!(data_type, "int32");

                let path = alterations[1]["path"].as_str().unwrap();
                let nullable = alterations[1]["nullable"].as_bool().unwrap();
                let rename = alterations[1]["rename"].as_str().unwrap();
                assert_eq!(path, "x");
                assert!(nullable);
                assert_eq!(rename, "y");

                assert_eq!(
                    alterations[2],
                    json!({
                        "path": "payload",
                        "data_type": {
                            "type": "struct",
                            "fields": [
                                {"name": "text", "type": {"type": "string_view"}, "nullable": true},
                                {"name": "bytes", "type": {"type": "binary_view"}, "nullable": true},
                            ],
                        },
                    })
                );

                if old_server {
                    http::Response::builder()
                        .status(200)
                        .body("{}".to_string())
                        .unwrap()
                } else {
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 43}"#.to_string())
                        .unwrap()
                }
            } else {
                panic!("Unexpected request path: {}", request.url().path());
            }
        });

        let payload_type = DataType::Struct(
            vec![
                Field::new("text", DataType::Utf8View, true),
                Field::new("bytes", DataType::BinaryView, true),
            ]
            .into(),
        );
        let result = table
            .alter_columns(&[
                ColumnAlteration::new("b.c".into()).cast_to(DataType::Int32),
                ColumnAlteration::new("x".into())
                    .rename("y".into())
                    .set_nullable(true),
                ColumnAlteration::new("payload".into()).cast_to(payload_type),
            ])
            .await
            .unwrap();

        assert_eq!(result.version, if old_server { 0 } else { 43 });
    }

    #[rstest]
    #[case(true)]
    #[case(false)]
    #[tokio::test]
    async fn test_merge_insert(#[case] old_server: bool) {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let data: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            [Ok(batch.clone())],
            batch.schema(),
        ));

        let table = Table::new_with_handler("my_table", move |request| {
            if request.url().path().ends_with("/describe/") {
                return http::Response::builder()
                    .status(200)
                    .body(r#"{"version": 1, "schema": {"fields": []}}"#)
                    .unwrap();
            }
            if request.url().path() == "/v1/table/my_table/merge_insert/" {
                assert_eq!(request.method(), "POST");

                let params = request.url().query_pairs().collect::<HashMap<_, _>>();
                assert_eq!(params["on"], "some_col");
                assert_eq!(params["when_matched_update_all"], "true");
                assert_eq!(params["when_not_matched_insert_all"], "false");
                assert_eq!(params["when_not_matched_by_source_delete"], "false");
                assert_eq!(params["when_matched_update_all_filt"], "target.`A` > 0");
                assert!(!params.contains_key("when_not_matched_by_source_delete_filt"));
                assert!(!params.contains_key("use_index"));

                if old_server {
                    http::Response::builder().status(200).body("{}").unwrap()
                } else {
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 43, "num_deleted_rows": 0, "num_inserted_rows": 3, "num_updated_rows": 0}"#)
                        .unwrap()
                }
            } else {
                panic!("Unexpected request path: {}", request.url().path());
            }
        });

        let mut merge = table.merge_insert(&["some_col"]);
        merge.when_matched_update_all(Some(r#"target."A" > 0"#.into()));
        let result = table
            .base_table()
            .merge_insert(merge, Box::new(RecordBatchReaderScannable::new(data)))
            .await
            .unwrap();

        assert_eq!(result.version, if old_server { 0 } else { 43 });
        if !old_server {
            assert_eq!(result.num_deleted_rows, 0);
            assert_eq!(result.num_inserted_rows, 3);
            assert_eq!(result.num_updated_rows, 0);
        }
    }

    #[rstest]
    #[case::sql(false, false)]
    #[case::expr_update(true, false)]
    #[case::expr_delete(false, true)]
    #[case::expr_both(true, true)]
    #[tokio::test]
    async fn test_merge_insert_filter_expressions(
        #[case] update_expr: bool,
        #[case] delete_expr: bool,
    ) {
        use datafusion_expr::{col, lit};

        let batch = record_batch!(("id", Int32, [0, 1]), ("v", Int32, [100, 110])).unwrap();
        let data: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            [Ok(batch.clone())],
            batch.schema(),
        ));

        let table = Table::new_with_handler("my_table", move |request| {
            if request.url().path().ends_with("/describe/") {
                return http::Response::builder()
                    .status(200)
                    .body(r#"{"version": 1, "schema": {"fields": []}}"#)
                    .unwrap();
            }
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/merge_insert/");
            let params = request.url().query_pairs().collect::<HashMap<_, _>>();
            assert_eq!(params["on"], "id");
            assert_eq!(params["when_matched_update_all"], "true");
            assert_eq!(params["when_not_matched_insert_all"], "false");
            assert_eq!(params["when_not_matched_by_source_delete"], "true");
            assert_eq!(
                params["when_matched_update_all_filt"],
                if update_expr {
                    "(`target`.v < `source`.v)"
                } else {
                    "target.v < source.v"
                }
            );
            assert_eq!(
                params["when_not_matched_by_source_delete_filt"],
                if delete_expr { "(id > 3)" } else { "id > 3" }
            );
            http::Response::builder()
                .status(200)
                .body(r#"{"version": 2, "num_updated_rows": 2, "num_inserted_rows": 0, "num_deleted_rows": 2}"#)
                .unwrap()
        });

        let mut merge = table.merge_insert(&["id"]);
        if update_expr {
            merge.when_matched_update_all_expr(col("target.v").lt(col("source.v")));
        } else {
            merge.when_matched_update_all(Some("target.v < source.v".into()));
        }
        if delete_expr {
            merge.when_not_matched_by_source_delete_expr(col("id").gt(lit(3)));
        } else {
            merge.when_not_matched_by_source_delete(Some("id > 3".into()));
        }

        let result = merge.execute(data).await.unwrap();
        assert_eq!(result.version, 2);
        assert_eq!(result.num_updated_rows, 2);
        assert_eq!(result.num_inserted_rows, 0);
        assert_eq!(result.num_deleted_rows, 2);
    }

    #[rstest]
    #[case::no_batches_insert(false, false)]
    #[case::empty_batch_insert(true, false)]
    #[case::no_batches_delete(false, true)]
    #[case::empty_batch_delete(true, true)]
    #[tokio::test]
    async fn test_merge_insert_empty_source(
        #[case] has_batch: bool,
        #[case] delete_unmatched: bool,
    ) {
        let mut fields = vec![Field::new("id", DataType::Int64, false)];
        if !delete_unmatched {
            fields.extend([
                Field::new("k", DataType::Int64, false),
                Field::new(
                    "vector",
                    DataType::FixedSizeList(
                        Arc::new(Field::new("item", DataType::Float32, true)),
                        2,
                    ),
                    true,
                ),
                Field::new("s", DataType::Utf8, true),
            ]);
        }
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            HashMap::from([("source".to_string(), "empty".to_string())]),
        ));
        let batches = if has_batch {
            vec![Ok(RecordBatch::new_empty(schema.clone()))]
        } else {
            vec![]
        };
        let data: Box<dyn RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(batches, schema.clone()));
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_ref = attempts.clone();
        let num_deleted_rows = if delete_unmatched { 3 } else { 0 };

        let table = Table::new_with_handler("my_table", move |request| {
            if request.url().path().ends_with("/describe/") {
                return http::Response::builder()
                    .status(200)
                    .body(describe_response(&Schema::empty()))
                    .unwrap();
            }
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/merge_insert/");
            assert_eq!(request.headers()[CONTENT_TYPE], ARROW_STREAM_CONTENT_TYPE);
            let params = request.url().query_pairs().collect::<HashMap<_, _>>();
            assert_eq!(params["on"], "id");
            assert_eq!(
                params["when_not_matched_insert_all"],
                (!delete_unmatched).to_string()
            );
            assert_eq!(
                params["when_not_matched_by_source_delete"],
                delete_unmatched.to_string()
            );

            let body = request.body().unwrap().as_bytes().unwrap();
            let reader = StreamReader::try_new(Cursor::new(body), None).unwrap();
            assert_eq!(reader.schema(), schema);
            for batch in reader {
                assert_eq!(batch.unwrap().num_rows(), 0);
            }

            // The empty source must retain its schema when replayed after a conflict.
            if attempts_ref.fetch_add(1, Ordering::SeqCst) == 0 {
                http::Response::builder()
                    .status(409)
                    .body(String::new())
                    .unwrap()
            } else {
                http::Response::builder()
                    .status(200)
                    .body(
                        json!({
                            "version": 43,
                            "num_deleted_rows": num_deleted_rows,
                            "num_inserted_rows": 0,
                            "num_updated_rows": 0,
                        })
                        .to_string(),
                    )
                    .unwrap()
            }
        });

        let mut merge = table.merge_insert(&["id"]);
        if delete_unmatched {
            merge.when_not_matched_by_source_delete(None);
        } else {
            merge.when_not_matched_insert_all();
        }
        let result = merge.execute(data).await.unwrap();
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(result.version, 43);
        assert_eq!(result.num_deleted_rows, num_deleted_rows);
        assert_eq!(result.num_inserted_rows, 0);
        assert_eq!(result.num_updated_rows, 0);
    }

    #[tokio::test]
    async fn test_merge_insert_composite_key() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let data: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            [Ok(batch.clone())],
            batch.schema(),
        ));

        let table = Table::new_with_handler("my_table", move |request| {
            if request.url().path().ends_with("/describe/") {
                return http::Response::builder()
                    .status(200)
                    .body(r#"{"version": 1, "schema": {"fields": []}}"#)
                    .unwrap();
            }
            assert_eq!(request.url().path(), "/v1/table/my_table/merge_insert/");

            // One repeated `on` per column, in the order the caller gave them.
            let on = request
                .url()
                .query_pairs()
                .filter(|(key, _)| key == "on")
                .map(|(_, value)| value.into_owned())
                .collect::<Vec<_>>();
            assert_eq!(on, vec!["shard_key".to_string(), "id".to_string()]);

            let params = request.url().query_pairs().collect::<HashMap<_, _>>();
            assert_eq!(params["when_matched_update_all"], "true");
            assert_eq!(params["when_not_matched_insert_all"], "true");

            http::Response::builder()
                .status(200)
                .body(r#"{"version": 43, "num_deleted_rows": 0, "num_inserted_rows": 3, "num_updated_rows": 0}"#)
                .unwrap()
        });

        let mut merge = table.merge_insert(&["shard_key", "id"]);
        merge.when_matched_update_all(None);
        merge.when_not_matched_insert_all();
        let result = table
            .base_table()
            .merge_insert(merge, Box::new(RecordBatchReaderScannable::new(data)))
            .await
            .unwrap();

        assert_eq!(result.num_inserted_rows, 3);
    }

    #[tokio::test]
    async fn test_merge_insert_rejects_repeated_on_column() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();
        let data: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            [Ok(batch.clone())],
            batch.schema(),
        ));

        let table = Table::new_with_handler::<&str>("my_table", |request| {
            panic!("Unexpected request: {}", request.url());
        });

        let merge = table.merge_insert(&["id", "id"]);
        let err = table
            .base_table()
            .merge_insert(merge, Box::new(RecordBatchReaderScannable::new(data)))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("'id' is repeated")),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn test_merge_insert_retries_on_409() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let data: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            [Ok(batch.clone())],
            batch.schema(),
        ));

        // Default parameters
        let table = Table::new_with_handler("my_table", |request| {
            if request.url().path().ends_with("/describe/") {
                return http::Response::builder()
                    .status(200)
                    .body(r#"{"version": 1, "schema": {"fields": []}}"#)
                    .unwrap();
            }
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/merge_insert/");

            let params = request.url().query_pairs().collect::<HashMap<_, _>>();
            assert_eq!(params["on"], "some_col");
            assert_eq!(params["when_matched_update_all"], "false");
            assert_eq!(params["when_not_matched_insert_all"], "false");
            assert_eq!(params["when_not_matched_by_source_delete"], "false");
            assert!(!params.contains_key("when_matched_update_all_filt"));
            assert!(!params.contains_key("when_not_matched_by_source_delete_filt"));

            http::Response::builder().status(409).body("").unwrap()
        });

        let e = table
            .merge_insert(&["some_col"])
            .execute(data)
            .await
            .unwrap_err();
        assert!(e.to_string().contains("Hit retry limit"));
    }

    #[tokio::test]
    async fn test_merge_insert_casts_and_validates_json_columns() {
        use arrow_array::LargeBinaryArray;
        use lance_arrow::ARROW_EXT_NAME_KEY;
        use lance_arrow::json::{ARROW_JSON_EXT_NAME, json_field};

        let table_schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            json_field("payload", true),
        ]);
        let describe_body = describe_response(&table_schema);

        // 1. Plain Utf8 JSON strings must be labelled as arrow.json in the IPC body.
        let (sender, receiver) = std::sync::mpsc::channel();
        let describe_body_c = describe_body.clone();
        let table = Table::new_with_handler("my_table", move |mut request| {
            match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_body_c.clone())
                    .unwrap(),
                "/v1/table/my_table/merge_insert/" => {
                    let mut body_out = reqwest::Body::from(Vec::new());
                    std::mem::swap(request.body_mut().as_mut().unwrap(), &mut body_out);
                    sender.send(body_out).unwrap();
                    http::Response::builder()
                        .status(200)
                        .body(
                            r#"{"version": 2, "num_deleted_rows": 0, "num_inserted_rows": 1, "num_updated_rows": 0}"#
                                .to_string(),
                        )
                        .unwrap()
                }
                path => panic!("Unexpected request path: {path}"),
            }
        });

        let json_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("payload", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(StringArray::from(vec![Some(r#"{"a":1}"#)])),
            ],
        )
        .unwrap();
        let json_reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            [Ok(json_batch.clone())],
            json_batch.schema(),
        ));

        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        merge.execute(json_reader).await.unwrap();

        let body = collect_body(receiver.recv().unwrap()).await;
        let mut reader =
            arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(body), None).unwrap();
        let sent_batch = reader.next().unwrap().unwrap();
        let sent_schema = sent_batch.schema();
        let payload_field = sent_schema.field_with_name("payload").unwrap();
        assert_eq!(
            payload_field
                .metadata()
                .get(ARROW_EXT_NAME_KEY)
                .map(String::as_str),
            Some(ARROW_JSON_EXT_NAME),
            "expected remote merge_insert to label Utf8 JSON input with arrow.json"
        );

        // 2. Unlabelled LargeBinary for a lance.json column must be rejected client-side
        // before sending a merge_insert HTTP request.
        let reject_table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_body.clone())
                    .unwrap(),
                path => panic!("must not send merge_insert for invalid JSON input: {path}"),
            });

        let bad_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("payload", DataType::LargeBinary, true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(LargeBinaryArray::from(vec![Some(b"raw".as_slice())])),
            ],
        )
        .unwrap();
        let bad_reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            [Ok(bad_batch.clone())],
            bad_batch.schema(),
        ));

        let mut merge = reject_table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let err = merge.execute(bad_reader).await.unwrap_err();
        assert!(
            matches!(err, Error::InvalidInput { .. }),
            "expected InvalidInput for unlabelled LargeBinary JSON input, got {err:?}"
        );
    }

    #[rstest]
    #[case(true)]
    #[case(false)]
    #[tokio::test]
    async fn test_delete(#[case] old_server: bool) {
        let table = Table::new_with_handler("my_table", move |request| {
            if request.url().path() == "/v1/table/my_table/delete/" {
                assert_eq!(request.method(), "POST");
                assert_eq!(
                    request.headers().get("Content-Type").unwrap(),
                    JSON_CONTENT_TYPE
                );

                let body = request.body().unwrap().as_bytes().unwrap();
                let body: serde_json::Value = serde_json::from_slice(body).unwrap();
                let predicate = body.get("predicate").unwrap().as_str().unwrap();
                assert_eq!(predicate, "`ID` in (1, 2, 3)");

                if old_server {
                    http::Response::builder()
                        .status(200)
                        .body("{}".to_string())
                        .unwrap()
                } else {
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 43}"#.to_string())
                        .unwrap()
                }
            } else {
                panic!("Unexpected request path: {}", request.url().path());
            }
        });

        let result = table
            .base_table()
            .delete(Predicate::String(r#""ID" in (1, 2, 3)"#))
            .await
            .unwrap();
        assert_eq!(result.version, if old_server { 0 } else { 43 });
    }

    #[tokio::test]
    async fn test_delete_expr() {
        use datafusion_expr::{col, lit};

        let table = Table::new_with_handler("my_table", move |request| {
            if request.url().path() == "/v1/table/my_table/delete/" {
                assert_eq!(request.method(), "POST");

                let body = request.body().unwrap().as_bytes().unwrap();
                let body: serde_json::Value = serde_json::from_slice(body).unwrap();
                assert!(body.get("predicate").unwrap().is_string());

                http::Response::builder()
                    .status(200)
                    .body(r#"{"num_deleted_rows": 4, "version": 2}"#)
                    .unwrap()
            } else {
                panic!("Unexpected request path: {}", request.url().path());
            }
        });

        let expr = col("id").gt(lit(5));
        let result = table.delete(&expr).await.unwrap();
        assert_eq!(result.num_deleted_rows, 4);
        assert_eq!(result.version, 2);
    }

    #[rstest]
    #[case(true)]
    #[case(false)]
    #[tokio::test]
    async fn test_drop_columns(#[case] old_server: bool) {
        let table = Table::new_with_handler("my_table", move |request| {
            if request.url().path() == "/v1/table/my_table/drop_columns/" {
                assert_eq!(request.method(), "POST");
                assert_eq!(
                    request.headers().get("Content-Type").unwrap(),
                    JSON_CONTENT_TYPE
                );

                let body = request.body().unwrap().as_bytes().unwrap();
                let body = std::str::from_utf8(body).unwrap();
                let value: serde_json::Value = serde_json::from_str(body).unwrap();
                let columns = value.get("columns").unwrap().as_array().unwrap();
                assert!(columns.len() == 2);

                let col1 = columns[0].as_str().unwrap();
                let col2 = columns[1].as_str().unwrap();
                assert_eq!(col1, "a");
                assert_eq!(col2, "b");

                if old_server {
                    http::Response::builder().status(200).body("{}").unwrap()
                } else {
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 43}"#)
                        .unwrap()
                }
            } else {
                panic!("Unexpected request path: {}", request.url().path());
            }
        });

        let result = table.drop_columns(&["a", "b"]).await.unwrap();
        assert_eq!(result.version, if old_server { 0 } else { 43 });
    }

    #[tokio::test]
    async fn test_query_scan_in_order_true_is_not_supported() {
        let table = Table::new_with_handler::<&str>("my_table", |_| {
            panic!("scan_in_order(true) must fail before sending a request")
        });

        let err = table
            .query()
            .scan_in_order(true)
            .execute()
            .await
            .err()
            .expect("remote scans cannot guarantee manifest order");
        assert!(
            matches!(&err, Error::NotSupported { message }
                if message.contains("scan_in_order(true)")
                    && message.contains("Enterprise tables")),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn test_query_use_scalar_index_false_is_not_supported() {
        let table = Table::new_with_handler::<&str>("my_table", |_| {
            panic!("use_scalar_index(false) must fail before sending a request")
        });

        for err in [
            table
                .query()
                .only_if("id > 1")
                .use_scalar_index(false)
                .execute()
                .await
                .err(),
            table
                .query()
                .nearest_to(&[1.0_f32, 2.0])
                .unwrap()
                .use_scalar_index(false)
                .execute()
                .await
                .err(),
        ] {
            let err = err.expect("Enterprise tables cannot honor use_scalar_index(false)");
            assert!(
                matches!(&err, Error::NotSupported { message }
                    if message.contains("use_scalar_index(false)")
                        && message.contains("Enterprise")),
                "unexpected error: {err}"
            );
        }
    }

    #[tokio::test]
    async fn test_remote_scan_memory_options_cold_schema_zero_requests() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let request_count = Arc::new(AtomicUsize::new(0));
        let counter = request_count.clone();
        let table = Table::new_with_handler::<&str>("cold_schema_table", move |req| {
            counter.fetch_add(1, Ordering::SeqCst);
            panic!(
                "scan memory options must reject before any HTTP request (saw {})",
                req.url().path()
            )
        });

        let opts = QueryExecutionOptions {
            io_buffer_size: Some(4 * 1024 * 1024),
            ..Default::default()
        };

        // Plain query paths
        for err in [
            table
                .query()
                .execute_with_options(opts.clone())
                .await
                .err()
                .expect("remote query execute must reject"),
            table
                .query()
                .create_plan(opts.clone())
                .await
                .expect_err("remote query create_plan must reject"),
            table
                .query()
                .analyze_plan_with_options(opts.clone())
                .await
                .expect_err("remote query analyze_plan must reject"),
            table
                .query()
                .explain_plan_with_options(false, opts.clone())
                .await
                .expect_err("remote query explain_plan_with_options must reject"),
            table
                .query()
                .output_schema_with_options(opts.clone())
                .await
                .expect_err("remote query output_schema_with_options must reject"),
        ] {
            assert!(
                matches!(&err, Error::NotSupported { message } if message.contains("remote")),
                "unexpected error: {err}"
            );
        }
        assert_eq!(request_count.load(Ordering::SeqCst), 0);

        // Cold-schema TakeQuery with default Select::All: analyze_plan_with_options
        let before = request_count.load(Ordering::SeqCst);
        let err = table
            .take_offsets(vec![0])
            .analyze_plan_with_options(opts.clone())
            .await
            .expect_err("remote take_offsets analyze_plan_with_options must reject");
        assert!(
            matches!(&err, Error::NotSupported { message } if message.contains("remote")),
            "unexpected take analyze error: {err}"
        );
        assert_eq!(request_count.load(Ordering::SeqCst) - before, 0);

        // Cold-schema TakeQuery with default Select::All: explain_plan_with_options
        let before = request_count.load(Ordering::SeqCst);
        let err = table
            .take_offsets(vec![0])
            .explain_plan_with_options(false, opts.clone())
            .await
            .expect_err("remote take_offsets explain_plan_with_options must reject");
        assert!(
            matches!(&err, Error::NotSupported { message } if message.contains("remote")),
            "unexpected take explain error: {err}"
        );
        assert_eq!(request_count.load(Ordering::SeqCst) - before, 0);

        // Cold-schema TakeQuery with default Select::All: execute_with_options & create_plan
        let before = request_count.load(Ordering::SeqCst);
        let err = table
            .take_offsets(vec![0])
            .execute_with_options(opts.clone())
            .await
            .err()
            .expect("remote take_offsets execute must reject");
        assert!(
            matches!(&err, Error::NotSupported { message } if message.contains("remote")),
            "unexpected take execute error: {err}"
        );
        assert_eq!(request_count.load(Ordering::SeqCst) - before, 0);

        // Cold-schema HybridQuery execute_with_options
        let before = request_count.load(Ordering::SeqCst);
        let err = table
            .query()
            .full_text_search(lance_index::scalar::FullTextSearchQuery::new(
                "hello".to_string(),
            ))
            .nearest_to(&[0.0f32, 1.0])
            .unwrap()
            .execute_with_options(opts)
            .await
            .err()
            .expect("remote hybrid execute must reject");
        assert!(
            matches!(&err, Error::NotSupported { message } if message.contains("remote")),
            "unexpected hybrid execute error: {err}"
        );
        assert_eq!(request_count.load(Ordering::SeqCst) - before, 0);
    }

    #[tokio::test]
    async fn test_fast_search_extension_rest_scan() {
        use crate::query::fast_search::FastSearchExt;

        let bodies = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = bodies.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/query/");
            seen.lock().unwrap().push(request_body_json(&request));
            let batch = RecordBatch::try_from_iter([(
                "id",
                Arc::new(Int32Array::from(vec![1])) as arrow_array::ArrayRef,
            )])
            .unwrap();
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(write_ipc_file(&batch))
                .unwrap()
        });

        let query = table.query().limit(3);
        let mut expected = Vec::new();
        for (query, enabled) in [
            (query.clone(), None),
            (query.clone().fast_search(), Some(true)),
            (query.clone().with_fast_search(true), Some(true)),
            (query.clone().with_fast_search(false), Some(false)),
            (
                query.clone().fast_search().with_fast_search(false),
                Some(false),
            ),
            (query.with_fast_search(false).fast_search(), Some(true)),
        ] {
            query
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let mut body = json!({"k": 3, "prefilter": true, "vector": [], "version": null});
            if let Some(enabled) = enabled {
                body["fast_search"] = json!(enabled);
            }
            expected.push(body);
        }
        assert_eq!(*bodies.lock().unwrap(), expected);
    }

    #[tokio::test]
    async fn test_fast_search_extension_rest_hybrid() {
        use arrow_array::{Float32Array, UInt64Array};

        use crate::query::fast_search::FastSearchExt;

        let bodies = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = bodies.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/query/");
            let body = request_body_json(&request);
            let score_column = if body.get("full_text_query").is_some() {
                "_score"
            } else {
                "_distance"
            };
            seen.lock().unwrap().push(body);
            let batch = RecordBatch::try_from_iter([
                (
                    "id",
                    Arc::new(StringArray::from(vec!["a"])) as arrow_array::ArrayRef,
                ),
                (
                    "_rowid",
                    Arc::new(UInt64Array::from(vec![1])) as arrow_array::ArrayRef,
                ),
                (
                    score_column,
                    Arc::new(Float32Array::from(vec![1.0])) as arrow_array::ArrayRef,
                ),
            ])
            .unwrap();
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(write_ipc_file(&batch))
                .unwrap()
        });

        let query = table
            .query()
            .limit(3)
            .with_fast_search(false)
            .full_text_search(FullTextSearchQuery::new("puppy".to_string()))
            .nearest_to(vec![1.0, 2.0])
            .unwrap()
            .bypass_vector_index();
        for (query, enabled) in [
            (query.clone(), false),
            (query.clone().fast_search().with_fast_search(false), false),
            (query.with_fast_search(true), true),
        ] {
            query
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let mut actual = std::mem::take(&mut *bodies.lock().unwrap());
            actual.sort_by_key(|body| body.get("full_text_query").is_none());
            assert_eq!(
                actual,
                [
                    json!({
                        "k": 50, "prefilter": true, "vector": [], "version": null,
                        "fast_search": enabled, "with_row_id": true,
                        "full_text_query": {"columns": [], "query": "puppy"},
                    }),
                    json!({
                        "k": 50, "prefilter": true, "vector": [1.0, 2.0], "version": null,
                        "fast_search": enabled, "with_row_id": true, "bypass_vector_index": true,
                        "lower_bound": null, "upper_bound": null, "ef": null, "refine_factor": null,
                    }),
                ]
            );
        }
    }

    #[tokio::test]
    async fn test_query_plain() {
        let expected_data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let expected_data_ref = expected_data.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/query/");
            assert_eq!(
                request.headers().get("Content-Type").unwrap(),
                JSON_CONTENT_TYPE
            );

            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            let expected_body = serde_json::json!({
                "filter": "`A` > 0",
                "k": isize::MAX as usize,
                "prefilter": true,
                "vector": [], // Empty vector means no vector query.
                "version": null,
            });
            assert_eq!(body, expected_body);

            let response_body = write_ipc_file(&expected_data_ref);
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(response_body)
                .unwrap()
        });

        let query = AnyQuery::Query(QueryRequest {
            filter: Some(QueryFilter::Sql(r#""A" > 0"#.into())),
            ..Default::default()
        });
        let data = table
            .base_table()
            .query(&query, Default::default())
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;
        assert_eq!(data.len(), 1);
        assert_eq!(data[0].as_ref().unwrap(), &expected_data);
    }

    fn schema_describe_response(schema: &Schema) -> http::Response<String> {
        let json_schema = JsonSchema::try_from(schema).unwrap();
        http::Response::builder()
            .status(200)
            .body(serde_json::json!({ "version": 1, "schema": json_schema }).to_string())
            .unwrap()
    }

    fn blob_describe_response() -> http::Response<String> {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            crate::blob("image", true),
            Field::new("caption", DataType::Utf8, true),
            crate::blob("thumbnail", true),
        ]);
        schema_describe_response(&schema)
    }

    #[tokio::test]
    async fn test_adapter_construction_only_describes_blob_schema() {
        use datafusion_catalog::TableProvider;

        let requests = Arc::new(AtomicUsize::new(0));
        let observed = requests.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            observed.fetch_add(1, Ordering::SeqCst);
            assert_eq!(request.url().path(), "/v1/table/my_table/describe/");
            blob_describe_response()
        });

        let adapter =
            crate::table::datafusion::BaseTableAdapter::try_new(table.base_table().clone())
                .await
                .unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        let schema = adapter.schema();
        let DataType::Struct(fields) = schema.field_with_name("image").unwrap().data_type() else {
            panic!("expected a blob descriptor");
        };
        assert!(fields.find("size").unwrap().1.is_nullable());
        assert!(fields.find("data").is_none());
    }

    #[tokio::test]
    async fn test_adapter_blob_read_schema_matches_remote_scan() {
        use datafusion::prelude::SessionContext;
        use datafusion_catalog::TableProvider;
        use lance_core::datatypes::Projection;

        let write_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            crate::blob("image", true),
        ]);
        let read_schema = Arc::new(
            Projection::full(Arc::new(LanceSchema::try_from(&write_schema).unwrap()))
                .to_arrow_schema(),
        );
        let descriptor = arrow_array::new_null_array(read_schema.field(1).data_type(), 2);
        let response = RecordBatch::try_new(
            read_schema,
            vec![Arc::new(Int64Array::from(vec![1, 2])), descriptor],
        )
        .unwrap();
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    schema_describe_response(&write_schema).map(String::into_bytes)
                }
                "/v1/table/my_table/query/" => {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    let columns = body["columns"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|column| {
                            response
                                .schema()
                                .index_of(column.as_str().unwrap())
                                .unwrap()
                        })
                        .collect::<Vec<_>>();
                    http::Response::builder()
                        .status(200)
                        .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                        .body(write_ipc_file(&response.project(&columns).unwrap()))
                        .unwrap()
                }
                path => panic!("unexpected request: {path}"),
            });
        let adapter =
            crate::table::datafusion::BaseTableAdapter::try_new(table.base_table().clone())
                .await
                .unwrap();
        let ctx = SessionContext::new();
        let plan = adapter.scan(&ctx.state(), None, &[], None).await.unwrap();
        assert_eq!(plan.schema(), adapter.schema());
        let batches = datafusion_physical_plan::collect(plan, ctx.task_ctx())
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        assert!(
            batches
                .iter()
                .all(|batch| batch.schema() == adapter.schema())
        );
        let adapter = adapter.with_blob_schema(crate::table::datafusion::BlobSchema::Write);
        let plan = adapter
            .scan(&ctx.state(), Some(&vec![0]), &[], None)
            .await
            .unwrap();
        let expected = Arc::new(adapter.schema().project(&[0]).unwrap());
        assert_eq!(plan.schema(), expected);
        let batches = datafusion_physical_plan::collect(plan, ctx.task_ctx())
            .await
            .unwrap();
        assert!(batches.iter().all(|batch| batch.schema() == expected));
    }

    #[tokio::test]
    async fn test_adapter_write_scan_checks_metadata_and_nullability() {
        use crate::table::datafusion::{BaseTableAdapter, BlobSchema};
        use datafusion::prelude::SessionContext;
        use datafusion_catalog::TableProvider;

        let declared = Field::new("id", DataType::Int64, false)
            .with_metadata(HashMap::from([("meaning".into(), "identifier".into())]));
        for returned in [
            declared.clone(),
            declared.clone().with_nullable(true),
            declared.clone().with_metadata(HashMap::new()),
        ] {
            let matches = returned == declared;
            let write_schema = Schema::new(vec![declared.clone()]);
            let response = RecordBatch::try_new(
                Arc::new(Schema::new(vec![returned])),
                vec![Arc::new(Int64Array::from(vec![1]))],
            )
            .unwrap();
            let table =
                Table::new_with_handler("my_table", move |request| match request.url().path() {
                    "/v1/table/my_table/describe/" => {
                        schema_describe_response(&write_schema).map(String::into_bytes)
                    }
                    "/v1/table/my_table/query/" => http::Response::builder()
                        .status(200)
                        .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                        .body(write_ipc_file(&response))
                        .unwrap(),
                    path => panic!("unexpected request: {path}"),
                });
            let adapter = BaseTableAdapter::try_new(table.base_table().clone())
                .await
                .unwrap()
                .with_blob_schema(BlobSchema::Write);
            let ctx = SessionContext::new();
            let result = adapter.scan(&ctx.state(), None, &[], None).await;
            if matches {
                let plan = result.unwrap();
                assert_eq!(plan.schema(), adapter.schema());
                let batches = datafusion_physical_plan::collect(plan, ctx.task_ctx())
                    .await
                    .unwrap();
                assert_eq!(batches[0].schema(), adapter.schema());
            } else {
                let error = result.unwrap_err();
                assert!(
                    error.to_string().contains("Scan schema mismatch"),
                    "{error}"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_adapter_blob_write_sql_remote_payload_round_trip() {
        use crate::table::datafusion::{BaseTableAdapter, BlobSchema};
        use datafusion::prelude::SessionContext;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            crate::blob("image", true),
        ]));
        let described_schema = schema.clone();
        let (sender, receiver) = std::sync::mpsc::channel();
        let table =
            Table::new_with_handler("my_table", move |mut request| match request.url().path() {
                "/v1/table/my_table/describe/" => schema_describe_response(&described_schema),
                "/v1/table/my_table/insert/" => {
                    let body = request.body_mut().take().unwrap();
                    sender.send(body).unwrap();
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 2}"#.to_string())
                        .unwrap()
                }
                path => panic!("unexpected request: {path}"),
            });
        let adapter = BaseTableAdapter::try_new(table.base_table().clone())
            .await
            .unwrap()
            .with_blob_schema(BlobSchema::Write);
        let ctx = SessionContext::new();
        ctx.register_table("docs", Arc::new(adapter)).unwrap();

        // Persist the exact Arrow stream sent to the mocked remote endpoint to
        // a real native sink, then check storage bytes independently of schemas.
        let tmp = tempfile::tempdir().unwrap();
        let db = crate::connect(tmp.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let sink = db
            .create_empty_table("sink", schema)
            .execute()
            .await
            .unwrap();
        for query in [
            "INSERT INTO docs SELECT 1, named_struct('data', X'6869', 'uri', NULL)",
            "INSERT INTO docs VALUES (2, NULL)",
            "INSERT INTO docs (id) VALUES (3)",
            "INSERT INTO docs SELECT 4, named_struct('data', X'', 'uri', NULL)",
        ] {
            ctx.sql(query).await.unwrap().collect().await.unwrap();
            let body = collect_body(receiver.recv().unwrap()).await;
            let reader = StreamReader::try_new(Cursor::new(body), None).unwrap();
            for batch in reader {
                sink.add(batch.unwrap()).execute().await.unwrap();
            }
        }
        let batches = sink
            .query()
            .with_row_id()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let row_ids = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("_rowid")
                    .unwrap()
                    .as_primitive::<arrow_array::types::UInt64Type>()
                    .values()
                    .iter()
                    .copied()
            })
            .collect::<Vec<_>>();
        let actual = sink.fetch_blobs("image", &row_ids).await.unwrap();
        assert_eq!(
            actual,
            LargeBinaryArray::from(vec![
                Some(b"hi".as_slice()),
                None,
                None,
                Some(b"".as_slice())
            ])
        );
    }

    #[rstest]
    #[case(semver::Version::new(0, 1, 0))]
    #[case(semver::Version::new(0, 5, 0))]
    #[tokio::test]
    async fn test_blob_columns_read_the_schema_on_any_server_version(
        #[case] version: semver::Version,
    ) {
        let table = Table::new_with_handler_version("my_table", version, |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/describe/");
            blob_describe_response()
        });

        let columns = table.blob_columns().await.unwrap();
        assert_eq!(columns, vec!["image".to_string(), "thumbnail".to_string()]);
    }

    #[tokio::test]
    async fn test_list_blob_paths_are_not_advertised_or_fetchable() {
        let schema = Schema::new(vec![
            crate::blob("thumbnail", true),
            Field::new(
                "imgs",
                DataType::List(Arc::new(crate::blob("item", true))),
                true,
            ),
        ]);
        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 5, 0),
            move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => schema_describe_response(&schema),
                "/v1/table/my_table/fetch_blobs/" | "/v1/table/my_table/query/" => {
                    http::Response::builder()
                        .status(400)
                        .body("Invalid input, column 'imgs' is not a blob column".to_string())
                        .unwrap()
                }
                path if path.starts_with("/v1/table/my_table/blob/") => http::Response::builder()
                    .status(400)
                    .body("Invalid input, column 'imgs' is not a blob column".to_string())
                    .unwrap(),
                path => panic!("unexpected request: {path}"),
            },
        );

        assert_eq!(table.blob_columns().await.unwrap(), vec!["thumbnail"]);
        for column in ["imgs", "imgs.item"] {
            let err = table.fetch_blobs(column, &[10]).await.unwrap_err();
            assert!(
                err.to_string()
                    .contains("blobs inside lists cannot be fetched")
            );
            let err = table.fetch_blob_files(column, &[10]).await.unwrap_err();
            assert!(
                err.to_string()
                    .contains("blobs inside lists cannot be fetched")
            );
            let err = table
                .fetch_blob_ranges(column, [crate::blob::BlobRangeRequest::new(10, 0, 1)])
                .await
                .unwrap_err();
            assert!(
                err.to_string()
                    .contains("blobs inside lists cannot be fetched")
            );
        }
    }

    #[tokio::test]
    async fn test_fetch_blob_files_explains_uncached_list_descriptors() {
        let list_field = Field::new(
            "imgs",
            DataType::List(Arc::new(crate::blob("item", true))),
            true,
        );
        let schema = Schema::new(vec![list_field.clone()]);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                list_field.clone(),
                Field::new(lance::dataset::ROW_ID, DataType::UInt64, false),
            ])),
            vec![
                arrow_array::new_null_array(list_field.data_type(), 1),
                Arc::new(arrow_array::UInt64Array::from(vec![10])),
            ],
        )
        .unwrap();
        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 5, 0),
            move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    schema_describe_response(&schema).map(|body| body.into_bytes())
                }
                "/v1/table/my_table/blob_locations/" => http::Response::builder()
                    .status(404)
                    .body(Vec::new())
                    .unwrap(),
                "/v1/table/my_table/query/" => http::Response::builder()
                    .status(200)
                    .header(CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE)
                    .header(VERSION_HEADER, "1")
                    .body(write_ipc_stream_uncompressed(&batch))
                    .unwrap(),
                path => panic!("unexpected request: {path}"),
            },
        );

        let error = table.fetch_blob_files("imgs", &[10]).await.unwrap_err();
        assert!(matches!(error, Error::InvalidInput { .. }));
        assert!(
            error
                .to_string()
                .contains("blobs inside lists cannot be fetched")
        );
    }

    #[tokio::test]
    async fn test_fetch_blobs_decodes_null_aligned_bytes() {
        let mut builder = LargeBinaryBuilder::new();
        builder.append_value(b"alpha");
        builder.append_null();
        builder.append_value(b"gamma");
        let blobs = builder.finish();
        let expected = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "image",
                DataType::LargeBinary,
                true,
            )])),
            vec![Arc::new(blobs)],
        )
        .unwrap();
        let expected_ref = expected.clone();

        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 5, 0),
            move |request| {
                assert_eq!(request.method(), "POST");
                assert_eq!(request.url().path(), "/v1/table/my_table/fetch_blobs/");
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                assert_eq!(body["column"], "image");
                assert_eq!(body["row_ids"], serde_json::json!([10, 20, 30]));

                http::Response::builder()
                    .status(200)
                    .header(CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE)
                    .body(write_ipc_stream_uncompressed(&expected_ref))
                    .unwrap()
            },
        );

        let blobs = table.fetch_blobs("image", &[10, 20, 30]).await.unwrap();
        assert_eq!(blobs.len(), 3);
        assert_eq!(blobs.value(0), b"alpha");
        assert!(blobs.is_null(1));
        assert_eq!(blobs.value(2), b"gamma");
    }

    #[tokio::test]
    async fn test_fetch_blobs_concatenates_multiple_batches() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "image",
            DataType::LargeBinary,
            true,
        )]));

        let mut first_builder = LargeBinaryBuilder::new();
        first_builder.append_value(b"alpha");
        first_builder.append_null();
        let first_batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(first_builder.finish())]).unwrap();

        let mut second_builder = LargeBinaryBuilder::new();
        second_builder.append_value(b"gamma");
        let second_batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(second_builder.finish())]).unwrap();

        let mut body = Vec::new();
        {
            let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut body, &schema).unwrap();
            writer.write(&first_batch).unwrap();
            writer.write(&second_batch).unwrap();
            writer.finish().unwrap();
        }

        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 5, 0),
            move |request| {
                assert_eq!(request.url().path(), "/v1/table/my_table/fetch_blobs/");
                http::Response::builder()
                    .status(200)
                    .header(CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE)
                    .body(body.clone())
                    .unwrap()
            },
        );

        let blobs = table.fetch_blobs("image", &[10, 20, 30]).await.unwrap();
        assert_eq!(blobs.len(), 3);
        assert_eq!(blobs.value(0), b"alpha");
        assert!(blobs.is_null(1));
        assert_eq!(blobs.value(2), b"gamma");
    }

    #[tokio::test]
    async fn test_fetch_blobs_splits_row_ids_at_one_version_and_preserves_order() {
        let request_sizes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = request_sizes.clone();
        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 5, 0),
            move |request| {
                if request.url().path() == "/v1/table/my_table/describe/" {
                    return http::Response::builder()
                        .status(200)
                        .body(br#"{"version":7,"schema":{"fields":[]}}"#.to_vec())
                        .unwrap();
                }
                assert_eq!(request.url().path(), "/v1/table/my_table/fetch_blobs/");
                let body = request_body_json(&request);
                assert_eq!(body["version"], 7);
                let ids = body["row_ids"].as_array().unwrap();
                seen.lock().unwrap().push(ids.len());
                if ids.len() > 1024 {
                    return http::Response::builder()
                        .status(400)
                        .body(b"fetch_blobs accepts at most 1024 row IDs".to_vec())
                        .unwrap();
                }
                let mut builder = LargeBinaryBuilder::new();
                for id in ids {
                    let id = id.as_u64().unwrap();
                    if id == 1023 {
                        builder.append_null();
                    } else {
                        builder.append_value(id.to_string().as_bytes());
                    }
                }
                let batch = RecordBatch::try_new(
                    Arc::new(Schema::new(vec![Field::new(
                        "image",
                        DataType::LargeBinary,
                        true,
                    )])),
                    vec![Arc::new(builder.finish())],
                )
                .unwrap();
                http::Response::builder()
                    .status(200)
                    .header(CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE)
                    .body(write_ipc_stream_uncompressed(&batch))
                    .unwrap()
            },
        );

        let ids: Vec<u64> = (0..1024).chain([42]).collect();
        let blobs = table.fetch_blobs("image", &ids).await.unwrap();
        assert_eq!(blobs.len(), 1025);
        assert_eq!(blobs.value(0), b"0");
        assert_eq!(blobs.value(1022), b"1022");
        assert!(blobs.is_null(1023));
        assert_eq!(blobs.value(1024), b"42");
        assert_eq!(request_sizes.lock().unwrap().as_slice(), &[1024, 1]);
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    #[tokio::test]
    async fn test_fetch_blobs_splits_byte_limited_requests_and_reads_large_blob_by_range(
        #[case] guarded: bool,
    ) {
        const IDENTITY: &str =
            "v1:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        // Simulate a lower byte cap so this test exercises the same 400 response
        // without allocating 64 MiB of blob data.
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = requests.clone();
        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 5, 0),
            move |request| {
                if guarded {
                    assert_eq!(request.headers()[QUERY_SNAPSHOT_HEADER], IDENTITY);
                }
                let path = request.url().path();
                if path == "/v1/table/my_table/describe/" {
                    assert!(
                        !guarded,
                        "a later describe cannot establish the producing identity"
                    );
                    return http::Response::builder()
                        .status(200)
                        .body(br#"{"version":42,"schema":{"fields":[]}}"#.to_vec())
                        .unwrap();
                }
                if path == "/v1/table/my_table/fetch_blobs/" {
                    let body = request_body_json(&request);
                    let ids = body["row_ids"].as_array().unwrap();
                    if body["version"].is_null() {
                        // Only the initial failed request may read live latest.
                        assert_eq!(ids.len(), 5);
                    } else {
                        assert_eq!(body["version"], 42);
                    }
                    seen.lock().unwrap().push(format!("POST {}", ids.len()));
                    let mut builder = LargeBinaryBuilder::new();
                    let mut total_bytes = 0;
                    for id in ids {
                        let value: Option<&[u8]> = match id.as_u64().unwrap() {
                            10 => Some(b"aaaa"),
                            20 => Some(b"bbb"),
                            30 => None,
                            40 => Some(b"0123456789"),
                            id => panic!("unexpected row id {id}"),
                        };
                        if let Some(value) = value {
                            total_bytes += value.len();
                            builder.append_value(value);
                        } else {
                            builder.append_null();
                        }
                    }
                    if total_bytes > 6 {
                        return http::Response::builder()
                            .status(400)
                            .body(br#"{"error":"Bad request: fetch_blobs accepts at most 67108864 total blob bytes"}"#.to_vec())
                            .unwrap();
                    }
                    let batch = RecordBatch::try_new(
                        Arc::new(Schema::new(vec![Field::new(
                            "image",
                            DataType::LargeBinary,
                            true,
                        )])),
                        vec![Arc::new(builder.finish())],
                    )
                    .unwrap();
                    return http::Response::builder()
                        .status(200)
                        .header(CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE)
                        .header(QUERY_SNAPSHOT_HEADER, IDENTITY)
                        .body(write_ipc_stream_uncompressed(&batch))
                        .unwrap();
                }
                assert_eq!(path, "/v1/table/my_table/blob/image/40/bytes");
                assert!(request.url().query().unwrap().contains("version=42"));
                let range = request
                    .headers()
                    .get(reqwest::header::RANGE)
                    .unwrap()
                    .to_str()
                    .unwrap();
                seen.lock().unwrap().push(format!("GET {range}"));
                match range {
                    "bytes=0-0" => http::Response::builder()
                        .status(206)
                        .header(QUERY_SNAPSHOT_HEADER, IDENTITY)
                        .header(reqwest::header::CONTENT_RANGE, "bytes 0-0/10")
                        .header(VERSION_HEADER, "42")
                        .body(b"0".to_vec())
                        .unwrap(),
                    "bytes=0-9" => http::Response::builder()
                        .status(206)
                        .header(QUERY_SNAPSHOT_HEADER, IDENTITY)
                        .header(reqwest::header::CONTENT_RANGE, "bytes 0-9/10")
                        .body(b"0123456789".to_vec())
                        .unwrap(),
                    _ => panic!("unexpected range: {range}"),
                }
            },
        );

        let table = if guarded {
            table
                .query_snapshot_with_identity(42, IDENTITY)
                .await
                .unwrap()
        } else {
            table
        };
        let blobs = table
            .fetch_blobs("image", &[10, 20, 30, 40, 20])
            .await
            .unwrap();
        assert_eq!(blobs.len(), 5);
        assert_eq!(blobs.value(0), b"aaaa");
        assert_eq!(blobs.value(1), b"bbb");
        assert!(blobs.is_null(2));
        assert_eq!(blobs.value(3), b"0123456789");
        assert_eq!(blobs.value(4), b"bbb");
        let requests = requests.lock().unwrap();
        assert!(requests.contains(&"GET bytes=0-0".to_string()));
        assert!(requests.contains(&"GET bytes=0-9".to_string()));
    }

    #[tokio::test]
    async fn test_fetch_blobs_does_not_split_unrelated_bad_requests() {
        let requests = Arc::new(AtomicUsize::new(0));
        let seen = requests.clone();
        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 5, 0),
            move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    schema_describe_response(&Schema::new(vec![Field::new(
                        "id",
                        DataType::Int64,
                        false,
                    )]))
                    .map(|body| body.into_bytes())
                }
                "/v1/table/my_table/fetch_blobs/" => {
                    seen.fetch_add(1, Ordering::SeqCst);
                    http::Response::builder()
                        .status(400)
                        .body(b"unknown blob column".to_vec())
                        .unwrap()
                }
                path => panic!("unexpected request: {path}"),
            },
        );

        assert_fetch_blobs_http_error(
            table.fetch_blobs("missing", &[10, 20]).await.unwrap_err(),
            "unknown blob column",
        );
        assert_eq!(requests.load(Ordering::SeqCst), 1);
    }

    fn table_with_fetch_blobs_response(body: Vec<u8>) -> Table {
        table_with_fetch_blobs_content_type(Some(ARROW_STREAM_CONTENT_TYPE), body)
    }

    fn table_with_fetch_blobs_content_type(
        content_type: Option<&'static str>,
        body: Vec<u8>,
    ) -> Table {
        Table::new_with_handler_version("my_table", semver::Version::new(0, 5, 0), move |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/fetch_blobs/");
            let mut response = http::Response::builder().status(200);
            if let Some(content_type) = content_type {
                response = response.header(CONTENT_TYPE, content_type);
            }
            response.body(body.clone()).unwrap()
        })
    }

    fn one_row_blob_batch(column: &str) -> RecordBatch {
        let mut builder = LargeBinaryBuilder::new();
        builder.append_value(b"alpha");
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                column,
                DataType::LargeBinary,
                true,
            )])),
            vec![Arc::new(builder.finish())],
        )
        .unwrap()
    }

    fn one_row_blob_ipc_stream(column: &str) -> Vec<u8> {
        write_ipc_stream_uncompressed(&one_row_blob_batch(column))
    }

    #[tokio::test]
    async fn test_remote_scan_order_is_not_deterministic() {
        // A distributed scan answers in no fixed order, so callers that assign meaning
        // to row position have to sort for themselves.
        let table = Table::new_with_handler("my_table", |_| {
            http::Response::builder()
                .status(200)
                .body(Vec::new())
                .unwrap()
        });
        assert!(!table.base_table().scan_order_is_deterministic());
    }

    #[tokio::test]
    async fn test_checkout_branch_pins_without_touching_the_original() {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorder = seen.clone();
        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 5, 0),
            move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(br#"{"version": 42, "schema": {"fields": []}}"#.to_vec())
                    .unwrap(),
                "/v1/table/my_table/count_rows/" => {
                    let body = request_body_json(&request);
                    recorder.lock().unwrap().push(body["version"].clone());
                    http::Response::builder()
                        .status(200)
                        .body(b"0".to_vec())
                        .unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            },
        );

        let pinned = table.checkout_branch("main", Some(42)).await.unwrap();
        pinned.count_rows(None).await.unwrap();
        table.count_rows(None).await.unwrap();

        let seen = seen.lock().unwrap();
        assert_eq!(seen[0], 42, "the pinned handle must send its version");
        assert!(
            seen[1].is_null(),
            "the original handle must still track latest, got {:?}",
            seen[1]
        );
    }

    #[tokio::test]
    async fn test_fetch_blobs_sends_the_checked_out_version() {
        let ipc = one_row_blob_ipc_stream("image");
        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 5, 0),
            move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(br#"{"version": 42, "schema": {"fields": []}}"#.to_vec())
                    .unwrap(),
                "/v1/table/my_table/fetch_blobs/" => {
                    let body = request_body_json(&request);
                    assert_eq!(
                        body["version"], 42,
                        "blob reads must use the same snapshot as the query"
                    );
                    http::Response::builder()
                        .status(200)
                        .header(CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE)
                        .body(ipc.clone())
                        .unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            },
        );

        table.checkout(42).await.unwrap();

        assert_eq!(table.fetch_blobs("image", &[10]).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn test_fetch_blobs_sends_the_checked_out_branch() {
        use lance::dataset::refs::Ref;
        let ipc = one_row_blob_ipc_stream("image");
        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 5, 0),
            move |request| match request.url().path() {
                "/v1/table/my_table/branches/create/" => http::Response::builder()
                    .status(200)
                    .body(b"{}".to_vec())
                    .unwrap(),
                "/v1/table/my_table/fetch_blobs/" => {
                    let body = request_body_json(&request);
                    assert_eq!(body["branch"], "exp", "blob reads must stay on the branch");
                    http::Response::builder()
                        .status(200)
                        .header(CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE)
                        .body(ipc.clone())
                        .unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            },
        );

        let branch = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap();

        assert_eq!(branch.fetch_blobs("image", &[10]).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn test_fetch_blobs_sends_a_nested_column_as_a_dotted_path() {
        let ipc = one_row_blob_ipc_stream("info.blob");
        let schema = Schema::new(vec![Field::new(
            "info",
            DataType::Struct(vec![crate::blob("blob", true)].into()),
            true,
        )]);
        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 5, 0),
            move |request| {
                if request.url().path() == "/v1/table/my_table/describe/" {
                    return schema_describe_response(&schema).map(|body| body.into_bytes());
                }
                let body = request_body_json(&request);
                assert_eq!(body["column"], "info.blob");
                http::Response::builder()
                    .status(200)
                    .header(CONTENT_TYPE, ARROW_STREAM_CONTENT_TYPE)
                    .body(ipc.clone())
                    .unwrap()
            },
        );

        let blobs = table.fetch_blobs("info.blob", &[10]).await.unwrap();

        assert_eq!(blobs.value(0), b"alpha");
    }

    fn write_empty_ipc_stream(schema: &Schema) -> Vec<u8> {
        let mut body = Vec::new();
        arrow_ipc::writer::StreamWriter::try_new(&mut body, schema)
            .unwrap()
            .finish()
            .unwrap();
        body
    }

    fn assert_fetch_blobs_http_error(error: Error, expected: &str) {
        match error {
            Error::Http {
                source, request_id, ..
            } => {
                assert!(source.to_string().contains(expected));
                assert!(!request_id.is_empty());
            }
            error => panic!("expected HTTP error, got {error}"),
        }
    }

    fn assert_not_supported_error(error: Error, expected: &str) {
        match error {
            Error::NotSupported { message } => assert!(message.contains(expected)),
            error => panic!("expected not-supported error, got {error}"),
        }
    }

    #[tokio::test]
    async fn test_remote_unsupported_operations() {
        let table = Table::new_with_handler("my_table", |_| -> http::Response<String> {
            panic!("unsupported operations must not send requests to the server");
        });
        let mut fts = FullTextSearchQuery::new("test".into());
        fts.wand_factor = Some(1.0);
        let results = [
            // `optimize` has its own action-specific messages now and its
            // own dedicated tests (`test_optimize_*`), not the generic
            // boilerplate this loop checks.
            (
                "Wand factor",
                table
                    .query()
                    .full_text_search(fts)
                    .execute()
                    .await
                    .map(|_| ()),
            ),
        ];
        for (operation, result) in results {
            match result.unwrap_err() {
                Error::NotSupported { message } => assert_eq!(
                    message,
                    format!("{operation} is not supported in LanceDB Enterprise.")
                ),
                error => panic!("expected not-supported error, got {error}"),
            }
        }
    }

    #[tokio::test]
    async fn test_remote_add_and_list_bases() {
        let requests = Arc::new(std::sync::Mutex::new(
            Vec::<(String, serde_json::Value)>::new(),
        ));
        let recorded = requests.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path().to_string();
            let body: serde_json::Value = request
                .body()
                .and_then(|b| b.as_bytes())
                .map(|bytes| serde_json::from_slice(bytes).unwrap())
                .unwrap_or(serde_json::Value::Null);
            recorded.lock().unwrap().push((path.clone(), body));
            match path.as_str() {
                "/v1/table/my_table/bases/add/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"version":7,"bases":[{"id":1,"path":"s3://bucket/media","name":"media","is_dataset_root":false},{"id":2,"path":"s3://bucket/extra","name":null,"is_dataset_root":false}]}"#.to_string())
                    .unwrap(),
                "/v1/table/my_table/bases/list/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"bases":[{"id":1,"path":"s3://bucket/media","name":"media","is_dataset_root":false},{"id":2,"path":"s3://bucket/extra","name":null,"is_dataset_root":false}]}"#.to_string())
                    .unwrap(),
                other => panic!("unexpected path: {other}"),
            }
        });

        // Empty list is a local no-op.
        table.add_bases(vec![]).await.unwrap();
        assert!(requests.lock().unwrap().is_empty());

        // Client-side validation rejects explicit non-zero IDs, empty paths, and dataset roots.
        let err = table
            .add_bases(vec![crate::BasePath::new(
                3,
                "s3://bucket/media/".into(),
                None,
                false,
            )])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "got {err:?}");
        let err = table
            .add_bases(vec![crate::BasePath::new(
                0,
                "s3://bucket/media/".into(),
                None,
                true,
            )])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "got {err:?}");
        let err = table
            .add_bases(vec![crate::BasePath::new(0, String::new(), None, false)])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "got {err:?}");
        assert!(requests.lock().unwrap().is_empty());

        table
            .add_bases(vec![
                crate::BasePath::new(0, "s3://bucket/media".into(), Some("media".into()), false),
                crate::BasePath::new(0, "s3://bucket/extra".into(), None, false),
            ])
            .await
            .unwrap();
        let bases = table.list_bases().await.unwrap();
        assert_eq!(
            bases,
            vec![
                crate::BasePath::new(1, "s3://bucket/media".into(), Some("media".into()), false),
                crate::BasePath::new(2, "s3://bucket/extra".into(), None, false),
            ]
        );

        let calls = requests.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].0, "/v1/table/my_table/bases/add/");
        assert_eq!(calls[0].1["bases"].as_array().unwrap().len(), 2);
        assert_eq!(calls[1].0, "/v1/table/my_table/bases/list/");
    }

    #[tokio::test]
    async fn test_remote_list_bases_forwards_checked_out_version_and_branch() {
        let seen = Arc::new(std::sync::Mutex::new(Vec::<serde_json::Value>::new()));
        let recorded = seen.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let body: serde_json::Value = request
                .body()
                .and_then(|b| b.as_bytes())
                .map(|bytes| serde_json::from_slice(bytes).unwrap())
                .unwrap_or(serde_json::Value::Null);
            match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"version":5,"schema":{"fields":[]}}"#.to_string())
                    .unwrap(),
                "/v1/table/my_table/branches/list/" => http::Response::builder()
                    .status(200)
                    .body(
                        r#"{"branches":{"exp":{"parentVersion":2,"createAt":1,"manifestSize":1}}}"#
                            .to_string(),
                    )
                    .unwrap(),
                "/v1/table/my_table/bases/list/" => {
                    recorded.lock().unwrap().push(body);
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"bases":[]}"#.to_string())
                        .unwrap()
                }
                other => panic!("unexpected path: {other}"),
            }
        });

        let branched = table.checkout_branch("exp", None).await.unwrap();
        branched.checkout(5).await.unwrap();
        assert!(branched.list_bases().await.unwrap().is_empty());
        let calls = seen.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["version"], 5);
        assert_eq!(calls[0]["branch"], "exp");
    }

    #[tokio::test]
    async fn test_remote_bases_old_server_returns_not_supported() {
        let unsupported_code = lance_namespace::error::ErrorCode::Unsupported.as_u32();
        let table_not_found_code = lance_namespace::error::ErrorCode::TableNotFound.as_u32();

        // Bare 404 (legacy proxy/server) and JSON 404 with Unsupported error code
        // both map to Error::NotSupported.
        for body in [
            String::new(),
            serde_json::json!({
                "code": unsupported_code,
                "error": "No route for /v1/table/my_table/bases/add/",
            })
            .to_string(),
        ] {
            let body_for_handler = body.clone();
            let table = Table::new_with_handler("my_table", move |_| {
                http::Response::builder()
                    .status(404)
                    .body(body_for_handler.clone())
                    .unwrap()
            });
            let err = table
                .add_bases(vec![crate::BasePath::new(
                    0,
                    "s3://bucket/media/".into(),
                    None,
                    false,
                )])
                .await
                .unwrap_err();
            assert!(
                matches!(err, Error::NotSupported { .. }),
                "expected NotSupported for body {body:?}, got {err:?}"
            );
            let err = table.list_bases().await.unwrap_err();
            assert!(
                matches!(err, Error::NotSupported { .. }),
                "expected NotSupported for body {body:?}, got {err:?}"
            );
        }

        // JSON 404 with TableNotFound error code maps to Error::TableNotFound.
        let missing_table_body = serde_json::json!({
            "code": table_not_found_code,
            "error": "Table 'my_table' was not found",
        })
        .to_string();
        let table = Table::new_with_handler("my_table", move |_| {
            http::Response::builder()
                .status(404)
                .body(missing_table_body.clone())
                .unwrap()
        });
        let err = table
            .add_bases(vec![crate::BasePath::new(
                0,
                "s3://bucket/media/".into(),
                None,
                false,
            )])
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::TableNotFound { .. }),
            "expected TableNotFound, got {err:?}"
        );
        let err = table.list_bases().await.unwrap_err();
        assert!(
            matches!(err, Error::TableNotFound { .. }),
            "expected TableNotFound, got {err:?}"
        );
    }

    #[tokio::test]
    async fn test_remote_unsupported_hnsw_pq() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/describe/");
            let schema = Schema::new(vec![Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
                false,
            )]);
            http::Response::builder()
                .status(200)
                .body(describe_response(&schema))
                .unwrap()
        });
        let error = table
            .create_index(&["vector"], Index::IvfHnswPq(Default::default()))
            .execute()
            .await
            .unwrap_err();
        assert_not_supported_error(
            error,
            "IVF_HNSW_PQ is not supported in LanceDB Enterprise. Please use IVF_HNSW_SQ instead.",
        );
    }

    #[tokio::test]
    async fn test_fetch_blobs_rejects_missing_column() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "other",
                DataType::LargeBinary,
                true,
            )])),
            vec![Arc::new(LargeBinaryArray::from(vec![Some(
                b"value".as_slice(),
            )]))],
        )
        .unwrap();
        let table = table_with_fetch_blobs_response(write_ipc_stream_uncompressed(&batch));

        let error = table.fetch_blobs("image", &[10]).await.unwrap_err();
        assert_fetch_blobs_http_error(error, "missing the 'image' column");
    }

    #[tokio::test]
    async fn test_fetch_blobs_rejects_wrong_column_type() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "image",
                DataType::Int32,
                false,
            )])),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();
        let table = table_with_fetch_blobs_response(write_ipc_stream_uncompressed(&batch));

        let error = table.fetch_blobs("image", &[10]).await.unwrap_err();
        assert_fetch_blobs_http_error(
            error,
            "type Int32, expected Binary, LargeBinary, or BinaryView",
        );
    }

    #[rstest]
    #[case(DataType::Binary)]
    #[case(DataType::LargeBinary)]
    #[case(DataType::BinaryView)]
    #[tokio::test]
    async fn test_fetch_blobs_accepts_binary_large_binary_and_binary_view(
        #[case] data_type: DataType,
    ) {
        let binary_values = BinaryArray::from(vec![
            Some(b"alpha".as_slice()),
            None,
            Some(b"gamma".as_slice()),
        ]);
        let typed_column = arrow::compute::cast(&binary_values, &data_type).unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("image", data_type, true)])),
            vec![typed_column],
        )
        .unwrap();
        let table = table_with_fetch_blobs_response(write_ipc_stream_uncompressed(&batch));

        let blobs = table.fetch_blobs("image", &[10, 20, 30]).await.unwrap();
        assert_eq!(blobs.len(), 3);
        assert_eq!(blobs.value(0), b"alpha");
        assert!(blobs.is_null(1));
        assert_eq!(blobs.value(2), b"gamma");
    }

    #[tokio::test]
    async fn test_fetch_blobs_rejects_row_count_mismatch() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "image",
                DataType::LargeBinary,
                true,
            )])),
            vec![Arc::new(LargeBinaryArray::from(vec![Some(
                b"value".as_slice(),
            )]))],
        )
        .unwrap();
        let table = table_with_fetch_blobs_response(write_ipc_stream_uncompressed(&batch));

        let error = table.fetch_blobs("image", &[10, 20]).await.unwrap_err();
        assert_fetch_blobs_http_error(error, "returned 1 rows for 2 row ids");
    }

    #[tokio::test]
    async fn test_fetch_blobs_rejects_zero_batches_for_nonempty_row_ids() {
        let schema = Schema::new(vec![Field::new("image", DataType::LargeBinary, true)]);
        let table = table_with_fetch_blobs_response(write_empty_ipc_stream(&schema));

        let error = table.fetch_blobs("image", &[10]).await.unwrap_err();
        assert_fetch_blobs_http_error(error, "returned 0 rows for 1 row ids");
    }

    #[tokio::test]
    async fn test_fetch_blobs_skips_the_request_for_empty_row_ids() {
        let table = Table::new_with_handler("my_table", |_| -> http::Response<String> {
            panic!("fetch_blobs must not call the server for an empty selection");
        });

        let blobs = table.fetch_blobs("image", &[]).await.unwrap();
        assert!(blobs.is_empty());
    }

    #[tokio::test]
    async fn test_blob_byte_apis_not_supported_on_old_server() {
        let table = Table::new_with_handler("my_table", |_| -> http::Response<String> {
            panic!("blob request must not reach a server without blob support");
        });

        assert_not_supported_error(
            table.fetch_blobs("image", &[1]).await.unwrap_err(),
            "fetch_blobs is not supported by this LanceDB server.",
        );

        assert_not_supported_error(
            table.fetch_blob_files("image", &[1]).await.unwrap_err(),
            "requires LanceDB server 0.5.0 or newer",
        );
    }

    #[rstest]
    #[case(ARROW_STREAM_CONTENT_TYPE)]
    #[case("application/vnd.apache.arrow.stream; charset=utf-8")]
    #[case("APPLICATION/VND.APACHE.ARROW.STREAM")]
    #[tokio::test]
    async fn test_fetch_blobs_accepts_stream_content_type_variants(
        #[case] content_type: &'static str,
    ) {
        let table = table_with_fetch_blobs_content_type(
            Some(content_type),
            write_ipc_stream_uncompressed(&one_row_blob_batch("image")),
        );

        let blobs = table.fetch_blobs("image", &[10]).await.unwrap();

        assert_eq!(blobs.value(0), b"alpha");
    }

    // Shared decoder accepts file framing because /query still returns it.
    // fetch_blobs wire contract is stream. Enforced on the server.
    #[rstest]
    #[case(ARROW_FILE_CONTENT_TYPE)]
    #[case("application/vnd.apache.arrow.file; charset=utf-8")]
    #[case("APPLICATION/VND.APACHE.ARROW.FILE")]
    #[tokio::test]
    async fn test_fetch_blobs_accepts_file_content_type_variants(
        #[case] content_type: &'static str,
    ) {
        let table = table_with_fetch_blobs_content_type(
            Some(content_type),
            write_ipc_file(&one_row_blob_batch("image")),
        );

        let blobs = table.fetch_blobs("image", &[10]).await.unwrap();

        assert_eq!(blobs.value(0), b"alpha");
    }

    // Read as a stream, a file's leading magic declares a message longer than the
    // whole body, so the body ends before the stream does.
    #[rstest]
    #[case(ARROW_STREAM_CONTENT_TYPE, write_ipc_file(&one_row_blob_batch("image")), true)]
    #[case(
        ARROW_FILE_CONTENT_TYPE,
        write_ipc_stream_uncompressed(&one_row_blob_batch("image")),
        false
    )]
    #[tokio::test]
    async fn test_fetch_blobs_fails_when_the_body_contradicts_the_content_type(
        #[case] content_type: &'static str,
        #[case] body: Vec<u8>,
        #[case] ends_early: bool,
    ) {
        let table = table_with_fetch_blobs_content_type(Some(content_type), body);

        let error = table.fetch_blobs("image", &[10]).await.unwrap_err();

        if ends_early {
            assert!(
                matches!(error, Error::ResponseInterrupted { batches: 0, .. }),
                "expected an incomplete stream, got {error}"
            );
        } else {
            assert!(
                matches!(error, Error::Arrow { .. }),
                "expected an Arrow decode failure, got {error}"
            );
        }
    }

    #[tokio::test]
    async fn test_fetch_blobs_rejects_a_response_that_is_not_arrow_ipc() {
        let table = table_with_fetch_blobs_content_type(
            Some("application/json"),
            br#"{"blobs": []}"#.to_vec(),
        );

        let error = table.fetch_blobs("image", &[10]).await.unwrap_err();
        assert_fetch_blobs_http_error(error, "got 'application/json'");
    }

    #[tokio::test]
    async fn test_fetch_blobs_without_content_type_falls_back_to_file_framing() {
        let table =
            table_with_fetch_blobs_content_type(None, write_ipc_file(&one_row_blob_batch("image")));

        let blobs = table.fetch_blobs("image", &[10]).await.unwrap();

        assert_eq!(blobs.value(0), b"alpha");
    }

    #[rstest]
    #[case(DEFAULT_SERVER_VERSION.clone())]
    #[case(semver::Version::new(0, 2, 0))]
    #[tokio::test]
    async fn test_query_vector_non_finite(#[case] version: semver::Version) {
        let table =
            Table::new_with_handler_version("my_table", version, |_| -> http::Response<String> {
                panic!("non-finite vectors must be rejected before sending a request")
            });

        for value in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            // Requests built without the query builder must also return an
            // error, including a non-finite vector later in a batch.
            for batched in [false, true] {
                let mut request = table
                    .query()
                    .nearest_to(&[0.1, 0.2])
                    .unwrap()
                    .into_request();
                if !batched {
                    request.query_vector.clear();
                }
                request
                    .query_vector
                    .push(Arc::new(arrow_array::Float32Array::from(vec![0.1, value])));
                let result = table
                    .base_table()
                    .query(
                        &AnyQuery::VectorQuery(request),
                        QueryExecutionOptions::default(),
                    )
                    .await;
                let Err(err) = result else {
                    panic!("non-finite query vector unexpectedly succeeded")
                };
                assert!(matches!(err, Error::InvalidInput { .. }));
                assert!(err.to_string().contains("only finite values"));
            }
        }
    }

    #[tokio::test]
    async fn test_query_vector_default_values() {
        let expected_data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let expected_data_ref = expected_data.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/query/");
            assert_eq!(
                request.headers().get("Content-Type").unwrap(),
                JSON_CONTENT_TYPE
            );

            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            let mut expected_body = serde_json::json!({
                "prefilter": true,
                "lower_bound": Option::<f32>::None,
                "upper_bound": Option::<f32>::None,
                "k": 10,
                "ef": Option::<usize>::None,
                "refine_factor": null,
                "version": null,
            });
            // Pass vector separately to make sure it matches f32 precision.
            expected_body["vector"] = vec![0.1f32, 0.2, 0.3].into();
            assert_eq!(body, expected_body);

            let response_body = write_ipc_file(&expected_data_ref);
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(response_body)
                .unwrap()
        });

        let data = table
            .query()
            .nearest_to(vec![0.1, 0.2, 0.3])
            .unwrap()
            .execute()
            .await;
        let data = data.unwrap().collect::<Vec<_>>().await;
        assert_eq!(data.len(), 1);
        assert_eq!(data[0].as_ref().unwrap(), &expected_data);
    }

    #[tokio::test]
    async fn test_query_vector_minimum_only_and_approx_mode() {
        let expected_data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let expected_data_ref = expected_data.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/query/");
            assert_eq!(
                request.headers().get("Content-Type").unwrap(),
                JSON_CONTENT_TYPE
            );

            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            let mut expected_body = serde_json::json!({
                "prefilter": true,
                "minimum_nprobes": 5,
                "approx_mode": "accurate",
                "lower_bound": Option::<f32>::None,
                "upper_bound": Option::<f32>::None,
                "k": 10,
                "ef": Option::<usize>::None,
                "refine_factor": null,
                "version": null,
            });
            expected_body["vector"] = vec![0.1f32, 0.2, 0.3].into();
            assert_eq!(body, expected_body);

            let response_body = write_ipc_file(&expected_data_ref);
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(response_body)
                .unwrap()
        });

        let data = table
            .query()
            .nearest_to(vec![0.1, 0.2, 0.3])
            .unwrap()
            .minimum_nprobes(5)
            .unwrap()
            .approx_mode(crate::ApproxMode::Accurate)
            .execute()
            .await;
        let data = data.unwrap().collect::<Vec<_>>().await;
        assert_eq!(data.len(), 1);
        assert_eq!(data[0].as_ref().unwrap(), &expected_data);
    }

    #[tokio::test]
    async fn test_query_vector_explicitly_unbounded_maximum() {
        let table = Table::new_with_handler("my_table", |request| {
            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(body["nprobes"], 5);
            assert_eq!(body["maximum_nprobes"], 0);

            let data = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
                vec![Arc::new(Int32Array::from(vec![1]))],
            )
            .unwrap();
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(write_ipc_file(&data))
                .unwrap()
        });

        table
            .query()
            .nearest_to(vec![0.1, 0.2, 0.3])
            .unwrap()
            .nprobes(5)
            .unwrap()
            .maximum_nprobes(None)
            .unwrap()
            .execute()
            .await
            .unwrap();
    }

    #[rstest]
    #[tokio::test]
    async fn test_ranked_result_order_on_wire(
        #[values(false, true)] fts: bool,
        #[values(false, true)] ordered: bool,
        #[values(0, 1)] offset: usize,
    ) {
        let table = Table::new_with_handler("my_table", move |request| {
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            let expected = (!ordered && offset == 0).then_some(serde_json::Value::Bool(false));
            assert_eq!(body.get("ordered"), expected.as_ref());
            let data = RecordBatch::new_empty(Arc::new(Schema::new(vec![Field::new(
                "id",
                DataType::Int32,
                false,
            )])));
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(write_ipc_file(&data))
                .unwrap()
        });
        let query = table.query().ordered_results(ordered).offset(offset);
        let stream = if fts {
            query
                .full_text_search(FullTextSearchQuery::new("dog".into()))
                .execute()
                .await
        } else {
            query.nearest_to(vec![1.0, 2.0]).unwrap().execute().await
        };
        stream.unwrap().try_collect::<Vec<_>>().await.unwrap();
    }

    #[tokio::test]
    async fn test_query_fts_default_values() {
        let expected_data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let expected_data_ref = expected_data.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/query/");
            assert_eq!(
                request.headers().get("Content-Type").unwrap(),
                JSON_CONTENT_TYPE
            );

            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            let expected_body = serde_json::json!({
                "full_text_query": {
                    "columns": [],
                    "query": "test",
                },
                "prefilter": true,
                "version": null,
                "k": 10,
                "vector": [],
            });
            assert_eq!(body, expected_body);

            let response_body = write_ipc_file(&expected_data_ref);
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(response_body)
                .unwrap()
        });

        let data = table
            .query()
            .full_text_search(FullTextSearchQuery::new("test".to_owned()))
            .execute()
            .await;
        let data = data.unwrap().collect::<Vec<_>>().await;
        assert_eq!(data.len(), 1);
        assert_eq!(data[0].as_ref().unwrap(), &expected_data);
    }

    #[tokio::test]
    async fn test_query_vector_nprobes_zero() {
        let table = Table::new_with_handler::<&str>("my_table", |_| {
            panic!("invalid nprobes must be rejected before sending a request")
        });
        let result = table
            .query()
            .nearest_to(vec![0.1, 0.2, 0.3])
            .unwrap()
            .nprobes(0);
        assert!(matches!(
            result,
            Err(Error::InvalidInput { message }) if message == "nprobes must be greater than 0"
        ));
    }

    #[rstest]
    #[case::unset(None)]
    #[case::minimum(Some(0.0))]
    #[case::recall80(Some(0.1))]
    #[case::recall90(Some(0.25))]
    #[case::auto(Some(0.5))]
    #[case::high(Some(0.75))]
    #[case::maximum(Some(1.0))]
    #[tokio::test]
    async fn test_query_vector_search_effort_wire(#[case] effort: Option<f64>) {
        let table = Table::new_with_handler("my_table", move |request| {
            let body = request_body_json(&request);
            assert_eq!(body["nprobes"], 7);
            assert_eq!(body["minimum_nprobes"], 2);
            assert_eq!(body["maximum_nprobes"], 8);
            if let Some(effort) = effort {
                assert_eq!(body["search_effort"], effort);
            } else {
                assert!(body.get("search_effort").is_none());
            }
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)])),
                vec![Arc::new(Int32Array::from(vec![1]))],
            )
            .unwrap();
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(write_ipc_file(&batch))
                .unwrap()
        });
        let batches = table
            .query()
            .nearest_to(vec![0.1, 0.2])
            .unwrap()
            .search_effort(effort)
            .unwrap()
            .nprobes(7)
            .unwrap()
            .minimum_nprobes(2)
            .unwrap()
            .maximum_nprobes(Some(8))
            .unwrap()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches[0].num_rows(), 1);
    }

    #[rstest]
    #[case::negative(-0.1)]
    #[case::too_large(1.1)]
    #[case::nan(f64::NAN)]
    #[case::infinity(f64::INFINITY)]
    #[case::negative_infinity(f64::NEG_INFINITY)]
    #[tokio::test]
    async fn test_query_vector_search_effort_invalid(#[case] effort: f64) {
        let table = Table::new_with_handler::<&str>("my_table", |_| {
            panic!("invalid search_effort must not send a request")
        });
        let result = table
            .query()
            .nearest_to(vec![0.1, 0.2])
            .unwrap()
            .search_effort(effort);
        assert!(matches!(result, Err(Error::InvalidInput { message })
            if message.contains("search_effort must be finite and in [0, 1]")));
    }

    #[rstest]
    #[case(-1)]
    #[case(0)]
    #[case(1)]
    #[case(4)]
    #[tokio::test]
    async fn test_explicit_query_parallelism_is_unsupported_on_enterprise(
        #[case] parallelism: i32,
    ) {
        let table =
            Table::new_with_handler::<&str>("my_table", |_| panic!("unsupported query sent"));
        let error = table
            .query()
            .nearest_to(vec![0.1, 0.2])
            .unwrap()
            .query_parallelism(parallelism)
            .unwrap()
            .execute()
            .await
            .err()
            .unwrap();
        assert!(
            matches!(error, Error::NotSupported { message } if message.contains("query_parallelism"))
        );
    }

    #[tokio::test]
    async fn test_query_parallelism_with_reranking_is_rejected_before_enterprise_schema_lookup() {
        let table = Table::new_with_handler_version::<&str>(
            "my_table",
            semver::Version::new(0, 2, 0),
            |request| {
                panic!(
                    "unsupported query sent a request to {}",
                    request.url().path()
                )
            },
        );
        let query = table
            .query()
            .nearest_to(vec![0.1, 0.2])
            .unwrap()
            .add_query_vector(vec![0.3, 0.4])
            .unwrap()
            .query_parallelism(1)
            .unwrap()
            .rerank(Arc::new(crate::rerankers::rrf::RRFReranker::default()));
        let error = query.execute().await.err().unwrap();
        assert!(
            matches!(error, Error::NotSupported { message } if message.contains("query_parallelism"))
        );
    }

    #[tokio::test]
    async fn test_hybrid_query_parallelism_is_rejected_before_any_enterprise_request() {
        let table = Table::new_with_handler::<&str>("my_table", |request| {
            panic!(
                "unsupported hybrid query sent a request to {}",
                request.url().path()
            )
        });
        let query = table
            .query()
            .nearest_to(vec![0.1, 0.2])
            .unwrap()
            .query_parallelism(1)
            .unwrap()
            .full_text_search(FullTextSearchQuery::new("dog".to_string()));
        // The text leg has no such setting, so it must not be sent on its own.
        for error in [
            query.execute().await.err().unwrap(),
            query.output_schema().await.unwrap_err(),
        ] {
            assert!(
                matches!(error, Error::NotSupported { message } if message.contains("query_parallelism"))
            );
        }
    }

    #[tokio::test]
    async fn test_unset_query_parallelism_on_enterprise() {
        let table = Table::new_with_handler("my_table", |request| {
            assert!(
                request_body_json(&request)
                    .get("query_parallelism")
                    .is_none()
            );
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)])),
                vec![Arc::new(Int32Array::from(vec![1]))],
            )
            .unwrap();
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(write_ipc_file(&batch))
                .unwrap()
        });
        let batches: Vec<_> = table
            .query()
            .nearest_to(vec![0.1, 0.2])
            .unwrap()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches[0].num_rows(), 1);
    }

    #[tokio::test]
    async fn test_disable_scoring_autoprojection_on_remote_table() {
        use crate::query::HasQuery;
        use arrow_array::Float32Array;
        let table = Table::new_with_handler("my_table", |request| {
            let path = request.url().path();
            if path == "/v1/table/my_table/describe/" {
                let body = serde_json::json!({
                    "version": 1,
                    "schema": {
                        "fields": [
                            { "name": "id", "type": { "type": "int32" }, "nullable": false },
                            { "name": "text", "type": { "type": "string" }, "nullable": false }
                        ]
                    }
                });
                return http::Response::builder()
                    .status(200)
                    .header(CONTENT_TYPE, JSON_CONTENT_TYPE)
                    .body(body.to_string().into_bytes())
                    .unwrap();
            }
            assert_eq!(path, "/v1/table/my_table/query/");
            let body = request_body_json(&request);
            let is_fts = body.get("full_text_query").is_some();
            let batch = if is_fts {
                RecordBatch::try_new(
                    Arc::new(Schema::new(vec![
                        Field::new("id", DataType::Int32, false),
                        Field::new("_score", DataType::Float32, true),
                    ])),
                    vec![
                        Arc::new(Int32Array::from(vec![1])),
                        Arc::new(Float32Array::from(vec![1.5])),
                    ],
                )
                .unwrap()
            } else {
                RecordBatch::try_new(
                    Arc::new(Schema::new(vec![
                        Field::new("id", DataType::Int32, false),
                        Field::new("_distance", DataType::Float32, true),
                    ])),
                    vec![
                        Arc::new(Int32Array::from(vec![1])),
                        Arc::new(Float32Array::from(vec![0.25])),
                    ],
                )
                .unwrap()
            };
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(write_ipc_file(&batch))
                .unwrap()
        });

        let mut vec_query = table.query().nearest_to(vec![0.1, 0.2]).unwrap();
        vec_query.mut_query().disable_scoring_autoprojection = true;
        let vec_batches: Vec<_> = vec_query
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert!(
            vec_batches[0]
                .schema()
                .field_with_name("_distance")
                .is_err()
        );
        assert_eq!(vec_batches[0].num_columns(), 1);

        let mut fts_query = table
            .query()
            .full_text_search(FullTextSearchQuery::new("hello".to_string()));
        fts_query.mut_query().disable_scoring_autoprojection = true;
        let fts_batches: Vec<_> = fts_query
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert!(fts_batches[0].schema().field_with_name("_score").is_err());
        assert_eq!(fts_batches[0].num_columns(), 1);
    }

    #[tokio::test]
    async fn test_remote_hybrid_retains_internal_scores_when_autoprojection_disabled() {
        use crate::query::HasQuery;
        let table = Table::new_with_handler("my_table", |request| {
            if request.url().path().ends_with("/describe/") {
                return http::Response::builder()
                    .status(200)
                    .body(describe_response(&pk_schema()).into_bytes())
                    .unwrap();
            }
            let is_fts = request_body_json(&request)
                .get("full_text_query")
                .is_some_and(|value| !value.is_null());
            let batch = leg(
                if is_fts { "_score" } else { "_distance" },
                vec!["a", "b"],
                true,
            );
            http::Response::builder()
                .status(200)
                .body(write_ipc_file(&batch))
                .unwrap()
        });
        assert!(hybrid(&table).execute().await.is_ok());
        let mut query = hybrid(&table);
        query.mut_query().disable_scoring_autoprojection = true;
        let result = query.execute().await;
        assert!(
            result.is_ok(),
            "hybrid with score auto-projection disabled failed: {:?}",
            result.err()
        );
    }

    /// With RRF, the default or an explicit `RRFReranker`, each side asks for
    /// at least 50 rows, so a small limit does not change the fused ranking
    /// (#4758). A custom reranker keeps `k = limit + offset`.
    #[tokio::test]
    async fn test_remote_hybrid_default_rrf_sends_rank_window_per_side() {
        #[derive(Debug)]
        struct Custom;

        #[async_trait::async_trait]
        impl crate::rerankers::Reranker for Custom {
            async fn rerank_hybrid(
                &self,
                query: &str,
                vector_results: RecordBatch,
                fts_results: RecordBatch,
            ) -> Result<RecordBatch> {
                crate::rerankers::rrf::RRFReranker::default()
                    .rerank_hybrid(query, vector_results, fts_results)
                    .await
            }
        }

        let bodies = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = bodies.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let body = request_body_json(&request);
            let is_fts = body.get("full_text_query").is_some_and(|v| !v.is_null());
            recorded.lock().unwrap().push(body);
            let batch = leg(
                if is_fts { "_score" } else { "_distance" },
                vec!["a", "b"],
                true,
            );
            http::Response::builder()
                .status(200)
                .body(write_ipc_file(&batch))
                .unwrap()
        });

        let rrf = || -> Arc<dyn crate::rerankers::Reranker> {
            Arc::new(crate::rerankers::rrf::RRFReranker::default())
        };
        let custom = || -> Arc<dyn crate::rerankers::Reranker> { Arc::new(Custom) };
        for (reranker, limit, offset, k) in [
            (None, 1, 0, 50),
            (None, 2, 1, 50),
            (None, 60, 0, 60),
            (None, 0, 0, 0),
            (Some(rrf()), 1, 0, 50),
            (Some(rrf()), 2, 1, 50),
            (Some(custom()), 1, 0, 1),
            (Some(custom()), 2, 1, 3),
        ] {
            bodies.lock().unwrap().clear();
            let label = format!("{reranker:?}");
            let mut query = hybrid(&table).limit(limit).offset(offset);
            if let Some(reranker) = reranker {
                query = query.rerank(reranker);
            }
            query
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let recorded = bodies.lock().unwrap();
            assert_eq!(recorded.len(), 2);
            for body in recorded.iter() {
                assert_eq!(
                    body["k"],
                    serde_json::json!(k),
                    "reranker={label} limit({limit}).offset({offset}): {body}"
                );
            }
        }
    }

    /// Both sides keep the 50-row window whatever `ef` is. When the window,
    /// not the caller's own `limit + offset`, needs more than an explicit
    /// `ef`, the vector request carries `ef = k * refine_factor`, so an HNSW
    /// index accepts it. The full-text request never carries `ef`.
    #[tokio::test]
    async fn test_remote_hybrid_raises_vector_ef_only_for_the_window() {
        #[derive(Debug)]
        struct Custom;

        #[async_trait::async_trait]
        impl crate::rerankers::Reranker for Custom {
            async fn rerank_hybrid(
                &self,
                query: &str,
                vector_results: RecordBatch,
                fts_results: RecordBatch,
            ) -> Result<RecordBatch> {
                crate::rerankers::rrf::RRFReranker::default()
                    .rerank_hybrid(query, vector_results, fts_results)
                    .await
            }
        }

        let bodies = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = bodies.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let body = request_body_json(&request);
            let is_fts = body.get("full_text_query").is_some_and(|v| !v.is_null());
            recorded.lock().unwrap().push(body);
            let batch = leg(
                if is_fts { "_score" } else { "_distance" },
                vec!["a", "b"],
                true,
            );
            http::Response::builder()
                .status(200)
                .body(write_ipc_file(&batch))
                .unwrap()
        });

        // (custom reranker, limit, ef, refine_factor, k, vector ef sent)
        for (custom, limit, ef, refine_factor, k, sent_ef) in [
            (false, 5, 10, None, 50, 50),
            (false, 10, 10, None, 50, 50),
            (false, 5, 10, Some(2), 50, 100),
            (false, 5, 100, None, 50, 100),
            // The caller's own window is above `ef`: left alone.
            (false, 20, 10, None, 50, 10),
            // No window for a custom reranker, so no reason to touch `ef`.
            (true, 5, 1, None, 5, 1),
        ] {
            bodies.lock().unwrap().clear();
            let mut query = hybrid(&table).limit(limit).ef(ef);
            if let Some(refine_factor) = refine_factor {
                query = query.refine_factor(refine_factor);
            }
            if custom {
                query = query.rerank(Arc::new(Custom));
            }
            query
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let label = format!("custom={custom} limit({limit}).ef({ef}) refine {refine_factor:?}");
            let recorded = bodies.lock().unwrap();
            assert_eq!(recorded.len(), 2, "{label}");
            for body in recorded.iter() {
                assert_eq!(body["k"], serde_json::json!(k), "{label}: {body}");
                if body.get("full_text_query").is_some_and(|v| !v.is_null()) {
                    assert!(
                        body.get("ef").is_none_or(|v| v.is_null()),
                        "{label}: {body}"
                    );
                } else {
                    assert_eq!(body["ef"], serde_json::json!(sent_ef), "{label}: {body}");
                }
            }
        }
    }

    #[tokio::test]
    async fn test_remote_disable_scoring_autoprojection_describe_obeys_timeout() {
        use crate::query::HasQuery;
        let table = Table::new_with_handler("my_table", |request| {
            let response_body = if request.url().path().ends_with("/describe/") {
                let description = describe_response(&pk_schema());
                reqwest::Body::wrap_stream(futures::stream::once(async move {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    Ok::<_, std::io::Error>(description)
                }))
            } else {
                reqwest::Body::from(write_ipc_file(&leg("_score", vec!["a"], false)))
            };
            http::Response::builder()
                .status(200)
                .body(response_body)
                .unwrap()
        });
        let mut query = table
            .query()
            .full_text_search(FullTextSearchQuery::new("a".into()));
        query.mut_query().disable_scoring_autoprojection = true;
        let options = QueryExecutionOptions {
            timeout: Some(Duration::from_millis(10)),
            ..Default::default()
        };
        let result = tokio::time::timeout(
            Duration::from_millis(100),
            query.execute_with_options(options),
        )
        .await;
        assert!(
            result.is_ok(),
            "10ms query deadline did not bound the describe request within 100ms"
        );
        assert!(
            result.unwrap().is_err(),
            "expected the configured query timeout"
        );
    }

    #[tokio::test]
    async fn test_query_parallelism_invalid_request_never_reaches_remote() {
        let table = Table::new_with_handler::<&str>("my_table", |_| panic!("invalid request sent"));
        let mut request = table
            .query()
            .nearest_to(vec![0.1, 0.2])
            .unwrap()
            .into_request();
        request.query_parallelism = Some(-2);
        let error = table
            .base_table()
            .create_plan(&AnyQuery::VectorQuery(request), Default::default())
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("query_parallelism must be >= -1")
        );
    }

    #[tokio::test]
    async fn test_query_vector_all_params() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/query/");
            assert_eq!(
                request.headers().get("Content-Type").unwrap(),
                JSON_CONTENT_TYPE
            );

            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            let mut expected_body = serde_json::json!({
                "vector_column": "my_vector",
                "prefilter": false,
                "k": 42,
                "offset": 10,
                "distance_type": "cosine",
                "bypass_vector_index": true,
                "columns": ["a", "b"],
                "order_by": [
                    {
                        "column_name": "score",
                        "ascending": false,
                        "nulls_first": true,
                    },
                    {
                        "column_name": "id",
                        "ascending": true,
                        "nulls_first": false,
                    }
                ],
                "nprobes": 12,
                "minimum_nprobes": 3,
                "maximum_nprobes": 10,
                "lower_bound": Option::<f32>::None,
                "upper_bound": Option::<f32>::None,
                "ef": Option::<usize>::None,
                "refine_factor": 2,
                "version": null,
            });
            // Pass vector separately to make sure it matches f32 precision.
            expected_body["vector"] = vec![0.1f32, 0.2, 0.3].into();
            assert_eq!(body, expected_body);

            let data = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
                vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            )
            .unwrap();
            let response_body = write_ipc_file(&data);
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(response_body)
                .unwrap()
        });

        let _ = table
            .query()
            .limit(42)
            .offset(10)
            .select(Select::columns(&["a", "b"]))
            .order_by(Some(vec![
                ColumnOrdering::desc_nulls_first("score".to_string()),
                ColumnOrdering::asc_nulls_last("id".to_string()),
            ]))
            .nearest_to(vec![0.1, 0.2, 0.3])
            .unwrap()
            .column("my_vector")
            .postfilter()
            .distance_type(crate::DistanceType::Cosine)
            .nprobes(12)
            .unwrap()
            .minimum_nprobes(3)
            .unwrap()
            .maximum_nprobes(Some(10))
            .unwrap()
            .refine_factor(2)
            .bypass_vector_index()
            .execute()
            .await
            .unwrap();
    }

    #[rstest]
    #[case::sql(Select::dynamic(&[("p", "x"), ("id", "id")]))]
    #[case::typed(Select::expr_projection(&[
        ("p", crate::expr::col("x")),
        ("id", crate::expr::col("id")),
    ]))]
    #[tokio::test]
    async fn test_query_dynamic_projection_order(#[case] select: Select) {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/query/");
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            let aliases = body["columns"]
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>();
            assert_eq!(aliases, ["p", "id"]);

            // Simulate a server that returns aliases in alphabetical order.
            let data = RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("p", DataType::Int32, false),
                ])),
                vec![
                    Arc::new(Int32Array::from(vec![7])),
                    Arc::new(Int32Array::from(vec![42])),
                ],
            )
            .unwrap();
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(write_ipc_file(&data))
                .unwrap()
        });

        let batches = table
            .query()
            .select(select)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        let schema = batches[0].schema();
        assert_eq!(
            schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["p", "id"]
        );
        let projected = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(projected.value(0), 42);
    }

    #[tokio::test]
    async fn test_query_vector_nested_field_path() {
        let expected_data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let expected_data_ref = expected_data.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/query/");
            assert_eq!(
                request.headers().get("Content-Type").unwrap(),
                JSON_CONTENT_TYPE
            );

            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            let mut expected_body = serde_json::json!({
                "vector_column": "image.embedding",
                "prefilter": true,
                "k": 10,
                "lower_bound": Option::<f32>::None,
                "upper_bound": Option::<f32>::None,
                "ef": Option::<usize>::None,
                "refine_factor": Option::<u32>::None,
                "version": null,
            });
            expected_body["vector"] = vec![0.1f32, 0.2, 0.3].into();
            assert_eq!(body, expected_body);

            let response_body = write_ipc_file(&expected_data_ref);
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(response_body)
                .unwrap()
        });

        let _ = table
            .query()
            .nearest_to(vec![0.1, 0.2, 0.3])
            .unwrap()
            .column("image.embedding")
            .execute()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_query_fts() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/query/");
            assert_eq!(
                request.headers().get("Content-Type").unwrap(),
                JSON_CONTENT_TYPE
            );

            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            let expected_body = serde_json::json!({
                "full_text_query": {
                    "columns": ["a", "b"],
                    "query": "hello world",
                },
                "k": 10,
                "vector": [],
                "with_row_id": true,
                "prefilter": true,
                "version": null
            });
            let expected_body_2 = serde_json::json!({
                "full_text_query": {
                    "columns": ["b","a"],
                    "query": "hello world",
                },
                "k": 10,
                "vector": [],
                "with_row_id": true,
                "prefilter": true,
                "version": null
            });
            assert!(body == expected_body || body == expected_body_2);

            let data = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
                vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            )
            .unwrap();
            let response_body = write_ipc_file(&data);
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(response_body)
                .unwrap()
        });

        let _ = table
            .query()
            .full_text_search(
                FullTextSearchQuery::new("hello world".into())
                    .with_columns(&["a".into(), "b".into()])
                    .unwrap(),
            )
            .with_row_id()
            .limit(10)
            .execute()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_analyze_plan_distributed_metrics_query_param() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/analyze_plan/");
            assert_eq!(
                request
                    .url()
                    .query_pairs()
                    .find(|(k, _)| k == "distributed_metrics"),
                Some(("distributed_metrics".into(), "per_worker".into()))
            );

            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(body["k"], serde_json::json!(1));

            http::Response::builder()
                .status(200)
                .body(r#""analyzed plan""#)
                .unwrap()
        });

        let result = table
            .query()
            .limit(1)
            .analyze_plan_with_options(QueryExecutionOptions {
                analyze_plan_distributed_metrics: AnalyzePlanDistributedMetrics::PerWorker,
                ..Default::default()
            })
            .await
            .unwrap();

        assert_eq!(result, "analyzed plan");
    }

    #[rstest::rstest]
    #[case::offsets(false)]
    #[case::row_ids(true)]
    #[tokio::test]
    async fn test_take_explain_plan_does_not_execute_query(#[case] by_row_id: bool) {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/explain_plan/");

            http::Response::builder()
                .status(200)
                .body(r#""RemoteLookupExec""#)
                .unwrap()
        });

        let take = if by_row_id {
            table.take_row_ids(vec![0, 1, 0, 2])
        } else {
            table.take_offsets(vec![0, 1, 0, 2])
        };
        let explained = take
            .select(crate::query::Select::columns(&["id"]))
            .limit(3)
            .explain_plan(false)
            .await
            .unwrap();

        assert!(explained.contains("GlobalLimitExec"));
        assert!(explained.contains("TakeRestoreExec"));
        assert_eq!(explained.contains("CoalescePartitionsExec"), by_row_id);
        assert!(explained.contains("RemoteLookupExec"));
    }

    #[tokio::test]
    async fn test_converted_take_request_restores_remote_occurrences() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/query/");

            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            assert_eq!(body["columns"], json!(["id", "_rowoffset"]));

            let data = RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("_rowoffset", DataType::UInt64, false),
                ])),
                vec![
                    Arc::new(Int32Array::from(vec![1, 5])),
                    Arc::new(arrow_array::UInt64Array::from(vec![1, 5])),
                ],
            )
            .unwrap();
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(write_ipc_file(&data))
                .unwrap()
        });

        let request = table
            .take_offsets(vec![5, 1, 5])
            .preserve_order()
            .select(crate::query::Select::columns(&["id"]))
            .into_request();
        let batches = table
            .base_table()
            .query(&AnyQuery::Query(request), QueryExecutionOptions::default())
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        assert!(
            batches
                .iter()
                .all(|batch| batch.schema().fields().len() == 1)
        );
        let ids = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("id")
                    .unwrap()
                    .as_primitive::<arrow_array::types::Int32Type>()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        assert_eq!(ids, vec![5, 1, 5]);
    }

    #[rstest::rstest]
    #[case::offsets(false)]
    #[case::row_ids(true)]
    #[tokio::test]
    async fn test_take_analyze_plan_delegates_to_remote(#[case] by_row_id: bool) {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/analyze_plan/");
            assert_eq!(
                request
                    .url()
                    .query_pairs()
                    .find(|(key, _)| key == "distributed_metrics"),
                Some(("distributed_metrics".into(), "per_worker".into()))
            );

            http::Response::builder()
                .status(200)
                .body(r#""Remote analyzed plan: worker metrics""#)
                .unwrap()
        });

        let take = if by_row_id {
            table.take_row_ids(vec![0, 1, 0, 2])
        } else {
            table.take_offsets(vec![0, 1, 0, 2])
        };
        let analyzed = take
            .select(crate::query::Select::columns(&["id"]))
            .limit(3)
            .analyze_plan_with_options(QueryExecutionOptions {
                analyze_plan_distributed_metrics: AnalyzePlanDistributedMetrics::PerWorker,
                ..Default::default()
            })
            .await
            .unwrap();

        assert_eq!(analyzed, "Remote analyzed plan: worker metrics");
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_take_row_ids_restores_remote_order(
        #[values(false, true)] with_row_id: bool,
        #[values(false, true)] converted: bool,
    ) {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/query/");
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            assert_eq!(body["columns"], json!(["id"]));
            assert_eq!(body["with_row_id"], true);
            assert_eq!(body["k"], json!(isize::MAX as usize));
            assert!(body.get("offset").is_none());
            assert!(body["filter"].as_str().unwrap().contains("_rowid IN"));
            assert!(body.get("take_row_ids").is_none());

            // The server can return the physical rows in any order and batches.
            let data = arrow_array::record_batch!(
                ("id", Int32, [1, 5, 17]),
                ("_rowid", UInt64, [1, 5, 17])
            )
            .unwrap();
            let mut response = Vec::new();
            {
                let mut writer =
                    arrow_ipc::writer::FileWriter::try_new(&mut response, &data.schema()).unwrap();
                writer.write(&data.slice(0, 2)).unwrap();
                writer.write(&data.slice(2, 1)).unwrap();
                writer.finish().unwrap();
            }
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(response)
                .unwrap()
        });
        let mut take = table
            .take_row_ids(vec![17, 5, u64::MAX, 17, 1])
            .select(crate::query::Select::columns(&["id"]))
            .offset(1)
            .limit(3);
        if with_row_id {
            take = take.with_row_id();
        }
        let options = QueryExecutionOptions {
            max_batch_length: 1,
            ..Default::default()
        };
        let batches = if converted {
            table
                .base_table()
                .query(&AnyQuery::Query(take.into_request()), options)
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
        } else {
            take.execute_with_options(options)
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
        };
        assert!(batches.iter().all(|batch| batch.num_rows() <= 1));
        let actual = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(
            actual["id"]
                .as_primitive::<arrow_array::types::Int32Type>()
                .values()
                .as_ref(),
            &[5, 17, 1]
        );
        assert_eq!(actual.column_by_name("_rowid").is_some(), with_row_id);
    }

    #[tokio::test]
    async fn test_query_structured_fts() {
        let table =
            Table::new_with_handler_version("my_table", semver::Version::new(0, 6, 0), |request| {
                assert_eq!(request.method(), "POST");
                assert_eq!(request.url().path(), "/v1/table/my_table/query/");
                assert_eq!(
                    request.headers().get("Content-Type").unwrap(),
                    JSON_CONTENT_TYPE
                );

                let body = request.body().unwrap().as_bytes().unwrap();
                let body: serde_json::Value = serde_json::from_slice(body).unwrap();
                let expected_body = serde_json::json!({
                    "full_text_query": {
                        "query": {
                            "match": {
                                "terms": "hello world",
                                "column": "payload.text",
                                "boost": 1.0,
                                "fuzziness": 0,
                                "max_expansions": 50,
                                "operator": "Or",
                                "prefix_length": 0,
                                "document_granularity": "list_element",
                            },
                        }
                    },
                    "k": 10,
                    "vector": [],
                    "with_row_id": true,
                    "prefilter": true,
                    "version": null
                });
                assert_eq!(body, expected_body);

                let data = RecordBatch::try_new(
                    Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
                    vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
                )
                .unwrap();
                let response_body = write_ipc_file(&data);
                http::Response::builder()
                    .status(200)
                    .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                    .body(response_body)
                    .unwrap()
            });

        let _ = table
            .query()
            .full_text_search(FullTextSearchQuery::new_query(
                MatchQuery::new("hello world".to_owned())
                    .with_column(Some("payload.text".to_owned()))
                    .with_document_granularity(DocumentGranularity::ListElement)
                    .into(),
            ))
            .with_row_id()
            .limit(10)
            .execute()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_query_combined_fields_requires_structured_fts() {
        use lance_index::scalar::inverted::query::{
            BooleanQuery, BoostQuery, CombinedFieldsQuery, Occur,
        };

        let table = Table::new_with_handler_version::<&str>(
            "my_table",
            semver::Version::new(0, 2, 0),
            |request| {
                panic!(
                    "unexpected legacy FTS request: {:?}",
                    request_body_json(&request)
                )
            },
        );
        let combined: FtsQuery =
            CombinedFieldsQuery::try_new("hello world".into(), vec!["title".into(), "text".into()])
                .unwrap()
                .into();
        let term: FtsQuery = MatchQuery::new("hello".into())
            .with_column(Some("title".into()))
            .into();
        let boosted = BoostQuery::new(term.clone(), combined.clone(), None).into();
        for query in [
            combined.clone(),
            BooleanQuery::new(vec![(Occur::Must, combined.clone())]).into(),
            BooleanQuery::new(vec![(Occur::Should, combined.clone())]).into(),
            BooleanQuery::new(vec![(Occur::MustNot, boosted)]).into(),
            BoostQuery::new(combined, term, None).into(),
        ] {
            let result = table
                .query()
                .full_text_search(FullTextSearchQuery::new_query(query))
                .execute()
                .await;
            assert!(matches!(result, Err(Error::NotSupported { message })
                if message.contains("CombinedFields") && message.contains("0.3.0")));
        }
    }

    #[tokio::test]
    async fn test_query_fts_limit_rejected_on_enterprise() {
        let table = Table::new_with_handler::<&str>("my_table", |request| {
            panic!(
                "unexpected Enterprise FTS request: {:?}",
                request_body_json(&request)
            )
        });
        let fts_with_limit = FullTextSearchQuery::new("hello world".into()).limit(Some(3));

        let fts_err = table
            .query()
            .full_text_search(fts_with_limit.clone())
            .execute()
            .await
            .err()
            .expect("FullTextSearchQuery.limit must be rejected on Enterprise");
        assert!(matches!(
            fts_err,
            Error::NotSupported { message } if message.contains("FullTextSearchQuery.limit")
        ));

        let hybrid_err = table
            .query()
            .full_text_search(fts_with_limit)
            .nearest_to(&[1.0_f32, 2.0])
            .unwrap()
            .execute()
            .await
            .err()
            .expect("FullTextSearchQuery.limit on hybrid query must be rejected on Enterprise");
        assert!(matches!(
            hybrid_err,
            Error::NotSupported { message } if message.contains("FullTextSearchQuery.limit")
        ));
    }

    #[tokio::test]
    async fn test_vector_query_preserves_server_batch_length_by_default() {
        let total_rows = 2500_i32;
        let table = Table::new_with_handler("my_table", move |_request| {
            let ids = Int32Array::from_iter_values(0..total_rows);
            let dists =
                arrow_array::Float32Array::from_iter_values((0..total_rows).map(|i| i as f32));
            let batch = RecordBatch::try_from_iter([
                ("id", Arc::new(ids) as arrow_array::ArrayRef),
                ("_distance", Arc::new(dists) as arrow_array::ArrayRef),
            ])
            .unwrap();
            let response_body = write_ipc_file(&batch);
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(response_body)
                .unwrap()
        });

        // Default execute() uses use_server_batch_length=true and must not re-slice at 1024.
        let batches: Vec<RecordBatch> = table
            .vector_search(&[1.0_f32, 2.0])
            .unwrap()
            .limit(total_rows as usize)
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), total_rows as usize);

        // Explicit positive max_batch_length must still cap returned batch sizes.
        let capped: Vec<RecordBatch> = table
            .vector_search(&[1.0_f32, 2.0])
            .unwrap()
            .limit(total_rows as usize)
            .execute_with_options(QueryExecutionOptions {
                max_batch_length: 1000,
                use_server_batch_length: false,
                ..Default::default()
            })
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(
            capped.iter().map(|b| b.num_rows()).collect::<Vec<_>>(),
            vec![1000, 1000, 500]
        );
    }

    #[tokio::test]
    async fn test_query_boolean_and_boost_fts_rejected_on_legacy_server() {
        use lance_index::scalar::inverted::query::{BooleanQuery, BoostQuery, Occur};

        let table = Table::new_with_handler_version::<&str>(
            "my_table",
            semver::Version::new(0, 2, 0),
            |request| {
                panic!(
                    "unexpected legacy FTS request: {:?}",
                    request_body_json(&request)
                )
            },
        );
        let positive: FtsQuery = MatchQuery::new("rust".into())
            .with_column(Some("title".into()))
            .into();
        let negative: FtsQuery = MatchQuery::new("python".into())
            .with_column(Some("body".into()))
            .into();

        let boolean_query: FtsQuery = BooleanQuery::new(vec![
            (Occur::Must, positive.clone()),
            (Occur::MustNot, negative.clone()),
        ])
        .into();
        let boolean_result = table
            .query()
            .full_text_search(FullTextSearchQuery::new_query(boolean_query))
            .execute()
            .await;
        assert!(matches!(
            boolean_result,
            Err(Error::NotSupported { message })
                if message.contains("Boolean") && message.contains("0.3.0")
        ));

        let boost_query: FtsQuery = BoostQuery::new(positive, negative, Some(0.2)).into();
        let boost_result = table
            .query()
            .full_text_search(FullTextSearchQuery::new_query(boost_query))
            .execute()
            .await;
        assert!(matches!(
            boost_result,
            Err(Error::NotSupported { message })
                if message.contains("Boost") && message.contains("0.3.0")
        ));
    }

    #[tokio::test]
    async fn test_query_combined_fields_uses_structured_fts() {
        use lance_index::scalar::inverted::query::CombinedFieldsQuery;

        let table =
            Table::new_with_handler_version("my_table", semver::Version::new(0, 3, 0), |request| {
                let body = request.body().unwrap().as_bytes().unwrap();
                let body: serde_json::Value = serde_json::from_slice(body).unwrap();
                assert_eq!(
                    body["full_text_query"]["query"],
                    serde_json::json!({
                        "combined_fields": {
                            "query": "hello world",
                            "columns": ["title", "text"],
                            "boost": [2.0, 1.0],
                            "operator": "And"
                        }
                    })
                );

                let data = RecordBatch::try_new(
                    Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
                    vec![Arc::new(Int32Array::from(vec![1]))],
                )
                .unwrap();
                http::Response::builder()
                    .status(200)
                    .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                    .body(write_ipc_file(&data))
                    .unwrap()
            });

        table
            .query()
            .full_text_search(FullTextSearchQuery::new_query(
                CombinedFieldsQuery::try_new(
                    "hello world".into(),
                    vec!["title".into(), "text".into()],
                )
                .unwrap()
                .try_with_boosts(vec![2.0, 1.0])
                .unwrap()
                .with_operator(Operator::And)
                .into(),
            ))
            .execute()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_query_row_document_granularity_uses_structured_fts() {
        let table =
            Table::new_with_handler_version("my_table", semver::Version::new(0, 3, 0), |request| {
                let body = request.body().unwrap().as_bytes().unwrap();
                let body: serde_json::Value = serde_json::from_slice(body).unwrap();
                assert_eq!(
                    body["full_text_query"]["query"]["match"]["document_granularity"],
                    "row"
                );

                let data = RecordBatch::try_new(
                    Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
                    vec![Arc::new(Int32Array::from(vec![1]))],
                )
                .unwrap();
                http::Response::builder()
                    .status(200)
                    .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                    .body(write_ipc_file(&data))
                    .unwrap()
            });

        table
            .query()
            .full_text_search(FullTextSearchQuery::new_query(
                MatchQuery::new("hello world".to_owned())
                    .with_column(Some("payload.text".to_owned()))
                    .with_document_granularity(DocumentGranularity::Row)
                    .into(),
            ))
            .execute()
            .await
            .unwrap();
    }

    #[rstest]
    #[case(DEFAULT_SERVER_VERSION.clone())]
    #[case(semver::Version::new(0, 3, 0))]
    #[case(semver::Version::new(0, 5, 0))]
    #[tokio::test]
    async fn test_query_document_granularity_requires_server_support(
        #[case] version: semver::Version,
    ) {
        let table =
            Table::new_with_handler_version("my_table", version, |_| -> http::Response<String> {
                panic!("unsupported remote query must fail before sending a request")
            });

        let result = table
            .query()
            .full_text_search(FullTextSearchQuery::new_query(
                MatchQuery::new("hello world".to_owned())
                    .with_column(Some("payload.text".to_owned()))
                    .with_document_granularity(DocumentGranularity::ListElement)
                    .into(),
            ))
            .execute()
            .await;
        let Err(err) = result else {
            panic!("legacy remote query unexpectedly succeeded")
        };

        assert!(err.to_string().contains(
            "document granularity requires LanceDB Enterprise server version 0.6.0 or later"
        ));
    }

    #[rstest]
    #[case(DEFAULT_SERVER_VERSION.clone())]
    #[case(semver::Version::new(0, 2, 0))]
    #[tokio::test]
    async fn test_batch_queries(#[case] version: semver::Version) {
        let table = Table::new_with_handler_version("my_table", version.clone(), move |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/query/");
            assert_eq!(
                request.headers().get("Content-Type").unwrap(),
                JSON_CONTENT_TYPE
            );
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            let query_vectors = body["vector"].as_array().unwrap();
            let version = ServerVersion(version.clone());
            let data = if version.support_multivector() {
                assert_eq!(query_vectors.len(), 2);
                assert_eq!(query_vectors[0].as_array().unwrap().len(), 3);
                assert_eq!(query_vectors[1].as_array().unwrap().len(), 3);
                RecordBatch::try_new(
                    Arc::new(Schema::new(vec![
                        Field::new("a", DataType::Int32, false),
                        Field::new("query_index", DataType::Int32, false),
                    ])),
                    vec![
                        Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5, 6])),
                        Arc::new(Int32Array::from(vec![0, 0, 0, 1, 1, 1])),
                    ],
                )
                .unwrap()
            } else {
                // it's single flat vector, so here the length is dim
                assert_eq!(query_vectors.len(), 3);
                RecordBatch::try_new(
                    Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
                    vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
                )
                .unwrap()
            };

            let response_body = write_ipc_file(&data);
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(response_body)
                .unwrap()
        });

        let query = table
            .query()
            .nearest_to(vec![0.1, 0.2, 0.3])
            .unwrap()
            .add_query_vector(vec![0.4, 0.5, 0.6])
            .unwrap();

        let results = query
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let results = concat_batches(&results[0].schema(), &results).unwrap();

        let query_index = results["query_index"].as_primitive::<Int32Type>();
        // We don't guarantee order.
        assert!(query_index.values().contains(&0));
        assert!(query_index.values().contains(&1));
    }

    #[rstest::rstest]
    #[case::execute(false)]
    #[case::execute_async(true)]
    #[tokio::test]
    async fn test_create_index_progress_not_supported(#[case] background: bool) {
        let table = Table::new_with_handler("my_table", |_| -> http::Response<String> {
            panic!("unsupported index progress callbacks must not send requests to the server");
        });
        let builder = table
            .create_index(&["vector"], Index::Auto)
            .progress(Arc::new(lance::index::NoopIndexBuildProgress));
        let result = if background {
            builder.execute_async().await.map(|_| ())
        } else {
            builder.execute().await
        };
        assert_not_supported_error(
            result.unwrap_err(),
            "IndexBuilder::progress is only supported for LanceDB Embedded tables. For LanceDB Enterprise, use execute_async() and Job::wait_with_progress().",
        );
    }

    #[tokio::test]
    async fn test_create_index() {
        let cases = [
            (
                "IVF_FLAT",
                json!({
                    "metric_type": "hamming",
                    "sample_rate": 256,
                    "max_iterations": 50,
                }),
                Index::IvfFlat(IvfFlatIndexBuilder::default().distance_type(DistanceType::Hamming)),
            ),
            (
                "IVF_FLAT",
                json!({
                    "metric_type": "hamming",
                    "num_partitions": 128,
                    "sample_rate": 256,
                    "max_iterations": 50,
                }),
                Index::IvfFlat(
                    IvfFlatIndexBuilder::default()
                        .distance_type(DistanceType::Hamming)
                        .num_partitions(128),
                ),
            ),
            (
                "IVF_PQ",
                json!({
                    "metric_type": "l2",
                    "sample_rate": 256,
                    "max_iterations": 50,
                }),
                Index::IvfPq(Default::default()),
            ),
            (
                "IVF_PQ",
                json!({
                    "metric_type": "cosine",
                    "num_partitions": 128,
                    "num_bits": 4,
                    "sample_rate": 256,
                    "max_iterations": 50,
                }),
                Index::IvfPq(
                    IvfPqIndexBuilder::default()
                        .distance_type(DistanceType::Cosine)
                        .num_partitions(128)
                        .num_bits(4),
                ),
            ),
            (
                "IVF_PQ",
                json!({
                    "metric_type": "l2",
                    "num_sub_vectors": 16,
                    "sample_rate": 512,
                    "max_iterations": 100,
                }),
                Index::IvfPq(
                    IvfPqIndexBuilder::default()
                        .num_sub_vectors(16)
                        .sample_rate(512)
                        .max_iterations(100),
                ),
            ),
            (
                "IVF_HNSW_SQ",
                json!({
                    "metric_type": "l2",
                    "sample_rate": 256,
                    "max_iterations": 50,
                    "m": 20,
                    "ef_construction": 300,
                }),
                Index::IvfHnswSq(Default::default()),
            ),
            (
                "IVF_HNSW_SQ",
                json!({
                    "metric_type": "l2",
                    "num_partitions": 128,
                    "sample_rate": 256,
                    "max_iterations": 50,
                    "m": 40,
                    "ef_construction": 500,
                }),
                Index::IvfHnswSq(
                    IvfHnswSqIndexBuilder::default()
                        .distance_type(DistanceType::L2)
                        .num_partitions(128)
                        .num_edges(40)
                        .ef_construction(500),
                ),
            ),
            (
                "IVF_HNSW_FLAT",
                json!({
                    "metric_type": "l2",
                    "sample_rate": 256,
                    "max_iterations": 50,
                    "m": 20,
                    "ef_construction": 300,
                }),
                Index::IvfHnswFlat(Default::default()),
            ),
            (
                "IVF_HNSW_FLAT",
                json!({
                    "metric_type": "cosine",
                    "num_partitions": 64,
                    "sample_rate": 256,
                    "max_iterations": 50,
                    "m": 40,
                    "ef_construction": 500,
                }),
                Index::IvfHnswFlat(
                    IvfHnswFlatIndexBuilder::default()
                        .distance_type(DistanceType::Cosine)
                        .num_partitions(64)
                        .num_edges(40)
                        .ef_construction(500),
                ),
            ),
            (
                "IVF_SQ",
                json!({
                    "metric_type": "l2",
                    "sample_rate": 256,
                    "max_iterations": 50,
                }),
                Index::IvfSq(Default::default()),
            ),
            (
                "IVF_SQ",
                json!({
                    "metric_type": "cosine",
                    "num_partitions": 64,
                    "sample_rate": 256,
                    "max_iterations": 50,
                }),
                Index::IvfSq(
                    IvfSqIndexBuilder::default()
                        .distance_type(DistanceType::Cosine)
                        .num_partitions(64),
                ),
            ),
            (
                "IVF_RQ",
                json!({
                    "metric_type": "l2",
                    "sample_rate": 256,
                    "max_iterations": 50,
                }),
                Index::IvfRq(Default::default()),
            ),
            (
                "IVF_RQ",
                json!({
                    "metric_type": "cosine",
                    "num_partitions": 64,
                    "num_bits": 8,
                    "sample_rate": 256,
                    "max_iterations": 50,
                }),
                Index::IvfRq(
                    IvfRqIndexBuilder::default()
                        .distance_type(DistanceType::Cosine)
                        .num_partitions(64)
                        .num_bits(8),
                ),
            ),
            // HNSW_PQ isn't yet supported on SaaS
            ("BTREE", json!({}), Index::BTree(Default::default())),
            ("BITMAP", json!({}), Index::Bitmap(Default::default())),
            ("ZONEMAP", json!({}), Index::ZoneMap(Default::default())),
            ("NGRAM", json!({}), Index::NGram(Default::default())),
            (
                "BLOOM_FILTER",
                json!({}),
                Index::BloomFilter(Default::default()),
            ),
            ("RTREE", json!({}), Index::RTree(Default::default())),
            (
                "BLOOM_FILTER",
                json!({"number_of_items": 4096, "probability": 0.01}),
                Index::BloomFilter(
                    crate::index::scalar::BloomFilterIndexBuilder::default()
                        .number_of_items(4096)
                        .unwrap()
                        .probability(0.01)
                        .unwrap(),
                ),
            ),
            (
                "RTREE",
                json!({"page_size": 1024}),
                Index::RTree(
                    crate::index::scalar::RTreeIndexBuilder::default()
                        .page_size(1024)
                        .unwrap(),
                ),
            ),
            (
                "LABEL_LIST",
                json!({}),
                Index::LabelList(Default::default()),
            ),
            (
                "FTS",
                serde_json::to_value(InvertedIndexParams::default()).unwrap(),
                Index::FTS(Default::default()),
            ),
            (
                "FTS",
                {
                    let mut body = serde_json::to_value(InvertedIndexParams::default()).unwrap();
                    body["block_size"] = 256.into();
                    body
                },
                Index::FTS(InvertedIndexParams::default().block_size(256).unwrap()),
            ),
            (
                "FTS",
                {
                    let mut body = serde_json::to_value(InvertedIndexParams::default()).unwrap();
                    body["custom_stop_words"] = json!(["cat", " cat ", "CAT"]);
                    body
                },
                Index::FTS(InvertedIndexParams::default().custom_stop_words(Some(vec![
                    "cat".to_string(),
                    " cat ".to_string(),
                    "CAT".to_string(),
                ]))),
            ),
            (
                "FTS",
                {
                    let mut body = serde_json::to_value(InvertedIndexParams::default()).unwrap();
                    body["document_granularity"] = "list_element".into();
                    body
                },
                Index::FTS(
                    InvertedIndexParams::default()
                        .document_granularity(DocumentGranularity::ListElement),
                ),
            ),
            (
                "FTS",
                {
                    let mut body = serde_json::to_value(InvertedIndexParams::default()).unwrap();
                    body["base_tokenizer"] = "code".into();
                    body["stem"] = false.into();
                    body["remove_stop_words"] = false.into();
                    body["split_identifiers"] = true.into();
                    body["split_on_numerics"] = false.into();
                    body["preserve_original"] = true.into();
                    body["index_operators"] = true.into();
                    body
                },
                Index::FTS(
                    InvertedIndexParams::default()
                        .base_tokenizer("code".to_string())
                        .split_identifiers(true)
                        .split_on_numerics(false)
                        .preserve_original(true)
                        .index_operators(true),
                ),
            ),
        ];

        for (index_type, expected_body, index) in cases {
            let data_type = match &index {
                Index::FTS(params) if params.get_document_granularity().is_list_element() => {
                    DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)))
                }
                Index::FTS(_) => DataType::Utf8,
                _ => DataType::Int32,
            };
            let schema = Schema::new(vec![Field::new("a", data_type, false)]);
            let table = Table::new_with_handler_version(
                "my_table",
                semver::Version::new(0, 6, 0),
                move |request| {
                    assert_eq!(request.method(), "POST");
                    match request.url().path() {
                        "/v1/table/my_table/describe/" => http::Response::builder()
                            .status(200)
                            .body(describe_response(&schema))
                            .unwrap(),
                        "/v1/table/my_table/create_index/" => {
                            assert_eq!(
                                request.headers().get("Content-Type").unwrap(),
                                JSON_CONTENT_TYPE
                            );
                            let body = request.body().unwrap().as_bytes().unwrap();
                            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
                            let mut expected_body = expected_body.clone();
                            expected_body["column"] = "a".into();
                            expected_body[INDEX_TYPE_KEY] = index_type.into();

                            assert_eq!(body, expected_body);

                            http::Response::builder()
                                .status(200)
                                .body("{}".to_string())
                                .unwrap()
                        }
                        path => panic!("Unexpected path: {}", path),
                    }
                },
            );

            table.create_index(&["a"], index).execute().await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_create_index_forwards_name_and_replace_false_on_existing_route() {
        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.method(), "POST");
            match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
                    http::Response::builder()
                        .status(200)
                        .body(describe_response(&schema))
                        .unwrap()
                }
                "/v1/table/my_table/create_index/" => {
                    let body = request.body().unwrap().as_bytes().unwrap();
                    let body: serde_json::Value = serde_json::from_slice(body).unwrap();
                    assert_eq!(body["replace"], json!(false));
                    assert_eq!(body["name"], json!("a_idx-1..v2"));

                    http::Response::builder()
                        .status(200)
                        .body("{}".to_string())
                        .unwrap()
                }
                path => panic!("Unexpected path: {}", path),
            }
        });

        table
            .create_index(&["a"], Index::BTree(Default::default()))
            .replace(false)
            .name("a_idx-1..v2".to_string())
            .execute()
            .await
            .unwrap();
    }

    /// Generic index requests use `PLUGIN` and a separate `plugin_type`. Params
    /// stay nested so they cannot replace routing fields or request metadata.
    #[tokio::test]
    async fn test_create_plugin_index_nests_params() {
        use crate::index::scalar::PluginIndexBuilder;

        let colliding_params = json!({
            "column": "not_a",
            "name": "not_my_index",
            "replace": true,
            "index_type": "BTREE",
            "plugin_type": "ZONEMAP",
            "branch": "not_my_branch",
            "keys": ["label", "confidence"],
        });
        let cases = [
            (
                PluginIndexBuilder::new(" ZoneMap ").unwrap(),
                None,
                true,
                json!({"column": "a", "index_type": "PLUGIN", "plugin_type": "ZONEMAP"}),
            ),
            (
                PluginIndexBuilder::new("BloomFilter")
                    .unwrap()
                    .params(json!({"number_of_items": 4096}))
                    .unwrap(),
                None,
                true,
                json!({
                    "column": "a",
                    "index_type": "PLUGIN",
                    "plugin_type": "BLOOMFILTER",
                    "params": {"number_of_items": 4096},
                }),
            ),
            (
                PluginIndexBuilder::new("listelement")
                    .unwrap()
                    .params(colliding_params.clone())
                    .unwrap(),
                Some("my_index"),
                false,
                json!({
                    "column": "a",
                    "index_type": "PLUGIN",
                    "plugin_type": "LISTELEMENT",
                    "name": "my_index",
                    "replace": false,
                    "params": colliding_params,
                }),
            ),
            (
                PluginIndexBuilder::new("zonemap")
                    .unwrap()
                    .params(json!({}))
                    .unwrap(),
                None,
                true,
                json!({"column": "a", "index_type": "PLUGIN", "plugin_type": "ZONEMAP", "params": {}}),
            ),
        ];

        for (plugin, name, replace, expected_body) in cases {
            let table = Table::new_with_handler("my_table", move |request| {
                assert_eq!(request.method(), "POST");
                match request.url().path() {
                    "/v1/table/my_table/describe/" => {
                        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
                        http::Response::builder()
                            .status(200)
                            .body(describe_response(&schema))
                            .unwrap()
                    }
                    "/v1/table/my_table/create_index/" => {
                        let body = request.body().unwrap().as_bytes().unwrap();
                        let body: serde_json::Value = serde_json::from_slice(body).unwrap();
                        assert_eq!(body, expected_body);
                        http::Response::builder()
                            .status(200)
                            .body("{}".to_string())
                            .unwrap()
                    }
                    path => panic!("Unexpected path: {}", path),
                }
            });

            let mut builder = table
                .create_index(&["a"], Index::Plugin(plugin))
                .replace(replace);
            if let Some(name) = name {
                builder = builder.name(name.to_string());
            }
            builder.execute().await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_create_index_returns_job() {
        let describe_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let describe_calls_in_handler = describe_calls.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.method(), "POST");
            match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
                    http::Response::builder()
                        .status(200)
                        .body(describe_response(&schema))
                        .unwrap()
                }
                "/v1/table/my_table/create_index/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"job_id": "job-123"}"#.to_string())
                    .unwrap(),
                "/v1/jobs/describe" => {
                    let body = request.body().unwrap().as_bytes().unwrap();
                    let body: serde_json::Value = serde_json::from_slice(body).unwrap();
                    assert_eq!(body["job_id"], "job-123");
                    let state = if describe_calls_in_handler
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                        == 0
                    {
                        "IN_PROGRESS"
                    } else {
                        "DONE"
                    };
                    http::Response::builder()
                        .status(200)
                        .body(format!(
                            r#"{{"job_id": "job-123", "job_state": "{state}"}}"#
                        ))
                        .unwrap()
                }
                "/v1/jobs/cancel" => {
                    let body = request.body().unwrap().as_bytes().unwrap();
                    let body: serde_json::Value = serde_json::from_slice(body).unwrap();
                    assert_eq!(body["job_id"], "job-123");
                    http::Response::builder()
                        .status(200)
                        .body("{}".to_string())
                        .unwrap()
                }
                path => panic!("Unexpected path: {}", path),
            }
        });

        let job = table
            .create_index(&["a"], Index::BTree(Default::default()))
            .execute_async()
            .await
            .unwrap();
        assert_eq!(job.id(), Some("job-123"));
        job.wait().await.unwrap();
        assert_eq!(describe_calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        job.cancel().await.unwrap();
    }

    /// An unrecognized state is treated as still running, so the client keeps
    /// polling rather than reporting a wrong terminal outcome.
    #[tokio::test]
    async fn test_job_wait_treats_unknown_state_as_running() {
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_in_handler = calls.clone();
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
                    http::Response::builder()
                        .status(200)
                        .body(describe_response(&schema))
                        .unwrap()
                }
                "/v1/table/my_table/create_index/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"job_id": "job-unknown"}"#.to_string())
                    .unwrap(),
                "/v1/jobs/describe" => {
                    let state = if calls_in_handler
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                        == 0
                    {
                        "SOMETHING_NEW"
                    } else {
                        "DONE"
                    };
                    http::Response::builder()
                        .status(200)
                        .body(format!(
                            r#"{{"job_id": "job-unknown", "job_state": "{state}"}}"#
                        ))
                        .unwrap()
                }
                path => panic!("Unexpected path: {}", path),
            });

        let job = table
            .create_index(&["a"], Index::BTree(Default::default()))
            .execute_async()
            .await
            .unwrap();
        job.wait().await.unwrap();
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_job_wait_surfaces_failure() {
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
                    http::Response::builder()
                        .status(200)
                        .body(describe_response(&schema))
                        .unwrap()
                }
                "/v1/table/my_table/create_index/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"job_id": "job-err"}"#.to_string())
                    .unwrap(),
                "/v1/jobs/describe" => http::Response::builder()
                    .status(200)
                    .body(r#"{"job_id": "job-err", "job_state": "FAILED"}"#.to_string())
                    .unwrap(),
                path => panic!("Unexpected path: {}", path),
            });

        let job = table
            .create_index(&["a"], Index::BTree(Default::default()))
            .execute_async()
            .await
            .unwrap();
        let err = job.wait().await.unwrap_err();
        let crate::Error::JobFailed { failure, .. } = &err else {
            panic!("expected JobFailed, got {err:?}");
        };
        // The server said only that it failed, so nothing may be invented.
        assert!(failure.message.is_none(), "{failure:?}");
        assert!(failure.phase.is_none(), "{failure:?}");
        assert!(failure.traceback.is_none(), "{failure:?}");
        assert!(failure.retryable.is_none(), "{failure:?}");
        assert_eq!(err.to_string(), "Job job-err failed");
    }

    /// A server that reports why the job failed has that reason surfaced
    /// verbatim rather than replaced with a generic message.
    #[tokio::test]
    async fn test_job_wait_reports_the_server_failure_reason() {
        let table = Table::new_with_handler("my_table", move |request| {
            match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
                    http::Response::builder()
                        .status(200)
                        .body(describe_response(&schema))
                        .unwrap()
                }
                "/v1/table/my_table/create_index/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"job_id": "job-err"}"#.to_string())
                    .unwrap(),
                "/v1/jobs/describe" => http::Response::builder()
                    .status(200)
                    .body(
                        r#"{"job_id": "job-err", "job_state": "FAILED", "failure": {"phase": "commit", "message": "preempted", "traceback": "Traceback (most recent call last):\nValueError: preempted", "retryable": true}}"#
                            .to_string(),
                    )
                    .unwrap(),
                path => panic!("Unexpected path: {}", path),
            }
        });

        let job = table
            .create_index(&["a"], Index::BTree(Default::default()))
            .execute_async()
            .await
            .unwrap();
        let err = job.wait().await.unwrap_err();
        let crate::Error::JobFailed { failure, .. } = &err else {
            panic!("expected JobFailed, got {err:?}");
        };
        assert_eq!(failure.message.as_deref(), Some("preempted"));
        assert_eq!(
            failure.traceback.as_deref(),
            Some("Traceback (most recent call last):\nValueError: preempted")
        );
        assert_eq!(failure.phase.as_deref(), Some("commit"));
        assert_eq!(failure.retryable, Some(true));
        assert_eq!(err.to_string(), "Job job-err failed: preempted (in commit)");
    }

    // The name-based endpoint deliberately exposes an already-ready old index.
    // A replacement must wait on the new job, not mistake that index for success.
    fn index_wait_fixture(
        job_id: Option<&'static str>,
        terminal_state: &'static str,
    ) -> (
        Table,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let job_polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let index_polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let jobs = job_polls.clone();
        let indices = index_polls.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let body = match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
                    return http::Response::builder()
                        .status(200)
                        .body(describe_response(&schema))
                        .unwrap();
                }
                "/v1/table/my_table/create_index/" => {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    // Replacement is the default and omitted from the wire body.
                    assert!(body.get("replace").is_none());
                    match job_id {
                        Some(id) => json!({"job_id": id}),
                        None => json!({}),
                    }
                }
                "/v1/jobs/describe" => {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["job_id"], json!(job_id.unwrap()));
                    let poll = jobs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    json!({
                        "job_id": job_id.unwrap(),
                        "job_state": if poll == 0 { "IN_PROGRESS" } else { terminal_state },
                        "failure": {"phase": "build", "message": "invalid index config",
                                    "retryable": false}
                    })
                }
                "/v1/table/my_table/index/list/" => {
                    indices.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    json!({"indexes": [{"index_name": "a_idx", "columns": ["a"],
                        "index_uuid": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
                        "index_status": "done"}]})
                }
                "/v1/table/my_table/index/a_idx/stats/" => json!({
                    "num_indexed_rows": 100, "num_unindexed_rows": 0, "index_type": "BTREE"
                }),
                path => panic!("Unexpected path: {path}"),
            };
            http::Response::builder()
                .status(200)
                .body(body.to_string())
                .unwrap()
        });
        (table, job_polls, index_polls)
    }

    #[tokio::test]
    async fn test_create_index_wait_timeout_tracks_job() {
        for state in ["DONE", "FAILED", "CANCELLED"] {
            let (table, jobs, indices) = index_wait_fixture(Some("new-index-job"), state);
            let result = table
                .create_index(&["a"], Index::BTree(Default::default()))
                .replace(true)
                .wait_timeout(Duration::from_secs(2))
                .execute()
                .await;
            match state {
                "DONE" => result.unwrap(),
                "FAILED" => match result.unwrap_err() {
                    Error::JobFailed { job_id, failure } => {
                        assert_eq!(job_id.as_deref(), Some("new-index-job"));
                        assert_eq!(failure.message.as_deref(), Some("invalid index config"));
                        assert_eq!(failure.phase.as_deref(), Some("build"));
                    }
                    error => panic!("Expected job failure, got {error:?}"),
                },
                "CANCELLED" => assert!(matches!(result, Err(Error::JobCancelled { .. }))),
                _ => unreachable!(),
            }
            assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 2);
            assert_eq!(indices.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn test_create_index_wait_timeout_bounds_job_polling() {
        let (table, jobs, indices) = index_wait_fixture(Some("new-index-job"), "IN_PROGRESS");
        let error = table
            .create_index(&["a"], Index::BTree(Default::default()))
            .replace(true)
            .wait_timeout(Duration::from_millis(10))
            .execute()
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Timeout { message } if message.contains("new-index-job")));
        assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(indices.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_create_index_wait_timeout_legacy_fallback() {
        let (table, jobs, indices) = index_wait_fixture(None, "DONE");
        table
            .create_index(&["a"], Index::BTree(Default::default()))
            .replace(true)
            .wait_timeout(Duration::from_secs(2))
            .execute()
            .await
            .unwrap();
        assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(indices.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_create_index_wait_timeout_legacy_fallback_resolves_default_name() {
        // 1. Case-insensitive column input ("A" for schema column "a")
        let (table, jobs, indices) = index_wait_fixture(None, "DONE");
        table
            .create_index(&["A"], Index::BTree(Default::default()))
            .replace(true)
            .wait_timeout(Duration::from_millis(200))
            .execute()
            .await
            .unwrap();
        assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(indices.load(std::sync::atomic::Ordering::SeqCst), 1);

        // 2. Quoted special-character column preserves backticks for legacy servers
        // while still canonicalizing case ("`USER-ID`" -> "`user-id`" -> "`user-id`_idx").
        let stats_paths = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let stats_paths_clone = stats_paths.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let body = match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    let schema = Schema::new(vec![Field::new("user-id", DataType::Int32, false)]);
                    return http::Response::builder()
                        .status(200)
                        .body(describe_response(&schema))
                        .unwrap();
                }
                "/v1/table/my_table/create_index/" => {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["column"], json!("`user-id`"));
                    json!({})
                }
                "/v1/table/my_table/index/list/" => json!({
                    "indexes": [
                        {
                            "index_name": "`user-id`_idx",
                            "index_type": "BTREE",
                            "columns": ["`user-id`"],
                            "index_uuid": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
                            "index_status": "done"
                        }
                    ]
                }),
                path if path.ends_with("/stats/") => {
                    stats_paths_clone.lock().unwrap().push(path.to_string());
                    json!({
                        "num_indexed_rows": 100,
                        "num_unindexed_rows": 0,
                        "index_type": "BTREE"
                    })
                }
                path => panic!("Unexpected path: {path}"),
            };
            http::Response::builder()
                .status(200)
                .body(body.to_string())
                .unwrap()
        });

        table
            .create_index(&["`USER-ID`"], Index::BTree(Default::default()))
            .wait_timeout(Duration::from_millis(200))
            .execute()
            .await
            .unwrap();

        assert_eq!(
            *stats_paths.lock().unwrap(),
            vec!["/v1/table/my_table/index/%60user-id%60_idx/stats/"]
        );

        // 3. Raw special-character column ("user-id" -> wire "`user-id`") still
        // matches servers that strip backticks from the default index name ("user-id_idx").
        let stats_paths = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let stats_paths_clone = stats_paths.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let body = match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    let schema = Schema::new(vec![Field::new("user-id", DataType::Int32, false)]);
                    return http::Response::builder()
                        .status(200)
                        .body(describe_response(&schema))
                        .unwrap();
                }
                "/v1/table/my_table/create_index/" => {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["column"], json!("`user-id`"));
                    json!({})
                }
                "/v1/table/my_table/index/list/" => json!({
                    "indexes": [
                        {
                            "index_name": "user-id_idx",
                            "index_type": "BTREE",
                            "columns": ["user-id"],
                            "index_uuid": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
                            "index_status": "done"
                        }
                    ]
                }),
                path if path.ends_with("/stats/") => {
                    stats_paths_clone.lock().unwrap().push(path.to_string());
                    json!({
                        "num_indexed_rows": 100,
                        "num_unindexed_rows": 0,
                        "index_type": "BTREE"
                    })
                }
                path => panic!("Unexpected path: {path}"),
            };
            http::Response::builder()
                .status(200)
                .body(body.to_string())
                .unwrap()
        });

        table
            .create_index(&["user-id"], Index::BTree(Default::default()))
            .wait_timeout(Duration::from_millis(200))
            .execute()
            .await
            .unwrap();

        assert_eq!(
            *stats_paths.lock().unwrap(),
            vec!["/v1/table/my_table/index/user-id_idx/stats/"]
        );
    }

    #[tokio::test]
    async fn test_create_index_wait_timeout_absent_does_not_poll() {
        let (table, jobs, indices) = index_wait_fixture(Some("new-index-job"), "IN_PROGRESS");
        table
            .create_index(&["a"], Index::BTree(Default::default()))
            .replace(true)
            .execute()
            .await
            .unwrap();
        assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(indices.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_create_index_wait_timeout_preserves_maximum() {
        let (table, jobs, indices) = index_wait_fixture(Some("new-index-job"), "DONE");
        let error = table
            .create_index(&["a"], Index::BTree(Default::default()))
            .replace(true)
            .wait_timeout(Duration::from_secs(2 * 60 * 60 + 1))
            .execute()
            .await
            .unwrap_err();
        assert!(matches!(error, Error::InvalidInput { .. }));
        assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(indices.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_create_index_wait_timeout_exceeding_maximum_sends_no_http() {
        let table = Table::new_with_handler::<&str>("my_table", |request| {
            panic!(
                "wait_timeout exceeding MAX_WAIT must fail before HTTP, got: {}",
                request.url().path()
            )
        });
        let too_long = Duration::from_secs(2 * 60 * 60 + 1);

        let sync_err = table
            .create_index(&["a"], Index::BTree(Default::default()))
            .wait_timeout(too_long)
            .execute()
            .await
            .unwrap_err();
        assert!(matches!(sync_err, Error::InvalidInput { .. }));

        let async_err = table
            .create_index(&["a"], Index::BTree(Default::default()))
            .wait_timeout(too_long)
            .execute_async()
            .await
            .unwrap_err();
        assert!(matches!(async_err, Error::InvalidInput { .. }));
    }

    /// Servers that return no job id (e.g. an empty create-index response)
    /// yield an already-done job.
    #[tokio::test]
    async fn test_create_index_without_job_id_is_done() {
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
                    http::Response::builder()
                        .status(200)
                        .body(describe_response(&schema))
                        .unwrap()
                }
                "/v1/table/my_table/create_index/" => http::Response::builder()
                    .status(200)
                    .body("{}".to_string())
                    .unwrap(),
                path => panic!("Unexpected path: {}", path),
            });

        let job = table
            .create_index(&["a"], Index::BTree(Default::default()))
            .execute_async()
            .await
            .unwrap();
        job.wait().await.unwrap();
        job.cancel().await.unwrap();
    }

    #[tokio::test]
    async fn test_create_index_nested_field_paths() {
        let schema = nested_index_schema();
        let expected_requests = Arc::new(vec![
            json!({
                "column": "rowId",
                "index_type": "BTREE",
            }),
            json!({
                "column": "`row-id`",
                "index_type": "BTREE",
            }),
            json!({
                "column": "userId",
                "index_type": "BTREE",
            }),
            json!({
                "column": "MetaData.userId",
                "index_type": "BTREE",
            }),
            json!({
                "column": "metadata.user_id",
                "index_type": "BTREE",
            }),
            json!({
                "column": "image.embedding",
                "index_type": "IVF_PQ",
                "metric_type": "l2",
            }),
            json!({
                "column": "payload.bytes",
                "index_type": "BTREE",
            }),
            {
                let mut body = serde_json::to_value(InvertedIndexParams::default()).unwrap();
                body["column"] = "payload.text".into();
                body["index_type"] = "FTS".into();
                body
            },
            {
                let mut body = serde_json::to_value(InvertedIndexParams::default()).unwrap();
                body["column"] = "docs.content".into();
                body["index_type"] = "FTS".into();
                body
            },
            {
                let mut body = serde_json::to_value(InvertedIndexParams::default()).unwrap();
                body["column"] = "docs.content".into();
                body["index_type"] = "FTS".into();
                body["document_granularity"] = "list_element".into();
                body
            },
            json!({
                "column": "`meta-data`.`user-id`",
                "index_type": "BTREE",
            }),
            json!({
                "column": "literal.`a.b`",
                "index_type": "BTREE",
            }),
        ]);
        let request_idx = Arc::new(AtomicUsize::new(0));
        let table = Table::new_with_handler_version("my_table", semver::Version::new(0, 6, 0), {
            let schema = schema.clone();
            let expected_requests = expected_requests.clone();
            let request_idx = request_idx.clone();
            move |request| {
                assert_eq!(request.method(), "POST");
                match request.url().path() {
                    "/v1/table/my_table/describe/" => http::Response::builder()
                        .status(200)
                        .body(describe_response(&schema))
                        .unwrap(),
                    "/v1/table/my_table/create_index/" => {
                        assert_eq!(
                            request.headers().get("Content-Type").unwrap(),
                            JSON_CONTENT_TYPE
                        );
                        let idx = request_idx.fetch_add(1, Ordering::SeqCst);
                        let body = request.body().unwrap().as_bytes().unwrap();
                        let body: serde_json::Value = serde_json::from_slice(body).unwrap();
                        assert_eq!(body, expected_requests[idx]);
                        http::Response::builder()
                            .status(200)
                            .body("{}".to_string())
                            .unwrap()
                    }
                    path => panic!("Unexpected path: {}", path),
                }
            }
        });

        table
            .create_index(&["rowId"], Index::BTree(Default::default()))
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["`ROW-ID`"], Index::BTree(Default::default()))
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["userId"], Index::BTree(Default::default()))
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["MetaData.userId"], Index::BTree(Default::default()))
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["Metadata.USER_ID"], Index::BTree(Default::default()))
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["Image.Embedding"], Index::Auto)
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["Payload.Bytes"], Index::Auto)
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["Payload.Text"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["Docs.Content"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();
        table
            .create_index(
                &["Docs.Content"],
                Index::FTS(
                    InvertedIndexParams::default()
                        .document_granularity(DocumentGranularity::ListElement),
                ),
            )
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["`META-DATA`.`USER-ID`"], Index::BTree(Default::default()))
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["literal.`A.B`"], Index::BTree(Default::default()))
            .execute()
            .await
            .unwrap();

        assert_eq!(request_idx.load(Ordering::SeqCst), expected_requests.len());
    }

    #[tokio::test]
    async fn test_create_list_element_fts_requires_server_support() {
        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 5, 0),
            |_| -> http::Response<String> {
                panic!("unsupported index creation must fail before sending a request")
            },
        );

        let result = table
            .create_index(
                &["docs.content"],
                Index::FTS(
                    InvertedIndexParams::default()
                        .document_granularity(DocumentGranularity::ListElement),
                ),
            )
            .execute()
            .await;

        assert!(result.unwrap_err().to_string().contains(
            "document granularity requires LanceDB Enterprise server version 0.6.0 or later"
        ));
    }

    #[tokio::test]
    async fn test_list_indices() {
        let schema = Schema::new(vec![
            Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 8),
                false,
            ),
            Field::new(
                "metadata",
                DataType::Struct(vec![Field::new("my.column", DataType::Utf8, true)].into()),
                false,
            ),
        ]);
        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.method(), "POST");

            let response_body = match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    return http::Response::builder()
                        .status(200)
                        .body(describe_response(&schema))
                        .unwrap();
                }
                "/v1/table/my_table/index/list/" => {
                    serde_json::json!({
                        "indexes": [
                            {
                                "index_name": "vector_idx",
                                "index_uuid": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
                                "columns": ["vector"],
                                "index_status": "done",
                            },
                            {
                                "index_name": "my_idx",
                                "index_uuid": "34255f64-5717-4562-b3fc-2c963f66afa6",
                                "columns": ["metadata.`my.column`"],
                                "index_status": "done",
                            },
                        ]
                    })
                }
                "/v1/table/my_table/index/vector_idx/stats/" => {
                    serde_json::json!({
                        "num_indexed_rows": 100000,
                        "num_unindexed_rows": 0,
                        "index_type": "IVF_PQ",
                        "distance_type": "l2"
                    })
                }
                "/v1/table/my_table/index/my_idx/stats/" => {
                    serde_json::json!({
                        "num_indexed_rows": 100000,
                        "num_unindexed_rows": 0,
                        "index_type": "LABEL_LIST"
                    })
                }
                path => panic!("Unexpected path: {}", path),
            };
            http::Response::builder()
                .status(200)
                .body(serde_json::to_string(&response_body).unwrap())
                .unwrap()
        });

        let indices = table.list_indices().await.unwrap();
        let expected = vec![
            IndexConfig {
                name: "vector_idx".into(),
                index_type: IndexType::IvfPq,
                columns: vec!["vector".into()],
                index_uuid: None,
                type_url: None,
                created_at: None,
                num_indexed_rows: None,
                num_unindexed_rows: None,
                size_bytes: None,
                num_segments: None,
                index_version: None,
                index_details: None,
            },
            IndexConfig {
                name: "my_idx".into(),
                index_type: IndexType::LabelList,
                columns: vec!["metadata.`my.column`".into()],
                index_uuid: None,
                type_url: None,
                created_at: None,
                num_indexed_rows: None,
                num_unindexed_rows: None,
                size_bytes: None,
                num_segments: None,
                index_version: None,
                index_details: None,
            },
        ];
        assert_eq!(indices, expected);
    }

    #[rstest]
    #[case::legacy(false)]
    #[case::enriched(true)]
    #[tokio::test]
    async fn test_list_indices_with_stale_schema(
        #[case] enriched: bool,
        #[values("i", "W")] new_column: &'static str,
    ) {
        let old_schema = Schema::new(vec![Field::new("w", DataType::Int32, false)]);
        let initial_description = describe_response(&old_schema);
        let new_schema = Schema::new(vec![
            Field::new("w", DataType::Int32, false),
            Field::new(new_column, DataType::Int64, true),
        ]);
        let updated = Arc::new(AtomicBool::new(false));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let table = RemoteTable::new_mock_with_consistency_interval(
            "my_table".into(),
            {
                let updated = updated.clone();
                let requests = requests.clone();
                move |request| {
                    let path = request.url().path();
                    requests.lock().unwrap().push(path.to_string());
                    assert!(request.headers().contains_key(MIN_TIMESTAMP_HEADER));
                    let updated = updated.load(AtomicOrdering::Relaxed);
                    let mut response = http::Response::builder().status(200);
                    let body = match path {
                        "/v1/table/my_table/describe/" => {
                            assert!(updated, "warm index listing must not describe the table");
                            let expected_version = if enriched { "3" } else { "1" };
                            assert_eq!(
                                request.headers()[MIN_READ_VERSION_HEADER],
                                expected_version
                            );
                            json!({"version": 3, "schema": JsonSchema::try_from(&new_schema).unwrap()})
                        }
                        "/v1/table/my_table/index/list/" => {
                            let index = |name, column| {
                                let mut entry = json!({"index_name": name, "columns": [column]});
                                if enriched {
                                    entry["index_type"] = json!("BTREE");
                                }
                                entry
                            };
                            let mut indexes = vec![index("w_idx", "`w`")];
                            if updated {
                                indexes.push(index("i_idx", new_column));
                                if enriched {
                                    response = response.header(VERSION_HEADER, "3");
                                }
                            }
                            json!({"indexes": indexes})
                        }
                        "/v1/table/my_table/index/w_idx/stats/"
                        | "/v1/table/my_table/index/i_idx/stats/"
                            if !enriched =>
                        {
                            json!({"index_type": "BTREE", "num_indexed_rows": 1, "num_unindexed_rows": 0})
                        }
                        _ => panic!("unexpected request: {path}"),
                    };
                    response.body(body.to_string()).unwrap()
                }
            },
            Some(Duration::ZERO),
        );

        table.seed_schema(&initial_description);
        assert_eq!(table.list_indices().await.unwrap()[0].columns, ["w"]);
        assert_eq!(requests.lock().unwrap().len(), if enriched { 1 } else { 2 });

        updated.store(true, AtomicOrdering::Relaxed);
        requests.lock().unwrap().clear();
        let indices = table.list_indices().await.unwrap();
        assert_eq!(indices.len(), 2);
        assert_eq!(indices[0].columns, ["w"]);
        assert_eq!(indices[1].columns, [new_column]);
        {
            let requests = requests.lock().unwrap();
            assert_eq!(requests.len(), if enriched { 2 } else { 4 });
            assert_eq!(requests[1], "/v1/table/my_table/describe/");
        }

        requests.lock().unwrap().clear();
        let fresh_indices = table.list_indices().await.unwrap();
        assert_eq!(fresh_indices[1].columns, [new_column]);
        assert!(
            table
                .schema()
                .await
                .unwrap()
                .field_with_name(new_column)
                .is_ok()
        );
        assert_eq!(requests.lock().unwrap().len(), if enriched { 1 } else { 3 });
    }

    #[rstest]
    #[case::missing("i")]
    #[case::case_collision("W")]
    #[tokio::test]
    async fn test_list_indices_does_not_cache_unresolved_or_case_colliding_schema(
        #[case] column: &'static str,
    ) {
        let describe_calls = Arc::new(AtomicUsize::new(0));
        let calls = describe_calls.clone();
        let description =
            describe_response(&Schema::new(vec![Field::new("w", DataType::Int32, false)]));
        let table = Table::new_with_handler("my_table", move |request| {
            let body = match request.url().path() {
                "/v1/table/my_table/index/list/" => json!({
                    "indexes": [{"index_name": "idx", "columns": [column], "index_type": "BTREE"}]
                })
                .to_string(),
                "/v1/table/my_table/describe/" => {
                    calls.fetch_add(1, Ordering::SeqCst);
                    description.clone()
                }
                path => panic!("unexpected path: {path}"),
            };
            http::Response::new(body)
        });

        let result = table.list_indices().await;
        if column == "i" {
            assert!(matches!(result, Err(Error::Schema { .. })));
        } else {
            assert_eq!(result.unwrap()[0].columns, ["w"]);
        }
        assert_eq!(describe_calls.load(Ordering::SeqCst), 1);
        assert_eq!(table.schema().await.unwrap().field(0).name(), "w");
        assert_eq!(describe_calls.load(Ordering::SeqCst), 2);
    }

    #[rstest]
    #[case::invalidation(false)]
    #[case::checkout(true)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_list_indices_stale_describe_does_not_clobber_concurrent_change(
        #[case] checkout: bool,
    ) {
        let (arrived_tx, arrived_rx) = tokio::sync::oneshot::channel();
        let arrived_tx = Mutex::new(Some(arrived_tx));
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        let describe_calls = Arc::new(AtomicUsize::new(0));
        let calls = describe_calls.clone();
        let table = Arc::new(RemoteTable::new_mock(
            "my_table".into(),
            move |request| {
                let body = match request.url().path() {
                    "/v1/table/my_table/index/list/" => {
                        r#"{"indexes":[{"index_name":"idx","columns":["old"],"index_type":"BTREE"}]}"#.into()
                    }
                    "/v1/table/my_table/describe/" => {
                        let version = request_body_json(&request)["version"].as_u64();
                        let field = if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                            assert_eq!(version, None);
                            arrived_tx.lock().unwrap().take().unwrap().send(()).unwrap();
                            release_rx.lock().unwrap().recv_timeout(Duration::from_secs(5)).unwrap();
                            "old"
                        } else {
                            assert_eq!(version, checkout.then_some(5));
                            "new"
                        };
                        json!({
                            "version": version.unwrap_or(4),
                            "schema": {"fields": [
                                {"name": field, "type": {"type": "int32"}, "nullable": false}
                            ]}
                        }).to_string()
                    }
                    path => panic!("unexpected path: {path}"),
                };
                http::Response::new(body)
            },
            None,
        ));
        let list = tokio::spawn({
            let table = table.clone();
            async move { table.list_indices().await }
        });
        tokio::time::timeout(Duration::from_secs(5), arrived_rx)
            .await
            .unwrap()
            .unwrap();
        if checkout {
            table.checkout(5).await.unwrap();
        } else {
            table.invalidate_schema_cache();
        }
        release_tx.send(()).unwrap();

        assert_eq!(list.await.unwrap().unwrap()[0].columns, ["old"]);
        assert_eq!(table.schema().await.unwrap().field(0).name(), "new");
        assert_eq!(describe_calls.load(Ordering::SeqCst), 2);
    }

    #[rstest]
    #[case::legacy(false)]
    #[case::enriched(true)]
    #[tokio::test]
    async fn test_list_indices_fts_public_list_path(#[case] enriched: bool) {
        let schema = nested_index_schema();
        let table = Table::new_with_handler("my_table", move |request| {
            let body = match request.url().path() {
                "/v1/table/my_table/describe/" => describe_response(&schema),
                "/v1/table/my_table/index/list/" => serde_json::json!({
                    "indexes": [{
                        "index_name": "docs_idx",
                        "columns": ["docs.item.content"],
                        "index_type": enriched.then_some("FTS"),
                    }],
                })
                .to_string(),
                "/v1/table/my_table/index/docs_idx/stats/" => {
                    assert!(!enriched, "enriched responses must not fetch index stats");
                    serde_json::json!({
                        "num_indexed_rows": 1,
                        "num_unindexed_rows": 0,
                        "index_type": "FTS",
                    })
                    .to_string()
                }
                path => panic!("Unexpected path: {path}"),
            };
            http::Response::builder().status(200).body(body).unwrap()
        });

        let indices = table.list_indices().await.unwrap();
        assert_eq!(indices.len(), 1);
        assert_eq!(indices[0].index_type, IndexType::FTS);
        assert_eq!(indices[0].columns, vec!["docs.content"]);
    }

    #[tokio::test]
    async fn test_list_indices_nested_field_paths() {
        let schema = nested_index_schema();
        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.method(), "POST");

            let response_body = match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    return http::Response::builder()
                        .status(200)
                        .body(describe_response(&schema))
                        .unwrap();
                }
                "/v1/table/my_table/index/list/" => {
                    serde_json::json!({
                        "indexes": [
                            {
                                "index_name": "row_id_idx",
                                "index_uuid": "00000000-0000-0000-0000-000000000001",
                                "columns": ["rowId"],
                                "index_status": "done",
                            },
                            {
                                "index_name": "row_dash_id_idx",
                                "index_uuid": "00000000-0000-0000-0000-000000000002",
                                "columns": ["`ROW-ID`"],
                                "index_status": "done",
                            },
                            {
                                "index_name": "user_id_idx",
                                "index_uuid": "00000000-0000-0000-0000-000000000003",
                                "columns": ["userId"],
                                "index_status": "done",
                            },
                            {
                                "index_name": "mixed_case_metadata_user_id_idx",
                                "index_uuid": "00000000-0000-0000-0000-000000000004",
                                "columns": ["MetaData.userId"],
                                "index_status": "done",
                            },
                            {
                                "index_name": "metadata_user_id_idx",
                                "index_uuid": "00000000-0000-0000-0000-000000000005",
                                "columns": ["Metadata.USER_ID"],
                                "index_status": "done",
                            },
                            {
                                "index_name": "image_embedding_idx",
                                "index_uuid": "00000000-0000-0000-0000-000000000006",
                                "columns": ["Image.Embedding"],
                                "index_status": "done",
                            },
                            {
                                "index_name": "payload_text_idx",
                                "index_uuid": "00000000-0000-0000-0000-000000000007",
                                "columns": ["Payload.Text"],
                                "index_status": "done",
                            },
                            {
                                "index_name": "meta_data_user_id_idx",
                                "index_uuid": "00000000-0000-0000-0000-000000000008",
                                "columns": ["`META-DATA`.`USER-ID`"],
                                "index_status": "done",
                            },
                            {
                                "index_name": "literal_dot_idx",
                                "index_uuid": "00000000-0000-0000-0000-000000000009",
                                "columns": ["literal.`A.B`"],
                                "index_status": "done",
                            },
                        ]
                    })
                }
                "/v1/table/my_table/index/row_id_idx/stats/"
                | "/v1/table/my_table/index/row_dash_id_idx/stats/"
                | "/v1/table/my_table/index/user_id_idx/stats/"
                | "/v1/table/my_table/index/mixed_case_metadata_user_id_idx/stats/"
                | "/v1/table/my_table/index/metadata_user_id_idx/stats/"
                | "/v1/table/my_table/index/meta_data_user_id_idx/stats/"
                | "/v1/table/my_table/index/literal_dot_idx/stats/" => {
                    serde_json::json!({
                        "num_indexed_rows": 100000,
                        "num_unindexed_rows": 0,
                        "index_type": "BTREE"
                    })
                }
                "/v1/table/my_table/index/image_embedding_idx/stats/" => {
                    serde_json::json!({
                        "num_indexed_rows": 100000,
                        "num_unindexed_rows": 0,
                        "index_type": "IVF_PQ",
                        "distance_type": "l2"
                    })
                }
                "/v1/table/my_table/index/payload_text_idx/stats/" => {
                    serde_json::json!({
                        "num_indexed_rows": 100000,
                        "num_unindexed_rows": 0,
                        "index_type": "FTS"
                    })
                }
                path => panic!("Unexpected path: {}", path),
            };
            http::Response::builder()
                .status(200)
                .body(serde_json::to_string(&response_body).unwrap())
                .unwrap()
        });

        let indices = table.list_indices().await.unwrap();
        // The remote path leaves the rich metadata fields None until the server
        // wires them through. See https://github.com/lancedb/lancedb/issues/3494
        let expected: Vec<IndexConfig> = [
            ("row_id_idx", IndexType::BTree, "rowId"),
            ("row_dash_id_idx", IndexType::BTree, "`row-id`"),
            ("user_id_idx", IndexType::BTree, "userId"),
            (
                "mixed_case_metadata_user_id_idx",
                IndexType::BTree,
                "MetaData.userId",
            ),
            ("metadata_user_id_idx", IndexType::BTree, "metadata.user_id"),
            ("image_embedding_idx", IndexType::IvfPq, "image.embedding"),
            ("payload_text_idx", IndexType::FTS, "payload.text"),
            (
                "meta_data_user_id_idx",
                IndexType::BTree,
                "`meta-data`.`user-id`",
            ),
            ("literal_dot_idx", IndexType::BTree, "literal.`a.b`"),
        ]
        .into_iter()
        .map(|(name, index_type, column)| IndexConfig {
            name: name.into(),
            index_type,
            columns: vec![column.into()],
            index_uuid: None,
            type_url: None,
            created_at: None,
            num_indexed_rows: None,
            num_unindexed_rows: None,
            size_bytes: None,
            num_segments: None,
            index_version: None,
            index_details: None,
        })
        .collect();
        assert_eq!(indices, expected);
    }

    /// Verifies that when the server returns `index_type` in the list response,
    /// `list_indices` uses all enriched fields directly and does **not** make a
    /// per-index `/index/{name}/stats/` call.
    #[tokio::test]
    async fn test_list_indices_enriched() {
        let schema = Schema::new(vec![
            Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 8),
                false,
            ),
            Field::new("text", DataType::Utf8, false),
        ]);
        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.method(), "POST");
            match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_response(&schema))
                    .unwrap(),
                "/v1/table/my_table/index/list/" => {
                    let body = serde_json::json!({
                        "indexes": [
                            {
                                "index_name": "vector_idx",
                                "index_uuid": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
                                "columns": ["vector"],
                                "index_type": "IVF_PQ",
                                "index_status": "done",
                                "num_indexed_rows": 1000,
                                "num_unindexed_rows": 50,
                                "size_bytes": 204800,
                                "num_segments": 2,
                                "index_version": 1,
                                "index_details": "{\"num_partitions\":16}",
                                "created_at": "2026-06-18T21:37:36.637Z",
                                "type_url": "type.googleapis.com/lance.index.vector.IvfPq",
                            },
                            {
                                "index_name": "text_idx",
                                "index_uuid": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
                                "columns": ["text"],
                                "index_type": "FTS",
                                "index_status": "done",
                                "num_indexed_rows": 1000,
                                "num_unindexed_rows": 0,
                                "size_bytes": 8192,
                                "num_segments": 1,
                            },
                        ]
                    });
                    http::Response::builder()
                        .status(200)
                        .body(serde_json::to_string(&body).unwrap())
                        .unwrap()
                }
                // stats endpoint must NOT be called for enriched responses
                path => panic!("Unexpected path (stats should not be called): {}", path),
            }
        });

        let indices = table.list_indices().await.unwrap();
        assert_eq!(indices.len(), 2);

        let vec_idx = &indices[0];
        assert_eq!(vec_idx.name, "vector_idx");
        assert_eq!(vec_idx.index_type, IndexType::IvfPq);
        assert_eq!(vec_idx.columns, vec!["vector".to_string()]);
        assert_eq!(
            vec_idx.index_uuid,
            Some("3fa85f64-5717-4562-b3fc-2c963f66afa6".to_string())
        );
        assert_eq!(vec_idx.num_indexed_rows, Some(1000));
        assert_eq!(vec_idx.num_unindexed_rows, Some(50));
        assert_eq!(vec_idx.size_bytes, Some(204800));
        assert_eq!(vec_idx.num_segments, Some(2));
        assert_eq!(vec_idx.index_version, Some(1));
        assert_eq!(
            vec_idx.index_details,
            Some("{\"num_partitions\":16}".to_string())
        );
        assert_eq!(
            vec_idx.type_url,
            Some("type.googleapis.com/lance.index.vector.IvfPq".to_string())
        );
        assert_eq!(
            vec_idx.created_at,
            Some("2026-06-18T21:37:36.637Z".parse::<DateTime<Utc>>().unwrap())
        );

        let text_idx = &indices[1];
        assert_eq!(text_idx.name, "text_idx");
        assert_eq!(text_idx.index_type, IndexType::FTS);
        assert_eq!(text_idx.columns, vec!["text".to_string()]);
        assert_eq!(
            text_idx.index_uuid,
            Some("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_string())
        );
        assert_eq!(text_idx.num_indexed_rows, Some(1000));
        assert_eq!(text_idx.num_unindexed_rows, Some(0));
        assert_eq!(text_idx.size_bytes, Some(8192));
        assert_eq!(text_idx.num_segments, Some(1));
        // optional fields not present in the response are None
        assert_eq!(text_idx.index_version, None);
        assert_eq!(text_idx.index_details, None);
        assert_eq!(text_idx.type_url, None);
        assert_eq!(text_idx.created_at, None);
    }

    #[tokio::test]
    async fn test_tokenize_uses_remote_index_details() {
        let schema = Schema::new(vec![Field::new("text", DataType::Utf8, false)]);
        let index_details = serde_json::json!({
            "base_tokenizer": "icu",
            "language": "English",
            "with_position": false,
            "max_token_length": 40,
            "lower_case": true,
            "stem": false,
            "remove_stop_words": true,
            "ascii_folding": true,
            "custom_stop_words": ["hello"],
        })
        .to_string();
        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.method(), "POST");
            match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_response(&schema))
                    .unwrap(),
                "/v1/table/my_table/index/list/" => {
                    let body = serde_json::json!({
                        "indexes": [
                            {
                                "index_name": "text_idx",
                                "columns": ["text"],
                                "index_type": "FTS",
                                "index_details": index_details,
                            },
                        ]
                    });
                    http::Response::builder()
                        .status(200)
                        .body(serde_json::to_string(&body).unwrap())
                        .unwrap()
                }
                path => panic!("Unexpected path: {}", path),
            }
        });

        let tokens = table
            .tokenize("Hello, こんにちは世界!", "text_idx")
            .await
            .unwrap();

        // Positions are relative to the first retained token, so dropping the
        // leading "hello" stop word does not shift the remaining tokens.
        assert_eq!(
            tokens,
            vec![
                FtsToken {
                    text: "こんにちは".to_string(),
                    position: 0,
                },
                FtsToken {
                    text: "世界".to_string(),
                    position: 1,
                },
            ]
        );
    }

    #[tokio::test]
    #[serial_test::serial(language_model_env)]
    async fn test_tokenize_model_backed_tokenizer_without_model_files() {
        let model_home = tempfile::tempdir().unwrap();
        // SAFETY: This is only called in tests, serialized on the env key.
        unsafe {
            std::env::set_var("LANCE_LANGUAGE_MODEL_HOME", model_home.path());
        }
        let schema = Schema::new(vec![Field::new("text", DataType::Utf8, false)]);
        let index_details = serde_json::json!({
            "base_tokenizer": "jieba/default",
            "language": "English",
            "with_position": false,
            "max_token_length": 40,
            "lower_case": true,
            "stem": false,
            "remove_stop_words": false,
            "ascii_folding": false,
        })
        .to_string();
        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.method(), "POST");
            match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_response(&schema))
                    .unwrap(),
                "/v1/table/my_table/index/list/" => {
                    let body = serde_json::json!({
                        "indexes": [
                            {
                                "index_name": "text_idx",
                                "columns": ["text"],
                                "index_type": "FTS",
                                "index_details": index_details,
                            },
                        ]
                    });
                    http::Response::builder()
                        .status(200)
                        .body(serde_json::to_string(&body).unwrap())
                        .unwrap()
                }
                path => panic!("Unexpected path: {}", path),
            }
        });

        let result = table.tokenize("我们是中国人", "text_idx").await;
        // SAFETY: This is only called in tests, serialized on the env key.
        unsafe {
            std::env::remove_var("LANCE_LANGUAGE_MODEL_HOME");
        }

        let err = result.unwrap_err();
        let Error::InvalidInput { message } = err else {
            panic!("expected InvalidInput, got {err:?}");
        };
        // The original cause and the index context are preserved...
        assert!(message.contains("Invalid directory path"), "{message}");
        assert!(
            message.contains("full text search index 'text_idx'"),
            "{message}"
        );
        // ...and the message explains that this is a client-side limitation.
        assert!(
            message.contains("tokenize() runs on the client"),
            "{message}"
        );
        assert!(message.contains("'jieba/default'"), "{message}");
        assert!(message.contains("LANCE_LANGUAGE_MODEL_HOME"), "{message}");
        assert!(
            message.contains("match the files the server uses"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn test_tokenize_unknown_tokenizer_error_has_no_model_files_hint() {
        let schema = Schema::new(vec![Field::new("text", DataType::Utf8, false)]);
        let index_details = serde_json::json!({
            "base_tokenizer": "no_such_tokenizer",
            "language": "English",
            "with_position": false,
            "max_token_length": 40,
            "lower_case": true,
            "stem": false,
            "remove_stop_words": false,
            "ascii_folding": false,
        })
        .to_string();
        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.method(), "POST");
            match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_response(&schema))
                    .unwrap(),
                "/v1/table/my_table/index/list/" => {
                    let body = serde_json::json!({
                        "indexes": [
                            {
                                "index_name": "text_idx",
                                "columns": ["text"],
                                "index_type": "FTS",
                                "index_details": index_details,
                            },
                        ]
                    });
                    http::Response::builder()
                        .status(200)
                        .body(serde_json::to_string(&body).unwrap())
                        .unwrap()
                }
                path => panic!("Unexpected path: {}", path),
            }
        });

        let err = table.tokenize("hello", "text_idx").await.unwrap_err();
        let message = err.to_string();
        assert!(
            !message.contains("tokenize() runs on the client"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn test_tokenize_requires_existing_index_name() {
        let schema = Schema::new(vec![Field::new("text", DataType::Utf8, false)]);
        let table = Table::new_with_handler("my_table", move |request| -> http::Response<String> {
            assert_eq!(request.method(), "POST");
            match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_response(&schema))
                    .unwrap(),
                "/v1/table/my_table/index/list/" => {
                    let body = serde_json::json!({ "indexes": [] });
                    http::Response::builder()
                        .status(200)
                        .body(serde_json::to_string(&body).unwrap())
                        .unwrap()
                }
                path => panic!("Unexpected path: {}", path),
            }
        });

        let err = table.tokenize("hello", "text_idx").await.unwrap_err();
        assert!(matches!(
            err,
            Error::InvalidInput { message }
                if message.contains("No index named 'text_idx'")
        ));
    }

    #[tokio::test]
    async fn test_tokenize_with_column_remote_requires_index_details() {
        let schema = Schema::new(vec![Field::new("text", DataType::Utf8, false)]);
        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.method(), "POST");
            match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_response(&schema))
                    .unwrap(),
                "/v1/table/my_table/index/list/" => {
                    let body = serde_json::json!({
                        "indexes": [
                            {
                                "index_name": "text_idx",
                                "columns": ["text"],
                                "index_type": "FTS",
                            },
                        ]
                    });
                    http::Response::builder()
                        .status(200)
                        .body(serde_json::to_string(&body).unwrap())
                        .unwrap()
                }
                path => panic!("Unexpected path: {}", path),
            }
        });

        let err = table
            .tokenize_with_column("hello", "text")
            .await
            .unwrap_err();

        assert!(matches!(
            err,
            Error::InvalidInput { message }
                if message.contains("does not include tokenizer details")
        ));
    }

    #[test]
    fn test_deserialize_created_at() {
        #[derive(Deserialize)]
        struct Wrapper {
            #[serde(default, deserialize_with = "deserialize_created_at")]
            created_at: Option<DateTime<Utc>>,
        }

        // RFC 3339 string (current server format).
        let w: Wrapper =
            serde_json::from_str(r#"{"created_at": "2026-06-18T21:37:36.637Z"}"#).unwrap();
        assert_eq!(
            w.created_at,
            Some("2026-06-18T21:37:36.637Z".parse::<DateTime<Utc>>().unwrap())
        );

        // Unix milliseconds (legacy server format).
        let w: Wrapper = serde_json::from_str(r#"{"created_at": 1700000000000}"#).unwrap();
        assert_eq!(w.created_at, DateTime::from_timestamp_millis(1700000000000));

        // Null and missing both yield None.
        let w: Wrapper = serde_json::from_str(r#"{"created_at": null}"#).unwrap();
        assert_eq!(w.created_at, None);
        let w: Wrapper = serde_json::from_str(r#"{}"#).unwrap();
        assert_eq!(w.created_at, None);

        // A malformed string is rejected rather than silently dropped to None.
        assert!(serde_json::from_str::<Wrapper>(r#"{"created_at": "not-a-date"}"#).is_err());
    }

    #[tokio::test]
    async fn test_list_versions() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/version/list/");

            let version1 = lance::dataset::Version {
                version: 1,
                timestamp: "2024-01-01T00:00:00Z".parse().unwrap(),
                metadata: Default::default(),
                manifest_size: Some(1024),
            };
            let version2 = lance::dataset::Version {
                version: 2,
                timestamp: "2024-02-01T00:00:00Z".parse().unwrap(),
                metadata: Default::default(),
                manifest_size: None,
            };
            let response_body = serde_json::json!({
                "versions": [
                    version1,
                    version2,
                ]
            });
            let response_body = serde_json::to_string(&response_body).unwrap();

            http::Response::builder()
                .status(200)
                .body(response_body)
                .unwrap()
        });

        let versions = table.list_versions().await.unwrap();
        assert_eq!(versions.len(), 2);
        assert_eq!(versions[0].version, 1);
        assert_eq!(versions[0].manifest_size, Some(1024));
        assert_eq!(
            versions[0].timestamp,
            "2024-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap()
        );
        assert_eq!(versions[1].version, 2);
        assert_eq!(
            versions[1].timestamp,
            "2024-02-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap()
        );
        assert_eq!(versions[1].manifest_size, None);
    }

    #[tokio::test]
    async fn test_checkout_as_of_paginated_history() {
        const TOKEN: &str = "page/2+?";
        let pages = Arc::new(AtomicUsize::new(0));
        let list_requests = pages.clone();
        let table = RemoteTable::new_mock(
            "my_table".into(),
            move |request| {
                assert_eq!(request.method(), "POST");
                let response = match request.url().path() {
                    "/v1/table/my_table/version/list/" => {
                        let query: HashMap<_, _> = request.url().query_pairs().collect();
                        assert_eq!(query.get("branch").map(|v| v.as_ref()), Some("exp"));
                        let token = query.get("page_token").map(|v| v.as_ref());
                        match list_requests.fetch_add(1, Ordering::SeqCst) {
                            0 => {
                                assert_eq!(token, None);
                                json!({
                                    "versions": [{"version": 1, "timestamp_millis": 1000}],
                                    "page_token": TOKEN
                                })
                            }
                            1 => {
                                assert_eq!(token, Some(TOKEN));
                                json!({
                                    "versions": [{"version": 2, "timestamp_millis": 2000}],
                                    "page_token": ""
                                })
                            }
                            _ => panic!("unexpected version-list request"),
                        }
                    }
                    "/v1/table/my_table/describe/" => {
                        let body = request_body_json(&request);
                        assert_eq!(body["branch"], "exp");
                        assert_eq!(body["version"], 2);
                        json!({"version": 2, "schema": {"fields": []}})
                    }
                    path => panic!("unexpected path: {path}"),
                };
                http::Response::builder()
                    .status(200)
                    .body(response.to_string())
                    .unwrap()
            },
            None,
        )
        .with_branch(Some("exp".into()));

        let cutoff = DateTime::from_timestamp_millis(2500).unwrap();
        table.checkout_as_of(cutoff).await.unwrap();
        assert_eq!(table.version().await.unwrap(), 2);
        assert_eq!(pages.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_list_versions_rejects_repeated_page_token() {
        let pages = Arc::new(AtomicUsize::new(0));
        let list_requests = pages.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/version/list/");
            let query: HashMap<_, _> = request.url().query_pairs().collect();
            let token = query.get("page_token").map(|v| v.as_ref());
            let response = match list_requests.fetch_add(1, Ordering::SeqCst) {
                0 => {
                    assert_eq!(token, None);
                    json!({
                        "versions": [{"version": 1, "timestamp_millis": 1000}],
                        "page_token": "second"
                    })
                }
                1 => {
                    assert_eq!(token, Some("second"));
                    json!({"versions": [], "page_token": "third"})
                }
                2 => {
                    assert_eq!(token, Some("third"));
                    json!({"versions": [], "page_token": "third"})
                }
                _ => panic!("requested a page after its token was repeated"),
            };
            http::Response::new(response.to_string())
        });

        let err = table.list_versions().await.unwrap_err();
        assert!(err.to_string().contains("repeated a page_token"), "{err}");
        assert_eq!(pages.load(Ordering::SeqCst), 3);
    }

    /// Namespace-backed servers report `timestamp_millis` instead of
    /// `timestamp`, and may omit `metadata` entirely.
    #[tokio::test]
    async fn test_list_versions_timestamp_millis() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/version/list/");

            let response_body = serde_json::json!({
                "versions": [
                    {
                        "version": 1,
                        "manifest_path": "path/to/_versions/1.manifest",
                        "timestamp_millis": 1704067200000i64,
                    },
                    {
                        "version": 2,
                        "manifest_path": "path/to/_versions/2.manifest",
                        "timestamp_millis": 1706745600000i64,
                        "metadata": {"key": "value"},
                    },
                ]
            });
            let response_body = serde_json::to_string(&response_body).unwrap();

            http::Response::builder()
                .status(200)
                .body(response_body)
                .unwrap()
        });

        let versions = table.list_versions().await.unwrap();
        assert_eq!(versions.len(), 2);
        assert_eq!(versions[0].version, 1);
        assert_eq!(
            versions[0].timestamp,
            "2024-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap()
        );
        assert!(versions[0].metadata.is_empty());
        assert_eq!(versions[0].manifest_size, None);
        assert_eq!(versions[1].version, 2);
        assert_eq!(
            versions[1].timestamp,
            "2024-02-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap()
        );
        assert_eq!(
            versions[1].metadata.get("key").map(String::as_str),
            Some("value")
        );
    }

    #[tokio::test]
    async fn test_index_stats() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(
                request.url().path(),
                "/v1/table/my_table/index/my_index/stats/"
            );

            let response_body = serde_json::json!({
              "num_indexed_rows": 100000,
              "num_unindexed_rows": 0,
              "index_type": "IVF_PQ",
              "distance_type": "l2"
            });
            let response_body = serde_json::to_string(&response_body).unwrap();

            http::Response::builder()
                .status(200)
                .body(response_body)
                .unwrap()
        });
        let indices = table.index_stats("my_index").await.unwrap().unwrap();
        let expected = IndexStatistics {
            num_indexed_rows: 100000,
            num_unindexed_rows: 0,
            index_type: IndexType::IvfPq,
            distance_type: Some(DistanceType::L2),
            num_indices: None,
        };
        assert_eq!(indices, expected);

        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(
                request.url().path(),
                "/v1/table/my_table/index/my_index/stats/"
            );

            http::Response::builder().status(404).body("").unwrap()
        });
        let indices = table.index_stats("my_index").await.unwrap();
        assert!(indices.is_none());
    }

    #[tokio::test]
    async fn test_passes_version() {
        let table = Table::new_with_handler("my_table", |request| {
            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            let version = body
                .as_object()
                .unwrap()
                .get("version")
                .unwrap()
                .as_u64()
                .unwrap();
            assert_eq!(version, 42);

            let response_body = match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    serde_json::json!({
                        "version": 42,
                        "schema": { "fields": [] }
                    })
                }
                "/v1/table/my_table/index/list/" => {
                    serde_json::json!({
                        "indexes": []
                    })
                }
                "/v1/table/my_table/index/my_idx/stats/" => {
                    serde_json::json!({
                        "num_indexed_rows": 100000,
                        "num_unindexed_rows": 0,
                        "index_type": "IVF_PQ",
                        "distance_type": "l2"
                    })
                }
                "/v1/table/my_table/count_rows/" => {
                    serde_json::json!(1000)
                }
                "/v1/table/my_table/query/" => {
                    let expected_data = RecordBatch::try_new(
                        Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
                        vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
                    )
                    .unwrap();
                    let expected_data_ref = expected_data.clone();
                    let response_body = write_ipc_file(&expected_data_ref);
                    return http::Response::builder()
                        .status(200)
                        .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                        .body(response_body)
                        .unwrap();
                }

                path => panic!("Unexpected path: {}", path),
            };

            http::Response::builder()
                .status(200)
                .body(
                    serde_json::to_string(&response_body)
                        .unwrap()
                        .as_bytes()
                        .to_vec(),
                )
                .unwrap()
        });

        table.checkout(42).await.unwrap();

        // ensure that version is passed to the /describe endpoint
        let version = table.version().await.unwrap();
        assert_eq!(version, 42);

        // ensure it's passed to other read API calls
        table.list_indices().await.unwrap();
        table.index_stats("my_idx").await.unwrap();
        table.count_rows(None).await.unwrap();
        table
            .query()
            .nearest_to(vec![0.1, 0.2, 0.3])
            .unwrap()
            .execute()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_restore_requires_checkout() {
        let request_count = Arc::new(AtomicUsize::new(0));
        let request_count_clone = request_count.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            request_count_clone.fetch_add(1, Ordering::SeqCst);
            assert_eq!(request_body_json(&request)["version"], 42);
            let body = match request.url().path() {
                "/v1/table/my_table/describe/" => r#"{"version":42,"schema":{"fields":[]}}"#,
                "/v1/table/my_table/restore/" => r#"{"version":43}"#,
                path => panic!("unexpected request path: {path}"),
            };
            http::Response::builder().status(200).body(body).unwrap()
        });

        let err = table.restore().await.unwrap_err();
        assert!(matches!(err, Error::InvalidInput { message }
            if message == "you must run checkout before running restore"));
        assert_eq!(request_count.load(Ordering::SeqCst), 0);

        table.checkout(42).await.unwrap();
        table.checkout_latest().await.unwrap();
        let err = table.restore().await.unwrap_err();
        assert!(matches!(err, Error::InvalidInput { message }
            if message == "you must run checkout before running restore"));
        assert_eq!(request_count.load(Ordering::SeqCst), 1);

        table.checkout(42).await.unwrap();
        table.restore().await.unwrap();
        assert_eq!(request_count.load(Ordering::SeqCst), 3);

        let err = table.restore().await.unwrap_err();
        assert!(matches!(err, Error::InvalidInput { message }
            if message == "you must run checkout before running restore"));
        assert_eq!(request_count.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn test_fails_if_checkout_version_doesnt_exist() {
        let table = Table::new_with_handler("my_table", |request| {
            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            let version = body
                .as_object()
                .unwrap()
                .get("version")
                .unwrap()
                .as_u64()
                .unwrap();
            if version != 42 {
                return http::Response::builder()
                    .status(404)
                    .body(format!("Table my_table (version: {}) not found", version))
                    .unwrap();
            }

            let response_body = match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    serde_json::json!({
                        "version": 42,
                        "schema": { "fields": [] }
                    })
                }
                _ => panic!("Unexpected path"),
            };

            http::Response::builder()
                .status(200)
                .body(serde_json::to_string(&response_body).unwrap())
                .unwrap()
        });

        let res = table.checkout(43).await;
        println!("{:?}", res);
        assert!(
            matches!(res, Err(Error::TableNotFound { name, .. }) if name == "my_table (version: 43)")
        );
    }

    #[tokio::test]
    async fn test_timetravel_immutable() {
        let table = Table::new_with_handler::<String>("my_table", |request| {
            let response_body = match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    serde_json::json!({
                        "version": 42,
                        "schema": { "fields": [] }
                    })
                }
                _ => panic!("Should not have made a request: {:?}", request),
            };

            http::Response::builder()
                .status(200)
                .body(serde_json::to_string(&response_body).unwrap())
                .unwrap()
        });

        table.checkout(42).await.unwrap();

        // Ensure that all mutable operations fail.
        let res = table
            .update()
            .column("a", "a + 1")
            .column("b", "b - 1")
            .only_if("b > 10")
            .execute()
            .await;
        assert!(matches!(res, Err(Error::NotSupported { .. })));

        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let data: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            [Ok(batch.clone())],
            batch.schema(),
        ));
        let res = table.merge_insert(&["some_col"]).execute(data).await;
        assert!(matches!(res, Err(Error::NotSupported { .. })));

        let res = table.delete("id in (1, 2, 3)").await;
        assert!(matches!(res, Err(Error::NotSupported { .. })));

        let data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let res = table.add(data.clone()).execute().await;
        assert!(matches!(res, Err(Error::NotSupported { .. })));

        let res = table
            .create_index(&["a"], Index::IvfPq(Default::default()))
            .execute()
            .await;
        assert!(matches!(res, Err(Error::NotSupported { .. })));
    }

    #[rstest]
    #[case(true)]
    #[case(false)]
    #[tokio::test]
    async fn test_add_columns(#[case] old_server: bool) {
        let table = Table::new_with_handler("my_table", move |request| {
            if request.url().path() == "/v1/table/my_table/describe/" {
                simple_describe_response()
            } else if request.url().path() == "/v1/table/my_table/add_columns/" {
                assert_eq!(request.method(), "POST");
                assert_eq!(
                    request.headers().get("Content-Type").unwrap(),
                    JSON_CONTENT_TYPE
                );

                let body = request.body().unwrap().as_bytes().unwrap();
                let body = std::str::from_utf8(body).unwrap();
                let value: serde_json::Value = serde_json::from_str(body).unwrap();
                let new_columns = value.get("new_columns").unwrap().as_array().unwrap();
                assert!(new_columns.len() == 2);

                let col_name = new_columns[0]["name"].as_str().unwrap();
                let expression = new_columns[0]["expression"].as_str().unwrap();
                assert_eq!(col_name, "b");
                assert_eq!(expression, "a + 1");

                let col_name = new_columns[1]["name"].as_str().unwrap();
                let expression = new_columns[1]["expression"].as_str().unwrap();
                assert_eq!(col_name, "x");
                assert_eq!(expression, "cast(NULL as int32)");

                if old_server {
                    http::Response::builder()
                        .status(200)
                        .body("{}".to_string())
                        .unwrap()
                } else {
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 43}"#.to_string())
                        .unwrap()
                }
            } else {
                panic!("Unexpected request path: {}", request.url().path());
            }
        });

        let result = table
            .add_columns()
            .transform(NewColumnTransform::SqlExpressions(vec![
                ("b".into(), "a + 1".into()),
                ("x".into(), "cast(NULL as int32)".into()),
            ]))
            .execute()
            .await
            .unwrap();

        assert_eq!(result.version, if old_server { 0 } else { 43 });
    }

    /// A pyarrow schema goes over the wire as an Arrow IPC schema under an
    /// Arrow content type, not as a JSON description of the types, so a
    /// field arrives exactly as sent. The branch has no JSON envelope to
    /// ride in and goes on the query string.
    #[tokio::test]
    async fn test_add_columns_sends_an_arrow_schema_for_all_nulls() {
        let table = Table::new_with_handler("my_table", |request| match request.url().path() {
            "/v1/table/my_table/describe/" => simple_describe_response(),
            "/v1/table/my_table/add_columns/" => {
                assert_eq!(request.method(), "POST");
                assert_eq!(
                    request.headers().get("Content-Type").unwrap(),
                    ARROW_STREAM_CONTENT_TYPE
                );
                assert_eq!(
                    request.url().query_pairs().find(|(k, _)| k == "branch"),
                    None,
                    "the main branch sends no branch parameter"
                );

                // The payload decodes back to the exact schema, types and
                // field metadata included.
                let body = request.body().unwrap().as_bytes().unwrap();
                let reader =
                    arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(body), None)
                        .unwrap();
                let sent = reader.schema();
                assert_eq!(sent.fields().len(), 2);
                assert_eq!(sent.field(0).name(), "ts");
                assert_eq!(
                    sent.field(0).data_type(),
                    &DataType::Timestamp(
                        arrow_schema::TimeUnit::Nanosecond,
                        Some("America/New_York".into())
                    )
                );
                assert!(sent.field(0).is_nullable());
                assert_eq!(sent.field(1).name(), "price");
                assert_eq!(sent.field(1).data_type(), &DataType::Decimal128(38, 10));
                assert_eq!(
                    sent.field(1).metadata().get("unit").map(String::as_str),
                    Some("cents")
                );

                http::Response::builder()
                    .status(200)
                    .body(r#"{"version": 7}"#.to_string())
                    .unwrap()
            }
            path => panic!("Unexpected request path: {path}"),
        });

        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(
                    arrow_schema::TimeUnit::Nanosecond,
                    Some("America/New_York".into()),
                ),
                true,
            ),
            Field::new("price", DataType::Decimal128(38, 10), true).with_metadata(
                std::collections::HashMap::from([("unit".to_string(), "cents".to_string())]),
            ),
        ]));

        let result = table
            .add_columns()
            .transform(NewColumnTransform::AllNulls(schema))
            .execute()
            .await
            .unwrap();

        assert_eq!(result.version, 7);
    }

    /// A declaration is sent as `{name, computed}` for the server to plan; the
    /// client never types the expression itself.
    #[tokio::test]
    async fn test_add_computed_columns_sends_the_expression() {
        for interval in [None, Some(300)] {
            let table =
                Table::new_with_handler("my_table", move |request| match request.url().path() {
                    "/v1/table/my_table/describe/" => simple_describe_response(),
                    "/v1/table/my_table/add_columns/" => {
                        assert_eq!(request.method(), "POST");
                        let body = request.body().unwrap().as_bytes().unwrap();
                        let value: serde_json::Value = serde_json::from_slice(body).unwrap();
                        assert_eq!(
                            value["new_columns"],
                            serde_json::json!([{"name": "doubled", "computed": "x * 2"}])
                        );
                        assert_eq!(value["auto_refresh_enabled"], false);
                        if let Some(interval) = interval {
                            assert_eq!(value["auto_refresh_interval_seconds"], interval);
                        } else {
                            assert!(value.get("auto_refresh_interval_seconds").is_none());
                        }
                        http::Response::builder()
                            .status(200)
                            .body(r#"{"version": 7}"#.to_string())
                            .unwrap()
                    }
                    path => panic!("Unexpected path: {path}"),
                });

            let result = table
                .add_columns()
                .computed("doubled", "x * 2")
                .computed_options(crate::table::computed_columns::ComputedColumnOptions {
                    gpu_class: Default::default(),
                    gpu_count: Default::default(),
                    auto_refresh_enabled: false,
                    auto_refresh_interval_seconds: interval,
                    total_cpu_millis: None,
                    total_memory_bytes: None,
                    total_gpu_count: None,
                })
                .execute()
                .await
                .unwrap();
            assert_eq!(result.version, 7);
        }
    }

    #[rstest]
    #[case::column_only(None)]
    #[case::sixteen(Some(serde_json::json!(16)))]
    #[case::eight(Some(serde_json::json!(8)))]
    #[case::null(Some(serde_json::Value::Null))]
    #[tokio::test]
    async fn test_add_scalar_function_column_sends_atomic_null_declaration(
        #[case] literal: Option<serde_json::Value>,
    ) {
        let expected_literal = literal.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            match request.url().path() {
            "/v1/table/my_table/describe/" => http::Response::builder()
                .status(200)
                .body(
                    r#"{"version":1,"schema":{"fields":[{"name":"description","nullable":true,"type":{"type":"string"}}]}}"#,
                )
                .unwrap(),
            "/v1/table/my_table/add_columns/" => {
                let actual: serde_json::Value = serde_json::from_slice(
                    request.body().unwrap().as_bytes().unwrap(),
                )
                .unwrap();
                let mut expected: serde_json::Value = serde_json::from_str(include_str!(
                    "../../tests/fixtures/first_class_functions/v1/remote_scalar_declaration_request.json"
                ))
                .unwrap();
                expected["auto_refresh_enabled"] = serde_json::json!(true);
                if let Some(literal) = &expected_literal {
                    expected["function"]["binding_metadata_version"] = serde_json::json!(2);
                    expected["function"]["application"]["inputs"]
                        .as_array_mut().unwrap().push(serde_json::json!({
                            "parameter": "num_frames", "kind": "literal", "value": literal,
                        }));
                }
                assert_eq!(actual, expected);
                http::Response::builder()
                    .status(200)
                    .body(r#"{"version":8}"#)
                    .unwrap()
            }
            path => panic!("Unexpected path: {path}"),
        }
        });
        let mut application: serde_json::Value = serde_json::from_str(
            r#"{
                "function":{"name":"embed","version":"1","object_id":"fixture","location":"memory:///fixture","manifest_digest":"sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"},
                "inputs":[{"parameter":"text","kind":"column","value":{"path":"description"}}],
                "output":{"kind":"scalar","arrow_type":"list<float32>","nullable":false}
            }"#,
        )
        .unwrap();
        if let Some(literal) = literal {
            application["inputs"]
                .as_array_mut()
                .unwrap()
                .push(serde_json::json!({
                    "parameter": "num_frames", "kind": "literal", "value": literal,
                }));
        }
        let application = crate::function::FunctionApplication::from_json(
            &serde_json::to_string(&application).unwrap(),
        )
        .unwrap();

        let result = table
            .add_columns()
            .function_as("embedding", application)
            .execute()
            .await
            .unwrap();
        assert_eq!(result.version, 8);
    }

    #[rstest]
    #[case::supported(Some("1"))]
    #[case::older_server(None)]
    #[case::unknown_version(Some("2"))]
    #[tokio::test]
    async fn test_declare_function_bindings_in_one_request(
        #[case] capability: Option<&'static str>,
    ) {
        let table = Table::new_with_handler("my_table", move |request| {
            match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    let mut response = http::Response::builder().status(200);
                    if let Some(value) = capability {
                        response = response.header("x-lancedb-batch-function-declaration", value);
                    }
                    response.body(r#"{"version":1,"schema":{"fields":[{"name":"text","nullable":true,"type":{"type":"string"}}]}}"#).unwrap()
                }
                "/v1/table/my_table/add_columns/" => {
                    assert_eq!(capability, Some("1"));
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert!(body.get("function").is_none());
                    assert_eq!(
                        body["new_columns"],
                        serde_json::json!([
                            {"name":"leaf","all_null":true}, {"name":"root","all_null":true}
                        ])
                    );
                    let functions = body["functions"].as_array().unwrap();
                    assert_eq!(functions.len(), 2);
                    for (plan, (input, output, nullable)) in functions
                        .iter()
                        .zip([("root", "leaf", false), ("text", "root", true)])
                    {
                        assert_eq!(
                            plan["input_bindings"][0],
                            serde_json::json!({
                                "parameter":"x", "field_path":input, "arrow_type":"utf8", "nullable":nullable
                            })
                        );
                        assert_eq!(plan["outputs"][0]["output_name"], output);
                        assert_eq!(plan["output_schema"]["fields"][0]["name"], output);
                    }
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version":2}"#)
                        .unwrap()
                }
                path => panic!("Unexpected path: {path}"),
            }
        });
        let bindings = [("root", "leaf"), ("text", "root")].map(|(input, output)| {
            let value = serde_json::json!({
                "function":{"name":"normalize","version":"1","object_id":"fixture","location":"memory:///fixture","manifest_digest":"sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"},
                "inputs":[{"parameter":"x","kind":"column","value":{"path":input}}],
                "output":{"kind":"scalar","arrow_type":"utf8","nullable":false}
            });
            (crate::function::FunctionApplication::from_json(&value.to_string()).unwrap(), Some(output.to_string()))
        });
        let result = table
            .add_columns()
            .function_bindings(bindings)
            .execute()
            .await;
        if capability == Some("1") {
            assert_eq!(result.unwrap().version, 2);
        } else {
            assert!(matches!(result, Err(crate::Error::NotSupported { .. })));
        }
    }

    #[tokio::test]
    async fn test_add_nullable_scalar_function_column_sends_atomic_null_declaration() {
        let table = Table::new_with_handler("my_table", |request| {
            match request.url().path() {
            "/v1/table/my_table/describe/" => http::Response::builder()
                .status(200)
                .body(
                    r#"{"version":1,"schema":{"fields":[{"name":"description","nullable":true,"type":{"type":"string"}}]}}"#,
                )
                .unwrap(),
            "/v1/table/my_table/add_columns/" => {
                let actual: serde_json::Value = serde_json::from_slice(
                    request.body().unwrap().as_bytes().unwrap(),
                )
                .unwrap();
                assert_eq!(
                    actual["new_columns"],
                    serde_json::json!([
                        {"name": "maybe", "all_null": true}
                    ])
                );
                assert_eq!(
                    actual["function"]["application"]["output"],
                    serde_json::json!({
                        "kind": "scalar",
                        "arrow_type": "int64",
                        "nullable": true
                    })
                );
                assert_eq!(
                    actual["function"]["output_schema"],
                    serde_json::json!({
                        "fields": [{
                            "name": "maybe",
                            "nullable": true,
                            "type": {"type": "int64"}
                        }]
                    })
                );
                assert_eq!(
                    actual["function"]["outputs"],
                    serde_json::json!([
                        {
                            "result_field": "$value",
                            "output_name": "maybe",
                            "output_ordinal": 0
                        }
                    ])
                );
                assert!(actual["function"].get("assignment").is_none());
                assert_eq!(actual["auto_refresh_enabled"], serde_json::json!(true));
                http::Response::builder()
                    .status(200)
                    .body(r#"{"version":8}"#)
                    .unwrap()
            }
            path => panic!("Unexpected path: {path}"),
        }
        });
        let application = crate::function::FunctionApplication::from_json(
            r#"{
                "function":{"name":"nullable_scalar","version":"1","object_id":"fixture","location":"memory:///fixture","manifest_digest":"sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"},
                "inputs":[{"parameter":"text","kind":"column","value":{"path":"description"}}],
                "output":{"kind":"scalar","arrow_type":"int64","nullable":true}
            }"#,
        )
        .unwrap();

        let result = table
            .add_columns()
            .function_as("maybe", application)
            .execute()
            .await
            .unwrap();
        assert_eq!(result.version, 8);
    }

    /// The fixture binding's table: `title` and `body` bound as inputs, its
    /// two outputs declared, plus an unbound `spare`.
    fn fixture_bound_schema() -> Schema {
        let binding = crate::function::FunctionBinding::from_json(include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
        ))
        .unwrap();
        let binding_metadata = crate::table::computed_columns::function_bindings_metadata(
            std::slice::from_ref(&binding),
        )
        .unwrap();
        let mut fields = vec![
            Field::new("title", DataType::Utf8, true),
            Field::new("body", DataType::Utf8, true),
        ];
        fields.extend(binding.outputs().iter().map(|output| {
            let data_type = match output.arrow_type.as_str() {
                "utf8" => DataType::Utf8,
                "int64" => DataType::Int64,
                other => panic!("unexpected fixture output type {other}"),
            };
            Field::new(&output.output_name, data_type, true).with_metadata(
                crate::table::computed_columns::function_computed_column_metadata(
                    binding.binding_id(),
                    output.output_ordinal,
                    &["title".into(), "body".into()],
                ),
            )
        }));
        fields.push(Field::new("spare", DataType::Int32, true));
        Schema::new_with_metadata(
            fields,
            HashMap::from([(
                crate::table::computed_columns::FUNCTION_BINDINGS_META_KEY.to_string(),
                binding_metadata,
            )]),
        )
    }

    /// Only a column the binding uses is refused, and it is refused before
    /// any request goes out; the rest reach the server as usual.
    #[rstest]
    #[case::column_only(false)]
    #[case::literal(true)]
    #[tokio::test]
    async fn test_add_columns_scopes_to_the_columns_a_binding_uses(#[case] literal: bool) {
        let mut schema = fixture_bound_schema();
        if literal {
            let key = crate::table::computed_columns::FUNCTION_BINDINGS_META_KEY;
            let mut metadata = schema.metadata().clone();
            let mut envelope: serde_json::Value =
                serde_json::from_str(metadata.get(key).unwrap()).unwrap();
            envelope["version"] = serde_json::json!(2);
            envelope["bindings"][0]["inputs"]
                .as_array_mut()
                .unwrap()
                .pop();
            envelope["bindings"][0]["literal_inputs"] =
                serde_json::json!([{"parameter": "body", "value": null}]);
            let binding =
                crate::function::FunctionBinding::from_json(&envelope["bindings"][0].to_string())
                    .unwrap();
            let fields = schema
                .fields()
                .iter()
                .map(|field| {
                    let mut field = field.as_ref().clone();
                    if let Some(output) = binding
                        .outputs()
                        .iter()
                        .find(|output| output.output_name == *field.name())
                    {
                        field = field.with_metadata(
                            crate::table::computed_columns::function_computed_column_metadata(
                                binding.binding_id(),
                                output.output_ordinal,
                                &["title".into()],
                            ),
                        );
                    }
                    field
                })
                .collect::<Vec<_>>();
            metadata.insert(key.to_string(), envelope.to_string());
            schema = Schema::new_with_metadata(fields, metadata);
        }
        let allowed_schema = schema.clone();
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_response(&allowed_schema))
                    .unwrap(),
                "/v1/table/my_table/add_columns/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"version":10}"#.to_string())
                    .unwrap(),
                path => panic!("Unexpected path: {path}"),
            });
        table
            .add_columns()
            .computed("doubled", "spare * 2")
            .execute()
            .await
            .unwrap();
        table
            .add_columns()
            .transform(NewColumnTransform::SqlExpressions(vec![(
                "eager".into(),
                "spare + 1".into(),
            )]))
            .execute()
            .await
            .unwrap();

        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_response(&schema))
                    .unwrap(),
                path => panic!("mutation request must not be sent: {path}"),
            });
        for name in ["title", "search_text"] {
            let err = table
                .add_columns()
                .computed(name, "1")
                .execute()
                .await
                .unwrap_err();
            assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");
            let err = table
                .add_columns()
                .transform(NewColumnTransform::SqlExpressions(vec![(
                    name.into(),
                    "1".into(),
                )]))
                .execute()
                .await
                .unwrap_err();
            assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");
        }
    }

    #[tokio::test]
    async fn test_add_function_column_allows_an_existing_binding() {
        let schema = fixture_bound_schema();
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_response(&schema))
                    .unwrap(),
                "/v1/table/my_table/add_columns/" => {
                    let actual: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(
                        actual["new_columns"],
                        serde_json::json!([
                            {"name":"secondary_text","all_null":true},
                            {"name":"secondary_token_count","all_null":true}
                        ])
                    );
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version":10}"#.to_string())
                        .unwrap()
                }
                path => panic!("Unexpected path: {path}"),
            });
        let application = crate::function::FunctionApplication::from_json(
            r#"{
                "function":{"name":"text_features","version":"1","object_id":"fixture","location":"memory:///fixture","manifest_digest":"sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"},
                "inputs":[
                    {"parameter":"title","kind":"column","value":{"path":"title"}},
                    {"parameter":"body","kind":"column","value":{"path":"body"}}
                ],
                "output":{"kind":"named_struct","fields":[
                    {"name":"normalized_text","arrow_type":"utf8","nullable":false},
                    {"name":"token_count","arrow_type":"int64","nullable":false}
                ]},
                "columns":{
                    "normalized_text":"secondary_text",
                    "token_count":"secondary_token_count"
                }
            }"#,
        )
        .unwrap();

        let result = table
            .add_columns()
            .function(application)
            .execute()
            .await
            .unwrap();
        assert_eq!(result.version, 10);
    }

    #[rstest]
    #[case(false, false)]
    #[case(true, false)]
    #[case(true, true)]
    #[tokio::test]
    async fn test_add_flattened_function_bindings_with_server_owned_assignment(
        #[case] has_assignment: bool,
        #[case] has_assignment_field: bool,
    ) {
        use crate::function::{FunctionApplication, FunctionBinding};
        use crate::table::computed_columns::{
            FUNCTION_BINDINGS_META_KEY, function_bindings_metadata,
        };

        let mut raw_binding: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
        ))
        .unwrap();
        for output in raw_binding["outputs"].as_array_mut().unwrap() {
            output["nullable"] = json!(true);
        }
        let assignment_name = "__function_assignment_fb_01K3TEXT";
        if has_assignment {
            raw_binding["assignment"] = json!({
                "output_name": assignment_name,
                "output_field_id": -1,
            });
            raw_binding["output_schema"]["fields"]
                .as_array_mut()
                .unwrap()
                .push(json!({
                    "name": assignment_name,
                    "nullable": true,
                    "type": {"type": "bool"},
                }));
        }
        let function = raw_binding["function"].clone();
        let binding: FunctionBinding = serde_json::from_value(raw_binding).unwrap();
        let mut schema = fixture_bound_schema();
        schema.metadata.insert(
            FUNCTION_BINDINGS_META_KEY.into(),
            function_bindings_metadata(&[binding]).unwrap(),
        );
        let visible_schema = Arc::new(schema.clone());
        if has_assignment_field {
            let mut fields = schema.fields().to_vec();
            // Even the assignment field's physical type and metadata are server-owned.
            fields.push(Arc::new(Field::new(
                assignment_name,
                DataType::Int32,
                false,
            )));
            schema = Schema::new_with_metadata(fields, schema.metadata().clone());
        }
        let description = describe_response(&schema);
        let seeded = RemoteTable::new_mock(
            "my_table".into(),
            move |_| {
                http::Response::builder()
                    .status(200)
                    .body(description.clone())
                    .unwrap()
            },
            None,
        );
        seeded.seed_schema(&describe_response(&schema));
        assert_eq!(seeded.schema().await.unwrap(), visible_schema);
        seeded.invalidate_schema_cache();
        assert_eq!(
            seeded
                .describe_schema_read_snapshot(seeded.snapshot_read_state().await)
                .await
                .unwrap(),
            visible_schema,
        );
        assert_eq!(
            seeded
                .query_snapshot()
                .await
                .unwrap()
                .schema()
                .await
                .unwrap(),
            visible_schema,
        );
        assert_eq!(
            seeded
                .checkout_current()
                .await
                .unwrap()
                .schema()
                .await
                .unwrap(),
            visible_schema,
        );

        let initial_schema = Schema::new(schema.fields()[..2].to_vec());
        let writes = Arc::new(AtomicUsize::new(0));
        let handler_writes = writes.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let body = match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    if handler_writes.load(Ordering::SeqCst) == 0 {
                        describe_response(&initial_schema)
                    } else {
                        describe_response(&schema)
                    }
                }
                "/v1/table/my_table/add_columns/" => {
                    let actual: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    let index = handler_writes.fetch_add(1, Ordering::SeqCst);
                    let prefix = if index == 0 { "search" } else { "secondary" };
                    assert_eq!(
                        actual["new_columns"],
                        json!([
                            {"name": format!("{prefix}_text"), "all_null": true},
                            {"name": format!("{prefix}_token_count"), "all_null": true}
                        ])
                    );
                    json!({"version": index + 2}).to_string()
                }
                path => panic!("Unexpected path: {path}"),
            };
            http::Response::builder().status(200).body(body).unwrap()
        });

        for prefix in ["search", "secondary"] {
            let application = FunctionApplication::from_json(
                &json!({
                    "function": function,
                    "inputs": [
                        {"parameter": "title", "kind": "column", "value": {"path": "title"}},
                        {"parameter": "body", "kind": "column", "value": {"path": "body"}}
                    ],
                    "output": {"kind": "named_struct", "fields": [
                        {"name": "normalized_text", "arrow_type": "utf8", "nullable": true},
                        {"name": "token_count", "arrow_type": "int64", "nullable": true}
                    ]},
                    "columns": {
                        "normalized_text": format!("{prefix}_text"),
                        "token_count": format!("{prefix}_token_count")
                    }
                })
                .to_string(),
            )
            .unwrap();
            table
                .add_columns()
                .function(application)
                .execute()
                .await
                .unwrap();
            if prefix == "search" {
                assert_eq!(table.schema().await.unwrap(), visible_schema);
            }
        }
        assert_eq!(writes.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_add_fixed_size_list_function_column_declares_the_vector_type() {
        let table = Table::new_with_handler("my_table", |request| {
            match request.url().path() {
            "/v1/table/my_table/describe/" => http::Response::builder()
                .status(200)
                .body(
                    r#"{"version":1,"schema":{"fields":[{"name":"description","nullable":true,"type":{"type":"string"}}]}}"#,
                )
                .unwrap(),
            "/v1/table/my_table/add_columns/" => {
                let actual: serde_json::Value = serde_json::from_slice(
                    request.body().unwrap().as_bytes().unwrap(),
                )
                .unwrap();
                let mut expected: serde_json::Value = serde_json::from_str(include_str!(
                    "../../tests/fixtures/first_class_functions/v1/remote_fixed_size_declaration_request.json"
                ))
                .unwrap();
                expected["auto_refresh_enabled"] = serde_json::json!(true);
                assert_eq!(actual, expected);
                http::Response::builder()
                    .status(200)
                    .body(r#"{"version":8}"#)
                    .unwrap()
            }
            path => panic!("Unexpected path: {path}"),
        }
        });
        let application = crate::function::FunctionApplication::from_json(
            r#"{
                "function":{"name":"embed","version":"1","object_id":"fixture","location":"memory:///fixture","manifest_digest":"sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"},
                "inputs":[{"parameter":"text","kind":"column","value":{"path":"description"}}],
                "output":{"kind":"scalar","arrow_type":"fixed_size_list<float32, 3>","nullable":false}
            }"#,
        )
        .unwrap();

        let result = table
            .add_columns()
            .function_as("embedding", application)
            .execute()
            .await
            .unwrap();
        assert_eq!(result.version, 8);
    }

    #[tokio::test]
    async fn test_add_named_struct_function_expands_one_atomic_binding() {
        let table = Table::new_with_handler("my_table", |request| match request.url().path() {
            "/v1/table/my_table/describe/" => http::Response::builder()
                .status(200)
                .body(
                    r#"{"version":1,"schema":{"fields":[
                        {"name":"title","nullable":true,"type":{"type":"string"}},
                        {"name":"body","nullable":true,"type":{"type":"string"}}
                    ]}}"#,
                )
                .unwrap(),
            "/v1/table/my_table/add_columns/" => {
                let actual: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                let mut expected: serde_json::Value = serde_json::from_str(include_str!(
                    "../../tests/fixtures/first_class_functions/v1/remote_multi_output_declaration_request.json"
                ))
                .unwrap();
                expected["auto_refresh_enabled"] = serde_json::json!(true);
                expected["total_cpu_millis"] = serde_json::json!(8000);
                expected["total_memory_bytes"] = serde_json::json!(17179869184_u64);
                expected["total_gpu_count"] = serde_json::json!(2);
                expected["gpu_class"] = serde_json::json!("any");
                expected["gpu_count"] = serde_json::json!(2);
                assert_eq!(actual, expected);
                http::Response::builder()
                    .status(200)
                    .body(r#"{"version":9}"#)
                    .unwrap()
            }
            path => panic!("Unexpected path: {path}"),
        });
        let application = crate::function::FunctionApplication::from_json(
            r#"{
                "function":{"name":"text_features","version":"1","object_id":"fixture","location":"memory:///fixture","manifest_digest":"sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"},
                "inputs":[
                    {"parameter":"title","kind":"column","value":{"path":"title"}},
                    {"parameter":"body","kind":"column","value":{"path":"body"}}
                ],
                "output":{"kind":"named_struct","fields":[
                    {"name":"normalized_text","arrow_type":"utf8","nullable":false},
                    {"name":"token_count","arrow_type":"int64","nullable":false}
                ]},
                "columns":{"normalized_text":"search_text"}
            }"#,
        )
        .unwrap();

        let result = table
            .add_columns()
            .function(application)
            .computed_options(crate::table::computed_columns::ComputedColumnOptions {
                gpu_class: Some("any".into()),
                gpu_count: Some(2),
                auto_refresh_enabled: true,
                auto_refresh_interval_seconds: None,
                total_cpu_millis: Some(8000),
                total_memory_bytes: Some(17179869184),
                total_gpu_count: Some(2),
            })
            .execute()
            .await
            .unwrap();
        assert_eq!(result.version, 9);
    }

    #[tokio::test]
    async fn test_add_columns_fails_closed_on_newer_function_binding_metadata() {
        let table = Table::new_with_handler("my_table", |request| {
            match request.url().path() {
            "/v1/table/my_table/describe/" => http::Response::builder()
                .status(200)
                .body(
                    r#"{"version":1,"schema":{"fields":[{"name":"x","nullable":true,"type":{"type":"int32"}}],"metadata":{"lancedb::function_bindings":"{\"version\":4,\"bindings\":[]}"}}}"#,
                )
                .unwrap(),
            path => panic!("mutation request must not be sent: {path}"),
        }
        });

        let err = table
            .add_columns()
            .computed("doubled", "x * 2")
            .execute()
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotSupported { .. }));
    }

    /// A remote refresh is a server job: the async form returns its handle,
    /// and the blocking form refuses rather than invent a fill count.
    #[tokio::test]
    async fn test_refresh_column_async_submits_a_backfill_job() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/backfill_column");
            let body = request.body().unwrap().as_bytes().unwrap();
            let value: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(value, serde_json::json!({"column": "doubled"}));
            http::Response::builder()
                .status(202)
                .body(r#"{"job_id": "j-42"}"#)
                .unwrap()
        });

        let job = table.refresh_column_async("doubled").await.unwrap();
        assert_eq!(job.id(), Some("j-42"));

        let err = table.refresh_column("doubled").await.unwrap_err();
        assert!(
            matches!(&err, Error::NotSupported { message }
                if message.contains("refresh_column_async")),
            "{err:?}"
        );
    }

    #[rstest]
    #[case(true)]
    #[case(false)]
    #[tokio::test]
    async fn batch_refresh_checks_support_before_sending_one_request(#[case] supported: bool) {
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    let mut response = http::Response::builder().status(200);
                    if supported {
                        response = response.header("x-lancedb-batch-function-refresh", "1");
                    }
                    response
                        .body(r#"{"version":1,"schema":{"fields":[],"metadata":{}}}"#)
                        .unwrap()
                }
                "/v1/table/my_table/refresh_columns" if supported => {
                    assert_eq!(request.method(), "POST");
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(
                        body,
                        serde_json::json!({"columns": ["embedding", "category"]})
                    );
                    http::Response::builder()
                        .status(202)
                        .body(r#"{"job_id":"batch-job"}"#)
                        .unwrap()
                }
                path => panic!("unexpected batch refresh request: {path}"),
            });
        let result = table.refresh_columns(["embedding", "category"]).await;
        if supported {
            assert_eq!(result.unwrap().id(), Some("batch-job"));
        } else {
            assert!(matches!(result, Err(Error::NotSupported { .. })));
        }
    }

    #[rstest]
    #[case(StatusCode::BAD_GATEWAY)]
    #[case(StatusCode::GATEWAY_TIMEOUT)]
    #[tokio::test]
    async fn batch_refresh_does_not_replay_a_gateway_error(#[case] status: StatusCode) {
        let attempts = Arc::new(AtomicUsize::new(0));
        let submissions = attempts.clone();
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .header("x-lancedb-batch-function-refresh", "1")
                    .body(r#"{"version":1,"schema":{"fields":[],"metadata":{}}}"#)
                    .unwrap(),
                "/v1/table/my_table/refresh_columns" => {
                    assert_eq!(request.method(), "POST");
                    let response = http::Response::builder();
                    if submissions.fetch_add(1, Ordering::SeqCst) == 0 {
                        response.status(status).body("gateway error").unwrap()
                    } else {
                        response
                            .status(202)
                            .body(r#"{"job_id":"duplicate-job"}"#)
                            .unwrap()
                    }
                }
                path => panic!("unexpected batch refresh request: {path}"),
            });

        let result = table.refresh_columns(["embedding", "category"]).await;
        assert!(matches!(
            result,
            Err(Error::Http { status_code: Some(actual), .. }) if actual == status
        ));
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    #[rstest]
    #[case(false)]
    #[case(true)]
    #[tokio::test]
    async fn materialized_view_registry_job_waits_then_reports_the_committed_version(
        #[case] with_progress: bool,
    ) {
        let polls = AtomicUsize::new(0);
        let client = client_with_handler(move |request| -> http::Response<String> {
            match request.url().path() {
                "/v1/jobs/describe" => http::Response::builder()
                    .status(200)
                    .body(
                        json!({
                            "job_id": "job-1",
                            "job_type": "sql",
                            "job_state": if polls.fetch_add(1, Ordering::SeqCst) == 0 {
                                "IN_PROGRESS"
                            } else {
                                "DONE"
                            },
                            "creation_ms": 1,
                        })
                        .to_string(),
                    )
                    .unwrap(),
                "/v1/jobs/stats" => {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["job_id"], "job-1");
                    http::Response::builder()
                        .status(200)
                        .body(
                            r#"{"job_id":"job-1","profile":{},"report":"Function job: finished\nRows: 1600\n"}"#
                                .to_string(),
                        )
                        .unwrap()
                }
                "/v1/table/ns$view/describe/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"version":42,"schema":{"fields":[]}}"#.to_string())
                    .unwrap(),
                path => panic!("unexpected request: {path}"),
            }
        });
        let freshness = Arc::new(Mutex::new(FreshnessState::default()));
        let job = Job::new_typed(Box::new(MaterializedViewRefreshJob {
            inner: RemoteJob::new(client.clone(), "job-1".to_string()),
            client,
            db_name: "analytics".to_string(),
            name: "view".to_string(),
            namespace: vec!["ns".to_string()],
            identifier: "ns$view".to_string(),
            server_version: Default::default(),
            sql_client: None,
            freshness: freshness.clone(),
            freshness_request: FreshnessHeaders::default(),
        }));

        assert_eq!(job.id(), Some("job-1"));
        assert_eq!(
            job.stats().await.unwrap().as_deref(),
            Some("Function job: finished\nRows: 1600\n")
        );
        let observations = Arc::new(Mutex::new(Vec::new()));
        let observed = observations.clone();
        let result: RefreshMaterializedViewResult = if with_progress {
            job.wait_with_progress(move |description| {
                observed
                    .lock()
                    .unwrap()
                    .push(description.progress_snapshot());
            })
            .await
            .unwrap()
        } else {
            job.wait().await.unwrap()
        };
        if with_progress {
            let observations = observations.lock().unwrap();
            assert_eq!(observations.len(), 2);
            assert_eq!(observations[0]["state"], "running");
            assert_eq!(observations[1]["state"], "finished");
        }
        assert_eq!(result.version, 42);
        assert_eq!(result.mode, None);
        assert_eq!(result.rows_written, None);
        assert_eq!(result.source_version, None);
        assert_eq!(freshness.lock().unwrap().min_read_version, Some(42));
    }

    #[rstest]
    #[case(None)]
    #[case(Some(1))]
    #[case(Some(8))]
    #[tokio::test]
    async fn test_refresh_column_async_batch_size(#[case] batch_size: Option<usize>) {
        use crate::table::{Ref, RefreshColumnOptions};

        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/branches/create/" => http::Response::builder()
                    .status(200)
                    .body("{}".to_string())
                    .unwrap(),
                "/v1/table/my_table/describe/" => simple_describe_response(),
                "/v1/table/my_table/backfill_column" => {
                    let mut expected = serde_json::json!({"column": "quality", "branch": "exp"});
                    if let Some(batch_size) = batch_size {
                        expected["batch_size"] = serde_json::json!(batch_size);
                    }
                    assert_eq!(request_body_json(&request), expected);
                    http::Response::builder()
                        .status(202)
                        .body(r#"{"job_id": "j-42"}"#.to_string())
                        .unwrap()
                }
                path => panic!("unexpected request: {path}"),
            });
        let branch = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap();
        let options = RefreshColumnOptions {
            batch_size,
            ..Default::default()
        };
        let job = branch
            .refresh_column_async_with_options("quality", options)
            .await
            .unwrap();
        assert_eq!(job.id(), Some("j-42"));
    }

    #[tokio::test]
    async fn test_refresh_column_async_gpu_placement_options() {
        use crate::table::RefreshColumnOptions;

        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/backfill_column");
            assert_eq!(
                request_body_json(&request),
                serde_json::json!({
                    "column": "quality",
                    "gpu_class": "a10g",
                    "total_gpu_count": 2,
                })
            );
            http::Response::builder()
                .status(202)
                .body(r#"{"job_id": "j-gpu"}"#)
                .unwrap()
        });
        let options = RefreshColumnOptions::default()
            .gpu_class("a10g")
            .total_gpu_count(2);
        let job = table
            .refresh_column_async_with_options("quality", options)
            .await
            .unwrap();
        assert_eq!(job.id(), Some("j-gpu"));
    }

    #[rstest]
    #[case(None, 0)]
    #[case(Some(2), 2)]
    #[tokio::test]
    async fn test_refresh_column_async_resource_budget(
        #[case] total_gpu_count: Option<u32>,
        #[case] expected_gpu_count: u32,
    ) {
        use crate::table::{FunctionWorkerResourceBudget, RefreshColumnOptions};

        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/backfill_column");
            assert_eq!(
                request_body_json(&request),
                serde_json::json!({
                    "column": "quality",
                    "total_cpu_millis": 8_000,
                        "total_memory_bytes": 17_179_869_184_u64,
                        "total_gpu_count": expected_gpu_count,
                })
            );
            http::Response::builder()
                .status(202)
                .body(r#"{"job_id":"j-budget"}"#)
                .unwrap()
        });
        let mut budget = FunctionWorkerResourceBudget::new(8_000, 17_179_869_184);
        if let Some(total_gpu_count) = total_gpu_count {
            budget = budget.with_total_gpu_count(total_gpu_count);
        }
        let job = table
            .refresh_column_async_with_options(
                "quality",
                RefreshColumnOptions::default()
                    .total_cpu_millis((budget).total_cpu_millis)
                    .total_memory_bytes((budget).total_memory_bytes)
                    .total_gpu_count((budget).total_gpu_count),
            )
            .await
            .unwrap();
        assert_eq!(job.id(), Some("j-budget"));
    }

    #[tokio::test]
    async fn test_refresh_column_async_structured_resource_options() {
        use crate::table::{
            FunctionRefreshPlanningConfig, FunctionRefreshPodResources, RefreshColumnOptions,
        };

        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/backfill_column");
            assert_eq!(
                request_body_json(&request),
                serde_json::json!({
                    "column": "quality",
                    "supervisor_resources": {
                        "cpu_millis": 2_000,
                        "memory_bytes": 4_294_967_296_u64,
                        "ephemeral_storage_bytes": 10_737_418_240_u64,
                    },
                    "planning_workers": {
                        "resources": {
                            "cpu_millis": 1_000,
                            "memory_bytes": 2_147_483_648_u64,
                            "ephemeral_storage_bytes": 5_368_709_120_u64,
                        },
                        "max_workers": 4,
                        "rows_per_worker": 100_000,
                        "fragments_per_worker": 8,
                    },
                })
            );
            http::Response::builder()
                .status(202)
                .body(r#"{"job_id":"j-structured"}"#)
                .unwrap()
        });
        let supervisor = FunctionRefreshPodResources::new(2_000, 4_294_967_296, 10_737_418_240);
        let planning = FunctionRefreshPlanningConfig::new(
            FunctionRefreshPodResources::new(1_000, 2_147_483_648, 5_368_709_120),
            4,
            100_000,
            8,
        );
        let job = table
            .refresh_column_async_with_options(
                "quality",
                RefreshColumnOptions::default()
                    .supervisor_resources(supervisor)
                    .planning_workers(planning),
            )
            .await
            .unwrap();
        assert_eq!(job.id(), Some("j-structured"));
    }

    #[tokio::test]
    async fn test_refresh_column_async_retry_policy() {
        use crate::function::{FunctionErrorPolicy, FunctionRetryPolicy};
        use crate::table::RefreshColumnOptions;
        let policy = FunctionRetryPolicy::transient();
        let expected_policy = serde_json::to_value(&policy).unwrap();
        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/backfill_column");
            assert_eq!(
                request_body_json(&request),
                serde_json::json!({
                    "column":"quality", "retry_policy": expected_policy, "error_policy":"skip",
                })
            );
            http::Response::builder()
                .status(202)
                .body(r#"{"job_id":"j-retry"}"#.to_string())
                .unwrap()
        });
        let options = RefreshColumnOptions::default()
            .retry_policy(policy)
            .error_policy(FunctionErrorPolicy::Skip);
        assert_eq!(
            table
                .refresh_column_async_with_options("quality", options)
                .await
                .unwrap()
                .id(),
            Some("j-retry")
        );
    }

    #[tokio::test]
    async fn test_refresh_column_async_filter_and_failure_options() {
        use crate::function::FunctionErrorPolicy;
        use crate::table::RefreshColumnOptions;

        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/backfill_column");
            assert_eq!(
                request_body_json(&request),
                serde_json::json!({
                    "column": "quality",
                    "where": "id % 2 = 0",
                    "max_concurrency": 3,
                    "publication_interval_rows": 60,
                    "error_policy": "skip",
                    "max_failed_fraction": 0.01,
                    "max_failed_rows": 50,
                    "row_timeout_seconds": 30.0,
                    "init_timeout_seconds": 120.0,
                    "num_workers": 4,
                    "max_executor_processes_per_worker": 2,
                })
            );
            http::Response::builder()
                .status(202)
                .body(r#"{"job_id": "j-filtered"}"#)
                .unwrap()
        });
        let options = RefreshColumnOptions::default()
            .where_clause("id % 2 = 0")
            .max_concurrency(3)
            .publication_interval_rows(60)
            .error_policy(FunctionErrorPolicy::Skip)
            .max_failed_fraction(0.01)
            .max_failed_rows(50)
            .row_timeout_seconds(30.0)
            .init_timeout_seconds(120.0)
            .num_workers(4)
            .max_executor_processes_per_worker(2);
        let job = table
            .refresh_column_async_with_options("quality", options)
            .await
            .unwrap();
        assert_eq!(job.id(), Some("j-filtered"));
    }

    #[tokio::test]
    async fn test_refresh_column_rejects_invalid_filter_and_limit_options_before_request() {
        use crate::table::{
            FunctionRefreshPlanningConfig, FunctionRefreshPodResources, RefreshColumnOptions,
        };

        let table = Table::new_with_handler("my_table", |_| -> http::Response<String> {
            panic!("invalid refresh options must not send a request")
        });
        for (options, expected) in [
            (RefreshColumnOptions::default().where_clause("  "), "where"),
            (
                RefreshColumnOptions::default().max_failed_fraction(1.5),
                "max_failed_fraction",
            ),
            (
                RefreshColumnOptions::default().max_failed_fraction(f64::NAN),
                "max_failed_fraction",
            ),
            (
                RefreshColumnOptions::default().row_timeout_seconds(0.0),
                "row_timeout_seconds",
            ),
            (
                RefreshColumnOptions::default().init_timeout_seconds(f64::INFINITY),
                "init_timeout_seconds",
            ),
            (
                RefreshColumnOptions::default().num_workers(0),
                "num_workers",
            ),
            (
                RefreshColumnOptions::default().max_concurrency(0),
                "max_concurrency",
            ),
            (
                RefreshColumnOptions::default().max_job_attempts(0),
                "max_job_attempts",
            ),
            (
                RefreshColumnOptions::default().max_executor_processes_per_worker(0),
                "max_executor_processes_per_worker",
            ),
            (
                RefreshColumnOptions::default().publication_interval_rows(0),
                "publication_interval_rows",
            ),
            (
                RefreshColumnOptions::default()
                    .supervisor_resources(FunctionRefreshPodResources::new(0, 1, 1)),
                "supervisor_resources.cpu_millis",
            ),
            (
                RefreshColumnOptions::default().planning_workers(
                    FunctionRefreshPlanningConfig::new(
                        FunctionRefreshPodResources::new(1, 1, 0),
                        1,
                        1,
                        1,
                    ),
                ),
                "planning_workers.resources.ephemeral_storage_bytes",
            ),
            (
                RefreshColumnOptions::default().planning_workers(
                    FunctionRefreshPlanningConfig::new(
                        FunctionRefreshPodResources::new(1, 1, 1),
                        0,
                        1,
                        1,
                    ),
                ),
                "planning_workers.max_workers",
            ),
            (
                RefreshColumnOptions::default().planning_workers(
                    FunctionRefreshPlanningConfig::new(
                        FunctionRefreshPodResources::new(1, 1, 1),
                        1,
                        0,
                        1,
                    ),
                ),
                "planning_workers.rows_per_worker",
            ),
            (
                RefreshColumnOptions::default().planning_workers(
                    FunctionRefreshPlanningConfig::new(
                        FunctionRefreshPodResources::new(1, 1, 1),
                        1,
                        1,
                        0,
                    ),
                ),
                "planning_workers.fragments_per_worker",
            ),
        ] {
            let error = table
                .refresh_column_async_with_options("quality", options)
                .await
                .unwrap_err();
            assert!(
                matches!(&error, Error::InvalidInput { message } if message.contains(expected)),
                "{error:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_refresh_column_rejects_invalid_gpu_options_before_request() {
        use crate::table::{FunctionWorkerResourceBudget, RefreshColumnOptions};

        let table = Table::new_with_handler("my_table", |_| -> http::Response<String> {
            panic!("invalid GPU options must not send a request")
        });
        for (options, expected) in [
            (
                RefreshColumnOptions::default().gpu_class("A10G"),
                "gpu_class",
            ),
            (
                RefreshColumnOptions::default().gpu_class("-a10g"),
                "gpu_class",
            ),
            (
                RefreshColumnOptions::default()
                    .total_cpu_millis((FunctionWorkerResourceBudget::new(0, 1)).total_cpu_millis)
                    .total_memory_bytes(
                        (FunctionWorkerResourceBudget::new(0, 1)).total_memory_bytes,
                    )
                    .total_gpu_count((FunctionWorkerResourceBudget::new(0, 1)).total_gpu_count),
                "total_cpu_millis",
            ),
            (
                RefreshColumnOptions::default()
                    .total_cpu_millis((FunctionWorkerResourceBudget::new(1, 0)).total_cpu_millis)
                    .total_memory_bytes(
                        (FunctionWorkerResourceBudget::new(1, 0)).total_memory_bytes,
                    )
                    .total_gpu_count((FunctionWorkerResourceBudget::new(1, 0)).total_gpu_count),
                "total_memory_bytes",
            ),
        ] {
            let error = table
                .refresh_column_async_with_options("quality", options)
                .await
                .unwrap_err();
            assert!(
                matches!(&error, Error::InvalidInput { message } if message.contains(expected)),
                "{error:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_refresh_column_rejects_zero_batch_size_before_request() {
        use crate::table::RefreshColumnOptions;

        let table = Table::new_with_handler("my_table", |_| -> http::Response<String> {
            panic!("invalid batch size must not send a request")
        });
        let options = RefreshColumnOptions::default().batch_size(0);
        let error = table
            .refresh_column_with_options("quality", options.clone())
            .await
            .unwrap_err();
        assert!(matches!(error, Error::InvalidInput { message } if message.contains("batch_size")));
        let error = table
            .refresh_column_async_with_options("quality", options)
            .await
            .unwrap_err();
        assert!(matches!(error, Error::InvalidInput { message } if message.contains("batch_size")));
    }

    #[rstest]
    #[case(false, "Function is unavailable")]
    #[case(true, "Function name was not found")]
    #[tokio::test]
    async fn test_function_column_operations_preserve_dependency_not_found(
        #[case] declare_column: bool,
        #[case] message: &'static str,
    ) {
        let schema_requests = Arc::new(AtomicUsize::new(0));
        let requests = schema_requests.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    requests.fetch_add(1, Ordering::SeqCst);
                    http::Response::builder()
                        .status(200)
                        .body(
                            r#"{"version":1,"schema":{"fields":[{"name":"description","nullable":true,"type":{"type":"string"}}]}}"#.to_string(),
                        )
                        .unwrap()
                }
                "/v1/table/my_table/backfill_column" | "/v1/table/my_table/add_columns/" => {
                    http::Response::builder()
                        .status(404)
                        .body(json!({"code": 4, "error": message}).to_string())
                        .unwrap()
                }
                path => panic!("unexpected request: {path}"),
            }
        });
        table.schema().await.unwrap();
        assert_eq!(schema_requests.load(Ordering::SeqCst), 1);

        let error = if declare_column {
            let fixture: serde_json::Value = serde_json::from_str(include_str!(
                "../../tests/fixtures/first_class_functions/v1/remote_fixed_size_declaration_request.json"
            ))
            .unwrap();
            let application = crate::function::FunctionApplication::from_json(
                &fixture["function"]["application"].to_string(),
            )
            .unwrap();
            table
                .add_columns()
                .function_as("embedding", application)
                .execute()
                .await
                .unwrap_err()
        } else {
            table.refresh_column_async("embedding").await.unwrap_err()
        };
        let Error::Http {
            source,
            status_code,
            request_id,
        } = error
        else {
            panic!("dependency 404 was misclassified: {error:?}");
        };
        assert_eq!(status_code, Some(StatusCode::NOT_FOUND));
        assert!(source.to_string().contains(message));
        assert!(!request_id.is_empty());

        table.schema().await.unwrap();
        assert_eq!(schema_requests.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_function_column_status_decodes_one_exact_snapshot() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "GET");
            assert_eq!(
                request.url().path(),
                "/v1/table/my_table/function_columns/status"
            );
            assert_eq!(request.url().query(), None);
            http::Response::builder()
                .status(200)
                .body(
                    r#"[{
                        "column":"embedding",
                        "binding_id":"fb_01",
                        "function":{
                            "name":"embed",
                            "object_id":"embed",
                            "location":"objects/embed",
                            "version":"7",
                            "manifest_digest":"sha256:abc"
                        },
                        "table_version":42,
                        "rows":10,
                        "fresh":6,
                        "stale":2,
                        "never_computed":1,
                        "failed":1,
                        "last_refresh_job":{
                            "job_id":"job-7",
                            "state":"finished",
                            "automatic":true,
                            "completed_at_millis":1790000000000
                        },
                        "auto_refresh":{
                            "enabled":true,
                            "interval_seconds":60,
                            "active_job_id":null,
                            "state":"unobservable",
                            "failure_streak":0,
                            "next_run_at_millis":null,
                            "next_run_at_reason":"authoritative_scheduler_projection_unavailable"
                        }
                    }]"#,
                )
                .unwrap()
        });

        let statuses = table.function_column_statuses(None).await.unwrap();
        assert_eq!(statuses.len(), 1);
        assert_eq!(statuses[0].table_version, 42);
        assert_eq!(statuses[0].failed, 1);
        assert_eq!(
            statuses[0]
                .last_refresh_job
                .as_ref()
                .map(|job| job.job_id.as_str()),
            Some("job-7")
        );
        assert_eq!(
            statuses[0].auto_refresh.state,
            crate::table::FunctionColumnAutoRefreshState::Unobservable
        );
    }

    #[tokio::test]
    async fn test_function_column_status_filters_with_a_get_query() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "GET");
            assert_eq!(request.url().query(), Some("column=embedding"));
            http::Response::builder()
                .status(200)
                .body(
                    r#"[{
                        "column":"embedding",
                        "binding_id":"fb_01",
                        "function":{
                            "name":"embed",
                            "object_id":"embed",
                            "location":"objects/embed",
                            "version":"7",
                            "manifest_digest":"sha256:abc"
                        },
                        "table_version":42,
                        "rows":0,
                        "fresh":0,
                        "stale":0,
                        "never_computed":0,
                        "failed":0,
                        "auto_refresh":{
                            "enabled":false,
                            "state":"disabled",
                            "failure_streak":0,
                            "next_run_at_millis":null
                        }
                    }]"#,
                )
                .unwrap()
        });

        let status = table.function_column_status("embedding").await.unwrap();
        assert_eq!(status.column, "embedding");
        assert!(status.last_refresh_job.is_none());
        assert_eq!(
            status.auto_refresh.state,
            crate::table::FunctionColumnAutoRefreshState::Disabled
        );
    }

    #[tokio::test]
    async fn test_wait_for_function_column_retries_only_typed_finalization_pending() {
        let calls = Arc::new(AtomicUsize::new(0));
        let table = Table::new_with_handler("my_table", {
            let calls = calls.clone();
            move |_request| {
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    http::Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .header(
                            "x-lancedb-error-code",
                            crate::table::function_column_status::FINALIZATION_PENDING_ERROR_CODE,
                        )
                        .body(b"finalization pending".to_vec())
                        .unwrap()
                } else {
                    http::Response::builder()
                        .status(200)
                        .body(
                            br#"[{
                                "column":"embedding",
                                "binding_id":"fb_01",
                                "function":{
                                    "name":"embed",
                                    "object_id":"embed",
                                    "location":"objects/embed",
                                    "version":"7",
                                    "manifest_digest":"sha256:abc"
                                },
                                "table_version":42,
                                "rows":0,
                                "fresh":0,
                                "stale":0,
                                "never_computed":0,
                                "failed":0,
                                "auto_refresh":{
                                    "enabled":false,
                                    "state":"disabled",
                                    "failure_streak":0,
                                    "next_run_at_millis":null
                                }
                            }]"#
                            .to_vec(),
                        )
                        .unwrap()
                }
            }
        });

        let status = table
            .wait_for_function_column("embedding", Some(Duration::from_secs(2)))
            .await
            .unwrap();
        assert_eq!(status.table_version, 42);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_finalization_code_on_other_status_is_not_retried() {
        let calls = Arc::new(AtomicUsize::new(0));
        let table = Table::new_with_handler("my_table", {
            let calls = calls.clone();
            move |_request| {
                calls.fetch_add(1, Ordering::SeqCst);
                http::Response::builder()
                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                    .header(
                        "x-lancedb-error-code",
                        crate::table::function_column_status::FINALIZATION_PENDING_ERROR_CODE,
                    )
                    .body(b"misclassified pending".to_vec())
                    .unwrap()
            }
        });

        let error = table
            .wait_for_function_column("embedding", Some(Duration::from_secs(2)))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("misclassified pending"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_wait_for_function_column_does_not_retry_generic_500() {
        let calls = Arc::new(AtomicUsize::new(0));
        let table = Table::new_with_handler("my_table", {
            let calls = calls.clone();
            move |_request| {
                calls.fetch_add(1, Ordering::SeqCst);
                http::Response::builder()
                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                    .body(b"corrupt freshness evidence".to_vec())
                    .unwrap()
            }
        });

        let error = table
            .wait_for_function_column("embedding", Some(Duration::from_secs(2)))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("corrupt freshness evidence"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_wait_for_function_column_observes_latest_publications_without_checkout() {
        let calls = Arc::new(AtomicUsize::new(0));
        let observed_headers = Arc::new(Mutex::new(Vec::new()));
        let table = Table::new_with_handler("my_table", {
            let calls = calls.clone();
            let observed_headers = observed_headers.clone();
            move |request| {
                assert_eq!(request.method(), "GET");
                assert_eq!(
                    request.url().path(),
                    "/v1/table/my_table/function_columns/status"
                );
                let query: std::collections::BTreeMap<_, _> = request.url().query_pairs().collect();
                assert_eq!(
                    query.get("column").map(|value| value.as_ref()),
                    Some("embedding")
                );
                assert!(
                    !query.contains_key("version"),
                    "a latest status poll must not use an explicit version"
                );

                let min_timestamp = request
                    .headers()
                    .get("x-lancedb-min-timestamp")
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned);
                let min_read_version = request
                    .headers()
                    .get("x-lancedb-min-read-version")
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned);
                observed_headers
                    .lock()
                    .unwrap()
                    .push((min_timestamp.clone(), min_read_version));

                let call = calls.fetch_add(1, Ordering::SeqCst);
                let (version, fresh, never_computed) = if call > 0 && min_timestamp.is_some() {
                    (11, 2, 0)
                } else {
                    (4, 0, 2)
                };
                http::Response::builder()
                    .status(200)
                    .header("x-lancedb-version", version.to_string())
                    .body(format!(
                        r#"[{{
                            "column":"embedding",
                            "binding_id":"fb_01",
                            "function":{{
                                "name":"embed",
                                "object_id":"embed",
                                "location":"objects/embed",
                                "version":"7",
                                "manifest_digest":"sha256:abc"
                            }},
                            "table_version":{version},
                            "rows":2,
                            "fresh":{fresh},
                            "stale":0,
                            "never_computed":{never_computed},
                            "failed":0,
                            "auto_refresh":{{
                                "enabled":false,
                                "state":"disabled",
                                "failure_streak":0,
                                "next_run_at_millis":null
                            }}
                        }}]"#,
                    ))
                    .unwrap()
            }
        });

        let status = table
            .wait_for_function_column("embedding", Some(Duration::from_secs(2)))
            .await
            .unwrap();
        assert_eq!(status.table_version, 11);
        assert_eq!(status.fresh, 2);
        assert_eq!(status.never_computed, 0);
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        let observed_headers = observed_headers.lock().unwrap();
        assert_eq!(observed_headers.len(), 2);
        assert!(
            observed_headers[0].0.is_some(),
            "the first latest poll must establish a current timestamp baseline"
        );
        assert!(
            observed_headers[1].0.is_some(),
            "each latest poll must advance the timestamp baseline"
        );
        assert_eq!(
            observed_headers[1].1.as_deref(),
            Some("4"),
            "the latest poll must retain the monotonic read watermark"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_wait_for_function_column_preserves_inflight_write_fence() {
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = std::sync::Arc::new(std::sync::Mutex::new(release_rx));
        let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = requests.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            match request.url().path() {
                "/v1/table/my_table/update/" => {
                    arrived_tx.send(()).unwrap();
                    release_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(std::time::Duration::from_secs(15))
                        .unwrap();
                    http::Response::builder()
                        .status(200)
                        .header("x-lancedb-version", "5")
                        .body(r#"{"rows_updated":2,"version":5}"#.to_string())
                        .unwrap()
                }
                "/v1/table/my_table/function_columns/status" => {
                    // This node caches version 4 during the status request,
                    // after its timestamp fence and before the write commits.
                    assert!(request.headers().contains_key("x-lancedb-min-timestamp"));
                    http::Response::builder()
                        .status(200)
                        .header("x-lancedb-version", "4")
                        .body(
                            r#"[{"column":"embedding","binding_id":"fb_01",
                            "function":{"name":"embed","object_id":"embed",
                                "location":"objects/embed","version":"7",
                                "manifest_digest":"sha256:abc"},
                            "table_version":4,"rows":2,"fresh":2,"stale":0,
                            "never_computed":0,"failed":0,
                            "auto_refresh":{"enabled":false,"state":"disabled",
                                "failure_streak":0,"next_run_at_millis":null}}]"#
                                .to_string(),
                        )
                        .unwrap()
                }
                "/v1/table/my_table/count_rows/" => {
                    captured.lock().unwrap().push(request.headers().clone());
                    // The timestamp still admits the cached pre-write view.
                    // The write-version fence is what must force a refresh.
                    let count = if request
                        .headers()
                        .get("x-lancedb-min-version")
                        .and_then(|v| v.to_str().ok())
                        == Some("5")
                    {
                        "2"
                    } else {
                        "1"
                    };
                    http::Response::builder()
                        .status(200)
                        .body(count.to_string())
                        .unwrap()
                }
                path => panic!("unexpected path: {path}"),
            }
        });
        let update = tokio::spawn({
            let table = table.clone();
            async move { table.update().column("a", "a + 1").execute().await }
        });
        tokio::task::spawn_blocking(move || {
            arrived_rx
                .recv_timeout(std::time::Duration::from_secs(15))
                .unwrap()
        })
        .await
        .unwrap();
        table
            .wait_for_function_column("embedding", Some(std::time::Duration::from_secs(2)))
            .await
            .unwrap();
        release_tx.send(()).unwrap();
        assert_eq!(update.await.unwrap().unwrap().version, 5);
        // With initial values [0, 1], a += 1 changes a > 0 from one row to two.
        let count = table.count_rows(Some("a > 0".to_string())).await.unwrap();
        let requests = requests.lock().unwrap();
        let headers = &requests[0];
        assert_eq!(
            headers
                .get("x-lancedb-min-version")
                .and_then(|v| v.to_str().ok()),
            Some("5"),
            "polling must not discard an in-flight write's returned version"
        );
        assert_eq!(
            count, 2,
            "read after completed write must observe the write"
        );
    }

    #[tokio::test]
    async fn test_wait_for_function_column_does_not_unpin_a_pinned_handle() {
        let status_calls = Arc::new(AtomicUsize::new(0));
        let table = Table::new_with_handler("my_table", {
            let status_calls = status_calls.clone();
            move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    assert_eq!(request_body_json(&request)["version"], 42);
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version":42,"schema":{"fields":[]}}"#.to_string())
                        .unwrap()
                }
                "/v1/table/my_table/function_columns/status" => {
                    let query: std::collections::BTreeMap<_, _> =
                        request.url().query_pairs().collect();
                    assert_eq!(
                        query.get("column").map(|value| value.as_ref()),
                        Some("embedding")
                    );
                    assert_eq!(query.get("version").map(|value| value.as_ref()), Some("42"));
                    assert!(
                        !request.headers().contains_key("x-lancedb-min-timestamp"),
                        "a pinned status poll must not carry latest freshness headers"
                    );
                    let call = status_calls.fetch_add(1, Ordering::SeqCst);
                    let (fresh, never_computed) = if call == 0 { (0, 2) } else { (2, 0) };
                    http::Response::builder()
                        .status(200)
                        .header("x-lancedb-version", "42")
                        .body(format!(
                            r#"[{{
                                "column":"embedding",
                                "binding_id":"fb_01",
                                "function":{{
                                    "name":"embed",
                                    "object_id":"embed",
                                    "location":"objects/embed",
                                    "version":"7",
                                    "manifest_digest":"sha256:abc"
                                }},
                                "table_version":42,
                                "rows":2,
                                "fresh":{fresh},
                                "stale":0,
                                "never_computed":{never_computed},
                                "failed":0,
                                "auto_refresh":{{
                                    "enabled":false,
                                    "state":"disabled",
                                    "failure_streak":0,
                                    "next_run_at_millis":null
                                }}
                            }}]"#,
                        ))
                        .unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            }
        });
        table.checkout(42).await.unwrap();

        let status = table
            .wait_for_function_column("embedding", Some(Duration::from_secs(2)))
            .await
            .unwrap();
        assert_eq!(status.table_version, 42);
        assert_eq!(status.fresh, 2);
        assert_eq!(status.never_computed, 0);
        assert_eq!(status_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_function_column_status_decodes_agent_up_to_date() {
        let table = Table::new_with_handler("my_table", |_request| {
            http::Response::builder()
                .status(200)
                .body(
                    r#"[{
                        "column":"embedding",
                        "binding_id":"fb_01",
                        "function":{
                            "name":"embed",
                            "object_id":"embed",
                            "location":"objects/embed",
                            "version":"7",
                            "manifest_digest":"sha256:abc"
                        },
                        "table_version":42,
                        "rows":4,
                        "fresh":4,
                        "stale":0,
                        "never_computed":0,
                        "failed":0,
                        "auto_refresh":{
                            "enabled":true,
                            "interval_seconds":60,
                            "state":"up_to_date",
                            "failure_streak":0,
                            "next_run_at_millis":null
                        }
                    }]"#,
                )
                .unwrap()
        });

        let status = table.function_column_status("embedding").await.unwrap();
        assert_eq!(
            status.auto_refresh.state,
            crate::table::FunctionColumnAutoRefreshState::UpToDate
        );
    }

    #[tokio::test]
    async fn test_function_column_status_decodes_scheduler_lifecycle_and_failures() {
        let table = Table::new_with_handler("my_table", |_request| {
            http::Response::builder()
                .status(200)
                .body(
                    r#"[
                    {
                        "column":"embedding",
                        "binding_id":"fb_01",
                        "function":{
                            "name":"embed",
                            "object_id":"embed",
                            "location":"objects/embed",
                            "version":"7",
                            "manifest_digest":"sha256:abc"
                        },
                        "table_version":42,
                        "rows":4,
                        "fresh":2,
                        "stale":2,
                        "never_computed":0,
                        "failed":0,
                        "last_refresh_job":{
                            "job_id":"job-cancelled",
                            "state":"cancelled",
                            "automatic":true,
                            "completed_at_millis":1790000002000
                        },
                        "last_failure_job":{
                            "job_id":"job-failed",
                            "state":"failed",
                            "automatic":true,
                            "completed_at_millis":1790000001000,
                            "failure":{
                                "phase":"finalize",
                                "message":"worker timed out",
                                "traceback":"Traceback: timeout",
                                "retryable":true,
                                "sql_job_id":"sql-job-7"
                            }
                        },
                        "auto_refresh":{
                            "enabled":true,
                            "interval_seconds":60,
                            "active_job_id":"job-queued",
                            "state":"queued",
                            "failure_streak":1,
                            "next_run_at_millis":null,
                            "next_run_at_reason":"job_queued_not_started"
                        }
                    },
                    {
                        "column":"rerank",
                        "binding_id":"fb_02",
                        "function":{
                            "name":"rerank",
                            "object_id":"rerank",
                            "location":"objects/rerank",
                            "version":"3",
                            "manifest_digest":"sha256:def"
                        },
                        "table_version":42,
                        "rows":0,
                        "fresh":0,
                        "stale":0,
                        "never_computed":0,
                        "failed":0,
                        "auto_refresh":{
                            "enabled":true,
                            "interval_seconds":60,
                            "state":"blocked",
                            "failure_streak":5,
                            "blocked_reason":"failure_threshold_reached",
                            "next_run_at_millis":null
                        }
                    },
                    {
                        "column":"classify",
                        "binding_id":"fb_03",
                        "function":{
                            "name":"classify",
                            "object_id":"classify",
                            "location":"objects/classify",
                            "version":"2",
                            "manifest_digest":"sha256:ghi"
                        },
                        "table_version":42,
                        "rows":0,
                        "fresh":0,
                        "stale":0,
                        "never_computed":0,
                        "failed":0,
                        "auto_refresh":{
                            "enabled":true,
                            "interval_seconds":60,
                            "state":"blocked",
                            "failure_streak":0,
                            "blocked_reason":"binding_revision_missing",
                            "next_run_at_millis":null
                        }
                    },
                    {
                        "column":"summarize",
                        "binding_id":"fb_04",
                        "function":{
                            "name":"summarize",
                            "object_id":"summarize",
                            "location":"objects/summarize",
                            "version":"4",
                            "manifest_digest":"sha256:jkl"
                        },
                        "table_version":42,
                        "rows":0,
                        "fresh":0,
                        "stale":0,
                        "never_computed":0,
                        "failed":0,
                        "auto_refresh":{
                            "enabled":true,
                            "interval_seconds":60,
                            "state":"blocked",
                            "failure_streak":3,
                            "effective_cooldown_millis":8000,
                            "blocked_reason":"preparation_backoff",
                            "next_run_at_millis":null
                        }
                    }]"#,
                )
                .unwrap()
        });

        let statuses = table.function_column_statuses(None).await.unwrap();
        assert_eq!(statuses.len(), 4);
        let status = &statuses[0];
        assert_eq!(
            status.auto_refresh.state,
            crate::table::FunctionColumnAutoRefreshState::Queued
        );
        assert_eq!(
            status.auto_refresh.active_job_id.as_deref(),
            Some("job-queued")
        );
        assert_eq!(
            status.auto_refresh.next_run_at_reason.as_deref(),
            Some("job_queued_not_started")
        );
        assert_eq!(
            status
                .last_refresh_job
                .as_ref()
                .map(|job| job.state.as_str()),
            Some("cancelled")
        );
        let failure_job = status.last_failure_job.as_ref().unwrap();
        assert_eq!(failure_job.job_id, "job-failed");
        let failure = failure_job.failure.as_ref().unwrap();
        assert_eq!(failure.phase.as_deref(), Some("finalize"));
        assert_eq!(failure.message.as_deref(), Some("worker timed out"));
        assert_eq!(failure.retryable, Some(true));
        assert_eq!(failure.sql_job_id.as_deref(), Some("sql-job-7"));

        assert_eq!(statuses[1].auto_refresh.failure_streak, 5);
        assert_eq!(
            statuses[1].auto_refresh.blocked_reason,
            Some(crate::table::FunctionColumnAutoRefreshBlockedReason::FailureThresholdReached)
        );
        assert_eq!(
            statuses[2].auto_refresh.blocked_reason,
            Some(crate::table::FunctionColumnAutoRefreshBlockedReason::BindingRevisionMissing)
        );
        assert_eq!(statuses[3].auto_refresh.failure_streak, 3);
        assert_eq!(
            statuses[3].auto_refresh.effective_cooldown_millis,
            Some(8000)
        );
        assert_eq!(
            statuses[3].auto_refresh.blocked_reason,
            Some(crate::table::FunctionColumnAutoRefreshBlockedReason::PreparationBackoff)
        );
    }

    #[tokio::test]
    async fn test_function_column_status_passes_a_pinned_version() {
        let calls = Arc::new(AtomicUsize::new(0));
        let status_calls = Arc::new(AtomicUsize::new(0));
        let table = Table::new_with_handler("my_table", {
            let calls = calls.clone();
            let status_calls = status_calls.clone();
            move |request| {
                calls.fetch_add(1, Ordering::SeqCst);
                match request.url().path() {
                    "/v1/table/my_table/describe/" => {
                        assert_eq!(request_body_json(&request)["version"], 42);
                        http::Response::builder()
                            .status(200)
                            .body(r#"{"version":42,"schema":{"fields":[]}}"#.to_string())
                            .unwrap()
                    }
                    "/v1/table/my_table/function_columns/status" => {
                        assert_eq!(request.method(), "GET");
                        let query: std::collections::BTreeMap<_, _> =
                            request.url().query_pairs().collect();
                        assert_eq!(
                            query.get("column").map(|value| value.as_ref()),
                            Some("embedding")
                        );
                        assert_eq!(query.get("version").map(|value| value.as_ref()), Some("42"));
                        let returned_version = if status_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                            42
                        } else {
                            43
                        };
                        http::Response::builder()
                            .status(200)
                            .body(format!(
                                r#"[{{
                                    "column":"embedding",
                                    "binding_id":"fb_01",
                                    "function":{{
                                        "name":"embed",
                                        "object_id":"embed",
                                        "location":"objects/embed",
                                        "version":"7",
                                        "manifest_digest":"sha256:abc"
                                    }},
                                    "table_version":{returned_version},
                                    "rows":0,
                                    "fresh":0,
                                    "stale":0,
                                    "never_computed":0,
                                    "failed":0,
                                    "auto_refresh":{{
                                        "enabled":false,
                                        "state":"disabled",
                                        "failure_streak":0,
                                        "next_run_at_millis":null
                                    }}
                                }}]"#,
                            ))
                            .unwrap()
                    }
                    path => panic!("unexpected request path: {path}"),
                }
            }
        });
        table.checkout(42).await.unwrap();

        let status = table.function_column_status("embedding").await.unwrap();
        assert_eq!(status.table_version, 42);
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        let error = table.function_column_status("embedding").await.unwrap_err();
        assert!(
            error.to_string().contains(
                "returned table version 43, but the table handle is pinned to version 42"
            )
        );
        assert_eq!(status_calls.load(Ordering::SeqCst), 2);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn test_function_column_status_keeps_latest_freshness_headers() {
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            |request| {
                assert_eq!(request.method(), "GET");
                assert_eq!(
                    request.url().query_pairs().collect::<Vec<_>>(),
                    vec![(
                        std::borrow::Cow::Borrowed("column"),
                        std::borrow::Cow::Borrowed("embedding")
                    )]
                );
                assert_eq!(
                    request
                        .headers()
                        .get("x-lancedb-min-version")
                        .and_then(|value| value.to_str().ok()),
                    Some("7")
                );
                http::Response::builder()
                    .status(200)
                    .body(
                        r#"[{
                            "column":"embedding",
                            "binding_id":"fb_01",
                            "function":{
                                "name":"embed",
                                "object_id":"embed",
                                "location":"objects/embed",
                                "version":"7",
                                "manifest_digest":"sha256:abc"
                            },
                            "table_version":42,
                            "rows":0,
                            "fresh":0,
                            "stale":0,
                            "never_computed":0,
                            "failed":0,
                            "auto_refresh":{
                                "enabled":false,
                                "state":"disabled",
                                "failure_streak":0,
                                "next_run_at_millis":null
                            }
                        }]"#,
                    )
                    .unwrap()
            },
            None,
        );
        table.freshness.lock().unwrap().min_version = Some(7);

        let statuses = table
            .function_column_statuses(Some("embedding"))
            .await
            .unwrap();
        assert_eq!(statuses.len(), 1);
    }

    #[tokio::test]
    async fn function_provenance_requires_an_exact_response_from_the_selected_snapshot() {
        use crate::function::{Attribution, FunctionProvenanceOptions};

        let table = Table::new_with_handler("samples", |request| {
            assert_eq!(request.method(), "POST");
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            let response = match request.url().path() {
                "/v1/table/samples/errors" => r#"{"workflow_version":1}"#,
                "/v1/table/samples/function_provenance" => {
                    assert_eq!(body["column"], "embedding");
                    assert_eq!(body["version"], 42);
                    assert!(body.get("limit").is_none());
                    match body.get("row_ids") {
                        None => r#"{"records":[],"truncated":false}"#,
                        Some(ids) if ids == &serde_json::json!([]) => r#"{"records":[]}"#,
                        Some(ids) if ids == &serde_json::json!(["1"]) => r#"{"records":[]}"#,
                        Some(ids) => {
                            assert_eq!(ids, &serde_json::json!(["18446744073709551615", "0"]));
                            r#"{"records":[{"row_id":"18446744073709551615","status":"row_not_found"},{"row_id":"0","status":"unknown"}]}"#
                        }
                    }
                }
                _ => panic!("unexpected endpoint"),
            };
            http::Response::builder()
                .status(200)
                .body(response)
                .unwrap()
        });
        let options = |row_ids| FunctionProvenanceOptions {
            version: Some(42),
            row_ids,
        };
        let result = table
            .function_provenance("embedding", options(Some(vec![u64::MAX, 0])))
            .await
            .unwrap();
        assert_eq!(result.records[0].attribution, Attribution::RowNotFound);
        assert_eq!(result.records[1].attribution, Attribution::Unknown);
        assert!(
            table
                .function_provenance("embedding", options(Some(vec![])))
                .await
                .unwrap()
                .records
                .is_empty()
        );
        // A legacy server may accept and ignore new options, even for an empty list.
        assert!(
            table
                .function_provenance("embedding", options(None))
                .await
                .is_err()
        );
        assert!(
            table
                .function_provenance("embedding", options(Some(vec![1])))
                .await
                .is_err()
        );
    }

    /// The error listing is table-addressed with optional job and column
    /// filters, mirroring the server's SQL surface, and the two non-record
    /// signals come back as their own fields rather than as rows.
    #[tokio::test]
    async fn test_function_errors_lists_the_rows_a_refresh_skipped() {
        use crate::function::{FunctionErrorFragment, FunctionErrorRecord, FunctionErrorsRequest};

        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/errors");
            let body = request.body().unwrap().as_bytes().unwrap();
            let value: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(
                value,
                serde_json::json!({"job_id": "j-7", "column": "embedding", "limit": 2})
            );
            http::Response::builder()
                .status(200)
                .body(
                    r#"{"records": [{"job_id": "j-7", "fragment_id": 3, "row_offset": 9,
                        "row_id": 42, "row_address": 12884901897,
                        "column": "embedding", "function": "embed", "function_version": "2",
                        "table_version": 11, "error_type": "ValueError",
                        "error_message": "bad input 'x'", "traceback": "Traceback (most recent call last):\nValueError: bad input 'x'",
                        "created_at_millis": 1700000000000, "attempts": 3}],
                        "fragments": [{"job_id": "j-7", "fragment_id": 4, "rows_skipped": 500,
                        "rows_recorded": 100}],
                        "truncated": true}"#,
                )
                .unwrap()
        });

        let errors = table
            .function_errors(
                FunctionErrorsRequest::new()
                    .job_id("j-7")
                    .column("embedding")
                    .limit(2),
            )
            .await
            .unwrap();
        assert_eq!(
            errors.records,
            [FunctionErrorRecord {
                first_seen_at_millis: None,
                last_seen_at_millis: None,
                quarantined: false,
                input: None,
                attempts: Some(3),
                job_id: "j-7".into(),
                fragment_id: 3,
                row_offset: Some(9),
                row_id: Some(42),
                row_address: Some(12_884_901_897),
                column: "embedding".into(),
                function: "embed".into(),
                function_version: "2".into(),
                table_version: 11,
                error_type: "ValueError".into(),
                error_message: "bad input 'x'".into(),
                traceback: Some(
                    "Traceback (most recent call last):\nValueError: bad input 'x'".into()
                ),
                created_at_millis: 1_700_000_000_000,
            }]
        );
        assert_eq!(
            errors.fragments,
            [FunctionErrorFragment {
                job_id: "j-7".into(),
                fragment_id: 4,
                rows_skipped: 500,
                rows_recorded: 100,
            }]
        );
        assert!(errors.truncated);

        // Servers before row_address or row_id omit them; the record still
        // decodes.
        let legacy: FunctionErrorRecord = serde_json::from_value(serde_json::json!({
            "job_id": "j-6",
            "fragment_id": 2,
            "row_offset": null,
            "column": "embedding",
            "function": "embed",
            "function_version": "1",
            "table_version": 10,
            "error_type": "ValueError",
            "error_message": "fragment reached the record cap",
            "created_at_millis": 1_700_000_000_000_i64,
        }))
        .unwrap();
        assert!(legacy.row_id.is_none());
        assert!(legacy.row_address.is_none());
        assert!(legacy.traceback.is_none());

        // No filter sends no filter, and an empty listing reads as such.
        let table = Table::new_with_handler("my_table", |request| {
            let body = request.body().unwrap().as_bytes().unwrap();
            let value: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(value, serde_json::json!({}));
            http::Response::builder()
                .status(200)
                .body(r#"{"records": []}"#)
                .unwrap()
        });
        let errors = table
            .function_errors(FunctionErrorsRequest::new())
            .await
            .unwrap();
        assert_eq!(errors, crate::function::FunctionErrors::default());
    }

    /// The refresh handle is wrapped for read-freshness tracking, so it has to
    /// forward the detail APIs too -- this is the job an operator is holding
    /// when a backfill goes quiet.
    #[tokio::test]
    async fn test_refresh_job_handle_reports_detail_and_events() {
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
        let table = Table::new_with_handler("my_table", move |request| {
            match request.url().path() {
                "/v1/table/my_table/backfill_column" => http::Response::builder()
                    .status(202)
                    .body(br#"{"job_id": "j-42"}"#.to_vec())
                    .unwrap(),
                "/v1/jobs/describe" => http::Response::builder()
                    .status(200)
                    .body(
                        r#"{"job_id": "j-42", "job_type": "refresh_column", "job_state": "IN_PROGRESS", "creation_ms": 7, "spec": {"column": "doubled"}}"#
                            .as_bytes()
                            .to_vec(),
                    )
                    .unwrap(),
                "/v1/jobs/query_events" => {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["job_id"], "j-42");
                    http::Response::builder()
                        .status(200)
                        .body(events.clone())
                        .unwrap()
                }
                "/v1/jobs/stats" => {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["job_id"], "j-42");
                    http::Response::builder()
                        .status(200)
                        .body(
                            r#"{"job_id":"j-42","profile":{},"report":"Function job: finished\nRows: 1600\n"}"#
                                .as_bytes()
                                .to_vec(),
                        )
                        .unwrap()
                }
                "/v1/jobs/timeline" => http::Response::builder().status(200)
                    .body(br#"{"traceEvents":[],"metadata":{"partial":true}}"#.to_vec()).unwrap(),
                other => panic!("unexpected path {other}"),
            }
        });

        let job = table.refresh_column_async("doubled").await.unwrap();
        assert_eq!(
            job.stats().await.unwrap().as_deref(),
            Some("Function job: finished\nRows: 1600\n")
        );
        job.refresh().await.unwrap();
        assert_eq!(job.state().as_deref(), Some("running"));
        assert_eq!(job.job_type().as_deref(), Some("refresh_column"));
        assert_eq!(job.creation_ms(), Some(7));
        assert_eq!(job.spec().unwrap()["column"], "doubled");

        let batches = job
            .events(crate::job::JobEventsRequest::default())
            .await
            .unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        assert_eq!(job.timeline().await.unwrap()["metadata"]["partial"], true);
    }

    /// A newly submitted refresh returns a freshness-wrapped handle. Waiting
    /// through it must forward progress observations and still establish the
    /// published-version read fence after success.
    #[tokio::test]
    async fn test_new_refresh_handle_forwards_progress_and_keeps_read_freshness() {
        let polls = Arc::new(AtomicUsize::new(0));
        let polls_in_handler = polls.clone();
        let saw_version = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw_version_in_handler = saw_version.clone();
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/backfill_column" => http::Response::builder()
                    .status(202)
                    .body(r#"{"job_id": "j-progress"}"#.to_string())
                    .unwrap(),
                "/v1/jobs/describe" => {
                    let response = if polls_in_handler.fetch_add(1, Ordering::SeqCst) == 0 {
                        json!({
                            "job_id": "j-progress",
                            "job_type": "refresh_column",
                            "job_state": "IN_PROGRESS",
                            "progress": {"rows_planned": 12, "rows_computed": 4},
                            "phase": "running",
                        })
                    } else {
                        serde_json::from_str(&refresh_done("j-progress")).unwrap()
                    };
                    http::Response::builder()
                        .status(200)
                        .body(response.to_string())
                        .unwrap()
                }
                "/v1/table/my_table/count_rows/" => {
                    saw_version_in_handler.store(
                        request
                            .headers()
                            .get("x-lancedb-min-read-version")
                            .and_then(|value| value.to_str().ok())
                            == Some("8"),
                        Ordering::SeqCst,
                    );
                    http::Response::builder()
                        .status(200)
                        .body("1".to_string())
                        .unwrap()
                }
                path => panic!("unexpected path {path}"),
            });

        let job = table.refresh_column_async("doubled").await.unwrap();
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let observed_in_callback = observed.clone();
        let result = job
            .wait_with_progress(move |description| {
                observed_in_callback
                    .lock()
                    .unwrap()
                    .push(description.progress_snapshot());
            })
            .await
            .unwrap();
        assert_eq!(result.rows_assigned, 12);

        {
            let observed = observed.lock().unwrap();
            assert_eq!(observed.len(), 2);
            assert_eq!(observed[0]["state"], "running");
            assert_eq!(observed[0]["rows_planned"], 12);
            assert_eq!(observed[0]["rows_computed"], 4);
            assert_eq!(observed[1]["state"], "finished");
        }

        table.count_rows(None).await.unwrap();
        assert!(
            saw_version.load(Ordering::SeqCst),
            "new refresh handle lost its published-version freshness fence"
        );
    }

    #[tokio::test]
    async fn retrying_a_refresh_preserves_result_decoding_and_read_freshness() {
        let saw_version = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let observed = saw_version.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let body = match request.url().path() {
                "/v1/table/my_table/backfill_column" => r#"{"job_id":"attempt-1"}"#.to_string(),
                "/v1/jobs/retry" => {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["job_id"], "attempt-1");
                    r#"{"job_id":"attempt-2"}"#.to_string()
                }
                "/v1/jobs/wait" => refresh_done("attempt-2"),
                "/v1/table/my_table/count_rows/" => {
                    observed.store(
                        request
                            .headers()
                            .get("x-lancedb-min-read-version")
                            .and_then(|value| value.to_str().ok())
                            == Some("8"),
                        Ordering::SeqCst,
                    );
                    "1".to_string()
                }
                path => panic!("unexpected path {path}"),
            };
            http::Response::builder()
                .status(if request.url().path().ends_with("backfill_column") {
                    202
                } else {
                    200
                })
                .body(body)
                .unwrap()
        });
        let submitted = table.refresh_column_async("doubled").await.unwrap();
        let retry = submitted.retry().await.unwrap();
        assert_eq!(retry.id(), Some("attempt-2"));
        assert_eq!(retry.wait().await.unwrap().rows_assigned, 12);
        table.count_rows(None).await.unwrap();
        assert!(saw_version.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn paged_row_errors_preserve_tokens_and_refuse_silent_truncation() {
        for legacy in [false, true] {
            let table = Table::new_with_handler("my_table", move |request| {
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                assert_eq!(body["page_token"], "");
                assert_eq!(body["history"], true);
                assert_eq!(body["job_id"], "attempt-1");
                let mut response = json!({"records":[],"fragments":[],"truncated":true});
                if !legacy {
                    response["page_token"] = json!("next");
                }
                http::Response::builder()
                    .status(200)
                    .body(response.to_string())
                    .unwrap()
            });
            let result = table
                .function_errors(
                    crate::function::FunctionErrorsRequest::new()
                        .job_id("attempt-1")
                        .page_token(""),
                )
                .await;
            if legacy {
                assert!(matches!(result, Err(Error::NotSupported { .. })));
            } else {
                assert_eq!(result.unwrap().page_token.as_deref(), Some("next"));
            }
        }
    }

    /// Index submissions use the same freshness wrapper. Its wait must forward
    /// observations and retain the successful-wait timestamp bookkeeping.
    #[tokio::test]
    async fn test_new_index_handle_forwards_progress_and_keeps_read_freshness() {
        let polls = Arc::new(AtomicUsize::new(0));
        let polls_in_handler = polls.clone();
        let saw_timestamp = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw_timestamp_in_handler = saw_timestamp.clone();
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
                    http::Response::builder()
                        .status(200)
                        .body(describe_response(&schema))
                        .unwrap()
                }
                "/v1/table/my_table/create_index/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"job_id": "j-index-progress"}"#.to_string())
                    .unwrap(),
                "/v1/jobs/describe" => {
                    let response = if polls_in_handler.fetch_add(1, Ordering::SeqCst) == 0 {
                        json!({
                            "job_id": "j-index-progress",
                            "job_type": "create_index",
                            "job_state": "IN_PROGRESS",
                            "progress": {"rows_planned": 10, "rows_computed": 3},
                            "phase": "building",
                        })
                    } else {
                        json!({
                            "job_id": "j-index-progress",
                            "job_type": "create_index",
                            "job_state": "DONE",
                        })
                    };
                    http::Response::builder()
                        .status(200)
                        .body(response.to_string())
                        .unwrap()
                }
                "/v1/table/my_table/count_rows/" => {
                    saw_timestamp_in_handler.store(
                        request.headers().contains_key("x-lancedb-min-timestamp"),
                        Ordering::SeqCst,
                    );
                    http::Response::builder()
                        .status(200)
                        .body("1".to_string())
                        .unwrap()
                }
                path => panic!("unexpected path {path}"),
            });

        let job = table
            .create_index(&["a"], Index::BTree(Default::default()))
            .execute_async()
            .await
            .unwrap();
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let observed_in_callback = observed.clone();
        job.wait_with_progress(move |description| {
            observed_in_callback
                .lock()
                .unwrap()
                .push(description.progress_snapshot());
        })
        .await
        .unwrap();

        {
            let observed = observed.lock().unwrap();
            assert_eq!(observed.len(), 2);
            assert_eq!(observed[0]["state"], "running");
            assert_eq!(observed[0]["rows_planned"], 10);
            assert_eq!(observed[0]["rows_computed"], 3);
            assert_eq!(observed[1]["state"], "finished");
        }

        table.count_rows(None).await.unwrap();
        assert!(
            saw_timestamp.load(Ordering::SeqCst),
            "new index handle lost its successful-wait timestamp bookkeeping"
        );
    }

    #[tokio::test]
    async fn test_refresh_submission_uses_add_columns_version_fence() {
        let table = Table::new_with_handler("my_table", |request| match request.url().path() {
            "/v1/table/my_table/describe/" => simple_describe_response(),
            "/v1/table/my_table/add_columns/" => http::Response::builder()
                .status(200)
                .body(r#"{"version": 7}"#.to_string())
                .unwrap(),
            "/v1/table/my_table/backfill_column" => {
                let min_version = request
                    .headers()
                    .get("x-lancedb-min-version")
                    .and_then(|value| value.to_str().ok());
                if min_version != Some("7") {
                    return http::Response::builder()
                        .status(400)
                        .body(r#"{"error":"Column not found: doubled"}"#.to_string())
                        .unwrap();
                }
                http::Response::builder()
                    .status(202)
                    .body(r#"{"job_id": "j-43"}"#.to_string())
                    .unwrap()
            }
            path => panic!("unexpected request: {path}"),
        });

        let result = table
            .add_columns()
            .computed("doubled", "a * 2")
            .execute()
            .await
            .unwrap();
        assert_eq!(result.version, 7);

        let job = table.refresh_column_async("doubled").await.unwrap();
        assert_eq!(job.id(), Some("j-43"));
    }

    /// The gate's reproducer: after a successful wait, a same-handle read
    /// must carry the exact published version so a stale server cache cannot
    /// serve the pre-backfill snapshot.
    #[rstest]
    #[case::long_poll(false)]
    #[case::legacy_describe(true)]
    #[tokio::test]
    async fn test_backfill_wait_establishes_read_freshness(#[case] legacy: bool) {
        let saw_published_version = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw = saw_published_version.clone();
        let wait_calls = Arc::new(AtomicUsize::new(0));
        let describe_calls = Arc::new(AtomicUsize::new(0));
        let wait_calls_in_handler = wait_calls.clone();
        let describe_calls_in_handler = describe_calls.clone();
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/backfill_column" => http::Response::builder()
                    .status(202)
                    .body(r#"{"job_id": "j-7"}"#.to_string())
                    .unwrap(),
                "/v1/jobs/wait" => {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["job_id"], "j-7");
                    assert_eq!(body["timeout_seconds"], 20.0);
                    let count = wait_calls_in_handler.fetch_add(1, Ordering::SeqCst);
                    let (status, response) = if legacy {
                        (404, String::new())
                    } else if count == 0 {
                        (
                            200,
                            r#"{"job_id":"j-7","job_state":"IN_PROGRESS"}"#.to_string(),
                        )
                    } else {
                        (200, refresh_done("j-7"))
                    };
                    http::Response::builder()
                        .status(status)
                        .body(response)
                        .unwrap()
                }
                "/v1/jobs/describe" if legacy => {
                    let count = describe_calls_in_handler.fetch_add(1, Ordering::SeqCst);
                    let response = if count == 0 {
                        r#"{"job_id":"j-7","job_state":"IN_PROGRESS"}"#.to_string()
                    } else {
                        refresh_done("j-7")
                    };
                    http::Response::builder()
                        .status(200)
                        .body(response)
                        .unwrap()
                }
                "/v1/table/my_table/count_rows/" => {
                    saw.store(
                        request
                            .headers()
                            .get("x-lancedb-min-read-version")
                            .and_then(|value| value.to_str().ok())
                            == Some("8"),
                        std::sync::atomic::Ordering::SeqCst,
                    );
                    http::Response::builder()
                        .status(200)
                        .body("1".to_string())
                        .unwrap()
                }
                path => panic!("unexpected request: {path}"),
            });

        let job = table.refresh_column_async("doubled").await.unwrap();
        let result = job.wait().await.unwrap();
        assert_eq!(result.rows_assigned, 12);
        assert_eq!(result.published_version, Some(8));
        assert_eq!(
            wait_calls.load(Ordering::SeqCst),
            if legacy { 1 } else { 2 }
        );
        assert_eq!(
            describe_calls.load(Ordering::SeqCst),
            if legacy { 2 } else { 0 }
        );
        table.count_rows(None).await.unwrap();
        assert!(
            saw_published_version.load(std::sync::atomic::Ordering::SeqCst),
            "read after wait did not carry the published version"
        );
    }

    /// A checkout after submission wins over the completion fence: the
    /// pinned view must not regain a timestamp floor from the job.
    #[tokio::test]
    async fn test_checkout_after_submit_beats_the_completion_fence() {
        let saw_min_timestamp = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw = saw_min_timestamp.clone();
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/backfill_column" => http::Response::builder()
                    .status(202)
                    .body(r#"{"job_id": "j-8"}"#.to_string())
                    .unwrap(),
                "/v1/jobs/wait" => http::Response::builder()
                    .status(200)
                    .body(refresh_done("j-8"))
                    .unwrap(),
                "/v1/table/my_table/describe/" => {
                    let schema = Schema::new(vec![Field::new("x", DataType::Int32, true)]);
                    http::Response::builder()
                        .status(200)
                        .body(describe_response(&schema))
                        .unwrap()
                }
                "/v1/table/my_table/count_rows/" => {
                    saw.store(
                        request.headers().contains_key("x-lancedb-min-timestamp"),
                        std::sync::atomic::Ordering::SeqCst,
                    );
                    http::Response::builder()
                        .status(200)
                        .body("1".to_string())
                        .unwrap()
                }
                path => panic!("unexpected request: {path}"),
            });

        let job = table.refresh_column_async("doubled").await.unwrap();
        table.checkout(3).await.unwrap();
        job.wait().await.unwrap();
        table.count_rows(None).await.unwrap();
        assert!(
            !saw_min_timestamp.load(std::sync::atomic::Ordering::SeqCst),
            "completion fence overrode an explicit checkout"
        );
    }

    /// Tag checkout resets freshness state wholesale; the fence must not
    /// survive it.
    #[tokio::test]
    async fn test_tag_checkout_after_submit_beats_the_completion_fence() {
        let saw_min_timestamp = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw = saw_min_timestamp.clone();
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/backfill_column" => http::Response::builder()
                    .status(202)
                    .body(r#"{"job_id": "j-9"}"#.to_string())
                    .unwrap(),
                "/v1/jobs/wait" => http::Response::builder()
                    .status(200)
                    .body(refresh_done("j-9"))
                    .unwrap(),
                "/v1/table/my_table/tags/version/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"version": 5}"#.to_string())
                    .unwrap(),
                "/v1/table/my_table/describe/" => {
                    let schema = Schema::new(vec![Field::new("x", DataType::Int32, true)]);
                    http::Response::builder()
                        .status(200)
                        .body(describe_response(&schema))
                        .unwrap()
                }
                "/v1/table/my_table/count_rows/" => {
                    saw.store(
                        request.headers().contains_key("x-lancedb-min-timestamp"),
                        std::sync::atomic::Ordering::SeqCst,
                    );
                    http::Response::builder()
                        .status(200)
                        .body("1".to_string())
                        .unwrap()
                }
                path => panic!("unexpected request: {path}"),
            });

        let job = table.refresh_column_async("doubled").await.unwrap();
        table.checkout_tag("v1").await.unwrap();
        job.wait().await.unwrap();
        table.count_rows(None).await.unwrap();
        assert!(
            !saw_min_timestamp.load(std::sync::atomic::Ordering::SeqCst),
            "completion fence overrode a tag checkout"
        );
    }

    /// A checkout landing while the submission request is in flight advances
    /// the epoch past the token captured at submit.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_checkout_during_submission_beats_the_completion_fence() {
        let saw_min_timestamp = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw = saw_min_timestamp.clone();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let arrived_tx = Arc::new(std::sync::Mutex::new(arrived_tx));
        let table = Table::new_with_handler("my_table", move |request| {
            match request.url().path() {
                "/v1/table/my_table/backfill_column" => {
                    // Signal arrival, then hold the response until the
                    // test's checkout completes.
                    arrived_tx.lock().unwrap().send(()).unwrap();
                    release_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(std::time::Duration::from_secs(10))
                        .unwrap();
                    http::Response::builder()
                        .status(202)
                        .body(r#"{"job_id": "j-10"}"#.to_string())
                        .unwrap()
                }
                "/v1/jobs/wait" => http::Response::builder()
                    .status(200)
                    .body(refresh_done("j-10"))
                    .unwrap(),
                "/v1/table/my_table/describe/" => {
                    let schema = Schema::new(vec![Field::new("x", DataType::Int32, true)]);
                    http::Response::builder()
                        .status(200)
                        .body(describe_response(&schema))
                        .unwrap()
                }
                "/v1/table/my_table/count_rows/" => {
                    saw.store(
                        request.headers().contains_key("x-lancedb-min-timestamp"),
                        std::sync::atomic::Ordering::SeqCst,
                    );
                    http::Response::builder()
                        .status(200)
                        .body("1".to_string())
                        .unwrap()
                }
                path => panic!("unexpected request: {path}"),
            }
        });

        let submit = tokio::spawn({
            let table = table.clone();
            async move { table.refresh_column_async("doubled").await }
        });
        tokio::task::spawn_blocking(move || {
            arrived_rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .unwrap()
        })
        .await
        .unwrap();
        table.checkout(7).await.unwrap();
        release_tx.send(()).unwrap();

        let job = submit.await.unwrap().unwrap();
        job.wait().await.unwrap();
        table.count_rows(None).await.unwrap();
        assert!(
            !saw_min_timestamp.load(std::sync::atomic::Ordering::SeqCst),
            "completion fence overrode a checkout that landed mid-submission"
        );
    }

    /// checkout_latest keeps the handle on latest, so a completed backfill
    /// must retain the checkout timestamp and add its exact published version.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_checkout_latest_during_submission_keeps_the_fence() {
        let seen_headers = Arc::new(std::sync::Mutex::new(None::<http::HeaderMap>));
        let saw = seen_headers.clone();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let arrived_tx = Arc::new(std::sync::Mutex::new(arrived_tx));
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/backfill_column" => {
                    arrived_tx.lock().unwrap().send(()).unwrap();
                    release_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(std::time::Duration::from_secs(10))
                        .unwrap();
                    http::Response::builder()
                        .status(202)
                        .body(r#"{"job_id": "j-11"}"#.to_string())
                        .unwrap()
                }
                "/v1/jobs/wait" => http::Response::builder()
                    .status(200)
                    .body(refresh_done("j-11"))
                    .unwrap(),
                "/v1/table/my_table/count_rows/" => {
                    *saw.lock().unwrap() = Some(request.headers().clone());
                    http::Response::builder()
                        .status(200)
                        .body("1".to_string())
                        .unwrap()
                }
                path => panic!("unexpected request: {path}"),
            });

        let submit = tokio::spawn({
            let table = table.clone();
            async move { table.refresh_column_async("doubled").await }
        });
        tokio::task::spawn_blocking(move || {
            arrived_rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .unwrap()
        })
        .await
        .unwrap();
        table.checkout_latest().await.unwrap();
        release_tx.send(()).unwrap();

        let job = submit.await.unwrap().unwrap();
        job.wait().await.unwrap();
        table.count_rows(None).await.unwrap();
        let headers = seen_headers.lock().unwrap().clone().expect("no request");
        assert!(headers.contains_key("x-lancedb-min-timestamp"));
        assert_eq!(
            headers
                .get("x-lancedb-min-read-version")
                .and_then(|value| value.to_str().ok()),
            Some("8")
        );
    }

    #[tokio::test]
    async fn test_prewarm_index() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(
                request.url().path(),
                "/v1/table/my_table/index/my_index/prewarm/"
            );
            http::Response::builder().status(200).body("{}").unwrap()
        });
        table.prewarm_index("my_index").await.unwrap();
    }

    #[tokio::test]
    async fn test_prewarm_index_not_found() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(
                request.url().path(),
                "/v1/table/my_table/index/my_index/prewarm/"
            );
            http::Response::builder().status(404).body("{}").unwrap()
        });
        let e = table.prewarm_index("my_index").await.unwrap_err();
        assert!(matches!(e, Error::IndexNotFound { .. }));
    }

    #[tokio::test]
    async fn test_prewarm_data_requires_sql_without_rest_fallback() {
        let table = Table::new_with_handler("my_table", |request| -> http::Response<String> {
            panic!(
                "data prewarm must not submit through REST: {}",
                request.url()
            );
        });
        let error = table.prewarm_data(None).await.unwrap_err();
        assert!(matches!(error, Error::NotSupported { .. }));
        assert!(error.to_string().contains("SQL"));
    }

    #[rstest]
    #[case("my_index", "my_index")]
    #[case("café_idx", "caf%C3%A9_idx")] // spellchecker:disable-line
    #[case("my/index", "my%2Findex")]
    #[tokio::test]
    async fn test_prewarm_index_sends_the_checked_out_branch(
        #[case] index_name: &str,
        #[case] encoded_name: &str,
    ) {
        use lance::dataset::refs::Ref;

        let expected_path = format!("/v1/table/my_table/index/{encoded_name}/prewarm/");
        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 5, 0),
            move |request| match request.url().path() {
                "/v1/table/my_table/branches/create/" => {
                    http::Response::builder().status(200).body("{}").unwrap()
                }
                path if path == expected_path => {
                    let branch = request
                        .url()
                        .query_pairs()
                        .find(|(key, _)| key == "branch")
                        .map(|(_, value)| value.into_owned());
                    assert_eq!(branch.as_deref(), Some("feature/dev"));
                    http::Response::builder()
                        .status(202)
                        .body(r#"{"job_id":"prewarm-job"}"#)
                        .unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            },
        );
        let branch = table
            .create_branch("feature/dev", Ref::Version(None, None))
            .await
            .unwrap();
        branch.prewarm_index(index_name).await.unwrap();
    }

    #[tokio::test]
    async fn test_drop_index() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(
                request.url().path(),
                "/v1/table/my_table/index/my_index/drop/"
            );
            http::Response::builder().status(200).body("{}").unwrap()
        });
        table.drop_index("my_index").await.unwrap();
    }

    #[tokio::test]
    async fn test_drop_index_not_exists() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(
                request.url().path(),
                "/v1/table/my_table/index/my_index/drop/"
            );
            http::Response::builder().status(404).body("{}").unwrap()
        });

        // Assert that the error is IndexNotFound
        let e = table.drop_index("my_index").await.unwrap_err();
        assert!(matches!(e, Error::IndexNotFound { .. }));
    }

    #[tokio::test]
    async fn test_drop_index_rejected_when_checked_out() {
        let drop_calls = Arc::new(AtomicUsize::new(0));
        let drop_calls_clone = drop_calls.clone();
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"version":42,"schema":{"fields":[]}}"#)
                    .unwrap(),
                "/v1/table/my_table/index/my_index/drop/" => {
                    drop_calls_clone.fetch_add(1, Ordering::SeqCst);
                    http::Response::builder().status(200).body("{}").unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            });

        table.checkout(42).await.unwrap();

        let err = table.drop_index("my_index").await.unwrap_err();
        assert!(
            matches!(
                &err,
                Error::NotSupported { message }
                    if message.contains("Cannot mutate table reference fixed at version 42")
            ),
            "unexpected error: {err:?}"
        );
        assert_eq!(drop_calls.load(Ordering::SeqCst), 0);

        // Once checked out back to latest, drop_index succeeds as expected.
        table.checkout_latest().await.unwrap();
        table.drop_index("my_index").await.unwrap();
        assert_eq!(drop_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_generated_index_name_remains_addressable() {
        let conn = crate::connect("memory://").execute().await.unwrap();
        let batch = record_batch!(("café", Int32, [1])).unwrap();
        let schema = batch.schema();
        let native = conn
            .create_table("my_table", batch)
            .execute()
            .await
            .unwrap();
        native
            .create_index(&["café"], Index::Auto)
            .execute()
            .await
            .unwrap();
        let generated_name = native.list_indices().await.unwrap()[0].name.clone();
        assert_eq!(generated_name, "café_idx");
        let version = native.version().await.unwrap();
        native
            .create_index(&["café"], Index::Auto)
            .name(generated_name.clone())
            .exist_ok(true)
            .execute()
            .await
            .unwrap();
        assert_eq!(native.version().await.unwrap(), version);

        for enriched in [true, false] {
            let schema = schema.clone();
            let table = Table::new_with_handler("my_table", move |request| {
                let body = match request.url().path() {
                    "/v1/table/my_table/describe/" => describe_response(&schema),
                    "/v1/table/my_table/create_index/" => {
                        let body: serde_json::Value =
                            serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                                .unwrap();
                        assert!(body.get("name").is_none());
                        "{}".to_string()
                    }
                    "/v1/table/my_table/index/list/" => {
                        let mut entry = json!({"index_name": "café_idx", "columns": ["café"]});
                        if enriched {
                            entry["index_type"] = json!("BTREE");
                        }
                        json!({"indexes": [entry]}).to_string()
                    }
                    "/v1/table/my_table/index/caf%C3%A9_idx/stats/" => json!({
                        "num_indexed_rows": 1,
                        "num_unindexed_rows": 0,
                        "index_type": "BTREE"
                    })
                    .to_string(),
                    "/v1/table/my_table/index/caf%C3%A9_idx/drop/"
                    | "/v1/table/my_table/index/caf%C3%A9_idx/prewarm/" => "{}".to_string(),
                    path => panic!("Unexpected request: {path}"),
                };
                http::Response::builder().status(200).body(body).unwrap()
            });
            table
                .create_index(&["café"], Index::Auto)
                .execute()
                .await
                .unwrap();
            assert_eq!(table.list_indices().await.unwrap()[0].name, generated_name);
            assert!(table.index_stats(&generated_name).await.unwrap().is_some());
            table.prewarm_index(&generated_name).await.unwrap();
            table
                .wait_for_index(&[&generated_name], Duration::from_secs(1))
                .await
                .unwrap();
            table.drop_index(&generated_name).await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_unsafe_index_paths_never_send_requests() {
        let table = Table::new_with_handler("my_table", |request| -> http::Response<String> {
            panic!("Unsafe index name sent a request to {}", request.url());
        });

        for name in ["..", ".", ""] {
            for result in [
                table.drop_index(name).await,
                table.prewarm_index(name).await,
                table.index_stats(name).await.map(|_| ()),
            ] {
                assert!(
                    matches!(result, Err(Error::InvalidInput { .. })),
                    "Expected invalid input for {name:?}, got {result:?}"
                );
            }
        }
    }

    #[rstest]
    #[case("..", false)]
    #[case(".", false)]
    #[case("", false)]
    #[case("..", true)]
    #[case(".", true)]
    #[case("", true)]
    #[tokio::test]
    async fn test_list_indices_with_legacy_index_name(
        #[case] legacy_name: &'static str,
        #[case] enriched: bool,
    ) {
        let table = Table::new_with_handler("my_table", move |request| {
            let body = match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
                    describe_response(&schema)
                }
                "/v1/table/my_table/index/list/" => {
                    let mut entries = vec![
                        json!({"index_name": legacy_name, "columns": ["a"]}),
                        json!({"index_name": "Customer lookup", "columns": ["a"]}),
                        json!({"index_name": "café_idx", "columns": ["a"]}),
                    ];
                    if enriched {
                        for entry in &mut entries {
                            entry["index_type"] = json!("BTREE");
                        }
                    }
                    json!({"indexes": entries}).to_string()
                }
                "/v1/table/my_table/index/Customer%20lookup/stats/"
                | "/v1/table/my_table/index/caf%C3%A9_idx/stats/" => json!({
                    "num_indexed_rows": 1,
                    "num_unindexed_rows": 0,
                    "index_type": "BTREE"
                })
                .to_string(),
                path => panic!("Legacy index name caused an unexpected request to {path}"),
            };
            http::Response::builder().status(200).body(body).unwrap()
        });
        let indices = table.list_indices().await.unwrap();
        let expected = if enriched {
            vec![legacy_name, "Customer lookup", "café_idx"]
        } else {
            vec!["Customer lookup", "café_idx"]
        };
        assert_eq!(
            indices
                .iter()
                .map(|index| index.name.as_str())
                .collect::<Vec<_>>(),
            expected
        );
        table
            .wait_for_index(&["Customer lookup", "café_idx"], Duration::from_secs(1))
            .await
            .unwrap();
    }

    #[rstest]
    #[case("Customer lookup", "Customer%20lookup", false)]
    #[case("Customer lookup", "Customer%20lookup", true)]
    #[case("café_idx", "caf%C3%A9_idx", false)] // spellchecker:disable-line
    #[case("café_idx", "caf%C3%A9_idx", true)] // spellchecker:disable-line
    #[tokio::test]
    async fn test_custom_index_names_remote_lifecycle(
        #[case] name: &'static str,
        #[case] encoded_name: &str,
        #[case] background: bool,
    ) {
        let prefix = format!("/v1/table/my_table/index/{encoded_name}");
        let table = Table::new_with_handler("my_table", move |request| {
            let body = match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    describe_response(&Schema::new(vec![Field::new("a", DataType::Int32, false)]))
                }
                "/v1/table/my_table/create_index/" => {
                    let body = request_body_json(&request);
                    assert_eq!(body["name"], name);
                    assert_eq!(body["replace"], false);
                    assert_eq!(request.url().query(), Some("exist_ok=true"));
                    "{}".to_string()
                }
                "/v1/table/my_table/index/list/" => json!({"indexes": [{
                    "index_name": name, "columns": ["a"], "index_type": "BTREE"
                }]})
                .to_string(),
                path if path == format!("{prefix}/stats/") => json!({
                    "num_indexed_rows": 1, "num_unindexed_rows": 0, "index_type": "BTREE"
                })
                .to_string(),
                path if path == format!("{prefix}/drop/")
                    || path == format!("{prefix}/prewarm/") =>
                {
                    "{}".to_string()
                }
                path => panic!("Unexpected index route: {path}"),
            };
            http::Response::builder().status(200).body(body).unwrap()
        });
        for _ in 0..2 {
            let builder = table
                .create_index(&["a"], Index::Auto)
                .name(name.to_string())
                .exist_ok(true);
            if background {
                builder.execute_async().await.unwrap().wait().await.unwrap();
            } else {
                builder.execute().await.unwrap();
            }
        }
        assert_eq!(table.list_indices().await.unwrap()[0].name, name);
        assert!(table.index_stats(name).await.unwrap().is_some());
        table.prewarm_index(name).await.unwrap();
        table
            .wait_for_index(&[name], Duration::from_secs(1))
            .await
            .unwrap();
        table.drop_index(name).await.unwrap();
    }

    #[rstest]
    #[case("my_index-1..v2", "my_index-1..v2")]
    #[case("café_idx", "caf%C3%A9_idx")] // spellchecker:disable-line
    #[case("my/index", "my%2Findex")]
    #[case("my\\index", "my%5Cindex")]
    #[case("%2e%2e", "%252e%252e")]
    #[case("my/index?a#b c", "my%2Findex%3Fa%23b%20c")]
    #[tokio::test]
    async fn test_per_index_paths_preserve_existing_names(
        #[case] name: &str,
        #[case] encoded_name: &str,
    ) {
        let prefix = format!("/v1/table/my_table/index/{encoded_name}");
        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path();
            let suffix = path
                .strip_prefix(&prefix)
                .unwrap_or_else(|| panic!("Unexpected index route: {path}"));
            let body = match suffix {
                "/stats/" => json!({
                    "num_indexed_rows": 1,
                    "num_unindexed_rows": 0,
                    "index_type": "BTREE"
                }),
                "/drop/" | "/prewarm/" => json!({}),
                _ => panic!("Unexpected index route: {path}"),
            };
            http::Response::builder()
                .status(200)
                .body(body.to_string())
                .unwrap()
        });
        assert!(table.index_stats(name).await.unwrap().is_some());
        table.prewarm_index(name).await.unwrap();
        table.drop_index(name).await.unwrap();
    }

    #[tokio::test]
    async fn test_enable_rte_unsharded() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/enable_rte/");
            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(body["sharding"], serde_json::json!({ "mode": "unsharded" }));
            assert_eq!(body["maintained_indexes"], serde_json::json!(["id_idx"]));
            assert_eq!(
                body["writer_config_defaults"],
                serde_json::json!({ "max_memtable_rows": "1000" })
            );
            http::Response::builder()
                .status(200)
                .body(r#"{"maintained_indexes":["id_idx"]}"#)
                .unwrap()
        });
        let spec = crate::table::RTEWriteSpec::unsharded()
            .with_maintained_indexes(vec!["id_idx".to_string()])
            .with_writer_config_defaults([("max_memtable_rows", "1000")]);
        table.enable_rte(spec).await.unwrap();
    }

    #[tokio::test]
    async fn test_enable_rte_bucket() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/enable_rte/");
            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(
                body["sharding"],
                serde_json::json!({ "mode": "bucket", "column": "id", "num_buckets": 16 })
            );
            // An unpinned maintained set sends null: resolve server-side.
            assert_eq!(body["maintained_indexes"], serde_json::Value::Null);
            http::Response::builder().status(200).body("{}").unwrap()
        });
        table
            .enable_rte(crate::table::RTEWriteSpec::bucket("id", 16))
            .await
            .unwrap();
    }

    /// `[]` (none) must stay distinguishable on the wire from null (all).
    #[tokio::test]
    async fn test_enable_rte_no_maintained_indexes() {
        let table = Table::new_with_handler("my_table", |request| {
            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(body["maintained_indexes"], serde_json::json!([]));
            http::Response::builder().status(200).body("{}").unwrap()
        });
        table
            .enable_rte(
                crate::table::RTEWriteSpec::bucket("id", 16).with_maintained_indexes(Vec::new()),
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_enable_rte_identity() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/enable_rte/");
            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(
                body["sharding"],
                serde_json::json!({ "mode": "identity", "column": "tenant" })
            );
            http::Response::builder().status(200).body("{}").unwrap()
        });
        table
            .enable_rte(crate::table::RTEWriteSpec::identity("tenant"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_disable_rte() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/disable_rte/");
            http::Response::builder().status(200).body("{}").unwrap()
        });
        table.disable_rte().await.unwrap();
    }

    #[tokio::test]
    async fn test_get_rte_spec() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/get_rte_spec/");

            // The server resolves the spec and re-encodes it into the same
            // sophon-owned shape the set endpoint accepts (`Sharding` internally
            // tagged on `mode`, wrapped in `rte_spec`).
            let response = serde_json::json!({
                "rte_spec": {
                    "sharding": { "mode": "bucket", "column": "id", "num_buckets": 4 },
                    "maintained_indexes": ["id_idx"],
                    "writer_config_defaults": { "durable_write": "false" },
                }
            });
            http::Response::builder()
                .status(200)
                .body(response.to_string())
                .unwrap()
        });

        let spec = table
            .get_rte_spec()
            .await
            .unwrap()
            .expect("a spec should be reported");
        match spec {
            crate::table::RTEWriteSpec::Bucket {
                column,
                num_buckets,
                maintained_indexes,
                writer_config_defaults,
            } => {
                assert_eq!(column, "id");
                assert_eq!(num_buckets, 4);
                assert_eq!(maintained_indexes, Some(vec!["id_idx".to_string()]));
                assert_eq!(
                    writer_config_defaults
                        .get("durable_write")
                        .map(String::as_str),
                    Some("false")
                );
            }
            other => panic!("expected a bucket spec, got {:?}", other),
        }
    }

    /// Every selection reads back as the server reported it: every index
    /// (`null`), none (`[]`), and a named list.
    #[rstest::rstest]
    #[case::every_index(serde_json::Value::Null, None)]
    #[case::no_index(serde_json::json!([]), Some(vec![]))]
    #[case::named(serde_json::json!(["id_idx"]), Some(vec!["id_idx".to_string()]))]
    #[tokio::test]
    async fn test_get_rte_spec_round_trips_the_selection(
        #[case] reported: serde_json::Value,
        #[case] expected: Option<Vec<String>>,
    ) {
        let table = Table::new_with_handler("my_table", move |_| {
            let response = serde_json::json!({
                "rte_spec": {
                    "sharding": { "mode": "unsharded" },
                    "maintained_indexes": reported,
                    "writer_config_defaults": {},
                }
            });
            http::Response::builder()
                .status(200)
                .body(response.to_string())
                .unwrap()
        });

        let spec = table
            .get_rte_spec()
            .await
            .unwrap()
            .expect("a spec should be reported");
        assert_eq!(
            spec.maintained_indexes().map(<[String]>::to_vec),
            expected,
            "the selection the server reported must survive the read"
        );
    }

    #[tokio::test]
    async fn test_get_table_overrides() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "GET");
            assert_eq!(request.url().path(), "/admin/table/overrides");
            assert_eq!(request.url().query(), Some("db=default&table=my_table"));
            http::Response::builder()
                .status(200)
                .body(
                    serde_json::json!({
                        "job_types": {
                            "cleanup": { "enabled": false }
                        }
                    })
                    .to_string(),
                )
                .unwrap()
        });

        let overrides = table.get_table_overrides().await.unwrap();
        assert_eq!(overrides["job_types"]["cleanup"]["enabled"], false);
    }

    #[tokio::test]
    async fn test_update_table_overrides_merges_existing_fields() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = calls.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            match seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                0 => {
                    assert_eq!(request.method(), "GET");
                    assert_eq!(request.url().path(), "/admin/table/overrides");
                    http::Response::builder()
                        .status(200)
                        .body(
                            serde_json::json!({
                                "job_types": {
                                    "compaction": { "enabled": true },
                                    "reindex_vector": {
                                        "table": { "num_workers": 3 }
                                    }
                                },
                                "unknown": { "keep": true }
                            })
                            .to_string(),
                        )
                        .unwrap()
                }
                1 => {
                    assert_eq!(request.method(), "PUT");
                    assert_eq!(request.url().path(), "/admin/table/overrides");
                    let body = request_body_json(&request);
                    assert_eq!(body["db"], "default");
                    assert_eq!(body["table"], "my_table");
                    assert_eq!(body["namespace"], serde_json::json!([]));
                    assert_eq!(
                        body["overrides"],
                        serde_json::json!({
                            "job_types": {
                                "compaction": { "enabled": true },
                                "cleanup": { "enabled": false },
                                "reindex_vector": {
                                    "table": { "num_workers": 3 }
                                }
                            },
                            "unknown": { "keep": true }
                        })
                    );
                    http::Response::builder()
                        .status(200)
                        .body(body["overrides"].to_string())
                        .unwrap()
                }
                _ => panic!("unexpected request"),
            }
        });

        let updated = table
            .update_table_overrides(serde_json::json!({
                "job_types": {
                    "cleanup": { "enabled": false }
                }
            }))
            .await
            .unwrap();
        assert_eq!(updated["job_types"]["cleanup"]["enabled"], false);
        assert_eq!(updated["job_types"]["compaction"]["enabled"], true);
        assert_eq!(
            updated["job_types"]["reindex_vector"]["table"]["num_workers"],
            3
        );
        assert_eq!(updated["unknown"]["keep"], true);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_update_table_overrides_empty_patch_only_reads() {
        for current in [
            serde_json::json!({}),
            serde_json::json!({"job_types": {"compaction": {"enabled": false}}}),
        ] {
            let snapshot = current.clone();
            let table = Table::new_with_handler("my_table", move |request| {
                assert_eq!(request.method(), "GET");
                assert_eq!(request.url().path(), "/admin/table/overrides");
                http::Response::builder()
                    .status(200)
                    .body(snapshot.to_string())
                    .unwrap()
            });
            assert_eq!(
                table
                    .update_table_overrides(serde_json::json!({}))
                    .await
                    .unwrap(),
                current
            );
        }
    }

    #[tokio::test]
    async fn test_reset_table_overrides() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/admin/table/overrides/reset");
            assert_eq!(request.url().query(), Some("db=default&table=my_table"));
            http::Response::builder().status(200).body("{}").unwrap()
        });

        assert_eq!(
            table.reset_table_overrides().await.unwrap(),
            serde_json::json!({})
        );
    }

    #[tokio::test]
    async fn test_get_rte_spec_absent() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/get_rte_spec/");
            // Null spec → the RTE write path is not enabled.
            let response = serde_json::json!({ "rte_spec": null });
            http::Response::builder()
                .status(200)
                .body(response.to_string())
                .unwrap()
        });
        assert!(table.get_rte_spec().await.unwrap().is_none());
    }

    /// Build a `get_rte_stats` body for one table shard holding `sstables`.
    fn stats_body(sstables: &[u64], compacting: bool) -> String {
        serde_json::json!({
            "rte_stats": {
                "table_shards": [{
                    "shard_id": "b0",
                    "status": "Active",
                    "writer_epoch": 1,
                    "manifest_version": 1,
                    "current_generation": sstables.iter().max().copied().unwrap_or(0) + 1,
                    "replay_after_wal_entry_position": 0,
                    "wal_entry_position_last_seen": 0,
                    "sstables": sstables.iter()
                        .map(|g| serde_json::json!({ "generation": g, "bytes": 1 }))
                        .collect::<Vec<_>>(),
                    "compacting": compacting,
                    "memtables": [],
                }],
            }
        })
        .to_string()
    }

    /// `flush_rte` / `compact_rte` answer 202 with no body at all.
    fn accepted() -> http::Response<String> {
        http::Response::builder()
            .status(202)
            .body(String::new())
            .unwrap()
    }

    fn ok_json(body: String) -> http::Response<String> {
        http::Response::builder().status(200).body(body).unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn test_checkpoint_uses_replacement_cursor_without_moving_target() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let compacts = Arc::new(AtomicUsize::new(0));
        let seen = compacts.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path();
            if path.contains("flush_rte") {
                return accepted();
            }
            if path.contains("compact_rte") {
                assert!(seen.fetch_add(1, Ordering::SeqCst) < 3);
                return accepted();
            }

            let request: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            let checkpoint = &request["checkpoint"];
            let reply = if checkpoint == &serde_json::json!({}) {
                let mut reply: serde_json::Value =
                    serde_json::from_str(&stats_body(&[7], false)).unwrap();
                reply["checkpoint"] = serde_json::json!({ "cursors": {"b0": "old"} });
                reply
            } else {
                assert_eq!(checkpoint["shard_id"], "b0");
                assert_eq!(checkpoint["target_generation"], 7);
                let mut reply: serde_json::Value =
                    serde_json::from_str(&stats_body(&[7, 9], false)).unwrap();
                let attempts = seen.load(Ordering::SeqCst);
                assert_eq!(
                    checkpoint["cursor"],
                    if attempts == 0 { "old" } else { "new" }
                );
                if attempts == 0 {
                    reply["checkpoint"] = serde_json::json!({ "shard_id": "b0", "cursor": "new"});
                } else if attempts == 3 {
                    reply["checkpoint"] = serde_json::json!({
                        "shard_id": "b0", "failed_generation": 7,
                        "failure_kind": "compaction_job_failed",
                    });
                }
                reply
            };
            ok_json(reply.to_string())
        });

        let error = table.checkpoint_rte().await.unwrap_err();
        assert!(matches!(error, Error::Runtime { .. }));
        assert!(error.to_string().contains("shard b0, SSTable generation 7"));
        assert_eq!(compacts.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn test_checkpoint_rotates_observations_and_accepts_later_progress() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let polls = Arc::new(AtomicUsize::new(0));
        let observed = polls.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path();
            if path.contains("flush_rte") || path.contains("compact_rte") {
                return accepted();
            }
            let request: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            let n = observed.fetch_add(1, Ordering::SeqCst);
            let first: serde_json::Value =
                serde_json::from_str(&stats_body(if n < 4 { &[7] } else { &[10] }, true)).unwrap();
            let mut second: serde_json::Value =
                serde_json::from_str(&stats_body(if n < 3 { &[8] } else { &[11] }, false)).unwrap();
            second["rte_stats"]["table_shards"][0]["shard_id"] = serde_json::json!("b1");
            let mut body = serde_json::json!({
                "rte_stats": {"table_shards": [
                    first["rte_stats"]["table_shards"][0],
                    second["rte_stats"]["table_shards"][0],
                ]}
            });
            match n {
                0 => {
                    assert_eq!(request["checkpoint"], serde_json::json!({}));
                    body["checkpoint"] =
                        serde_json::json!({"cursors": {"b0": "left", "b1": "right"}});
                }
                1 | 3 => assert_eq!(request["checkpoint"]["shard_id"], "b0"),
                2 | 4 => assert_eq!(request["checkpoint"]["shard_id"], "b1"),
                _ => panic!("checkpoint did not finish after both original targets drained"),
            }
            if n == 4 {
                // A stale diagnostic cannot override the normal success predicate.
                body["checkpoint"] = serde_json::json!({
                    "shard_id": "b1", "failed_generation": 8,
                    "failure_kind": "compaction_job_failed",
                });
            }
            ok_json(body.to_string())
        });
        table.checkpoint_rte().await.unwrap();
        assert_eq!(polls.load(Ordering::SeqCst), 5);
    }

    /// A flush landing in an empty SSTable tier finishes on the opening stats read
    /// alone. Asserting zero compacts is the point: "it returned Ok" is also
    /// true of a loop that ran a pointless pass.
    #[tokio::test(start_paused = true)]
    async fn test_checkpoint_short_circuits_on_empty_l0() {
        let compacts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = compacts.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path().to_string();
            if path.contains("compact_rte") {
                seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                panic!("an already-converged table must issue no compact calls");
            }
            if path.contains("flush_rte") {
                return accepted();
            }
            assert_eq!(path, "/v1/table/my_table/get_rte_stats/");
            ok_json(stats_body(&[], false))
        });

        table.checkpoint_rte().await.unwrap();
        assert_eq!(compacts.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    /// The loop triggers compaction until every generation that existed at
    /// the start is gone, one bounded prefix per pass.
    #[tokio::test(start_paused = true)]
    async fn test_checkpoint_triggers_until_targets_are_drained() {
        let compacts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = compacts.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path().to_string();
            if path.contains("flush_rte") {
                return accepted();
            }
            if path.contains("compact_rte") {
                seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                return accepted();
            }
            // Each pass drains the oldest generation.
            let drained = seen.load(std::sync::atomic::Ordering::SeqCst);
            let left: Vec<u64> = [1u64, 2, 3].into_iter().skip(drained).collect();
            ok_json(stats_body(&left, false))
        });

        table.checkpoint_rte().await.unwrap();
        assert_eq!(
            compacts.load(std::sync::atomic::Ordering::SeqCst),
            3,
            "one trigger per generation prefix, then stop"
        );
    }

    /// Generations created *during* the checkpoint are not waited on, which
    /// is what lets the loop terminate on a table taking writes where "the SSTable tier is
    /// empty" never becomes true.
    #[tokio::test(start_paused = true)]
    async fn test_checkpoint_ignores_generations_created_while_it_runs() {
        let compacts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = compacts.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path().to_string();
            if path.contains("flush_rte") {
                return accepted();
            }
            if path.contains("compact_rte") {
                seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                return accepted();
            }
            // Target is 5. One pass drains it; a writer keeps adding above.
            let n = seen.load(std::sync::atomic::Ordering::SeqCst);
            let body = if n == 0 {
                stats_body(&[5], false)
            } else {
                stats_body(&[6, 7], false)
            };
            ok_json(body)
        });

        table.checkpoint_rte().await.unwrap();
        assert_eq!(
            compacts.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the loop must not chase SSTables written after it started"
        );
    }

    /// Contention is a 429 and must be retried. The server keeps it off 503
    /// precisely so the client can act on the status alone — reading it as
    /// terminal stops the checkpoint early on a healthy node.
    #[tokio::test(start_paused = true)]
    async fn test_checkpoint_retries_contention() {
        let compacts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = compacts.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path().to_string();
            if path.contains("flush_rte") {
                return accepted();
            }
            if path.contains("compact_rte") {
                // First two triggers: every table shard already latched.
                if seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 2 {
                    return http::Response::builder()
                        .status(429)
                        .body(r#"{"code":21,"error":"Too many concurrent writes"}"#.to_string())
                        .unwrap();
                }
                return accepted();
            }
            let accepted_triggers = seen
                .load(std::sync::atomic::Ordering::SeqCst)
                .saturating_sub(2);
            let left: Vec<u64> = if accepted_triggers == 0 {
                vec![1]
            } else {
                vec![]
            };
            ok_json(stats_body(&left, false))
        });

        table
            .checkpoint_rte()
            .await
            .expect("contention must not abort the checkpoint");
        assert_eq!(
            compacts.load(std::sync::atomic::Ordering::SeqCst),
            3,
            "assert the retry count, not just the outcome"
        );
    }

    /// A transient fault on the poll must not abort the checkpoint. This route
    /// meets the most contention — it runs every `POLL_INTERVAL` for the
    /// checkpoint's whole life, with the transport retry layer disabled — yet
    /// was the one call reached with a bare `?`.
    #[tokio::test(start_paused = true)]
    async fn test_checkpoint_retries_a_contended_stats_poll() {
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = polls.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path().to_string();
            if path.contains("flush_rte") || path.contains("compact_rte") {
                return accepted();
            }
            // The opening read lands; the next two polls are latched out.
            let n = seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if (1..3).contains(&n) {
                return http::Response::builder()
                    .status(429)
                    .body(r#"{"code":21,"error":"Too many concurrent writes"}"#.to_string())
                    .unwrap();
            }
            ok_json(stats_body(if n < 4 { &[1] } else { &[] }, false))
        });

        table
            .checkpoint_rte()
            .await
            .expect("a contended poll must be retried, not surfaced");
        assert_eq!(
            polls.load(std::sync::atomic::Ordering::SeqCst),
            5,
            "the two rejected polls must be re-issued, not skipped"
        );
    }

    /// Contention and a lost claim draw on separate budgets: five straight
    /// 429s on `flush`, more than `MAX_REISSUES`, must still converge. On one
    /// shared counter this spent the re-issue cap and then reported a lost
    /// claim nothing had ever reported.
    #[tokio::test(start_paused = true)]
    async fn test_contention_does_not_exhaust_the_reissue_budget() {
        let flushes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = flushes.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path().to_string();
            if path.contains("flush_rte") {
                if seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 5 {
                    return http::Response::builder()
                        .status(429)
                        .body(r#"{"code":21,"error":"Too many concurrent writes"}"#.to_string())
                        .unwrap();
                }
                return accepted();
            }
            if path.contains("compact_rte") {
                return accepted();
            }
            ok_json(stats_body(&[], false))
        });

        table
            .checkpoint_rte()
            .await
            .expect("contention must not be reported as a lost claim");
        assert_eq!(
            flushes.load(std::sync::atomic::Ordering::SeqCst),
            6,
            "five retries against one freeze, then it lands"
        );
    }

    /// An exhausted retry budget surfaces the fault that consumed it, not a
    /// message the loop invented: "429, nine times" points an operator at a
    /// saturated pool, a generic runtime error points them nowhere.
    #[tokio::test(start_paused = true)]
    async fn test_exhausted_retries_surface_the_underlying_fault() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = calls.clone();
        let table = Table::new_with_handler("my_table", move |_request| {
            seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            http::Response::builder()
                .status(429)
                .body(r#"{"code":21,"error":"Too many concurrent writes"}"#.to_string())
                .unwrap()
        });

        let err = table.checkpoint_rte().await.unwrap_err();
        assert!(
            matches!(&err, Error::Http { status_code: Some(s), .. } if s.as_u16() == 429),
            "the fault that spent the budget must be the one reported: {err:?}"
        );
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            9,
            "one call plus MAX_RETRIES — the re-issue budget is not spent on top"
        );
    }

    /// A draining node is terminal, but the client does not know that from the
    /// status: draining and a proxy blip are both 503, and telling them apart
    /// takes parsing the body for a namespace code. So it spends the retry
    /// budget and then reports what the server said — the drain gate never
    /// releases, so the answer does not change, and the operator still reads
    /// "WAL node draining" in the error.
    #[tokio::test(start_paused = true)]
    async fn test_draining_surfaces_after_the_retry_budget() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = calls.clone();
        let table = Table::new_with_handler("my_table", move |_request| {
            seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            http::Response::builder()
                .status(503)
                .body(r#"{"code":19,"error":"WAL node draining"}"#.to_string())
                .unwrap()
        });

        let err = table.checkpoint_rte().await.unwrap_err();
        let message = err.to_string();
        assert!(
            matches!(&err, Error::Http { status_code: Some(s), .. } if s.as_u16() == 503),
            "the 503 must surface as itself: {err:?}"
        );
        assert!(
            message.contains("WAL node draining"),
            "the server's own diagnosis must survive to the caller: {message}"
        );
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            9,
            "one call plus MAX_RETRIES, then it reports rather than spinning"
        );
    }

    /// A long stall with nothing compacting must keep waiting, not fail. The
    /// client cannot judge this: a checkpoint queued behind unrelated tables
    /// on the pod-wide compactor pool reports exactly these numbers — flat
    /// SSTable counts, an idle latch — as one whose merges are failing. The
    /// deadline is the caller's.
    #[tokio::test(start_paused = true)]
    async fn test_checkpoint_waits_out_a_long_stall_rather_than_failing() {
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = polls.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path().to_string();
            if path.contains("flush_rte") || path.contains("compact_rte") {
                return accepted();
            }
            // Flat for far longer than any bound this loop ever had, with
            // `compacting: false` throughout — then it drains.
            let n = seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            ok_json(stats_body(if n < 40 { &[1, 2] } else { &[] }, false))
        });

        table
            .checkpoint_rte()
            .await
            .expect("a stall is the server being slow, not the client's call to make");
        assert!(
            polls.load(std::sync::atomic::Ordering::SeqCst) > 40,
            "the loop must have kept polling well past the old ten-poll bound"
        );
    }

    /// A pass already owns the latch on every outstanding table shard, so the loop
    /// waits rather than piling on triggers it would only refuse. This is the
    /// sole thing `compacting` is read for.
    #[tokio::test(start_paused = true)]
    async fn test_checkpoint_waits_while_a_pass_is_running() {
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let compacts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen_polls = polls.clone();
        let seen_compacts = compacts.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path().to_string();
            if path.contains("flush_rte") {
                return accepted();
            }
            if path.contains("compact_rte") {
                seen_compacts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                return accepted();
            }
            // Latched for many polls, then done.
            let n = seen_polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            ok_json(if n > 15 {
                stats_body(&[], false)
            } else {
                stats_body(&[1], true)
            })
        });

        table
            .checkpoint_rte()
            .await
            .expect("a running pass is progress, not a stall");
        assert_eq!(
            compacts.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "never trigger against a table shard already compacting"
        );
    }

    /// WAL off ⇒ `None`; WAL on ⇒ a fully populated `Some` with no field
    /// defaulting to a zero it did not measure. `include_sstable_rows`
    /// rides in the body and is off unless asked for.
    #[tokio::test]
    async fn test_get_rte_stats_round_trip() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/get_rte_stats/");
            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(
                body["include_sstable_rows"], true,
                "the flag must reach the server, not be silently dropped"
            );
            let response = serde_json::json!({
                "rte_stats": {
                    "table_shards": [{
                        "shard_id": "b0",
                        "status": "Active",
                        "writer_epoch": 3,
                        "manifest_version": 11,
                        "current_generation": 9,
                        "replay_after_wal_entry_position": 100,
                        "wal_entry_position_last_seen": 140,
                        "sstables": [{ "generation": 8, "bytes": 4096, "rows": 30 }],
                        "compacting": false,
                        "memtables": [
                            { "generation": 9, "rows": 12, "bytes": 900, "batches": 2,
                              "indexes": ["vec_idx"] }
                        ],
                    }],
                }
            });
            http::Response::builder()
                .status(200)
                .body(response.to_string())
                .unwrap()
        });

        let stats = table
            .get_rte_stats(true)
            .await
            .unwrap()
            .expect("a WAL-backed table reports Some");
        let table_shard = &stats.table_shards[0];
        assert_eq!(table_shard.replay_after_wal_entry_position, 100);
        assert_eq!(table_shard.wal_entry_position_last_seen, 140);
        assert!(!table_shard.compacting);
        assert_eq!(table_shard.sstables[0].generation, 8);
        assert_eq!(table_shard.sstables[0].rows, Some(30));
        // The line that answers "why is my fresh-tier vector search
        // brute-force" — an absent index name is the whole explanation.
        let memtables = table_shard.memtables.as_ref().unwrap();
        assert_eq!(memtables[0].indexes, vec!["vec_idx".to_string()]);
    }

    /// A 404 arrives as `TableNotFound`, not as a lost claim the loop
    /// re-issues from flush until its cap. The two are distinguished by
    /// status: 404 is "no such table", 421 is "this node holds no claim".
    /// They shared 404 once, and the loop chased a name that never existed.
    #[tokio::test(start_paused = true)]
    async fn test_missing_table_is_not_read_as_a_lost_claim() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = calls.clone();
        let table = Table::new_with_handler("my_table", move |_request| {
            seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            http::Response::builder()
                .status(404)
                .body(r#"{"code":4,"error":"Not found: Table not found: my_table"}"#.to_string())
                .unwrap()
        });

        let err = table.checkpoint_rte().await.unwrap_err();
        assert!(
            matches!(err, Error::TableNotFound { .. }),
            "a missing table must say so: {err:?}"
        );
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "no point re-claiming a table that does not exist"
        );
    }

    /// A lost claim — 421, not 404 — does re-issue from flush, the call that
    /// re-claims and replays.
    #[tokio::test(start_paused = true)]
    async fn test_registry_miss_reissues_from_flush() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = calls.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path().to_string();
            let n = seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if path.contains("flush_rte") {
                // First flush lands; the claim is then lost, and the
                // re-issued flush succeeds.
                return accepted();
            }
            if path.contains("compact_rte") {
                if n < 4 {
                    return http::Response::builder()
                        .status(421)
                        .body(r#"{"code":19,"error":"table not claimed"}"#.to_string())
                        .unwrap();
                }
                return accepted();
            }
            ok_json(stats_body(if n < 6 { &[1] } else { &[] }, false))
        });

        table
            .checkpoint_rte()
            .await
            .expect("a lost claim must be recovered by re-flushing, not surfaced");
    }

    #[tokio::test]
    async fn test_get_rte_stats_absent_when_wal_off() {
        let table = Table::new_with_handler("my_table", |_request| {
            http::Response::builder()
                .status(200)
                .body(serde_json::json!({ "rte_stats": null }).to_string())
                .unwrap()
        });
        assert!(table.get_rte_stats(false).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_flush_compact_checkpoint_rte_rejected_when_checked_out() {
        let flush_calls = Arc::new(AtomicUsize::new(0));
        let compact_calls = Arc::new(AtomicUsize::new(0));
        let stats_calls = Arc::new(AtomicUsize::new(0));
        let flush_calls_clone = flush_calls.clone();
        let compact_calls_clone = compact_calls.clone();
        let stats_calls_clone = stats_calls.clone();

        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"version":42,"schema":{"fields":[]}}"#.to_string())
                    .unwrap(),
                "/v1/table/my_table/flush_rte/" => {
                    flush_calls_clone.fetch_add(1, Ordering::SeqCst);
                    accepted()
                }
                "/v1/table/my_table/compact_rte/" => {
                    compact_calls_clone.fetch_add(1, Ordering::SeqCst);
                    accepted()
                }
                "/v1/table/my_table/get_rte_stats/" => {
                    stats_calls_clone.fetch_add(1, Ordering::SeqCst);
                    ok_json(stats_body(&[], false))
                }
                path => panic!("unexpected request path: {path}"),
            });

        table.checkout(42).await.unwrap();

        for err in [
            table.flush_rte().await.unwrap_err(),
            table.compact_rte().await.unwrap_err(),
            table.checkpoint_rte().await.unwrap_err(),
        ] {
            assert!(
                matches!(
                    &err,
                    Error::NotSupported { message }
                        if message.contains("Cannot mutate table reference fixed at version 42")
                ),
                "unexpected error: {err:?}"
            );
        }
        assert_eq!(flush_calls.load(Ordering::SeqCst), 0);
        assert_eq!(compact_calls.load(Ordering::SeqCst), 0);
        assert_eq!(stats_calls.load(Ordering::SeqCst), 0);

        // Once checked out back to latest, flush/compact/checkpoint succeed as expected.
        table.checkout_latest().await.unwrap();
        table.flush_rte().await.unwrap();
        table.compact_rte().await.unwrap();
        table.checkpoint_rte().await.unwrap();
        assert_eq!(flush_calls.load(Ordering::SeqCst), 2);
        assert_eq!(compact_calls.load(Ordering::SeqCst), 1);
        assert_eq!(stats_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_wait_for_index() {
        let table = _make_table_with_indices(0);
        table
            .wait_for_index(&["vector_idx", "my_idx"], Duration::from_secs(1))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_wait_for_index_timeout() {
        let table = _make_table_with_indices(100);
        let e = table
            .wait_for_index(&["vector_idx", "my_idx"], Duration::from_secs(1))
            .await
            .unwrap_err();
        assert_eq!(
            e.to_string(),
            "Timeout error: timed out waiting for indices: [\"vector_idx\", \"my_idx\"] after 1s"
        );
    }

    #[tokio::test]
    async fn test_wait_for_index_timeout_never_created() {
        let table = _make_table_with_indices(0);
        let e = table
            .wait_for_index(&["doesnt_exist_idx"], Duration::from_secs(1))
            .await
            .unwrap_err();
        assert_eq!(
            e.to_string(),
            "Timeout error: timed out waiting for indices: [\"doesnt_exist_idx\"] after 1s"
        );
    }

    fn _make_table_with_indices(unindexed_rows: usize) -> Table {
        Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.method(), "POST");

            let response_body = match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    let schema = Schema::new(vec![
                        Field::new(
                            "vector",
                            DataType::FixedSizeList(
                                Arc::new(Field::new("item", DataType::Float32, true)),
                                8,
                            ),
                            false,
                        ),
                        Field::new("my_column", DataType::Utf8, false),
                    ]);
                    serde_json::from_str::<serde_json::Value>(&describe_response(&schema)).unwrap()
                }
                "/v1/table/my_table/index/list/" => {
                    serde_json::json!({
                        "indexes": [
                            {
                                "index_name": "vector_idx",
                                "index_uuid": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
                                "columns": ["vector"],
                                "index_status": "done",
                            },
                            {
                                "index_name": "my_idx",
                                "index_uuid": "34255f64-5717-4562-b3fc-2c963f66afa6",
                                "columns": ["my_column"],
                                "index_status": "done",
                            },
                        ]
                    })
                }
                "/v1/table/my_table/index/vector_idx/stats/" => {
                    serde_json::json!({
                        "num_indexed_rows": 100000,
                        "num_unindexed_rows": unindexed_rows,
                        "index_type": "IVF_PQ",
                        "distance_type": "l2"
                    })
                }
                "/v1/table/my_table/index/my_idx/stats/" => {
                    serde_json::json!({
                        "num_indexed_rows": 100000,
                        "num_unindexed_rows": unindexed_rows,
                        "index_type": "LABEL_LIST"
                    })
                }
                _path => {
                    serde_json::json!(None::<String>)
                }
            };
            let body = serde_json::to_string(&response_body).unwrap();
            let status = if body == "null" { 404 } else { 200 };
            http::Response::builder().status(status).body(body).unwrap()
        })
    }

    #[tokio::test]
    async fn test_table_with_namespace_identifier() {
        // Test that a table created with namespace uses the correct identifier in API calls
        let table = Table::new_with_handler("ns1$ns2$table1", |request| {
            assert_eq!(request.method(), "POST");
            // All API calls should use the full identifier in the path
            assert_eq!(request.url().path(), "/v1/table/ns1$ns2$table1/describe/");

            http::Response::builder()
                .status(200)
                .body(r#"{"version": 1, "schema": { "fields": [] }}"#)
                .unwrap()
        });

        // The name() method should return just the base name, not the full identifier
        assert_eq!(table.name(), "ns1$ns2$table1");

        // API operations should work correctly
        let version = table.version().await.unwrap();
        assert_eq!(version, 1);
    }

    #[tokio::test]
    async fn test_query_with_namespace() {
        let table = Table::new_with_handler("analytics$events", |request| {
            match request.url().path() {
                "/v1/table/analytics$events/query/" => {
                    assert_eq!(request.method(), "POST");

                    // Return empty arrow stream
                    let data = RecordBatch::try_new(
                        Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)])),
                        vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
                    )
                    .unwrap();
                    let body = write_ipc_file(&data);

                    http::Response::builder()
                        .status(200)
                        .header("Content-Type", ARROW_FILE_CONTENT_TYPE)
                        .body(body)
                        .unwrap()
                }
                _ => {
                    panic!("Unexpected path: {}", request.url().path());
                }
            }
        });

        let results = table.query().execute().await.unwrap();
        let batches = results.try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 3);
    }

    #[tokio::test]
    async fn test_add_data_with_namespace() {
        let data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();

        let describe_body = describe_response(&data.schema());
        let (sender, receiver) = std::sync::mpsc::channel();
        let table = Table::new_with_handler("prod$metrics", move |mut request| {
            match request.url().path() {
                "/v1/table/prod$metrics/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_body.clone())
                    .unwrap(),
                "/v1/table/prod$metrics/insert/" => {
                    assert_eq!(request.method(), "POST");
                    assert_eq!(
                        request.headers().get("Content-Type").unwrap(),
                        ARROW_STREAM_CONTENT_TYPE
                    );
                    let mut body_out = reqwest::Body::from(Vec::new());
                    std::mem::swap(request.body_mut().as_mut().unwrap(), &mut body_out);
                    sender.send(body_out).unwrap();
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 2}"#.to_string())
                        .unwrap()
                }
                path => panic!("Unexpected request path: {}", path),
            }
        });

        let result = table.add(data.clone()).execute().await.unwrap();

        assert_eq!(result.version, 2);

        let body = receiver.recv().unwrap();
        let body = collect_body(body).await;
        let expected_body = write_ipc_stream(&data);
        assert_eq!(&body, &expected_body);
    }

    #[tokio::test]
    async fn test_create_index_with_namespace() {
        let table = Table::new_with_handler("dev$users", |request| {
            match request.url().path() {
                "/v1/table/dev$users/create_index/" => {
                    assert_eq!(request.method(), "POST");
                    assert_eq!(
                        request.headers().get("Content-Type").unwrap(),
                        JSON_CONTENT_TYPE
                    );

                    // Verify the request body contains the column name
                    if let Some(body) = request.body().unwrap().as_bytes() {
                        let body = std::str::from_utf8(body).unwrap();
                        let value: serde_json::Value = serde_json::from_str(body).unwrap();
                        assert_eq!(value["column"], "embedding");
                        assert_eq!(value["index_type"], "IVF_PQ");
                    }

                    http::Response::builder()
                        .status(200)
                        .body("".to_string())
                        .unwrap()
                }
                "/v1/table/dev$users/describe/" => {
                    let schema = Schema::new(vec![Field::new(
                        "embedding",
                        DataType::FixedSizeList(
                            Arc::new(Field::new("item", DataType::Float32, true)),
                            8,
                        ),
                        false,
                    )]);
                    http::Response::builder()
                        .status(200)
                        .body(describe_response(&schema))
                        .unwrap()
                }
                _ => {
                    panic!("Unexpected path: {}", request.url().path());
                }
            }
        });

        table
            .create_index(&["embedding"], Index::IvfPq(IvfPqIndexBuilder::default()))
            .execute()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_drop_columns_with_namespace() {
        let table = Table::new_with_handler("test$schema_ops", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(
                request.url().path(),
                "/v1/table/test$schema_ops/drop_columns/"
            );
            assert_eq!(
                request.headers().get("Content-Type").unwrap(),
                JSON_CONTENT_TYPE
            );

            if let Some(body) = request.body().unwrap().as_bytes() {
                let body = std::str::from_utf8(body).unwrap();
                let value: serde_json::Value = serde_json::from_str(body).unwrap();
                let columns = value["columns"].as_array().unwrap();
                assert_eq!(columns.len(), 2);
                assert_eq!(columns[0], "old_col1");
                assert_eq!(columns[1], "old_col2");
            }

            http::Response::builder()
                .status(200)
                .body(r#"{"version": 5}"#)
                .unwrap()
        });

        let result = table.drop_columns(&["old_col1", "old_col2"]).await.unwrap();
        assert_eq!(result.version, 5);
    }

    #[tokio::test]
    async fn test_uri() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/describe/");

            http::Response::builder()
                .status(200)
                .body(r#"{"version": 1, "schema": {"fields": []}, "location": "s3://bucket/path/to/table"}"#)
                .unwrap()
        });

        let uri = table.uri().await.unwrap();
        assert_eq!(uri, "s3://bucket/path/to/table");
    }

    #[tokio::test]
    async fn test_uri_missing_location() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/describe/");

            // Server returns response without location field
            http::Response::builder()
                .status(200)
                .body(r#"{"version": 1, "schema": {"fields": []}}"#)
                .unwrap()
        });

        let result = table.uri().await;
        assert!(result.is_err());
        assert!(matches!(&result, Err(Error::NotSupported { .. })));
    }

    #[tokio::test]
    async fn test_uri_caching() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let call_count = Arc::new(AtomicUsize::new(0));
        let call_count_clone = call_count.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/describe/");
            call_count_clone.fetch_add(1, Ordering::SeqCst);

            http::Response::builder()
                .status(200)
                .body(
                    r#"{"version": 1, "schema": {"fields": []}, "location": "gs://bucket/table"}"#,
                )
                .unwrap()
        });

        // First call should fetch from server
        let uri1 = table.uri().await.unwrap();
        assert_eq!(uri1, "gs://bucket/table");
        assert_eq!(call_count.load(Ordering::SeqCst), 1);

        // Second call should use cached value
        let uri2 = table.uri().await.unwrap();
        assert_eq!(uri2, "gs://bucket/table");
        assert_eq!(call_count.load(Ordering::SeqCst), 1); // Still 1, no new call
    }

    /// Test that schema is fetched once and cached for subsequent calls
    #[tokio::test]
    async fn test_schema_caching() {
        let call_count = Arc::new(AtomicUsize::new(0));
        let call_count_clone = call_count.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/describe/");
            call_count_clone.fetch_add(1, Ordering::SeqCst);

            http::Response::builder()
                .status(200)
                .body(
                    r#"{"version": 1, "schema": {"fields": [
                        {"name": "a", "type": { "type": "int32" }, "nullable": false}
                    ]}}"#,
                )
                .unwrap()
        });

        // First call should fetch from server
        let schema1 = table.schema().await.unwrap();
        assert_eq!(schema1.fields().len(), 1);
        assert_eq!(schema1.field(0).name(), "a");
        assert_eq!(call_count.load(Ordering::SeqCst), 1);

        // Second call should use cached value
        let schema2 = table.schema().await.unwrap();
        assert_eq!(Arc::as_ptr(&schema2), Arc::as_ptr(&schema1));
        assert_eq!(call_count.load(Ordering::SeqCst), 1); // Still 1, no new call

        // Third call should still use cached value
        let schema3 = table.schema().await.unwrap();
        assert_eq!(Arc::as_ptr(&schema3), Arc::as_ptr(&schema1));
        assert_eq!(call_count.load(Ordering::SeqCst), 1); // Still 1, no new call
    }

    /// Test that schema cache expires after 30 seconds TTL
    #[tokio::test]
    async fn test_schema_cache_invalidation_after_ttl() {
        let call_count = Arc::new(AtomicUsize::new(0));
        let call_count_clone = call_count.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/describe/");
            call_count_clone.fetch_add(1, Ordering::SeqCst);

            http::Response::builder()
                .status(200)
                .body(
                    r#"{"version": 1, "schema": {"fields": [
                        {"name": "a", "type": { "type": "int32" }, "nullable": false}
                    ]}}"#,
                )
                .unwrap()
        });

        // First call should fetch from server
        let _schema1 = table.schema().await.unwrap();
        assert_eq!(call_count.load(Ordering::SeqCst), 1);

        // Second call should use cached value (within TTL)
        let schema2 = table.schema().await.unwrap();
        assert_eq!(Arc::as_ptr(&schema2), Arc::as_ptr(&_schema1));
        assert_eq!(call_count.load(Ordering::SeqCst), 1);

        // Advance mock time past TTL (no real wait)
        clock::advance_by(Duration::from_secs(31));

        // Third call should re-fetch from server (TTL expired)
        let schema3 = table.schema().await.unwrap();
        assert_ne!(Arc::as_ptr(&schema3), Arc::as_ptr(&_schema1));
        assert_eq!(call_count.load(Ordering::SeqCst), 2);
    }

    /// Test that schema cache is invalidated after schema-changing operations
    #[rstest]
    #[case("overwrite")]
    #[case("add_columns")]
    #[case("drop_columns")]
    #[case("alter_columns")]
    #[tokio::test]
    async fn test_schema_cache_invalidation_after_operation(#[case] operation: &str) {
        let call_count = Arc::new(AtomicUsize::new(0));
        let call_count_clone = call_count.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path();

            if path == "/v1/table/my_table/describe/" {
                call_count_clone.fetch_add(1, Ordering::SeqCst);
                http::Response::builder()
                    .status(200)
                    .body(
                        r#"{"version": 1, "schema": {"fields": [
                            {"name": "a", "type": { "type": "int32" }, "nullable": false},
                            {"name": "b", "type": { "type": "int32" }, "nullable": false}
                        ]}}"#,
                    )
                    .unwrap()
            } else if path == "/v1/table/my_table/insert/"
                || path == "/v1/table/my_table/add_columns/"
                || path == "/v1/table/my_table/drop_columns/"
                || path == "/v1/table/my_table/alter_columns/"
            {
                http::Response::builder()
                    .status(200)
                    .body(r#"{"version": 2}"#)
                    .unwrap()
            } else {
                http::Response::builder()
                    .status(404)
                    .body("not found")
                    .unwrap()
            }
        });

        // First schema call should fetch from server
        let schema1 = table.schema().await.unwrap();
        assert_eq!(call_count.load(Ordering::SeqCst), 1);

        // Second schema call should use cached value
        let schema2 = table.schema().await.unwrap();
        assert_eq!(Arc::as_ptr(&schema2), Arc::as_ptr(&schema1));
        assert_eq!(call_count.load(Ordering::SeqCst), 1);

        // Perform the schema-changing operation
        match operation {
            "overwrite" => {
                let data = record_batch!(("a", Int32, [1, 2, 3])).unwrap();
                let _ = table.add(data).mode(AddDataMode::Overwrite).execute().await;
            }
            "add_columns" => {
                let _ = table
                    .add_columns()
                    .transform(NewColumnTransform::SqlExpressions(vec![(
                        "c".into(),
                        "a + 1".into(),
                    )]))
                    .execute()
                    .await;
            }
            "drop_columns" => {
                let _ = table.drop_columns(&["b"]).await;
            }
            "alter_columns" => {
                let alterations = vec![ColumnAlteration::new("a".into()).rename("new_a".into())];
                let _ = table.alter_columns(&alterations).await;
            }
            _ => panic!("Unknown operation: {}", operation),
        }

        // Schema call after operation should re-fetch from server (cache invalidated)
        let schema3 = table.schema().await.unwrap();
        assert_ne!(Arc::as_ptr(&schema3), Arc::as_ptr(&schema1));
        assert_eq!(call_count.load(Ordering::SeqCst), 2);
    }

    /// Test that schema cache is still invalidated when a legacy server returns
    /// an empty 200 response body for a schema-changing operation.
    #[rstest]
    #[case("add_columns")]
    #[case("add_computed_columns")]
    #[case("add_function_columns")]
    #[case("drop_columns")]
    #[case("alter_columns")]
    #[tokio::test]
    async fn test_schema_cache_invalidation_after_empty_body_operation(#[case] operation: &str) {
        let call_count = Arc::new(AtomicUsize::new(0));
        let call_count_clone = call_count.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path();

            if path == "/v1/table/my_table/describe/" {
                call_count_clone.fetch_add(1, Ordering::SeqCst);
                http::Response::builder()
                    .status(200)
                    .body(
                        r#"{"version": 1, "schema": {"fields": [
                            {"name": "a", "type": { "type": "int32" }, "nullable": false},
                            {"name": "b", "type": { "type": "int32" }, "nullable": false},
                            {"name": "description", "type": { "type": "string" }, "nullable": true}
                        ]}}"#,
                    )
                    .unwrap()
            } else if path == "/v1/table/my_table/add_columns/"
                || path == "/v1/table/my_table/drop_columns/"
                || path == "/v1/table/my_table/alter_columns/"
            {
                http::Response::builder().status(200).body("").unwrap()
            } else {
                panic!("unexpected path: {path}");
            }
        });

        let schema1 = table.schema().await.unwrap();
        assert_eq!(call_count.load(Ordering::SeqCst), 1);

        match operation {
            "add_columns" => {
                let res = table
                    .add_columns()
                    .transform(NewColumnTransform::SqlExpressions(vec![(
                        "c".into(),
                        "a + 1".into(),
                    )]))
                    .execute()
                    .await
                    .unwrap();
                assert_eq!(res.version, 0);
            }
            "add_computed_columns" => {
                let res = table
                    .add_columns()
                    .computed("c", "a + 1")
                    .execute()
                    .await
                    .unwrap();
                assert_eq!(res.version, 0);
            }
            "add_function_columns" => {
                let application = crate::function::FunctionApplication::from_json(
                    r#"{
                        "function":{"name":"embed","version":"1","object_id":"fixture","location":"memory:///fixture","manifest_digest":"sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"},
                        "inputs":[{"parameter":"text","kind":"column","value":{"path":"description"}}],
                        "output":{"kind":"scalar","arrow_type":"list<float32>","nullable":false}
                    }"#,
                )
                .unwrap();
                let res = table
                    .add_columns()
                    .function_as("embedding", application)
                    .execute()
                    .await
                    .unwrap();
                assert_eq!(res.version, 0);
            }
            "drop_columns" => {
                let res = table.drop_columns(&["b"]).await.unwrap();
                assert_eq!(res.version, 0);
            }
            "alter_columns" => {
                let alterations = vec![ColumnAlteration::new("a".into()).rename("new_a".into())];
                let res = table.alter_columns(&alterations).await.unwrap();
                assert_eq!(res.version, 0);
            }
            _ => panic!("Unknown operation: {operation}"),
        }

        let schema2 = table.schema().await.unwrap();
        assert_ne!(Arc::as_ptr(&schema2), Arc::as_ptr(&schema1));
        assert_eq!(call_count.load(Ordering::SeqCst), 2);
    }

    /// Test that schema cache is invalidated when server returns certain error codes
    #[rstest]
    #[case(400, true)] // 400 Bad Request should invalidate cache
    #[case(401, false)] // 401 Unauthorized should NOT invalidate cache
    #[case(403, false)] // 403 Forbidden should NOT invalidate cache
    #[case(404, true)] // 404 Not Found should invalidate (table might be recreated)
    #[case(500, true)] // 500 Internal Server Error should invalidate cache
    #[case(503, false)] // 503 Service Unavailable should NOT invalidate cache
    #[tokio::test]
    async fn test_schema_cache_invalidation_on_errors(
        #[case] error_status: u16,
        #[case] should_invalidate: bool,
    ) {
        let call_count = Arc::new(AtomicUsize::new(0));
        let call_count_clone = call_count.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path();
            let current_count = call_count_clone.load(Ordering::SeqCst);

            if path == "/v1/table/my_table/describe/" {
                call_count_clone.fetch_add(1, Ordering::SeqCst);
                http::Response::builder()
                    .status(200)
                    .body(
                        r#"{"version": 1, "schema": {"fields": [
                            {"name": "a", "type": { "type": "int32" }, "nullable": false}
                        ]}}"#,
                    )
                    .unwrap()
            } else if path == "/v1/table/my_table/count_rows/" {
                // Return error on first count_rows call
                if current_count == 1 {
                    http::Response::builder()
                        .status(error_status)
                        .body("error")
                        .unwrap()
                } else {
                    http::Response::builder().status(200).body("10").unwrap()
                }
            } else {
                http::Response::builder()
                    .status(404)
                    .body("not found")
                    .unwrap()
            }
        });

        // First schema call should fetch from server
        let schema1 = table.schema().await.unwrap();
        assert_eq!(call_count.load(Ordering::SeqCst), 1);

        // Second schema call should use cached value
        let schema2 = table.schema().await.unwrap();
        assert_eq!(Arc::as_ptr(&schema2), Arc::as_ptr(&schema1));
        assert_eq!(call_count.load(Ordering::SeqCst), 1);

        // Perform operation that returns error
        let result = table.count_rows(None).await;
        assert!(result.is_err());

        // Schema call after error - check if cache was invalidated
        let schema3 = table.schema().await.unwrap();
        if should_invalidate {
            assert_eq!(
                call_count.load(Ordering::SeqCst),
                2,
                "Cache should be invalidated for {} error",
                error_status
            );
            assert_ne!(Arc::as_ptr(&schema3), Arc::as_ptr(&schema1));
        } else {
            assert_eq!(
                call_count.load(Ordering::SeqCst),
                1,
                "Cache should NOT be invalidated for {} error",
                error_status
            );
            assert_eq!(Arc::as_ptr(&schema3), Arc::as_ptr(&schema1));
        }
    }

    /// A pinned snapshot should reuse the version and schema returned by its
    /// initial describe instead of issuing two more describe requests.
    #[tokio::test]
    async fn test_checkout_current_seeds_schema_from_single_describe() {
        let describe_calls = Arc::new(AtomicUsize::new(0));
        let calls = describe_calls.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/describe/");
            calls.fetch_add(1, Ordering::SeqCst);
            http::Response::builder()
                .status(200)
                .body(
                    r#"{"version":42,"schema":{"fields":[{"name":"a","type":{"type":"int32"},"nullable":false}]}}"#,
                )
                .unwrap()
        });

        let snapshot = table.checkout_current().await.unwrap();
        assert_eq!(snapshot.schema().await.unwrap().fields().len(), 1);
        assert_eq!(describe_calls.load(Ordering::SeqCst), 1);
    }

    #[rstest]
    #[case::version(false)]
    #[case::tag(true)]
    #[tokio::test]
    async fn test_schema_cache_seeding_on_checkout(#[case] by_tag: bool) {
        let describe_calls = Arc::new(AtomicUsize::new(0));
        let calls = describe_calls.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let body = match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    calls.fetch_add(1, Ordering::SeqCst);
                    match request_body_json(&request)["version"].as_u64() {
                        None => {
                            r#"{"version":1,"schema":{"fields":[
                            {"name":"a","type":{"type":"int32"},"nullable":false}]}}"#
                        }
                        Some(2) => {
                            r#"{"version":2,"schema":{"fields":[
                            {"name":"a","type":{"type":"int32"},"nullable":false},
                            {"name":"b","type":{"type":"int32"},"nullable":false}
                        ]},"location":"s3://bucket/my_table"}"#
                        }
                        version => panic!("unexpected version: {version:?}"),
                    }
                }
                "/v1/table/my_table/tags/list/" if by_tag => r#"{"tags":{"v2":{"version":2}}}"#,
                "/v1/table/my_table/tags/version/" if by_tag => r#"{"version":2}"#,
                path => panic!("unexpected path: {path}"),
            };
            http::Response::new(body)
        });

        let before = table.schema().await.unwrap();
        assert_eq!(before.fields().len(), 1);
        if by_tag {
            table.checkout_tag("v2").await.unwrap();
        } else {
            table.checkout(2).await.unwrap();
        }
        let after = table.schema().await.unwrap();
        assert!(!Arc::ptr_eq(&before, &after));
        assert_eq!(after.fields().len(), 2);
        assert_eq!(after.field(1).name(), "b");
        assert_eq!(table.uri().await.unwrap(), "s3://bucket/my_table");
        assert_eq!(describe_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_checkout_unparsable_schema_falls_back_to_invalidation() {
        let describe_calls = Arc::new(AtomicUsize::new(0));
        let calls = describe_calls.clone();
        let table = RemoteTable::new_mock(
            "my_table".into(),
            move |request| {
                assert_eq!(request.url().path(), "/v1/table/my_table/describe/");
                assert_eq!(request_body_json(&request)["version"], 2);
                calls.fetch_add(1, Ordering::SeqCst);
                http::Response::new(
                    r#"{"version":2,"schema":{"fields":[
                {"name":"b","type":{"type":"unsupported_future_type"},"nullable":false}]}}"#,
                )
            },
            None,
        );
        table.seed_schema(&describe_response(&Schema::new(vec![Field::new(
            "a",
            DataType::Int32,
            false,
        )])));

        table.checkout(2).await.unwrap();
        assert_eq!(describe_calls.load(Ordering::SeqCst), 1);
        let error = table.schema().await.unwrap_err();
        assert!(
            error.to_string().contains("unsupported_future_type"),
            "{error}"
        );
        assert_eq!(describe_calls.load(Ordering::SeqCst), 2);
    }

    #[rstest]
    #[case::latest(false)]
    #[case::pinned(true)]
    #[tokio::test]
    async fn test_snapshot_at_current_version_seeds_schema_and_location(#[case] pinned: bool) {
        let describe_calls = Arc::new(AtomicUsize::new(0));
        let calls = describe_calls.clone();
        let table = RemoteTable::new_mock(
            "my_table".into(),
            move |request| {
                assert_eq!(request.url().path(), "/v1/table/my_table/describe/");
                assert_eq!(
                    request_body_json(&request)["version"].as_u64(),
                    pinned.then_some(5)
                );
                calls.fetch_add(1, Ordering::SeqCst);
                http::Response::new(
                    r#"{"version":5,"schema":{"fields":[
                {"name":"a","type":{"type":"int32"},"nullable":false}
            ]},"location":"s3://bucket/my_table"}"#,
                )
            },
            None,
        );
        if pinned {
            table.checkout(5).await.unwrap();
            table.invalidate_schema_cache();
            // Snapshot immediately after a fetch completes, before the background
            // task has a chance to publish its result.
            assert_eq!(table.schema().await.unwrap().field(0).name(), "a");
        }
        let before = describe_calls.load(Ordering::SeqCst);

        let snapshot = table.snapshot_at_current_version().await.unwrap().unwrap();
        assert_eq!(snapshot.schema().await.unwrap().field(0).name(), "a");
        assert_eq!(snapshot.uri().await.unwrap(), "s3://bucket/my_table");
        assert_eq!(
            describe_calls.load(Ordering::SeqCst) - before,
            usize::from(!pinned)
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_schema_fetch_does_not_cross_checkout_generation() {
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let arrived_tx = Arc::new(std::sync::Mutex::new(arrived_tx));
        let table = Table::new_with_handler("my_table", move |request| {
            let body = request_body_json(&request);
            let pinned = body["version"].as_u64() == Some(5);
            if !pinned {
                arrived_tx.lock().unwrap().send(()).unwrap();
                release_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
            }
            let field = if pinned { "pinned" } else { "latest" };
            http::Response::builder()
                .status(200)
                .body(format!(
                    r#"{{"version":5,"schema":{{"fields":[{{"name":"{field}","type":{{"type":"int32"}},"nullable":false}}]}}}}"#
                ))
                .unwrap()
        });

        let schema_fetch = tokio::spawn({
            let table = table.clone();
            async move { table.schema().await }
        });
        tokio::task::spawn_blocking(move || {
            arrived_rx.recv_timeout(Duration::from_secs(10)).unwrap()
        })
        .await
        .unwrap();
        table.checkout(5).await.unwrap();
        release_tx.send(()).unwrap();

        let schema = schema_fetch.await.unwrap().unwrap();
        assert!(schema.field_with_name("pinned").is_ok());
        let cached = table.schema().await.unwrap();
        assert!(cached.field_with_name("pinned").is_ok());
    }

    /// Test that schema cache is invalidated after checkout_latest
    #[tokio::test]
    async fn test_schema_cache_invalidation_on_checkout_latest() {
        let call_count = Arc::new(AtomicUsize::new(0));
        let call_count_clone = call_count.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path();

            if path == "/v1/table/my_table/describe/" {
                call_count_clone.fetch_add(1, Ordering::SeqCst);
                http::Response::builder()
                    .status(200)
                    .body(
                        r#"{"version": 1, "schema": {"fields": [
                            {"name": "a", "type": { "type": "int32" }, "nullable": false}
                        ]}}"#,
                    )
                    .unwrap()
            } else {
                http::Response::builder()
                    .status(404)
                    .body("not found")
                    .unwrap()
            }
        });

        // First schema call
        let schema1 = table.schema().await.unwrap();
        assert_eq!(call_count.load(Ordering::SeqCst), 1);

        // Second schema call should use cached value
        let schema2 = table.schema().await.unwrap();
        assert_eq!(Arc::as_ptr(&schema2), Arc::as_ptr(&schema1));
        assert_eq!(call_count.load(Ordering::SeqCst), 1);

        // Checkout latest
        let _ = table.checkout_latest().await;

        // Schema call after checkout_latest should re-fetch (cache was invalidated)
        let schema3 = table.schema().await.unwrap();
        assert_ne!(Arc::as_ptr(&schema3), Arc::as_ptr(&schema1));
        assert_eq!(call_count.load(Ordering::SeqCst), 2);
    }

    /// Test that restore invalidates cache (via checkout_latest)
    #[tokio::test]
    async fn test_schema_cache_invalidation_on_restore() {
        let call_count = Arc::new(AtomicUsize::new(0));
        let call_count_clone = call_count.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path();

            if path == "/v1/table/my_table/describe/" {
                call_count_clone.fetch_add(1, Ordering::SeqCst);
                http::Response::builder()
                    .status(200)
                    .body(
                        r#"{"version": 1, "schema": {"fields": [
                            {"name": "a", "type": { "type": "int32" }, "nullable": false}
                        ]}}"#,
                    )
                    .unwrap()
            } else if path == "/v1/table/my_table/restore/" {
                http::Response::builder()
                    .status(200)
                    .body(r#"{"version": 1}"#)
                    .unwrap()
            } else {
                http::Response::builder()
                    .status(404)
                    .body("not found")
                    .unwrap()
            }
        });

        table.checkout(1).await.unwrap();

        // First schema call
        let schema1 = table.schema().await.unwrap();
        assert_eq!(call_count.load(Ordering::SeqCst), 1);

        // Second schema call uses cache
        let schema2 = table.schema().await.unwrap();
        assert_eq!(Arc::as_ptr(&schema2), Arc::as_ptr(&schema1));
        assert_eq!(call_count.load(Ordering::SeqCst), 1);

        // Restore operation
        table.restore().await.unwrap();

        // Schema call after restore should re-fetch (cache invalidated)
        let schema3 = table.schema().await.unwrap();
        assert_ne!(Arc::as_ptr(&schema3), Arc::as_ptr(&schema1));
        assert_eq!(call_count.load(Ordering::SeqCst), 2);
    }

    /// Test that centralized error handling invalidates cache on query errors
    #[tokio::test]
    async fn test_centralized_error_invalidation_on_query() {
        let call_count = Arc::new(AtomicUsize::new(0));
        let call_count_clone = call_count.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path();
            let current_count = call_count_clone.load(Ordering::SeqCst);

            if path == "/v1/table/my_table/describe/" {
                call_count_clone.fetch_add(1, Ordering::SeqCst);
                http::Response::builder()
                    .status(200)
                    .body(
                        r#"{"version": 1, "schema": {"fields": [
                            {"name": "a", "type": { "type": "int32" }, "nullable": false}
                        ]}}"#,
                    )
                    .unwrap()
            } else if path == "/v1/table/my_table/query/" {
                // Return 400 error on first query (could be schema mismatch)
                if current_count == 1 {
                    http::Response::builder()
                        .status(400)
                        .body("Bad request")
                        .unwrap()
                } else {
                    // Return empty result for successful query
                    http::Response::builder()
                        .status(200)
                        .header("content-type", "application/vnd.apache.arrow.stream")
                        .body("")
                        .unwrap()
                }
            } else {
                http::Response::builder()
                    .status(404)
                    .body("not found")
                    .unwrap()
            }
        });

        // First schema call
        let schema1 = table.schema().await.unwrap();
        assert_eq!(call_count.load(Ordering::SeqCst), 1);

        // Second schema call uses cache
        let schema2 = table.schema().await.unwrap();
        assert_eq!(Arc::as_ptr(&schema2), Arc::as_ptr(&schema1));
        assert_eq!(call_count.load(Ordering::SeqCst), 1);

        // Query that returns 400 error
        let result = table.query().execute().await;
        assert!(result.is_err());

        // Schema call after error should re-fetch (cache invalidated by centralized handler)
        let schema3 = table.schema().await.unwrap();
        assert_ne!(Arc::as_ptr(&schema3), Arc::as_ptr(&schema1));
        assert_eq!(call_count.load(Ordering::SeqCst), 2);
    }

    /// Test that concurrent schema() calls with an empty cache only trigger one fetch.
    #[tokio::test]
    async fn test_concurrent_schema_calls_single_fetch() {
        let call_count = Arc::new(AtomicUsize::new(0));
        let call_count_clone = call_count.clone();

        let table = Arc::new(Table::new_with_handler("my_table", move |request| {
            let path = request.url().path();
            if path == "/v1/table/my_table/describe/" {
                call_count_clone.fetch_add(1, Ordering::SeqCst);
                http::Response::builder()
                    .status(200)
                    .body(
                        r#"{"version": 1, "schema": {"fields": [
                            {"name": "a", "type": { "type": "int32" }, "nullable": false}
                        ]}}"#,
                    )
                    .unwrap()
            } else {
                panic!("Unexpected request: {}", path);
            }
        }));

        let mut handles = Vec::new();
        for _ in 0..10 {
            let table = table.clone();
            handles.push(tokio::spawn(async move { table.schema().await.unwrap() }));
        }

        let schemas: Vec<SchemaRef> = futures::future::try_join_all(handles).await.unwrap();

        // All callers should get the same Arc
        for schema in &schemas {
            assert_eq!(Arc::as_ptr(schema), Arc::as_ptr(&schemas[0]));
        }
        // Only one describe call should have been made
        assert_eq!(call_count.load(Ordering::SeqCst), 1);
    }

    /// Test that a background refresh is triggered in the refresh window and
    /// returns the cached value immediately.
    #[tokio::test]
    async fn test_background_refresh_triggers_in_window() {
        let call_count = Arc::new(AtomicUsize::new(0));
        let call_count_clone = call_count.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path();
            if path == "/v1/table/my_table/describe/" {
                let count = call_count_clone.fetch_add(1, Ordering::SeqCst);
                if count == 0 {
                    http::Response::builder()
                        .status(200)
                        .body(
                            r#"{"version": 1, "schema": {"fields": [
                                {"name": "a", "type": { "type": "int32" }, "nullable": false}
                            ]}}"#,
                        )
                        .unwrap()
                } else {
                    http::Response::builder()
                        .status(200)
                        .body(
                            r#"{"version": 2, "schema": {"fields": [
                                {"name": "a", "type": { "type": "int32" }, "nullable": false},
                                {"name": "b", "type": { "type": "string" }, "nullable": true}
                            ]}}"#,
                        )
                        .unwrap()
                }
            } else {
                panic!("Unexpected request: {}", path);
            }
        });

        // Populate cache and trigger peek transition to Current state
        let schema1 = table.schema().await.unwrap();
        assert_eq!(schema1.fields().len(), 1);
        assert_eq!(call_count.load(Ordering::SeqCst), 1);
        // Second call transitions cache from Refreshing to Current via peek()
        let schema2 = table.schema().await.unwrap();
        assert_eq!(Arc::as_ptr(&schema2), Arc::as_ptr(&schema1));

        // Advance into refresh window (TTL=30s, window=5s, so 26s is in window)
        clock::advance_by(Duration::from_secs(26));

        // This call enters the refresh window: returns cached value and creates
        // a background shared future (Refreshing state with previous).
        let schema3 = table.schema().await.unwrap();
        assert_eq!(Arc::as_ptr(&schema3), Arc::as_ptr(&schema1));
        // Only the initial fetch so far
        assert_eq!(call_count.load(Ordering::SeqCst), 1);

        // Advance past TTL so the previous value expires. This forces the next
        // schema() to Wait on the in-flight shared future, driving it to completion.
        clock::advance_by(Duration::from_secs(30));

        let schema4 = table.schema().await.unwrap();
        assert_eq!(call_count.load(Ordering::SeqCst), 2);
        assert_eq!(schema4.fields().len(), 2);
        assert_ne!(Arc::as_ptr(&schema4), Arc::as_ptr(&schema1));
    }

    /// Test that multiple calls during the refresh window don't trigger
    /// duplicate background refreshes.
    #[tokio::test]
    async fn test_no_duplicate_background_refreshes() {
        let call_count = Arc::new(AtomicUsize::new(0));
        let call_count_clone = call_count.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path();
            if path == "/v1/table/my_table/describe/" {
                call_count_clone.fetch_add(1, Ordering::SeqCst);
                http::Response::builder()
                    .status(200)
                    .body(
                        r#"{"version": 1, "schema": {"fields": [
                            {"name": "a", "type": { "type": "int32" }, "nullable": false}
                        ]}}"#,
                    )
                    .unwrap()
            } else {
                panic!("Unexpected request: {}", path);
            }
        });

        // Populate cache and transition to Current state
        let schema1 = table.schema().await.unwrap();
        assert_eq!(call_count.load(Ordering::SeqCst), 1);
        let _ = table.schema().await.unwrap(); // peek transition

        // Advance into refresh window
        clock::advance_by(Duration::from_secs(26));

        // Multiple rapid calls should all return cached. The first one enters
        // the refresh window and starts a background fetch (Refreshing state).
        // Subsequent calls see Refreshing with a valid previous and return it.
        for _ in 0..5 {
            let schema = table.schema().await.unwrap();
            assert_eq!(Arc::as_ptr(&schema), Arc::as_ptr(&schema1));
        }

        // Advance past TTL and drive the shared future to completion
        clock::advance_by(Duration::from_secs(30));
        let _ = table.schema().await.unwrap();

        // Only one additional describe call (the background refresh),
        // not five separate ones
        assert_eq!(call_count.load(Ordering::SeqCst), 2);
    }

    /// Test that if a background refresh fails, the previously cached value
    /// is preserved and still returned.
    #[tokio::test]
    async fn test_background_refresh_error_preserves_cache() {
        let call_count = Arc::new(AtomicUsize::new(0));
        let call_count_clone = call_count.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            let path = request.url().path();
            if path == "/v1/table/my_table/describe/" {
                let count = call_count_clone.fetch_add(1, Ordering::SeqCst);
                if count == 0 {
                    // First call succeeds
                    http::Response::builder()
                        .status(200)
                        .body(
                            r#"{"version": 1, "schema": {"fields": [
                                {"name": "a", "type": { "type": "int32" }, "nullable": false}
                            ]}}"#,
                        )
                        .unwrap()
                } else {
                    // Subsequent calls fail (422 is not retried)
                    http::Response::builder()
                        .status(422)
                        .body("Unprocessable Entity")
                        .unwrap()
                }
            } else {
                panic!("Unexpected request: {}", path);
            }
        });

        // Populate cache and transition to Current state
        let schema1 = table.schema().await.unwrap();
        assert_eq!(schema1.fields().len(), 1);
        assert_eq!(call_count.load(Ordering::SeqCst), 1);
        let _ = table.schema().await.unwrap(); // peek transition

        // Advance into refresh window
        clock::advance_by(Duration::from_secs(26));

        // Trigger background refresh (returns cached value). The background
        // fetch will fail but the previous value should be preserved.
        let schema2 = table.schema().await.unwrap();
        assert_eq!(Arc::as_ptr(&schema2), Arc::as_ptr(&schema1));

        // Still in the refresh window: the previous value is valid,
        // so calling schema() should still return it.
        let schema3 = table.schema().await.unwrap();
        assert_eq!(Arc::as_ptr(&schema3), Arc::as_ptr(&schema1));

        // Advance past TTL. The shared future will be driven and fail.
        // The peek() error path should revert to the previous cached value.
        clock::advance_by(Duration::from_secs(30));

        // After the error, the previous is restored but its timestamp is old,
        // so the next call triggers a new fetch which also fails.
        let result = table.schema().await;
        assert_eq!(call_count.load(Ordering::SeqCst), 2);
        // The error from the failed fetch should be propagated
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_add_insert_fails() {
        // Verify that an HTTP error from the insert endpoint is properly
        // surfaced with the status code intact. Use 400 (non-retryable).
        let batch = record_batch!(("a", Int32, [1, 2, 3])).unwrap();
        let describe_body = describe_response(&batch.schema());

        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_body.clone())
                    .unwrap(),
                "/v1/table/my_table/insert/" => http::Response::builder()
                    .status(400)
                    .body("bad request".to_string())
                    .unwrap(),
                path => panic!("Unexpected request path: {}", path),
            });

        let result = table.add(batch).execute().await;
        let err = result.unwrap_err();
        match &err {
            Error::Http { status_code, .. } => {
                assert_eq!(*status_code, Some(reqwest::StatusCode::BAD_REQUEST));
            }
            other => panic!("Expected Http error, got: {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_add_write_retry_policy_and_override() {
        for status in [429, 500, 502, 503, 504] {
            for retries in [None, Some(0)] {
                let batch = record_batch!(("a", Int32, [1, 2, 3])).unwrap();
                let describe = describe_response(&batch.schema());
                let attempts = Arc::new(AtomicUsize::new(0));
                let observed = attempts.clone();
                let table = Table::new_with_handler("my_table", move |req| {
                    if req.url().path().ends_with("describe/") {
                        return http::Response::builder()
                            .status(200)
                            .body(describe.clone())
                            .unwrap();
                    }
                    let n = observed.fetch_add(1, Ordering::SeqCst);
                    http::Response::builder()
                        .status(if n == 0 { status } else { 200 })
                        .body(r#"{"version":3}"#.to_string())
                        .unwrap()
                });
                let mut add = table.add(batch);
                if let Some(retries) = retries {
                    add = add.retries(retries);
                }
                let result = add.execute().await;
                let safe_retry = status == 429 && retries.is_none();
                assert_eq!(
                    result.is_ok(),
                    safe_retry,
                    "{status}, {retries:?}: {result:?}"
                );
                assert_eq!(
                    attempts.load(Ordering::SeqCst),
                    if safe_retry { 2 } else { 1 }
                );
            }
        }
    }

    #[tokio::test]
    async fn test_mutations_do_not_replay_gateway_failures() {
        for status in [500, 502, 503, 504] {
            for op in ["update", "delete", "merge_insert"] {
                let batch = record_batch!(("id", Int32, [1, 2])).unwrap();
                let describe = describe_response(&batch.schema());
                let attempts = Arc::new(AtomicUsize::new(0));
                let observed = attempts.clone();
                let table = Table::new_with_handler("my_table", move |req| {
                    if req.url().path().ends_with("describe/") {
                        return http::Response::builder()
                            .status(200)
                            .body(describe.clone())
                            .unwrap();
                    }
                    assert!(req.url().path().contains(op));
                    observed.fetch_add(1, Ordering::SeqCst);
                    http::Response::builder()
                        .status(status)
                        .body("gateway fault".to_string())
                        .unwrap()
                });
                let result = match op {
                    "update" => table
                        .update()
                        .column("id", "id + 1")
                        .execute()
                        .await
                        .map(|_| ()),
                    "delete" => table.delete("true").await.map(|_| ()),
                    _ => {
                        let reader =
                            RecordBatchIterator::new(vec![Ok(batch.clone())], batch.schema());
                        let mut merge = table.merge_insert(&["id"]);
                        merge.when_not_matched_insert_all();
                        merge.execute(Box::new(reader)).await.map(|_| ())
                    }
                };
                assert!(result.is_err(), "{op}, {status}");
                assert_eq!(attempts.load(Ordering::SeqCst), 1, "{op}, {status}");
            }
        }
    }

    #[test]
    fn test_write_retry_policy_for_both_error_variants() {
        let table = RemoteTable::new_mock_with_config(
            "my_table".into(),
            |_| http::Response::builder().body("").unwrap(),
            ClientConfig {
                retry_config: RetryConfig {
                    retries: Some(1),
                    statuses: Some(vec![429, 500, 502, 503, 504]),
                    ..Default::default()
                },
                ..Default::default()
            },
        );
        for status in [429, 500, 502, 503, 504] {
            let err = Error::Http {
                request_id: "test".into(),
                status_code: Some(StatusCode::from_u16(status).unwrap()),
                source: "gateway response".into(),
            };
            assert_eq!(table.is_retryable_write_error(&err), status == 429);
            let mut counter =
                crate::remote::retry::RetryCounter::new(&table.client.retry_config, "test".into());
            let exhausted = counter.increment_request_failures(err).unwrap_err();
            assert!(matches!(exhausted, Error::Retry { .. }));
            assert_eq!(table.is_retryable_write_error(&exhausted), status == 429);
        }
    }

    #[tokio::test]
    async fn test_query_with_datafusion_filter() {
        use crate::expr::{col, lit};

        let expected_data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let expected_data_ref = expected_data.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/query/");

            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();

            // The Datafusion expression should be serialized to SQL
            let filter = body.get("filter").expect("filter should be present");
            let filter_str = filter.as_str().expect("filter should be a string");
            assert!(filter_str.contains("`a````b`"));
            assert!(
                filter_str.contains("x") && filter_str.contains("10"),
                "Filter should contain 'x' and '10', got: {}",
                filter_str
            );
            assert!(
                filter_str.contains("status") && filter_str.contains("active"),
                "Filter should contain 'status' and 'active', got: {}",
                filter_str
            );

            let response_body = write_ipc_file(&expected_data_ref);
            http::Response::builder()
                .status(200)
                .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                .body(response_body)
                .unwrap()
        });

        // Use only_if_expr with a Datafusion expression
        let expr = col("x")
            .gt(lit(10))
            .and(col("status").eq(lit("active")))
            .and(col("a``b").is_not_null());
        let data = table
            .query()
            .only_if_expr(expr)
            .execute()
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;

        assert_eq!(data.len(), 1);
        assert_eq!(data[0].as_ref().unwrap(), &expected_data);
    }

    fn schema_json() -> &'static str {
        r#"{"fields": [{"name": "id", "type": {"type": "int32"}, "nullable": true}]}"#
    }

    fn simple_describe_response() -> http::Response<String> {
        http::Response::builder()
            .status(200)
            .body(format!(r#"{{"version": 1, "schema": {}}}"#, schema_json()))
            .unwrap()
    }

    #[tokio::test]
    async fn test_multipart_write_happy_path() {
        use std::sync::Mutex;

        let create_count = Arc::new(AtomicUsize::new(0));
        let insert_count = Arc::new(AtomicUsize::new(0));
        let complete_count = Arc::new(AtomicUsize::new(0));
        let abort_count = Arc::new(AtomicUsize::new(0));
        let upload_ids = Arc::new(Mutex::new(Vec::<String>::new()));

        let create_count_c = create_count.clone();
        let insert_count_c = insert_count.clone();
        let complete_count_c = complete_count.clone();
        let abort_count_c = abort_count.clone();
        let upload_ids_c = upload_ids.clone();

        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 4, 0),
            move |request| {
                let path = request.url().path();
                let query = request.url().query().unwrap_or("");

                if path == "/v1/table/my_table/describe/" {
                    return simple_describe_response();
                }

                if path == "/v1/table/my_table/multipart_write/create" {
                    create_count_c.fetch_add(1, Ordering::SeqCst);
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"upload_id": "test-upload-123"}"#.to_string())
                        .unwrap();
                }

                if path == "/v1/table/my_table/insert/" {
                    insert_count_c.fetch_add(1, Ordering::SeqCst);
                    let uid = url::form_urlencoded::parse(query.as_bytes())
                        .find(|(k, _)| k == "upload_id")
                        .map(|(_, v)| v.to_string());
                    upload_ids_c
                        .lock()
                        .unwrap()
                        .push(uid.expect("missing upload_id on insert"));
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 1}"#.to_string())
                        .unwrap();
                }

                if path == "/v1/table/my_table/multipart_write/complete" {
                    complete_count_c.fetch_add(1, Ordering::SeqCst);
                    let uid = url::form_urlencoded::parse(query.as_bytes())
                        .find(|(k, _)| k == "upload_id")
                        .map(|(_, v)| v.to_string());
                    upload_ids_c
                        .lock()
                        .unwrap()
                        .push(uid.expect("missing upload_id on complete"));
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 5}"#.to_string())
                        .unwrap();
                }

                if path == "/v1/table/my_table/multipart_write/abort" {
                    abort_count_c.fetch_add(1, Ordering::SeqCst);
                    return http::Response::builder()
                        .status(200)
                        .body(String::new())
                        .unwrap();
                }

                panic!("Unexpected request path: {}", path);
            },
        );

        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        let result = table
            .add(vec![batch.clone(), batch])
            .write_parallelism(2)
            .execute()
            .await
            .unwrap();

        assert_eq!(result.version, 5);
        assert_eq!(create_count.load(Ordering::SeqCst), 1);
        assert!(
            insert_count.load(Ordering::SeqCst) > 1,
            "Expected multiple insert calls, got {}",
            insert_count.load(Ordering::SeqCst)
        );
        assert_eq!(complete_count.load(Ordering::SeqCst), 1);
        assert_eq!(abort_count.load(Ordering::SeqCst), 0);

        let ids = upload_ids.lock().unwrap();
        assert!(
            ids.iter().all(|id| id == "test-upload-123"),
            "All requests should use the same upload_id, got: {:?}",
            *ids
        );
    }

    #[rstest]
    #[case("create", "{}")]
    #[case("create", r#"{"upload_id": 1}"#)]
    #[case("create", "not json")]
    #[case("complete", "{}")]
    #[case("complete", r#"{"version": "invalid"}"#)]
    #[case("complete", "not json")]
    #[tokio::test]
    async fn test_multipart_write_error_preserves_request_id(
        #[case] failed_stage: &str,
        #[case] body: &str,
    ) {
        let failed_stage = failed_stage.to_string();
        let body = body.to_string();
        let request_id = Arc::new(std::sync::Mutex::new(String::new()));
        let observed_request_id = request_id.clone();
        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 4, 0),
            move |request| {
                let path = request.url().path();
                if path == "/v1/table/my_table/describe/" {
                    return simple_describe_response();
                }
                if path == format!("/v1/table/my_table/multipart_write/{failed_stage}") {
                    *observed_request_id.lock().unwrap() = request.headers()["x-request-id"]
                        .to_str()
                        .unwrap()
                        .to_string();
                    return http::Response::builder()
                        .status(200)
                        .body(body.clone())
                        .unwrap();
                }
                let response = match path {
                    "/v1/table/my_table/multipart_write/create" => r#"{"upload_id":"upload-1"}"#,
                    "/v1/table/my_table/insert/" => r#"{"version":1}"#,
                    "/v1/table/my_table/multipart_write/abort" => "",
                    _ => panic!("Unexpected request path: {path}"),
                };
                http::Response::builder()
                    .status(200)
                    .body(response.to_string())
                    .unwrap()
            },
        );
        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        let error = table
            .add(vec![batch])
            .write_parallelism(2)
            .execute()
            .await
            .unwrap_err();
        let expected = request_id.lock().unwrap();
        assert!(!expected.is_empty());
        match error {
            Error::Http { request_id, .. } => assert_eq!(request_id, *expected),
            other => panic!("Expected Http error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_multipart_write_progress() {
        let callback_count = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let last_total_tasks = Arc::new(AtomicUsize::new(0));
        let seen_done = Arc::new(std::sync::Mutex::new(false));

        let cb_count = callback_count.clone();
        let cb_active = max_active.clone();
        let cb_total = last_total_tasks.clone();
        let cb_done = seen_done.clone();

        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 4, 0),
            move |request| {
                let path = request.url().path();

                if path == "/v1/table/my_table/describe/" {
                    return simple_describe_response();
                }
                if path == "/v1/table/my_table/multipart_write/create" {
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"upload_id": "prog-upload"}"#.to_string())
                        .unwrap();
                }
                if path == "/v1/table/my_table/insert/" {
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 1}"#.to_string())
                        .unwrap();
                }
                if path == "/v1/table/my_table/multipart_write/complete" {
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 3}"#.to_string())
                        .unwrap();
                }
                panic!("Unexpected request path: {}", path);
            },
        );

        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        table
            .add(vec![batch])
            .write_parallelism(2)
            .progress(move |p| {
                cb_count.fetch_add(1, Ordering::SeqCst);
                cb_active.fetch_max(p.active_tasks(), Ordering::SeqCst);
                cb_total.store(p.total_tasks(), Ordering::SeqCst);
                if p.done() {
                    *cb_done.lock().unwrap() = true;
                }
            })
            .execute()
            .await
            .unwrap();

        assert!(
            callback_count.load(Ordering::SeqCst) >= 1,
            "expected at least one progress callback"
        );
        assert!(*seen_done.lock().unwrap(), "must see done=true");
        assert_eq!(last_total_tasks.load(Ordering::SeqCst), 2);
        assert!(
            max_active.load(Ordering::SeqCst) >= 1,
            "expected at least one active task"
        );
    }

    #[tokio::test]
    async fn test_multipart_write_fallback_old_server() {
        let insert_count = Arc::new(AtomicUsize::new(0));
        let create_count = Arc::new(AtomicUsize::new(0));

        let insert_count_c = insert_count.clone();
        let create_count_c = create_count.clone();

        // Server version 0.3.0 does not support multipart writes
        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 3, 0),
            move |request| {
                let path = request.url().path();

                if path == "/v1/table/my_table/describe/" {
                    return simple_describe_response();
                }

                if path.contains("multipart_write") {
                    create_count_c.fetch_add(1, Ordering::SeqCst);
                    panic!("Should not call multipart write endpoints on old server");
                }

                if path == "/v1/table/my_table/insert/" {
                    let query = request.url().query().unwrap_or("");
                    assert!(
                        !query.contains("upload_id"),
                        "Should not have upload_id for old server"
                    );
                    insert_count_c.fetch_add(1, Ordering::SeqCst);
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 2}"#.to_string())
                        .unwrap();
                }

                panic!("Unexpected request path: {}", path);
            },
        );

        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        let result = table
            .add(vec![batch])
            .write_parallelism(2)
            .execute()
            .await
            .unwrap();

        assert_eq!(result.version, 2);
        assert_eq!(create_count.load(Ordering::SeqCst), 0);
        assert_eq!(insert_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_multipart_write_small_data_single_partition() {
        let insert_count = Arc::new(AtomicUsize::new(0));
        let create_count = Arc::new(AtomicUsize::new(0));

        let insert_count_c = insert_count.clone();
        let create_count_c = create_count.clone();

        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 4, 0),
            move |request| {
                let path = request.url().path();

                if path == "/v1/table/my_table/describe/" {
                    return simple_describe_response();
                }

                if path.contains("multipart_write") {
                    create_count_c.fetch_add(1, Ordering::SeqCst);
                    panic!("Should not call multipart write endpoints for small data");
                }

                if path == "/v1/table/my_table/insert/" {
                    let query = request.url().query().unwrap_or("");
                    assert!(
                        !query.contains("upload_id"),
                        "Should not have upload_id for small data"
                    );
                    insert_count_c.fetch_add(1, Ordering::SeqCst);
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 2}"#.to_string())
                        .unwrap();
                }

                panic!("Unexpected request path: {}", path);
            },
        );

        // Small data: only 3 rows
        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        let result = table.add(vec![batch]).execute().await.unwrap();

        assert_eq!(result.version, 2);
        assert_eq!(create_count.load(Ordering::SeqCst), 0);
        assert_eq!(insert_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_multipart_write_empty_overwrite_uses_single_partition() {
        // A multipart write creates its upload session before any partition
        // executes. If the input has no batches at all, every partition would
        // stage nothing (see `send_multipart_chunked`), so completing the write
        // would have nothing to commit and `mode=overwrite` would be silently
        // dropped. An explicit `write_parallelism` must not force the multipart
        // path for empty input; it should fall back to the single-request path,
        // which always sends one schema-only request and carries `mode=overwrite`.
        let insert_count = Arc::new(AtomicUsize::new(0));
        let multipart_count = Arc::new(AtomicUsize::new(0));

        let insert_count_c = insert_count.clone();
        let multipart_count_c = multipart_count.clone();

        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 4, 0),
            move |request| {
                let path = request.url().path();

                if path == "/v1/table/my_table/describe/" {
                    return simple_describe_response();
                }

                if path.contains("multipart_write") {
                    multipart_count_c.fetch_add(1, Ordering::SeqCst);
                    panic!("Should not use multipart write endpoints for empty input");
                }

                if path == "/v1/table/my_table/insert/" {
                    let query = request.url().query().unwrap_or("");
                    assert!(
                        !query.contains("upload_id"),
                        "Should not have upload_id for empty input"
                    );
                    assert!(
                        query.contains("mode=overwrite"),
                        "Should carry mode=overwrite, got query: {}",
                        query
                    );
                    insert_count_c.fetch_add(1, Ordering::SeqCst);
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 2}"#.to_string())
                        .unwrap();
                }

                panic!("Unexpected request path: {}", path);
            },
        );

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
        let empty_batches: Vec<std::result::Result<RecordBatch, arrow_schema::ArrowError>> =
            Vec::new();
        let data: Box<dyn RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(empty_batches, schema));
        let result = table
            .add(data)
            .mode(AddDataMode::Overwrite)
            .write_parallelism(4)
            .execute()
            .await
            .unwrap();

        assert_eq!(result.version, 2);
        assert_eq!(multipart_count.load(Ordering::SeqCst), 0);
        assert_eq!(insert_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_multipart_write_abort_on_insert_failure() {
        let create_count = Arc::new(AtomicUsize::new(0));
        let insert_count = Arc::new(AtomicUsize::new(0));
        let complete_count = Arc::new(AtomicUsize::new(0));
        let abort_count = Arc::new(AtomicUsize::new(0));

        let create_count_c = create_count.clone();
        let insert_count_c = insert_count.clone();
        let complete_count_c = complete_count.clone();
        let abort_count_c = abort_count.clone();

        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 4, 0),
            move |request| {
                let path = request.url().path();

                if path == "/v1/table/my_table/describe/" {
                    return simple_describe_response();
                }

                if path == "/v1/table/my_table/multipart_write/create" {
                    create_count_c.fetch_add(1, Ordering::SeqCst);
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"upload_id": "test-upload-456"}"#.to_string())
                        .unwrap();
                }

                if path == "/v1/table/my_table/insert/" {
                    let count = insert_count_c.fetch_add(1, Ordering::SeqCst);
                    // Fail on the first insert with non-retryable status
                    if count == 0 {
                        return http::Response::builder()
                            .status(400)
                            .body("Bad Request".to_string())
                            .unwrap();
                    }
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 1}"#.to_string())
                        .unwrap();
                }

                if path == "/v1/table/my_table/multipart_write/complete" {
                    complete_count_c.fetch_add(1, Ordering::SeqCst);
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 5}"#.to_string())
                        .unwrap();
                }

                if path == "/v1/table/my_table/multipart_write/abort" {
                    abort_count_c.fetch_add(1, Ordering::SeqCst);
                    return http::Response::builder()
                        .status(200)
                        .body(String::new())
                        .unwrap();
                }

                panic!("Unexpected request path: {}", path);
            },
        );

        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        let result = table.add(vec![batch]).write_parallelism(2).execute().await;

        assert!(result.is_err());
        assert_eq!(create_count.load(Ordering::SeqCst), 1);
        assert_eq!(complete_count.load(Ordering::SeqCst), 0);
        assert_eq!(abort_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_multipart_write_does_not_abort_on_complete_failure() {
        let abort_count = Arc::new(AtomicUsize::new(0));
        let abort_count_c = abort_count.clone();

        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 4, 0),
            move |request| {
                let path = request.url().path();

                if path == "/v1/table/my_table/describe/" {
                    return simple_describe_response();
                }

                if path == "/v1/table/my_table/multipart_write/create" {
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"upload_id": "test-upload-789"}"#.to_string())
                        .unwrap();
                }

                if path == "/v1/table/my_table/insert/" {
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 1}"#.to_string())
                        .unwrap();
                }

                if path == "/v1/table/my_table/multipart_write/complete" {
                    return http::Response::builder()
                        .status(400)
                        .body("Bad Request".to_string())
                        .unwrap();
                }

                if path == "/v1/table/my_table/multipart_write/abort" {
                    abort_count_c.fetch_add(1, Ordering::SeqCst);
                    return http::Response::builder()
                        .status(200)
                        .body(String::new())
                        .unwrap();
                }

                panic!("Unexpected request path: {}", path);
            },
        );

        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        let result = table.add(vec![batch]).write_parallelism(2).execute().await;

        assert!(result.is_err());
        assert_eq!(abort_count.load(Ordering::SeqCst), 0);
    }

    fn retry_config_no_backoff() -> ClientConfig {
        ClientConfig {
            retry_config: RetryConfig {
                retries: Some(3),
                connect_retries: Some(3),
                read_retries: Some(3),
                backoff_factor: Some(0.0),
                backoff_jitter: Some(0.0),
                statuses: Some(vec![502, 503]),
            },
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn test_multipart_write_retry_on_partition_failure() {
        // A staging failure is retried in the same upload session.
        let insert_count = Arc::new(AtomicUsize::new(0));
        let insert_count_c = insert_count.clone();
        let create_count = Arc::new(AtomicUsize::new(0));
        let complete_count = Arc::new(AtomicUsize::new(0));
        let abort_count = Arc::new(AtomicUsize::new(0));

        let create_count_c = create_count.clone();
        let complete_count_c = complete_count.clone();
        let abort_count_c = abort_count.clone();

        let table = Table::new_with_handler_version_and_config(
            "my_table",
            semver::Version::new(0, 4, 0),
            move |request| {
                let path = request.url().path();
                let query = request.url().query().unwrap_or("");

                if path == "/v1/table/my_table/describe/" {
                    return simple_describe_response();
                }

                if path == "/v1/table/my_table/multipart_write/create" {
                    let n = create_count_c.fetch_add(1, Ordering::SeqCst);
                    let body = format!(r#"{{"upload_id": "upload-{}"}}"#, n + 1);
                    return http::Response::builder().status(200).body(body).unwrap();
                }

                if path == "/v1/table/my_table/insert/" {
                    // Fail all inserts for the first session
                    assert!(query.contains("upload_id=upload-1"));
                    assert!(query.contains("upload_part_id="));
                    if insert_count_c.fetch_add(1, Ordering::SeqCst) == 0 {
                        return http::Response::builder()
                            .status(503)
                            .body("Service Unavailable".to_string())
                            .unwrap();
                    }
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 1}"#.to_string())
                        .unwrap();
                }

                if path == "/v1/table/my_table/multipart_write/complete" {
                    complete_count_c.fetch_add(1, Ordering::SeqCst);
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 7}"#.to_string())
                        .unwrap();
                }

                if path == "/v1/table/my_table/multipart_write/abort" {
                    abort_count_c.fetch_add(1, Ordering::SeqCst);
                    return http::Response::builder()
                        .status(200)
                        .body(String::new())
                        .unwrap();
                }

                panic!("Unexpected request path: {}", path);
            },
            retry_config_no_backoff(),
        );

        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        let result = table
            .add(vec![batch])
            .write_parallelism(2)
            .execute()
            .await
            .unwrap();

        assert_eq!(result.version, 7);
        assert_eq!(create_count.load(Ordering::SeqCst), 1);
        assert_eq!(abort_count.load(Ordering::SeqCst), 0);
        assert_eq!(complete_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_multipart_complete_unknown_outcome_never_aborts_or_replays() {
        // A gateway failure may hide a committed write. No abort or replay is safe.
        let complete_count = Arc::new(AtomicUsize::new(0));
        let complete_count_c = complete_count.clone();
        let create_count = Arc::new(AtomicUsize::new(0));
        let abort_count = Arc::new(AtomicUsize::new(0));

        let create_count_c = create_count.clone();
        let abort_count_c = abort_count.clone();

        let table = Table::new_with_handler_version_and_config(
            "my_table",
            semver::Version::new(0, 4, 0),
            move |request| {
                let path = request.url().path();
                let query = request.url().query().unwrap_or("");

                if path == "/v1/table/my_table/describe/" {
                    return simple_describe_response();
                }

                if path == "/v1/table/my_table/multipart_write/create" {
                    let n = create_count_c.fetch_add(1, Ordering::SeqCst);
                    let body = format!(r#"{{"upload_id": "upload-{}"}}"#, n + 1);
                    return http::Response::builder().status(200).body(body).unwrap();
                }

                if path == "/v1/table/my_table/insert/" {
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 1}"#.to_string())
                        .unwrap();
                }

                if path == "/v1/table/my_table/multipart_write/complete" {
                    complete_count_c.fetch_add(1, Ordering::SeqCst);
                    // Fail complete for first session
                    if query.contains("upload_id=upload-1") {
                        return http::Response::builder()
                            .status(503)
                            .body("Service Unavailable".to_string())
                            .unwrap();
                    }
                    return http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 9}"#.to_string())
                        .unwrap();
                }

                if path == "/v1/table/my_table/multipart_write/abort" {
                    abort_count_c.fetch_add(1, Ordering::SeqCst);
                    return http::Response::builder()
                        .status(200)
                        .body(String::new())
                        .unwrap();
                }

                panic!("Unexpected request path: {}", path);
            },
            retry_config_no_backoff(),
        );

        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        let result = table
            .add(vec![batch])
            .write_parallelism(2)
            .execute()
            .await
            .unwrap_err();

        assert!(result.to_string().contains("commit outcome unknown"));
        assert_eq!(complete_count.load(Ordering::SeqCst), 1);
        assert_eq!(create_count.load(Ordering::SeqCst), 1);
        assert_eq!(abort_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_multipart_overwrite_unknown_outcome_invalidates_schema_cache() {
        let describe_count = Arc::new(AtomicUsize::new(0));
        let describe_count_c = describe_count.clone();
        let complete_seen = Arc::new(AtomicBool::new(false));
        let complete_seen_c = complete_seen.clone();

        let table = Table::new_with_handler_version_and_config(
            "my_table",
            semver::Version::new(0, 4, 0),
            move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    describe_count_c.fetch_add(1, Ordering::SeqCst);
                    if complete_seen_c.load(Ordering::SeqCst) {
                        http::Response::builder()
                            .status(200)
                            .body(
                                r#"{"version": 2, "schema": {"fields": [{"name": "label", "type": {"type": "string"}, "nullable": false}]}}"#
                                    .to_string(),
                            )
                            .unwrap()
                    } else {
                        simple_describe_response()
                    }
                }
                "/v1/table/my_table/multipart_write/create" => http::Response::builder()
                    .status(200)
                    .body(r#"{"upload_id": "upload-1"}"#.to_string())
                    .unwrap(),
                "/v1/table/my_table/insert/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"version": 1}"#.to_string())
                    .unwrap(),
                "/v1/table/my_table/multipart_write/complete" => {
                    complete_seen_c.store(true, Ordering::SeqCst);
                    http::Response::builder()
                        .status(503)
                        .body("Service Unavailable".to_string())
                        .unwrap()
                }
                path => panic!("Unexpected request path: {}", path),
            },
            retry_config_no_backoff(),
        );

        // Prime schema_cache with [id].
        assert!(table.schema().await.unwrap().field_with_name("id").is_ok());
        assert_eq!(describe_count.load(Ordering::SeqCst), 1);

        let batch = record_batch!(("label", Utf8, ["a", "b"])).unwrap();
        let err = table
            .add(vec![batch])
            .mode(AddDataMode::Overwrite)
            .write_parallelism(2)
            .execute()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("commit outcome unknown"), "{err}");

        // Because the overwrite may have committed before the 503, schema_cache
        // must be invalidated so the next schema() fetches the updated schema.
        let refreshed = table.schema().await.unwrap();
        assert_eq!(describe_count.load(Ordering::SeqCst), 2);
        assert!(refreshed.field_with_name("label").is_ok());
    }

    // ---- Read freshness header tests ------------------------------------

    #[test]
    fn test_compute_min_timestamp_combines_baseline_and_interval() {
        let now = SystemTime::now();
        let baseline = now - Duration::from_secs(60);

        // No interval, no baseline -> no header.
        assert_eq!(
            compute_min_timestamp(&FreshnessState::default(), None, now),
            None
        );

        // Baseline only -> baseline.
        let state = FreshnessState {
            min_version: None,
            checkout_baseline: Some(baseline),
            min_read_version: None,
            ..FreshnessState::default()
        };
        assert_eq!(compute_min_timestamp(&state, None, now), Some(baseline));

        // ZERO interval, no baseline -> now.
        assert_eq!(
            compute_min_timestamp(&FreshnessState::default(), Some(Duration::ZERO), now),
            Some(now)
        );

        // Positive interval, no baseline -> now - interval.
        assert_eq!(
            compute_min_timestamp(
                &FreshnessState::default(),
                Some(Duration::from_secs(10)),
                now
            ),
            Some(now - Duration::from_secs(10))
        );

        // Both: pick the more-recent (i.e. tighter) constraint.
        // baseline = now-60, now-interval = now-10. now-10 is newer.
        let state = FreshnessState {
            min_version: None,
            checkout_baseline: Some(baseline),
            min_read_version: None,
            ..FreshnessState::default()
        };
        assert_eq!(
            compute_min_timestamp(&state, Some(Duration::from_secs(10)), now),
            Some(now - Duration::from_secs(10))
        );

        // Both, baseline newer: pick baseline.
        let recent_baseline = now - Duration::from_secs(5);
        let state = FreshnessState {
            min_version: None,
            checkout_baseline: Some(recent_baseline),
            min_read_version: None,
            ..FreshnessState::default()
        };
        assert_eq!(
            compute_min_timestamp(&state, Some(Duration::from_secs(60)), now),
            Some(recent_baseline)
        );
    }

    #[test]
    fn test_compute_min_timestamp_stops_at_unix_epoch() {
        let now = SystemTime::now();
        let since_epoch = now
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("wall clock must be after UNIX_EPOCH");
        let baseline = now - Duration::from_secs(60);

        // Exact epoch boundary is still representable.
        assert_eq!(
            compute_min_timestamp(&FreshnessState::default(), Some(since_epoch), now),
            Some(SystemTime::UNIX_EPOCH)
        );

        let state_with_baseline = FreshnessState {
            checkout_baseline: Some(baseline),
            ..FreshnessState::default()
        };
        assert_eq!(
            compute_min_timestamp(&state_with_baseline, Some(since_epoch), now),
            Some(baseline)
        );

        // Intervals exceeding time since UNIX_EPOCH (including Duration::MAX) must not
        // underflow into strong consistency (`Some(now)`) or produce pre-epoch timestamps.
        for interval in [
            since_epoch + Duration::from_secs(1),
            Duration::from_secs(10_000_000_000_000),
            Duration::MAX,
        ] {
            assert_eq!(
                compute_min_timestamp(&FreshnessState::default(), Some(interval), now),
                None,
                "interval {interval:?} should produce no floor without baseline"
            );
            assert_eq!(
                compute_min_timestamp(&state_with_baseline, Some(interval), now),
                Some(baseline),
                "interval {interval:?} should preserve only baseline"
            );
        }
    }

    #[test]
    fn test_freshness_headers_apply_omits_unrepresentable_timestamps() {
        let client = reqwest::Client::new();

        // Valid post-epoch timestamp emits header.
        let valid = FreshnessHeaders {
            min_timestamp: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000)),
            ..FreshnessHeaders::default()
        };
        let req = valid
            .apply(client.get("http://localhost/test"))
            .build()
            .unwrap();
        assert!(req.headers().contains_key(MIN_TIMESTAMP_HEADER));

        // Pre-epoch timestamps (including values outside Chrono's range on Unix) must not
        // panic and must omit the header.
        for delta in [
            Duration::from_secs(1),
            Duration::from_secs(10_000_000_000_000),
        ] {
            if let Some(pre_epoch) = SystemTime::UNIX_EPOCH.checked_sub(delta) {
                let headers = FreshnessHeaders {
                    min_timestamp: Some(pre_epoch),
                    ..FreshnessHeaders::default()
                };
                let req = headers
                    .apply(client.get("http://localhost/test"))
                    .build()
                    .unwrap();
                assert!(!req.headers().contains_key(MIN_TIMESTAMP_HEADER));
            }
        }

        // Far-future timestamps outside Chrono's DateTime range must also omit cleanly.
        if let Some(far_future) =
            SystemTime::UNIX_EPOCH.checked_add(Duration::from_secs(i64::MAX as u64))
        {
            let headers = FreshnessHeaders {
                min_timestamp: Some(far_future),
                ..FreshnessHeaders::default()
            };
            let req = headers
                .apply(client.get("http://localhost/test"))
                .build()
                .unwrap();
            assert!(!req.headers().contains_key(MIN_TIMESTAMP_HEADER));
        }
    }

    /// Allowed slop when comparing a header timestamp against a locally
    /// captured wall-clock bound. Tests run fast enough that 1s is plenty.
    const FRESHNESS_TOLERANCE: Duration = Duration::from_secs(1);

    fn capturing_handler<F>(
        body_for: F,
    ) -> (
        impl Fn(reqwest::Request) -> http::Response<String> + Clone + Send + Sync + 'static,
        Arc<std::sync::Mutex<Option<http::HeaderMap>>>,
    )
    where
        F: Fn(&str) -> String + Clone + Send + Sync + 'static,
    {
        let captured = Arc::new(std::sync::Mutex::new(None));
        let captured_c = captured.clone();
        let handler = move |request: reqwest::Request| {
            *captured_c.lock().unwrap() = Some(request.headers().clone());
            let path = request.url().path().to_string();
            http::Response::builder()
                .status(200)
                .body(body_for(&path))
                .unwrap()
        };
        (handler, captured)
    }

    fn parse_min_timestamp(headers: &http::HeaderMap) -> SystemTime {
        let value = headers
            .get("x-lancedb-min-timestamp")
            .expect("expected x-lancedb-min-timestamp header")
            .to_str()
            .unwrap();
        chrono::DateTime::parse_from_rfc3339(value)
            .unwrap()
            .with_timezone(&chrono::Utc)
            .into()
    }

    #[tokio::test]
    async fn test_freshness_default_sends_no_headers() {
        let (handler, captured) = capturing_handler(|_| "42".to_string());
        let table = Table::new_with_handler("my_table", handler);

        let _ = table.count_rows(None).await.unwrap();

        let headers = captured.lock().unwrap().clone().unwrap();
        assert!(!headers.contains_key("x-lancedb-min-timestamp"));
        assert!(!headers.contains_key("x-lancedb-min-version"));
    }

    #[tokio::test]
    async fn test_freshness_zero_interval_sends_now() {
        let (handler, captured) = capturing_handler(|_| "42".to_string());
        let table =
            Table::new_with_handler_and_interval("my_table", handler, Some(Duration::from_secs(0)));

        let before = SystemTime::now();
        table.count_rows(None).await.unwrap();
        let after = SystemTime::now();

        let headers = captured.lock().unwrap().clone().unwrap();
        let sent = parse_min_timestamp(&headers);
        assert!(
            sent >= before - FRESHNESS_TOLERANCE && sent <= after + FRESHNESS_TOLERANCE,
            "expected timestamp roughly equal to wall clock"
        );
        assert!(!headers.contains_key("x-lancedb-min-version"));
    }

    #[tokio::test]
    async fn test_checkout_disables_read_consistency_interval() {
        let (handler, captured) = capturing_handler(|path| match path {
            "/v1/table/my_table/describe/" => r#"{"version":5,"schema":{"fields":[]}}"#.to_string(),
            "/v1/table/my_table/count_rows/" => "42".to_string(),
            _ => panic!("unexpected path: {}", path),
        });
        let table =
            Table::new_with_handler_and_interval("my_table", handler, Some(Duration::from_secs(0)));

        table.checkout(5).await.unwrap();
        table.count_rows(None).await.unwrap();

        let headers = captured.lock().unwrap().clone().unwrap();
        assert!(!headers.contains_key("x-lancedb-min-timestamp"));
        assert!(!headers.contains_key("x-lancedb-min-version"));
        assert!(!headers.contains_key("x-lancedb-min-read-version"));
    }

    #[tokio::test]
    async fn test_read_snapshot_keeps_selector_and_freshness_generation_bound() {
        let table = RemoteTable::new_mock_with_consistency_interval(
            "my_table".to_string(),
            |_| {
                http::Response::builder()
                    .status(200)
                    .body(r#"{"version":5,"schema":{"fields":[]}}"#.to_string())
                    .unwrap()
            },
            Some(Duration::ZERO),
        );

        let latest = table.snapshot_read_state().await;
        table.checkout(5).await.unwrap();

        let latest_request = latest
            .freshness
            .apply(
                table
                    .client
                    .post("/v1/table/my_table/count_rows/")
                    .json(&serde_json::json!({ "version": latest.version })),
            )
            .build()
            .unwrap();
        assert!(request_body_json(&latest_request)["version"].is_null());
        assert!(latest_request.headers().contains_key(MIN_TIMESTAMP_HEADER));

        let pinned = table.snapshot_read_state().await;
        let pinned_request = pinned
            .freshness
            .apply(
                table
                    .client
                    .post("/v1/table/my_table/count_rows/")
                    .json(&serde_json::json!({ "version": pinned.version })),
            )
            .build()
            .unwrap();
        assert_eq!(request_body_json(&pinned_request)["version"], 5);
        assert!(!pinned_request.headers().contains_key(MIN_TIMESTAMP_HEADER));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_cancelled_checkout_keeps_latest_freshness_enabled() {
        let (described_tx, described_rx) = std::sync::mpsc::channel::<()>();
        let table = Arc::new(RemoteTable::new_mock_with_consistency_interval(
            "my_table".to_string(),
            move |_| {
                described_tx.send(()).unwrap();
                http::Response::builder()
                    .status(200)
                    .body(r#"{"version":5,"schema":{"fields":[]}}"#.to_string())
                    .unwrap()
            },
            Some(Duration::from_secs(0)),
        ));

        let version_guard = table.version.write().await;
        let checkout = tokio::spawn({
            let table = table.clone();
            async move { table.checkout(5).await }
        });
        tokio::task::spawn_blocking(move || {
            described_rx.recv_timeout(Duration::from_secs(10)).unwrap()
        })
        .await
        .unwrap();
        for _ in 0..100 {
            if table.freshness.lock().unwrap().pinned {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(!checkout.is_finished());

        checkout.abort();
        assert!(checkout.await.unwrap_err().is_cancelled());
        drop(version_guard);

        assert_eq!(*table.version.read().await, None);
        assert!(table.snapshot_freshness_headers().min_timestamp.is_some());
    }

    #[tokio::test]
    async fn test_freshness_positive_interval_sends_now_minus_interval() {
        let (handler, captured) = capturing_handler(|_| "42".to_string());
        let interval = Duration::from_secs(30);
        let table = Table::new_with_handler_and_interval("my_table", handler, Some(interval));

        let before = SystemTime::now();
        table.count_rows(None).await.unwrap();
        let after = SystemTime::now();

        let headers = captured.lock().unwrap().clone().unwrap();
        let sent = parse_min_timestamp(&headers);
        assert!(
            sent >= before - interval - FRESHNESS_TOLERANCE
                && sent <= after - interval + FRESHNESS_TOLERANCE,
            "expected timestamp roughly equal to now - interval"
        );
    }

    #[tokio::test]
    async fn test_freshness_checkout_latest_sets_baseline() {
        let (handler, captured) = capturing_handler(|path| match path {
            "/v1/table/my_table/count_rows/" => "42".to_string(),
            _ => panic!("unexpected path: {}", path),
        });
        // No interval — only the baseline should drive the timestamp.
        let table = Table::new_with_handler_and_interval("my_table", handler, None);

        let before_checkout = SystemTime::now();
        table.checkout_latest().await.unwrap();
        let after_checkout = SystemTime::now();

        table.count_rows(None).await.unwrap();

        let headers = captured.lock().unwrap().clone().unwrap();
        let sent = parse_min_timestamp(&headers);
        assert!(
            sent >= before_checkout - FRESHNESS_TOLERANCE
                && sent <= after_checkout + FRESHNESS_TOLERANCE,
            "expected timestamp captured at checkout_latest() time"
        );
        assert!(!headers.contains_key("x-lancedb-min-version"));
    }

    #[tokio::test]
    async fn test_freshness_min_version_tracked_after_write() {
        let (handler, captured) = capturing_handler(|path| match path {
            "/v1/table/my_table/update/" => r#"{"rows_updated":1,"version":7}"#.to_string(),
            "/v1/table/my_table/count_rows/" => "42".to_string(),
            _ => panic!("unexpected path: {}", path),
        });
        let table = Table::new_with_handler("my_table", handler);

        let _ = table.update().column("a", "a + 1").execute().await.unwrap();
        // Update headers also pass through captured; reset by reading after.
        table.count_rows(None).await.unwrap();

        let headers = captured.lock().unwrap().clone().unwrap();
        assert_eq!(
            headers
                .get("x-lancedb-min-version")
                .unwrap()
                .to_str()
                .unwrap(),
            "7"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_inflight_write_result_cannot_cross_checkout_generation() {
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let arrived_tx = Arc::new(std::sync::Mutex::new(arrived_tx));
        let count_headers = Arc::new(std::sync::Mutex::new(None));
        let captured = count_headers.clone();
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/update/" => {
                    arrived_tx.lock().unwrap().send(()).unwrap();
                    release_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(10))
                        .unwrap();
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"rows_updated":1,"version":100}"#.to_string())
                        .unwrap()
                }
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"version":5,"schema":{"fields":[]}}"#.to_string())
                    .unwrap(),
                "/v1/table/my_table/count_rows/" => {
                    *captured.lock().unwrap() = Some(request.headers().clone());
                    http::Response::builder()
                        .status(200)
                        .body("1".to_string())
                        .unwrap()
                }
                path => panic!("unexpected path: {path}"),
            });

        let update = tokio::spawn({
            let table = table.clone();
            async move { table.update().column("a", "a + 1").execute().await }
        });
        tokio::task::spawn_blocking(move || {
            arrived_rx.recv_timeout(Duration::from_secs(10)).unwrap()
        })
        .await
        .unwrap();
        table.checkout(5).await.unwrap();
        release_tx.send(()).unwrap();
        update.await.unwrap().unwrap();
        table.count_rows(None).await.unwrap();

        let headers = count_headers.lock().unwrap();
        let headers = headers.as_ref().unwrap();
        assert!(!headers.contains_key("x-lancedb-min-version"));
        assert!(!headers.contains_key("x-lancedb-min-read-version"));
    }

    /// A handler that records every request's headers and answers each read with
    /// an `x-lancedb-version` response header taken from `versions` (by call
    /// index, saturating at the last entry). An empty string means "no header".
    fn read_version_handler(
        versions: &'static [&'static str],
    ) -> (
        impl Fn(reqwest::Request) -> http::Response<String> + Clone + Send + Sync + 'static,
        Arc<std::sync::Mutex<Vec<http::HeaderMap>>>,
    ) {
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let requests_c = requests.clone();
        let call = Arc::new(AtomicUsize::new(0));
        let handler = move |request: reqwest::Request| {
            requests_c.lock().unwrap().push(request.headers().clone());
            let i = call.fetch_add(1, Ordering::SeqCst).min(versions.len() - 1);
            let mut builder = http::Response::builder().status(200);
            if !versions[i].is_empty() {
                builder = builder.header("x-lancedb-version", versions[i]);
            }
            builder.body("42".to_string()).unwrap()
        };
        (handler, requests)
    }

    #[tokio::test]
    async fn test_read_version_watermark_tracked_and_sent() {
        let (handler, requests) = read_version_handler(&["100", "100"]);
        let table = Table::new_with_handler("my_table", handler);

        // First read has no watermark yet; the response advertises version 100,
        // so the second read must floor the server at 100.
        table.count_rows(None).await.unwrap();
        table.count_rows(None).await.unwrap();

        let reqs = requests.lock().unwrap();
        assert!(!reqs[0].contains_key("x-lancedb-min-read-version"));
        assert_eq!(
            reqs[1]
                .get("x-lancedb-min-read-version")
                .unwrap()
                .to_str()
                .unwrap(),
            "100"
        );
    }

    #[tokio::test]
    async fn test_schema_response_advances_read_watermark() {
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = requests.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            captured
                .lock()
                .unwrap()
                .push((request.url().path().to_string(), request.headers().clone()));
            match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .header("x-lancedb-version", "100")
                    .body(r#"{"version":100,"schema":{"fields":[]}}"#.to_string())
                    .unwrap(),
                "/v1/table/my_table/count_rows/" => http::Response::builder()
                    .status(200)
                    .body("42".to_string())
                    .unwrap(),
                path => panic!("unexpected path: {path}"),
            }
        });

        table.schema().await.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 42);

        let requests = requests.lock().unwrap();
        let count_headers = &requests[1].1;
        assert_eq!(
            count_headers
                .get("x-lancedb-min-read-version")
                .and_then(|value| value.to_str().ok()),
            Some("100")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_inflight_schema_response_cannot_cross_checkout_generation() {
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let arrived_tx = Arc::new(std::sync::Mutex::new(arrived_tx));
        let count_headers = Arc::new(std::sync::Mutex::new(None));
        let captured = count_headers.clone();
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    let body = request_body_json(&request);
                    if body["version"].is_null() {
                        arrived_tx.lock().unwrap().send(()).unwrap();
                        release_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(10))
                            .unwrap();
                        http::Response::builder()
                            .status(200)
                            .header("x-lancedb-version", "100")
                            .body(r#"{"version":100,"schema":{"fields":[]}}"#.to_string())
                            .unwrap()
                    } else {
                        http::Response::builder()
                            .status(200)
                            .body(r#"{"version":5,"schema":{"fields":[]}}"#.to_string())
                            .unwrap()
                    }
                }
                "/v1/table/my_table/count_rows/" => {
                    *captured.lock().unwrap() = Some(request.headers().clone());
                    http::Response::builder()
                        .status(200)
                        .body("1".to_string())
                        .unwrap()
                }
                path => panic!("unexpected path: {path}"),
            });

        let schema = tokio::spawn({
            let table = table.clone();
            async move { table.schema().await }
        });
        tokio::task::spawn_blocking(move || {
            arrived_rx.recv_timeout(Duration::from_secs(10)).unwrap()
        })
        .await
        .unwrap();
        table.checkout(5).await.unwrap();
        release_tx.send(()).unwrap();
        schema.await.unwrap().unwrap();
        table.count_rows(None).await.unwrap();

        assert!(
            !count_headers
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .contains_key("x-lancedb-min-read-version")
        );
    }

    #[tokio::test]
    async fn test_streaming_write_uses_and_advances_read_watermark() {
        let data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let describe_body = serde_json::to_string(&json!({
            "version": 7,
            "schema": JsonSchema::try_from(data.schema().as_ref()).unwrap(),
        }))
        .unwrap();
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = requests.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            captured
                .lock()
                .unwrap()
                .push((request.url().path().to_string(), request.headers().clone()));
            match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_body.clone())
                    .unwrap(),
                "/v1/table/my_table/insert/" => http::Response::builder()
                    .status(200)
                    .header("x-lancedb-version", "8")
                    .body(r#"{"version":8}"#.to_string())
                    .unwrap(),
                "/v1/table/my_table/count_rows/" => http::Response::builder()
                    .status(200)
                    .body("3".to_string())
                    .unwrap(),
                path => panic!("unexpected path: {path}"),
            }
        });

        assert_eq!(table.add(data).execute().await.unwrap().version, 8);
        assert_eq!(table.count_rows(None).await.unwrap(), 3);

        let requests = requests.lock().unwrap();
        let insert_headers = &requests[1].1;
        assert_eq!(
            insert_headers
                .get("x-lancedb-min-read-version")
                .and_then(|value| value.to_str().ok()),
            Some("7")
        );
        let count_headers = &requests[2].1;
        assert_eq!(
            count_headers
                .get("x-lancedb-min-read-version")
                .and_then(|value| value.to_str().ok()),
            Some("8")
        );
    }

    #[tokio::test]
    async fn test_read_version_watermark_keeps_max() {
        // Server reports 100 then a stale 50; the watermark must not regress.
        let (handler, requests) = read_version_handler(&["100", "50", "50"]);
        let table = Table::new_with_handler("my_table", handler);

        table.count_rows(None).await.unwrap();
        table.count_rows(None).await.unwrap();
        table.count_rows(None).await.unwrap();

        let reqs = requests.lock().unwrap();
        assert_eq!(
            reqs[2]
                .get("x-lancedb-min-read-version")
                .unwrap()
                .to_str()
                .unwrap(),
            "100"
        );
    }

    #[tokio::test]
    async fn test_read_version_absent_header_no_watermark() {
        // An old server that doesn't return the version header leaves the
        // watermark unset, preserving backward compatibility.
        let (handler, requests) = read_version_handler(&[""]);
        let table = Table::new_with_handler("my_table", handler);

        table.count_rows(None).await.unwrap();
        table.count_rows(None).await.unwrap();

        let reqs = requests.lock().unwrap();
        assert!(!reqs[1].contains_key("x-lancedb-min-read-version"));
    }

    #[tokio::test]
    async fn test_read_version_watermark_reset_on_checkout_latest() {
        let (handler, requests) = read_version_handler(&["100", "100"]);
        let table = Table::new_with_handler("my_table", handler);

        table.count_rows(None).await.unwrap();
        table.checkout_latest().await.unwrap();
        table.count_rows(None).await.unwrap();

        // The read after checkout_latest starts from a clean slate.
        let reqs = requests.lock().unwrap();
        assert!(
            !reqs
                .last()
                .unwrap()
                .contains_key("x-lancedb-min-read-version")
        );
    }

    /// Like `capturing_handler`, but keeps a per-path snapshot of the headers
    /// from every request so tests can assert on a specific endpoint.
    #[allow(clippy::type_complexity)]
    fn path_capturing_handler<F>(
        body_for: F,
    ) -> (
        impl Fn(reqwest::Request) -> http::Response<String> + Clone + Send + Sync + 'static,
        Arc<std::sync::Mutex<HashMap<String, http::HeaderMap>>>,
    )
    where
        F: Fn(&str) -> String + Clone + Send + Sync + 'static,
    {
        let captured: Arc<std::sync::Mutex<HashMap<String, http::HeaderMap>>> =
            Arc::new(std::sync::Mutex::new(HashMap::new()));
        let captured_c = captured.clone();
        let handler = move |request: reqwest::Request| {
            let path = request.url().path().to_string();
            captured_c
                .lock()
                .unwrap()
                .insert(path.clone(), request.headers().clone());
            http::Response::builder()
                .status(200)
                .body(body_for(&path))
                .unwrap()
        };
        (handler, captured)
    }

    #[tokio::test]
    async fn test_freshness_checkout_validation_sends_no_min_version() {
        // After a write bumps min_version, calling checkout(v) must not let
        // that stale header ride along on the validating /describe/ request.
        let (handler, captured) = path_capturing_handler(|path| match path {
            "/v1/table/my_table/update/" => r#"{"rows_updated":1,"version":7}"#.to_string(),
            "/v1/table/my_table/describe/" => r#"{"version":5,"schema":{"fields":[]}}"#.to_string(),
            _ => panic!("unexpected path: {}", path),
        });
        let table = Table::new_with_handler("my_table", handler);

        table.update().column("a", "a + 1").execute().await.unwrap();
        table.checkout(5).await.unwrap();

        let captured = captured.lock().unwrap();
        let describe_headers = captured
            .get("/v1/table/my_table/describe/")
            .expect("describe should have been called by checkout(v)");
        assert!(
            !describe_headers.contains_key("x-lancedb-min-version"),
            "checkout(v) describe must not carry stale min_version",
        );
        assert!(!describe_headers.contains_key("x-lancedb-min-timestamp"));
    }

    #[tokio::test]
    async fn test_freshness_checkout_tag_validation_sends_no_min_version() {
        // Neither the tag lookup nor the version validation should pick up a
        // stale min_version from a prior write.
        let (handler, captured) = path_capturing_handler(|path| match path {
            "/v1/table/my_table/update/" => r#"{"rows_updated":1,"version":7}"#.to_string(),
            "/v1/table/my_table/tags/version/" => r#"{"version":5}"#.to_string(),
            "/v1/table/my_table/describe/" => r#"{"version":5,"schema":{"fields":[]}}"#.to_string(),
            _ => panic!("unexpected path: {}", path),
        });
        let table = Table::new_with_handler("my_table", handler);

        table.update().column("a", "a + 1").execute().await.unwrap();
        table.checkout_tag("v_initial").await.unwrap();

        let captured = captured.lock().unwrap();
        for path in [
            "/v1/table/my_table/tags/version/",
            "/v1/table/my_table/describe/",
        ] {
            let headers = captured
                .get(path)
                .expect("checkout_tag should call endpoint");
            assert!(
                !headers.contains_key("x-lancedb-min-version"),
                "{path} must not carry stale min_version",
            );
            assert!(!headers.contains_key("x-lancedb-min-timestamp"));
            assert!(!headers.contains_key("x-lancedb-min-read-version"));
        }
    }

    #[tokio::test]
    async fn test_freshness_checkout_clears_min_version() {
        let (handler, captured) = capturing_handler(|path| match path {
            "/v1/table/my_table/update/" => r#"{"rows_updated":1,"version":7}"#.to_string(),
            // checkout(5) needs to describe version 5 first
            "/v1/table/my_table/describe/" => r#"{"version":5,"schema":{"fields":[]}}"#.to_string(),
            "/v1/table/my_table/count_rows/" => "42".to_string(),
            _ => panic!("unexpected path: {}", path),
        });
        let table = Table::new_with_handler("my_table", handler);

        table.update().column("a", "a + 1").execute().await.unwrap();
        table.checkout(5).await.unwrap();
        table.count_rows(None).await.unwrap();

        let headers = captured.lock().unwrap().clone().unwrap();
        assert!(!headers.contains_key("x-lancedb-min-version"));
        assert!(!headers.contains_key("x-lancedb-min-timestamp"));
    }

    #[tokio::test]
    async fn test_update_field_metadata() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(
                request.url().path(),
                "/v1/table/my_table/update_field_metadata/"
            );
            http::Response::builder()
                .status(200)
                .body(r#"{"version": 7, "fields": {"category": {"unit": "label"}}}"#)
                .unwrap()
        });

        let result = table
            .update_field_metadata(&[FieldMetadataUpdate::new("category").set("unit", "label")])
            .await
            .unwrap();
        assert_eq!(result.version, 7);
    }

    /// The unenforced primary key is field metadata, so the remote table
    /// installs it through the `update_field_metadata` endpoint.
    #[tokio::test]
    async fn test_set_unenforced_primary_key() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    let schema = Schema::new(vec![
                        Field::new("id", DataType::Int64, false),
                        Field::new("name", DataType::Utf8, true),
                    ]);
                    http::Response::builder()
                        .status(200)
                        .body(describe_response(&schema))
                        .unwrap()
                }
                "/v1/table/my_table/update_field_metadata/" => {
                    let body = request_body_json(&request);
                    assert_eq!(body["updates"].as_array().unwrap().len(), 1);
                    let update = &body["updates"][0];
                    assert_eq!(update["path"], "id");
                    assert_eq!(update["replace"], json!(false));
                    assert_eq!(
                        update["metadata"]["lance-schema:unenforced-primary-key:position"],
                        "1"
                    );
                    assert_eq!(
                        update["metadata"]["lance-schema:unenforced-primary-key"],
                        json!(null)
                    );
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 3, "fields": {}}"#.to_string())
                        .unwrap()
                }
                path => panic!("Unexpected path: {}", path),
            }
        });

        table.set_unenforced_primary_key(["id"]).await.unwrap();
    }

    /// Requests the native table rejects are rejected here too, before any
    /// write reaches the server.
    #[tokio::test]
    async fn test_set_unenforced_primary_key_rejects_invalid_requests() {
        let table = Table::new_with_handler("my_table", |request| match request.url().path() {
            "/v1/table/my_table/describe/" => {
                let schema = Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("score", DataType::Float32, true),
                ]);
                http::Response::builder()
                    .status(200)
                    .body(describe_response(&schema))
                    .unwrap()
            }
            path => panic!("Unexpected path: {}", path),
        });

        for columns in [
            vec![],
            vec!["id", "score"],
            vec!["nonexistent"],
            vec!["score"],
        ] {
            let err = table
                .set_unenforced_primary_key(columns.clone())
                .await
                .unwrap_err();
            assert!(
                matches!(err, Error::InvalidInput { .. }),
                "unexpected error for {:?}: {:?}",
                columns,
                err
            );
        }
    }

    /// The key is immutable once set, and the schema the server already
    /// reports is enough to say so.
    #[tokio::test]
    async fn test_set_unenforced_primary_key_already_set() {
        let table = Table::new_with_handler("my_table", |request| match request.url().path() {
            "/v1/table/my_table/describe/" => {
                let schema = Schema::new(vec![
                    Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
                        "lance-schema:unenforced-primary-key:position".to_string(),
                        "1".to_string(),
                    )])),
                    Field::new("name", DataType::Utf8, false),
                ]);
                http::Response::builder()
                    .status(200)
                    .body(describe_response(&schema))
                    .unwrap()
            }
            path => panic!("Unexpected path: {}", path),
        });

        for column in ["name", "id"] {
            let err = table
                .set_unenforced_primary_key([column])
                .await
                .unwrap_err();
            assert!(
                err.to_string().contains("already set"),
                "unexpected error: {:?}",
                err
            );
        }
    }

    // ----- Branch support -----

    /// Parse a request's in-memory JSON body. Only valid for JSON-body ops
    /// (not Arrow-stream inserts, whose body is a stream).
    fn request_body_json(request: &reqwest::Request) -> serde_json::Value {
        let bytes = request
            .body()
            .expect("request has a body")
            .as_bytes()
            .expect("body is in-memory");
        serde_json::from_slice(bytes).expect("body is valid JSON")
    }

    #[tokio::test]
    async fn test_create_branch_default_source() {
        use lance::dataset::refs::Ref;
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/branches/create/");
            let body = request_body_json(&request);
            assert_eq!(body["name"], "exp");
            assert!(
                body.get("from_branch").is_none(),
                "a main source omits from_branch"
            );
            assert!(
                body.get("from_version").is_none(),
                "a latest source omits from_version"
            );
            http::Response::builder().status(200).body("{}").unwrap()
        });
        let branch = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap();
        assert_eq!(branch.current_branch(), Some("exp".to_string()));
        assert_eq!(table.current_branch(), None);
    }

    #[tokio::test]
    async fn test_create_branch_from_branch_and_version() {
        use lance::dataset::refs::Ref;
        let table = Table::new_with_handler("my_table", |request| {
            let body = request_body_json(&request);
            assert_eq!(body["name"], "exp");
            assert_eq!(body["from_branch"], "base");
            assert_eq!(body["from_version"], 3);
            http::Response::builder().status(200).body("{}").unwrap()
        });
        table
            .create_branch("exp", Ref::Version(Some("base".into()), Some(3)))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_create_branch_from_main_normalizes_to_none() {
        use lance::dataset::refs::Ref;
        let table = Table::new_with_handler("my_table", |request| {
            let body = request_body_json(&request);
            assert!(
                body.get("from_branch").is_none(),
                "\"main\" normalizes to an absent from_branch"
            );
            assert_eq!(body["from_version"], 7);
            http::Response::builder().status(200).body("{}").unwrap()
        });
        table
            .create_branch("exp", Ref::Version(Some("main".into()), Some(7)))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_create_branch_from_version_number_on_main() {
        use lance::dataset::refs::Ref;
        // A bare version number on a main handle resolves to (main, version).
        let table = Table::new_with_handler("my_table", |request| {
            let body = request_body_json(&request);
            assert!(body.get("from_branch").is_none());
            assert_eq!(body["from_version"], 5);
            http::Response::builder().status(200).body("{}").unwrap()
        });
        table
            .create_branch("exp", Ref::VersionNumber(5))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_create_branch_from_tag_resolves_via_tags_endpoint() {
        use lance::dataset::refs::Ref;
        // A tag source has no from_tag in the create contract; it is resolved to
        // its (branch, version) via the tags/version endpoint first.
        let table = Table::new_with_handler("my_table", |request| match request.url().path() {
            "/v1/table/my_table/tags/version/" => {
                assert_eq!(request_body_json(&request)["tag"], "t");
                http::Response::builder()
                    .status(200)
                    .body(r#"{"version":3,"branch":"base"}"#.to_string())
                    .unwrap()
            }
            "/v1/table/my_table/branches/create/" => {
                let body = request_body_json(&request);
                assert_eq!(body["name"], "exp");
                assert_eq!(body["from_branch"], "base");
                assert_eq!(body["from_version"], 3);
                http::Response::builder()
                    .status(200)
                    .body("{}".to_string())
                    .unwrap()
            }
            path => panic!("unexpected request path: {path}"),
        });
        table
            .create_branch("exp", Ref::Tag("t".into()))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_create_branch_from_tag_on_main_normalizes() {
        use lance::dataset::refs::Ref;
        // A tag resolving to the main branch collapses from_branch to absent.
        let table = Table::new_with_handler("my_table", |request| match request.url().path() {
            "/v1/table/my_table/tags/version/" => http::Response::builder()
                .status(200)
                .body(r#"{"version":4,"branch":"main"}"#.to_string())
                .unwrap(),
            "/v1/table/my_table/branches/create/" => {
                let body = request_body_json(&request);
                assert!(
                    body.get("from_branch").is_none(),
                    "a resolved \"main\" normalizes to an absent from_branch"
                );
                assert_eq!(body["from_version"], 4);
                http::Response::builder()
                    .status(200)
                    .body("{}".to_string())
                    .unwrap()
            }
            path => panic!("unexpected request path: {path}"),
        });
        table
            .create_branch("exp", Ref::Tag("t".into()))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_create_branch_invalid_request_maps_to_invalid_input() {
        use lance::dataset::refs::Ref;
        let table = Table::new_with_handler("my_table", |_| {
            http::Response::builder()
                .status(400)
                .body("unsafe branch name")
                .unwrap()
        });
        let err = table
            .create_branch("../evil", Ref::Version(None, None))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn test_create_branch_conflict_maps_to_already_exists() {
        use lance::dataset::refs::Ref;
        let table = Table::new_with_handler("my_table", |_| {
            http::Response::builder()
                .status(409)
                .body("branch already exists")
                .unwrap()
        });
        let err = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::TableAlreadyExists { .. }),
            "409 should map to AlreadyExists, got {err:?}"
        );
    }

    #[tokio::test]
    async fn test_materialized_view_requires_sql() {
        let table = Table::new_with_handler("my_table", |request| -> http::Response<String> {
            panic!("unexpected REST request: {}", request.url().path())
        });
        let error = table
            .base_table()
            .materialized_view_info()
            .await
            .unwrap_err();
        assert!(error.to_string().contains("SQL is unavailable"));
    }

    #[tokio::test]
    async fn test_optimize_requires_sql() {
        let table = Table::new_with_handler("my_table", |request| -> http::Response<String> {
            panic!("unexpected REST request: {}", request.url().path())
        });
        let error = table
            .optimize(OptimizeAction::Compact {
                options: crate::table::optimize::CompactionOptions::default(),
                remap_options: None,
            })
            .await
            .unwrap_err();
        assert!(error.to_string().contains("SQL is unavailable"));
    }

    #[tokio::test]
    async fn test_optimize_rejects_custom_remap_options() {
        let table = Table::new_with_handler("my_table", move |_| -> http::Response<String> {
            panic!("a custom remap strategy must be rejected before any request is sent")
        });

        let error = table
            .optimize(OptimizeAction::Compact {
                options: crate::table::optimize::CompactionOptions::default(),
                remap_options: Some(Arc::new(lance::dataset::optimize::IgnoreRemap::default())),
            })
            .await
            .unwrap_err();

        assert!(matches!(error, Error::NotSupported { .. }));
        assert!(error.to_string().contains("remap"));
    }

    #[tokio::test]
    async fn test_optimize_rejects_unsupported_compaction_options() {
        let table = Table::new_with_handler("my_table", move |_| -> http::Response<String> {
            panic!("custom compaction options must be rejected before any request is sent")
        });

        let error = table
            .optimize(OptimizeAction::Compact {
                options: crate::table::optimize::CompactionOptions {
                    target_rows_per_fragment: 17,
                    max_source_bytes: Some(1024),
                    ..Default::default()
                },
                remap_options: None,
            })
            .await
            .unwrap_err();

        assert!(matches!(error, Error::NotSupported { .. }));
        assert!(error.to_string().contains("CompactionOptions"));
    }

    #[tokio::test]
    async fn test_optimize_rejects_all_prune_and_index() {
        for action in [
            OptimizeAction::All,
            OptimizeAction::Prune {
                older_than: None,
                delete_unverified: None,
                error_if_tagged_old_versions: None,
            },
            OptimizeAction::Index(Default::default()),
        ] {
            let table = Table::new_with_handler("my_table", move |_| -> http::Response<String> {
                panic!(
                    "an unsupported remote optimize action must be rejected before any request is sent"
                )
            });

            let error = table.optimize(action).await.unwrap_err();
            assert!(matches!(error, Error::NotSupported { .. }));
        }
    }

    #[tokio::test]
    async fn test_optimize_on_a_branch_requires_sql() {
        use lance::dataset::refs::Ref;
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/branches/create/" => http::Response::builder()
                    .status(200)
                    .body(b"{}".to_vec())
                    .unwrap(),
                path => panic!("unexpected request on a branch-scoped optimize call: {path}"),
            });

        let branch = table
            .create_branch("dev", Ref::Version(None, None))
            .await
            .unwrap();

        // No SQL client is wired to this REST-only mock, so the branch-scoped
        // handle hits the same "SQL is unavailable" check `optimize` runs for
        // main -- it does not reject the branch itself, and it does not send
        // a REST request (see `test_optimize_requires_sql`).
        let error = branch
            .optimize(OptimizeAction::Compact {
                options: crate::table::optimize::CompactionOptions::default(),
                remap_options: None,
            })
            .await
            .unwrap_err();

        assert!(error.to_string().contains("SQL is unavailable"));
    }

    #[tokio::test]
    async fn test_create_branch_empty_name_rejected_client_side() {
        use lance::dataset::refs::Ref;
        // The empty name is rejected before any request is sent.
        let table = Table::new_with_handler("my_table", |request| -> http::Response<String> {
            panic!("unexpected request: {}", request.url().path())
        });
        let err = table
            .create_branch("", Ref::Version(None, None))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn test_list_branches() {
        use lance::dataset::refs::BranchIdentifier;
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/branches/list/");
            // A branch forked off main: the server omits `parentBranch` entirely
            // (skip_serializing_if), not `null`, so this mirrors the real wire.
            http::Response::builder()
                .status(200)
                .body(
                    r#"{"branches":{"exp":{"parentVersion":2,"createAt":1234,"manifestSize":4096}}}"#,
                )
                .unwrap()
        });
        let branches = table.list_branches().await.unwrap();
        let exp = branches.get("exp").expect("exp present");
        assert_eq!(exp.parent_version, 2);
        assert_eq!(exp.create_at, 1234);
        assert_eq!(exp.manifest_size, 4096);
        assert_eq!(exp.parent_branch, None);
        assert!(exp.metadata.is_empty());
        // The server omits the internal lineage token; it defaults to the sentinel.
        assert_eq!(
            exp.identifier,
            BranchIdentifier::missing_identifier_sentinel()
        );
    }

    #[tokio::test]
    async fn test_main_only_metadata_is_unfenced_from_branch_timeline() {
        let requests = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let captured = requests.clone();
        let saw_delete_response_floor = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw_high_floor = saw_delete_response_floor.clone();
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                let path = request.url().path().to_string();
                captured
                    .lock()
                    .unwrap()
                    .insert(path.clone(), request.headers().clone());
                match path.as_str() {
                    "/v1/table/my_table/count_rows/" => {
                        saw_high_floor.store(
                            request
                                .headers()
                                .get("x-lancedb-min-read-version")
                                .and_then(|value| value.to_str().ok())
                                == Some("100"),
                            std::sync::atomic::Ordering::SeqCst,
                        );
                        http::Response::builder()
                            .status(200)
                            .header("x-lancedb-version", "2")
                            .body("1".to_string())
                            .unwrap()
                    }
                    "/v1/table/my_table/tags/list/" => http::Response::builder()
                        .status(200)
                        .body("{}".to_string())
                        .unwrap(),
                    "/v1/table/my_table/tags/version/" => http::Response::builder()
                        .status(200)
                        .body(r#"{"version":1}"#.to_string())
                        .unwrap(),
                    "/v1/table/my_table/tags/delete/" => http::Response::builder()
                        .status(200)
                        .header("x-lancedb-version", "100")
                        .body("{}".to_string())
                        .unwrap(),
                    "/v1/table/my_table/branches/list/" => http::Response::builder()
                        .status(200)
                        .body(r#"{"branches":{}}"#.to_string())
                        .unwrap(),
                    path => panic!("unexpected path: {path}"),
                }
            },
            None,
        );
        let branch = table.with_branch(Some("exp".to_string()));

        branch.count_rows(None).await.unwrap();
        let mut tags = branch.tags().await.unwrap();
        tags.list().await.unwrap();
        tags.get_version("v1").await.unwrap();
        tags.delete("v1").await.unwrap();
        branch.list_branches().await.unwrap();
        branch.count_rows(None).await.unwrap();

        let requests = requests.lock().unwrap();
        for path in [
            "/v1/table/my_table/tags/list/",
            "/v1/table/my_table/tags/version/",
            "/v1/table/my_table/tags/delete/",
            "/v1/table/my_table/branches/list/",
        ] {
            assert!(
                !requests[path].contains_key("x-lancedb-min-read-version"),
                "{path} inherited the branch timeline"
            );
        }
        assert!(
            !saw_delete_response_floor.load(std::sync::atomic::Ordering::SeqCst),
            "tag deletion contaminated the branch timeline"
        );
    }

    #[tokio::test]
    async fn test_delete_branch() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/branches/delete/");
            let body = request_body_json(&request);
            assert_eq!(body["name"], "exp");
            http::Response::builder().status(200).body("{}").unwrap()
        });
        table.delete_branch("exp").await.unwrap();
    }

    #[tokio::test]
    async fn test_delete_branch_not_found() {
        let table = Table::new_with_handler("my_table", |_| {
            http::Response::builder()
                .status(404)
                .body("no such branch")
                .unwrap()
        });
        let err = table.delete_branch("ghost").await.unwrap_err();
        assert!(matches!(err, Error::TableNotFound { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn test_delete_branch_conflict_is_not_retried() {
        let requests = Arc::new(AtomicUsize::new(0));
        let captured = requests.clone();
        let reason = "Conflict: branch 'exp' cannot be deleted, main depends on its files";
        let table = Table::new_with_handler("my_table", move |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/branches/delete/");
            captured.fetch_add(1, Ordering::SeqCst);
            http::Response::builder()
                .status(409)
                .body(json!({ "code": 14, "error": reason }).to_string())
                .unwrap()
        });

        let err = table.delete_branch("exp").await.unwrap_err();
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        assert!(err.to_string().contains(reason), "got {err:?}");
        assert!(
            matches!(
                err,
                Error::Http {
                    status_code: Some(StatusCode::CONFLICT),
                    ..
                }
            ),
            "expected the original conflict, got {err:?}"
        );
    }

    #[tokio::test]
    async fn test_delete_branch_partial_failure_is_not_retried() {
        let requests = Arc::new(AtomicUsize::new(0));
        let captured = requests.clone();
        let table = Table::new_with_handler("my_table", move |_| {
            // The ref was removed before the first response failed. Replaying
            // the deletion would hide that failure behind a missing-branch error.
            if captured.fetch_add(1, Ordering::SeqCst) == 0 {
                http::Response::builder()
                    .status(500)
                    .body("failed after removing branch ref")
                    .unwrap()
            } else {
                http::Response::builder()
                    .status(404)
                    .body("no such branch")
                    .unwrap()
            }
        });

        let err = table.delete_branch("exp").await.unwrap_err();
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        assert!(
            err.to_string().contains("failed after removing branch ref"),
            "got {err:?}"
        );
        assert!(
            matches!(
                err,
                Error::Http {
                    status_code: Some(StatusCode::INTERNAL_SERVER_ERROR),
                    ..
                }
            ),
            "expected the original server error, got {err:?}"
        );
    }

    fn sample_branch_diff_json() -> &'static str {
        r#"{
            "fromBranch":"exp",
            "parentVersion":1,
            "mainVersion":1,
            "branchVersion":2,
            "baseMoved":false,
            "rowCountMain":3,
            "rowCountBranch":3,
            "rowSummary":{
                "unchanged":3,
                "newOnBase":0,
                "newOnBranch":0,
                "staleRecompute":0,
                "inputsChanged":0,
                "deltaAvailable":false
            },
            "addedColumns":[{"name":"tag","dataType":"utf8","nullable":true}],
            "removedColumns":[],
            "changedColumns":[],
            "addedIndexes":[],
            "removedIndexes":[],
            "errors":[]
        }"#
    }

    #[tokio::test]
    async fn test_diff_branch() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.method(), "POST");
            assert_eq!(request.url().path(), "/v1/table/my_table/branches/diff/");
            let body = request_body_json(&request);
            assert_eq!(body["from_branch"], "exp");
            http::Response::builder()
                .status(200)
                .body(sample_branch_diff_json())
                .unwrap()
        });
        let diff = table.diff_branch("exp").await.unwrap();
        assert_eq!(diff.from_branch, "exp");
        assert!(diff.errors.is_empty());
        assert_eq!(diff.added_columns.len(), 1);
        assert_eq!(diff.added_columns[0].name, "tag");
    }

    #[tokio::test]
    async fn test_cherry_pick_dry_run() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(
                request.url().path(),
                "/v1/table/my_table/branches/cherry_pick/"
            );
            let body = request_body_json(&request);
            assert_eq!(body["from_branch"], "exp");
            assert_eq!(body["dry_run"], true);
            let resp = format!(
                r#"{{"status":"ready","diff":{},"preview":{{"promotedColumns":["tag"]}}}}"#,
                sample_branch_diff_json()
            );
            http::Response::builder().status(200).body(resp).unwrap()
        });
        let result = table.cherry_pick("exp", true).await.unwrap();
        assert_eq!(result.status, crate::table::CherryPickStatus::Ready);
        assert_eq!(result.preview.promoted_columns, vec!["tag".to_string()]);
        assert!(result.main_version_after.is_none());
    }

    #[tokio::test]
    async fn test_successful_cherry_pick_advances_main_read_watermark() {
        let count_headers = Arc::new(std::sync::Mutex::new(None));
        let captured = count_headers.clone();
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/branches/cherry_pick/" => {
                    let response = serde_json::json!({
                        "status": "cherryPicked",
                        "diff": serde_json::from_str::<serde_json::Value>(sample_branch_diff_json())
                            .unwrap(),
                        "preview": { "promotedColumns": ["tag"] },
                        "mainVersionAfter": 2
                    });
                    http::Response::builder()
                        .status(200)
                        .body(response.to_string())
                        .unwrap()
                }
                "/v1/table/my_table/count_rows/" => {
                    *captured.lock().unwrap() = Some(request.headers().clone());
                    http::Response::builder()
                        .status(200)
                        .body("1".to_string())
                        .unwrap()
                }
                path => panic!("unexpected path: {path}"),
            });

        let result = table.cherry_pick("exp", false).await.unwrap();
        assert_eq!(result.status, crate::table::CherryPickStatus::CherryPicked);
        table.count_rows(None).await.unwrap();
        assert_eq!(
            count_headers
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .get("x-lancedb-min-read-version")
                .and_then(|value| value.to_str().ok()),
            Some("2")
        );
    }

    #[tokio::test]
    async fn test_successful_cherry_pick_invalidates_main_schema_cache() {
        let describe_count = Arc::new(AtomicUsize::new(0));
        let describe_count_clone = describe_count.clone();
        let committed = Arc::new(AtomicBool::new(false));
        let committed_clone = committed.clone();

        let table = Table::new_with_handler("my_table", move |request| {
            match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    describe_count_clone.fetch_add(1, Ordering::SeqCst);
                    let schema_json = if committed_clone.load(Ordering::SeqCst) {
                        r#"{"fields": [{"name": "id", "type": {"type": "int32"}, "nullable": false}, {"name": "tag", "type": {"type": "string"}, "nullable": true}]}"#
                    } else {
                        r#"{"fields": [{"name": "id", "type": {"type": "int32"}, "nullable": false}]}"#
                    };
                    let version = if committed_clone.load(Ordering::SeqCst) {
                        2
                    } else {
                        1
                    };
                    http::Response::builder()
                        .status(200)
                        .body(format!(
                            r#"{{"version": {version}, "schema": {schema_json}}}"#
                        ))
                        .unwrap()
                }
                "/v1/table/my_table/branches/cherry_pick/" => {
                    let body = request_body_json(&request);
                    let dry_run = body["dry_run"].as_bool().unwrap();
                    let status_str = if dry_run {
                        "ready"
                    } else {
                        committed_clone.store(true, Ordering::SeqCst);
                        "cherryPicked"
                    };
                    let mut response = serde_json::json!({
                        "status": status_str,
                        "diff": serde_json::from_str::<serde_json::Value>(sample_branch_diff_json())
                            .unwrap(),
                        "preview": { "promotedColumns": ["tag"] }
                    });
                    if !dry_run {
                        response["mainVersionAfter"] = serde_json::json!(2);
                    }
                    http::Response::builder()
                        .status(200)
                        .body(response.to_string())
                        .unwrap()
                }
                path => panic!("unexpected path: {path}"),
            }
        });

        // Prime schema_cache with pre-cherry-pick schema [id].
        let initial = table.schema().await.unwrap();
        assert_eq!(initial.fields().len(), 1);
        assert_eq!(describe_count.load(Ordering::SeqCst), 1);

        // Dry run must leave schema_cache intact.
        let preview = table.cherry_pick("exp", true).await.unwrap();
        assert_eq!(preview.status, crate::table::CherryPickStatus::Ready);
        assert_eq!(table.schema().await.unwrap().fields().len(), 1);
        assert_eq!(describe_count.load(Ordering::SeqCst), 1);

        // Committed cherry-pick must invalidate schema_cache so promoted columns appear.
        let result = table.cherry_pick("exp", false).await.unwrap();
        assert_eq!(result.status, crate::table::CherryPickStatus::CherryPicked);
        let refreshed = table.schema().await.unwrap();
        assert_eq!(describe_count.load(Ordering::SeqCst), 2);
        assert!(refreshed.field_with_name("tag").is_ok());
    }

    #[tokio::test]
    async fn test_cherry_pick_failed_returns_ok_with_body() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(
                request.url().path(),
                "/v1/table/my_table/branches/cherry_pick/"
            );
            let body = request_body_json(&request);
            assert_eq!(body["dry_run"], false);
            let mut diff: serde_json::Value =
                serde_json::from_str(sample_branch_diff_json()).unwrap();
            diff["errors"] = serde_json::json!([{
                "code": "baseMoved",
                "message": "main has advanced"
            }]);
            let resp = serde_json::json!({
                "status": "failed",
                "diff": diff,
                "preview": { "promotedColumns": [] }
            });
            http::Response::builder()
                .status(409)
                .body(resp.to_string())
                .unwrap()
        });
        let result = table.cherry_pick("exp", false).await.unwrap();
        assert_eq!(result.status, crate::table::CherryPickStatus::Failed);
        assert!(!result.diff.errors.is_empty());
        assert_eq!(result.diff.errors.len(), 1);
    }

    #[tokio::test]
    async fn test_cherry_pick_unknown_error_code_parses() {
        let table = Table::new_with_handler("my_table", |_| {
            let mut diff: serde_json::Value =
                serde_json::from_str(sample_branch_diff_json()).unwrap();
            diff["errors"] = serde_json::json!([{
                "code": "multipleCommits",
                "message": "branch has more than one data commit"
            }]);
            let resp = serde_json::json!({
                "status": "failed",
                "diff": diff,
                "preview": { "operation": "append", "rowsAdded": 2 }
            });
            http::Response::builder()
                .status(409)
                .body(resp.to_string())
                .unwrap()
        });
        let result = table.cherry_pick("exp", false).await.unwrap();
        assert_eq!(result.status, crate::table::CherryPickStatus::Failed);
        assert_eq!(
            result.diff.errors[0].code,
            crate::table::CherryPickErrorCode::Unknown
        );
        assert!(result.preview.promoted_columns.is_empty());
    }

    #[tokio::test]
    async fn test_cherry_pick_unexpected_2xx_is_error() {
        let table = Table::new_with_handler("my_table", |_| {
            http::Response::builder()
                .status(204)
                .body(String::new())
                .unwrap()
        });
        let err = table.cherry_pick("exp", false).await.unwrap_err();
        match err {
            Error::Http {
                status_code: Some(code),
                ..
            } => assert_eq!(code, reqwest::StatusCode::NO_CONTENT),
            other => panic!("expected Http error, got {other:?}"),
        }
    }

    #[rstest]
    #[case(None, Some("exp"))]
    #[case(Some("exp"), None)]
    #[case(Some("exp"), Some("main"))]
    #[case(Some("exp"), Some("other"))]
    #[tokio::test]
    async fn test_checkout_tag_rejects_other_branch(
        #[case] handle_branch: Option<&'static str>,
        #[case] tag_branch: Option<&'static str>,
        #[values(None, Some(1))] initial_version: Option<u64>,
    ) {
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                let body = request_body_json(&request);
                let response = match request.url().path() {
                    "/v1/table/my_table/tags/version/" => {
                        assert_eq!(body, json!({"tag": "cross_branch"}));
                        json!({"branch": tag_branch, "version": 2}).to_string()
                    }
                    "/v1/table/my_table/describe/" => {
                        assert_eq!(body["branch"].as_str(), handle_branch);
                        assert_eq!(body["version"].as_u64(), initial_version);
                        json!({"version": initial_version.unwrap_or(7), "schema": {"fields": []}})
                            .to_string()
                    }
                    "/v1/table/my_table/count_rows/" => {
                        assert_eq!(body["branch"].as_str(), handle_branch);
                        assert_eq!(body["version"].as_u64(), initial_version);
                        "3".to_string()
                    }
                    path => panic!("unexpected request: {path}"),
                };
                http::Response::builder()
                    .status(200)
                    .body(response)
                    .unwrap()
            },
            None,
        )
        .with_branch(handle_branch.map(String::from));
        if let Some(version) = initial_version {
            table.checkout(version).await.unwrap();
        } else {
            table.checkout_latest().await.unwrap();
        }
        let schema = table.schema().await.unwrap();
        let before = table.snapshot_read_state().await;

        let error = table.checkout_tag("cross_branch").await.unwrap_err();
        assert!(matches!(error, Error::InvalidInput { .. }), "{error:?}");
        let message = error.to_string();
        assert!(message.contains("cross_branch"), "{message}");
        assert!(message.contains(tag_branch.unwrap_or("main")), "{message}");
        assert!(
            message.contains(handle_branch.unwrap_or("main")),
            "{message}"
        );

        let after = table.snapshot_read_state().await;
        assert_eq!(after.version, before.version);
        assert_eq!(
            after.freshness_state.generation,
            before.freshness_state.generation
        );
        assert_eq!(after.freshness_state.pinned, before.freshness_state.pinned);
        assert_eq!(
            after.freshness_state.min_version,
            before.freshness_state.min_version
        );
        assert_eq!(
            after.freshness_state.min_read_version,
            before.freshness_state.min_read_version
        );
        assert_eq!(
            after.freshness_state.checkout_baseline,
            before.freshness_state.checkout_baseline
        );
        assert_eq!(table.current_branch().as_deref(), handle_branch);
        assert!(Arc::ptr_eq(&schema, &table.schema().await.unwrap()));
        assert_eq!(table.count_rows(None).await.unwrap(), 3);
    }

    #[rstest]
    #[case(None, None)]
    #[case(None, Some("main"))]
    #[case(None, Some(""))]
    #[case(None, Some(" main "))]
    #[case(Some("exp"), Some("exp"))]
    #[tokio::test]
    async fn test_checkout_tag_on_same_branch(
        #[case] handle_branch: Option<&'static str>,
        #[case] tag_branch: Option<&'static str>,
    ) {
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                let body = request_body_json(&request);
                let response = match request.url().path() {
                    "/v1/table/my_table/tags/version/" => {
                        assert_eq!(body, json!({"tag": "snapshot"}));
                        json!({"branch": tag_branch, "version": 2}).to_string()
                    }
                    "/v1/table/my_table/describe/" => {
                        assert_eq!(body["branch"].as_str(), handle_branch);
                        assert_eq!(body["version"], 2);
                        for header in [
                            MIN_VERSION_HEADER,
                            MIN_READ_VERSION_HEADER,
                            MIN_TIMESTAMP_HEADER,
                        ] {
                            assert!(!request.headers().contains_key(header));
                        }
                        r#"{"version":2,"schema":{"fields":[]}}"#.to_string()
                    }
                    "/v1/table/my_table/count_rows/" => {
                        assert_eq!(body["branch"].as_str(), handle_branch);
                        if body["version"].is_null() {
                            "4".to_string()
                        } else {
                            assert_eq!(body["version"], 2);
                            "3".to_string()
                        }
                    }
                    path => panic!("unexpected request: {path}"),
                };
                http::Response::builder()
                    .status(200)
                    .body(response)
                    .unwrap()
            },
            None,
        )
        .with_branch(handle_branch.map(String::from));

        table.checkout_latest().await.unwrap();
        table.checkout_tag("snapshot").await.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 3);
        assert_eq!(table.current_branch().as_deref(), handle_branch);
        table.checkout_latest().await.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 4);
        assert_eq!(table.current_branch().as_deref(), handle_branch);
    }

    #[rstest]
    #[case(None)]
    #[case(Some("exp"))]
    #[tokio::test]
    async fn test_checkout_tag_missing_version_leaves_handle_unchanged(
        #[case] branch: Option<&'static str>,
        #[values(None, Some(1))] initial_version: Option<u64>,
    ) {
        let table = RemoteTable::new_mock(
            "my_table".to_string(),
            move |request| {
                let body = request_body_json(&request);
                if request.url().path() == "/v1/table/my_table/tags/version/" {
                    return http::Response::builder()
                        .status(200)
                        .body(json!({"branch": branch, "version": 99}).to_string())
                        .unwrap();
                }
                assert_eq!(body["branch"].as_str(), branch);
                if body["version"] == 99 {
                    assert_eq!(request.url().path(), "/v1/table/my_table/describe/");
                    return http::Response::builder()
                        .status(404)
                        .body("not found".to_string())
                        .unwrap();
                }
                assert_eq!(body["version"].as_u64(), initial_version);
                let response = match request.url().path() {
                    "/v1/table/my_table/describe/" => {
                        json!({"version": initial_version.unwrap_or(7), "schema": {"fields": []}})
                            .to_string()
                    }
                    "/v1/table/my_table/count_rows/" => "3".to_string(),
                    path => panic!("unexpected request: {path}"),
                };
                http::Response::builder()
                    .status(200)
                    .body(response)
                    .unwrap()
            },
            None,
        )
        .with_branch(branch.map(String::from));
        if let Some(version) = initial_version {
            table.checkout(version).await.unwrap();
        } else {
            table.checkout_latest().await.unwrap();
        }
        let schema = table.schema().await.unwrap();
        let before = table.snapshot_read_state().await;

        let error = table.checkout_tag("missing_version").await.unwrap_err();
        assert!(matches!(error, Error::TableNotFound { .. }), "{error:?}");
        assert!(error.to_string().contains("version: 99"));
        let after = table.snapshot_read_state().await;
        assert_eq!(after.version, before.version);
        assert_eq!(
            after.freshness_state.generation,
            before.freshness_state.generation
        );
        assert_eq!(
            after.freshness_state.checkout_baseline,
            before.freshness_state.checkout_baseline
        );
        // HTTP errors invalidate the schema cache, but the refreshed schema
        // must still come from the original selector.
        assert_eq!(schema, table.schema().await.unwrap());
        assert_eq!(table.current_branch().as_deref(), branch);
        assert_eq!(table.count_rows(None).await.unwrap(), 3);
    }

    #[tokio::test]
    async fn test_checkout_branch_validates_via_list() {
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/branches/list/");
            http::Response::builder()
                .status(200)
                .body(
                    r#"{"branches":{"exp":{"parentBranch":null,"parentVersion":1,"createAt":1,"manifestSize":1}}}"#,
                )
                .unwrap()
        });
        let branch = table.checkout_branch("exp", None).await.unwrap();
        assert_eq!(branch.current_branch(), Some("exp".to_string()));
    }

    #[tokio::test]
    async fn resume_refresh_preserves_the_branch_and_server_rejection() {
        let table = Table::new_with_handler("my_table", |request| {
            match request.url().path() {
            "/v1/table/my_table/branches/list/" => http::Response::builder()
                .status(200)
                .body(r#"{"branches":{"exp":{"parentBranch":null,"parentVersion":1,"createAt":1,"manifestSize":1}}}"#)
                .unwrap(),
            "/v1/table/my_table/resume_refresh" => {
                let payload: serde_json::Value = serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                assert_eq!(payload, json!({"job_id":"failed","branch":"exp"}));
                http::Response::builder()
                    .status(400)
                    .body("Check the external result before issuing another refresh")
                    .unwrap()
            }
            path => panic!("unexpected path {path}"),
        }
        });
        let branch = table.checkout_branch("exp", None).await.unwrap();
        let error = branch.resume_refresh("failed").await.unwrap_err();
        assert!(
            error.to_string().contains("Check the external result"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn test_checkout_branch_missing() {
        let table = Table::new_with_handler("my_table", |_| {
            http::Response::builder()
                .status(200)
                .body(r#"{"branches":{}}"#)
                .unwrap()
        });
        let err = table.checkout_branch("ghost", None).await.unwrap_err();
        assert!(matches!(err, Error::TableNotFound { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn test_checkout_main_returns_main_handle() {
        // "main" yields a main-scoped handle without any validation request.
        let table = Table::new_with_handler("my_table", |request| -> http::Response<String> {
            panic!("unexpected request: {}", request.url().path())
        });
        let main = table.checkout_branch("main", None).await.unwrap();
        assert_eq!(main.current_branch(), None);
    }

    #[tokio::test]
    async fn test_branch_count_rows_carries_branch_in_body() {
        use lance::dataset::refs::Ref;
        let table = Table::new_with_handler("my_table", |request| match request.url().path() {
            "/v1/table/my_table/branches/create/" => http::Response::builder()
                .status(200)
                .body("{}".to_string())
                .unwrap(),
            "/v1/table/my_table/count_rows/" => {
                let body = request_body_json(&request);
                assert_eq!(body["branch"], "exp");
                http::Response::builder()
                    .status(200)
                    .body("7".to_string())
                    .unwrap()
            }
            path => panic!("unexpected request path: {path}"),
        });
        let branch = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap();
        assert_eq!(branch.count_rows(None).await.unwrap(), 7);
    }

    #[tokio::test]
    async fn test_main_handle_omits_branch_in_body() {
        // A main handle must not send a branch field (byte-compatible with
        // pre-branch servers and the existing wire format).
        let table = Table::new_with_handler("my_table", |request| {
            assert_eq!(request.url().path(), "/v1/table/my_table/count_rows/");
            let body = request_body_json(&request);
            assert!(
                body.get("branch").is_none(),
                "main handle must not send a branch field"
            );
            http::Response::builder().status(200).body("0").unwrap()
        });
        table.count_rows(None).await.unwrap();
    }

    #[tokio::test]
    async fn test_branch_update_and_delete_carry_branch() {
        use lance::dataset::refs::Ref;
        let table = Table::new_with_handler("my_table", |request| match request.url().path() {
            "/v1/table/my_table/branches/create/" => http::Response::builder()
                .status(200)
                .body("{}".to_string())
                .unwrap(),
            "/v1/table/my_table/update/" => {
                assert_eq!(request_body_json(&request)["branch"], "exp");
                http::Response::builder()
                    .status(200)
                    .body(r#"{"version":5}"#.to_string())
                    .unwrap()
            }
            "/v1/table/my_table/delete/" => {
                assert_eq!(request_body_json(&request)["branch"], "exp");
                http::Response::builder()
                    .status(200)
                    .body(r#"{"version":6,"num_deleted_rows":1}"#.to_string())
                    .unwrap()
            }
            path => panic!("unexpected request path: {path}"),
        });
        let branch = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap();
        branch
            .update()
            .column("a", "a + 1")
            .execute()
            .await
            .unwrap();
        branch.delete("a > 1").await.unwrap();
    }

    #[tokio::test]
    async fn test_branch_list_indices_carries_branch_in_body() {
        use lance::dataset::refs::Ref;
        // list_indices posts to index/list and then fetches the schema (describe)
        // to resolve column names; both must carry the branch.
        let describe_body =
            describe_response(&Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/branches/create/" => http::Response::builder()
                    .status(200)
                    .body("{}".to_string())
                    .unwrap(),
                "/v1/table/my_table/index/list/" => {
                    assert_eq!(request_body_json(&request)["branch"], "exp");
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"indexes":[]}"#.to_string())
                        .unwrap()
                }
                "/v1/table/my_table/describe/" => {
                    assert_eq!(request_body_json(&request)["branch"], "exp");
                    http::Response::builder()
                        .status(200)
                        .body(describe_body.clone())
                        .unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            });
        let branch = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap();
        assert!(branch.list_indices().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_branch_list_versions_carries_query_param() {
        use lance::dataset::refs::Ref;
        let table = Table::new_with_handler("my_table", |request| match request.url().path() {
            "/v1/table/my_table/branches/create/" => http::Response::builder()
                .status(200)
                .body("{}".to_string())
                .unwrap(),
            "/v1/table/my_table/version/list/" => {
                assert_eq!(
                    request
                        .url()
                        .query_pairs()
                        .find(|(k, _)| k == "branch")
                        .map(|(_, v)| v.into_owned()),
                    Some("exp".to_string()),
                    "version/list must carry ?branch=exp"
                );
                http::Response::builder()
                    .status(200)
                    .body(r#"{"versions":[]}"#.to_string())
                    .unwrap()
            }
            path => panic!("unexpected request path: {path}"),
        });
        let branch = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap();
        assert!(branch.list_versions().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_branch_drop_index_carries_query_param() {
        use lance::dataset::refs::Ref;
        let table = Table::new_with_handler("my_table", |request| match request.url().path() {
            "/v1/table/my_table/branches/create/" => http::Response::builder()
                .status(200)
                .body("{}".to_string())
                .unwrap(),
            "/v1/table/my_table/index/my_idx/drop/" => {
                assert_eq!(
                    request
                        .url()
                        .query_pairs()
                        .find(|(k, _)| k == "branch")
                        .map(|(_, v)| v.into_owned()),
                    Some("exp".to_string())
                );
                http::Response::builder()
                    .status(200)
                    .body("{}".to_string())
                    .unwrap()
            }
            path => panic!("unexpected request path: {path}"),
        });
        let branch = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap();
        branch.drop_index("my_idx").await.unwrap();
    }

    #[tokio::test]
    async fn test_branch_insert_carries_query_param() {
        use lance::dataset::refs::Ref;
        let data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let describe_body = describe_response(&data.schema());
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/branches/create/" => http::Response::builder()
                    .status(200)
                    .body("{}".to_string())
                    .unwrap(),
                "/v1/table/my_table/describe/" => {
                    // schema() fetch on the branch handle carries branch in the body.
                    assert_eq!(request_body_json(&request)["branch"], "exp");
                    http::Response::builder()
                        .status(200)
                        .body(describe_body.clone())
                        .unwrap()
                }
                "/v1/table/my_table/insert/" => {
                    assert_eq!(
                        request
                            .url()
                            .query_pairs()
                            .find(|(k, _)| k == "branch")
                            .map(|(_, v)| v.into_owned()),
                        Some("exp".to_string()),
                        "insert must carry ?branch=exp"
                    );
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version":2}"#.to_string())
                        .unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            });
        let branch = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap();
        branch.add(data.clone()).execute().await.unwrap();
    }

    #[tokio::test]
    async fn test_branch_tag_create_carries_branch_in_body() {
        use lance::dataset::refs::Ref;
        let table = Table::new_with_handler("my_table", |request| match request.url().path() {
            "/v1/table/my_table/branches/create/" => http::Response::builder()
                .status(200)
                .body("{}".to_string())
                .unwrap(),
            "/v1/table/my_table/tags/create/" => {
                let body = request_body_json(&request);
                assert_eq!(body["branch"], "exp");
                assert_eq!(body["tag"], "v1");
                http::Response::builder()
                    .status(200)
                    .body("{}".to_string())
                    .unwrap()
            }
            path => panic!("unexpected request path: {path}"),
        });
        let branch = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap();
        branch.tags().await.unwrap().create("v1", 1).await.unwrap();
    }

    #[tokio::test]
    async fn test_checkout_branch_version_forwards_branch() {
        // Branch versions overlap main's, so the version must resolve on the
        // branch's own chain -- the validating describe and reads carry both.
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let describe_body = describe_response(&schema);
        let table = Table::new_with_handler("my_table", move |request| {
            match request.url().path() {
                "/v1/table/my_table/branches/list/" => http::Response::builder()
                    .status(200)
                    .body(
                        r#"{"branches":{"exp":{"parentBranch":null,"parentVersion":1,"createAt":1,"manifestSize":1}}}"#
                            .to_string(),
                    )
                    .unwrap(),
                "/v1/table/my_table/describe/" => {
                    let body = request_body_json(&request);
                    assert_eq!(body["branch"], "exp", "checkout validate carries branch");
                    assert_eq!(body["version"], 2, "checkout validate carries version");
                    http::Response::builder().status(200).body(describe_body.clone()).unwrap()
                }
                "/v1/table/my_table/count_rows/" => {
                    let body = request_body_json(&request);
                    assert_eq!(body["branch"], "exp");
                    assert_eq!(body["version"], 2, "overlapping version resolves on the branch chain");
                    http::Response::builder().status(200).body("3".to_string()).unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            }
        });
        let branch = table.checkout_branch("exp", Some(2)).await.unwrap();
        assert_eq!(branch.current_branch(), Some("exp".to_string()));
        assert_eq!(branch.count_rows(None).await.unwrap(), 3);
    }

    fn branch_query_param(request: &reqwest::Request) -> Option<String> {
        request
            .url()
            .query_pairs()
            .find(|(k, _)| k == "branch")
            .map(|(_, v)| v.into_owned())
    }

    #[tokio::test]
    async fn test_branch_query_carries_branch_in_body() {
        use lance::dataset::refs::Ref;
        // /query/ is the hot read path; the branch must ride in the JSON body.
        let data = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let data_ref = data.clone();
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/branches/create/" => http::Response::builder()
                    .status(200)
                    .body(b"{}".to_vec())
                    .unwrap(),
                "/v1/table/my_table/query/" => {
                    assert_eq!(request_body_json(&request)["branch"], "exp");
                    http::Response::builder()
                        .status(200)
                        .header(CONTENT_TYPE, ARROW_FILE_CONTENT_TYPE)
                        .body(write_ipc_file(&data_ref))
                        .unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            });
        let branch = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap();
        let rows: usize = branch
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
        assert_eq!(rows, 3);
    }

    #[tokio::test]
    async fn test_branch_merge_insert_carries_query_param() {
        use lance::dataset::refs::Ref;
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let data: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            [Ok(batch.clone())],
            batch.schema(),
        ));
        let table = Table::new_with_handler("my_table", move |request| {
            match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap())
                            .unwrap();
                    assert_eq!(body["branch"], "exp");
                    http::Response::builder()
                        .status(200)
                        .body(describe_response(&Schema::new(vec![Field::new(
                            "id",
                            DataType::Int32,
                            false,
                        )])))
                        .unwrap()
                }
                "/v1/table/my_table/branches/create/" => http::Response::builder()
                    .status(200)
                    .body("{}".to_string())
                    .unwrap(),
                "/v1/table/my_table/merge_insert/" => {
                    assert_eq!(
                        branch_query_param(&request).as_deref(),
                        Some("exp"),
                        "merge_insert must carry ?branch=exp"
                    );
                    http::Response::builder()
                        .status(200)
                        .body(
                            r#"{"version":2,"num_deleted_rows":0,"num_inserted_rows":3,"num_updated_rows":0}"#
                                .to_string(),
                        )
                        .unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            }
        });
        let branch = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap();
        branch.merge_insert(&["id"]).execute(data).await.unwrap();
    }

    #[tokio::test]
    async fn test_branch_multipart_write_carries_query_param() {
        use lance::dataset::refs::Ref;
        // The multipart path (create -> insert parts -> complete) must carry
        // ?branch= on every leg; an old server version forces it.
        let table = Table::new_with_handler_version(
            "my_table",
            semver::Version::new(0, 4, 0),
            move |request| match request.url().path() {
                "/v1/table/my_table/branches/create/" => http::Response::builder()
                    .status(200)
                    .body("{}".to_string())
                    .unwrap(),
                "/v1/table/my_table/describe/" => simple_describe_response(),
                "/v1/table/my_table/multipart_write/create" => {
                    assert_eq!(branch_query_param(&request).as_deref(), Some("exp"));
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"upload_id": "u1"}"#.to_string())
                        .unwrap()
                }
                "/v1/table/my_table/insert/" => {
                    assert_eq!(
                        branch_query_param(&request).as_deref(),
                        Some("exp"),
                        "multipart insert must carry ?branch=exp"
                    );
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 1}"#.to_string())
                        .unwrap()
                }
                "/v1/table/my_table/multipart_write/complete" => {
                    assert_eq!(branch_query_param(&request).as_deref(), Some("exp"));
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version": 5}"#.to_string())
                        .unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            },
        );
        let branch = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap();
        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        branch
            .add(vec![batch])
            .write_parallelism(2)
            .execute()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_branch_restore_carries_branch_in_body() {
        use lance::dataset::refs::Ref;
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/branches/create/" => http::Response::builder()
                    .status(200)
                    .body("{}".to_string())
                    .unwrap(),
                "/v1/table/my_table/describe/" => {
                    assert_eq!(request_body_json(&request)["branch"], "exp");
                    assert_eq!(request_body_json(&request)["version"], 1);
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version":1,"schema":{"fields":[]}}"#.to_string())
                        .unwrap()
                }
                "/v1/table/my_table/restore/" => {
                    assert_eq!(request_body_json(&request)["branch"], "exp");
                    assert_eq!(request_body_json(&request)["version"], 1);
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version":1}"#.to_string())
                        .unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            });
        let branch = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap();
        branch.checkout(1).await.unwrap();
        branch.restore().await.unwrap();
    }

    #[tokio::test]
    async fn test_index_exist_ok_query_and_replacement_policy() {
        for exist_ok in [false, true] {
            for background in [false, true] {
                let table = Table::new_with_handler("my_table", move |request| {
                    match request.url().path() {
                        "/v1/table/my_table/describe/" => simple_describe_response(),
                        "/v1/table/my_table/create_index/" => {
                            assert_eq!(request.url().query(), exist_ok.then_some("exist_ok=true"));
                            let body = request_body_json(&request);
                            assert_eq!(
                                body.get("replace"),
                                exist_ok.then_some(&serde_json::Value::Bool(false))
                            );
                            assert!(body.get("exist_ok").is_none());
                            http::Response::builder()
                                .status(200)
                                .body("{}".into())
                                .unwrap()
                        }
                        path => panic!("unexpected request path: {path}"),
                    }
                });
                let builder = table
                    .create_index(&["id"], Index::BTree(Default::default()))
                    .replace(true)
                    .exist_ok(exist_ok);
                if background {
                    builder.execute_async().await.unwrap().wait().await.unwrap();
                } else {
                    builder.execute().await.unwrap();
                }
            }
        }
    }

    #[tokio::test]
    async fn test_branch_create_index_carries_branch_in_body() {
        use lance::dataset::refs::Ref;
        // create_index fetches the schema (describe) to resolve the column and
        // then posts create_index; both must carry the branch in the body.
        let describe_body =
            describe_response(&Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/branches/create/" => http::Response::builder()
                    .status(200)
                    .body("{}".to_string())
                    .unwrap(),
                "/v1/table/my_table/describe/" => {
                    assert_eq!(request_body_json(&request)["branch"], "exp");
                    http::Response::builder()
                        .status(200)
                        .body(describe_body.clone())
                        .unwrap()
                }
                "/v1/table/my_table/create_index/" => {
                    assert_eq!(request_body_json(&request)["branch"], "exp");
                    http::Response::builder()
                        .status(200)
                        .body("{}".to_string())
                        .unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            });
        let branch = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap();
        branch
            .create_index(&["a"], Index::BTree(Default::default()))
            .execute()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_branch_column_ops_carry_branch_in_body() {
        use lance::dataset::refs::Ref;
        // add_columns / alter_columns / drop_columns all stamp the branch into
        // the JSON body via apply_branch_body.
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/branches/create/" => http::Response::builder()
                    .status(200)
                    .body("{}".to_string())
                    .unwrap(),
                "/v1/table/my_table/describe/" => simple_describe_response(),
                "/v1/table/my_table/add_columns/"
                | "/v1/table/my_table/alter_columns/"
                | "/v1/table/my_table/drop_columns/" => {
                    assert_eq!(
                        request_body_json(&request)["branch"],
                        "exp",
                        "{} must carry the branch",
                        request.url().path()
                    );
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version":43}"#.to_string())
                        .unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            });
        let branch = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap();
        branch
            .add_columns()
            .transform(NewColumnTransform::SqlExpressions(vec![(
                "b".into(),
                "a + 1".into(),
            )]))
            .execute()
            .await
            .unwrap();
        branch
            .alter_columns(&[ColumnAlteration::new("a".into()).rename("b".into())])
            .await
            .unwrap();
        branch.drop_columns(&["a"]).await.unwrap();
    }

    #[tokio::test]
    async fn test_branch_update_field_metadata_carries_branch_in_body() {
        use lance::dataset::refs::Ref;
        let table =
            Table::new_with_handler("my_table", move |request| match request.url().path() {
                "/v1/table/my_table/branches/create/" => http::Response::builder()
                    .status(200)
                    .body("{}".to_string())
                    .unwrap(),
                "/v1/table/my_table/update_field_metadata/" => {
                    assert_eq!(request_body_json(&request)["branch"], "exp");
                    http::Response::builder()
                        .status(200)
                        .body(r#"{"version":7,"fields":{}}"#.to_string())
                        .unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            });
        let branch = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap();
        branch
            .update_field_metadata(&[FieldMetadataUpdate::new("category").set("unit", "label")])
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_branch_index_stats_carries_branch_in_body() {
        use lance::dataset::refs::Ref;
        let table = Table::new_with_handler("my_table", move |request| {
            match request.url().path() {
                "/v1/table/my_table/branches/create/" => http::Response::builder()
                    .status(200)
                    .body("{}".to_string())
                    .unwrap(),
                "/v1/table/my_table/index/my_index/stats/" => {
                    assert_eq!(request_body_json(&request)["branch"], "exp");
                    http::Response::builder()
                        .status(200)
                        .body(
                            r#"{"num_indexed_rows":1,"num_unindexed_rows":0,"index_type":"IVF_PQ","distance_type":"l2"}"#
                                .to_string(),
                        )
                        .unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            }
        });
        let branch = table
            .create_branch("exp", Ref::Version(None, None))
            .await
            .unwrap();
        assert!(branch.index_stats("my_index").await.unwrap().is_some());
    }

    #[rstest]
    #[case(false, false, None)]
    #[case(true, false, Some(serde_json::json!({"branch": "exp"})))]
    #[case(false, true, Some(serde_json::json!({"version": 2})))]
    #[case(true, true, Some(serde_json::json!({"branch": "exp", "version": 2})))]
    #[tokio::test]
    async fn test_stats_sends_branch_and_checkout_version(
        #[case] on_branch: bool,
        #[case] pinned: bool,
        #[case] expected_body: Option<serde_json::Value>,
    ) {
        use lance::dataset::refs::Ref;
        let stats_body = r#"{"total_bytes":1,"num_rows":3,"num_indices":0,"fragment_stats":{"num_fragments":1,"num_small_fragments":0,"lengths":{"min":3,"max":3,"mean":3,"p25":3,"p50":3,"p75":3,"p99":3}}}"#;
        let table = Table::new_with_handler_and_interval(
            "my_table",
            move |request| match request.url().path() {
                "/v1/table/my_table/branches/create/" => http::Response::builder()
                    .status(200)
                    .body("{}".to_string())
                    .unwrap(),
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"version":2,"schema":{"fields":[]}}"#.to_string())
                    .unwrap(),
                "/v1/table/my_table/stats/" => {
                    let body = request.body().map(|_| request_body_json(&request));
                    assert_eq!(body, expected_body);
                    assert_eq!(
                        request.headers().contains_key(MIN_TIMESTAMP_HEADER),
                        !pinned
                    );
                    http::Response::builder()
                        .status(200)
                        .body(stats_body.to_string())
                        .unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            },
            Some(Duration::from_secs(30)),
        );
        let table = if on_branch {
            table
                .create_branch("exp", Ref::Version(None, None))
                .await
                .unwrap()
        } else {
            table
        };
        // Exercise the transition back to an unpinned handle as well.
        table.checkout(2).await.unwrap();
        if !pinned {
            table.checkout_latest().await.unwrap();
        }
        assert_eq!(table.stats().await.unwrap().num_rows, 3);
    }

    #[tokio::test]
    async fn test_stats_on_snapshot_handles_omits_freshness_headers() {
        let table = Table::new_with_handler_and_interval(
            "my_table",
            move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(r#"{"version":2,"schema":{"fields":[]}}"#.to_string())
                    .unwrap(),
                "/v1/table/my_table/stats/" => {
                    assert_eq!(
                        request_body_json(&request),
                        serde_json::json!({"version": 2})
                    );
                    for header in [
                        MIN_VERSION_HEADER,
                        MIN_TIMESTAMP_HEADER,
                        MIN_READ_VERSION_HEADER,
                    ] {
                        assert!(
                            !request.headers().contains_key(&header),
                            "unexpected {header}"
                        );
                    }
                    http::Response::builder()
                        .status(200)
                        .header(VERSION_HEADER, "2")
                        .body(r#"{"total_bytes":1,"num_rows":3,"num_indices":0,"fragment_stats":{"num_fragments":1,"num_small_fragments":0,"lengths":{"min":3,"max":3,"mean":3,"p25":3,"p50":3,"p75":3,"p99":3}}}"#.to_string())
                        .unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            },
            Some(Duration::from_secs(30)),
        );
        for snapshot in [
            table.checkout_current().await.unwrap(),
            table.query_snapshot().await.unwrap(),
        ] {
            for _ in 0..2 {
                assert_eq!(snapshot.stats().await.unwrap().num_rows, 3);
            }
        }
    }

    // WAL-PK-FUSION: delete everything from here to the end of `mod tests`.

    /// Verbatim from sophon's `wal_unsupported(WITH_ROW_ID_UNSUPPORTED)`; the
    /// fallback keys off this sentence, so a test that paraphrased it would prove
    /// nothing.
    const WAL_ROW_ID_REFUSAL_BODY: &str = r#"{"code":13,"error":"Bad request: WAL unsupported: the MemWAL fresh tier does not support with_row_id: it has no stable _rowid; set use_rte(false) to read the base table only (results will exclude un-compacted RTE data)"}"#;

    use lance::dataset::ROW_ID;

    fn pk_schema() -> Schema {
        use lance_core::datatypes::LANCE_UNENFORCED_PRIMARY_KEY_POSITION;
        Schema::new(vec![
            Field::new("id", DataType::Utf8, false).with_metadata(
                [(
                    LANCE_UNENFORCED_PRIMARY_KEY_POSITION.to_string(),
                    "1".to_string(),
                )]
                .into_iter()
                .collect(),
            ),
            Field::new("text", DataType::Utf8, true),
        ])
    }

    /// One leg's worth of results, keyed so the two legs share a row.
    /// `row_ids` mirrors a server answering a query that asked for `_rowid`.
    fn leg(score_column: &str, ids: Vec<&str>, row_ids: bool) -> RecordBatch {
        use arrow_array::{Float32Array, UInt64Array};
        let mut fields = vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("text", DataType::Utf8, true),
            Field::new(score_column, DataType::Float32, false),
        ];
        let scores = Float32Array::from(vec![1.0_f32; ids.len()]);
        let texts = StringArray::from(ids.clone());
        let mut columns: Vec<arrow_array::ArrayRef> = vec![
            Arc::new(StringArray::from(ids.clone())),
            Arc::new(texts),
            Arc::new(scores),
        ];
        if row_ids {
            fields.push(Field::new(ROW_ID, DataType::UInt64, false));
            columns.push(Arc::new(UInt64Array::from_iter_values(
                ids.iter().map(|id| id.as_bytes()[0] as u64),
            )));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    }

    /// A server that refuses `_rowid` the way an RTE table does, recording
    /// every query body so a test can see which key each attempt asked for.
    fn wal_refusing_table(bodies: Arc<std::sync::Mutex<Vec<serde_json::Value>>>) -> Table {
        Table::new_with_handler("my_table", move |request| match request.url().path() {
            "/v1/table/my_table/describe/" => http::Response::builder()
                .status(200)
                .body(describe_response(&pk_schema()).into_bytes())
                .unwrap(),
            "/v1/table/my_table/query/" => {
                let body = request_body_json(&request);
                let asked_for_row_id = body["with_row_id"] == serde_json::Value::Bool(true);
                let is_fts = body.get("full_text_query").is_some_and(|v| !v.is_null());
                bodies.lock().unwrap().push(body);
                if asked_for_row_id {
                    return http::Response::builder()
                        .status(400)
                        .body(WAL_ROW_ID_REFUSAL_BODY.as_bytes().to_vec())
                        .unwrap();
                }
                let batch = if is_fts {
                    leg("_score", vec!["a", "b"], false)
                } else {
                    leg("_distance", vec!["a"], false)
                };
                http::Response::builder()
                    .status(200)
                    .body(write_ipc_file(&batch))
                    .unwrap()
            }
            path => panic!("unexpected request path: {path}"),
        })
    }

    fn hybrid(table: &Table) -> crate::query::VectorQuery {
        table
            .query()
            .full_text_search(FullTextSearchQuery::new("a".to_string()))
            .nearest_to(&[0.0, 0.0])
            .unwrap()
    }

    /// The optimistic path: ask for `_rowid`, and when an RTE table refuses,
    /// fall back to the primary key rather than failing.
    #[tokio::test]
    async fn test_hybrid_falls_back_to_the_primary_key_when_row_id_is_refused() {
        let bodies = Arc::new(std::sync::Mutex::new(Vec::new()));
        let table = wal_refusing_table(bodies.clone());

        let results = hybrid(&table)
            .select(Select::columns(&["text"]))
            .limit(10)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let bodies = bodies.lock().unwrap();
        let (asked_row_id, asked_pk): (Vec<_>, Vec<_>) = bodies
            .iter()
            .partition(|b| b["with_row_id"] == serde_json::Value::Bool(true));
        // The legs run concurrently under `try_join!`, which abandons the
        // sibling as soon as one errors — so the refused attempt is one or two
        // requests, never zero, and the retry always sends both.
        assert!(
            !asked_row_id.is_empty(),
            "`_rowid` has to be tried before the fallback means anything"
        );
        assert_eq!(asked_pk.len(), 2, "both legs are retried on the key");
        for body in asked_pk {
            let columns = body["columns"].as_array().expect("a column projection");
            assert!(
                columns.iter().any(|c| c == "id"),
                "the retry has to project the key: {body}"
            );
        }

        let batch = &results[0];
        assert!(batch.column_by_name(ROW_ID).is_none());
        assert!(batch.column_by_name("id").is_none(), "injected key leaked");
        assert_eq!(batch.num_rows(), 2, "`a` is in both legs and fuses");
    }

    #[rstest]
    #[case::dynamic(false, false, true)]
    #[case::typed_composite_batch(true, true, true)]
    #[case::typed_unshadowed(true, false, false)]
    #[tokio::test]
    async fn test_wal_hybrid_expression_projection(
        #[case] typed: bool,
        #[case] batched: bool,
        #[case] shadow_key: bool,
    ) {
        use crate::expr::{col, lit};
        use arrow_array::Float32Array;
        use arrow_array::UInt32Array;
        use arrow_schema::FieldRef;
        use lance_core::datatypes::LANCE_UNENFORCED_PRIMARY_KEY_POSITION;
        use lance_datafusion::planner::Planner;

        let orders = if batched {
            ["a", "b", "a"]
        } else {
            ["a", "b", "c"]
        };
        let data = record_batch!(
            ("order", Utf8, orders.to_vec()),
            ("`order`", Utf8, vec!["wrong"; 3]),
            ("doc-id", Utf8, vec!["x", "x", "y"]),
            ("category", Utf8, vec!["shared"; 3]),
            ("text", Utf8, vec!["A", "B", "C"]),
            ("n", Int64, vec![10, 20, 30])
        )
        .unwrap();
        let pk_field = |name: &str, position: &str| {
            Field::new(name, DataType::Utf8, false).with_metadata(HashMap::from([(
                LANCE_UNENFORCED_PRIMARY_KEY_POSITION.to_string(),
                position.to_string(),
            )]))
        };
        let mut fields = data.schema().fields().to_vec();
        fields[0] = Arc::new(pk_field("order", "1"));
        if batched {
            fields[2] = Arc::new(pk_field("doc-id", "2"));
        }
        let schema = Schema::new(fields);
        let describe_calls = Arc::new(AtomicUsize::new(0));
        let refusal_calls = Arc::new(AtomicUsize::new(0));
        let fallback_calls = Arc::new(AtomicUsize::new(0));
        let table = Table::new_with_handler_version("my_table", semver::Version::new(0, 5, 0), {
            let describe_calls = describe_calls.clone();
            let refusal_calls = refusal_calls.clone();
            let fallback_calls = fallback_calls.clone();
            move |request| match request.url().path() {
                "/v1/table/my_table/describe/" => {
                    describe_calls.fetch_add(1, Ordering::Relaxed);
                    http::Response::new(describe_response(&schema).into_bytes())
                }
                "/v1/table/my_table/query/" => {
                    let body = request_body_json(&request);
                    if body["with_row_id"] == true {
                        refusal_calls.fetch_add(1, Ordering::Relaxed);
                        return http::Response::builder()
                            .status(400)
                            .body(WAL_ROW_ID_REFUSAL_BODY.as_bytes().to_vec())
                            .unwrap();
                    }
                    fallback_calls.fetch_add(1, Ordering::Relaxed);
                    let fts = body.get("full_text_query").is_some();
                    let multi_vector = body["vector"][0].is_array();
                    assert_eq!(multi_vector, batched && !fts);
                    let rows = if fts {
                        vec![0, 2]
                    } else if multi_vector {
                        vec![0, 1, 2]
                    } else {
                        vec![0, 1]
                    };
                    let input =
                        arrow::compute::take_record_batch(&data, &UInt32Array::from(rows)).unwrap();
                    let aliases = body["columns"].as_object().unwrap();
                    assert!(!aliases.contains_key(ROW_ID));
                    assert!(!aliases.contains_key("column_names"));
                    assert!(!aliases.contains_key("column_aliases"));
                    let planner = Planner::new(input.schema());
                    let mut fields: Vec<FieldRef> = Vec::new();
                    let mut columns: Vec<arrow_array::ArrayRef> = Vec::new();
                    // The Enterprise endpoint forwards the alias map to Lance's
                    // Dynamic projection planner. Evaluate what actually arrived.
                    for (name, sql) in aliases {
                        let expression = planner.parse_expr(sql.as_str().unwrap()).unwrap();
                        let expression = planner.optimize_expr(expression).unwrap();
                        let column = planner
                            .create_physical_expr(&expression)
                            .unwrap()
                            .evaluate(&input)
                            .unwrap()
                            .into_array(input.num_rows())
                            .unwrap();
                        fields.push(Arc::new(Field::new(name, column.data_type().clone(), true)));
                        columns.push(column);
                    }
                    if multi_vector {
                        fields.push(Arc::new(Field::new("query_index", DataType::Int32, false)));
                        columns.push(Arc::new(Int32Array::from(vec![0, 0, 1])));
                    }
                    let score = if fts { "_score" } else { "_distance" };
                    fields.push(Arc::new(Field::new(score, DataType::Float32, false)));
                    columns.push(Arc::new(Float32Array::from(vec![1.0; input.num_rows()])));
                    let batch =
                        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
                    http::Response::new(write_ipc_file(&batch))
                }
                path => panic!("unexpected request path: {path}"),
            }
        });

        let mut select = if typed {
            Select::expr_projection(&[
                ("value", col("n") + lit(1_i64)),
                (ROW_ID, col("text")),
                ("__lancedb_wal_pk_0", col("category")),
            ])
        } else {
            Select::dynamic(&[
                ("value", "n + 1"),
                (ROW_ID, "text"),
                ("__lancedb_wal_pk_0", "category"),
            ])
        };
        let mut output_names = vec!["value", ROW_ID, "__lancedb_wal_pk_0"];
        if shadow_key {
            output_names.push("order");
            match &mut select {
                Select::Dynamic(pairs) => pairs.push(("order".into(), "category".into())),
                Select::Expr(pairs) => pairs.push(("order".into(), col("category"))),
                _ => unreachable!(),
            }
        }
        if batched {
            output_names.insert(0, "query_index");
        }
        let mut query = hybrid(&table).select(select).limit(10);
        if batched {
            query = query.add_query_vector(&[1.0, 1.0]).unwrap();
        }

        let mut refusals = 0;
        for attempt in 0..2 {
            let stream = query.execute().await.unwrap();
            let schema = stream.schema();
            let batches = stream.try_collect::<Vec<_>>().await.unwrap();
            let results = concat_batches(&schema, &batches).unwrap();
            let names = schema.fields().iter().map(|f| f.name().as_str());
            let caller_names = names
                .filter(|name| !matches!(*name, "_distance" | "_score" | "_relevance_score"))
                .collect::<Vec<_>>();
            assert_eq!(caller_names, output_names);
            let labels = results[ROW_ID].as_string::<i32>();
            let values = results["value"].as_primitive::<arrow::datatypes::Int64Type>();
            let query_index = results
                .column_by_name("query_index")
                .map(|column| column.as_primitive::<Int32Type>());
            let mut hits = (0..results.num_rows())
                .map(|row| {
                    (
                        query_index.map_or(0, |index| index.value(row)),
                        labels.value(row),
                        values.value(row),
                    )
                })
                .collect::<Vec<_>>();
            hits.sort_unstable();
            let mut expected = vec![(0, "A", 11), (0, "B", 21), (0, "C", 31)];
            if batched {
                expected.extend([(1, "A", 11), (1, "C", 31)]);
            }
            assert_eq!(hits, expected, "distinct primary keys must survive fusion");
            for alias in ["__lancedb_wal_pk_0", "order"] {
                if let Some(column) = results.column_by_name(alias) {
                    assert!(
                        column
                            .as_string::<i32>()
                            .iter()
                            .all(|v| v == Some("shared"))
                    );
                }
            }
            if attempt == 0 {
                refusals = refusal_calls.load(Ordering::Relaxed);
                assert!((1..=2).contains(&refusals));
                assert_eq!(fallback_calls.load(Ordering::Relaxed), 2);
                assert_eq!(
                    query.output_schema().await.unwrap().fields(),
                    schema.fields()
                );
            }
        }
        assert_eq!(describe_calls.load(Ordering::Relaxed), 1);
        assert_eq!(refusal_calls.load(Ordering::Relaxed), refusals);
        assert_eq!(fallback_calls.load(Ordering::Relaxed), 6);
    }

    /// A hybrid query that matches nothing must return nothing, not fail.
    /// When both legs come back empty, `query_schemas` synthesizes a schema
    /// that already carries `_rowid`, which the stamping has to tolerate.
    #[tokio::test]
    async fn test_hybrid_with_no_matches_returns_an_empty_result() {
        let table = Table::new_with_handler("my_table", move |request| {
            match request.url().path() {
                "/v1/table/my_table/describe/" => http::Response::builder()
                    .status(200)
                    .body(describe_response(&pk_schema()).into_bytes())
                    .unwrap(),
                "/v1/table/my_table/query/" => {
                    let body = request_body_json(&request);
                    if body["with_row_id"] == serde_json::Value::Bool(true) {
                        return http::Response::builder()
                            .status(400)
                            .body(WAL_ROW_ID_REFUSAL_BODY.as_bytes().to_vec())
                            .unwrap();
                    }
                    // A leg that matched nothing: schema, no batches.
                    let schema =
                        Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
                    let mut body = Vec::new();
                    {
                        let mut writer =
                            arrow_ipc::writer::FileWriter::try_new(&mut body, &schema).unwrap();
                        writer.finish().unwrap();
                    }
                    http::Response::builder().status(200).body(body).unwrap()
                }
                path => panic!("unexpected request path: {path}"),
            }
        });

        let results = hybrid(&table)
            .limit(10)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(results.iter().map(|b| b.num_rows()).sum::<usize>(), 0);
    }

    /// The refusal is paid once: the second query goes straight to the key.
    #[tokio::test]
    async fn test_hybrid_remembers_the_refusal() {
        let bodies = Arc::new(std::sync::Mutex::new(Vec::new()));
        let table = wal_refusing_table(bodies.clone());

        for _ in 0..2 {
            hybrid(&table)
                .limit(10)
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
        }

        let refused = bodies
            .lock()
            .unwrap()
            .iter()
            .filter(|b| b["with_row_id"] == serde_json::Value::Bool(true))
            .count();
        assert!(
            (1..=2).contains(&refused),
            "only the first query should pay the refusal, saw {refused} attempts"
        );
    }

    /// A table that never refuses must never pay for the fallback existing.
    #[tokio::test]
    async fn test_hybrid_on_a_base_table_sends_no_extra_requests() {
        let paths = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = paths.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            seen.lock().unwrap().push(request.url().path().to_string());
            let batch = if request_body_json(&request)
                .get("full_text_query")
                .is_some_and(|v| !v.is_null())
            {
                leg("_score", vec!["a", "b"], true)
            } else {
                leg("_distance", vec!["a"], true)
            };
            http::Response::builder()
                .status(200)
                .body(write_ipc_file(&batch))
                .unwrap()
        });

        hybrid(&table)
            .limit(10)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let paths = paths.lock().unwrap();
        assert!(
            paths.iter().all(|p| p.ends_with("/query/")),
            "a table that never refuses must not be probed, got {paths:?}"
        );
        assert_eq!(paths.len(), 2, "one request per leg, got {paths:?}");
    }

    /// A caller who asked for `_rowid` gets the server's refusal, not a
    /// surrogate dressed up as one.
    #[tokio::test]
    async fn test_hybrid_does_not_fall_back_when_the_caller_asked_for_row_id() {
        let bodies = Arc::new(std::sync::Mutex::new(Vec::new()));
        let table = wal_refusing_table(bodies.clone());

        let err = hybrid(&table)
            .with_row_id()
            .limit(10)
            .execute()
            .await
            .err()
            .expect("the refusal must reach the caller");

        // Translated, not passed through: the caller gets the reason and the
        // way out, which a bare 400 does not carry.
        assert!(matches!(err, Error::NotSupported { .. }), "{err:?}");
        assert!(err.to_string().contains("use_rte(false)"), "{err}");
        assert!(
            bodies
                .lock()
                .unwrap()
                .iter()
                .all(|b| b["with_row_id"] == serde_json::Value::Bool(true)),
            "no retry should have been attempted"
        );
    }

    #[tokio::test]
    async fn test_hybrid_remote_offset_clears_leg_offset_expands_k_and_preserves_snapshot() {
        const SNAPSHOT_ID: &str =
            "v1:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let bodies = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = bodies.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let body = request_body_json(&request);
            let is_fts = body.get("full_text_query").is_some_and(|v| !v.is_null());
            recorded.lock().unwrap().push(body);
            let batch = if is_fts {
                leg("_score", vec!["a", "b", "c"], true)
            } else {
                leg("_distance", vec!["a", "c", "b"], true)
            };
            http::Response::builder()
                .status(200)
                .header(QUERY_VERSION_HEADER.as_str(), "7")
                .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_ID)
                .body(write_ipc_file(&batch))
                .unwrap()
        });

        // Positive limit + positive offset: both legs must clear offset and ask for
        // the default RRF window, k = max(limit + offset, 50), while the client
        // slices [offset..offset+limit] and preserves snapshot metadata.
        let paged = hybrid(&table)
            .limit(2)
            .offset(1)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        {
            let recorded = bodies.lock().unwrap();
            assert_eq!(recorded.len(), 2);
            for body in recorded.iter() {
                assert_eq!(
                    body["k"],
                    serde_json::json!(50),
                    "expected k=max(limit+offset, 50): {body}"
                );
                assert!(
                    body.get("offset").is_none_or(serde_json::Value::is_null),
                    "leg offset must be cleared for positive limit: {body}"
                );
            }
        }
        assert_eq!(paged[0].num_rows(), 2);
        assert_eq!(
            paged[0].schema().metadata().get("lancedb:query_version"),
            Some(&"7".to_string())
        );
        assert_eq!(
            paged[0].schema().metadata().get("lancedb:query_snapshot"),
            Some(&SNAPSHOT_ID.to_string())
        );

        // `offset >= num_rows`: empty batch with preserved schema & snapshot metadata.
        bodies.lock().unwrap().clear();
        let past_eof = hybrid(&table)
            .limit(2)
            .offset(10)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(past_eof.iter().map(|b| b.num_rows()).sum::<usize>(), 0);
        assert_eq!(
            past_eof[0].schema().metadata().get("lancedb:query_version"),
            Some(&"7".to_string())
        );
        assert_eq!(
            past_eof[0]
                .schema()
                .metadata()
                .get("lancedb:query_snapshot"),
            Some(&SNAPSHOT_ID.to_string())
        );

        // Zero-limit baseline preservation on remote request bodies for offset=0 and offset=2.
        for req_offset in [0usize, 2usize] {
            bodies.lock().unwrap().clear();
            let res = hybrid(&table)
                .limit(0)
                .offset(req_offset)
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(res.iter().map(|b| b.num_rows()).sum::<usize>(), 0);
            let recorded = bodies.lock().unwrap();
            assert_eq!(recorded.len(), 2);
            for body in recorded.iter() {
                assert_eq!(
                    body["k"],
                    serde_json::json!(0),
                    "limit(0) must keep k=0: {body}"
                );
                assert_eq!(
                    body["offset"],
                    serde_json::json!(req_offset),
                    "limit(0) must preserve baseline leg offset: {body}"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_hybrid_rte_fallback_offset_and_zero_limit() {
        let bodies = Arc::new(std::sync::Mutex::new(Vec::new()));
        let table = wal_refusing_table(bodies.clone());

        // RTE fallback with positive limit + offset: retry legs expand to the default
        // RRF window, k = max(limit + offset, 50), with offset cleared, and the
        // client returns the sliced row with surrogate stripped.
        let results = hybrid(&table)
            .select(Select::columns(&["text"]))
            .limit(1)
            .offset(1)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        {
            let recorded = bodies.lock().unwrap();
            let asked_pk: Vec<_> = recorded
                .iter()
                .filter(|b| b["with_row_id"] != serde_json::Value::Bool(true))
                .collect();
            assert_eq!(asked_pk.len(), 2);
            for body in asked_pk {
                assert_eq!(
                    body["k"],
                    serde_json::json!(50),
                    "expected k=max(limit+offset, 50): {body}"
                );
                assert!(
                    body.get("offset").is_none_or(serde_json::Value::is_null),
                    "expected cleared leg offset: {body}"
                );
            }
        }
        assert_eq!(results[0].num_rows(), 1);
        assert!(results[0].column_by_name(ROW_ID).is_none());
        assert!(results[0].column_by_name("id").is_none());
        let texts = results[0]["text"].as_string::<i32>();
        assert_eq!(texts.value(0), "b");

        // RTE fallback with `limit(0)` preserves baseline leg bodies for offset=0 and offset=2.
        for req_offset in [0usize, 2usize] {
            bodies.lock().unwrap().clear();
            let res = hybrid(&table)
                .select(Select::columns(&["text"]))
                .limit(0)
                .offset(req_offset)
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(res.iter().map(|b| b.num_rows()).sum::<usize>(), 0);
            let recorded = bodies.lock().unwrap();
            assert_eq!(recorded.len(), 2);
            for body in recorded.iter() {
                assert_eq!(body["k"], serde_json::json!(0));
                assert_eq!(body["offset"], serde_json::json!(req_offset));
            }
        }

        // Explicit `with_row_id()` on RTE with offset still surfaces the refusal error.
        let err = hybrid(&table)
            .with_row_id()
            .limit(1)
            .offset(1)
            .execute()
            .await
            .err()
            .expect("explicit _rowid on RTE must fail");
        assert!(matches!(err, Error::NotSupported { .. }), "{err:?}");
    }

    #[tokio::test]
    async fn test_hybrid_remote_output_schema_splits_legs_and_includes_relevance_score() {
        const SNAPSHOT_ID: &str =
            "v1:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let bodies = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = bodies.clone();
        let table = Table::new_with_handler("my_table", move |request| {
            let body = request_body_json(&request);
            let has_fts = body.get("full_text_query").is_some_and(|v| !v.is_null());
            let has_vec = body
                .get("vector")
                .and_then(|v| v.as_array())
                .is_some_and(|v| !v.is_empty());
            assert!(
                has_fts ^ has_vec,
                "hybrid output_schema must send separate FTS and vector leg requests, got: {body}"
            );
            recorded.lock().unwrap().push((has_fts, has_vec));
            let batch = if has_fts {
                leg("_score", vec!["a"], true)
            } else {
                leg("_distance", vec!["a"], true)
            };
            http::Response::builder()
                .status(200)
                .header(QUERY_VERSION_HEADER.as_str(), "7")
                .header(QUERY_SNAPSHOT_HEADER, SNAPSHOT_ID)
                .body(write_ipc_file(&batch))
                .unwrap()
        });

        let schema = hybrid(&table).limit(2).output_schema().await.unwrap();
        assert_eq!(bodies.lock().unwrap().len(), 2);
        assert!(schema.field_with_name("_relevance_score").is_ok());
        assert!(schema.field_with_name(ROW_ID).is_err());
        assert_eq!(
            schema.metadata().get("lancedb:query_version"),
            Some(&"7".to_string())
        );
        assert_eq!(
            schema.metadata().get("lancedb:query_snapshot"),
            Some(&SNAPSHOT_ID.to_string())
        );
    }

    #[tokio::test]
    async fn test_stats_num_deleted_rows_is_none_when_absent() {
        // The stats endpoint does not report num_deleted_rows, so the response
        // must still parse and value set to None.
        let body = r#"{"total_bytes":1,"num_rows":3,"num_indices":0,"fragment_stats":{"num_fragments":1,"num_small_fragments":0,"lengths":{"min":3,"max":3,"mean":3,"p25":3,"p50":3,"p75":3,"p99":3}}}"#;
        let table = Table::new_with_handler("my_table", move |_| {
            http::Response::builder()
                .status(200)
                .body(body.to_string())
                .unwrap()
        });
        assert_eq!(table.stats().await.unwrap().num_deleted_rows, None);
    }

    #[tokio::test]
    async fn test_remote_vector_query_rejects_null_elements() {
        let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let called_clone = called.clone();
        let table = Table::new_with_handler("my_table", move |_| {
            called_clone.store(true, std::sync::atomic::Ordering::SeqCst);
            http::Response::builder()
                .status(500)
                .body(Vec::<u8>::new())
                .unwrap()
        });

        let with_null: Arc<dyn arrow_array::Array> =
            Arc::new(arrow_array::Float32Array::from(vec![Some(1.0_f32), None]));
        let req = VectorQueryRequest {
            query_vector: vec![with_null],
            ..Default::default()
        };
        let err = table
            .base_table()
            .query(
                &AnyQuery::VectorQuery(req),
                QueryExecutionOptions::default(),
            )
            .await
            .err()
            .expect("expected remote query with null vector element to fail");
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.contains("null")),
            "expected InvalidInput mentioning null, got {err:?}"
        );
        assert!(
            !called.load(std::sync::atomic::Ordering::SeqCst),
            "null query vector must be rejected before issuing HTTP request"
        );
    }
}
