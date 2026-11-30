// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Monitoring and control of durable Enterprise jobs.

mod profile;

use std::time::Duration;

use arrow_array::{Array, RecordBatch, StringArray};
use async_trait::async_trait;
use tokio::time::sleep;

use serde::Deserialize;

use crate::database::JobDescription;
use crate::error::{Error, JobFailure, Result};
use crate::job::{
    FunctionProfile, FunctionProfileOptions, JobEventsRequest, JobHandle, JobProgressCallback,
    TerminalResult,
};
use crate::remote::client::{HttpSend, RequestResultExt, RestfulLanceDbClient};

/// Delay before the second job-state poll; doubles up to [`MAX_POLL_INTERVAL`].
const INITIAL_POLL_INTERVAL: Duration = Duration::from_millis(200);
/// A job's completion is seen at most this long after it happens. A 5 s cap
/// added 2.5 s on average to every short refresh, as much as the job itself.
const MAX_POLL_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, PartialEq, Eq)]
enum JobState {
    InProgress,
    Cancelled,
    Failed,
    Done,
    /// A state this client version does not know; treated as still running
    /// and reported as-is if the job never settles.
    Other(String),
}

impl JobState {
    /// The client vocabulary label for this state.
    fn client_label(&self) -> String {
        match self {
            Self::InProgress => "running".to_string(),
            Self::Done => "finished".to_string(),
            Self::Failed => "failed".to_string(),
            Self::Cancelled => "cancelled".to_string(),
            Self::Other(state) => state.clone(),
        }
    }
}

impl From<&str> for JobState {
    fn from(state: &str) -> Self {
        match state {
            "IN_PROGRESS" | "in_progress" | "created" | "CREATED" | "queued" | "QUEUED" => {
                Self::InProgress
            }
            "CANCELLED" | "cancelled" | "canceled" | "CANCELED" => Self::Cancelled,
            // The server reports a timed-out job as FAILED on describe;
            // accept the raw registry state too in case a future server
            // stops folding it.
            "FAILED" | "failed" | "TIMED_OUT" | "timed_out" => Self::Failed,
            "DONE" | "done" | "succeeded" | "SUCCEEDED" => Self::Done,
            other => Self::Other(other.to_string()),
        }
    }
}

pub(super) fn job_state_to_client(state: &str) -> String {
    JobState::from(state).client_label()
}

/// The server's account of why a job failed. Absent from older servers, which
/// report only the terminal state.
#[derive(Clone, Deserialize)]
pub(super) struct ReportedFailure {
    #[serde(default)]
    phase: Option<String>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    traceback: Option<String>,
    #[serde(default)]
    retryable: Option<bool>,
    #[serde(default)]
    sql_job_id: Option<String>,
}

/// Forward-compatible `/v1/jobs/pause` wire envelope.
#[derive(Deserialize)]
pub(super) struct PauseJobResponse {
    /// False when the job was already paused, so a repeated pause changed
    /// nothing.
    #[serde(default)]
    pub(super) paused: bool,
    /// The job is finalizing its results and cannot be parked right now.
    #[serde(default)]
    pub(super) committing: bool,
}

/// Forward-compatible `/v1/jobs/resume` wire envelope.
#[derive(Deserialize)]
pub(super) struct ResumeJobResponse {
    #[serde(default)]
    pub(super) resumed: bool,
    /// The pause's worker drain is not confirmed yet.
    #[serde(default)]
    pub(super) still_pausing: bool,
}

/// Forward-compatible `/v1/jobs/describe` wire envelope.
#[derive(Clone, Deserialize)]
pub(super) struct DescribeJobResponse {
    #[serde(default)]
    pub(super) job_id: String,
    #[serde(default)]
    pub(super) attempt_job_id: Option<String>,
    #[serde(default)]
    pub(super) operation_id: Option<String>,
    #[serde(default)]
    pub(super) attempt: Option<u32>,
    #[serde(default)]
    pub(super) retry_of: Option<String>,
    #[serde(default)]
    pub(super) lifecycle_state: Option<String>,
    #[serde(default)]
    pub(super) source_table_version: Option<u64>,
    #[serde(default)]
    pub(super) execution_epoch: Option<i64>,
    #[serde(default)]
    pub(super) job_type: String,
    pub(super) job_state: String,
    #[serde(default)]
    pub(super) creation_ms: i64,
    #[serde(default)]
    pub(super) progress: Option<serde_json::Value>,
    #[serde(default)]
    pub(super) operation_progress: Option<serde_json::Value>,
    #[serde(default)]
    pub(super) phase: Option<String>,
    #[serde(default)]
    pub(super) queue_reason: Option<String>,
    #[serde(default)]
    pub(super) waiting_for_job_id: Option<String>,
    #[serde(default)]
    pub(super) paused_at_millis: Option<i64>,
    #[serde(default)]
    pub(super) spec: serde_json::Value,
    #[serde(default)]
    pub(super) result: Option<serde_json::Value>,
    #[serde(default)]
    pub(super) failure: Option<ReportedFailure>,
}

impl ReportedFailure {
    pub(super) fn into_job_failure(self) -> JobFailure {
        JobFailure {
            phase: self.phase,
            message: self.message,
            traceback: self.traceback,
            retryable: self.retryable,
            sql_job_id: self.sql_job_id,
            source: None,
        }
    }
}

impl DescribeJobResponse {
    fn state(&self) -> JobState {
        JobState::from(self.lifecycle_state.as_deref().unwrap_or(&self.job_state))
    }

    fn into_terminal_result(self, request_id: String) -> TerminalResult {
        TerminalResult::remote(self.result, request_id)
    }

    /// The public description this wire envelope stands for.
    pub(super) fn into_description(self) -> JobDescription {
        let state = self.state().client_label();
        JobDescription {
            job_id: self.job_id,
            attempt_job_id: self.attempt_job_id,
            operation_id: self.operation_id,
            attempt: self.attempt,
            retry_of: self.retry_of,
            lifecycle_state: self
                .lifecycle_state
                .as_deref()
                .map(crate::job::JobState::from),
            source_table_version: self.source_table_version,
            execution_epoch: self.execution_epoch,
            job_type: self.job_type,
            state,
            creation_ms: self.creation_ms,
            progress: self.operation_progress.or(self.progress),
            phase: self.phase,
            queue_reason: self.queue_reason,
            waiting_for_job_id: self.waiting_for_job_id,
            paused_at_millis: self.paused_at_millis,
            spec: self.spec,
            result: self.result,
            failure: self.failure.map(ReportedFailure::into_job_failure),
        }
    }
}

/// One `/v1/jobs/query_events` round trip.
pub(super) async fn fetch_job_events<S: HttpSend>(
    client: &RestfulLanceDbClient<S>,
    body: serde_json::Value,
) -> Result<Vec<RecordBatch>> {
    let request = client.post("/v1/jobs/query_events").json(&body);
    let (request_id, response) = client.send(request).await?;
    let response = client.check_response(&request_id, response).await?;
    let bytes = response.bytes().await.err_to_http(request_id)?;
    let reader = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)?;
    let schema = reader.schema();
    let mut batches = reader.collect::<std::result::Result<Vec<_>, _>>()?;
    // A query that matched nothing still describes the event columns.
    // Keep that schema so callers can build a typed empty result.
    if batches.is_empty() {
        batches.push(RecordBatch::new_empty(schema));
    }
    Ok(batches)
}

pub(super) const SQL_JOB_DETAILS_CAPABILITY: &str = "x-lancedb-sql-job-details";

#[derive(Clone)]
struct SqlJobMonitor {
    client: super::sql::SqlClient,
    namespace: Vec<String>,
}

impl SqlJobMonitor {
    async fn describe(&self, job_id: &str) -> Result<(String, DescribeJobResponse)> {
        let query = self
            .client
            .execute_job_monitor(crate::database::ExecuteQueryRequest {
                query: format!(
                    "SHOW JOB STATUS {} WITH DETAILS FORMAT JSON",
                    super::table::quote_sql_string(job_id)
                ),
                default_namespace_path: self.namespace.clone(),
                parameters: None,
                options: Default::default(),
            })
            .await?;
        let request_id = query.id().to_string();
        let invalid = |message: &str| Error::Runtime {
            message: format!(
                "Invalid SQL job description for {job_id} (request_id={request_id}): {message}"
            ),
        };
        let row = super::sql::receipt::ReceiptRow::read(&query)
            .await?
            .ok_or_else(|| invalid("expected one row"))?;
        let doc = row
            .column("description")
            .and_then(|col| col.as_any().downcast_ref::<StringArray>())
            .filter(|col| !col.is_null(0))
            .ok_or_else(|| invalid("missing description"))?;
        let description: DescribeJobResponse =
            serde_json::from_str(doc.value(0)).map_err(|e| invalid(&e.to_string()))?;
        if description.job_id != job_id {
            return Err(invalid("job ID does not match the requested handle"));
        }
        Ok((request_id, description))
    }
}

pub struct RemoteJob<S: HttpSend> {
    client: RestfulLanceDbClient<S>,
    job_id: String,
    monitor: Option<SqlJobMonitor>,
}

impl<S: HttpSend> RemoteJob<S> {
    pub fn new(client: RestfulLanceDbClient<S>, job_id: String) -> Self {
        Self {
            client,
            job_id,
            monitor: None,
        }
    }

    pub(super) fn with_sql_monitor(
        mut self,
        client: &super::sql::SqlClient,
        namespace: &[String],
    ) -> Self {
        self.monitor = Some(SqlJobMonitor {
            client: client.clone(),
            namespace: namespace.to_vec(),
        });
        self
    }

    pub(super) async fn open(self, sql: Option<&super::sql::SqlClient>) -> Result<crate::job::Job> {
        use super::sql::RegistryJobSupport;

        let legacy_sql = match sql {
            Some(sql) => match sql.registry_job_support().await? {
                RegistryJobSupport::Registry => {
                    let handle = self.with_sql_monitor(sql, &[]);
                    let (_, description) =
                        handle
                            .fetch_description()
                            .await
                            .map_err(|error| match error {
                                Error::Sql { grpc_code: 5, .. } => Error::JobNotFound {
                                    job_id: handle.job_id.clone(),
                                    source: Box::new(error),
                                },
                                error => error,
                            })?;
                    return Ok(crate::job::Job::opened(
                        Box::new(handle),
                        description.into_description(),
                    ));
                }
                RegistryJobSupport::LegacyFlight => Some(sql),
                RegistryJobSupport::NoFlight => None,
            },
            None => None,
        };
        let (_, description, supported) = self.rest_description().await?;
        let handle = match legacy_sql {
            Some(sql)
                if supported
                    && matches!(
                        description.job_type.as_str(),
                        "compact" | "prewarm_page_cache" | "cleanup"
                    ) =>
            {
                self.with_sql_monitor(sql, &[])
            }
            _ => self,
        };
        Ok(crate::job::Job::opened(
            Box::new(handle),
            description.into_description(),
        ))
    }

    pub async fn retry_attempt(&self) -> Result<Self> {
        let request = self
            .client
            .post("/v1/jobs/retry")
            .json(&serde_json::json!({"job_id": self.job_id}));
        let (request_id, response) = self.client.send(request).await?;
        let response = self.client.check_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;
        let response: serde_json::Value =
            serde_json::from_str(&body).map_err(|error| Error::Http {
                source: format!("invalid job retry response: {error}").into(),
                request_id: request_id.clone(),
                status_code: None,
            })?;
        let job_id = response
            .get("job_id")
            .and_then(serde_json::Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| Error::Http {
                source: "job retry response omitted the successor job_id".into(),
                request_id,
                status_code: None,
            })?;
        Ok(Self {
            client: self.client.clone(),
            job_id: job_id.to_owned(),
            monitor: self.monitor.clone(),
        })
    }

    async fn fetch_description(&self) -> Result<(String, DescribeJobResponse)> {
        if let Some(monitor) = &self.monitor {
            return monitor.describe(&self.job_id).await;
        }
        let (request_id, description, _) = self.rest_description().await?;
        Ok((request_id, description))
    }

    async fn rest_description(&self) -> Result<(String, DescribeJobResponse, bool)> {
        let request = self
            .client
            .post("/v1/jobs/describe")
            .json(&serde_json::json!({ "job_id": self.job_id }));
        let (request_id, response) = self.client.send(request).await?;
        let response = self.client.check_response(&request_id, response).await?;
        let supported = response
            .headers()
            .get(SQL_JOB_DETAILS_CAPABILITY)
            .is_some_and(|v| v == "1");
        let body = response.text().await.err_to_http(request_id.clone())?;
        let description: DescribeJobResponse =
            serde_json::from_str(&body).map_err(|e| Error::Http {
                source: format!("failed to parse job description: {}", e).into(),
                request_id: request_id.clone(),
                status_code: None,
            })?;
        Ok((request_id, description, supported))
    }
}

#[async_trait]
impl<S: HttpSend> JobHandle for RemoteJob<S> {
    fn id(&self) -> Option<&str> {
        Some(&self.job_id)
    }

    async fn status(&self) -> Result<String> {
        Ok(self.fetch_description().await?.1.state().client_label())
    }

    async fn describe(&self) -> Result<JobDescription> {
        Ok(self.fetch_description().await?.1.into_description())
    }

    async fn timeline(&self) -> Result<serde_json::Value> {
        let request = self
            .client
            .post("/v1/jobs/timeline")
            .json(&serde_json::json!({"job_id": self.job_id}));
        let (request_id, response) = self.client.send(request).await?;
        let response = self.client.check_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;
        let trace: serde_json::Value =
            serde_json::from_str(&body).map_err(|error| Error::Http {
                source: format!("failed to parse job timeline: {error}").into(),
                request_id: request_id.clone(),
                status_code: None,
            })?;
        if !trace
            .get("traceEvents")
            .is_some_and(serde_json::Value::is_array)
        {
            return Err(Error::Http {
                source: "server response is not Chrome Trace Event JSON; job timeline export requires server support".into(),
                request_id, status_code: None,
            });
        }
        Ok(trace)
    }

    async fn stack(&self, worker_id: &str) -> Result<serde_json::Value> {
        let request = self
            .client
            .post("/v1/jobs/stack")
            .json(&serde_json::json!({"job_id": self.job_id, "worker_id": worker_id}));
        let (request_id, response) = self.client.send(request).await?;
        let response = self.client.check_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;
        let evidence: serde_json::Value =
            serde_json::from_str(&body).map_err(|error| Error::Http {
                source: format!("failed to parse worker stack response: {error}").into(),
                request_id: request_id.clone(),
                status_code: None,
            })?;
        if evidence
            .get("worker_id")
            .and_then(serde_json::Value::as_str)
            != Some(worker_id)
            || !matches!(
                evidence.get("status").and_then(serde_json::Value::as_str),
                Some("captured" | "unavailable" | "unsupported")
            )
            || !evidence
                .get("stacks")
                .is_some_and(serde_json::Value::is_array)
            || !evidence
                .get("execution_epoch")
                .is_some_and(serde_json::Value::is_i64)
        {
            return Err(Error::Http {
                source:
                    "server response is not worker stack evidence; capture requires server support"
                        .into(),
                request_id,
                status_code: None,
            });
        }
        Ok(evidence)
    }

    async fn capture_profile(
        &self,
        worker_id: &str,
        options: FunctionProfileOptions,
    ) -> Result<FunctionProfile> {
        self.capture_profile_inner(worker_id, options).await
    }

    async fn profile_status(&self, profile_id: &str) -> Result<FunctionProfile> {
        self.profile_status_inner(profile_id).await
    }

    async fn profile_artifact(&self, profile_id: &str) -> Result<serde_json::Value> {
        self.profile_artifact_inner(profile_id).await
    }

    async fn stats(&self) -> Result<Option<String>> {
        let request = self
            .client
            .post("/v1/jobs/stats")
            .json(&serde_json::json!({"job_id": self.job_id}));
        let (request_id, response) = self.client.send(request).await?;
        let response = self.client.check_response(&request_id, response).await?;
        let body = response.text().await.err_to_http(request_id.clone())?;
        let response: serde_json::Value =
            serde_json::from_str(&body).map_err(|error| Error::Http {
                source: format!("failed to parse job statistics: {error}").into(),
                request_id: request_id.clone(),
                status_code: None,
            })?;
        if response.get("job_id").and_then(serde_json::Value::as_str) == Some(self.job_id.as_str())
        {
            match response.get("report") {
                Some(serde_json::Value::Null) => return Ok(None),
                Some(serde_json::Value::String(report)) => return Ok(Some(report.clone())),
                _ => {}
            }
        }
        Err(Error::Http {
            source: "server response is not a Function job run report; job statistics require server support".into(),
            request_id,
            status_code: None,
        })
    }

    async fn events(&self, request: JobEventsRequest) -> Result<Vec<RecordBatch>> {
        let mut body = serde_json::json!({ "job_id": self.job_id });
        if let Some(limit) = request.limit {
            body["limit"] = serde_json::Value::from(limit);
        }
        if let Some(filter) = request.filter {
            body["filter"] = serde_json::Value::String(filter);
        }
        if let Some(token) = request.page_token {
            body["page_token"] = serde_json::Value::String(token);
        }
        fetch_job_events(&self.client, body).await
    }

    async fn wait(&self) -> Result<TerminalResult> {
        self.wait_with_progress(None).await
    }

    async fn wait_with_progress(
        &self,
        progress: Option<JobProgressCallback>,
    ) -> Result<TerminalResult> {
        let mut interval = INITIAL_POLL_INTERVAL;
        loop {
            let (request_id, description) = self.fetch_description().await?;
            if let Some(progress) = &progress {
                if let Ok(mut callback) = progress.lock() {
                    callback(&description.clone().into_description());
                } else {
                    log::warn!("job {} progress callback lock was poisoned", self.job_id);
                }
            }
            match description.state() {
                JobState::Done => return Ok(description.into_terminal_result(request_id)),
                JobState::Failed => {
                    let mut failure = description
                        .failure
                        .map(ReportedFailure::into_job_failure)
                        .unwrap_or_default();
                    // The responding query node may have upgraded since this job
                    // failed. Only its persisted terminal writer identifies the failure.
                    if let Some(server) = description
                        .result
                        .as_ref()
                        .and_then(|result| result.get("terminal_server"))
                        .and_then(|server| {
                            serde_json::from_value::<crate::server_info::ServerBuildInfo>(
                                server.clone(),
                            )
                            .ok()
                        })
                    {
                        let provenance = format!("[server: {server}]");
                        failure.message = Some(match failure.message {
                            Some(message) => format!("{message} {provenance}"),
                            None => provenance,
                        });
                    }
                    return Err(Error::JobFailed {
                        job_id: Some(self.job_id.clone()),
                        failure: Box::new(failure),
                    });
                }
                JobState::Cancelled => {
                    return Err(Error::JobCancelled {
                        job_id: Some(self.job_id.clone()),
                    });
                }
                JobState::InProgress => {}
                JobState::Other(ref state) => {
                    log::debug!("job {} is in unrecognized state {state}", self.job_id)
                }
            }
            sleep(interval).await;
            interval = (interval * 2).min(MAX_POLL_INTERVAL);
        }
    }

    async fn cancel(&self) -> Result<()> {
        let request = self
            .client
            .post("/v1/jobs/cancel")
            .json(&serde_json::json!({ "job_id": self.job_id }));
        let (request_id, response) = self.client.send(request).await?;
        self.client
            .check_response(&request_id, response)
            .await
            .map(|_| ())
    }

    async fn retry(&self) -> Result<Box<dyn JobHandle>> {
        Ok(Box::new(self.retry_attempt().await?))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;

    use crate::Result;
    use crate::function::{FunctionVersion, RefreshColumnResult};
    use crate::job::{Job, JobHandle, JobProgressCallback, JobWaitOptions, TerminalResult};
    use crate::remote::client::test_utils::client_with_handler;

    use super::{DescribeJobResponse, RemoteJob};

    const FUNCTION_JOB: &str =
        include_str!("../../tests/fixtures/first_class_functions/v1/remote_function_job.json");
    const REFRESH_JOB: &str =
        include_str!("../../tests/fixtures/first_class_functions/v1/remote_refresh_job.json");
    const UNIT_JOB: &str =
        include_str!("../../tests/fixtures/first_class_functions/v1/remote_unit_job.json");
    const MISSING_RESULT_JOB: &str = r#"{"job_state":"DONE"}"#;

    #[tokio::test(start_paused = true)]
    async fn timed_wait_stops_polling_and_can_resume_or_reopen_typed_maintenance_jobs() {
        for job_type in ["compact", "prewarm_page_cache"] {
            let done = Arc::new(AtomicBool::new(false));
            let describes = Arc::new(AtomicUsize::new(0));
            let complete = done.clone();
            let seen = describes.clone();
            let expected = if job_type == "compact" {
                serde_json::json!({"partial_commit":false,"rows_succeeded":12,"rows_failed":0,"completion_percentage":100})
            } else {
                serde_json::json!({"table_version":42,"executors_targeted":2,"executors_completed":2,"fragments_selected":4})
            };
            let payload = expected.clone();
            let client =
                client_with_handler(move |request| {
                    assert_eq!(request.url().path(), "/v1/jobs/describe");
                    seen.fetch_add(1, Ordering::SeqCst);
                    let finished = complete.load(Ordering::SeqCst);
                    http::Response::builder().status(200).body(serde_json::json!({
                    "job_id":"bounded-job", "job_type":job_type,
                    "job_state":if finished {"DONE"} else {"IN_PROGRESS"},
                    "result":if finished {payload.clone()} else {serde_json::Value::Null},
                }).to_string()).unwrap()
                });
            let handle = RemoteJob::new(client.clone(), "bounded-job".into());
            let description = handle.describe().await.unwrap();
            let job = Job::opened(Box::new(handle), description)
                .into_typed::<serde_json::Value>()
                .unwrap();
            let observations = Arc::new(Mutex::new(Vec::new()));
            let updates = observations.clone();
            let options = JobWaitOptions::new()
                .timeout(Duration::from_millis(50))
                .progress(move |description| {
                    updates.lock().unwrap().push(description.state.clone())
                });
            // Bound a regression that accidentally ignores the wait deadline.
            let eventual_completion = done.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                eventual_completion.store(true, Ordering::SeqCst);
            });
            let error = job.wait_with_options(options.clone()).await.unwrap_err();
            assert!(matches!(error, crate::Error::Timeout { .. }));
            assert!(error.to_string().contains("bounded-job"));
            assert!(error.to_string().contains("Connection::open_job"));
            assert_eq!(job.state().as_deref(), Some("running"));
            assert_eq!(describes.load(Ordering::SeqCst), 2);
            tokio::time::advance(Duration::from_secs(2)).await;
            tokio::task::yield_now().await;
            assert_eq!(
                describes.load(Ordering::SeqCst),
                2,
                "timed-out poller must stop"
            );
            assert_eq!(*observations.lock().unwrap(), ["running"]);
            done.store(true, Ordering::SeqCst);
            let result = job
                .wait_with_options(options.timeout(Duration::from_secs(1)))
                .await
                .unwrap();
            assert_eq!(result, expected);
            assert_eq!(*observations.lock().unwrap(), ["running", "finished"]);
            let handle = RemoteJob::new(client, "bounded-job".into());
            let description = handle.describe().await.unwrap();
            let reopened = Job::opened(Box::new(handle), description)
                .into_typed::<serde_json::Value>()
                .unwrap();
            assert_eq!(
                reopened
                    .wait_with_options(JobWaitOptions::new().timeout(Duration::from_secs(1)))
                    .await
                    .unwrap(),
                result
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn one_wait_timeout_does_not_interrupt_another_waiter() {
        let done = Arc::new(AtomicBool::new(false));
        let complete = done.clone();
        let client = client_with_handler(move |request| {
            assert_eq!(request.url().path(), "/v1/jobs/describe");
            http::Response::builder().status(200).body(serde_json::json!({
                "job_state":if complete.load(Ordering::SeqCst) {"DONE"} else {"IN_PROGRESS"},
            }).to_string()).unwrap()
        });
        let job = Job::new(Box::new(RemoteJob::new(client, "shared-job".into())));
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            done.store(true, Ordering::SeqCst);
        });
        let (short, long) = tokio::join!(
            job.wait_with_options(JobWaitOptions::new().timeout(Duration::from_millis(50))),
            job.wait_with_options(JobWaitOptions::new().timeout(Duration::from_secs(1))),
        );
        assert!(matches!(short, Err(crate::Error::Timeout { .. })));
        long.unwrap();
        assert_eq!(job.state().as_deref(), Some("finished"));
    }

    #[tokio::test]
    async fn stack_preserves_availability_and_uses_the_selected_worker() {
        for status in ["captured", "unsupported", "unavailable"] {
            let client = client_with_handler(move |request| {
                assert_eq!(request.url().path(), "/v1/jobs/stack");
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                assert_eq!(
                    body,
                    serde_json::json!({"job_id":"job-1", "worker_id":"worker-1"})
                );
                http::Response::builder().status(200).body(serde_json::json!({
                    "worker_id":"worker-1", "status":status, "execution_epoch":1, "stacks":[], "omitted_sessions":0
                }).to_string()).unwrap()
            });
            let job = Job::new(Box::new(RemoteJob::new(client, "job-1".into())));
            assert_eq!(job.stack("worker-1").await.unwrap()["status"], status);
        }
    }

    #[tokio::test]
    async fn stack_rejects_unrelated_responses_and_preserves_authorization_errors() {
        for body in [
            "{}",
            r#"{"worker_id":"other","status":"captured","execution_epoch":1,"stacks":[]}"#,
        ] {
            let client = client_with_handler(move |_| {
                http::Response::builder().status(200).body(body).unwrap()
            });
            assert!(matches!(
                RemoteJob::new(client, "job-1".into())
                    .stack("worker-1")
                    .await
                    .unwrap_err(),
                crate::Error::Http { .. }
            ));
        }
        let client = client_with_handler(|_| {
            http::Response::builder()
                .status(403)
                .body("access denied")
                .unwrap()
        });
        assert!(
            RemoteJob::new(client, "job-1".into())
                .stack("worker-1")
                .await
                .unwrap_err()
                .to_string()
                .contains("403")
        );
    }

    #[tokio::test]
    async fn wait_preserves_a_timed_out_attempt_without_an_extra_status_request() {
        let requests = Arc::new(AtomicUsize::new(0));
        let observed = requests.clone();
        let client = client_with_handler(move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
            http::Response::builder()
                .status(200)
                .body(r#"{"job_state":"FAILED","lifecycle_state":"timed_out"}"#.to_string())
                .unwrap()
        });
        let job = Job::new(Box::new(RemoteJob::new(client, "attempt-1".to_string())));
        for _ in 0..2 {
            assert!(matches!(
                job.wait().await,
                Err(crate::Error::JobFailed { .. })
            ));
            assert_eq!(job.state().as_deref(), Some("failed"));
            assert_eq!(job.lifecycle_state(), Some(crate::JobState::TimedOut));
        }
        assert_eq!(requests.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn local_and_remote_jobs_share_terminal_state_contract() {
        for remote in [false, true] {
            for state in [
                crate::JobState::Succeeded,
                crate::JobState::Failed,
                crate::JobState::Canceled,
            ] {
                let job = if remote {
                    let response_state = state.as_str().to_string();
                    let client = client_with_handler(move |request| {
                        let body = if request.url().path() == "/v1/jobs/cancel" {
                            "{}".to_string()
                        } else {
                            serde_json::json!({
                                "job_id": "attempt-2", "operation_id": "attempt-1", "attempt": 2,
                                "retry_of": "attempt-1", "job_state": "IN_PROGRESS",
                                "lifecycle_state": response_state, "source_table_version": 7, "execution_epoch": 3,
                            }).to_string()
                        };
                        http::Response::builder().status(200).body(body).unwrap()
                    });
                    Job::new(Box::new(RemoteJob::new(client, "attempt-2".to_string())))
                } else {
                    match state {
                        crate::JobState::Succeeded => Job::spawned(tokio::spawn(async { Ok(()) })),
                        crate::JobState::Failed => Job::spawned(tokio::spawn(async {
                            Err::<(), _>(crate::Error::Runtime {
                                message: "failed".to_string(),
                            })
                        })),
                        _ => Job::spawned(tokio::spawn(std::future::pending::<Result<()>>())),
                    }
                };
                if state == crate::JobState::Canceled {
                    job.cancel().await.unwrap();
                }
                for _ in 0..2 {
                    let result = job.wait().await;
                    match state {
                        crate::JobState::Succeeded => result.unwrap(),
                        crate::JobState::Failed => {
                            assert!(matches!(result, Err(crate::Error::JobFailed { .. })))
                        }
                        _ => assert!(matches!(result, Err(crate::Error::JobCancelled { .. }))),
                    }
                    assert_eq!(job.lifecycle_state(), Some(state.clone()));
                    assert_eq!(job.status_typed().await.unwrap(), state);
                }
                let identity = job.job_id().unwrap();
                let operation = job.operation_id();
                let mapped = job.map(|()| 7);
                assert_eq!(mapped.job_id().as_deref(), Some(identity.as_str()));
                assert_eq!(mapped.operation_id(), operation);
                if remote {
                    assert_eq!(mapped.retry_of().as_deref(), Some("attempt-1"));
                    assert_eq!(mapped.attempt(), Some(2));
                    assert_eq!(mapped.source_table_version(), Some(7));
                } else {
                    uuid::Uuid::parse_str(&identity).unwrap();
                    assert_eq!(mapped.attempt(), Some(1));
                }
            }
        }
    }

    #[tokio::test]
    async fn unknown_detailed_state_never_inherits_legacy_success() {
        let client = client_with_handler(|_| {
            http::Response::builder().status(200).body(
            r#"{"job_id":"job-1","job_state":"DONE","lifecycle_state":"publishing_in_future","result":null}"#
        ).unwrap()
        });
        let job = Job::new(Box::new(RemoteJob::new(client, "job-1".to_string())));
        assert_eq!(job.status().await.unwrap(), "publishing_in_future");
        let state = job.status_typed().await.unwrap();
        assert_eq!(state.as_str(), "publishing_in_future");
        assert!(!state.is_success());
        assert!(!state.is_terminal());
        assert!(matches!(
            job.wait_with_options(JobWaitOptions::new().timeout(Duration::from_millis(1)))
                .await,
            Err(crate::Error::Timeout { .. })
        ));
        assert_eq!(job.lifecycle_state(), Some(state));
    }

    #[tokio::test]
    async fn operation_handles_report_the_selected_attempt_without_changing_id() {
        let client = client_with_handler(|_| {
            http::Response::builder()
                .status(200)
                .body(
                    serde_json::json!({"job_id":"operation-1", "attempt_job_id":"attempt-2",
                    "operation_id":"operation-1", "attempt":2, "retry_of":"operation-1",
                    "job_state":"IN_PROGRESS", "lifecycle_state":"queued"})
                    .to_string(),
                )
                .unwrap()
        });
        let job = Job::new(Box::new(RemoteJob::new(client, "operation-1".into())));
        assert_eq!(job.status_typed().await.unwrap(), crate::JobState::Queued);
        assert_eq!(job.id(), Some("operation-1"));
        assert_eq!(job.job_id().as_deref(), Some("attempt-2"));
        assert_eq!(job.operation_id().as_deref(), Some("operation-1"));
        assert_eq!(job.attempt(), Some(2));
    }

    #[tokio::test]
    async fn retry_preserves_the_typed_result_decoder_and_exact_predecessor() {
        let client = client_with_handler(|request| {
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            let response = if request.url().path() == "/v1/jobs/retry" {
                assert_eq!(body["job_id"], "attempt-1");
                serde_json::json!({"job_id": "attempt-2"})
            } else {
                assert_eq!(body["job_id"], "attempt-2");
                serde_json::json!({"job_id": "attempt-2", "operation_id": "attempt-1", "attempt": 2,
                    "retry_of": "attempt-1", "job_state": "DONE", "lifecycle_state": "succeeded", "result": 41})
            };
            http::Response::builder()
                .status(200)
                .body(response.to_string())
                .unwrap()
        });
        let job = Job::<u64>::new_typed(Box::new(RemoteJob::new(client, "attempt-1".to_string())))
            .map(|value| value + 1);
        let successor = job.retry().await.unwrap();
        assert_eq!(successor.id(), Some("attempt-2"));
        assert_eq!(successor.wait().await.unwrap(), 42);
        successor.refresh().await.unwrap();
        assert_eq!(successor.operation_id().as_deref(), Some("attempt-1"));
        assert_eq!(successor.attempt(), Some(2));
        assert_eq!(successor.retry_of().as_deref(), Some("attempt-1"));
    }

    #[tokio::test]
    async fn local_and_remote_wait_timeouts_leave_jobs_waitable() {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let local = Job::spawned(tokio::spawn(async move {
            receiver.await.map_err(|error| crate::Error::Runtime {
                message: error.to_string(),
            })
        }));
        assert!(matches!(
            local
                .wait_with_options(JobWaitOptions::new().timeout(Duration::from_millis(1)))
                .await,
            Err(crate::Error::Timeout { .. })
        ));
        sender.send(7).unwrap();
        assert_eq!(local.wait().await.unwrap(), 7);

        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let observed = done.clone();
        let client = client_with_handler(move |request| {
            assert_eq!(request.url().path(), "/v1/jobs/describe");
            http::Response::builder().status(200).body(serde_json::json!({
                "job_state": if observed.load(Ordering::SeqCst) { "DONE" } else { "IN_PROGRESS" }, "result": 7
            }).to_string()).unwrap()
        });
        let remote = Job::<u64>::new_typed(Box::new(RemoteJob::new(client, "job-1".to_string())));
        assert!(matches!(
            remote
                .wait_with_options(JobWaitOptions::new().timeout(Duration::from_millis(1)))
                .await,
            Err(crate::Error::Timeout { .. })
        ));
        done.store(true, Ordering::SeqCst);
        assert_eq!(remote.wait().await.unwrap(), 7);
    }

    #[tokio::test]
    async fn stats_reads_report_verbatim_and_preserves_unavailable_without_waiting() {
        let requests = Arc::new(AtomicUsize::new(0));
        let seen = requests.clone();
        let report = "Function job: finished\nWorker utilization: unavailable\n";
        let client = client_with_handler(move |request| {
            assert_eq!(request.method(), reqwest::Method::POST);
            assert_eq!(request.url().path(), "/v1/jobs/stats");
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            assert_eq!(body, serde_json::json!({"job_id":"job-1"}));
            let response = if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                serde_json::json!({"job_id":"job-1","profile":null,"report":null})
            } else {
                serde_json::json!({"job_id":"job-1","profile":{"future_field":17},"report":report})
            };
            http::Response::builder()
                .status(200)
                .body(response.to_string())
                .unwrap()
        });
        let job = Job::new(Box::new(RemoteJob::new(client, "job-1".to_string())));
        assert_eq!(job.stats().await.unwrap(), None);
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        assert_eq!(job.stats().await.unwrap().as_deref(), Some(report));
        assert_eq!(requests.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn stats_rejects_malformed_or_unrelated_responses() {
        for body in [
            "{",
            r#"{"job_id":"job-1"}"#,
            r#"{"job_id":"job-1","report":7}"#,
            r#"{"job_id":"another-job","report":"a report"}"#,
        ] {
            let client = client_with_handler(move |_| {
                http::Response::builder().status(200).body(body).unwrap()
            });
            let error = RemoteJob::new(client, "job-1".to_string())
                .stats()
                .await
                .unwrap_err();
            assert!(matches!(error, crate::Error::Http { .. }));
            assert!(error.to_string().contains("job statistics"));
        }
    }

    #[tokio::test]
    async fn stats_preserves_not_found_errors() {
        let client = client_with_handler(|_| {
            http::Response::builder()
                .status(404)
                .body("job not found")
                .unwrap()
        });
        let error = RemoteJob::new(client, "missing".to_string())
            .stats()
            .await
            .unwrap_err();
        match error {
            crate::Error::Http { status_code, .. } => {
                assert_eq!(status_code, Some(reqwest::StatusCode::NOT_FOUND));
            }
            other => panic!("expected HTTP 404, got {other:?}"),
        }
    }

    struct FixtureRemoteJob(&'static str);

    #[async_trait]
    impl JobHandle for FixtureRemoteJob {
        async fn status(&self) -> Result<String> {
            Ok("finished".to_string())
        }

        async fn wait(&self) -> Result<TerminalResult> {
            let description: DescribeJobResponse =
                serde_json::from_str(self.0).expect("remote job fixture");
            Ok(description.into_terminal_result("fixture-request".to_string()))
        }

        async fn cancel(&self) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn typed_remote_job_fixtures_decode_terminal_results() {
        let function = Job::<FunctionVersion>::new_typed(Box::new(FixtureRemoteJob(FUNCTION_JOB)));
        let result = function.wait().await.expect("typed FunctionVersion result");
        assert_eq!(result.version(), "1");

        let refresh =
            Job::<RefreshColumnResult>::new_typed(Box::new(FixtureRemoteJob(REFRESH_JOB)));
        let result = refresh.wait().await.expect("typed RefreshColumnResult");
        assert_eq!(result.rows_assigned, 999_998_800);
        assert_eq!(result.rows_filled(), result.rows_assigned);

        let unit = Job::new(Box::new(FixtureRemoteJob(UNIT_JOB)));
        unit.wait()
            .await
            .expect("unit result ignores additive remote payloads");
    }

    #[tokio::test]
    async fn typed_remote_job_requires_a_terminal_result() {
        let typed =
            Job::<RefreshColumnResult>::new_typed(Box::new(FixtureRemoteJob(MISSING_RESULT_JOB)));
        let error = typed.wait().await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("successful typed job response did not contain a result")
        );
    }

    #[tokio::test]
    async fn reopened_job_preserves_its_description_and_decodes_the_terminal_result() {
        let description: DescribeJobResponse = serde_json::from_str(REFRESH_JOB).unwrap();
        let job = Job::opened(
            Box::new(FixtureRemoteJob(REFRESH_JOB)),
            description.into_description(),
        );
        let raw_result = job.result();
        let job = job.into_typed::<RefreshColumnResult>().unwrap();

        assert_eq!(job.job_type().as_deref(), Some("refresh_function_columns"));
        assert_eq!(job.state().as_deref(), Some("finished"));
        assert_eq!(job.creation_ms(), Some(1787270400001));
        assert_eq!(job.result(), raw_result);
        assert_eq!(job.wait().await.unwrap().rows_assigned, 999_998_800);
        assert_eq!(job.wait().await.unwrap().published_version, Some(919));

        let missing = Job::new(Box::new(FixtureRemoteJob(MISSING_RESULT_JOB)))
            .into_typed::<RefreshColumnResult>()
            .unwrap();
        assert!(missing.wait().await.is_err());
    }

    /// Five in-progress polls then done: 0.2 + 0.4 + 0.8 + 1 + 1 s of waiting.
    /// Under the old 5 s cap the same job would have waited 10 s.
    #[tokio::test(start_paused = true)]
    async fn wait_polls_at_most_every_second() {
        let describes = Arc::new(AtomicUsize::new(0));
        let seen = describes.clone();
        let client = client_with_handler(move |request| {
            assert_eq!(request.url().path(), "/v1/jobs/describe");
            let n = seen.fetch_add(1, Ordering::SeqCst);
            let body = if n < 5 {
                r#"{"job_state":"IN_PROGRESS"}"#.to_string()
            } else {
                UNIT_JOB.to_string()
            };
            http::Response::builder().status(200).body(body).unwrap()
        });
        let started = tokio::time::Instant::now();
        RemoteJob::new(client, "job-1".to_string())
            .wait()
            .await
            .expect("unit job completes");
        assert_eq!(describes.load(Ordering::SeqCst), 6);
        assert_eq!(started.elapsed(), Duration::from_millis(3400));
    }

    #[test]
    fn remote_wire_unknown_fields_are_forward_decodable() {
        let response: DescribeJobResponse =
            serde_json::from_str(FUNCTION_JOB).expect("function job fixture");
        assert_eq!(response.job_state, "DONE");
    }

    #[test]
    fn describe_decodes_progress_queue_and_pause_fields() {
        let response: DescribeJobResponse = serde_json::from_str(
            r#"{
                "job_id":"job-1",
                "job_type":"refresh_column",
                "job_state":"IN_PROGRESS",
                "creation_ms":10,
                "progress":{"rows_planned":10,"rows_computed":4},
                "phase":"initializing",
                "queue_reason":"waiting for capacity",
                "waiting_for_job_id":"job-0",
                "paused_at_millis":20
            }"#,
        )
        .expect("progress fields");
        let description = response.into_description();
        let snapshot = description.progress_snapshot();
        assert_eq!(snapshot["state"], "running");
        assert_eq!(snapshot["phase"], "initializing");
        assert_eq!(snapshot["rows_planned"], 10);
        assert_eq!(snapshot["rows_computed"], 4);
        assert_eq!(snapshot["queue_reason"], "waiting for capacity");
        assert_eq!(snapshot["waiting_for_job_id"], "job-0");
        assert_eq!(snapshot["paused"], true);
        assert_eq!(snapshot["paused_at_millis"], 20);
    }

    #[test]
    fn describe_progress_reports_stable_unpaused_state() {
        let response: DescribeJobResponse = serde_json::from_str(
            r#"{
                "job_id":"job-1",
                "job_type":"refresh_column",
                "job_state":"IN_PROGRESS",
                "creation_ms":10
            }"#,
        )
        .expect("job description");
        let snapshot = response.into_description().progress_snapshot();
        assert_eq!(snapshot["paused"], false);
        assert!(snapshot.get("paused_at_millis").is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn wait_progress_observes_the_existing_poll_loop() {
        let describes = Arc::new(AtomicUsize::new(0));
        let seen = describes.clone();
        let client = client_with_handler(move |request| {
            assert_eq!(request.url().path(), "/v1/jobs/describe");
            let n = seen.fetch_add(1, Ordering::SeqCst);
            let body = if n == 0 {
                r#"{"job_state":"IN_PROGRESS","job_type":"refresh_column","progress":{"rows_planned":10,"rows_computed":4}}"#
            } else {
                r#"{"job_state":"DONE","job_type":"refresh_column","progress":{"rows_planned":10,"rows_computed":10},"result":null}"#
            };
            http::Response::builder().status(200).body(body).unwrap()
        });
        let snapshots = Arc::new(Mutex::new(Vec::new()));
        let observed = snapshots.clone();
        let progress: JobProgressCallback = Arc::new(Mutex::new(
            move |description: &crate::database::JobDescription| {
                observed
                    .lock()
                    .expect("snapshot lock")
                    .push(description.progress_snapshot());
            },
        ));

        RemoteJob::new(client, "job-1".to_string())
            .wait_with_progress(Some(progress))
            .await
            .expect("unit job completes");

        let snapshots = snapshots.lock().expect("snapshot lock");
        assert_eq!(snapshots.len(), 2);
        assert_eq!(snapshots[0]["rows_computed"], 4);
        assert_eq!(snapshots[1]["state"], "finished");
        assert_eq!(snapshots[1]["rows_computed"], 10);
    }

    #[test]
    fn reported_failure_fields_are_passed_through() {
        let response: DescribeJobResponse = serde_json::from_str(
            r#"{
                "job_state":"FAILED",
                "failure":{
                    "phase":"initialize",
                    "message":"worker initialization timed out",
                    "retryable":true,
                    "sql_job_id":"job-1"
                }
            }"#,
        )
        .expect("failure description");
        let failure = response
            .failure
            .expect("the wire response has a failure")
            .into_job_failure();
        assert_eq!(failure.phase.as_deref(), Some("initialize"));
        assert_eq!(
            failure.message.as_deref(),
            Some("worker initialization timed out")
        );
        assert_eq!(failure.retryable, Some(true));
        assert_eq!(failure.sql_job_id.as_deref(), Some("job-1"));
    }

    #[tokio::test]
    async fn wait_failure_uses_persisted_terminal_build() {
        let server = serde_json::json!({
            "release": "1.13.0-beta.0",
            "git_sha": "2a7874ecd589",
            "build_date": "2026-11-12T22:45:43Z"
        });
        for result in [
            serde_json::Value::Null,
            serde_json::json!({"terminal_server": null}),
            serde_json::json!({"terminal_server": {"release": "incomplete"}}),
            serde_json::json!({"terminal_server": server}),
        ] {
            let known_build = result["terminal_server"] == server;
            let response = serde_json::json!({
                "job_id": "job-1",
                "job_state": "FAILED",
                "failure": {
                    "phase": "function_refresh_attempt_failed",
                    "message": "ValueError: corrupt frame at frame_index=207",
                    "traceback": "Traceback: original user code",
                    "retryable": false
                },
                "result": result
            });
            let client = client_with_handler(move |request| {
                assert_eq!(request.url().path(), "/v1/jobs/describe");
                http::Response::builder()
                    .status(200)
                    .header(
                        "x-lancedb-server-build",
                        r#"{"release":"2.0.0","git_sha":"new-query-node"}"#,
                    )
                    .body(response.to_string())
                    .unwrap()
            });
            let job = RemoteJob::new(client, "job-1".to_string());
            let description = job.describe().await.unwrap();
            assert_eq!(
                description.result.as_ref(),
                (!result.is_null()).then_some(&result)
            );
            assert_eq!(
                description.failure.unwrap().message.as_deref(),
                Some("ValueError: corrupt frame at frame_index=207")
            );
            let error = job.wait().await.err().expect("failed job");
            let mut expected =
                "Job job-1 failed: ValueError: corrupt frame at frame_index=207".to_string();
            if known_build {
                expected.push_str(
                    " [server: 1.13.0-beta.0 (git 2a7874ecd589, built 2026-11-12T22:45:43Z)]",
                );
            }
            expected.push_str(" (in function_refresh_attempt_failed)");
            assert_eq!(error.to_string(), expected);
            let crate::error::Error::JobFailed { job_id, failure } = error else {
                panic!("expected JobFailed");
            };
            assert_eq!(job_id.as_deref(), Some("job-1"));
            assert_eq!(
                failure.traceback.as_deref(),
                Some("Traceback: original user code")
            );
            assert_eq!(failure.retryable, Some(false));
        }
    }
}
