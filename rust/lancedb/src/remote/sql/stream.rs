// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! SQL submitted on one call, with either streamed rows or a polling handoff.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::sql::{Any, CommandStatementQuery, ProstMessageExt};
use arrow_flight::{FlightDescriptor, PollInfo, Ticket};
use arrow_schema::SchemaRef;
use futures::TryStreamExt;
use prost::Message;
use tokio::sync::{Notify, mpsc};
use uuid::Uuid;

use super::{
    ABANDONED_QUERY_RETENTION, DEFAULT_READ_TIMEOUT, ResultEndpointStream, ResultStartGuard,
    SqlClientInner, TERMINAL_QUERY_RETENTION, resolve_timeout, sql_error, sql_flight_error,
    sql_result_stream, sql_status_error, with_overall_timeout,
};
use crate::arrow::SendableRecordBatchStream;
use crate::error::{Error, Result};
use crate::sql::{QueryDescription, QueryHandle, QueryStatus};

#[derive(Clone, Debug, PartialEq, Eq)]
enum Lifecycle {
    Running,
    /// Every row has been received.
    Finished,
    Cancelled,
    Failed(String),
}

/// A failed statement, keeping the message `describe` reports it with -- not
/// `Runtime error: …` again when `describe` wraps it in a runtime error.
fn failure(error: &Error) -> Lifecycle {
    Lifecycle::Failed(match error {
        Error::Runtime { message } => message.clone(),
        other => other.to_string(),
    })
}

/// A statement streaming on its initial `DoGet` or `DoExchange` call.
pub(super) struct StreamingQuery {
    id: Uuid,
    client: Arc<SqlClientInner>,
    /// The call's rows, until a reader takes them or a cancellation drops them.
    response: StdMutex<Option<ResultEndpointStream>>,
    lifecycle: StdMutex<Lifecycle>,
    cancelled: Notify,
    terminal_at: OnceLock<Instant>,
    last_accessed: StdMutex<Instant>,
    job_id: StdMutex<Option<String>>,
    deadline_task: StdMutex<Option<tokio::task::AbortHandle>>,
}

struct PreparedStream {
    schema: SchemaRef,
    first: Option<RecordBatch>,
    rest: Option<ResultEndpointStream>,
}

/// The call's rows while a reader waits for their first batch.
///
/// A reader whose future is dropped mid-wait -- its caller gave up, or its
/// task was cancelled -- puts them back, so the next reader finds the query as
/// this one did. A query cancelled meanwhile has its rows dropped instead,
/// which ends the call.
struct Borrowed<'a> {
    query: &'a StreamingQuery,
    rows: Option<ResultEndpointStream>,
}

impl Borrowed<'_> {
    fn get(&mut self) -> &mut ResultEndpointStream {
        self.rows.as_mut().expect("rows are borrowed until kept")
    }

    fn keep(mut self) -> ResultEndpointStream {
        self.rows.take().expect("rows are borrowed until kept")
    }
}

impl Drop for Borrowed<'_> {
    fn drop(&mut self) {
        let Some(rows) = self.rows.take() else {
            return;
        };
        // Checked under the response lock: `cancel` settles first and takes
        // the response after, so rows put back here are never missed by it.
        let mut response = self.query.response.lock().unwrap();
        if *self.query.lifecycle.lock().unwrap() == Lifecycle::Running {
            *response = Some(rows);
        }
    }
}

pub(super) const PROTOCOL_HEADER: &str = "lancedb-sql-protocol";
pub(super) const PROTOCOL_VERSION: &str = "adaptive-v1";
const MATERIALIZED_VIEW_JOB_HANDLE_HEADER: &str = "x-lancedb-mv-job-handle";
const MATERIALIZED_VIEW_JOB_HANDLE_VALUE: &str = "early";
const MATERIALIZED_VIEW_JOB_HANDLE_ACK: &[u8] = b"early-v1";
const RESPONSE_TYPE_URL: &str = "type.googleapis.com/lancedb.sql.QueryResponse";

#[derive(Clone, PartialEq, Message)]
pub(super) struct QueryResponse {
    #[prost(message, optional, tag = "1")]
    pub poll_info: Option<PollInfo>,
}

#[derive(Clone, PartialEq, Message)]
struct CommandTicket {
    #[prost(bytes = "vec", tag = "2")]
    command: Vec<u8>,
}

pub(super) enum Submission {
    Stream(ResultEndpointStream),
    Deferred(PollInfo),
}

pub(super) struct OpenedSubmission {
    pub(super) submission: Submission,
    pub(super) materialized_view_job_handle_supported: bool,
    pub(super) job_id: Option<String>,
}

impl StreamingQuery {
    pub(super) async fn open(
        client: Arc<SqlClientInner>,
        query: &str,
        parameters: Option<RecordBatch>,
        default_namespace_path: &[String],
        materialized_view_job_handle: bool,
    ) -> Result<OpenedSubmission> {
        if let Some(parameters) = &parameters
            && parameters.num_rows() != 1
        {
            return Err(Error::InvalidInput {
                message: format!(
                    "SQL query parameters must be exactly one row, got {}",
                    parameters.num_rows()
                ),
            });
        }
        let request_id = Uuid::new_v4().to_string();
        let read_timeout = resolve_timeout(
            client.client_config.timeout_config.read_timeout,
            "LANCE_CLIENT_READ_TIMEOUT",
            Some(DEFAULT_READ_TIMEOUT),
        )?
        .unwrap();
        let command = CommandStatementQuery {
            query: query.to_string(),
            transaction_id: None,
        }
        .as_any()
        .encode_to_vec();
        let connection = client.connection(&request_id).await?;
        let headers = client.headers(default_namespace_path, &request_id).await?;
        let mut metadata = super::client_with_headers(connection.client.clone(), &headers)?
            .metadata()
            .clone();
        metadata.insert(PROTOCOL_HEADER, PROTOCOL_VERSION.parse().unwrap());
        if materialized_view_job_handle {
            metadata.insert(
                MATERIALIZED_VIEW_JOB_HANDLE_HEADER,
                MATERIALIZED_VIEW_JOB_HANDLE_VALUE.parse().unwrap(),
            );
        }
        let mut flight = connection.client.clone();
        let response = if let Some(parameters) = parameters {
            let messages = FlightDataEncoderBuilder::new()
                .with_flight_descriptor(Some(FlightDescriptor::new_cmd(command)))
                .with_schema(parameters.schema())
                .build(futures::stream::iter([Ok(parameters)]))
                .try_collect::<Vec<_>>()
                .await
                .map_err(|error| sql_flight_error(&request_id, &error))?;
            let mut request = tonic::Request::new(futures::stream::iter(messages));
            *request.metadata_mut() = metadata;
            client.set_execution_timeout(&mut request);
            tokio::time::timeout(read_timeout, flight.do_exchange(request)).await
        } else {
            let mut request =
                tonic::Request::new(Ticket::new(CommandTicket { command }.encode_to_vec()));
            *request.metadata_mut() = metadata;
            client.set_execution_timeout(&mut request);
            tokio::time::timeout(read_timeout, flight.do_get(request)).await
        }
        .map_err(|_| {
            sql_error(
                &request_id,
                format!(
                    "SQL query submission timed out{}",
                    connection.endpoint_context(client.endpoint_hint)
                ),
            )
        })?
        .map_err(|error| connection.status_error(&request_id, &error, client.endpoint_hint))?;
        let response_job_id = super::sql_job_id_from_metadata(response.metadata());
        let negotiated = response
            .metadata()
            .get(PROTOCOL_HEADER)
            .is_some_and(|value| value == PROTOCOL_VERSION);
        let mut response_stream = response.into_inner();
        if negotiated {
            let first = tokio::time::timeout(read_timeout, response_stream.message())
                .await
                .map_err(|_| sql_error(&request_id, "SQL query handoff timed out"))?
                .map_err(|error| sql_status_error(&request_id, &error))?
                .ok_or_else(|| {
                    sql_error(&request_id, "SQL response omitted its execution decision")
                })?;
            if !first.data_header.is_empty() || !first.data_body.is_empty() {
                return Err(sql_error(
                    &request_id,
                    "SQL response sent rows before its execution decision",
                ));
            }
            let envelope =
                Any::decode(first.app_metadata).map_err(|error| sql_error(&request_id, error))?;
            if envelope.type_url != RESPONSE_TYPE_URL {
                return Err(sql_error(
                    &request_id,
                    "SQL response returned an unknown execution decision",
                ));
            }
            let decision = QueryResponse::decode(envelope.value)
                .map_err(|error| sql_error(&request_id, error))?;
            if let Some(info) = decision.poll_info {
                if info.info.is_none() && info.flight_descriptor.is_none() {
                    return Err(sql_error(
                        &request_id,
                        "SQL handoff omitted result and continuation information",
                    ));
                }
                let materialized_view_job_handle_supported =
                    info.info.as_ref().is_some_and(|info| {
                        info.app_metadata.as_ref() == MATERIALIZED_VIEW_JOB_HANDLE_ACK
                    });
                return Ok(OpenedSubmission {
                    submission: Submission::Deferred(info),
                    materialized_view_job_handle_supported,
                    job_id: response_job_id,
                });
            }
        }
        let stream = FlightRecordBatchStream::new_from_flight_data(
            response_stream
                .map_err(|status| arrow_flight::error::FlightError::Tonic(Box::new(status))),
        );
        Ok(OpenedSubmission {
            submission: Submission::Stream(ResultEndpointStream {
                stream,
                request_id,
                read_timeout,
                job_id: None,
            }),
            materialized_view_job_handle_supported: false,
            job_id: response_job_id,
        })
    }

    pub(super) fn new(
        id: Uuid,
        client: Arc<SqlClientInner>,
        response: ResultEndpointStream,
        job_id: Option<String>,
    ) -> Self {
        Self {
            id,
            client,
            response: StdMutex::new(Some(response)),
            lifecycle: StdMutex::new(Lifecycle::Running),
            cancelled: Notify::new(),
            terminal_at: OnceLock::new(),
            last_accessed: StdMutex::new(Instant::now()),
            job_id: StdMutex::new(job_id.filter(|job_id| !job_id.is_empty())),
            deadline_task: StdMutex::new(None),
        }
    }

    pub(super) fn start_deadline(self: &Arc<Self>) {
        let Some(deadline) = self.client.deadline else {
            return;
        };
        let query = Arc::downgrade(self);
        let task = tokio::spawn(async move {
            tokio::time::sleep_until(deadline).await;
            if let Some(query) = query.upgrade() {
                query.settle(Lifecycle::Failed("SQL query result timed out".to_string()));
                query.response.lock().unwrap().take();
            }
        });
        *self.deadline_task.lock().unwrap() = Some(task.abort_handle());
    }

    #[cfg(test)]
    pub(super) fn deadline_stopped(&self) -> bool {
        self.deadline_task.lock().unwrap().is_none()
    }

    pub(super) fn touch(&self) {
        *self.last_accessed.lock().unwrap() = Instant::now();
    }

    pub(super) fn registry_expired(&self, abandoned: bool) -> bool {
        if let Some(finished) = self.terminal_at.get() {
            return finished.elapsed() >= TERMINAL_QUERY_RETENTION;
        }
        abandoned && self.last_accessed.lock().unwrap().elapsed() >= ABANDONED_QUERY_RETENTION
    }

    pub(super) fn describe(&self) -> Result<QueryDescription> {
        self.touch();
        let status = match &*self.lifecycle.lock().unwrap() {
            Lifecycle::Running => QueryStatus::Running,
            Lifecycle::Finished => QueryStatus::Finished,
            Lifecycle::Cancelled => QueryStatus::Cancelled,
            Lifecycle::Failed(message) => {
                return Err(Error::Runtime {
                    message: message.clone(),
                });
            }
        };
        Ok(QueryDescription {
            id: self.id,
            job_id: self.job_id(),
            status,
            progress: (status == QueryStatus::Finished).then_some(1.0),
            expires_at: None,
        })
    }

    /// Stop the statement. Idempotent, and a no-op once it has ended.
    pub(super) fn cancel(&self) {
        self.touch();
        let settled = self.settle(Lifecycle::Cancelled);
        // Unread rows are dropped here, which cancels the call; a query that
        // already ended has none. A reader's stream is dropped by its task
        // when it sees the cancellation.
        self.response.lock().unwrap().take();
        if settled {
            self.cancelled.notify_waiters();
        }
    }

    /// Move a running statement to `state`. `true` if this call did.
    fn settle(&self, state: Lifecycle) -> bool {
        let mut lifecycle = self.lifecycle.lock().unwrap();
        if *lifecycle != Lifecycle::Running {
            return false;
        }
        *lifecycle = state;
        drop(lifecycle);
        let _ = self.terminal_at.set(Instant::now());
        if let Some(task) = self.deadline_task.lock().unwrap().take() {
            task.abort();
        }
        self.cancelled.notify_waiters();
        true
    }

    fn is_cancelled(&self) -> bool {
        matches!(
            *self.lifecycle.lock().unwrap(),
            Lifecycle::Cancelled | Lifecycle::Failed(_)
        )
    }

    fn job_id(&self) -> Option<String> {
        self.job_id.lock().unwrap().clone()
    }

    fn observe_job_id(&self, job_id: Option<&str>) -> Result<()> {
        let Some(job_id) = job_id.filter(|job_id| !job_id.is_empty()) else {
            return Ok(());
        };
        let mut current = self.job_id.lock().unwrap();
        match current.as_deref() {
            None => *current = Some(job_id.to_string()),
            Some(existing) if existing == job_id => {}
            Some(existing) => {
                return Err(Error::Runtime {
                    message: format!(
                        "SQL query changed durable job identity from {existing} to {job_id}"
                    ),
                });
            }
        }
        Ok(())
    }

    fn cancelled_error(&self) -> Error {
        if let Lifecycle::Failed(message) = &*self.lifecycle.lock().unwrap() {
            return Error::Runtime {
                message: message.clone(),
            };
        }
        Error::JobCancelled {
            job_id: Some(self.id.to_string()),
        }
    }

    async fn wait_for_cancellation(&self) {
        loop {
            let cancelled = self.cancelled.notified();
            if self.is_cancelled() {
                return;
            }
            cancelled.await;
        }
    }

    /// Take the rows and wait for the first batch, which carries the schema.
    async fn prepare(&self) -> Result<PreparedStream> {
        let Some(rows) = self.response.lock().unwrap().take() else {
            return Err(self.cancelled_error());
        };
        let mut rows = Borrowed {
            query: self,
            rows: Some(rows),
        };
        let first = tokio::select! {
            biased;
            _ = self.wait_for_cancellation() => return Err(self.cancelled_error()),
            result = rows.get().next_batch() => result,
        };
        // Read or failed, the rows are this attempt's now: a failed read is
        // not worth putting back.
        let rows = rows.keep();
        let first = first?;
        let schema = first
            .as_ref()
            .map(RecordBatch::schema)
            .or_else(|| rows.stream.schema().cloned())
            .ok_or_else(|| Error::Runtime {
                message: "SQL result stream did not include a schema".to_string(),
            })?;
        self.observe_job_id(super::sql_job_id_from_schema(&schema).as_deref())?;
        if first.is_none() {
            self.settle(Lifecycle::Finished);
        }
        Ok(PreparedStream {
            schema,
            rest: first.is_some().then_some(rows),
            first,
        })
    }

    async fn run(
        self: Arc<Self>,
        mut prepared: PreparedStream,
        sender: mpsc::Sender<Result<RecordBatch>>,
    ) -> Result<()> {
        if let Some(batch) = prepared.first.take()
            && !self.send(&sender, batch).await?
        {
            return Ok(());
        }
        let Some(mut rows) = prepared.rest.take() else {
            return Ok(());
        };
        loop {
            let batch = tokio::select! {
                biased;
                // The reader was dropped: the rows go with this task, which
                // ends the call.
                _ = sender.closed() => {
                    self.settle(Lifecycle::Cancelled);
                    return Ok(());
                }
                _ = self.wait_for_cancellation() => return Err(self.cancelled_error()),
                result = rows.next_batch() => result,
            };
            match batch {
                Ok(Some(batch)) => {
                    if !self.send(&sender, batch).await? {
                        return Ok(());
                    }
                }
                Ok(None) => {
                    self.settle(Lifecycle::Finished);
                    return Ok(());
                }
                Err(error) => {
                    self.settle(failure(&error));
                    return Err(error);
                }
            }
        }
    }

    async fn send(
        &self,
        sender: &mpsc::Sender<Result<RecordBatch>>,
        batch: RecordBatch,
    ) -> Result<bool> {
        tokio::select! {
            biased;
            _ = self.wait_for_cancellation() => Err(self.cancelled_error()),
            result = sender.send(Ok(batch)) => {
                if result.is_err() {
                    self.settle(Lifecycle::Cancelled);
                }
                Ok(result.is_ok())
            }
        }
    }
}

pub(super) struct StreamingQueryHandle {
    query: Arc<StreamingQuery>,
    result_started: AtomicBool,
}

impl StreamingQueryHandle {
    pub(super) fn new(query: Arc<StreamingQuery>) -> Self {
        Self {
            query,
            result_started: AtomicBool::new(false),
        }
    }
}

impl Drop for StreamingQueryHandle {
    // Rows nobody took are rows nobody will read. Keeping the call open would
    // hold the statement running on the server, stalled on flow control,
    // until the registry forgot it.
    fn drop(&mut self) {
        if self.query.response.lock().unwrap().is_some() {
            self.query.cancel();
        }
    }
}

#[async_trait::async_trait]
impl QueryHandle for StreamingQueryHandle {
    fn id(&self) -> Uuid {
        self.query.touch();
        self.query.id
    }

    fn job_id(&self) -> Option<String> {
        self.query.job_id()
    }

    async fn describe(&self) -> Result<QueryDescription> {
        self.query.describe()
    }

    async fn reader(&self) -> Result<SendableRecordBatchStream> {
        let timeout = self.query.client.execution_timeout()?;
        if self
            .result_started
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err(Error::Runtime {
                message: "SQL query results can only be consumed once".to_string(),
            });
        }
        let result_start = ResultStartGuard::new(&self.result_started);
        self.query.touch();
        let started = Instant::now();
        let prepared =
            match with_overall_timeout(timeout, "SQL query result", self.query.prepare()).await {
                Ok(prepared) => prepared,
                Err(error) => {
                    // A failed read or the timeout ends the query, and with it
                    // the call, including rows a timed-out wait put back.
                    self.query.settle(failure(&error));
                    self.query.response.lock().unwrap().take();
                    return Err(error);
                }
            };
        let remaining_timeout = timeout.map(|timeout| timeout.saturating_sub(started.elapsed()));
        let schema = prepared.schema.clone();
        let (sender, receiver) = mpsc::channel(2);
        let error_sender = sender.clone();
        let query = self.query.clone();
        tokio::spawn(async move {
            let result = with_overall_timeout(
                remaining_timeout,
                "SQL query result",
                query.clone().run(prepared, sender),
            )
            .await;
            if let Err(error) = result {
                query.settle(failure(&error));
                let _ = error_sender.send(Err(error)).await;
            }
        });
        result_start.commit();
        let query = self.query.clone();
        let stream = sql_result_stream(
            receiver,
            schema,
            self.query.client.deadline,
            (),
            move || {
                matches!(*query.lifecycle.lock().unwrap(), Lifecycle::Cancelled).then_some(query.id)
            },
        );
        Ok(match self.job_id() {
            Some(job_id) => super::attach_sql_job_id(stream, &job_id),
            None => stream,
        })
    }

    async fn cancel(&self) -> Result<()> {
        self.query.cancel();
        Ok(())
    }
}
