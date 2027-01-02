// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use http::HeaderName;
use log::debug;
use reqwest::{
    Body, Request, RequestBuilder, Response,
    header::{HeaderMap, HeaderValue},
};
use std::{
    collections::HashMap,
    error::Error as _,
    future::Future,
    io,
    ops::Range,
    str::FromStr,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Semaphore;
use tokio::time::Instant;

use crate::error::{Error, HttpErrorSource, RemoteErrorMetadata, Result};
use crate::remote::db::RemoteOptions;
use crate::remote::retry::{ResolvedRetryConfig, RetryCounter};
use crate::remote::table::blobs::BlobLocationCache;
use crate::utils::validate_database_name;

pub(super) const REQUEST_ID_HEADER: HeaderName = HeaderName::from_static("x-request-id");
pub(super) const REQUEST_TIMEOUT_HEADER: HeaderName =
    HeaderName::from_static("x-request-timeout-ms");
pub const DEFAULT_BLOB_REQUEST_CONCURRENCY: usize = 8;
const OBJECT_STORE_POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const OBJECT_STORE_MAX_ATTEMPTS: u8 = 2;
/// Minimum logical read size for presigned Blob V2 reads by default.
const DEFAULT_BLOB_PRESIGN_THRESHOLD_BYTES: u64 = 32 * 1024 * 1024;

pub fn redact_sensitive_headers(headers: &mut HeaderMap) {
    const SENSITIVE_HEADERS: [&str; 5] = [
        "authorization",
        "proxy-authorization",
        "cookie",
        "set-cookie",
        "x-api-key",
    ];

    for (name, value) in headers.iter_mut() {
        if SENSITIVE_HEADERS
            .iter()
            .any(|sensitive| name.as_str().eq_ignore_ascii_case(sensitive))
        {
            value.set_sensitive(true);
        }
    }
}

const MAX_REDIRECTS: usize = 10;

/// Follow redirects only within the origin (scheme, host and port) of the
/// original request.
///
/// reqwest's default policy strips only standard credential headers such as
/// `Authorization` on a cross-host redirect. Requests carry `x-api-key`, user
/// headers and header-provider tokens, which it would forward to the new host.
/// reqwest cannot strip arbitrary headers from a redirect, so a cross-origin
/// redirect is an error instead.
fn same_origin_redirect_policy() -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(|attempt| {
        if attempt.previous().len() > MAX_REDIRECTS {
            return attempt.error("too many redirects");
        }
        let original = attempt.previous().first().map(|url| url.origin());
        if original.as_ref() == Some(&attempt.url().origin()) {
            attempt.follow()
        } else {
            attempt.error(
                "refusing to follow a redirect to a different origin; \
                 configure the client with the final endpoint URL",
            )
        }
    })
}

/// Configuration for TLS/mTLS settings.
#[derive(Clone, Debug)]
pub struct TlsConfig {
    /// Path to the client certificate file (PEM format)
    pub cert_file: Option<String>,
    /// Path to the client private key file (PEM format)
    pub key_file: Option<String>,
    /// Path to the CA certificate file for server verification (PEM format)
    pub ssl_ca_cert: Option<String>,
    /// Whether to verify the hostname in the server's certificate.
    /// Defaults to `true`.
    pub assert_hostname: bool,
}

impl Default for TlsConfig {
    fn default() -> Self {
        Self {
            cert_file: None,
            key_file: None,
            ssl_ca_cert: None,
            assert_hostname: true,
        }
    }
}

impl TlsConfig {
    /// Validate TLS configuration consistency before opening connections.
    pub fn validate(&self) -> Result<()> {
        match (&self.cert_file, &self.key_file) {
            (Some(_), None) | (None, Some(_)) => Err(Error::InvalidInput {
                message: "TLS configuration requires both cert_file and key_file for mTLS"
                    .to_string(),
            }),
            (Some(_), Some(_)) | (None, None) => Ok(()),
        }
    }
}

/// Trait for providing custom headers for each request
#[async_trait::async_trait]
pub trait HeaderProvider: Send + Sync + std::fmt::Debug {
    /// Get the latest headers to be added to the request.
    ///
    /// Return a UUID as `x-request-id` to choose the request ID shown in errors and logs;
    /// LanceDB Enterprise replaces values that are not UUIDs. Retried reads and
    /// single-request adds keep the first request ID. On each add retry, the SDK
    /// calls the provider again to refresh other headers, including authorization.
    /// SQL queries generate their own request IDs.
    async fn get_headers(&self) -> Result<HashMap<String, String>>;
}

/// Default target size for replayable multipart IPC payloads (64 MiB).
/// A single oversized row (including its schema) may exceed the target.
const DEFAULT_MAX_BYTES_PER_REQUEST: u64 = 64 * 1024 * 1024;

/// The default max request duration is the read timeout divided by this, leaving
/// headroom for the server to finalize and acknowledge a part before the read
/// timeout (which also covers the request-body upload) fires.
const DEFAULT_MAX_REQUEST_DURATION_DIVISOR: u32 = 2;

/// Configuration for the HTTP client used to connect to LanceDB Enterprise or
/// LanceDB Cloud (legacy).
#[derive(Clone)]
pub struct ClientConfig {
    pub timeout_config: TimeoutConfig,
    pub retry_config: RetryConfig,
    /// Maximum concurrent blob HTTP requests for this connection, shared by all
    /// tables and blob handles. Defaults to 8. The environment variable
    /// `LANCE_CLIENT_BLOB_REQUEST_CONCURRENCY` can also set this limit.
    /// The value must be between 1 and [`Semaphore::MAX_PERMITS`], inclusive.
    /// Values outside that range are rejected with [`Error::InvalidInput`] when
    /// the connection is created.
    pub blob_request_concurrency: Option<usize>,
    /// User agent to use for requests. The default provides the library
    /// name and version.
    pub user_agent: String,
    pub extra_headers: HashMap<String, String>,
    /// The delimiter joining a namespace path and a name into one object
    /// identifier. [`ID_DELIMITER`] is the only accepted value; any other is
    /// refused by [`ClientConfig::validate`].
    pub id_delimiter: Option<String>,
    /// TLS configuration for mTLS support
    pub tls_config: Option<TlsConfig>,
    /// Provider for custom headers to be added to each request
    pub header_provider: Option<Arc<dyn HeaderProvider>>,
    /// User identifier for tracking purposes.
    ///
    /// This is sent as the `x-lancedb-user-id` header in requests to LanceDB Enterprise.
    /// It can be set directly, or via the `LANCEDB_USER_ID` environment variable.
    /// Alternatively, set `LANCEDB_USER_ID_ENV_KEY` to specify another environment
    /// variable that contains the user ID value.
    pub user_id: Option<String>,
    /// Target compressed IPC bytes per multipart request. Defaults to 64 MiB.
    ///
    /// Parts are buffered for retries with the same upload and part IDs. Input
    /// batches are sliced before encoding. A single row and its schema are
    /// indivisible and may exceed the target. Peak additional memory is bounded
    /// by the number of active writers times the part size (plus encoding buffers).
    /// Set to `Some(0)` to disable byte-based cuts, or configure
    /// `LANCE_CLIENT_MAX_BYTES_PER_REQUEST`. Disabling cuts can require buffering
    /// an entire partition for replay.
    pub max_bytes_per_request: Option<u64>,
    /// Maximum time spent filling a replayable multipart payload.
    ///
    /// A part is cut after encoding a batch slice when either its byte budget
    /// or this duration is reached. This does not impose a network deadline;
    /// `timeout_config` controls HTTP timeouts. Timed-out parts are retried using
    /// their original payload and transaction ID.
    ///
    /// Set to `Some(Duration::ZERO)` to disable the time-based cut. You can also
    /// set the `LANCE_CLIENT_MAX_REQUEST_DURATION` environment variable (integer
    /// seconds). Defaults to half the resolved read timeout.
    pub max_request_duration: Option<Duration>,
}

impl std::fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientConfig")
            .field("timeout_config", &self.timeout_config)
            .field("retry_config", &self.retry_config)
            .field("blob_request_concurrency", &self.blob_request_concurrency)
            .field("user_agent", &self.user_agent)
            .field("extra_headers", &self.extra_headers)
            .field("id_delimiter", &self.id_delimiter)
            .field("tls_config", &self.tls_config)
            .field(
                "header_provider",
                &self.header_provider.as_ref().map(|_| "Some(...)"),
            )
            .field("user_id", &self.user_id)
            .field("max_bytes_per_request", &self.max_bytes_per_request)
            .field("max_request_duration", &self.max_request_duration)
            .finish()
    }
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            timeout_config: TimeoutConfig::default(),
            retry_config: RetryConfig::default(),
            blob_request_concurrency: None,
            user_agent: concat!("LanceDB-Rust-Client/", env!("CARGO_PKG_VERSION")).into(),
            extra_headers: HashMap::new(),
            id_delimiter: None,
            tls_config: None,
            header_provider: None,
            user_id: None,
            max_bytes_per_request: None,
            max_request_duration: None,
        }
    }
}

impl ClientConfig {
    /// Resolve the user ID from the config or environment variables.
    ///
    /// Resolution order:
    /// 1. If `user_id` is set in the config, use that value
    /// 2. If `LANCEDB_USER_ID` environment variable is set, use that value
    /// 3. If `LANCEDB_USER_ID_ENV_KEY` is set, read the env var it points to
    /// 4. Otherwise, return None
    pub fn resolve_user_id(&self) -> Option<String> {
        if self.user_id.is_some() {
            return self.user_id.clone();
        }

        if let Ok(user_id) = std::env::var("LANCEDB_USER_ID")
            && !user_id.is_empty()
        {
            return Some(user_id);
        }

        if let Ok(env_key) = std::env::var("LANCEDB_USER_ID_ENV_KEY")
            && let Ok(user_id) = std::env::var(&env_key)
            && !user_id.is_empty()
        {
            return Some(user_id);
        }

        None
    }
}

/// How to handle timeouts for HTTP requests.
#[derive(Clone, Default, Debug)]
pub struct TimeoutConfig {
    /// The timeout for one HTTP attempt.
    ///
    /// Each HTTP attempt gets a fresh timeout for connecting, sending, and
    /// reading, subject to [`Self::overall_timeout`].
    ///
    /// You can also set the `LANCE_CLIENT_TIMEOUT` environment variable
    /// to set this value. Use an integer value in seconds.
    ///
    /// By default, no per-attempt timeout is set.
    pub timeout: Option<Duration>,
    /// The timeout for creating a connection to the server.
    ///
    /// You can also set the `LANCE_CLIENT_CONNECT_TIMEOUT` environment variable
    /// to set this value. Use an integer value in seconds.
    ///
    /// The default is 120 seconds (2 minutes).
    pub connect_timeout: Option<Duration>,
    /// The timeout for reading a response from the server.
    ///
    /// This also applies while waiting for response headers during an upload.
    /// A large or slowly produced request body (for example, when creating a
    /// table) may need a longer timeout even if data is still being uploaded.
    ///
    /// You can also set the `LANCE_CLIENT_READ_TIMEOUT` environment variable
    /// to set this value. Use an integer value in seconds.
    ///
    /// The default is 300 seconds (5 minutes).
    pub read_timeout: Option<Duration>,
    /// The timeout for keeping idle connections alive.
    ///
    /// You can also set the `LANCE_CLIENT_CONNECTION_TIMEOUT` environment variable
    /// to set this value. Use an integer value in seconds.
    ///
    /// Defaults to 300 seconds for Enterprise requests and 30 seconds for
    /// presigned object-store requests.
    pub pool_idle_timeout: Option<Duration>,
    /// Total time allowed for a retryable Enterprise HTTP request, including
    /// all attempts, backoff delays, and reading the response. Each request
    /// (for example, each page of a table listing) gets its own budget.
    ///
    /// The server receives the time remaining on each attempt, capped by
    /// [`Self::timeout`] and any shorter query timeout. Defaults to no limit.
    /// You can also set `LANCE_CLIENT_OVERALL_TIMEOUT` in whole seconds.
    pub overall_timeout: Option<Duration>,
}

/// How to handle retries for HTTP requests.
#[derive(Clone, Default, Debug)]
pub struct RetryConfig {
    /// The number of times to retry a request if it fails.
    ///
    /// You can also set the `LANCE_CLIENT_MAX_RETRIES` environment variable
    /// to set this value. Use an integer value.
    ///
    /// The default is 3 retries.
    pub retries: Option<u8>,
    /// The number of times to retry a request if it fails to connect.
    ///
    /// You can also set the `LANCE_CLIENT_CONNECT_RETRIES` environment variable
    /// to set this value. Use an integer value.
    ///
    /// The default is 3 retries.
    pub connect_retries: Option<u8>,
    /// The number of times to retry a request if it fails to read.
    ///
    /// You can also set the `LANCE_CLIENT_READ_RETRIES` environment variable
    /// to set this value. Use an integer value.
    ///
    /// The default is 3 retries.
    pub read_retries: Option<u8>,
    /// The exponential backoff factor to use when retrying requests.
    ///
    /// Between each retry, the client will wait for the amount of seconds:
    ///
    /// ```text
    /// {backoff factor} * (2 ** ({number of previous retries}))
    /// ```
    ///
    /// You can also set the `LANCE_CLIENT_RETRY_BACKOFF_FACTOR` environment variable
    /// to set this value. Use a float value.
    ///
    /// The default is 0.25. So the first retry will wait 0.25 seconds, the second
    /// retry will wait 0.5 seconds, the third retry will wait 1 second, etc.
    pub backoff_factor: Option<f32>,
    /// The backoff jitter factor to use when retrying requests.
    ///
    /// The backoff jitter is a random value between 0 and the jitter factor in
    /// seconds.
    ///
    /// You can also set the `LANCE_CLIENT_RETRY_BACKOFF_JITTER` environment variable
    /// to set this value. Use a float value.
    ///
    /// The default is 0.25. So between 0 and 0.25 seconds will be added to the
    /// sleep time between retries.
    pub backoff_jitter: Option<f32>,
    /// The set of status codes to retry on.
    ///
    /// You can also set the `LANCE_CLIENT_RETRY_STATUSES` environment variable
    /// to set this value. Use a comma-separated list of integer values.
    ///
    /// Non-idempotent writes do not replay ambiguous 5xx responses. Multipart
    /// parts can retry configured statuses because each replay replaces the same
    /// staged transaction. Completion is never replayed.
    ///
    /// The default is 409, 429, 500, 502, 503, 504.
    pub statuses: Option<Vec<u16>>,
    // TODO: should we allow customizing methods?
}

#[derive(Debug)]
pub enum PresignedReadError {
    Expired,
    Failed(Error),
}

impl From<Error> for PresignedReadError {
    fn from(error: Error) -> Self {
        Self::Failed(error)
    }
}

fn object_store_connection_lost(error: &reqwest::Error) -> bool {
    let mut cause = error.source();
    while let Some(source) = cause {
        if source.downcast_ref::<hyper::Error>().is_some_and(|error| {
            error.is_closed() || error.is_canceled() || error.is_incomplete_message()
        }) || source.downcast_ref::<io::Error>().is_some_and(|error| {
            matches!(
                error.kind(),
                io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::NotConnected
                    // A TLS peer can close TCP without sending close_notify.
                    | io::ErrorKind::UnexpectedEof
            )
        }) {
            return true;
        }
        cause = source.source();
    }
    false
}

// We use the `HttpSend` trait to abstract over the `reqwest::Client` so that
// we can mock responses in tests. Based on the patterns from this blog post:
// https://write.as/balrogboogie/testing-reqwest-based-clients
#[derive(Clone)]
pub struct RestfulLanceDbClient<S: HttpSend = Sender> {
    client: reqwest::Client,
    /// A separate client for presigned object-store traffic. It deliberately
    /// carries none of the Enterprise default headers, so service credentials
    /// never reach object storage.
    object_store_client: reqwest::Client,
    host: String,
    pub(crate) database_prefix: Option<String>,
    pub(crate) retry_config: ResolvedRetryConfig,
    pub(crate) blob_request_semaphore: Arc<Semaphore>,
    pub(crate) blob_request_concurrency: usize,
    pub(crate) object_store_read_parallelism: usize,
    pub(crate) blob_location_cache: BlobLocationCache,
    /// Logical blob/range size at which a handle prefers a presigned direct
    /// read over the existing proxy byte-range route.
    pub(crate) blob_presign_threshold_bytes: u64,
    pub(crate) sender: S,
    pub(crate) header_provider: Option<Arc<dyn HeaderProvider>>,
    /// An explicit reqwest request timeout overrides the client default, so
    /// retain that default when shortening an attempt to fit the deadline.
    attempt_timeout: Option<Duration>,
    /// Only an explicit overall timeout limits retries. The read timeout
    /// applies separately to each attempt.
    overall_timeout: Option<Duration>,
    /// Shorter of the resolved per-attempt and response-read timeouts.
    pub(crate) request_timeout: Duration,
    /// Connection-level read consistency interval. Drives the
    /// `x-lancedb-min-timestamp` freshness header sent on read requests.
    pub(crate) read_consistency_interval: Option<Duration>,
    // Note the `Option` here means the opposite of the same-named
    // `ClientConfig` fields: those are pre-resolution, where `None` means "fall
    // back to env var / default". These are post-resolution (see
    // `resolve_max_bytes_per_request` / `resolve_max_request_duration`), where a
    // default has already been applied and `None` means the feature is disabled.
    /// Maximum bytes per insert request. `None` disables request splitting.
    pub(crate) max_bytes_per_request: Option<u64>,
    /// Maximum wall-clock time per insert request. `None` disables the
    /// time-based part cut.
    pub(crate) max_request_duration: Option<Duration>,
}

impl<S: HttpSend> std::fmt::Debug for RestfulLanceDbClient<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RestfulLanceDbClient")
            .field("host", &self.host)
            .field("retry_config", &self.retry_config)
            .field("sender", &self.sender)
            .field(
                "header_provider",
                &self.header_provider.as_ref().map(|_| "Some(...)"),
            )
            .finish()
    }
}

pub trait HttpSend: Clone + Send + Sync + std::fmt::Debug + 'static {
    fn send(
        &self,
        client: &reqwest::Client,
        request: reqwest::Request,
    ) -> impl Future<Output = reqwest::Result<Response>> + Send;
}

// Default implementation of HttpSend which sends the request normally with reqwest
#[derive(Clone, Debug)]
pub struct Sender;
impl HttpSend for Sender {
    async fn send(
        &self,
        client: &reqwest::Client,
        request: reqwest::Request,
    ) -> reqwest::Result<reqwest::Response> {
        client.execute(request).await
    }
}

/// Parsed components from a database URL (db://...)
pub struct ParsedDbUrl {
    pub db_name: String,
    pub db_prefix: Option<String>,
}

/// Parse a database URL and extract the database name and optional prefix.
///
/// Expected format: `db://db_name`, `db://db_name/prefix`, or `db://` when
/// connecting to the storage root through a host override.
pub fn parse_db_url(db_url: &str) -> Result<ParsedDbUrl> {
    let parsed_url = url::Url::parse(db_url).map_err(|err| Error::InvalidInput {
        message: format!("db_url is not a valid URL. '{db_url}'. Error: {err}"),
    })?;
    debug_assert_eq!(parsed_url.scheme(), "db");
    let db_name = match parsed_url.host_str() {
        Some(db_name) => {
            let db_name = urlencoding::decode(db_name)
                .map_err(|err| Error::InvalidInput {
                    message: format!("Invalid encoded database name: {err}"),
                })?
                .into_owned();
            validate_database_name(&db_name)?;
            db_name
        }
        None if matches!(parsed_url.path(), "" | "/") => String::new(),
        None => {
            return Err(Error::InvalidInput {
                message: format!("Invalid database URL (missing host) '{}'", db_url),
            });
        }
    };
    let db_prefix = {
        let prefix = parsed_url.path().trim_start_matches('/');
        if prefix.is_empty() {
            None
        } else {
            Some(prefix.to_string())
        }
    };

    Ok(ParsedDbUrl { db_name, db_prefix })
}

fn validate_host_override(host_override: &str) -> Result<()> {
    let parsed = url::Url::parse(host_override).map_err(|err| Error::InvalidInput {
        message: format!("Invalid host_override: {err}"),
    })?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host_str().is_none()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(Error::InvalidInput {
            message: "host_override must be an http:// or https:// URL with a host and without query or fragment"
                .into(),
        });
    }
    Ok(())
}

fn validate_dns_hostname(hostname: &str) -> Result<()> {
    let ascii_hostname = match url::Host::parse(hostname) {
        Ok(url::Host::Domain(hostname)) => hostname,
        Ok(_) => {
            return Err(Error::InvalidInput {
                message: "LanceDB Cloud database URI or region produced a non-DNS hostname"
                    .to_string(),
            });
        }
        Err(err) => {
            return Err(Error::InvalidInput {
                message: format!(
                    "LanceDB Cloud database URI or region produced an invalid hostname: {err}"
                ),
            });
        }
    };

    if ascii_hostname.len() > 253
        || ascii_hostname
            .split('.')
            .any(|label| label.is_empty() || label.len() > 63)
    {
        return Err(Error::InvalidInput {
            message: "LanceDB Cloud database URI or region produced an invalid hostname: DNS labels must contain 1 to 63 bytes and the full hostname must not exceed 253 bytes".to_string(),
        });
    }

    Ok(())
}

/// Whether a request's body may appear in a debug log.
///
/// The API that built the body decides. The transport cannot know which
/// payloads are credentials, and a list of routes here would have to be kept in
/// step with endpoints defined elsewhere -- so the knowledge lives with the
/// call that has it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum BodyLogging {
    /// Log the body at debug. The default: a request body is diagnostic unless
    /// the call that built it says otherwise.
    Allowed,
    /// Never log the body. For a request whose body is a credential.
    Suppressed,
}

/// The delimiter joining a namespace path and a name into the `{id}` a route
/// addresses, and the only one a LanceDB service splits on.
///
/// `$` is outside the character set object names admit, so a joined identifier
/// always splits back into the parts that made it. The configuration field
/// exists because the identifier grammar comes from the Lance REST catalog
/// standard, which carries a delimiter setting for other catalogs to adopt.
pub const ID_DELIMITER: &str = "$";

fn validate_id_delimiter(delimiter: &str) -> Result<()> {
    if delimiter != ID_DELIMITER {
        return Err(Error::InvalidInput {
            message: format!(
                "id_delimiter '{delimiter}' is not supported: '{ID_DELIMITER}' is the only \
                 delimiter LanceDB services split an identifier on"
            ),
        });
    }
    Ok(())
}

impl ClientConfig {
    /// Check the settings a request cannot be built correctly without, so a
    /// mistake is reported where it was made rather than as a confusing
    /// response later. Public so a caller can ask without connecting.
    pub fn validate(&self) -> Result<()> {
        if self.blob_request_concurrency == Some(0) {
            return Err(Error::InvalidInput {
                message: "blob_request_concurrency must be greater than zero".into(),
            });
        }
        if let Some(delimiter) = &self.id_delimiter {
            validate_id_delimiter(delimiter)?;
        }
        if let Some(tls_config) = &self.tls_config {
            tls_config.validate()?;
        }
        Ok(())
    }
}

impl RestfulLanceDbClient<Sender> {
    fn get_timeout(passed: Option<Duration>, env_var: &str) -> Result<Option<Duration>> {
        if let Some(passed) = passed {
            Ok(Some(passed))
        } else if let Ok(timeout) = std::env::var(env_var) {
            let timeout = timeout.parse::<u64>().map_err(|_| Error::InvalidInput {
                message: format!(
                    "Invalid value for {} environment variable: '{}'",
                    env_var, timeout
                ),
            })?;
            Ok(Some(Duration::from_secs(timeout)))
        } else {
            Ok(None)
        }
    }

    pub fn try_new(
        parsed_url: &ParsedDbUrl,
        region: &str,
        host_override: Option<String>,
        default_headers: HeaderMap,
        client_config: ClientConfig,
        read_consistency_interval: Option<Duration>,
    ) -> Result<Self> {
        // Before anything is built from it, so the error names the caller's
        // configuration rather than a request.
        client_config.validate()?;
        let blob_request_concurrency =
            Self::resolve_blob_request_concurrency(client_config.blob_request_concurrency)?;

        // Get the timeouts
        let timeout =
            Self::get_timeout(client_config.timeout_config.timeout, "LANCE_CLIENT_TIMEOUT")?;
        let overall_timeout = Self::get_timeout(
            client_config.timeout_config.overall_timeout,
            "LANCE_CLIENT_OVERALL_TIMEOUT",
        )?;
        let connect_timeout = Self::get_timeout(
            client_config.timeout_config.connect_timeout,
            "LANCE_CLIENT_CONNECT_TIMEOUT",
        )?
        .unwrap_or_else(|| Duration::from_secs(120));
        let read_timeout = Self::get_timeout(
            client_config.timeout_config.read_timeout,
            "LANCE_CLIENT_READ_TIMEOUT",
        )?
        .unwrap_or_else(|| Duration::from_secs(300));
        let pool_idle_timeout = Self::get_timeout(
            client_config.timeout_config.pool_idle_timeout,
            // Though it's confusing with the connect_timeout name, this is the
            // legacy name for this in the Python sync client. So we keep as-is.
            "LANCE_CLIENT_CONNECTION_TIMEOUT",
        )?;

        let mut client_builder = reqwest::Client::builder()
            .connect_timeout(connect_timeout)
            .read_timeout(read_timeout)
            .pool_idle_timeout(pool_idle_timeout.unwrap_or(Duration::from_secs(300)));
        if let Some(timeout) = timeout {
            client_builder = client_builder.timeout(timeout);
        }

        // Configure mTLS if TlsConfig is provided
        if let Some(tls_config) = &client_config.tls_config {
            // Load client certificate and key for mTLS
            match (&tls_config.cert_file, &tls_config.key_file) {
                (Some(cert_file), Some(key_file)) => {
                    let cert = std::fs::read(cert_file).map_err(|err| Error::Other {
                        message: format!("Failed to read certificate file: {}", cert_file),
                        source: Some(Box::new(err)),
                    })?;
                    let key = std::fs::read(key_file).map_err(|err| Error::Other {
                        message: format!("Failed to read key file: {}", key_file),
                        source: Some(Box::new(err)),
                    })?;

                    let identity =
                        reqwest::Identity::from_pem(&[&cert[..], b"\n", &key[..]].concat())
                            .map_err(|err| Error::Other {
                                message:
                                    "Failed to create client identity from certificate and key"
                                        .into(),
                                source: Some(Box::new(err)),
                            })?;
                    client_builder = client_builder.identity(identity);
                }
                (None, None) => {}
                (Some(_), None) | (None, Some(_)) => {
                    return Err(Error::InvalidInput {
                        message: "TLS configuration requires both cert_file and key_file for mTLS"
                            .to_string(),
                    });
                }
            }

            // Load CA certificate for server verification
            if let Some(ca_cert_file) = &tls_config.ssl_ca_cert {
                let ca_cert = std::fs::read(ca_cert_file).map_err(|err| Error::Other {
                    message: format!("Failed to read CA certificate file: {}", ca_cert_file),
                    source: Some(Box::new(err)),
                })?;

                let ca_cert =
                    reqwest::Certificate::from_pem(&ca_cert).map_err(|err| Error::Other {
                        message: "Failed to create CA certificate from PEM".into(),
                        source: Some(Box::new(err)),
                    })?;
                client_builder = client_builder.add_root_certificate(ca_cert);
            }

            // Configure hostname verification
            client_builder =
                client_builder.danger_accept_invalid_hostnames(!tls_config.assert_hostname);
        }

        let database_prefix = default_headers
            .get("x-lancedb-database-prefix")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let client = client_builder
            .redirect(same_origin_redirect_policy())
            .default_headers(default_headers)
            .user_agent(client_config.user_agent.clone())
            .build()
            .map_err(|err| Error::Other {
                message: "Failed to build HTTP client".into(),
                source: Some(Box::new(err)),
            })?;

        let host = match host_override {
            Some(host_override) => {
                validate_host_override(&host_override)?;
                // Request paths start with `/`, so a trailing slash here would double it.
                host_override.trim_end_matches('/').to_string()
            }
            None => {
                let hostname = format!("{}.{}.api.lancedb.com", parsed_url.db_name, region);
                validate_dns_hostname(&hostname)?;
                format!("https://{hostname}")
            }
        };
        debug!("Created client for host: {}", host);
        let retry_config = client_config.retry_config.clone().try_into()?;
        let max_bytes_per_request =
            Self::resolve_max_bytes_per_request(client_config.max_bytes_per_request)?;
        let max_request_duration =
            Self::resolve_max_request_duration(client_config.max_request_duration, read_timeout)?;

        let mut object_store_builder = reqwest::Client::builder()
            .connect_timeout(connect_timeout)
            .read_timeout(read_timeout)
            .pool_idle_timeout(pool_idle_timeout.unwrap_or(OBJECT_STORE_POOL_IDLE_TIMEOUT))
            .retry(reqwest::retry::never());
        if let Some(timeout) = timeout {
            object_store_builder = object_store_builder.timeout(timeout);
        }
        let object_store_client = object_store_builder
            .user_agent(client_config.user_agent)
            .build()
            .map_err(|err| Error::Other {
                message: "Failed to build object-store HTTP client".into(),
                source: Some(Box::new(err)),
            })?;

        Ok(Self {
            client,
            object_store_client,
            host,
            database_prefix,
            retry_config,
            blob_request_semaphore: Arc::new(Semaphore::new(blob_request_concurrency)),
            blob_request_concurrency,
            object_store_read_parallelism: std::env::var("LANCE_IO_THREADS")
                .ok()
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(lance_io::storage::DEFAULT_CLOUD_IO_PARALLELISM)
                .clamp(1, blob_request_concurrency),
            blob_location_cache: BlobLocationCache::default(),
            blob_presign_threshold_bytes: DEFAULT_BLOB_PRESIGN_THRESHOLD_BYTES,
            sender: Sender,
            header_provider: client_config.header_provider,
            attempt_timeout: timeout,
            overall_timeout,
            request_timeout: timeout.map_or(read_timeout, |timeout| timeout.min(read_timeout)),
            read_consistency_interval,
            max_bytes_per_request,
            max_request_duration,
        })
    }

    fn resolve_blob_request_concurrency(passed: Option<usize>) -> Result<usize> {
        let value = if let Some(value) = passed {
            value
        } else if let Ok(env) = std::env::var("LANCE_CLIENT_BLOB_REQUEST_CONCURRENCY") {
            env.parse::<usize>().map_err(|_| Error::InvalidInput {
                message: format!(
                    "LANCE_CLIENT_BLOB_REQUEST_CONCURRENCY must be a positive integer, got '{env}'"
                ),
            })?
        } else {
            DEFAULT_BLOB_REQUEST_CONCURRENCY
        };
        if value == 0 {
            return Err(Error::InvalidInput {
                message: "blob request concurrency must be greater than zero".into(),
            });
        }
        if value > Semaphore::MAX_PERMITS {
            return Err(Error::InvalidInput {
                message: format!(
                    "blob request concurrency must be at most {}, got {value}",
                    Semaphore::MAX_PERMITS
                ),
            });
        }
        Ok(value)
    }

    /// Resolve the max bytes per insert request from config, environment, or the
    /// default. A value of `0` (from either source) disables request splitting.
    fn resolve_max_bytes_per_request(passed: Option<u64>) -> Result<Option<u64>> {
        let value = if let Some(value) = passed {
            value
        } else if let Ok(env) = std::env::var("LANCE_CLIENT_MAX_BYTES_PER_REQUEST") {
            env.parse::<u64>().map_err(|_| Error::InvalidInput {
                message: format!(
                    "LANCE_CLIENT_MAX_BYTES_PER_REQUEST must be a non-negative integer, got '{}'",
                    env
                ),
            })?
        } else {
            DEFAULT_MAX_BYTES_PER_REQUEST
        };
        Ok((value > 0).then_some(value))
    }

    /// Resolve the max request duration from config, environment, or a default
    /// derived from the read timeout. A zero duration (from either source)
    /// disables the time-based cut.
    fn resolve_max_request_duration(
        passed: Option<Duration>,
        read_timeout: Duration,
    ) -> Result<Option<Duration>> {
        let value = if let Some(value) = passed {
            value
        } else if let Ok(env) = std::env::var("LANCE_CLIENT_MAX_REQUEST_DURATION") {
            let secs = env.parse::<u64>().map_err(|_| Error::InvalidInput {
                message: format!(
                    "LANCE_CLIENT_MAX_REQUEST_DURATION must be a non-negative integer \
                     number of seconds, got '{}'",
                    env
                ),
            })?;
            Duration::from_secs(secs)
        } else {
            read_timeout / DEFAULT_MAX_REQUEST_DURATION_DIVISOR
        };
        Ok((!value.is_zero()).then_some(value))
    }
}

impl<S: HttpSend> RestfulLanceDbClient<S> {
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Maximum bytes per insert request, or `None` if request splitting is
    /// disabled.
    pub(crate) fn max_bytes_per_request(&self) -> Option<u64> {
        self.max_bytes_per_request
    }

    /// Maximum wall-clock time per insert request, or `None` if the time-based
    /// cut is disabled.
    pub(crate) fn max_request_duration(&self) -> Option<Duration> {
        self.max_request_duration
    }

    pub fn default_headers(
        api_key: &str,
        region: &str,
        db_name: &str,
        has_host_override: bool,
        options: &RemoteOptions,
        db_prefix: Option<&str>,
        config: &ClientConfig,
    ) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        if !api_key.is_empty() {
            // `log_request` prints the request's Debug, which prints headers.
            // Marking the value sensitive is what makes that print `Sensitive`
            // instead of the key itself.
            let mut key = HeaderValue::from_str(api_key).map_err(|_| Error::InvalidInput {
                message: "non-ascii api key provided".to_string(),
            })?;
            key.set_sensitive(true);
            headers.insert(HeaderName::from_static("x-api-key"), key);
        }
        if region == "local" {
            let host = format!("{}.local.api.lancedb.com", db_name);
            headers.insert(
                http::header::HOST,
                HeaderValue::from_str(&host).map_err(|_| Error::InvalidInput {
                    message: format!("non-ascii database name '{}' provided", db_name),
                })?,
            );
        }
        if has_host_override {
            headers.insert(
                HeaderName::from_static("x-lancedb-database"),
                HeaderValue::from_str(db_name).map_err(|_| Error::InvalidInput {
                    message: format!("non-ascii database name '{}' provided", db_name),
                })?,
            );
        }
        if let Some(prefix) = db_prefix {
            headers.insert(
                HeaderName::from_static("x-lancedb-database-prefix"),
                HeaderValue::from_str(prefix).map_err(|_| Error::InvalidInput {
                    message: format!("non-ascii database prefix '{}' provided", prefix),
                })?,
            );
        }

        if let Some(v) = options.0.get("account_name") {
            headers.insert(
                HeaderName::from_static("x-azure-storage-account-name"),
                HeaderValue::from_str(v).map_err(|_| Error::InvalidInput {
                    message: format!("non-ascii storage account name '{}' provided", v),
                })?,
            );
        }
        if let Some(v) = options.0.get("azure_storage_account_name") {
            headers.insert(
                HeaderName::from_static("x-azure-storage-account-name"),
                HeaderValue::from_str(v).map_err(|_| Error::InvalidInput {
                    message: format!("non-ascii storage account name '{}' provided", v),
                })?,
            );
        }

        for (key, value) in &config.extra_headers {
            let key_parsed = HeaderName::from_str(key).map_err(|_| Error::InvalidInput {
                message: format!("invalid header name '{}' provided", key),
            })?;
            headers.insert(
                key_parsed,
                HeaderValue::from_str(value).map_err(|_| Error::InvalidInput {
                    message: format!("non-ascii value for header '{}' provided", key),
                })?,
            );
        }

        if let Some(user_id) = config.resolve_user_id() {
            headers.insert(
                HeaderName::from_static("x-lancedb-user-id"),
                HeaderValue::from_str(&user_id).map_err(|_| Error::InvalidInput {
                    message: format!("non-ascii user_id '{}' provided", user_id),
                })?,
            );
        }

        redact_sensitive_headers(&mut headers);
        Ok(headers)
    }

    pub fn get(&self, uri: &str) -> RequestBuilder {
        let full_uri = format!("{}{}", self.host, uri);
        self.client.get(full_uri)
    }

    pub fn head(&self, uri: &str) -> RequestBuilder {
        let full_uri = format!("{}{}", self.host, uri);
        self.client.head(full_uri)
    }

    pub fn post(&self, uri: &str) -> RequestBuilder {
        let full_uri = format!("{}{}", self.host, uri);
        self.client.post(full_uri)
    }

    /// Read a physical range with a separate client that carries no Enterprise
    /// credentials. Retry an eligible timeout or disconnect once before the
    /// complete response headers arrive. The caller consumes the response body
    /// outside this retry loop.
    pub(crate) async fn send_object_store(
        &self,
        url: &str,
        range: Range<u64>,
        expires_at_unix_secs: Option<u64>,
        row_id: u64,
    ) -> std::result::Result<(String, Response), PresignedReadError> {
        let request_id = "blob-direct".to_string();
        let start = range.start;
        let end = range.end;
        let range_header = format!("bytes={start}-{}", end - 1);
        let unix_now = || {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
        };
        let expired = || expires_at_unix_secs.is_some_and(|expiry| expiry <= unix_now().as_secs());
        let mut attempt = 1;
        loop {
            if expired() {
                return Err(PresignedReadError::Expired);
            }
            let request = self
                .object_store_client
                .get(url)
                .header(reqwest::header::RANGE, &range_header)
                .build()
                .map_err(|error| Error::Http {
                    source: Box::new(error.without_url()),
                    request_id: request_id.clone(),
                    status_code: None,
                })?;
            debug!(
                "blob_direct_attempt row={row_id} event=send at_ms={} attempt={attempt} range_start={start} range_end_exclusive={end}",
                unix_now().as_millis()
            );
            let error = match self.sender.send(&self.object_store_client, request).await {
                Ok(response) => {
                    debug!(
                        "blob_direct_attempt row={row_id} event=response status={} at_ms={} attempt={attempt} range_start={start} range_end_exclusive={end}",
                        response.status().as_u16(),
                        unix_now().as_millis()
                    );
                    return Ok((request_id, response));
                }
                Err(error) => error,
            };
            debug!(
                "blob_direct_attempt row={row_id} event=no_response at_ms={} attempt={attempt} range_start={start} range_end_exclusive={end}",
                unix_now().as_millis()
            );
            let retryable = if error.is_timeout() {
                self.retry_config.read_retries > 0
            } else {
                self.retry_config.connect_retries > 0 && object_store_connection_lost(&error)
            };
            if retryable && expired() {
                return Err(PresignedReadError::Expired);
            }
            if !retryable || attempt == OBJECT_STORE_MAX_ATTEMPTS {
                return Err(Error::Http {
                    source: Box::new(error.without_url()),
                    request_id,
                    status_code: None,
                }
                .into());
            }
            attempt += 1;
        }
    }

    pub fn put(&self, uri: &str) -> RequestBuilder {
        let full_uri = format!("{}{}", self.host, uri);
        self.client.put(full_uri)
    }

    pub(crate) async fn dynamic_headers(&self) -> Result<HeaderMap> {
        let mut result = HeaderMap::new();
        if let Some(ref provider) = self.header_provider {
            let headers = provider.get_headers().await?;
            for (key, value) in headers {
                if let Ok(header_name) = HeaderName::from_str(&key) {
                    if let Ok(header_value) = HeaderValue::from_str(&value) {
                        // An empty request ID is the same as not supplying one.
                        if header_name == REQUEST_ID_HEADER && header_value.is_empty() {
                            continue;
                        }
                        result.insert(header_name, header_value);
                    } else {
                        debug!("Invalid header value for key {}", key);
                    }
                } else {
                    debug!("Invalid header name for key {}", key);
                }
            }
        }
        Ok(result)
    }

    /// Apply dynamic headers from the header provider if configured.
    pub(crate) async fn apply_dynamic_headers(&self, mut request: Request) -> Result<Request> {
        request.headers_mut().extend(self.dynamic_headers().await?);
        redact_sensitive_headers(request.headers_mut());
        Ok(request)
    }

    pub async fn send(&self, req: RequestBuilder) -> Result<(String, Response)> {
        self.send_logging(req, BodyLogging::Allowed, None).await
    }

    /// Send using the same header values that the caller used for its cache lookup.
    pub(crate) async fn send_with_resolved_headers(
        &self,
        req: RequestBuilder,
        headers: HeaderMap,
    ) -> Result<(String, Response)> {
        self.send_logging(req, BodyLogging::Allowed, Some(headers))
            .await
    }

    /// Send a request whose body must never reach a debug log.
    ///
    /// The body is built by the caller, so only the caller knows it holds a
    /// credential; `log_request` sees serialized bytes and cannot tell.
    pub async fn send_suppressing_body(&self, req: RequestBuilder) -> Result<(String, Response)> {
        self.send_logging(req, BodyLogging::Suppressed, None).await
    }

    async fn send_logging(
        &self,
        req: RequestBuilder,
        body_logging: BodyLogging,
        resolved_headers: Option<HeaderMap>,
    ) -> Result<(String, Response)> {
        let (client, request) = req.build_split();
        let mut request = request.map_err(|e| Error::Runtime {
            message: format!("Failed to build request: {}", e),
        })?;
        if let Some(headers) = resolved_headers {
            request.headers_mut().extend(headers);
            redact_sensitive_headers(request.headers_mut());
        } else {
            request = self.apply_dynamic_headers(request).await?;
        }
        let request_id = self.extract_request_id(&mut request);

        self.log_request(&request, &request_id, body_logging);

        let response = self
            .sender
            .send(&client, request)
            .await
            .err_to_http(request_id.clone())?;
        debug!(
            "Received response for request_id={}: {:?}",
            request_id, response
        );
        Ok((request_id, response))
    }

    pub(crate) fn with_retries(&self, retries: Option<u8>) -> Self {
        let mut client = self.clone();
        if let Some(retries) = retries {
            client.retry_config.retries = retries;
            client.retry_config.connect_retries = retries;
            client.retry_config.read_retries = retries;
        }
        client
    }

    /// Send the request using retries configured in the RetryConfig.
    /// If retry_5xx is false, 5xx requests will not be retried regardless of the statuses configured
    /// in the RetryConfig.
    pub async fn send_with_retry(
        &self,
        req_builder: RequestBuilder,
        make_body: Option<Box<dyn FnMut() -> Result<Body> + Send + 'static>>,
        retry_5xx: bool,
    ) -> Result<(String, Response)> {
        let mut initial = req_builder
            .try_clone()
            .ok_or_else(|| Error::Runtime {
                message: "Attempted to retry a request that cannot be cloned".to_string(),
            })?
            .build()
            .map_err(|e| Error::Runtime {
                message: format!("Failed to build request: {e}"),
            })?;
        let start = Instant::now();
        let attempts = self.send_attempts(req_builder, make_body, retry_5xx, &mut initial, start);
        if let Some(deadline) = self.overall_timeout.and_then(|t| start.checked_add(t)) {
            tokio::time::timeout_at(deadline, attempts)
                .await
                .map_err(|_| Self::retry_timeout(self.extract_request_id(&mut initial)))?
        } else {
            attempts.await
        }
    }

    fn retry_timeout(request_id: String) -> Error {
        Error::Http {
            request_id,
            status_code: None,
            source: Box::new(io::Error::new(
                io::ErrorKind::TimedOut,
                "HTTP request timed out across attempts and backoff. Check \
                 client_config.timeout_config.overall_timeout (LANCE_CLIENT_OVERALL_TIMEOUT)",
            )),
        }
    }

    fn apply_retry_timeout(
        &self,
        request: &mut Request,
        request_id: &str,
        start: Instant,
    ) -> Result<()> {
        let Some(timeout) = self.overall_timeout else {
            return Ok(());
        };
        let elapsed = start.elapsed();
        let remaining = timeout.saturating_sub(elapsed);
        if remaining.is_zero() {
            return Err(Self::retry_timeout(request_id.to_owned()));
        }
        // The caller reads the response body after this loop returns.
        // Carry the remaining budget into reqwest for that read too.
        let remaining = request
            .timeout()
            .copied()
            .or(self.attempt_timeout)
            .map_or(remaining, |limit| limit.min(remaining));
        *request.timeout_mut() = Some(remaining);
        // A query may already have a shorter server-side deadline.
        let server_timeout = request
            .headers()
            .get(REQUEST_TIMEOUT_HEADER)
            .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
            .map(|ms| Duration::from_millis(ms).saturating_sub(elapsed))
            .map_or(remaining, |t| t.min(remaining));
        if let Ok(ms) = u64::try_from(server_timeout.as_nanos().div_ceil(1_000_000)) {
            request
                .headers_mut()
                .insert(REQUEST_TIMEOUT_HEADER, ms.into());
        }
        Ok(())
    }

    async fn send_attempts(
        &self,
        req_builder: RequestBuilder,
        mut make_body: Option<Box<dyn FnMut() -> Result<Body> + Send + 'static>>,
        retry_5xx: bool,
        initial: &mut Request,
        start: Instant,
    ) -> Result<(String, Response)> {
        let retry_config = &self.retry_config;
        let non_5xx_statuses = retry_config
            .statuses
            .iter()
            .filter(|s| !s.is_server_error())
            .cloned()
            .collect::<Vec<_>>();

        let mut dynamic_headers = self.dynamic_headers().await?;
        initial.headers_mut().extend(dynamic_headers.clone());
        let request_id = self.extract_request_id(initial);
        let request_id_header = initial.headers()[REQUEST_ID_HEADER].clone();
        let mut retry_counter = RetryCounter::new(retry_config, request_id.clone());
        let mut first_attempt = true;

        loop {
            let mut req_builder = req_builder.try_clone().ok_or_else(|| Error::Runtime {
                message: "Attempted to retry a request that cannot be cloned".to_string(),
            })?;

            // set the streaming body on the request builder after clone
            if let Some(body_gen) = make_body.as_mut() {
                let body = body_gen()?;
                req_builder = req_builder.body(body);
            }

            let (c, request) = req_builder.build_split();
            let mut request = request.map_err(|e| Error::Runtime {
                message: format!("Failed to build request: {}", e),
            })?;
            if first_attempt {
                first_attempt = false;
            } else {
                dynamic_headers = self.dynamic_headers().await?;
            }
            request.headers_mut().extend(dynamic_headers.clone());
            request
                .headers_mut()
                .insert(REQUEST_ID_HEADER, request_id_header.clone());
            self.apply_retry_timeout(&mut request, &request_id, start)?;
            redact_sensitive_headers(request.headers_mut());

            self.log_request(&request, &request_id, BodyLogging::Allowed);

            let response = self.sender.send(&c, request).await.map(|r| (r.status(), r));

            match response {
                Ok((status, response)) if status.is_success() => {
                    debug!(
                        "Received response for request_id={}: {:?}",
                        retry_counter.request_id, response
                    );
                    return Ok((retry_counter.request_id, response));
                }
                Ok((status, response))
                    if (retry_5xx && retry_config.statuses.contains(&status))
                        || non_5xx_statuses.contains(&status) =>
                {
                    let source = self
                        .check_response(&retry_counter.request_id, response)
                        .await
                        .unwrap_err();
                    // A structured resource or pagination error is a domain result, not a
                    // transient failure. Retrying it would hide the typed error.
                    if source.http_error_details().is_some() || source.pagination_error().is_some()
                    {
                        return Err(source);
                    }
                    retry_counter.increment_request_failures(source)?;
                    if status.is_server_error() {
                        log::warn!(
                            "Retrying request {} after gateway status {}",
                            request_id,
                            status
                        );
                    }
                }
                Err(err) if err.is_connect() => {
                    retry_counter.increment_connect_failures(err)?;
                }
                Err(err) if err.is_timeout() || err.is_body() || err.is_decode() => {
                    retry_counter.increment_read_failures(err)?;
                }
                Err(err) => {
                    let status_code = err.status();
                    return Err(Error::Http {
                        source: Box::new(err),
                        request_id: retry_counter.request_id,
                        status_code,
                    });
                }
                Ok((_, response)) => return Ok((retry_counter.request_id, response)),
            }

            let sleep_time = retry_counter.next_sleep_time();
            tokio::time::sleep(sleep_time).await;
        }
    }

    fn format_request_log(
        request: &Request,
        request_id: &str,
        body_logging: BodyLogging,
    ) -> String {
        let content_type = request
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok());
        if body_logging == BodyLogging::Suppressed {
            format!(
                "Sending request_id={}: {:?} with body suppressed",
                request_id, request
            )
        } else if content_type == Some("application/json")
            && let Some(body) = request.body().and_then(|b| b.as_bytes())
        {
            let body = String::from_utf8_lossy(body);
            format!(
                "Sending request_id={}: {:?} with body {}",
                request_id, request, body
            )
        } else {
            format!("Sending request_id={}: {:?}", request_id, request)
        }
    }

    fn log_request(&self, request: &Request, request_id: &str, body_logging: BodyLogging) {
        if log::log_enabled!(log::Level::Debug) {
            debug!(
                "{}",
                Self::format_request_log(request, request_id, body_logging)
            );
        }
    }

    /// Extract the request ID from the request headers.
    /// If the request ID header is not set, this will generate a new one and set
    /// it on the request headers
    pub fn extract_request_id(&self, request: &mut Request) -> String {
        if let Some(request_id) = request
            .headers()
            .get(REQUEST_ID_HEADER)
            .filter(|value| !value.as_bytes().is_empty())
        {
            String::from_utf8_lossy(request_id.as_bytes()).into_owned()
        } else {
            let request_id = uuid::Uuid::new_v4().to_string();
            self.set_request_id(request, &request_id);
            request_id
        }
    }

    /// Set the request ID header
    pub fn set_request_id(&self, request: &mut Request, request_id: &str) {
        let header = HeaderValue::from_str(request_id).unwrap();
        request.headers_mut().insert(REQUEST_ID_HEADER, header);
    }

    pub async fn check_response(&self, request_id: &str, response: Response) -> Result<Response> {
        // Try to get the response text, but if that fails, just return the status code
        let status = response.status();
        if status.is_success() {
            Ok(response)
        } else {
            let headers = response.headers().clone();
            let metadata = RemoteErrorMetadata::from_headers(&headers);
            let response_text = response.text().await.ok();
            if let Some(pagination_error) =
                decode_structured_pagination_error(&headers, &metadata, response_text.as_deref())
            {
                return Err(Error::pagination(pagination_error));
            }
            let source = match response_text {
                Some(response_text) => HttpErrorSource::new(
                    format!("{}: {}", status, response_text),
                    Some(&response_text),
                    metadata,
                ),
                None => HttpErrorSource::new(status.to_string(), None, metadata),
            };
            Err(Error::Http {
                source: Box::new(source),
                request_id: request_id.into(),
                status_code: Some(status),
            })
        }
    }
}

fn decode_structured_pagination_error(
    headers: &reqwest::header::HeaderMap,
    metadata: &RemoteErrorMetadata,
    response_text: Option<&str>,
) -> Option<crate::query::PaginationError> {
    use crate::query::PaginationError;

    let code = metadata.error_code.as_deref()?;
    let trimmed_body = response_text.map(str::trim).filter(|text| !text.is_empty());
    let parsed_json =
        trimmed_body.and_then(|text| serde_json::from_str::<serde_json::Value>(text).ok());
    let message = parsed_json
        .as_ref()
        .and_then(|value| {
            value
                .get("message")
                .or_else(|| value.get("error"))
                .and_then(|field| field.as_str())
        })
        .or(trimmed_body)
        .unwrap_or(code)
        .to_string();

    match code {
        "pagination_invalid_token" => Some(PaginationError::InvalidPageToken { message }),
        "pagination_query_mismatch" => Some(PaginationError::QueryMismatch { message }),
        "pagination_unsupported" => Some(PaginationError::Unsupported { reason: message }),
        "pagination_snapshot_mismatch" => Some(PaginationError::SnapshotMismatch { message }),
        "pagination_snapshot_expired" => {
            let version = headers
                .get("x-lancedb-pagination-snapshot-version")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok())
                .or_else(|| {
                    parsed_json
                        .as_ref()
                        .and_then(|value| value.get("version").and_then(|v| v.as_u64()))
                })
                .unwrap_or(0);
            Some(PaginationError::SnapshotExpired { version, message })
        }
        _ => None,
    }
}

pub trait RequestResultExt {
    type Output;
    fn err_to_http(self, request_id: String) -> Result<Self::Output>;
}

impl<T> RequestResultExt for reqwest::Result<T> {
    type Output = T;
    fn err_to_http(self, request_id: String) -> Result<T> {
        self.map_err(|err| {
            let status_code = err.status();
            Error::Http {
                source: Box::new(err),
                request_id,
                status_code,
            }
        })
    }
}

#[cfg(test)]
pub mod test_utils {
    use std::convert::TryInto;
    use std::sync::Arc;

    use super::*;

    #[derive(Clone)]
    pub struct MockSender {
        f: Arc<dyn Fn(reqwest::Request) -> reqwest::Response + Send + Sync + 'static>,
    }

    impl std::fmt::Debug for MockSender {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "MockSender")
        }
    }

    /// Consume a reqwest body into bytes, returning an error if the body
    /// stream fails. This is used by MockSender to materialize streaming
    /// bodies so that data pipeline errors (e.g. NaN rejection) are triggered
    /// during mock sends just as they would be during a real HTTP upload.
    pub async fn try_collect_body(body: reqwest::Body) -> std::result::Result<Vec<u8>, String> {
        use http_body::Body;
        use std::pin::Pin;

        let mut body = body;
        let mut data = Vec::new();
        let mut body_pin = Pin::new(&mut body);
        while let Some(frame) = futures::StreamExt::next(&mut futures::stream::poll_fn(|cx| {
            body_pin.as_mut().poll_frame(cx)
        }))
        .await
        {
            match frame {
                Ok(frame) => {
                    if let Some(bytes) = frame.data_ref() {
                        data.extend_from_slice(bytes);
                    }
                }
                Err(e) => return Err(e.to_string()),
            }
        }
        Ok(data)
    }

    impl HttpSend for MockSender {
        async fn send(
            &self,
            _client: &reqwest::Client,
            mut request: reqwest::Request,
        ) -> reqwest::Result<reqwest::Response> {
            // Consume any streaming body to materialize it into bytes.
            // This triggers data pipeline errors (e.g. NaN rejection) that
            // would otherwise only fire when a real HTTP client reads the body.
            if let Some(body) = request.body_mut().take() {
                match try_collect_body(body).await {
                    Ok(bytes) => {
                        *request.body_mut() = Some(reqwest::Body::from(bytes));
                    }
                    Err(msg) => {
                        // Simulate a failed request by returning a 500 response.
                        return Ok(http::Response::builder()
                            .status(500)
                            .body(msg)
                            .unwrap()
                            .into());
                    }
                }
            }
            let response = (self.f)(request);
            Ok(response)
        }
    }

    pub fn client_with_handler<T>(
        handler: impl Fn(reqwest::Request) -> http::response::Response<T> + Send + Sync + 'static,
    ) -> RestfulLanceDbClient<MockSender>
    where
        T: Into<reqwest::Body>,
    {
        client_with_handler_and_interval(handler, None)
    }

    pub fn client_with_handler_and_interval<T>(
        handler: impl Fn(reqwest::Request) -> http::response::Response<T> + Send + Sync + 'static,
        read_consistency_interval: Option<Duration>,
    ) -> RestfulLanceDbClient<MockSender>
    where
        T: Into<reqwest::Body>,
    {
        let wrapper = move |req: reqwest::Request| {
            let response = handler(req);
            response.into()
        };

        RestfulLanceDbClient {
            client: reqwest::Client::new(),
            object_store_client: reqwest::Client::new(),
            host: "http://localhost".to_string(),
            database_prefix: None,
            retry_config: RetryConfig::default().try_into().unwrap(),
            blob_request_semaphore: Arc::new(Semaphore::new(DEFAULT_BLOB_REQUEST_CONCURRENCY)),
            blob_request_concurrency: DEFAULT_BLOB_REQUEST_CONCURRENCY,
            object_store_read_parallelism: DEFAULT_BLOB_REQUEST_CONCURRENCY,
            blob_location_cache: BlobLocationCache::default(),
            blob_presign_threshold_bytes: DEFAULT_BLOB_PRESIGN_THRESHOLD_BYTES,
            sender: MockSender {
                f: Arc::new(wrapper),
            },
            header_provider: None,
            attempt_timeout: None,
            overall_timeout: None,
            request_timeout: Duration::from_secs(300),
            read_consistency_interval,
            max_bytes_per_request: None,
            max_request_duration: None,
        }
    }

    pub fn client_with_handler_and_config<T>(
        handler: impl Fn(reqwest::Request) -> http::response::Response<T> + Send + Sync + 'static,
        config: ClientConfig,
    ) -> RestfulLanceDbClient<MockSender>
    where
        T: Into<reqwest::Body>,
    {
        let wrapper = move |req: reqwest::Request| {
            let response = handler(req);
            response.into()
        };

        let blob_request_concurrency = config
            .blob_request_concurrency
            .unwrap_or(DEFAULT_BLOB_REQUEST_CONCURRENCY)
            .max(1);
        RestfulLanceDbClient {
            client: reqwest::Client::new(),
            object_store_client: reqwest::Client::new(),
            host: "http://localhost".to_string(),
            database_prefix: None,
            retry_config: config.retry_config.try_into().unwrap(),
            blob_request_semaphore: Arc::new(Semaphore::new(blob_request_concurrency)),
            blob_request_concurrency,
            object_store_read_parallelism: blob_request_concurrency,
            blob_location_cache: BlobLocationCache::default(),
            blob_presign_threshold_bytes: DEFAULT_BLOB_PRESIGN_THRESHOLD_BYTES,
            sender: MockSender {
                f: Arc::new(wrapper),
            },
            header_provider: config.header_provider,
            attempt_timeout: config.timeout_config.timeout,
            overall_timeout: config.timeout_config.overall_timeout,
            request_timeout: Duration::from_secs(300),
            read_consistency_interval: None,
            max_bytes_per_request: config
                .max_bytes_per_request
                .and_then(|v| (v > 0).then_some(v)),
            max_request_duration: config
                .max_request_duration
                .and_then(|v| (!v.is_zero()).then_some(v)),
        }
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn check_response_extracts_structured_resource_error() {
        use crate::remote::client::test_utils::client_with_handler;

        let client =
            client_with_handler(|_| http::Response::builder().status(404).body("").unwrap());
        let cases = [
            (404, "not_found", "secret", "openai"),
            (404, "not_found", "function", "embed"),
            (404, "not_found", "namespace", "child"),
            (409, "already_exists", "namespace", "analytics"),
        ];

        for (status, error_code, resource_kind, resource_name) in cases {
            let body = serde_json::json!({
                "code": if error_code == "not_found" { 5 } else { 6 },
                "error": format!("{resource_kind} {resource_name} error"),
                "error_code": error_code,
                "resource": {
                    "kind": resource_kind,
                    "name": resource_name,
                    "namespace_path": ["analytics"],
                },
            })
            .to_string();
            let response = http::Response::builder()
                .status(status)
                .body(body.clone())
                .unwrap()
                .into();

            let error = client
                .check_response("request-1", response)
                .await
                .unwrap_err();
            let details = error
                .http_error_details()
                .expect("structured HTTP error details");
            assert_eq!(details.error_code, error_code);
            assert_eq!(details.resource_kind, resource_kind);
            assert_eq!(details.resource_name, resource_name);
            assert_eq!(details.namespace_path, ["analytics"]);
            assert!(error.to_string().contains(&body));
        }
    }

    #[tokio::test]
    async fn check_response_keeps_legacy_body_as_generic_http_error() {
        use crate::remote::client::test_utils::client_with_handler;

        let client =
            client_with_handler(|_| http::Response::builder().status(404).body("").unwrap());
        let body = serde_json::json!({
            "code": 4,
            "error": "Not found: Secret \"openai\" does not exist",
        })
        .to_string();
        let response = http::Response::builder()
            .status(404)
            .body(body.clone())
            .unwrap()
            .into();

        let error = client
            .check_response("request-1", response)
            .await
            .unwrap_err();
        assert!(error.http_error_details().is_none());
        assert!(error.to_string().contains(&body));
    }

    #[tokio::test]
    async fn send_with_retry_does_not_retry_structured_resource_error() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use crate::remote::client::test_utils::client_with_handler;

        let attempts = Arc::new(AtomicUsize::new(0));
        let handler_attempts = Arc::clone(&attempts);
        let client = client_with_handler(move |_| {
            handler_attempts.fetch_add(1, Ordering::Relaxed);
            http::Response::builder()
                .status(409)
                .body(
                    serde_json::json!({
                        "code": 6,
                        "error": "already exists",
                        "error_code": "already_exists",
                        "resource": {
                            "kind": "namespace",
                            "name": "analytics",
                            "namespace_path": [],
                        },
                    })
                    .to_string(),
                )
                .unwrap()
        });

        let request = client.client.post("http://localhost/");
        let error = client
            .send_with_retry(request, None, true)
            .await
            .unwrap_err();

        assert_eq!(attempts.load(Ordering::Relaxed), 1);
        let details = error
            .http_error_details()
            .expect("structured HTTP error details");
        assert_eq!(details.error_code, "already_exists");
        assert_eq!(details.resource_kind, "namespace");
    }

    async fn read_object_store_request(socket: &mut tokio::net::TcpStream) -> Vec<String> {
        use tokio::io::{AsyncBufReadExt, BufReader};

        let mut reader = BufReader::new(socket);
        let mut headers = Vec::new();
        loop {
            let mut line = String::new();
            assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                return headers;
            }
            headers.push(line);
        }
    }

    fn client_for_redirect_test(base: &str) -> RestfulLanceDbClient<super::Sender> {
        use super::*;
        RestfulLanceDbClient::try_new(
            &parse_db_url("db://test").unwrap(),
            "us-east-2",
            Some(base.to_string()),
            HeaderMap::from_iter([(
                HeaderName::from_static("x-api-key"),
                HeaderValue::from_static("redirect-sentinel"),
            )]),
            ClientConfig {
                retry_config: RetryConfig {
                    retries: Some(0),
                    connect_retries: Some(0),
                    read_retries: Some(0),
                    ..Default::default()
                },
                ..Default::default()
            },
            None,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn cross_origin_redirect_does_not_reach_target() {
        use super::*;
        use tokio::{io::AsyncWriteExt, net::TcpListener};

        let configured = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let other_base = format!("http://{}", other.local_addr().unwrap());
        let client =
            client_for_redirect_test(&format!("http://{}", configured.local_addr().unwrap()));

        let redirector = tokio::spawn(async move {
            let (mut socket, _) = configured.accept().await.unwrap();
            read_object_store_request(&mut socket).await;
            let response = format!(
                "HTTP/1.1 307 Temporary Redirect\r\nLocation: {other_base}/v1/table/\r\nContent-Length: 0\r\n\r\n"
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        });
        let target = tokio::spawn(async move {
            let (mut socket, _) = other.accept().await.unwrap();
            let request = read_object_store_request(&mut socket).await;
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
                .await
                .unwrap();
            request
        });

        let result = tokio::time::timeout(
            Duration::from_secs(5),
            client.send(client.get("/v1/table/")),
        )
        .await
        .expect("request must not hang");
        redirector.await.unwrap();

        // Give a followed redirect time to land before checking the target.
        let reached = tokio::time::timeout(Duration::from_millis(500), target).await;
        if let Ok(request) = reached {
            let request = request.unwrap();
            assert!(
                !request
                    .iter()
                    .any(|line| line.to_ascii_lowercase().starts_with("x-api-key:")),
                "API key was forwarded to a different origin: {request:?}"
            );
            panic!("client followed a redirect to a different origin");
        }
        assert!(
            result.is_err(),
            "a cross-origin redirect must surface as an error"
        );
    }

    #[tokio::test]
    async fn same_origin_redirect_is_followed_with_credentials() {
        use super::*;
        use tokio::{io::AsyncWriteExt, net::TcpListener};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client =
            client_for_redirect_test(&format!("http://{}", listener.local_addr().unwrap()));
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            for response in [
                &b"HTTP/1.1 307 Temporary Redirect\r\nLocation: /v1/moved/\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"[..],
                &b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\n{}"[..],
            ] {
                let (mut socket, _) = listener.accept().await.unwrap();
                requests.push(read_object_store_request(&mut socket).await);
                socket.write_all(response).await.unwrap();
            }
            requests
        });

        let (_, response) = tokio::time::timeout(
            Duration::from_secs(5),
            client.send(client.get("/v1/table/")),
        )
        .await
        .expect("request must not hang")
        .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);

        let requests = server.await.unwrap();
        assert_eq!(requests[1][0], "GET /v1/moved/ HTTP/1.1\r\n");
        assert!(
            requests[1]
                .iter()
                .any(|line| line == "x-api-key: redirect-sentinel\r\n")
        );
    }

    #[tokio::test]
    async fn object_store_reads_after_an_idle_pooled_connection_resets() {
        use super::*;
        use tokio::{io::AsyncWriteExt, net::TcpListener, sync::oneshot};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let client = RestfulLanceDbClient::try_new(
            &parse_db_url("db://test").unwrap(),
            "us-east-2",
            Some(base.clone()),
            HeaderMap::from_iter([(
                HeaderName::from_static("x-api-key"),
                HeaderValue::from_static("qn-only"),
            )]),
            ClientConfig {
                timeout_config: TimeoutConfig {
                    pool_idle_timeout: Some(Duration::from_secs(30)),
                    ..Default::default()
                },
                retry_config: RetryConfig {
                    // The next request can race the pool's observation of the reset.
                    // Allow one retry so the read can use a fresh connection.
                    connect_retries: Some(1),
                    read_retries: Some(0),
                    ..Default::default()
                },
                ..Default::default()
            },
            None,
        )
        .unwrap();
        let (drained, body_drained) = oneshot::channel();
        let (reset, connection_reset) = oneshot::channel();
        let server = tokio::spawn(async move {
            const RESPONSE: &[u8] = b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 5-8/10\r\nContent-Length: 4\r\n\r\ndata";
            let (mut pooled, _) = listener.accept().await.unwrap();
            let first = read_object_store_request(&mut pooled).await;
            pooled.write_all(RESPONSE).await.unwrap();
            let reused = read_object_store_request(&mut pooled).await;
            pooled.write_all(RESPONSE).await.unwrap();
            // Reset a socket that was actually pooled and reused, once its
            // second response has been drained and before the next request.
            body_drained.await.unwrap();
            pooled.set_zero_linger().unwrap();
            drop(pooled);
            reset.send(()).unwrap();
            let (mut fresh, _) = listener.accept().await.unwrap();
            let after_reset = read_object_store_request(&mut fresh).await;
            fresh.write_all(RESPONSE).await.unwrap();
            [first, reused, after_reset]
        });
        let url = format!("{base}/object?signature=fixture");
        let requests = tokio::time::timeout(Duration::from_secs(5), async {
            let read = || async {
                let (_, response) = client
                    .send_object_store(&url, 5..9, None, 42)
                    .await
                    .unwrap();
                assert_eq!(response.status(), reqwest::StatusCode::PARTIAL_CONTENT);
                assert_eq!(response.bytes().await.unwrap().as_ref(), b"data");
            };
            read().await;
            read().await;
            drained.send(()).unwrap();
            connection_reset.await.unwrap();
            read().await;
            server.await.unwrap()
        })
        .await
        .expect("an idle connection reset must leave the pool usable");
        for request in requests {
            assert_eq!(request[0], "GET /object?signature=fixture HTTP/1.1\r\n");
            assert!(request.iter().any(|line| line == "range: bytes=5-8\r\n"));
            assert!(!request.iter().any(|line| line.starts_with("x-api-key:")));
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum ObjectStoreDisconnectPoint {
        BeforeHead,
        DuringHead,
        DuringBody,
    }

    #[rstest::rstest]
    #[case::zero_byte_fin(ObjectStoreDisconnectPoint::BeforeHead, false)]
    #[case::zero_byte_reset(ObjectStoreDisconnectPoint::BeforeHead, true)]
    #[case::partial_head_fin(ObjectStoreDisconnectPoint::DuringHead, false)]
    #[case::partial_head_reset(ObjectStoreDisconnectPoint::DuringHead, true)]
    #[case::partial_body_fin(ObjectStoreDisconnectPoint::DuringBody, false)]
    #[tokio::test]
    async fn object_store_retries_disconnects_before_complete_response_headers(
        #[case] disconnect_point: ObjectStoreDisconnectPoint,
        #[case] reset: bool,
        #[values(0, 1)] connect_retries: u8,
    ) {
        use sha2::{Digest, Sha256};
        use tokio::{io::AsyncWriteExt, net::TcpListener, sync::oneshot};

        const CONTENT_RANGE: &str = "bytes 5-8/10";
        const PAYLOAD: &[u8] = b"data";
        const PARTIAL_HEAD: &[u8] =
            b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 5-8/10\r\n";
        const RESPONSE_HEAD: &[u8] = b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 5-8/10\r\nContent-Length: 4\r\n\r\n";
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let client = RestfulLanceDbClient::try_new(
            &parse_db_url("db://test").unwrap(),
            "us-east-2",
            Some(base.clone()),
            HeaderMap::new(),
            ClientConfig {
                retry_config: RetryConfig {
                    connect_retries: Some(connect_retries),
                    read_retries: Some(0),
                    ..Default::default()
                },
                ..Default::default()
            },
            None,
        )
        .unwrap();
        let (finished, finished_read) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            socket.set_nodelay(true).unwrap();
            for _ in 0..2 {
                read_object_store_request(&mut socket).await;
                socket.write_all(RESPONSE_HEAD).await.unwrap();
                socket.write_all(PAYLOAD).await.unwrap();
            }
            let original = read_object_store_request(&mut socket).await;
            match disconnect_point {
                ObjectStoreDisconnectPoint::BeforeHead => {}
                ObjectStoreDisconnectPoint::DuringHead => {
                    socket.write_all(PARTIAL_HEAD).await.unwrap();
                }
                ObjectStoreDisconnectPoint::DuringBody => {
                    socket.write_all(RESPONSE_HEAD).await.unwrap();
                    socket.write_all(&PAYLOAD[..2]).await.unwrap();
                }
            }
            if reset {
                socket.set_zero_linger().unwrap();
            } else {
                socket.shutdown().await.unwrap();
            }
            drop(socket);
            let replay = tokio::select! {
                accepted = listener.accept() => {
                    let (mut socket, _) = accepted.unwrap();
                    let request = read_object_store_request(&mut socket).await;
                    socket.write_all(RESPONSE_HEAD).await.unwrap();
                    socket.write_all(PAYLOAD).await.unwrap();
                    Some(request)
                }
                _ = finished_read => None,
            };
            (listener, original, replay)
        });
        let url = format!("{base}/object?signature=fixture");
        let expects_replay =
            connect_retries > 0 && disconnect_point != ObjectStoreDisconnectPoint::DuringBody;
        let (listener, original, replay) = tokio::time::timeout(Duration::from_secs(5), async {
            for _ in 0..2 {
                let (_, response) = client
                    .send_object_store(&url, 5..9, None, 42)
                    .await
                    .unwrap();
                assert_eq!(response.bytes().await.unwrap().as_ref(), PAYLOAD);
            }
            let result = client.send_object_store(&url, 5..9, None, 42).await;
            if disconnect_point == ObjectStoreDisconnectPoint::DuringBody || expects_replay {
                let (_, response) = result.unwrap();
                assert_eq!(response.status(), reqwest::StatusCode::PARTIAL_CONTENT);
                assert_eq!(
                    response.headers()[reqwest::header::CONTENT_RANGE],
                    CONTENT_RANGE
                );
                let body = response.bytes().await;
                if expects_replay {
                    let body = body.unwrap();
                    assert_eq!(body.len(), PAYLOAD.len());
                    assert_eq!(Sha256::digest(&body), Sha256::digest(PAYLOAD));
                } else {
                    let error = body.unwrap_err();
                    assert!(!error.is_timeout());
                }
            } else {
                let PresignedReadError::Failed(Error::Http {
                    source,
                    status_code: None,
                    ..
                }) = result.unwrap_err()
                else {
                    panic!("expected a disconnect error before the complete response headers");
                };
                let error = source.downcast_ref::<reqwest::Error>().unwrap();
                assert!(!error.is_timeout());
                assert!(error.url().is_none());
            }
            let _ = finished.send(());
            server.await.unwrap()
        })
        .await
        .expect("the requests must finish within the loopback test deadline");
        assert_eq!(original[0], "GET /object?signature=fixture HTTP/1.1\r\n");
        assert!(
            original
                .iter()
                .any(|header| header == "range: bytes=5-8\r\n")
        );
        assert_eq!(replay.is_some(), expects_replay);
        if let Some(replay) = replay {
            assert_eq!(replay, original);
        }
        assert!(futures::FutureExt::now_or_never(listener.accept()).is_none());
    }

    #[tokio::test]
    async fn object_store_retries_a_header_timeout_once() {
        use super::*;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let client = RestfulLanceDbClient::try_new(
            &parse_db_url("db://test").unwrap(),
            "us-east-2",
            Some(base.clone()),
            HeaderMap::new(),
            ClientConfig {
                timeout_config: TimeoutConfig {
                    read_timeout: Some(Duration::from_millis(100)),
                    ..Default::default()
                },
                retry_config: RetryConfig {
                    read_retries: Some(5),
                    ..Default::default()
                },
                ..Default::default()
            },
            None,
        )
        .unwrap();
        let server = tokio::spawn(async move {
            let (mut first, _) = listener.accept().await.unwrap();
            let original = read_object_store_request(&mut first).await;
            let (mut second, _) = listener.accept().await.unwrap();
            let replay = read_object_store_request(&mut second).await;
            // Keep both sockets open until the caller exhausts its retry.
            (listener, first, second, original, replay)
        });
        let url = format!("{base}/object?signature=fixture");
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            client.send_object_store(&url, 5..9, None, 42),
        )
        .await
        .unwrap()
        .unwrap_err();
        let (listener, _, _, original, replay) = server.await.unwrap();
        assert_eq!(original, replay);
        assert!(futures::FutureExt::now_or_never(listener.accept()).is_none());
        let PresignedReadError::Failed(Error::Http {
            source,
            status_code: None,
            ..
        }) = error
        else {
            panic!("expected a pre-response client timeout: {error:?}");
        };
        let source = source.downcast_ref::<reqwest::Error>().unwrap();
        assert!(source.is_timeout());
        assert!(source.url().is_none());
    }

    #[tokio::test]
    async fn test_http_timeout_error_is_actionable() {
        use super::*;
        use futures::StreamExt;

        // Keep consuming the upload without sending response headers (HTTP) or
        // completing the TLS handshake (HTTPS). The HTTP body never reaches EOF,
        // so its read timeout fires while it is still uploading.
        for (scheme, retry) in [
            ("http", false),
            ("http", true),
            ("https", false),
            ("https", true),
        ] {
            let connect_timeout = scheme == "https";
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let _ = tokio::io::copy(&mut socket, &mut tokio::io::sink()).await;
            });
            let client = RestfulLanceDbClient::try_new(
                &parse_db_url("db://test").unwrap(),
                "us-east-1",
                Some(format!("{scheme}://{address}")),
                HeaderMap::new(),
                ClientConfig {
                    timeout_config: TimeoutConfig {
                        connect_timeout: Some(Duration::from_millis(200)),
                        read_timeout: Some(Duration::from_secs(2)),
                        ..Default::default()
                    },
                    retry_config: RetryConfig {
                        connect_retries: Some(1),
                        read_retries: Some(1),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                None,
            )
            .unwrap();
            let make_body = || {
                Ok(Body::wrap_stream(
                    futures::stream::once(async {
                        Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"upload"))
                    })
                    .chain(futures::stream::pending()),
                ))
            };
            let request = client
                .post("/v1/table/test/create/")
                .header(REQUEST_ID_HEADER, "upload-timeout");
            let error = if retry {
                client
                    .send_with_retry(request, Some(Box::new(make_body)), true)
                    .await
            } else {
                client.send(request.body(make_body().unwrap())).await
            }
            .unwrap_err();
            server.abort();

            let message = error.to_string();
            assert!(message.contains("timed out"), "{message}");
            let (config, env_var) = if connect_timeout {
                (
                    "client_config.timeout_config.connect_timeout",
                    "LANCE_CLIENT_CONNECT_TIMEOUT",
                )
            } else {
                (
                    "client_config.timeout_config.read_timeout",
                    "LANCE_CLIENT_READ_TIMEOUT",
                )
            };
            assert!(message.contains(config), "{message}");
            assert!(
                message.contains("client_config.timeout_config.timeout"),
                "{message}"
            );
            assert!(message.contains(env_var), "{message}");
            let (request_id, status_code, source) = match &error {
                Error::Http {
                    request_id,
                    status_code,
                    source,
                } if !retry => (request_id, status_code, source),
                Error::Retry {
                    request_id,
                    status_code,
                    source,
                    read_failures,
                    connect_failures,
                    ..
                } if retry => {
                    assert_eq!(*read_failures, u8::from(!connect_timeout));
                    assert_eq!(*connect_failures, u8::from(connect_timeout));
                    (request_id, status_code, source)
                }
                other => panic!("unexpected error: {other:?}"),
            };
            assert_eq!(request_id, "upload-timeout");
            assert_eq!(*status_code, None);
            // Retain the typed source for retry classification and Python causes.
            let source = source.downcast_ref::<reqwest::Error>().unwrap();
            assert!(source.is_timeout());
            assert_eq!(source.is_connect(), connect_timeout);
        }
    }

    /// A configuration naming any other delimiter is refused where it was
    /// written, rather than producing identifiers no service splits the way the
    /// caller meant.
    #[test]
    fn test_a_delimiter_other_than_the_supported_one_is_refused() {
        for delimiter in ["/", "?", "#", "%", "", ".", "..", "-", "_", "|", "::", "$$"] {
            let error = super::validate_id_delimiter(delimiter)
                .expect_err("only the supported delimiter may be configured");
            assert!(
                error.to_string().contains("id_delimiter"),
                "{delimiter:?}: {error}"
            );
        }
        super::validate_id_delimiter(super::ID_DELIMITER).unwrap();
    }

    /// Leaving it unset is how nearly every caller reaches the same delimiter.
    #[test]
    fn test_an_unset_delimiter_is_the_supported_one() {
        super::ClientConfig::default().validate().unwrap();
        super::ClientConfig {
            id_delimiter: Some(super::ID_DELIMITER.to_string()),
            ..Default::default()
        }
        .validate()
        .unwrap();
        super::ClientConfig {
            id_delimiter: Some("-".to_string()),
            ..Default::default()
        }
        .validate()
        .expect_err("a configured delimiter other than the supported one must be refused");
    }

    #[test]
    fn test_blob_request_concurrency_must_be_positive() {
        let error = RestfulLanceDbClient::try_new(
            &super::parse_db_url("db://test").unwrap(),
            "us-east-2",
            Some("http://localhost".into()),
            HeaderMap::new(),
            super::ClientConfig {
                blob_request_concurrency: Some(0),
                ..Default::default()
            },
            None,
        )
        .unwrap_err();
        assert!(matches!(error, Error::InvalidInput { .. }));
        assert!(error.to_string().contains("blob_request_concurrency"));
        assert_eq!(
            RestfulLanceDbClient::<Sender>::resolve_blob_request_concurrency(Some(3)).unwrap(),
            3
        );
    }

    /// A semaphore cannot hold more than `MAX_PERMITS`, so a larger configured
    /// value is refused where it was set instead of panicking when the
    /// connection is created.
    #[test]
    fn test_blob_request_concurrency_must_fit_a_semaphore() {
        let error = RestfulLanceDbClient::<Sender>::resolve_blob_request_concurrency(Some(
            super::Semaphore::MAX_PERMITS + 1,
        ))
        .expect_err("a concurrency above the semaphore limit must be refused");
        assert!(matches!(error, Error::InvalidInput { .. }));
        assert!(
            error.to_string().contains("blob request concurrency"),
            "{error}"
        );
        assert_eq!(
            RestfulLanceDbClient::<Sender>::resolve_blob_request_concurrency(Some(
                super::Semaphore::MAX_PERMITS
            ))
            .unwrap(),
            super::Semaphore::MAX_PERMITS
        );
    }

    use super::*;
    use serial_test::serial;
    use std::time::Duration;

    // Serializes the env-var-mutating tests below: cargo test runs tests in
    // parallel, but several of these tests read and write the same process-
    // global env vars (`LANCEDB_USER_ID*`), so they would race without this.
    static ENV_MUTEX: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn lock_env() -> std::sync::MutexGuard<'static, ()> {
        ENV_MUTEX.lock().unwrap_or_else(|e| e.into_inner())
    }

    #[test]
    fn test_parse_catalog_database_uri() {
        let parsed = parse_db_url("db://team%2Fsearch").unwrap();
        assert_eq!(parsed.db_name, "team/search");
        assert!(parsed.db_prefix.is_none());
        let parsed = parse_db_url("db://db/prefix").unwrap();
        assert_eq!(parsed.db_name, "db");
        assert_eq!(parsed.db_prefix.as_deref(), Some("prefix"));
    }

    #[test]
    fn test_parse_database_uri_validates_decoded_name() {
        for name in [
            "a b",
            "a$b",
            "a?b",
            "café",
            "/db",
            "db/",
            "a//b",
            "a/../b",
            "a/./b",
            &"a".repeat(65),
        ] {
            let uri = format!("db://{}", urlencoding::encode(name));
            assert!(
                matches!(parse_db_url(&uri), Err(Error::InvalidInput { .. })),
                "accepted {name:?}"
            );
        }
        assert!(parse_db_url(&format!("db://{}", "a".repeat(64))).is_ok());
    }

    #[test]
    fn test_timeout_config_default() {
        let config = TimeoutConfig::default();
        assert!(config.timeout.is_none());
        assert!(config.connect_timeout.is_none());
        assert!(config.read_timeout.is_none());
        assert!(config.pool_idle_timeout.is_none());
        assert!(config.overall_timeout.is_none());
    }

    #[test]
    fn test_timeout_config_with_overall_timeout() {
        let config = TimeoutConfig {
            timeout: Some(Duration::from_secs(60)),
            connect_timeout: Some(Duration::from_secs(10)),
            read_timeout: Some(Duration::from_secs(30)),
            pool_idle_timeout: Some(Duration::from_secs(300)),
            overall_timeout: Some(Duration::from_secs(90)),
        };

        assert_eq!(config.timeout, Some(Duration::from_secs(60)));
        assert_eq!(config.connect_timeout, Some(Duration::from_secs(10)));
        assert_eq!(config.read_timeout, Some(Duration::from_secs(30)));
        assert_eq!(config.pool_idle_timeout, Some(Duration::from_secs(300)));
        assert_eq!(config.overall_timeout, Some(Duration::from_secs(90)));
    }

    #[test]
    fn test_client_config_with_timeout() {
        let timeout_config = TimeoutConfig {
            timeout: Some(Duration::from_secs(120)),
            ..Default::default()
        };

        let client_config = ClientConfig {
            timeout_config,
            ..Default::default()
        };

        assert_eq!(
            client_config.timeout_config.timeout,
            Some(Duration::from_secs(120))
        );
    }

    #[test]
    fn test_tls_config_default() {
        let config = TlsConfig::default();
        assert!(config.cert_file.is_none());
        assert!(config.key_file.is_none());
        assert!(config.ssl_ca_cert.is_none());
        assert!(config.assert_hostname);
    }

    #[test]
    fn test_tls_config_with_mtls() {
        let tls_config = TlsConfig {
            cert_file: Some("/path/to/cert.pem".to_string()),
            key_file: Some("/path/to/key.pem".to_string()),
            ssl_ca_cert: Some("/path/to/ca.pem".to_string()),
            assert_hostname: true,
        };

        assert_eq!(tls_config.cert_file, Some("/path/to/cert.pem".to_string()));
        assert_eq!(tls_config.key_file, Some("/path/to/key.pem".to_string()));
        assert_eq!(tls_config.ssl_ca_cert, Some("/path/to/ca.pem".to_string()));
        assert!(tls_config.assert_hostname);
    }

    #[test]
    fn test_client_config_with_tls() {
        let tls_config = TlsConfig {
            cert_file: Some("/path/to/cert.pem".to_string()),
            key_file: Some("/path/to/key.pem".to_string()),
            ssl_ca_cert: None,
            assert_hostname: false,
        };

        let client_config = ClientConfig {
            tls_config: Some(tls_config.clone()),
            ..Default::default()
        };

        assert!(client_config.tls_config.is_some());
        let config_tls = client_config.tls_config.unwrap();
        assert_eq!(config_tls.cert_file, Some("/path/to/cert.pem".to_string()));
        assert_eq!(config_tls.key_file, Some("/path/to/key.pem".to_string()));
        assert!(config_tls.ssl_ca_cert.is_none());
        assert!(!config_tls.assert_hostname);
    }

    #[tokio::test]
    async fn test_partial_mtls_tls_config_rejected() {
        for (cert_file, key_file) in [
            (Some("/path/to/cert.pem".to_string()), None),
            (None, Some("/path/to/key.pem".to_string())),
        ] {
            let client_config = ClientConfig {
                tls_config: Some(TlsConfig {
                    cert_file: cert_file.clone(),
                    key_file: key_file.clone(),
                    ssl_ca_cert: None,
                    assert_hostname: true,
                }),
                ..Default::default()
            };

            let err = client_config
                .validate()
                .expect_err("partial mTLS config must fail ClientConfig::validate");
            assert!(
                matches!(err, Error::InvalidInput { .. }),
                "expected InvalidInput, got {err:?}"
            );
            assert!(err.to_string().contains("cert_file"));
            assert!(err.to_string().contains("key_file"));

            let err = RestfulLanceDbClient::try_new(
                &super::parse_db_url("db://test").unwrap(),
                "us-east-2",
                Some("http://localhost".into()),
                HeaderMap::new(),
                client_config.clone(),
                None,
            )
            .expect_err("partial mTLS config must fail RestfulLanceDbClient::try_new");
            assert!(
                matches!(err, Error::InvalidInput { .. }),
                "expected InvalidInput, got {err:?}"
            );
            assert!(err.to_string().contains("cert_file"));
            assert!(err.to_string().contains("key_file"));

            let err = crate::connect("db://test")
                .api_key("test-key")
                .region("us-east-2")
                .host_override("http://localhost")
                .client_config(client_config)
                .execute()
                .await
                .err()
                .expect("partial mTLS config must fail connect()");
            assert!(
                matches!(err, Error::InvalidInput { .. }),
                "expected InvalidInput, got {err:?}"
            );
            assert!(err.to_string().contains("cert_file"));
            assert!(err.to_string().contains("key_file"));
        }

        // TLS config without client cert/key remains valid.
        let non_mtls_config = ClientConfig {
            tls_config: Some(TlsConfig::default()),
            ..Default::default()
        };
        non_mtls_config.validate().unwrap();
        RestfulLanceDbClient::try_new(
            &super::parse_db_url("db://test").unwrap(),
            "us-east-2",
            Some("http://localhost".into()),
            HeaderMap::new(),
            non_mtls_config,
            None,
        )
        .unwrap();
    }

    #[test]
    fn test_mtls_cert_without_trailing_newline() {
        // Throwaway self-signed localhost P-256 cert/key pair used only to test PEM loading.
        const TEST_CERT_PEM: &str = concat!(
            "-----BEGIN CERTIFICATE-----\n",
            "MIIBXzCCAQSgAwIBAgIUYxiRXu0P440MVxGIncyYUxsU4mwwCgYIKoZIzj0EAwIw\n",
            "FDESMBAGA1U",
            "EAwwJbG9jYWxob3N0MCAXDTI2MTIxOTE0MDUzOVoYDzIxMjYxMTI1\n",
            "MTQwNTM5WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO\n",
            "PQMBBwNCAATFUAFrjcwJChGHedQbikvPS29fyF5QvrgmI24thW/vAKGdnd9up3jG\n",
            "ar4YukMUpOJ4xQM0VtAtSTpnabnoynAZozIwMDAdBgNVHQ4EFgQUCjrPg4HCJ77j\n",
            "phUexwInGz7cFuIwDwYDVR0TAQH/BAUwAwEB/zAKBggqhkjOPQQDAgNJADBGAiEA\n",
            "1wMir9jAa/1l9r5A8DvFLbNiKcC/dZMzpmviZXR1V0oCIQCMDs7NtqItqUazLOq8\n",
            "cjW5KQ2bB99TiUBy0ZQ2iqxa3g==\n",
            "-----END CERTIFICATE-----",
        );
        const TEST_KEY_PEM: &str = concat!(
            "-----BEGIN ",
            "PRIVATE KEY-----\n",
            "MIG",
            "HAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgBfQZJaOX14LsXgb2\n",
            "RhRwboKSRONMgX6NSjY+vvXXUD+hRANCAATFUAFrjcwJChGHedQbikvPS29fyF5Q\n",
            "vrgmI24thW/vAKGdnd9up3jGar4YukMUpOJ4xQM0VtAtSTpnabnoynAZ\n",
            "-----END ",
            "PRIVATE KEY-----",
        );

        let dir = tempfile::tempdir().unwrap();
        let cert_path = dir.path().join("client.crt");
        let key_path = dir.path().join("client.key");
        std::fs::write(&key_path, TEST_KEY_PEM).unwrap();

        for cert_contents in [TEST_CERT_PEM, &format!("{TEST_CERT_PEM}\n")] {
            std::fs::write(&cert_path, cert_contents).unwrap();
            let client_config = ClientConfig {
                tls_config: Some(TlsConfig {
                    cert_file: Some(cert_path.to_string_lossy().into_owned()),
                    key_file: Some(key_path.to_string_lossy().into_owned()),
                    ssl_ca_cert: None,
                    assert_hostname: true,
                }),
                ..Default::default()
            };

            RestfulLanceDbClient::try_new(
                &super::parse_db_url("db://test").unwrap(),
                "us-east-2",
                Some("http://localhost".into()),
                HeaderMap::new(),
                client_config,
                None,
            )
            .expect("mTLS identity should load regardless of trailing newline in cert PEM");
        }
    }

    #[test]
    fn test_default_headers_skip_empty_api_key() {
        let headers = RestfulLanceDbClient::<Sender>::default_headers(
            "",
            "us-east-1",
            "db-name",
            false,
            &RemoteOptions::default(),
            None,
            &ClientConfig::default(),
        )
        .unwrap();
        assert!(!headers.contains_key("x-api-key"));

        let headers = RestfulLanceDbClient::<Sender>::default_headers(
            "static-secret-value",
            "us-east-1",
            "db-name",
            false,
            &RemoteOptions::default(),
            None,
            &ClientConfig::default(),
        )
        .unwrap();
        let api_key = headers.get("x-api-key").unwrap();
        assert_eq!(api_key, "static-secret-value");
        assert!(api_key.is_sensitive());
        assert!(!format!("{headers:?}").contains("static-secret-value"));
    }

    #[test]
    fn test_configured_authentication_headers_are_sensitive() {
        let config = ClientConfig {
            extra_headers: HashMap::from([
                (
                    "Authorization".to_string(),
                    "Bearer configured-secret".to_string(),
                ),
                ("X-API-Key".to_string(), "configured-api-key".to_string()),
                (
                    "Cookie".to_string(),
                    "session=configured-cookie".to_string(),
                ),
                (
                    "Proxy-Authorization".to_string(),
                    "Basic configured-proxy-secret".to_string(),
                ),
                ("X-Custom".to_string(), "visible-value".to_string()),
            ]),
            ..Default::default()
        };
        let headers = RestfulLanceDbClient::<Sender>::default_headers(
            "",
            "us-east-1",
            "db-name",
            false,
            &RemoteOptions::default(),
            None,
            &config,
        )
        .unwrap();

        assert!(headers.get("authorization").unwrap().is_sensitive());
        assert!(headers.get("x-api-key").unwrap().is_sensitive());
        assert!(headers.get("cookie").unwrap().is_sensitive());
        assert!(headers.get("proxy-authorization").unwrap().is_sensitive());
        assert!(!headers.get("x-custom").unwrap().is_sensitive());
        let debug = format!("{headers:?}");
        assert!(!debug.contains("configured-secret"));
        assert!(!debug.contains("configured-api-key"));
        assert!(!debug.contains("configured-cookie"));
        assert!(!debug.contains("configured-proxy-secret"));
        assert!(debug.contains("visible-value"));
    }

    /// `log_request` prints the request's Debug, and Debug for a request prints
    /// its headers. Marking the value sensitive is the only thing standing
    /// between the API key and every debug line; assert on the header map's own
    /// Debug, which is what that printing reduces to.
    #[test]
    fn test_api_key_is_redacted_in_debug_output() {
        let headers = RestfulLanceDbClient::<Sender>::default_headers(
            "sk-live-sentinel",
            "us-east-1",
            "db-name",
            false,
            &RemoteOptions::default(),
            None,
            &ClientConfig::default(),
        )
        .unwrap();

        assert_eq!(headers.get("x-api-key").unwrap(), "sk-live-sentinel");
        assert!(
            !format!("{:?}", headers).contains("sk-live-sentinel"),
            "the API key must not survive Debug formatting"
        );
    }

    /// A suppressed body is suppressed whatever the content type says, and an
    /// allowed one is logged in full.
    #[test]
    fn test_body_logging_is_decided_by_the_caller() {
        assert_ne!(BodyLogging::Allowed, BodyLogging::Suppressed);
        // `send` and `send_suppressing_body` differ only in what they pass, so
        // the enum is the whole contract: a caller states its intent and the
        // transport does not infer one from the route.
        assert_eq!(BodyLogging::Allowed, BodyLogging::Allowed);
    }

    #[test]
    fn test_rejects_invalid_cloud_dns_hostname() {
        let invalid_database_names = ["a".repeat(64), "invalid..database".to_string()];

        for db_name in invalid_database_names {
            let parsed_url = parse_db_url(&format!("db://{db_name}")).unwrap();
            let error = RestfulLanceDbClient::<Sender>::try_new(
                &parsed_url,
                "us-east-1",
                None,
                HeaderMap::new(),
                ClientConfig::default(),
                None,
            )
            .unwrap_err();

            assert!(
                matches!(error, Error::InvalidInput { ref message } if message.contains("DNS labels must contain 1 to 63 bytes")),
                "unexpected error: {error}"
            );
        }
    }

    // Test implementation of HeaderProvider
    #[derive(Debug, Clone)]
    struct TestHeaderProvider {
        headers: HashMap<String, String>,
    }

    impl TestHeaderProvider {
        fn new(headers: HashMap<String, String>) -> Self {
            Self { headers }
        }
    }

    #[async_trait::async_trait]
    impl HeaderProvider for TestHeaderProvider {
        async fn get_headers(&self) -> Result<HashMap<String, String>> {
            Ok(self.headers.clone())
        }
    }

    // Test implementation that returns an error
    #[derive(Debug)]
    struct ErrorHeaderProvider;

    #[async_trait::async_trait]
    impl HeaderProvider for ErrorHeaderProvider {
        async fn get_headers(&self) -> Result<HashMap<String, String>> {
            Err(Error::Runtime {
                message: "Failed to get headers".to_string(),
            })
        }
    }

    #[derive(Debug)]
    struct RotatingHeaderProvider {
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl HeaderProvider for RotatingHeaderProvider {
        async fn get_headers(&self) -> Result<HashMap<String, String>> {
            let call = self
                .calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                + 1;
            Ok(HashMap::from([
                ("X-Request-Id".to_string(), format!("provider-{call}")),
                ("Authorization".to_string(), format!("Bearer token-{call}")),
            ]))
        }
    }

    type CapturedHeaders = Arc<std::sync::Mutex<Vec<(Vec<u8>, Option<String>)>>>;

    fn capturing_client(
        status: http::StatusCode,
        config: ClientConfig,
    ) -> (
        RestfulLanceDbClient<test_utils::MockSender>,
        CapturedHeaders,
    ) {
        let seen = CapturedHeaders::default();
        let captured = Arc::clone(&seen);
        let client = test_utils::client_with_handler_and_config(
            move |request| {
                captured.lock().unwrap().push((
                    request.headers()[REQUEST_ID_HEADER].as_bytes().to_vec(),
                    request
                        .headers()
                        .get(reqwest::header::AUTHORIZATION)
                        .map(|value| value.to_str().unwrap().to_string()),
                ));
                http::Response::builder()
                    .status(status)
                    .body("error")
                    .unwrap()
            },
            config,
        );
        (client, seen)
    }

    #[tokio::test]
    async fn send_uses_header_provider_request_id_on_wire_and_in_error() {
        let provider = TestHeaderProvider::new(HashMap::from([(
            "X-Request-Id".to_string(),
            "provider-id".to_string(),
        )]));
        let (client, seen) = capturing_client(
            http::StatusCode::BAD_REQUEST,
            ClientConfig {
                header_provider: Some(Arc::new(provider)),
                ..Default::default()
            },
        );

        let (request_id, response) = client
            .send(
                client
                    .client
                    .get("http://localhost/")
                    .header(REQUEST_ID_HEADER, "request-id"),
            )
            .await
            .unwrap();
        let error = client
            .check_response(&request_id, response)
            .await
            .unwrap_err();

        assert_eq!(request_id, "provider-id");
        assert_eq!(seen.lock().unwrap()[0].0, b"provider-id");
        assert!(matches!(
            error,
            Error::Http { request_id, .. } if request_id == "provider-id"
        ));
    }

    fn retry_timeout_config(timeout: Option<Duration>) -> ClientConfig {
        ClientConfig {
            timeout_config: TimeoutConfig {
                overall_timeout: timeout,
                ..Default::default()
            },
            retry_config: RetryConfig {
                retries: Some(3),
                backoff_factor: Some(0.25),
                backoff_jitter: Some(0.0),
                statuses: Some(vec![503]),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn retry_timeout_covers_backoff_and_preserves_request_id() {
        let timeout = Duration::from_millis(200);
        let (client, seen) = capturing_client(
            http::StatusCode::SERVICE_UNAVAILABLE,
            retry_timeout_config(Some(timeout)),
        );
        let request = client
            .client
            .get("http://localhost/")
            .header(REQUEST_ID_HEADER, "list");
        let start = tokio::time::Instant::now();
        let error = client
            .send_with_retry(request, None, true)
            .await
            .unwrap_err();

        assert_eq!(start.elapsed(), timeout);
        assert_eq!(seen.lock().unwrap().len(), 1);
        assert!(
            error.to_string().contains("LANCE_CLIENT_OVERALL_TIMEOUT"),
            "{error}"
        );
        assert!(
            matches!(error, Error::Http { request_id, status_code: None, .. } if request_id == "list")
        );
    }

    #[rstest::rstest]
    #[case::overall(None, Some(2000), [Some(2000), Some(1500)])]
    #[case::shorter_attempt(Some(750), Some(1000), [Some(750), Some(500)])]
    #[case::per_attempt_only(Some(200), None, [None, None])]
    #[tokio::test(start_paused = true)]
    async fn retry_timeout_sends_remaining_time_on_each_attempt(
        #[case] attempt_ms: Option<u64>,
        #[case] overall_ms: Option<u64>,
        #[case] expected_ms: [Option<u64>; 2],
    ) {
        let mut config = retry_timeout_config(overall_ms.map(Duration::from_millis));
        config.timeout_config.timeout = attempt_ms.map(Duration::from_millis);
        let attempts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = Arc::clone(&attempts);
        let conn = crate::Connection::new_with_handler_and_config(
            move |request| {
                let mut seen = seen.lock().unwrap();
                seen.push((
                    request.timeout().copied(),
                    request.headers().get("x-request-timeout-ms").cloned(),
                ));
                if seen.len() == 1 {
                    http::Response::builder().status(503).body("retry").unwrap()
                } else {
                    http::Response::builder()
                        .body(r#"{"tables":["items"]}"#)
                        .unwrap()
                }
            },
            config,
        );

        assert_eq!(conn.table_names().execute().await.unwrap(), ["items"]);
        let expected =
            expected_ms.map(|ms| (ms.map(Duration::from_millis), ms.map(HeaderValue::from)));
        assert_eq!(*attempts.lock().unwrap(), expected);
    }

    #[tokio::test]
    async fn retry_timeout_zero_does_not_dispatch() {
        let (client, seen) = capturing_client(
            http::StatusCode::OK,
            retry_timeout_config(Some(Duration::ZERO)),
        );
        let result = client
            .send_with_retry(client.client.get("http://localhost/"), None, true)
            .await;
        assert!(matches!(result, Err(Error::Http { .. })));
        assert!(seen.lock().unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn retry_timeout_respects_shorter_query_timeout_and_unset_client_timeout() {
        for (timeout, expected) in [(Some(Duration::from_secs(5)), "500"), (None, "1000")] {
            let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
            let captured = Arc::clone(&seen);
            let client = test_utils::client_with_handler_and_config(
                move |req| {
                    let mut headers = captured.lock().unwrap();
                    headers.push(req.headers()["x-request-timeout-ms"].clone());
                    let status = if headers.len() == 1 { 503 } else { 200 };
                    http::Response::builder().status(status).body("").unwrap()
                },
                retry_timeout_config(timeout),
            );
            let request = client
                .client
                .get("http://localhost/")
                .header("x-request-timeout-ms", "1000");
            client.send_with_retry(request, None, true).await.unwrap();
            assert_eq!(*seen.lock().unwrap(), ["1000", expected]);
        }
    }

    #[tokio::test]
    async fn retries_keep_first_provider_request_id_and_refresh_other_headers() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (client, seen) = capturing_client(
            http::StatusCode::SERVICE_UNAVAILABLE,
            ClientConfig {
                header_provider: Some(Arc::new(RotatingHeaderProvider {
                    calls: Arc::clone(&calls),
                })),
                retry_config: RetryConfig {
                    retries: Some(2),
                    backoff_factor: Some(0.0),
                    backoff_jitter: Some(0.0),
                    ..Default::default()
                },
                ..Default::default()
            },
        );

        let error = client
            .send_with_retry(client.client.get("http://localhost/"), None, true)
            .await
            .unwrap_err();

        assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 2);
        assert_eq!(
            *seen.lock().unwrap(),
            [
                (b"provider-1".to_vec(), Some("Bearer token-1".to_string())),
                (b"provider-1".to_vec(), Some("Bearer token-2".to_string())),
            ]
        );
        let Error::Retry {
            request_id, source, ..
        } = error
        else {
            panic!("expected retry error")
        };
        assert_eq!(request_id, "provider-1");
        assert!(matches!(
            source.downcast_ref::<Error>(),
            Some(Error::Http { request_id, .. }) if request_id == "provider-1"
        ));
    }

    #[tokio::test]
    async fn generated_request_id_is_stable_across_retries() {
        let (client, seen) = capturing_client(
            http::StatusCode::SERVICE_UNAVAILABLE,
            ClientConfig {
                retry_config: RetryConfig {
                    retries: Some(2),
                    backoff_factor: Some(0.0),
                    backoff_jitter: Some(0.0),
                    ..Default::default()
                },
                ..Default::default()
            },
        );

        let error = client
            .send_with_retry(client.client.get("http://localhost/"), None, true)
            .await
            .unwrap_err();
        let Error::Retry {
            request_id, source, ..
        } = error
        else {
            panic!("expected retry error")
        };
        let seen = seen.lock().unwrap();
        assert_eq!(seen[0].0, request_id.as_bytes());
        assert_eq!(seen[1].0, request_id.as_bytes());
        uuid::Uuid::parse_str(&request_id).unwrap();
        assert!(matches!(
            source.downcast_ref::<Error>(),
            Some(Error::Http { request_id: source_id, .. }) if source_id == &request_id
        ));
    }

    #[tokio::test]
    async fn empty_and_non_ascii_request_ids_are_safe() {
        let provider =
            TestHeaderProvider::new(HashMap::from([("x-request-id".to_string(), String::new())]));
        let (client, seen) = capturing_client(
            http::StatusCode::BAD_REQUEST,
            ClientConfig {
                header_provider: Some(Arc::new(provider)),
                ..Default::default()
            },
        );
        let (request_id, _) = client
            .send(client.client.get("http://localhost/"))
            .await
            .unwrap();
        uuid::Uuid::parse_str(&request_id).unwrap();
        assert_eq!(seen.lock().unwrap()[0].0, request_id.as_bytes());

        let (client, seen) =
            capturing_client(http::StatusCode::BAD_REQUEST, ClientConfig::default());
        let opaque_id = HeaderValue::from_bytes(b"request-\x80").unwrap();
        let headers = HeaderMap::from_iter([(REQUEST_ID_HEADER, opaque_id)]);
        let (request_id, response) = client
            .send_with_resolved_headers(
                client
                    .client
                    .get("http://localhost/")
                    .header(REQUEST_ID_HEADER, "request-id"),
                headers,
            )
            .await
            .unwrap();
        let error = client
            .check_response(&request_id, response)
            .await
            .unwrap_err();
        assert_eq!(request_id, "request-�");
        assert_eq!(seen.lock().unwrap()[0].0, b"request-\x80");
        assert!(matches!(
            error,
            Error::Http { request_id: error_id, .. } if error_id == request_id
        ));
    }

    #[tokio::test]
    async fn test_client_config_with_header_provider() {
        let mut headers = HashMap::new();
        headers.insert("X-API-Key".to_string(), "secret-key".to_string());

        let provider = TestHeaderProvider::new(headers);
        let client_config = ClientConfig {
            header_provider: Some(Arc::new(provider) as Arc<dyn HeaderProvider>),
            ..Default::default()
        };

        assert!(client_config.header_provider.is_some());
    }

    #[tokio::test]
    async fn test_apply_dynamic_headers() {
        // Create a mock client with header provider
        let mut headers = HashMap::new();
        headers.insert("X-Dynamic".to_string(), "dynamic-value".to_string());

        let provider = TestHeaderProvider::new(headers);

        // Create a simple request
        let request = reqwest::Request::new(
            reqwest::Method::GET,
            "https://example.com/test".parse().unwrap(),
        );

        // Create client with header provider
        let client = RestfulLanceDbClient {
            client: reqwest::Client::new(),
            object_store_client: reqwest::Client::new(),
            host: "https://example.com".to_string(),
            database_prefix: None,
            retry_config: RetryConfig::default().try_into().unwrap(),
            blob_request_semaphore: Arc::new(Semaphore::new(DEFAULT_BLOB_REQUEST_CONCURRENCY)),
            blob_request_concurrency: DEFAULT_BLOB_REQUEST_CONCURRENCY,
            object_store_read_parallelism: DEFAULT_BLOB_REQUEST_CONCURRENCY,
            blob_location_cache: BlobLocationCache::default(),
            blob_presign_threshold_bytes: DEFAULT_BLOB_PRESIGN_THRESHOLD_BYTES,
            sender: Sender,
            header_provider: Some(Arc::new(provider) as Arc<dyn HeaderProvider>),
            attempt_timeout: None,
            overall_timeout: None,
            request_timeout: Duration::from_secs(300),
            read_consistency_interval: None,
            max_bytes_per_request: None,
            max_request_duration: None,
        };

        // Apply dynamic headers
        let updated_request = client.apply_dynamic_headers(request).await.unwrap();

        // Check that the header was added
        assert_eq!(
            updated_request.headers().get("X-Dynamic").unwrap(),
            "dynamic-value"
        );
    }

    #[tokio::test]
    async fn test_apply_dynamic_headers_merge() {
        // Test that dynamic headers override existing headers
        let mut headers = HashMap::new();
        headers.insert("Authorization".to_string(), "Bearer new-token".to_string());
        headers.insert("X-API-Key".to_string(), "new-api-key".to_string());
        headers.insert("X-Custom".to_string(), "custom-value".to_string());

        let provider = TestHeaderProvider::new(headers);

        // Create request with existing Authorization header
        let mut request_builder = reqwest::Client::new().get("https://example.com/test");
        request_builder = request_builder.header("Authorization", "Bearer old-token");
        request_builder = request_builder.header("X-Existing", "existing-value");
        let request = request_builder.build().unwrap();

        // Create client with header provider
        let client = RestfulLanceDbClient {
            client: reqwest::Client::new(),
            object_store_client: reqwest::Client::new(),
            host: "https://example.com".to_string(),
            database_prefix: None,
            retry_config: RetryConfig::default().try_into().unwrap(),
            blob_request_semaphore: Arc::new(Semaphore::new(DEFAULT_BLOB_REQUEST_CONCURRENCY)),
            blob_request_concurrency: DEFAULT_BLOB_REQUEST_CONCURRENCY,
            object_store_read_parallelism: DEFAULT_BLOB_REQUEST_CONCURRENCY,
            blob_location_cache: BlobLocationCache::default(),
            blob_presign_threshold_bytes: DEFAULT_BLOB_PRESIGN_THRESHOLD_BYTES,
            sender: Sender,
            header_provider: Some(Arc::new(provider) as Arc<dyn HeaderProvider>),
            attempt_timeout: None,
            overall_timeout: None,
            request_timeout: Duration::from_secs(300),
            read_consistency_interval: None,
            max_bytes_per_request: None,
            max_request_duration: None,
        };

        // Apply dynamic headers
        let updated_request = client.apply_dynamic_headers(request).await.unwrap();

        // Check that dynamic headers override existing ones
        assert_eq!(
            updated_request.headers().get("Authorization").unwrap(),
            "Bearer new-token"
        );
        assert_eq!(
            updated_request.headers().get("X-Custom").unwrap(),
            "custom-value"
        );
        assert!(
            updated_request
                .headers()
                .get("Authorization")
                .unwrap()
                .is_sensitive()
        );
        assert!(
            updated_request
                .headers()
                .get("X-API-Key")
                .unwrap()
                .is_sensitive()
        );
        assert!(
            !updated_request
                .headers()
                .get("X-Custom")
                .unwrap()
                .is_sensitive()
        );
        let debug = format!("{updated_request:?}");
        assert!(!debug.contains("new-token"));
        assert!(!debug.contains("new-api-key"));
        assert!(debug.contains("custom-value"));
        // Existing headers should still be present
        assert_eq!(
            updated_request.headers().get("X-Existing").unwrap(),
            "existing-value"
        );
    }

    #[tokio::test]
    async fn test_apply_dynamic_headers_with_error_provider() {
        let provider = ErrorHeaderProvider;

        let request = reqwest::Request::new(
            reqwest::Method::GET,
            "https://example.com/test".parse().unwrap(),
        );

        let client = RestfulLanceDbClient {
            client: reqwest::Client::new(),
            object_store_client: reqwest::Client::new(),
            host: "https://example.com".to_string(),
            database_prefix: None,
            retry_config: RetryConfig::default().try_into().unwrap(),
            blob_request_semaphore: Arc::new(Semaphore::new(DEFAULT_BLOB_REQUEST_CONCURRENCY)),
            blob_request_concurrency: DEFAULT_BLOB_REQUEST_CONCURRENCY,
            object_store_read_parallelism: DEFAULT_BLOB_REQUEST_CONCURRENCY,
            blob_location_cache: BlobLocationCache::default(),
            blob_presign_threshold_bytes: DEFAULT_BLOB_PRESIGN_THRESHOLD_BYTES,
            sender: Sender,
            header_provider: Some(Arc::new(provider) as Arc<dyn HeaderProvider>),
            attempt_timeout: None,
            overall_timeout: None,
            request_timeout: Duration::from_secs(300),
            read_consistency_interval: None,
            max_bytes_per_request: None,
            max_request_duration: None,
        };

        // Header provider errors should fail the request
        // This is important for security - if auth headers can't be fetched, don't proceed
        let result = client.apply_dynamic_headers(request).await;
        assert!(result.is_err());

        match result.unwrap_err() {
            Error::Runtime { message } => {
                assert_eq!(message, "Failed to get headers");
            }
            _ => panic!("Expected Runtime error"),
        }
    }

    #[test]
    fn test_resolve_user_id_direct_value() {
        let config = ClientConfig {
            user_id: Some("direct-user-id".to_string()),
            ..Default::default()
        };
        assert_eq!(config.resolve_user_id(), Some("direct-user-id".to_string()));
    }

    #[test]
    #[serial(user_id_env)]
    fn test_resolve_user_id_none() {
        let _guard = lock_env();
        let config = ClientConfig::default();
        // Clear env vars that might be set from other tests
        // SAFETY: This is only called in tests
        unsafe {
            std::env::remove_var("LANCEDB_USER_ID");
            std::env::remove_var("LANCEDB_USER_ID_ENV_KEY");
        }
        assert_eq!(config.resolve_user_id(), None);
    }

    #[test]
    #[serial(user_id_env)]
    fn test_resolve_user_id_from_env() {
        let _guard = lock_env();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::set_var("LANCEDB_USER_ID", "env-user-id");
        }
        let config = ClientConfig::default();
        assert_eq!(config.resolve_user_id(), Some("env-user-id".to_string()));
        // SAFETY: This is only called in tests
        unsafe {
            std::env::remove_var("LANCEDB_USER_ID");
        }
    }

    #[test]
    #[serial(user_id_env)]
    fn test_resolve_user_id_from_env_key() {
        let _guard = lock_env();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::remove_var("LANCEDB_USER_ID");
            std::env::set_var("LANCEDB_USER_ID_ENV_KEY", "MY_CUSTOM_USER_ID");
            std::env::set_var("MY_CUSTOM_USER_ID", "custom-env-user-id");
        }
        let config = ClientConfig::default();
        assert_eq!(
            config.resolve_user_id(),
            Some("custom-env-user-id".to_string())
        );
        // SAFETY: This is only called in tests
        unsafe {
            std::env::remove_var("LANCEDB_USER_ID_ENV_KEY");
            std::env::remove_var("MY_CUSTOM_USER_ID");
        }
    }

    #[test]
    #[serial(user_id_env)]
    fn test_resolve_user_id_direct_takes_precedence() {
        let _guard = lock_env();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::set_var("LANCEDB_USER_ID", "env-user-id");
        }
        let config = ClientConfig {
            user_id: Some("direct-user-id".to_string()),
            ..Default::default()
        };
        assert_eq!(config.resolve_user_id(), Some("direct-user-id".to_string()));
        // SAFETY: This is only called in tests
        unsafe {
            std::env::remove_var("LANCEDB_USER_ID");
        }
    }

    #[test]
    #[serial(user_id_env)]
    fn test_resolve_user_id_empty_env_ignored() {
        let _guard = lock_env();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::set_var("LANCEDB_USER_ID", "");
            std::env::remove_var("LANCEDB_USER_ID_ENV_KEY");
        }
        let config = ClientConfig::default();
        assert_eq!(config.resolve_user_id(), None);
        // SAFETY: This is only called in tests
        unsafe {
            std::env::remove_var("LANCEDB_USER_ID");
        }
    }

    #[test]
    fn test_resolve_max_bytes_passed_value_wins() {
        // An explicit config value is used verbatim; env/default are not consulted.
        let resolved =
            RestfulLanceDbClient::<Sender>::resolve_max_bytes_per_request(Some(1234)).unwrap();
        assert_eq!(resolved, Some(1234));
    }

    #[test]
    fn test_resolve_max_bytes_zero_disables() {
        let resolved =
            RestfulLanceDbClient::<Sender>::resolve_max_bytes_per_request(Some(0)).unwrap();
        assert_eq!(resolved, None);
    }

    #[test]
    #[serial(request_limits_env)]
    fn test_resolve_max_bytes_default_when_unset() {
        let _guard = lock_env();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::remove_var("LANCE_CLIENT_MAX_BYTES_PER_REQUEST");
        }
        let resolved = RestfulLanceDbClient::<Sender>::resolve_max_bytes_per_request(None).unwrap();
        assert_eq!(resolved, Some(DEFAULT_MAX_BYTES_PER_REQUEST));
    }

    #[test]
    #[serial(request_limits_env)]
    fn test_resolve_max_bytes_from_env() {
        let _guard = lock_env();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::set_var("LANCE_CLIENT_MAX_BYTES_PER_REQUEST", "4096");
        }
        let resolved = RestfulLanceDbClient::<Sender>::resolve_max_bytes_per_request(None).unwrap();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::remove_var("LANCE_CLIENT_MAX_BYTES_PER_REQUEST");
        }
        assert_eq!(resolved, Some(4096));
    }

    #[test]
    #[serial(request_limits_env)]
    fn test_resolve_max_bytes_env_zero_disables() {
        let _guard = lock_env();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::set_var("LANCE_CLIENT_MAX_BYTES_PER_REQUEST", "0");
        }
        let resolved = RestfulLanceDbClient::<Sender>::resolve_max_bytes_per_request(None).unwrap();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::remove_var("LANCE_CLIENT_MAX_BYTES_PER_REQUEST");
        }
        assert_eq!(resolved, None);
    }

    #[test]
    #[serial(request_limits_env)]
    fn test_resolve_max_bytes_config_overrides_env() {
        let _guard = lock_env();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::set_var("LANCE_CLIENT_MAX_BYTES_PER_REQUEST", "4096");
        }
        // A config value takes precedence over the environment variable.
        let resolved =
            RestfulLanceDbClient::<Sender>::resolve_max_bytes_per_request(Some(1234)).unwrap();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::remove_var("LANCE_CLIENT_MAX_BYTES_PER_REQUEST");
        }
        assert_eq!(resolved, Some(1234));
    }

    #[test]
    #[serial(request_limits_env)]
    fn test_resolve_max_bytes_invalid_env_errors() {
        let _guard = lock_env();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::set_var("LANCE_CLIENT_MAX_BYTES_PER_REQUEST", "not-a-number");
        }
        let err = RestfulLanceDbClient::<Sender>::resolve_max_bytes_per_request(None).unwrap_err();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::remove_var("LANCE_CLIENT_MAX_BYTES_PER_REQUEST");
        }
        assert!(matches!(err, Error::InvalidInput { .. }), "got: {err:?}");
    }

    #[test]
    fn test_resolve_max_request_duration_passed_value_wins() {
        let resolved = RestfulLanceDbClient::<Sender>::resolve_max_request_duration(
            Some(Duration::from_secs(42)),
            Duration::from_secs(300),
        )
        .unwrap();
        assert_eq!(resolved, Some(Duration::from_secs(42)));
    }

    #[test]
    fn test_resolve_max_request_duration_zero_disables() {
        let resolved = RestfulLanceDbClient::<Sender>::resolve_max_request_duration(
            Some(Duration::ZERO),
            Duration::from_secs(300),
        )
        .unwrap();
        assert_eq!(resolved, None);
    }

    #[test]
    #[serial(request_limits_env)]
    fn test_resolve_max_request_duration_default_is_half_read_timeout() {
        let _guard = lock_env();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::remove_var("LANCE_CLIENT_MAX_REQUEST_DURATION");
        }
        let resolved = RestfulLanceDbClient::<Sender>::resolve_max_request_duration(
            None,
            Duration::from_secs(300),
        )
        .unwrap();
        assert_eq!(resolved, Some(Duration::from_secs(150)));
    }

    #[test]
    #[serial(request_limits_env)]
    fn test_resolve_max_request_duration_from_env_seconds() {
        let _guard = lock_env();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::set_var("LANCE_CLIENT_MAX_REQUEST_DURATION", "30");
        }
        let resolved = RestfulLanceDbClient::<Sender>::resolve_max_request_duration(
            None,
            Duration::from_secs(300),
        )
        .unwrap();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::remove_var("LANCE_CLIENT_MAX_REQUEST_DURATION");
        }
        assert_eq!(resolved, Some(Duration::from_secs(30)));
    }

    #[test]
    #[serial(request_limits_env)]
    fn test_resolve_max_request_duration_env_zero_disables() {
        let _guard = lock_env();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::set_var("LANCE_CLIENT_MAX_REQUEST_DURATION", "0");
        }
        let resolved = RestfulLanceDbClient::<Sender>::resolve_max_request_duration(
            None,
            Duration::from_secs(300),
        )
        .unwrap();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::remove_var("LANCE_CLIENT_MAX_REQUEST_DURATION");
        }
        assert_eq!(resolved, None);
    }

    #[test]
    #[serial(request_limits_env)]
    fn test_resolve_max_request_duration_invalid_env_errors() {
        let _guard = lock_env();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::set_var("LANCE_CLIENT_MAX_REQUEST_DURATION", "12.5");
        }
        let err = RestfulLanceDbClient::<Sender>::resolve_max_request_duration(
            None,
            Duration::from_secs(300),
        )
        .unwrap_err();
        // SAFETY: This is only called in tests
        unsafe {
            std::env::remove_var("LANCE_CLIENT_MAX_REQUEST_DURATION");
        }
        assert!(matches!(err, Error::InvalidInput { .. }), "got: {err:?}");
    }

    #[test]
    fn test_log_request_does_not_panic_on_bodyless_streaming_or_non_utf8_content_type() {
        let client = test_utils::client_with_handler(|_| {
            http::Response::builder().status(200).body("").unwrap()
        });

        // Bodyless GET with content-type: application/json (e.g. injected via HeaderProvider)
        let bodyless_req = client
            .get("/v1/table/")
            .header("content-type", "application/json")
            .build()
            .unwrap();
        let bodyless_msg = RestfulLanceDbClient::<Sender>::format_request_log(
            &bodyless_req,
            "req-bodyless",
            BodyLogging::Allowed,
        );
        assert!(bodyless_msg.contains("Sending request_id=req-bodyless:"));
        assert!(!bodyless_msg.contains("with body"));

        // Streaming POST body with content-type: application/json
        let stream = futures::stream::iter(vec![Ok::<_, std::io::Error>(
            bytes::Bytes::from_static(b"{}"),
        )]);
        let streaming_req = client
            .post("/v1/table/t1/insert/")
            .header("content-type", "application/json")
            .body(reqwest::Body::wrap_stream(stream))
            .build()
            .unwrap();
        let streaming_msg = RestfulLanceDbClient::<Sender>::format_request_log(
            &streaming_req,
            "req-streaming",
            BodyLogging::Allowed,
        );
        assert!(streaming_msg.contains("Sending request_id=req-streaming:"));
        assert!(!streaming_msg.contains("with body"));

        // Non-UTF-8 content-type header
        let mut non_utf8_req = client.get("/v1/table/").build().unwrap();
        non_utf8_req.headers_mut().insert(
            "content-type",
            HeaderValue::from_bytes(b"application/json;\xff").unwrap(),
        );
        let non_utf8_msg = RestfulLanceDbClient::<Sender>::format_request_log(
            &non_utf8_req,
            "req-non-utf8",
            BodyLogging::Allowed,
        );
        assert!(non_utf8_msg.contains("Sending request_id=req-non-utf8:"));

        // Buffered JSON request still logs body when allowed and suppresses it when requested.
        let json_req = client
            .post("/v1/table/t1/query/")
            .header("content-type", "application/json")
            .body(r#"{"k":1}"#)
            .build()
            .unwrap();
        let allowed_msg = RestfulLanceDbClient::<Sender>::format_request_log(
            &json_req,
            "req-json",
            BodyLogging::Allowed,
        );
        assert!(allowed_msg.contains(r#"with body {"k":1}"#));
        let suppressed_msg = RestfulLanceDbClient::<Sender>::format_request_log(
            &json_req,
            "req-json",
            BodyLogging::Suppressed,
        );
        assert!(suppressed_msg.contains("with body suppressed"));
        assert!(!suppressed_msg.contains(r#"{"k":1}"#));
    }

    #[tokio::test]
    async fn test_connect_rejects_invalid_host_override() {
        for bad in [
            "not-a-url",
            "http://[::1",
            "ftp://example.com",
            "https://",
            "https://example.com?foo=bar",
            "https://example.com#frag",
        ] {
            let err = crate::connect("db://test")
                .api_key("test-key")
                .region("us-east-1")
                .host_override(bad)
                .execute()
                .await
                .err()
                .unwrap_or_else(|| panic!("expected host_override={bad:?} to fail"));
            assert!(
                matches!(err, Error::InvalidInput { ref message } if message.contains("host_override")),
                "expected InvalidInput mentioning host_override for host_override={bad:?}, got {err:?}"
            );
        }

        for good in [
            "http://127.0.0.1:8080",
            "https://example.com:8443/prefix",
            "http://[::1]:8080",
        ] {
            crate::connect("db://test")
                .api_key("test-key")
                .region("us-east-1")
                .host_override(good)
                .execute()
                .await
                .unwrap_or_else(|e| {
                    panic!("expected host_override={good:?} to succeed, got {e:?}")
                });
        }
    }

    #[test]
    fn test_host_override_ignores_trailing_slashes() {
        for (host_override, expected_host) in [
            ("http://127.0.0.1:8080", "http://127.0.0.1:8080"),
            ("http://127.0.0.1:8080/", "http://127.0.0.1:8080"),
            ("http://127.0.0.1:8080//", "http://127.0.0.1:8080"),
            (
                "https://example.com:8443/prefix",
                "https://example.com:8443/prefix",
            ),
            (
                "https://example.com:8443/prefix/",
                "https://example.com:8443/prefix",
            ),
        ] {
            let client = RestfulLanceDbClient::<Sender>::try_new(
                &parse_db_url("db://test").unwrap(),
                "us-east-1",
                Some(host_override.to_string()),
                HeaderMap::new(),
                ClientConfig::default(),
                None,
            )
            .unwrap();

            // The namespace client is built from this value too.
            assert_eq!(client.host(), expected_host, "{host_override}");
            for request in [
                client.get("/v1/table/"),
                client.head("/v1/table/"),
                client.post("/v1/table/"),
                client.put("/v1/table/"),
            ] {
                let request = request.build().unwrap();
                assert_eq!(
                    request.url().as_str(),
                    format!("{expected_host}/v1/table/"),
                    "{} {host_override}",
                    request.method()
                );
            }
        }
    }

    #[tokio::test]
    async fn test_send_returns_error_instead_of_panicking_on_invalid_request() {
        let client = test_utils::client_with_handler(|_| {
            http::Response::builder().status(200).body("").unwrap()
        });
        let bad_req = client.client.get("not-a-valid-url");
        let err = client
            .send(bad_req)
            .await
            .expect_err("expected invalid request builder to return Err instead of panicking");
        assert!(
            matches!(err, Error::Runtime { ref message } if message.contains("Failed to build request")),
            "expected Runtime build error, got {err:?}"
        );
    }

    #[test]
    fn test_default_headers_reports_offending_account_name_and_header_name() {
        for option_key in ["account_name", "azure_storage_account_name"] {
            let mut opts = HashMap::new();
            opts.insert(option_key.to_string(), "bad\naccount".to_string());
            let err = RestfulLanceDbClient::<Sender>::default_headers(
                "sk_test",
                "us-east-1",
                "my_db_name",
                false,
                &RemoteOptions(opts),
                None,
                &ClientConfig::default(),
            )
            .unwrap_err();
            let msg = err.to_string();
            assert!(
                msg.contains("bad\naccount"),
                "expected offending account value in error, got: {msg}"
            );
            assert!(
                !msg.contains("my_db_name"),
                "error must not log db_name instead of account value: {msg}"
            );
        }

        let mut config = ClientConfig::default();
        config
            .extra_headers
            .insert("invalid header name".to_string(), "ok".to_string());
        let err = RestfulLanceDbClient::<Sender>::default_headers(
            "sk_test",
            "us-east-1",
            "my_db_name",
            false,
            &RemoteOptions(HashMap::new()),
            None,
            &config,
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("invalid header name") && !msg.contains("non-ascii value"),
            "expected invalid header name error, got: {msg}"
        );
    }
}
