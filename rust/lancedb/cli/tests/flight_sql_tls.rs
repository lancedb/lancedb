// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! End-to-end TLS and SQL file-execution coverage for the Flight SQL transport.
//!
//! A throwaway CA signs a server certificate for `127.0.0.1`, a real Flight
//! server serves it over TLS, and the CLI's executor connects with the CA
//! supplied through `--ca-cert`. The negative cases prove verification is
//! genuinely happening rather than being skipped.

use std::net::SocketAddr;
use std::pin::Pin;

use arrow_array::{Int32Array, RecordBatch, StringArray};
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::sql::{Any, CommandStatementQuery};
use arrow_flight::utils::batches_to_flight_data;
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use arrow_schema::{DataType, Field, Schema};
use axum::extract::OriginalUri;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use futures::{Stream, TryStreamExt};
use lancedb_cli::dml_result::{DmlOperation, DmlResult};
use lancedb_cli::server_config::TlsOptions;
use lancedb_cli::sql_executor::SdkSqlExecutor as FlightSqlExecutor;
use lancedb_cli::sql_executor::{SqlQueryExecutor, SqlResult};
use prost::Message;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Identity, Server, ServerTlsConfig};
use tonic::{Request, Response, Status, Streaming};

#[path = "support/index_listing.rs"]
mod index_listing;

/// The single column the stub server returns, asserted by the tests.
const ANSWER: i32 = 42;
const PROFILE_AZURE_ACCOUNT: &str = "cli-profile-account";

/// tonic's server-side TLS needs a process-level rustls crypto provider; unlike
/// the client path it has no built-in fallback.
fn init_crypto_provider() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        #[allow(deprecated, reason = "Use the same TLS provider as the CLI")]
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

/// Minimal Flight service: enough for `execute_query` to complete a round trip.
/// Everything the CLI does not call is left unimplemented on purpose.
#[derive(Clone, Default)]
struct StubFlightService {
    queries: Option<Arc<Mutex<Vec<String>>>>,
    verify_profile_azure_account: bool,
    reject_reconnect: Option<Arc<AtomicUsize>>,
    result_frames: Option<Vec<Result<FlightData, Status>>>,
    /// How long `do_get` waits before answering, to stand in for a slow query.
    query_delay: Option<std::time::Duration>,
}

/// The SDK wraps a Flight SQL command in a ticket's field 2.
#[derive(Clone, PartialEq, Message)]
struct CommandTicket {
    #[prost(bytes = "vec", tag = "2")]
    command: Vec<u8>,
}

impl StubFlightService {
    fn batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "answer",
            DataType::Int32,
            false,
        )]));
        RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![ANSWER]))]).unwrap()
    }
}

#[tonic::async_trait]
impl FlightService for StubFlightService {
    type HandshakeStream = BoxStream<HandshakeResponse>;
    type ListFlightsStream = BoxStream<FlightInfo>;
    type DoGetStream = BoxStream<FlightData>;
    type DoPutStream = BoxStream<PutResult>;
    type DoExchangeStream = BoxStream<FlightData>;
    type DoActionStream = BoxStream<arrow_flight::Result>;
    type ListActionsStream = BoxStream<ActionType>;

    async fn get_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let endpoint = FlightEndpoint::new().with_ticket(Ticket::new("stub"));
        Ok(Response::new(FlightInfo::new().with_endpoint(endpoint)))
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        if let Some(delay) = self.query_delay {
            tokio::time::sleep(delay).await;
        }
        if let Some(queries) = &self.queries {
            if self.verify_profile_azure_account
                && request
                    .metadata()
                    .get("x-azure-storage-account-name")
                    .and_then(|v| v.to_str().ok())
                    != Some(PROFILE_AZURE_ACCOUNT)
            {
                return Err(Status::invalid_argument(
                    "missing configured Azure storage account",
                ));
            }
            let ticket = CommandTicket::decode(request.into_inner().ticket).unwrap();
            let command = Any::decode(ticket.command.as_slice())
                .unwrap()
                .unpack::<CommandStatementQuery>()
                .unwrap()
                .unwrap();
            queries.lock().unwrap().push(command.query);
        }
        if let Some(frames) = &self.result_frames {
            return Ok(Response::new(Box::pin(futures::stream::iter(
                frames.clone(),
            ))));
        }
        let batch = Self::batch();
        let stream = FlightDataEncoderBuilder::new()
            .build(futures::stream::once(async move { Ok(batch) }))
            .map_err(|err| Status::internal(err.to_string()));
        Ok(Response::new(Box::pin(stream)))
    }

    async fn handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        Err(Status::unimplemented("handshake"))
    }

    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        Err(Status::unimplemented("list_flights"))
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        let endpoint = FlightEndpoint::new().with_ticket(Ticket::new("stub"));
        let info = FlightInfo::new()
            .with_endpoint(endpoint)
            .try_with_schema(&Self::batch().schema())
            .unwrap();
        Ok(Response::new(PollInfo {
            info: Some(info),
            flight_descriptor: None,
            progress: Some(1.0),
            expiration_time: None,
        }))
    }

    async fn get_schema(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        Err(Status::unimplemented("get_schema"))
    }

    async fn do_put(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        Err(Status::unimplemented("do_put"))
    }

    async fn do_exchange(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("do_exchange"))
    }

    async fn do_action(
        &self,
        _request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        Err(Status::unimplemented("do_action"))
    }

    async fn list_actions(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        if self
            .reject_reconnect
            .as_ref()
            .is_some_and(|probes| probes.fetch_add(1, Ordering::Relaxed) > 0)
        {
            return Err(Status::unavailable("reconnect rejected by test server"));
        }
        Err(Status::unimplemented("list_actions"))
    }
}

/// A CA plus the server and client certificates it signed. The server
/// certificate is valid for `127.0.0.1`.
struct TestCerts {
    ca_pem: String,
    server_cert_pem: String,
    server_key_pem: String,
    client_cert_pem: String,
    client_key_pem: String,
}

fn generate_certs() -> TestCerts {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair, PKCS_ECDSA_P256_SHA256};

    let mut ca_params = CertificateParams::new(vec!["Test CA".to_string()]);
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_pair = Some(KeyPair::generate(&PKCS_ECDSA_P256_SHA256).unwrap());
    let ca_cert = rcgen::Certificate::from_params(ca_params).unwrap();

    // The SANs must cover the address the client dials, or the handshake fails
    // hostname verification even with the right CA.
    let mut server_params =
        CertificateParams::new(vec!["localhost".to_string(), "127.0.0.1".to_string()]);
    server_params.key_pair = Some(KeyPair::generate(&PKCS_ECDSA_P256_SHA256).unwrap());
    let server_cert = rcgen::Certificate::from_params(server_params).unwrap();

    let mut client_params = CertificateParams::new(vec!["test-client".to_string()]);
    client_params.key_pair = Some(KeyPair::generate(&PKCS_ECDSA_P256_SHA256).unwrap());
    let client_cert = rcgen::Certificate::from_params(client_params).unwrap();

    TestCerts {
        ca_pem: ca_cert.serialize_pem().unwrap(),
        server_cert_pem: server_cert.serialize_pem_with_signer(&ca_cert).unwrap(),
        server_key_pem: server_cert.serialize_private_key_pem(),
        client_cert_pem: client_cert.serialize_pem_with_signer(&ca_cert).unwrap(),
        client_key_pem: client_cert.serialize_private_key_pem(),
    }
}

/// Start the stub Flight server over TLS on an ephemeral port. The server stops
/// when the returned shutdown sender is dropped.
async fn start_tls_server(certs: &TestCerts) -> (SocketAddr, tokio::sync::oneshot::Sender<()>) {
    start_server(certs, false).await
}

/// Same, but the server demands a client certificate signed by the test CA.
async fn start_mtls_server(certs: &TestCerts) -> (SocketAddr, tokio::sync::oneshot::Sender<()>) {
    start_server(certs, true).await
}

async fn start_server(
    certs: &TestCerts,
    require_client_cert: bool,
) -> (SocketAddr, tokio::sync::oneshot::Sender<()>) {
    init_crypto_provider();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();

    let identity = Identity::from_pem(&certs.server_cert_pem, &certs.server_key_pem);
    let mut tls = ServerTlsConfig::new().identity(identity);
    if require_client_cert {
        tls = tls.client_ca_root(tonic::transport::Certificate::from_pem(&certs.ca_pem));
    }
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();

    tokio::spawn(async move {
        Server::builder()
            .tls_config(tls)
            .unwrap()
            .add_service(FlightServiceServer::new(StubFlightService::default()))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
    });

    (addr, shutdown_tx)
}

fn write_pem(dir: &tempfile::TempDir, name: &str, contents: &str) -> String {
    let path = dir.path().join(name);
    std::fs::write(&path, contents).unwrap();
    path.to_str().unwrap().to_string()
}

/// Exercise argument parsing, file reading, script execution, and SQL transport.
/// The stub records SQL without executing it against a database.
async fn run_sql_cli(args: &[&str], script: Option<&str>) -> (std::process::Output, Vec<String>) {
    run_sql_cli_with_options(args, script, true, None).await
}

async fn run_sql_cli_with_options(
    args: &[&str],
    script: Option<&str>,
    http_available: bool,
    result_frames: Option<Vec<Result<FlightData, Status>>>,
) -> (std::process::Output, Vec<String>) {
    let service = StubFlightService {
        result_frames,
        ..Default::default()
    };
    run_sql_cli_with_service(args, script, http_available, service).await
}

/// Like `run_sql_cli_with_options`, with a stub service the caller configured.
/// The stub records each query it receives.
async fn run_sql_cli_with_service(
    args: &[&str],
    script: Option<&str>,
    http_available: bool,
    service: StubFlightService,
) -> (std::process::Output, Vec<String>) {
    run_sql_cli_with_input(args, script, http_available, service, None).await
}

/// Like `run_sql_cli_with_service`. The CLI's standard input is empty and not a
/// terminal unless `stdin` is set.
async fn run_sql_cli_with_input(
    args: &[&str],
    script: Option<&str>,
    http_available: bool,
    mut service: StubFlightService,
    stdin: Option<&str>,
) -> (std::process::Output, Vec<String>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let sql_endpoint = format!("http://{}", listener.local_addr().unwrap());
    service.verify_profile_azure_account = true;
    let (sql_server, queries) = spawn_script_flight(listener, service);
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let http_endpoint = format!("http://{}", listener.local_addr().unwrap());
    let app = axum::Router::new()
        .route(
            "/v1/table/widgets/describe/",
            axum::routing::post(|headers: HeaderMap| async move {
                if headers
                    .get("x-azure-storage-account-name")
                    .and_then(|value| value.to_str().ok())
                    != Some(PROFILE_AZURE_ACCOUNT)
                {
                    return Err((StatusCode::BAD_REQUEST, "missing configured Azure storage account"));
                }
                Ok(axum::Json(serde_json::json!({
                    "version": 1,
                    "schema": {
                        "fields": [{"name": "widget_id", "type": {"type": "int32"}, "nullable": false}]
                    }
                })))
            }),
        )
        .fallback(|| async { axum::Json(serde_json::json!({"tables": []})) });
    let http_server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("script.sql");
    if let Some(script) = script {
        std::fs::write(&path, script).unwrap();
    }
    let mut config = lancedb_cli::server_config::Config::default();
    config.set_profile(
        "test",
        lancedb_cli::server_config::Profile {
            sql_server_url: Some(sql_endpoint),
            http_server_url: Some(if http_available {
                http_endpoint
            } else {
                "http://127.0.0.1:1".into()
            }),
            database: Some("test".into()),
            api_key: Some("test-key".into()),
            azure_storage_account_name: Some(PROFILE_AZURE_ACCOUNT.into()),
            ..Default::default()
        },
    );
    config.set_default_profile("test");
    config
        .save_to_path(&dir.path().join(".lancedb/config.toml"))
        .unwrap();
    let output = run_cli_process(dir.path(), args, stdin).await;
    sql_server.abort();
    http_server.abort();
    let recorded = queries.lock().unwrap().clone();
    (output, recorded)
}

fn spawn_script_flight(
    listener: TcpListener,
    mut service: StubFlightService,
) -> (tokio::task::JoinHandle<()>, Arc<Mutex<Vec<String>>>) {
    let queries = Arc::new(Mutex::new(Vec::new()));
    service.queries = Some(queries.clone());
    let task = tokio::spawn(async move {
        Server::builder()
            .add_service(FlightServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    (task, queries)
}

fn cli_command(dir: &std::path::Path, args: &[&str]) -> tokio::process::Command {
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_lancedb"));
    command
        .args(args)
        .current_dir(dir)
        .env("HOME", dir)
        .env("XDG_DATA_HOME", dir.join("data"))
        .env("XDG_CONFIG_HOME", dir.join("config"))
        .env_remove("LANCEDB_API_KEY")
        .env_remove("LANCEDB_OIDC_ACCESS_TOKEN")
        .env_remove("LANCEDB_OIDC_ACCESS_TOKEN_FILE")
        .env_remove("LANCEDB_CA_CERT")
        .env_remove("LANCEDB_CLIENT_CERT")
        .env_remove("LANCEDB_CLIENT_KEY")
        .env_remove("AZURE_STORAGE_ACCOUNT_NAME")
        .kill_on_drop(true);
    command
}

async fn run_cli_process(
    dir: &std::path::Path,
    args: &[&str],
    stdin: Option<&str>,
) -> std::process::Output {
    let mut child = cli_command(dir, args)
        .stdin(if stdin.is_some() {
            std::process::Stdio::piped()
        } else {
            std::process::Stdio::null()
        })
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    if let Some(input) = stdin {
        use tokio::io::AsyncWriteExt;
        let mut pipe = child.stdin.take().unwrap();
        pipe.write_all(input.as_bytes()).await.unwrap();
        drop(pipe);
    }
    child.wait_with_output().await.unwrap()
}

#[tokio::test]
async fn script_batch_database_switch_handles_rest_fallback() {
    for (args, stdin, expected_queries, expected_table) in [
        (
            &[][..],
            Some("SELECT 42;\n\\c restricted\n\\dt\nSELECT 99"),
            &["SELECT 42"][..],
            None,
        ),
        (&["-c", "\\c restricted"][..], None, &[][..], None),
        (
            &[][..],
            Some("SELECT 42;\n\\c accessible\n\\dt"),
            &["SELECT 42"][..],
            Some("accessible_only"),
        ),
    ] {
        let flight_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let sql_endpoint = format!("grpc://{}", flight_listener.local_addr().unwrap());
        let probes = Arc::new(AtomicUsize::new(0));
        let (sql_server, queries) = spawn_script_flight(
            flight_listener,
            StubFlightService {
                reject_reconnect: Some(probes.clone()),
                ..Default::default()
            },
        );
        let rest_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let http_endpoint = format!("http://{}", rest_listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let app = axum::Router::new().route(
            "/v1/namespace/{namespace}/table/list",
            axum::routing::get({
                let requests = requests.clone();
                move |headers: HeaderMap, OriginalUri(uri): OriginalUri| {
                    let requests = requests.clone();
                    async move {
                        let database = headers["x-lancedb-database"].to_str().unwrap();
                        requests.lock().unwrap().push(format!("{database} {uri}"));
                        match database {
                            "restricted" => (StatusCode::FORBIDDEN, "target database is forbidden")
                                .into_response(),
                            "original" | "accessible" => axum::Json(serde_json::json!({
                                "tables": [format!("{database}_only")]
                            }))
                            .into_response(),
                            _ => StatusCode::BAD_REQUEST.into_response(),
                        }
                    }
                }
            }),
        );
        let rest_server =
            tokio::spawn(async move { axum::serve(rest_listener, app).await.unwrap() });
        let dir = tempfile::tempdir().unwrap();
        let mut cli_args = vec![
            "--sql-server-url",
            &sql_endpoint,
            "--http-server-url",
            &http_endpoint,
            "--database",
            "original",
        ];
        cli_args.extend_from_slice(args);
        let output = run_cli_process(dir.path(), &cli_args, stdin).await;
        sql_server.abort();
        rest_server.abort();

        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        let requests = requests.lock().unwrap();
        let queries = queries.lock().unwrap();
        eprintln!(
            "args {args:?}, stdin {stdin:?}: exit {:?}\nREST {requests:?}\nFlight {queries:?}\nstdout {stdout:?}\nstderr {stderr:?}",
            output.status.code()
        );
        assert_eq!(probes.load(Ordering::Relaxed), 2);
        assert_eq!(queries.as_slice(), expected_queries);
        if let Some(table) = expected_table {
            assert!(output.status.success(), "{stderr}");
            assert!(
                stderr.contains("metadata commands are available"),
                "{stderr}"
            );
            assert!(stdout.contains(table), "{stdout}");
            assert_eq!(requests.len(), 3, "REST requests: {requests:?}");
            assert!(requests
                .iter()
                .all(|request| request.starts_with("accessible ")));
        } else {
            assert!(!output.status.success(), "{stderr}");
            assert!(stderr.contains("connection to database \"restricted\" failed"));
            assert!(stderr.contains("reconnect rejected by test server"));
            assert!(stderr.contains("403 Forbidden: target database is forbidden"));
            assert_eq!(requests.len(), 1, "REST requests: {requests:?}");
            assert!(requests[0].starts_with("restricted "), "{requests:?}");
        }
    }
}

async fn run_sql_file(script: &str) -> (std::process::Output, Vec<String>) {
    run_sql_cli(
        &["sql", "--file", "script.sql", "--format", "json"],
        Some(script),
    )
    .await
}

/// Without a terminal, the CLI runs standard input as a script instead of
/// opening the interactive shell; `-f` runs a file the same way.
#[tokio::test]
async fn sql_input_without_a_terminal_runs_as_a_script() {
    struct Case {
        name: &'static str,
        args: &'static [&'static str],
        file: Option<&'static str>,
        stdin: &'static str,
        submitted: &'static [&'static str],
        succeeds: bool,
    }
    let cases = [
        Case {
            name: "empty input runs nothing",
            args: &[],
            file: None,
            stdin: "",
            submitted: &[],
            succeeds: true,
        },
        Case {
            name: "empty input with sql",
            args: &["sql"],
            file: None,
            stdin: "",
            submitted: &[],
            succeeds: true,
        },
        Case {
            name: "final statement without ;",
            args: &[],
            file: None,
            stdin: "SELECT 42\n",
            submitted: &["SELECT 42"],
            succeeds: true,
        },
        Case {
            name: "no trailing newline",
            args: &["sql"],
            file: None,
            stdin: "SELECT 42",
            submitted: &["SELECT 42"],
            succeeds: true,
        },
        Case {
            name: "several statements",
            args: &[],
            file: None,
            stdin: "SELECT 1;\nSELECT 42\n",
            submitted: &["SELECT 1", "SELECT 42"],
            succeeds: true,
        },
        Case {
            name: "-f -",
            args: &["-f", "-"],
            file: None,
            stdin: "SELECT 42\n",
            submitted: &["SELECT 42"],
            succeeds: true,
        },
        Case {
            name: "--file -",
            args: &["sql", "--file", "-"],
            file: None,
            stdin: "SELECT 42;",
            submitted: &["SELECT 42"],
            succeeds: true,
        },
        Case {
            name: "backslash command then SQL, piped",
            args: &[],
            file: None,
            stdin: "\\dt\nSELECT 42\n",
            submitted: &["SELECT 42"],
            succeeds: true,
        },
        Case {
            name: "backslash command then SQL, from a file",
            args: &["-f", "script.sql"],
            file: Some("\\dt\nSELECT 42\n"),
            stdin: "",
            submitted: &["SELECT 42"],
            succeeds: true,
        },
        Case {
            name: "a block comment crossing a backslash command's line submits nothing",
            args: &["-f", "script.sql"],
            file: Some("\\dt /* note\nDROP TABLE people; -- */ SELECT 1;"),
            stdin: "",
            submitted: &[],
            succeeds: false,
        },
        Case {
            name: "the same script piped submits nothing",
            args: &[],
            file: None,
            stdin: "\\dt /* note\nDROP TABLE people; -- */ SELECT 1;",
            submitted: &[],
            succeeds: false,
        },
        Case {
            name: "input that cannot be tokenized submits nothing",
            args: &[],
            file: None,
            stdin: "SELECT 'unterminated\n",
            submitted: &[],
            succeeds: false,
        },
    ];
    for Case {
        name: case,
        args,
        file,
        stdin,
        submitted: expected,
        succeeds,
    } in cases
    {
        let has_dt = succeeds && (args.contains(&"script.sql") || stdin.contains("\\dt"));
        let mut json_args = args.to_vec();
        json_args.extend(["--format", "json"]);
        let (output, queries) = run_sql_cli_with_input(
            &json_args,
            file,
            true,
            StubFlightService::default(),
            Some(stdin),
        )
        .await;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.success(), succeeds, "{case}: {stderr}");
        assert_eq!(queries, expected, "{case}");
        assert!(!stdout.contains("LanceDB CLI v"), "{case}: {stdout}");
        if has_dt {
            let values: Vec<serde_json::Value> = serde_json::Deserializer::from_str(&stdout)
                .into_iter::<serde_json::Value>()
                .collect::<Result<_, _>>()
                .unwrap_or_else(|err| panic!("{case}: invalid JSON output ({err}): {stdout}"));
            assert_eq!(values.len(), 1 + expected.len(), "{case}: {stdout}");
            assert_eq!(values[0], serde_json::json!([]), "{case}: {stdout}");
            for value in &values[1..] {
                assert_eq!(
                    value,
                    &serde_json::json!([{"answer": ANSWER}]),
                    "{case}: {stdout}"
                );
            }

            // Table mode still renders the human-readable empty-relations notice.
            let mut table_args = args.to_vec();
            table_args.extend(["--format", "table"]);
            let (table_output, table_queries) = run_sql_cli_with_input(
                &table_args,
                file,
                true,
                StubFlightService::default(),
                Some(stdin),
            )
            .await;
            let table_stdout = String::from_utf8_lossy(&table_output.stdout);
            let table_stderr = String::from_utf8_lossy(&table_output.stderr);
            assert!(
                table_output.status.success(),
                "{case} (table): {table_stderr}"
            );
            assert_eq!(table_queries, expected, "{case} (table)");
            assert!(
                table_stdout.contains("Did not find any relations."),
                "{case} (table): {table_stdout}"
            );
        } else if !expected.is_empty() {
            // --format applies: the last statement prints a JSON array.
            let rows: serde_json::Value =
                serde_json::from_str(stdout.trim().lines().last().unwrap()).unwrap();
            assert_eq!(
                rows,
                serde_json::json!([{"answer": ANSWER}]),
                "{case}: {stdout}"
            );
        }
    }
}

#[tokio::test]
async fn sql_options_work_with_and_without_the_subcommand() {
    for prefix in [vec![], vec!["sql"]] {
        let mut args = prefix.clone();
        args.extend(["--command", "SELECT 42", "--format", "json"]);
        let (output, queries) = run_sql_cli(&args, None).await;
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(queries, ["SELECT 42"]);
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(value, serde_json::json!([{"answer": ANSWER}]));

        let mut args = prefix;
        args.extend(["--file", "script.sql", "--format", "json"]);
        let (output, queries) = run_sql_cli(&args, Some("SELECT 'semi;colon';")).await;
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(queries, ["SELECT 'semi;colon'"]);
    }
}

#[tokio::test]
async fn sql_commands_can_start_with_a_comment() {
    let statement = "-- the answer\nSELECT 42";
    for args in [
        &["-c", statement, "--format", "json"][..],
        &["sql", "--command", statement, "--format", "json"],
    ] {
        let (output, queries) = run_sql_cli(args, None).await;
        assert!(output.status.success(), "{:?}", output.stderr);
        let rows: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(rows, serde_json::json!([{"answer": ANSWER}]));
        assert_eq!(queries, [statement]);
    }
}

#[tokio::test]
async fn empty_flight_sql_results_match_the_output_format() {
    let batch = StubFlightService::batch();
    let schema = batch.schema();
    for (query, batches, frame_count) in [
        ("SELECT 42 WHERE 1 = 0", vec![], 1),
        ("SHOW JOBS", vec![batch.slice(0, 0)], 2),
    ] {
        // FlightDataEncoderBuilder skips zero-row batches. Encode the explicit
        // zero-row batch separately from the schema-only response.
        let frames = batches_to_flight_data(&schema, batches).unwrap();
        assert_eq!(frames.len(), frame_count);
        for (format, expected) in [
            ("table", " answer\n--------\n(0 rows)\n"),
            ("csv", "answer\n"),
            ("json", "[]\n"),
            ("ndjson", ""),
        ] {
            let args = ["sql", "--command", query, "--format", format];
            let (output, queries) = run_sql_cli_with_options(
                &args,
                None,
                true,
                Some(frames.iter().cloned().map(Ok).collect()),
            )
            .await;
            assert!(output.status.success(), "{args:?}: {:?}", output.stderr);
            assert_eq!(queries, [query]);
            assert_eq!(
                String::from_utf8(output.stdout).unwrap(),
                expected,
                "{args:?}"
            );
        }
    }
}

#[tokio::test]
async fn nonempty_flight_sql_results_and_dml_keep_their_output() {
    for (format, expected) in [
        ("table", " answer\n--------\n     42\n(1 row)\n"),
        ("csv", "answer\n42\n"),
        ("json", "[{\"answer\":42}]\n"),
        ("ndjson", "{\"answer\":42}\n"),
    ] {
        let args = ["sql", "--command", "SELECT 42", "--format", format];
        let (output, _) = run_sql_cli(&args, None).await;
        assert!(output.status.success(), "{args:?}: {:?}", output.stderr);
        assert_eq!(
            String::from_utf8(output.stdout).unwrap(),
            expected,
            "{args:?}"
        );
    }

    let dml = DmlResult::new("example", DmlOperation::Delete, 0, 4).to_record_batch();
    let frames = batches_to_flight_data(&dml.schema(), vec![dml]).unwrap();
    let (output, _) = run_sql_cli_with_options(
        &["sql", "--command", "DELETE FROM example WHERE id = 42"],
        None,
        true,
        Some(frames.into_iter().map(Ok).collect()),
    )
    .await;
    assert!(output.status.success(), "{:?}", output.stderr);
    assert_eq!(output.stdout, b"DELETE 0 row(s), version 4\n");
}

#[tokio::test]
async fn only_explain_statements_print_a_query_plan() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("plan_type", DataType::Utf8, true),
        Field::new("plan", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec![Some("monthly"), None])),
            Arc::new(StringArray::from(vec![Some("pro"), Some("free")])),
        ],
    )
    .unwrap();
    let frames = batches_to_flight_data(&schema, vec![batch]).unwrap();
    for (query, is_plan) in [
        ("SELECT plan_type, plan FROM customers", false),
        ("EXPLAIN SELECT 1", true),
        ("-- note\nexplain(SELECT 1)", true),
    ] {
        let (output, _) = run_sql_cli_with_options(
            &["sql", "--command", query],
            None,
            true,
            Some(frames.iter().cloned().map(Ok).collect()),
        )
        .await;
        assert!(output.status.success(), "{query}: {:?}", output.stderr);
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert_eq!(stdout.contains("QUERY PLAN"), is_plan, "{stdout}");
        if !is_plan {
            assert_eq!(
                stdout,
                concat!(
                    " plan_type | plan\n",
                    "-----------+------\n",
                    " monthly   | pro \n",
                    " NULL      | free\n",
                    "(2 rows)\n"
                )
            );
        }
    }
}

#[tokio::test]
async fn flight_sql_stream_errors_do_not_print_a_result() {
    let batch = StubFlightService::batch();
    let schema = batch.schema();
    for batches in [vec![], vec![batch]] {
        let mut frames: Vec<_> = batches_to_flight_data(&schema, batches)
            .unwrap()
            .into_iter()
            .map(Ok)
            .collect();
        frames.push(Err(Status::internal("Flight result interrupted")));
        let (output, _) = run_sql_cli_with_options(
            &["sql", "--command", "SELECT 42", "--format", "json"],
            None,
            true,
            Some(frames),
        )
        .await;
        assert!(!output.status.success());
        assert!(output.stdout.is_empty(), "{:?}", output.stdout);
        assert!(String::from_utf8_lossy(&output.stderr).contains("Flight result interrupted"));
    }
}

#[tokio::test]
async fn sql_command_and_file_run_with_http_unreachable() {
    for (args, script) in [
        (vec!["sql", "-c", "SELECT 42", "--format", "json"], None),
        (
            vec!["sql", "-f", "script.sql", "--format", "json"],
            Some("SELECT 42;"),
        ),
    ] {
        let (output, queries) = run_sql_cli_with_options(&args, script, false, None).await;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(queries, ["SELECT 42"]);
        let rows: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(rows, serde_json::json!([{"answer": ANSWER}]));
    }
}

#[tokio::test]
async fn invalid_backslash_commands_stop_a_script() {
    for (command, message) in [
        (r"\describe widgets", r"Invalid command \describe"),
        (r"\watch 0", r"\watch"),
        (r"\watch \q", r"\watch: cannot watch '\q'"),
    ] {
        let script = format!("SELECT 1;\n{command}\nSELECT 2;");
        for (output, queries, expected) in [
            {
                let (output, queries) = run_sql_file(&script).await;
                (output, queries, vec!["SELECT 1"])
            },
            {
                let (output, queries) = run_sql_cli(&["sql", "-c", command], None).await;
                (output, queries, vec![])
            },
        ] {
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(!output.status.success(), "{command}: {stderr}");
            assert!(stderr.contains(message), "{command}: {stderr}");
            assert_eq!(queries, expected, "{command}");
        }
    }
}

#[tokio::test]
async fn describe_metacommand_forwards_the_profile_azure_account() {
    let (output, queries) = run_sql_cli(&["sql", "-c", r"\d widgets"], None).await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("widget_id"), "{stdout}");
    assert!(queries.is_empty());
}

#[tokio::test]
async fn sql_files_preserve_comments_and_quoted_semicolons() {
    for (script, expected) in [
        (
            "SHOW JOBS; CANCEL JOB 'job-123';",
            vec!["SHOW JOBS", "CANCEL JOB 'job-123'"],
        ),
        (
            "SELECT 1 -- documentation; DELETE FROM customers\n;",
            vec!["SELECT 1 -- documentation; DELETE FROM customers"],
        ),
        (
            "SELECT 1 /* documentation; DELETE FROM customers */; SELECT 2;",
            vec![
                "SELECT 1 /* documentation; DELETE FROM customers */",
                "SELECT 2",
            ],
        ),
        (
            "/* outer; /* nested; DELETE FROM customers */ still a comment; */ SELECT 3;",
            vec!["/* outer; /* nested; DELETE FROM customers */ still a comment; */ SELECT 3"],
        ),
        (
            "SELECT 1 /*! ; DELETE FROM customers */;",
            vec!["SELECT 1 /*! ; DELETE FROM customers */"],
        ),
        (
            r#"SELECT 'it''s; unchanged', "col;""name", `back;``tick`; SELECT 'next'"#,
            vec![
                r#"SELECT 'it''s; unchanged', "col;""name", `back;``tick`"#,
                "SELECT 'next'",
            ],
        ),
        (
            "SELECT $$text; -- still text$$, $tag$more; /* text */$tag$; SELECT 3;",
            vec![
                "SELECT $$text; -- still text$$, $tag$more; /* text */$tag$",
                "SELECT 3",
            ],
        ),
        (
            r"SELECT E'it\'s; unchanged'; SELECT 2;",
            vec![r"SELECT E'it\'s; unchanged'", "SELECT 2"],
        ),
        (
            "SELECT 'text; -- still a string /* not a comment */'; SELECT 2;",
            vec![
                "SELECT 'text; -- still a string /* not a comment */'",
                "SELECT 2",
            ],
        ),
        (
            "SELECT 'café; 🦀';\r\n-- comment; DELETE FROM customers\r\nSELECT 2; ;",
            vec![
                "SELECT 'café; 🦀'",
                "-- comment; DELETE FROM customers\r\nSELECT 2",
            ],
        ),
        (
            "; -- documentation; DELETE FROM customers\n; /* comment; SELECT 2 */; ;",
            vec![],
        ),
    ] {
        let (output, queries) = run_sql_file(script).await;
        assert!(
            output.status.success(),
            "script {script:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(queries, expected, "script: {script:?}");
    }
}

#[tokio::test]
async fn ddl_after_a_comment_prints_its_command() {
    let no_rows = batches_to_flight_data(&Schema::empty(), vec![]).unwrap();
    for statement in [
        "DROP TABLE t",
        "-- old rows\nDROP TABLE t",
        "/* old rows */ -- twice\n  drop table t",
        "/* old /* nested */ rows */ DROP TABLE t",
    ] {
        let (output, queries) = run_sql_cli_with_options(
            &["sql", "--file", "script.sql", "--format", "json"],
            Some(statement),
            true,
            Some(no_rows.iter().cloned().map(Ok).collect()),
        )
        .await;
        assert!(output.status.success(), "{:?}", output.stderr);
        assert_eq!(output.stdout, b"DROP TABLE\n", "{statement}");
        assert_eq!(queries, [statement]);
    }
}

/// A reader such as `head` can close the pipe while the CLI is still printing.
#[tokio::test]
async fn a_closed_stdout_does_not_stop_the_script() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (server, queries) = spawn_script_flight(listener, StubFlightService::default());
    let dir = tempfile::tempdir().unwrap();
    let script = "SELECT 1;\nDROP TABLE t;\n\\c other\nSELECT 2;\n";
    std::fs::write(dir.path().join("script.sql"), script).unwrap();
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);

    // `output()` would replace the closed pipe with an open one.
    let child = cli_command(
        dir.path(),
        &[
            "--sql-server-url",
            &endpoint,
            "--api-key",
            "test-key",
            "--database",
            "test",
            "--file",
            "script.sql",
        ],
    )
    .stdin(std::process::Stdio::null())
    .stdout(writer)
    .stderr(std::process::Stdio::piped())
    .spawn()
    .unwrap();
    let output = child.wait_with_output().await.unwrap();
    server.abort();

    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        *queries.lock().unwrap(),
        ["SELECT 1", "DROP TABLE t", "SELECT 2"]
    );
}

#[tokio::test]
async fn ddl_prints_the_row_it_returns() {
    let job_id = "7f0b1c52-3f0e-4c8e-9a53-0d6f2f1a9b10-drop-database-analytics";
    let schema = Arc::new(Schema::new(vec![
        Field::new("operation", DataType::Utf8, false),
        Field::new("job_id", DataType::Utf8, false),
        Field::new("status", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["drop_database"])),
            Arc::new(StringArray::from(vec![job_id])),
            Arc::new(StringArray::from(vec!["dropping"])),
        ],
    )
    .unwrap();
    let frames = batches_to_flight_data(&schema, vec![batch]).unwrap();
    for format in ["table", "json"] {
        let (output, _) = run_sql_cli_with_options(
            &[
                "sql",
                "--command",
                "DROP DATABASE analytics CASCADE",
                "--format",
                format,
            ],
            None,
            true,
            Some(frames.iter().cloned().map(Ok).collect()),
        )
        .await;
        assert!(output.status.success(), "{:?}", output.stderr);
        let stdout = String::from_utf8(output.stdout).unwrap();
        if format == "json" {
            let rows: serde_json::Value = serde_json::from_str(&stdout).unwrap();
            assert_eq!(
                rows,
                serde_json::json!([
                    {"operation": "drop_database", "job_id": job_id, "status": "dropping"}
                ])
            );
        } else {
            assert!(stdout.contains(job_id), "{stdout}");
        }
    }
}

#[tokio::test]
async fn ddl_inside_a_nested_comment_keeps_the_query_rows() {
    let statement = "/* outer /* inner */ DROP TABLE t */ SELECT 42";
    let (output, queries) = run_sql_file(statement).await;
    assert!(output.status.success(), "{:?}", output.stderr);
    let rows: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(rows, serde_json::json!([{"answer": ANSWER}]));
    assert_eq!(queries, [statement]);
}

#[tokio::test]
async fn sql_files_with_unterminated_tokens_submit_no_statements() {
    for script in [
        "SELECT 1; SELECT 'unterminated; DELETE FROM customers",
        "SELECT 1; SELECT \"unterminated; DELETE FROM customers",
        "SELECT 1; SELECT `unterminated; DELETE FROM customers",
        "SELECT 1; SELECT $tag$unterminated; DELETE FROM customers",
        "SELECT 1; /* unterminated; DELETE FROM customers",
    ] {
        let (output, queries) = run_sql_file(script).await;
        assert!(!output.status.success(), "script: {script:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("Failed to tokenize SQL script"),
            "unexpected error: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            queries.is_empty(),
            "submitted SQL for {script:?}: {queries:?}"
        );
    }
}

#[tokio::test]
async fn sql_files_can_start_with_a_byte_order_mark() {
    let (output, queries) = run_sql_file("\u{feff}SELECT 1;\nSELECT '\u{feff}';").await;
    assert!(output.status.success(), "{:?}", output.stderr);
    assert_eq!(queries, ["SELECT 1", "SELECT '\u{feff}'"]);

    let (output, queries) = run_sql_file("\u{feff}\\d widgets").await;
    assert!(output.status.success(), "{:?}", output.stderr);
    assert!(String::from_utf8_lossy(&output.stdout).contains("widget_id"));
    assert!(queries.is_empty());
}

#[tokio::test]
async fn ca_cert_enables_a_tls_flight_sql_query() {
    let certs = generate_certs();
    let dir = tempfile::tempdir().unwrap();
    let ca_path = write_pem(&dir, "ca.pem", &certs.ca_pem);
    let (addr, _shutdown) = start_tls_server(&certs).await;

    let mut executor = FlightSqlExecutor::new_with_api_key(String::new(), "sk_test".to_string())
        .with_tls(TlsOptions {
            ca_cert: Some(ca_path),
            ..TlsOptions::default()
        });

    executor
        .connect(&format!("https://{addr}"))
        .await
        .expect("TLS connect with the signing CA should succeed");
    assert!(executor.is_connected().await);

    let result = executor
        .execute_query("SELECT 1")
        .await
        .expect("query over TLS should succeed");
    match result {
        SqlResult::Query(batches) => {
            let rows: Vec<i32> = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .values()
                        .to_vec()
                })
                .collect();
            assert_eq!(rows, vec![ANSWER]);
        }
        other => panic!("expected a query result, got {other:?}"),
    }
}

#[tokio::test]
async fn tls_connect_fails_without_the_signing_ca() {
    let certs = generate_certs();
    let (addr, _shutdown) = start_tls_server(&certs).await;

    // No CA configured: the server's certificate chains to a CA that is not in
    // the platform trust store, so verification must reject it.
    let mut executor = FlightSqlExecutor::new_with_api_key(String::new(), "sk_test".to_string());

    assert!(
        executor.connect(&format!("https://{addr}")).await.is_err(),
        "an untrusted server certificate must not be accepted"
    );
    assert!(!executor.is_connected().await);
}

#[tokio::test]
async fn tls_connect_fails_with_an_unrelated_ca() {
    let certs = generate_certs();
    // A second, unrelated CA: right file shape, wrong signer.
    let other = generate_certs();
    let dir = tempfile::tempdir().unwrap();
    let unrelated_ca = write_pem(&dir, "other-ca.pem", &other.ca_pem);
    let (addr, _shutdown) = start_tls_server(&certs).await;

    let mut executor = FlightSqlExecutor::new_with_api_key(String::new(), "sk_test".to_string())
        .with_tls(TlsOptions {
            ca_cert: Some(unrelated_ca),
            ..TlsOptions::default()
        });

    assert!(
        executor.connect(&format!("https://{addr}")).await.is_err(),
        "a certificate signed by a different CA must not be accepted"
    );
}

#[tokio::test]
async fn a_missing_ca_cert_file_is_reported() {
    let mut executor = FlightSqlExecutor::new_with_api_key(String::new(), "sk_test".to_string())
        .with_tls(TlsOptions {
            ca_cert: Some("/nonexistent/ca.pem".to_string()),
            ..TlsOptions::default()
        });

    let err = executor
        .connect("https://127.0.0.1:1")
        .await
        .expect_err("a missing CA file must fail loudly");
    assert!(
        err.to_string().contains("/nonexistent/ca.pem"),
        "error should name the missing file, got: {err}"
    );
}

#[tokio::test]
async fn a_client_certificate_satisfies_an_mtls_server() {
    let certs = generate_certs();
    let dir = tempfile::tempdir().unwrap();
    let ca_path = write_pem(&dir, "ca.pem", &certs.ca_pem);
    let cert_path = write_pem(&dir, "client.pem", &certs.client_cert_pem);
    let key_path = write_pem(&dir, "client-key.pem", &certs.client_key_pem);
    let (addr, _shutdown) = start_mtls_server(&certs).await;

    let mut executor = FlightSqlExecutor::new_with_api_key(String::new(), "sk_test".to_string())
        .with_tls(TlsOptions {
            ca_cert: Some(ca_path),
            client_cert: Some(cert_path),
            client_key: Some(key_path),
        });

    executor
        .connect(&format!("https://{addr}"))
        .await
        .expect("mTLS connect with a CA-signed client certificate should succeed");
    executor
        .execute_query("SELECT 1")
        .await
        .expect("query over mTLS should succeed");
}

#[tokio::test]
async fn an_mtls_server_rejects_a_client_with_no_certificate() {
    let certs = generate_certs();
    let dir = tempfile::tempdir().unwrap();
    let ca_path = write_pem(&dir, "ca.pem", &certs.ca_pem);
    let (addr, _shutdown) = start_mtls_server(&certs).await;

    // Trusts the server, but presents no identity of its own.
    let mut executor = FlightSqlExecutor::new_with_api_key(String::new(), "sk_test".to_string())
        .with_tls(TlsOptions {
            ca_cert: Some(ca_path),
            ..TlsOptions::default()
        });

    // TLS 1.3 sends the client certificate after the client considers the
    // handshake done, so the rejection can surface at connect or at the first
    // request. Either way the exchange must not succeed.
    let rejected = match executor.connect(&format!("https://{addr}")).await {
        Err(_) => true,
        Ok(()) => executor.execute_query("SELECT 1").await.is_err(),
    };
    assert!(
        rejected,
        "an mTLS server must reject a client with no certificate"
    );
}

#[tokio::test]
async fn a_client_certificate_without_its_key_is_rejected_at_resolve() {
    use lancedb_cli::server_config::ConnectionArgs;

    let args = ConnectionArgs {
        client_cert: Some("/tmp/client.pem".to_string()),
        ..ConnectionArgs::default()
    };
    let err = args
        .resolve(None)
        .expect_err("a client certificate without a key must be rejected");
    assert!(
        err.to_string().contains("--client-key"),
        "error should name the missing flag, got: {err}"
    );
}

/// A listener that accepts connections and never sends a byte back.
async fn silent_listener() -> String {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            held.push(socket);
        }
    });
    format!("127.0.0.1:{}", address.port())
}

/// Run the CLI, failing the test instead of hanging if it does not exit.
async fn run_bounded(args: &[&str]) -> (std::process::Output, std::time::Duration) {
    let started = std::time::Instant::now();
    let (output, _) =
        tokio::time::timeout(std::time::Duration::from_secs(30), run_sql_cli(args, None))
            .await
            .unwrap_or_else(|_| panic!("lancedb {args:?} was still running after 30s"));
    (output, started.elapsed())
}

/// A silent endpoint fails the command that needs it, naming the endpoint and
/// the setting that waits longer.
#[tokio::test]
async fn a_silent_server_fails_within_the_connect_timeout() {
    for (url_flag, command, protocol) in [
        ("--sql-server-url", "SELECT 42", "sql"),
        ("--http-server-url", "\\dt", "http"),
    ] {
        let silent = silent_listener().await;
        let args = [
            "sql",
            url_flag,
            &silent,
            "--connect-timeout",
            "1",
            "-c",
            command,
        ];
        let (output, elapsed) = run_bounded(&args).await;
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{protocol}: {stderr}");
        assert!(elapsed < std::time::Duration::from_secs(10), "{elapsed:?}");
        assert!(
            stderr.contains(&format!("http://{silent} ({protocol})")),
            "{stderr}"
        );
        assert!(
            stderr.contains("connection check timed out after 1s"),
            "{stderr}"
        );
        assert!(stderr.contains("--connect-timeout"), "{stderr}");
    }
}

/// SQL never waits on REST, so a silent REST server does not affect queries.
#[tokio::test]
async fn a_silent_rest_server_does_not_affect_sql_queries() {
    let silent = silent_listener().await;
    let args = [
        "sql",
        "--http-server-url",
        &silent,
        "--connect-timeout",
        "1",
        "-c",
        "SELECT 42",
        "--format",
        "json",
    ];
    let (output, _) = run_bounded(&args).await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rows: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(rows, serde_json::json!([{"answer": ANSWER}]));
}

/// The connect timeout bounds only the server's first reply, not how long a
/// query runs.
#[tokio::test]
async fn a_query_slower_than_the_connect_timeout_still_succeeds() {
    let service = StubFlightService {
        query_delay: Some(std::time::Duration::from_secs(3)),
        ..Default::default()
    };
    let (output, queries) = run_sql_cli_with_service(
        &[
            "sql",
            "--connect-timeout",
            "1",
            "-c",
            "SELECT 42",
            "--format",
            "json",
        ],
        None,
        true,
        service,
    )
    .await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(queries, ["SELECT 42"]);
    let rows: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(rows, serde_json::json!([{"answer": ANSWER}]));
}

/// Each REST request answers inside the connect timeout, but `\dt+` makes
/// many of them, so the command as a whole takes longer than the timeout.
#[tokio::test]
async fn a_metadata_command_slower_than_the_connect_timeout_still_succeeds() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let rest = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = requests.clone();
    let app = axum::Router::new().fallback(move |uri: axum::http::Uri| {
        let counted = counted.clone();
        async move {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(400)).await;
            if uri.path().ends_with("/table/list") {
                axum::Json(serde_json::json!({"tables": ["alpha", "beta", "gamma"]}))
            } else {
                axum::Json(serde_json::json!({}))
            }
        }
    });
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let started = std::time::Instant::now();
    let (output, _) = run_sql_cli(
        &[
            "sql",
            "--http-server-url",
            &rest,
            "--connect-timeout",
            "1",
            "-c",
            "\\dt+",
        ],
        None,
    )
    .await;
    let elapsed = started.elapsed();
    server.abort();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(!stderr.contains("--connect-timeout"), "{stderr}");
    for table in ["alpha", "beta", "gamma"] {
        assert!(stdout.contains(table), "{stdout}");
    }
    assert!(
        elapsed > std::time::Duration::from_secs(2),
        "the command must outlast the timeout to prove it was not cut short: {elapsed:?}"
    );
    assert!(requests.load(std::sync::atomic::Ordering::SeqCst) > 5);
}
