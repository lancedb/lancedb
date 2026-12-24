// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::{Arc, Mutex};

use axum::extract::OriginalUri;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use super::{run_cli_process, spawn_script_flight, StubFlightService};

const DENIED_DESCRIBE: &str = "/v1/table/b_restricted/describe/";
const DENIED_LIST: &str = "/v1/table/b_restricted/index/list/";
const DENIED_STATS: &str = "/v1/table/b_restricted/index/index_restricted/stats/";
const TABLE_LIST: &str = "/v1/namespace/$/table/list";
const DENIAL_BODY: &str = "synthetic table metadata denial";

struct IndexListingServers {
    sql_endpoint: String,
    http_endpoint: String,
    requests: Arc<Mutex<Vec<String>>>,
    queries: Arc<Mutex<Vec<String>>>,
    tasks: [JoinHandle<()>; 2],
}

impl IndexListingServers {
    async fn start(denied_path: &'static str, status: StatusCode, legacy: bool) -> Self {
        let flight_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let sql_endpoint = format!("grpc://{}", flight_listener.local_addr().unwrap());
        let (flight, queries) = spawn_script_flight(flight_listener, StubFlightService::default());
        let rest_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let http_endpoint = format!("http://{}", rest_listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let app = axum::Router::new().fallback({
            let requests = requests.clone();
            move |OriginalUri(uri): OriginalUri| {
                let requests = requests.clone();
                async move {
                    let path = uri.path();
                    requests.lock().unwrap().push(path.to_owned());
                    if path == denied_path {
                        return (status, DENIAL_BODY).into_response();
                    }
                    match path {
                        TABLE_LIST => axum::Json(json!({
                            "tables": ["a_visible", "b_restricted", "c_later"]
                        }))
                        .into_response(),
                        "/v1/table/a_visible/describe/"
                        | "/v1/table/b_restricted/describe/"
                        | "/v1/table/c_later/describe/" => axum::Json(json!({
                            "version": 1,
                            "schema": {
                                "fields": [{"name": "id", "type": {"type": "int32"}, "nullable": false}]
                            }
                        }))
                        .into_response(),
                        "/v1/table/a_visible/index/list/" => index_list("index_visible", false),
                        "/v1/table/b_restricted/index/list/" => {
                            index_list("index_restricted", legacy)
                        }
                        "/v1/table/c_later/index/list/" => axum::Json(json!({
                            "indexes": [
                                {"index_name": "index_later", "columns": ["id"], "index_type": "BTREE"},
                                {"index_name": "meta.user_idx", "columns": ["id"], "index_type": "BTREE"},
                                {"index_name": "a_visible.idx", "columns": ["id"], "index_type": "BTREE"}
                            ]
                        }))
                        .into_response(),
                        "/v1/table/a_visible/index/index_visible/stats/"
                        | "/v1/table/b_restricted/index/index_restricted/stats/"
                        | "/v1/table/c_later/index/index_later/stats/"
                        | "/v1/table/c_later/index/meta.user_idx/stats/"
                        | "/v1/table/c_later/index/a_visible.idx/stats/" => axum::Json(json!({
                            "num_indexed_rows": 1,
                            "num_unindexed_rows": 0,
                            "index_type": "BTREE"
                        }))
                        .into_response(),
                        _ => StatusCode::NOT_FOUND.into_response(),
                    }
                }
            }
        });
        let rest = tokio::spawn(async move { axum::serve(rest_listener, app).await.unwrap() });
        Self {
            sql_endpoint,
            http_endpoint,
            requests,
            queries,
            tasks: [flight, rest],
        }
    }

    fn args(&self) -> [&str; 4] {
        [
            "--sql-server-url",
            &self.sql_endpoint,
            "--http-server-url",
            &self.http_endpoint,
        ]
    }
}

impl Drop for IndexListingServers {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

fn index_list(name: &str, legacy: bool) -> axum::response::Response {
    let mut index = json!({"index_name": name, "columns": ["id"]});
    if !legacy {
        index["index_type"] = json!("BTREE");
    }
    axum::Json(json!({"indexes": [index]})).into_response()
}

#[tokio::test]
async fn index_details_follow_the_output_format() {
    let servers = IndexListingServers::start(DENIED_DESCRIBE, StatusCode::NOT_FOUND, false).await;
    let dir = tempfile::tempdir().unwrap();
    for (listing, details) in [
        ("\\di", "\\di index_visible"),
        ("\\di+", "\\di+ a_visible.index_visible"),
    ] {
        let mut rows = Vec::new();
        for command in [listing, details] {
            let mut args = servers.args().to_vec();
            args.extend(["--format", "json", "-c", command]);
            let output = run_cli_process(dir.path(), &args, None).await;
            assert!(output.status.success(), "{:?}", output.stderr);
            let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            rows.push(value.as_array().unwrap().clone());
        }
        assert_eq!(rows[1], rows[0][..1], "{details}");
        assert_eq!(rows[1][0]["name"], "index_visible");
    }

    let mut args = servers.args().to_vec();
    args.extend(["-c", "\\di index_visible"]);
    let output = run_cli_process(dir.path(), &args, None).await;
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.starts_with("Index \"index_visible\"\n"), "{stdout}");
}

#[tokio::test]
async fn index_details_report_failed_stats_requests() {
    for (status, format) in [
        (StatusCode::FORBIDDEN, "table"),
        (StatusCode::FORBIDDEN, "json"),
        (StatusCode::BAD_REQUEST, "table"),
        (StatusCode::BAD_REQUEST, "json"),
    ] {
        let servers = IndexListingServers::start(DENIED_STATS, status, false).await;
        let dir = tempfile::tempdir().unwrap();
        let mut args = servers.args().to_vec();
        args.extend(["--format", format]);
        let script = "\\di+ b_restricted.index_restricted\nSELECT 43";
        let output = run_cli_process(dir.path(), &args, Some(script)).await;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains(
                "reading stats for index 'index_restricted' on table 'b_restricted' failed"
            ),
            "{stderr}"
        );
        // As for `\di+`, only a refused request stops a script.
        let forbidden = status == StatusCode::FORBIDDEN;
        assert_eq!(output.status.success(), !forbidden, "{stderr}");
        assert_eq!(stdout.is_empty(), forbidden, "{stdout}");
        assert_eq!(servers.queries.lock().unwrap().is_empty(), forbidden);
    }
}

#[tokio::test]
async fn forbidden_table_metadata_stops_noninteractive_index_listing() {
    enum Input {
        Pipe,
        File,
        Command,
    }

    for (input, command, denied_path, legacy, context) in [
        (
            Input::Pipe,
            "\\di",
            DENIED_DESCRIBE,
            false,
            "opening table 'b_restricted' failed",
        ),
        (
            Input::File,
            "\\di",
            DENIED_LIST,
            false,
            "listing indexes for table 'b_restricted' failed",
        ),
        (
            Input::Pipe,
            "\\di",
            DENIED_STATS,
            true,
            "listing indexes for table 'b_restricted' failed",
        ),
        (
            Input::Command,
            "\\di+",
            DENIED_STATS,
            false,
            "reading stats for index 'index_restricted' on table 'b_restricted' failed",
        ),
    ] {
        let servers = IndexListingServers::start(denied_path, StatusCode::FORBIDDEN, legacy).await;
        let dir = tempfile::tempdir().unwrap();
        let mut args = servers.args().to_vec();
        let script = format!("{command}\nSELECT 43");
        let stdin = match input {
            Input::Pipe => Some(script.as_str()),
            Input::File => {
                std::fs::write(dir.path().join("indexes.sql"), &script).unwrap();
                args.extend(["-f", "indexes.sql"]);
                None
            }
            Input::Command => {
                args.extend(["-c", command]);
                None
            }
        };
        let output = run_cli_process(dir.path(), &args, stdin).await;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        let requests = servers.requests.lock().unwrap();
        let queries = servers.queries.lock().unwrap();
        let receipt = format!(
            "{command} {denied_path}: exit {:?}\nREST {requests:?}\nFlight {queries:?}\nstdout {stdout:?}\nstderr {stderr:?}",
            output.status.code()
        );
        eprintln!("{receipt}");
        assert!(!output.status.success(), "{receipt}");
        assert!(stdout.is_empty(), "{receipt}");
        assert!(stderr.contains(context), "{receipt}");
        assert!(
            stderr.contains(&format!("403 Forbidden: {DENIAL_BODY}")),
            "{receipt}"
        );
        assert_eq!(
            requests.last().map(String::as_str),
            Some(denied_path),
            "{receipt}"
        );
        let later_request = if command == "\\di+" {
            "/v1/table/c_later/index/index_later/stats/"
        } else {
            "/v1/table/c_later/describe/"
        };
        assert!(
            !requests.iter().any(|path| path == later_request),
            "{receipt}"
        );
        assert!(
            requests
                .iter()
                .any(|path| path == "/v1/table/a_visible/index/list/"),
            "{receipt}"
        );
        assert!(queries.is_empty(), "{receipt}");
    }
}

#[tokio::test]
async fn refused_backslash_commands_name_the_credential() {
    for (command, refused_path, what) in [
        ("\\dt", TABLE_LIST, "Failed to list tables"),
        (
            "\\d b_restricted",
            DENIED_DESCRIBE,
            "Failed to open table 'b_restricted'",
        ),
    ] {
        for (status, expected) in [
            (StatusCode::UNAUTHORIZED, "authentication failed"),
            (StatusCode::FORBIDDEN, "permission denied"),
        ] {
            let servers = IndexListingServers::start(refused_path, status, false).await;
            let dir = tempfile::tempdir().unwrap();
            let mut args = servers.args().to_vec();
            args.extend(["--api-key", "wrong", "-c", command]);
            let output = run_cli_process(dir.path(), &args, None).await;
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(!output.status.success(), "{stderr}");
            assert!(stderr.contains(&format!("{expected}: {what}")), "{stderr}");
            assert_eq!(stderr.matches(DENIAL_BODY).count(), 1, "{stderr}");
            assert_eq!(
                stderr.contains("the server rejected the API key from --api-key"),
                status == StatusCode::UNAUTHORIZED,
                "{stderr}"
            );
        }
    }
}

#[tokio::test]
async fn describing_a_table_reports_failed_index_requests() {
    for (denied_path, status, context) in [
        (
            DENIED_LIST,
            StatusCode::FORBIDDEN,
            "listing indexes for table 'b_restricted' failed",
        ),
        (
            DENIED_STATS,
            StatusCode::FORBIDDEN,
            "reading stats for index 'index_restricted' on table 'b_restricted' failed",
        ),
        (
            DENIED_LIST,
            StatusCode::BAD_REQUEST,
            "warning: listing indexes for table 'b_restricted' failed",
        ),
    ] {
        let servers = IndexListingServers::start(denied_path, status, false).await;
        let dir = tempfile::tempdir().unwrap();
        let script = "\\d b_restricted\nSELECT 43";
        let output = run_cli_process(dir.path(), &servers.args(), Some(script)).await;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(context), "{stderr}");
        // As for `\di`, only a refused request stops a script.
        let forbidden = status == StatusCode::FORBIDDEN;
        assert_eq!(output.status.success(), !forbidden, "{stderr}");
        assert_eq!(stdout.is_empty(), forbidden, "{stdout}");
        assert_eq!(servers.queries.lock().unwrap().is_empty(), forbidden);
    }
}

#[tokio::test]
async fn disappeared_table_keeps_noninteractive_index_listing_best_effort() {
    let servers = IndexListingServers::start(DENIED_DESCRIBE, StatusCode::NOT_FOUND, false).await;
    let dir = tempfile::tempdir().unwrap();
    let output = run_cli_process(dir.path(), &servers.args(), Some("\\di\nSELECT 43")).await;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(
        stderr.contains("warning: opening table 'b_restricted' failed"),
        "{stderr}"
    );
    assert!(
        stdout.contains("index_visible") && stdout.contains("index_later"),
        "{stdout}"
    );
    assert_eq!(servers.queries.lock().unwrap().as_slice(), ["SELECT 43"]);
}

#[tokio::test]
async fn index_names_can_contain_dots() {
    let servers = IndexListingServers::start(DENIED_DESCRIBE, StatusCode::FORBIDDEN, false).await;
    let dir = tempfile::tempdir().unwrap();
    for (name, index) in [
        ("meta.user_idx", "meta.user_idx"),
        ("c_later.meta.user_idx", "meta.user_idx"),
        // The part before the dot is also the name of a table.
        ("a_visible.idx", "a_visible.idx"),
    ] {
        let command = format!("\\di {name}");
        let mut args = servers.args().to_vec();
        args.extend(["-c", &command]);
        let output = run_cli_process(dir.path(), &args, None).await;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{stderr}");
        assert!(
            stdout.starts_with(&format!("Index \"{index}\"\n  Table: c_later\n")),
            "{stdout}"
        );
    }

    // A table that can't be opened is not a missing table.
    let mut args = servers.args().to_vec();
    args.extend(["-c", "\\di b_restricted.index_restricted"]);
    let output = run_cli_process(dir.path(), &args, None).await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(
        stderr.contains("Failed to open table 'b_restricted'") && stderr.contains(DENIAL_BODY),
        "{stderr}"
    );
}

#[tokio::test]
async fn a_missing_index_stops_a_script() {
    for (index, message) in [
        ("missing", "Did not find any index named \"missing\"."),
        (
            "a_visible.missing",
            "Did not find index \"missing\" on table \"a_visible\".",
        ),
    ] {
        let servers =
            IndexListingServers::start(DENIED_DESCRIBE, StatusCode::FORBIDDEN, false).await;
        let dir = tempfile::tempdir().unwrap();
        let script = format!("\\di {index}\nSELECT 43");
        let output = run_cli_process(dir.path(), &servers.args(), Some(&script)).await;
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{stderr}");
        assert!(stderr.contains(message), "{stderr}");
        // An index with that whole name could be on the table that can't be opened.
        assert!(
            stderr.contains("warning: opening table 'b_restricted' failed"),
            "{stderr}"
        );
        assert!(servers.queries.lock().unwrap().is_empty());
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_terminal_without_a_size_uses_the_default_size() {
    use tokio::io::AsyncWriteExt;

    let servers = IndexListingServers::start(DENIED_DESCRIBE, StatusCode::NOT_FOUND, false).await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("pager.sh"), "echo 'pager ran'\ncat\n").unwrap();
    let mut command = super::cli_command(dir.path(), &servers.args());
    command.env_remove("NO_PAGER").env("PAGER", "sh pager.sh");
    let (_child, mut input, mut output) = spawn_repl_with_size(&mut command, 0, 0);

    read_repl_prompt_after(&mut output, b"LanceDB CLI v").await;
    input.write_all(b"\\di\r").await.unwrap();
    input.flush().await.unwrap();
    let listing = read_repl_prompt_after(&mut output, b"index_later").await;
    assert!(
        listing.contains(" index_later   | BTREE | c_later"),
        "{listing}"
    );
    assert!(!listing.contains("pager ran"), "{listing}");
}

#[cfg(unix)]
#[tokio::test]
async fn forbidden_table_metadata_keeps_interactive_index_listing_best_effort() {
    use std::time::Duration;

    use tokio::io::AsyncWriteExt;

    let servers = IndexListingServers::start(DENIED_DESCRIBE, StatusCode::FORBIDDEN, false).await;
    let dir = tempfile::tempdir().unwrap();
    let mut command = super::cli_command(dir.path(), &servers.args());
    command.env("NO_PAGER", "1");
    let (mut child, mut input, mut output) = spawn_repl(&mut command, 40);

    read_repl_prompt_after(&mut output, b"LanceDB CLI v").await;
    input.write_all(b"\\di\r").await.unwrap();
    input.flush().await.unwrap();
    let listing = read_repl_prompt_after(&mut output, b"index_later").await;
    eprintln!("REPL index listing: {listing:?}");
    assert!(
        listing.contains("warning: opening table 'b_restricted' failed"),
        "{listing}"
    );
    assert!(listing.contains("403 Forbidden"), "{listing}");
    assert!(
        listing.contains("index_visible") && listing.contains("index_later"),
        "{listing}"
    );
    input.write_all(b"SELECT 43;\r").await.unwrap();
    input.flush().await.unwrap();
    let result = read_repl_prompt_after(&mut output, b"(1 row)").await;
    assert!(result.contains("(1 row)"), "{result}");
    assert_eq!(servers.queries.lock().unwrap().as_slice(), ["SELECT 43"]);
    input.write_all(b"\x04").await.unwrap();
    input.flush().await.unwrap();
    let status = tokio::time::timeout(Duration::from_secs(15), child.wait())
        .await
        .expect("REPL did not exit after Ctrl+D")
        .unwrap();
    assert!(status.success(), "{status}");
}

#[cfg(unix)]
#[tokio::test]
async fn a_pager_that_cannot_start_does_not_hide_the_result() {
    use tokio::io::AsyncWriteExt;

    let servers = IndexListingServers::start(DENIED_DESCRIBE, StatusCode::NOT_FOUND, false).await;
    let dir = tempfile::tempdir().unwrap();
    let mut command = super::cli_command(dir.path(), &servers.args());
    command.env_remove("NO_PAGER").env("PAGER", "no-such-pager");
    // Short enough that the listing does not fit on one screen.
    let (_child, mut input, mut output) = spawn_repl(&mut command, 4);

    read_repl_prompt_after(&mut output, b"LanceDB CLI v").await;
    input.write_all(b"\\di\r").await.unwrap();
    input.flush().await.unwrap();
    let listing = read_repl_prompt_after(&mut output, b"\n").await;
    assert!(
        listing.contains("could not start pager 'no-such-pager'"),
        "{listing}"
    );
    assert!(listing.contains("index_later"), "{listing}");
}

#[cfg(unix)]
#[tokio::test]
async fn interactive_pager_and_editor_accept_arguments() {
    use tokio::io::AsyncWriteExt;

    let servers = IndexListingServers::start(DENIED_DESCRIBE, StatusCode::NOT_FOUND, false).await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("pager.sh"),
        "echo \"pager args: $*\"\ncat\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("editor.sh"),
        "[ \"$1\" = --wait ] && echo 'SELECT 43;' > \"$2\"\n",
    )
    .unwrap();
    let mut command = super::cli_command(dir.path(), &servers.args());
    command
        .env_remove("NO_PAGER")
        .env("PAGER", "sh pager.sh --raw")
        .env("EDITOR", "sh editor.sh --wait");
    // Short enough that the listing does not fit on one screen.
    let (_child, mut input, mut output) = spawn_repl(&mut command, 4);

    read_repl_prompt_after(&mut output, b"LanceDB CLI v").await;
    input.write_all(b"\\di\r").await.unwrap();
    input.flush().await.unwrap();
    let listing = read_repl_prompt_after(&mut output, b"\n").await;
    assert!(listing.contains("pager args: --raw"), "{listing}");
    assert!(listing.contains("index_later"), "{listing}");

    input.write_all(b"\\e\r").await.unwrap();
    input.flush().await.unwrap();
    let edited = read_repl_prompt_after(&mut output, b"\n").await;
    assert!(!edited.contains("Failed to launch editor"), "{edited}");
    assert!(edited.contains("SELECT 43"), "{edited}");
}

#[cfg(unix)]
#[tokio::test]
async fn a_cancelled_edit_does_not_run_the_last_query_again() {
    use tokio::io::AsyncWriteExt;

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("fail.sh"),
        "echo 'SELECT 42;' > \"$1\"\nexit 1\n",
    )
    .unwrap();
    for (editor, marker, runs) in [
        // Quit without saving
        ("true", "\n", 1),
        // Save, then exit with an error, as `:cq` does in vim
        ("sh fail.sh", "non-zero status", 1),
        // Save without changing anything
        ("touch", "(1 row)", 2),
    ] {
        let servers =
            IndexListingServers::start(DENIED_DESCRIBE, StatusCode::NOT_FOUND, false).await;
        let mut command = super::cli_command(dir.path(), &servers.args());
        command.env("NO_PAGER", "1").env("EDITOR", editor);
        let (_child, mut input, mut output) = spawn_repl(&mut command, 40);

        read_repl_prompt_after(&mut output, b"LanceDB CLI v").await;
        for (line, marker) in [
            ("DELETE FROM t;\r", "(1 row)"),
            ("\\e\r", marker),
            ("SELECT 43;\r", "(1 row)"),
        ] {
            input.write_all(line.as_bytes()).await.unwrap();
            input.flush().await.unwrap();
            read_repl_prompt_after(&mut output, marker.as_bytes()).await;
        }
        let mut expected = vec!["DELETE FROM t"; runs];
        expected.push("SELECT 43");
        assert_eq!(
            servers.queries.lock().unwrap().as_slice(),
            expected,
            "{editor}"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn backslash_commands_can_end_with_a_semicolon() {
    use tokio::io::AsyncWriteExt;

    let servers = IndexListingServers::start(DENIED_DESCRIBE, StatusCode::NOT_FOUND, false).await;
    let dir = tempfile::tempdir().unwrap();
    let mut args = servers.args().to_vec();
    args.extend(["-c", "\\d a_visible;"]);
    let output = run_cli_process(dir.path(), &args, None).await;
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{:?}", output.stderr);
    assert!(stdout.contains("Table \"a_visible\""), "{stdout}");

    let mut command = super::cli_command(dir.path(), &servers.args());
    command.env("NO_PAGER", "1");
    let (_child, mut input, mut output) = spawn_repl(&mut command, 40);
    read_repl_prompt_after(&mut output, b"LanceDB CLI v").await;
    for (line, expected) in [
        ("\\di ;\r", "index_later"),
        ("\\d a_visible;\r", "Table \"a_visible\""),
    ] {
        input.write_all(line.as_bytes()).await.unwrap();
        input.flush().await.unwrap();
        let shown = read_repl_prompt_after(&mut output, b"\n").await;
        assert!(shown.contains(expected), "{shown}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn failed_and_stopped_backslash_commands_stay_in_the_history() {
    use tokio::io::AsyncWriteExt;

    const UP_AND_ENTER: &[u8] = b"\x1b[A\r";
    let servers = IndexListingServers::start(DENIED_DESCRIBE, StatusCode::NOT_FOUND, false).await;
    let dir = tempfile::tempdir().unwrap();
    let mut command = super::cli_command(dir.path(), &servers.args());
    command.env("NO_PAGER", "1");
    let (child, mut input, mut output) = spawn_repl(&mut command, 40);
    let interrupt = || {
        let pid = child.id().unwrap().to_string();
        let status = std::process::Command::new("kill")
            .args(["-INT", &pid])
            .status();
        assert!(status.unwrap().success());
    };

    read_repl_prompt_after(&mut output, b"LanceDB CLI v").await;
    for keys in [b"\\d missing\r".as_slice(), UP_AND_ENTER] {
        input.write_all(keys).await.unwrap();
        input.flush().await.unwrap();
        read_repl_prompt_after(&mut output, b"Failed to open table 'missing'").await;
    }

    // Ctrl-C is the only way to end `\watch`.
    for keys in [b"\\watch 60 SELECT 43\r".as_slice(), UP_AND_ENTER] {
        input.write_all(keys).await.unwrap();
        input.flush().await.unwrap();
        read_prompt_after(&mut output, b"Watch every 60.0s", b"(1 row)").await;
        interrupt();
        read_repl_prompt_after(&mut output, b"^C").await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn interactive_queries_keep_blank_lines_in_strings() {
    use tokio::io::AsyncWriteExt;

    let servers = IndexListingServers::start(DENIED_DESCRIBE, StatusCode::NOT_FOUND, false).await;
    let dir = tempfile::tempdir().unwrap();
    let mut command = super::cli_command(dir.path(), &servers.args());
    command.env("NO_PAGER", "1");
    let (_child, mut input, mut output) = spawn_repl(&mut command, 40);

    read_repl_prompt_after(&mut output, b"LanceDB CLI v").await;
    for (line, marker, prompt) in [
        ("\r", "\n", "=# "),
        ("SELECT 'a\r", "\n", "   # "),
        ("\r", "\n", "   # "),
        ("  \r", "\n", "   # "),
        ("b';\r", "(1 row)", "=# "),
    ] {
        input.write_all(line.as_bytes()).await.unwrap();
        input.flush().await.unwrap();
        read_prompt_after(&mut output, marker.as_bytes(), prompt.as_bytes()).await;
    }
    assert_eq!(
        servers.queries.lock().unwrap().as_slice(),
        ["SELECT 'a\n\n  \nb'"]
    );
}

#[cfg(unix)]
#[tokio::test]
async fn the_shell_runs_each_statement_on_a_line() {
    use tokio::io::AsyncWriteExt;

    let servers = IndexListingServers::start(DENIED_DESCRIBE, StatusCode::NOT_FOUND, false).await;
    let dir = tempfile::tempdir().unwrap();
    let mut command = super::cli_command(dir.path(), &servers.args());
    command.env("NO_PAGER", "1");
    let (mut child, mut input, mut output) = spawn_repl(&mut command, 40);

    read_repl_prompt_after(&mut output, b"LanceDB CLI v").await;
    for (line, marker) in [
        ("SELECT 1; SELECT ';2';\r", "(1 row)"),
        // Nothing to run
        (";\r", "\n"),
        ("SELECT 3;;\r", "(1 row)"),
        ("SELECT 4; \\dt; SELECT 5;\r", "c_later"),
    ] {
        input.write_all(line.as_bytes()).await.unwrap();
        input.flush().await.unwrap();
        read_repl_prompt_after(&mut output, marker.as_bytes()).await;
    }
    assert_eq!(
        servers.queries.lock().unwrap().as_slice(),
        [
            "SELECT 1",
            "SELECT ';2'",
            "SELECT 3",
            "SELECT 4",
            "SELECT 5"
        ]
    );

    // `\watch` repeats the statement before it, and `\q` ends the shell.
    input.write_all(b"SELECT 6; \\watch 60;\r").await.unwrap();
    input.flush().await.unwrap();
    read_prompt_after(&mut output, b"Watch every 60.0s", b"(1 row)").await;
    assert_eq!(
        servers.queries.lock().unwrap()[5..],
        ["SELECT 6", "SELECT 6"]
    );
    let pid = child.id().unwrap().to_string();
    let status = std::process::Command::new("kill")
        .args(["-INT", &pid])
        .status();
    assert!(status.unwrap().success());
    read_repl_prompt_after(&mut output, b"^C").await;
    input.write_all(b"SELECT 7; \\q;\r").await.unwrap();
    input.flush().await.unwrap();
    // macOS keeps a process from exiting while its terminal output is unread.
    tokio::spawn(async move { tokio::io::copy(&mut output, &mut tokio::io::sink()).await });
    let status = tokio::time::timeout(std::time::Duration::from_secs(10), child.wait())
        .await
        .expect("the shell should exit")
        .unwrap();
    assert!(status.success());
}

/// Start the CLI on a pseudo-terminal with `rows` rows.
#[cfg(unix)]
fn spawn_repl(
    command: &mut tokio::process::Command,
    rows: u16,
) -> (tokio::process::Child, tokio::fs::File, tokio::fs::File) {
    spawn_repl_with_size(command, rows, 100)
}

#[cfg(unix)]
fn spawn_repl_with_size(
    command: &mut tokio::process::Command,
    rows: u16,
    cols: u16,
) -> (tokio::process::Child, tokio::fs::File, tokio::fs::File) {
    use nix::pty::{openpty, Winsize};

    let size = Winsize {
        ws_row: rows,
        ws_col: cols,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    let pty = openpty(&size, None).unwrap();
    let slave = std::fs::File::from(pty.slave);
    let child = command
        .env("TERM", "xterm")
        .stdin(slave.try_clone().unwrap())
        .stdout(slave.try_clone().unwrap())
        .stderr(slave)
        .spawn()
        .unwrap();
    let master = std::fs::File::from(pty.master);
    let input = tokio::fs::File::from_std(master.try_clone().unwrap());
    let output = tokio::fs::File::from_std(master);
    (child, input, output)
}

#[cfg(unix)]
async fn read_repl_prompt_after(output: &mut tokio::fs::File, marker: &[u8]) -> String {
    read_prompt_after(output, marker, b"=# ").await
}

#[cfg(unix)]
async fn read_prompt_after(output: &mut tokio::fs::File, marker: &[u8], prompt: &[u8]) -> String {
    use std::time::Duration;

    use tokio::io::AsyncReadExt;

    let mut bytes = Vec::new();
    let result = tokio::time::timeout(Duration::from_secs(15), async {
        let mut chunk = [0; 4096];
        loop {
            // Readline can echo the prompt while editing a command. Wait for
            // the result marker and then the prompt for the next command.
            if bytes
                .windows(marker.len())
                .position(|part| part == marker)
                .is_some_and(|pos| {
                    bytes[pos + marker.len()..]
                        .windows(prompt.len())
                        .any(|part| part == prompt)
                })
            {
                break;
            }
            let n = output.read(&mut chunk).await.unwrap();
            assert_ne!(n, 0, "REPL closed before returning to the prompt");
            bytes.extend_from_slice(&chunk[..n]);
        }
    })
    .await;
    let text = String::from_utf8_lossy(&bytes).into_owned();
    assert!(result.is_ok(), "REPL prompt timeout: {text:?}");
    text
}
