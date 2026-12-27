// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Reads planned against one table must not return rows of its replacement.

use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Int32Array, RecordBatch};
use futures::TryStreamExt;
use rstest::rstest;

use super::*;
use crate::connect;
use crate::connection::Connection;
use crate::dataloader::permutation::builder::{
    BASE_BRANCH_CONFIG_KEY, BASE_VERSION_CONFIG_KEY, PermutationBuilder,
};
use crate::dataloader::permutation::reader::PermutationReader;
use crate::dataloader::permutation::window::WindowSpec;
use crate::query::{ExecutableQuery, QueryExecutionOptions, Select};
use crate::table::Table;

const ROWS: i32 = 40;
/// Ids in a replacement table start here, so its rows can be told apart.
const REPLACEMENT: i32 = 1_000_000;

fn ids(first: i32, rows: i32) -> RecordBatch {
    let ids = Arc::new(Int32Array::from_iter_values(first..first + rows)) as arrow_array::ArrayRef;
    RecordBatch::try_from_iter([("id", ids)]).unwrap()
}

#[derive(Clone, Copy, Debug)]
enum Entries {
    Rows,
    Windows,
}

async fn plan(base: &Table, entries: Entries) -> Result<Table> {
    let builder = PermutationBuilder::new(base.clone());
    match entries {
        Entries::Rows => builder,
        Entries::Windows => builder.with_windows(WindowSpec::fixed(4, 4)),
    }
    .build()
    .await
}

/// Read every row of the plan, one batch per eight entries.
async fn read(base: &Table, plan: &Table) -> Result<Vec<i32>> {
    let (base, plan) = (base.base_table().clone(), plan.base_table().clone());
    read_all(PermutationReader::try_from_tables(base, plan, 0).await?).await
}

async fn read_strict(base: &Table, plan: &Table) -> Result<Vec<i32>> {
    let (base, plan) = (base.base_table().clone(), plan.base_table().clone());
    read_all(PermutationReader::try_from_tables_strict(base, plan, 0).await?).await
}

async fn read_all(reader: PermutationReader) -> Result<Vec<i32>> {
    let options = QueryExecutionOptions {
        max_batch_length: 8,
        batch_readahead: Some(2),
        ..Default::default()
    };
    let batches = reader.read(Select::columns(&["id"]), options).await?;
    let batches = batches.try_collect::<Vec<_>>().await?;
    let ids = batches.iter().flat_map(|batch| {
        let column = &batch["id"];
        let values = match column.as_fixed_size_list_opt() {
            Some(windows) => windows.values(),
            None => column,
        };
        values.as_primitive::<Int32Type>().values().to_vec()
    });
    Ok(ids.collect())
}

/// The same plan with other schema metadata.
async fn with_metadata(plan: &Table, metadata: HashMap<String, String>) -> Table {
    let batches = plan.query().execute().await.unwrap();
    let batches = batches.try_collect::<Vec<_>>().await.unwrap();
    let rows = arrow_select::concat::concat_batches(&batches[0].schema(), &batches).unwrap();
    let schema = rows.schema().as_ref().clone().with_metadata(metadata);
    let rows = RecordBatch::try_new(Arc::new(schema), rows.columns().to_vec()).unwrap();
    let db = connect("memory://").execute().await.unwrap();
    db.create_table("plan", rows).execute().await.unwrap()
}

async fn metadata(plan: &Table) -> HashMap<String, String> {
    plan.schema().await.unwrap().metadata.clone()
}

/// The plan as an earlier release would have written it.
async fn legacy(plan: &Table) -> Table {
    let mut metadata = metadata(plan).await;
    metadata.remove(BASE_SNAPSHOT_CONFIG_KEY);
    metadata.remove(BASE_COMMIT_CONFIG_KEY);
    assert!(metadata.contains_key(BASE_VERSION_CONFIG_KEY));
    with_metadata(plan, metadata).await
}

fn assert_unidentified<T: std::fmt::Debug>(result: Result<T>) {
    let error = result.unwrap_err();
    assert!(
        matches!(error, Error::SnapshotVerification { .. }),
        "{error}"
    );
    assert!(error.to_string().contains("none was identified"), "{error}");
}

fn assert_replaced<T: std::fmt::Debug>(result: Result<T>) {
    let error = result.unwrap_err();
    assert!(
        matches!(error, Error::SnapshotVerification { .. }),
        "{error}"
    );
    let error = error.to_string();
    for part in [
        "dropped and created again, or is now stored at a different location",
        "Rebuild the permutation",
    ] {
        assert!(error.contains(part), "{error}");
    }
}

#[cfg(feature = "remote")]
fn assert_incomparable<T: std::fmt::Debug>(result: Result<T>) {
    let error = result.unwrap_err();
    assert!(
        matches!(error, Error::SnapshotVerification { .. }),
        "{error}"
    );
    assert!(error.to_string().contains("same kind of access"), "{error}");
}

async fn open_dir(path: &Path) -> Connection {
    connect(path.to_str().unwrap()).execute().await.unwrap()
}

#[rstest]
#[tokio::test]
async fn recreated_native_table_is_rejected(
    #[values(Entries::Rows, Entries::Windows)] entries: Entries,
) {
    let dir = tempfile::tempdir().unwrap();
    let db = open_dir(dir.path()).await;
    let base = db.create_table("t", ids(0, ROWS)).execute().await.unwrap();
    let plan = plan(&base, entries).await.unwrap();
    assert_eq!(
        read(&base, &plan).await.unwrap(),
        (0..ROWS).collect::<Vec<_>>()
    );
    assert_eq!(
        read_strict(&base, &plan).await.unwrap(),
        (0..ROWS).collect::<Vec<_>>()
    );

    db.drop_table("t", &[]).await.unwrap();
    let replacement = db
        .create_table("t", ids(REPLACEMENT, ROWS))
        .execute()
        .await
        .unwrap();
    assert_eq!(
        replacement.version().await.unwrap().to_string(),
        metadata(&plan).await[BASE_VERSION_CONFIG_KEY]
    );
    assert_replaced(read(&replacement, &plan).await);
    assert_replaced(read_strict(&replacement, &plan).await);
    assert_unidentified(read_strict(&base, &legacy(&plan).await).await);

    // A plan from an earlier release has nothing to compare, and reads as before.
    let rows = read(&replacement, &legacy(&plan).await).await.unwrap();
    assert_eq!(rows[0], REPLACEMENT);
}

#[tokio::test]
async fn recreated_native_branch_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_dir(dir.path()).await;
    let main = db.create_table("t", ids(0, ROWS)).execute().await.unwrap();
    let main = main.base_table();
    let branch = Table::from(main.create_branch("exp", 1u64.into()).await.unwrap());
    branch.add(ids(100, 4)).execute().await.unwrap();
    let plan = plan(&branch, Entries::Windows).await.unwrap();
    assert_eq!(metadata(&plan).await[BASE_BRANCH_CONFIG_KEY], "exp");
    assert_eq!(read(&branch, &plan).await.unwrap().len(), ROWS as usize + 4);

    main.delete_branch("exp").await.unwrap();
    let again = Table::from(main.create_branch("exp", 1u64.into()).await.unwrap());
    again.add(ids(REPLACEMENT, 4)).execute().await.unwrap();
    assert_eq!(
        again.version().await.unwrap().to_string(),
        metadata(&plan).await[BASE_VERSION_CONFIG_KEY]
    );
    assert_replaced(read(&again, &plan).await);
    // The main branch did not change, but the plan is not for it.
    assert_replaced(read(&db.open_table("t").execute().await.unwrap(), &plan).await);
}

/// The commit, not the location, is what a native plan is tied to.
#[tokio::test]
async fn copied_native_table_is_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let (first, second) = (dir.path().join("a"), dir.path().join("b"));
    let db = open_dir(&first).await;
    let base = db.create_table("t", ids(0, ROWS)).execute().await.unwrap();
    let plan = plan(&base, Entries::Windows).await.unwrap();
    std::fs::rename(&first, &second).unwrap();

    let moved = open_dir(&second)
        .await
        .open_table("t")
        .execute()
        .await
        .unwrap();
    assert_eq!(read(&moved, &plan).await.unwrap().len(), ROWS as usize);
}

/// Workers rebuild in-memory tables, which gives them other commits.
#[tokio::test]
async fn in_memory_tables_are_pinned_by_version_only() {
    let db = connect("memory://").execute().await.unwrap();
    let base = db.create_table("t", ids(0, ROWS)).execute().await.unwrap();
    let plan = plan(&base, Entries::Rows).await.unwrap();
    let metadata = metadata(&plan).await;
    assert!(metadata.contains_key(BASE_VERSION_CONFIG_KEY));
    assert!(!metadata.contains_key(BASE_SNAPSHOT_CONFIG_KEY));
    assert!(!metadata.contains_key(BASE_COMMIT_CONFIG_KEY));

    let strict = PermutationBuilder::new(base).with_strict_snapshot(true);
    assert_unidentified(strict.build().await);
}

#[rstest]
#[case::malformed(&[(BASE_SNAPSHOT_CONFIG_KEY, "v9:nope")])]
#[case::commit_only(&[(BASE_COMMIT_CONFIG_KEY, "3f1c")])]
fn unreadable_metadata_is_an_error(#[case] entries: &[(&str, &str)]) {
    let entries = entries.iter().map(|(k, v)| (k.to_string(), v.to_string()));
    let error = SnapshotId::from_metadata(&entries.collect()).unwrap_err();
    assert!(
        error.to_string().contains(BASE_SNAPSHOT_CONFIG_KEY),
        "{error}"
    );
}

#[cfg(feature = "remote")]
mod remote {
    use std::sync::Mutex;

    use arrow_array::UInt64Array;
    use serde_json::{Value, json};

    use super::*;
    use crate::table::TakeRangesRequest;

    const VERSION: u64 = 7;

    /// One table as a server holds it.
    #[derive(Clone, Copy, Debug)]
    struct Hosted {
        /// Digit that the identity repeats, or none to not report one.
        identity: Option<char>,
        version: u64,
        first_id: i32,
        rows: i32,
    }

    const ORIGINAL: Hosted = Hosted {
        identity: Some('a'),
        version: VERSION,
        first_id: 0,
        rows: ROWS,
    };
    const RECREATED: Hosted = Hosted {
        identity: Some('b'),
        first_id: REPLACEMENT,
        ..ORIGINAL
    };

    #[derive(Default)]
    struct Requests {
        /// Paths of the count and query requests, which read rows.
        reads: Vec<(String, Value)>,
        describes: usize,
    }

    /// A server whose table is replaced just before it answers a given read.
    struct Server {
        table: Mutex<Hosted>,
        replacement: Mutex<Option<(usize, Hosted)>>,
        requests: Mutex<Requests>,
    }

    impl Server {
        fn new(table: Hosted) -> Arc<Self> {
            Arc::new(Self {
                table: Mutex::new(table),
                replacement: Mutex::default(),
                requests: Mutex::default(),
            })
        }

        /// Replace the table after `reads` more reads.
        fn replace_after(&self, reads: usize, table: Hosted) {
            let done = self.reads();
            *self.replacement.lock().unwrap() = Some((done + reads, table));
        }

        fn reads(&self) -> usize {
            self.requests.lock().unwrap().reads.len()
        }

        /// A client that has not seen the table yet, like one in a new worker.
        fn open(self: &Arc<Self>) -> Table {
            let server = self.clone();
            Table::new_with_handler_version(
                "t",
                semver::Version::new(0, 5, 0),
                move |request: reqwest::Request| server.answer(&request),
            )
        }

        fn answer(&self, request: &reqwest::Request) -> http::Response<Vec<u8>> {
            let body = request.body().unwrap().as_bytes().unwrap();
            let body: Value = serde_json::from_slice(body).unwrap();
            let path = request.url().path().strip_prefix("/v1/table/t/").unwrap();
            let mut requests = self.requests.lock().unwrap();
            if path == "describe/" {
                requests.describes += 1;
            } else {
                let mut replacement = self.replacement.lock().unwrap();
                if let Some((_, table)) =
                    replacement.take_if(|(reads, _)| *reads <= requests.reads.len())
                {
                    *self.table.lock().unwrap() = table;
                }
                requests.reads.push((path.to_string(), body.clone()));
            }
            drop(requests);

            let table = *self.table.lock().unwrap();
            let response = http::Response::builder().status(200);
            match path {
                "describe/" => {
                    let schema = ids(0, 0).schema();
                    let schema = lance::arrow::json::JsonSchema::try_from(schema.as_ref()).unwrap();
                    let body = json!({"version": table.version, "schema": schema});
                    response.body(body.to_string().into_bytes())
                }
                "count_rows/" => response.body(table.rows.to_string().into_bytes()),
                "query/" => {
                    let mut response =
                        response.header("content-type", "application/vnd.apache.arrow.file");
                    if let Some(digit) = table.identity {
                        let identity = format!("v1:{}", String::from(digit).repeat(64));
                        response = response
                            .header("x-lancedb-query-version", table.version)
                            .header("x-lancedb-query-snapshot", identity);
                    }
                    response.body(Self::rows(table, &body))
                }
                path => panic!("unexpected request: {path}"),
            }
            .unwrap()
        }

        fn rows(table: Hosted, body: &Value) -> Vec<u8> {
            let filter = body["filter"].as_str().unwrap_or_default().to_lowercase();
            let limit = body["k"].as_u64().unwrap_or(u64::MAX);
            let rows: Vec<u64> = match filter.split_once(" in ") {
                Some((_, list)) => list
                    .split(|c: char| !c.is_ascii_digit())
                    .filter_map(|n| n.parse().ok())
                    .filter(|n| *n < table.rows as u64)
                    .collect(),
                None => (0..table.rows as u64).collect(),
            };
            let rows = &rows[..rows.len().min(limit as usize)];
            let mut columns = body["columns"].as_array().unwrap().clone();
            if body["with_row_id"] == true {
                columns.push("_rowid".into());
            }
            let columns = columns.iter().map(|name| {
                let name = name.as_str().unwrap();
                let column = match name {
                    "id" => Arc::new(Int32Array::from_iter_values(
                        rows.iter().map(|row| table.first_id + *row as i32),
                    )) as arrow_array::ArrayRef,
                    _ => Arc::new(UInt64Array::from(rows.to_vec())),
                };
                (name, column)
            });
            let batch = RecordBatch::try_from_iter(columns).unwrap();
            let mut file = Vec::new();
            let mut writer =
                arrow_ipc::writer::FileWriter::try_new(&mut file, &batch.schema()).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
            drop(writer);
            file
        }
    }

    fn assert_count_mismatch<T: std::fmt::Debug>(
        result: Result<T>,
        counted: i32,
        read: &str,
        is_filtered: bool,
    ) {
        let error = result.unwrap_err();
        assert!(
            matches!(error, Error::SnapshotVerification { .. }),
            "{error}"
        );
        let error = error.to_string();
        for part in [
            format!("counted {counted} rows in version {VERSION} "),
            format!("returned {read},"),
        ] {
            assert!(error.contains(&part), "{error}");
        }
        assert_eq!(error.contains("now() or random()"), is_filtered, "{error}");
        assert!(!error.contains("created again"), "{error}");
    }

    fn identity(table: Hosted) -> String {
        format!("v1:{}", String::from(table.identity.unwrap()).repeat(64))
    }

    #[rstest]
    #[tokio::test]
    async fn plan_records_the_identity(
        #[values(Entries::Rows, Entries::Windows)] entries: Entries,
    ) {
        let server = Server::new(ORIGINAL);
        let plan = plan(&server.open(), entries).await.unwrap();
        let metadata = metadata(&plan).await;
        assert_eq!(metadata[BASE_VERSION_CONFIG_KEY], VERSION.to_string());
        assert_eq!(metadata[BASE_SNAPSHOT_CONFIG_KEY], identity(ORIGINAL));
        assert!(!metadata.contains_key(BASE_COMMIT_CONFIG_KEY));
        let rows = read(&server.open(), &plan).await.unwrap();
        assert_eq!(rows, (0..ROWS).collect::<Vec<_>>());

        // Everything after the read that finds the version names that version.
        let requests = server.requests.lock().unwrap();
        assert_eq!(requests.reads[0].1["version"], Value::Null);
        assert_eq!(requests.reads[0].1["k"], 1);
        for (path, body) in &requests.reads[1..] {
            assert_eq!(body["version"], VERSION, "{path} {body}");
        }
    }

    /// Before the first read, in a client that never saw the original table.
    #[rstest]
    #[case::recreated(RECREATED)]
    #[case::other_version(Hosted { version: 3, ..ORIGINAL })]
    #[tokio::test]
    async fn reads_of_a_replacement_fail(
        #[case] replacement: Hosted,
        #[values(Entries::Rows, Entries::Windows)] entries: Entries,
    ) {
        let server = Server::new(ORIGINAL);
        let plan = plan(&server.open(), entries).await.unwrap();
        server.replace_after(0, replacement);
        assert_replaced(read(&server.open(), &plan).await);
        assert_replaced(read_strict(&server.open(), &plan).await);
    }

    /// A server may open the same storage under another URI, which gives the same
    /// commit another identity.
    #[rstest]
    #[tokio::test]
    async fn plans_from_the_other_kind_of_access_are_pinned_by_version(
        #[values(Entries::Rows, Entries::Windows)] entries: Entries,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let db = open_dir(dir.path()).await;
        let direct = db.create_table("t", ids(0, ROWS)).execute().await.unwrap();
        let version = direct.version().await.unwrap();
        let server = Server::new(Hosted {
            version,
            ..ORIGINAL
        });
        let direct_plan = plan(&direct, entries).await.unwrap();
        let remote_plan = plan(&server.open(), entries).await.unwrap();
        for (base, plan) in [(server.open(), &direct_plan), (direct, &remote_plan)] {
            let rows = read(&base, plan).await.unwrap();
            assert_eq!(rows, (0..ROWS).collect::<Vec<_>>());
            assert_incomparable(read_strict(&base, plan).await);
        }
        let requests = server.requests.lock().unwrap();
        let (_, last) = requests.reads.last().unwrap();
        assert_eq!(last["version"], version);
    }

    #[tokio::test]
    async fn incomparable_snapshots_still_pin_the_version() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_dir(dir.path()).await;
        let direct = db.create_table("t", ids(0, ROWS)).execute().await.unwrap();
        let (direct, direct_id) = direct.identified_snapshot(false).await.unwrap();
        let version = direct.version().await.unwrap();
        let server = Server::new(ORIGINAL);
        let (remote, remote_id) = server.open().identified_snapshot(false).await.unwrap();
        let (direct_id, remote_id) = (direct_id.unwrap(), remote_id.unwrap());

        direct
            .require_snapshot(version, &remote_id, false)
            .await
            .unwrap();
        let other = direct.require_snapshot(version + 1, &remote_id, false);
        assert_replaced(other.await.map(|_| ()));

        // The identity that the handle had before must not be compared either.
        let pinned = remote
            .require_snapshot(VERSION, &direct_id, false)
            .await
            .unwrap();
        assert_eq!(pinned.base_table().snapshot_id().await.unwrap(), None);
        server.replace_after(0, RECREATED);
        assert_eq!(pinned.count_rows(None).await.unwrap(), ROWS as usize);
        let requests = server.requests.lock().unwrap();
        assert_eq!(requests.reads.last().unwrap().1["version"], VERSION);
    }

    /// The snapshot stays the same, but from some read on the server, or a proxy,
    /// no longer says so, as during a rolling upgrade.
    #[rstest]
    #[tokio::test]
    async fn omitted_identity_is_an_error_only_if_strict(
        #[values(Entries::Rows, Entries::Windows)] entries: Entries,
    ) {
        const SILENT: Hosted = Hosted {
            identity: None,
            ..ORIGINAL
        };
        let server = Server::new(ORIGINAL);
        let strict_plan = || {
            let builder = PermutationBuilder::new(server.open()).with_strict_snapshot(true);
            match entries {
                Entries::Rows => builder,
                Entries::Windows => builder.with_windows(WindowSpec::fixed(4, 4)),
            }
        };
        let plan_reads = server.reads();
        let plan = strict_plan().build().await.unwrap();
        let plan_reads = server.reads() - plan_reads;
        let reads = server.reads();
        read_strict(&server.open(), &plan).await.unwrap();
        let reads = server.reads() - reads;

        for after in 0..reads {
            *server.table.lock().unwrap() = ORIGINAL;
            server.replace_after(after, SILENT);
            let rows = read(&server.open(), &plan).await.unwrap();
            assert_eq!(rows, (0..ROWS).collect::<Vec<_>>());

            *server.table.lock().unwrap() = ORIGINAL;
            server.replace_after(after, SILENT);
            let error = read_strict(&server.open(), &plan).await.unwrap_err();
            assert!(
                matches!(error, Error::SnapshotVerification { .. }),
                "{error}"
            );
            assert!(error.to_string().contains("did not say"), "{error}");
        }
        for after in 0..plan_reads {
            *server.table.lock().unwrap() = ORIGINAL;
            server.replace_after(after, SILENT);
            super::plan(&server.open(), entries).await.unwrap();

            *server.table.lock().unwrap() = ORIGINAL;
            server.replace_after(after, SILENT);
            let error = strict_plan().build().await.unwrap_err();
            assert!(
                matches!(error, Error::SnapshotVerification { .. }),
                "{error}"
            );
        }
        assert_unidentified(read_strict(&server.open(), &legacy(&plan).await).await);
    }

    /// A filtered plan takes its count from the server, not from the row ids.
    #[rstest]
    #[tokio::test]
    async fn filtered_plan_checks_the_count(#[values(false, true)] strict: bool) {
        let server = Server::new(ORIGINAL);
        let build = || {
            PermutationBuilder::new(server.open())
                .with_filter("id >= 0".to_string())
                .with_strict_snapshot(strict)
                .build()
        };
        let plan = build().await.unwrap();
        assert_eq!(plan.count_rows(None).await.unwrap(), ROWS as usize);
        let requests = server.requests.lock().unwrap().reads.clone();
        let full_scans = requests
            .iter()
            .filter(|(path, body)| path == "query/" && body["k"] != 1)
            .count();
        assert_eq!(full_scans, 1, "{requests:?}");

        for after in 1..requests.len() {
            for rows in [ROWS, ROWS - 1, ROWS + 1, 0] {
                *server.table.lock().unwrap() = ORIGINAL;
                server.replace_after(after, Hosted { rows, ..RECREATED });
                assert_replaced(build().await);
            }
        }

        // The number of rows does not fit. The scan either read the planned snapshot,
        // as with a filter on the current time, or does not say what it read.
        for rows in [ROWS - 1, ROWS + 1] {
            *server.table.lock().unwrap() = ORIGINAL;
            server.replace_after(requests.len() - 1, Hosted { rows, ..ORIGINAL });
            assert_count_mismatch(build().await, ROWS, &rows.to_string(), true);

            *server.table.lock().unwrap() = ORIGINAL;
            let silent = Hosted {
                identity: None,
                rows,
                ..RECREATED
            };
            server.replace_after(requests.len() - 1, silent);
            let result = build().await;
            if strict {
                assert!(result.unwrap_err().to_string().contains("did not say"));
            } else {
                assert_count_mismatch(result, ROWS, &rows.to_string(), true);
            }
        }
    }

    /// Whichever batch is the first to reach the replacement, the read fails.
    #[rstest]
    #[tokio::test]
    async fn replacement_between_batches_fails(
        #[values(Entries::Rows, Entries::Windows)] entries: Entries,
        #[values(RECREATED, Hosted { identity: None, ..RECREATED })] replacement: Hosted,
    ) {
        let server = Server::new(ORIGINAL);
        let plan = plan(&server.open(), entries).await.unwrap();
        let before = server.reads();
        read(&server.open(), &plan).await.unwrap();
        let reads = server.reads() - before;
        assert!(reads >= 2, "{reads}");
        for after in 1..reads {
            *server.table.lock().unwrap() = ORIGINAL;
            server.replace_after(after, replacement);
            let error = read_strict(&server.open(), &plan).await.unwrap_err();
            let error = error.to_string();
            assert!(
                error.contains("dropped and created again") || error.contains("did not say"),
                "{error}"
            );
        }
    }

    /// One read of ranges is split into takes that run at the same time.
    #[tokio::test]
    async fn replacement_between_concurrent_takes_fails() {
        let rows = 5 * 4096;
        let server = Server::new(Hosted { rows, ..ORIGINAL });
        let (pinned, id) = server.open().identified_snapshot(false).await.unwrap();
        assert_eq!(id.unwrap().identity, identity(ORIGINAL));
        for after in 1..5 {
            *server.table.lock().unwrap() = Hosted { rows, ..ORIGINAL };
            server.replace_after(after, Hosted { rows, ..RECREATED });
            let request = TakeRangesRequest {
                ranges: std::iter::once(0..rows as u64).collect(),
                select: Select::columns(&["id"]),
                use_rte: Some(false),
            };
            let result = match pinned.base_table().take_ranges(request).await {
                Ok(batches) => {
                    batches
                        .inspect_ok(|batch| {
                            let ids = batch["id"].as_primitive::<Int32Type>();
                            assert!(ids.values().iter().all(|id| *id < REPLACEMENT));
                        })
                        .try_collect::<Vec<_>>()
                        .await
                }
                Err(error) => Err(error),
            };
            assert_replaced(result);
        }
    }

    /// A reader without a plan is tied to the snapshot its table is checked out to.
    #[tokio::test]
    async fn identity_reads_of_a_replaced_table_fail() {
        let server = Server::new(ORIGINAL);
        let table = server.open();
        table.checkout(VERSION).await.unwrap();
        let reader = PermutationReader::identity(table.base_table().clone());
        let reader = reader.await.unwrap();
        let columns = || Select::columns(&["id"]);
        let rows = reader.take_range(0, 4, columns()).await.unwrap();
        assert_eq!(rows.num_rows(), 4);

        *server.table.lock().unwrap() = RECREATED;
        assert_replaced(reader.take_range(0, 4, columns()).await);
        assert_replaced(reader.take_offsets(&[0, 1], columns()).await);
    }

    /// The plan must not describe a mix of two tables.
    #[rstest]
    #[tokio::test]
    async fn replacement_while_planning_fails(
        #[values(Entries::Rows, Entries::Windows)] entries: Entries,
        #[values(ROWS, ROWS - 1, ROWS + 1, 0)] rows: i32,
    ) {
        let server = Server::new(ORIGINAL);
        plan(&server.open(), entries).await.unwrap();
        let reads = server.reads();
        assert!(reads >= 3, "{reads}");
        for after in 1..reads {
            *server.table.lock().unwrap() = ORIGINAL;
            server.replace_after(after, Hosted { rows, ..RECREATED });
            assert_replaced(plan(&server.open(), entries).await);
        }
    }

    /// A count carries no identity, so it is checked by other means.
    #[rstest]
    #[case::empty(0)]
    #[case::one(1)]
    #[case::many(ROWS)]
    #[tokio::test]
    async fn counts_are_verified(#[case] rows: i32) {
        let original = Hosted { rows, ..ORIGINAL };
        let server = Server::new(original);
        let (pinned, _) = server.open().identified_snapshot(false).await.unwrap();
        assert_eq!(pinned.count_rows(None).await.unwrap(), rows as usize);
        let filter = || Some("id >= 0".to_string());
        assert_eq!(pinned.count_rows(filter()).await.unwrap(), rows as usize);

        for (other, bound) in [(rows - 1, "fewer"), (rows + 1, "more")] {
            if other < 0 {
                continue;
            }
            *server.table.lock().unwrap() = original;
            let other = Hosted {
                rows: other,
                ..original
            };
            server.replace_after(1, other);
            let read = format!("{bound} than {rows}");
            assert_count_mismatch(pinned.count_rows(None).await, rows, &read, false);
        }

        server.replace_after(0, RECREATED);
        assert_replaced(pinned.count_rows(filter()).await);
        assert_replaced(pinned.count_rows(None).await);
    }

    /// Handles made from an identified one must not ask the server which table it
    /// has now, or forget which one was meant.
    #[tokio::test]
    async fn derived_handles_keep_the_identity() {
        let server = Server::new(ORIGINAL);
        let (pinned, id) = server.open().identified_snapshot(false).await.unwrap();
        server.replace_after(0, RECREATED);
        let pinned = pinned.base_table();
        let derived = [
            pinned.query_snapshot().await.unwrap(),
            pinned.checkout_current().await.unwrap(),
            pinned.snapshot_at_current_version().await.unwrap().unwrap(),
            pinned.identified_snapshot(false).await.unwrap().unwrap(),
        ];
        assert_eq!(server.reads(), 1);
        for handle in derived {
            assert_eq!(handle.snapshot_id().await.unwrap(), id);
            assert_eq!(handle.version().await.unwrap(), VERSION);
            assert_replaced(handle.count_rows(None).await);
        }
        assert_eq!(server.requests.lock().unwrap().describes, 0);
    }

    #[tokio::test]
    async fn selected_version_is_the_one_identified() {
        let server = Server::new(ORIGINAL);
        let table = server.open();
        table.checkout(VERSION).await.unwrap();
        table.identified_snapshot(false).await.unwrap();
        let requests = server.requests.lock().unwrap().reads.clone();
        assert_eq!(requests[0].1["version"], VERSION);

        server.replace_after(
            0,
            Hosted {
                version: 3,
                ..RECREATED
            },
        );
        let error = table
            .identified_snapshot(false)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("read version 3"), "{error}");
    }

    /// Servers that report no identity, and plans without one, work as before.
    #[rstest]
    #[tokio::test]
    async fn unidentified_tables_are_pinned_by_version_only(
        #[values(Entries::Rows, Entries::Windows)] entries: Entries,
    ) {
        let server = Server::new(Hosted {
            identity: None,
            ..ORIGINAL
        });
        let unidentified = plan(&server.open(), entries).await.unwrap();
        let metadata = metadata(&unidentified).await;
        assert_eq!(metadata[BASE_VERSION_CONFIG_KEY], VERSION.to_string());
        assert!(!metadata.contains_key(BASE_SNAPSHOT_CONFIG_KEY));
        assert_eq!(
            read(&server.open(), &unidentified).await.unwrap().len(),
            ROWS as usize
        );

        let server = Server::new(ORIGINAL);
        let plan = legacy(&plan(&server.open(), entries).await.unwrap()).await;
        server.replace_after(0, RECREATED);
        assert_eq!(read(&server.open(), &plan).await.unwrap()[0], REPLACEMENT);
    }
}
