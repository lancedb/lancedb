# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors
import contextlib
import hashlib
import http.server
import json
import re
import threading

import lancedb
import pyarrow as pa
import pytest
from lancedb.background_loop import LOOP

ARROW_FILE_CONTENT_TYPE = "application/vnd.apache.arrow.file"


def exception_output(e_info: pytest.ExceptionInfo):
    import traceback

    # skip traceback part, since it's not worth checking in tests
    lines = traceback.format_exception_only(e_info.type, e_info.value)
    return "".join(lines).strip()


def parse_in_list(filter_sql: str) -> list[int]:
    """Pull the integers out of a `<col> IN (a, b, c)` predicate.

    Scoped to the parenthesised list so a cast in the SQL adds no phantom values.
    """
    match = re.search(r"\bIN\s*\(([^)]*)\)", filter_sql, re.IGNORECASE)
    assert match is not None, f"expected an IN list, got: {filter_sql}"
    return [int(m) for m in re.findall(r"-?\d+", match.group(1))]


def is_row_id_take(body) -> bool:
    """True when a query body fetches specific rows by row id."""
    return "_rowid" in (body.get("filter") or "")


def is_row_offset_take(body) -> bool:
    """True when a query body fetches specific rows by ``_rowoffset``.

    This is the request shape ``Table.take_offsets`` sends on the remote
    backend, distinct from ``is_row_id_take``'s ``_rowid IN (...)``.
    """
    return "_rowoffset" in (body.get("filter") or "")


def arrow_file_bytes(table: pa.Table) -> bytes:
    """Serialize to the Arrow IPC *file* framing the /query/ route answers with."""
    sink = pa.BufferOutputStream()
    with pa.ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


class MockPermutationServer:
    """A stand-in LanceDB server hosting one table whose ``id`` equals its ``_rowid``.

    Records every ``/query/`` body so tests can assert on the request shapes sent to
    the server, which is the part that has to stay compatible.
    """

    def __init__(
        self, name="remote_data", num_rows=8, vary_scan_order=False, latest_version=1
    ):
        self.name = name
        self.num_rows = num_rows
        self.latest_version = latest_version
        self.version_rows = {1: list(range(num_rows))}
        self.describe_bodies = []
        self.query_bodies = []
        self.count_bodies = []
        # Stand in for a distributed scan that answers in no fixed order.
        self.vary_scan_order = vary_scan_order
        self.scan_calls = 0

    def publish_version(self, version, row_ids):
        """Advance the mock's latest version without changing its schema."""
        self.latest_version = version
        self.version_rows[version] = list(row_ids)

    def _rows_for_version(self, requested_version):
        version = (
            self.latest_version if requested_version is None else requested_version
        )
        return self.version_rows.get(version, self.version_rows[1])

    def __call__(self, request):
        path = request.path
        if path == f"/v1/table/{self.name}/describe/":
            body = self._read_body(request)
            self.describe_bodies.append(body)
            version = (
                self.latest_version if body.get("version") is None else body["version"]
            )
            return self._json(
                request,
                {
                    "version": version,
                    "schema": {
                        "fields": [
                            {"name": "id", "type": {"type": "int64"}, "nullable": False}
                        ]
                    },
                },
            )
        if path == f"/v1/table/{self.name}/get_rte_spec/":
            self._read_body(request)
            # Null spec: this table has no RTE write path.
            return self._json(request, {"rte_spec": None})
        if path == f"/v1/table/{self.name}/count_rows/":
            body = self._read_body(request)
            self.count_bodies.append(body)
            return self._json(request, len(self._rows_for_version(body.get("version"))))
        if path == f"/v1/table/{self.name}/query/":
            return self._query(request, self._read_body(request))

        # Drain first, so an unexpected route cannot desync a keep-alive connection.
        self._read_body(request)
        request.send_response(404)
        request.end_headers()

    @property
    def scans(self):
        """Bodies of the permutation build scan: the row id column, nothing else."""
        return [b for b in self.query_bodies if b.get("columns") == ["_rowid"]]

    @property
    def takes(self):
        """Bodies of the row-id takes the loader fetches batches with.

        Keyed on `_rowid`, not "has a filter": the schema probe also has a predicate.
        """
        return [b for b in self.query_bodies if is_row_id_take(b)]

    @staticmethod
    def _read_body(request):
        content_len = int(request.headers.get("Content-Length") or 0)
        return json.loads(request.rfile.read(content_len)) if content_len else {}

    @staticmethod
    def _json(request, payload):
        request.send_response(200)
        request.send_header("Content-Type", "application/json")
        request.end_headers()
        request.wfile.write(json.dumps(payload).encode())

    @staticmethod
    def _arrow(request, table, headers=None):
        body = arrow_file_bytes(table)
        request.send_response(200)
        for name, value in (headers or {}).items():
            request.send_header(name, value)
        request.send_header("Content-Type", ARROW_FILE_CONTENT_TYPE)
        request.send_header("Content-Length", str(len(body)))
        request.end_headers()
        request.wfile.write(body)

    def _query(self, request, body):
        self.query_bodies.append(body)
        version_rows = self._rows_for_version(body.get("version"))

        if is_row_id_take(body):
            # A row-id take. Answer ascending, so tests prove the client reorders.
            row_ids = sorted(
                row_id
                for row_id in parse_in_list(body["filter"])
                if row_id in version_rows
            )
            return self._arrow(
                request,
                pa.table(
                    {
                        "id": pa.array(row_ids, pa.int64()),
                        "_rowid": pa.array(row_ids, pa.uint64()),
                    }
                ),
            )

        if body.get("columns") == ["_rowid"]:
            # The permutation build scan: row ids and nothing else.
            row_ids = list(version_rows)
            if self.vary_scan_order and self.scan_calls % 2:
                row_ids.reverse()
            self.scan_calls += 1
            return self._arrow(
                request,
                pa.table({"_rowid": pa.array(row_ids, pa.uint64())}),
            )

        if is_row_offset_take(body):
            # A _rowoffset take (2-phase's filtered block reads): this
            # table's rows are never deleted/reordered, so id == _rowoffset
            # for every row, same invariant as id == _rowid above.
            row_offsets = sorted(parse_in_list(body["filter"]))
            columns = body.get("columns") or ["id", "_rowoffset"]
            values = {"id": row_offsets, "_rowoffset": row_offsets}
            return self._arrow(
                request,
                pa.table(
                    {
                        col: pa.array(
                            values[col],
                            pa.uint64() if col == "_rowoffset" else pa.int64(),
                        )
                        for col in columns
                    }
                ),
            )

        if body.get("columns") == ["_rowoffset"] and "IN" in (body.get("filter") or ""):
            # 2-phase's live-offset precompute scan: a user filter over
            # "_rowoffset" alone.  This mock only understands `<col> IN
            # (...)` filters (not arbitrary SQL), and since id == _rowoffset
            # for every row here, reuses parse_in_list regardless of which
            # column the filter actually names.
            row_offsets = sorted(parse_in_list(body["filter"]))
            return self._arrow(
                request, pa.table({"_rowoffset": pa.array(row_offsets, pa.uint64())})
            )

        # The schema probe: filtered to nothing, so it carries schema and no rows.
        return self._arrow(request, pa.table({"id": pa.array([], pa.int64())}))


async def _manifest_commit(table):
    return await table._table._inner._manifest_transaction_id()


class TableServer(MockPermutationServer):
    """A stand-in server that answers from a real embedded table.

    Serves every version of ``table``, honors filters and projections, and returns
    rows in descending offset order, since a remote scan promises no order.
    ``missing`` offsets are left out of every answer.

    Each answer to a query says which snapshot it read, unless
    ``reports_snapshot`` is off. Set ``table`` to another table to act as if this
    one was dropped and created again; ``replace_after`` does so just before the
    server answers a later query.
    """

    def __init__(self, table, missing=(), reports_snapshot=True):
        super().__init__(name=table.name)
        self.table = table
        self.missing = set(missing)
        self.reports_snapshot = reports_snapshot
        self._lock = threading.Lock()
        self._replacement = None

    def replace_after(self, queries, table):
        with self._lock:
            self._replacement = (len(self.query_bodies) + queries, table)

    def _at(self, version):
        table = self.table._pin_current_snapshot()
        if version is not None:
            table.checkout(version)
        return table

    def _snapshot_headers(self, table):
        if not self.reports_snapshot:
            return {}
        version, commit = LOOP.run(_manifest_commit(table))
        digest = hashlib.sha256(f"{version} {commit}".encode()).hexdigest()
        return {
            "x-lancedb-query-version": str(version),
            "x-lancedb-query-snapshot": f"v1:{digest}",
        }

    def __call__(self, request):
        path = request.path
        if path == f"/v1/table/{self.name}/describe/":
            body = self._read_body(request)
            self.describe_bodies.append(body)
            table = self._at(body.get("version"))
            types = {
                pa.int64(): "int64",
                pa.string(): "string",
                pa.float64(): "double",
            }
            fields = [
                {
                    "name": field.name,
                    "type": {"type": types[field.type]},
                    "nullable": field.nullable,
                }
                for field in table.schema
            ]
            return self._json(
                request, {"version": table.version, "schema": {"fields": fields}}
            )
        if path == f"/v1/table/{self.name}/version/list/":
            self._read_body(request)
            versions = [
                {
                    "version": entry["version"],
                    "timestamp_millis": int(entry["timestamp"].timestamp() * 1000),
                }
                for entry in self.table.list_versions()
            ]
            return self._json(request, {"versions": versions})
        if path == f"/v1/table/{self.name}/count_rows/":
            body = self._read_body(request)
            self.count_bodies.append(body)
            table = self._at(body.get("version"))
            return self._json(request, table.count_rows(body.get("predicate")))
        return super().__call__(request)

    def _query(self, request, body):
        with self._lock:
            if self._replacement and len(self.query_bodies) >= self._replacement[0]:
                self.table = self._replacement[1]
                self._replacement = None
            self.query_bodies.append(body)
            table = self._at(body.get("version"))
        columns = body.get("columns") or table.schema.names
        projection = (
            dict(columns)
            if isinstance(columns, dict)
            else {name: name for name in columns}
        )
        query = table.search()
        if body.get("with_row_id"):
            query = query.with_row_id(True)
        if body.get("filter"):
            query = query.where(body["filter"])
        limit = body.get("k")
        rows = (
            query.select({**projection, "server_offset": "_rowoffset"})
            .limit(limit if limit and limit < 2**31 else None)
            .to_arrow()
            .sort_by([("server_offset", "descending")])
        )
        if body.get("with_row_id"):
            projection["_rowid"] = "_rowid"
        if self.missing:
            keep = [o not in self.missing for o in rows["server_offset"].to_pylist()]
            rows = rows.filter(pa.array(keep, pa.bool_()))
        return self._arrow(
            request, rows.select(list(projection)), self._snapshot_headers(table)
        )


def start_server_thread(server, daemon=False) -> threading.Thread:
    """Serve on a thread; a short poll interval lets ``shutdown()`` return promptly."""
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=daemon
    )
    thread.start()
    return thread


def _make_handler(serve):
    class MockLanceDBHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            serve(self)

        def do_POST(self):
            serve(self)

        def log_message(self, *args):
            pass  # keep pytest output readable

    return MockLanceDBHandler


@contextlib.contextmanager
def mock_remote_table(server):
    """Run ``server`` on a local port and yield an open remote table against it.

    Threading: the loader fans out fetch threads a single-threaded server would
    serialize, hiding the prefetch overlap under test.
    """
    with http.server.ThreadingHTTPServer(
        ("127.0.0.1", 0), _make_handler(server)
    ) as srv:
        thread = start_server_thread(srv)
        try:
            db = lancedb.connect(
                "db://dev",
                api_key="fake",
                host_override=f"http://127.0.0.1:{srv.server_address[1]}",
                client_config={"timeout_config": {"connect_timeout": 5}},
            )
            yield db.open_table(server.name)
        finally:
            srv.shutdown()
            thread.join()


def assert_server_safe_row_id_requests(server):
    """Assert the loader fetched rows by row id and bounded everything else.

    `.get`, not `[...]`, so a dropped field reads as the assertion, not a KeyError.
    """
    for body in server.takes:
        # The fetch needs the row id back to restore the requested order.
        assert body.get("with_row_id") is True, body
        assert "_rowid" in body["filter"], body

    # Only the one-off permutation scan may scan the whole table; the schema probe is
    # built once per split per epoch. `k == 0` counts as unbounded: lance reads a zero
    # limit as "no limit".
    def is_unbounded(body):
        if is_row_id_take(body):
            return False
        k = body.get("k")
        return k is None or k == 0 or k > server.num_rows

    unbounded = [b for b in server.query_bodies if is_unbounded(b)]
    assert unbounded == server.scans, (
        f"only the permutation scan may be unbounded, got {unbounded}"
    )
