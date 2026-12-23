# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import contextlib
import http.server
import json

import lancedb
import numpy as np
import pyarrow as pa
import pytest
from lancedb.index import FTS, IvfFlat
from lancedb.namespace import (
    LanceNamespace,
    LanceNamespaceDBConnection,
    _query_to_namespace_request,
)
from lancedb.query import FullTextSearchQuery, Query
from lancedb.table import _requires_local_namespace_execution
from utils import start_server_thread

QUERY = [3.25, 1.5]
SECOND_QUERY = [9.0, 2.0]
SETTINGS = [None, 0, 1, 2, -1]
EXPLICIT_SETTINGS = [0, 1, -1, 4]
BELOW_MINIMUM = "query_parallelism must be >= -1, got -2"
ENTERPRISE_UNSUPPORTED = "Enterprise vector search does not support query_parallelism"


def _data() -> pa.Table:
    vectors = np.array([[i, i % 7] for i in range(256)], dtype=np.float32)
    return pa.table(
        {
            "id": pa.array(range(256), pa.int32()),
            "text": ["dog" if i % 2 else "cat" for i in range(256)],
            "vector": pa.FixedSizeListArray.from_arrays(pa.array(vectors.ravel()), 2),
        }
    )


def _rows(result: pa.Table) -> list[tuple[int, float]]:
    return list(zip(result["id"].to_pylist(), result["_distance"].to_pylist()))


@pytest.fixture
def table(tmp_path):
    table = lancedb.connect(tmp_path).create_table("vectors", _data())
    table.create_index("vector", config=IvfFlat(num_partitions=4))
    return table


@pytest.fixture
def table_async(tmp_path):
    async def open_table():
        db = await lancedb.connect_async(tmp_path)
        table = await db.create_table("vectors", _data())
        await table.create_index("vector", config=IvfFlat(num_partitions=4))
        return table

    return open_table


def test_sync_results_match_default(table):
    def search():
        return table.search(QUERY).nprobes(4).limit(8)

    assert search().to_query_object().query_parallelism is None
    baseline = _rows(search().to_arrow())
    assert len(baseline) == 8
    for setting in SETTINGS:
        query = search().query_parallelism(setting)
        assert query.to_query_object().query_parallelism == setting
        assert _rows(query.to_arrow()) == baseline

    reset = search().query_parallelism(4).query_parallelism(None)
    assert reset.to_query_object().query_parallelism is None
    # NumPy integers are accepted like built-in integers.
    numpy_setting = search().query_parallelism(np.int64(2))
    assert numpy_setting.to_query_object().query_parallelism == 2
    assert _rows(numpy_setting.to_arrow()) == baseline


def test_sync_batch_search_rejects_explicit_setting(table):
    def search():
        return table.search([QUERY, SECOND_QUERY]).nprobes(4).limit(8)

    assert search().to_arrow().num_rows == 16
    for setting in EXPLICIT_SETTINGS:
        with pytest.raises(NotImplementedError, match="batch IVF"):
            search().query_parallelism(setting).to_arrow()


@pytest.mark.parametrize(
    "value,error,match",
    [
        (-2, ValueError, BELOW_MINIMUM),
        (2**31, OverflowError, "query_parallelism"),
        (True, TypeError, "query_parallelism must be an integer or None"),
        (np.bool_(True), TypeError, "query_parallelism must be an integer or None"),
        (1.5, TypeError, "query_parallelism must be an integer or None"),
        (2.0, TypeError, "query_parallelism must be an integer or None"),
        ("1", TypeError, "query_parallelism must be an integer or None"),
        (
            np.timedelta64(1, "s"),
            TypeError,
            "query_parallelism must be an integer or None",
        ),
    ],
)
def test_sync_invalid_values_are_rejected(table, value, error, match):
    with pytest.raises(error, match=match):
        table.search(QUERY).query_parallelism(value)
    hybrid = table.search(query_type="hybrid").vector(QUERY).text("dog")
    with pytest.raises(error, match=match):
        hybrid.query_parallelism(value)


def test_query_object_validates_setting():
    assert Query(vector=QUERY, query_parallelism=-1).query_parallelism == -1
    with pytest.raises(ValueError, match=BELOW_MINIMUM):
        Query(vector=QUERY, query_parallelism=-2)
    with pytest.raises(ValueError, match="query_parallelism must be an integer"):
        Query(vector=QUERY, query_parallelism=True)


def test_sync_hybrid_results_match_default(table):
    table.create_index("text", config=FTS())

    def search():
        return (
            table.search(query_type="hybrid")
            .vector(QUERY)
            .text("dog")
            .nprobes(4)
            .limit(8)
        )

    baseline = search().to_arrow()
    assert baseline.num_rows == 8
    for setting in SETTINGS:
        result = search().query_parallelism(setting).to_arrow()
        assert result["id"].to_pylist() == baseline["id"].to_pylist()

    # The setting reaches the vector leg: the batch IVF plan rejects it.
    batch = (
        table.search(query_type="hybrid")
        .vector([QUERY, SECOND_QUERY])
        .text("dog")
        .limit(8)
    )
    with pytest.raises(NotImplementedError, match="batch IVF"):
        batch.query_parallelism(1).to_arrow()


@pytest.mark.asyncio
async def test_async_results_match_default(table_async):
    table = await table_async()

    def search():
        return table.query().nearest_to(QUERY).nprobes(4).limit(8)

    assert search().to_query_object().query_parallelism is None
    baseline = _rows(await search().to_arrow())
    assert len(baseline) == 8
    for setting in SETTINGS:
        query = search().query_parallelism(setting)
        assert query.to_query_object().query_parallelism == setting
        assert _rows(await query.to_arrow()) == baseline

    reset = search().query_parallelism(4).query_parallelism(None)
    assert reset.to_query_object().query_parallelism is None


@pytest.mark.asyncio
async def test_async_batch_search_rejects_explicit_setting(table_async):
    table = await table_async()

    def search():
        return table.query().nearest_to([QUERY, SECOND_QUERY]).nprobes(4).limit(8)

    assert (await search().to_arrow()).num_rows == 16
    for setting in EXPLICIT_SETTINGS:
        with pytest.raises(NotImplementedError, match="batch IVF"):
            await search().query_parallelism(setting).to_arrow()


@pytest.mark.asyncio
@pytest.mark.parametrize("hybrid", [False, True], ids=["vector", "hybrid"])
async def test_async_roundtrip_and_invalid_values(table_async, hybrid):
    table = await table_async()
    query = table.query().nearest_to(QUERY)
    if hybrid:
        # A setting made before the conversion is kept by the hybrid query.
        query = query.query_parallelism(4).nearest_to_text("dog", columns="text")
        assert query.to_query_object().query_parallelism == 4

    assert query.query_parallelism(2).to_query_object().query_parallelism == 2
    for value, error, match in [
        (-2, ValueError, BELOW_MINIMUM),
        (2**31, OverflowError, "query_parallelism"),
        (True, TypeError, "query_parallelism must be an integer or None"),
        (1.5, TypeError, "query_parallelism must be an integer or None"),
    ]:
        with pytest.raises(error, match=match):
            query.query_parallelism(value)
    # A rejected value leaves the previous setting in place.
    assert query.to_query_object().query_parallelism == 2
    assert query.query_parallelism(None).to_query_object().query_parallelism is None


@pytest.mark.asyncio
async def test_async_hybrid_results_match_default(table_async):
    table = await table_async()
    await table.create_index("text", config=FTS())

    def search(vector=QUERY):
        return (
            table.query()
            .nearest_to(vector)
            .nearest_to_text("dog", columns="text")
            .nprobes(4)
            .limit(8)
        )

    baseline = await search().to_arrow()
    assert baseline.num_rows == 8
    result = await search().query_parallelism(1).to_arrow()
    assert result["id"].to_pylist() == baseline["id"].to_pylist()
    # The setting reaches the vector leg: the batch IVF plan rejects it.
    with pytest.raises(NotImplementedError, match="batch IVF"):
        await search([QUERY, SECOND_QUERY]).query_parallelism(1).to_arrow()


@pytest.mark.parametrize("setting", EXPLICIT_SETTINGS)
def test_namespace_query_table_does_not_carry_setting(setting):
    query = Query(vector=QUERY, query_parallelism=setting)

    # The QueryTable request has no such field, so an explicit setting must run
    # on Embedded storage instead of being dropped by the pushdown.
    assert _requires_local_namespace_execution(query)
    assert not _requires_local_namespace_execution(Query(vector=QUERY))
    with pytest.raises(
        ValueError, match="namespace QueryTable does not support query_parallelism"
    ):
        _query_to_namespace_request(["test"], query)


@contextlib.contextmanager
def _enterprise_server():
    """Serve a mock Enterprise table and record every query request body."""
    bodies = []
    schema = {
        "fields": [
            {"name": "text", "type": {"type": "string"}, "nullable": False},
            {
                "name": "vector",
                "type": {
                    "type": "fixed_size_list",
                    "fields": [
                        {"name": "item", "type": {"type": "float"}, "nullable": True}
                    ],
                    "length": 2,
                },
                "nullable": False,
            },
        ]
    }

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            if self.path == "/v1/table/test/describe/":
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps({"version": 1, "schema": schema}).encode())
            elif self.path == "/v1/table/test/query/":
                bodies.append(json.loads(body))
                result = pa.table(
                    {"id": [1], "_distance": pa.array([0.5], pa.float32())}
                )
                self.send_response(200)
                self.send_header("Content-Type", "application/vnd.apache.arrow.file")
                self.end_headers()
                with pa.ipc.new_file(self.wfile, schema=result.schema) as writer:
                    writer.write_table(result)
            else:
                self.send_response(404)
                self.end_headers()

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        handle = start_server_thread(server)
        try:
            yield f"http://127.0.0.1:{server.server_address[1]}", bodies
        finally:
            server.shutdown()
            handle.join()


def test_enterprise_rejects_explicit_setting_sync():
    with _enterprise_server() as (host, bodies):
        table = lancedb.connect("db://dev", api_key="fake", host_override=host)["test"]

        for setting in EXPLICIT_SETTINGS:
            with pytest.raises(NotImplementedError, match=ENTERPRISE_UNSUPPORTED):
                table.search(QUERY).query_parallelism(setting).to_arrow()
            hybrid = table.search(query_type="hybrid").vector(QUERY).text("dog")
            with pytest.raises(NotImplementedError, match=ENTERPRISE_UNSUPPORTED):
                hybrid.query_parallelism(setting).to_arrow()
        # Nothing was sent, including the full-text side of the hybrid search.
        assert bodies == []

        # Leaving the option unset, or resetting it, keeps Enterprise search working.
        assert table.search(QUERY).to_arrow().num_rows == 1
        reset = table.search(QUERY).query_parallelism(1).query_parallelism(None)
        assert reset.to_arrow().num_rows == 1
        assert len(bodies) == 2
        assert all("query_parallelism" not in body for body in bodies)


@pytest.mark.asyncio
async def test_enterprise_rejects_explicit_setting_async():
    with _enterprise_server() as (host, bodies):
        db = await lancedb.connect_async("db://dev", api_key="fake", host_override=host)
        table = await db.open_table("test")

        for setting in EXPLICIT_SETTINGS:
            query = table.query().nearest_to(QUERY).query_parallelism(setting)
            with pytest.raises(NotImplementedError, match=ENTERPRISE_UNSUPPORTED):
                await query.to_arrow()
            hybrid = query.nearest_to_text("dog", columns="text")
            with pytest.raises(NotImplementedError, match=ENTERPRISE_UNSUPPORTED):
                await hybrid.to_arrow()
        # Setting it after the conversion to a hybrid query is rejected too.
        late = table.query().nearest_to(QUERY).nearest_to_text("dog", columns="text")
        with pytest.raises(NotImplementedError, match=ENTERPRISE_UNSUPPORTED):
            await late.query_parallelism(1).to_arrow()
        assert bodies == []

        assert (await table.query().nearest_to(QUERY).to_arrow()).num_rows == 1
        assert len(bodies) == 1
        assert "query_parallelism" not in bodies[0]


@pytest.mark.parametrize("setting", EXPLICIT_SETTINGS)
def test_sync_namespace_hybrid_keeps_both_legs_on_one_snapshot(tmp_path, setting):
    pytest.importorskip("lance.namespace")
    from lance.namespace import DirectoryNamespace
    from lance_namespace import DescribeTableResponse

    db = lancedb.connect(tmp_path)
    original = db.create_table("t", [{"id": 1, "vector": [0.0, 0.0], "text": "hello"}])
    original.create_index("text", config=FTS())
    backend = DirectoryNamespace(root=str(tmp_path), manifest_enabled="false")
    calls = []

    class Namespace(LanceNamespace):
        def namespace_id(self):
            return f"parallelism:{tmp_path}"

        def describe_table(self, request):
            return DescribeTableResponse(location=str(tmp_path / "t.lance"))

        def query_table(self, request):
            calls.append(request)
            return backend.query_table(request).data

    table = LanceNamespaceDBConnection(
        Namespace(), namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("t")
    assert table.count_rows() == 1
    # The setup count uses the QueryTable fallback; exclude its request
    # from the zero-call check for the Embedded hybrid reads below.
    calls.clear()
    snapshot_version = table.version

    replacement = db.create_table(
        "t",
        [{"id": 2, "vector": [100.0, 100.0], "text": "hello"}],
        mode="overwrite",
    )
    replacement.create_index("text", config=FTS())

    query = (
        table.search(query_type="hybrid")
        .vector([0.0, 0.0])
        .text("hello")
        .query_parallelism(setting)
        .limit(10)
    )
    assert set(query.to_arrow()["id"].to_pylist()) == {1}
    assert set(query.to_batches().read_all()["id"].to_pylist()) == {1}
    assert calls == []

    # Resetting restores standard QueryTable pushdown for both legs.
    # Both legs pin the handle's pre-overwrite snapshot version, so the
    # pushed-down hybrid reads id 1 from that one snapshot.
    reset_result = query.query_parallelism(None).to_arrow()
    assert set(reset_result["id"].to_pylist()) == {1}
    assert len(calls) == 2
    assert all(call.version == snapshot_version for call in calls)


def test_sync_fts_force_local_propagates_to_rust_async_query(tmp_path, monkeypatch):
    db = lancedb.connect(tmp_path)
    table = db.create_table("t", [{"id": 1, "vector": [0.0, 0.0], "text": "hello"}])
    table.create_index("text", config=FTS())

    hybrid = (
        table.search(query_type="hybrid")
        .vector([0.0, 0.0])
        .text("hello")
        .query_parallelism(1)
    )
    hybrid._create_query_builders()
    fts_query = hybrid._fts_query.to_query_object()
    assert fts_query._force_local_namespace is True
    assert _requires_local_namespace_execution(fts_query) is True

    # Resetting leaves the FTS leg eligible for namespace pushdown again.
    hybrid.query_parallelism(None)._create_query_builders()
    reset_fts_query = hybrid._fts_query.to_query_object()
    assert reset_fts_query._force_local_namespace is False
    assert _requires_local_namespace_execution(reset_fts_query) is False

    disabled_calls = 0
    original_query = table._table.query

    def tracked_query(*args, **kwargs):
        q = original_query(*args, **kwargs)
        orig_nearest_to_text = q.nearest_to_text

        def wrapped_nearest_to_text(*n_args, **n_kwargs):
            async_fts = orig_nearest_to_text(*n_args, **n_kwargs)
            inner = async_fts._inner

            class InnerProxy:
                def _disable_namespace_pushdown(self):
                    nonlocal disabled_calls
                    disabled_calls += 1
                    return inner._disable_namespace_pushdown()

                def __getattr__(self, name):
                    return getattr(inner, name)

            monkeypatch.setattr(async_fts, "_inner", InnerProxy())
            return async_fts

        monkeypatch.setattr(q, "nearest_to_text", wrapped_nearest_to_text)
        return q

    monkeypatch.setattr(table._table, "query", tracked_query)
    forced_query = Query(
        full_text_query=FullTextSearchQuery(query="hello", columns=["text"]),
    )
    forced_query._force_local_namespace = True
    async_fts = table._table._sync_query_to_async(forced_query)
    assert async_fts._force_local_namespace is True
    assert disabled_calls == 1
