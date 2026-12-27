# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Tests for LanceDB namespace integration."""

import tempfile
import shutil
import importlib
import re
import importlib.util
import asyncio
import pickle
import warnings
import http.server
import json
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse
from unittest.mock import Mock
import pytest
import builtins
import copy
import pyarrow as pa
import lancedb
from lance_namespace.errors import NamespaceNotEmptyError, TableNotFoundError
from lance_namespace import DeclareTableResponse, DescribeTableResponse
from utils import start_server_thread
from lancedb.listing import AsyncListing, Listing
from lancedb.index import FTS
from lancedb.materialized_view import DEFINITION_FORMAT, DEFINITION_META_KEY
from lancedb.namespace import (
    _MAX_QUERY_K,
    LanceNamespace,
    LanceNamespaceDBConnection,
    _count_via_namespace,
    _normalize_count_table_rows_response,
    _query_to_namespace_request,
)
from lancedb.exceptions import SnapshotVerificationError
from lancedb.query import ColumnOrdering, FullTextSearchQuery, Query
from lancedb.table import AsyncTable, LanceTable


PUSHDOWN_DATA = pa.table(
    {"id": list(range(12)), "text": [f"row-{idx}" for idx in range(12)]}
)


class _RefreshNamespaceWithExpiringOptions(LanceNamespace):
    def __init__(self, root):
        self.root = root

    def namespace_id(self):
        return f"refresh-test:{self.root}"

    def describe_table(self, request):
        from pathlib import Path

        return DescribeTableResponse(
            location=str(Path(self.root) / "t.lance"),
            storage_options={"vended": "fresh", "expires_at_millis": "1"},
        )


class _DeclaredNamespaceWithoutProperties(LanceNamespace):
    root = None

    def __init__(self):
        from lance.namespace import DirectoryNamespace

        self.client = DirectoryNamespace(root=self.root)

    def namespace_id(self):
        return self.client.namespace_id()

    def describe_table(self, request):
        return self.client.describe_table(request)


@pytest.mark.asyncio
@pytest.mark.parametrize("table_id", [["events"], ["analytics", "events"], ["missing"]])
async def test_custom_namespace_table_exists_uses_namespace_api(table_id):
    from threading import get_ident

    threads = []

    class ExistenceNamespace(LanceNamespace):
        def namespace_id(self):
            return "existence-test"

        def table_exists(self, request):
            threads.append(get_ident())
            if request.id == ["missing"]:
                raise TableNotFoundError("Table not found")

        def namespace_exists(self, request):
            threads.append(get_ident())

        def describe_table(self, request):
            raise AssertionError("Custom existence checks must not open tables")

    namespace = ExistenceNamespace()
    db = LanceNamespaceDBConnection(namespace)
    adb = lancedb.AsyncLanceNamespaceDBConnection(namespace)
    assert db.table_exists(table_id) is (table_id != ["missing"])
    threads.clear()
    assert await adb.table_exists(table_id) is (table_id != ["missing"])
    assert await adb.namespace_exists(["analytics"])
    assert len(threads) == 2 and get_ident() not in threads


def test_directory_namespace_exists(tmp_path):
    db = lancedb.connect_namespace("dir", {"root": str(tmp_path)})
    parent = ["existing"]
    child = ["existing", "child"]

    assert db.namespace_exists([]) is True
    assert db.namespace_exists(parent) is False
    assert db.namespace_exists(child) is False

    db.create_namespace(parent)
    assert db.namespace_exists(parent) is True
    assert db.namespace_exists(child) is False
    db.create_namespace(child)
    assert db.namespace_exists(child) is True

    db.drop_namespace(child)
    assert db.namespace_exists(child) is False
    assert db.namespace_exists(parent) is True
    db.drop_namespace(parent)
    assert db.namespace_exists(parent) is False


@pytest.mark.asyncio
async def test_directory_namespace_exists_async(tmp_path):
    db = lancedb.connect_namespace_async("dir", {"root": str(tmp_path)})
    parent = ["existing"]
    child = ["existing", "child"]

    assert await db.namespace_exists([]) is True
    assert await db.namespace_exists(parent) is False
    assert await db.namespace_exists(child) is False

    await db.create_namespace(parent)
    assert await db.namespace_exists(parent) is True
    assert await db.namespace_exists(child) is False
    await db.create_namespace(child)
    assert await db.namespace_exists(child) is True

    await db.drop_namespace(child)
    assert await db.namespace_exists(child) is False
    assert await db.namespace_exists(parent) is True
    await db.drop_namespace(parent)
    assert await db.namespace_exists(parent) is False


def test_table_pickle_rejects_custom_namespace_connection(tmp_path):
    pytest.importorskip("lance")
    from lance.namespace import DirectoryNamespace

    lancedb.connect_namespace("dir", {"root": str(tmp_path)}).create_table(
        "t", [{"id": 1}]
    )

    class UnserializableNamespace(LanceNamespace):
        def __init__(self, root):
            from threading import Lock

            self.client = DirectoryNamespace(root=str(root))
            self.lock = Lock()

        def namespace_id(self):
            return self.client.namespace_id()

        def describe_table(self, request):
            return self.client.describe_table(request)

    db = LanceNamespaceDBConnection(UnserializableNamespace(tmp_path))
    table = db.open_table("t")

    with pytest.raises(TypeError, match="namespace"):
        pickle.dumps(table)


def test_declared_namespace_pickle_keeps_caller_options_after_refresh(tmp_path):
    lancedb.connect(tmp_path).create_table("t", [{"id": 1}])
    db = lancedb.connect_namespace(
        f"{__name__}._RefreshNamespaceWithExpiringOptions", {"root": str(tmp_path)}
    )
    table = db.open_table("t", storage_options={"caller_only": "keep"})

    restored = pickle.loads(pickle.dumps(table))

    for current in (table, restored):
        options = current.latest_storage_options()
        assert options["caller_only"] == "keep"
        assert options["vended"] == "fresh"


@pytest.mark.parametrize("entrypoint", ["create", "open"])
def test_namespace_to_lance_preserves_storage_options_and_refresh(tmp_path, entrypoint):
    pytest.importorskip("lance")
    location = str(tmp_path / "physical.lance")
    namespace_path = ["analytics", "nested"]
    table_id = namespace_path + ["events"]

    class VendingNamespace(LanceNamespace):
        options = {"sdk_vended": "old"}

        def namespace_id(self):
            return f"to-lance-refresh:{location}"

        def declare_table(self, request):
            assert request.model_dump()["id"] == table_id
            return DeclareTableResponse(location=location, storage_options=self.options)

        def describe_table(self, request):
            assert request.model_dump()["id"] == table_id
            return DescribeTableResponse(
                location=location, storage_options=self.options
            )

    namespace = VendingNamespace()
    db = LanceNamespaceDBConnection(
        namespace, storage_options={"block_size": "4096", "client_max_retries": "2"}
    )
    table_options = {"block_size": "8192", "vended": "caller"}
    if entrypoint == "create":
        table = db.create_table(
            "events",
            [{"id": 1}],
            namespace_path=namespace_path,
            storage_options=table_options,
        )
    else:
        lancedb.connect(tmp_path).create_table("physical", [{"id": 1}])
        table = db.open_table(
            "events", namespace_path=namespace_path, storage_options=table_options
        )

    namespace.options = {"vended": "expired", "expires_at_millis": "1"}
    dataset = table.to_lance()
    options = dataset.initial_storage_options
    assert options["block_size"] == "8192"
    assert options["client_max_retries"] == "2"
    assert options["vended"] == "expired"
    assert "sdk_vended" not in options

    namespace.options = {"vended": "refreshed"}
    assert dataset.latest_storage_options()["vended"] == "refreshed"
    assert dataset.to_table()["id"].to_pylist() == [1]


@pytest.mark.asyncio
async def test_managed_namespace_branch_to_lance_preserves_root_and_snapshot(tmp_path):
    """Managed-versioning branch to_lance() resolves snapshots from table root."""
    pytest.importorskip("lance")
    from lance.namespace import DescribeTableRequest

    props = {
        "root": str(tmp_path),
        "manifest_enabled": "true",
        "table_version_tracking_enabled": "true",
    }
    db = lancedb.connect_namespace("dir", props)
    main = db.create_table("items", [{"id": 1}])

    # Diverge main and two branches so all share version 2 with distinct rows,
    # and advance `exp` to version 3 (which does not exist on main).
    exp = main.branches.create("exp")
    exp.add([{"id": 20}, {"id": 21}])  # exp v2: 3 rows
    nested = main.branches.create("team/exp")
    nested.add([{"id": 30}, {"id": 31}, {"id": 32}])  # team/exp v2: 4 rows
    main.add([{"id": 10}])  # main v2: 2 rows
    exp.add([{"id": 22}])  # exp v3: 4 rows (ahead of main v2)

    resp = db.namespace_client().describe_table(
        DescribeTableRequest(id=["items"], version=None)
    )
    assert resp.managed_versioning is True

    # Sync: main v2 vs exp v2 (same version, different rows) vs exp v3 vs nested v2
    main_ds = main.to_lance()
    assert main_ds.version == 2
    assert not main_ds.uri.endswith("/tree/exp")
    assert sorted(main_ds.to_table()["id"].to_pylist()) == [1, 10]

    exp_v2 = db.open_table("items", branch="exp", version=2)
    exp_v2_ds = exp_v2.to_lance()
    assert exp_v2_ds.version == 2
    assert exp_v2_ds.uri.rstrip("/").endswith("/tree/exp")
    assert exp_v2_ds.count_rows() == 3
    assert sorted(exp_v2_ds.to_table()["id"].to_pylist()) == [1, 20, 21]

    exp_v3_ds = exp.to_lance()
    assert exp_v3_ds.version == 3
    assert exp_v3_ds.uri.rstrip("/").endswith("/tree/exp")
    assert exp_v3_ds.count_rows() == 4
    assert sorted(exp_v3_ds.to_table()["id"].to_pylist()) == [1, 20, 21, 22]

    nested_ds = nested.to_lance()
    assert nested_ds.version == 2
    assert nested_ds.uri.rstrip("/").endswith("/tree/team/exp")
    assert nested_ds.count_rows() == 4
    assert sorted(nested_ds.to_table()["id"].to_pylist()) == [1, 30, 31, 32]

    # Async: same assertions via AsyncTable.to_lance()
    async_db = lancedb.connect_namespace_async("dir", props)
    async_main = await async_db.open_table("items")
    async_main_ds = await async_main.to_lance()
    assert async_main_ds.version == 2
    assert sorted(async_main_ds.to_table()["id"].to_pylist()) == [1, 10]

    async_exp_v2 = await async_db.open_table("items", branch="exp", version=2)
    async_exp_v2_ds = await async_exp_v2.to_lance()
    assert async_exp_v2_ds.version == 2
    assert async_exp_v2_ds.uri.rstrip("/").endswith("/tree/exp")
    assert async_exp_v2_ds.count_rows() == 3
    assert sorted(async_exp_v2_ds.to_table()["id"].to_pylist()) == [1, 20, 21]

    async_exp_v3 = await async_db.open_table("items", branch="exp")
    async_exp_v3_ds = await async_exp_v3.to_lance()
    assert async_exp_v3_ds.version == 3
    assert async_exp_v3_ds.uri.rstrip("/").endswith("/tree/exp")
    assert async_exp_v3_ds.count_rows() == 4
    assert sorted(async_exp_v3_ds.to_table()["id"].to_pylist()) == [1, 20, 21, 22]


def test_table_pickle_allows_declared_namespace_without_properties(tmp_path):
    pytest.importorskip("lance")

    lancedb.connect_namespace("dir", {"root": str(tmp_path)}).create_table(
        "t", [{"id": 1}]
    )
    _DeclaredNamespaceWithoutProperties.root = str(tmp_path)
    try:
        impl = f"{__name__}._DeclaredNamespaceWithoutProperties"
        db = LanceNamespaceDBConnection(
            _DeclaredNamespaceWithoutProperties(), namespace_client_impl=impl
        )
        table = db.open_table("t")

        restored = pickle.loads(pickle.dumps(table))

        assert restored.to_arrow()["id"].to_pylist() == [1]
    finally:
        _DeclaredNamespaceWithoutProperties.root = None


class TestNamespaceCreateTableOptions:
    @pytest.mark.parametrize("version", ["legacy", "stable"])
    @pytest.mark.parametrize("empty", [False, True])
    def test_deprecated_storage_version(self, tmp_path, version, empty):
        pytest.importorskip("lance")
        db = lancedb.connect_namespace("dir", {"root": str(tmp_path / "namespace")})
        data = None if empty else [{"id": 1}]
        schema = pa.schema([("id", pa.int64())])
        other_version = "stable" if version == "legacy" else "legacy"
        options = {"new_table_data_storage_version": other_version}
        control = lancedb.connect(tmp_path / "control").create_table(
            "test",
            data=data,
            schema=schema,
            storage_options={"new_table_data_storage_version": version},
        )
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", DeprecationWarning)
            table = db.create_table(
                "test",
                data=data,
                schema=schema,
                storage_options=options,
                data_storage_version=version,
            )

        assert (
            table.to_lance().data_storage_version
            == control.to_lance().data_storage_version
        )
        assert table.to_arrow().to_pylist() == ([] if empty else data)
        assert options == {"new_table_data_storage_version": other_version}
        assert any("data_storage_version" in str(w.message) for w in caught)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("version", ["legacy", "stable"])
    @pytest.mark.parametrize("empty", [False, True])
    async def test_deprecated_storage_version_async(self, tmp_path, version, empty):
        pytest.importorskip("lance")
        root = str(tmp_path / "namespace")
        db = lancedb.connect_namespace_async("dir", {"root": root})
        data = None if empty else [{"id": 1}]
        schema = pa.schema([("id", pa.int64())])
        other_version = "stable" if version == "legacy" else "legacy"
        options = {"new_table_data_storage_version": other_version}
        control = lancedb.connect(tmp_path / "control").create_table(
            "test",
            data=data,
            schema=schema,
            storage_options={"new_table_data_storage_version": version},
        )
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", DeprecationWarning)
            table = await db.create_table(
                "test",
                data=data,
                schema=schema,
                storage_options=options,
                data_storage_version=version,
            )

        reopened = lancedb.connect_namespace("dir", {"root": root}).open_table("test")
        assert (
            reopened.to_lance().data_storage_version
            == control.to_lance().data_storage_version
        )
        assert (await table.to_arrow()).to_pylist() == ([] if empty else data)
        assert options == {"new_table_data_storage_version": other_version}
        assert any("data_storage_version" in str(w.message) for w in caught)

    @pytest.mark.parametrize("enabled", [False, True])
    @pytest.mark.parametrize("empty", [False, True])
    def test_deprecated_manifest_paths(self, tmp_path, enabled, empty):
        db = lancedb.connect_namespace("dir", {"root": str(tmp_path)})
        data = None if empty else [{"id": 1}]
        options = {"new_table_enable_v2_manifest_paths": str(not enabled).lower()}
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", DeprecationWarning)
            table = db.create_table(
                "test",
                data=data,
                schema=pa.schema([("id", pa.int64())]),
                storage_options=options,
                enable_v2_manifest_paths=enabled,
            )

        assert table.uses_v2_manifest_paths() == enabled
        assert table.to_arrow().to_pylist() == ([] if empty else data)
        assert db.open_table("test").uses_v2_manifest_paths() == enabled
        assert options == {
            "new_table_enable_v2_manifest_paths": str(not enabled).lower()
        }
        assert any("enable_v2_manifest_paths" in str(w.message) for w in caught)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("enabled", [False, True])
    @pytest.mark.parametrize("empty", [False, True])
    async def test_deprecated_manifest_paths_async(self, tmp_path, enabled, empty):
        db = lancedb.connect_namespace_async("dir", {"root": str(tmp_path)})
        data = None if empty else [{"id": 1}]
        options = {"new_table_enable_v2_manifest_paths": str(not enabled).lower()}
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", DeprecationWarning)
            table = await db.create_table(
                "test",
                data=data,
                schema=pa.schema([("id", pa.int64())]),
                storage_options=options,
                enable_v2_manifest_paths=enabled,
            )

        assert await table.uses_v2_manifest_paths() == enabled
        assert (await table.to_arrow()).to_pylist() == ([] if empty else data)
        reopened = await db.open_table("test")
        assert await reopened.uses_v2_manifest_paths() == enabled
        assert options == {
            "new_table_enable_v2_manifest_paths": str(not enabled).lower()
        }
        assert any("enable_v2_manifest_paths" in str(w.message) for w in caught)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("impl", ["dir", "lance.namespace.DirectoryNamespace"])
    async def test_connection_options(self, tmp_path, impl):
        pytest.importorskip("lance.namespace")
        options = {
            "new_table_enable_stable_row_ids": "true",
            "new_table_data_storage_version": "2.1",
        }
        root = {"root": str(tmp_path)}
        db = lancedb.connect_namespace(impl, root, storage_options=options)
        adb = lancedb.connect_namespace_async(impl, root, storage_options=options)
        db.create_table("sync", [{"id": 1}])
        await adb.create_table("async", [{"id": 1}])
        db.create_table(
            "override",
            [{"id": 1}],
            storage_options={"new_table_enable_stable_row_ids": "false"},
        )

        for name, stable in [("sync", True), ("async", True), ("override", False)]:
            dataset = db.open_table(name).to_lance()
            assert dataset.has_stable_row_ids is stable
            assert dataset.data_storage_version == "2.1"

        invalid = {"new_table_enable_stable_row_ids": "maybe"}
        with pytest.raises(ValueError, match="enable_stable_row_ids"):
            lancedb.connect_namespace(impl, root, storage_options=invalid)


def _ipc_file(table: pa.Table = PUSHDOWN_DATA) -> bytes:
    sink = pa.BufferOutputStream()
    with pa.ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


class _FakeNativeInner:
    def _is_native(self):
        return True


class _FailingSyncInner:
    name = "hist"

    def __init__(self, branch=None, version=2):
        self._branch = branch
        self._version = version
        self._inner = _FakeNativeInner()

    def current_branch(self):
        return self._branch

    def is_open(self):
        return True

    async def schema(self):
        return PUSHDOWN_DATA.schema

    async def version(self):
        return self._version

    async def checkout(self, version):
        self._version = version

    async def checkout_latest(self):
        self._version = 2

    async def _analyze_plan(self, query, **kwargs):
        return "embedded plan"

    async def to_arrow(self):
        raise RuntimeError("direct table to_arrow should not be used")

    async def _execute_query(self, query, **kwargs):
        raise RuntimeError("local execution reached")


class _FailingAsyncInner:
    def __init__(self, branch=None, version=2):
        self._branch = branch
        self._version = version

    def name(self):
        return "hist"

    def current_branch(self):
        return self._branch

    async def schema(self):
        return PUSHDOWN_DATA.schema

    async def version(self):
        return self._version

    async def checkout(self, version):
        self._version = version

    async def checkout_as_of(self, timestamp):
        self._version = 1

    async def checkout_latest(self):
        self._version = 2

    async def restore(self, version=None):
        self._version = 2

    async def _checkout_current(self):
        return _FailingAsyncInner(branch=self._branch, version=self._version)

    async def count_rows(self, filter=None):
        raise AssertionError("local count_rows should not be used")

    def query(self):
        raise AssertionError("direct async query should not be used")


class _NamespaceClient:
    def __init__(self):
        self.requests = []

    def query_table(self, request):
        self.requests.append(request)
        return _ipc_file()


def _namespace_lance_table(namespace_client: _NamespaceClient) -> LanceTable:
    inner = _FailingSyncInner()
    return LanceTable(
        Mock(),
        inner.name,
        namespace_path=["geneva"],
        namespace_client=namespace_client,
        pushdown_operations={"QueryTable"},
        route_pushdown_to_rust=False,
        _async=inner,
    )


# Snapshot rows keyed by (branch, version). Main v1 holds only id 10 while
# main v2 adds id 20, so a read that drops the pinned version is visible in
# the returned rows, not just in the outgoing request.
_SNAPSHOT_ROWS = {
    (None, 1): [10],
    (None, 2): [10, 20],
    ("exp", 1): [10, 99],
    ("exp", 2): [10, 99, 100],
}
_SNAPSHOT_LATEST = {None: 2, "exp": 2}


class _SnapshotNamespaceClient:
    """Namespace client that honors QueryTable branch/version selectors."""

    def __init__(self):
        self.requests = []

    def query_table(self, request):
        self.requests.append(request)
        branch = request.branch
        version = request.version
        if version is None:
            version = _SNAPSHOT_LATEST[branch]
        ids = list(_SNAPSHOT_ROWS[(branch, version)])
        if request.filter is not None:
            match = re.fullmatch(r"id\s*(>=|<=|>|<|=)\s*(\d+)", request.filter.strip())
            assert match is not None, f"unsupported test filter {request.filter!r}"
            op, value = match.group(1), int(match.group(2))
            ops = {
                ">": lambda x: x > value,
                "<": lambda x: x < value,
                ">=": lambda x: x >= value,
                "<=": lambda x: x <= value,
                "=": lambda x: x == value,
            }
            ids = [i for i in ids if ops[op](i)]
        if request.offset:
            ids = ids[request.offset :]
        if request.k is not None and request.k < 2**31 - 1:
            ids = ids[: request.k]
        return _ipc_file(
            pa.table(
                {
                    "id": pa.array(ids, pa.int64()),
                    "text": pa.array([f"row-{i}" for i in ids]),
                }
            )
        )


class _DenyingNamespaceClient:
    def __init__(self):
        self.requests = []

    def query_table(self, request):
        self.requests.append(request)
        raise PermissionError("namespace denied the query")


def _snapshot_lance_table(client, *, branch=None, checkout_version=None) -> LanceTable:
    inner = _FailingSyncInner(branch=branch)
    table = LanceTable(
        Mock(),
        inner.name,
        namespace_path=["geneva"],
        namespace_client=client,
        pushdown_operations={"QueryTable"},
        route_pushdown_to_rust=False,
        _async=inner,
    )
    table._checkout_version = checkout_version
    return table


def _snapshot_async_table(client, *, branch=None, checkout_version=None) -> AsyncTable:
    return AsyncTable(
        _FailingAsyncInner(branch=branch),
        namespace_path=["geneva"],
        namespace_client=client,
        pushdown_operations={"QueryTable"},
        route_pushdown_to_rust=False,
        checkout_version=checkout_version,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("namespace_path", [[], ["test_ns"]])
async def test_namespace_table_names_defaults_and_limits(tmp_path, namespace_path):
    db = lancedb.connect_namespace("dir", {"root": str(tmp_path)})
    if namespace_path:
        db.create_namespace(namespace_path)
    names = [f"t{idx:03}" for idx in range(12)]
    schema = pa.schema([pa.field("id", pa.int64())])
    for name in names:
        db.create_table(name, schema=schema, namespace_path=namespace_path)

    assert list(db.table_names(namespace_path=namespace_path)) == names
    assert list(db.table_names(limit=None, namespace_path=namespace_path)) == names
    assert list(db.table_names(limit=0, namespace_path=namespace_path)) == []
    assert list(db.table_names(limit=2, namespace_path=namespace_path)) == names[:2]
    assert (
        list(
            db.table_names(page_token=names[1], limit=2, namespace_path=namespace_path)
        )
        == names[2:4]
    )

    adb = lancedb.connect_namespace_async("dir", {"root": str(tmp_path)})
    assert list(await adb.table_names(namespace_path=namespace_path)) == names
    assert (
        list(await adb.table_names(limit=None, namespace_path=namespace_path)) == names
    )
    assert list(await adb.table_names(limit=0, namespace_path=namespace_path)) == []
    assert (
        list(await adb.table_names(limit=2, namespace_path=namespace_path)) == names[:2]
    )
    assert (
        list(
            await adb.table_names(
                page_token=names[1], limit=2, namespace_path=namespace_path
            )
        )
        == names[2:4]
    )


@pytest.fixture
def paginated_rest_namespace():
    names = [f"t{idx:03}" for idx in reversed(range(12))]
    requests = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            url = urlparse(self.path)
            query = parse_qs(url.query)
            requests.append((unquote(url.path), query))
            token = query.get("page_token", [None])[0]
            if token not in {None, "opaque-next"}:
                self.send_error(400, "Unknown page token")
                return
            start = 0 if token is None else 10
            body = {"tables": names[start : start + 10]}
            if start == 0:
                body["page_token"] = "opaque-next"
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(body).encode())

        def log_message(self, *args):
            pass

    with http.server.HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = start_server_thread(server)
        try:
            yield {"uri": f"http://127.0.0.1:{server.server_port}"}, requests
        finally:
            server.shutdown()
            thread.join()


def test_rest_namespace_table_pickle_keeps_live_storage_options(tmp_path):
    from time import time

    local = lancedb.connect(tmp_path)
    local.create_table("t", [{"id": 1}])
    location = str(tmp_path / "t.lance")
    ipc = _ipc_file(pa.table({"id": [42]}))
    seen = []
    current_options = {
        "block_size": "4096",
        "expires_at_millis": str(int(time() * 1000) + 30_000),
    }

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length", "0")))
            path = urlparse(self.path).path
            seen.append(path)
            if path.endswith("/describe"):
                body = json.dumps(
                    {"location": location, "storage_options": current_options}
                ).encode()
                content_type = "application/json"
            elif path.endswith("/query"):
                body = ipc
                content_type = "application/vnd.apache.arrow.file"
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = start_server_thread(server)
        try:
            db = lancedb.connect_namespace(
                "rest",
                {"uri": f"http://127.0.0.1:{server.server_port}"},
                namespace_client_pushdown_operations=["QueryTable"],
            )
            table = db.open_table("t")
            restored = pickle.loads(pickle.dumps(table))

            seen.clear()
            assert restored.search().limit(1).to_list() == [{"id": 42}]
            assert seen == ["/v1/table/t/query"]

            current_options = {
                "block_size": "8192",
                "expires_at_millis": str(int(time() * 1000) + 3_600_000),
            }
            assert table.latest_storage_options()["block_size"] == "8192"
            assert restored.latest_storage_options()["block_size"] == "8192"
        finally:
            server.shutdown()
            thread.join()


def test_rest_namespace_create_empty_refresh_does_not_restore_expired_seed(tmp_path):
    from time import time

    location = str(tmp_path / "t.lance")
    current_options = {
        "vended_seed": "short-lived",
        "expires_at_millis": str(int(time() * 1000) + 30_000),
    }

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length", "0")))
            path = urlparse(self.path).path
            if not (path.endswith("/declare") or path.endswith("/describe")):
                self.send_error(404)
                return
            body = json.dumps(
                {"location": location, "storage_options": current_options}
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = start_server_thread(server)
        try:
            db = lancedb.connect_namespace(
                "rest", {"uri": f"http://127.0.0.1:{server.server_port}"}
            )
            table = db.create_table("t", [{"id": 1}])
            payload = pickle.dumps(table)
            assert b"short-lived" not in payload
            restored = pickle.loads(payload)

            current_options = {}
            assert table.latest_storage_options() == {}
            assert restored.latest_storage_options() == {}
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.parametrize("entrypoint", ["create", "open"])
def test_rest_namespace_pickle_layers_caller_storage_options(tmp_path, entrypoint):
    from time import time

    location = str(tmp_path / "t.lance")
    caller_options = {"caller_option": "kept", "conflict": "caller"}
    vended_options = {
        "vended_1": "old",
        "conflict": "vended",
        "expires_at_millis": str(int(time() * 1000) + 30_000),
    }

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length", "0")))
            path = urlparse(self.path).path
            if path.endswith("/declare") or path.endswith("/describe"):
                body = json.dumps(
                    {"location": location, "storage_options": vended_options}
                ).encode()
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = start_server_thread(server)
        try:
            db = lancedb.connect_namespace(
                "rest",
                {"uri": f"http://127.0.0.1:{server.server_port}"},
            )
            if entrypoint == "create":
                table = db.create_table(
                    "t", [{"id": 1}], storage_options=caller_options
                )
            else:
                db.create_table("t", [{"id": 1}])
                table = db.open_table("t", storage_options=caller_options)
            restored = pickle.loads(pickle.dumps(table))

            for current in (table, restored):
                options = current.latest_storage_options()
                assert options["caller_option"] == "kept"
                assert options["conflict"] == "vended"

            vended_options.update(
                {
                    "vended_2": "new",
                    "conflict": "vended-new",
                    "expires_at_millis": str(int(time() * 1000) + 3_600_000),
                }
            )

            for current in (table, restored):
                options = current.latest_storage_options()
                assert options["caller_option"] == "kept"
                assert options["vended_2"] == "new"
                assert options["conflict"] == "vended-new"
        finally:
            server.shutdown()
            thread.join()


def test_namespace_open_uses_explicit_storage_options_provider(tmp_path):
    from time import time

    from lancedb._lancedb import connect_namespace as connect_namespace_inner
    from lancedb.db import AsyncConnection

    location = str(tmp_path / "t.lance")
    seed_options = {
        "vended_seed": "short-lived",
        "expires_at_millis": str(int(time() * 1000) + 30_000),
    }

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length", "0")))
            path = urlparse(self.path).path
            if not (path.endswith("/declare") or path.endswith("/describe")):
                self.send_error(404)
                return
            result = {"location": location, "storage_options": seed_options}
            body = json.dumps(result).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    class ExplicitClient(LanceNamespace):
        calls = 0

        def namespace_id(self):
            return "explicit-storage-options-provider"

        def describe_table(self, request):
            self.calls += 1
            return DescribeTableResponse(
                location=location,
                storage_options={
                    "explicit_provider": "fresh",
                    "expires_at_millis": str(int(time() * 1000) + 3_600_000),
                },
            )

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = start_server_thread(server)
        try:
            properties = {"uri": f"http://127.0.0.1:{server.server_port}"}
            db = lancedb.connect_namespace("rest", properties)
            db.create_table("t", [{"id": 1}])

            async def check():
                connection = AsyncConnection(
                    connect_namespace_inner("rest", properties)
                )
                client = ExplicitClient()
                table = await connection.open_table("t", namespace_client=client)
                options = await table.latest_storage_options()
                assert client.calls > 0
                assert options["explicit_provider"] == "fresh"

            asyncio.run(check())
        finally:
            server.shutdown()
            thread.join()


def test_namespace_create_without_seed_uses_connection_provider(tmp_path):
    from time import time

    from lancedb._lancedb import connect_namespace as connect_namespace_inner
    from lancedb.db import AsyncConnection

    location = str(tmp_path / "t.lance")
    seed_options = {
        "vended_seed": "short-lived",
        "expires_at_millis": str(int(time() * 1000) + 30_000),
    }

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length", "0")))
            path = urlparse(self.path).path
            result = {"location": location}
            if path.endswith("/describe"):
                result["storage_options"] = seed_options
            elif not path.endswith("/declare"):
                self.send_error(404)
                return
            body = json.dumps(result).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    class ExplicitClient(LanceNamespace):
        calls = 0

        def namespace_id(self):
            return "explicit-storage-options-provider"

        def describe_table(self, request):
            self.calls += 1
            return DescribeTableResponse(
                location=location,
                storage_options={
                    "explicit_provider": "fresh",
                    "expires_at_millis": str(int(time() * 1000) + 3_600_000),
                },
            )

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = start_server_thread(server)
        try:
            properties = {"uri": f"http://127.0.0.1:{server.server_port}"}

            async def check():
                connection = AsyncConnection(
                    connect_namespace_inner("rest", properties)
                )
                client = ExplicitClient()
                table = await connection.create_table(
                    "t", [{"id": 1}], namespace_client=client
                )
                options = await table.latest_storage_options()
                assert client.calls == 0
                assert options["vended_seed"] == "short-lived"

            asyncio.run(check())
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.asyncio
@pytest.mark.parametrize("namespace_path", [[], ["n"]])
async def test_rest_namespace_table_names_collects_pages(
    paginated_rest_namespace, namespace_path
):
    properties, requests = paginated_rest_namespace
    names = [f"t{idx:03}" for idx in range(12)]
    db = lancedb.connect_namespace("rest", properties)
    first = db.list_tables(namespace_path=namespace_path)
    second = db.list_tables(namespace_path=namespace_path, page_token=first.page_token)
    assert len(first.tables) == 10
    assert first.page_token == "opaque-next"
    assert sorted(first.tables + second.tables) == names
    assert second.page_token is None

    assert list(db.table_names(namespace_path=namespace_path)) == names
    assert list(db.table_names(limit=None, namespace_path=namespace_path)) == names
    assert list(db.table_names(limit=11, namespace_path=namespace_path)) == names[:11]
    assert (
        list(db.table_names(page_token="t005", limit=2, namespace_path=namespace_path))
        == names[6:8]
    )

    adb = lancedb.connect_namespace_async("rest", properties)
    assert list(await adb.table_names(namespace_path=namespace_path)) == names
    assert (
        list(await adb.table_names(limit=None, namespace_path=namespace_path)) == names
    )
    assert (
        list(await adb.table_names(limit=11, namespace_path=namespace_path))
        == names[:11]
    )
    assert (
        list(
            await adb.table_names(
                page_token="t005", limit=2, namespace_path=namespace_path
            )
        )
        == names[6:8]
    )

    request_count = len(requests)
    assert list(db.table_names(limit=0, namespace_path=namespace_path)) == []
    assert list(await adb.table_names(limit=0, namespace_path=namespace_path)) == []
    assert len(requests) == request_count
    identifier = "$" if not namespace_path else "n"
    assert all(path == f"/v1/namespace/{identifier}/table/list" for path, _ in requests)


class TestNamespaceConnection:
    """Test namespace-based LanceDB connection using DirectoryNamespace."""

    def setup_method(self):
        """Set up test fixtures."""
        self.temp_dir = tempfile.mkdtemp()

    def teardown_method(self):
        """Clean up test fixtures."""
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_connect_namespace_test(self):
        """Test connecting to LanceDB through DirectoryNamespace."""
        # Connect using DirectoryNamespace
        db = lancedb.connect_namespace("dir", {"root": self.temp_dir})

        # Should be a LanceNamespaceDBConnection
        assert isinstance(db, lancedb.LanceNamespaceDBConnection)

        # Initially no tables in root
        assert len(list(db.table_names())) == 0

    def test_connect_via_connect_helper(self):
        """Connecting via lancedb.connect should delegate to namespace connection."""
        db = lancedb.connect(
            namespace_client_impl="dir",
            namespace_client_properties={"root": self.temp_dir},
        )

        assert isinstance(db, lancedb.LanceNamespaceDBConnection)
        assert len(list(db.table_names())) == 0

    def test_list_materialized_views(self):
        db = lancedb.connect_namespace("dir", {"root": self.temp_dir})
        db.create_table("source", [{"id": 1}])
        # Model a stored view from an enabled build: listing must also work
        # when local creation is disabled in the current build.
        schema = pa.schema(
            [("id", pa.int64())],
            metadata={
                DEFINITION_META_KEY: json.dumps(
                    {"format": DEFINITION_FORMAT, "query": "SELECT id FROM source"}
                ).encode()
            },
        )
        db.create_table("view", schema=schema)

        names = db.list_materialized_views(page_limit=1)
        assert isinstance(names, Listing)
        assert names.num_page_results() == 0
        assert list(names) == ["view"]
        assert names.num_page_results() == 0
        assert names.page_token() is None

    def test_sync_builtin_namespace_uses_rust_without_python_client(self, monkeypatch):
        """Built-in sync namespace connections should not construct or call the
        Python namespace client for normal namespace/table management."""
        namespace_module = importlib.import_module("lancedb.namespace")

        def fail_namespace_connect(*args, **kwargs):
            raise AssertionError("Python namespace client should not be constructed")

        monkeypatch.setattr(
            namespace_module, "namespace_connect", fail_namespace_connect
        )

        db = lancedb.connect_namespace("dir", {"root": self.temp_dir})
        assert isinstance(db, lancedb.LanceNamespaceDBConnection)
        assert db._namespace_client is None
        assert db._route_pushdown_to_rust is True

        db.create_namespace(["test_ns"])
        assert "test_ns" in db.list_namespaces().namespaces

        schema = pa.schema([pa.field("id", pa.int64())])
        db.create_table("root_table", schema=schema)
        assert db.table_exists(["root_table"]) is True
        assert "root_table" in db
        assert db.table_exists(["missing"]) is False
        assert "missing" not in db
        table = db.create_table("test_table", schema=schema, namespace_path=["test_ns"])
        assert table.namespace == ["test_ns"]
        assert db.table_exists(["test_ns", "test_table"]) is True
        assert db.table_exists(["test_ns", "missing"]) is False
        assert "test_table" not in db
        assert list(db) == ["root_table"]
        assert "test_table" in db.table_names(namespace_path=["test_ns"])
        assert "test_table" in db.list_tables(namespace_path=["test_ns"]).tables

        opened = db.open_table("test_table", namespace_path=["test_ns"])
        assert opened.namespace == ["test_ns"]

        db.drop_table("test_table", namespace_path=["test_ns"])
        assert db.table_exists(["test_ns", "test_table"]) is False
        assert db.list_tables(namespace_path=["test_ns"]).tables == []
        db.drop_table("root_table")
        assert "root_table" not in db
        db.drop_namespace(["test_ns"])
        assert "test_ns" not in db.list_namespaces().namespaces

    def test_create_table_through_namespace(self):
        """Test creating a table through namespace."""
        db = lancedb.connect_namespace("dir", {"root": self.temp_dir})

        # Create a child namespace first
        db.create_namespace(["test_ns"])

        # Define schema for empty table
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
                pa.field("text", pa.string()),
            ]
        )

        # Create empty table in child namespace
        table = db.create_table("test_table", schema=schema, namespace_path=["test_ns"])
        assert table is not None
        assert table.name == "test_table"
        assert table.namespace == ["test_ns"]
        assert table.id == "test_ns$test_table"

        # Table should appear in child namespace
        table_names = list(db.table_names(namespace_path=["test_ns"]))
        assert "test_table" in table_names
        assert len(table_names) == 1

        # Verify empty table
        result = table.to_arrow()
        assert len(result) == 0
        assert result.column_names == ["id", "vector", "text"]

    def test_table_to_pandas_blob_lazy_through_namespace(self):
        """Namespace-backed tables should use Lance blob-aware pandas conversion."""
        pytest.importorskip("lance")
        pytest.importorskip("pandas")
        db = lancedb.connect_namespace("dir", {"root": self.temp_dir})
        db.create_namespace(["test_ns"])
        data = pa.table(
            {
                "id": pa.array([1, 2], pa.int64()),
                "blob": pa.array([b"hello", b"world"], pa.large_binary()),
            },
            schema=pa.schema(
                [
                    pa.field("id", pa.int64()),
                    pa.field(
                        "blob",
                        pa.large_binary(),
                        metadata={"lance-encoding:blob": "true"},
                    ),
                ]
            ),
        )

        # Legacy v1 blob columns are only writable at file version <= 2.1.
        table = db.create_table(
            "blob_table",
            data,
            namespace_path=["test_ns"],
            storage_options={"new_table_data_storage_version": "2.1"},
        )
        df = table.to_pandas(blob_mode="lazy").sort_values("id")

        blob = df["blob"].iloc[0]
        assert hasattr(blob, "readall")
        assert blob.readall() == b"hello"

    def test_open_table_through_namespace(self):
        """Test opening an existing table through namespace."""
        db = lancedb.connect_namespace("dir", {"root": self.temp_dir})

        # Create a child namespace first
        db.create_namespace(["test_ns"])

        # Create a table with schema in child namespace
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
            ]
        )
        db.create_table("test_table", schema=schema, namespace_path=["test_ns"])

        # Open the table
        table = db.open_table("test_table", namespace_path=["test_ns"])
        assert table is not None
        assert table.name == "test_table"
        assert table.namespace == ["test_ns"]
        assert table.id == "test_ns$test_table"

        # Verify empty table with correct schema
        result = table.to_arrow()
        assert len(result) == 0
        assert result.column_names == ["id", "vector"]

    def test_drop_table_through_namespace(self):
        """Test dropping a table through namespace."""
        db = lancedb.connect_namespace("dir", {"root": self.temp_dir})

        # Create a child namespace first
        db.create_namespace(["test_ns"])

        # Create tables in child namespace
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
            ]
        )
        db.create_table("table1", schema=schema, namespace_path=["test_ns"])
        db.create_table("table2", schema=schema, namespace_path=["test_ns"])

        # Verify both tables exist in child namespace
        table_names = list(db.table_names(namespace_path=["test_ns"]))
        assert "table1" in table_names
        assert "table2" in table_names
        assert len(table_names) == 2

        # Drop one table
        db.drop_table("table1", namespace_path=["test_ns"])

        # Verify only table2 remains
        table_names = list(db.table_names(namespace_path=["test_ns"]))
        assert "table1" not in table_names
        assert "table2" in table_names
        assert len(table_names) == 1

        # Drop the second table
        db.drop_table("table2", namespace_path=["test_ns"])
        assert len(list(db.table_names(namespace_path=["test_ns"]))) == 0

        # Should not be able to open dropped table
        with pytest.raises(TableNotFoundError):
            db.open_table("table1", namespace_path=["test_ns"])

    def test_create_table_with_schema(self):
        """Test creating a table with explicit schema through namespace."""
        db = lancedb.connect_namespace("dir", {"root": self.temp_dir})

        # Create a child namespace first
        db.create_namespace(["test_ns"])

        # Define schema
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("vector", pa.list_(pa.float32(), 3)),
                pa.field("text", pa.string()),
            ]
        )

        # Create table with schema in child namespace
        table = db.create_table("test_table", schema=schema, namespace_path=["test_ns"])
        assert table is not None
        assert table.namespace == ["test_ns"]

        # Verify schema
        table_schema = table.schema
        assert len(table_schema) == 3
        assert table_schema.field("id").type == pa.int64()
        assert table_schema.field("text").type == pa.string()

    @pytest.mark.parametrize("destination_namespace", ["test_ns", "destination_ns"])
    def test_rename_table(self, destination_namespace):
        """Test that renaming a table preserves its data and namespace registration."""
        db = lancedb.connect_namespace("dir", {"root": self.temp_dir})
        db.create_namespace(["test_ns"])
        if destination_namespace != "test_ns":
            db.create_namespace([destination_namespace])

        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
            ]
        )
        data = pa.Table.from_pylist(
            [{"id": 1, "vector": [1.0, 2.0]}, {"id": 2, "vector": [3.0, 4.0]}],
            schema=schema,
        )
        db.create_table("old_name", data=data, namespace_path=["test_ns"])

        db.rename_table(
            "old_name",
            "new_name",
            cur_namespace_path=["test_ns"],
            new_namespace_path=[destination_namespace],
        )

        reopened = lancedb.connect_namespace("dir", {"root": self.temp_dir})
        assert "old_name" not in reopened.table_names(namespace_path=["test_ns"])
        assert "new_name" in reopened.table_names(
            namespace_path=[destination_namespace]
        )
        with pytest.raises(TableNotFoundError):
            reopened.open_table("old_name", namespace_path=["test_ns"])
        table = reopened.open_table("new_name", namespace_path=[destination_namespace])
        assert table.namespace == [destination_namespace]
        assert table.to_arrow().equals(data)

    def test_rename_table_omitted_vs_explicit_root_destination(self):
        """Omitting new_namespace_path keeps the table in cur_namespace_path,
        while passing [] explicitly moves it to the root namespace."""
        # Default directory namespace: omitted destination stays in child namespace.
        default_root = Path(self.temp_dir) / "default_dir"
        default_root.mkdir(parents=True, exist_ok=True)
        default_db = lancedb.connect_namespace("dir", {"root": str(default_root)})
        default_db.create_namespace(["test_ns"])
        default_db.create_table("src", data=[{"id": 1}], namespace_path=["test_ns"])
        default_db.rename_table("src", "dst", cur_namespace_path=["test_ns"])
        assert default_db.list_tables(namespace_path=["test_ns"]).tables == ["dst"]
        assert default_db.list_tables().tables == []

        # Manifest-only directory namespace: omitted stays in child, [] moves to root.
        manifest_root = Path(self.temp_dir) / "manifest_only"
        manifest_root.mkdir(parents=True, exist_ok=True)
        db = lancedb.connect_namespace(
            "dir",
            {
                "root": str(manifest_root),
                "manifest_enabled": "true",
                "dir_listing_enabled": "false",
            },
        )
        db.create_namespace(["test_ns"])
        db.create_table("src", data=[{"id": 1}], namespace_path=["test_ns"])

        db.rename_table("src", "in_place", cur_namespace_path=["test_ns"])
        assert db.list_tables(namespace_path=["test_ns"]).tables == ["in_place"]
        assert db.list_tables().tables == []

        db.rename_table(
            "in_place",
            "moved_root",
            cur_namespace_path=["test_ns"],
            new_namespace_path=[],
        )
        assert db.list_tables(namespace_path=["test_ns"]).tables == []
        assert db.list_tables().tables == ["moved_root"]
        assert db.open_table("moved_root").count_rows() == 1

    def test_drop_all_tables(self):
        """Test dropping all tables through namespace."""
        db = lancedb.connect_namespace("dir", {"root": self.temp_dir})

        # Create a child namespace first
        db.create_namespace(["test_ns"])

        # Create multiple tables in child namespace
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
            ]
        )
        for i in range(3):
            db.create_table(f"table{i}", schema=schema, namespace_path=["test_ns"])

        # Verify tables exist in child namespace
        assert len(list(db.table_names(namespace_path=["test_ns"]))) == 3

        # Drop all tables in child namespace
        db.drop_all_tables(namespace_path=["test_ns"])

        # Verify all tables are gone from child namespace
        assert len(list(db.table_names(namespace_path=["test_ns"]))) == 0

        # Test that table_names works with keyword-only namespace parameter
        db.create_table("test_table", schema=schema, namespace_path=["test_ns"])
        result = list(db.table_names(namespace_path=["test_ns"]))
        assert "test_table" in result

    def test_table_operations(self):
        """Test various table operations through namespace."""
        db = lancedb.connect_namespace("dir", {"root": self.temp_dir})

        # Create a child namespace first
        db.create_namespace(["test_ns"])

        # Create a table with schema in child namespace
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
                pa.field("text", pa.string()),
            ]
        )
        table = db.create_table("test_table", schema=schema, namespace_path=["test_ns"])

        # Verify empty table was created
        result = table.to_arrow()
        assert len(result) == 0
        assert result.column_names == ["id", "vector", "text"]

        # Test add data to the table
        new_data = [
            {"id": 1, "vector": [1.0, 2.0], "text": "item_1"},
            {"id": 2, "vector": [2.0, 3.0], "text": "item_2"},
        ]
        table.add(new_data)
        result = table.to_arrow()
        assert len(result) == 2

        # Test delete
        table.delete("id = 1")
        result = table.to_arrow()
        assert len(result) == 1
        assert result["id"][0].as_py() == 2

        # Test update
        table.update(where="id = 2", values={"text": "updated"})
        result = table.to_arrow()
        assert result["text"][0].as_py() == "updated"

    def test_storage_options(self):
        """Test passing storage options through namespace connection."""
        # Connect with storage options
        storage_opts = {"test_option": "test_value"}
        db = lancedb.connect_namespace(
            "dir", {"root": self.temp_dir}, storage_options=storage_opts
        )

        # Storage options should be preserved
        assert db.storage_options == storage_opts

        # Create table with additional storage options
        table_opts = {"table_option": "table_value"}
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
            ]
        )
        db.create_table("test_table", schema=schema, storage_options=table_opts)

    def test_namespace_operations(self):
        """Test namespace management operations."""
        db = lancedb.connect_namespace("dir", {"root": self.temp_dir})

        # Initially no namespaces
        assert len(db.list_namespaces().namespaces) == 0

        # Create a namespace
        db.create_namespace(["test_namespace"])

        # Verify namespace exists
        namespaces = db.list_namespaces().namespaces
        assert "test_namespace" in namespaces
        assert len(namespaces) == 1

        # Create table in namespace
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
            ]
        )
        table = db.create_table(
            "test_table", schema=schema, namespace_path=["test_namespace"]
        )
        assert table is not None

        # Verify table exists in namespace
        tables_in_namespace = list(db.table_names(namespace_path=["test_namespace"]))
        assert "test_table" in tables_in_namespace
        assert len(tables_in_namespace) == 1

        # Open table from namespace
        table = db.open_table("test_table", namespace_path=["test_namespace"])
        assert table is not None
        assert table.name == "test_table"

        # Drop table from namespace
        db.drop_table("test_table", namespace_path=["test_namespace"])

        # Verify table no longer exists in namespace
        tables_in_namespace = list(db.table_names(namespace_path=["test_namespace"]))
        assert len(tables_in_namespace) == 0

        # Drop namespace
        db.drop_namespace(["test_namespace"])

        # Verify namespace no longer exists
        namespaces = db.list_namespaces().namespaces
        assert len(namespaces) == 0

    def test_namespace_with_tables_cannot_be_dropped(self):
        """Test that namespaces containing tables cannot be dropped."""
        db = lancedb.connect_namespace("dir", {"root": self.temp_dir})

        # Create namespace and table
        db.create_namespace(["test_namespace"])
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
            ]
        )
        db.create_table("test_table", schema=schema, namespace_path=["test_namespace"])

        # Try to drop namespace with tables - should fail
        with pytest.raises(NamespaceNotEmptyError):
            db.drop_namespace(["test_namespace"])

        # Drop table first
        db.drop_table("test_table", namespace_path=["test_namespace"])

        # Now dropping namespace should work
        db.drop_namespace(["test_namespace"])

    def test_same_table_name_different_namespaces(self):
        db = lancedb.connect_namespace("dir", {"root": self.temp_dir})

        # Create two namespaces
        db.create_namespace(["namespace_a"])
        db.create_namespace(["namespace_b"])

        # Define schema
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
                pa.field("text", pa.string()),
            ]
        )

        # Create table with same name in both namespaces
        table_a = db.create_table(
            "same_name_table", schema=schema, namespace_path=["namespace_a"]
        )
        table_b = db.create_table(
            "same_name_table", schema=schema, namespace_path=["namespace_b"]
        )

        # Add different data to each table
        data_a = [
            {"id": 1, "vector": [1.0, 2.0], "text": "data_from_namespace_a"},
            {"id": 2, "vector": [3.0, 4.0], "text": "also_from_namespace_a"},
        ]
        table_a.add(data_a)

        data_b = [
            {"id": 10, "vector": [10.0, 20.0], "text": "data_from_namespace_b"},
            {"id": 20, "vector": [30.0, 40.0], "text": "also_from_namespace_b"},
            {"id": 30, "vector": [50.0, 60.0], "text": "more_from_namespace_b"},
        ]
        table_b.add(data_b)

        # Verify data in namespace_a table
        opened_table_a = db.open_table(
            "same_name_table", namespace_path=["namespace_a"]
        )
        result_a = opened_table_a.to_arrow().sort_by([("id", "ascending")])
        assert len(result_a) == 2
        assert result_a["id"].to_pylist() == [1, 2]
        assert result_a["text"].to_pylist() == [
            "data_from_namespace_a",
            "also_from_namespace_a",
        ]
        assert result_a["vector"].to_pylist() == [[1.0, 2.0], [3.0, 4.0]]

        # Verify data in namespace_b table
        opened_table_b = db.open_table(
            "same_name_table", namespace_path=["namespace_b"]
        )
        result_b = opened_table_b.to_arrow().sort_by([("id", "ascending")])
        assert len(result_b) == 3
        assert result_b["id"].to_pylist() == [10, 20, 30]
        assert result_b["text"].to_pylist() == [
            "data_from_namespace_b",
            "also_from_namespace_b",
            "more_from_namespace_b",
        ]
        assert result_b["vector"].to_pylist() == [
            [10.0, 20.0],
            [30.0, 40.0],
            [50.0, 60.0],
        ]

        # Verify root namespace doesn't have this table
        root_tables = list(db.table_names())
        assert "same_name_table" not in root_tables

        # Clean up
        db.drop_table("same_name_table", namespace_path=["namespace_a"])
        db.drop_table("same_name_table", namespace_path=["namespace_b"])
        db.drop_namespace(["namespace_a"])
        db.drop_namespace(["namespace_b"])


@pytest.mark.asyncio
class TestAsyncNamespaceConnection:
    """Test async namespace-based LanceDB connection using DirectoryNamespace."""

    def setup_method(self):
        """Set up test fixtures."""
        self.temp_dir = tempfile.mkdtemp()

    def teardown_method(self):
        """Clean up test fixtures."""
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    async def test_connect_namespace_async(self):
        """Test connecting to LanceDB through DirectoryNamespace asynchronously."""
        db = lancedb.connect_namespace_async("dir", {"root": self.temp_dir})

        # Should be an AsyncLanceNamespaceDBConnection
        assert isinstance(db, lancedb.AsyncLanceNamespaceDBConnection)

        # Initially no tables in root
        table_names = await db.table_names()
        assert len(list(table_names)) == 0

    async def test_close(self):
        db = lancedb.connect_namespace_async("dir", {"root": self.temp_dir})
        assert db.is_open()
        assert db.close() is None
        assert not db.is_open()
        assert db.close() is None
        with pytest.raises(RuntimeError, match="Connection is closed"):
            await db.create_table("test", [{"id": 1}])

        async with lancedb.connect_namespace_async(
            "dir", {"root": self.temp_dir}
        ) as db:
            assert db.is_open()
        assert not db.is_open()

    async def test_list_materialized_views(self):
        db = lancedb.connect_namespace_async("dir", {"root": self.temp_dir})
        await db.create_table("source", [{"id": 1}])
        # Model a stored view independently of the local creation feature.
        schema = pa.schema(
            [("id", pa.int64())],
            metadata={
                DEFINITION_META_KEY: json.dumps(
                    {"format": DEFINITION_FORMAT, "query": "SELECT id FROM source"}
                ).encode()
            },
        )
        await db.create_table("view", schema=schema)

        names = db.list_materialized_views(page_limit=1)
        assert isinstance(names, AsyncListing)
        assert names.num_page_results() == 0
        assert [name async for name in names] == ["view"]
        assert names.num_page_results() == 0
        assert names.page_token() is None

    async def test_async_builtin_namespace_uses_rust_without_python_client(
        self, monkeypatch
    ):
        """Built-in async namespace connections should not construct or call the
        Python namespace client for normal namespace/table management."""
        namespace_module = importlib.import_module("lancedb.namespace")

        def fail_namespace_connect(*args, **kwargs):
            raise AssertionError("Python namespace client should not be constructed")

        monkeypatch.setattr(
            namespace_module, "namespace_connect", fail_namespace_connect
        )

        db = lancedb.connect_namespace_async("dir", {"root": self.temp_dir})
        assert isinstance(db, lancedb.AsyncLanceNamespaceDBConnection)
        assert db._namespace_client is None
        assert db._route_pushdown_to_rust is True

        await db.create_namespace(["test_ns"])
        assert "test_ns" in (await db.list_namespaces()).namespaces

        schema = pa.schema([pa.field("id", pa.int64())])
        await db.create_table("root_table", schema=schema)
        assert await db.table_exists(["root_table"]) is True
        assert await db.table_exists(["missing"]) is False
        table = await db.create_table(
            "test_table", schema=schema, namespace_path=["test_ns"]
        )
        assert table._namespace_path == ["test_ns"]
        assert table._namespace_client is None
        assert table._route_pushdown_to_rust is True
        assert await db.table_exists(["test_ns", "test_table"]) is True
        assert await db.table_exists(["test_ns", "missing"]) is False
        assert await db.table_exists(["test_table"]) is False
        assert "test_table" in await db.table_names(namespace_path=["test_ns"])
        assert "test_table" in (await db.list_tables(namespace_path=["test_ns"])).tables

        opened = await db.open_table("test_table", namespace_path=["test_ns"])
        assert opened._namespace_path == ["test_ns"]

        await db.drop_table("test_table", namespace_path=["test_ns"])
        assert await db.table_exists(["test_ns", "test_table"]) is False
        assert (await db.list_tables(namespace_path=["test_ns"])).tables == []
        await db.drop_table("root_table")
        assert await db.table_exists(["root_table"]) is False
        await db.drop_namespace(["test_ns"])
        assert "test_ns" not in (await db.list_namespaces()).namespaces

    async def test_async_namespace_client_is_lazy(self):
        """namespace_client() should still return the backing client on demand."""
        pytest.importorskip("lance")
        from lance.namespace import DirectoryNamespace

        db = lancedb.connect_namespace_async("dir", {"root": self.temp_dir})
        assert db._namespace_client is None

        ns_client = await db.namespace_client()

        assert isinstance(ns_client, DirectoryNamespace)
        namespace_id = ns_client.namespace_id().replace("\\\\", "\\")
        assert str(self.temp_dir) in namespace_id
        assert db._namespace_client is ns_client

    async def test_rename_table_omitted_vs_explicit_root_destination_async(self):
        """Async rename_table keeps omitted destinations in cur_namespace_path
        and moves explicit [] destinations to root."""
        default_root = Path(self.temp_dir) / "async_default_dir"
        default_root.mkdir(parents=True, exist_ok=True)
        default_db = lancedb.connect_namespace_async("dir", {"root": str(default_root)})
        await default_db.create_namespace(["test_ns"])
        await default_db.create_table(
            "src", data=[{"id": 1}], namespace_path=["test_ns"]
        )
        await default_db.rename_table("src", "dst", cur_namespace_path=["test_ns"])
        assert (await default_db.list_tables(namespace_path=["test_ns"])).tables == [
            "dst"
        ]
        assert (await default_db.list_tables()).tables == []

        manifest_root = Path(self.temp_dir) / "async_manifest_only"
        manifest_root.mkdir(parents=True, exist_ok=True)
        db = lancedb.connect_namespace_async(
            "dir",
            {
                "root": str(manifest_root),
                "manifest_enabled": "true",
                "dir_listing_enabled": "false",
            },
        )
        await db.create_namespace(["test_ns"])
        await db.create_table("src", data=[{"id": 1}], namespace_path=["test_ns"])

        await db.rename_table("src", "in_place", cur_namespace_path=["test_ns"])
        assert (await db.list_tables(namespace_path=["test_ns"])).tables == ["in_place"]
        assert (await db.list_tables()).tables == []

        await db.rename_table(
            "in_place",
            "moved_root",
            cur_namespace_path=["test_ns"],
            new_namespace_path=[],
        )
        assert (await db.list_tables(namespace_path=["test_ns"])).tables == []
        assert (await db.list_tables()).tables == ["moved_root"]
        root_table = await db.open_table("moved_root")
        assert await root_table.count_rows() == 1

    # Async connect via namespace helper is not enabled yet.

    async def test_create_table_async(self):
        """Test creating a table asynchronously through namespace."""
        db = lancedb.connect_namespace_async("dir", {"root": self.temp_dir})

        # Create a child namespace first
        await db.create_namespace(["test_ns"])

        # Define schema for empty table
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
                pa.field("text", pa.string()),
            ]
        )

        # Create empty table in child namespace
        table = await db.create_table(
            "test_table", schema=schema, namespace_path=["test_ns"]
        )
        assert table is not None
        assert isinstance(table, lancedb.AsyncTable)

        # Table should appear in child namespace
        table_names = await db.table_names(namespace_path=["test_ns"])
        assert "test_table" in list(table_names)

    async def test_open_table_async(self):
        """Test opening an existing table asynchronously through namespace."""
        db = lancedb.connect_namespace_async("dir", {"root": self.temp_dir})

        # Create a child namespace first
        await db.create_namespace(["test_ns"])

        # Create a table with schema in child namespace
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
            ]
        )
        await db.create_table("test_table", schema=schema, namespace_path=["test_ns"])

        # Open the table
        table = await db.open_table("test_table", namespace_path=["test_ns"])
        assert table is not None
        assert isinstance(table, lancedb.AsyncTable)

        # Test write operation - add data to the table
        test_data = [
            {"id": 1, "vector": [1.0, 2.0]},
            {"id": 2, "vector": [3.0, 4.0]},
            {"id": 3, "vector": [5.0, 6.0]},
        ]
        await table.add(test_data)

        # Test read operation - query the table
        result = await table.to_arrow()
        assert len(result) == 3
        assert result.schema.field("id").type == pa.int64()
        assert result.schema.field("vector").type == pa.list_(pa.float32(), 2)

        # Verify data content
        assert result["id"].to_pylist() == [1, 2, 3]
        assert result["vector"].to_pylist() == [
            [1.0, 2.0],
            [3.0, 4.0],
            [5.0, 6.0],
        ]

        # Test update operation
        await table.update({"id": 20}, where="id = 2")
        result = await table.to_arrow()
        assert result.sort_by([("id", "ascending")])["id"].to_pylist() == [1, 3, 20]

        # Test delete operation
        await table.delete("id = 1")
        result = await table.to_arrow()
        assert len(result) == 2
        assert result.sort_by([("id", "ascending")])["id"].to_pylist() == [3, 20]

    async def test_drop_table_async(self):
        """Test dropping a table asynchronously through namespace."""
        db = lancedb.connect_namespace_async("dir", {"root": self.temp_dir})

        # Create a child namespace first
        await db.create_namespace(["test_ns"])

        # Create tables in child namespace
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
            ]
        )
        await db.create_table("table1", schema=schema, namespace_path=["test_ns"])
        await db.create_table("table2", schema=schema, namespace_path=["test_ns"])

        # Verify both tables exist in child namespace
        table_names = list(await db.table_names(namespace_path=["test_ns"]))
        assert "table1" in table_names
        assert "table2" in table_names
        assert len(table_names) == 2

        # Drop one table
        await db.drop_table("table1", namespace_path=["test_ns"])

        # Verify only table2 remains
        table_names = list(await db.table_names(namespace_path=["test_ns"]))
        assert "table1" not in table_names
        assert "table2" in table_names
        assert len(table_names) == 1

    async def test_namespace_operations_async(self):
        """Test namespace management operations asynchronously."""
        db = lancedb.connect_namespace_async("dir", {"root": self.temp_dir})

        # Initially no namespaces
        namespaces = await db.list_namespaces()
        assert len(namespaces.namespaces) == 0

        # Create a namespace
        await db.create_namespace(["test_namespace"])

        # Verify namespace exists
        namespaces = (await db.list_namespaces()).namespaces
        assert "test_namespace" in namespaces
        assert len(namespaces) == 1

        # Create table in namespace
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
            ]
        )
        table = await db.create_table(
            "test_table", schema=schema, namespace_path=["test_namespace"]
        )
        assert table is not None

        # Verify table exists in namespace
        tables_in_namespace = list(
            await db.table_names(namespace_path=["test_namespace"])
        )
        assert "test_table" in tables_in_namespace
        assert len(tables_in_namespace) == 1

        # Drop table from namespace
        await db.drop_table("test_table", namespace_path=["test_namespace"])

        # Verify table no longer exists in namespace
        tables_in_namespace = list(
            await db.table_names(namespace_path=["test_namespace"])
        )
        assert len(tables_in_namespace) == 0

        # Drop namespace
        await db.drop_namespace(["test_namespace"])

        # Verify namespace no longer exists
        namespaces = (await db.list_namespaces()).namespaces
        assert len(namespaces) == 0

    async def test_drop_all_tables_async(self):
        """Test dropping all tables asynchronously through namespace."""
        db = lancedb.connect_namespace_async("dir", {"root": self.temp_dir})

        # Create a child namespace first
        await db.create_namespace(["test_ns"])

        # Create multiple tables in child namespace
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
            ]
        )
        for i in range(3):
            await db.create_table(
                f"table{i}", schema=schema, namespace_path=["test_ns"]
            )

        # Verify tables exist in child namespace
        table_names = await db.table_names(namespace_path=["test_ns"])
        assert len(list(table_names)) == 3

        # Drop all tables in child namespace
        await db.drop_all_tables(namespace_path=["test_ns"])

        # Verify all tables are gone from child namespace
        table_names = await db.table_names(namespace_path=["test_ns"])
        assert len(list(table_names)) == 0


class TestPushdownOperations:
    """Test pushdown operations on namespace connections."""

    def setup_method(self):
        """Set up test fixtures."""
        self.temp_dir = tempfile.mkdtemp()

    def teardown_method(self):
        """Clean up test fixtures."""
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_query_table_pushdown_stored(self):
        """Test that QueryTable pushdown is stored on sync connection."""
        db = lancedb.connect_namespace(
            "dir",
            {"root": self.temp_dir},
            namespace_client_pushdown_operations=["QueryTable"],
        )
        assert "QueryTable" in db._namespace_client_pushdown_operations

    def test_create_table_pushdown_stored(self):
        """Test that CreateTable pushdown is stored on sync connection."""
        db = lancedb.connect_namespace(
            "dir",
            {"root": self.temp_dir},
            namespace_client_pushdown_operations=["CreateTable"],
        )
        assert "CreateTable" in db._namespace_client_pushdown_operations

    def test_both_pushdowns_stored(self):
        """Test that both pushdown operations can be set together."""
        db = lancedb.connect_namespace(
            "dir",
            {"root": self.temp_dir},
            namespace_client_pushdown_operations=["QueryTable", "CreateTable"],
        )
        assert "QueryTable" in db._namespace_client_pushdown_operations
        assert "CreateTable" in db._namespace_client_pushdown_operations

    def test_pushdown_defaults_to_empty(self):
        """Test that pushdown operations default to empty."""
        db = lancedb.connect_namespace("dir", {"root": self.temp_dir})
        assert len(db._namespace_client_pushdown_operations) == 0

    def test_route_pushdown_to_rust_for_native_rest(self):
        """A natively-built rest connection must defer QueryTable pushdown to
        Rust so reads carry the x-lancedb-min-timestamp read-freshness header."""
        db = lancedb.connect_namespace(
            "rest",
            {"uri": "http://127.0.0.1:12345"},
            namespace_client_pushdown_operations=["QueryTable"],
        )
        assert db._route_pushdown_to_rust is True

    def test_route_pushdown_to_rust_for_native_dir(self):
        """The sync dir connection is natively built and defers QueryTable
        pushdown to Rust."""
        db = lancedb.connect_namespace("dir", {"root": self.temp_dir})
        assert db._route_pushdown_to_rust is True

    def test_async_route_pushdown_to_rust_for_native_rest(self):
        """The async connection must not silently bypass the read-freshness fix:
        a natively-built rest connection defers pushdown to Rust (regression test
        for the async path omitting the freshness header)."""
        db = lancedb.connect_namespace_async(
            "rest",
            {"uri": "http://127.0.0.1:12345"},
            namespace_client_pushdown_operations=["QueryTable"],
        )
        assert db._route_pushdown_to_rust is True

    def test_async_route_pushdown_to_rust_for_native_dir(self):
        """The async dir connection is natively built and defers QueryTable
        pushdown to Rust."""
        db = lancedb.connect_namespace_async("dir", {"root": self.temp_dir})
        assert db._route_pushdown_to_rust is True

    @pytest.mark.parametrize("as_pandas", [False, True], ids=["arrow", "pandas"])
    def test_lance_table_query_pushdown(self, as_pandas):
        if as_pandas:
            pytest.importorskip("pandas")
        namespace_client = _NamespaceClient()
        table = _namespace_lance_table(namespace_client)

        if as_pandas:
            assert table.to_pandas()["id"].tolist() == list(range(12))
        else:
            assert table.to_arrow().equals(PUSHDOWN_DATA)
        assert len(namespace_client.requests) == 1
        assert [request.id for request in namespace_client.requests] == [
            ["geneva", "hist"]
        ]
        # Unlimited reads cap k at i32::MAX (the namespace query_table `k`
        # field is i32); sys.maxsize would overflow the Rust binding.
        assert [request.k for request in namespace_client.requests] == [_MAX_QUERY_K]
        assert all(r.k <= 2**31 - 1 for r in namespace_client.requests)

    @pytest.mark.parametrize(
        "query_kwargs",
        [
            {"approx_mode": "fast"},
            {"search_effort": 0.75},
            {"approx_mode": "fast", "search_effort": 0.75},
        ],
        ids=["approx_mode", "search_effort", "both"],
    )
    def test_lance_table_local_only_options_are_not_pushed_down(self, query_kwargs):
        namespace_client = _NamespaceClient()
        table = _namespace_lance_table(namespace_client)

        # The QueryTable request cannot carry these options, so the query has to
        # run locally rather than silently ignore them.
        with pytest.raises(RuntimeError, match="local execution reached"):
            table._execute_query(Query(vector=[1.0, 2.0], **query_kwargs))
        assert namespace_client.requests == []

    def test_probe_fields_pass_through_independently(self):
        request = _query_to_namespace_request(
            ["geneva", "hist"],
            Query(
                vector=[1.0, 2.0],
                nprobes=20,
                minimum_nprobes=3,
                maximum_nprobes=10,
            ),
        )

        assert request.nprobes == 20
        assert request.minimum_nprobes == 3
        assert request.maximum_nprobes == 10

        request = _query_to_namespace_request(
            ["geneva", "hist"],
            Query(vector=[1.0, 2.0], nprobes=5, maximum_nprobes=0),
        )
        assert request.nprobes == 5
        assert request.maximum_nprobes == 0
        assert request.to_dict()["maximum_nprobes"] == 0

    def test_lance_table_order_by_is_not_pushed_down(self, tmp_path):
        namespace_client = _NamespaceClient()
        db = lancedb.connect(str(tmp_path / "db"))
        table = db.create_table("hist", data=[{"id": 3}, {"id": 1}, {"id": 2}])
        table._namespace_path = ["geneva"]
        table._namespace_client = namespace_client
        table._pushdown_operations = {"QueryTable"}
        table._route_pushdown_to_rust = False

        result = table._execute_query(
            Query(limit=1, order_by=[ColumnOrdering(column_name="id")])
        ).read_all()

        # Pushing this query down would drop order_by and return id 3.
        assert result.column("id").to_pylist() == [1]
        assert namespace_client.requests == []

    def test_lance_table_scan_in_order_is_not_pushed_down(self, tmp_path):
        namespace_client = _NamespaceClient()
        db = lancedb.connect(str(tmp_path / "db"))
        table = db.create_table("hist", data=[{"id": 3}, {"id": 1}])
        table.add([{"id": 2}])
        table._namespace_path = ["geneva"]
        table._namespace_client = namespace_client
        table._pushdown_operations = {"QueryTable"}
        table._route_pushdown_to_rust = False

        result = table._execute_query(
            Query(
                limit=2,
                filter="id >= 1",
                columns=["id"],
                scan_in_order=True,
            )
        ).read_all()

        # The namespace request has no scan-order field. Local execution keeps
        # membership order, projection and limit; a dropped order or a sort
        # would return [1, 3] or [1, 2].
        assert result.column("id").to_pylist() == [3, 1]
        assert namespace_client.requests == []

    @pytest.mark.parametrize(
        "bound_kwargs",
        [
            {"io_buffer_size": 1024 * 1024},
            {"batch_readahead": 1},
            {"fragment_readahead": 1},
            {"batch_size_bytes": 4096},
        ],
    )
    def test_lance_table_scan_memory_bounds_are_not_pushed_down(
        self, tmp_path, bound_kwargs
    ):
        namespace_client = _NamespaceClient()
        db = lancedb.connect(str(tmp_path / "db"))
        table = db.create_table("hist", data=[{"id": 3}, {"id": 1}, {"id": 2}])
        table._namespace_path = ["geneva"]
        table._namespace_client = namespace_client
        table._pushdown_operations = {"QueryTable"}
        table._route_pushdown_to_rust = False

        result = table._execute_query(
            Query(limit=3, columns=["id"], **bound_kwargs)
        ).read_all()

        assert sorted(result.column("id").to_pylist()) == [1, 2, 3]
        assert namespace_client.requests == []

    @pytest.mark.parametrize("branch", [None, "feat"])
    def test_pyarrow_adapter_readahead_preserves_namespace_pushdown(
        self, tmp_path, branch
    ):
        from lancedb.integrations.pyarrow import PyarrowDatasetAdapter

        namespace_client = _NamespaceClient()
        db = lancedb.connect(str(tmp_path / "db"))
        table = db.create_table("hist", data=[{"id": 99}])
        if branch is not None:
            table.branches.create(branch)
            table = db.open_table("hist", branch=branch)
            assert table.current_branch() == branch
        table._namespace_path = ["geneva"]
        table._namespace_client = namespace_client
        table._pushdown_operations = {"QueryTable"}
        table._route_pushdown_to_rust = False

        adapter = PyarrowDatasetAdapter(table)
        result = adapter.to_table(batch_readahead=1, fragment_readahead=1)

        assert result.equals(PUSHDOWN_DATA)
        assert len(namespace_client.requests) == 1

    def test_lance_table_row_addresses_use_embedded_scan(self, tmp_path):
        namespace_client = _NamespaceClient()
        db = lancedb.connect(tmp_path)
        table = db.create_table("hist", data=[{"id": 1}])
        table._namespace_client = namespace_client
        table._pushdown_operations = {"QueryTable"}
        table._route_pushdown_to_rust = False

        result = table.search().with_row_address().to_arrow()
        assert result.to_pylist() == [{"id": 1, "_rowaddr": 0}]
        assert namespace_client.requests == []

    @pytest.mark.parametrize("empty_projection", [[], {}])
    def test_lance_table_empty_projection_is_not_pushed_down(
        self, tmp_path, empty_projection
    ):
        namespace_client = _NamespaceClient()
        db = lancedb.connect(str(tmp_path / "db"))
        table = db.create_table(
            "hist", data=[{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
        )
        table._namespace_path = ["geneva"]
        table._namespace_client = namespace_client
        table._pushdown_operations = {"QueryTable"}
        table._route_pushdown_to_rust = False

        query = table.search().select(empty_projection)
        assert query.output_schema() == pa.schema([])

        arrow_result = query.to_arrow()
        assert arrow_result.schema == pa.schema([])
        assert arrow_result.num_rows == 2

        with query.to_batches() as reader:
            batched_result = reader.read_all()
        assert batched_result.schema == pa.schema([])
        assert batched_result.num_rows == 2
        assert namespace_client.requests == []

    def test_native_namespace_row_addresses_use_embedded_scan(self, tmp_path):
        db = lancedb.connect_namespace(
            "dir",
            {"root": str(tmp_path)},
            namespace_client_pushdown_operations=["QueryTable"],
        )
        table = db.create_table("hist", data=[{"id": 1}])

        assert table._route_pushdown_to_rust
        result = table.search().with_row_address().to_arrow()
        assert result.to_pylist() == [{"id": 1, "_rowaddr": 0}]


@pytest.mark.asyncio
class TestAsyncPushdownOperations:
    """Test pushdown operations on async namespace connections."""

    def setup_method(self):
        """Set up test fixtures."""
        self.temp_dir = tempfile.mkdtemp()

    def teardown_method(self):
        """Clean up test fixtures."""
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    async def test_async_query_table_pushdown_stored(self):
        """Test that QueryTable pushdown is stored on async connection."""
        db = lancedb.connect_namespace_async(
            "dir",
            {"root": self.temp_dir},
            namespace_client_pushdown_operations=["QueryTable"],
        )
        assert "QueryTable" in db._namespace_client_pushdown_operations

    async def test_async_create_table_pushdown_stored(self):
        """Test that CreateTable pushdown is stored on async connection."""
        db = lancedb.connect_namespace_async(
            "dir",
            {"root": self.temp_dir},
            namespace_client_pushdown_operations=["CreateTable"],
        )
        assert "CreateTable" in db._namespace_client_pushdown_operations

    async def test_async_pushdown_defaults_to_empty(self):
        """Test that pushdown operations default to empty on async connection."""
        db = lancedb.connect_namespace_async("dir", {"root": self.temp_dir})
        assert len(db._namespace_client_pushdown_operations) == 0

    @pytest.mark.parametrize("as_pandas", [False, True], ids=["arrow", "pandas"])
    async def test_async_table_query_pushdown(self, as_pandas):
        if as_pandas:
            pytest.importorskip("pandas")
        namespace_client = _NamespaceClient()

        table = AsyncTable(
            _FailingAsyncInner(),
            namespace_path=["geneva"],
            namespace_client=namespace_client,
            pushdown_operations={"QueryTable"},
        )

        if as_pandas:
            assert (await table.to_pandas())["id"].tolist() == list(range(12))
        else:
            assert (await table.to_arrow()).equals(PUSHDOWN_DATA)
        assert len(namespace_client.requests) == 1
        assert [request.id for request in namespace_client.requests] == [
            ["geneva", "hist"]
        ]
        # Unlimited reads cap k at i32::MAX (the namespace query_table `k`
        # field is i32); sys.maxsize would overflow the Rust binding.
        assert [request.k for request in namespace_client.requests] == [_MAX_QUERY_K]
        assert all(r.k <= 2**31 - 1 for r in namespace_client.requests)

    async def test_async_table_order_by_is_not_pushed_down(self, tmp_path):
        namespace_client = _NamespaceClient()
        db = await lancedb.connect_async(str(tmp_path / "db"))
        table = await db.create_table("hist", data=[{"id": 3}, {"id": 1}, {"id": 2}])
        table._namespace_path = ["geneva"]
        table._namespace_client = namespace_client
        table._pushdown_operations = {"QueryTable"}
        table._route_pushdown_to_rust = False

        result = await table._execute_query(
            Query(limit=1, order_by=[ColumnOrdering(column_name="id")])
        )

        # Pushing this query down would drop order_by and return id 3.
        batches = await result.read_all()
        assert pa.Table.from_batches(batches).column("id").to_pylist() == [1]
        assert namespace_client.requests == []

    async def test_async_table_scan_in_order_is_not_pushed_down(self, tmp_path):
        namespace_client = _NamespaceClient()
        db = await lancedb.connect_async(str(tmp_path / "db"))
        table = await db.create_table("hist", data=[{"id": 3}, {"id": 1}])
        await table.add([{"id": 2}])
        table._namespace_path = ["geneva"]
        table._namespace_client = namespace_client
        table._pushdown_operations = {"QueryTable"}
        table._route_pushdown_to_rust = False

        result = await table._execute_query(
            Query(
                limit=2,
                filter="id >= 1",
                columns=["id"],
                scan_in_order=True,
            )
        )

        batches = await result.read_all()
        assert pa.Table.from_batches(batches).column("id").to_pylist() == [3, 1]
        assert namespace_client.requests == []

    @pytest.mark.parametrize(
        "bound_kwargs",
        [
            {"io_buffer_size": 1024 * 1024},
            {"batch_readahead": 1},
            {"fragment_readahead": 1},
            {"batch_size_bytes": 4096},
        ],
    )
    async def test_async_table_scan_memory_bounds_are_not_pushed_down(
        self, tmp_path, bound_kwargs
    ):
        namespace_client = _NamespaceClient()
        db = await lancedb.connect_async(str(tmp_path / "db"))
        table = await db.create_table("hist", data=[{"id": 3}, {"id": 1}, {"id": 2}])
        table._namespace_path = ["geneva"]
        table._namespace_client = namespace_client
        table._pushdown_operations = {"QueryTable"}
        table._route_pushdown_to_rust = False

        result = await table._execute_query(
            Query(limit=3, columns=["id"], **bound_kwargs)
        )

        batches = await result.read_all()
        assert sorted(pa.Table.from_batches(batches).column("id").to_pylist()) == [
            1,
            2,
            3,
        ]
        assert namespace_client.requests == []

    async def test_async_table_row_addresses_use_embedded_scan(self, tmp_path):
        namespace_client = _NamespaceClient()
        db = await lancedb.connect_async(tmp_path)
        table = await db.create_table("hist", data=[{"id": 1}])
        table._namespace_client = namespace_client
        table._pushdown_operations = {"QueryTable"}
        table._route_pushdown_to_rust = False

        result = await table._execute_arrow(Query(with_row_address=True))
        assert result.to_pylist() == [{"id": 1, "_rowaddr": 0}]
        assert namespace_client.requests == []

    @pytest.mark.parametrize("empty_projection", [[], {}])
    async def test_async_table_empty_projection_is_not_pushed_down(
        self, tmp_path, empty_projection
    ):
        namespace_client = _NamespaceClient()
        db = await lancedb.connect_async(str(tmp_path / "db"))
        table = await db.create_table(
            "hist", data=[{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
        )
        table._namespace_path = ["geneva"]
        table._namespace_client = namespace_client
        table._pushdown_operations = {"QueryTable"}
        table._route_pushdown_to_rust = False

        arrow_result = await table._execute_arrow(Query(columns=empty_projection))
        assert arrow_result.schema == pa.schema([])
        assert arrow_result.num_rows == 2

        reader = await table._execute_query(Query(columns=empty_projection))
        batches = await reader.read_all()
        assert reader.schema == pa.schema([])
        batched_result = pa.Table.from_batches(batches, schema=reader.schema)
        assert batched_result.schema == pa.schema([])
        assert batched_result.num_rows == 2
        assert namespace_client.requests == []

    @pytest.mark.parametrize(
        "query_kwargs",
        [
            {"approx_mode": "fast"},
            {"search_effort": 0.75},
            {"approx_mode": "fast", "search_effort": 0.75},
        ],
        ids=["approx_mode", "search_effort", "both"],
    )
    async def test_async_table_local_only_options_are_not_pushed_down(
        self, query_kwargs
    ):
        namespace_client = _NamespaceClient()

        table = AsyncTable(
            _FailingAsyncInner(),
            namespace_path=["geneva"],
            namespace_client=namespace_client,
            pushdown_operations={"QueryTable"},
        )

        with pytest.raises(AssertionError, match="direct async query"):
            await table._execute_query(Query(vector=[1.0, 2.0], **query_kwargs))
        assert namespace_client.requests == []


@pytest.mark.parametrize("as_pandas", [False, True], ids=["arrow", "pandas"])
def test_local_table_to_arrow_and_to_pandas_are_unchanged(tmp_path, as_pandas):
    if as_pandas:
        pytest.importorskip("pandas")
    db = lancedb.connect(str(tmp_path / "db"))
    table = db.create_table(
        "local",
        data=[
            {"id": 1, "vector": [1.0, 2.0]},
            {"id": 2, "vector": [3.0, 4.0]},
        ],
    )

    if as_pandas:
        assert table.to_pandas()["id"].tolist() == [1, 2]
    else:
        assert table.to_arrow().column("id").to_pylist() == [1, 2]


@pytest.mark.parametrize("effort", [0.0, 0.5, 1.0])
def test_namespace_request_rejects_search_effort(effort):
    from lancedb.query import Query

    with pytest.raises(
        ValueError, match="namespace QueryTable does not support search_effort"
    ):
        _query_to_namespace_request(
            ["test"], Query(vector=[1.0, 0.0], search_effort=effort)
        )


class AttributeAccessNamespace(LanceNamespace):
    """A Python namespace that reads request fields as attributes.

    Python implementations such as ``lance_namespace_impls.glue.GlueNamespace``
    read requests like pydantic models (``request.id``), and expect omitted
    optional fields to be ``None``. This fake records what it read and then
    delegates to ``DirectoryNamespace`` so the test runs locally.
    """

    def __init__(self, root: str):
        from lance.namespace import DirectoryNamespace

        self._inner = DirectoryNamespace(root=root)
        self.seen = {}

    def namespace_id(self) -> str:
        return f"AttributeAccessNamespace[{self._inner.namespace_id()}]"

    def list_tables(self, request):
        self.seen["list_tables"] = request
        _ = request.id
        _ = request.page_token
        return self._inner.list_tables(request)

    def describe_table(self, request):
        self.seen["describe_table"] = request
        _ = request.id
        # Optional field omitted by the Rust side; must read as None.
        assert request.load_detailed_metadata is None
        return self._inner.describe_table(request)


class TestQueryTableBranchVersionSelectors:
    """Branch and pinned-version handles push down with their selectors.

    Each case asserts both the outgoing QueryTable selectors and the rows
    returned, so dropping either selector fails the test.
    """

    @pytest.mark.parametrize(
        ("branch", "checkout_version", "expected_ids"),
        [
            (None, None, [10, 20]),
            ("exp", None, [10, 99, 100]),
            ("exp", 1, [10, 99]),
            (None, 1, [10]),
        ],
    )
    def test_sync_search_carries_selectors(
        self, branch, checkout_version, expected_ids
    ):
        client = _SnapshotNamespaceClient()
        table = _snapshot_lance_table(
            client, branch=branch, checkout_version=checkout_version
        )

        result = table.search().to_arrow()

        assert result.column("id").to_pylist() == expected_ids
        assert len(client.requests) == 1
        assert client.requests[0].branch == branch
        assert client.requests[0].version == checkout_version

    @pytest.mark.parametrize(
        ("branch", "checkout_version", "expected_ids"),
        [
            (None, None, [10, 20]),
            ("exp", None, [10, 99, 100]),
            ("exp", 1, [10, 99]),
            (None, 1, [10]),
        ],
    )
    def test_sync_to_arrow_carries_selectors(
        self, branch, checkout_version, expected_ids
    ):
        client = _SnapshotNamespaceClient()
        table = _snapshot_lance_table(
            client, branch=branch, checkout_version=checkout_version
        )

        result = table.to_arrow()

        assert result.column("id").to_pylist() == expected_ids
        assert len(client.requests) == 1
        assert client.requests[0].branch == branch
        assert client.requests[0].version == checkout_version

    def test_sync_checkout_then_checkout_latest(self):
        client = _SnapshotNamespaceClient()
        table = _snapshot_lance_table(client)

        table.checkout(1)
        assert table.to_arrow().column("id").to_pylist() == [10]
        assert client.requests[-1].version == 1

        table.checkout_latest()
        assert table.to_arrow().column("id").to_pylist() == [10, 20]
        assert client.requests[-1].version is None

    def test_sync_count_rows_carries_selectors(self):
        client = _SnapshotNamespaceClient()
        table = _snapshot_lance_table(client, branch="exp", checkout_version=1)

        assert table.count_rows() == 2
        assert table.count_rows("id > 50") == 1
        assert [r.branch for r in client.requests] == ["exp", "exp"]
        assert [r.version for r in client.requests] == [1, 1]
        assert client.requests[1].filter == "id > 50"

    def test_sync_head_carries_selectors(self):
        client = _SnapshotNamespaceClient()
        table = _snapshot_lance_table(client, branch="exp")

        assert table.head(2).column("id").to_pylist() == [10, 99]
        assert client.requests[0].branch == "exp"
        assert client.requests[0].version is None
        assert client.requests[0].k == 2

    def test_sync_namespace_error_propagates(self):
        client = _DenyingNamespaceClient()
        table = _snapshot_lance_table(client, branch="exp", checkout_version=1)

        # The Embedded fallback would raise RuntimeError from the fake
        # inner; a namespace denial must surface as-is instead.
        with pytest.raises(PermissionError, match="namespace denied"):
            table.to_arrow()
        assert len(client.requests) == 1

    def test_sync_analyze_plan_fails_clearly_on_branch(self):
        client = _SnapshotNamespaceClient()
        table = _snapshot_lance_table(client, branch="exp")

        with pytest.raises(ValueError, match="analyze_plan"):
            table.search().analyze_plan()
        assert client.requests == []

    def test_sync_analyze_plan_fails_clearly_when_pinned(self):
        client = _SnapshotNamespaceClient()
        table = _snapshot_lance_table(client, checkout_version=1)

        with pytest.raises(ValueError, match="analyze_plan"):
            table.search().analyze_plan()

    def test_sync_analyze_plan_allowed_on_live_main(self):
        client = _SnapshotNamespaceClient()
        table = _snapshot_lance_table(client)

        assert table.search().analyze_plan() == "embedded plan"

    def test_sync_use_rte_query_stays_embedded(self):
        client = _SnapshotNamespaceClient()
        table = _snapshot_lance_table(client, branch="exp")

        query = table.search().to_query_object()
        query.use_rte = True
        with pytest.raises(RuntimeError, match="local execution reached"):
            table._execute_query(query)
        assert client.requests == []

    def test_sync_zero_limit_query_stays_embedded(self):
        client = _SnapshotNamespaceClient()
        table = _snapshot_lance_table(client)

        with pytest.raises(RuntimeError, match="local execution reached"):
            table._execute_query(Query(limit=0))
        assert client.requests == []


class TestAsyncQueryTableBranchVersionSelectors:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("branch", "checkout_version", "expected_ids"),
        [
            (None, None, [10, 20]),
            ("exp", None, [10, 99, 100]),
            ("exp", 1, [10, 99]),
            (None, 1, [10]),
        ],
    )
    async def test_async_to_arrow_carries_selectors(
        self, branch, checkout_version, expected_ids
    ):
        client = _SnapshotNamespaceClient()
        table = _snapshot_async_table(
            client, branch=branch, checkout_version=checkout_version
        )

        result = await table.to_arrow()

        assert result.column("id").to_pylist() == expected_ids
        assert len(client.requests) == 1
        assert client.requests[0].branch == branch
        assert client.requests[0].version == checkout_version

    @pytest.mark.asyncio
    async def test_async_checkout_tracking(self):
        client = _SnapshotNamespaceClient()
        table = _snapshot_async_table(client)

        await table.checkout(1)
        assert (await table.to_arrow()).column("id").to_pylist() == [10]
        assert client.requests[-1].version == 1

        await table.checkout_latest()
        assert (await table.to_arrow()).column("id").to_pylist() == [10, 20]
        assert client.requests[-1].version is None

    @pytest.mark.asyncio
    async def test_async_checkout_current_preserves_context_and_pin(self):
        client = _SnapshotNamespaceClient()
        table = _snapshot_async_table(client, branch="exp")

        pinned = await table._checkout_current()

        assert pinned._namespace_client is client
        assert pinned._pushdown_operations == {"QueryTable"}
        assert pinned._checkout_version == 2
        result = await pinned.to_arrow()
        assert result.column("id").to_pylist() == [10, 99, 100]
        assert client.requests[0].branch == "exp"
        assert client.requests[0].version == 2

    @pytest.mark.asyncio
    async def test_async_count_rows_and_head_carry_selectors(self):
        client = _SnapshotNamespaceClient()
        table = _snapshot_async_table(client, branch="exp", checkout_version=1)

        assert await table.count_rows() == 2
        assert (await table.head(1)).column("id").to_pylist() == [10]
        assert [r.branch for r in client.requests] == ["exp", "exp"]
        assert [r.version for r in client.requests] == [1, 1]

    @pytest.mark.asyncio
    async def test_async_namespace_error_propagates(self):
        client = _DenyingNamespaceClient()
        table = _snapshot_async_table(client, branch="exp")

        with pytest.raises(PermissionError, match="namespace denied"):
            await table.to_arrow()
        assert len(client.requests) == 1

    @pytest.mark.asyncio
    async def test_async_analyze_plan_fails_clearly_on_branch(self):
        client = _SnapshotNamespaceClient()
        table = _snapshot_async_table(client, branch="exp")

        with pytest.raises(ValueError, match="analyze_plan"):
            await table._analyze_plan(Query())
        assert client.requests == []


def test_querytable_selectors_end_to_end(tmp_path):
    """A selector-honoring namespace serves branch/pinned snapshots.

    The namespace delegates to a real table, resolving the request's
    branch and version against it, so the returned rows prove the
    selectors reached the server.
    """
    source = lancedb.connect(tmp_path).create_table(
        "t", data=[{"id": 10, "text": "row-10"}]
    )
    source.add([{"id": 20, "text": "row-20"}])
    branch = source.branches.create("exp", from_version=1)
    branch.add([{"id": 99, "text": "row-99"}])

    class SnapshotNamespace(LanceNamespace):
        def __init__(self):
            self.requests = []

        def namespace_id(self):
            return f"snapshot-selectors:{tmp_path}"

        def describe_table(self, request):
            return DescribeTableResponse(location=str(tmp_path / "t.lance"))

        def query_table(self, request):
            self.requests.append(request)
            handle = source
            if request.branch is not None:
                handle = source.branches.checkout(request.branch, request.version)
            elif request.version is not None:
                handle = source.branches.checkout("main", request.version)
            query = handle.search()
            if request.filter is not None:
                query = query.where(request.filter)
            return _ipc_file(query.to_arrow())

    namespace = SnapshotNamespace()
    db = LanceNamespaceDBConnection(
        namespace, namespace_client_pushdown_operations=["QueryTable"]
    )
    table = db.open_table("t")

    assert table.search().to_arrow().column("id").to_pylist() == [10, 20]
    assert namespace.requests[-1].branch is None
    assert namespace.requests[-1].version is None

    table.checkout(1)
    assert table.search().to_arrow().column("id").to_pylist() == [10]
    assert namespace.requests[-1].version == 1
    table.checkout_latest()

    exp = table.branches.checkout("exp")
    assert exp.search().to_arrow().column("id").to_pylist() == [10, 99]
    assert namespace.requests[-1].branch == "exp"
    assert namespace.requests[-1].version is None

    exp_pinned = table.branches.checkout("exp", 1)
    assert exp_pinned.search().to_arrow().column("id").to_pylist() == [10]
    assert namespace.requests[-1].branch == "exp"
    assert namespace.requests[-1].version == 1


def test_branch_and_pinned_reads_without_pushdown(tmp_path):
    """Pushdown-disabled control: Embedded branch/pinned reads still work."""
    table = lancedb.connect(tmp_path).create_table(
        "t", data=[{"id": 10, "text": "row-10"}]
    )
    table.add([{"id": 20, "text": "row-20"}])
    branch = table.branches.create("exp", from_version=1)
    branch.add([{"id": 99, "text": "row-99"}])

    assert branch.search().to_arrow().column("id").to_pylist() == [10, 99]
    assert table.branches.checkout("exp", 1).search().to_arrow().column(
        "id"
    ).to_pylist() == [10]
    table.checkout(1)
    assert table.search().to_arrow().column("id").to_pylist() == [10]
    assert table.count_rows() == 1


def test_namespace_pushdown_expr_filter(tmp_path):
    from lancedb.expr import col

    source = lancedb.connect(tmp_path).create_table("t", data=PUSHDOWN_DATA)
    filters = []

    class QueryNamespace(LanceNamespace):
        def namespace_id(self):
            return f"expr-filter:{tmp_path}"

        def describe_table(self, request):
            return DescribeTableResponse(location=str(tmp_path / "t.lance"))

        def query_table(self, request):
            filters.append(request.filter)
            return _ipc_file(source.search().where(request.filter).to_arrow())

    table = LanceNamespaceDBConnection(
        QueryNamespace(), namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("t")
    predicate = (col("id") >= 2) & (col("id") < 3)
    result = table.search().where(predicate).to_arrow()

    assert filters == [predicate.to_sql()]
    assert result.to_pylist() == [{"id": 2, "text": "row-2"}]


@pytest.mark.asyncio
async def test_query_table_pushdown_reads_query_table_responses(tmp_path):
    """Namespace clients return the bytes in a ``QueryTableResponse``."""
    pytest.importorskip("lance.namespace")
    impl = "lance.namespace.DirectoryNamespace"
    properties = {"root": str(tmp_path)}
    options = {"namespace_client_pushdown_operations": ["QueryTable"]}

    db = lancedb.connect_namespace(impl, properties, **options)
    db.create_table("t", [{"id": 1, "vector": [1.0, 2.0]}, {"id": 2, "vector": [3, 4]}])
    table = db.open_table("t")
    assert table.count_rows() == 2
    assert table.search().to_arrow()["id"].to_pylist() == [1, 2]
    assert table.search([3.0, 4.0]).limit(1).to_list()[0]["id"] == 2

    async_db = lancedb.connect_namespace_async(impl, properties, **options)
    async_table = await async_db.open_table("t")
    assert (await async_table.query().to_arrow())["id"].to_pylist() == [1, 2]


def test_query_result_uses_custom_namespace_route(tmp_path):
    from lancedb.exceptions import UnsupportedMetadata

    lancedb.connect(tmp_path).create_table("t", data=[{"id": 1, "text": "dog"}])

    class QueryNamespace(LanceNamespace):
        def __init__(self):
            self.requests = []

        def namespace_id(self):
            return f"query-result:{tmp_path}"

        def describe_table(self, request):
            assert request.id == ["t"]
            return DescribeTableResponse(location=str(tmp_path / "t.lance"))

        def query_table(self, request):
            self.requests.append(request)
            if request.full_text_query is not None:
                return _ipc_file(pa.table({"id": [1]}).slice(0, request.k))
            assert request.columns.column_aliases == {"next_id": "id + 1"}
            return _ipc_file(pa.table({"next_id": [2]}))

    namespace = QueryNamespace()
    db = LanceNamespaceDBConnection(
        namespace, namespace_client_pushdown_operations=["QueryTable"]
    )
    table = db.open_table("t")
    query = table.search().select({"next_id": "id + 1"})
    expected = query.to_batches().read_all()
    with query.to_result() as result:
        assert pa.Table.from_batches(list(result)).equals(expected)
        assert result.metadata().total_hits is None
    assert expected.to_pylist() == [{"next_id": 2}]
    assert len(namespace.requests) == 2
    assert namespace.requests[0] == namespace.requests[1]

    empty = table.search("dog", query_type="fts").limit(0)
    with empty.to_result() as result:
        assert sum(batch.num_rows for batch in result) == 0
    # A zero limit executes in Embedded: DirectoryNamespace::query_table
    # treats k = 0 as unbounded, so dispatching it would return rows.
    assert len(namespace.requests) == 2
    for builder in (query, empty):
        with pytest.raises(UnsupportedMetadata):
            builder.to_result(track_total_hits=True)
    assert len(namespace.requests) == 2


def test_namespace_pushdown_filters_before_the_search_by_default(tmp_path):
    """`where` documents prefilter=True as the default, which the directory
    namespace only applies if the request says so."""
    pytest.importorskip("lance.namespace")
    embedded = lancedb.connect(tmp_path).create_table(
        "t",
        [
            {"id": i, "text": "dog " * (20 - i), "vector": [float(i), 0.0]}
            for i in range(20)
        ],
    )
    embedded.create_index("text", config=FTS())
    pushed = LanceNamespaceDBConnection(
        _RecordingDirectoryNamespace(tmp_path),
        namespace_client_pushdown_operations=["QueryTable"],
    ).open_table("t")

    def ids(table, query, **kwargs):
        rows = table.search(query).where("id > 5", **kwargs).limit(5).to_list()
        return [row["id"] for row in rows]

    for query in ([1.0, 0.0], "dog"):
        assert ids(pushed, query) == ids(embedded, query) == [6, 7, 8, 9, 10]
        assert ids(pushed, query, prefilter=True) == [6, 7, 8, 9, 10]
        assert ids(pushed, query, prefilter=False) == []


@pytest.mark.parametrize(("batch_size", "expected_sizes"), [(0, [5]), (2, [2, 2, 1])])
def test_sync_fts_batches_preserve_namespace_pushdown(
    tmp_path, batch_size, expected_sizes
):
    lancedb.connect(tmp_path).create_table("t", data=[{"id": 1, "text": "dog"}])
    expected = pa.table({"id": [5, 2, 3, 1, 4]})
    requests = []

    class QueryNamespace(LanceNamespace):
        def namespace_id(self):
            return f"fts-batches:{tmp_path}"

        def describe_table(self, request):
            return DescribeTableResponse(location=str(tmp_path / "t.lance"))

        def query_table(self, request):
            requests.append(request)
            return _ipc_file(expected)

    table = LanceNamespaceDBConnection(
        QueryNamespace(), namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("t")
    reader = table.search("dog", query_type="fts").select(["id"]).to_batches(batch_size)
    batches = list(reader)

    assert len(requests) == 1
    assert requests[0].full_text_query is not None
    assert [batch.num_rows for batch in batches] == expected_sizes
    assert pa.Table.from_batches(batches, schema=reader.schema).equals(expected)


@pytest.mark.parametrize("vector", [None, [1.0, 1.0]])
def test_batch_size_applies_to_namespace_pushdown(tmp_path, vector):
    data = [{"id": i, "vector": [float(i), 1.0]} for i in range(5)]
    lancedb.connect(tmp_path).create_table("t", data=data)
    expected = pa.table({"id": [5, 2, 3, 1, 4]})
    requests = []

    class QueryNamespace(LanceNamespace):
        def namespace_id(self):
            return f"batches:{tmp_path}"

        def describe_table(self, request):
            return DescribeTableResponse(location=str(tmp_path / "t.lance"))

        def query_table(self, request):
            requests.append(request)
            return _ipc_file(expected)

    table = LanceNamespaceDBConnection(
        QueryNamespace(), namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("t")
    query = table.search(vector).select(["id"]).limit(5)
    for batch_size, sizes in ((None, [5]), (0, [5]), (2, [2, 2, 1]), (9, [5])):
        reader = query.to_batches(batch_size)
        batches = list(reader)
        assert [batch.num_rows for batch in batches] == sizes
        assert pa.Table.from_batches(batches, schema=reader.schema).equals(expected)
    assert len(requests) == 4

    # Local queries reject these too.
    with pytest.raises(OverflowError):
        query.to_batches(-1)
    assert len(requests) == 4


def test_python_namespace_attribute_access(tmp_path):
    pytest.importorskip("lance.namespace")
    root = str(tmp_path)
    data = pa.table({"id": [1, 2, 3], "text": ["alpha", "beta", "gamma"]})
    lancedb.connect_namespace("dir", {"root": root}).create_table("t", data)

    ns = AttributeAccessNamespace(root)
    db = LanceNamespaceDBConnection(ns)

    assert list(db.list_tables()) == ["t"]
    assert db.open_table("t").to_arrow().to_pylist() == data.to_pylist()

    # Mapping access and model_dump() keep working.
    request = ns.seen["describe_table"]
    assert isinstance(request, builtins._DictWithModelDump)
    assert request["id"] == request.id == ["t"]
    assert request.model_dump() == dict(request)
    assert "load_detailed_metadata" not in request

    # Missing dunder lookups still raise, so copy/hasattr probes work.
    assert not hasattr(request, "__missing_dunder__")
    assert copy.deepcopy(request) == request


@pytest.mark.parametrize("columns", [None, ["text"], ["title", "body"]])
def test_namespace_fts_operator_is_preserved(columns):
    request = _query_to_namespace_request(
        ["matches"],
        Query(
            full_text_query=FullTextSearchQuery(
                query="gripper closed", columns=columns, operator="AND"
            )
        ),
    )
    structured = request.to_dict()["full_text_query"]["structured_query"]["query"]
    if columns and len(columns) > 1:
        assert all(
            query["operator"] == "And"
            for query in structured["multi_match"]["match_queries"]
        )
    else:
        assert structured["match"]["operator"] == "And"
        assert structured["match"].get("column") == (columns[0] if columns else None)


def test_namespace_fts_count_fast_search(tmp_path):
    properties = {"root": str(tmp_path)}
    db = lancedb.connect_namespace("dir", properties)
    table = db.create_table("matches", pa.table({"text": ["gripper"] * 15}))
    table.create_index("text", config=FTS())
    table.add(pa.table({"text": ["gripper"] * 5}))
    assert table.search("gripper", query_type="fts").fast_search().count_rows() == 15
    pushed = lancedb.connect_namespace(
        "dir", properties, namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("matches")
    assert pushed.search("gripper", query_type="fts").count_rows() == 20
    query = pushed.search("gripper", query_type="fts").fast_search()
    assert query.use_rte(False).count_rows() == 15
    query = pushed.search("gripper", query_type="fts").fast_search()
    assert query.count_rows() == 15
    assert len(query.limit(100).to_list()) == 15


@pytest.fixture
def subquery_namespace(tmp_path):
    properties = {"root": str(tmp_path)}
    db = lancedb.connect_namespace("dir", properties)
    path = ["team"]
    db.create_namespace(path)
    schema = pa.schema(
        [
            ("id", pa.int32()),
            ("text", pa.string()),
            ("vector", pa.list_(pa.float32(), 2)),
        ]
    )
    table = db.create_table(
        "chunks",
        [
            {"id": 1, "text": "alpha alpha", "vector": [0.0, 0.0]},
            {"id": 2, "text": "alpha", "vector": [1.0, 1.0]},
        ],
        schema=schema,
        namespace_path=path,
    )
    table.create_index("text", config=FTS())
    db.create_table("acl", [{"id": 1}])
    db.create_table("acl", [{"id": 2}], namespace_path=path)
    return properties, path


@pytest.mark.parametrize("python_dispatch", [False, True])
def test_subquery_filter_query_table_pushdown(subquery_namespace, python_dispatch):
    properties, path = subquery_namespace
    filter_sql = "id IN (SELECT id FROM acl)"
    for enabled in (False, True):
        db = lancedb.connect_namespace(
            "dir",
            properties,
            namespace_client_pushdown_operations=["QueryTable"] if enabled else [],
        )
        table = db.open_table("chunks", namespace_path=path)
        client = _NamespaceClient()
        if python_dispatch:
            table._route_pushdown_to_rust = False
            table._namespace_client = client
            table._table._route_pushdown_to_rust = False
            table._table._namespace_client = client

        query = table.search([0.0, 0.0]).where(filter_sql).limit(1)
        assert query.to_arrow()["id"].to_pylist() == [2]
        assert query.to_batches().read_all()["id"].to_pylist() == [2]
        assert table.search("alpha", query_type="fts").where(filter_sql).limit(
            1
        ).to_arrow()["id"].to_pylist() == [2]
        assert client.requests == []


def test_hybrid_subquery_filter_sync(subquery_namespace):
    properties, path = subquery_namespace
    table = lancedb.connect_namespace("dir", properties).open_table(
        "chunks", namespace_path=path
    )
    result = (
        table.search(query_type="hybrid")
        .vector([0.0, 0.0])
        .text("alpha")
        .where("id IN (SELECT id FROM acl)")
        .limit(1)
        .to_arrow()
    )
    assert result["id"].to_pylist() == [2]


@pytest.mark.asyncio
async def test_hybrid_subquery_filter_async(subquery_namespace):
    properties, path = subquery_namespace
    db = lancedb.connect_namespace_async("dir", properties)
    table = await db.open_table("chunks", namespace_path=path)
    result = await (
        table.vector_search([0.0, 0.0])
        .nearest_to_text("alpha")
        .where("id IN (SELECT id FROM acl)")
        .limit(1)
        .to_arrow()
    )
    assert result["id"].to_pylist() == [2]


def test_subquery_filter_rejects_wrapped_nullable_membership(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "chunks",
        pa.table(
            {
                "id": [1, 2, 3],
                "key": [10, 20, None],
                "vector": pa.array(
                    [[0, 0], [1, 1], [2, 2]], type=pa.list_(pa.float32(), 2)
                ),
            }
        ),
    )
    db.create_table("acl", pa.table({"key": [20, None]}))
    membership = "key IN (SELECT key FROM acl)"
    assert (
        table.search([0.0, 0.0])
        .where(f"(id = 2 OR id = 3) AND ({membership})")
        .to_arrow()["id"]
        .to_pylist()
    ) == [2]
    for predicate in [
        f"({membership}) IS NULL",
        "key NOT IN (SELECT key FROM acl) OR id = 3",
    ]:
        with pytest.raises(NotImplementedError, match="positive IN"):
            table.search([0.0, 0.0]).where(predicate).to_arrow()


def test_namespace_pushdown_vector_shape_and_dtype_parity(tmp_path):
    import numpy as np

    schema = pa.schema([("id", pa.int64()), ("vector", pa.list_(pa.float32(), 2))])
    lancedb.connect(tmp_path).create_table(
        "t", [{"id": 1, "vector": [1.0, 2.0]}], schema=schema
    )

    class VectorQueryNamespace(LanceNamespace):
        def __init__(self):
            self.requests = []

        def namespace_id(self):
            return f"vector-pushdown:{tmp_path}"

        def describe_table(self, request):
            return DescribeTableResponse(location=str(tmp_path / "t.lance"))

        def query_table(self, request):
            self.requests.append(request)
            return _ipc_file(pa.table({"id": [1]}))

    ns = VectorQueryNamespace()
    table = LanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("t")

    # (1, D) and (N, D) 2D arrays / FixedSizeListArray map to multi_vector.
    for vec, expected_multi in (
        (np.array([[1.0, 2.0]], dtype=np.float32), [[1.0, 2.0]]),
        (
            np.array([[1.0, 2.0], [3.0, 4.0]], dtype=np.float32),
            [[1.0, 2.0], [3.0, 4.0]],
        ),
        (
            pa.array([[1.0, 2.0]], type=pa.list_(pa.float32(), 2)),
            [[1.0, 2.0]],
        ),
        (
            pa.array([[1.0, 2.0], [3.0, 4.0]], type=pa.list_(pa.float32(), 2)),
            [[1.0, 2.0], [3.0, 4.0]],
        ),
    ):
        req_direct = _query_to_namespace_request(
            ["t"], table.search(vec)._execution_query_object()
        )
        assert req_direct.vector.multi_vector == expected_multi
        assert table.search(vec).limit(1).to_arrow()["id"].to_pylist() == [1]
        assert ns.requests[-1].vector.multi_vector == expected_multi

    # String-number, boolean, and uint8 vectors coerce for QueryTableRequestVector.
    for vec, expected_single in (
        (["1.0", "2.0"], [1.0, 2.0]),
        (pa.array(["1.0", "2.0"]), [1.0, 2.0]),
        (np.array([True, False], dtype=np.bool_), [1.0, 0.0]),
        (pa.array([True, False]), [1.0, 0.0]),
        (np.array([1, 2], dtype=np.uint8), [1.0, 2.0]),
    ):
        assert table.search(vec).limit(1).to_arrow()["id"].to_pylist() == [1]
        assert ns.requests[-1].vector.single_vector == expected_single


def test_query_table_pushdown_lowers_expr_column_projections(tmp_path):
    from lancedb.expr import col

    lancedb.connect(tmp_path).create_table("t", data=[{"id": 1, "x": 10}])
    expected = pa.table({"doubled": [20], "raw": [1]})
    requests = []

    class ExprProjectionNamespace(LanceNamespace):
        def namespace_id(self):
            return f"expr-proj:{tmp_path}"

        def describe_table(self, request):
            return DescribeTableResponse(location=str(tmp_path / "t.lance"))

        def query_table(self, request):
            requests.append(request)
            return _ipc_file(expected)

    table = LanceNamespaceDBConnection(
        ExprProjectionNamespace(), namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("t")

    result = (
        table.search()
        .select({"doubled": col("x") * 2, "raw": "id"})
        .limit(1)
        .to_arrow()
    )
    assert result.equals(expected)
    assert len(requests) == 1
    assert requests[0].columns is not None
    assert requests[0].columns.column_aliases == {
        "doubled": (col("x") * 2).to_sql(),
        "raw": "id",
    }

    # Tuple-pair projections should lower Expr values identically.
    tuple_req = _query_to_namespace_request(
        ["t"],
        Query(columns=[("doubled", col("x") * 2), ("raw", "id")]),
    )
    assert tuple_req.columns is not None
    assert tuple_req.columns.column_aliases == {
        "doubled": (col("x") * 2).to_sql(),
        "raw": "id",
    }


def test_query_table_pushdown_keeps_order_of_renamed_columns(tmp_path):
    data = pa.table({"id": [1, 2], "x": [10, 20]})
    lancedb.connect(tmp_path).create_table("t", data)
    reply = pa.table({"_score": [0.5, 0.25], "a": [1, 2], "b": [10, 20], "c": [2, 4]})

    class UnorderedNamespace(LanceNamespace):
        def namespace_id(self):
            return f"unordered:{tmp_path}"

        def describe_table(self, request):
            return DescribeTableResponse(location=str(tmp_path / "t.lance"))

        def query_table(self, request):
            return _ipc_file(reply)

    table = LanceNamespaceDBConnection(
        UnorderedNamespace(), namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("t")

    result = table.search().select({"c": "id * 2", "a": "id", "b": "x"}).to_arrow()
    assert result.equals(reply.select(["c", "a", "b", "_score"]))

    result = table.search().select(["id"]).to_arrow()
    assert result.equals(reply)


def test_query_table_pushdown_serializes_structured_fts_queries(tmp_path):
    from lancedb.index import FTS
    from lancedb.query import (
        BooleanQuery,
        BoostQuery,
        CombinedFieldsQuery,
        DocumentGranularity,
        MatchQuery,
        MultiMatchQuery,
        Occur,
        PhraseQuery,
    )

    local_tbl = lancedb.connect(tmp_path).create_table(
        "t", data=[{"id": 1, "title": "hello world", "body": "quick brown fox"}]
    )
    local_tbl.create_index("title", config=FTS(with_position=True))
    local_tbl.create_index("body", config=FTS(with_position=True))
    expected = pa.table({"id": [1], "title": ["hello world"], "_score": [1.0]})
    requests = []

    class StructuredFtsNamespace(LanceNamespace):
        def namespace_id(self):
            return f"structured-fts:{tmp_path}"

        def describe_table(self, request):
            return DescribeTableResponse(location=str(tmp_path / "t.lance"))

        def query_table(self, request):
            requests.append(request)
            return _ipc_file(expected)

    table = LanceNamespaceDBConnection(
        StructuredFtsNamespace(), namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("t")

    queries = [
        MatchQuery("hello", "title", fuzziness=1, operator="AND"),
        PhraseQuery("hello world", "title", slop=1),
        BooleanQuery(
            [
                (Occur.MUST, MatchQuery("hello", "title")),
                (Occur.SHOULD, PhraseQuery("quick brown", "body")),
            ]
        ),
        BoostQuery(
            MatchQuery("hello", "title"),
            MatchQuery("spam", "body"),
            negative_boost=0.25,
        ),
        MultiMatchQuery("hello", ["title", "body"], boosts=[2.0, 1.0], operator="AND"),
    ]

    for query in queries:
        result = table.search(query).limit(5).to_arrow()
        assert result.equals(expected)
        req_fts = requests[-1].to_dict()["full_text_query"]
        assert "structured_query" in req_fts
        assert "string_query" not in req_fts
        expected_query = json.loads(query.to_json())
        if isinstance(query, MultiMatchQuery):
            assert req_fts["structured_query"]["query"] == {
                "multi_match": {
                    "match_queries": expected_query["multi_match"]["match_queries"]
                }
            }
        else:
            assert req_fts["structured_query"]["query"] == expected_query

    # fts_columns binds unbound leaf queries (including multi-column MatchQuery).
    table.search(MatchQuery("hello", fuzziness=1), fts_columns=["title", "body"]).limit(
        5
    ).to_arrow()
    bound = requests[-1].to_dict()["full_text_query"]["structured_query"]["query"]
    assert [q["column"] for q in bound["multi_match"]["match_queries"]] == [
        "title",
        "body",
    ]
    assert all(q["fuzziness"] == 1 for q in bound["multi_match"]["match_queries"])

    # Conflicting fts_columns must raise ValueError before sending the request.
    with pytest.raises(ValueError, match="Conflicting columns"):
        _query_to_namespace_request(
            ["t"],
            Query(
                full_text_query=FullTextSearchQuery(
                    query=MatchQuery("hello", "title"), columns=["body"]
                )
            ),
        )

    # Queries using features not represented by QueryTable FtsQuery fall back locally
    # and raise ValueError if passed directly to _query_to_namespace_request.
    for unsupported in (
        CombinedFieldsQuery("hello", ["title", "body"]),
        BooleanQuery([(Occur.MUST, CombinedFieldsQuery("hello", ["title", "body"]))]),
        MatchQuery("hellp", "title", fuzziness=None),
        BooleanQuery([(Occur.MUST, MatchQuery("hellp", "title", fuzziness=None))]),
        MatchQuery("hello", "title", document_granularity=DocumentGranularity.ROW),
        PhraseQuery(
            "hello world", "title", document_granularity=DocumentGranularity.ROW
        ),
    ):
        with pytest.raises(ValueError, match="namespace QueryTable does not support"):
            _query_to_namespace_request(
                ["t"],
                Query(full_text_query=FullTextSearchQuery(query=unsupported)),
            )

    before = len(requests)
    local_result = (
        table.search(CombinedFieldsQuery("hello", ["title", "body"]))
        .limit(5)
        .to_arrow()
    )
    assert len(requests) == before
    assert local_result["id"].to_pylist() == [1]

    # Automatic fuzziness (fuzziness=None) falls back locally and preserves typo hits.
    fuzzy_result = (
        table.search(MatchQuery("hellp", "title", fuzziness=None)).limit(5).to_arrow()
    )
    assert len(requests) == before
    assert fuzzy_result["id"].to_pylist() == [1]


def test_namespace_fts_multi_phrase_query_not_flattened_to_single_phrase():
    from lancedb.query import FullTextSearchQuery, Query

    single_phrase_req = _query_to_namespace_request(
        ["t"],
        Query(
            full_text_query=FullTextSearchQuery(
                query='"hello world"', columns=["title"], operator="AND"
            )
        ),
    )
    single_structured = single_phrase_req.to_dict()["full_text_query"][
        "structured_query"
    ]["query"]
    assert single_structured == {
        "phrase": {"terms": "hello world", "column": "title", "slop": 0}
    }

    multi_phrase_req = _query_to_namespace_request(
        ["t"],
        Query(
            full_text_query=FullTextSearchQuery(
                query='"hello" "world"', columns=["title", "body"], operator="AND"
            )
        ),
    )
    multi_structured = multi_phrase_req.to_dict()["full_text_query"][
        "structured_query"
    ]["query"]
    assert "phrase" not in multi_structured
    assert "multi_match" in multi_structured
    assert [q["terms"] for q in multi_structured["multi_match"]["match_queries"]] == [
        '"hello" "world"',
        '"hello" "world"',
    ]


@pytest.mark.parametrize("operator", [None, "OR"])
def test_namespace_pushdown_quoted_text_is_a_phrase(tmp_path, operator):
    """Quotes mean a phrase whether or not the search sets an operator."""
    pytest.importorskip("lance.namespace")
    texts = ["hello world", "world hello", "hello big world"]
    embedded = lancedb.connect(tmp_path).create_table(
        "t", [{"text": text, "body": text, "vector": [1.0, 0.0]} for text in texts]
    )
    embedded.create_index("text", config=FTS(with_position=True))
    pushed = LanceNamespaceDBConnection(
        _RecordingDirectoryNamespace(tmp_path),
        namespace_client_pushdown_operations=["QueryTable"],
    ).open_table("t")

    def search(table, text, columns="text"):
        return table.search(
            text, query_type="fts", fts_columns=columns, operator=operator
        )

    for table in (embedded, pushed):
        phrase = search(table, '"hello world"')
        assert [row["text"] for row in phrase.to_list()] == ["hello world"]
        assert phrase.count_rows() == 1
        # Without quotes, or with more than one pair, any of the words match.
        for text in ("hello world", '"hello" "world"'):
            assert len(search(table, text).to_list()) == 3
        with pytest.raises(ValueError, match="multiple columns"):
            search(table, '"hello world"', ["text", "body"]).to_list()


@pytest.mark.asyncio
async def test_compound_quoted_fts_count_matches_rows(tmp_path):
    table = lancedb.connect(tmp_path).create_table(
        "t",
        [
            {"text": text}
            for text in ["hello world", "hello beautiful world", "world hello"]
        ],
    )
    table.create_index("text", config=FTS(with_position=True))

    embedded_query = table.search(
        '"hello" "world"', query_type="fts", fts_columns=["text"], operator="AND"
    ).limit(100)
    assert embedded_query.to_arrow().num_rows == 3
    assert embedded_query.count_rows() == 3

    async_db = await lancedb.connect_async(tmp_path)
    async_table = await async_db.open_table("t")
    async_query = (
        await async_table.search(
            '"hello" "world"', query_type="fts", fts_columns=["text"], operator="AND"
        )
    ).limit(100)
    assert (await async_query.to_arrow()).num_rows == 3

    pytest.importorskip("lance.namespace")
    pushed = LanceNamespaceDBConnection(
        _RecordingDirectoryNamespace(tmp_path),
        namespace_client_pushdown_operations=["QueryTable"],
    ).open_table("t")
    pushed_query = pushed.search(
        '"hello" "world"', query_type="fts", fts_columns=["text"], operator="AND"
    ).limit(100)
    assert pushed_query.to_arrow().num_rows == 3
    assert pushed_query.count_rows() == 3

    # Explicit phrase_query() must still enforce ordered, adjacent matching even
    # when the text contains internal double quotes.
    embedded_phrase = (
        table.search('"hello" "world"', query_type="fts", fts_columns=["text"])
        .phrase_query()
        .limit(100)
    )
    assert [r["text"] for r in embedded_phrase.to_list()] == ["hello world"]
    assert embedded_phrase.count_rows() == 1

    pushed_phrase = (
        pushed.search('"hello" "world"', query_type="fts", fts_columns=["text"])
        .phrase_query()
        .limit(100)
    )
    assert [r["text"] for r in pushed_phrase.to_list()] == ["hello world"]
    assert pushed_phrase.count_rows() == 1


@pytest.mark.parametrize(
    "option,value",
    [("search_effort", 0.5), ("approx_mode", "fast"), ("fast_search", True)],
)
@pytest.mark.parametrize("builtin", [False, True])
def test_namespace_hybrid_vector_fallback_keeps_consistent_snapshot(
    tmp_path, option, value, builtin
):
    pytest.importorskip("lance.namespace")
    from lance.namespace import DirectoryNamespace
    from lancedb.index import FTS

    db = lancedb.connect(tmp_path)
    original = db.create_table("t", [{"id": 1, "vector": [0.0, 0.0], "text": "hello"}])
    original.create_index("text", config=FTS())
    backend = DirectoryNamespace(root=str(tmp_path), manifest_enabled="false")
    calls = []

    class Namespace(LanceNamespace):
        def namespace_id(self):
            return f"vector-fallback:{tmp_path}"

        def describe_table(self, request):
            return DescribeTableResponse(location=str(tmp_path / "t.lance"))

        def query_table(self, request):
            calls.append(request)
            return backend.query_table(request).data

    if builtin:
        table = lancedb.connect_namespace(
            "dir",
            {"root": str(tmp_path), "manifest_enabled": "false"},
            namespace_client_pushdown_operations=["QueryTable"],
        ).open_table("t")
    else:
        table = LanceNamespaceDBConnection(
            Namespace(), namespace_client_pushdown_operations=["QueryTable"]
        ).open_table("t")
    assert table.count_rows() == 1
    # A QueryTable-only namespace counts through one bounded fallback
    # request; exclude that count traffic from the hybrid assertions.
    calls.clear()

    replacement = db.create_table(
        "t", [{"id": 2, "vector": [100.0, 100.0], "text": "hello"}], mode="overwrite"
    )
    replacement.create_index("text", config=FTS())

    query = table.search(query_type="hybrid").vector([0.0, 0.0]).text("hello")
    query = getattr(query, option)(value)
    assert set(query.to_arrow()["id"].to_pylist()) == {1}
    assert set(query.to_batches().read_all()["id"].to_pylist()) == {1}
    assert calls == []


@pytest.mark.parametrize("dtype", [pa.float16(), pa.float64(), pa.float32()])
@pytest.mark.parametrize("builtin", [False, True])
def test_namespace_hybrid_vector_type_snapshot(tmp_path, dtype, builtin):
    pytest.importorskip("lance.namespace")
    from lance.namespace import DirectoryNamespace
    from lancedb.index import FTS

    db = lancedb.connect(tmp_path)
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("vector", pa.list_(dtype, 2)),
            ("text", pa.string()),
        ]
    )
    original = db.create_table(
        "t", [{"id": 1, "vector": [0.0, 0.0], "text": "hello"}], schema=schema
    )
    original.create_index("text", config=FTS())
    calls = []
    if builtin:
        table = lancedb.connect_namespace(
            "dir",
            {"root": str(tmp_path), "manifest_enabled": "false"},
            namespace_client_pushdown_operations=["QueryTable"],
        ).open_table("t")
    else:
        backend = DirectoryNamespace(root=str(tmp_path), manifest_enabled="false")

        class Namespace(LanceNamespace):
            def namespace_id(self):
                return f"vector-type:{tmp_path}"

            def describe_table(self, request):
                return DescribeTableResponse(location=str(tmp_path / "t.lance"))

            def query_table(self, request):
                calls.append(request)
                return backend.query_table(request).data

        table = LanceNamespaceDBConnection(
            Namespace(), namespace_client_pushdown_operations=["QueryTable"]
        ).open_table("t")
    assert table.count_rows() == 1
    # Exclude the bounded QueryTable count fallback from the hybrid
    # pushdown count below.
    calls.clear()
    replacement = db.create_table(
        "t",
        [{"id": 2, "vector": [100.0, 100.0], "text": "hello"}],
        schema=schema,
        mode="overwrite",
    )
    replacement.create_index("text", config=FTS())
    query = table.search(query_type="hybrid").vector([0.0, 0.0]).text("hello")
    # Both legs pin the snapshot captured before either leg executes:
    # the handle's resolved version (1) on both routes, so the
    # overwrite stays invisible until the handle refreshes. The
    # builtin Rust route retains that same captured snapshot through
    # eager and streaming dispatch instead of re-resolving it.
    expected = {1}
    assert set(query.to_arrow()["id"].to_pylist()) == expected
    assert set(query.to_batches().read_all()["id"].to_pylist()) == expected
    if not builtin:
        assert len(calls) == 4


@pytest.mark.parametrize(
    "case",
    ["combined_fields", "auto_fuzziness", "document_granularity"],
)
def test_namespace_hybrid_fts_fallback_keeps_consistent_snapshot(tmp_path, case):
    pytest.importorskip("lance.namespace")
    from lance.namespace import DirectoryNamespace
    from lancedb.index import FTS
    from lancedb.query import CombinedFieldsQuery, DocumentGranularity, MatchQuery

    if case == "combined_fields":
        fts_query = CombinedFieldsQuery("hello", ["title", "body"])
    elif case == "auto_fuzziness":
        fts_query = MatchQuery("hellp", "title", fuzziness=None)
    else:
        fts_query = MatchQuery(
            "hello", "title", document_granularity=DocumentGranularity.ROW
        )

    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "t", [{"id": 1, "vector": [0.0, 0.0], "title": "hello", "body": "world"}]
    )
    table.create_index("title", config=FTS())
    table.create_index("body", config=FTS())
    backend = DirectoryNamespace(root=str(tmp_path), manifest_enabled="false")
    pushdown_calls = 0

    class HybridFallbackNamespace(LanceNamespace):
        def namespace_id(self):
            return f"hybrid-fallback:{tmp_path}"

        def describe_table(self, request):
            return DescribeTableResponse(location=str(tmp_path / "t.lance"))

        def query_table(self, request):
            nonlocal pushdown_calls
            pushdown_calls += 1
            return backend.query_table(request).data

    pushed = LanceNamespaceDBConnection(
        HybridFallbackNamespace(),
        namespace_client_pushdown_operations=["QueryTable"],
    ).open_table("t")
    assert pushed.count_rows() == 1
    # Exclude the bounded QueryTable count fallback from the hybrid
    # pushdown count below.
    pushdown_calls = 0

    db.create_table(
        "t",
        [{"id": 2, "vector": [0.0, 0.0], "title": "other", "body": "new"}],
        mode="overwrite",
    )

    result = (
        pushed.search(query_type="hybrid")
        .vector([0.0, 0.0])
        .text(fts_query)
        .limit(10)
        .to_arrow()
    )
    assert pushdown_calls == 0
    assert set(result["id"].to_pylist()) == {1}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    ["combined_fields", "auto_fuzziness", "document_granularity"],
)
async def test_async_namespace_hybrid_fts_fallback_keeps_consistent_snapshot(
    tmp_path, case
):
    pytest.importorskip("lance.namespace")
    from lance.namespace import DirectoryNamespace
    from lancedb.index import FTS
    from lancedb.query import CombinedFieldsQuery, DocumentGranularity, MatchQuery

    if case == "combined_fields":
        fts_query = CombinedFieldsQuery("hello", ["title", "body"])
    elif case == "auto_fuzziness":
        fts_query = MatchQuery("hellp", "title", fuzziness=None)
    else:
        fts_query = MatchQuery(
            "hello", "title", document_granularity=DocumentGranularity.ROW
        )

    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "t", [{"id": 1, "vector": [0.0, 0.0], "title": "hello", "body": "world"}]
    )
    table.create_index("title", config=FTS())
    table.create_index("body", config=FTS())
    backend = DirectoryNamespace(root=str(tmp_path), manifest_enabled="false")
    pushdown_calls = 0

    class HybridFallbackNamespace(LanceNamespace):
        def namespace_id(self):
            return f"async-hybrid-fallback:{tmp_path}"

        def describe_table(self, request):
            return DescribeTableResponse(location=str(tmp_path / "t.lance"))

        def query_table(self, request):
            nonlocal pushdown_calls
            pushdown_calls += 1
            return backend.query_table(request).data

    adb = lancedb.AsyncLanceNamespaceDBConnection(
        HybridFallbackNamespace(),
        namespace_client_pushdown_operations=["QueryTable"],
    )
    pushed = await adb.open_table("t")
    assert await pushed.count_rows() == 1
    # Exclude the bounded QueryTable count fallback from the hybrid
    # pushdown count below.
    pushdown_calls = 0

    db.create_table(
        "t",
        [{"id": 2, "vector": [0.0, 0.0], "title": "other", "body": "new"}],
        mode="overwrite",
    )

    result = (
        await pushed.query()
        .nearest_to([0.0, 0.0])
        .nearest_to_text(fts_query)
        .limit(10)
        .to_arrow()
    )
    assert pushdown_calls == 0
    assert set(result["id"].to_pylist()) == {1}


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_namespace_reranked_vector_batch_offset_pages_each_search(
    tmp_path, asynchronous
):
    pytest.importorskip("lance.namespace")
    from lance.namespace import DirectoryNamespace
    from lancedb.rerankers import RRFReranker

    db = lancedb.connect(tmp_path)
    db.create_table(
        "t",
        [{"id": i, "vector": [x, 0.0]} for i, x in enumerate([0.0, 1.0, 3.0, 4.0])],
    )
    backend = DirectoryNamespace(root=str(tmp_path), manifest_enabled="false")
    pushdown_calls = 0

    class ForwardingNamespace(LanceNamespace):
        def namespace_id(self):
            return f"reranked-batch:{tmp_path}"

        def describe_table(self, request):
            return DescribeTableResponse(location=str(tmp_path / "t.lance"))

        def query_table(self, request):
            nonlocal pushdown_calls
            pushdown_calls += 1
            return backend.query_table(request).data

    class ConstantReranker(RRFReranker):
        def rerank_vector(self, query, results):
            return results.append_column(
                "_relevance_score", pa.array([1.0] * len(results), type=pa.float32())
            )

    vectors = [[0.0, 0.0], [4.0, 0.0]]
    if asynchronous:
        connection = lancedb.AsyncLanceNamespaceDBConnection(
            ForwardingNamespace(), namespace_client_pushdown_operations=["QueryTable"]
        )
        query = (await connection.open_table("t")).query().nearest_to(vectors)
    else:
        connection = LanceNamespaceDBConnection(
            ForwardingNamespace(), namespace_client_pushdown_operations=["QueryTable"]
        )
        query = connection.open_table("t").search(vectors)
    query = query.select(["id"]).limit(2).offset(1)
    query = query.rerank(ConstantReranker(), query_string="dog")

    # DirectoryNamespace rejects a positive offset with several query vectors,
    # so the batch is pushed down without one and each search skips its first
    # row before reranking.
    for method in ["to_arrow", "to_batches"]:
        pushdown_calls = 0
        result = getattr(query, method)()
        if asynchronous:
            result = await result
        if method == "to_batches":
            batches = await result.read_all() if asynchronous else list(result)
            result = pa.Table.from_batches(batches)
        assert pushdown_calls == 1, method
        hits = zip(result["query_index"].to_pylist(), result["id"].to_pylist())
        assert sorted(hits) == [(0, 1), (0, 2), (1, 1), (1, 2)], method


def test_sync_namespace_create_table_mode_exist_ok_and_case_insensitive(tmp_path):
    db = lancedb.connect_namespace("dir", {"root": str(tmp_path)})

    # Uppercase "CREATE" must be lowercased before forwarding to Rust.
    tbl = db.create_table("items", [{"id": 1}], mode="CREATE")
    assert tbl.to_arrow()["id"].to_pylist() == [1]

    # mode="exist_ok" and "EXIST_OK" open the existing table without adding data.
    existing = db.create_table("items", [{"id": 99}], mode="exist_ok")
    assert existing.to_arrow()["id"].to_pylist() == [1]
    existing_upper = db.create_table("items", [{"id": 99}], mode="EXIST_OK")
    assert existing_upper.to_arrow()["id"].to_pylist() == [1]

    # mode="CREATE" with exist_ok=True must also open the existing table.
    existing_flag = db.create_table("items", [{"id": 99}], mode="CREATE", exist_ok=True)
    assert existing_flag.to_arrow()["id"].to_pylist() == [1]

    # mode=None defaults to "create" (and honors exist_ok=True).
    existing_none = db.create_table("items", [{"id": 99}], mode=None, exist_ok=True)
    assert existing_none.to_arrow()["id"].to_pylist() == [1]

    # Uppercase "OVERWRITE" replaces the table.
    overwritten = db.create_table("items", [{"id": 2}], mode="OVERWRITE")
    assert overwritten.to_arrow()["id"].to_pylist() == [2]

    # mode="exist_ok" also creates a new table when it does not exist yet.
    fresh = db.create_table("fresh", [{"id": 7}], mode="exist_ok")
    assert fresh.to_arrow()["id"].to_pylist() == [7]

    with pytest.raises(ValueError, match="exist_ok"):
        db.create_table("items", [{"id": 3}], mode="invalid")
    with pytest.raises(TypeError, match="mode must be a str or None"):
        db.create_table("items", [{"id": 3}], mode=123)


@pytest.mark.asyncio
async def test_async_namespace_create_table_mode_exist_ok_and_case_insensitive(
    tmp_path,
):
    db = lancedb.connect_namespace_async("dir", {"root": str(tmp_path)})

    tbl = await db.create_table("items", [{"id": 1}], mode="CREATE")
    assert (await tbl.to_arrow())["id"].to_pylist() == [1]

    existing = await db.create_table("items", [{"id": 99}], mode="exist_ok")
    assert (await existing.to_arrow())["id"].to_pylist() == [1]
    existing_upper = await db.create_table("items", [{"id": 99}], mode="EXIST_OK")
    assert (await existing_upper.to_arrow())["id"].to_pylist() == [1]

    existing_flag = await db.create_table(
        "items", [{"id": 99}], mode="CREATE", exist_ok=True
    )
    assert (await existing_flag.to_arrow())["id"].to_pylist() == [1]

    existing_none = await db.create_table(
        "items", [{"id": 99}], mode=None, exist_ok=True
    )
    assert (await existing_none.to_arrow())["id"].to_pylist() == [1]

    overwritten = await db.create_table("items", [{"id": 2}], mode="OVERWRITE")
    assert (await overwritten.to_arrow())["id"].to_pylist() == [2]

    fresh = await db.create_table("fresh", [{"id": 7}], mode="exist_ok")
    assert (await fresh.to_arrow())["id"].to_pylist() == [7]

    with pytest.raises(ValueError, match="exist_ok"):
        await db.create_table("items", [{"id": 3}], mode="invalid")
    with pytest.raises(TypeError, match="mode must be a str or None"):
        await db.create_table("items", [{"id": 3}], mode=123)


def _forwarding_pushdown_namespace(tmp_path, table_name, namespace_id, calls):
    from lance.namespace import DirectoryNamespace

    backend = DirectoryNamespace(root=str(tmp_path), manifest_enabled="false")

    class ForwardingNamespace(LanceNamespace):
        def namespace_id(self):
            return namespace_id

        def describe_table(self, request):
            return DescribeTableResponse(location=str(tmp_path / f"{table_name}.lance"))

        def query_table(self, request):
            calls.append(request)
            return backend.query_table(request).data

    return ForwardingNamespace()


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_namespace_pushdown_use_rte_true_on_non_rte_table_errors(
    tmp_path, asynchronous
):
    pytest.importorskip("lance.namespace")

    lancedb.connect(tmp_path).create_table("t", [{"id": 1, "vector": [0.0, 0.0]}])
    calls = []
    ns = _forwarding_pushdown_namespace(tmp_path, "t", f"rte-missing:{tmp_path}", calls)

    if asynchronous:
        adb = lancedb.AsyncLanceNamespaceDBConnection(
            ns, namespace_client_pushdown_operations=["QueryTable"]
        )
        table = await adb.open_table("t")
        with pytest.raises(ValueError, match="use_rte"):
            await table._execute_arrow(Query(use_rte=True))
    else:
        db = LanceNamespaceDBConnection(
            ns, namespace_client_pushdown_operations=["QueryTable"]
        )
        table = db.open_table("t")
        with pytest.raises(ValueError, match="use_rte"):
            table.search().use_rte(True).to_arrow()
    assert calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_namespace_pushdown_rte_table_executes_locally(tmp_path, asynchronous):
    pytest.importorskip("lance.namespace")

    schema = pa.schema(
        [
            pa.field(
                "id",
                pa.string(),
                nullable=False,
                metadata={b"lance-schema:unenforced-primary-key:position": b"1"},
            ),
            pa.field("value", pa.int64()),
        ]
    )
    local_tbl = lancedb.connect(tmp_path).create_table(
        "t",
        pa.table({"id": ["base1", "base2"], "value": [1, 2]}, schema=schema),
    )
    local_tbl.enable_rte(lancedb.RTEWriteSpec.unsharded())
    fresh = pa.table({"id": ["fresh"], "value": [3]}, schema=schema)

    calls = []
    ns = _forwarding_pushdown_namespace(tmp_path, "t", f"rte-enabled:{tmp_path}", calls)

    if asynchronous:
        adb = lancedb.AsyncLanceNamespaceDBConnection(
            ns, namespace_client_pushdown_operations=["QueryTable"]
        )
        table = await adb.open_table("t")
        await (
            table.merge_insert([])
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute(fresh)
        )
        default_tbl = await table._execute_arrow(Query())
        arrow_tbl = await table.to_arrow()
        base_tbl = await table._execute_arrow(Query(use_rte=False))
    else:
        db = LanceNamespaceDBConnection(
            ns, namespace_client_pushdown_operations=["QueryTable"]
        )
        table = db.open_table("t")
        (
            table.merge_insert([])
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute(fresh)
        )
        default_tbl = table.search().to_arrow()
        arrow_tbl = table.to_arrow()
        base_tbl = table.search().use_rte(False).to_arrow()

    assert calls == []
    assert set(default_tbl["id"].to_pylist()) == {"base1", "base2", "fresh"}
    assert set(arrow_tbl["id"].to_pylist()) == {"base1", "base2", "fresh"}
    assert set(base_tbl["id"].to_pylist()) == {"base1", "base2"}


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    "vectors,expected",
    [
        ([0.0, 0.0], [1, 2]),
        ([[0.0, 0.0], [4.0, 0.0]], [(0, 1), (0, 2), (1, 1), (1, 2)]),
    ],
    ids=["single_vector", "multi_vector"],
)
async def test_namespace_pushdown_vector_offset_executes_locally(
    tmp_path, asynchronous, vectors, expected
):
    pytest.importorskip("lance.namespace")

    lancedb.connect(tmp_path).create_table(
        "t",
        [{"id": i, "vector": [x, 0.0]} for i, x in enumerate([0.0, 1.0, 3.0, 4.0])],
    )
    calls = []
    ns = _forwarding_pushdown_namespace(tmp_path, "t", f"vec-offset:{tmp_path}", calls)

    if asynchronous:
        adb = lancedb.AsyncLanceNamespaceDBConnection(
            ns, namespace_client_pushdown_operations=["QueryTable"]
        )
        table = await adb.open_table("t")
        result = await table._execute_arrow(
            Query(vector=vectors, columns=["id"], limit=2, offset=1)
        )
    else:
        db = LanceNamespaceDBConnection(
            ns, namespace_client_pushdown_operations=["QueryTable"]
        )
        table = db.open_table("t")
        result = table.search(vectors).select(["id"]).limit(2).offset(1).to_arrow()

    assert calls == []
    if isinstance(vectors[0], list):
        hits = zip(result["query_index"].to_pylist(), result["id"].to_pylist())
        assert sorted(hits) == expected
    else:
        assert result["id"].to_pylist() == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "entry",
    [
        "to_arrow",
        "to_arrow_descriptions",
        "execute_arrow",
        "head",
        "count_rows",
        "fts_count_rows",
    ],
)
async def test_namespace_pushdown_async_arrow_probes_rte_once(tmp_path, entry):
    pytest.importorskip("lance.namespace")

    sync_table = lancedb.connect(tmp_path).create_table(
        "t",
        [{"id": 1, "text": "hello world"}, {"id": 2, "text": "hello lance"}],
    )
    if entry == "fts_count_rows":
        sync_table.create_index("text", config=FTS())

    calls = []
    ns = _forwarding_pushdown_namespace(
        tmp_path, "t", f"rte-once-async:{tmp_path}", calls
    )
    adb = lancedb.AsyncLanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    )
    table = await adb.open_table("t")
    real_inner = table._inner
    probes = 0

    class FlippingInner:
        def __getattr__(self, name):
            return getattr(real_inner, name)

        def _has_rte_spec_sync(self):
            raise AssertionError("sync RTE probe must not run on the event loop")

        async def _has_rte_spec(self):
            nonlocal probes
            probes += 1
            return probes > 1

    table._inner = FlippingInner()

    if entry == "to_arrow":
        result = await table.to_arrow()
    elif entry == "to_arrow_descriptions":
        result = await table.to_arrow(blob_mode="descriptions")
    elif entry == "execute_arrow":
        result = await table._execute_arrow(Query())
    elif entry == "head":
        result = await table.head(2)
    elif entry == "count_rows":
        result = await table.count_rows()
    else:
        result = await table.query().nearest_to_text("hello").count_rows()

    if hasattr(result, "close"):
        result.close()
        pytest.fail(f"{entry} returned an unawaited coroutine: {result!r}")

    if entry in ("count_rows", "fts_count_rows"):
        assert result == 2
    else:
        assert isinstance(result, pa.Table)
        assert sorted(result["id"].to_pylist()) == [1, 2]
    assert probes == 1
    assert len(calls) == 1


@pytest.mark.parametrize("entry", ["execute_arrow", "head"])
def test_namespace_pushdown_sync_execute_arrow_probes_rte_once(tmp_path, entry):
    pytest.importorskip("lance.namespace")

    lancedb.connect(tmp_path).create_table("t", [{"id": 1}, {"id": 2}])
    calls = []
    ns = _forwarding_pushdown_namespace(
        tmp_path, "t", f"rte-once-sync:{tmp_path}", calls
    )
    db = LanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    )
    table = db.open_table("t")
    real_inner = table._table._inner
    probes = 0

    class CountingInner:
        def __getattr__(self, name):
            return getattr(real_inner, name)

        def _has_rte_spec_sync(self):
            nonlocal probes
            probes += 1
            return False

    table._table._inner = CountingInner()

    result = (
        table._execute_arrow(Query()) if entry == "execute_arrow" else table.head(2)
    )

    assert isinstance(result, pa.Table)
    assert sorted(result["id"].to_pylist()) == [1, 2]
    assert probes == 1
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_async_namespace_to_lance_runs_off_event_loop(tmp_path):
    import threading

    pytest.importorskip("lance.namespace")
    from lance.namespace import DirectoryNamespace

    lancedb.connect(tmp_path).create_table("t", [{"id": 1}])
    describe_threads = []

    class RecordingNamespace(DirectoryNamespace):
        def describe_table(self, request):
            describe_threads.append(threading.get_ident())
            return super().describe_table(request)

    ns = RecordingNamespace(root=str(tmp_path), manifest_enabled="false")
    adb = lancedb.AsyncLanceNamespaceDBConnection(ns)
    table = await adb.open_table("t")
    describe_threads.clear()

    loop_thread = threading.get_ident()
    dataset = await table.to_lance()

    assert dataset.count_rows() == 1
    assert describe_threads
    assert loop_thread not in describe_threads


class _RecordingDirectoryNamespace(LanceNamespace):
    """DirectoryNamespace delegate recording requests and response sizes."""

    def __init__(self, root, table_name="t"):
        from lance.namespace import DirectoryNamespace

        self.root = Path(root)
        self.table_name = table_name
        self.backend = DirectoryNamespace(root=str(root), manifest_enabled="false")
        self.requests = []
        self.response_sizes = []

    def namespace_id(self):
        return f"recording:{self.root}"

    def describe_table(self, request):
        return DescribeTableResponse(
            location=str(self.root / f"{self.table_name}.lance")
        )

    def query_table(self, request):
        self.requests.append(request)
        data = self.backend.query_table(request).data
        self.response_sizes.append(len(data))
        return data

    def count_table_rows(self, request):
        return self.backend.count_table_rows(request)


def test_count_table_rows_response_normalization():
    """The response model and bare-number REST shapes count identically."""
    import numpy as np
    from lance_namespace_urllib3_client.models.count_table_rows_response import (
        CountTableRowsResponse,
    )

    assert _normalize_count_table_rows_response(CountTableRowsResponse(count=42)) == 42
    assert _normalize_count_table_rows_response(CountTableRowsResponse(count=0)) == 0
    assert _normalize_count_table_rows_response(42) == 42
    assert _normalize_count_table_rows_response({"count": 7}) == 7

    class DumpedResponse:
        def model_dump(self):
            return {"count": 5}

    assert _normalize_count_table_rows_response(DumpedResponse()) == 5
    assert _normalize_count_table_rows_response(np.int64(9)) == 9

    class AttrResponse:
        def __init__(self, count):
            self.count = count

    class CustomDumpedResponse:
        def __init__(self, count):
            self._count = count

        def model_dump(self):
            return {"count": self._count}

    for malformed in (
        object(),
        None,
        True,
        False,
        np.bool_(True),
        1.9,
        "42",
        {"count": True},
        {"count": False},
        {"count": np.bool_(True)},
        {"count": 1.9},
        {"count": "42"},
        AttrResponse(True),
        AttrResponse(1.9),
        AttrResponse("42"),
        CustomDumpedResponse(True),
        CustomDumpedResponse(1.9),
        CustomDumpedResponse("42"),
    ):
        with pytest.raises(TypeError):
            _normalize_count_table_rows_response(malformed)


def test_count_via_namespace_accepts_response_model():
    from lance_namespace_urllib3_client.models.count_table_rows_response import (
        CountTableRowsResponse,
    )

    class ModelNamespace(LanceNamespace):
        def namespace_id(self):
            return "model-count"

        def count_table_rows(self, request):
            assert request.id == ["t"]
            return CountTableRowsResponse(count=42)

    assert _count_via_namespace(ModelNamespace(), ["t"], None) == 42


def test_count_via_namespace_unsupported_falls_back_to_query_table():
    """A QueryTable-only client inherits the unsupported count; fall back."""
    requests = []

    class QueryOnlyNamespace(LanceNamespace):
        def namespace_id(self):
            return "query-only"

        def query_table(self, request):
            requests.append(request)
            return _ipc_file(pa.table({"id": [1, 2, 3]}))

    # count_table_rows is inherited: it raises
    # UnsupportedOperationError("Not supported: count_table_rows").
    count = _count_via_namespace(QueryOnlyNamespace(), ["t"], None, bounded_column="id")
    assert count == 3
    assert len(requests) == 1
    assert requests[0].columns.column_names == ["id"]


def test_count_via_namespace_unsupported_without_fallback_column_uses_row_id():
    requests = []

    class QueryOnlyNamespace(LanceNamespace):
        def namespace_id(self):
            return "query-only"

        def query_table(self, request):
            requests.append(request)
            return _ipc_file(pa.table({"_rowid": [1, 2, 3]}))

    # Without a bounded fallback column the count projects the
    # ``_rowid`` system column instead of transferring payloads
    # through QueryTable.
    count = _count_via_namespace(QueryOnlyNamespace(), ["t"], None)
    assert count == 3
    assert len(requests) == 1
    assert requests[0].columns.column_names == ["_rowid"]


def test_count_via_namespace_authorization_failure_propagates():
    """Authorization failures must not fall back to QueryTable."""
    from lance_namespace import PermissionDeniedError

    class DeniedNamespace(LanceNamespace):
        def namespace_id(self):
            return "denied"

        def count_table_rows(self, request):
            raise PermissionDeniedError("denied")

        def query_table(self, request):
            raise AssertionError("authorization failure must not fall back")

    with pytest.raises(PermissionDeniedError):
        _count_via_namespace(DeniedNamespace(), ["t"], None, bounded_column="id")


def test_namespace_count_rows_propagates_client_attribute_error(tmp_path):
    pytest.importorskip("lance.namespace")

    class BrokenCountNamespace(_RecordingDirectoryNamespace):
        def count_table_rows(self, request):
            raise AttributeError("missing count response field")

    lancedb.connect(tmp_path).create_table("t", [{"id": 1}])
    ns = BrokenCountNamespace(tmp_path)
    table = LanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("t")

    with pytest.raises(AttributeError, match="missing count response field"):
        table.count_rows()
    assert not ns.requests


def test_namespace_count_rows_does_not_transfer_payloads(tmp_path):
    """count_rows must not download payload columns (gatekeeper #5038)."""
    pytest.importorskip("lance.namespace")
    lancedb.connect(tmp_path).create_table(
        "t", [{"id": i, "payload": bytes([i]) * 1024 * 1024} for i in range(16)]
    )
    ns = _RecordingDirectoryNamespace(tmp_path)
    db = LanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    )
    table = db.open_table("t")

    assert table.count_rows() == 16
    assert table.count_rows("id >= 8") == 8
    # Scalar counts cross no QueryTable payload; any fallback request
    # projects only the cheapest column.
    for request, size in zip(ns.requests, ns.response_sizes):
        assert size < 1024 * 1024
        assert request.columns is not None
        assert request.columns.column_names == ["id"]


@pytest.mark.asyncio
async def test_async_namespace_count_rows_does_not_transfer_payloads(tmp_path):
    pytest.importorskip("lance.namespace")
    lancedb.connect(tmp_path).create_table(
        "t", [{"id": i, "payload": bytes([i]) * 1024 * 1024} for i in range(16)]
    )
    ns = _RecordingDirectoryNamespace(tmp_path)
    db = LanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    )
    table = db.open_table("t")._table

    assert await table.count_rows() == 16
    for request, size in zip(ns.requests, ns.response_sizes):
        assert size < 1024 * 1024
        assert request.columns is not None
        assert request.columns.column_names == ["id"]


def test_namespace_fts_count_does_not_transfer_payloads(tmp_path):
    pytest.importorskip("lance.namespace")
    table = lancedb.connect(tmp_path).create_table(
        "t",
        [
            {"id": i, "text": "gripper", "payload": bytes([i]) * 256 * 1024}
            for i in range(8)
        ],
    )
    table.create_index("text", config=FTS())
    ns = _RecordingDirectoryNamespace(tmp_path)
    db = LanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    )
    pushed = db.open_table("t")

    assert pushed.search("gripper", query_type="fts").count_rows() == 8
    assert ns.requests
    for request, size in zip(ns.requests, ns.response_sizes):
        assert size < 256 * 1024
        columns = request.columns.column_names if request.columns else None
        assert columns == ["_score"]


def test_branch_vector_offset_not_pushed_down_short(tmp_path):
    """Branch vector limit(2).offset(1) must return a full page of 2."""
    pytest.importorskip("lance.namespace")
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "t",
        [
            {"id": 1, "vector": [0.0, 0.0]},
            {"id": 2, "vector": [1.0, 0.0]},
            {"id": 3, "vector": [2.0, 0.0]},
        ],
    )
    table.branches.create("exp", from_version=1)
    ns = _RecordingDirectoryNamespace(tmp_path)
    pushed_db = LanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    )
    pushed_branch = pushed_db.open_table("t", branch="exp")

    result = pushed_branch.search([0.0, 0.0]).limit(2).offset(1).to_arrow()
    assert result["id"].to_pylist() == [2, 3]
    # The offset page must not be served by a k=limit namespace request.
    for request in ns.requests:
        assert not (request.k == 2 and request.offset)


def test_live_branch_hybrid_legs_share_one_snapshot(tmp_path):
    """Both pushed hybrid legs must carry one pinned branch version."""
    pytest.importorskip("lance.namespace")
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "t",
        [
            {"id": 1, "vector": [0.0, 0.0], "text": "hello world"},
            {"id": 2, "vector": [1.0, 1.0], "text": "hello there"},
            {"id": 3, "vector": [2.0, 2.0], "text": "hello again"},
        ],
    )
    table.create_index("text", config=FTS())
    branch = table.branches.create("exp", from_version=table.version)
    branch_version = branch.version

    ns = _RecordingDirectoryNamespace(tmp_path)
    pushed_db = LanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    )
    pushed_branch = pushed_db.open_table("t", branch="exp")

    result = (
        pushed_branch.search(query_type="hybrid")
        .vector([0.0, 0.0])
        .text("hello")
        .limit(3)
        .to_arrow()
    )
    assert set(result["id"].to_pylist()) == {1, 2, 3}
    assert len(ns.requests) == 2
    for request in ns.requests:
        assert request.branch == "exp"
        assert request.version == branch_version


def test_live_branch_hybrid_commit_between_legs_stays_pinned(tmp_path):
    """A commit landing between the leg reads must not enter the result."""
    pytest.importorskip("lance.namespace")
    from lance.namespace import DirectoryNamespace

    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "t",
        [
            {"id": 1, "vector": [0.0, 0.0], "text": "hello world"},
            {"id": 2, "vector": [1.0, 1.0], "text": "hello there"},
        ],
    )
    table.create_index("text", config=FTS())
    branch = table.branches.create("exp", from_version=table.version)
    backend = DirectoryNamespace(root=str(tmp_path), manifest_enabled="false")
    requests = []
    committed = []

    class CommittingNamespace(LanceNamespace):
        def namespace_id(self):
            return f"committing:{tmp_path}"

        def describe_table(self, request):
            return DescribeTableResponse(location=str(tmp_path / "t.lance"))

        def query_table(self, request):
            requests.append(request)
            data = backend.query_table(request).data
            if not committed:
                committed.append(True)
                # Land a commit on the branch after the first leg read.
                branch.add([{"id": 3, "vector": [0.1, 0.1], "text": "hello late"}])
            return data

    pushed_db = LanceNamespaceDBConnection(
        CommittingNamespace(), namespace_client_pushdown_operations=["QueryTable"]
    )
    pushed_branch = pushed_db.open_table("t", branch="exp")

    result = (
        pushed_branch.search(query_type="hybrid")
        .vector([0.0, 0.0])
        .text("hello")
        .limit(3)
        .to_arrow()
    )
    assert committed, "the between-legs commit must actually land"
    assert 3 not in result["id"].to_pylist()
    versions = {request.version for request in requests}
    assert len(versions) == 1
    assert versions != {None}


@pytest.mark.asyncio
async def test_async_failed_restore_keeps_native_pin(tmp_path):
    """A failed restore must not silently change later reads (gatekeeper)."""
    pytest.importorskip("lance.namespace")
    from lancedb.namespace import AsyncLanceNamespaceDBConnection

    source = lancedb.connect(tmp_path).create_table("t", [{"id": 10}])
    exp = source.branches.create("exp")
    exp.tags.create("exp_v1", 1)
    exp.add([{"id": 99}])

    ns = _RecordingDirectoryNamespace(tmp_path)
    db = AsyncLanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    )
    table = await db.open_table("t")
    with pytest.raises(ValueError, match="cannot restore"):
        await table.restore("exp_v1")
    # The native handle stays pinned to exp@1 after the failed restore;
    # Python dispatch must send that pin instead of reading latest.
    assert await table.version() == 1
    result = await table.to_arrow()
    assert result["id"].to_pylist() == [10]
    assert ns.requests[-1].branch == "exp"
    assert ns.requests[-1].version == 1
    assert await table.count_rows() == 1


def test_sync_failed_restore_keeps_native_pin(tmp_path):
    """Sync counterpart: a failed restore keeps reading the pinned snapshot."""
    pytest.importorskip("lance.namespace")
    source = lancedb.connect(tmp_path).create_table("t", [{"id": 10}])
    exp = source.branches.create("exp")
    exp.tags.create("exp_v1", 1)
    exp.add([{"id": 99}])

    ns = _RecordingDirectoryNamespace(tmp_path)
    db = LanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    )
    table = db.open_table("t")
    with pytest.raises(ValueError, match="cannot restore"):
        table.restore("exp_v1")
    assert table.version == 1
    assert table.to_arrow()["id"].to_pylist() == [10]
    assert ns.requests[-1].branch == "exp"
    assert ns.requests[-1].version == 1


def test_pinned_branch_recreation_fails_clearly_python_dispatch(tmp_path):
    """A pinned snapshot must not silently retarget a recreated branch."""
    pytest.importorskip("lance.namespace")
    source = lancedb.connect(tmp_path).create_table("t", [{"id": 10}])
    exp = source.branches.create("exp")
    exp.add([{"id": 99}])

    ns = _RecordingDirectoryNamespace(tmp_path)
    db = LanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    )
    pinned = db.open_table("t", branch="exp", version=2)
    assert pinned.to_arrow()["id"].to_pylist() == [10, 99]

    source.branches.delete("exp")
    source.branches.create("exp", from_version=1).add([{"id": 777}])

    with pytest.raises(RuntimeError, match="deleted and recreated"):
        pinned.to_arrow()
    with pytest.raises(RuntimeError, match="deleted and recreated"):
        pinned.count_rows()


def test_pinned_branch_recreation_fails_clearly_rust_dispatch(tmp_path):
    """Rust-routed dispatch applies the same branch-incarnation check."""
    pytest.importorskip("lance.namespace")
    setup = lancedb.connect_namespace("dir", {"root": str(tmp_path)})
    source = setup.create_table("t", [{"id": 10}])
    exp = source.branches.create("exp")
    exp.add([{"id": 99}])

    db = lancedb.connect_namespace(
        "dir",
        {"root": str(tmp_path)},
        namespace_client_pushdown_operations=["QueryTable"],
    )
    pinned = db.open_table("t", branch="exp", version=2)
    assert pinned.to_arrow()["id"].to_pylist() == [10, 99]

    source.branches.delete("exp")
    source.branches.create("exp", from_version=1).add([{"id": 777}])

    with pytest.raises(RuntimeError, match="deleted and recreated"):
        pinned.to_arrow()
    with pytest.raises(RuntimeError, match="deleted and recreated"):
        pinned.count_rows()


class _QueryTableOnlyRecordingNamespace(_RecordingDirectoryNamespace):
    """Recording namespace without the scalar count operation."""

    def count_table_rows(self, request):
        from lance_namespace import UnsupportedOperationError

        raise UnsupportedOperationError("Not supported: count_table_rows")


def test_payload_only_count_uses_row_id_python_dispatch(tmp_path):
    """Payload-only schemas count via the ``_rowid`` system column."""
    pytest.importorskip("lance.namespace")
    lancedb.connect(tmp_path).create_table(
        "t", [{"payload": bytes([i]) * 1024 * 1024} for i in range(16)]
    )
    ns = _QueryTableOnlyRecordingNamespace(tmp_path)
    db = LanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    )
    table = db.open_table("t")

    assert table.count_rows() == 16
    # The fallback projects only ``_rowid``; no payload transfers.
    assert len(ns.requests) == 1
    assert ns.requests[0].columns.column_names == ["_rowid"]
    assert all(size < 64 * 1024 for size in ns.response_sizes)


def test_vector_only_count_uses_row_id_python_dispatch(tmp_path):
    """An embedding-vector-only schema likewise counts via ``_rowid``."""
    pytest.importorskip("lance.namespace")
    lancedb.connect(tmp_path).create_table(
        "t", [{"vector": [float(i), 0.0]} for i in range(4)]
    )
    ns = _QueryTableOnlyRecordingNamespace(tmp_path)
    db = LanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    )
    table = db.open_table("t")

    assert table.count_rows() == 4
    assert len(ns.requests) == 1
    assert ns.requests[0].columns.column_names == ["_rowid"]
    assert all(size < 64 * 1024 for size in ns.response_sizes)


def test_payload_only_count_uses_scalar_rust_dispatch(tmp_path):
    """With a scalar count operation, payload-only counts stay O(1)."""
    pytest.importorskip("lance.namespace")
    lancedb.connect(tmp_path).create_table(
        "t", [{"payload": bytes([i]) * 1024 * 1024} for i in range(16)]
    )
    db = lancedb.connect_namespace(
        "dir",
        {"root": str(tmp_path)},
        namespace_client_pushdown_operations=["QueryTable"],
    )
    assert db.open_table("t").count_rows() == 16


class _ReplacingDirectoryNamespace(_RecordingDirectoryNamespace):
    """DirectoryNamespace delegate that replaces branch ``exp`` mid-request.

    When armed, the first ``query_table`` (or ``count_table_rows``,
    with ``replace_on_count``) deletes and recreates ``exp`` before
    delegating, so a request addressed to the original ``exp@2``
    ([10, 99]) is served by the replacement ``exp@2``
    ([10, 777, 888]). With ``scalar_count=False`` the scalar count
    reports unsupported, exercising the QueryTable count fallback.
    """

    def __init__(self, root, source, *, replace_on_count=False, scalar_count=True):
        super().__init__(root)
        self.source = source
        self.replace_on_count = replace_on_count
        self.scalar_count = scalar_count
        self.armed = False
        self.replaced = False

    def _replace_once(self):
        if self.armed and not self.replaced:
            self.replaced = True
            self.source.branches.delete("exp")
            self.source.branches.create("exp", from_version=1).add(
                [{"id": 777}, {"id": 888}]
            )

    def query_table(self, request):
        if not self.replace_on_count:
            self._replace_once()
        return super().query_table(request)

    def count_table_rows(self, request):
        if not self.scalar_count:
            from lance_namespace import UnsupportedOperationError

            raise UnsupportedOperationError("Not supported: count_table_rows")
        if self.replace_on_count:
            self._replace_once()
        return super().count_table_rows(request)


def _pinned_table_with_replacing_namespace(tmp_path, ns, route, branch="exp"):
    """Open a handle pinned to version 2 of ``branch`` ([10, 99]) through ``ns``."""
    db = LanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    )
    pinned = db.open_table("t", branch=branch, version=2)
    if route == "native":
        # Route dispatch through Rust, which calls the same Python
        # namespace client through the language bridge.
        pinned._route_pushdown_to_rust = True
        pinned._table._route_pushdown_to_rust = True
    return pinned


@pytest.mark.parametrize("route", ["python", "native"])
def test_mid_request_branch_replacement_rejected_query(tmp_path, route):
    """A replacement landing mid-request must not retarget a pinned read."""
    pytest.importorskip("lance.namespace")
    source = lancedb.connect(tmp_path).create_table("t", [{"id": 10}])
    source.branches.create("exp").add([{"id": 99}])

    ns = _ReplacingDirectoryNamespace(tmp_path, source)
    pinned = _pinned_table_with_replacing_namespace(tmp_path, ns, route)
    assert pinned.to_arrow()["id"].to_pylist() == [10, 99]

    ns.armed = True
    with pytest.raises(RuntimeError, match="deleted and recreated"):
        pinned.to_arrow()
    assert ns.replaced, "the mid-request replacement must actually land"


@pytest.mark.parametrize("route", ["python", "native"])
def test_mid_request_branch_replacement_rejected_scalar_count(tmp_path, route):
    """The scalar count of a replacement branch must not be returned."""
    pytest.importorskip("lance.namespace")
    source = lancedb.connect(tmp_path).create_table("t", [{"id": 10}])
    source.branches.create("exp").add([{"id": 99}])

    ns = _ReplacingDirectoryNamespace(tmp_path, source, replace_on_count=True)
    pinned = _pinned_table_with_replacing_namespace(tmp_path, ns, route)
    assert pinned.count_rows() == 2

    ns.armed = True
    with pytest.raises(RuntimeError, match="deleted and recreated"):
        pinned.count_rows()
    assert ns.replaced, "the mid-request replacement must actually land"


@pytest.mark.parametrize("route", ["python", "native"])
def test_mid_request_branch_replacement_rejected_fallback_count(tmp_path, route):
    """The bounded QueryTable fallback count is guarded the same way."""
    pytest.importorskip("lance.namespace")
    source = lancedb.connect(tmp_path).create_table("t", [{"id": 10}])
    source.branches.create("exp").add([{"id": 99}])

    ns = _ReplacingDirectoryNamespace(tmp_path, source, scalar_count=False)
    pinned = _pinned_table_with_replacing_namespace(tmp_path, ns, route)
    assert pinned.count_rows() == 2

    ns.armed = True
    with pytest.raises(RuntimeError, match="deleted and recreated"):
        pinned.count_rows()
    assert ns.replaced, "the mid-request replacement must actually land"


class _RecreatingDirectoryNamespace(_ReplacingDirectoryNamespace):
    """Drops and recreates the whole table instead of branch ``exp``."""

    def _replace_once(self):
        if self.armed and not self.replaced:
            self.replaced = True
            db = lancedb.connect(self.root)
            db.drop_table("t")
            db.create_table("t", [{"id": 777}]).add([{"id": 888}])


@pytest.mark.parametrize("route", ["python", "native"])
@pytest.mark.parametrize("read", ["rows", "count", "fallback_count"])
def test_mid_request_table_replacement_rejected(tmp_path, route, read):
    """A pinned version of main must not be read from a recreated table."""
    pytest.importorskip("lance.namespace")
    source = lancedb.connect(tmp_path).create_table("t", [{"id": 10}])
    source.add([{"id": 99}])

    ns = _RecreatingDirectoryNamespace(
        tmp_path,
        source,
        replace_on_count=read == "count",
        scalar_count=read != "fallback_count",
    )
    pinned = _pinned_table_with_replacing_namespace(tmp_path, ns, route, branch=None)

    def run():
        return len(pinned.to_arrow()) if read == "rows" else pinned.count_rows()

    assert run() == 2
    # Later writes do not replace the version that is checked out.
    source.add([{"id": 100}])
    assert run() == 2

    ns.armed = True
    with pytest.raises(SnapshotVerificationError, match="dropped or created again"):
        run()
    assert ns.replaced, "the mid-request replacement must actually land"
    # The table stays replaced, so later reads fail too.
    with pytest.raises(SnapshotVerificationError, match="dropped or created again"):
        run()


@pytest.mark.parametrize("route", ["python", "native"])
@pytest.mark.parametrize("filter", [None, "id > 0"])
def test_block_setup_of_a_replaced_table_fails(tmp_path, route, filter):
    """The setup of block reads counts or filters rows through the namespace."""
    pytest.importorskip("lance.namespace")
    pytest.importorskip("torch")
    from lancedb.streaming import StreamingDataset

    source = lancedb.connect(tmp_path).create_table("t", [{"id": 10}])
    source.add([{"id": 99}])
    ns = _RecreatingDirectoryNamespace(
        tmp_path, source, replace_on_count=filter is None
    )
    pinned = _pinned_table_with_replacing_namespace(tmp_path, ns, route, branch=None)

    def build():
        return StreamingDataset(
            pinned,
            block_size=2,
            num_splits=1,
            filter=filter,
            connection_factory=lambda name: pinned,
        )

    assert len(list(build())) == 2
    ns.armed = True
    with pytest.raises(SnapshotVerificationError):
        list(build())
    assert ns.replaced, "the setup must go through the namespace"


class _HookDirectoryNamespace(_RecordingDirectoryNamespace):
    """Recording namespace running a one-shot hook inside dispatch.

    The hook runs after the request arrives but before the backend
    serves it, so a branch replacement in the hook lands while the
    request is in flight. With ``scalar_count=False`` the scalar count
    reports unsupported, exercising the QueryTable count fallback.
    """

    def __init__(self, root, *, scalar_count=True):
        super().__init__(root)
        self.scalar_count = scalar_count
        self.before_dispatch = None
        self.count_requests = []

    def _run_hook(self):
        if self.before_dispatch is not None:
            hook, self.before_dispatch = self.before_dispatch, None
            hook()

    def query_table(self, request):
        self._run_hook()
        return super().query_table(request)

    def count_table_rows(self, request):
        if not self.scalar_count:
            from lance_namespace import UnsupportedOperationError

            raise UnsupportedOperationError("Not supported: count_table_rows")
        self.count_requests.append(request)
        self._run_hook()
        return super().count_table_rows(request)


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["query", "scalar_count", "fallback_count"])
async def test_async_namespace_dispatch_off_event_loop(tmp_path, operation):
    """A synchronous namespace request must leave the caller's loop free."""
    from threading import get_ident

    pytest.importorskip("lance.namespace")
    lancedb.connect(tmp_path).create_table("t", [{"id": 1}])
    ns = _HookDirectoryNamespace(tmp_path, scalar_count=operation != "fallback_count")
    table = await lancedb.AsyncLanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("t")
    dispatch_threads = []
    ns.before_dispatch = lambda: dispatch_threads.append(get_ident())

    if operation == "query":
        assert (await table.to_arrow())["id"].to_pylist() == [1]
    else:
        assert await table.count_rows() == 1
    assert dispatch_threads and get_ident() not in dispatch_threads


def _replace_exp_branch(source):
    source.branches.delete("exp")
    source.branches.create("exp", from_version=1).add([{"id": 777}, {"id": 888}])


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["query", "scalar_count", "fallback_count"])
async def test_checkout_before_atomic_capture_forwards_captured_snapshot(
    tmp_path, operation
):
    """A checkout racing dispatch cannot tear selectors from identity.

    The barrier pauses before the atomic capture, so the concurrent
    checkout to main lands first and the capture must sample main
    whole: the request forwards main@1 and returns its rows, never
    the replacement exp@2 served after the branch is recreated
    inside the namespace call. Sampling selectors and identity
    separately forwarded exp@2 with main's missing guard here and
    returned the replacement data.
    """
    pytest.importorskip("lance.namespace")
    from lancedb.namespace import AsyncLanceNamespaceDBConnection

    source = lancedb.connect(tmp_path).create_table("t", [{"id": 10}])
    source.tags.create("main_v1", 1)
    source.branches.create("exp").add([{"id": 99}])
    ns = _HookDirectoryNamespace(tmp_path, scalar_count=operation != "fallback_count")
    table = await AsyncLanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("t", branch="exp", version=2)

    entered, release = asyncio.Event(), asyncio.Event()
    if operation == "query":
        capture = table._capture_snapshot_selectors

        async def paused_capture(pinned_version=None):
            entered.set()
            await release.wait()
            return await capture(pinned_version)

        table._capture_snapshot_selectors = paused_capture
    else:
        capture = table._capture_count_snapshot

        async def paused_capture():
            entered.set()
            await release.wait()
            return await capture()

        table._capture_count_snapshot = paused_capture
    ns.before_dispatch = lambda: _replace_exp_branch(source)
    task = asyncio.create_task(
        table.to_arrow() if operation == "query" else table.count_rows()
    )
    await asyncio.wait_for(entered.wait(), 10)
    await table.checkout("main_v1")
    assert table._querytable_selectors() == (None, 1)
    release.set()
    result = await asyncio.wait_for(task, 20)

    if operation == "query":
        assert result["id"].to_pylist() == [10]
        assert ns.requests[-1].branch is None
        assert ns.requests[-1].version == 1
    else:
        assert result == 1
        if operation == "scalar_count":
            assert ns.count_requests[-1].branch is None
            assert ns.count_requests[-1].version == 1
        else:
            assert ns.requests[-1].branch is None
            assert ns.requests[-1].version == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["query", "scalar_count", "fallback_count"])
async def test_checkout_after_atomic_capture_keeps_captured_identity(
    tmp_path, operation
):
    """The captured identity survives a checkout after capture.

    The barrier pauses after the atomic capture has sampled exp@2
    with its guard. A concurrent checkout to main must not drop or
    retarget that guard: the request still forwards exp@2, and the
    replacement landing inside the namespace call is rejected
    instead of returning replacement rows or a replacement count.
    """
    pytest.importorskip("lance.namespace")
    from lancedb.namespace import AsyncLanceNamespaceDBConnection

    source = lancedb.connect(tmp_path).create_table("t", [{"id": 10}])
    source.tags.create("main_v1", 1)
    source.branches.create("exp").add([{"id": 99}])
    ns = _HookDirectoryNamespace(tmp_path, scalar_count=operation != "fallback_count")
    table = await AsyncLanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("t", branch="exp", version=2)

    entered, release = asyncio.Event(), asyncio.Event()
    if operation == "query":
        capture = table._capture_snapshot_selectors

        async def paused_capture(pinned_version=None):
            captured = await capture(pinned_version)
            entered.set()
            await release.wait()
            return captured

        table._capture_snapshot_selectors = paused_capture
    else:
        capture = table._capture_count_snapshot

        async def paused_capture():
            captured = await capture()
            entered.set()
            await release.wait()
            return captured

        table._capture_count_snapshot = paused_capture
    ns.before_dispatch = lambda: _replace_exp_branch(source)
    task = asyncio.create_task(
        table.to_arrow() if operation == "query" else table.count_rows()
    )
    await asyncio.wait_for(entered.wait(), 10)
    await table.checkout("main_v1")
    assert table._querytable_selectors() == (None, 1)
    release.set()
    with pytest.raises(RuntimeError, match="deleted and recreated"):
        await asyncio.wait_for(task, 20)

    if operation == "scalar_count":
        assert ns.count_requests[-1].branch == "exp"
        assert ns.count_requests[-1].version == 2
    else:
        assert ns.requests[-1].branch == "exp"
        assert ns.requests[-1].version == 2


@pytest.mark.parametrize("pause_after_capture", [False, True])
@pytest.mark.parametrize("operation", ["query", "scalar_count"])
def test_sync_checkout_racing_atomic_capture(tmp_path, operation, pause_after_capture):
    """Sync dispatch binds selectors and identity the same way.

    A worker thread runs the read while the main thread checks out
    to main at the capture barrier. Pausing before capture forwards
    the captured main snapshot; pausing after capture forwards
    exp@2 with its guard, so the mid-request replacement is
    rejected. Replacement data is never returned either way.
    """
    pytest.importorskip("lance.namespace")
    import threading

    source = lancedb.connect(tmp_path).create_table("t", [{"id": 10}])
    source.tags.create("main_v1", 1)
    source.branches.create("exp").add([{"id": 99}])
    ns = _HookDirectoryNamespace(tmp_path)
    db = LanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    )
    table = db.open_table("t", branch="exp", version=2)

    entered, release = threading.Event(), threading.Event()
    if operation == "query":
        capture = table._capture_snapshot_selectors

        def paused_capture(pinned_version=None):
            if pause_after_capture:
                captured = capture(pinned_version)
                entered.set()
                release.wait(timeout=20)
                return captured
            entered.set()
            release.wait(timeout=20)
            return capture(pinned_version)

        table._capture_snapshot_selectors = paused_capture
    else:
        capture = table._capture_count_snapshot

        def paused_capture():
            if pause_after_capture:
                captured = capture()
                entered.set()
                release.wait(timeout=20)
                return captured
            entered.set()
            release.wait(timeout=20)
            return capture()

        table._capture_count_snapshot = paused_capture
    ns.before_dispatch = lambda: _replace_exp_branch(source)

    outcome = {}

    def run_read():
        try:
            outcome["result"] = (
                table.to_arrow() if operation == "query" else table.count_rows()
            )
        except BaseException as error:  # noqa: BLE001 - asserted below
            outcome["error"] = error

    worker = threading.Thread(target=run_read)
    worker.start()
    assert entered.wait(timeout=20), "dispatch must reach the capture barrier"
    table.checkout("main_v1")
    assert table._querytable_selectors() == (None, 1)
    release.set()
    worker.join(timeout=30)
    assert not worker.is_alive(), "dispatch must finish after the barrier opens"

    if pause_after_capture:
        assert isinstance(outcome.get("error"), RuntimeError), outcome
        assert "deleted and recreated" in str(outcome["error"])
    else:
        assert "error" not in outcome, outcome
        if operation == "query":
            assert outcome["result"]["id"].to_pylist() == [10]
        else:
            assert outcome["result"] == 1


def test_hybrid_checkout_between_legs_keeps_one_snapshot(tmp_path):
    """A checkout between hybrid legs must not mix branches (gatekeeper).

    The namespace checks the handle out to main inside the first leg's
    request. Both legs must still read the exp snapshot captured
    before either leg executed, so the result is exp's rows and every
    request carries the same (branch, version).
    """
    pytest.importorskip("lance.namespace")
    source = lancedb.connect(tmp_path).create_table(
        "t", [{"id": 10, "vector": [0.0, 0.0], "text": "hello base"}]
    )
    source.create_index("text", config=FTS())
    exp = source.branches.create("exp", from_version=source.version)
    exp.add([{"id": 99, "vector": [1.0, 0.0], "text": "hello exp"}])
    source.add(
        [
            {"id": 777, "vector": [2.0, 0.0], "text": "hello main"},
            {"id": 888, "vector": [3.0, 0.0], "text": "hello extra"},
        ]
    )
    source.tags.create("main_selected", source.version)

    requests = []

    class CheckoutOnFirstRequestNamespace(_RecordingDirectoryNamespace):
        def query_table(self, request):
            requests.append(request)
            if len(requests) == 1:
                table.checkout("main_selected")
            return super().query_table(request)

    ns = CheckoutOnFirstRequestNamespace(tmp_path)
    table = LanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("t", branch="exp", version=exp.version)
    result = (
        table.search(query_type="hybrid")
        .vector([0.0, 0.0])
        .text("hello")
        .limit(10)
        .to_arrow()
    )
    assert {(r.branch, r.version) for r in requests} == {("exp", exp.version)}
    assert set(result["id"].to_pylist()) == {10, 99}


@pytest.mark.asyncio
async def test_native_hybrid_pin_is_independent_of_checkout(tmp_path):
    """The native hybrid pin binds both legs to one snapshot handle.

    After pinning, checking the parent handle out to main must not
    retarget the second leg: both legs read the exp snapshot.
    """
    pytest.importorskip("lance.namespace")
    from lancedb._lancedb import _pin_hybrid_snapshot

    source = lancedb.connect(tmp_path).create_table(
        "t", [{"id": 10, "vector": [0.0, 0.0], "text": "hello base"}]
    )
    source.create_index("text", config=FTS())
    exp = source.branches.create("exp", from_version=source.version)
    exp.add([{"id": 99, "vector": [1.0, 0.0], "text": "hello exp"}])
    source.add(
        [
            {"id": 777, "vector": [2.0, 0.0], "text": "hello main"},
            {"id": 888, "vector": [3.0, 0.0], "text": "hello extra"},
        ]
    )
    source.tags.create("main_selected", source.version)

    ns = _RecordingDirectoryNamespace(tmp_path)
    table = await lancedb.AsyncLanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("t", branch="exp", version=exp.version)
    fts = table.query().nearest_to_text("hello").limit(10)
    vector = table.vector_search([0.0, 0.0]).limit(10)
    fts._inner, vector._inner = await _pin_hybrid_snapshot(fts._inner, vector._inner)
    first = await fts.to_arrow()
    await table.checkout("main_selected")
    second = await vector.to_arrow()
    assert set(first["id"].to_pylist()) == {10, 99}
    assert set(second["id"].to_pylist()) == {10, 99}
    assert {(r.branch, r.version) for r in ns.requests} == {("exp", exp.version)}


@pytest.mark.parametrize("route", ["python", "native"])
def test_count_fallback_uses_executed_snapshot_schema(tmp_path, route):
    """Live count fallback width follows the executed snapshot.

    Another handle drops the bounded ``id`` column and renames the
    binary payload to ``id`` after this handle opened. The count must
    resolve the fresh snapshot and project ``_rowid`` for it, not the
    stale bounded ``id`` (which now names 1 MiB payloads).
    """
    pytest.importorskip("lance.namespace")
    source = lancedb.connect(tmp_path).create_table(
        "t", [{"id": 1, "payload": b"x" * (1024 * 1024)}]
    )
    ns = _QueryTableOnlyRecordingNamespace(tmp_path)
    table = LanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("t")
    if route == "native":
        table._route_pushdown_to_rust = True
        table._table._route_pushdown_to_rust = True
    source.drop_columns(["id"])
    source.alter_columns({"path": "payload", "rename": "id"})

    assert table.count_rows() == 1
    assert len(ns.requests) == 1
    assert ns.requests[0].columns.column_names == ["_rowid"]
    assert all(size < 64 * 1024 for size in ns.response_sizes)


@pytest.mark.asyncio
async def test_count_schema_matches_captured_snapshot(tmp_path):
    """Pinned count: schema and selectors come from one capture.

    The count capture is paused after sampling exp (whose schema has
    only a binary ``id`` payload) and the handle is checked out to
    main meanwhile. The executed request must still address exp and
    project ``_rowid``, never main's bounded ``id`` against exp's
    payload column.
    """
    pytest.importorskip("lance.namespace")
    source = lancedb.connect(tmp_path).create_table(
        "t", [{"id": 1, "payload": b"x" * (1024 * 1024)}]
    )
    source.tags.create("main_v1", 1)
    exp = source.branches.create("exp")
    exp.drop_columns(["id"])
    exp.alter_columns({"path": "payload", "rename": "id"})

    ns = _QueryTableOnlyRecordingNamespace(tmp_path)
    table = await lancedb.AsyncLanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("t", branch="exp", version=exp.version)
    capture = table._capture_count_snapshot
    entered, release = asyncio.Event(), asyncio.Event()

    async def paused_capture():
        captured = await capture()
        entered.set()
        await release.wait()
        return captured

    table._capture_count_snapshot = paused_capture
    task = asyncio.create_task(table.count_rows())
    await asyncio.wait_for(entered.wait(), 10)
    await table.checkout("main_v1")
    release.set()
    assert await asyncio.wait_for(task, 20) == 1
    assert len(ns.requests) == 1
    assert (ns.requests[0].branch, ns.requests[0].version) == ("exp", exp.version)
    assert ns.requests[0].columns.column_names == ["_rowid"]
    assert all(size < 64 * 1024 for size in ns.response_sizes)


def test_live_count_uses_fresh_bounded_column(tmp_path):
    """Live count picks the fresh snapshot's bounded column by name.

    The fresh schema renames the bounded column; the fallback must
    project the new name from the executed snapshot, not the stale
    name this handle opened with.
    """
    pytest.importorskip("lance.namespace")
    source = lancedb.connect(tmp_path).create_table(
        "t", [{"id": 1, "payload": b"x" * (1024 * 1024)}]
    )
    ns = _QueryTableOnlyRecordingNamespace(tmp_path)
    table = LanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("t")
    source.alter_columns({"path": "id", "rename": "row_key"})

    assert table.count_rows() == 1
    assert len(ns.requests) == 1
    assert ns.requests[0].columns.column_names == ["row_key"]
    assert all(size < 64 * 1024 for size in ns.response_sizes)


def test_namespace_clone_table_sync(tmp_path):
    props = {"root": str(tmp_path), "manifest_enabled": "true"}
    db = lancedb.connect_namespace("dir", props)
    db.create_table("source", [{"id": 1}, {"id": 2}])
    source_uri = str(tmp_path / "source.lance")

    shallow = db.clone_table("root_shallow", source_uri, is_shallow=True)
    assert shallow.count_rows() == 2
    assert shallow._namespace_path == []

    deep = db.clone_table("root_deep", source_uri, is_shallow=False)
    assert deep.list_bases() == []
    assert deep.count_rows() == 2
    if importlib.util.find_spec("lance") is not None:
        assert deep.to_lance().count_rows() == 2

    with pytest.raises(ValueError, match="already exists"):
        db.clone_table("root_deep", source_uri, is_shallow=False)

    kept = db.clone_table(
        "root_deep", "missing-source.lance", is_shallow=False, exist_ok=True
    )
    assert kept.count_rows() == 2

    db.create_namespace(["child"])
    child_deep = db.clone_table(
        "child_deep",
        source_uri,
        target_namespace_path=["child"],
        is_shallow=False,
    )
    assert child_deep._namespace_path == ["child"]
    assert child_deep.list_bases() == []
    assert child_deep.count_rows() == 2

    db.drop_table("source")
    reopened_root = db.open_table("root_deep")
    reopened_child = db.open_table("child_deep", namespace_path=["child"])
    assert reopened_root.count_rows() == 2
    assert reopened_child.count_rows() == 2


@pytest.mark.parametrize("impl", ["dir", "lance.namespace.DirectoryNamespace"])
def test_namespace_errors_keep_their_code(tmp_path, impl):
    """Clone and create check that a table doesn't exist by its error code."""
    pytest.importorskip("lance.namespace")
    from lance_namespace import DeclareTableRequest

    db = lancedb.connect_namespace(impl, {"root": str(tmp_path)})
    source = db.create_table("source", [{"id": 1}])

    assert db.clone_table("clone", source.uri).count_rows() == 1
    with pytest.raises(ValueError, match="already exists"):
        db.create_table("source", [{"id": 2}])

    db.namespace_client().declare_table(DeclareTableRequest(id=["declared"]))
    assert db.create_table("declared", [{"id": 1}]).count_rows() == 1


def test_namespace_clone_table_preserves_storage_options(tmp_path):
    props = {"root": str(tmp_path), "manifest_enabled": "true"}
    storage_options = {"new_table_enable_stable_row_ids": "true"}
    db = lancedb.connect_namespace("dir", props, storage_options=storage_options)
    db.create_table("source", [{"id": 1}])
    source_uri = str(tmp_path / "source.lance")

    cloned = db.clone_table("cloned", source_uri, is_shallow=True)
    assert cloned._storage_options == storage_options


@pytest.mark.asyncio
async def test_namespace_clone_table_async(tmp_path):
    props = {"root": str(tmp_path), "manifest_enabled": "true"}
    db = lancedb.connect_namespace_async("dir", props)
    await db.create_table("source", [{"id": 1}, {"id": 2}])
    source_uri = str(tmp_path / "source.lance")

    shallow = await db.clone_table("root_shallow", source_uri, is_shallow=True)
    assert await shallow.count_rows() == 2
    assert shallow._namespace_path == []

    deep = await db.clone_table("root_deep", source_uri, is_shallow=False)
    assert await deep.list_bases() == []
    assert await deep.count_rows() == 2

    with pytest.raises(ValueError, match="already exists"):
        await db.clone_table("root_deep", source_uri, is_shallow=False)

    kept = await db.clone_table(
        "root_deep", "missing-source.lance", is_shallow=False, exist_ok=True
    )
    assert await kept.count_rows() == 2

    await db.create_namespace(["child"])
    child_deep = await db.clone_table(
        "child_deep",
        source_uri,
        target_namespace_path=["child"],
        is_shallow=False,
    )
    assert child_deep._namespace_path == ["child"]
    assert await child_deep.list_bases() == []

    await db.drop_table("source")
    reopened_child = await db.open_table("child_deep", namespace_path=["child"])
    assert await reopened_child.count_rows() == 2


def test_namespace_clone_table_rejects_managed_versioning(tmp_path):
    props = {
        "root": str(tmp_path),
        "manifest_enabled": "true",
        "table_version_tracking_enabled": "true",
    }
    db = lancedb.connect_namespace("dir", props)
    db.create_table("source", [{"id": 1}])
    source_uri = str(tmp_path / "source.lance")

    for is_shallow in (True, False):
        with pytest.raises(Exception, match="managed versioning"):
            db.clone_table("mv_target", source_uri, is_shallow=is_shallow)
        # A failed clone leaves its reservation available for retry.
        assert set(db.list_tables().tables) == {"source", "mv_target"}


@pytest.mark.parametrize("route", ["python", "native"])
@pytest.mark.parametrize("replace", [False, True])
@pytest.mark.parametrize("terminal", ["eager", "streaming_legs"])
def test_hybrid_preserves_captured_branch_incarnation(
    tmp_path, route, replace, terminal
):
    """Native-routed hybrid legs keep the captured snapshot and guard.

    The capture hook checks the handle out to main right after the
    shared capture, and optionally deletes and recreates exp at the
    same version. Eager and streaming legs on both dispatch routes
    must read the captured exp snapshot, or fail clearly when the
    branch was recreated: pinning by branch name alone would bind
    the replacement incarnation.
    """
    pytest.importorskip("lance.namespace")
    source = lancedb.connect(tmp_path).create_table(
        "t", [{"id": 10, "vector": [0.0, 0.0], "text": "hello base"}]
    )
    source.create_index("text", config=FTS())
    exp = source.branches.create("exp", from_version=source.version)
    exp.add([{"id": 99, "vector": [1.0, 0.0], "text": "hello original"}])
    selected_version = exp.version
    source.tags.create("main_selected", source.version)

    ns = _RecordingDirectoryNamespace(tmp_path)
    table = LanceNamespaceDBConnection(
        ns, namespace_client_pushdown_operations=["QueryTable"]
    ).open_table("t", branch="exp", version=selected_version)
    if route == "native":
        table._route_pushdown_to_rust = True
        table._table._route_pushdown_to_rust = True
    capture = table._capture_pinned_snapshot

    def replace_after_capture():
        selected = capture()
        table.checkout("main_selected")
        if replace:
            source.branches.delete("exp")
            replacement = source.branches.create("exp", from_version=source.version)
            replacement.add(
                [
                    {"id": 777, "vector": [2.0, 0.0], "text": "hello replacement"},
                    {"id": 888, "vector": [3.0, 0.0], "text": "hello replacement"},
                ]
            )
            assert replacement.version == selected[1] == selected_version
        return selected

    table._capture_pinned_snapshot = replace_after_capture
    hybrid = (
        table.search(query_type="hybrid").vector([0.0, 0.0]).text("hello").limit(10)
    )

    def execute():
        if terminal == "eager":
            return hybrid.to_arrow()
        hybrid._prepare_hybrid_legs(schema=table.schema, late_materialize=False)
        first = hybrid._fts_query.to_batches().read_all()
        second = hybrid._vector_query.to_batches().read_all()
        assert set(first["id"].to_pylist()) == set(second["id"].to_pylist())
        return second

    if replace:
        with pytest.raises(RuntimeError, match="deleted and recreated"):
            execute()
    else:
        result = execute()
        assert set(result["id"].to_pylist()) == {10, 99}
        assert {(r.branch, r.version) for r in ns.requests} == {
            ("exp", selected_version)
        }
