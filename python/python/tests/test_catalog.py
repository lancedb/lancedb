# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from datetime import timedelta
import json
import pickle
import warnings

import pytest

import lancedb
from lancedb.db import AsyncConnection, DBConnection
from lancedb.remote.errors import HttpError
from utils import start_server_thread


@pytest.fixture
def catalog_server():
    requests = []
    responses = []

    class Handler(BaseHTTPRequestHandler):
        def handle_request(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            requests.append(
                (
                    self.path,
                    dict(self.headers.items()),
                    json.loads(body) if body else None,
                )
            )
            status, response = responses.pop(0)
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            if status != 204:
                self.wfile.write(json.dumps(response).encode())

        do_GET = handle_request
        do_POST = handle_request

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = start_server_thread(server, daemon=True)
        try:
            yield f"http://127.0.0.1:{server.server_port}", requests, responses
        finally:
            server.shutdown()
            thread.join()


def test_catalog_sync_scope_and_serialization(catalog_server):
    endpoint, requests, responses = catalog_server
    responses.extend(
        [
            (204, None),
            (200, {}),
            (200, {"tables": []}),
            (200, {"tables": []}),
            (200, {"namespaces": ["team/search"]}),
            (204, None),
        ]
    )
    catalog = lancedb.connect_catalog(
        endpoint,
        api_key="secret",
        sql_host_override="invalid://localhost",
        storage_options={"azure_storage_account_name": "catalog-account"},
        client_config={
            "extra_headers": {
                "X-LanceDB-Database": "wrong",
                "X-LanceDB-Database-Prefix": "wrong",
            }
        },
    )
    assert isinstance(catalog, lancedb.Catalog)
    assert catalog.uri == endpoint
    db = catalog.create_database("team/search", exist_ok=True)
    assert isinstance(db, DBConnection)
    with pytest.raises(ValueError, match="sql_host_override must use"):
        db.execute_query_async("SELECT 1")
    db = catalog.connect_database("team/search")
    assert isinstance(db, DBConnection)
    assert db.table_names() == []
    restored = lancedb.deserialize_conn(db.serialize())
    assert restored.db_name == db.db_name == "team/search"
    assert restored.sql_host_override == "invalid://localhost"
    assert restored.storage_options == {"azure_storage_account_name": "catalog-account"}
    for connection in (db, restored):
        with pytest.raises(ValueError, match="sql_host_override must use"):
            connection.execute_query_async("SELECT 1")
    assert restored.table_names() == []
    assert list(catalog.list_databases()) == ["team/search"]
    catalog.drop_database("team/search", ignore_missing=True, cascade=True)
    assert requests[0][0] == "/v1/namespace/team%2Fsearch/create"
    assert requests[0][2] == {"mode": "ExistOk"}
    assert requests[1][0] == "/v1/namespace/team%2Fsearch/describe"
    assert requests[4][0] == "/v1/namespace/$/list"
    assert requests[5][2] == {"mode": "Skip", "behavior": "Cascade"}
    for i, (_, headers, _) in enumerate(requests):
        headers = {key.lower(): value for key, value in headers.items()}
        assert headers.get("x-lancedb-database") == (
            "team/search" if i in (2, 3) else None
        )
        assert "x-lancedb-database-prefix" not in headers
        assert headers["x-api-key"] == "secret"
        assert headers["x-azure-storage-account-name"] == "catalog-account"


@pytest.mark.asyncio
async def test_catalog_async_and_errors(catalog_server):
    endpoint, requests, responses = catalog_server
    responses.extend(
        [
            (200, {}),
            (200, {"tables": []}),
            (404, {"error": "missing"}),
            (409, {"error": "exists"}),
            (400, {"error": "not empty"}),
            (404, {"error": "missing"}),
        ]
    )
    catalog = await lancedb.connect_catalog_async(
        endpoint,
        sql_host_override="invalid://localhost",
        storage_options={"account_name": "async-account"},
    )
    assert isinstance(catalog, lancedb.AsyncCatalog)
    db = await catalog.connect_database("analytics")
    assert isinstance(db, AsyncConnection)
    with pytest.raises(ValueError, match="sql_host_override must use"):
        await db.execute_query_async("SELECT 1")
    assert await db.table_names() == []
    with pytest.raises(ValueError, match="missing"):
        await catalog.connect_database("missing")
    with pytest.raises(ValueError, match="exists"):
        await catalog.create_database("exists")
    with pytest.raises(HttpError):
        await catalog.drop_database("full")
    await catalog.drop_database("missing", ignore_missing=True)
    assert requests[4][2] == {"mode": "Fail", "behavior": "Restrict"}
    for _, headers, _ in requests:
        headers = {key.lower(): value for key, value in headers.items()}
        assert headers["x-azure-storage-account-name"] == "async-account"


@pytest.mark.parametrize("endpoint", ["/tmp/catalog", "s3://bucket", "db://db"])
def test_catalog_requires_remote_endpoint(endpoint):
    with pytest.raises(ValueError, match="endpoint"):
        lancedb.connect_catalog(endpoint)


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("region", ["us-east-1", "not-a-region"])
@pytest.mark.asyncio
async def test_catalog_accepts_database_connection_settings(
    catalog_server, asynchronous, region
):
    endpoint, requests, responses = catalog_server
    responses.extend([(200, {"namespaces": []}), (200, {"tables": []})])
    settings = {
        "uri": "db://analytics",
        "api_key": "shared-secret",
        "region": region,
        "host_override": endpoint,
        "sql_host_override": "invalid://localhost",
        "read_consistency_interval": timedelta(seconds=5),
        "client_config": {"extra_headers": {"x-shared-setting": "shared"}},
        "storage_options": {"azure_storage_account_name": "shared-account"},
        "session": None,
        "manifest_enabled": False,
        "namespace_client_properties": None,
    }
    if not asynchronous:
        settings.update(
            request_thread_pool=None,
            namespace_client_impl=None,
            namespace_client_pushdown_operations=None,
        )
    with pytest.warns(
        UserWarning, match="region is ignored by connect_catalog"
    ) as caught:
        catalog = (
            await lancedb.connect_catalog_async(**settings)
            if asynchronous
            else lancedb.connect_catalog(**settings)
        )
    assert len(caught) == 1
    assert catalog.uri == endpoint
    assert (
        [name async for name in catalog.list_databases()]
        if asynchronous
        else list(catalog.list_databases())
    ) == []
    db = (
        await lancedb.connect_async(**settings)
        if asynchronous
        else lancedb.connect(**settings)
    )
    assert (await db.table_names() if asynchronous else db.table_names()) == []
    root_headers = {key.lower(): value for key, value in requests[0][1].items()}
    db_headers = {key.lower(): value for key, value in requests[1][1].items()}
    for headers in (root_headers, db_headers):
        assert headers["x-api-key"] == "shared-secret"
        assert headers["x-shared-setting"] == "shared"
        assert headers["x-azure-storage-account-name"] == "shared-account"
    assert "x-lancedb-database" not in root_headers
    assert db_headers["x-lancedb-database"] == "analytics"


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("host_only", [False, True])
@pytest.mark.asyncio
async def test_catalog_default_region_is_silent_and_api_key_uses_environment(
    catalog_server, monkeypatch, asynchronous, host_only
):
    endpoint, requests, responses = catalog_server
    monkeypatch.setenv("LANCEDB_API_KEY", "environment-secret")
    responses.extend([(200, {}), (200, {"tables": []})])
    settings = {"host_override": endpoint} if host_only else {"uri": endpoint}
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        catalog = (
            await lancedb.connect_catalog_async(**settings)
            if asynchronous
            else lancedb.connect_catalog(**settings)
        )
    assert caught == []
    assert catalog.uri == endpoint
    db = (
        await catalog.connect_database("analytics")
        if asynchronous
        else catalog.connect_database("analytics")
    )
    if not asynchronous:
        db = lancedb.deserialize_conn(db.serialize())
    assert (await db.table_names() if asynchronous else db.table_names()) == []
    for _, headers, _ in requests:
        headers = {key.lower(): value for key, value in headers.items()}
        assert headers["x-api-key"] == "environment-secret"


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.asyncio
async def test_catalog_host_override_selects_endpoint(catalog_server, asynchronous):
    endpoint, _, _ = catalog_server
    settings = {"uri": "https://unused.example", "host_override": endpoint}
    catalog = (
        await lancedb.connect_catalog_async(**settings)
        if asynchronous
        else lancedb.connect_catalog(**settings)
    )
    assert catalog.uri == endpoint


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize(
    "options, message",
    [
        ({}, "uri or host_override is required"),
        ({"session": object()}, "session"),
        ({"manifest_enabled": True}, "manifest_enabled"),
        ({"namespace_client_properties": {}}, "namespace_client_properties"),
    ],
)
@pytest.mark.asyncio
async def test_catalog_rejects_unsupported_connection_settings(
    catalog_server, asynchronous, options, message
):
    _, requests, _ = catalog_server
    error = NotImplementedError if options else ValueError
    with pytest.raises(error, match=message):
        if asynchronous:
            await lancedb.connect_catalog_async(**options)
        else:
            lancedb.connect_catalog(**options)
    assert requests == []


@pytest.mark.parametrize(
    "options, error, message",
    [
        (
            {"namespace_client_impl": "dir"},
            NotImplementedError,
            "namespace_client_impl",
        ),
        (
            {"namespace_client_pushdown_operations": []},
            NotImplementedError,
            "namespace_client_pushdown_operations",
        ),
        ({"unknown_option": True}, ValueError, "Unknown keyword arguments"),
    ],
)
def test_catalog_rejects_unsupported_sync_settings(options, error, message):
    with pytest.raises(error, match=message):
        lancedb.connect_catalog(**options)


def test_catalog_accepts_deprecated_sync_settings(catalog_server):
    endpoint, _, responses = catalog_server
    responses.append((200, {}))
    with pytest.warns(DeprecationWarning) as caught:
        catalog = lancedb.connect_catalog(
            endpoint,
            request_thread_pool=2,
            connection_timeout=5,
            read_timeout=10,
        )
    assert len(caught) == 3
    db = catalog.connect_database("analytics")
    assert db.client_config.timeout_config.connect_timeout == timedelta(seconds=5)
    assert db.client_config.timeout_config.read_timeout == timedelta(seconds=10)


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.asyncio
@pytest.mark.parametrize("page_token,page_limit", [(None, None), ("start/token", 2)])
async def test_database_names_iteration(
    catalog_server, asynchronous, page_token, page_limit
):
    endpoint, requests, responses = catalog_server
    responses.extend(
        [
            (200, {"namespaces": ["first", "second"], "page_token": "a/b"}),
            (200, {"namespaces": [], "page_token": "next"}),
            (200, {"namespaces": ["last", "final"], "page_token": ""}),
        ]
    )
    catalog = (
        await lancedb.connect_catalog_async(endpoint)
        if asynchronous
        else lancedb.connect_catalog(endpoint)
    )
    names = catalog.list_databases(page_token=page_token, page_limit=page_limit)
    assert requests == []
    assert names.num_page_results() == 0
    assert names.page_token() == page_token
    for cached, expected in [(1, "first"), (0, "second")]:
        assert (await names.__anext__() if asynchronous else next(names)) == expected
        assert names.num_page_results() == cached
        assert names.page_token() == "a/b"
        assert len(requests) == 1
    assert (await names.__anext__() if asynchronous else next(names)) == "last"
    assert names.num_page_results() == 1
    assert names.page_token() is None
    assert (await names.__anext__() if asynchronous else next(names)) == "final"
    assert names.num_page_results() == 0
    assert names.page_token() is None
    for _ in range(2):
        with pytest.raises(StopAsyncIteration if asynchronous else StopIteration):
            if asynchronous:
                await names.__anext__()
            else:
                next(names)
    from urllib.parse import parse_qs, urlsplit

    for request, token in zip(requests, [page_token, "a/b", "next"]):
        url = urlsplit(request[0])
        assert url.path == "/v1/namespace/$/list"
        expected = {}
        if token is not None:
            expected["page_token"] = [token]
        if page_limit is not None:
            expected["limit"] = [str(page_limit)]
        assert parse_qs(url.query) == expected


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("fail", [False, True])
@pytest.mark.asyncio
async def test_database_names_empty_or_error(catalog_server, asynchronous, fail):
    endpoint, requests, responses = catalog_server
    responses.append(
        (401, {"error": "unauthorized"}) if fail else (200, {"namespaces": []})
    )
    catalog = (
        await lancedb.connect_catalog_async(endpoint)
        if asynchronous
        else lancedb.connect_catalog(endpoint)
    )
    names = catalog.list_databases()
    if fail:
        with pytest.raises(HttpError):
            if asynchronous:
                await names.__anext__()
            else:
                next(names)
    assert ([name async for name in names] if asynchronous else list(names)) == []
    assert len(requests) == 1


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.asyncio
async def test_database_names_resume(catalog_server, asynchronous):
    endpoint, requests, responses = catalog_server
    responses.extend(
        [
            (200, {"namespaces": ["first"], "page_token": "resume/token"}),
            (200, {"namespaces": ["second"]}),
        ]
    )
    catalog = (
        await lancedb.connect_catalog_async(endpoint)
        if asynchronous
        else lancedb.connect_catalog(endpoint)
    )
    names = catalog.list_databases(page_limit=1)
    assert (await names.__anext__() if asynchronous else next(names)) == "first"
    assert names.num_page_results() == 0
    resumed = catalog.list_databases(page_token=names.page_token(), page_limit=1)
    assert resumed.page_token() == "resume/token"
    assert len(requests) == 1
    assert ([name async for name in resumed] if asynchronous else list(resumed)) == [
        "second"
    ]
    assert resumed.page_token() is None
    assert resumed.num_page_results() == 0
    assert requests[1][0] == "/v1/namespace/$/list?limit=1&page_token=resume%2Ftoken"


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("page_limit", [0, 2**32 - 1])
@pytest.mark.asyncio
async def test_database_names_invalid_limit(catalog_server, asynchronous, page_limit):
    endpoint, requests, _ = catalog_server
    catalog = (
        await lancedb.connect_catalog_async(endpoint)
        if asynchronous
        else lancedb.connect_catalog(endpoint)
    )
    names = catalog.list_databases(page_limit=page_limit)
    with pytest.raises(ValueError, match="limit"):
        if asynchronous:
            await names.__anext__()
        else:
            next(names)
    assert names.num_page_results() == 0
    assert requests == []


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_catalog_rejects_invalid_database_names_before_io(
    catalog_server, asynchronous
):
    endpoint, requests, _ = catalog_server
    catalog = (
        await lancedb.connect_catalog_async(endpoint)
        if asynchronous
        else lancedb.connect_catalog(endpoint)
    )
    for name in [
        "",
        ".",
        "..",
        "/db",
        "db/",
        "a//b",
        "a/./b",
        "a/../b",
        "a b",
        "a:b",
        "a$b",
        "a%b",
        "a?b",
        "a#b",
        "a\\b",
        "café",
        "a\nb",
    ]:
        for method in [
            catalog.create_database,
            catalog.connect_database,
            catalog.drop_database,
        ]:
            with pytest.raises(ValueError, match="Invalid database name"):
                result = method(name)
                if asynchronous:
                    await result
    assert requests == []


def test_catalog_preserves_read_consistency_interval_across_serialization():
    seen_min_timestamps = []

    class StatefulHandler(BaseHTTPRequestHandler):
        def handle_request(self):
            self.close_connection = True
            length = int(self.headers.get("Content-Length", "0"))
            if length:
                self.rfile.read(length)
            if self.path == "/v1/namespace/analytics/describe":
                status, body = 200, {}
            elif self.path == "/v1/namespace/created/create":
                status, body = 204, None
            elif self.path == "/v1/table/test/describe/":
                status, body = (
                    200,
                    {
                        "version": 1,
                        "schema": {
                            "fields": [
                                {
                                    "name": "id",
                                    "type": {"type": "int64"},
                                    "nullable": False,
                                }
                            ]
                        },
                    },
                )
            elif self.path == "/v1/table/test/count_rows/":
                min_ts = self.headers.get("x-lancedb-min-timestamp")
                seen_min_timestamps.append(min_ts)
                status, body = 200, 2 if min_ts is not None else 1
            else:
                status, body = 404, {"error": f"unexpected {self.path}"}
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            if status != 204:
                self.wfile.write(json.dumps(body).encode())

        do_GET = handle_request
        do_POST = handle_request

    with ThreadingHTTPServer(("127.0.0.1", 0), StatefulHandler) as server:
        thread = start_server_thread(server, daemon=True)
        try:
            endpoint = f"http://127.0.0.1:{server.server_port}"
            catalog = lancedb.connect_catalog(
                endpoint,
                api_key="secret",
                read_consistency_interval=timedelta(0),
            )
            db = catalog.connect_database("analytics")
            with pytest.raises(NotImplementedError):
                _ = db.read_consistency_interval

            raw = db.serialize()
            parsed = json.loads(raw)
            assert "read_consistency_interval_seconds" in parsed
            assert parsed["read_consistency_interval_seconds"] == 0.0

            restored = lancedb.deserialize_conn(raw)
            assert restored.open_table("test").count_rows() == 2
            assert len(seen_min_timestamps) == 1
            assert seen_min_timestamps[0] is not None

            seen_min_timestamps.clear()
            worker_table = pickle.loads(pickle.dumps(db.open_table("test")))
            assert worker_table.count_rows() == 2
            assert len(seen_min_timestamps) == 1
            assert seen_min_timestamps[0] is not None

            created_db = catalog.create_database("created", exist_ok=True)
            assert (
                json.loads(created_db.serialize())["read_consistency_interval_seconds"]
                == 0.0
            )

            # Existing OAuth serialization restriction remains enforced.
            from lancedb.remote.db import RemoteDBConnection

            oauth_conn = RemoteDBConnection._from_catalog(
                db._conn,
                "analytics",
                endpoint,
                "secret",
                None,
                object(),
                None,
                None,
                read_consistency_interval=timedelta(0),
            )
            with pytest.raises(ValueError, match="OAuth"):
                oauth_conn.serialize()
        finally:
            server.shutdown()
            thread.join()
