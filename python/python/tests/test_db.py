# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import asyncio
import contextlib
import inspect
import pickle
import re
from datetime import timedelta
from importlib import resources
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import lancedb
import numpy as np
import pandas as pd
import pyarrow as pa
import pytest
from lance_namespace.errors import NamespaceNotEmptyError, TableNotFoundError
from lancedb.namespace_utils import (
    _normalize_create_namespace_mode,
    _normalize_drop_namespace_behavior,
    _normalize_drop_namespace_mode,
)
from lancedb.pydantic import LanceModel, Vector


def test_package_includes_pep_561_marker():
    assert resources.files(lancedb).joinpath("py.typed").is_file()


@pytest.mark.parametrize(
    "directory", ["data with spaces", "data%20literal", "café#data"]
)
@pytest.mark.parametrize("create_with_uri", [False, True])
@pytest.mark.parametrize("uri_prefix", ["file://", "file:"])
def test_file_uri_and_path_open_the_same_database(
    tmp_path, directory, create_with_uri, uri_prefix
):
    path = tmp_path / directory
    uri = uri_prefix + path.as_uri()[len("file://") :]
    db = lancedb.connect(uri if create_with_uri else path)
    db.create_table("items", data=[{"id": 1}])

    assert (path / "items.lance").is_dir()
    reopened = lancedb.connect(path if create_with_uri else uri)
    assert reopened.open_table("items").to_arrow().to_pylist() == [{"id": 1}]


def test_plain_path_keeps_literal_percent_encoding(tmp_path):
    path = tmp_path / "data%20literal"
    db = lancedb.connect(str(path))
    db.create_table("items", data=[{"id": 1}])

    assert (path / "items.lance").is_dir()
    assert not (tmp_path / "data literal").exists()
    assert lancedb.connect(path).open_table("items").count_rows() == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "directory", ["data with spaces", "data%20literal", "café#data"]
)
@pytest.mark.parametrize("create_with_uri", [False, True])
@pytest.mark.parametrize(
    "uri_prefix", ["file://", "file:", "FILE://", "File:", "file://localhost"]
)
async def test_connect_async_file_uri_and_path_open_the_same_database(
    tmp_path, directory, create_with_uri, uri_prefix
):
    path = tmp_path / directory
    uri = uri_prefix + path.as_uri()[len("file://") :]
    db = await lancedb.connect_async(uri if create_with_uri else path)
    await db.create_table("items", data=[{"id": 1}])

    assert (path / "items.lance").is_dir()
    assert [p.name for p in tmp_path.iterdir()] == [directory]
    reopened = await lancedb.connect_async(path if create_with_uri else uri)
    assert reopened.uri == str(path)
    tbl = await reopened.open_table("items")
    assert (await tbl.to_arrow()).to_pylist() == [{"id": 1}]


@pytest.mark.asyncio
async def test_connect_file_uri_preserves_query_string(tmp_path):
    path = tmp_path / "query_db"
    uri = f"{path.as_uri()}?foo=bar"

    db_async = await lancedb.connect_async(uri)
    tbl_async = await db_async.create_table("items", data=[{"id": 1}])
    assert (path / "items.lance").is_dir()
    assert [p.name for p in tmp_path.iterdir()] == ["query_db"]
    assert (await tbl_async.uri()).endswith("/items.lance?foo=bar")

    reopened_async = await lancedb.connect_async(uri)
    assert (
        await (await reopened_async.open_table("items")).to_arrow()
    ).to_pylist() == [{"id": 1}]

    reopened_sync = lancedb.connect(uri)
    assert reopened_sync.open_table("items").to_arrow().to_pylist() == [{"id": 1}]
    assert [p.name for p in tmp_path.iterdir()] == ["query_db"]


@pytest.mark.asyncio
async def test_connect_async_plain_path_keeps_literal_percent_encoding(tmp_path):
    path = tmp_path / "data%20literal"
    db = await lancedb.connect_async(str(path))
    await db.create_table("items", data=[{"id": 1}])

    assert (path / "items.lance").is_dir()
    assert not (tmp_path / "data literal").exists()
    reopened = await lancedb.connect_async(path)
    assert await (await reopened.open_table("items")).count_rows() == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("as_path", [False, True])
async def test_connect_async_expands_tilde_home(tmp_path, monkeypatch, as_path):
    fake_home = tmp_path / "home"
    fake_home.mkdir()
    work_dir = tmp_path / "work"
    work_dir.mkdir()
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setenv("USERPROFILE", str(fake_home))
    monkeypatch.chdir(work_dir)

    raw_uri = Path("~/async_db") if as_path else "~/async_db"
    db = await lancedb.connect_async(raw_uri)
    await db.create_table("items", data=[{"id": 1}])

    expected = (fake_home / "async_db").resolve()
    assert Path(db.uri).resolve() == expected
    assert (expected / "items.lance").is_dir()
    assert not (work_dir / "~").exists()


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="Non-local file URI authorities represent UNC paths on Windows",
)
@pytest.mark.asyncio
@pytest.mark.parametrize("scheme", ["file", "FILE"])
async def test_connect_rejects_non_local_file_uri_authority_on_unix(
    tmp_path, monkeypatch, scheme
):
    existing = tmp_path / "existing"
    db = lancedb.connect(existing)
    db.create_table("items", data=[{"id": 1}])

    work_dir = tmp_path / "work"
    work_dir.mkdir()
    monkeypatch.chdir(work_dir)

    uri = f"{scheme}://server{existing.as_posix()}"
    with pytest.raises(ValueError, match="Unsupported non-local authority"):
        lancedb.connect(uri)
    with pytest.raises(ValueError, match="Unsupported non-local authority"):
        await lancedb.connect_async(uri)
    assert not (work_dir / "server").exists()


def test_normalize_local_uri_non_local_authority_platform_handling(monkeypatch):
    from lancedb.db import _normalize_local_uri

    monkeypatch.setattr(lancedb.db.sys, "platform", "win32")
    assert _normalize_local_uri("file://server/share/db") == (
        "file://server/share/db",
        None,
    )

    monkeypatch.setattr(lancedb.db.sys, "platform", "linux")
    with pytest.raises(ValueError, match="Unsupported non-local authority"):
        _normalize_local_uri("file://server/tmp/db")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "raw_uri",
    [
        "gs://my-bucket/prefix",
        "s3://my-bucket/prefix",
        "db://my-db",
        "memory://",
        "file:///tmp/db",
    ],
)
async def test_connect_rejects_uri_passed_as_path(tmp_path, monkeypatch, raw_uri):
    monkeypatch.chdir(tmp_path)

    with pytest.raises(ValueError, match="pass it as a str"):
        lancedb.connect(Path(raw_uri))
    with pytest.raises(ValueError, match="pass it as a str"):
        await lancedb.connect_async(Path(raw_uri))

    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    "raw_path",
    [
        Path("data/db"),
        Path("."),
        Path("a:b/c"),
        Path("C:/data/db"),
        Path("123:/foo"),
    ],
)
def test_normalize_local_uri_allows_plain_paths_with_colons(
    tmp_path, monkeypatch, raw_path
):
    from lancedb.db import _normalize_local_uri

    monkeypatch.chdir(tmp_path)
    normalized, local_dir = _normalize_local_uri(raw_path)
    expected = raw_path.expanduser().absolute()
    assert normalized == expected
    assert local_dir == expected


def test_basic(tmp_path):
    db = lancedb.connect(tmp_path)

    assert db.uri == str(tmp_path)
    assert db.table_names() == []

    class SimpleModel(LanceModel):
        item: str
        price: float
        vector: Vector(2)

    table = db.create_table(
        "test",
        data=[
            {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
            {"vector": [5.9, 26.5], "item": "bar", "price": 20.0},
        ],
        schema=SimpleModel,
    )

    with pytest.raises(
        ValueError, match="Cannot add a single LanceModel to a table. Use a list."
    ):
        table.add(SimpleModel(item="baz", price=30.0, vector=[1.0, 2.0]))

    rs = table.search([100, 100]).limit(1).to_pandas()
    assert len(rs) == 1
    assert rs["item"].iloc[0] == "bar"

    rs = table.search([100, 100]).where("price < 15").limit(2).to_pandas()
    assert len(rs) == 1
    assert rs["item"].iloc[0] == "foo"

    table.create_fts_index("item")
    rs = table.search("bar", query_type="fts").to_pandas()
    assert len(rs) == 1
    assert rs["item"].iloc[0] == "bar"

    assert db.table_names() == ["test"]
    assert "test" in db
    assert len(db) == 1

    assert db.open_table("test").name == db["test"].name


def test_lance_db_connection_pickle_roundtrip(tmp_path):
    interval = timedelta(seconds=2)
    db = lancedb.connect(tmp_path, read_consistency_interval=interval)
    db.create_table("pickle_conn", pa.table({"id": [1, 2]}))

    restored = pickle.loads(pickle.dumps(db))

    assert restored.uri == str(tmp_path)
    assert restored.read_consistency_interval == interval
    assert restored.open_table("pickle_conn").to_arrow()["id"].to_pylist() == [1, 2]


def test_lance_db_connection_pickle_preserves_zero_read_consistency(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(0))
    table = db.create_table("pickle_zero", pa.table({"id": [1]}))

    restored_db, restored_table = pickle.loads(pickle.dumps((db, table)))
    lancedb.connect(tmp_path).open_table("pickle_zero").add(pa.table({"id": [2]}))

    assert restored_db.read_consistency_interval == timedelta(0)
    assert restored_table.to_arrow()["id"].to_pylist() == [1, 2]


def test_sync_debugger_inspection_does_not_use_background_loop(tmp_path, monkeypatch):
    from lancedb.background_loop import LOOP

    db = lancedb.connect(tmp_path)
    table = db.create_table("test", data=[{"id": 1}])

    def fail_run(*args, **kwargs):
        raise AssertionError("debugger inspection should not use the background loop")

    monkeypatch.setattr(LOOP, "run", fail_run)

    # Debuggers enumerate and evaluate every exposed attribute when expanding a
    # variable. This must remain safe while their breakpoint suspends LOOP's thread.
    members = dict(inspect.getmembers(db))

    assert members["uri"] == str(tmp_path)
    assert members["read_consistency_interval"] is None
    assert members["session"] is None
    assert repr(db) == f"LanceDBConnection(uri={str(tmp_path)!r})"
    assert repr(table) == f"LanceTable(name='test', _conn={db!r})"


def test_read_consistency_interval_does_not_use_background_loop(tmp_path, monkeypatch):
    from lancedb.background_loop import LOOP
    from lancedb.db import LanceDBConnection

    consistency_interval = timedelta(seconds=5)
    db = lancedb.connect(tmp_path, read_consistency_interval=consistency_interval)
    db_from_inner = LanceDBConnection.from_inner(db._inner, consistency_interval)

    def fail_run(*args, **kwargs):
        raise AssertionError("properties should not use the Python background loop")

    monkeypatch.setattr(LOOP, "run", fail_run)

    assert db.read_consistency_interval == consistency_interval
    assert db_from_inner.read_consistency_interval == consistency_interval
    assert db.session is None
    assert db_from_inner.session is None


def test_ingest_pd(tmp_path):
    db = lancedb.connect(tmp_path)

    assert db.uri == str(tmp_path)
    assert db.table_names() == []

    data = pd.DataFrame(
        {
            "vector": [[3.1, 4.1], [5.9, 26.5]],
            "item": ["foo", "bar"],
            "price": [10.0, 20.0],
        }
    )
    table = db.create_table("test", data=data)
    rs = table.search([100, 100]).limit(1).to_pandas()
    assert len(rs) == 1
    assert rs["item"].iloc[0] == "bar"

    rs = table.search([100, 100]).where("price < 15").limit(2).to_pandas()
    assert len(rs) == 1
    assert rs["item"].iloc[0] == "foo"

    assert db.table_names() == ["test"]
    assert "test" in db
    assert len(db) == 1

    assert db.open_table("test").name == db["test"].name


def test_ingest_iterator(mem_db: lancedb.DBConnection):
    class PydanticSchema(LanceModel):
        vector: Vector(2)
        item: str
        price: float

    arrow_schema = pa.schema(
        [
            pa.field("vector", pa.list_(pa.float32(), 2)),
            pa.field("item", pa.utf8()),
            pa.field("price", pa.float32()),
        ]
    )

    def make_batches():
        for _ in range(5):
            yield from [
                # pandas
                pd.DataFrame(
                    {
                        "vector": [[3.1, 4.1], [1, 1]],
                        "item": ["foo", "bar"],
                        "price": [10.0, 20.0],
                    }
                ),
                # pylist
                [
                    {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
                    {"vector": [5.9, 26.5], "item": "bar", "price": 20.0},
                ],
                # recordbatch
                pa.RecordBatch.from_arrays(
                    [
                        pa.array([[3.1, 4.1], [5.9, 26.5]], pa.list_(pa.float32(), 2)),
                        pa.array(["foo", "bar"]),
                        pa.array([10.0, 20.0]),
                    ],
                    ["vector", "item", "price"],
                ),
                # pa Table
                pa.Table.from_arrays(
                    [
                        pa.array([[3.1, 4.1], [5.9, 26.5]], pa.list_(pa.float32(), 2)),
                        pa.array(["foo", "bar"]),
                        pa.array([10.0, 20.0]),
                    ],
                    ["vector", "item", "price"],
                ),
                # pydantic list
                [
                    PydanticSchema(vector=[3.1, 4.1], item="foo", price=10.0),
                    PydanticSchema(vector=[5.9, 26.5], item="bar", price=20.0),
                ],
                # TODO: test pydict separately. it is unique column number and
                # name constraints
            ]

    def run_tests(schema):
        tbl = mem_db.create_table("table2", make_batches(), schema=schema)
        tbl.to_pandas()
        assert tbl.search([3.1, 4.1]).limit(1).to_pandas()["_distance"][0] == 0.0
        assert tbl.search([5.9, 26.5]).limit(1).to_pandas()["_distance"][0] == 0.0
        tbl_len = len(tbl)
        tbl.add(make_batches())
        assert tbl_len == 50
        assert len(tbl) == tbl_len * 2
        assert len(tbl.list_versions()) == 2
        mem_db.drop_database()

    run_tests(arrow_schema)
    run_tests(PydanticSchema)


def test_table_names(tmp_db: lancedb.DBConnection):
    data = pd.DataFrame(
        {
            "vector": [[3.1, 4.1], [5.9, 26.5]],
            "item": ["foo", "bar"],
            "price": [10.0, 20.0],
        }
    )
    tmp_db.create_table("test2", data=data)
    tmp_db.create_table("test1", data=data)
    tmp_db.create_table("test3", data=data)
    assert tmp_db.table_names() == ["test1", "test2", "test3"]

    # Test that positional arguments for page_token and limit
    result = list(tmp_db.table_names("test1", 1))  # page_token="test1", limit=1
    assert result == ["test2"], f"Expected ['test2'], got {result}"

    # Test mixed positional and keyword arguments
    result = list(tmp_db.table_names("test2", limit=2))
    assert result == ["test3"], f"Expected ['test3'], got {result}"

    # Test that namespace_path parameter can be passed as keyword
    result = list(tmp_db.table_names(namespace_path=[]))
    assert len(result) == 3


def test_db_contains_and_len_include_all_table_name_pages(tmp_db: lancedb.DBConnection):
    for idx in range(20):
        tmp_db.create_table(f"table_{idx}", data=[{"id": idx}])

    assert len(tmp_db) == 20
    for idx in range(20):
        assert f"table_{idx}" in tmp_db
    assert "does_not_exist" not in tmp_db


@pytest.mark.asyncio
async def test_table_listing_defaults_and_zero_limit(tmp_path):
    names = [f"t{i:03}" for i in range(130)]
    for name in names:
        (tmp_path / f"{name}.lance").mkdir()

    db = lancedb.connect(tmp_path)
    assert list(db) == names
    assert db.table_names() == names
    assert db.table_names(limit=None) == names
    assert db.table_names(limit=0) == []
    first = db.list_tables()
    assert first.tables == names[:100]
    assert first.page_token
    second = db.list_tables(page_token=first.page_token)
    assert second.tables == names[100:]
    assert second.page_token is None
    assert db.list_tables(limit=200).tables == names
    empty = db.list_tables(limit=0)
    assert empty.tables == []
    assert empty.page_token is None

    adb = await lancedb.connect_async(tmp_path)
    assert await adb.table_names() == names
    assert await adb.table_names(limit=0) == []
    first = await adb.list_tables()
    assert first.tables == names[:100]
    second = await adb.list_tables(page_token=first.page_token)
    assert second.tables == names[100:]
    assert second.page_token is None
    empty = await adb.list_tables(limit=0)
    assert empty.tables == []
    assert empty.page_token is None


def test_db_len_includes_all_table_pages(tmp_db: lancedb.DBConnection, monkeypatch):
    calls = []
    pages = {
        None: SimpleNamespace(tables=["table_0", "table_1"], page_token="next"),
        "next": SimpleNamespace(tables=["table_2"], page_token=None),
    }

    def list_tables(*, page_token=None, **_kwargs):
        calls.append(page_token)
        return pages[page_token]

    monkeypatch.setattr(tmp_db, "list_tables", list_tables)

    assert len(tmp_db) == 3
    assert calls == [None, "next"]


@pytest.mark.parametrize("count", [False, True])
def test_db_rejects_repeated_table_page_token(tmp_db, monkeypatch, count):
    pages = iter(
        [
            SimpleNamespace(tables=["table_0"], page_token="first"),
            SimpleNamespace(tables=["table_1"], page_token="second"),
            SimpleNamespace(tables=["table_2"], page_token="first"),
        ]
    )
    monkeypatch.setattr(tmp_db, "list_tables", lambda **kwargs: next(pages))

    with pytest.raises(RuntimeError, match="table listing repeated its page token"):
        if count:
            len(tmp_db)
        else:
            for _ in tmp_db:
                pass


@pytest.mark.asyncio
@pytest.mark.parametrize("namespace_path", [[], ["analytics", "nested"]])
async def test_local_table_exists_without_listing(
    tmp_path, monkeypatch, namespace_path
):
    db = lancedb.connect(tmp_path)
    for depth in range(1, len(namespace_path) + 1):
        db.create_namespace(namespace_path[:depth])
    db.create_table("events", data=[{"id": 1}], namespace_path=namespace_path)
    if not namespace_path:
        for idx in range(100):
            (tmp_path / f"a{idx:03}.lance").mkdir()
        assert "events" not in db.list_tables().tables
    adb = await lancedb.connect_async(tmp_path)

    def fail_listing(*args, **kwargs):
        raise AssertionError("Existence checks must not list tables")

    monkeypatch.setattr(db, "list_tables", fail_listing)
    monkeypatch.setattr(adb, "list_tables", fail_listing)
    table_id = namespace_path + ["events"]
    assert db.table_exists(table_id) is True
    assert await adb.table_exists(table_id) is True
    assert db.table_exists(namespace_path + ["missing"]) is False
    assert await adb.table_exists(namespace_path + ["missing"]) is False
    assert ("events" in db) is (not namespace_path)
    assert "missing" not in db
    assert table_id == namespace_path + ["events"]

    db.drop_table("events", namespace_path=namespace_path)
    assert db.table_exists(table_id) is False
    assert await adb.table_exists(table_id) is False


@pytest.mark.asyncio
@pytest.mark.parametrize("impl", [None, "dir", "lance.namespace.DirectoryNamespace"])
async def test_table_exists_without_any_namespaces(tmp_path, impl):
    if impl is None:
        db = lancedb.connect(tmp_path)
        adb = await lancedb.connect_async(tmp_path)
    else:
        pytest.importorskip("lance.namespace")
        db = lancedb.connect_namespace(impl, {"root": str(tmp_path)})
        adb = lancedb.connect_namespace_async(impl, {"root": str(tmp_path)})

    for _ in range(2):
        assert db.table_exists(["analytics", "events"]) is False
        assert await adb.table_exists(["analytics", "nested", "events"]) is False
        db.create_table("events", data=[{"id": 1}], exist_ok=True)
    assert db.table_exists(["events"]) is True


@pytest.mark.asyncio
async def test_table_names_async(tmp_path):
    db = lancedb.connect(tmp_path)
    data = pd.DataFrame(
        {
            "vector": [[3.1, 4.1], [5.9, 26.5]],
            "item": ["foo", "bar"],
            "price": [10.0, 20.0],
        }
    )
    db.create_table("test2", data=data)
    db.create_table("test1", data=data)
    db.create_table("test3", data=data)

    db = await lancedb.connect_async(tmp_path)
    assert await db.table_names() == ["test1", "test2", "test3"]

    assert await db.table_names(limit=1) == ["test1"]
    assert await db.table_names(start_after="test1", limit=1) == ["test2"]
    assert await db.table_names(start_after="test1") == ["test2", "test3"]


def test_create_mode(tmp_db: lancedb.DBConnection):
    data = pd.DataFrame(
        {
            "vector": [[3.1, 4.1], [5.9, 26.5]],
            "item": ["foo", "bar"],
            "price": [10.0, 20.0],
        }
    )
    tmp_db.create_table("test", data=data)

    with pytest.raises(Exception):
        tmp_db.create_table("test", data=data)

    new_data = pd.DataFrame(
        {
            "vector": [[3.1, 4.1], [5.9, 26.5]],
            "item": ["fizz", "buzz"],
            "price": [10.0, 20.0],
        }
    )
    tbl = tmp_db.create_table("test", data=new_data, mode="overwrite")
    assert tbl.to_pandas().item.tolist() == ["fizz", "buzz"]


def test_create_table_from_iterator(mem_db: lancedb.DBConnection):
    def gen_data():
        for _ in range(10):
            yield pa.RecordBatch.from_arrays(
                [
                    pa.array([[3.1, 4.1]], pa.list_(pa.float32(), 2)),
                    pa.array(["foo"]),
                    pa.array([10.0]),
                ],
                ["vector", "item", "price"],
            )

    table = mem_db.create_table("test", data=gen_data())
    assert table.count_rows() == 10


@pytest.mark.asyncio
async def test_create_table_from_iterator_async(mem_db_async: lancedb.AsyncConnection):
    def gen_data():
        for _ in range(10):
            yield pa.RecordBatch.from_arrays(
                [
                    pa.array([[3.1, 4.1]], pa.list_(pa.float32(), 2)),
                    pa.array(["foo"]),
                    pa.array([10.0]),
                ],
                ["vector", "item", "price"],
            )

    table = await mem_db_async.create_table("test", data=gen_data())
    assert await table.count_rows() == 10


@pytest.mark.asyncio
async def test_create_table_empty_vector_column_async(
    mem_db_async: lancedb.AsyncConnection,
):
    # A zero-row list column named like a vector leaves nothing to infer the
    # dimension from; create_table used to hang instead of returning.
    data = pa.table(
        {
            "id": pa.array([], type=pa.int64()),
            "vector": pa.array([], type=pa.list_(pa.float32())),
        }
    )

    table = await asyncio.wait_for(
        mem_db_async.create_table("test", data=data), timeout=10
    )

    assert await table.count_rows() == 0
    assert await table.schema() == data.schema


@pytest.mark.parametrize(
    "batches",
    [
        [[{"id": 1, "text": "foo"}], [{"id": "two", "text": "bar"}]],
        [[{"id": 1, "text": "foo"}], [{"id": [2], "text": "bar"}]],
        [[{"id": 1, "text": "foo"}], [{"id": 2, "text": "bar", "extra": 0}]],
        [
            pd.DataFrame({"id": [1], "text": ["foo"]}),
            pd.DataFrame({"id": ["two"], "text": ["bar"]}),
        ],
    ],
    ids=["invalid_cast", "unsupported_cast", "extra_column", "dataframes"],
)
def test_create_table_from_iterator_with_mismatched_batches(
    mem_db: lancedb.DBConnection, batches
):
    with pytest.raises(
        RuntimeError, match="does not match the schema of other batches"
    ):
        mem_db.create_table("test", data=iter(batches))


def test_create_table_from_iterator_with_mismatched_list_width(
    mem_db: lancedb.DBConnection,
):
    batches = [
        pa.table({"v": pa.array([[1, 2]], type=pa.list_(pa.int64(), 2))}),
        pa.table({"v": pa.array([[1, 2, 3]], type=pa.list_(pa.int64(), 3))}),
    ]
    with pytest.raises(RuntimeError) as exc_info:
        mem_db.create_table("test", data=iter(batches))
    expected, _, actual = str(exc_info.value).partition("Got:")
    assert "v: fixed_size_list<item: int64>[2]" in expected
    assert "v: fixed_size_list<item: int64>[3]" in actual


def test_create_exist_ok_mode(tmp_db: lancedb.DBConnection):
    db = tmp_db
    data = [{"vector": [1.1, 1.2]}, {"vector": [0.2, 1.8]}]
    table = db.create_table("t1", data, mode="exist_ok")
    assert table.count_rows() == 2
    original = table.to_arrow()

    reopened = db.create_table("t1", [{"vector": [9.0, 8.0]}], mode="exist_ok")
    assert reopened.to_arrow().equals(original)


def test_create_empty_exist_ok_mode(tmp_db: lancedb.DBConnection):
    schema = pa.schema([pa.field("id", pa.int64())])
    table = tmp_db.create_table("empty", schema=schema, mode="exist_ok")
    assert table.schema == schema
    assert table.count_rows() == 0
    table.add([{"id": 7}])

    reopened = tmp_db.create_table("empty", schema=schema, mode="exist_ok")
    assert reopened.to_arrow().to_pylist() == [{"id": 7}]

    bad_schema = pa.schema([pa.field("other", pa.int64())])
    with pytest.raises(ValueError):
        tmp_db.create_table("empty", schema=bad_schema, mode="exist_ok")


def test_create_table_invalid_mode(tmp_db: lancedb.DBConnection):
    db = tmp_db
    data = [{"vector": [1.1, 1.2]}, {"vector": [0.2, 1.8]}]
    with pytest.raises(ValueError, match="Invalid mode bogus"):
        db.create_table("tb", data, mode="bogus")
    assert "tb" not in db


def test_create_exist_ok(tmp_db: lancedb.DBConnection):
    from conftest import pandas_string_type

    data = pd.DataFrame(
        {
            "vector": [[3.1, 4.1], [5.9, 26.5]],
            "item": ["foo", "bar"],
            "price": [10.0, 20.0],
        }
    )
    tbl = tmp_db.create_table("test", data=data)

    with pytest.raises(ValueError):
        tmp_db.create_table("test", data=data)

    # open the table but don't add more rows
    tbl2 = tmp_db.create_table("test", data=data, exist_ok=True)
    assert tbl.name == tbl2.name
    assert tbl.schema == tbl2.schema
    assert len(tbl) == len(tbl2)

    # pandas 3.0+ uses large_string, pandas 2.x uses string
    schema = pa.schema(
        [
            pa.field("vector", pa.list_(pa.float32(), list_size=2)),
            pa.field("item", pandas_string_type()),
            pa.field("price", pa.float64()),
        ]
    )
    tbl3 = tmp_db.create_table("test", schema=schema, exist_ok=True)
    assert tbl3.schema == schema

    bad_schema = pa.schema(
        [
            pa.field("vector", pa.list_(pa.float32(), list_size=2)),
            pa.field("item", pandas_string_type()),
            pa.field("price", pa.float64()),
            pa.field("extra", pa.float32()),
        ]
    )
    with pytest.raises(ValueError):
        tmp_db.create_table("test", schema=bad_schema, exist_ok=True)


@pytest.mark.asyncio
async def test_connect(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    assert str(db) == f"ListingDatabase(uri={tmp_path}, read_consistency_interval=None)"

    db = await lancedb.connect_async(
        tmp_path, read_consistency_interval=timedelta(seconds=5)
    )
    assert str(db) == f"ListingDatabase(uri={tmp_path}, read_consistency_interval=5s)"


@pytest.fixture(params=["memory", "local", "namespace", "from_inner"])
def sync_db(request, tmp_path):
    if request.param == "memory":
        return lancedb.connect("memory://")
    if request.param == "namespace":
        return lancedb.connect_namespace("dir", {"root": str(tmp_path)})
    db = lancedb.connect(tmp_path)
    if request.param == "from_inner":
        return lancedb.db.LanceDBConnection.from_inner(db._inner, None)
    return db


def test_sync_close(sync_db):
    assert sync_db.is_open()
    assert sync_db.close() is None
    assert not sync_db.is_open()
    assert sync_db.close() is None

    with pytest.warns(DeprecationWarning, match="table_names"):
        with pytest.raises(RuntimeError, match="Connection is closed"):
            sync_db.table_names()
    with pytest.raises(RuntimeError, match="Connection is closed"):
        sync_db.list_tables()
    with pytest.raises(RuntimeError, match="Connection is closed"):
        sync_db.open_table("test")


def test_table_outlives_its_connection(tmp_path):
    with lancedb.connect(tmp_path) as db:
        table = db.create_table("t", [{"id": 1, "text": "a dog"}])

    assert db.uri == str(tmp_path)
    assert repr(db) == f"LanceDBConnection(uri={str(tmp_path)!r})"
    assert repr(table).startswith("LanceTable(name='t', _conn=LanceDBConnection(")
    table.create_fts_index("text")
    assert table.search("dog", query_type="fts").to_list()[0]["id"] == 1
    assert pickle.loads(pickle.dumps(table)).count_rows() == 1


@pytest.mark.parametrize("raise_error", [False, True])
def test_sync_context_manager(sync_db, raise_error):
    with contextlib.ExitStack() as stack:
        if raise_error:
            stack.enter_context(pytest.raises(ValueError, match="test error"))
        with sync_db as db:
            assert db is sync_db
            assert db.is_open()
            if raise_error:
                raise ValueError("test error")

    assert not sync_db.is_open()
    with pytest.raises(RuntimeError, match="Connection is closed"):
        sync_db.list_tables()


@pytest.mark.asyncio
async def test_close(mem_db_async: lancedb.AsyncConnection):
    assert mem_db_async.is_open()
    mem_db_async.close()
    assert not mem_db_async.is_open()

    with pytest.raises(RuntimeError, match="is closed"):
        await mem_db_async.table_names()


@pytest.mark.asyncio
async def test_context_manager():
    with await lancedb.connect_async("memory://") as db:
        assert db.is_open()
    assert not db.is_open()


@pytest.mark.asyncio
async def test_create_mode_async(tmp_db_async: lancedb.AsyncConnection):
    data = pd.DataFrame(
        {
            "vector": [[3.1, 4.1], [5.9, 26.5]],
            "item": ["foo", "bar"],
            "price": [10.0, 20.0],
        }
    )
    await tmp_db_async.create_table("test", data=data)

    with pytest.raises(ValueError, match="already exists"):
        await tmp_db_async.create_table("test", data=data)

    new_data = pd.DataFrame(
        {
            "vector": [[3.1, 4.1], [5.9, 26.5]],
            "item": ["fizz", "buzz"],
            "price": [10.0, 20.0],
        }
    )
    _tbl = await tmp_db_async.create_table("test", data=new_data, mode="overwrite")

    # MIGRATION: to_pandas() is not available in async
    # assert tbl.to_pandas().item.tolist() == ["fizz", "buzz"]


@pytest.mark.asyncio
async def test_create_exist_ok_async(tmp_db_async: lancedb.AsyncConnection):
    from conftest import pandas_string_type

    data = pd.DataFrame(
        {
            "vector": [[3.1, 4.1], [5.9, 26.5]],
            "item": ["foo", "bar"],
            "price": [10.0, 20.0],
        }
    )
    tbl = await tmp_db_async.create_table("test", data=data)

    with pytest.raises(ValueError, match="already exists"):
        await tmp_db_async.create_table("test", data=data)

    # open the table but don't add more rows
    tbl2 = await tmp_db_async.create_table("test", data=data, exist_ok=True)
    assert tbl.name == tbl2.name
    assert await tbl.schema() == await tbl2.schema()

    # pandas 3.0+ uses large_string, pandas 2.x uses string
    schema = pa.schema(
        [
            pa.field("vector", pa.list_(pa.float32(), list_size=2)),
            pa.field("item", pandas_string_type()),
            pa.field("price", pa.float64()),
        ]
    )
    tbl3 = await tmp_db_async.create_table("test", schema=schema, exist_ok=True)
    assert await tbl3.schema() == schema

    # Migration: When creating a table, but the table already exists, but
    # the schema is different, it should raise an error.
    # bad_schema = pa.schema(
    #     [
    #         pa.field("vector", pa.list_(pa.float32(), list_size=2)),
    #         pa.field("item", pa.utf8()),
    #         pa.field("price", pa.float64()),
    #         pa.field("extra", pa.float32()),
    #     ]
    # )
    # with pytest.raises(ValueError):
    #     await db.create_table("test", schema=bad_schema, exist_ok=True)


@pytest.mark.parametrize("enable_v2_manifest_paths", [False, True])
@pytest.mark.parametrize("empty", [False, True])
def test_create_table_deprecated_v2_manifest_paths(
    tmp_path, enable_v2_manifest_paths, empty
):
    db = lancedb.connect(tmp_path)
    data = None if empty else [{"id": 1}]

    with pytest.warns(DeprecationWarning, match="enable_v2_manifest_paths"):
        table = db.create_table(
            "test",
            data=data,
            schema=pa.schema([("id", pa.int64())]),
            enable_v2_manifest_paths=enable_v2_manifest_paths,
        )

    assert table.uses_v2_manifest_paths() == enable_v2_manifest_paths
    assert table.to_arrow().to_pylist() == ([] if empty else data)
    assert db.open_table("test").uses_v2_manifest_paths() == enable_v2_manifest_paths


def test_create_table_does_not_modify_storage_options(tmp_path):
    db = lancedb.connect(tmp_path)
    storage_options = {"timeout": "60s"}

    with pytest.warns(DeprecationWarning):
        db.create_table(
            "first",
            data=[{"id": 1}],
            storage_options=storage_options,
            data_storage_version="stable",
            enable_v2_manifest_paths=False,
        )
    assert storage_options == {"timeout": "60s"}

    # The options of the first table must not carry over to the next one.
    second = db.create_table("second", [{"id": 1}], storage_options=storage_options)
    assert second.uses_v2_manifest_paths()


@pytest.mark.asyncio
async def test_auto_cleanup_storage_options_are_persisted_in_manifest(tmp_path):
    import lance

    configured = await lancedb.connect_async(
        tmp_path / "configured",
        storage_options={
            "auto_cleanup_interval": "7",
            "auto_cleanup_older_than_secs": "3600",
        },
    )
    await configured.create_table("items", data=[{"id": 1}])

    manifest = lance.dataset(tmp_path / "configured" / "items.lance")
    assert manifest.config()["lance.auto_cleanup.interval"] == "7"
    assert manifest.config()["lance.auto_cleanup.older_than"] == "1h"

    disabled = await lancedb.connect_async(
        tmp_path / "disabled",
        storage_options={
            "auto_cleanup_interval": "0",
            "auto_cleanup_older_than_secs": "3600",
        },
    )
    await disabled.create_table("items", data=[{"id": 1}])

    disabled_manifest = lance.dataset(tmp_path / "disabled" / "items.lance")
    assert "lance.auto_cleanup.interval" not in disabled_manifest.config()
    assert "lance.auto_cleanup.older_than" not in disabled_manifest.config()


@pytest.mark.asyncio
async def test_create_table_v2_manifest_paths_async(tmp_path):
    db_with_v2_paths = await lancedb.connect_async(
        tmp_path, storage_options={"new_table_enable_v2_manifest_paths": "true"}
    )
    db_no_v2_paths = await lancedb.connect_async(
        tmp_path, storage_options={"new_table_enable_v2_manifest_paths": "false"}
    )
    # Create table in v2 mode with v2 manifest paths enabled
    tbl = await db_with_v2_paths.create_table(
        "test_v2_manifest_paths",
        data=[{"id": 0}],
    )
    assert await tbl.uses_v2_manifest_paths()
    manifests_dir = tmp_path / "test_v2_manifest_paths.lance" / "_versions"
    for manifest in os.listdir(manifests_dir):
        if manifest.endswith(".manifest"):
            assert re.match(r"\d{20}\.manifest", manifest)

    # Start a table in V1 mode then migrate
    tbl = await db_no_v2_paths.create_table(
        "test_v2_migration",
        data=[{"id": 0}],
    )
    assert not await tbl.uses_v2_manifest_paths()
    manifests_dir = tmp_path / "test_v2_migration.lance" / "_versions"
    for manifest in os.listdir(manifests_dir):
        if manifest.endswith(".manifest"):
            assert re.match(r"\d\.manifest", manifest)

    await tbl.migrate_manifest_paths_v2()
    assert await tbl.uses_v2_manifest_paths()

    for manifest in os.listdir(manifests_dir):
        if manifest.endswith(".manifest"):
            assert re.match(r"\d{20}\.manifest", manifest)


@pytest.mark.asyncio
async def test_create_table_stable_row_ids_via_storage_options(tmp_path):
    """Test stable_row_ids via storage_options at connect time."""
    import lance

    # Connect with stable row IDs enabled as default for new tables
    db_with = await lancedb.connect_async(
        tmp_path, storage_options={"new_table_enable_stable_row_ids": "true"}
    )
    # Connect without stable row IDs (default)
    db_without = await lancedb.connect_async(
        tmp_path, storage_options={"new_table_enable_stable_row_ids": "false"}
    )

    # Create table using connection with stable row IDs enabled
    await db_with.create_table(
        "with_stable_via_opts",
        data=[{"id": i} for i in range(10)],
    )
    lance_ds_with = lance.dataset(tmp_path / "with_stable_via_opts.lance")
    fragments_with = lance_ds_with.get_fragments()
    assert len(fragments_with) > 0
    assert fragments_with[0].metadata.row_id_meta is not None

    # Create table using connection without stable row IDs
    await db_without.create_table(
        "without_stable_via_opts",
        data=[{"id": i} for i in range(10)],
    )
    lance_ds_without = lance.dataset(tmp_path / "without_stable_via_opts.lance")
    fragments_without = lance_ds_without.get_fragments()
    assert len(fragments_without) > 0
    assert fragments_without[0].metadata.row_id_meta is None


def test_create_table_stable_row_ids_via_storage_options_sync(tmp_path):
    """Test that enable_stable_row_ids can be set via storage_options (sync API)."""
    # Connect with stable row IDs enabled as default for new tables
    db_with = lancedb.connect(
        tmp_path, storage_options={"new_table_enable_stable_row_ids": "true"}
    )
    # Connect without stable row IDs (default)
    db_without = lancedb.connect(
        tmp_path, storage_options={"new_table_enable_stable_row_ids": "false"}
    )

    # Create table using connection with stable row IDs enabled
    tbl_with = db_with.create_table(
        "with_stable_sync",
        data=[{"id": i} for i in range(10)],
    )
    lance_ds_with = tbl_with.to_lance()
    fragments_with = lance_ds_with.get_fragments()
    assert len(fragments_with) > 0
    assert fragments_with[0].metadata.row_id_meta is not None

    # Create table using connection without stable row IDs
    tbl_without = db_without.create_table(
        "without_stable_sync",
        data=[{"id": i} for i in range(10)],
    )
    lance_ds_without = tbl_without.to_lance()
    fragments_without = lance_ds_without.get_fragments()
    assert len(fragments_without) > 0
    assert fragments_without[0].metadata.row_id_meta is None


@pytest.mark.asyncio
async def test_create_table_stable_row_ids_table_level_override(tmp_path):
    """Test that stable_row_ids can be enabled/disabled at create_table level."""
    import lance

    # Connect without any stable row ID setting
    db_default = await lancedb.connect_async(tmp_path)

    # Connect with stable row IDs enabled at connection level
    db_with_stable = await lancedb.connect_async(
        tmp_path, storage_options={"new_table_enable_stable_row_ids": "true"}
    )

    # Case 1: No connection setting, enable at table level
    await db_default.create_table(
        "table_level_enabled",
        data=[{"id": i} for i in range(10)],
        storage_options={"new_table_enable_stable_row_ids": "true"},
    )
    lance_ds = lance.dataset(tmp_path / "table_level_enabled.lance")
    fragments = lance_ds.get_fragments()
    assert len(fragments) > 0
    assert fragments[0].metadata.row_id_meta is not None, (
        "Table should have stable row IDs when enabled at table level"
    )

    # Case 2: Connection has stable row IDs, override with false at table level
    await db_with_stable.create_table(
        "table_level_disabled",
        data=[{"id": i} for i in range(10)],
        storage_options={"new_table_enable_stable_row_ids": "false"},
    )
    lance_ds = lance.dataset(tmp_path / "table_level_disabled.lance")
    fragments = lance_ds.get_fragments()
    assert len(fragments) > 0
    assert fragments[0].metadata.row_id_meta is None, (
        "Table should NOT have stable row IDs when disabled at table level"
    )


def test_create_table_stable_row_ids_table_level_override_sync(tmp_path):
    """Test that stable_row_ids can be enabled/disabled at create_table level (sync)."""
    # Connect without any stable row ID setting
    db_default = lancedb.connect(tmp_path)

    # Connect with stable row IDs enabled at connection level
    db_with_stable = lancedb.connect(
        tmp_path, storage_options={"new_table_enable_stable_row_ids": "true"}
    )

    # Case 1: No connection setting, enable at table level
    tbl = db_default.create_table(
        "table_level_enabled_sync",
        data=[{"id": i} for i in range(10)],
        storage_options={"new_table_enable_stable_row_ids": "true"},
    )
    lance_ds = tbl.to_lance()
    fragments = lance_ds.get_fragments()
    assert len(fragments) > 0
    assert fragments[0].metadata.row_id_meta is not None, (
        "Table should have stable row IDs when enabled at table level"
    )

    # Case 2: Connection has stable row IDs, override with false at table level
    tbl = db_with_stable.create_table(
        "table_level_disabled_sync",
        data=[{"id": i} for i in range(10)],
        storage_options={"new_table_enable_stable_row_ids": "false"},
    )
    lance_ds = tbl.to_lance()
    fragments = lance_ds.get_fragments()
    assert len(fragments) > 0
    assert fragments[0].metadata.row_id_meta is None, (
        "Table should NOT have stable row IDs when disabled at table level"
    )


def test_open_table_sync(tmp_db: lancedb.DBConnection):
    tmp_db.create_table("test", data=[{"id": 0}])
    assert tmp_db.open_table("test").count_rows() == 1
    assert tmp_db.open_table("test", index_cache_size=0).count_rows() == 1
    with pytest.raises(ValueError, match="Table 'does_not_exist' was not found"):
        tmp_db.open_table("does_not_exist")


def test_open_table_sync_with_location(tmp_path):
    db = lancedb.connect(tmp_path / "db")
    db.create_table("test", data=[{"id": 0}])
    dataset_path = tmp_path / "db" / "test.lance"

    other_db = lancedb.connect(tmp_path / "other")
    opened = other_db.open_table("test", location=str(dataset_path))
    assert opened.name == "test"
    assert opened.count_rows() == 1


def test_open_table_sync_lance_dataset_path_hint(tmp_path):
    data_dir = tmp_path / "data"
    lancedb.connect(data_dir).create_table("embeddings", data=[{"id": 0}])
    dataset_db = lancedb.connect(data_dir / "embeddings.lance")

    with pytest.raises(ValueError) as exc_info:
        dataset_db.open_table("embeddings")
    message = str(exc_info.value)
    assert "Table 'embeddings' was not found" in message
    assert "points to a Lance dataset rather than a database directory" in message
    assert f"parent directory '{data_dir}'" in message
    assert "open table 'embeddings' instead" in message

    with pytest.raises(ValueError) as exc_info:
        dataset_db.open_table("missing", location=str(tmp_path / "missing.lance"))
    assert "points to a Lance dataset" not in str(exc_info.value)


@pytest.mark.asyncio
async def test_open_table(tmp_path):
    from conftest import pandas_string_type

    db = await lancedb.connect_async(tmp_path)
    data = pd.DataFrame(
        {
            "vector": [[3.1, 4.1], [5.9, 26.5]],
            "item": ["foo", "bar"],
            "price": [10.0, 20.0],
        }
    )
    await db.create_table("test", data=data)

    tbl = await db.open_table("test")
    assert tbl.name == "test"
    assert (
        re.search(
            r"NativeTable\(test, uri=.*test\.lance, read_consistency_interval=None\)",
            str(tbl),
        )
        is not None
    )
    # pandas 3.0+ uses large_string, pandas 2.x uses string
    assert await tbl.schema() == pa.schema(
        {
            "vector": pa.list_(pa.float32(), list_size=2),
            "item": pandas_string_type(),
            "price": pa.float64(),
        }
    )

    # No way to verify this yet, but at least make sure we
    # can pass the parameter
    await db.open_table("test", index_cache_size=0)

    with pytest.raises(ValueError, match="was not found"):
        await db.open_table("does_not_exist")


def test_delete_table(tmp_db: lancedb.DBConnection):
    data = pd.DataFrame(
        {
            "vector": [[3.1, 4.1], [5.9, 26.5]],
            "item": ["foo", "bar"],
            "price": [10.0, 20.0],
        }
    )
    tmp_db.create_table("test", data=data)

    with pytest.raises(Exception):
        tmp_db.create_table("test", data=data)

    assert tmp_db.table_names() == ["test"]

    tmp_db.drop_table("test")
    assert tmp_db.table_names() == []

    tmp_db.create_table("test", data=data)
    assert tmp_db.table_names() == ["test"]

    # dropping a table that does not exist should pass
    # if ignore_missing=True
    tmp_db.drop_table("does_not_exist", ignore_missing=True)

    tmp_db.drop_all_tables()

    assert tmp_db.table_names() == []


def test_drop_table_async(tmp_db: lancedb.DBConnection):
    data = pd.DataFrame(
        {
            "vector": [[3.1, 4.1], [5.9, 26.5]],
            "item": ["foo", "bar"],
            "price": [10.0, 20.0],
        }
    )

    tmp_db.create_table("test", data=data)

    with pytest.raises(Exception):
        tmp_db.create_table("test", data=data)

    assert tmp_db.table_names() == ["test"]

    job = tmp_db.drop_table_async("test")
    assert job.id() is None
    assert job.status() == "finished"
    assert job.wait() is None
    assert tmp_db.table_names() == []

    tmp_db.create_table("test", data=data)
    assert tmp_db.table_names() == ["test"]

    tmp_db.drop_table("does_not_exist", ignore_missing=True)


@pytest.mark.asyncio
async def test_drop_table_async_connection(tmp_db_async: lancedb.AsyncConnection):
    await tmp_db_async.create_table("test", data=pa.table({"id": [1, 2]}))

    job = await tmp_db_async.drop_table_async("test")
    assert job.id() is None
    assert await job.status() == "finished"
    assert await job.wait() is None
    assert await tmp_db_async.table_names() == []


def test_drop_database(tmp_db: lancedb.DBConnection):
    data = pd.DataFrame(
        {
            "vector": [[3.1, 4.1], [5.9, 26.5]],
            "item": ["foo", "bar"],
            "price": [10.0, 20.0],
        }
    )
    new_data = pd.DataFrame(
        {
            "vector": [[5.1, 4.1], [5.9, 10.5]],
            "item": ["kiwi", "avocado"],
            "price": [12.0, 17.0],
        }
    )
    tmp_db.create_table("test", data=data)
    with pytest.raises(Exception):
        tmp_db.create_table("test", data=data)

    assert tmp_db.table_names() == ["test"]

    tmp_db.create_table("new_test", data=new_data)
    tmp_db.drop_database()
    assert tmp_db.table_names() == []

    # it should pass when no tables are present
    tmp_db.create_table("test", data=new_data)
    tmp_db.drop_table("test")
    assert tmp_db.table_names() == []
    tmp_db.drop_database()
    assert tmp_db.table_names() == []

    # creating an empty database with schema
    schema = pa.schema([pa.field("vector", pa.list_(pa.float32(), list_size=2))])
    tmp_db.create_table("empty_table", schema=schema)
    # dropping a empty database should pass
    tmp_db.drop_database()
    assert tmp_db.table_names() == []


def test_empty_or_nonexistent_table(mem_db: lancedb.DBConnection):
    with pytest.raises(Exception):
        mem_db.create_table("test_with_no_data")

    with pytest.raises(Exception):
        mem_db.open_table("does_not_exist")

    schema = pa.schema([pa.field("a", pa.int64(), nullable=False)])
    test = mem_db.create_table("test", schema=schema)

    class TestModel(LanceModel):
        a: int

    test2 = mem_db.create_table("test2", schema=TestModel)
    assert test.schema == test2.schema


@pytest.mark.asyncio
async def test_create_in_v2_mode():
    def make_data():
        for i in range(10):
            yield pa.record_batch([pa.array([x for x in range(1024)])], names=["x"])

    def make_table():
        return pa.table([pa.array([x for x in range(10 * 1024)])], names=["x"])

    schema = pa.schema([pa.field("x", pa.int64())])

    # Create table in v1 mode

    v1_db = await lancedb.connect_async(
        "memory://", storage_options={"new_table_data_storage_version": "legacy"}
    )

    tbl = await v1_db.create_table("test", data=make_data(), schema=schema)

    async def is_in_v2_mode(tbl):
        batches = (
            await tbl.query().limit(10 * 1024).to_batches(max_batch_length=1024 * 10)
        )
        num_batches = 0
        async for batch in batches:
            num_batches += 1
        return num_batches < 10

    assert not await is_in_v2_mode(tbl)

    # Create table in v2 mode
    v2_db = await lancedb.connect_async(
        "memory://", storage_options={"new_table_data_storage_version": "stable"}
    )

    tbl = await v2_db.create_table("test_v2", data=make_data(), schema=schema)

    assert await is_in_v2_mode(tbl)

    # Add data (should remain in v2 mode)
    await tbl.add(make_table())

    assert await is_in_v2_mode(tbl)

    # Create empty table in v2 mode and add data
    tbl = await v2_db.create_table("test_empty_v2", data=None, schema=schema)
    await tbl.add(make_table())

    assert await is_in_v2_mode(tbl)

    # Db uses v2 mode by default
    db = await lancedb.connect_async("memory://")

    tbl = await db.create_table("test_empty_v2_default", data=None, schema=schema)
    await tbl.add(make_table())

    assert await is_in_v2_mode(tbl)


def test_replace_index(mem_db: lancedb.DBConnection):
    table = mem_db.create_table(
        "test",
        [
            {"vector": np.random.rand(32), "item": "foo", "price": float(i)}
            for i in range(512)
        ],
    )
    table.create_index(
        num_partitions=2,
        num_sub_vectors=2,
    )

    with pytest.raises(Exception):
        table.create_index(
            num_partitions=2,
            num_sub_vectors=4,
            replace=False,
        )

    table.create_index(
        num_partitions=1,
        num_sub_vectors=2,
        replace=True,
        index_cache_size=10,
    )


def test_prefilter_with_index(mem_db: lancedb.DBConnection):
    data = [
        {"vector": np.random.rand(32), "item": "foo", "price": float(i)}
        for i in range(512)
    ]
    sample_key = data[100]["vector"]
    table = mem_db.create_table(
        "test",
        data,
    )
    table.create_index(
        num_partitions=2,
        num_sub_vectors=2,
    )
    table = (
        table.search(sample_key)
        .where("price == 500", prefilter=True)
        .limit(5)
        .to_arrow()
    )
    assert table.num_rows == 1


def test_create_table_with_invalid_names(tmp_db: lancedb.DBConnection):
    data = [{"vector": np.random.rand(128), "item": "foo"} for i in range(10)]
    with pytest.raises(ValueError):
        tmp_db.create_table("foo/bar", data)
    with pytest.raises(ValueError):
        tmp_db.create_table("foo bar", data)
    with pytest.raises(ValueError):
        tmp_db.create_table("foo$$bar", data)
    tmp_db.create_table("foo.bar", data)


def test_bypass_vector_index_sync(tmp_db: lancedb.DBConnection):
    data = [{"vector": np.random.rand(32)} for _ in range(512)]
    sample_key = data[100]["vector"]
    table = tmp_db.create_table(
        "test",
        data,
    )

    table.create_index(
        num_partitions=2,
        num_sub_vectors=2,
    )

    plan_with_index = table.search(sample_key).explain_plan(verbose=True)
    assert "ANN" in plan_with_index

    plan_without_index = (
        table.search(sample_key).bypass_vector_index().explain_plan(verbose=True)
    )
    assert "KNN" in plan_without_index


def test_local_namespace_operations(tmp_path):
    """Test that local mode namespace operations work via directory namespace."""
    db = lancedb.connect(tmp_path)

    # Root namespace starts empty
    assert db.list_namespaces().namespaces == []

    # Create and list child namespace
    db.create_namespace(["child"])
    assert "child" in db.list_namespaces().namespaces

    # List namespaces under child
    assert db.list_namespaces(namespace_path=["child"]).namespaces == []

    # Drop namespace
    db.drop_namespace(["child"])
    assert db.list_namespaces().namespaces == []


def test_local_sync_namespace_exists(tmp_path):
    db = lancedb.connect(tmp_path)

    assert db.namespace_exists([]) is True
    assert db.namespace_exists(["existing"]) is False
    db.create_namespace(["existing"])
    assert db.namespace_exists(["existing"]) is True
    db.drop_namespace(["existing"])
    assert db.namespace_exists(["existing"]) is False


@pytest.mark.asyncio
async def test_local_async_namespace_exists(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    await db.create_namespace(["existing"])
    await db.create_namespace(["existing", "nested"])

    assert await db.namespace_exists([]) is True
    assert await db.namespace_exists(["existing"]) is True
    assert await db.namespace_exists(["existing", "nested"]) is True
    assert await db.namespace_exists(["missing"]) is False
    assert await db.namespace_exists(["existing", "missing"]) is False
    assert await db.namespace_exists(["missing", "nested"]) is False

    await db.drop_namespace(["existing", "nested"])
    assert await db.namespace_exists(["existing", "nested"]) is False
    assert await db.namespace_exists(["existing"]) is True


def test_local_sync_namespace_uses_rust_without_python_client(tmp_path, monkeypatch):
    """Sync local namespace operations should avoid the Python namespace client."""
    db = lancedb.connect(tmp_path)

    def fail_namespace_client():
        raise AssertionError("Python namespace client should not be constructed")

    monkeypatch.setattr(db, "namespace_client", fail_namespace_client)

    db.create_namespace(["child"])
    assert "child" in db.list_namespaces().namespaces

    schema = pa.schema([pa.field("id", pa.int64())])
    table = db.create_table("tbl", schema=schema, namespace_path=["child"])
    assert table.namespace == ["child"]
    assert "tbl" in db.table_names(namespace_path=["child"])
    assert db.list_tables(namespace_path=["child"]).tables == ["tbl"]

    opened = db.open_table("tbl", namespace_path=["child"])
    assert opened.namespace == ["child"]

    db.drop_table("tbl", namespace_path=["child"])
    assert db.list_tables(namespace_path=["child"]).tables == []
    db.drop_namespace(["child"])
    assert db.list_namespaces().namespaces == []


def test_local_sync_namespace_preserves_public_errors(tmp_path):
    db = lancedb.connect(tmp_path)
    db.create_namespace(["child"])
    db.create_table(
        "tbl", schema=pa.schema([pa.field("id", pa.int64())]), namespace_path=["child"]
    )

    with pytest.raises(TableNotFoundError, match="child\\$missing"):
        db.open_table("missing", namespace_path=["child"])

    with pytest.raises(NamespaceNotEmptyError):
        db.drop_namespace(["child"])


def test_create_namespace_invalid_mode_raises(tmp_path):
    """Unrecognized create namespace modes raise a clear error."""
    db = lancedb.connect(tmp_path)
    with pytest.raises(ValueError, match="Invalid create namespace mode"):
        db.create_namespace(["child"], mode="frobnicate")


def test_drop_namespace_invalid_mode_raises(tmp_path):
    """Unrecognized drop namespace modes raise a clear error."""
    db = lancedb.connect(tmp_path)
    db.create_namespace(["child"])
    with pytest.raises(ValueError, match="Invalid drop namespace mode"):
        db.drop_namespace(["child"], mode="frobnicate")


def test_drop_namespace_invalid_behavior_raises(tmp_path):
    """Unrecognized drop namespace behaviors raise a clear error."""
    db = lancedb.connect(tmp_path)
    db.create_namespace(["child"])
    with pytest.raises(ValueError, match="Invalid drop namespace behavior"):
        db.drop_namespace(["child"], behavior="frobnicate")


@pytest.mark.parametrize(
    ("normalizer", "value", "expected"),
    [
        (_normalize_create_namespace_mode, "CrEaTe", "create"),
        (_normalize_drop_namespace_mode, "sKiP", "SKIP"),
        (_normalize_drop_namespace_behavior, "cAsCaDe", "CASCADE"),
    ],
)
def test_namespace_normalizers_are_case_insensitive(normalizer, value, expected):
    assert normalizer(value) == expected


@pytest.mark.parametrize(
    "normalizer",
    [
        _normalize_create_namespace_mode,
        _normalize_drop_namespace_mode,
        _normalize_drop_namespace_behavior,
    ],
)
def test_namespace_normalizers_allow_none(normalizer):
    assert normalizer(None) is None


@pytest.mark.parametrize(
    ("normalizer", "message"),
    [
        (_normalize_create_namespace_mode, "Invalid create namespace mode"),
        (_normalize_drop_namespace_mode, "Invalid drop namespace mode"),
        (_normalize_drop_namespace_behavior, "Invalid drop namespace behavior"),
    ],
)
def test_namespace_normalizers_reject_invalid_strings(normalizer, message):
    with pytest.raises(ValueError, match=message):
        normalizer("frobnicate")


@pytest.mark.parametrize(
    ("normalizer", "parameter"),
    [
        (_normalize_create_namespace_mode, "mode"),
        (_normalize_drop_namespace_mode, "mode"),
        (_normalize_drop_namespace_behavior, "behavior"),
    ],
)
def test_namespace_normalizers_reject_non_strings(normalizer, parameter):
    with pytest.raises(TypeError, match=rf"{parameter} must be a str or None, got int"):
        normalizer(1)


def test_embedded_namespace_modes_reject_non_strings(tmp_path):
    db = lancedb.connect(tmp_path)

    with pytest.raises(TypeError, match="mode must be a str or None, got int"):
        db.create_namespace(["child"], mode=1)

    db.create_namespace(["child"])
    with pytest.raises(TypeError, match="mode must be a str or None, got int"):
        db.drop_namespace(["child"], mode=1)
    with pytest.raises(TypeError, match="behavior must be a str or None, got int"):
        db.drop_namespace(["child"], behavior=1)


def test_clone_table_latest_version(tmp_path):
    """Test cloning a table with the latest version (default behavior)"""
    import os

    db = lancedb.connect(tmp_path)

    # Create source table with some data
    data = [
        {"id": 1, "text": "hello", "vector": [1.0, 2.0]},
        {"id": 2, "text": "world", "vector": [3.0, 4.0]},
    ]
    source_table = db.create_table("source", data=data)

    # Add more data to create a new version
    more_data = [{"id": 3, "text": "test", "vector": [5.0, 6.0]}]
    source_table.add(more_data)

    # Clone the table (should get latest version with 3 rows)
    source_uri = os.path.join(tmp_path, "source.lance")
    cloned_table = db.clone_table("cloned", source_uri)

    (source_base,) = cloned_table.list_bases()
    assert source_base.id == 0
    assert source_base.is_dataset_root

    # Verify cloned table has all 3 rows
    assert cloned_table.count_rows() == 3
    assert "cloned" in db.table_names()

    # Verify data matches
    cloned_data = cloned_table.to_pandas()
    assert len(cloned_data) == 3
    assert set(cloned_data["id"].tolist()) == {1, 2, 3}


def test_clone_table_specific_version(tmp_path):
    """Test cloning a table from a specific version"""
    import os

    db = lancedb.connect(tmp_path)

    # Create source table with initial data
    data = [
        {"id": 1, "text": "hello", "vector": [1.0, 2.0]},
        {"id": 2, "text": "world", "vector": [3.0, 4.0]},
    ]
    source_table = db.create_table("source", data=data)

    # Get the initial version
    initial_version = source_table.version

    # Add more data to create a new version
    more_data = [{"id": 3, "text": "test", "vector": [5.0, 6.0]}]
    source_table.add(more_data)

    # Verify source now has 3 rows
    assert source_table.count_rows() == 3

    # Clone from the initial version (should have only 2 rows)
    source_uri = os.path.join(tmp_path, "source.lance")
    cloned_table = db.clone_table("cloned", source_uri, source_version=initial_version)

    # Verify cloned table has only the initial 2 rows
    assert cloned_table.count_rows() == 2
    cloned_data = cloned_table.to_pandas()
    assert set(cloned_data["id"].tolist()) == {1, 2}


def test_clone_table_with_tag(tmp_path):
    """Test cloning a table from a tagged version"""
    import os

    db = lancedb.connect(tmp_path)

    # Create source table with initial data
    data = [
        {"id": 1, "text": "hello", "vector": [1.0, 2.0]},
        {"id": 2, "text": "world", "vector": [3.0, 4.0]},
    ]
    source_table = db.create_table("source", data=data)

    # Create a tag for the current version
    source_table.tags.create("v1.0", source_table.version)

    # Add more data after the tag
    more_data = [{"id": 3, "text": "test", "vector": [5.0, 6.0]}]
    source_table.add(more_data)

    # Verify source now has 3 rows
    assert source_table.count_rows() == 3

    # Clone from the tagged version (should have only 2 rows)
    source_uri = os.path.join(tmp_path, "source.lance")
    cloned_table = db.clone_table("cloned", source_uri, source_tag="v1.0")

    # Verify cloned table has only the tagged version's 2 rows
    assert cloned_table.count_rows() == 2
    cloned_data = cloned_table.to_pandas()
    assert set(cloned_data["id"].tolist()) == {1, 2}


@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.asyncio
async def test_clone_table_deep_clone_independent(tmp_path, use_async):
    """Test deep clone independence across latest, version, and tag."""
    import os

    source_uri = os.path.join(tmp_path, "source.lance")
    v1_data = [
        {"id": 1, "text": "hello", "vector": [1.0, 2.0]},
        {"id": 2, "text": "world", "vector": [3.0, 4.0]},
    ]
    v2_data = [{"id": 3, "text": "extra", "vector": [5.0, 6.0]}]

    if use_async:
        db = await lancedb.connect_async(tmp_path)
        source = await db.create_table("source", data=v1_data)
        v1 = await source.version()
        await source.tags.create("v1", v1)
        await source.add(v2_data)

        latest = await db.clone_table("deep_latest", source_uri, is_shallow=False)
        by_version = await db.clone_table(
            "deep_version", source_uri, source_version=v1, is_shallow=False
        )
        by_tag = await db.clone_table(
            "deep_tag", source_uri, source_tag="v1", is_shallow=False
        )

        assert await latest.list_bases() == []
        assert await by_version.list_bases() == []
        assert await by_tag.list_bases() == []

        await db.drop_table("source")

        reopened_latest = await db.open_table("deep_latest")
        reopened_version = await db.open_table("deep_version")
        reopened_tag = await db.open_table("deep_tag")
        assert sorted(
            r["id"] for r in (await reopened_latest.to_arrow()).to_pylist()
        ) == [
            1,
            2,
            3,
        ]
        assert sorted(
            r["id"] for r in (await reopened_version.to_arrow()).to_pylist()
        ) == [1, 2]
        assert sorted(r["id"] for r in (await reopened_tag.to_arrow()).to_pylist()) == [
            1,
            2,
        ]
        await reopened_latest.add([{"id": 4, "text": "more", "vector": [7.0, 8.0]}])
        assert await reopened_latest.count_rows() == 4
    else:
        db = lancedb.connect(tmp_path)
        source = db.create_table("source", data=v1_data)
        v1 = source.version
        source.tags.create("v1", v1)
        source.add(v2_data)

        latest = db.clone_table("deep_latest", source_uri, is_shallow=False)
        by_version = db.clone_table(
            "deep_version", source_uri, source_version=v1, is_shallow=False
        )
        by_tag = db.clone_table(
            "deep_tag", source_uri, source_tag="v1", is_shallow=False
        )

        assert latest.list_bases() == []
        assert by_version.list_bases() == []
        assert by_tag.list_bases() == []

        db.drop_table("source")

        reopened_latest = db.open_table("deep_latest")
        reopened_version = db.open_table("deep_version")
        reopened_tag = db.open_table("deep_tag")
        assert sorted(reopened_latest.to_arrow()["id"].to_pylist()) == [1, 2, 3]
        assert sorted(reopened_version.to_arrow()["id"].to_pylist()) == [1, 2]
        assert sorted(reopened_tag.to_arrow()["id"].to_pylist()) == [1, 2]
        reopened_latest.add([{"id": 4, "text": "more", "vector": [7.0, 8.0]}])
        assert reopened_latest.count_rows() == 4


@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.asyncio
async def test_clone_table_same_authority_and_cross_authority_reopen(
    tmp_path, use_async
):
    """Same-authority clones reopen directly; cross-authority bases fail closed."""
    lance = pytest.importorskip("lance")
    assert lance is not None
    source_db = lancedb.connect(tmp_path / "source_db")
    source_db.create_table(
        "source",
        data=[
            {"id": 1, "text": "hello", "vector": [1.0, 2.0]},
            {"id": 2, "text": "world", "vector": [3.0, 4.0]},
        ],
    )
    source_uri = str(tmp_path / "source_db" / "source.lance")
    cross_authority_base = "s3://external-bucket/media"

    if use_async:
        target_db = await lancedb.connect_async(tmp_path / "target_db")
        cloned = await target_db.clone_table("cloned", source_uri)
        assert set((await cloned.to_arrow())["id"].to_pylist()) == {1, 2}
        assert set((await cloned.to_lance()).to_table()["id"].to_pylist()) == {1, 2}

        # Both source_db and target_db use local file:// (same storage authority).
        reopened = await target_db.open_table("cloned")
        assert set((await reopened.to_arrow())["id"].to_pylist()) == {1, 2}

        reopened_explicit = await target_db.open_table(
            "cloned", base_store_params={source_uri: {}}
        )
        assert set((await reopened_explicit.to_arrow())["id"].to_pylist()) == {1, 2}

        await cloned.add_bases(cross_authority_base)
        with pytest.raises(ValueError, match="base_store_params"):
            await target_db.open_table("cloned")
        reopened_cross = await target_db.open_table(
            "cloned", base_store_params={cross_authority_base: {}}
        )
        assert set((await reopened_cross.to_arrow())["id"].to_pylist()) == {1, 2}
    else:
        target_db = lancedb.connect(tmp_path / "target_db")
        cloned = target_db.clone_table("cloned", source_uri)
        assert set(cloned.to_arrow()["id"].to_pylist()) == {1, 2}
        assert set(cloned.to_lance().to_table()["id"].to_pylist()) == {1, 2}

        reopened = target_db.open_table("cloned")
        assert set(reopened.to_arrow()["id"].to_pylist()) == {1, 2}

        reopened_explicit = target_db.open_table(
            "cloned", base_store_params={source_uri: {}}
        )
        assert set(reopened_explicit.to_arrow()["id"].to_pylist()) == {1, 2}

        cloned.add_bases(cross_authority_base)
        with pytest.raises(ValueError, match="base_store_params"):
            target_db.open_table("cloned")
        reopened_cross = target_db.open_table(
            "cloned", base_store_params={cross_authority_base: {}}
        )
        assert set(reopened_cross.to_arrow()["id"].to_pylist()) == {1, 2}


@pytest.mark.parametrize("namespace", [False, True])
def test_cross_authority_initial_bases_exist_ok(tmp_path, namespace):
    """Idempotent create_table with cross-authority initial_bases reopens cleanly."""
    root = tmp_path / "db"
    db = (
        lancedb.connect_namespace("dir", {"root": str(root)})
        if namespace
        else lancedb.connect(root)
    )
    kwargs = {
        "initial_bases": [lancedb.BasePath("s3://other-authority/media")],
        "exist_ok": True,
    }
    assert db.create_table("t", [{"id": 1}], **kwargs).count_rows() == 1
    assert db.create_table("t", [{"id": 1}], **kwargs).count_rows() == 1


def test_namespace_client_native_storage(tmp_path):
    """Test namespace_client() returns DirectoryNamespace for native storage."""
    from lance.namespace import DirectoryNamespace

    db = lancedb.connect(tmp_path)
    ns_client = db.namespace_client()

    assert isinstance(ns_client, DirectoryNamespace)
    # namespace_id() is a Rust debug string, which escapes the backslashes
    # in Windows paths.
    assert str(tmp_path).replace("\\", "\\\\") in ns_client.namespace_id()


def test_namespace_client_with_storage_options(tmp_path):
    """Test namespace_client() preserves storage options."""
    from lance.namespace import DirectoryNamespace

    storage_options = {"timeout": "10s"}
    db = lancedb.connect(tmp_path, storage_options=storage_options)
    ns_client = db.namespace_client()

    assert isinstance(ns_client, DirectoryNamespace)


def test_namespace_client_operations(tmp_path):
    """Test that namespace_client() returns a functional namespace client."""
    db = lancedb.connect(tmp_path)
    ns_client = db.namespace_client()

    # Create a table through the main db connection
    data = [{"id": 1, "text": "hello", "vector": [1.0, 2.0]}]
    db.create_table("test_table", data=data)

    # Verify the namespace client can see the table
    from lance_namespace import ListTablesRequest

    # id=[] means root namespace
    response = ns_client.list_tables(ListTablesRequest(id=[]))
    # Tables can be strings or objects with name attribute
    table_names = [t.name if hasattr(t, "name") else t for t in response.tables]
    assert "test_table" in table_names


def test_namespace_client_namespace_connection(tmp_path):
    """Test namespace_client() returns the backing client for namespace connections."""
    from lance.namespace import DirectoryNamespace

    db = lancedb.connect_namespace("dir", {"root": str(tmp_path)})
    ns_client = db.namespace_client()

    assert isinstance(ns_client, DirectoryNamespace)
    # namespace_id() is a Rust debug string, which escapes the backslashes
    # in Windows paths.
    assert str(tmp_path).replace("\\", "\\\\") in ns_client.namespace_id()


def test_from_inner_wraps_native_connection_in_async_connection(tmp_path):
    db = lancedb.connect(tmp_path)
    db.create_table("test", [{"id": 1}])

    reconstructed = lancedb.db.LanceDBConnection.from_inner(db._inner, None)
    assert isinstance(reconstructed._conn, lancedb.AsyncConnection)
    assert reconstructed._inner is db._inner
    assert list(reconstructed.list_tables()) == ["test"]
    with pytest.warns(DeprecationWarning, match="table_names"):
        assert reconstructed.table_names() == ["test"]
