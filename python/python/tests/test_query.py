# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from typing import List, Union
import shutil
import unittest.mock as mock
from datetime import timedelta
from decimal import Decimal
from fractions import Fraction
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import random
from threading import Thread
from urllib.parse import parse_qsl, unquote, urlsplit
import warnings

import lancedb
from lancedb.background_loop import LOOP
from lancedb.arrow import AsyncRecordBatchReader
from lancedb.conftest import MockTextEmbeddingFunction
from lancedb.db import AsyncConnection
from lancedb.embeddings import EmbeddingFunctionConfig
from lancedb.embeddings.base import TextEmbeddingFunction
from lancedb.embeddings.registry import get_registry, register
from lancedb.expr import col
from lancedb.index import BTree, FTS, IvfFlat, IvfPq
from lancedb.rerankers import LinearCombinationReranker, RRFReranker, Reranker
import lancedb.pydantic
import numpy as np
import pandas.testing as tm
import pyarrow as pa
import pyarrow.compute as pc
import pytest
import pytest_asyncio
from lancedb.pydantic import LanceModel, Vector
from lancedb.query import (
    AsyncFTSQuery,
    AsyncHybridQuery,
    AsyncQuery,
    AsyncQueryBase,
    AsyncVectorQuery,
    ColumnOrdering,
    LanceEmptyQueryBuilder,
    LanceFtsQueryBuilder,
    LanceHybridQueryBuilder,
    LanceVectorQueryBuilder,
    MatchQuery,
    PhraseQuery,
    Query,
    FullTextSearchQuery,
    ensure_vector_query,
)
from lancedb.rerankers.cross_encoder import CrossEncoderReranker
from lancedb.table import AsyncTable, LanceTable
from utils import exception_output
from importlib.util import find_spec


# Legacy v1 blob columns are only writable at file version <= 2.1.
LEGACY_BLOB_STORAGE_OPTIONS = {"new_table_data_storage_version": "2.1"}


def _blob_query_data():
    return pa.table(
        {
            "id": pa.array([1, 2, 3, 4], pa.int64()),
            "tag": pa.array(["drop", "keep", "keep", "keep"], pa.utf8()),
            "vector": pa.array(
                [[1.0, 0.0], [2.0, 0.0], [3.0, 0.0], [4.0, 0.0]],
                type=pa.list_(pa.float32(), list_size=2),
            ),
            "blob": pa.array([b"one", b"two", b"three", b"four"], pa.large_binary()),
        },
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("tag", pa.utf8()),
                pa.field("vector", pa.list_(pa.float32(), list_size=2)),
                pa.field(
                    "blob", pa.large_binary(), metadata={"lance-encoding:blob": "true"}
                ),
            ]
        ),
    )


def _fragment_query_data():
    return pa.table(
        {
            "id": pa.array([1, 2, 3, 4], pa.int64()),
            "text": pa.array(["one", "two", "three", "four"], pa.utf8()),
            "vector": pa.array(
                [[1.0, 0.0], [2.0, 0.0], [3.0, 0.0], [4.0, 0.0]],
                type=pa.list_(pa.float32(), list_size=2),
            ),
        }
    )


def _fragment_query_table(db, name):
    data = _fragment_query_data()
    table = db.create_table(name, data.slice(0, 2))
    table.add(data.slice(2, 2))
    return table


def _apply_fragment_restriction(query, restriction, fragment):
    if restriction == "ids":
        return query.fragment_ids([fragment.fragment_id])
    if restriction == "empty":
        return query.fragment_ids([])
    if restriction == "fragments":
        return query.with_fragments([fragment])
    raise AssertionError(f"unknown restriction: {restriction}")


def _create_blob_v2_query_table(db, name):
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("tag", pa.utf8()),
            pa.field("vector", pa.list_(pa.float32(), list_size=2)),
            lancedb.blob("blob"),
        ]
    )
    table = db.create_table(name, schema=schema)
    table.add(
        [
            {"id": 1, "tag": "drop", "vector": [1.0, 0.0], "blob": b"one"},
            {"id": 2, "tag": "keep", "vector": [2.0, 0.0], "blob": b"two"},
            {"id": 3, "tag": "keep", "vector": [3.0, 0.0], "blob": b"three"},
            {"id": 4, "tag": "keep", "vector": [4.0, 0.0], "blob": b"four"},
        ]
    )
    return table


async def _create_blob_v2_query_table_async(db, name):
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("tag", pa.utf8()),
            pa.field("vector", pa.list_(pa.float32(), list_size=2)),
            lancedb.blob("blob"),
        ]
    )
    table = await db.create_table(name, schema=schema)
    await table.add(
        [
            {"id": 1, "tag": "drop", "vector": [1.0, 0.0], "blob": b"one"},
            {"id": 2, "tag": "keep", "vector": [2.0, 0.0], "blob": b"two"},
            {"id": 3, "tag": "keep", "vector": [3.0, 0.0], "blob": b"three"},
            {"id": 4, "tag": "keep", "vector": [4.0, 0.0], "blob": b"four"},
        ]
    )
    return table


def _nested_blob_v2_query_schema():
    return pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("vector", pa.list_(pa.float32(), list_size=2)),
            pa.field(
                "info",
                pa.struct([pa.field("label", pa.string()), lancedb.blob("blob")]),
            ),
        ]
    )


def _nested_blob_v2_query_rows():
    return [
        {"id": 1, "vector": [1.0, 0.0], "info": {"label": "one", "blob": b"one"}},
        {"id": 2, "vector": [2.0, 0.0], "info": {"label": "two", "blob": b"two"}},
    ]


def _assert_lazy_blob(value, expected: bytes):
    assert hasattr(value, "readall")
    assert value.readall() == expected


def _assert_blob_bytes_projection(df):
    assert df["id_alias"].tolist() == [3, 4]
    assert df["payload"].tolist() == [b"three", b"four"]
    assert df["double_id"].tolist() == [6, 8]


def _blob_query_table(db, name, blob_schema):
    if blob_schema == "v1":
        return db.create_table(
            name, _blob_query_data(), storage_options=LEGACY_BLOB_STORAGE_OPTIONS
        )
    return _create_blob_v2_query_table(db, name)


async def _blob_query_table_async(db, name, blob_schema):
    if blob_schema == "v1":
        return await db.create_table(
            name, _blob_query_data(), storage_options=LEGACY_BLOB_STORAGE_OPTIONS
        )
    return await _create_blob_v2_query_table_async(db, name)


@pytest.fixture(scope="module")
def table(tmpdir_factory) -> lancedb.table.Table:
    tmp_path = str(tmpdir_factory.mktemp("data"))
    db = lancedb.connect(tmp_path)
    df = pa.table(
        {
            "vector": pa.array(
                [[1, 2], [3, 4]], type=pa.list_(pa.float32(), list_size=2)
            ),
            "id": pa.array([1, 2]),
            "str_field": pa.array(["a", "b"]),
            "float_field": pa.array([1.0, 2.0]),
        }
    )
    return db.create_table("test", df)


@pytest_asyncio.fixture
async def table_async(tmp_path) -> AsyncTable:
    conn = await lancedb.connect_async(
        tmp_path, read_consistency_interval=timedelta(seconds=0)
    )
    data = pa.table(
        {
            "vector": pa.array(
                [[1, 2], [3, 4]], type=pa.list_(pa.float32(), list_size=2)
            ),
            "id": pa.array([1, 2]),
            "str_field": pa.array(["a", "b"]),
            "float_field": pa.array([1.0, 2.0]),
            "text": pa.array(["a", "dog"]),
        }
    )
    return await conn.create_table("test", data)


@pytest_asyncio.fixture
async def table_struct_async(tmp_path) -> AsyncTable:
    conn = await lancedb.connect_async(
        tmp_path, read_consistency_interval=timedelta(seconds=0)
    )
    struct = pa.array([{"n_legs": 2, "animals": "Parrot"}, {"year": 2022, "n_legs": 4}])
    month = pa.array([4, 6])
    table = pa.Table.from_arrays([struct, month], names=["a", "month"])
    return await conn.create_table("test_struct", table)


@pytest.fixture
def multivec_table(vector_value_type=pa.float32()) -> lancedb.table.Table:
    db = lancedb.connect("memory://")
    # Generate 256 rows of data
    num_rows = 256

    # Generate data for each column
    vector_data = [
        [[i, i + 1], [i + 2, i + 3]] for i in range(num_rows)
    ]  # Adjust to match nested structure
    id_data = list(range(1, num_rows + 1))
    float_field_data = [float(i) for i in range(1, num_rows + 1)]

    # Create the Arrow table
    df = pa.table(
        {
            "vector": pa.array(
                vector_data, type=pa.list_(pa.list_(vector_value_type, list_size=2))
            ),
            "id": pa.array(id_data),
            "float_field": pa.array(float_field_data),
        }
    )
    return db.create_table("test", df)


@pytest_asyncio.fixture
async def multivec_table_async(vector_value_type=pa.float32()) -> AsyncTable:
    conn = await lancedb.connect_async(
        "memory://", read_consistency_interval=timedelta(seconds=0)
    )
    # Generate 256 rows of data
    num_rows = 256

    # Generate data for each column
    vector_data = [
        [[i, i + 1], [i + 2, i + 3]] for i in range(num_rows)
    ]  # Adjust to match nested structure
    id_data = list(range(1, num_rows + 1))
    float_field_data = [float(i) for i in range(1, num_rows + 1)]

    # Create the Arrow table
    df = pa.table(
        {
            "vector": pa.array(
                vector_data, type=pa.list_(pa.list_(vector_value_type, list_size=2))
            ),
            "id": pa.array(id_data),
            "float_field": pa.array(float_field_data),
        }
    )
    return await conn.create_table("test_async", df)


def test_cast(table):
    class TestModel(LanceModel):
        vector: Vector(2)
        id: int
        str_field: str
        float_field: float

    q = LanceVectorQueryBuilder(table, [0, 0], "vector").limit(1)
    results = q.to_pydantic(TestModel)
    assert len(results) == 1
    r0 = results[0]
    assert isinstance(r0, TestModel)
    assert r0.id == 1
    assert r0.vector == [1, 2]
    assert r0.str_field == "a"
    assert r0.float_field == 1.0


def test_offset(table):
    results_without_offset = LanceVectorQueryBuilder(table, [0, 0], "vector")
    assert len(results_without_offset.to_pandas()) == 2
    results_with_offset = LanceVectorQueryBuilder(table, [0, 0], "vector").offset(1)
    assert len(results_with_offset.to_pandas()) == 1


@pytest.mark.asyncio
async def test_query_to_pandas_kwargs(table, table_async):
    sync_df = (
        LanceVectorQueryBuilder(table, [0, 0], "vector")
        .select(["id"])
        .limit(1)
        .to_pandas(split_blocks=True)
    )
    assert sync_df["id"].tolist() == [1]

    async_df = await (
        table_async.query().select(["id"]).limit(2).to_pandas(split_blocks=True)
    )
    assert async_df["id"].tolist() == [1, 2]


@pytest.mark.parametrize("blob_mode", ["lazy", "bytes", "descriptions"])
def test_plain_scan_query_to_pandas_blob_modes(tmp_db, blob_mode):
    pytest.importorskip("lance")
    table = tmp_db.create_table(
        f"test_query_to_pandas_blob_{blob_mode}",
        _blob_query_data(),
        storage_options=LEGACY_BLOB_STORAGE_OPTIONS,
    )

    df = (
        table.search()
        .select(["id", "blob"])
        .where("id = 1")
        .to_pandas(blob_mode=blob_mode)
    )

    assert df["id"].tolist() == [1]
    if blob_mode == "lazy":
        _assert_lazy_blob(df["blob"].iloc[0], b"one")
    elif blob_mode == "bytes":
        assert df["blob"].tolist() == [b"one"]
    else:
        first = df["blob"].iloc[0]
        assert first != b"one"
        assert not hasattr(first, "readall")


@pytest.mark.parametrize("blob_schema", ["v1", "v2"])
def test_plain_scan_query_to_pandas_blob_bytes_projection(tmp_db, blob_schema):
    pytest.importorskip("lance")
    table = _blob_query_table(
        tmp_db, f"test_query_to_pandas_blob_{blob_schema}_bytes", blob_schema
    )

    df = (
        table.search()
        .where("id >= 2")
        .select({"id_alias": "id", "payload": "blob", "double_id": "id * 2"})
        .limit(2)
        .offset(1)
        .to_pandas(blob_mode="bytes")
    )

    _assert_blob_bytes_projection(df)
    assert "_rowid" not in df.columns


@pytest.mark.parametrize("blob_mode", ["bytes", "descriptions"])
def test_plain_scan_query_to_pandas_blob_mode_uses_native_path(
    tmp_db, monkeypatch, blob_mode
):
    pytest.importorskip("lance")
    table = tmp_db.create_table(
        "test_query_to_pandas_blob_no_arrow_collect",
        _blob_query_data(),
        storage_options=LEGACY_BLOB_STORAGE_OPTIONS,
    )
    query = table.search().where("id = 1").select(["id", "blob"])

    def fail_to_arrow(*args, **kwargs):
        raise AssertionError("to_arrow should not be called before native pandas")

    if blob_mode == "descriptions":
        monkeypatch.setattr(query, "to_arrow", fail_to_arrow)

    df = query.to_pandas(blob_mode=blob_mode)

    assert df["id"].tolist() == [1]
    if blob_mode == "bytes":
        assert df["blob"].tolist() == [b"one"]
    else:
        first = df["blob"].iloc[0]
        assert first != b"one"
        assert not hasattr(first, "readall")


def test_plain_scan_query_to_pandas_blob_descriptions_flatten_uses_scanner(
    tmp_db, monkeypatch
):
    pytest.importorskip("lance")
    table = tmp_db.create_table(
        "test_query_to_pandas_blob_desc_flatten",
        _blob_query_data(),
        storage_options=LEGACY_BLOB_STORAGE_OPTIONS,
    )
    query = table.search().where("id = 1").select(["id", "blob"])

    def fail_to_arrow(*args, **kwargs):
        raise AssertionError("to_arrow should not be called before scanner pandas")

    monkeypatch.setattr(query, "to_arrow", fail_to_arrow)

    df = query.to_pandas(blob_mode="descriptions", flatten=True)

    assert df["id"].tolist() == [1]
    assert any(column == "blob" or column.startswith("blob.") for column in df.columns)


def test_plain_scan_query_to_pandas_scanner_state(tmp_db):
    pytest.importorskip("lance")
    data = _blob_query_data()
    table = tmp_db.create_table(
        "test_query_to_pandas_scanner_state",
        data.slice(0, 2),
        storage_options=LEGACY_BLOB_STORAGE_OPTIONS,
    )
    table.add(data.slice(2, 2))

    fragments = table.to_lance().get_fragments()
    assert len(fragments) == 2

    query = (
        table.search()
        .select(["id", "blob"])
        .with_row_address()
        .fragment_ids([fragments[1].fragment_id])
    )
    query_obj = query.to_query_object()
    assert query_obj.with_row_address is True
    assert query_obj.fragment_ids == [fragments[1].fragment_id]

    df = query.to_pandas(blob_mode="descriptions")

    assert df["id"].tolist() == [3, 4]
    assert "_rowaddr" in df.columns
    assert {rowaddr >> 32 for rowaddr in df["_rowaddr"]} == {fragments[1].fragment_id}

    df_by_fragment = (
        table.search()
        .select(["id", "blob"])
        .with_fragments([fragments[0]])
        .to_pandas(blob_mode="descriptions")
    )
    assert df_by_fragment["id"].tolist() == [1, 2]

    empty = (
        table.search()
        .select(["id", "blob"])
        .fragment_ids([])
        .to_pandas(blob_mode="descriptions")
    )
    assert empty.empty
    with pytest.raises(ValueError, match="fragment_ids not found in dataset: 999"):
        (
            table.search()
            .select(["id", "blob"])
            .fragment_ids([999])
            .to_pandas(blob_mode="descriptions")
        )


@pytest.mark.parametrize(
    "terminal",
    [
        "to_arrow",
        "to_batches",
        "to_pandas",
        "to_polars",
        "to_list",
        "explain_plan",
        "analyze_plan",
    ],
)
def test_fragment_constraints_fail_loud_on_unsupported_paths(tmp_db, terminal):
    pytest.importorskip("lance")
    table = _fragment_query_table(tmp_db, f"fragment_guard_{terminal}")
    fragment_id = table.to_lance().get_fragments()[0].fragment_id
    query = table.search().fragment_ids([fragment_id])

    with pytest.raises(NotImplementedError, match="fragment selection"):
        getattr(query, terminal)()


def test_with_fragments_fails_loud_on_plain_and_vector_queries(tmp_db):
    pytest.importorskip("lance")
    table = _fragment_query_table(tmp_db, "fragment_guard_with_fragments")
    fragment = table.to_lance().get_fragments()[0]

    for query in (
        table.search().with_fragments([fragment]),
        table.search([0.0, 0.0]).with_fragments([fragment]),
    ):
        with pytest.raises(NotImplementedError, match="fragment selection"):
            query.to_arrow()


@pytest.mark.parametrize("restriction", ["ids", "empty", "fragments"])
def test_fts_count_rows_rejects_fragment_constraints(tmp_db, restriction):
    pytest.importorskip("lance")
    table = _fragment_query_table(tmp_db, f"fts_count_rows_{restriction}")
    table.create_index("text", config=FTS(with_position=False))
    fragment = table.to_lance().get_fragments()[1]
    query = _apply_fragment_restriction(
        table.search("one", query_type="fts"), restriction, fragment
    )

    with pytest.raises(NotImplementedError, match="fragment selection"):
        query.count_rows()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "terminal",
    [
        "to_arrow",
        "to_batches",
        "to_pandas",
        "to_polars",
        "to_list",
        "explain_plan",
        "analyze_plan",
    ],
)
async def test_async_fragment_constraints_fail_loud_on_unsupported_paths(
    tmp_db_async, terminal
):
    pytest.importorskip("lance")
    data = _fragment_query_data()
    table = await tmp_db_async.create_table(
        f"async_fragment_guard_{terminal}", data.slice(0, 2)
    )
    await table.add(data.slice(2, 2))
    fragments = (await table.to_lance()).get_fragments()
    query = table.query().fragment_ids([fragments[0].fragment_id])

    with pytest.raises(NotImplementedError, match="fragment selection"):
        await getattr(query, terminal)()


@pytest.mark.asyncio
async def test_async_with_fragments_fails_loud_on_plain_and_vector_queries(
    tmp_db_async,
):
    pytest.importorskip("lance")
    data = _fragment_query_data()
    table = await tmp_db_async.create_table(
        "async_fragment_guard_with_fragments", data.slice(0, 2)
    )
    await table.add(data.slice(2, 2))
    fragments = (await table.to_lance()).get_fragments()

    for query in (
        table.query().with_fragments([fragments[0]]),
        table.query().nearest_to([0.0, 0.0]).with_fragments([fragments[0]]),
    ):
        with pytest.raises(NotImplementedError, match="fragment selection"):
            await query.to_arrow()


@pytest.mark.asyncio
async def test_async_plain_scan_fragment_constraints_preserved(tmp_db_async):
    pytest.importorskip("lance")
    data = _blob_query_data()
    table = await tmp_db_async.create_table(
        "async_fragment_supported",
        data.slice(0, 2),
        storage_options=LEGACY_BLOB_STORAGE_OPTIONS,
    )
    await table.add(data.slice(2, 2))
    fragments = (await table.to_lance()).get_fragments()

    df = await (
        table.query()
        .select(["id", "blob"])
        .fragment_ids([fragments[1].fragment_id])
        .to_pandas(blob_mode="descriptions")
    )

    assert df["id"].tolist() == [3, 4]


@pytest.mark.asyncio
@pytest.mark.parametrize("restriction", ["ids", "empty", "fragments"])
async def test_async_fts_count_rows_rejects_fragment_constraints(
    tmp_db_async, restriction
):
    pytest.importorskip("lance")
    data = _fragment_query_data()
    table = await tmp_db_async.create_table(
        f"async_fts_count_rows_{restriction}", data.slice(0, 2)
    )
    await table.add(data.slice(2, 2))
    await table.create_index("text", config=FTS(with_position=False))
    fragment = (await table.to_lance()).get_fragments()[1]
    query = _apply_fragment_restriction(
        table.query().nearest_to_text("one"), restriction, fragment
    )

    with pytest.raises(NotImplementedError, match="fragment selection"):
        await query.count_rows()

    transitioned = _apply_fragment_restriction(
        table.query(), restriction, fragment
    ).nearest_to_text("one")
    with pytest.raises(NotImplementedError, match="fragment selection"):
        await transitioned.count_rows()


@pytest.mark.asyncio
@pytest.mark.parametrize("restriction", ["ids", "empty", "fragments"])
@pytest.mark.parametrize(
    "transition",
    ["query_to_vector", "query_to_fts", "fts_to_hybrid", "vector_to_hybrid"],
)
async def test_async_fragment_constraints_survive_query_transitions(
    tmp_db_async, transition, restriction
):
    pytest.importorskip("lance")
    data = _fragment_query_data()
    table = await tmp_db_async.create_table(
        f"async_transition_{transition}_{restriction}", data.slice(0, 2)
    )
    await table.add(data.slice(2, 2))
    await table.create_index("text", config=FTS(with_position=False))
    fragment = (await table.to_lance()).get_fragments()[1]

    if transition == "query_to_vector":
        query = _apply_fragment_restriction(
            table.query(), restriction, fragment
        ).nearest_to([0.0, 0.0])
    elif transition == "query_to_fts":
        query = _apply_fragment_restriction(
            table.query(), restriction, fragment
        ).nearest_to_text("one")
    elif transition == "fts_to_hybrid":
        query = _apply_fragment_restriction(
            table.query().nearest_to_text("one"), restriction, fragment
        ).nearest_to([0.0, 0.0])
    else:
        query = _apply_fragment_restriction(
            table.query().nearest_to([0.0, 0.0]), restriction, fragment
        ).nearest_to_text("one")

    with pytest.raises(NotImplementedError, match="fragment selection"):
        await query.to_arrow()


@pytest.mark.asyncio
async def test_async_plain_scan_query_to_pandas_blob_projection(tmp_db_async):
    pytest.importorskip("lance")
    table = await tmp_db_async.create_table(
        "test_async_query_to_pandas_blob_projection",
        _blob_query_data(),
        storage_options=LEGACY_BLOB_STORAGE_OPTIONS,
    )

    lazy_df = await (
        table.query().where("id = 1").select(["id", "blob"]).to_pandas(blob_mode="lazy")
    )
    assert lazy_df["id"].tolist() == [1]
    _assert_lazy_blob(lazy_df["blob"].iloc[0], b"one")

    desc_df = await (
        table.query()
        .where("id = 1")
        .select(["blob"])
        .to_pandas(blob_mode="descriptions")
    )
    first = desc_df["blob"].iloc[0]
    assert first != b"one"
    assert not hasattr(first, "readall")


@pytest.mark.asyncio
@pytest.mark.parametrize("blob_schema", ["v1", "v2"])
async def test_async_plain_scan_query_to_pandas_blob_bytes_projection(
    tmp_db_async, blob_schema
):
    pytest.importorskip("lance")
    table = await _blob_query_table_async(
        tmp_db_async,
        f"test_async_query_to_pandas_blob_{blob_schema}_bytes",
        blob_schema,
    )

    df = await (
        table.query()
        .where("id >= 2")
        .select({"id_alias": "id", "payload": "blob", "double_id": "id * 2"})
        .limit(2)
        .offset(1)
        .to_pandas(blob_mode="bytes")
    )

    _assert_blob_bytes_projection(df)
    assert "_rowid" not in df.columns


@pytest.mark.asyncio
@pytest.mark.parametrize("blob_mode", ["bytes", "descriptions"])
async def test_async_plain_scan_query_to_pandas_blob_mode_uses_native_path(
    tmp_db_async, monkeypatch, blob_mode
):
    pytest.importorskip("lance")
    table = await tmp_db_async.create_table(
        "test_async_query_to_pandas_blob_no_arrow_collect",
        _blob_query_data(),
        storage_options=LEGACY_BLOB_STORAGE_OPTIONS,
    )
    query = table.query().where("id = 1").select(["id", "blob"])

    async def fail_to_arrow(*args, **kwargs):
        raise AssertionError("to_arrow should not be called before native pandas")

    if blob_mode == "descriptions":
        monkeypatch.setattr(query, "to_arrow", fail_to_arrow)

    df = await query.to_pandas(blob_mode=blob_mode)

    assert df["id"].tolist() == [1]
    if blob_mode == "bytes":
        assert df["blob"].tolist() == [b"one"]
    else:
        first = df["blob"].iloc[0]
        assert first != b"one"
        assert not hasattr(first, "readall")


def test_vector_query_to_pandas_blob_mode_requires_native_path(tmp_db):
    pytest.importorskip("lance")
    table = tmp_db.create_table(
        "test_vector_query_blob_mode",
        _blob_query_data(),
        storage_options=LEGACY_BLOB_STORAGE_OPTIONS,
    )

    with pytest.raises(RuntimeError, match="no fetchable blob v2 source"):
        table.search([1.0, 0.0]).select(["blob", "vector"]).limit(1).to_pandas(
            blob_mode="lazy"
        )


def test_vector_query_to_pandas_legacy_blob_descriptions_and_bytes(tmp_db):
    pytest.importorskip("lance")
    table = tmp_db.create_table(
        "test_vector_query_blob_descriptions",
        _blob_query_data(),
        storage_options=LEGACY_BLOB_STORAGE_OPTIONS,
    )
    query = table.search([1.0, 0.0]).select(["blob", "vector"]).limit(1)

    df = query.to_pandas(blob_mode="descriptions")
    assert df["blob"].tolist() == [{"position": 0, "size": 3}]

    with pytest.raises(ValueError, match=r"\['blob'\].*local plain scans"):
        query.to_pandas(blob_mode="bytes")
    with pytest.raises(ValueError, match=r"\['blob'\].*local plain scans"):
        query.to_arrow(blob_mode="bytes")
    table_arrow = table.to_arrow(blob_mode="bytes")
    assert table_arrow.schema.field("blob").type == pa.large_binary()
    assert "_rowid" not in table_arrow.column_names
    assert table_arrow["blob"].to_pylist() == [b"one", b"two", b"three", b"four"]
    assert table.to_pandas(blob_mode="bytes")["blob"].tolist() == [
        b"one",
        b"two",
        b"three",
        b"four",
    ]


@pytest.mark.parametrize("blob_mode", ["default", "lazy", "bytes", "descriptions"])
@pytest.mark.parametrize("with_row_id", [None, True, False])
def test_vector_query_to_pandas_blob_v2_modes(tmp_db, blob_mode, with_row_id):
    pytest.importorskip("lance")
    table = _create_blob_v2_query_table(tmp_db, f"test_vector_blob_v2_{blob_mode}")

    query = table.search([1.0, 0.0]).select(["id", "blob", "vector"]).limit(1)
    if with_row_id is not None:
        query = query.with_row_id(with_row_id)
    df = (
        query.to_pandas()
        if blob_mode == "default"
        else query.to_pandas(blob_mode=blob_mode)
    )

    assert df["id"].tolist() == [1]
    assert ("_rowid" in df.columns) == (with_row_id is True)
    if blob_mode == "bytes":
        assert df["blob"].tolist() == [b"one"]
    else:
        descriptor = df["blob"].iloc[0]
        assert descriptor != b"one"
        assert not hasattr(descriptor, "readall")
        assert "_lance_row_id" not in descriptor


@pytest.mark.parametrize("blob_mode", ["lazy", "bytes", "descriptions"])
def test_blob_v2_non_scan_query_shapes_to_pandas(tmp_db, blob_mode):
    pytest.importorskip("lance")
    table = _create_blob_v2_query_table(tmp_db, "test_blob_v2_query_shapes")
    table.create_index("tag", config=FTS())

    queries = [
        table.search("keep", query_type="fts").limit(2),
        table.search(query_type="hybrid").vector([1.0, 0.0]).text("keep").limit(2),
        table.take_offsets([1, 2]).select(["id", "blob"]),
    ]
    for query in queries:
        df = query.to_pandas(blob_mode=blob_mode)
        assert len(df) == 2
        if blob_mode == "bytes":
            assert df["blob"].tolist() == [
                {1: b"one", 2: b"two", 3: b"three", 4: b"four"}[row_id]
                for row_id in df["id"]
            ]
        else:
            assert all("_lance_row_id" not in blob for blob in df["blob"])
        assert "_rowid" not in df.columns


@pytest.mark.parametrize("rename_parent", [False, True])
def test_vector_query_to_pandas_nested_blob_bytes(tmp_db, rename_parent):
    pytest.importorskip("lance")
    table = tmp_db.create_table(
        f"test_vector_nested_blob_{rename_parent}",
        schema=_nested_blob_v2_query_schema(),
    )
    table.add(_nested_blob_v2_query_rows())

    projection = {"id": "id", "renamed": "info"} if rename_parent else ["id", "info"]
    df = (
        table.search([1.0, 0.0])
        .select(projection)
        .limit(2)
        .to_pandas(blob_mode="bytes")
    )

    assert df["id"].tolist() == [1, 2]
    parent = "renamed" if rename_parent else "info"
    assert df[parent].tolist() == [
        {"label": "one", "blob": b"one"},
        {"label": "two", "blob": b"two"},
    ]
    for blob_mode in ("lazy", "descriptions"):
        descriptors = (
            table.search([1.0, 0.0])
            .select(projection)
            .limit(1)
            .to_pandas(blob_mode=blob_mode)
        )
        assert "_lance_row_id" not in descriptors[parent].iloc[0]["blob"]


@pytest.mark.asyncio
async def test_async_vector_query_to_pandas_nested_blob_bytes(tmp_db_async):
    pytest.importorskip("lance")
    table = await tmp_db_async.create_table(
        "test_async_vector_nested_blob",
        schema=_nested_blob_v2_query_schema(),
    )
    await table.add(_nested_blob_v2_query_rows())

    df = await (
        table.vector_search([1.0, 0.0])
        .select(["id", "info"])
        .limit(2)
        .to_pandas(blob_mode="bytes")
    )

    assert df["id"].tolist() == [1, 2]
    assert df["info"].tolist() == [
        {"label": "one", "blob": b"one"},
        {"label": "two", "blob": b"two"},
    ]


def test_to_pandas_without_flatten_keeps_blob_handles(tmp_db):
    pytest.importorskip("lance")
    table = _create_blob_v2_query_table(tmp_db, "flatten_false")
    query = table.search().where("id = 1")

    async def to_pandas_async(flatten):
        return await table._table.query().where("id = 1").to_pandas(flatten=flatten)

    for flatten in (None, False):
        for df in (
            query.to_pandas(flatten=flatten),
            LOOP.run(to_pandas_async(flatten)),
        ):
            _assert_lazy_blob(df["blob"][0], b"one")

    # 0 equals False, but it is not a valid depth.
    with pytest.raises(ValueError, match="positive integer for flatten"):
        query.to_pandas(flatten=0)
    with pytest.raises(ValueError, match="positive integer for flatten"):
        LOOP.run(to_pandas_async(0))


def test_blob_v2_vector_projection_and_plain_scan_options(tmp_db, monkeypatch):
    pytest.importorskip("lance")
    table = _create_blob_v2_query_table(tmp_db, "test_blob_v2_pandas_options")

    df = (
        table.search([1.0, 0.0])
        .select({"payload": "blob", "id": "id"})
        .limit(1)
        .to_pandas(blob_mode="bytes")
    )
    assert df["payload"].tolist() == [b"one"]

    query = table.search().where("id = 1")

    def fail_to_lance(*args, **kwargs):
        raise AssertionError("blob v2 bytes should not open a pylance dataset")

    monkeypatch.setattr(table, "to_lance", fail_to_lance)
    assert query.to_pandas(blob_mode="bytes", flatten=True)["blob"].tolist() == [b"one"]

    flattened_lazy = table.search().where("id = 1").to_pandas(flatten=True)
    assert flattened_lazy["id"].tolist() == [1]
    assert not any("_lance_row_id" in col for col in flattened_lazy.columns)

    timed = (
        table.search()
        .where("id = 1")
        .to_pandas(blob_mode="bytes", timeout=timedelta(seconds=10))
    )
    assert timed["blob"].tolist() == [b"one"]

    timed_lazy = table.search().where("id = 1").to_pandas(timeout=timedelta(seconds=10))
    assert timed_lazy["id"].tolist() == [1]


def test_blob_v2_pandas_preserves_fetch_error(tmp_db, monkeypatch):
    pytest.importorskip("lance")
    table = _create_blob_v2_query_table(tmp_db, "test_blob_v2_fetch_error")

    def missing_blob(*args, **kwargs):
        raise FileNotFoundError("missing obj.bin")

    monkeypatch.setattr(table, "fetch_blobs", missing_blob)
    with pytest.raises(FileNotFoundError, match="missing obj.bin"):
        table.search().to_pandas(blob_mode="bytes")


@pytest.mark.asyncio
@pytest.mark.parametrize("blob_mode", ["lazy", "bytes", "descriptions"])
@pytest.mark.parametrize("with_row_id", [False, True])
async def test_async_vector_query_to_pandas_blob_v2_modes(
    tmp_db_async, blob_mode, with_row_id
):
    pytest.importorskip("lance")
    table = await _create_blob_v2_query_table_async(
        tmp_db_async, f"test_async_vector_blob_v2_{blob_mode}"
    )

    query = table.vector_search([1.0, 0.0]).limit(1)
    if with_row_id:
        query = query.with_row_id()
    df = await query.to_pandas(blob_mode=blob_mode)
    assert df["id"].tolist() == [1]
    assert ("_rowid" in df.columns) == with_row_id
    if blob_mode == "bytes":
        assert df["blob"].tolist() == [b"one"]
    else:
        assert "_lance_row_id" not in df["blob"].iloc[0]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "blob_mode",
    [None, "descriptions", "bytes"],
    ids=["arrow-lazy", "batches-descriptions", "batches-bytes"],
)
async def test_async_blob_query_preserves_row_id_after_nearest_to(
    tmp_db_async, blob_mode
):
    table = await _create_blob_v2_query_table_async(tmp_db_async, "blob_row_id")
    query = table.query().with_row_id().nearest_to([1.0, 0.0]).limit(1)

    if blob_mode is None:
        result = await query.to_arrow()
    else:
        reader = await query.to_batches(blob_mode=blob_mode)
        result = pa.Table.from_batches(await reader.read_all(), schema=reader.schema)

    assert "_rowid" in result.column_names
    assert result.select(["id", "_rowid"]).to_pylist() == [{"id": 1, "_rowid": 0}]
    if blob_mode == "bytes":
        assert result["blob"].to_pylist() == [b"one"]


@pytest.mark.asyncio
async def test_async_take_query_to_pandas_blob_v2_bytes(tmp_db_async):
    pytest.importorskip("lance")
    table = await _create_blob_v2_query_table_async(
        tmp_db_async, "test_async_take_blob_v2"
    )

    df = await table.take_offsets([1, 2]).to_pandas(blob_mode="bytes")
    assert set(df["blob"]) == {b"two", b"three"}
    ordered = await table.take_offsets([2, 1], preserve_order=True).to_pandas(
        blob_mode="bytes"
    )
    assert ordered["blob"].tolist() == [b"three", b"two"]


def test_order_by_plain_query(mem_db):
    table = mem_db.create_table(
        "test_order_by",
        pa.table(
            {
                "group": [1, 1, 1, 2],
                "score": [None, 1.0, 1.0, 0.5],
                "name": ["z", "b", "a", "c"],
            }
        ),
    )

    res = (
        table.search()
        .order_by(
            [
                ColumnOrdering(column_name="group", ascending=True, nulls_first=False),
                ColumnOrdering(column_name="score", ascending=True, nulls_first=True),
                ColumnOrdering(column_name="name", ascending=True, nulls_first=False),
            ]
        )
        .to_arrow()
    )

    assert res.select(["group", "score", "name"]).to_pylist() == [
        {"group": 1, "score": None, "name": "z"},
        {"group": 1, "score": 1.0, "name": "a"},
        {"group": 1, "score": 1.0, "name": "b"},
        {"group": 2, "score": 0.5, "name": "c"},
    ]


def test_order_by_copies_column_ordering(mem_db):
    table = mem_db.create_table("ordering_snapshot", [{"id": 2}, {"id": 1}])
    ordering = ColumnOrdering(column_name="id")
    query = table.search().order_by(ordering)

    assert [row["id"] for row in query.to_list()] == [1, 2]
    ordering.ascending = False
    assert [row["id"] for row in query.to_list()] == [1, 2]
    assert [row["id"] for row in table.search().order_by(ordering).to_list()] == [2, 1]


@pytest.mark.asyncio
async def test_order_by_async_query(mem_db_async: AsyncConnection):
    table = await mem_db_async.create_table(
        "test_order_by_async",
        pa.table(
            {
                "group": [1, 1, 1, 2],
                "score": [None, 1.0, 1.0, 0.5],
                "name": ["z", "b", "a", "c"],
            }
        ),
    )

    res = await (
        table.query()
        .order_by(
            [
                ColumnOrdering(column_name="group", ascending=True, nulls_first=False),
                ColumnOrdering(column_name="score", ascending=True, nulls_first=True),
                ColumnOrdering(column_name="name", ascending=True, nulls_first=False),
            ]
        )
        .to_arrow()
    )

    assert res.select(["group", "score", "name"]).to_pylist() == [
        {"group": 1, "score": None, "name": "z"},
        {"group": 1, "score": 1.0, "name": "a"},
        {"group": 1, "score": 1.0, "name": "b"},
        {"group": 2, "score": 0.5, "name": "c"},
    ]


def test_order_by_accepts_strings_tuples_and_dicts(mem_db):
    table = mem_db.create_table(
        "test_order_by_forms",
        pa.table(
            {
                "group": [1, 1, 1, 2],
                "score": [None, 1.0, 1.0, 0.5],
                "name": ["z", "b", "a", "c"],
            }
        ),
    )

    rows = (
        table.search()
        .order_by(
            [
                "group",
                ("score", "desc"),
                {"column_name": "name", "ascending": True},
            ]
        )
        .select(["name"])
        .to_list()
    )
    assert rows == [{"name": "a"}, {"name": "b"}, {"name": "z"}, {"name": "c"}]

    # A bare tuple is one direction pair; a list holds separate orderings.
    assert table.search().order_by("name").select(["name"]).to_list() == [
        {"name": "a"},
        {"name": "b"},
        {"name": "c"},
        {"name": "z"},
    ]
    assert table.search().order_by(("name", "desc")).select(["name"]).to_list() == [
        {"name": "z"},
        {"name": "c"},
        {"name": "b"},
        {"name": "a"},
    ]
    assert table.search().order_by(["group", "name"]).select(["name"]).to_list() == [
        {"name": "a"},
        {"name": "b"},
        {"name": "z"},
        {"name": "c"},
    ]


def test_order_by_clears_with_none_and_empty_list(mem_db):
    table = mem_db.create_table("test_order_by_clear", [{"name": "a"}])

    query = table.search().order_by("name")
    assert query.to_query_object().order_by is not None
    assert query.order_by(None).to_query_object().order_by is None
    assert query.order_by([]).to_query_object().order_by is None


def test_plain_scan_with_row_address_sync(tmp_db):
    table = tmp_db.create_table(
        "row_addresses",
        pa.table({"id": [1, 2, 3], "value": ["a", "b", "c"]}),
        storage_options={"new_table_enable_stable_row_ids": "true"},
    )
    table.add(pa.table({"id": [4], "value": ["d"]}))
    assert table.stats()["fragment_stats"]["num_fragments"] == 2

    query = table.search()
    assert query.to_arrow().column_names == ["id", "value"]
    reader = query.with_row_address().to_batches()
    assert "_rowaddr" in reader.schema.names
    rows = reader.read_all().sort_by("id")
    assert rows["_rowaddr"].type == pa.uint64()
    assert rows["_rowaddr"].to_pylist() == [0, 1, 2, 1 << 32]
    assert "_rowid" not in rows.column_names

    projected = (
        query.where("id >= 3").select(["id"]).with_row_id(True).to_arrow()
    ).sort_by("id")
    assert set(projected.column_names) == {"id", "_rowid", "_rowaddr"}
    assert projected["_rowaddr"].to_pylist() == [2, 1 << 32]
    assert projected["_rowid"][1].as_py() != projected["_rowaddr"][1].as_py()
    assert query.with_row_address(False).to_arrow().column_names == ["id", "_rowid"]


@pytest.mark.asyncio
async def test_plain_scan_with_row_address_async(tmp_db_async):
    table = await tmp_db_async.create_table(
        "row_addresses",
        pa.table({"id": [1, 2, 3], "value": ["a", "b", "c"]}),
        storage_options={"new_table_enable_stable_row_ids": "true"},
    )
    await table.add(pa.table({"id": [4], "value": ["d"]}))
    assert (await table.stats())["fragment_stats"]["num_fragments"] == 2

    query = table.query()
    assert (await query.to_arrow()).column_names == ["id", "value"]
    rows = (await query.with_row_address().to_arrow()).sort_by("id")
    assert "_rowaddr" in rows.column_names
    assert rows["_rowaddr"].type == pa.uint64()
    assert rows["_rowaddr"].to_pylist() == [0, 1, 2, 1 << 32]
    assert "_rowid" not in rows.column_names

    query = query.where("id >= 3").select({"key": "id"}).with_row_id()
    projected = (await query.to_arrow()).sort_by("key")
    assert set(projected.column_names) == {"key", "_rowid", "_rowaddr"}
    assert projected["_rowaddr"].to_pylist() == [2, 1 << 32]
    assert projected["_rowid"][1].as_py() != projected["_rowaddr"][1].as_py()
    assert (await query.with_row_address(False).to_arrow()).column_names == [
        "key",
        "_rowid",
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("fts", [False, True], ids=["vector", "fts"])
async def test_async_search_conversion_does_not_add_row_address(tmp_db_async, fts):
    table = await tmp_db_async.create_table(
        "row_address_search", _fragment_query_data()
    )
    if fts:
        await table.create_index("text", config=FTS())

    def as_search(query):
        if fts:
            return query.nearest_to_text("one")
        return query.nearest_to([1.0, 0.0])

    scan = table.query().with_row_address()
    before = as_search(scan)
    after = as_search(table.query()).with_row_address()

    for query in (before, after):
        assert "_rowaddr" not in (await query.output_schema()).names
        result = await query.to_arrow()
        assert result.num_rows > 0
        assert "_rowaddr" not in result.column_names

    assert "_rowaddr" in (await scan.to_arrow()).column_names


def test_scan_in_order_plain_query(tmp_db):
    table = tmp_db.create_table("scan_in_order", pa.table({"id": [0, 1]}))
    table.add(pa.table({"id": [2, 3]}))
    table.add(pa.table({"id": [4, 5]}))

    fragments = table.to_lance().get_fragments()
    assert len(fragments) == 3, "the test needs real multi-fragment data"

    version = table.version
    table.checkout(version)

    default = table.search().select(["id"]).to_arrow()["id"].to_pylist()
    assert default == [0, 1, 2, 3, 4, 5]
    assert table.search().to_query_object().scan_in_order is None

    ordered = table.search().scan_in_order().select(["id"]).to_arrow()
    assert ordered["id"].to_pylist() == [0, 1, 2, 3, 4, 5]
    repeated = table.search().scan_in_order(True).select(["id"]).to_arrow()
    assert repeated.equals(ordered)

    unordered = (
        table.search().scan_in_order(False).select(["id"]).to_arrow()["id"].to_pylist()
    )
    assert sorted(unordered) == [0, 1, 2, 3, 4, 5]

    sorted_desc = (
        table.search()
        .scan_in_order(False)
        .order_by(("id", "desc"))
        .select(["id"])
        .to_arrow()["id"]
        .to_pylist()
    )
    assert sorted_desc == [5, 4, 3, 2, 1, 0]

    with pytest.raises(ValueError, match="nonempty order_by"):
        table.search().scan_in_order().order_by("id").to_arrow()


@pytest.mark.asyncio
async def test_scan_in_order_async_query(tmp_db_async: AsyncConnection):
    table = await tmp_db_async.create_table(
        "scan_in_order_async", pa.table({"id": [0, 1]})
    )
    await table.add(pa.table({"id": [2, 3]}))
    await table.add(pa.table({"id": [4, 5]}))

    assert len((await table.to_lance()).get_fragments()) == 3
    version = await table.version()
    await table.checkout(version)

    ordered = await table.query().scan_in_order().select(["id"]).to_arrow()
    assert ordered["id"].to_pylist() == [0, 1, 2, 3, 4, 5]
    assert table.query().to_query_object().scan_in_order is None

    unordered = (await table.query().scan_in_order(False).select(["id"]).to_arrow())[
        "id"
    ].to_pylist()
    assert sorted(unordered) == [0, 1, 2, 3, 4, 5]

    with pytest.raises(ValueError, match="nonempty order_by"):
        await table.query().scan_in_order().order_by("id").to_arrow()
    with pytest.raises(ValueError, match="ranked results"):
        await table.query().scan_in_order().nearest_to([0.0, 0.0]).to_arrow()


@pytest.mark.parametrize("ordered", [False, True])
def test_scan_in_order_pandas_scanner_path(tmp_db, monkeypatch, ordered):
    pytest.importorskip("lance")
    data = _blob_query_data()
    table = tmp_db.create_table(
        f"scan_in_order_scanner_{ordered}",
        data.slice(0, 2),
        storage_options=LEGACY_BLOB_STORAGE_OPTIONS,
    )
    table.add(data.slice(2, 2))

    query = table.search().select(["id", "blob"]).scan_in_order(ordered)

    def fail_to_arrow(*args, **kwargs):
        raise AssertionError("scanner-backed pandas must not collect through to_arrow")

    monkeypatch.setattr(query, "to_arrow", fail_to_arrow)

    dataset = table.to_lance()
    dataset_cls = type(dataset)
    real_scanner = dataset_cls.scanner
    captured = {}

    def capture_scanner(self, **kwargs):
        captured.update(kwargs)
        return real_scanner(self, **kwargs)

    monkeypatch.setattr(dataset_cls, "scanner", capture_scanner)

    df = query.to_pandas(blob_mode="descriptions", flatten=True)

    assert captured["scan_in_order"] is ordered
    assert captured.get("use_scalar_index") is (False if ordered else None)
    assert sorted(df["id"].tolist()) == [1, 2, 3, 4]


@pytest.mark.parametrize("storage_version", ["legacy", "stable"])
def test_scan_in_order_indexed_filter_preserves_manifest_order(
    tmp_path, storage_version
):
    lance = pytest.importorskip("lance")
    data = pa.table({"id": list(range(20)), "value": list(range(20))})
    dataset = lance.write_dataset(
        data,
        tmp_path / "t.lance",
        data_storage_version=storage_version,
        max_rows_per_file=10,
    )
    dataset.create_scalar_index("value", "BTREE")
    version_before_update = dataset.version
    dataset.update({"value": "100"}, where="id = 0")

    table = lancedb.connect(str(tmp_path)).open_table("t")
    for version in (version_before_update, dataset.version):
        table.checkout(version)
        base = table.search().scan_in_order(True).select(["id"]).limit(100)
        expected = base.to_arrow()["id"].to_pylist()
        actual = base.where("value < 1000").to_arrow()["id"].to_pylist()
        assert actual == expected


def test_scan_in_order_rejects_with_fragments_and_keeps_fragment_ids(tmp_db):
    pytest.importorskip("lance")
    data = _blob_query_data()
    table = tmp_db.create_table(
        "scan_in_order_fragments",
        data.slice(0, 2),
        storage_options=LEGACY_BLOB_STORAGE_OPTIONS,
    )
    table.add(data.slice(2, 2))
    table.checkout(table.version)

    fragments = table.to_lance().get_fragments()
    reversed_fragments = fragments[::-1]
    with pytest.raises(ValueError, match="use fragment_ids"):
        (
            table.search()
            .scan_in_order()
            .select(["id", "blob"])
            .with_fragments(reversed_fragments)
            .to_pandas(blob_mode="descriptions", flatten=True)
        )

    # fragment_ids is already resolved from the manifest and stays ordered.
    df_by_id = (
        table.search()
        .scan_in_order()
        .select(["id", "blob"])
        .fragment_ids([fragment.fragment_id for fragment in reversed_fragments])
        .to_pandas(blob_mode="descriptions", flatten=True)
    )
    assert df_by_id["id"].tolist() == [1, 2, 3, 4]


@pytest.mark.asyncio
async def test_async_scan_in_order_rejects_with_fragments_and_keeps_fragment_ids(
    tmp_db_async,
):
    pytest.importorskip("lance")
    data = _blob_query_data()
    table = await tmp_db_async.create_table(
        "scan_in_order_fragments_async",
        data.slice(0, 2),
        storage_options=LEGACY_BLOB_STORAGE_OPTIONS,
    )
    await table.add(data.slice(2, 2))
    await table.checkout(await table.version())

    fragments = (await table.to_lance()).get_fragments()
    reversed_fragments = fragments[::-1]
    with pytest.raises(ValueError, match="use fragment_ids"):
        await (
            table.query()
            .scan_in_order()
            .with_fragments(fragments[::-1])
            .select(["id", "blob"])
            .to_pandas(blob_mode="descriptions", flatten=True)
        )

    df_by_id = await (
        table.query()
        .scan_in_order()
        .fragment_ids([fragment.fragment_id for fragment in reversed_fragments])
        .select(["id", "blob"])
        .to_pandas(blob_mode="descriptions", flatten=True)
    )
    assert df_by_id["id"].tolist() == [1, 2, 3, 4]


def test_order_by_rejects_invalid_input_early(mem_db):
    table = mem_db.create_table("test_order_by_invalid", [{"name": "a"}])

    with pytest.raises(ValueError, match="unsupported key\\(s\\)"):
        table.search().order_by([{"column": "name", "ascending": True}])
    with pytest.raises(ValueError, match="missing 'column_name'"):
        table.search().order_by({"ascending": True})
    with pytest.raises(ValueError, match="invalid direction"):
        table.search().order_by([("name", "sideways")])
    with pytest.raises(TypeError, match="must be a column name"):
        table.search().order_by([42])


@pytest.mark.asyncio
async def test_order_by_async_accepts_dicts_and_clears(mem_db_async: AsyncConnection):
    table = await mem_db_async.create_table(
        "test_order_by_async_forms",
        pa.table({"name": ["z", "b", "a", "c"]}),
    )

    rows = await (
        table.query().order_by([{"column_name": "name", "ascending": False}]).to_arrow()
    )
    assert rows["name"].to_pylist() == ["z", "c", "b", "a"]

    query = table.query().order_by("name")
    assert query.to_query_object().order_by is not None
    assert query.order_by(None).to_query_object().order_by is None
    assert query.order_by([]).to_query_object().order_by is None

    with pytest.raises(ValueError, match="unsupported key\\(s\\)"):
        table.query().order_by([{"column": "name"}])


def test_column_ordering_is_exported_at_top_level():
    assert lancedb.ColumnOrdering is ColumnOrdering


def test_order_by_hybrid_sync_is_explicitly_unsupported(table):
    query = table.search(query_type="hybrid").vector([1.0, 2.0]).text("a")

    with pytest.raises(NotImplementedError, match="order_by is not supported"):
        query.order_by(["id"])

    # Clearing is still allowed, and invalid input still fails on its own terms.
    query.order_by(None)
    query.order_by([])
    with pytest.raises(ValueError, match="unsupported key\\(s\\)"):
        query.order_by([{"column": "id"}])


def test_query_builder(table):
    rs = (
        LanceVectorQueryBuilder(table, [0, 0], "vector")
        .limit(1)
        .select(["id", "vector"])
        .to_list()
    )
    assert rs[0]["id"] == 1
    assert all(np.array(rs[0]["vector"]) == [1, 2])


def test_query_builder_iteration(table):
    query = table.search([0, 0]).limit(2).select(["id"])
    assert isinstance(query, LanceVectorQueryBuilder)
    assert [row["id"] for row in query] == [1, 2]
    assert [row["id"] for row in query] == [row["id"] for row in query.to_list()]

    scan = table.search().where("id = 2").select(["id"])
    assert list(scan) == [{"id": 2}]

    take = table.take_offsets([1]).select(["id"])
    assert list(take) == [{"id": 2}]


def test_query_multiple_vectors(table):
    results = table.search([np.array([1, 2]), np.array([4, 5])]).limit(1).to_list()

    assert len(results) == 2
    results_by_query = {result["query_index"]: result for result in results}
    assert results_by_query[0]["id"] == 1
    assert results_by_query[1]["id"] == 2


def test_with_row_id(table: lancedb.table.Table):
    rs = table.search().with_row_id(True).to_arrow()
    assert "_rowid" in rs.column_names
    assert rs["_rowid"].to_pylist() == [0, 1]


def test_filter_preserves_deeply_nested_struct_fields(tmp_db):
    # Regression test for https://github.com/lancedb/lancedb/issues/2217.
    data = [
        {
            "item": "test",
            "sub_obj": {
                "second_sub_obj": [
                    {
                        "third_sub_obj": {"int_val": 1},
                        "str_val": "test",
                    }
                ]
            },
        }
    ]
    table = tmp_db.create_table("deeply_nested_struct", data=data)

    result = table.search().where("item = 'test'").limit(1).to_arrow()

    assert result.to_pylist() == data


def test_blob_v2_query_omits_auto_row_id(tmp_db):
    table = _create_blob_v2_query_table(tmp_db, "test_blob_v2_omits_auto_rowid")

    query_obj = table.search().select(["id", "blob"]).limit(2).to_query_object()
    assert query_obj.with_row_id is None

    rs = table.search().select(["id", "blob"]).limit(2).to_arrow()

    assert "_rowid" not in rs.column_names
    assert rs["id"].to_pylist() == [1, 2]


def test_where_repeated_combines_with_and(table: lancedb.table.Table):
    # Calling where() more than once should AND the filters together instead of
    # silently replacing the previous one (regression test for #2649).
    builder = table.search().where("id >= 1").where("id < 2")
    assert builder._where == "(id >= 1) AND (id < 2)"

    ids = [row["id"] for row in builder.limit(10).to_list()]
    assert ids == [1]


def test_where_repeated_combines_expr(table: lancedb.table.Table):
    from lancedb.expr import col, lit

    builder = table.search().where(col("id") >= lit(1)).where(col("id") < lit(2))
    ids = [row["id"] for row in builder.limit(10).to_list()]
    assert ids == [1]


def test_where_mixed_filter_kinds_combines(table: lancedb.table.Table):
    # Mixing a SQL string filter with an expression filter lowers the
    # expression to SQL and combines them as SQL strings.
    from lancedb.expr import col, lit

    builder = table.search().where("id >= 1").where(col("id") < lit(2))
    ids = [row["id"] for row in builder.limit(10).to_list()]
    assert ids == [1]


@pytest.mark.asyncio
async def test_where_repeated_combines_with_and_async(table_async: AsyncTable):
    ids = [
        row["id"]
        for row in (
            await table_async.query().where("id >= 1").where("id < 2").to_list()
        )
    ]
    assert ids == [1]


@pytest.mark.asyncio
async def test_where_mixed_filter_kinds_combines_async(table_async: AsyncTable):
    from lancedb.expr import col, lit

    ids = [
        row["id"]
        for row in (
            await table_async.query()
            .where("id >= 1")
            .where(col("id") < lit(2))
            .to_list()
        )
    ]
    assert ids == [1]


def test_distance_range(table: lancedb.table.Table):
    q = [0, 0]
    rs = table.search(q).to_arrow()
    dists = rs["_distance"].to_pylist()
    min_dist = dists[0]
    max_dist = dists[-1]

    res = table.search(q).distance_range(upper_bound=min_dist).to_arrow()
    assert len(res) == 0

    res = table.search(q).distance_range(lower_bound=max_dist).to_arrow()
    assert len(res) == 1
    assert res["_distance"].to_pylist() == [max_dist]

    res = table.search(q).distance_range(upper_bound=max_dist).to_arrow()
    assert len(res) == 1
    assert res["_distance"].to_pylist() == [min_dist]

    res = table.search(q).distance_range(lower_bound=min_dist).to_arrow()
    assert len(res) == 2
    assert res["_distance"].to_pylist() == [min_dist, max_dist]


@pytest.mark.parametrize("expression", ["1 - _distance", "1.0 - _distance"])
def test_select_arithmetic_with_distance(table, expression):
    result = (
        table.search([10, 10])
        .select({"similarity": expression, "_distance": "_distance"})
        .distance_type("cosine")
        .to_arrow()
    )

    assert result.schema.field("similarity").type == pa.float32()
    assert result["similarity"].to_pylist() == pytest.approx(
        [1 - distance for distance in result["_distance"].to_pylist()]
    )


def test_select_rejects_non_string_list_members(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "items",
        pa.table(
            {
                "id": [1, 2],
                "vector": pa.array(
                    [[1.0, 0.0], [0.0, 1.0]],
                    type=pa.list_(pa.float32(), list_size=2),
                ),
            }
        ),
    )

    for query in (table.search(), table.search([1.0, 0.0])):
        for columns in (["id", 7], [None]):
            with pytest.raises(ValueError, match="column names \\(str\\)"):
                query.select(columns)

        # A rejected selection must not modify the query's existing projection.
        assert {"id", "vector"}.issubset(query.to_arrow().column_names)

    assert table.search().select(["id"]).to_arrow().column_names == ["id"]
    assert table.search([1.0, 0.0]).select(["id"]).to_arrow().column_names == [
        "id",
        "_distance",
    ]


@pytest.mark.asyncio
async def test_distance_range_async(table_async: AsyncTable):
    q = [0, 0]
    rs = await table_async.query().nearest_to(q).to_arrow()
    dists = rs["_distance"].to_pylist()
    min_dist = dists[0]
    max_dist = dists[-1]

    res = (
        await table_async.query()
        .nearest_to(q)
        .distance_range(upper_bound=min_dist)
        .to_arrow()
    )
    assert len(res) == 0

    res = (
        await table_async.query()
        .nearest_to(q)
        .distance_range(lower_bound=max_dist)
        .to_arrow()
    )
    assert len(res) == 1
    assert res["_distance"].to_pylist() == [max_dist]

    res = (
        await table_async.query()
        .nearest_to(q)
        .distance_range(upper_bound=max_dist)
        .to_arrow()
    )
    assert len(res) == 1
    assert res["_distance"].to_pylist() == [min_dist]

    res = (
        await table_async.query()
        .nearest_to(q)
        .distance_range(lower_bound=min_dist)
        .to_arrow()
    )
    assert len(res) == 2
    assert res["_distance"].to_pylist() == [min_dist, max_dist]


@pytest.mark.asyncio
async def test_distance_range_with_new_rows_async():
    conn = await lancedb.connect_async(
        "memory://", read_consistency_interval=timedelta(seconds=0)
    )
    data = pa.table(
        {
            "vector": pa.FixedShapeTensorArray.from_numpy_ndarray(
                np.random.rand(256, 2)
            ),
        }
    )
    table = await conn.create_table("test", data)
    await table.create_index(
        "vector", config=IvfPq(num_partitions=1, num_sub_vectors=2)
    )

    q = [0, 0]
    rs = await table.query().nearest_to(q).to_arrow()
    dists = rs["_distance"].to_pylist()
    min_dist = dists[0]
    max_dist = dists[-1]

    # append more rows so that execution plan would be mixed with ANN & Flat KNN
    new_data = pa.table(
        {
            "vector": pa.FixedShapeTensorArray.from_numpy_ndarray(
                np.random.rand(4, 2) + 1
            ),
        }
    )
    await table.add(new_data)

    res = (
        await table.query()
        .nearest_to(q)
        .distance_range(upper_bound=min_dist)
        .to_arrow()
    )
    assert len(res) == 0

    res = (
        await table.query()
        .nearest_to(q)
        .distance_range(lower_bound=max_dist)
        .to_arrow()
    )
    for dist in res["_distance"].to_pylist():
        assert dist >= max_dist

    res = (
        await table.query()
        .nearest_to(q)
        .distance_range(upper_bound=max_dist)
        .to_arrow()
    )
    for dist in res["_distance"].to_pylist():
        assert dist < max_dist

    res = (
        await table.query()
        .nearest_to(q)
        .distance_range(lower_bound=min_dist)
        .to_arrow()
    )
    for dist in res["_distance"].to_pylist():
        assert dist >= min_dist


@pytest.mark.parametrize(
    "multivec_table", [pa.float16(), pa.float32(), pa.float64()], indirect=True
)
def test_multivector(multivec_table: lancedb.table.Table):
    # create index on multivector
    multivec_table.create_index(
        metric="cosine",
        vector_column_name="vector",
        index_type="IVF_PQ",
        num_partitions=1,
        num_sub_vectors=2,
    )

    # query with single vector
    q = [1, 2]
    rs = multivec_table.search(q).to_arrow()

    # query with multiple vectors
    q = [[1, 2], [1, 2]]
    rs2 = multivec_table.search(q).to_arrow()
    assert len(rs2) == len(rs)
    for i in range(2):
        assert rs2["_distance"][i].as_py() == rs["_distance"][i].as_py() * 2

    # can't query with vector that dim not matched
    with pytest.raises(Exception):
        multivec_table.search([1, 2, 3]).to_arrow()
    # can't query with vector list that some dim not matched
    with pytest.raises(Exception):
        multivec_table.search([[1, 2], [1, 2, 3]]).to_arrow()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "multivec_table_async", [pa.float16(), pa.float32(), pa.float64()], indirect=True
)
async def test_multivector_async(multivec_table_async: AsyncTable):
    # create index on multivector
    await multivec_table_async.create_index(
        "vector",
        config=IvfPq(distance_type="cosine", num_partitions=1, num_sub_vectors=2),
    )

    # query with single vector
    q = [1, 2]
    rs = await multivec_table_async.query().nearest_to(q).to_arrow()

    # query with multiple vectors
    q = [[1, 2], [1, 2]]
    rs2 = await multivec_table_async.query().nearest_to(q).to_arrow()
    assert len(rs2) == len(rs)
    for i in range(2):
        assert rs2["_distance"][i].as_py() == rs["_distance"][i].as_py() * 2

    # can't query with vector that dim not matched
    with pytest.raises(Exception):
        await multivec_table_async.query().nearest_to([1, 2, 3]).to_arrow()
    # can't query with vector list that some dim not matched
    with pytest.raises(Exception):
        await multivec_table_async.query().nearest_to([[1, 2], [1, 2, 3]]).to_arrow()


def test_plain_scan_limit_zero_preserves_projection_without_returning_rows(mem_db):
    table = mem_db.create_table("plain_limit", [{"id": 1, "text": "one"}])
    query = table.search().select(["id"])
    empty = pa.table({"id": pa.array([], pa.int64())})

    assert query.limit(0).to_arrow().equals(empty)
    assert query.to_batches().read_all().equals(empty)
    assert query.limit(None).to_list() == [{"id": 1}]


def test_vector_query_with_no_limit(table):
    with pytest.raises(ValueError):
        LanceVectorQueryBuilder(table, [0, 0], "vector").limit(0).select(
            ["id", "vector"]
        ).to_list()

    with pytest.raises(ValueError):
        LanceVectorQueryBuilder(table, [0, 0], "vector").limit(None).select(
            ["id", "vector"]
        ).to_list()


def test_query_builder_batches(table):
    rs = (
        LanceVectorQueryBuilder(table, [0, 0], "vector")
        .limit(2)
        .select(["id", "vector"])
        .to_batches(1)
    )
    rs_list = []
    for item in rs:
        rs_list.append(item)
        assert isinstance(item, pa.RecordBatch)
    assert len(rs_list) == 2
    assert len(rs_list[0]["id"]) == 1
    assert all(rs_list[0].to_pandas()["vector"][0] == [1.0, 2.0])
    assert rs_list[0].to_pandas()["id"][0] == 1
    assert all(rs_list[1].to_pandas()["vector"][0] == [3.0, 4.0])
    assert rs_list[1].to_pandas()["id"][0] == 2

    rs = (
        LanceVectorQueryBuilder(table, [0, 0], "vector")
        .limit(2)
        .select(["id", "vector"])
        .to_batches(2)
    )
    rs_list = []
    for item in rs:
        rs_list.append(item)
        assert isinstance(item, pa.RecordBatch)
    assert len(rs_list) == 1
    assert len(rs_list[0]["id"]) == 2
    rs_list = rs_list[0].to_pandas()
    assert rs_list["id"][0] == 1
    assert rs_list["id"][1] == 2


def test_batch_vector_query_shares_filtered_flat_scan(table):
    query = (
        table.search([[1.0, 2.0], [3.0, 4.0]])
        .where("id > 0", prefilter=True)
        .limit(1)
        .select(["id"])
    )

    plan = query.explain_plan(verbose=True)
    assert "KNNVectorDistance: queries=2" in plan
    assert "UnionExec" not in plan

    results = query.to_arrow()
    assert len(results) == 2
    assert results["query_index"].to_pylist() == [0, 1]


def test_dynamic_projection(table):
    rs = (
        LanceVectorQueryBuilder(table, [0, 0], "vector")
        .limit(1)
        .select({"id": "id", "id2": "id * 2"})
        .to_list()
    )
    assert rs[0]["id"] == 1
    assert rs[0]["id2"] == 2


def test_query_builder_with_filter(table):
    rs = LanceVectorQueryBuilder(table, [0, 0], "vector").where("id = 2").to_list()
    assert rs[0]["id"] == 2
    assert all(np.array(rs[0]["vector"]) == [3, 4])


@pytest.mark.parametrize("query_type", ["vector", "hybrid"])
@pytest.mark.parametrize("nprobes", [0, -1])
def test_nprobes_nonpositive_sync(table, query_type, nprobes):
    if query_type == "hybrid":
        query = table.search(query_type="hybrid").vector([0, 0]).text("a")
    else:
        query = table.search([0, 0])
    with pytest.raises(
        ValueError, match="^Invalid input, nprobes must be greater than 0$"
    ):
        query.nprobes(nprobes)


def test_invalid_nprobes_sync(table):
    with pytest.raises(ValueError, match="minimum_nprobes must be greater than 0"):
        LanceVectorQueryBuilder(table, [0, 0], "vector").minimum_nprobes(0).to_list()
    with pytest.raises(
        ValueError,
        match="maximum_nprobes must be greater than or equal to minimum_nprobes",
    ):
        (
            LanceVectorQueryBuilder(table, [0, 0], "vector")
            .minimum_nprobes(10)
            .maximum_nprobes(5)
            .to_list()
        )
    with pytest.raises(
        ValueError,
        match="maximum_nprobes must be greater than or equal to minimum_nprobes",
    ):
        (
            LanceVectorQueryBuilder(table, [0, 0], "vector")
            .maximum_nprobes(5)
            .minimum_nprobes(100)
            .to_list()
        )


def test_nprobes_works_sync(table):
    LanceVectorQueryBuilder(table, [0, 0], "vector").nprobes(30).to_list()


def test_nprobes_min_max_works_sync(table):
    LanceVectorQueryBuilder(table, [0, 0], "vector").minimum_nprobes(2).maximum_nprobes(
        4
    ).to_list()


def test_multiple_nprobes_calls_works_sync(table):
    LanceVectorQueryBuilder(table, [0, 0], "vector").nprobes(30).maximum_nprobes(
        20
    ).minimum_nprobes(20).to_list()


@pytest.mark.asyncio
@pytest.mark.parametrize("hybrid", [False, True])
async def test_nprobes_zero_async(table_async: AsyncTable, hybrid):
    query = table_async.query().nearest_to([0, 0])
    if hybrid:
        query = query.nearest_to_text("dog")
    with pytest.raises(
        ValueError, match="^Invalid input, nprobes must be greater than 0$"
    ):
        query.nprobes(0)


@pytest.mark.asyncio
async def test_invalid_nprobes_async(table_async: AsyncTable):
    with pytest.raises(ValueError, match="minimum_nprobes must be greater than 0"):
        await table_async.vector_search([0, 0]).minimum_nprobes(0).to_list()
    with pytest.raises(
        ValueError,
        match="maximum_nprobes must be greater than or equal to minimum_nprobes",
    ):
        await (
            table_async.vector_search([0, 0])
            .minimum_nprobes(10)
            .maximum_nprobes(5)
            .to_list()
        )
    with pytest.raises(
        ValueError,
        match="minimum_nprobes must be less than or equal to maximum_nprobes",
    ):
        await (
            table_async.vector_search([0, 0])
            .maximum_nprobes(5)
            .minimum_nprobes(100)
            .to_list()
        )


def test_approx_mode_works_sync(table):
    for mode in ["fast", "normal", "accurate"]:
        LanceVectorQueryBuilder(table, [0, 0], "vector").approx_mode(mode).to_list()


def test_invalid_approx_mode_sync(table):
    with pytest.raises(ValueError, match="approx_mode must be one of"):
        LanceVectorQueryBuilder(table, [0, 0], "vector").approx_mode("turbo").to_list()


@pytest.mark.asyncio
async def test_approx_mode_works_async(table_async: AsyncTable):
    for mode in ["fast", "normal", "accurate"]:
        await table_async.vector_search([0, 0]).approx_mode(mode).to_list()


@pytest.mark.asyncio
async def test_invalid_approx_mode_async(table_async: AsyncTable):
    with pytest.raises(ValueError, match="approx_mode must be one of"):
        table_async.vector_search([0, 0]).approx_mode("turbo")


def test_query_builder_with_prefilter(table):
    df = (
        LanceVectorQueryBuilder(table, [0, 0], "vector")
        .where("id = 2", prefilter=True)
        .limit(1)
        .to_pandas()
    )
    assert df["id"].values[0] == 2
    assert all(df["vector"].values[0] == [3, 4])

    df = (
        LanceVectorQueryBuilder(table, [0, 0], "vector")
        .where("id = 2", prefilter=False)
        .limit(1)
        .to_pandas()
    )
    assert len(df) == 0

    # ensure the default prefilter = True
    df = (
        LanceVectorQueryBuilder(table, [0, 0], "vector")
        .where("id = 2")
        .limit(1)
        .to_pandas()
    )
    assert df["id"].values[0] == 2
    assert all(df["vector"].values[0] == [3, 4])


def test_where_keeps_postfilter_when_prefilter_omitted(table):
    # A later where() that does not name prefilter must not switch an earlier
    # prefilter=False back to a prefilter, on any query builder.
    def vector_query():
        return LanceVectorQueryBuilder(table, [0, 0], "vector")

    def fts_query():
        return LanceFtsQueryBuilder(table, "dog")

    def hybrid_query():
        builder = LanceHybridQueryBuilder(table, None, "vector").vector([0, 0])
        return builder.text("dog")

    for make in (vector_query, fts_query, hybrid_query):
        query = make().where("id > 0", prefilter=False).where("id < 9")
        assert query._postfilter is True, make.__name__
        query = make().where("id > 0", prefilter=False).where("id < 9", prefilter=True)
        assert query._postfilter is False, make.__name__
        assert make().where("id > 0")._postfilter is None, make.__name__


def test_fts_where_keeps_postfilter_results(tmp_path):
    db = lancedb.connect(tmp_path)
    # Longer texts score lower, so ids 0 to 4 are the top five matches for "dog".
    table = db.create_table(
        "docs", [{"id": i, "text": "dog " + "cat " * i} for i in range(20)]
    )
    table.create_index("text", config=FTS())

    def search():
        return table.search("dog", query_type="fts").limit(5)

    filters = search().where("id >= 3", prefilter=False).where("id < 18")
    assert sorted(row["id"] for row in filters.to_list()) == [3, 4]
    filters = search().where("id >= 3").where("id < 18")
    assert sorted(row["id"] for row in filters.to_list()) == [3, 4, 5, 6, 7]


def test_hybrid_where_keeps_postfilter_for_vector_leg(table):
    query = (
        LanceHybridQueryBuilder(table, None, "vector")
        .vector([0, 0])
        .text("dog")
        .where("id > 0", prefilter=False)
        .where("id < 9")
    )
    query._create_query_builders()
    assert query._vector_query.to_query_object().postfilter is True


def test_vector_search_metric_mismatch_falls_back_unless_fast_search(tmp_path):
    db = lancedb.connect(tmp_path)
    # Query [1, 0, 0, 0]. Id 0 is nearest by L2, id 1 by cosine.
    rows = [
        {"id": 0, "vector": [1.0, 0.1, 0.0, 0.0]},
        {"id": 1, "vector": [0.2, 0.0, 0.0, 0.0]},
        {"id": 2, "vector": [3.0, 1.5, 0.0, 0.0]},
        {"id": 3, "vector": [0.0, 0.0, 10.0, 0.0]},
        {"id": 4, "vector": [0.0, 0.0, 10.0, 0.0]},
        {"id": 5, "vector": [0.0, 0.0, 10.0, 0.0]},
        {"id": 6, "vector": [0.0, 0.0, 10.0, 0.0]},
        {"id": 7, "vector": [0.0, 0.0, 10.0, 0.0]},
    ]
    table = db.create_table("metric_mismatch", rows)
    query = [1.0, 0.0, 0.0, 0.0]

    # No index: an explicit metric is a flat search.
    assert table.search(query).distance_type("cosine").limit(1).to_list()[0]["id"] == 1

    table.create_index("vector", config=IvfFlat(distance_type="l2", num_partitions=1))

    # The L2 index would return id 0. An ordinary cosine query stays exact.
    assert table.search(query).distance_type("cosine").limit(1).to_list()[0]["id"] == 1
    assert (
        table.search(query)
        .distance_type("cosine")
        .bypass_vector_index()
        .limit(1)
        .to_list()[0]["id"]
        == 1
    )

    with pytest.raises(ValueError, match="fast_search") as exc_info:
        table.search(query).distance_type("cosine").fast_search().limit(1).to_list()
    message = str(exc_info.value)
    assert "l2" in message
    assert "cosine" in message
    assert "exact scan" in message
    assert "bypass" not in message

    assert table.search(query).distance_type("l2").limit(1).to_list()[0]["id"] == 0
    assert table.search(query).limit(1).to_list()[0]["id"] == 0


def test_query_builder_with_metric(table):
    query = [4, 8]
    vector_column_name = "vector"
    df_default = LanceVectorQueryBuilder(table, query, vector_column_name).to_pandas()
    df_l2 = (
        LanceVectorQueryBuilder(table, query, vector_column_name)
        .distance_type("l2")
        .to_pandas()
    )
    tm.assert_frame_equal(df_default, df_l2)

    df_cosine = (
        LanceVectorQueryBuilder(table, query, vector_column_name)
        .distance_type("cosine")
        .limit(1)
        .to_pandas()
    )
    assert df_cosine._distance[0] == pytest.approx(
        cosine_distance(query, df_cosine.vector[0]),
        abs=1e-6,
    )
    assert 0 <= df_cosine._distance[0] <= 1


@pytest.mark.parametrize("method", ["distance_type", "metric"])
@pytest.mark.parametrize("value", [None, 5])
def test_sync_vector_distance_type_requires_string(table, method, value):
    query = table.search([1, 2])

    with pytest.raises(
        TypeError, match=rf"distance_type must be a str, got {type(value).__name__}"
    ):
        getattr(query, method)(value)


def test_sync_vector_distance_type_is_case_insensitive(table):
    result = table.search([1, 2]).distance_type("COSINE").limit(1).to_list()

    assert result[0]["id"] == 1


def test_query_builder_with_different_vector_column():
    table = mock.MagicMock(spec=LanceTable)
    query = [4, 8]
    vector_column_name = "foo_vector"
    builder = (
        LanceVectorQueryBuilder(table, query, vector_column_name)
        .distance_type("cosine")
        .where("b < 10")
        .select(["b"])
        .limit(2)
    )
    ds = mock.Mock()
    table.to_lance.return_value = ds
    builder.to_arrow()
    expected = Query(
        vector=pa.array([4.0, 8.0], type=pa.float32()),
        filter="b < 10",
        limit=2,
        distance_type="cosine",
        columns=["b"],
        vector_column="foo_vector",
    )
    expected._blob_row_id_prepared = True
    table._execute_arrow.assert_called_once_with(expected, timeout=None)


def cosine_distance(vec1, vec2):
    return 1 - np.dot(vec1, vec2) / (np.linalg.norm(vec1) * np.linalg.norm(vec2))


async def check_query(
    query: AsyncQueryBase, *, expected_num_rows=None, expected_columns=None
):
    num_rows = 0
    results = await query.to_batches()
    async for batch in results:
        if expected_columns is not None:
            assert batch.schema.names == expected_columns
        num_rows += batch.num_rows
    if expected_num_rows is not None:
        assert num_rows == expected_num_rows


@pytest.mark.parametrize("method", ["limit", "offset"])
@pytest.mark.parametrize(
    ("value", "error", "message"),
    [
        (True, ValueError, "{} must be an integer, not a boolean"),
        (False, ValueError, "{} must be an integer, not a boolean"),
        (np.bool_(True), ValueError, "{} must be an integer, not a boolean"),
        (np.array(True), ValueError, "{} must be an integer, not a boolean"),
        (2.5, ValueError, "{} must be a whole number, got 2.5"),
        (float("nan"), ValueError, "{} must be a whole number, got nan"),
        (
            float("inf"),
            OverflowError,
            "{} exceeds maximum supported value (4294967295)",
        ),
        (1e20, OverflowError, "{} exceeds maximum supported value (4294967295)"),
        (1e30, OverflowError, "{} exceeds maximum supported value (4294967295)"),
        ("3", TypeError, "{} must be an integer, got str"),
        (Decimal("2.5"), ValueError, "{} must be a whole number, got Decimal('2.5')"),
        (2**32, OverflowError, "{} exceeds maximum supported value (4294967295)"),
        (
            float(2**32),
            OverflowError,
            "{} exceeds maximum supported value (4294967295)",
        ),
    ],
)
def test_sync_query_limit_offset_validation(method, value, error, message):
    query = LanceEmptyQueryBuilder(mock.Mock())
    with pytest.raises(error) as exc_info:
        getattr(query, method)(value)
    assert str(exc_info.value) == message.format(method)

    assert query.limit(1)._limit == 1


@pytest.mark.parametrize("method", ["limit", "offset"])
def test_sync_query_limit_offset_rejects_float32_above_u32(method):
    query = LanceEmptyQueryBuilder(mock.Mock())

    with pytest.raises(
        OverflowError, match=f"{method} exceeds maximum supported value"
    ):
        getattr(query, method)(np.float32(2**32))


@pytest.mark.parametrize("method", ["limit", "offset"])
def test_sync_query_limit_offset_accepts_float16_without_warning(method):
    query = LanceEmptyQueryBuilder(mock.Mock())

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert getattr(query, method)(np.float16(3)) is query

    stored = getattr(query, f"_{method}")
    assert type(stored) is int
    assert stored == 3


@pytest.mark.parametrize("method", ["limit", "offset"])
@pytest.mark.parametrize(
    "value",
    [
        np.int64(3),
        2**32 - 1,
        3.0,
        np.float32(3.0),
        np.float64(3.0),
        np.array(3.0),
        Decimal("3"),
        Fraction(3, 1),
    ],
)
def test_sync_query_limit_offset_accepts_integer_like_u32_values(method, value):
    query = LanceEmptyQueryBuilder(mock.Mock())
    assert getattr(query, method)(value) is query

    stored = getattr(query, f"_{method}")
    assert type(stored) is int
    assert stored == int(value)


@pytest.mark.parametrize(
    ("method", "value", "expected_stored", "expected_num_rows"),
    [
        ("limit", 0, 0, 0),
        ("limit", -1, None, 2),
        ("limit", None, None, 2),
        ("offset", 0, 0, 2),
        ("offset", -1, 0, 2),
        ("offset", None, 0, 2),
        ("limit", 1.0, 1, 1),
        ("offset", 1.0, 1, 1),
        ("limit", -2.5, None, 2),
        ("offset", -2.5, 0, 2),
    ],
)
def test_sync_query_limit_offset_preserves_legacy_values(
    table, method, value, expected_stored, expected_num_rows
):
    query = getattr(table.search(), method)(value)

    assert getattr(query, f"_{method}") == expected_stored
    assert query.to_arrow().num_rows == expected_num_rows


def test_sync_query_limit_validates_subclass_overrides():
    table = mock.Mock()
    fts_query = LanceFtsQueryBuilder(table, "a")
    with pytest.raises(ValueError, match="limit must be an integer"):
        fts_query.limit(True)
    assert not fts_query._explicit_zero_limit

    assert fts_query.limit(np.int64(0)) is fts_query
    assert fts_query._explicit_zero_limit

    hybrid_query = LanceHybridQueryBuilder(table, "a")
    with pytest.raises(ValueError, match="offset must be an integer"):
        hybrid_query.offset(True)
    with pytest.raises(OverflowError, match="limit exceeds maximum"):
        hybrid_query.limit(2**32)

    vector_query = LanceVectorQueryBuilder(table, [0, 0], "vector")
    with pytest.raises(ValueError, match="limit must be a whole number"):
        vector_query.limit(2.5)
    with pytest.raises(ValueError, match="Limit is required for ANN/KNN queries"):
        vector_query.limit(-1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("method", "value", "error", "message"),
    [
        ("limit", True, ValueError, "limit must be a non-negative integer"),
        ("limit", 1.5, ValueError, "limit must be a non-negative integer"),
        ("limit", -1, ValueError, "limit must be a non-negative integer"),
        (
            "limit",
            2**32,
            OverflowError,
            "limit exceeds maximum supported value (4294967295)",
        ),
        ("offset", True, ValueError, "offset must be a non-negative integer"),
        ("offset", 1.5, ValueError, "offset must be a non-negative integer"),
        ("offset", -1, ValueError, "offset must be a non-negative integer"),
        (
            "offset",
            2**32,
            OverflowError,
            "offset exceeds maximum supported value (4294967295)",
        ),
    ],
)
async def test_async_query_limit_offset_validation(
    table_async: AsyncTable, method, value, error, message
):
    query = table_async.query()
    with pytest.raises(error) as exc_info:
        getattr(query, method)(value)
    assert str(exc_info.value) == message

    result = await query.limit(1).to_arrow()
    assert result.num_rows == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("method", "value"),
    [
        ("limit", 0),
        ("limit", 2**32 - 1),
        ("limit", np.int64(3)),
        ("offset", 0),
        ("offset", 2**32 - 1),
        ("offset", np.int64(3)),
    ],
)
async def test_async_query_limit_offset_accepts_u32_values(table_async, method, value):
    query = table_async.query()
    assert getattr(query, method)(value) is query

    if value == np.int64(3):
        result = await query.to_arrow()
        expected_num_rows = 2 if method == "limit" else 0
        assert result.num_rows == expected_num_rows


@pytest.mark.asyncio
async def test_query_async(table_async: AsyncTable):
    await check_query(
        table_async.query(),
        expected_num_rows=2,
        expected_columns=["vector", "id", "str_field", "float_field", "text"],
    )
    await check_query(table_async.query().where("id = 2"), expected_num_rows=1)
    await check_query(
        table_async.query().select(["id", "vector"]), expected_columns=["id", "vector"]
    )
    await check_query(
        table_async.query().select({"foo": "id", "bar": "id + 1"}),
        expected_columns=["foo", "bar"],
    )

    await check_query(table_async.query().limit(1), expected_num_rows=1)
    await check_query(table_async.query().offset(1), expected_num_rows=1)

    await check_query(
        table_async.query().nearest_to(pa.array([1, 2])), expected_num_rows=2
    )
    # Support different types of inputs for the vector query
    for vector_query in [
        [1, 2],
        [1.0, 2.0],
        np.array([1, 2]),
        (1, 2),
    ]:
        await check_query(
            table_async.query().nearest_to(vector_query), expected_num_rows=2
        )

    # No easy way to check these vector query parameters are doing what they say.  We
    # just check that they don't raise exceptions and assume this is tested at a lower
    # level.
    await check_query(
        table_async.query().where("id = 2").nearest_to(pa.array([1, 2])).postfilter(),
        expected_num_rows=1,
    )
    await check_query(
        table_async.query().nearest_to(pa.array([1, 2])).refine_factor(1),
        expected_num_rows=2,
    )
    await check_query(
        table_async.query().nearest_to(pa.array([1, 2])).nprobes(10),
        expected_num_rows=2,
    )
    await check_query(
        table_async.query().nearest_to(pa.array([1, 2])).minimum_nprobes(10),
        expected_num_rows=2,
    )
    await check_query(
        table_async.query().nearest_to(pa.array([1, 2])).maximum_nprobes(30),
        expected_num_rows=2,
    )
    await check_query(
        table_async.query()
        .nearest_to(pa.array([1, 2]))
        .minimum_nprobes(10)
        .maximum_nprobes(20),
        expected_num_rows=2,
    )
    await check_query(
        table_async.query().nearest_to(pa.array([1, 2])).bypass_vector_index(),
        expected_num_rows=2,
    )
    await check_query(
        table_async.query().nearest_to(pa.array([1, 2])).distance_type("dot"),
        expected_num_rows=2,
    )
    await check_query(
        table_async.query().nearest_to(pa.array([1, 2])).distance_type("DoT"),
        expected_num_rows=2,
    )

    # Make sure we can use a vector query as a base query (e.g. call limit on it)
    # Also make sure `vector_search` works
    await check_query(table_async.vector_search([1, 2]).limit(1), expected_num_rows=1)

    # Also check an empty query
    await check_query(table_async.query().where("id < 0"), expected_num_rows=0)

    # with row id
    await check_query(
        table_async.query().select(["id", "vector"]).with_row_id(),
        expected_columns=["id", "vector", "_rowid"],
    )


@pytest.mark.asyncio
@pytest.mark.slow
async def test_query_reranked_async(table_async: AsyncTable):
    # CrossEncoderReranker requires torch
    if find_spec("torch") is None:
        pytest.skip("torch not installed")

    # FTS with rerank
    await table_async.create_index("text", config=FTS(with_position=False))
    await check_query(
        table_async.query().nearest_to_text("dog").rerank(CrossEncoderReranker()),
        expected_num_rows=1,
    )

    # Vector query with rerank
    await check_query(
        table_async.vector_search([1, 2]).rerank(
            CrossEncoderReranker(), query_string="dog"
        ),
        expected_num_rows=2,
    )


@pytest.mark.asyncio
async def test_query_to_arrow_async(table_async: AsyncTable):
    table = await table_async.to_arrow()
    assert table.num_rows == 2
    assert table.num_columns == 5

    table = await table_async.query().to_arrow()
    assert table.num_rows == 2
    assert table.num_columns == 5

    table = await table_async.query().where("id < 0").to_arrow()
    assert table.num_rows == 0
    assert table.num_columns == 5


@pytest.mark.asyncio
async def test_query_to_pandas_async(table_async: AsyncTable):
    df = await table_async.to_pandas()
    assert df.shape == (2, 5)

    df = await table_async.query().to_pandas()
    assert df.shape == (2, 5)

    df = await table_async.query().where("id < 0").to_pandas()
    assert df.shape == (0, 5)


@pytest.mark.asyncio
async def test_query_to_pandas_flatten_async(table_struct_async: AsyncTable):
    df = await table_struct_async.query().to_pandas()
    assert df.shape == (2, 2)

    df = await table_struct_async.query().to_pandas(flatten=True)
    assert df.shape == (2, 4)


@pytest.mark.asyncio
async def test_query_to_polars_async(table_async: AsyncTable):
    schema = await table_async.schema()
    num_columns = len(schema.names)
    df = await table_async.query().to_polars()
    assert df.shape == (2, num_columns)

    df = await table_async.query().where("id < 0").to_polars()
    assert df.shape == (0, num_columns)


@pytest.mark.asyncio
@pytest.mark.parametrize("search_kwargs", [{}, {"query": None}])
@pytest.mark.parametrize("with_vector", [False, True])
async def test_async_search_without_query(mem_db_async, search_kwargs, with_vector):
    data = [{"id": i} for i in range(10)]
    if with_vector:
        for row in data:
            row["vector"] = [float(row["id"]), 1.0]
    table = await mem_db_async.create_table("test", data)

    query = await table.search(**search_kwargs)
    assert isinstance(query, AsyncQuery)
    assert await query.limit(3).to_arrow() == await table.query().limit(3).to_arrow()

    query = await table.search(**search_kwargs)
    assert await query.where("id >= 8").select(["id"]).limit(3).to_list() == [
        {"id": 8},
        {"id": 9},
    ]


@pytest.mark.asyncio
async def test_none_query(table_async: AsyncTable):
    with pytest.raises(ValueError):
        await table_async.query().nearest_to(None).to_arrow()


@pytest.mark.asyncio
async def test_fast_search_async(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    vectors = pa.FixedShapeTensorArray.from_numpy_ndarray(
        np.random.rand(256, 32)
    ).storage
    table = await db.create_table("test", pa.table({"vector": vectors}))
    await table.create_index(
        "vector", config=IvfPq(num_partitions=1, num_sub_vectors=1)
    )
    await table.add(pa.table({"vector": vectors}))

    q = [1.0] * 32
    plan = await table.query().nearest_to(q).explain_plan(True)
    assert "LanceScan" in plan
    plan = await table.query().nearest_to(q).fast_search().explain_plan(True)
    assert "LanceScan" not in plan


def test_analyze_plan(table):
    q = LanceVectorQueryBuilder(table, [0, 0], "vector")
    res = q.analyze_plan()
    assert "AnalyzeExec" in res
    assert "metrics=" in res


@pytest.mark.asyncio
async def test_analyze_plan_async(table_async: AsyncTable):
    res = await table_async.query().nearest_to(pa.array([1, 2])).analyze_plan()
    assert "AnalyzeExec" in res
    assert "metrics=" in res


def test_explain_plan(table):
    q = LanceVectorQueryBuilder(table, [0, 0], "vector")
    plan = q.explain_plan(verbose=True)
    assert "KNN" in plan


@pytest.mark.asyncio
async def test_explain_plan_async(table_async: AsyncTable):
    plan = await table_async.query().nearest_to(pa.array([1, 2])).explain_plan(True)
    assert "KNN" in plan


@pytest.mark.asyncio
async def test_explain_plan_fts(table_async: AsyncTable):
    """Test explain plan for FTS queries"""
    # Create FTS index
    from lancedb.index import FTS

    await table_async.create_index("text", config=FTS())

    # Test pure FTS query
    query = await table_async.search("dog", query_type="fts", fts_columns="text")
    plan = await query.explain_plan()
    # Should show FTS details (issue #2465 is now fixed)
    assert "MatchQuery: column=text, query=[dog]" in plan
    assert "GlobalLimitExec" in plan  # Default limit

    # Test FTS query with limit
    query_with_limit = await table_async.search(
        "dog", query_type="fts", fts_columns="text"
    )
    plan_with_limit = await query_with_limit.limit(1).explain_plan()
    assert "MatchQuery: column=text, query=[dog]" in plan_with_limit
    assert "GlobalLimitExec: skip=0, fetch=1" in plan_with_limit

    # Test FTS query with offset and limit
    query_with_offset = await table_async.search(
        "dog", query_type="fts", fts_columns="text"
    )
    plan_with_offset = await query_with_offset.offset(1).limit(1).explain_plan()
    assert "MatchQuery: column=text, query=[dog]" in plan_with_offset
    assert "GlobalLimitExec: skip=1, fetch=1" in plan_with_offset


@pytest.mark.asyncio
async def test_explain_plan_vector_with_limit_offset(table_async: AsyncTable):
    """Test explain plan for vector queries with limit and offset"""
    # Test vector query with limit
    plan_with_limit = await (
        table_async.query().nearest_to(pa.array([1, 2])).limit(1).explain_plan()
    )
    assert "KNN" in plan_with_limit
    assert "GlobalLimitExec: skip=0, fetch=1" in plan_with_limit

    # Test vector query with offset and limit
    plan_with_offset = await (
        table_async.query()
        .nearest_to(pa.array([1, 2]))
        .offset(1)
        .limit(1)
        .explain_plan()
    )
    assert "KNN" in plan_with_offset
    assert "GlobalLimitExec: skip=1, fetch=1" in plan_with_offset


@pytest.mark.asyncio
async def test_explain_plan_with_filters(table_async: AsyncTable):
    """Test explain plan for queries with filters"""
    # Test vector query with filter
    plan_with_filter = await (
        table_async.query().nearest_to(pa.array([1, 2])).where("id = 1").explain_plan()
    )
    assert "KNN" in plan_with_filter
    assert "LanceRead" in plan_with_filter

    # Test FTS query with filter
    from lancedb.index import FTS

    await table_async.create_index("text", config=FTS())
    query_fts_filter = await table_async.search(
        "dog", query_type="fts", fts_columns="text"
    )
    plan_fts_filter = await query_fts_filter.where("id = 1").explain_plan()
    assert "MatchQuery: column=text, query=[dog]" in plan_fts_filter
    assert "LanceRead" in plan_fts_filter
    assert "full_filter=id = Int64(1)" in plan_fts_filter  # Should show filter details


@pytest.mark.asyncio
async def test_query_camelcase_async(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("test", pa.table({"camelCase": pa.array([1, 2])}))

    result = await table.query().select(["camelCase"]).to_arrow()
    assert result == pa.table({"camelCase": pa.array([1, 2])})


@pytest.mark.asyncio
async def test_query_to_list_async(table_async: AsyncTable):
    list = await table_async.query().to_list()
    assert len(list) == 2
    assert list[0]["vector"] == [1, 2]
    assert list[1]["vector"] == [3, 4]


@pytest.mark.asyncio
async def test_query_with_f16(tmp_path: Path):
    db = await lancedb.connect_async(tmp_path)
    f16_arr = np.array([1.0, 2.0, 3.0, 4.0], dtype=np.float16)

    df = pa.table(
        {
            "vector": pa.FixedSizeListArray.from_arrays(f16_arr, 2),
            "id": pa.array([1, 2]),
        }
    )
    tbl = await db.create_table("test", df)
    results = await tbl.vector_search([np.float16(1), np.float16(2)]).to_pandas()
    assert len(results) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("async_api", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("select_column", [False, True])
async def test_auto_search_rejects_fts_operator_before_embedding(
    tmp_path, monkeypatch, async_api, indexed, select_column
):
    config = EmbeddingFunctionConfig(
        source_column="text",
        vector_column="vec-1",
        function=MockTextEmbeddingFunction.create(),
    )
    data = pa.table({"text": ["apple juice", "apple cider"]})
    if select_column:
        data = data.append_column(
            "plain", pa.array([[1.0, 0.0], [0.0, 1.0]], pa.list_(pa.float32(), 2))
        )
    db = lancedb.connect(tmp_path)
    table = db.create_table("docs", data, embedding_functions=[config])
    if indexed:
        table.create_index("text", config=FTS())

    # Reopen without a cached model. Even a provider that fails on startup
    # must not mask the operator validation error.
    if async_api:
        db = await lancedb.connect_async(tmp_path)
        table = await db.open_table("docs")
    else:
        table = db.open_table("docs")

    def unexpected_embedding(*args, **kwargs):
        pytest.fail("a full-text operator must not invoke the embedding model")

    monkeypatch.setattr(MockTextEmbeddingFunction, "__init__", unexpected_embedding)
    monkeypatch.setattr(
        MockTextEmbeddingFunction, "compute_query_embeddings", unexpected_embedding
    )

    async def search(**kwargs):
        query = table.search(
            "apple juice", operator="AND", fts_columns="text", **kwargs
        )
        return await query if async_api else query

    with pytest.raises(ValueError, match="operator requires a string full-text query"):
        await search(vector_column_name="`vec-1`" if select_column else None)

    # A different column without an embedding still allows automatic FTS.
    if select_column:
        query = await search(vector_column_name="plain")
    else:
        query = await search(query_type="fts")
    rows = await query.to_list() if async_api else query.to_list()
    assert [row["text"] for row in rows] == ["apple juice"]


@pytest.mark.asyncio
async def test_query_search_auto(mem_db_async: AsyncConnection):
    nrows = 1000
    data = pa.table(
        {
            "text": [str(i) for i in range(nrows)],
        }
    )

    @register("test2")
    class TestEmbedding(TextEmbeddingFunction):
        def ndims(self):
            return 4

        def generate_embeddings(
            self, texts: Union[List[str], np.ndarray]
        ) -> List[np.array]:
            embeddings = []
            for text in texts:
                vec = np.array([float(text) / 1000] * self.ndims())
                embeddings.append(vec)
            return embeddings

    registry = get_registry()
    func = registry.get("test2").create()

    class TestModel(LanceModel):
        text: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    tbl = await mem_db_async.create_table("test", data, schema=TestModel)

    funcs = await tbl.embedding_functions()
    assert len(funcs) == 1

    # No FTS or vector index
    # Search for vector -> vector query
    q = [0.1] * 4
    query = await tbl.search(q)
    assert isinstance(query, AsyncVectorQuery)

    # Search for string -> vector query
    query = await tbl.search("0.1")
    assert isinstance(query, AsyncVectorQuery)

    await tbl.create_index("text", config=FTS())

    query = await tbl.search("0.1")
    assert isinstance(query, AsyncHybridQuery)

    data_with_vecs = await tbl.to_arrow()
    data_with_vecs = data_with_vecs.replace_schema_metadata(None)
    tbl2 = await mem_db_async.create_table("test2", data_with_vecs)
    with pytest.raises(
        Exception,
        match=(
            "Cannot perform full text search unless an INVERTED index has been created"
        ),
    ):
        query = await (await tbl2.search("0.1")).to_arrow()


@pytest.mark.asyncio
@pytest.mark.parametrize("source_column", ["page text", "page-text"])
async def test_async_search_auto_hybrid_quoted_source_column(
    mem_db_async, source_column
):
    @register(f"test-quoted-source-{source_column}")
    class LengthEmbedding(TextEmbeddingFunction):
        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [[float(len(text)), 0.0] for text in texts]

    config = EmbeddingFunctionConfig(
        source_column=source_column,
        vector_column="vector",
        function=LengthEmbedding.create(),
    )
    table = await mem_db_async.create_table(
        "test",
        [{source_column: "puppy", "other": "a"}, {source_column: "car", "other": "b"}],
        embedding_functions=[config],
    )

    # An FTS index on another column does not make the search hybrid.
    await table.create_index("other", config=FTS())
    assert isinstance(await table.search("puppy"), AsyncVectorQuery)

    # list_indices() reports the column as a quoted path.
    await table.create_index(f"`{source_column}`", config=FTS())
    query = await table.search("puppy")
    assert isinstance(query, AsyncHybridQuery)
    results = await query.to_list()
    assert [row[source_column] for row in results] == ["puppy", "car"]


@pytest.mark.asyncio
@pytest.mark.parametrize("query_type", ["auto", "vector"])
async def test_async_search_tuple_vector(table_async, query_type):
    query = await table_async.search((3.0, 4.0), query_type=query_type)
    assert [row["id"] for row in await query.limit(1).to_list()] == [2]


@pytest.mark.asyncio
async def test_async_search_auto_image(mem_db_async):
    from PIL import Image

    @register("test-image-query")
    class PixelEmbedding(TextEmbeddingFunction):
        def ndims(self):
            return 2

        def compute_query_embeddings(self, image):
            red, green, _ = image.getpixel((0, 0))
            return [[float(red), float(green)]]

        def generate_embeddings(self, texts):
            return [[float(text), 0.0] for text in texts]

    embedding = PixelEmbedding.create()

    class PixelModel(LanceModel):
        text: str = embedding.SourceField()
        vector: Vector(2) = embedding.VectorField()

    table = await mem_db_async.create_table(
        "pixels", data=[{"text": "0"}, {"text": "255"}], schema=PixelModel
    )
    query = await table.search(Image.new("RGB", (1, 1), (255, 0, 0)))
    assert [row["text"] for row in await query.limit(1).to_list()] == ["255"]


@pytest.mark.asyncio
async def test_query_search_specified(mem_db_async: AsyncConnection):
    nrows, ndims = 1000, 16
    data = pa.table(
        {
            "text": [str(i) for i in range(nrows)],
            "vector": pa.FixedSizeListArray.from_arrays(
                pc.random(nrows * ndims).cast(pa.float32()), ndims
            ),
        }
    )
    table = await mem_db_async.create_table("test", data)
    await table.create_index("text", config=FTS())

    # Validate that specifying fts, vector or hybrid gets the right query.
    q = [0.1] * ndims
    query = await table.search(q, query_type="vector")
    assert isinstance(query, AsyncVectorQuery)

    query = await table.search("0.1", query_type="fts")
    assert isinstance(query, AsyncFTSQuery)

    with pytest.raises(ValueError, match="Unknown query type: 'foo'"):
        await table.search("0.1", query_type="foo")

    with pytest.raises(
        ValueError, match="Column 'vector' has no registered embedding function"
    ) as e:
        await table.search("0.1", query_type="vector")

    assert "No embedding functions are registered for any columns" in exception_output(
        e
    )


# Helper method used in the following tests.  Looks at the simple python object `q` and
# checks that the properties match the expected values in kwargs.
def check_set_props(q, **kwargs):
    for k in dict(q):
        if not k.startswith("_"):
            if k in kwargs:
                assert kwargs[k] == getattr(q, k), (
                    f"{k} should be {kwargs[k]} but is {getattr(q, k)}"
                )
            else:
                assert getattr(q, k) is None, f"{k} should be None"


def test_query_serialization_sync(table: lancedb.table.Table):
    # Simple queries
    q = table.search().where("id = 1").limit(500).offset(10).to_query_object()
    check_set_props(q, limit=500, offset=10, filter="id = 1")

    q = table.search().select(["id", "vector"]).to_query_object()
    check_set_props(q, columns=["id", "vector"])

    q = table.search().with_row_id(True).to_query_object()
    check_set_props(q, with_row_id=True)

    # Vector queries
    q = table.search([5.0, 6.0]).limit(10).to_query_object()
    check_set_props(q, limit=10, vector_column="vector", vector=[5.0, 6.0])

    q = table.search([5.0, 6.0]).to_query_object()
    check_set_props(q, vector_column="vector", vector=[5.0, 6.0])

    q = (
        table.search([5.0, 6.0])
        .limit(10)
        .where("id = 1", prefilter=False)
        .to_query_object()
    )
    check_set_props(
        q,
        limit=10,
        vector_column="vector",
        filter="id = 1",
        postfilter=True,
        vector=[5.0, 6.0],
    )

    q = table.search([5.0, 6.0]).nprobes(10).refine_factor(5).to_query_object()
    check_set_props(
        q,
        vector_column="vector",
        vector=[5.0, 6.0],
        nprobes=10,
        minimum_nprobes=None,
        maximum_nprobes=None,
        refine_factor=5,
    )

    q = table.search([5.0, 6.0]).minimum_nprobes(10).to_query_object()
    check_set_props(
        q,
        vector_column="vector",
        vector=[5.0, 6.0],
        minimum_nprobes=10,
        maximum_nprobes=None,
    )

    q = table.search([5.0, 6.0]).nprobes(50).to_query_object()
    check_set_props(
        q,
        vector_column="vector",
        vector=[5.0, 6.0],
        nprobes=50,
        minimum_nprobes=None,
        maximum_nprobes=None,
    )

    q = table.search([5.0, 6.0]).minimum_nprobes(5).nprobes(50).to_query_object()
    check_set_props(
        q,
        vector_column="vector",
        vector=[5.0, 6.0],
        nprobes=50,
        minimum_nprobes=5,
        maximum_nprobes=None,
    )

    q = table.search([5.0, 6.0]).maximum_nprobes(10).to_query_object()
    check_set_props(
        q,
        vector_column="vector",
        vector=[5.0, 6.0],
        maximum_nprobes=10,
        minimum_nprobes=None,
    )

    q = table.search([5.0, 6.0]).nprobes(5).maximum_nprobes(0).to_query_object()
    check_set_props(
        q,
        vector_column="vector",
        vector=[5.0, 6.0],
        nprobes=5,
        maximum_nprobes=0,
    )

    q = table.search([5.0, 6.0]).distance_range(0.0, 1.0).to_query_object()
    check_set_props(
        q, vector_column="vector", vector=[5.0, 6.0], lower_bound=0.0, upper_bound=1.0
    )

    q = table.search([5.0, 6.0]).distance_type("cosine").to_query_object()
    check_set_props(
        q, distance_type="cosine", vector_column="vector", vector=[5.0, 6.0]
    )

    q = table.search([5.0, 6.0]).ef(7).to_query_object()
    check_set_props(q, ef=7, vector_column="vector", vector=[5.0, 6.0])

    q = table.search([5.0, 6.0]).approx_mode("fast").to_query_object()
    check_set_props(q, approx_mode="fast", vector_column="vector", vector=[5.0, 6.0])

    q = table.search([5.0, 6.0]).bypass_vector_index().to_query_object()
    check_set_props(
        q, bypass_vector_index=True, vector_column="vector", vector=[5.0, 6.0]
    )

    # FTS queries
    q = table.search("foo").limit(10).to_query_object()
    check_set_props(
        q, limit=10, full_text_query=FullTextSearchQuery(columns=[], query="foo")
    )

    q = table.search("foo", query_type="fts").to_query_object()
    check_set_props(q, full_text_query=FullTextSearchQuery(columns=[], query="foo"))


@pytest.mark.parametrize("fts", [False, True])
def test_ordered_results_sync(tmp_db, fts):
    table = tmp_db.create_table(
        "search_order",
        pa.table(
            {
                "id": [0, 1, 2, 3],
                "vector": pa.array(
                    [[3], [1], [2], [0]], type=pa.list_(pa.float32(), 1)
                ),
                "text": ["cat dog bird", "dog", "robin", "dog dog"],
            }
        ),
    )
    if fts:
        table.create_index("text", config=FTS())
        search = table.search("dog", query_type="fts")
    else:
        search = table.search([0.0])
    search = search.limit(2)
    ranked = search.to_arrow().sort_by("id")
    assert ranked["id"].to_pylist() == [1, 3]
    search.ordered_results(False)
    assert search.to_query_object().ordered is False
    assert search.to_arrow().sort_by("id").equals(ranked)
    assert search.ordered_results(True).to_query_object().ordered is None


@pytest.mark.asyncio
@pytest.mark.parametrize("fts", [False, True])
async def test_ordered_results_async(table_async, fts):
    if fts:
        await table_async.create_index("text", config=FTS())
        search = table_async.query().nearest_to_text("dog")
    else:
        search = table_async.vector_search([0.0, 0.0])
    search = search.limit(2)
    ranked = (await search.to_arrow()).sort_by("id")
    assert ranked.num_rows > 0
    search.ordered_results(False)
    assert search.to_query_object().ordered is False
    assert (await search.to_arrow()).sort_by("id").equals(ranked)
    if fts:
        search.rerank(RRFReranker())
    else:
        search.rerank(RRFReranker(), query_string="dog")
    assert search.to_query_object().ordered is None
    assert search.ordered_results(False).to_query_object().ordered is None

    if fts:
        text_query = table_async.query().nearest_to_text("dog").ordered_results(False)
        hybrid = text_query.nearest_to([0.0, 0.0])
    else:
        vector_query = table_async.vector_search([0.0, 0.0]).ordered_results(False)
        hybrid = vector_query.nearest_to_text("dog")
    fts_leg, vector_leg, _, _ = await hybrid._create_child_queries()
    assert fts_leg.to_query_object().ordered is None
    assert vector_leg.to_query_object().ordered is None


@pytest.mark.asyncio
@pytest.mark.parametrize("query_type", ["plain", "fts", "vector", "hybrid"])
@pytest.mark.parametrize("fast_search", [None, False, True])
@pytest.mark.parametrize("postfilter", [False, True])
async def test_query_serialization_async_search_options(
    table_async: AsyncTable, query_type, fast_search, postfilter
):
    query = table_async.query().where("id = 1")
    if query_type == "fts":
        query = query.nearest_to_text(MatchQuery("dog", "text"))
    elif query_type == "vector":
        query = query.nearest_to([1.0, 2.0])
    elif query_type == "hybrid":
        query = query.nearest_to([1.0, 2.0]).nearest_to_text(MatchQuery("dog", "text"))
    if fast_search is not None:
        query = query.fast_search(fast_search)
    if postfilter:
        query = query.postfilter()

    serialized = query.to_query_object()
    assert serialized.fast_search is fast_search
    default_postfilter = False if query_type == "vector" else None
    assert serialized.postfilter is (True if postfilter else default_postfilter)


@pytest.mark.asyncio
@pytest.mark.parametrize("fast_search", [False, True])
async def test_query_serialization_async_fast_search_execution(
    table_async, fast_search
):
    await table_async.create_index("text", config=FTS())
    await table_async.add(
        [
            {
                "id": 3,
                "vector": [5.0, 6.0],
                "str_field": "c",
                "float_field": 3.0,
                "text": "unindexed dog",
            }
        ]
    )
    query = table_async.query().nearest_to_text(MatchQuery("unindexed", "text"))
    if fast_search:
        query = query.fast_search()

    expected_ids = [] if fast_search else [3]
    assert [row["id"] for row in await query.to_list()] == expected_ids
    restored = table_async._sync_query_to_async(query.to_query_object())
    assert [row["id"] for row in await restored.to_list()] == expected_ids


@pytest.mark.asyncio
async def test_query_serialization_async(table_async: AsyncTable):
    # Simple queries
    q = table_async.query().where("id = 1").limit(500).offset(10).to_query_object()
    check_set_props(q, limit=500, offset=10, filter="id = 1", with_row_id=False)

    q = table_async.query().select(["id", "vector"]).to_query_object()
    check_set_props(q, columns=["id", "vector"], with_row_id=False)

    q = table_async.query().with_row_id().to_query_object()
    check_set_props(q, with_row_id=True)

    sample_vector = [pa.array([5.0, 6.0], type=pa.float32())]

    # Vector queries
    q = (await table_async.search([5.0, 6.0])).limit(10).to_query_object()
    check_set_props(
        q,
        limit=10,
        vector=sample_vector,
        postfilter=False,
        minimum_nprobes=None,
        maximum_nprobes=None,
        with_row_id=False,
        bypass_vector_index=False,
    )

    q = (await table_async.search([5.0, 6.0])).to_query_object()
    check_set_props(
        q,
        vector=sample_vector,
        postfilter=False,
        minimum_nprobes=None,
        maximum_nprobes=None,
        with_row_id=False,
        bypass_vector_index=False,
        limit=10,
    )

    q = (await table_async.search([5.0, 6.0])).nprobes(50).to_query_object()
    check_set_props(
        q,
        vector=sample_vector,
        postfilter=False,
        nprobes=50,
        minimum_nprobes=None,
        maximum_nprobes=None,
        with_row_id=False,
        bypass_vector_index=False,
        limit=10,
    )

    q = (
        (await table_async.search([5.0, 6.0]))
        .limit(10)
        .where("id = 1")
        .postfilter()
        .to_query_object()
    )
    check_set_props(
        q,
        limit=10,
        filter="id = 1",
        postfilter=True,
        vector=sample_vector,
        minimum_nprobes=None,
        maximum_nprobes=None,
        with_row_id=False,
        bypass_vector_index=False,
    )

    q = (
        (await table_async.search([5.0, 6.0]))
        .nprobes(10)
        .refine_factor(5)
        .to_query_object()
    )
    check_set_props(
        q,
        vector=sample_vector,
        nprobes=10,
        minimum_nprobes=None,
        maximum_nprobes=None,
        refine_factor=5,
        postfilter=False,
        with_row_id=False,
        bypass_vector_index=False,
        limit=10,
    )

    q = (await table_async.search([5.0, 6.0])).minimum_nprobes(5).to_query_object()
    check_set_props(
        q,
        vector=sample_vector,
        minimum_nprobes=5,
        maximum_nprobes=None,
        postfilter=False,
        with_row_id=False,
        bypass_vector_index=False,
        limit=10,
    )

    q = (
        (await table_async.search([5.0, 6.0]))
        .nprobes(5)
        .maximum_nprobes(0)
        .to_query_object()
    )
    check_set_props(
        q,
        vector=sample_vector,
        nprobes=5,
        maximum_nprobes=0,
        postfilter=False,
        with_row_id=False,
        bypass_vector_index=False,
        limit=10,
    )

    q = (
        (await table_async.search([5.0, 6.0]))
        .distance_range(0.0, 1.0)
        .to_query_object()
    )
    check_set_props(
        q,
        vector=sample_vector,
        lower_bound=0.0,
        upper_bound=1.0,
        postfilter=False,
        minimum_nprobes=None,
        maximum_nprobes=None,
        with_row_id=False,
        bypass_vector_index=False,
        limit=10,
    )

    q = (await table_async.search([5.0, 6.0])).distance_type("cosine").to_query_object()
    check_set_props(
        q,
        distance_type="cosine",
        vector=sample_vector,
        postfilter=False,
        minimum_nprobes=None,
        maximum_nprobes=None,
        with_row_id=False,
        bypass_vector_index=False,
        limit=10,
    )

    q = (await table_async.search([5.0, 6.0])).ef(7).to_query_object()
    check_set_props(
        q,
        ef=7,
        vector=sample_vector,
        postfilter=False,
        minimum_nprobes=None,
        maximum_nprobes=None,
        with_row_id=False,
        bypass_vector_index=False,
        limit=10,
    )

    q = (await table_async.search([5.0, 6.0])).approx_mode("fast").to_query_object()
    check_set_props(
        q,
        approx_mode="fast",
        vector=sample_vector,
        postfilter=False,
        minimum_nprobes=None,
        maximum_nprobes=None,
        with_row_id=False,
        bypass_vector_index=False,
        limit=10,
    )

    q = (await table_async.search([5.0, 6.0])).bypass_vector_index().to_query_object()
    check_set_props(
        q,
        bypass_vector_index=True,
        vector=sample_vector,
        postfilter=False,
        minimum_nprobes=None,
        maximum_nprobes=None,
        with_row_id=False,
        limit=10,
    )

    # FTS queries
    match_query = MatchQuery("foo", "text")
    q = (await table_async.search(match_query)).limit(10).to_query_object()
    check_set_props(
        q,
        limit=10,
        full_text_query=FullTextSearchQuery(columns=None, query=match_query),
        with_row_id=False,
    )

    q = (await table_async.search(match_query)).to_query_object()
    check_set_props(
        q,
        full_text_query=FullTextSearchQuery(columns=None, query=match_query),
        with_row_id=False,
    )

    phrase_query = PhraseQuery("foo", "text", slop=1)
    q = (await table_async.search(phrase_query)).to_query_object()
    check_set_props(
        q,
        full_text_query=FullTextSearchQuery(columns=None, query=phrase_query),
        with_row_id=False,
    )


@pytest.mark.asyncio
async def test_hybrid_query_serialization_async(table_async: AsyncTable):
    q = (
        table_async.query()
        .nearest_to([5.0, 6.0])
        .nearest_to_text(MatchQuery("dog", "text"))
        .ef(7)
        .approx_mode("fast")
        .to_query_object()
    )
    assert q.ef == 7
    assert q.approx_mode == "fast"


def test_query_schema(tmp_path):
    db = lancedb.connect(tmp_path)
    tbl = db.create_table(
        "test",
        pa.table(
            {
                "a": [1, 2, 3],
                "text": ["a", "b", "c"],
                "vec": pa.array(
                    [[1, 2], [3, 4], [5, 6]], pa.list_(pa.float32(), list_size=2)
                ),
            }
        ),
    )

    assert tbl.search(None).output_schema() == pa.schema(
        {
            "a": pa.int64(),
            "text": pa.string(),
            "vec": pa.list_(pa.float32(), list_size=2),
        }
    )
    assert tbl.search(None).select({"bl": "a * 2"}).output_schema() == pa.schema(
        {"bl": pa.int64()}
    )
    assert tbl.search([1, 2]).select(["a"]).output_schema() == pa.schema(
        {"a": pa.int64(), "_distance": pa.float32()}
    )
    with pytest.raises(ValueError, match="INVERTED index"):
        tbl.search("blah").select(["a"]).output_schema()

    tbl.create_index("text", config=FTS())
    fts_query = tbl.search("a", query_type="fts").select(["a"])
    assert fts_query.output_schema() == pa.schema(
        {"a": pa.int64(), "_score": pa.float32()}
    )
    assert fts_query.output_schema() == fts_query.to_arrow().schema
    assert tbl.take_offsets([0]).select(["text"]).output_schema() == pa.schema(
        {"text": pa.string()}
    )


def test_sync_query_prepares_schema_once_per_execution(tmp_path, monkeypatch):
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "test",
        pa.table(
            {
                "id": [1, 2, 3],
                "text": ["quick brown fox", "lazy dog", "curious cat"],
                "vector": pa.array(
                    [[1, 2], [3, 4], [5, 6]],
                    pa.list_(pa.float32(), list_size=2),
                ),
            }
        ),
    )
    table.create_index("text", config=FTS())

    calls = 0
    original = AsyncTable._schema_sync

    def counted(self):
        nonlocal calls
        calls += 1
        return original(self)

    monkeypatch.setattr(AsyncTable, "_schema_sync", counted)

    scan = table.search().where("id = 1").select(["id"])
    assert calls == 0
    scan.to_arrow()
    assert calls <= 1

    calls = 0
    fts = table.search("fox", query_type="fts")
    assert calls == 0
    assert [row["id"] for row in fts.select(["id"]).to_list()] == [1]

    calls = 0
    table.search([1, 2], vector_column_name="vector").limit(1).to_arrow()
    assert calls <= 1

    calls = 0
    table.search([1, 2]).limit(1).to_arrow()
    # At most one lookup infers the vector column, one prepares execution.
    assert calls <= 2

    calls = 0
    table.search().where("id = 1").select(["id"]).to_batches().read_all()
    assert calls <= 1

    builder = table.search().where("id = 1")
    before = builder.to_arrow()
    assert "extra" not in before.column_names
    assert "image" not in before.column_names

    table.add_columns(pa.schema([pa.field("extra", pa.int64()), lancedb.blob("image")]))
    calls = 0
    after = builder.to_arrow()
    assert calls <= 1
    assert after["extra"].to_pylist() == [None]
    assert "_lance_row_id" in str(after.schema)
    assert "_rowid" not in after.column_names


def test_sync_text_query_reuses_schema_for_embedding_lookup(tmp_path, monkeypatch):
    # With strong consistency each schema read refreshes the table, so the
    # embedding lookup reuses the schema the same step already read.
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(0))
    func = MockTextEmbeddingFunction.create()

    class Doc(LanceModel):
        text: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    table = db.create_table("test", schema=Doc)
    table.add([{"text": "hello world"}, {"text": "goodbye moon"}])
    table.create_index("text", config=FTS())

    calls = 0
    original = AsyncTable._schema_sync

    def counted(self):
        nonlocal calls
        calls += 1
        return original(self)

    monkeypatch.setattr(AsyncTable, "_schema_sync", counted)

    for query_type in ("auto", "vector"):
        calls = 0
        builder = table.search("hello world", query_type=query_type)
        # One read infers the vector column and finds its embedding function.
        assert calls == 1
        calls = 0
        assert builder.limit(1).to_list()[0]["text"] == "hello world"
        assert calls == 1

    # Default fusion runs on a pinned snapshot; a custom reranker runs on the
    # live table. Either way execution embeds the text with the schema it read.
    for reranker in (None, LinearCombinationReranker()):
        hybrid = table.search("hello world", query_type="hybrid").limit(1)
        if reranker is not None:
            hybrid = hybrid.rerank(reranker)
        calls = 0
        assert hybrid.to_list()[0]["text"] == "hello world"
        assert calls == 1

    # A subclass that overrides embedding_functions keeps its own lookup.
    monkeypatch.undo()
    plain = db.create_table(
        "plain",
        pa.table(
            {
                "text": ["hello world", "goodbye moon"],
                "vector": pa.array(
                    func.compute_source_embeddings(["hello world", "goodbye moon"]),
                    pa.list_(pa.float32(), func.ndims()),
                ),
            }
        ),
    )
    plain.create_index("text", config=FTS())
    config = EmbeddingFunctionConfig(
        source_column="text", vector_column="vector", function=func
    )

    class CustomTable(LanceTable):
        @property
        def embedding_functions(self):
            return {"vector": config}

    plain.__class__ = CustomTable
    for query_type in ("vector", "hybrid"):
        results = plain.search("hello world", query_type=query_type).limit(1)
        assert results.to_list()[0]["text"] == "hello world"


@pytest.fixture
def s3_reads(tmp_path):
    """Serve ``tmp_path`` as a read-only S3 bucket. Yields the storage options and
    the list of version checks: requests that list a table's ``_versions``."""
    checks = []

    class Bucket(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            pass

        def _reply(self, status, body, **headers):
            self.send_response(status)
            headers.setdefault("Content-Length", str(len(body)))
            for name, value in headers.items():
                self.send_header(name.replace("_", "-"), value)
            self.send_header("Last-Modified", "Fri, 25 Dec 2026 00:00:00 GMT")
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def do_GET(self):
            url = urlsplit(self.path)
            args = dict(parse_qsl(url.query))
            _, _, key = unquote(url.path).lstrip("/").partition("/")
            if not key:
                return self._list(args.get("prefix", ""), args.get("start-after", ""))
            path = tmp_path / key
            if not path.is_file():
                return self._reply(404, b"<Error><Code>NoSuchKey</Code></Error>")
            data = path.read_bytes()
            wanted = self.headers.get("Range")
            if wanted is None:
                return self._reply(200, data, ETag='"x"')
            start, _, end = wanted.removeprefix("bytes=").partition("-")
            first = int(start) if start else max(0, len(data) - int(end))
            last = min(int(end), len(data) - 1) if start and end else len(data) - 1
            self._reply(
                206,
                data[first : last + 1],
                ETag='"x"',
                Content_Range=f"bytes {first}-{last}/{len(data)}",
            )

        do_HEAD = do_GET

        def _list(self, prefix, after):
            if "/_versions" in prefix:
                checks.append(prefix)
            paths = (p for p in tmp_path.rglob("*") if p.is_file())
            keys = sorted(p.relative_to(tmp_path).as_posix() for p in paths)
            body = "".join(
                f"<Contents><Key>{key}</Key><ETag>x</ETag>"
                "<LastModified>2026-12-25T00:00:00.000Z</LastModified>"
                f"<Size>{(tmp_path / key).stat().st_size}</Size></Contents>"
                for key in keys
                if key.startswith(prefix) and key > after
            )
            body = f"<ListBucketResult>{body}</ListBucketResult>"
            self._reply(200, body.encode(), Content_Type="application/xml")

    with ThreadingHTTPServer(("127.0.0.1", 0), Bucket) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        options = {
            "aws_access_key_id": "x",
            "aws_secret_access_key": "x",
            "aws_region": "us-east-1",
            "aws_endpoint": f"http://127.0.0.1:{server.server_port}",
            "allow_http": "true",
            "aws_virtual_hosted_style_request": "false",
        }
        yield options, checks
        server.shutdown()


def _create_read_table(path):
    data = pa.table(
        {
            "id": [1, 2, 3],
            "text": ["alpha", "alpha beta", "gamma"],
            "vector": pa.array([[1, 0], [0, 1], [1, 1]], pa.list_(pa.float32(), 2)),
        }
    )
    table = lancedb.connect(path).create_table("t", data)
    table.create_index("text", config=FTS())
    return table


class _StrictId(LanceModel):
    model_config = {"extra": "forbid"}

    id: int


@pytest.mark.parametrize(
    "interval, checks_per_read",
    [(timedelta(0), 1), (timedelta(hours=1), 0), (None, 0)],
    ids=["strong", "interval", "lazy"],
)
@pytest.mark.asyncio
async def test_read_checks_for_a_new_version_once(
    tmp_path, s3_reads, interval, checks_per_read
):
    options, checks = s3_reads
    _create_read_table(tmp_path)
    args = {"storage_options": options, "read_consistency_interval": interval}
    vec = [1.0, 0.0]
    reads = {
        "to_arrow": lambda t: t.to_arrow(),
        "to_arrow descriptions": lambda t: t.to_arrow(blob_mode="descriptions"),
        "to_pandas": lambda t: t.to_pandas(),
        "head": lambda t: t.head(2),
        "take_row_ids": lambda t: t.take_row_ids([1]).to_arrow(),
        "take_offsets": lambda t: t.take_offsets([1]).to_arrow(),
    }

    def hybrid(t):
        return t.search(query_type="hybrid", vector_column_name="vector")

    sync_reads = {
        "filter": lambda t: t.search().where("id = 2").to_list(),
        "query to_pandas": lambda t: t.search().to_pandas(),
        "to_batches": lambda t: t.search().to_batches().read_all(),
        "to_result": lambda t: list(t.search().to_result()),
        "vector": lambda t: t.search(vec, vector_column_name="vector").to_arrow(),
        "to_pydantic": lambda t: (
            t.search(vec, vector_column_name="vector")
            .select(["id"])
            .to_pydantic(_StrictId)
        ),
        "fts": lambda t: t.search("alpha", query_type="fts").to_arrow(),
        "hybrid": lambda t: hybrid(t).vector(vec).text("alpha").to_arrow(),
        "hybrid custom reranker": lambda t: (
            hybrid(t)
            .vector(vec)
            .text("alpha")
            .rerank(LinearCombinationReranker())
            .to_pandas()
        ),
    }

    async def drain(reader):
        return [batch async for batch in await reader]

    async_reads = {
        "filter": lambda t: t.query().where("id = 2").to_list(),
        "query to_pandas": lambda t: t.query().to_pandas(),
        "to_batches": lambda t: drain(t.query().to_batches()),
        "to_result": lambda t: drain(t.query().to_result()),
        "vector": lambda t: t.query().nearest_to(vec).to_arrow(),
        "to_pydantic": lambda t: (
            t.query().nearest_to(vec).select(["id"]).to_pydantic(_StrictId)
        ),
        "fts": lambda t: t.query().nearest_to_text("alpha").to_arrow(),
        "hybrid": lambda t: (
            t.query().nearest_to(vec).nearest_to_text("alpha").to_arrow()
        ),
    }

    table = lancedb.connect("s3://bucket", **args).open_table("t")
    counts = {}
    for name, read in {**reads, **sync_reads}.items():
        checks.clear()
        read(table)
        counts[f"sync {name}"] = len(checks)
    checks.clear()
    table.search(vec).to_arrow()
    inferred = len(checks)

    db = await lancedb.connect_async("s3://bucket", **args)
    async_table = await db.open_table("t")
    for name, read in {**reads, **async_reads}.items():
        checks.clear()
        await read(async_table)
        counts[f"async {name}"] = len(checks)

    assert counts == dict.fromkeys(counts, checks_per_read)
    # Inferring the vector column when the query is built needs one more.
    assert inferred == 2 * checks_per_read

    checks.clear()
    with pytest.raises(ValueError, match="paginate"):
        table.search().paginate(2).to_pydantic(_StrictId)
    with pytest.raises(ValueError, match="paginate"):
        await async_table.query().paginate(2).to_pydantic(_StrictId)
    assert checks == []

    if interval is not None:
        table.checkout(table.version)
        checks.clear()
        table.to_pandas()
        assert checks == []


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.asyncio
async def test_strong_read_uses_one_version_for_schema_and_rows(
    tmp_path, monkeypatch, use_async
):
    writer = _create_read_table(tmp_path)
    args = {"read_consistency_interval": timedelta(0)}
    if use_async:
        table = await (await lancedb.connect_async(tmp_path, **args)).open_table("t")
        query = table.query()
    else:
        query = lancedb.connect(tmp_path, **args).open_table("t").search()

    def add_blob_column():
        monkeypatch.undo()  # Write once, after the first schema read.
        writer.add_columns(pa.schema([lancedb.blob("image")]))

    schema, schema_sync = AsyncTable.schema, AsyncTable._schema_sync

    async def schema_then_write(self):
        result = await schema(self)
        add_blob_column()
        return result

    def schema_sync_then_write(self):
        result = schema_sync(self)
        add_blob_column()
        return result

    monkeypatch.setattr(AsyncTable, "schema", schema_then_write)
    monkeypatch.setattr(AsyncTable, "_schema_sync", schema_sync_then_write)

    async def read():
        return await query.to_arrow() if use_async else query.to_arrow()

    # The column lands after the read looked at the schema.
    assert "image" not in (await read()).column_names
    assert "image" in writer.schema.names
    # The builder is not pinned: the next execution sees the new column.
    assert "_lance_row_id" in str((await read()).schema.field("image").type)


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.asyncio
async def test_strong_to_pydantic_uses_one_version_for_schema_and_rows(
    tmp_path, monkeypatch, use_async
):
    writer = _create_read_table(tmp_path)
    args = {"read_consistency_interval": timedelta(0)}
    if use_async:
        table = await (await lancedb.connect_async(tmp_path, **args)).open_table("t")
        query = table.query().nearest_to([1.0, 0.0])
    else:
        table = lancedb.connect(tmp_path, **args).open_table("t")
        query = table.search([1.0, 0.0], vector_column_name="vector")
    query = query.select(["id"]).limit(1)
    unread_columns = lancedb.query._unread_generated_columns

    def store_distance_column(*args):
        # The rows are here. The table schema is read next.
        writer.add_columns({"_distance": "1.0"})
        return unread_columns(*args)

    monkeypatch.setattr(
        lancedb.query, "_unread_generated_columns", store_distance_column
    )
    rows = query.to_pydantic(_StrictId)
    assert (await rows if use_async else rows) == [_StrictId(id=1)]
    assert "_distance" in writer.schema.names


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.asyncio
async def test_strong_read_after_table_is_recreated_at_a_lower_version(
    tmp_path, use_async
):
    _create_read_table(tmp_path).add([{"id": 4, "text": "delta", "vector": [0.0, 0.0]}])
    args = {"read_consistency_interval": timedelta(0)}
    if use_async:
        table = await (await lancedb.connect_async(tmp_path, **args)).open_table("t")
        reads = [table.to_arrow, table.query().to_arrow]
    else:
        table = lancedb.connect(tmp_path, **args).open_table("t")
        reads = [table.to_arrow, table.search().to_arrow]

    seen = await table.version() if use_async else table.version
    writer = lancedb.connect(tmp_path)
    writer.drop_table("t")
    assert writer.create_table("t", pa.table({"id": [9]})).version < seen

    for read in reads:
        result = await read() if use_async else read()
        assert result.to_pydict() == {"id": [9]}


@pytest.mark.asyncio
async def test_read_snapshot_only_for_tables_that_need_one(tmp_path):
    _create_read_table(tmp_path)
    strong = lancedb.connect(tmp_path, read_consistency_interval=timedelta(0))
    table = strong.open_table("t")
    assert table._read_snapshot() is not table

    class Slotted(LanceTable):
        __slots__ = ("note",)

    slotted = Slotted(strong, "t")
    slotted.note = "kept"
    assert slotted._read_snapshot().note == "kept"

    # A snapshot would turn QueryTable pushdown off.
    pushdown = strong.open_table("t")
    pushdown._table._pushdown_operations = {"QueryTable"}
    assert pushdown._read_snapshot() is pushdown

    # A closed table has no version to check, and a query built earlier still runs.
    closed = await (await lancedb.connect_async(tmp_path)).open_table("t")
    query = closed.query().with_row_id()
    closed.close()
    assert (await query.to_arrow()).num_rows == 3

    # A test double has no native handle.
    double = strong.open_table("t")
    double._table = mock.MagicMock(spec=AsyncTable)
    assert double._read_snapshot() is double

    # A native handle without the check keeps reading the live table.
    class OlderInner:
        def __init__(self, inner):
            self._inner = inner

        def __getattr__(self, name):
            if name == "_checks_version_on_read":
                raise AttributeError(name)
            return getattr(self._inner, name)

    table._table._inner = OlderInner(table._table._inner)
    assert table._read_snapshot() is table
    assert table.to_arrow().num_rows == 3


@pytest.mark.asyncio
async def test_query_schema_async(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    tbl = await db.create_table(
        "test",
        pa.table(
            {
                "a": [1, 2, 3],
                "text": ["a", "b", "c"],
                "vec": pa.array(
                    [[1, 2], [3, 4], [5, 6]], pa.list_(pa.float32(), list_size=2)
                ),
            }
        ),
    )

    assert await tbl.query().output_schema() == pa.schema(
        {
            "a": pa.int64(),
            "text": pa.string(),
            "vec": pa.list_(pa.float32(), list_size=2),
        }
    )
    assert await tbl.query().select({"bl": "a * 2"}).output_schema() == pa.schema(
        {"bl": pa.int64()}
    )
    assert await tbl.vector_search([1, 2]).select(["a"]).output_schema() == pa.schema(
        {"a": pa.int64(), "_distance": pa.float32()}
    )
    with pytest.raises(ValueError, match="INVERTED index"):
        await (await tbl.search("blah")).select(["a"]).output_schema()

    await tbl.create_index("text", config=FTS())
    fts_query = (await tbl.search("a", query_type="fts")).select(["a"])
    assert await fts_query.output_schema() == pa.schema(
        {"a": pa.int64(), "_score": pa.float32()}
    )
    assert await fts_query.output_schema() == (await fts_query.to_arrow()).schema
    assert await tbl.take_offsets([0]).select(["text"]).output_schema() == pa.schema(
        {"text": pa.string()}
    )


def test_query_timeout(tmp_path):
    # Use local directory instead of memory:// to add a bit of latency to
    # operations so a timeout of zero will trigger exceptions.
    db = lancedb.connect(tmp_path)
    data = pa.table(
        {
            "text": ["a", "b"],
            "vector": pa.FixedSizeListArray.from_arrays(
                pc.random(4).cast(pa.float32()), 2
            ),
        }
    )
    table = db.create_table("test", data)
    table.create_fts_index("text")

    with pytest.raises(Exception, match="Query timeout"):
        table.search().where("text = 'a'").to_list(timeout=timedelta(0))

    with pytest.raises(Exception, match="Query timeout"):
        table.search([0.0, 0.0]).to_arrow(timeout=timedelta(0))

    with pytest.raises(Exception, match="Query timeout"):
        table.search("a", query_type="fts").to_pandas(timeout=timedelta(0))

    with pytest.raises(Exception, match="Query timeout"):
        table.search(query_type="hybrid").vector([0.0, 0.0]).text("a").to_arrow(
            timeout=timedelta(0)
        )


def test_take_queries(tmp_path):
    db = lancedb.connect(tmp_path)
    data = pa.table(
        {
            "idx": range(100),
        }
    )
    table = db.create_table("test", data)

    # Take by offset
    assert list(
        sorted(table.take_offsets([5, 2, 17]).to_pandas()["idx"].to_list())
    ) == [
        2,
        5,
        17,
    ]

    # Duplicate offsets are occurrences, not set members. Ordering is unspecified.
    assert sorted(table.take_offsets([5, 2, 5, 17]).to_pandas()["idx"].to_list()) == [
        2,
        5,
        5,
        17,
    ]

    # Converting a take builder to its serializable query representation must
    # retain occurrence metadata and execute with the same multiplicity.
    query = table.take_offsets([5, 2, 5, 17]).select(["idx"]).to_query_object()
    assert query.take_offsets == [5, 2, 5, 17]
    converted = table._execute_query(query).read_all()
    assert sorted(converted["idx"].to_pylist()) == [2, 5, 5, 17]

    # Take by row id
    assert table.take_row_ids([5, 2, 17]).to_pandas()["idx"].to_list() == [5, 2, 17]


@pytest.mark.parametrize("method", ["take_offsets", "take_row_ids"])
def test_take_to_pydantic_sync(mem_db, method):
    class Item(LanceModel):
        model_config = {"extra": "forbid"}

        id: int
        name: str

    class ItemId(LanceModel):
        id: int

    rows = [Item(id=i, name=str(i)) for i in range(4)]
    take = getattr(mem_db.create_table("take_to_pydantic", rows), method)

    assert take([2]).to_pydantic(Item) == [rows[2]]
    assert take([1, 3]).to_pydantic(Item, timeout=timedelta(seconds=30)) == [
        rows[1],
        rows[3],
    ]
    # The model forbids extra fields, so the requested row id must be left out.
    assert take([2], with_row_id=True).to_pydantic(Item) == [rows[2]]
    assert take([2]).select(["id"]).to_pydantic(ItemId) == [ItemId(id=2)]
    assert take([]).to_pydantic(Item) == []


def test_take_offsets_preserve_order_sync(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("test", pa.table({"idx": range(4)}))
    table.add(pa.table({"idx": range(4, 8)}))
    table.delete("idx IN (1, 6)")
    requested = [5, 0, 5, 2, 99, 4, 0]
    expected = [7, 0, 7, 3, 5, 0]

    actual = (
        table.take_offsets(requested, preserve_order=True).select(["idx"]).to_arrow()
    )
    assert actual.column_names == ["idx"]
    assert actual["idx"].to_pylist() == expected

    batches = list(
        table.take_offsets(requested, preserve_order=True)
        .select(["idx"])
        .to_batches(max_batch_length=1)
    )
    assert all(batch.num_rows <= 1 for batch in batches)
    assert [row for batch in batches for row in batch["idx"].to_pylist()] == expected

    # The default path keeps its unspecified-order behavior.
    default = table.take_offsets(requested).select(["idx"]).to_arrow()
    assert sorted(default["idx"].to_pylist()) == sorted(expected)

    assert table.take_offsets(requested).to_query_object().preserve_order is None
    query = (
        table.take_offsets(requested, preserve_order=True)
        .select(["idx"])
        .to_query_object()
    )
    assert query.preserve_order is True
    assert table._execute_query(query).read_all()["idx"].to_pylist() == expected

    empty = table.take_offsets([], preserve_order=True).select(["idx"]).to_arrow()
    assert empty.num_rows == 0
    assert empty.column_names == ["idx"]

    query.order_by = [ColumnOrdering(column_name="idx")]
    with pytest.raises(
        ValueError, match="preserve_order cannot be combined with an explicit order_by"
    ):
        table._execute_query(query)


@pytest.mark.asyncio
async def test_take_offsets_preserve_order_async(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("test", pa.table({"idx": range(4)}))
    await table.add(pa.table({"idx": range(4, 8)}))
    await table.delete("idx IN (1, 6)")
    requested = [5, 0, 5, 2, 99, 4, 0]
    expected = [7, 0, 7, 3, 5, 0]

    actual = (
        await table.take_offsets(requested, preserve_order=True)
        .select(["idx"])
        .to_arrow()
    )
    assert actual.column_names == ["idx"]
    assert actual["idx"].to_pylist() == expected

    reader = (
        await table.take_offsets(requested, preserve_order=True)
        .select(["idx"])
        .to_batches(max_batch_length=1)
    )
    batches = [batch async for batch in reader]
    assert all(batch.num_rows <= 1 for batch in batches)
    assert [row for batch in batches for row in batch["idx"].to_pylist()] == expected

    query = (
        table.take_offsets(requested, preserve_order=True)
        .select(["idx"])
        .to_query_object()
    )
    assert query.preserve_order is True


@pytest.mark.parametrize("selection", [None, [], ["idx"], {"_rowid": "100 - idx"}])
@pytest.mark.parametrize("empty", [False, True])
def test_take_row_ids_order_and_roundtrip(tmp_path, selection, empty):
    table = lancedb.connect(tmp_path).create_table("test", pa.table({"idx": [0, 1]}))
    table.add(pa.table({"idx": [2, 3]}))
    rows = table.search().with_row_id(True).to_arrow().to_pylist()
    row_ids = {row["idx"]: row["_rowid"] for row in rows}
    table.delete("idx = 1")
    requested = (
        [] if empty else [row_ids[3], row_ids[1], row_ids[3], 2**64 - 1, row_ids[0]]
    )
    take = table.take_row_ids(requested)
    if selection is not None:
        take = take.select(selection)
    actual = take.to_arrow()
    assert actual.num_rows == (0 if empty else 3)
    if selection == {"_rowid": "100 - idx"}:
        assert actual.column_names == ["_rowid"]
        assert actual["_rowid"].to_pylist() == ([] if empty else [97, 97, 100])
    elif selection == []:
        assert actual.num_columns == 0
    else:
        assert actual.column_names == ["idx"]
        assert actual["idx"].to_pylist() == ([] if empty else [3, 3, 0])
    query = take.to_query_object()
    assert query.take_row_ids == requested
    assert table._execute_query(query).read_all() == actual


def test_take_queries_with_row_id(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("test", pa.table({"idx": range(100)}))

    by_row_id = table.take_row_ids([5, 2, 17], with_row_id=True).to_arrow()
    assert "_rowid" in by_row_id.column_names
    assert by_row_id["_rowid"].to_pylist() == [5, 2, 17]
    by_offset = table.take_offsets([5, 2, 17], with_row_id=True).to_arrow()
    assert "_rowid" in by_offset.column_names

    # The column is opt-in and must stay out of the default projection.
    assert "_rowid" not in table.take_row_ids([5, 2, 17]).to_arrow().column_names


@pytest.mark.asyncio
async def test_take_queries_with_row_id_async(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("test", pa.table({"idx": range(100)}))

    by_row_id = await table.take_row_ids([5, 2, 17], with_row_id=True).to_arrow()
    assert "_rowid" in by_row_id.column_names
    assert by_row_id["_rowid"].to_pylist() == [5, 2, 17]
    by_offset = await table.take_offsets([5, 2, 17], with_row_id=True).to_arrow()
    assert "_rowid" in by_offset.column_names

    default = await table.take_row_ids([5, 2, 17]).to_arrow()
    assert "_rowid" not in default.column_names


@pytest.mark.asyncio
async def test_take_offsets_and_row_ids_reject_bool_and_bytes_inputs(tmp_path):
    db = lancedb.connect(tmp_path / "sync")
    table = db.create_table("test", pa.table({"idx": [10, 20, 30]}))

    for bad in (
        b"",
        b"\x00\x01",
        bytearray(b"\x00\x01"),
        memoryview(b"\x00\x01"),
        "",
        "01",
        [True],
        [False],
        [np.bool_(True)],
        np.array([True, False]),
    ):
        with pytest.raises(TypeError):
            table.take_offsets(bad)
        with pytest.raises(TypeError):
            table.take_row_ids(bad)

    # Negative and out-of-range ints keep OverflowError from native u64 extraction.
    with pytest.raises(OverflowError):
        table.take_offsets([-1])
    with pytest.raises(OverflowError):
        table.take_row_ids([-1])
    with pytest.raises(OverflowError):
        table.take_offsets([2**64])

    # Positive regression: numpy integers, 1D integer ndarray, range, generator.
    for make_valid in (
        lambda: [np.int64(0), np.uint64(2)],
        lambda: np.array([0, 2], dtype=np.int64),
        lambda: range(0, 3, 2),
        lambda: (i for i in (0, 2)),
    ):
        assert table.take_offsets(make_valid(), preserve_order=True).to_arrow()[
            "idx"
        ].to_pylist() == [10, 30]
        assert table.take_row_ids(make_valid()).to_arrow()["idx"].to_pylist() == [
            10,
            30,
        ]

    # Async parity.
    adb = await lancedb.connect_async(tmp_path / "async")
    atable = await adb.create_table("test", pa.table({"idx": [10, 20, 30]}))
    for bad in (
        b"\x00",
        bytearray(b"\x00"),
        memoryview(b"\x00"),
        "",
        [True],
        [np.bool_(False)],
    ):
        with pytest.raises(TypeError):
            atable.take_offsets(bad)
        with pytest.raises(TypeError):
            atable.take_row_ids(bad)
    assert (await atable.take_offsets(range(2), preserve_order=True).to_arrow())[
        "idx"
    ].to_pylist() == [10, 20]
    assert (await atable.take_row_ids(np.array([1, 0], dtype=np.uint64)).to_arrow())[
        "idx"
    ].to_pylist() == [20, 10]


def test_take_queries_to_batches(tmp_path):
    # Regression test for the sync take-query path: `to_batches` previously
    # raised ``AttributeError: 'AsyncTakeQuery' object has no attribute
    # 'execute'`` because the inherited ``BaseQueryBuilder.to_batches`` called
    # ``execute`` on the async wrapper instead of the native query.
    db = lancedb.connect(tmp_path)
    data = pa.table({"idx": list(range(100)), "label": [str(i) for i in range(100)]})
    table = db.create_table("test", data)

    # Take by offset → to_batches
    rs = list(table.take_offsets([5, 2, 17]).to_batches())
    assert all(isinstance(b, pa.RecordBatch) for b in rs)
    assert sum(b.num_rows for b in rs) == 3
    assert sorted(v for b in rs for v in b.column("idx").to_pylist()) == [2, 5, 17]

    # Take by row id → to_batches
    rs = list(table.take_row_ids([5, 2, 17]).to_batches())
    assert all(isinstance(b, pa.RecordBatch) for b in rs)
    assert sum(b.num_rows for b in rs) == 3
    assert [v for b in rs for v in b.column("idx").to_pylist()] == [5, 2, 17]

    # Take with select projection → to_batches preserves the projection
    rs = list(table.take_row_ids([5, 2, 17]).select(["label"]).to_batches())
    assert all(b.schema.names == ["label"] for b in rs)
    assert [v for b in rs for v in b.column("label").to_pylist()] == ["5", "2", "17"]


def test_getitems(tmp_path):
    db = lancedb.connect(tmp_path)
    data = pa.table(
        {
            "idx": range(100),
        }
    )
    # Make two fragments
    table = db.create_table("test", data)
    table.add(pa.table({"idx": range(100, 200)}))

    assert table.__getitems__([5, 2, 117]) == pa.table(
        {
            "idx": [5, 2, 117],
        }
    )

    offsets = random.sample(range(200), 10)
    assert table.__getitems__(offsets) == pa.table({"idx": offsets})


def test_getitems_rejects_missing_offsets(tmp_path):
    table = lancedb.connect(tmp_path).create_table("test", pa.table({"idx": range(3)}))

    with pytest.raises(pa.ArrowIndexError, match="out of bounds"):
        table.__getitems__([0, 99])


def test_getitems_empty_offsets(tmp_path):
    db = lancedb.connect(tmp_path)
    schema = pa.schema(
        [pa.field("idx", pa.int64(), nullable=False), pa.field("name", pa.string())],
        metadata={b"k": b"v"},
    )
    table = db.create_table(
        "test", pa.table({"idx": [0, 1], "name": ["a", "b"]}, schema=schema)
    )
    empty_table = db.create_table("empty", schema=schema)

    for tbl in (table, empty_table):
        for offsets in ([], (), range(0), np.array([], dtype=np.int64)):
            result = tbl.__getitems__(offsets)
            assert result.num_rows == 0
            assert result.schema.equals(schema, check_metadata=True)


@pytest.mark.asyncio
async def test_query_timeout_async(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    data = pa.table(
        {
            "text": ["a", "b"],
            "vector": pa.FixedSizeListArray.from_arrays(
                pc.random(4).cast(pa.float32()), 2
            ),
        }
    )
    table = await db.create_table("test", data)
    await table.create_index("text", config=FTS())

    with pytest.raises(Exception, match="Query timeout"):
        await table.query().where("text != 'a'").to_list(timeout=timedelta(0))

    with pytest.raises(Exception, match="Query timeout"):
        await table.vector_search([0.0, 0.0]).to_arrow(timeout=timedelta(0))

    with pytest.raises(Exception, match="Query timeout"):
        await (await table.search("a", query_type="fts")).to_pandas(
            timeout=timedelta(0)
        )

    with pytest.raises(Exception, match="Query timeout"):
        await (
            table.query()
            .nearest_to_text("a")
            .nearest_to([0.0, 0.0])
            .to_list(timeout=timedelta(0))
        )


def test_search_empty_table(mem_db):
    """Test searching on empty table should not crash

    Regression test for issue #303:
    https://github.com/lancedb/lancedb/issues/303
    Searching on empty table produces scary error message
    """
    schema = pa.schema(
        [pa.field("vector", pa.list_(pa.float32(), 2)), pa.field("id", pa.int64())]
    )
    table = mem_db.create_table("test_empty_search", schema=schema)

    # Search on empty table should return empty results, not crash
    results = table.search([1.0, 2.0]).limit(5).to_list()
    assert results == []


def test_ensure_vector_query_empty_list():
    """Regression: ensure_vector_query used to return instead of raise ValueError."""
    with pytest.raises(ValueError, match="non-empty"):
        ensure_vector_query([])


def test_ensure_vector_query_nested_empty_list():
    """Regression: ensure_vector_query used to return instead of raise ValueError."""
    with pytest.raises(ValueError, match="non-empty"):
        ensure_vector_query([[]])


def test_ensure_vector_query_normalizes_ints_and_numpy_and_rejects_invalid():
    assert ensure_vector_query([1, 2]) == [1.0, 2.0]
    assert ensure_vector_query([[1, 2], [3, 4]]) == [[1.0, 2.0], [3.0, 4.0]]
    assert ensure_vector_query(np.array([1, 2], dtype=np.int32)) == [1.0, 2.0]
    assert ensure_vector_query(np.array([[1.0, 2.0]], dtype=np.float32)) == [[1.0, 2.0]]

    for invalid in (
        None,
        "bad",
        1,
        1.5,
        True,
        [True],
        [1.0, "bad"],
        [[1.0], [2.0, "bad"]],
        np.array([], dtype=np.float32),
        np.array([[[1.0]]], dtype=np.float32),
        np.array(["a", "b"]),
        np.ma.array([1, 2], mask=[False, True]),
        [np.timedelta64(3, "ns")],
        [np.timedelta64(3, "D")],
    ):
        with pytest.raises(ValueError):
            ensure_vector_query(invalid)


@pytest.mark.parametrize("query", [[], np.array([], dtype=np.float32)])
def test_vector_query_builder_empty_vector(table, query):
    with pytest.raises(ValueError, match="^Query vector must not be empty$"):
        LanceVectorQueryBuilder(table, query, "vector")


def test_fast_search(tmp_path):
    db = lancedb.connect(tmp_path)

    # Generate data matching the async test style
    vectors = pa.FixedShapeTensorArray.from_numpy_ndarray(
        np.random.rand(256, 32)
    ).storage

    table = db.create_table("test", pa.table({"vector": vectors}))

    # FIX: Pass arguments directly instead of using 'config=IvfPq(...)'
    table.create_index(vector_column_name="vector", num_partitions=1, num_sub_vectors=1)

    # Add data to ensure table has enough segments/rows
    table.add(pa.table({"vector": vectors}))

    q = [1.0] * 32

    # 1. Normal Search -> Should include "LanceScan" (Brute Force / Scan)
    plan = table.search(q).explain_plan(True)
    assert "LanceScan" in plan

    # 2. Fast Search -> Should NOT include "LanceScan" (Uses Index)
    plan = table.search(q).fast_search().explain_plan(True)
    assert "LanceScan" not in plan


@pytest.mark.parametrize("fast_search", [None, True, False])
def test_fast_search_keyword_preserves_embedded_plain_scan(fast_search):
    db = lancedb.connect("memory://")
    table = db.create_table("plain_scan", [{"id": 0}, {"id": 1}])
    table.create_index("id", config=BTree())
    table.add([{"id": 0}])

    query = table.search(fast_search=fast_search).where("id = 0")
    assert query.to_query_object().fast_search is None
    assert query.to_list() == [{"id": 0}, {"id": 0}]


def test_blob_v2_with_row_id_bytes_pandas(tmp_db):
    table = _create_blob_v2_query_table(tmp_db, "test_blob_v2_rowid_bytes_pandas")

    df = (
        table.search()
        .with_row_id(True)
        .select(["id", "blob"])
        .to_pandas(blob_mode="bytes")
    )

    assert "_rowid" in df.columns
    assert df["id"].tolist() == [1, 2, 3, 4]
    assert df["blob"].tolist() == [b"one", b"two", b"three", b"four"]


def test_blob_v2_expr_projection_stash(tmp_db):
    table = _create_blob_v2_query_table(tmp_db, "test_blob_v2_expr_projection_stash")

    hits = table.search().select({"blob_alias": col("blob")}).limit(2).to_arrow()

    assert "_rowid" not in hits.column_names
    assert "_lance_row_id" in hits.schema.field("blob_alias").type.names
    blobs = table.fetch_blobs("blob", hits)
    assert [blobs[i].as_py() for i in range(len(blobs))] == [b"one", b"two"]


def test_blob_v2_to_batches_row_id(tmp_db):
    table = _create_blob_v2_query_table(tmp_db, "test_blob_v2_to_batches_rowid")

    hits = table.search().select(["id", "blob"]).limit(2).to_batches().read_all()

    assert "_rowid" in hits.column_names
    blobs = table.fetch_blobs("blob", hits)
    assert [blobs[i].as_py() for i in range(len(blobs))] == [b"one", b"two"]


@pytest.mark.parametrize(
    "metric,probes80,probes90", [("l2", 2, 3), ("cosine", 1, 2), ("dot", 1, 2)]
)
@pytest.mark.parametrize("effort", [None, 0, 0.1, 0.25, 0.5, 0.75, 1])
def test_search_effort_probe_budget(
    tmp_path, monkeypatch, metric, effort, probes80, probes90
):
    import re
    from lancedb.index import IvfFlat

    monkeypatch.setenv("LANCE_AUTO_PROBE_MARGIN", "0")
    monkeypatch.setenv("LANCE_AUTO_MIN_INITIAL_NPROBES", "4")
    monkeypatch.setenv("LANCE_AUTO_MAX_INITIAL_NPROBES", "4")
    # The lower tiers use metric/k calibration; Auto and the upper tiers retain
    # their existing budgets. Keep exact execution counts and precedence checks.
    probes = {None: 4, 0: 1, 0.1: probes80, 0.25: probes90, 0.5: 4, 0.75: 8, 1: 16}[
        effort
    ]
    rng = np.random.default_rng(42)
    vectors = np.repeat(np.eye(16, dtype=np.float32), 32, axis=0)
    vectors += rng.normal(0, 0.001, vectors.shape).astype(np.float32)
    data = pa.table(
        {
            "id": np.arange(512),
            "text": ["dog"] * 512,
            "vector": pa.FixedSizeListArray.from_arrays(pa.array(vectors.ravel()), 16),
        }
    )
    table = lancedb.connect(tmp_path).create_table("effort", data.slice(0, 256))
    table.add(data.slice(256))
    table.create_index(
        "vector", config=IvfFlat(distance_type=metric, num_partitions=16)
    )
    vector = np.eye(16, dtype=np.float32)[0]

    def search(value=effort):
        return table.search(vector).distance_type(metric).search_effort(value).limit(8)

    def partitions(query):
        vector_plan = query.analyze_plan().split("FTS Search Plan:", 1)[0]
        values = re.findall(r"partitions_searched=(\d+)", vector_plan)
        assert values
        return sum(map(int, values))

    assert partitions(search()) == probes
    exact = set(
        table.search(vector)
        .distance_type(metric)
        .bypass_vector_index()
        .limit(8)
        .to_arrow()["id"]
        .to_pylist()
    )
    actual = set(search().to_arrow()["id"].to_pylist())
    assert len(actual & exact) / 8 >= 0.5
    expected = 1 if effort is None else probes
    assert partitions(search().nprobes(1)) == expected
    assert (
        partitions(
            table.search(vector)
            .distance_type(metric)
            .nprobes(1)
            .search_effort(effort)
            .limit(8)
        )
        == expected
    )
    assert partitions(search().nprobes(1).search_effort(None)) == 1
    assert partitions(search().maximum_nprobes(2)) <= 2
    assert partitions(search().minimum_nprobes(3).maximum_nprobes(3)) == 3
    assert partitions(search(0).nprobes(16).maximum_nprobes(0)) == 1
    if effort is None:
        assert search().to_arrow() == search(0.5).to_arrow()
    filtered = search(0).maximum_nprobes(2).where("id % 8 = 0", prefilter=True)
    assert partitions(filtered) <= 2
    assert all(row["id"] % 8 == 0 for row in filtered.to_list())

    if metric == "l2" and effort == 0.5:
        table.create_index("text", config=FTS())
        hybrid = (
            table.search(query_type="hybrid")
            .vector(vector)
            .text("dog")
            .nprobes(1)
            .search_effort(0.5)
            .limit(8)
        )
        assert partitions(hybrid) == 4
        assert partitions(hybrid.search_effort(None)) == 1


@pytest.mark.parametrize(
    "effort", [-0.1, 1.1, float("nan"), float("inf"), -float("inf")]
)
def test_search_effort_invalid_sync(table, effort):
    with pytest.raises(ValueError, match="search_effort must be finite and in"):
        table.search([0, 0]).search_effort(effort).to_list()


@pytest.mark.asyncio
@pytest.mark.parametrize("hybrid", [False, True])
@pytest.mark.parametrize("effort", [None, 0, 0.1, 0.25, 0.5, 0.75, 1])
async def test_search_effort_async_roundtrip(table_async, hybrid, effort):
    query = table_async.vector_search([0, 0])
    if hybrid:
        query = query.nearest_to_text("dog")
    query = query.nprobes(5).search_effort(effort).minimum_nprobes(2).maximum_nprobes(3)
    request = query.to_query_object()
    assert request.search_effort == effort
    assert request.nprobes == 5
    assert request.minimum_nprobes == 2
    assert request.maximum_nprobes == 3
    assert query.search_effort(None).to_query_object().search_effort is None
    query.search_effort(effort)
    if not hybrid:
        assert len(await query.limit(1).to_list()) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("hybrid", [False, True])
@pytest.mark.parametrize(
    "effort", [-0.1, 1.1, float("nan"), float("inf"), -float("inf")]
)
async def test_search_effort_invalid_async(table_async, hybrid, effort):
    query = table_async.vector_search([0, 0])
    if hybrid:
        query = query.nearest_to_text("dog")
    with pytest.raises(ValueError, match="search_effort must be finite and in"):
        query.search_effort(effort)


def test_query_result_metadata(tmp_db):
    from lancedb.exceptions import MetadataCancelled, MetadataPending
    from lancedb.query_result import QueryMetadata, TotalHits

    table = _fragment_query_table(tmp_db, "result_metadata")
    query = table.search().where("id >= 2").limit(1)
    with query.to_result(track_total_hits=True) as result:
        batch = next(result.batches)
        assert isinstance(batch, pa.RecordBatch)
        assert batch.num_rows == 1
        with pytest.raises(MetadataPending):
            result.metadata()
        assert result.finish() == QueryMetadata(TotalHits(3, "eq"))
    assert result.metadata() == QueryMetadata(TotalHits(3, "eq"))

    with query.to_result(track_total_hits=2) as result:
        assert result.finish() == QueryMetadata(TotalHits(2, "gte"))

    with query.to_result(track_total_hits=True) as result:
        next(result.batches)
    with pytest.raises(MetadataCancelled):
        result.metadata()

    with query.to_result() as result:
        assert result.finish() == QueryMetadata(None)
    assert isinstance(query.to_arrow(), pa.Table)
    assert isinstance(query.to_list(), list)


@pytest.mark.parametrize("cap", [0, -1, 2**64, 1.5, "1"])
def test_query_result_invalid_cap(tmp_db, cap):
    table = tmp_db.create_table("result_cap", [{"id": 1}])
    with pytest.raises((TypeError, ValueError), match="track_total_hits"):
        table.search().to_result(track_total_hits=cap)


@pytest.mark.asyncio
async def test_async_query_result_metadata(tmp_db_async):
    from lancedb.exceptions import MetadataPending, UnsupportedMetadata
    from lancedb.query_result import TotalHits

    table = await tmp_db_async.create_table("result_fts", _fragment_query_data())
    await table.create_index("text", config=FTS(with_position=False))
    query = table.query().nearest_to_text("one two", columns="text").limit(1)
    async with await query.to_result(track_total_hits=True) as result:
        batches = [batch async for batch in result.batches]
        assert sum(batch.num_rows for batch in batches) == 1
        assert result.metadata().total_hits == TotalHits(2, "eq")
    async with await table.query().limit(0).to_result(track_total_hits=True) as empty:
        with pytest.raises(MetadataPending):
            empty.metadata()
        assert sum([batch.num_rows async for batch in empty]) == 0
        assert empty.metadata().total_hits == TotalHits(4, "eq")
    with pytest.raises(UnsupportedMetadata):
        await table.query().nearest_to([0.0, 0.0]).to_result(track_total_hits=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("search_type", ["vector", "fts"])
async def test_async_ranked_query_preserves_row_id(table_async, search_type):
    query = table_async.query().with_row_id()
    if search_type == "vector":
        ranked = query.nearest_to([0.0, 0.0])
    else:
        ranked = query.nearest_to_text("dog", columns="text")

    assert ranked.to_query_object().with_row_id is True


@pytest.mark.asyncio
@pytest.mark.parametrize("search_type", ["vector", "fts"])
async def test_async_ranked_query_result_rejects_inherited_row_address(
    table_async, search_type
):
    from lancedb.exceptions import UnsupportedMetadata

    query = table_async.query().with_row_address()
    if search_type == "vector":
        ranked = query.nearest_to([0.0, 0.0])
    else:
        await table_async.create_index("text", config=FTS())
        ranked = query.nearest_to_text("dog", columns="text")

    with pytest.raises(UnsupportedMetadata, match="row addresses"):
        await ranked.to_result()


def test_query_result_sync_fts_empty_page(tmp_db):
    from lancedb.query_result import TotalHits

    table = _fragment_query_table(tmp_db, "result_fts_empty")
    table.create_index("text", config=FTS(with_position=False))
    query = table.search("one two", query_type="fts").limit(0)
    assert query.to_arrow().num_rows == 2
    with query.to_result(track_total_hits=True) as result:
        assert sum(batch.num_rows for batch in result.batches) == 0
        assert result.metadata().total_hits == TotalHits(2, "eq")


def test_query_result_sync_reranked_fts_empty_page(tmp_db):
    from lancedb.exceptions import UnsupportedMetadata

    table = _fragment_query_table(tmp_db, "result_fts_empty_reranked")
    table.create_index("text", config=FTS(with_position=False))
    ranker = RRFReranker()
    query = table.search("one two", query_type="fts").select(["id"]).rerank(ranker)
    query.limit(0)
    with mock.patch.object(ranker, "rerank_fts", wraps=ranker.rerank_fts) as rerank:
        with query.to_result() as empty:
            assert sum(batch.num_rows for batch in empty) == 0
            assert empty.metadata().total_hits is None
        rerank.assert_called_once()
        candidates = rerank.call_args.args[1]
        assert candidates.num_rows == 0
        assert {"id", "_score"} <= set(candidates.column_names)
        with pytest.raises(UnsupportedMetadata):
            query.to_result(track_total_hits=True)
        rerank.assert_called_once()

    # The legacy FTS terminal on the same builder still treats zero as unset.
    legacy = query.to_arrow()
    assert sorted(legacy["id"].to_pylist()) == [1, 2]
    assert "_relevance_score" in legacy.column_names


@pytest.mark.asyncio
@pytest.mark.parametrize("async_api", [False, True], ids=["sync", "async"])
async def test_query_result_plain_scan_row_address(tmp_path, async_api):
    from lancedb.exceptions import UnsupportedMetadata
    from lancedb.query_result import TotalHits

    data = _fragment_query_data()
    options = {"new_table_enable_stable_row_ids": "true"}
    if async_api:
        db = await lancedb.connect_async(tmp_path)
        table = await db.create_table("rows", data.slice(0, 2), storage_options=options)
        await table.add(data.slice(2))
        query = table.query()
    else:
        db = lancedb.connect(tmp_path)
        table = db.create_table("rows", data.slice(0, 2), storage_options=options)
        table.add(data.slice(2))
        query = table.search()
    query = (
        query.where("id >= 2")
        .select(["id"])
        .scan_in_order()
        .with_row_address()
        .offset(1)
        .limit(1)
    )
    for tracking, hits in [
        (False, None),
        (True, TotalHits(3, "eq")),
        (2, TotalHits(2, "gte")),
    ]:
        if async_api:
            async with await query.to_result(track_total_hits=tracking) as result:
                batches = [batch async for batch in result]
        else:
            with query.to_result(track_total_hits=tracking) as result:
                batches = list(result)
        rows = pa.Table.from_batches(batches)
        assert rows.to_pylist() == [{"id": 3, "_rowaddr": 1 << 32}]
        assert rows["_rowaddr"].type == pa.uint64()
        assert result.metadata().total_hits == hits

    if async_api:
        ranked = table.query().nearest_to([0.0, 0.0]).with_row_address()
        with pytest.raises(UnsupportedMetadata):
            await ranked.to_result()
    else:
        ranked = table.search([0.0, 0.0]).with_row_address()
        with pytest.raises(UnsupportedMetadata):
            ranked.to_result()
    restricted = query.fragment_ids([0])
    with pytest.raises(UnsupportedMetadata):
        if async_api:
            await restricted.to_result()
        else:
            restricted.to_result()


def test_query_result_off_preserves_pull_reader(tmp_db, monkeypatch):
    from lancedb.exceptions import MetadataCancelled

    table = _fragment_query_table(tmp_db, "result_pull")
    query = table.search()
    monkeypatch.setattr(table, "_namespace_client", object())
    monkeypatch.setattr(table, "_pushdown_operations", {"QueryTable"})
    monkeypatch.setattr(table, "_route_pushdown_to_rust", False)
    polled = []
    schema = pa.schema([("id", pa.int64())])

    def batches():
        for i in range(3):
            polled.append(i)
            yield pa.record_batch([[i]], schema=schema)

    monkeypatch.setattr(
        query,
        "to_batches",
        lambda: pa.RecordBatchReader.from_batches(schema, batches()),
    )
    with query.to_result() as result:
        assert not polled
        assert next(result.batches).column(0).to_pylist() == [0]
    assert polled == [0]
    with pytest.raises(MetadataCancelled):
        result.metadata()


@pytest.mark.parametrize("async_api", [False, True], ids=["sync", "async"])
@pytest.mark.asyncio
async def test_query_result_cap_boundaries(tmp_path, async_api):
    from lancedb.query_result import TotalHits

    data = pa.table({"id": [1, 2, 3]})
    if async_api:
        db = await lancedb.connect_async(tmp_path)
        query = (await db.create_table("rows", data)).query().limit(1)
    else:
        db = lancedb.connect(tmp_path)
        query = db.create_table("rows", data).search().limit(1)
    for cap, expected in (
        (2, TotalHits(2, "gte")),
        (3, TotalHits(3, "gte")),
        (4, TotalHits(3, "eq")),
        (2**64 - 1, TotalHits(3, "eq")),
    ):
        if async_api:
            async with await query.to_result(track_total_hits=cap) as result:
                metadata = await result.finish()
        else:
            with query.to_result(track_total_hits=cap) as result:
                metadata = result.finish()
        assert metadata.total_hits == expected
    with pytest.raises(ValueError, match="track_total_hits"):
        if async_api:
            await query.to_result(track_total_hits=2**64)
        else:
            query.to_result(track_total_hits=2**64)


def test_query_result_count_error_after_last_page_batch(tmp_path):
    from lancedb.exceptions import MetadataPending

    db = lancedb.connect(tmp_path)
    table = db.create_table("fallible_count", [{"id": 0}, {"id": 1}])
    table.add([{"id": 2}, {"id": 3}])
    query = table.search().where("id >= 0").limit(1)
    with query.to_result(track_total_hits=True) as result:
        assert next(result).num_rows == 1
        with pytest.raises(MetadataPending):
            result.metadata()
        # The result page is complete. Simulate loss of the test table's
        # storage before the EOF poll opens the independent count traversal.
        dataset = tmp_path / "fallible_count.lance"
        offline = tmp_path / "offline"
        dataset.rename(offline)
        try:
            with pytest.raises(RuntimeError) as failure:
                next(result)
            with pytest.raises(type(failure.value)) as metadata:
                result.metadata()
            assert metadata.value is failure.value
        finally:
            offline.rename(dataset)


@pytest.mark.asyncio
async def test_to_pandas_non_blob_custom_to_arrow_override_still_called(
    tmp_path, monkeypatch
):
    data = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int64()),
            "text": pa.array(["alpha one", "alpha two"], type=pa.utf8()),
            "vector": pa.array(
                [[1.0, 0.0], [0.0, 1.0]], type=pa.list_(pa.float32(), 2)
            ),
        }
    )

    sync_db = lancedb.connect(tmp_path / "sync_override")
    sync_table = sync_db.create_table("items", data)
    sync_table.create_index("text", config=FTS(with_position=True))

    # Sync instance-monkeypatched to_arrow
    sync_query = sync_table.search().select(["id"])
    orig_sync_to_arrow = sync_query.to_arrow
    sync_instance_calls = 0

    def wrapped_sync_to_arrow(*args, **kwargs):
        nonlocal sync_instance_calls
        sync_instance_calls += 1
        return orig_sync_to_arrow(*args, **kwargs)

    monkeypatch.setattr(sync_query, "to_arrow", wrapped_sync_to_arrow)
    assert sorted(sync_query.to_pandas()["id"].tolist()) == [1, 2]
    assert sync_instance_calls == 1
    assert sorted(sync_query.to_pandas(blob_mode="descriptions")["id"].tolist()) == [
        1,
        2,
    ]
    assert sync_instance_calls == 2

    # Sync subclass overriding to_arrow(self, *, timeout=None) without blob_mode
    sync_subclass_calls = 0

    class CustomSyncQuery(LanceEmptyQueryBuilder):
        def to_arrow(self, *, timeout=None):
            nonlocal sync_subclass_calls
            sync_subclass_calls += 1
            return super().to_arrow(timeout=timeout)

    custom_sync = CustomSyncQuery(sync_table).select(["id"])
    assert sorted(custom_sync.to_pandas()["id"].tolist()) == [1, 2]
    assert sync_subclass_calls == 1
    assert sorted(custom_sync.to_pandas(blob_mode="descriptions")["id"].tolist()) == [
        1,
        2,
    ]
    assert sync_subclass_calls == 2

    # Async setup
    async_db = await lancedb.connect_async(tmp_path / "async_override")
    async_table = await async_db.create_table("items", data)
    await async_table.create_index("text", config=FTS(with_position=True))

    # Async instance-monkeypatched to_arrow
    async_query = async_table.query().select(["id"])
    orig_async_to_arrow = async_query.to_arrow
    async_instance_calls = 0

    async def wrapped_async_to_arrow(*args, **kwargs):
        nonlocal async_instance_calls
        async_instance_calls += 1
        return await orig_async_to_arrow(*args, **kwargs)

    monkeypatch.setattr(async_query, "to_arrow", wrapped_async_to_arrow)
    assert sorted((await async_query.to_pandas())["id"].tolist()) == [1, 2]
    assert async_instance_calls == 1
    assert sorted(
        (await async_query.to_pandas(blob_mode="descriptions"))["id"].tolist()
    ) == [1, 2]
    assert async_instance_calls == 2

    # Async class-monkeypatched AsyncQuery.to_arrow
    class_calls = 0
    orig_cls_to_arrow = AsyncQuery.to_arrow

    async def wrapped_cls_to_arrow(self, *args, **kwargs):
        nonlocal class_calls
        class_calls += 1
        return await orig_cls_to_arrow(self, *args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(AsyncQuery, "to_arrow", wrapped_cls_to_arrow)
        assert sorted(
            (await async_table.query().select(["id"]).to_pandas())["id"].tolist()
        ) == [1, 2]
        assert class_calls == 1
        assert sorted(
            (
                await async_table.query()
                .select(["id"])
                .to_pandas(blob_mode="descriptions")
            )["id"].tolist()
        ) == [1, 2]
        assert class_calls == 2

    # Async subclass overriding async def to_arrow(self, timeout=None) without blob_mode
    async_subclass_calls = 0

    class CustomAsyncQuery(AsyncQuery):
        async def to_arrow(self, timeout=None):
            nonlocal async_subclass_calls
            async_subclass_calls += 1
            return await super().to_arrow(timeout=timeout)

    custom_async = CustomAsyncQuery(async_table._inner.query(), async_table).select(
        ["id"]
    )
    assert sorted((await custom_async.to_pandas())["id"].tolist()) == [1, 2]
    assert async_subclass_calls == 1
    assert sorted(
        (await custom_async.to_pandas(blob_mode="descriptions"))["id"].tolist()
    ) == [1, 2]
    assert async_subclass_calls == 2

    # Hybrid child-leg monkeypatch parity (sync and async)
    with monkeypatch.context() as mp:
        sync_legs = []
        orig_sync_fts = LanceFtsQueryBuilder.to_arrow
        orig_sync_vec = LanceVectorQueryBuilder.to_arrow

        def counted_sync_fts(self, *args, **kwargs):
            sync_legs.append("fts")
            return orig_sync_fts(self, *args, **kwargs)

        def counted_sync_vec(self, *args, **kwargs):
            sync_legs.append("vec")
            return orig_sync_vec(self, *args, **kwargs)

        mp.setattr(LanceFtsQueryBuilder, "to_arrow", counted_sync_fts)
        mp.setattr(LanceVectorQueryBuilder, "to_arrow", counted_sync_vec)

        sync_hybrid = (
            sync_table.search(query_type="hybrid")
            .vector([1.0, 0.0])
            .text("alpha")
            .limit(2)
        )
        assert len(sync_hybrid.to_pandas()) == 2
        assert sorted(sync_legs) == ["fts", "vec"]
        sync_legs.clear()
        assert sync_hybrid.to_arrow().num_rows == 2
        assert sorted(sync_legs) == ["fts", "vec"]

    with monkeypatch.context() as mp:
        async_legs = []
        orig_async_fts = AsyncFTSQuery.to_arrow
        orig_async_vec = AsyncVectorQuery.to_arrow

        async def counted_async_fts(self, *args, **kwargs):
            async_legs.append("fts")
            return await orig_async_fts(self, *args, **kwargs)

        async def counted_async_vec(self, *args, **kwargs):
            async_legs.append("vec")
            return await orig_async_vec(self, *args, **kwargs)

        mp.setattr(AsyncFTSQuery, "to_arrow", counted_async_fts)
        mp.setattr(AsyncVectorQuery, "to_arrow", counted_async_vec)

        async_hybrid = (
            async_table.vector_search([1.0, 0.0]).nearest_to_text("alpha").limit(2)
        )
        assert len(await async_hybrid.to_pandas()) == 2
        assert sorted(async_legs) == ["fts", "vec"]
        async_legs.clear()
        assert (await async_hybrid.to_arrow()).num_rows == 2
        assert sorted(async_legs) == ["fts", "vec"]

    # Unbound AsyncQueryBase (table=None) conservatively falls back to output_schema()
    unbound = AsyncQuery(async_table._inner.query(), table=None)
    orig_unbound_output_schema = unbound.output_schema
    unbound_output_schema_calls = 0

    async def counted_unbound_output_schema():
        nonlocal unbound_output_schema_calls
        unbound_output_schema_calls += 1
        return await orig_unbound_output_schema()

    monkeypatch.setattr(unbound, "output_schema", counted_unbound_output_schema)
    unbound_df = await unbound.to_pandas()
    assert sorted(unbound_df["id"].tolist()) == [1, 2]
    assert unbound_output_schema_calls == 1


@pytest.mark.asyncio
async def test_to_pandas_non_blob_subquery_skips_output_schema(tmp_path, monkeypatch):
    items_data = pa.table(
        {
            "id": pa.array([1, 2, 3], type=pa.int64()),
            "text": pa.array(["alpha one", "alpha two", "alpha three"], type=pa.utf8()),
            "vector": pa.array(
                [[1.0, 0.0], [0.5, 0.5], [0.0, 1.0]], type=pa.list_(pa.float32(), 2)
            ),
        }
    )
    other_data = pa.table({"id": pa.array([2, 3], type=pa.int64())})
    filter_sql = "id IN (SELECT id FROM other)"

    def fail_output_schema(*_args, **_kwargs):
        raise AssertionError("output_schema must not be called on non-blob to_pandas")

    async def fail_async_output_schema(*_args, **_kwargs):
        raise AssertionError(
            "async output_schema must not be called on non-blob to_pandas"
        )

    # Sync
    sync_db = lancedb.connect(tmp_path / "sync_subquery")
    sync_table = sync_db.create_table("items", items_data)
    sync_table.create_index("text", config=FTS(with_position=True))
    sync_db.create_table("other", other_data)

    monkeypatch.setattr(sync_table, "_output_schema", fail_output_schema)

    sync_queries = [
        sync_table.search().where(filter_sql).select(["id"]),
        sync_table.search([1.0, 0.0]).where(filter_sql).select(["id"]).limit(2),
        sync_table.search("alpha", query_type="fts")
        .where(filter_sql)
        .select(["id"])
        .limit(2),
        sync_table.search(query_type="hybrid")
        .vector([1.0, 0.0])
        .text("alpha")
        .where(filter_sql)
        .select(["id"])
        .limit(2),
    ]
    for query in sync_queries:
        expected = sorted(query.to_arrow()["id"].to_pylist())
        actual = sorted(query.to_pandas()["id"].tolist())
        assert expected == [2, 3]
        assert actual == expected

    # Async
    async_db = await lancedb.connect_async(tmp_path / "async_subquery")
    async_table = await async_db.create_table("items", items_data)
    await async_table.create_index("text", config=FTS(with_position=True))
    await async_db.create_table("other", other_data)

    monkeypatch.setattr(AsyncQueryBase, "output_schema", fail_async_output_schema)

    async_queries = [
        async_table.query().where(filter_sql).select(["id"]),
        async_table.vector_search([1.0, 0.0]).where(filter_sql).select(["id"]).limit(2),
        (await async_table.search("alpha", query_type="fts"))
        .where(filter_sql)
        .select(["id"])
        .limit(2),
        async_table.vector_search([1.0, 0.0])
        .nearest_to_text("alpha")
        .where(filter_sql)
        .select(["id"])
        .limit(2),
    ]
    for query in async_queries:
        expected = sorted((await query.to_arrow())["id"].to_pylist())
        actual = sorted((await query.to_pandas())["id"].tolist())
        assert expected == [2, 3]
        assert actual == expected


@pytest.mark.asyncio
async def test_blob_to_pandas_does_not_add_extra_schema_fetches(
    tmp_db, tmp_db_async, monkeypatch
):
    pytest.importorskip("lance")

    v1_sync = tmp_db.create_table(
        "blob_v1_sync",
        _blob_query_data(),
        storage_options=LEGACY_BLOB_STORAGE_OPTIONS,
    )
    v1_async = await tmp_db_async.create_table(
        "blob_v1_async",
        _blob_query_data(),
        storage_options=LEGACY_BLOB_STORAGE_OPTIONS,
    )

    v2_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("vector", pa.list_(pa.float32(), list_size=2)),
            lancedb.blob("image"),
        ]
    )
    v2_rows = [
        {"id": 1, "vector": [1.0, 0.0], "image": b"one"},
        {"id": 2, "vector": [0.0, 1.0], "image": b"two"},
    ]
    v2_sync = tmp_db.create_table("blob_v2_sync", schema=v2_schema)
    v2_sync.add(v2_rows)
    v2_async = await tmp_db_async.create_table("blob_v2_async", schema=v2_schema)
    await v2_async.add(v2_rows)

    mem_sync_db = lancedb.connect("memory:///")
    v2_mem_sync = mem_sync_db.create_table("blob_v2_mem_sync", schema=v2_schema)
    v2_mem_sync.add(v2_rows)
    mem_async_db = await lancedb.connect_async("memory:///")
    v2_mem_async = await mem_async_db.create_table(
        "blob_v2_mem_async", schema=v2_schema
    )
    await v2_mem_async.add(v2_rows)

    schema_calls = 0
    validated_blob_sources_calls = 0
    blob_output_schema_calls = 0

    orig_schema_sync = AsyncTable._schema_sync
    orig_schema_async = AsyncTable.schema
    orig_validated_blob_sources = AsyncQueryBase._validated_blob_sources
    orig_blob_output_schema = AsyncQueryBase._blob_output_schema

    def counted_schema_sync(self):
        nonlocal schema_calls
        schema_calls += 1
        return orig_schema_sync(self)

    async def counted_schema_async(self):
        nonlocal schema_calls
        schema_calls += 1
        return await orig_schema_async(self)

    async def counted_validated_blob_sources(self, *args, **kwargs):
        nonlocal validated_blob_sources_calls
        validated_blob_sources_calls += 1
        return await orig_validated_blob_sources(self, *args, **kwargs)

    async def counted_blob_output_schema(self):
        nonlocal blob_output_schema_calls
        blob_output_schema_calls += 1
        return await orig_blob_output_schema(self)

    monkeypatch.setattr(AsyncTable, "_schema_sync", counted_schema_sync)
    monkeypatch.setattr(AsyncTable, "schema", counted_schema_async)
    monkeypatch.setattr(
        AsyncQueryBase, "_validated_blob_sources", counted_validated_blob_sources
    )
    monkeypatch.setattr(
        AsyncQueryBase, "_blob_output_schema", counted_blob_output_schema
    )

    # 1. Plain-scan blob v1 and v2 to_pandas (sync & async, all modes): 1 schema fetch
    for blob_mode in ("lazy", "descriptions", "bytes"):
        schema_calls = 0
        df = (
            v1_sync.search()
            .where("id = 1")
            .select(["id", "blob"])
            .to_pandas(blob_mode=blob_mode)
        )
        assert df["id"].tolist() == [1]
        assert schema_calls == 1

        schema_calls = 0
        df = (
            await v1_async.query()
            .where("id = 1")
            .select(["id", "blob"])
            .to_pandas(blob_mode=blob_mode)
        )
        assert df["id"].tolist() == [1]
        assert schema_calls == 1

        schema_calls = 0
        df = (
            v2_sync.search()
            .where("id = 1")
            .select(["id", "image"])
            .to_pandas(blob_mode=blob_mode)
        )
        assert df["id"].tolist() == [1]
        assert schema_calls == 1

        schema_calls = 0
        df = (
            await v2_async.query()
            .where("id = 1")
            .select(["id", "image"])
            .to_pandas(blob_mode=blob_mode)
        )
        assert df["id"].tolist() == [1]
        assert schema_calls == 1

    # 2. Non-plain-scan / memory:// / flatten=True default blob_mode="lazy"
    #    blob v2 to_pandas: 1 schema fetch (sync & async), and async calls
    #    _validated_blob_sources 1 time.
    sync_v2_fallbacks = [
        lambda: (
            v2_sync.search([1.0, 0.0], vector_column_name="vector")
            .select(["id", "image"])
            .limit(1)
            .to_pandas()
        ),
        lambda: v2_sync.take_offsets([0]).select(["id", "image"]).to_pandas(),
        lambda: (
            v2_sync.search()
            .where("id = 1")
            .select(["id", "image"])
            .to_pandas(flatten=True)
        ),
        lambda: (
            v2_mem_sync.search().where("id = 1").select(["id", "image"]).to_pandas()
        ),
    ]
    for run in sync_v2_fallbacks:
        schema_calls = 0
        df = run()
        assert len(df) == 1
        assert schema_calls == 1

    async_v2_fallbacks = [
        lambda: (
            v2_async.vector_search([1.0, 0.0])
            .select(["id", "image"])
            .limit(1)
            .to_pandas()
        ),
        lambda: v2_async.take_offsets([0]).select(["id", "image"]).to_pandas(),
        lambda: (
            v2_async.query()
            .where("id = 1")
            .select(["id", "image"])
            .to_pandas(flatten=True)
        ),
        lambda: (
            v2_mem_async.query().where("id = 1").select(["id", "image"]).to_pandas()
        ),
    ]
    for run in async_v2_fallbacks:
        schema_calls = 0
        validated_blob_sources_calls = 0
        df = await run()
        assert len(df) == 1
        assert schema_calls == 1
        assert validated_blob_sources_calls == 1

    # 3. Async non-plain-scan blob to_arrow / to_pandas (blob_mode="bytes")
    #    calls _blob_output_schema == 1 time (not twice).
    schema_calls = 0
    blob_output_schema_calls = 0
    tbl = (
        await v2_async.vector_search([1.0, 0.0])
        .select(["id", "image"])
        .limit(1)
        .to_arrow(blob_mode="bytes")
    )
    assert tbl["image"].to_pylist() == [b"one"]
    assert schema_calls == 1
    assert blob_output_schema_calls == 1

    schema_calls = 0
    blob_output_schema_calls = 0
    df = (
        await v2_async.vector_search([1.0, 0.0])
        .select(["id", "image"])
        .limit(1)
        .to_pandas(blob_mode="bytes")
    )
    assert df["image"].tolist() == [b"one"]
    assert schema_calls == 1
    assert blob_output_schema_calls == 1


@pytest.mark.asyncio
async def test_async_to_batches_override_preserved_on_non_blob_table(
    tmp_path, monkeypatch
):
    db = await lancedb.connect_async(tmp_path / "to_batches_override")
    table = await db.create_table("items", data=[{"id": 1}, {"id": 2}])

    def _filter_id_one(reader: AsyncRecordBatchReader) -> AsyncRecordBatchReader:
        async def filtered_batches():
            async for batch in reader:
                filtered = batch.filter(pc.equal(batch["id"], 1))
                if filtered.num_rows > 0:
                    yield filtered

        return AsyncRecordBatchReader._from_batches(reader.schema, filtered_batches())

    class FilteringAsyncQuery(AsyncQuery):
        async def to_batches(
            self,
            *,
            max_batch_length=None,
            timeout=None,
            blob_mode="lazy",
        ):
            reader = await super().to_batches(
                max_batch_length=max_batch_length,
                timeout=timeout,
                blob_mode=blob_mode,
            )
            return _filter_id_one(reader)

    query = FilteringAsyncQuery(table._inner.query(), table)
    assert (await query.to_arrow(blob_mode="descriptions"))["id"].to_pylist() == [1]
    assert (await query.to_arrow(blob_mode="bytes"))["id"].to_pylist() == [1]
    assert (await query.to_pandas())["id"].tolist() == [1]
    assert (await query.to_pandas(blob_mode="descriptions"))["id"].tolist() == [1]
    assert (await query.to_pandas(blob_mode="bytes"))["id"].tolist() == [1]
    assert sorted((await query.to_arrow())["id"].to_pylist()) == [1, 2]

    instance_query = table.query()
    orig_instance_to_batches = instance_query.to_batches

    async def instance_to_batches(
        *, max_batch_length=None, timeout=None, blob_mode="lazy"
    ):
        reader = await orig_instance_to_batches(
            max_batch_length=max_batch_length,
            timeout=timeout,
            blob_mode=blob_mode,
        )
        return _filter_id_one(reader)

    monkeypatch.setattr(instance_query, "to_batches", instance_to_batches)
    assert (await instance_query.to_arrow(blob_mode="descriptions"))[
        "id"
    ].to_pylist() == [1]
    assert (await instance_query.to_pandas())["id"].tolist() == [1]

    orig_class_to_batches = AsyncQuery.to_batches

    async def class_to_batches(
        self, *, max_batch_length=None, timeout=None, blob_mode="lazy"
    ):
        reader = await orig_class_to_batches(
            self,
            max_batch_length=max_batch_length,
            timeout=timeout,
            blob_mode=blob_mode,
        )
        return _filter_id_one(reader)

    with monkeypatch.context() as mp:
        mp.setattr(AsyncQuery, "to_batches", class_to_batches)
        assert (await table.query().to_arrow(blob_mode="descriptions"))[
            "id"
        ].to_pylist() == [1]
        assert (await table.query().to_pandas())["id"].tolist() == [1]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "blob_metadata",
    [
        {"lance-encoding:blob": "true"},
        {"ARROW:extension:name": "lance.blob.v2"},
    ],
)
async def test_reranker_synthesized_blob_column_validated_in_to_pandas(
    tmp_path, blob_metadata
):
    blob_struct_type = pa.struct([("position", pa.uint64())])
    blob_field = pa.field("external_image", blob_struct_type, metadata=blob_metadata)

    class BlobSynthesizingReranker(Reranker):
        def rerank_fts(self, query: str, fts_results: pa.Table) -> pa.Table:
            n = len(fts_results)
            return fts_results.append_column(
                "_relevance_score", pa.array([1.0] * n, type=pa.float32())
            ).append_column(
                blob_field,
                pa.array([{"position": 1}] * n, type=blob_struct_type),
            )

        def rerank_hybrid(
            self,
            query: str,
            vector_results: pa.Table,
            fts_results: pa.Table,
        ) -> pa.Table:
            return fts_results

    reranker = BlobSynthesizingReranker()
    rows = [{"id": 1, "text": "alpha"}, {"id": 2, "text": "beta"}]

    sync_db = lancedb.connect(tmp_path / "sync_rerank_blob")
    sync_table = sync_db.create_table("docs", data=rows)
    sync_table.create_index("text", config=FTS(with_position=True))

    async_db = await lancedb.connect_async(tmp_path / "async_rerank_blob")
    async_table = await async_db.create_table("docs", data=rows)
    await async_table.create_index("text", config=FTS(with_position=True))

    async_fts_query = (await async_table.search("alpha", query_type="fts")).rerank(
        reranker
    )
    with pytest.raises(
        ValueError, match="could not match result columns.*external_image"
    ):
        await async_fts_query.to_pandas(blob_mode="bytes")
    with pytest.raises(
        ValueError, match="could not match result columns.*external_image"
    ):
        await async_fts_query.to_arrow(blob_mode="bytes")
    with pytest.raises(RuntimeError, match="no fetchable blob v2 source"):
        await async_fts_query.to_pandas()
    async_desc_df = await async_fts_query.to_pandas(blob_mode="descriptions")
    assert async_desc_df["external_image"].tolist() == [{"position": 1}]

    sync_fts_query = sync_table.search("alpha", query_type="fts").rerank(reranker)
    with pytest.raises(
        ValueError, match="could not match result columns.*external_image"
    ):
        sync_fts_query.to_pandas(blob_mode="bytes")
    with pytest.raises(
        ValueError, match="could not match result columns.*external_image"
    ):
        sync_fts_query.to_list(blob_mode="bytes")
    with pytest.raises(
        ValueError, match="could not match result columns.*external_image"
    ):
        sync_fts_query.to_arrow(blob_mode="bytes")
    with pytest.raises(RuntimeError, match="no fetchable blob v2 source"):
        sync_fts_query.to_pandas()
    sync_desc_df = sync_fts_query.to_pandas(blob_mode="descriptions")
    assert sync_desc_df["external_image"].tolist() == [{"position": 1}]

    assert list(sync_table.search().select(["id", "_rowid"]).to_pandas().columns) == [
        "id",
        "_rowid",
    ]
    assert list(
        sync_table.search()
        .select(["id", "_rowid"])
        .to_pandas(blob_mode="bytes")
        .columns
    ) == ["id", "_rowid"]
    assert list(
        (await async_table.query().select(["id", "_rowid"]).to_pandas()).columns
    ) == ["id", "_rowid"]
    assert list(
        (
            await async_table.query()
            .select(["id", "_rowid"])
            .to_pandas(blob_mode="bytes")
        ).columns
    ) == ["id", "_rowid"]

    synthesized_tbl = pa.Table.from_arrays(
        [
            pa.array([1], type=pa.int64()),
            pa.array([{"position": 1}], type=blob_struct_type),
        ],
        schema=pa.schema([pa.field("id", pa.int64()), blob_field]),
    )

    class LegacyAsyncToArrowQuery(AsyncQuery):
        async def to_arrow(self, timeout=None):
            return synthesized_tbl

    custom_async = LegacyAsyncToArrowQuery(async_table._inner.query(), async_table)
    with pytest.raises(ValueError, match="external_image"):
        await custom_async.to_pandas(blob_mode="bytes")

    class LegacySyncToArrowQuery(LanceEmptyQueryBuilder):
        def to_arrow(self, *, timeout=None):
            return synthesized_tbl

    custom_sync = LegacySyncToArrowQuery(sync_table)
    with pytest.raises(ValueError, match="external_image"):
        custom_sync.to_pandas(blob_mode="bytes")
    with pytest.raises(ValueError, match="external_image"):
        custom_sync.to_list(blob_mode="bytes")

    recorded_modes: list[str] = []

    class KeywordOnlyBlobModeAsyncQuery(AsyncQuery):
        async def to_arrow(self, timeout=None, *, blob_mode="lazy"):
            recorded_modes.append(blob_mode)
            return await super().to_arrow(timeout=timeout, blob_mode=blob_mode)

    kw_async = KeywordOnlyBlobModeAsyncQuery(async_table._inner.query(), async_table)
    await kw_async.to_pandas()
    await kw_async.to_pandas(blob_mode="bytes")
    assert recorded_modes == ["descriptions", "bytes"]


def _obj_array(*items):
    arr = np.empty(len(items), dtype=object)
    for i, item in enumerate(items):
        arr[i] = item
    assert arr.ndim == 1 and arr.dtype == object
    return arr


def _fsl(rows, value_type, *, offset=0):
    arr = pa.array(rows, type=pa.list_(value_type, len(rows[0])))
    return arr.slice(offset) if offset else arr


def _list_arr(rows, value_type, *, large=False, offset=0):
    list_type = pa.large_list(value_type) if large else pa.list_(value_type)
    arr = pa.array(rows, type=list_type)
    return arr.slice(offset) if offset else arr


def _tensor_arr(arr):
    return pa.FixedShapeTensorArray.from_numpy_ndarray(arr)


@pytest.mark.asyncio
async def test_query_vector_validation_and_json_roundtrip(mem_db, mem_db_async):
    import pydantic

    v1 = pa.array([1.0, 2.0], type=pa.float32())
    v2 = pa.array([3.0, 4.0], type=pa.float32())
    fsl = _fsl([[1.0, 2.0], [3.0, 4.0]], pa.float32())

    q_arr, q_fsl, q_list = Query(vector=v1), Query(vector=fsl), Query(vector=[v1, v2])
    assert q_arr.vector is v1 and q_arr.model_dump()["vector"] is v1
    assert q_fsl.vector is fsl and q_fsl.model_dump()["vector"] is fsl
    assert q_list.vector == [v1, v2] and q_list.vector[0] is v1
    for q, expected in (
        (q_arr, [1.0, 2.0]),
        (q_fsl, [[1.0, 2.0], [3.0, 4.0]]),
        (q_list, [[1.0, 2.0], [3.0, 4.0]]),
    ):
        assert q.model_dump(mode="json")["vector"] == expected
        assert Query.model_validate_json(q.model_dump_json()).vector == expected

    f16_1d = pa.array(np.array([1.0, 2.0], dtype=np.float16))
    f16_flat = pa.array(np.array([1.0, 2.0, 3.0, 4.0], dtype=np.float16))
    for vec, expected in (
        (f16_1d, [1.0, 2.0]),
        (pa.FixedSizeListArray.from_arrays(f16_flat, 2), [[1.0, 2.0], [3.0, 4.0]]),
        (pa.ListArray.from_arrays([0, 2], f16_1d), [[1.0, 2.0]]),
        (pa.LargeListArray.from_arrays([0, 2], f16_1d), [[1.0, 2.0]]),
        ([f16_1d], [[1.0, 2.0]]),
        (_tensor_arr(np.array([[1.0, 2.0]], dtype=np.float16)), [[1.0, 2.0]]),
    ):
        q = Query(vector=vec)
        dumped = q.model_dump(mode="json")["vector"]
        assert dumped == expected
        flat = (
            [x for row in dumped for x in row]
            if isinstance(dumped[0], list)
            else dumped
        )
        assert all(type(x) is float for x in flat)
        assert Query.model_validate_json(q.model_dump_json()).vector == expected

    rows = [{"id": 1, "vector": [1.0, 2.0]}, {"id": 2, "vector": [3.0, 4.0]}]
    sync_tbl = mem_db.create_table("qjson_s", rows)
    async_tbl = await mem_db_async.create_table("qjson_a", rows)
    for q, expected in (
        (sync_tbl.search([1.0, 2.0]).to_query_object(), [1.0, 2.0]),
        (sync_tbl.search(f16_1d).to_query_object(), [1.0, 2.0]),
        (async_tbl.vector_search([1.0, 2.0]).to_query_object(), [[1.0, 2.0]]),
    ):
        assert Query.model_validate_json(q.model_dump_json()).vector == expected

    for invalid in ("bad", 123, [1.0, "bad"], [v1, "bad"]):
        with pytest.raises(pydantic.ValidationError):
            Query(vector=invalid)


def test_query_json_roundtrip_with_expressions(mem_db):
    from lancedb import col
    from lancedb.query import Query

    table = mem_db.create_table("expr_json", [{"id": 1}, {"id": 2}])
    predicate = col("id") > 1
    projection = col("id") + 1
    builder = table.search().where(predicate).select({"next_id": projection})
    query = builder.to_query_object()

    assert query.model_dump()["filter"] is predicate
    assert query.model_dump()["columns"]["next_id"] is projection

    restored = Query.model_validate_json(query.model_dump_json())
    assert restored.filter == predicate.to_sql()
    assert restored.columns == {"next_id": projection.to_sql()}
    assert table._execute_query(restored).read_all().to_pylist() == builder.to_list()

    pairs = Query(columns=[("next_id", projection), ("id", "id")])
    restored_pairs = Query.model_validate_json(pairs.model_dump_json())
    assert restored_pairs.columns == [("next_id", projection.to_sql()), ("id", "id")]


@pytest.mark.asyncio
async def test_full_text_search_query_serializes_concrete_subclasses(mem_db_async):
    import json

    import pydantic

    from lancedb.query import (
        BooleanQuery,
        BoostQuery,
        CombinedFieldsQuery,
        FullTextOperator,
        FullTextSearchQuery,
        MatchQuery,
        MultiMatchQuery,
        Occur,
        PhraseQuery,
    )

    match_q = MatchQuery("hello", "text", boost=2.0, fuzziness=1)
    dumped = FullTextSearchQuery(query=match_q).model_dump()
    assert dumped["query"]["query"] == "hello"
    assert dumped["query"]["column"] == "text"
    assert dumped["query"]["boost"] == 2.0
    assert dumped["query"]["fuzziness"] == 1

    nested_boost = FullTextSearchQuery(
        query=BoostQuery(
            MatchQuery("alpha", "text"),
            PhraseQuery("beta gamma", "text", slop=1),
            negative_boost=0.25,
        )
    )
    boost_json = json.loads(nested_boost.model_dump_json())
    assert boost_json["query"]["positive"]["query"] == "alpha"
    assert boost_json["query"]["negative"]["query"] == "beta gamma"
    assert boost_json["query"]["negative"]["slop"] == 1
    assert boost_json["query"]["negative_boost"] == 0.25

    nested_bool = FullTextSearchQuery(
        query=BooleanQuery(
            [
                (Occur.MUST, MultiMatchQuery("foo", ["title", "body"])),
                (
                    Occur.SHOULD,
                    CombinedFieldsQuery("bar", ["title", "body"], boosts=[2.0, 1.0]),
                ),
            ]
        )
    )
    bool_json = json.loads(nested_bool.model_dump_json())
    assert len(bool_json["query"]["queries"]) == 2
    assert bool_json["query"]["queries"][0][1]["query"] == "foo"
    assert bool_json["query"]["queries"][0][1]["columns"] == ["title", "body"]
    assert bool_json["query"]["queries"][1][1]["query"] == "bar"
    assert bool_json["query"]["queries"][1][1]["boosts"] == [2.0, 1.0]

    # Plain string queries and existing validation stay intact.
    plain = FullTextSearchQuery(query="hello", operator=FullTextOperator.AND)
    assert json.loads(plain.model_dump_json())["query"] == "hello"
    with pytest.raises(pydantic.ValidationError):
        FullTextSearchQuery(query=match_q, operator=FullTextOperator.AND)
    with pytest.raises(pydantic.ValidationError):
        FullTextSearchQuery(query=123)  # type: ignore[arg-type]

    # AsyncFTSQuery.to_query_object() serializes the underlying MatchQuery fields.
    tbl = await mem_db_async.create_table(
        "fts_serialize", [{"id": 1, "text": "hello world"}]
    )
    query_obj = tbl.query().nearest_to_text("hello", columns=["text"]).to_query_object()
    query_json = json.loads(query_obj.model_dump_json())
    assert query_json["full_text_query"]["query"]["query"] == "hello"
    assert query_json["full_text_query"]["query"]["column"] == "text"

    for original in (
        FullTextSearchQuery(query=match_q),
        nested_boost,
        nested_bool,
        plain,
    ):
        restored = FullTextSearchQuery.model_validate_json(original.model_dump_json())
        assert restored == original
    restored_query = Query.model_validate_json(query_obj.model_dump_json())
    assert restored_query.full_text_query == query_obj.full_text_query

    del dumped["query"]["query_type"]
    assert FullTextSearchQuery.model_validate(dumped).query == match_q
    with pytest.raises(pydantic.ValidationError, match="requires a query_type"):
        FullTextSearchQuery.model_validate(
            {"query": {"query": "foo", "columns": ["title", "body"]}}
        )
    with pytest.raises(pydantic.ValidationError, match="Unknown full-text query type"):
        FullTextSearchQuery.model_validate({"query": {"query_type": "unknown"}})


def test_sync_chained_where_terminates_sql_line_comments(mem_db):
    from lancedb.expr import col, lit

    rows = [
        {"id": 1, "tenant": "a", "status": "ok", "role": "user", "vector": [1.0, 0.0]},
        {
            "id": 2,
            "tenant": "a",
            "status": "bad",
            "role": "admin",
            "vector": [0.9, 0.1],
        },
        {
            "id": 3,
            "tenant": "b",
            "status": "bad",
            "role": "admin",
            "vector": [0.8, 0.2],
        },
        {"id": 4, "tenant": "b", "status": "ok", "role": "user", "vector": [0.0, 1.0]},
    ]
    tbl = mem_db.create_table("comment_filters", rows)

    # Trailing `--` in lhs or rhs must not swallow closing `)`.
    res = tbl.search().where("id >= 1 -- lower").where("id <= 2").to_list()
    assert sorted(r["id"] for r in res) == [1, 2]

    res = tbl.search().where("id >= 2").where("id <= 3 -- upper").to_list()
    assert sorted(r["id"] for r in res) == [2, 3]

    # Trailing `--` in lhs must not comment out `) AND (<line1>` in a multiline rhs
    # and turn the conjunction into an OR across tenants.
    res = (
        tbl.search()
        .where("tenant = 'a' -- tenant guard")
        .where("status = 'ok'\nOR role = 'admin'")
        .to_list()
    )
    assert sorted(r["id"] for r in res) == [1, 2]

    # Mixed SQL + Expr filters with trailing `--` work in both orders.
    res = (
        tbl.search()
        .where("id = 1 -- filter")
        .where(col("tenant") == lit("a"))
        .to_list()
    )
    assert [r["id"] for r in res] == [1]

    res = (
        tbl.search()
        .where(col("tenant") == lit("a"))
        .where("id = 2 -- filter")
        .to_list()
    )
    assert [r["id"] for r in res] == [2]

    # Vector query builder uses the same _combine_where path.
    res = (
        tbl.search([1.0, 0.0])
        .where("tenant = 'a' -- tenant guard")
        .where("status = 'ok'\nOR role = 'admin'")
        .to_list()
    )
    assert sorted(r["id"] for r in res) == [1, 2]


@pytest.mark.asyncio
async def test_vector_dispatch_zero_copy_public_api_and_scanner(
    mem_db, mem_db_async, monkeypatch
):
    from lancedb.query import _query_needs_lance_scanner

    rows = [
        {"id": 1, "text": "alpha", "vector": [1.0, 0.0]},
        {"id": 2, "text": "beta", "vector": [0.0, 1.0]},
    ]
    tbl = mem_db.create_table("zc_s", rows)
    atbl = await mem_db_async.create_table("zc_a", rows)

    vec1 = np.array([1.0, 0.0], dtype=np.float32)
    vec2 = np.array([[1.0, 0.0], [0.0, 1.0]], dtype=np.float32)
    vec1_ro = np.array([1.0, 0.0], dtype=np.float32)
    vec1_ro.setflags(write=False)
    vec2_ro = np.array([[1.0, 0.0], [0.0, 1.0]], dtype=np.float32)
    vec2_ro.setflags(write=False)
    pa_vec = pa.array([1.0, 0.0], type=pa.float32())
    pa_np = pa_vec.to_numpy()

    arr1 = tbl.search(vec1)._execution_query_object().vector
    arr2 = tbl.search(vec2)._execution_query_object().vector
    assert arr1.buffers()[1].address != vec1.ctypes.data
    assert isinstance(arr2, pa.FixedSizeListArray)
    assert arr2.values.buffers()[1].address != vec2.ctypes.data

    arr1_ro = tbl.search(vec1_ro)._execution_query_object().vector
    arr2_ro = tbl.search(vec2_ro)._execution_query_object().vector
    arr_pa_np = tbl.search(pa_np)._execution_query_object().vector
    assert arr1_ro.buffers()[1].address == vec1_ro.ctypes.data
    assert isinstance(arr2_ro, pa.FixedSizeListArray)
    assert arr2_ro.values.buffers()[1].address == vec2_ro.ctypes.data
    assert arr_pa_np.buffers()[1].address == pa_np.ctypes.data
    assert tbl.search(pa_vec)._execution_query_object().vector is pa_vec

    obj_batch = _obj_array(
        np.array([1.0, 2.0], dtype=np.float32), np.array([3.0, 4.0], dtype=np.float32)
    )
    assert tbl.search(vec2).to_query_object().vector == [[1.0, 0.0], [0.0, 1.0]]
    assert tbl.search(pa_vec).to_query_object().vector == [1.0, 0.0]
    assert tbl.search(
        _fsl([[1.0, 0.0], [0.0, 1.0]], pa.float32())
    ).to_query_object().vector == [[1.0, 0.0], [0.0, 1.0]]
    assert tbl.search(obj_batch).to_query_object().vector == [[1.0, 2.0], [3.0, 4.0]]

    # Subclass, instance, and class monkeypatches of to_query_object are honored
    # during both execution and _query_needs_lance_scanner.
    calls = []

    class CustomVecBuilder(LanceVectorQueryBuilder):
        def to_query_object(self) -> Query:
            calls.append("subclass")
            q = super().to_query_object()
            q.limit = 1
            return q

    class CustomFragBuilder(LanceVectorQueryBuilder):
        def to_query_object(self) -> Query:
            calls.append("subclass-frag")
            return Query(vector=[1.0, 0.0], fragment_ids=[0])

    assert len(CustomVecBuilder(tbl, vec1, "vector").to_arrow()) == 1
    assert _query_needs_lance_scanner(CustomFragBuilder(tbl, vec1, "vector")) is True

    inst = tbl.search(vec1)
    orig_bound = inst.to_query_object
    inst.to_query_object = lambda: calls.append("instance") or orig_bound()
    inst.limit(1).to_arrow()
    inst.to_query_object = lambda: Query(vector=[1.0, 0.0], fragment_ids=[0])
    assert _query_needs_lance_scanner(inst) is True

    orig_cls = LanceVectorQueryBuilder.to_query_object

    def patched_cls(self):
        calls.append("class")
        q = orig_cls(self)
        q.limit = 1
        q.fragment_ids = [0]
        return q

    monkeypatch.setattr(LanceVectorQueryBuilder, "to_query_object", patched_cls)
    cls_builder = tbl.search(vec1)
    assert _query_needs_lance_scanner(cls_builder) is True
    assert len(cls_builder.to_arrow()) == 1
    assert {"subclass", "subclass-frag", "instance", "class"} <= set(calls)
    monkeypatch.undo()

    # Built-in scanner checks (including hybrid NotImplementedError parity).
    hybrid = tbl.search(query_type="hybrid").vector(vec1).text("alpha")
    hybrid._fragments, hybrid._fragment_ids, hybrid._with_row_address = [], [0], True
    assert _query_needs_lance_scanner(hybrid) is False

    for builder in (
        tbl.search(vec1),
        tbl.search(),
        tbl.search("alpha", query_type="fts"),
        atbl.query(),
        tbl.take_row_ids([0]),
    ):
        assert _query_needs_lance_scanner(builder) is False
        builder.with_row_address(True)
        assert _query_needs_lance_scanner(builder) is True


_VALID_VECTOR_CASES = [
    ("f16", lambda: np.array([1.0, 0.0], dtype=np.float16), False),
    ("f32", lambda: np.array([1.0, 0.0], dtype=np.float32), False),
    ("f64", lambda: np.array([1.0, 0.0], dtype=np.float64), False),
    ("i32", lambda: np.array([1, 0], dtype=np.int32), False),
    ("bool-list", lambda: [True, False], False),
    ("bool-np", lambda: np.array([True, False], dtype=np.bool_), False),
    ("bool-pa", lambda: pa.array([True, False]), False),
    ("pa-f32", lambda: pa.array([1.0, 0.0], type=pa.float32()), False),
    ("chunked-f32", lambda: pa.chunked_array([[1.0], [0.0]], type=pa.float32()), False),
    ("tuple", lambda: (1.0, 0.0), False),
    ("big-endian-f4", lambda: np.array([1.0, 0.0], dtype=">f4"), False),
    ("2d-1xD", lambda: np.array([[1.0, 0.0]], dtype=np.float32), False),
    ("2d-c", lambda: np.array([[1.0, 0.0], [0.0, 1.0]], dtype=np.float32), True),
    ("2d-f64", lambda: np.array([[1.0, 0.0], [0.0, 1.0]], dtype=np.float64), True),
    ("2d-f16", lambda: np.array([[1.0, 0.0], [0.0, 1.0]], dtype=np.float16), True),
    (
        "2d-fortran",
        lambda: np.asfortranarray([[1.0, 0.0], [0.0, 1.0]], np.float32),
        True,
    ),
    (
        "2d-strided",
        lambda: np.array(
            [[1.0, 9.0, 0.0], [9.0, 9.0, 9.0], [0.0, 9.0, 1.0]], dtype=np.float32
        )[::2, ::2],
        True,
    ),
    ("fsl", lambda: _fsl([[1.0, 0.0], [0.0, 1.0]], pa.float32()), True),
    (
        "fsl-sliced",
        lambda: _fsl([[9.0, 9.0], [1.0, 0.0], [0.0, 1.0]], pa.float32(), offset=1),
        True,
    ),
    (
        "fsl-f64-sliced",
        lambda: _fsl([[9.0, 9.0], [1.0, 0.0], [0.0, 1.0]], pa.float64(), offset=1),
        True,
    ),
    (
        "tensor-1d",
        lambda: _tensor_arr(np.array([[1.0, 0.0], [0.0, 1.0]], np.float32)),
        True,
    ),
    ("list-arr", lambda: _list_arr([[1.0, 0.0], [0.0, 1.0]], pa.float32()), True),
    (
        "list-sliced",
        lambda: _list_arr([[9.0, 9.0], [1.0, 0.0], [0.0, 1.0]], pa.float32(), offset=1),
        True,
    ),
    (
        "large-list-sliced",
        lambda: _list_arr(
            [[9.0, 9.0], [1.0, 0.0], [0.0, 1.0]], pa.float32(), large=True, offset=1
        ),
        True,
    ),
    (
        "list-np",
        lambda: [np.array([1.0, 0.0], np.float32), np.array([0.0, 1.0], np.float32)],
        True,
    ),
    (
        "list-pa",
        lambda: [
            pa.array([1.0, 0.0], pa.float32()),
            pa.array([0.0, 1.0], pa.float32()),
        ],
        True,
    ),
    (
        "obj-1d-batch",
        lambda: _obj_array(
            np.array([1.0, 0.0], np.float32), np.array([0.0, 1.0], np.float32)
        ),
        True,
    ),
]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case_id,make_vec,expected_batch",
    _VALID_VECTOR_CASES,
    ids=[c[0] for c in _VALID_VECTOR_CASES],
)
async def test_vector_dispatch_dtypes_and_shapes(
    mem_db, mem_db_async, case_id, make_vec, expected_batch
):
    rows = [{"id": 1, "vector": [1.0, 0.0]}, {"id": 2, "vector": [0.0, 1.0]}]
    tbl = mem_db.create_table(f"s_{case_id}", rows)
    atbl = await mem_db_async.create_table(f"a_{case_id}", rows)

    for res in (
        tbl.search(make_vec()).limit(1).to_arrow(),
        await atbl.vector_search(make_vec()).limit(1).to_arrow(),
    ):
        assert ("query_index" in res.column_names) is expected_batch
        if expected_batch:
            assert dict(zip(res["query_index"].to_pylist(), res["id"].to_pylist())) == {
                0: 1,
                1: 2,
            }
        else:
            assert res["id"].to_pylist() == [1]


@pytest.mark.asyncio
@pytest.mark.parametrize("column", [None, "vector"])
async def test_int8_vector_search(mem_db, mem_db_async, column):
    data = pa.table(
        {
            "id": [1, 2],
            "vector": pa.array(
                [[1, 2, 3, 4], [-128, 127, 0, -7]], pa.list_(pa.int8(), 4)
            ),
        }
    )
    table = mem_db.create_table("int8", data)
    async_table = await mem_db_async.create_table("int8", data)

    async def search(query):
        async_query = async_table.query().nearest_to(query)
        if column is not None:
            async_query = async_query.column(column)
        return (
            table.search(query, vector_column_name=column).limit(1).to_arrow(),
            await async_query.limit(1).to_arrow(),
        )

    vector = [-128, 127, 0, -7]
    for query in (vector, np.array(vector, np.int8), pa.array(vector, pa.int8())):
        for result in await search(query):
            assert result["id"].to_pylist() == [2]
            assert result["_distance"].to_pylist() == [0.0]

    for result in await search(np.array([vector, [1, 2, 3, 4]], np.int8)):
        ids = zip(result["query_index"].to_pylist(), result["id"].to_pylist())
        assert dict(ids) == {0: 2, 1: 1}

    with pytest.raises(ValueError, match="whole numbers from -128 to 127, got 0.5"):
        await search([0.5, 0.0, 0.0, 0.0])


def test_search_defaults_to_float_column_next_to_int8(mem_db):
    data = pa.table(
        {
            "id": [1, 2],
            "small": pa.array([[1, 2], [3, 4]], pa.list_(pa.int8(), 2)),
            "vector": pa.array([[3.0, 4.0], [1.0, 2.0]], pa.list_(pa.float32(), 2)),
        }
    )
    table = mem_db.create_table("mixed", data)

    assert table.search([1.0, 2.0]).limit(1).to_arrow()["id"].to_pylist() == [2]


@pytest.mark.asyncio
async def test_vector_dispatch_binary_generator_and_column_inference(
    mem_db, mem_db_async
):
    bin_data = pa.table(
        {
            "id": [1, 2],
            "vector": pa.array([[1, 2, 3, 4], [255, 0, 0, 0]], pa.list_(pa.uint8(), 4)),
        },
        schema=pa.schema([("id", pa.int64()), ("vector", pa.list_(pa.uint8(), 4))]),
    )
    btbl = mem_db.create_table("bin_s", bin_data)
    batbl = await mem_db_async.create_table("bin_a", bin_data)
    for q, is_batch in (
        (np.array([1, 2, 3, 4], dtype=np.uint8), False),
        (pa.array([1, 2, 3, 4], type=pa.uint8()), False),
        (np.array([[1, 2, 3, 4], [255, 0, 0, 0]], dtype=np.uint8), True),
    ):
        for res in (
            btbl.search(q).distance_type("hamming").limit(1).to_arrow(),
            await batbl.vector_search(q).distance_type("hamming").limit(1).to_arrow(),
        ):
            if is_batch:
                assert dict(
                    zip(res["query_index"].to_pylist(), res["id"].to_pylist())
                ) == {0: 1, 1: 2}
            else:
                assert res["id"].to_pylist() == [1]

    atbl = await mem_db_async.create_table(
        "gen", [{"id": 1, "vector": [1.0, 2.0]}, {"id": 2, "vector": [9.0, 9.0]}]
    )
    assert (await atbl.vector_search(float(x) for x in [1, 2]).limit(1).to_arrow())[
        "id"
    ].to_pylist() == [1]

    mtbl = mem_db.create_table(
        "multi_col",
        schema=pa.schema(
            [("v2", pa.list_(pa.float32(), 2)), ("v4", pa.list_(pa.float32(), 4))]
        ),
    )
    assert (
        mtbl.search(_tensor_arr(np.ones((2, 4), np.float32)))
        .to_query_object()
        .vector_column
        == "v4"
    )
    assert (
        mtbl.search(
            [pa.array([1.0] * 4, pa.float32()), pa.array([2.0] * 4, pa.float32())]
        )
        .to_query_object()
        .vector_column
        == "v4"
    )


@pytest.mark.asyncio
async def test_vector_dispatch_string_coercion_and_fallback(mem_db, mem_db_async):
    import json
    from lancedb.query import _cast_to_float32

    rows = [{"id": 1, "vector": [1.0, 2.0]}, {"id": 2, "vector": [9.0, 9.0]}]
    tbl = mem_db.create_table("str_s", rows)
    atbl = await mem_db_async.create_table("str_a", rows)

    for vec in (
        ["1.0", "2.0"],
        np.array(["1.0", "2.0"]),
        pa.array(["1.0", "2.0"]),
        pa.array(["1.0", "2.0"], type=pa.large_string()),
        pa.array(["1.0", "2.0"], type=pa.string_view()),
        _fsl([["bad", "bad"], ["1.0", "2.0"]], pa.string(), offset=1),
        _fsl([["bad", "bad"], ["1.0", "2.0"]], pa.string_view(), offset=1),
        _list_arr([["bad", "bad"], ["1.0", "2.0"]], pa.string(), offset=1),
        _list_arr([["bad", "bad"], ["1.0", "2.0"]], pa.string_view(), offset=1),
    ):
        builder = tbl.search(vec).limit(1)
        exec_q = builder._execution_query_object()
        exec_vec = exec_q.vector
        if isinstance(exec_vec, pa.FixedSizeListArray):
            assert exec_vec.type.value_type == pa.float32()
        elif isinstance(exec_vec, list):
            assert all(v.type == pa.float32() for v in exec_vec)
        else:
            assert exec_vec.type == pa.float32()
        dumped = json.loads(exec_q.model_dump_json())["vector"]
        flat = dumped[0] if isinstance(dumped[0], list) else dumped
        assert all(isinstance(x, (int, float)) for x in flat)
        assert builder.to_arrow()["id"].to_pylist() == [1]
        assert (await atbl.vector_search(vec).limit(1).to_arrow())[
            "id"
        ].to_pylist() == [1]

    for bad in (
        ["1.0", "bad"],
        [["1.0", "bad"], ["1.0", "2.0"]],
        np.array(["1.0", "bad"]),
        pa.array(["1.0", "bad"]),
        pa.array(["1.0", "bad"], type=pa.string_view()),
    ):
        with pytest.raises(ValueError):
            tbl.search(bad)
        with pytest.raises(ValueError):
            await atbl.vector_search(bad).to_arrow()

    class _FakeStringView:
        type = pa.string_view()

        def __init__(self, values, fail_string_cast: bool):
            self._values, self._fail_string_cast = values, fail_string_cast

        def cast(self, target_type):
            if target_type == pa.float32():
                raise pa.ArrowNotImplementedError("no utf8_view -> float32")
            if self._fail_string_cast:
                raise pa.ArrowNotImplementedError("no utf8_view -> utf8")
            return pa.array(self._values, type=pa.string())

        def to_pylist(self):
            return list(self._values)

    for fail_string_cast in (False, True):
        out = _cast_to_float32(_FakeStringView(["1.5", "2.5"], fail_string_cast))
        assert out.type == pa.float32() and out.to_pylist() == [1.5, 2.5]


_EMPTY_VECTOR_CASES = [
    ("empty-list", lambda: []),
    ("empty-tuple", lambda: ()),
    ("empty-np", lambda: np.array([])),
    ("empty-pa", lambda: pa.array([], pa.float32())),
    ("empty-chunked", lambda: pa.chunked_array([], pa.float32())),
    ("nested-list", lambda: [[]]),
    ("nested-np", lambda: [np.array([])]),
    ("nested-2x0", lambda: [np.empty((2, 0))]),
    ("nested-pa", lambda: [pa.array([], pa.float32())]),
    ("obj-empty", lambda: _obj_array(np.array([1.0, 2.0], np.float32), np.array([]))),
    ("pa-list-empty", lambda: pa.array([[]], pa.list_(pa.float32()))),
    ("np-0x4", lambda: np.empty((0, 4))),
    ("np-2x0", lambda: np.empty((2, 0))),
    ("fsl-len0", lambda: pa.array([], pa.list_(pa.float32(), 2))),
    ("fsl-dim0", lambda: pa.array([[]], type=pa.list_(pa.float32(), 0))),
]


@pytest.mark.parametrize(
    "case_id,make_empty", _EMPTY_VECTOR_CASES, ids=[c[0] for c in _EMPTY_VECTOR_CASES]
)
def test_vector_dispatch_rejects_empty_sync(mem_db, case_id, make_empty):
    from lancedb.util import _validate_query_vector

    _validate_query_vector("")
    tbl = mem_db.create_table(f"empty_{case_id}", [{"vector": [1.0, 2.0]}])
    with pytest.raises(ValueError, match="Query vector must not be empty"):
        tbl.search(make_empty())


_INVALID_VECTOR_CASES = [
    ("null-1d", lambda: [1.0, None]),
    ("null-lead", lambda: [None, [1.0, 2.0]]),
    ("null-trail", lambda: [[1.0, 2.0], None]),
    ("obj-null-lead", lambda: _obj_array(None, np.array([1.0, 2.0], np.float32))),
    ("obj-null-trail", lambda: _obj_array(np.array([1.0, 2.0], np.float32), None)),
    ("pa-null", lambda: pa.array([1.0, None], pa.float32())),
    (
        "pa-list-null",
        lambda: [
            pa.array([1.0, None], pa.float32()),
            pa.array([2.0, 3.0], pa.float32()),
        ],
    ),
    ("fsl-outer-null", lambda: pa.array([None, [1.0, 2.0]], pa.list_(pa.float32(), 2))),
    (
        "fsl-inner-null",
        lambda: pa.array([[1.0, None], [2.0, 3.0]], pa.list_(pa.float32(), 2)),
    ),
    ("list-outer-null", lambda: pa.array([None, [1.0, 2.0]], pa.list_(pa.float32()))),
    (
        "list-inner-null",
        lambda: pa.array([[1.0, None], [2.0, 3.0]], pa.list_(pa.float32())),
    ),
    ("nan", lambda: [1.0, float("nan")]),
    ("pos-inf", lambda: [1.0, float("inf")]),
    ("neg-inf", lambda: [1.0, float("-inf")]),
    ("f64-overflow", lambda: np.array([1.0, 1e300], dtype=np.float64)),
    ("0d", lambda: np.array(1.0)),
    ("0d-obj", lambda: np.array(1.0, dtype=object)),
    ("list-0d", lambda: [np.array(1.0)]),
    ("obj-0d", lambda: _obj_array(np.array(1.0))),
    ("inhom-num", lambda: [[1.0, 2.0], 3.0]),
    ("inhom-np", lambda: [np.array([1.0, 2.0]), 3.0]),
    ("inhom-str", lambda: [[1.0, 2.0], "bad"]),
    ("inhom-lead-num", lambda: [3.0, [1.0, 2.0]]),
    ("inhom-lead-str", lambda: ["bad", [1.0, 2.0]]),
    ("complex64", lambda: np.array([1 + 2j, 3 + 4j], dtype=np.complex64)),
    ("complex128-2d", lambda: np.array([[1 + 2j, 3 + 4j]], dtype=np.complex128)),
    ("void-1d", lambda: np.zeros(2, dtype="V8")),
    ("void-2d", lambda: np.zeros((2, 2), dtype="V8")),
    ("struct-obj", lambda: np.zeros(2, dtype=[("a", "f4"), ("b", "O")])),
    ("obj-dict-1d", lambda: np.array([1.0, {}], dtype=object)),
    ("obj-dict-2d", lambda: np.array([[1.0, {}]], dtype=object)),
    ("3d-np", lambda: np.zeros((2, 2, 2))),
    ("3d-list", lambda: [[[1.0, 2.0]]]),
    ("list-of-fsl", lambda: [_fsl([[1.0, 2.0]], pa.float32())]),
    (
        "list-fsl-type",
        lambda: pa.array([[[1.0, 2.0]]], pa.list_(pa.list_(pa.float32(), 2))),
    ),
    (
        "fsl-tensor",
        lambda: pa.FixedSizeListArray.from_arrays(
            _tensor_arr(np.ones((2, 2), np.float32)), 1
        ),
    ),
    (
        "list-tensor",
        lambda: pa.ListArray.from_arrays(
            [0, 1], _tensor_arr(np.ones((1, 2), np.float32))
        ),
    ),
    ("tensor-rank2", lambda: _tensor_arr(np.ones((1, 2, 2), np.float32))),
    ("struct-2d", lambda: np.zeros((2, 2), dtype=[("a", "f4"), ("b", "f4")])),
]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case_id,make_bad", _INVALID_VECTOR_CASES, ids=[c[0] for c in _INVALID_VECTOR_CASES]
)
async def test_vector_dispatch_rejects_invalid_vectors(
    mem_db, mem_db_async, case_id, make_bad
):
    rows = [{"id": 1, "vector": [1.0, 2.0]}]
    tbl = mem_db.create_table(f"inv_s_{case_id}", rows)
    atbl = await mem_db_async.create_table(f"inv_a_{case_id}", rows)

    bad = make_bad()
    if case_id == "obj-0d":
        assert bad.ndim == 1 and bad.dtype == object and bad[0].ndim == 0

    with pytest.raises(ValueError):
        tbl.search(make_bad()).to_arrow()
    with pytest.raises(ValueError):
        await atbl.vector_search(make_bad()).to_arrow()


@pytest.mark.asyncio
async def test_vector_query_add_query_vector_rejects_null_and_bad_string(mem_db_async):
    atbl = await mem_db_async.create_table("vq_null", [{"id": 1, "vector": [1.0, 2.0]}])
    vq = atbl.query()._inner.nearest_to(pa.array([1.0, 2.0], pa.float32()))
    with pytest.raises(ValueError, match="non-null"):
        vq.add_query_vector(pa.array([1.0, None], pa.float32()))
    with pytest.raises(ValueError):
        vq.add_query_vector(pa.array(["1.0", "bad"]))


@pytest.mark.asyncio
async def test_vector_dispatch_multivector_rrf_hybrid_fts_and_embeddings(tmp_path):
    from PIL import Image
    from lancedb.embeddings.base import EmbeddingFunction

    db = lancedb.connect(tmp_path / "mv")
    mv_tbl = db.create_table(
        "mv",
        pa.table(
            {
                "id": [1, 2],
                "vector": pa.array(
                    [[[1.0, 0.0], [0.0, 1.0]], [[0.0, 1.0], [1.0, 1.0]]],
                    type=pa.list_(pa.list_(pa.float32(), 2)),
                ),
            }
        ),
    )
    q2d = np.array([[1.0, 0.0], [0.0, 1.0]], dtype=np.float32)
    qfsl = _fsl([[1.0, 0.0], [0.0, 1.0]], pa.float32())
    assert (
        len(mv_tbl.search(q2d).rerank(RRFReranker(), query_string="q").to_arrow()) == 2
    )
    assert (
        len(mv_tbl.search(qfsl).rerank(RRFReranker(), query_string="q").to_arrow()) == 2
    )

    fsl_tbl = db.create_table(
        "fsl", [{"id": 1, "vector": [1.0, 0.0]}, {"id": 2, "vector": [0.0, 1.0]}]
    )
    with pytest.raises(NotImplementedError, match="RRF does not support batched"):
        fsl_tbl.search(q2d).rerank(RRFReranker(), query_string="q").to_arrow()

    try:

        @register("pr4-pil-embed")
        class _PilEmbed(EmbeddingFunction):
            mode: str = "ndarray"

            def ndims(self):
                return 2

            def compute_source_embeddings(self, images, *args, **kwargs):
                return [[1.0, 0.0] for _ in images]

            def compute_query_embeddings(self, query, *args, **kwargs):
                assert isinstance(query, Image.Image)
                if self.mode == "ndarray":
                    return [np.array([1.0, 0.0], dtype=np.float32)]
                if self.mode == "list":
                    return [[1.0, 0.0]]
                return [[[1.0, 0.0], [0.0, 1.0]]]

        img = Image.new("RGB", (2, 2))
        for mode in ("ndarray", "list", "batch"):
            fn = get_registry().get("pr4-pil-embed").create(mode=mode)

            class _ImgModel(LanceModel):
                label: str = fn.SourceField()
                vector: Vector(2) = fn.VectorField()

            itbl = db.create_table(
                f"img_{mode}", [{"label": "a"}, {"label": "b"}], schema=_ImgModel
            )
            assert len(itbl.search(img).limit(1).to_arrow()) == (
                2 if mode == "batch" else 1
            )
    finally:
        get_registry()._functions.pop("pr4-pil-embed", None)

    h_rows = [
        {"id": 1, "text": "alpha", "vector": [1.0, 0.0]},
        {"id": 2, "text": "alpha", "vector": [0.0, 1.0]},
    ]
    htbl = db.create_table("hybrid", h_rows)
    htbl.create_index("text", config=FTS())
    db.create_table("acl", [{"id": 2}])

    vec_pa = pa.array([1.0, 0.0], pa.float32())
    h_query = htbl.search(query_type="hybrid").vector(vec_pa).text("alpha")
    assert len(h_query.limit(2).to_arrow()) == 2
    assert htbl.search(query_type="hybrid").vector(vec_pa).text("alpha").where(
        "id IN (SELECT id FROM acl)"
    ).limit(2).to_arrow()["id"].to_pylist() == [2]
    assert "KNNVectorDistance" in h_query.explain_plan()
    assert "Vector Search Plan:" in h_query.analyze_plan()
    with pytest.raises(ValueError, match="Query vector must not be empty"):
        htbl.search(query_type="hybrid").vector([]).text("alpha").to_arrow()
    with pytest.raises(
        ValueError, match="Vector query must be either a string or a vector"
    ):
        htbl.search(query_type="hybrid").vector(123).text("alpha").to_arrow()

    adb = await lancedb.connect_async(tmp_path / "afts")
    afts_tbl = await adb.create_table("hybrid", h_rows)
    await afts_tbl.create_index("text", config=FTS())
    for batch_q in (q2d, qfsl):
        res = (
            await afts_tbl.query()
            .nearest_to_text("alpha")
            .nearest_to(batch_q)
            .limit(1)
            .to_arrow()
        )
        assert len(res) >= 1


def test_mixed_query_batch_infers_dimension_from_first_vector(mem_db):
    from array import array
    from collections import deque

    import pandas as pd

    table = mem_db.create_table(
        "mixed_vectors",
        pa.table(
            {
                "id": [1, 2],
                "a": pa.array([[1, 0], [0, 1]], pa.list_(pa.float32(), 2)),
                "b": pa.array([[1, 0, 0], [0, 1, 0]], pa.list_(pa.float32(), 3)),
            }
        ),
    )
    # Three queries, each with two components. The batch length is not the dimension.
    values = array("f", [1, 0])
    for first in (
        values,
        memoryview(values),
        deque(values),
        pd.Series(values),
        pd.array(values),
    ):
        result = table.search([first, [0.0, 1.0], [1.0, 0.0]]).limit(1).to_arrow()
        assert result.sort_by("query_index")["id"].to_pylist() == [1, 2, 1]

    with pytest.raises(ValueError, match="Query vector must not be empty"):
        table.search([memoryview(values)[:0], values])


@pytest.mark.asyncio
async def test_query_snapshots_writable_inputs_and_preserves_readonly_zero_copy(
    mem_db, mem_db_async, tmp_path
):
    import array
    import collections
    import contextlib
    import gc
    import sys

    import pandas as pd
    from PIL import Image

    from lancedb.query import _numpy_to_float32
    from lancedb.rerankers import LinearCombinationReranker

    rows = [
        {"id": 1, "text": "alpha", "vector": [1.0, 0.0]},
        {"id": 2, "text": "alpha", "vector": [0.0, 1.0]},
    ]
    tbl = mem_db.create_table("snap_s", rows)
    tbl.create_index("text", config=FTS())
    atbl = await mem_db_async.create_table("snap_a", rows)
    await atbl.create_index("text", config=FTS())

    pa_v1 = pa.array([1.0, 0.0], type=pa.float32())
    pa_v2 = pa.array([0.0, 1.0], type=pa.float32())

    def _query_index_hits(res: pa.Table) -> dict[int, int]:
        hits: dict[int, int] = {}
        for qi, row_id in zip(res["query_index"].to_pylist(), res["id"].to_pylist()):
            hits.setdefault(qi, row_id)
        return hits

    # 1. Sync table.search(buf): 1D writable numeric dtypes
    for dtype in (np.float32, np.float64, np.float16, np.uint8):
        buf = np.array([1, 0], dtype=dtype)
        q1 = tbl.search(buf)
        buf[:] = [0, 1]
        q2 = tbl.search(buf)
        assert q1.limit(1).to_arrow()["id"].to_pylist() == [1]
        assert q2.limit(1).to_arrow()["id"].to_pylist() == [2]
        assert q1.to_query_object().vector == [1.0, 0.0]
        assert q2.to_query_object().vector == [0.0, 1.0]

    # 2D C-contiguous writable float32: (2, 2) and (1, 2)
    buf2 = np.array([[1.0, 0.0], [0.0, 1.0]], dtype=np.float32)
    q2d_1 = tbl.search(buf2)
    buf2[:] = [[0.0, 1.0], [1.0, 0.0]]
    q2d_2 = tbl.search(buf2)
    assert q2d_1.to_query_object().vector == [[1.0, 0.0], [0.0, 1.0]]
    assert q2d_2.to_query_object().vector == [[0.0, 1.0], [1.0, 0.0]]
    assert _query_index_hits(q2d_1.limit(1).to_arrow()) == {0: 1, 1: 2}
    assert _query_index_hits(q2d_2.limit(1).to_arrow()) == {0: 2, 1: 1}

    buf1x2 = np.array([[1.0, 0.0]], dtype=np.float32)
    q1x2_1 = tbl.search(buf1x2)
    buf1x2[:] = [[0.0, 1.0]]
    q1x2_2 = tbl.search(buf1x2)
    assert q1x2_1.to_query_object().vector == [[1.0, 0.0]]
    assert q1x2_1.limit(1).to_arrow()["id"].to_pylist() == [1]
    assert q1x2_2.limit(1).to_arrow()["id"].to_pylist() == [2]

    # Read-only view of writable ndarray base & np.broadcast_to
    base_buf = np.array([1.0, 0.0], dtype=np.float32)
    ro_view = base_buf[:]
    ro_view.setflags(write=False)
    q_ro_view = tbl.search(ro_view)
    q_bcast = tbl.search(np.broadcast_to(base_buf, (1, 2)))
    base_buf[:] = [0.0, 1.0]
    assert q_ro_view.limit(1).to_arrow()["id"].to_pylist() == [1]
    assert q_ro_view.to_query_object().vector == [1.0, 0.0]
    assert q_bcast.limit(1).to_arrow()["id"].to_pylist() == [1]
    assert q_bcast.to_query_object().vector == [[1.0, 0.0]]

    # Read-only view of writable bytearray & read-only memoryview over bytearray
    v1_bytes = np.array([1.0, 0.0], dtype=np.float32).tobytes()
    v2_bytes = np.array([0.0, 1.0], dtype=np.float32).tobytes()
    raw_bytes1 = bytearray(v1_bytes)
    v_bytes = np.frombuffer(raw_bytes1, dtype=np.float32)
    v_bytes.setflags(write=False)
    q_bytes = tbl.search(v_bytes)
    raw_bytes1[:] = v2_bytes
    assert q_bytes.limit(1).to_arrow()["id"].to_pylist() == [1]
    assert q_bytes.to_query_object().vector == [1.0, 0.0]

    raw_bytes2 = bytearray(v1_bytes)
    v_mv_ro = np.frombuffer(memoryview(raw_bytes2).toreadonly(), dtype=np.float32)
    assert not v_mv_ro.flags.writeable  # spellchecker:disable-line
    q_mv_ro = tbl.search(v_mv_ro)
    raw_bytes2[:] = v2_bytes
    assert q_mv_ro.limit(1).to_arrow()["id"].to_pylist() == [1]
    assert q_mv_ro.to_query_object().vector == [1.0, 0.0]

    # Read-only view of array.array("f", ...)
    arr_py = array.array("f", [1.0, 0.0])
    v_arr_py = np.ndarray((2,), dtype=np.float32, buffer=arr_py)
    v_arr_py.setflags(write=False)
    q_arr_py = tbl.search(v_arr_py)
    arr_py[0], arr_py[1] = 0.0, 1.0
    assert q_arr_py.limit(1).to_arrow()["id"].to_pylist() == [1]
    assert q_arr_py.to_query_object().vector == [1.0, 0.0]

    # Read-only view over custom foreign __array_interface__ owner (fails closed)
    foreign_backing = np.array([1.0, 0.0], dtype=np.float32)

    class _ForeignArrayOwner:
        __array_interface__ = {
            "shape": foreign_backing.shape,
            "typestr": foreign_backing.dtype.str,
            "data": (foreign_backing.ctypes.data, True),
            "version": 3,
        }

    foreign_owner = _ForeignArrayOwner()
    v_foreign = np.asarray(foreign_owner)
    v_foreign.setflags(write=False)
    assert v_foreign.base is foreign_owner
    q_foreign = tbl.search(v_foreign)
    foreign_backing[:] = [0.0, 1.0]
    assert q_foreign.limit(1).to_arrow()["id"].to_pylist() == [1]
    assert q_foreign.to_query_object().vector == [1.0, 0.0]

    # PEP 688 __buffer__ returning memoryview(bytearray).toreadonly() (3.12+)
    if sys.version_info >= (3, 12):
        raw_pep688 = bytearray(v1_bytes)

        class _Pep688ReadOnlyBuf:
            def __buffer__(self, flags):
                return memoryview(raw_pep688).toreadonly()

        v_pep688 = np.frombuffer(_Pep688ReadOnlyBuf(), dtype=np.float32)
        assert not v_pep688.flags.writeable  # spellchecker:disable-line
        q_pep688 = tbl.search(v_pep688)
        raw_pep688[:] = v2_bytes
        assert q_pep688.limit(1).to_arrow()["id"].to_pylist() == [1]
        assert q_pep688.to_query_object().vector == [1.0, 0.0]

    # Writable memmap (writable + read-only view) vs read-only memmap (zero-copy)
    mm_path = tmp_path / "vec_mm.bin"
    np.array([1.0, 0.0], dtype=np.float32).tofile(mm_path)
    raw_mmaps = []

    def _run_memmap_checks():
        mm_rw = np.memmap(mm_path, dtype=np.float32, mode="r+", shape=(2,))
        raw_mmaps.append(mm_rw._mmap)
        q_rw = tbl.search(mm_rw)
        mm_rw.setflags(write=False)
        q_rw_ro = tbl.search(mm_rw)
        mm_rw.setflags(write=True)
        mm_rw[:] = [0.0, 1.0]
        mm_rw.flush()
        assert q_rw.limit(1).to_arrow()["id"].to_pylist() == [1]
        assert q_rw.to_query_object().vector == [1.0, 0.0]
        assert q_rw_ro.limit(1).to_arrow()["id"].to_pylist() == [1]
        assert q_rw_ro.to_query_object().vector == [1.0, 0.0]

        mm_ro = np.memmap(mm_path, dtype=np.float32, mode="r", shape=(2,))
        raw_mmaps.append(mm_ro._mmap)
        q_ro = tbl.search(mm_ro)
        arr_mm_ro = q_ro._execution_query_object().vector
        assert arr_mm_ro.buffers()[1].address == mm_ro.ctypes.data
        assert q_ro.limit(1).to_arrow()["id"].to_pylist() == [2]

    mm_failed = False
    try:
        _run_memmap_checks()
    except BaseException:
        mm_failed = True
        raise
    finally:
        gc.collect()
        for raw_mm in raw_mmaps:
            if mm_failed:
                with contextlib.suppress(BufferError):
                    raw_mm.close()
            else:
                raw_mm.close()

    # List[np.ndarray], 1D object array, np.matrix(dtype=object), F-order 2D object
    b1 = np.array([1.0, 0.0], dtype=np.float32)
    b2 = np.array([0.0, 1.0], dtype=np.float32)
    q_list_np = tbl.search([b1, b2])
    b1[:] = [0.0, 1.0]
    b2[:] = [1.0, 0.0]
    assert q_list_np.to_query_object().vector == [[1.0, 0.0], [0.0, 1.0]]
    assert _query_index_hits(q_list_np.limit(1).to_arrow()) == {0: 1, 1: 2}

    ob1 = np.array([1.0, 0.0], dtype=np.float32)
    ob2 = np.array([0.0, 1.0], dtype=np.float32)
    obj_arr = _obj_array(ob1, ob2)
    q_obj_arr = tbl.search(obj_arr)
    ob1[:] = [0.0, 1.0]
    ob2[:] = [1.0, 0.0]
    obj_arr[0] = ob2
    assert q_obj_arr.to_query_object().vector == [[1.0, 0.0], [0.0, 1.0]]
    assert _query_index_hits(q_obj_arr.limit(1).to_arrow()) == {0: 1, 1: 2}

    mat_obj = np.matrix([[1.0, 0.0]], dtype=object)
    q_mat_obj = tbl.search(mat_obj)
    mat_obj[0, 0] = 0.0
    mat_obj[0, 1] = 1.0
    assert q_mat_obj.to_query_object().vector == [[1.0, 0.0]]
    assert q_mat_obj.limit(1).to_arrow()["id"].to_pylist() == [1]

    f_obj = np.asfortranarray(np.array([[1.0, 0.0], [0.25, 0.75]], dtype=object))
    f_f32 = _numpy_to_float32(f_obj)
    assert f_f32.flags.c_contiguous is True
    assert f_f32.tolist() == [[1.0, 0.0], [0.25, 0.75]]
    q_f_obj = tbl.search(f_obj)
    f_obj[0, 0] = 0.0
    f_obj[0, 1] = 1.0
    assert q_f_obj.to_query_object().vector == [[1.0, 0.0], [0.25, 0.75]]

    # Outer List[pa.Array] mutation on table.search(batch) and Query(vector=batch)
    pa_batch = [pa_v1, pa_v2]
    q_pa_batch = tbl.search(pa_batch)
    pa_batch[0] = pa_v2
    pa_batch.clear()
    assert q_pa_batch.to_query_object().vector == [[1.0, 0.0], [0.0, 1.0]]
    assert q_pa_batch._execution_query_object().vector[0] is pa_v1

    pa_batch_q = [pa_v1, pa_v2]
    q_model = Query(vector=pa_batch_q)
    pa_batch_q.clear()
    assert q_model.vector == [pa_v1, pa_v2]
    assert q_model.vector[0] is pa_v1

    # 2. Direct LanceVectorQueryBuilder(table, buf, "vector")
    def _direct_single_cases():
        b_np = np.array([1.0, 0.0], dtype=np.float32)
        yield b_np, lambda: b_np.__setitem__(slice(None), [0.0, 1.0])

        lst = [1.0, 0.0]
        yield lst, lambda: lst.__setitem__(slice(None), [0.0, 1.0])

        b_series = np.array([1.0, 0.0], dtype=np.float32)
        yield (
            pd.Series(b_series, copy=False),
            lambda: b_series.__setitem__(slice(None), [0.0, 1.0]),
        )

        s_str = pd.Series(["1.0", "0.0"])
        yield s_str, lambda: s_str.iloc.__setitem__(slice(None), ["0.0", "1.0"])

        s_bool = pd.Series([True, False])
        yield s_bool, lambda: s_bool.iloc.__setitem__(slice(None), [False, True])

        b_fa = np.array([1.0, 0.0], dtype=np.float32)
        yield (
            pd.arrays.FloatingArray(b_fa, np.zeros(2, dtype=bool), copy=False),
            lambda: b_fa.__setitem__(slice(None), [0.0, 1.0]),
        )

        a_py = array.array("f", [1.0, 0.0])

        def _mut_arr():
            a_py[0], a_py[1] = 0.0, 1.0

        yield a_py, _mut_arr

        b_mv = np.array([1.0, 0.0], dtype=np.float32)
        yield memoryview(b_mv), lambda: b_mv.__setitem__(slice(None), [0.0, 1.0])

        dq = collections.deque([1.0, 0.0])

        def _mut_dq():
            dq[0], dq[1] = 0.0, 1.0

        yield dq, _mut_dq

    for vec_in, mutate in _direct_single_cases():
        q_dir = LanceVectorQueryBuilder(tbl, vec_in, "vector")
        mutate()
        assert q_dir.limit(1).to_arrow()["id"].to_pylist() == [1]
        assert q_dir.to_query_object().vector == [1.0, 0.0]

    def _mixed_batch_cases(*, include_str_bool: bool):
        b_np = np.array([1.0, 0.0], dtype=np.float32)
        yield (
            [pa_v2, b_np],
            [1.0, 0.0],
            lambda: b_np.__setitem__(slice(None), [0.0, 1.0]),
        )

        b_tup = np.array([1.0, 0.0], dtype=np.float32)
        yield (
            (pa_v2, b_tup),
            [1.0, 0.0],
            lambda: b_tup.__setitem__(slice(None), [0.0, 1.0]),
        )

        b_series = np.array([1.0, 0.0], dtype=np.float32)
        yield (
            [pa_v2, pd.Series(b_series, copy=False)],
            [1.0, 0.0],
            lambda: b_series.__setitem__(slice(None), [0.0, 1.0]),
        )

        if include_str_bool:
            s_str = pd.Series(["1.0", "0.0"])
            yield (
                [pa_v2, s_str],
                ["1.0", "0.0"],
                lambda: s_str.iloc.__setitem__(slice(None), ["0.0", "1.0"]),
            )

            s_bool = pd.Series([True, False])
            yield (
                [pa_v2, s_bool],
                [True, False],
                lambda: s_bool.iloc.__setitem__(slice(None), [False, True]),
            )

        b_fa = np.array([1.0, 0.0], dtype=np.float32)
        yield (
            [
                pa_v2,
                pd.arrays.FloatingArray(b_fa, np.zeros(2, dtype=bool), copy=False),
            ],
            [1.0, 0.0],
            lambda: b_fa.__setitem__(slice(None), [0.0, 1.0]),
        )

        a_py = array.array("f", [1.0, 0.0])

        def _mut_arr():
            a_py[0], a_py[1] = 0.0, 1.0

        yield [pa_v2, a_py], [1.0, 0.0], _mut_arr

        b_mv = np.array([1.0, 0.0], dtype=np.float32)
        yield (
            [pa_v2, memoryview(b_mv)],
            [1.0, 0.0],
            lambda: b_mv.__setitem__(slice(None), [0.0, 1.0]),
        )

        dq = collections.deque([1.0, 0.0])

        def _mut_dq():
            dq[0], dq[1] = 0.0, 1.0

        yield [pa_v2, dq], [1.0, 0.0], _mut_dq

    for batch_in, _, mutate in _mixed_batch_cases(include_str_bool=False):
        q_dir_b = LanceVectorQueryBuilder(tbl, batch_in, "vector")
        mutate()
        if isinstance(batch_in, list):
            batch_in.clear()
        assert q_dir_b.to_query_object().vector == [[0.0, 1.0], [1.0, 0.0]]
        assert _query_index_hits(q_dir_b.limit(1).to_arrow()) == {0: 2, 1: 1}

    # Null-bitmap preservation on masked FloatingArray & deque([None, 1.0])
    buf_null = np.array([1.0, 0.0], dtype=np.float32)
    mask_null = np.array([False, True], dtype=bool)
    fa_null = pd.arrays.FloatingArray(buf_null, mask_null, copy=False)
    q_fa_null = LanceVectorQueryBuilder(tbl, fa_null, "vector")
    mask_null[:] = False
    with pytest.raises(ValueError, match="non-null"):
        q_fa_null.to_arrow()

    d_null = collections.deque([None, 1.0])
    q_d_null = LanceVectorQueryBuilder(tbl, d_null, "vector")
    assert q_d_null._query == [None, 1.0]
    d_null[0] = 1.0
    with pytest.raises(ValueError, match="non-null"):
        q_d_null.to_arrow()

    # Top-level nested / leading-None AbcSequence & rejected buffer preservation
    dn1 = np.array([1.0, 0.0], dtype=np.float32)
    dn2 = np.array([0.0, 1.0], dtype=np.float32)
    for bad_dq in (
        collections.deque([dn1, dn2]),
        collections.deque([None, dn1]),
    ):
        q_bad_dq = LanceVectorQueryBuilder(tbl, bad_dq, "vector")
        assert q_bad_dq._query is bad_dq
        with pytest.raises(ValueError):
            q_bad_dq.to_arrow()

    py_buf = pa.py_buffer(b"\x01\x02")
    assert LanceVectorQueryBuilder(tbl, py_buf, "vector")._query is py_buf
    q_bad_pb = LanceVectorQueryBuilder(tbl, [pa_v1, py_buf], "vector")
    assert q_bad_pb._query[1] is py_buf
    with pytest.raises((ValueError, TypeError, NotImplementedError, pa.ArrowException)):
        q_bad_pb.to_arrow()
    q_bad_pb_hyb = tbl.search(query_type="hybrid").vector([pa_v1, py_buf]).text("alpha")
    assert q_bad_pb_hyb._vector[1] is py_buf
    with pytest.raises((ValueError, TypeError, NotImplementedError, pa.ArrowException)):
        q_bad_pb_hyb.to_arrow()

    mv_str = memoryview(np.array(["1.0", "0.0"]))
    q_bad_mvs = LanceVectorQueryBuilder(tbl, mv_str, "vector")
    assert q_bad_mvs._query is mv_str
    with pytest.raises((ValueError, TypeError, NotImplementedError, pa.ArrowException)):
        q_bad_mvs.to_arrow()

    # Lazy error timing for invalid memoryviews (2D, complex, released)
    mv_2d = memoryview(np.array([[1.0, 0.0]], dtype=np.float32))
    mv_complex = memoryview(np.array([1.0 + 0.0j, 0.0 + 0.0j], dtype=np.complex64))
    mv_released = memoryview(np.array([1.0, 0.0], dtype=np.float32))
    mv_released.release()
    for bad_mv in (mv_2d, mv_complex, mv_released):
        q_bad_dir = LanceVectorQueryBuilder(tbl, bad_mv, "vector")
        assert q_bad_dir._query is bad_mv
        with pytest.raises(
            (ValueError, TypeError, NotImplementedError, pa.ArrowException)
        ):
            q_bad_dir.to_arrow()
        q_bad_hyb = (
            tbl.search(query_type="hybrid").vector([pa_v1, bad_mv]).text("alpha")
        )
        with pytest.raises(
            (ValueError, TypeError, NotImplementedError, pa.ArrowException)
        ):
            q_bad_hyb.to_arrow()

    # Single-copy assertion on direct LanceVectorQueryBuilder
    buf_sc = np.array([1.0, 0.0], dtype=np.float32)
    q_sc = LanceVectorQueryBuilder(tbl, buf_sc, "vector")
    assert q_sc._query.flags.writeable is False  # spellchecker:disable-line
    assert (
        q_sc._execution_query_object().vector.buffers()[1].address
        == q_sc._query.ctypes.data
    )

    # Pillow image preservation (RGB and single-band L / F)
    for mode in ("RGB", "L", "F"):
        img = Image.new(mode, (2, 2))
        assert LanceVectorQueryBuilder(tbl, img, "vector")._query is img

    # 3. Sync hybrid query builder: single-vector & invalid lazy error timing
    lin_reranker = LinearCombinationReranker(weight=0.7)

    def _hybrid_single_cases():
        b1 = np.array([1.0, 0.0], dtype=np.float32)
        yield b1, lambda: b1.__setitem__(slice(None), [0.0, 1.0])

        lst = [1.0, 0.0]
        yield lst, lambda: lst.__setitem__(slice(None), [0.0, 1.0])

        b_in_list = np.array([1.0, 0.0], dtype=np.float32)
        yield [b_in_list], lambda: b_in_list.__setitem__(slice(None), [0.0, 1.0])

        b_in_obj = np.array([1.0, 0.0], dtype=np.float32)
        yield (
            _obj_array(b_in_obj),
            lambda: b_in_obj.__setitem__(slice(None), [0.0, 1.0]),
        )

    for vec_in, mutate in _hybrid_single_cases():
        hq1 = (
            tbl.search(query_type="hybrid")
            .vector(vec_in)
            .text("alpha")
            .rerank(lin_reranker)
        )
        mutate()
        hq2 = (
            tbl.search(query_type="hybrid")
            .vector(vec_in)
            .text("alpha")
            .rerank(lin_reranker)
        )
        assert hq1.limit(1).to_arrow()["id"].to_pylist() == [1]
        assert hq2.limit(1).to_arrow()["id"].to_pylist() == [2]

    for bad_vec in (123, [], pd.Series(["a", "b"])):
        hq_bad = tbl.search(query_type="hybrid").vector(bad_vec).text("alpha")
        with pytest.raises(ValueError):
            hq_bad.to_arrow()

    # Sync hybrid mixed-batch cases: uncast snapshot, normalized arrow, and E2E
    class _RecordingHybridReranker(Reranker):
        def __init__(self):
            super().__init__()
            self.vector_results_list: list[pa.Table] = []

        def rerank_hybrid(
            self,
            query: str,
            vector_results: pa.Table,
            fts_results: pa.Table,
        ) -> pa.Table:
            self.vector_results_list.append(vector_results)
            return vector_results.append_column(
                "_relevance_score",
                pa.array([1.0] * len(vector_results), type=pa.float32()),
            )

    def _to_pyvals(v):
        if isinstance(v, pa.Array):
            return v.to_pylist()
        if isinstance(v, np.ndarray):
            return v.tolist()
        return list(v)

    for batch_in, expected_uncast, mutate in _mixed_batch_cases(include_str_bool=True):
        rec = _RecordingHybridReranker()
        hq = (
            tbl.search(query_type="hybrid")
            .vector(batch_in)
            .text("alpha")
            .limit(1)
            .rerank(rec)
        )
        mutate()
        if isinstance(batch_in, list):
            batch_in.clear()
        assert _to_pyvals(hq._vector[1]) == expected_uncast
        hq._create_query_builders()
        assert hq._vector_query._execution_query_object().vector[1].to_pylist() == [
            1.0,
            0.0,
        ]
        hq.to_arrow()
        # The reranker runs once per query vector; the second is the snapshot.
        assert len(rec.vector_results_list) == 2
        assert rec.vector_results_list[1]["id"].to_pylist()[0] == 1

    # 4. Async vector_search & hybrid nearest_to_text().nearest_to()
    def _async_1d_cases():
        b_np = np.array([1.0, 0.0], dtype=np.float32)
        yield b_np, lambda: b_np.__setitem__(slice(None), [0.0, 1.0])

        b_series = np.array([1.0, 0.0], dtype=np.float32)
        yield (
            pd.Series(b_series, copy=False),
            lambda: b_series.__setitem__(slice(None), [0.0, 1.0]),
        )

        b_fa = np.array([1.0, 0.0], dtype=np.float32)
        yield (
            pd.arrays.FloatingArray(b_fa, np.zeros(2, dtype=bool), copy=False),
            lambda: b_fa.__setitem__(slice(None), [0.0, 1.0]),
        )

    for vec_in, mutate in _async_1d_cases():
        aq1 = atbl.vector_search(vec_in)
        ah1 = (
            atbl.query()
            .nearest_to_text("alpha")
            .nearest_to(vec_in)
            .rerank(lin_reranker)
        )
        mutate()
        aq2 = atbl.vector_search(vec_in)
        ah2 = (
            atbl.query()
            .nearest_to_text("alpha")
            .nearest_to(vec_in)
            .rerank(lin_reranker)
        )
        assert (await aq1.limit(1).to_arrow())["id"].to_pylist() == [1]
        assert (await aq2.limit(1).to_arrow())["id"].to_pylist() == [2]
        assert (await ah1.limit(1).to_arrow())["id"].to_pylist() == [1]
        assert (await ah2.limit(1).to_arrow())["id"].to_pylist() == [2]

    abuf_2d = np.array([[1.0, 0.0], [0.0, 1.0]], dtype=np.float32)
    aq2d_1 = atbl.vector_search(abuf_2d)
    abuf_2d[:] = [[0.0, 1.0], [1.0, 0.0]]
    aq2d_2 = atbl.vector_search(abuf_2d)
    assert _query_index_hits(await aq2d_1.limit(1).to_arrow()) == {0: 1, 1: 2}
    assert _query_index_hits(await aq2d_2.limit(1).to_arrow()) == {0: 2, 1: 1}

    abuf_1x2 = np.array([[1.0, 0.0]], dtype=np.float32)
    ah2d_1 = (
        atbl.query().nearest_to_text("alpha").nearest_to(abuf_1x2).rerank(lin_reranker)
    )
    abuf_1x2[:] = [[0.0, 1.0]]
    ah2d_2 = (
        atbl.query().nearest_to_text("alpha").nearest_to(abuf_1x2).rerank(lin_reranker)
    )
    assert (await ah2d_1.limit(1).to_arrow())["id"].to_pylist() == [1]
    assert (await ah2d_2.limit(1).to_arrow())["id"].to_pylist() == [2]

    # 5. Zero-copy verification for immutable inputs (incl. np.matrix)
    ro_1d = np.array([1.0, 0.0], dtype=np.float32)
    ro_1d.setflags(write=False)
    ro_2d = np.array([[1.0, 0.0], [0.0, 1.0]], dtype=np.float32)
    ro_2d.setflags(write=False)
    pa_np_ro = pa_v1.to_numpy()
    pb_np_ro = np.frombuffer(pa.py_buffer(v1_bytes), dtype=np.float32)

    assert (
        tbl.search(ro_1d)._execution_query_object().vector.buffers()[1].address
        == ro_1d.ctypes.data
    )
    assert (
        tbl.search(ro_2d)._execution_query_object().vector.values.buffers()[1].address
        == ro_2d.ctypes.data
    )
    assert (
        tbl.search(pa_np_ro)._execution_query_object().vector.buffers()[1].address
        == pa_np_ro.ctypes.data
    )
    assert (
        tbl.search(pb_np_ro)._execution_query_object().vector.buffers()[1].address
        == pb_np_ro.ctypes.data
    )

    mat_base = np.array([[1.0, 0.0]], dtype=np.float32)
    mat_base.setflags(write=False)
    m_ro = np.matrix(mat_base, copy=False)
    arr_m_ro = tbl.search(m_ro)._execution_query_object().vector
    assert isinstance(arr_m_ro, pa.FixedSizeListArray)
    assert arr_m_ro.values.buffers()[1].address == m_ro.ctypes.data
    assert tbl.search(m_ro).limit(1).to_arrow()["id"].to_pylist() == [1]

    m_indirect = np.matrix([[1.0, 0.0]], dtype=np.float32)
    m_indirect.setflags(write=False)
    q_m_ind = tbl.search(m_indirect)
    arr_m_ind = q_m_ind._execution_query_object().vector
    assert isinstance(arr_m_ind, pa.FixedSizeListArray)
    assert arr_m_ind.values.buffers()[1].address != m_indirect.ctypes.data
    m_indirect.base[:] = [[0.0, 1.0]]
    assert q_m_ind.limit(1).to_arrow()["id"].to_pylist() == [1]


@pytest.mark.asyncio
async def test_masked_array_query_vectors_rejected_and_unmasked_snapshotted(tmp_path):
    """MaskedArray components must be rejected as non-null across all query paths,
    while unmasked MaskedArray inputs snapshot cleanly and keep immutable zero-copy."""
    from pydantic import ValidationError

    from lancedb.query import LanceVectorQueryBuilder, _query_vector_to_arrow

    db = lancedb.connect(tmp_path)
    data = [
        {"id": 1, "text": "alpha", "vector": [1.0, 0.0]},
        {"id": 2, "text": "beta", "vector": [0.0, 1.0]},
    ]
    tbl = db.create_table("vectors", data)
    tbl.create_fts_index("text")

    adb = await lancedb.connect_async(tmp_path)
    atbl = await adb.open_table("vectors")

    def _ro_masked(values, mask, dtype=np.float32):
        raw = np.array(values, dtype=dtype)
        raw.setflags(write=False)
        mask_arr = np.array(mask, dtype=bool)
        mask_arr.setflags(write=False)
        out = np.ma.MaskedArray(raw, mask=mask_arr, copy=False)
        out.setflags(write=False)
        return out

    obj_nested = np.empty(2, dtype=object)
    obj_nested[0] = np.array([1.0, 0.0], dtype=np.float32)
    obj_nested[1] = np.array([0.0, 1.0], dtype=np.float32)

    masked_cases = [
        np.ma.array([1.0, 0.0], dtype=np.float32, mask=[True, False]),
        np.ma.array([1.0, 0.0], dtype=np.float64, mask=[True, False]),
        np.ma.array([1.0, 0.0], dtype=np.float16, mask=[True, False]),
        np.ma.array([1, 0], dtype=np.int32, mask=[True, False]),
        np.ma.array([True, False], dtype=bool, mask=[True, False]),
        np.ma.array(["1.0", "0.0"], mask=[True, False]),
        np.ma.array([1.0, 0.0], dtype=object, mask=[True, False]),
        np.ma.array([1.0, 0.0], dtype=object, mask=[False, True]),
        np.ma.array([1.0, 0.0], dtype=np.float32, mask=True),
        _ro_masked([1.0, 0.0], [True, False]),
        np.ma.array(
            [[1.0, 0.0], [0.0, 1.0]],
            dtype=np.float32,
            mask=[[True, False], [False, False]],
        ),
        _ro_masked([[1.0, 0.0], [0.0, 1.0]], [[True, False], [False, False]]),
        np.ma.array(
            [[1.0, 0.0], [0.0, 1.0]],
            dtype=np.float32,
            mask=[[True, False], [False, False]],
        ).T,
        np.ma.array(
            [[1.0, 0.0], [0.0, 1.0]],
            dtype=object,
            mask=[[False, True], [False, False]],
        ),
        np.array([1.0, np.ma.masked], dtype=object),
        np.ma.array([[1.0, np.ma.masked], [0.0, 1.0]], dtype=object),
        np.ma.array(obj_nested, mask=[True, False]),
        [
            np.ma.array([1.0, 0.0], dtype=np.float32, mask=[True, False]),
            np.array([0.0, 1.0], dtype=np.float32),
        ],
    ]

    for vec in masked_cases:
        with pytest.raises(ValueError, match="non-null"):
            _query_vector_to_arrow(vec, reject_empty=True)
        with pytest.raises(ValueError, match="non-null"):
            tbl.search(vec).limit(1).to_arrow()
        with pytest.raises(ValueError, match="non-null"):
            atbl.vector_search(vec)
        with pytest.raises(ValueError, match="non-null"):
            atbl.query().nearest_to(vec)
        with pytest.raises(ValueError, match="non-null"):
            atbl.query().nearest_to_text("alpha").nearest_to(vec)

    # Direct builder & hybrid snapshot the mask lazily: unmasking afterward still fails
    for vec in (
        np.ma.array([1.0, 0.0], dtype=np.float32, mask=[True, False]),
        np.ma.array(
            [[1.0, 0.0], [0.0, 1.0]],
            dtype=np.float32,
            mask=[[True, False], [False, False]],
        ),
    ):
        q_direct = LanceVectorQueryBuilder(tbl, vec, "vector")
        q_hybrid = tbl.search(query_type="hybrid").vector(vec).text("alpha")
        vec.mask[...] = False
        vec.data[...] = 0.0
        with pytest.raises(ValueError, match="non-null"):
            q_direct.limit(1).to_arrow()
        with pytest.raises(ValidationError):
            q_direct.to_query_object()
        with pytest.raises(ValueError, match="non-null"):
            q_hybrid.limit(1).to_arrow()

    # Unmasked MaskedArray snapshots cleanly and resists later mask/data mutation
    for mask_init in (np.ma.nomask, [False, False]):
        unmasked = np.ma.array([1.0, 0.0], dtype=np.float32, mask=mask_init)
        q_sync = tbl.search(unmasked)
        q_direct = LanceVectorQueryBuilder(tbl, unmasked, "vector")
        q_hyb = tbl.search(query_type="hybrid").vector(unmasked).text("alpha")
        q_async = atbl.vector_search(unmasked)
        unmasked.mask = [True, False]
        unmasked.data[:] = [0.0, 1.0]
        assert q_sync.limit(1).to_arrow()["id"].to_pylist() == [1]
        assert q_direct.limit(1).to_arrow()["id"].to_pylist() == [1]
        assert q_hyb.limit(1).to_arrow()["id"].to_pylist() == [1]
        assert (await q_async.limit(1).to_arrow())["id"].to_pylist() == [1]

    # Unmasked MaskedArray with immutable data stays zero-copy and mask-mutation safe
    ro_data = np.array([1.0, 0.0], dtype=np.float32)
    ro_data.setflags(write=False)
    ro_unmasked = np.ma.MaskedArray(ro_data, mask=[False, False], copy=False)
    q_ro_unmasked = tbl.search(ro_unmasked)
    q_ro_lazy = LanceVectorQueryBuilder(tbl, ro_unmasked, "vector")
    arr_ro_unmasked = q_ro_unmasked._execution_query_object().vector
    arr_ro_lazy = q_ro_lazy._execution_query_object().vector
    assert arr_ro_unmasked.buffers()[1].address == ro_data.ctypes.data
    assert arr_ro_lazy.buffers()[1].address == ro_data.ctypes.data
    ro_unmasked.mask[0] = True
    assert q_ro_unmasked.limit(1).to_arrow()["id"].to_pylist() == [1]
    assert q_ro_lazy.limit(1).to_arrow()["id"].to_pylist() == [1]

    # Empty, 3D, and complex MaskedArrays keep their existing validation errors
    with pytest.raises(ValueError, match="must not be empty"):
        tbl.search(np.ma.array([], dtype=np.float32, mask=[]))
    with pytest.raises(ValueError, match="1D or 2D"):
        _query_vector_to_arrow(
            np.ma.array([[[1.0, 0.0]]], dtype=np.float32, mask=[[[True, False]]])
        )
    with pytest.raises(ValueError, match="Unsupported query vector dtype"):
        _query_vector_to_arrow(
            np.ma.array([1.0 + 2.0j, 0.0 + 0.0j], mask=[True, False])
        )


@pytest.mark.asyncio
async def test_scan_memory_bounds_validation_and_query_roundtrip(tmp_path):
    from pydantic import ValidationError

    db = lancedb.connect(tmp_path / "sync")
    tbl = db.create_table(
        "items",
        [
            {"id": 0, "vector": [1.0, 0.0], "text": "alpha dog"},
            {"id": 1, "vector": [0.0, 1.0], "text": "beta cat"},
        ],
    )
    adb = await lancedb.connect_async(tmp_path / "async")
    atbl = await adb.create_table(
        "items",
        [
            {"id": 0, "vector": [1.0, 0.0], "text": "alpha dog"},
            {"id": 1, "vector": [0.0, 1.0], "text": "beta cat"},
        ],
    )

    setters = (
        "io_buffer_size",
        "batch_readahead",
        "fragment_readahead",
        "batch_size_bytes",
    )
    builders = [
        tbl.search(),
        tbl.search([1.0, 0.0]),
        tbl.search("alpha", query_type="fts"),
        tbl.search(query_type="hybrid").vector([1.0, 0.0]).text("alpha"),
        tbl.take_offsets([0]),
        atbl.query(),
        atbl.query().nearest_to([1.0, 0.0]),
        atbl.query().nearest_to_text("alpha"),
        atbl.query().nearest_to([1.0, 0.0]).nearest_to_text("alpha"),
        atbl.take_offsets([0]),
    ]

    for builder in builders:
        for setter in setters:
            fn = getattr(builder, setter)
            for bad_type in (True, False, 1.5, "1024"):
                with pytest.raises(TypeError):
                    fn(bad_type)
            for non_pos in (0, -1):
                with pytest.raises(ValueError):
                    fn(non_pos)
            with pytest.raises(OverflowError):
                fn(1 << 64)
            # Positive value and None reset both succeed and return self.
            assert fn(4) is builder
            assert fn(None) is builder

    # Pydantic Query model enforces the same validation rules.
    for field in setters:
        with pytest.raises(ValidationError):
            Query(**{field: 0})
        with pytest.raises(ValidationError):
            Query(**{field: -1})
        with pytest.raises(ValidationError):
            Query(**{field: True})
        with pytest.raises(ValidationError):
            Query(**{field: 1 << 64})

    # Round-trip to_query_object() and async builder transitions preserve bounds.
    q_sync = (
        tbl.search()
        .io_buffer_size(1024 * 1024)
        .batch_readahead(2)
        .fragment_readahead(1)
        .batch_size_bytes(8192)
        .to_query_object()
    )
    assert q_sync.io_buffer_size == 1024 * 1024
    assert q_sync.batch_readahead == 2
    assert q_sync.fragment_readahead == 1
    assert q_sync.batch_size_bytes == 8192

    q_async_vec = (
        atbl.query()
        .io_buffer_size(2 * 1024 * 1024)
        .batch_readahead(3)
        .fragment_readahead(2)
        .batch_size_bytes(16384)
        .nearest_to([1.0, 0.0])
        .to_query_object()
    )
    assert q_async_vec.io_buffer_size == 2 * 1024 * 1024
    assert q_async_vec.batch_readahead == 3
    assert q_async_vec.fragment_readahead == 2
    assert q_async_vec.batch_size_bytes == 16384

    q_take = (
        tbl.take_offsets([0])
        .io_buffer_size(512 * 1024)
        .batch_readahead(1)
        .fragment_readahead(1)
        .batch_size_bytes(4096)
        .to_query_object()
    )
    assert q_take.io_buffer_size == 512 * 1024
    assert q_take.batch_readahead == 1
    assert q_take.fragment_readahead == 1
    assert q_take.batch_size_bytes == 4096


@pytest.mark.asyncio
async def test_scan_memory_bounds_terminals_and_parity_oracle(tmp_path):
    db = lancedb.connect(tmp_path / "db")
    # Distinct distances & FTS scores across 3 fragments for deterministic ranking.
    rows = [
        {
            "id": i,
            "vector": [float(i), 0.0],
            "text": ("robot " * ((i % 5) + 1)) + f"doc_{i}",
            "payload": b"x" * 256,
        }
        for i in range(60)
    ]
    tbl = db.create_table("main", rows[:20])
    tbl.add(rows[20:40])
    tbl.create_fts_index("text")
    # Add an unindexed third fragment so FTS scans unindexed data too.
    tbl.add(rows[40:60])

    ref = db.create_table("ref", [{"id": i} for i in range(0, 60, 2)])
    assert ref.count_rows() == 30

    adb = await lancedb.connect_async(tmp_path / "db")
    atbl = await adb.open_table("main")

    def apply_bounds(q):
        return (
            q.io_buffer_size(1024 * 1024)
            .batch_readahead(1)
            .fragment_readahead(1)
            .batch_size_bytes(4096)
        )

    # 1. Plain scan: exact order for scan_in_order=True, multiset for False.
    expected_ordered = (
        tbl.search().scan_in_order(True).select(["id", "text"]).to_arrow().to_pylist()
    )
    bounded_ordered = (
        apply_bounds(tbl.search().scan_in_order(True).select(["id", "text"]))
        .to_arrow()
        .to_pylist()
    )
    assert bounded_ordered == expected_ordered

    bounded_unordered = (
        apply_bounds(tbl.search().scan_in_order(False).select(["id", "text"]))
        .to_batches(batch_size=0)
        .read_all()
        .to_pylist()
    )
    assert sorted(bounded_unordered, key=lambda r: r["id"]) == sorted(
        expected_ordered, key=lambda r: r["id"]
    )

    # Default batch_size (1024-row cap) still honored on to_batches() when unspecified.
    batches_default = list(apply_bounds(tbl.search().select(["id"])).to_batches())
    assert sum(b.num_rows for b in batches_default) == 60
    assert all(b.num_rows <= 1024 for b in batches_default)

    # to_pandas, to_result, explain_plan, analyze_plan all succeed.
    df = apply_bounds(tbl.search().scan_in_order(True).select(["id"])).to_pandas()
    assert df["id"].tolist() == list(range(60))
    with apply_bounds(tbl.search().limit(10).select(["id"])).to_result(
        track_total_hits=True
    ) as res:
        res_rows = sum(b.num_rows for b in res.batches)
        assert res_rows == 10
        assert res.metadata().total_hits.value == 60
    assert apply_bounds(tbl.search().select(["id"])).explain_plan()
    assert apply_bounds(tbl.search().select(["id"])).analyze_plan()

    # 2. Vector search: exact order for ordered_results=True, multiset for False.
    vec_expected = (
        tbl.search([0.1, 0.0]).limit(10).select(["id"]).to_arrow()["id"].to_pylist()
    )
    vec_bounded = (
        apply_bounds(tbl.search([0.1, 0.0]).limit(10).select(["id"]))
        .to_arrow()["id"]
        .to_pylist()
    )
    assert vec_bounded == vec_expected
    vec_unordered = (
        apply_bounds(
            tbl.search([0.1, 0.0]).ordered_results(False).limit(10).select(["id"])
        )
        .to_arrow()["id"]
        .to_pylist()
    )
    assert sorted(vec_unordered) == sorted(vec_expected)

    # 3. FTS search + count_rows (covering unindexed fragment too).
    fts_expected = (
        tbl.search("robot", query_type="fts")
        .limit(10)
        .select(["id"])
        .to_arrow()["id"]
        .to_pylist()
    )
    fts_bounded = (
        apply_bounds(tbl.search("robot", query_type="fts").limit(10).select(["id"]))
        .to_arrow()["id"]
        .to_pylist()
    )
    assert fts_bounded == fts_expected
    assert (
        apply_bounds(tbl.search("robot", query_type="fts")).count_rows()
        == tbl.search("robot", query_type="fts").count_rows()
        == 60
    )

    # 4. Hybrid search (sync + async).
    hyb_expected = (
        tbl.search(query_type="hybrid")
        .vector([0.1, 0.0])
        .text("robot")
        .limit(10)
        .select(["id"])
        .to_arrow()["id"]
        .to_pylist()
    )
    hyb_bounded = (
        apply_bounds(
            tbl.search(query_type="hybrid")
            .vector([0.1, 0.0])
            .text("robot")
            .limit(10)
            .select(["id"])
        )
        .to_arrow()["id"]
        .to_pylist()
    )
    assert hyb_bounded == hyb_expected
    assert apply_bounds(
        tbl.search(query_type="hybrid").vector([0.1, 0.0]).text("robot").limit(5)
    ).explain_plan()
    assert apply_bounds(
        tbl.search(query_type="hybrid").vector([0.1, 0.0]).text("robot").limit(5)
    ).analyze_plan()

    ahyb_bounded = (
        await apply_bounds(
            atbl.query()
            .nearest_to([0.1, 0.0])
            .nearest_to_text("robot")
            .limit(10)
            .select(["id"])
        ).to_arrow()
    )["id"].to_pylist()
    assert ahyb_bounded == hyb_expected

    # 5. Take queries: preserve_order=True exact element order (with duplicate offset).
    take_offsets = [45, 2, 45, 19]
    take_expected = (
        tbl.take_offsets(take_offsets, preserve_order=True)
        .select(["id"])
        .to_arrow()["id"]
        .to_pylist()
    )
    take_bounded = (
        apply_bounds(tbl.take_offsets(take_offsets, preserve_order=True).select(["id"]))
        .to_arrow()["id"]
        .to_pylist()
    )
    assert take_bounded == take_expected == [45, 2, 45, 19]

    atake_bounded = (
        await apply_bounds(
            atbl.take_offsets(take_offsets, preserve_order=True).select(["id"])
        ).to_arrow()
    )["id"].to_pylist()
    assert atake_bounded == [45, 2, 45, 19]

    # 6. SQL cross-table subquery filter (sync + async).
    subq_expected = sorted(
        tbl.search()
        .where("id IN (SELECT id FROM ref)")
        .select(["id"])
        .to_arrow()["id"]
        .to_pylist()
    )
    subq_bounded = sorted(
        apply_bounds(tbl.search().where("id IN (SELECT id FROM ref)").select(["id"]))
        .to_arrow()["id"]
        .to_pylist()
    )
    assert subq_bounded == subq_expected == list(range(0, 60, 2))
    asubq_bounded = sorted(
        (
            await apply_bounds(
                atbl.query().where("id IN (SELECT id FROM ref)").select(["id"])
            ).to_arrow()
        )["id"].to_pylist()
    )
    assert asubq_bounded == subq_expected


@pytest.mark.asyncio
async def test_scan_memory_bounds_pandas_scanner_path_and_rte_guard(
    tmp_path, monkeypatch
):
    from lancedb._lancedb import RTEWriteSpec

    pytest.importorskip("lance")
    db = lancedb.connect(tmp_path / "blob_db")
    data = _blob_query_data()
    table = db.create_table(
        "blob_bounds",
        data.slice(0, 2),
        storage_options=LEGACY_BLOB_STORAGE_OPTIONS,
    )
    table.add(data.slice(2, 2))

    query = (
        table.search()
        .select(["id", "blob"])
        .io_buffer_size(1024 * 1024)
        .batch_readahead(1)
        .fragment_readahead(1)
        .batch_size_bytes(4096)
    )

    dataset = table.to_lance()
    dataset_cls = type(dataset)
    real_scanner = dataset_cls.scanner
    captured = {}

    def capture_scanner(self, **kwargs):
        captured.update(kwargs)
        return real_scanner(self, **kwargs)

    monkeypatch.setattr(dataset_cls, "scanner", capture_scanner)
    df = query.to_pandas(blob_mode="descriptions", flatten=True)
    assert sorted(df["id"].tolist()) == [1, 2, 3, 4]
    assert captured["io_buffer_size"] == 1024 * 1024
    assert captured["batch_readahead"] == 1
    assert captured["fragment_readahead"] == 1
    assert captured["batch_size_bytes"] == 4096

    # RTE rejection (auto-routed, explicit use_rte(True), and blob to_pandas fallback)
    # plus use_rte(False) base-table escape hatch.
    rte_schema = pa.schema(
        [
            pa.field("id", data.schema.field("id").type, nullable=False),
            data.schema.field("blob"),
        ]
    )
    rte_data = pa.table(
        {"id": data.column("id").slice(0, 2), "blob": data.column("blob").slice(0, 2)},
        schema=rte_schema,
    )
    rte_tbl = db.create_table(
        "rte_bounds",
        rte_data,
        storage_options=LEGACY_BLOB_STORAGE_OPTIONS,
    )
    rte_tbl.set_unenforced_primary_key(["id"])
    rte_tbl.enable_rte(RTEWriteSpec.unsharded())

    with pytest.raises(NotImplementedError, match="use_rte"):
        rte_tbl.search().io_buffer_size(1024 * 1024).to_arrow()
    with pytest.raises(NotImplementedError, match="use_rte"):
        rte_tbl.search().use_rte(True).batch_readahead(1).to_batches()
    with pytest.raises(NotImplementedError, match="use_rte"):
        rte_tbl.search().select(["id", "blob"]).fragment_readahead(1).to_pandas(
            blob_mode="descriptions", flatten=True
        )
    # Opting into base-table scan via use_rte(False) succeeds.
    assert sorted(
        rte_tbl.search()
        .use_rte(False)
        .io_buffer_size(1024 * 1024)
        .batch_readahead(1)
        .fragment_readahead(1)
        .batch_size_bytes(4096)
        .select(["id"])
        .to_arrow()["id"]
        .to_pylist()
    ) == [1, 2]

    # Async RTE blob to_pandas fallback also enforces the same guard.
    adb = await lancedb.connect_async(tmp_path / "blob_db")
    arte_tbl = await adb.open_table("rte_bounds")
    with pytest.raises(NotImplementedError, match="use_rte"):
        await (
            arte_tbl.query()
            .select(["id", "blob"])
            .io_buffer_size(1024 * 1024)
            .to_pandas(blob_mode="descriptions", flatten=True)
        )
    assert sorted(
        (
            await arte_tbl.query()
            .use_rte(False)
            .io_buffer_size(1024 * 1024)
            .select(["id"])
            .to_arrow()
        )["id"].to_pylist()
    ) == [1, 2]

    # Snapshot-consistency check: if another writer enables RTE right before
    # to_lance() opens the newer snapshot, to_pandas() must reject based on the
    # exact opened dataset.version instead of a stale pre-open check.
    race_db = lancedb.connect(
        tmp_path / "blob_db", read_consistency_interval=timedelta(0)
    )
    race_tbl = race_db.create_table(
        "rte_race_bounds",
        rte_data,
        storage_options=LEGACY_BLOB_STORAGE_OPTIONS,
    )
    race_tbl.set_unenforced_primary_key(["id"])
    orig_to_lance = race_tbl.to_lance

    def enable_rte_then_open(**kwargs):
        writer_handle = race_db.open_table("rte_race_bounds")
        writer_handle.enable_rte(RTEWriteSpec.unsharded())
        return orig_to_lance(**kwargs)

    monkeypatch.setattr(race_tbl, "to_lance", enable_rte_then_open)
    with pytest.raises(NotImplementedError, match="use_rte"):
        race_tbl.search().select(["id", "blob"]).io_buffer_size(1024 * 1024).to_pandas(
            blob_mode="descriptions", flatten=True
        )


def test_scan_memory_bounds_oversized_single_row_forward_progress(tmp_path):
    db = lancedb.connect(tmp_path / "oversized_db")
    schema = pa.schema(
        [pa.field("id", pa.int64()), pa.field("payload", pa.large_binary())]
    )
    small = b"s" * 128
    oversized = b"L" * (256 * 1024)
    tbl = db.create_table(
        "oversized",
        pa.table(
            {"id": [1, 2, 3], "payload": [small, oversized, small]}, schema=schema
        ),
    )
    reader = (
        tbl.search()
        .scan_in_order(True)
        .io_buffer_size(1024 * 1024)
        .batch_readahead(1)
        .fragment_readahead(1)
        .batch_size_bytes(32 * 1024)
        .to_batches(batch_size=0)
    )
    out = reader.read_all()
    assert out["id"].to_pylist() == [1, 2, 3]
    assert [len(v) for v in out["payload"].to_pylist()] == [128, 256 * 1024, 128]


@pytest.mark.parametrize("storage_version", ["legacy", "2.0"])
def test_scan_memory_bounds_v1_multifragment_and_v20_safe_degradation(
    tmp_path, storage_version
):
    lance = pytest.importorskip("lance")
    data = pa.table({"id": list(range(30)), "payload": [b"a" * 512] * 30})
    ds_path = tmp_path / f"v_{storage_version}.lance"
    lance.write_dataset(
        data,
        ds_path,
        data_storage_version=storage_version,
        max_rows_per_file=10,
    )
    db = lancedb.connect(tmp_path)
    tbl = db.open_table(f"v_{storage_version}")

    # Must complete cleanly to EOF without hanging on V1 or failing on V2.0.
    reader = (
        tbl.search()
        .io_buffer_size(1024 * 1024)
        .batch_readahead(1)
        .fragment_readahead(1)
        .batch_size_bytes(2048)
        .to_batches(batch_size=0)
    )
    out = reader.read_all()
    assert sorted(out["id"].to_pylist()) == list(range(30))


def _plan_uses_scalar_index(plan: str) -> bool:
    return "ScalarIndexQuery" in plan or "MaterializeIndex" in plan


def _scalar_index_test_data() -> pa.Table:
    return pa.table(
        {
            "id": pa.array(range(1000), pa.int32()),
            "vector": pa.FixedSizeListArray.from_arrays(
                pa.array(
                    [value for i in range(1000) for value in (float(i), 1.0)],
                    pa.float32(),
                ),
                2,
            ),
        }
    )


SCALAR_INDEX_FILTER = "id >= 100 AND id < 150"


def test_use_scalar_index_false_scans_filter(tmp_db):
    table = tmp_db.create_table("use_scalar_index", _scalar_index_test_data())
    table.create_index("id", config=BTree())

    default_plan = table.search().where(SCALAR_INDEX_FILTER).explain_plan(verbose=True)
    assert _plan_uses_scalar_index(default_plan), default_plan
    scan_plan = (
        table.search()
        .where(SCALAR_INDEX_FILTER)
        .use_scalar_index(False)
        .explain_plan(verbose=True)
    )
    assert not _plan_uses_scalar_index(scan_plan), scan_plan

    def ids(query):
        return sorted(query.select(["id"]).to_arrow()["id"].to_pylist())

    expected = list(range(100, 150))
    assert ids(table.search().where(SCALAR_INDEX_FILTER)) == expected
    assert (
        ids(table.search().where(SCALAR_INDEX_FILTER).use_scalar_index(False))
        == expected
    )
    assert (
        ids(table.search().where(SCALAR_INDEX_FILTER).use_scalar_index(True))
        == expected
    )

    def vector_query():
        return table.search([120.0, 1.0]).where(SCALAR_INDEX_FILTER).limit(5)

    default_vector_plan = vector_query().explain_plan(verbose=True)
    assert _plan_uses_scalar_index(default_vector_plan), default_vector_plan
    vector_plan = vector_query().use_scalar_index(False).explain_plan(verbose=True)
    assert not _plan_uses_scalar_index(vector_plan), vector_plan
    assert ids(vector_query()) == [118, 119, 120, 121, 122]
    assert ids(vector_query().use_scalar_index(False)) == ids(vector_query())

    query = table.search().where(SCALAR_INDEX_FILTER).use_scalar_index(False)
    assert query.to_query_object().use_scalar_index is False
    assert table.search().to_query_object().use_scalar_index is None


def test_use_scalar_index_forces_local_namespace_execution():
    from lancedb.query import Query
    from lancedb.table import _requires_local_namespace_execution

    assert _requires_local_namespace_execution(Query(use_scalar_index=False))
    assert not _requires_local_namespace_execution(Query(use_scalar_index=True))


def test_use_scalar_index_reaches_pylance_scanner_kwargs():
    from lancedb.query import Query, _scanner_kwargs_for_query

    assert "use_scalar_index" not in _scanner_kwargs_for_query(Query(), "bytes")
    kwargs = _scanner_kwargs_for_query(Query(use_scalar_index=False), "bytes")
    assert kwargs["use_scalar_index"] is False
    kwargs = _scanner_kwargs_for_query(Query(use_scalar_index=True), "bytes")
    assert kwargs["use_scalar_index"] is True
    # An ordered scan still disables scalar indexes.
    kwargs = _scanner_kwargs_for_query(
        Query(use_scalar_index=True, scan_in_order=True), "bytes"
    )
    assert kwargs["use_scalar_index"] is False


def _ignored_index_table(db):
    table = db.create_table(
        "ignored_scalar_indices",
        pa.table({"a": list(range(1000)), "b": [i % 100 for i in range(1000)]}),
    )
    table.create_index("a", config=BTree(), name="a_idx")
    table.create_index("b", config=BTree(), name="b_idx")
    return table


IGNORED_INDEX_FILTER = "a < 500 AND b < 50"
IGNORED_INDEX_EXPECTED = [a for a in range(500) if a % 100 < 50]


def test_ignored_scalar_indices_skips_named_index(tmp_db):
    table = _ignored_index_table(tmp_db)

    default_plan = table.search().where(IGNORED_INDEX_FILTER).explain_plan(True)
    assert "@a_idx" in default_plan and "@b_idx" in default_plan, default_plan
    plan = (
        table.search()
        .where(IGNORED_INDEX_FILTER)
        .ignored_scalar_indices(["b_idx"])
        .explain_plan(verbose=True)
    )
    # The skipped index is not searched, and its condition is checked on the
    # rows the other index selects.
    assert "@a_idx" in plan and "@b_idx" not in plan, plan
    refine_filter = plan.split("refine_filter=")[1].splitlines()[0]
    assert "b <" in refine_filter, plan

    def ids(query):
        return sorted(query.select(["a"]).to_arrow()["a"].to_pylist())

    assert ids(table.search().where(IGNORED_INDEX_FILTER)) == IGNORED_INDEX_EXPECTED
    for ignored in (["b_idx"], ["a_idx"], ["a_idx", "b_idx"]):
        query = table.search().where(IGNORED_INDEX_FILTER)
        assert ids(query.ignored_scalar_indices(ignored)) == IGNORED_INDEX_EXPECTED

    query = table.search().where(IGNORED_INDEX_FILTER).ignored_scalar_indices(["b_idx"])
    assert query.to_query_object().ignored_scalar_indices == ["b_idx"]
    assert table.search().to_query_object().ignored_scalar_indices is None

    # A filtered count with the same options counts the same rows.
    assert table.count_rows(IGNORED_INDEX_FILTER) == len(IGNORED_INDEX_EXPECTED)
    assert table.count_rows(IGNORED_INDEX_FILTER, use_scalar_index=False) == len(
        IGNORED_INDEX_EXPECTED
    )
    assert table.count_rows(
        IGNORED_INDEX_FILTER, ignored_scalar_indices=["b_idx"]
    ) == len(IGNORED_INDEX_EXPECTED)

    # A name that is not an index of the table is an error.
    with pytest.raises(ValueError, match=r"\[missing_idx\]"):
        table.search().where(IGNORED_INDEX_FILTER).ignored_scalar_indices(
            ["missing_idx"]
        ).to_arrow()
    with pytest.raises(ValueError, match=r"\[missing_idx\]"):
        table.count_rows(IGNORED_INDEX_FILTER, ignored_scalar_indices=["missing_idx"])


def test_ignored_scalar_indices_forces_local_namespace_execution():
    from lancedb.query import Query
    from lancedb.table import _requires_local_namespace_execution

    assert _requires_local_namespace_execution(Query(ignored_scalar_indices=["a_idx"]))
    assert not _requires_local_namespace_execution(Query(ignored_scalar_indices=[]))


@pytest.mark.asyncio
async def test_ignored_scalar_indices_async(tmp_path):
    table = _ignored_index_table(lancedb.connect(tmp_path))
    db = await lancedb.connect_async(tmp_path)
    table = await db.open_table(table.name)

    plan = (
        await table.query()
        .where(IGNORED_INDEX_FILTER)
        .ignored_scalar_indices(["b_idx"])
        .explain_plan(True)
    )
    assert "@a_idx" in plan and "@b_idx" not in plan, plan
    rows = (
        await table.query()
        .where(IGNORED_INDEX_FILTER)
        .ignored_scalar_indices(["b_idx"])
        .select(["a"])
        .to_arrow()
    )
    assert sorted(rows["a"].to_pylist()) == IGNORED_INDEX_EXPECTED
    count = await table.count_rows(
        IGNORED_INDEX_FILTER, ignored_scalar_indices=["b_idx"]
    )
    assert count == len(IGNORED_INDEX_EXPECTED)
    with pytest.raises(ValueError, match=r"\[missing_idx\]"):
        await (
            table.query()
            .where(IGNORED_INDEX_FILTER)
            .ignored_scalar_indices(["missing_idx"])
            .to_arrow()
        )


@pytest.mark.asyncio
async def test_use_scalar_index_false_scans_filter_async(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("use_scalar_index", _scalar_index_test_data())
    await table.create_index("id", config=BTree())

    default_plan = await table.query().where(SCALAR_INDEX_FILTER).explain_plan(True)
    assert _plan_uses_scalar_index(default_plan), default_plan
    scan_plan = (
        await table.query()
        .where(SCALAR_INDEX_FILTER)
        .use_scalar_index(False)
        .explain_plan(True)
    )
    assert not _plan_uses_scalar_index(scan_plan), scan_plan

    async def ids(query):
        return sorted((await query.select(["id"]).to_arrow())["id"].to_pylist())

    expected = list(range(100, 150))
    assert await ids(table.query().where(SCALAR_INDEX_FILTER)) == expected
    assert (
        await ids(table.query().where(SCALAR_INDEX_FILTER).use_scalar_index(False))
        == expected
    )

    def vector_query():
        return (
            table.query().nearest_to([120.0, 1.0]).where(SCALAR_INDEX_FILTER).limit(5)
        )

    default_vector_plan = await vector_query().explain_plan(True)
    assert _plan_uses_scalar_index(default_vector_plan), default_vector_plan
    vector_plan = await vector_query().use_scalar_index(False).explain_plan(True)
    assert not _plan_uses_scalar_index(vector_plan), vector_plan
    assert await ids(vector_query().use_scalar_index(False)) == [
        118,
        119,
        120,
        121,
        122,
    ]

    query = table.query().where(SCALAR_INDEX_FILTER).use_scalar_index(False)
    assert query.to_query_object().use_scalar_index is False


def test_use_scalar_index_false_skips_index_in_subquery_filter(tmp_path):
    # The SQL subquery path evaluates the outer filter in its own scan; it
    # must honor the option too. Deleting the index files makes any index
    # read fail, so a successful query proves the index was never opened.
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "items", pa.table({"id": pa.array(range(1000), pa.int32())})
    )
    db.create_table("allowed", pa.table({"id": pa.array(range(100, 150), pa.int32())}))
    table.create_index("id", config=BTree())
    shutil.rmtree(tmp_path / "items.lance" / "_indices")

    fresh = lancedb.connect(tmp_path).open_table("items")
    predicate = "id >= 100 AND id < 150 AND id IN (SELECT id FROM allowed)"
    with pytest.raises(Exception):
        fresh.search().where(predicate).to_arrow()
    rows = fresh.search().where(predicate).use_scalar_index(False).to_arrow()
    assert sorted(rows["id"].to_pylist()) == list(range(100, 150))


def test_use_scalar_index_false_skips_index_of_subquery_table(tmp_path):
    # The filter inside the subquery runs against the other table; its scalar
    # index must be skipped too. Only that table is indexed, so the default
    # query fails on the deleted index files and the opt-out must succeed.
    db = lancedb.connect(tmp_path)
    db.create_table("items", pa.table({"id": pa.array(range(1000), pa.int32())}))
    allowed = db.create_table(
        "allowed",
        pa.table(
            {
                "id": pa.array(range(100), pa.int32()),
                "label": ["cat" if i % 10 == 0 else "dog" for i in range(100)],
            }
        ),
    )
    allowed.create_index("label", config=BTree())
    shutil.rmtree(tmp_path / "allowed.lance" / "_indices")

    fresh = lancedb.connect(tmp_path).open_table("items")
    predicate = "id IN (SELECT id FROM allowed WHERE label = 'cat')"
    with pytest.raises(Exception):
        fresh.search().where(predicate).to_arrow()
    rows = fresh.search().where(predicate).use_scalar_index(False).to_arrow()
    assert sorted(rows["id"].to_pylist()) == list(range(0, 100, 10))


def test_use_scalar_index_false_with_fast_search_includes_unindexed_rows():
    # Documented exception to "same rows": fast_search limits a filter to
    # indexed rows only through the scalar index, so turning the index off
    # also returns matching rows that were added after the index was built.
    db = lancedb.connect("memory://")
    table = db.create_table("items", pa.table({"id": pa.array(range(100))}))
    table.create_index("id", config=BTree())
    table.add(pa.table({"id": pa.array(range(100, 200))}))

    def query():
        return table.search().where("id >= 50").fast_search()

    assert query().to_arrow().num_rows == 50
    assert query().use_scalar_index(False).to_arrow().num_rows == 150
    assert table.search().where("id >= 50").to_arrow().num_rows == 150
    assert query().use_scalar_index(False).to_arrow().num_rows == 150
    assert table.search().where("id >= 50").to_arrow().num_rows == 150


def test_sync_vector_and_hybrid_queries_preserve_zero_ef_and_refine_factor():
    from lancedb.index import HnswSq

    db = lancedb.connect("memory://")
    table = db.create_table(
        "items",
        pa.table(
            {
                "id": list(range(32)),
                "text": [f"hello doc {i}" for i in range(32)],
                "vector": pa.array(
                    [[float(i), 1.0] for i in range(32)],
                    type=pa.list_(pa.float32(), 2),
                ),
            }
        ),
    )

    vec_req = table.search([1.0, 1.0]).ef(0).refine_factor(0).to_query_object()
    assert vec_req.ef == 0
    assert vec_req.refine_factor == 0
    async_vec_req = table._table._sync_query_to_async(vec_req).to_query_object()
    assert async_vec_req.ef == 0
    assert async_vec_req.refine_factor == 0

    hybrid = (
        table.search(query_type="hybrid")
        .vector([1.0, 1.0])
        .text("hello")
        .ef(0)
        .refine_factor(0)
    )
    hybrid._create_query_builders()
    child_vec_req = hybrid._vector_query.to_query_object()
    assert child_vec_req.ef == 0
    assert child_vec_req.refine_factor == 0
    async_child_vec_req = table._table._sync_query_to_async(
        child_vec_req
    ).to_query_object()
    assert async_child_vec_req.ef == 0
    assert async_child_vec_req.refine_factor == 0

    table.create_index("vector", config=HnswSq(num_partitions=1))
    table.create_index("text", config=FTS())

    with pytest.raises(ValueError, match="ef"):
        table.search([1.0, 1.0]).ef(0).limit(2).to_arrow()
    with pytest.raises(ValueError, match="ef"):
        table.search(query_type="hybrid").vector([1.0, 1.0]).text("hello").ef(0).limit(
            2
        ).to_arrow()
    with pytest.raises(ValueError, match="Refine factor"):
        table.search(query_type="hybrid").vector([1.0, 1.0]).text(
            "hello"
        ).refine_factor(0).limit(2).to_arrow()


@pytest.mark.parametrize("empty_projection", [[], {}])
def test_sync_queries_preserve_empty_select_projection(mem_db, empty_projection):
    from lancedb._wal_hybrid import _with_pk_columns

    data = pa.table(
        {
            "id": [1, 2],
            "text": ["hello world", "goodbye world"],
            "vector": pa.array(
                [[1.0, 0.0], [0.0, 1.0]], type=pa.list_(pa.float32(), 2)
            ),
        }
    )
    table = mem_db.create_table("empty_select", data)
    table.create_index("text", config=FTS(with_position=False))

    plain = table.search().select(empty_projection)
    plain_result = plain.to_arrow()
    assert plain.output_schema().names == []
    assert plain_result.column_names == []
    assert plain_result.num_rows == 2

    vec = table.search([1.0, 0.0]).select(empty_projection)
    vec_result = vec.to_arrow()
    assert vec.output_schema().names == ["_distance"]
    assert vec_result.column_names == ["_distance"]
    assert vec_result.num_rows == 2

    fts = table.search("world", query_type="fts").select(empty_projection)
    fts_result = fts.to_arrow()
    assert fts.output_schema().names == ["_score"]
    assert fts_result.column_names == ["_score"]
    assert fts_result.num_rows == 2

    hybrid = (
        table.search(query_type="hybrid")
        .vector([1.0, 0.0])
        .text("world")
        .select(empty_projection)
    )
    hybrid_result = hybrid.to_arrow()
    assert hybrid_result.column_names == ["_relevance_score"]
    assert hybrid_result.num_rows == 2

    # WAL/RTE primary-key fusion must still inject and strip PK columns
    # when the caller requests an empty projection.
    projection, injected, stamp_columns = _with_pk_columns(empty_projection, ["id"])
    assert injected == ["id"]
    assert stamp_columns == ["id"]
    if isinstance(empty_projection, dict):
        assert projection == {"id": "id"}
    else:
        assert projection == ["id"]


@pytest.mark.parametrize("large", [False, True])
@pytest.mark.parametrize("chunked", [False, True])
def test_search_arrow_list_view_batch(mem_db, large, chunked):
    vectors = pa.array([[1, 2], [3, 4], [5, 6]], type=pa.list_(pa.float32(), 2))
    table = mem_db.create_table("items", pa.table({"id": [1, 2, 3], "vector": vectors}))
    cls = pa.LargeListViewArray if large else pa.ListViewArray
    queries = cls.from_arrays(
        [2, 4, 0], [2, 2, 2], pa.array([1.0, 2.0, 3.0, 4.0, 5.0, 6.0])
    ).slice(1)
    if chunked:
        queries = pa.chunked_array([queries.slice(0, 1), queries.slice(1)])
    rows = table.search(queries).limit(1).to_list()
    assert sorted((r["query_index"], r["id"]) for r in rows) == [(0, 3), (1, 1)]
    with pytest.raises(ValueError, match="must not be empty"):
        table.search(cls.from_arrays([0], [0], pa.array([1.0]))).to_list()


def _pandas_series(values):
    return pytest.importorskip("pandas").Series(values)


def _polars_series(values):
    return pytest.importorskip("polars").Series(values)


def _polars_cell(values):
    # Indexing a List column returns a Series.
    return pytest.importorskip("polars").DataFrame({"vector": [values]})["vector"][0]


@pytest.mark.parametrize("to_series", [_pandas_series, _polars_series, _polars_cell])
@pytest.mark.asyncio
async def test_search_series_query_vector(
    mem_db, mem_db_async: AsyncConnection, to_series
):
    data = [{"id": i, "vector": [float(i), 0.0]} for i in range(3)]
    table = mem_db.create_table("items", data)
    query = to_series([2.0, 0.0])
    for query_type in ("auto", "vector"):
        rows = table.search(query, query_type=query_type).limit(2).to_list()
        assert [r["id"] for r in rows] == [2, 1]

    table_async = await mem_db_async.create_table("items", data)
    for query_type in ("auto", "vector"):
        builder = await table_async.search(query, query_type=query_type)
        assert [r["id"] for r in await builder.limit(2).to_list()] == [2, 1]


@pytest.mark.parametrize("to_series", [_pandas_series, _polars_series])
def test_search_series_query_batch(mem_db, to_series):
    data = [{"id": i, "vector": [float(i), 0.0]} for i in range(3)]
    table = mem_db.create_table("items", data)
    rows = table.search(to_series([[2.0, 0.0], [0.0, 0.0]])).limit(1).to_list()
    assert [(r["query_index"], r["id"]) for r in rows] == [(0, 2), (1, 0)]
    with pytest.raises(ValueError, match="must not be empty"):
        table.search(to_series([]))


@pytest.mark.parametrize("to_series", [_pandas_series, _polars_series])
@pytest.mark.asyncio
async def test_search_series_is_not_embedded(
    mem_db, mem_db_async: AsyncConnection, to_series
):
    func = MockTextEmbeddingFunction.create(max_retries=0)
    config = EmbeddingFunctionConfig(
        source_column="text", vector_column="vector", function=func
    )
    data = [{"text": "hello world"}, {"text": "goodbye world"}]
    table = mem_db.create_table("docs", data, embedding_functions=[config])
    table_async = await mem_db_async.create_table(
        "docs", data, embedding_functions=[config]
    )
    query = to_series(func.generate_embeddings(["goodbye world"])[0])
    assert table.search(query).limit(1).to_list()[0]["text"] == "goodbye world"
    builder = await table_async.search(query)
    assert (await builder.limit(1).to_list())[0]["text"] == "goodbye world"


@pytest.mark.asyncio
async def test_search_object_numeric_series(mem_db, mem_db_async):
    pd = pytest.importorskip("pandas")
    data = [{"id": i, "vector": [float(i), 0.0]} for i in range(3)]
    table = mem_db.create_table("items", data)
    async_table = await mem_db_async.create_table("items", data)
    query = pd.Series([2.0, 0], dtype=object)
    for kind in ("auto", "vector"):
        assert table.search(query, query_type=kind).limit(1).to_list()[0]["id"] == 2
        builder = await async_table.search(query, query_type=kind)
        assert (await builder.limit(1).to_list())[0]["id"] == 2

    from lancedb.util import _series_to_query_vector

    text = pd.Series(["2", "0"], dtype=object)
    assert _series_to_query_vector(text) is text


def _arrow_fixed_size_list_cell(values):
    # Indexing a vector column of an Arrow table returns a FixedSizeListScalar.
    table = pa.table({"vector": pa.array([values], pa.list_(pa.float32(), 2))})
    return table["vector"][0]


def _arrow_list_cell(values):
    return pa.array([values], pa.list_(pa.float64()))[0]


def _arrow_large_list_cell(values):
    return pa.array([values], pa.large_list(pa.float32()))[0]


@pytest.mark.parametrize(
    "to_scalar",
    [_arrow_fixed_size_list_cell, _arrow_list_cell, _arrow_large_list_cell],
)
@pytest.mark.asyncio
async def test_search_arrow_list_scalar_query_vector(
    mem_db, mem_db_async: AsyncConnection, to_scalar
):
    data = [{"id": i, "vector": [float(i), 0.0]} for i in range(3)]
    table = mem_db.create_table("items", data)
    query = to_scalar([2.0, 0.0])
    for query_type in ("auto", "vector"):
        rows = table.search(query, query_type=query_type).limit(2).to_list()
        assert [r["id"] for r in rows] == [2, 1]

    table_async = await mem_db_async.create_table("items", data)
    for query_type in ("auto", "vector"):
        builder = await table_async.search(query, query_type=query_type)
        assert [r["id"] for r in await builder.limit(2).to_list()] == [2, 1]


def test_search_vector_from_table_row(mem_db):
    data = [{"id": i, "vector": [float(i), 0.0]} for i in range(3)]
    table = mem_db.create_table("items", data)
    query = table.to_arrow()["vector"][2]
    rows = table.search(query).limit(2).to_list()
    assert [r["id"] for r in rows] == [2, 1]


def test_search_arrow_list_scalar_query_batch(mem_db):
    data = [{"id": i, "vector": [float(i), 0.0]} for i in range(3)]
    table = mem_db.create_table("items", data)
    batch = pa.array([[[2.0, 0.0], [0.0, 0.0]]], pa.list_(pa.list_(pa.float32(), 2)))[0]
    rows = table.search(batch).limit(1).to_list()
    assert [(r["query_index"], r["id"]) for r in rows] == [(0, 2), (1, 0)]


@pytest.mark.asyncio
async def test_search_arrow_list_scalar_rejects_null_and_empty(
    mem_db, mem_db_async: AsyncConnection
):
    data = [{"id": i, "vector": [float(i), 0.0]} for i in range(3)]
    table = mem_db.create_table("items", data)
    table_async = await mem_db_async.create_table("items", data)
    null_vector = pa.scalar(None, pa.list_(pa.float32(), 2))
    with pytest.raises(ValueError, match="must not be null"):
        table.search(null_vector)
    with pytest.raises(ValueError, match="must not be null"):
        await table_async.search(null_vector)
    with pytest.raises(ValueError, match="must not be empty"):
        table.search(pa.array([[]], pa.list_(pa.float32()))[0])


@pytest.mark.asyncio
async def test_search_arrow_list_scalar_is_not_embedded(
    mem_db, mem_db_async: AsyncConnection
):
    func = MockTextEmbeddingFunction.create(max_retries=0)
    config = EmbeddingFunctionConfig(
        source_column="text", vector_column="vector", function=func
    )
    data = [{"text": "hello world"}, {"text": "goodbye world"}]
    table = mem_db.create_table("docs", data, embedding_functions=[config])
    table_async = await mem_db_async.create_table(
        "docs", data, embedding_functions=[config]
    )
    query = table.to_arrow()["vector"][1]
    assert table.search(query).limit(1).to_list()[0]["text"] == "goodbye world"
    builder = await table_async.search(query)
    assert (await builder.limit(1).to_list())[0]["text"] == "goodbye world"


def test_hybrid_vector_accepts_arrow_list_scalars_and_series(mem_db):
    from lancedb.rerankers import LinearCombinationReranker

    pd = pytest.importorskip("pandas")
    pl = pytest.importorskip("polars")

    data = [
        {"id": 0, "text": "alpha hello", "vector": [0.0, 1.0]},
        {"id": 1, "text": "beta hello", "vector": [1.0, 0.0]},
    ]
    table = mem_db.create_table("hybrid_vec_inputs", data)
    table.create_fts_index("text")
    reranker = LinearCombinationReranker(weight=0.9)

    row_scalar = table.to_arrow()["vector"][1]
    list_scalar = _arrow_list_cell([1.0, 0.0])
    large_scalar = _arrow_large_list_cell([1.0, 0.0])
    pd_series = pd.Series([1.0, 0.0])
    pl_series = pl.Series([1.0, 0.0])

    for vec in (row_scalar, list_scalar, large_scalar, pd_series, pl_series):
        rows = (
            table.search(query_type="hybrid")
            .vector(vec)
            .text("hello")
            .rerank(reranker)
            .limit(2)
            .to_list()
        )
        assert [r["id"] for r in rows] == [1, 0]

    # Mutating a pandas Series after .vector() must not affect deferred execution.
    mutable = pd.Series([1.0, 0.0])
    builder = (
        table.search(query_type="hybrid")
        .vector(mutable)
        .text("hello")
        .rerank(reranker)
        .limit(2)
    )
    mutable.iloc[0] = 0.0
    mutable.iloc[1] = 1.0
    assert [r["id"] for r in builder.to_list()] == [1, 0]

    null_vector = pa.scalar(None, pa.list_(pa.float32(), 2))
    with pytest.raises(ValueError, match="must not be null"):
        table.search(query_type="hybrid").vector(null_vector).text("hello").to_list()

    empty_vector = pa.array([[]], pa.list_(pa.float32()))[0]
    with pytest.raises(ValueError, match="must not be empty"):
        table.search(query_type="hybrid").vector(empty_vector).text("hello").to_list()


@pytest.mark.asyncio
async def test_async_vector_search_normalizes_2d_scalars_nulls_and_series_of_vectors(
    mem_db_async: AsyncConnection,
):
    pd = pytest.importorskip("pandas")
    pl = pytest.importorskip("polars")

    data = [{"id": i, "vector": [float(i), 0.0]} for i in range(3)]
    table = await mem_db_async.create_table("async_vec_norm", data)

    batch_scalar = pa.array(
        [[[2.0, 0.0], [0.0, 0.0]]], pa.list_(pa.list_(pa.float32(), 2))
    )[0]
    pd_batch = pd.Series([[2.0, 0.0], [0.0, 0.0]])
    pl_batch = pl.Series([[2.0, 0.0], [0.0, 0.0]])

    for vec in (batch_scalar, pd_batch, pl_batch):
        rows = await table.vector_search(vec).limit(1).to_list()
        assert [(r["query_index"], r["id"]) for r in rows] == [(0, 2), (1, 0)]
        rows_nearest = await table.query().nearest_to(vec).limit(1).to_list()
        assert [(r["query_index"], r["id"]) for r in rows_nearest] == [(0, 2), (1, 0)]

    null_vector = pa.scalar(None, pa.list_(pa.float32(), 2))
    with pytest.raises(ValueError, match="must not be null"):
        table.vector_search(null_vector)
    with pytest.raises(ValueError, match="must not be null"):
        table.query().nearest_to(null_vector)


@pytest.mark.asyncio
async def test_async_fts_and_vector_queries_validate_reranker_result(
    mem_db_async: AsyncConnection,
):
    from lancedb.rerankers import Reranker

    class _BadTypeReranker(Reranker):
        def rerank_hybrid(self, query, vector_results, fts_results):
            return None

        def rerank_fts(self, query, fts_results):
            return None

        def rerank_vector(self, query, vector_results):
            return None

    class _MissingScoreReranker(Reranker):
        def rerank_hybrid(self, query, vector_results, fts_results):
            return vector_results

        def rerank_fts(self, query, fts_results):
            return fts_results

        def rerank_vector(self, query, vector_results):
            return vector_results

    data = [
        {"id": 0, "text": "hello world", "vector": [1.0, 0.0]},
        {"id": 1, "text": "hello lancedb", "vector": [0.0, 1.0]},
    ]
    table = await mem_db_async.create_table("async_rerank_validate", data)
    await table.create_index("text", config=FTS())

    for reranker, exc_type in (
        (_BadTypeReranker(), TypeError),
        (_MissingScoreReranker(), ValueError),
    ):
        fts_query = table.query().nearest_to_text("hello").rerank(reranker)
        with pytest.raises(exc_type):
            await fts_query.to_arrow()
        with pytest.raises(exc_type):
            await fts_query.to_batches()
        with pytest.raises(exc_type):
            fts_query._execute_eager_sync()

        vec_query = table.vector_search([1.0, 0.0]).rerank(
            reranker, query_string="hello"
        )
        with pytest.raises(exc_type):
            await vec_query.to_arrow()
        with pytest.raises(exc_type):
            await vec_query.to_batches()
        with pytest.raises(exc_type):
            vec_query._execute_eager_sync()
