# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import asyncio
import ctypes
import gc
import json
import os
import pickle
import subprocess
import sys
import threading
import time
import warnings
import weakref
from collections import Counter, UserDict, namedtuple
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, localcontext
from time import monotonic, sleep
from types import MappingProxyType, SimpleNamespace
from typing import Any, Dict, List, Optional
from unittest.mock import MagicMock, patch

import lancedb
from lancedb import query as query_module
from lancedb import table as table_module
from lancedb.dependencies import _PANDAS_AVAILABLE
from lancedb.index import BTree, FTS, HnswFlat, HnswPq, HnswSq, IvfFlat, IvfPq, IvfSq
import numpy as np
import polars as pl
import pyarrow as pa
import pyarrow.dataset
import pytest
from lancedb.conftest import MockTextEmbeddingFunction
from lancedb.db import AsyncConnection, DBConnection
from lancedb.embeddings import EmbeddingFunctionConfig, EmbeddingFunctionRegistry
from lancedb.expr import col, lit
from lancedb.pydantic import LanceModel, Vector
from lancedb.query import _parse_json_value
from lancedb.table import LanceTable
from pydantic import BaseModel, field_serializer


def _blob_test_data():
    return pa.table(
        {
            "id": pa.array([1, 2], pa.int64()),
            "blob": pa.array([b"hello", b"world"], pa.large_binary()),
        },
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field(
                    "blob", pa.large_binary(), metadata={"lance-encoding:blob": "true"}
                ),
            ]
        ),
    )


def _blob_v2_table(db: DBConnection, name: str):
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("blob")])
    table = db.create_table(name, schema=schema)
    table.add([{"id": 1, "blob": b"hello"}, {"id": 2, "blob": b"world"}])
    return table


@pytest.mark.parametrize(
    "threshold",
    [
        "inline_size_threshold",
        "dedicated_size_threshold",
        "pack_file_size_threshold",
    ],
)
@pytest.mark.parametrize(
    "value,error",
    [
        (-1, ValueError),
        (True, TypeError),
        (False, TypeError),
        (1.5, TypeError),
        ("8192", TypeError),
        (ctypes.c_size_t(-1).value + 1, OverflowError),
    ],
)
def test_blob_thresholds_reject_invalid_values(threshold, value, error):
    # Also runs in CI with pylance actually uninstalled.
    with pytest.raises(error, match=f"{threshold} must"):
        lancedb.blob("blob", **{threshold: value})


@pytest.mark.parametrize(
    "threshold", ["dedicated_size_threshold", "pack_file_size_threshold"]
)
def test_blob_thresholds_reject_zero_for_positive_thresholds(threshold):
    with pytest.raises(ValueError, match=f"{threshold} must be positive"):
        lancedb.blob("blob", **{threshold: 0})


def test_blob_thresholds_accept_integer_boundaries():
    maximum = ctypes.c_size_t(-1).value
    field = lancedb.blob(
        "blob",
        nullable=False,
        inline_size_threshold=0,
        dedicated_size_threshold=maximum,
        pack_file_size_threshold=maximum,
    )
    assert not field.nullable
    assert field.metadata == {
        b"lance-encoding:blob-inline-size-threshold": b"0",
        b"lance-encoding:blob-dedicated-size-threshold": str(maximum).encode(),
        b"lance-encoding:blob-pack-file-size-threshold": str(maximum).encode(),
    }


@pytest.mark.parametrize("nullable", ["false", "", 0, 1, None, object()])
def test_blob_rejects_non_boolean_nullable(nullable):
    with pytest.raises(
        TypeError,
        match=f"nullable must be a bool, got {type(nullable).__name__}",
    ):
        lancedb.blob("payload", nullable=nullable)


@pytest.mark.parametrize(
    "nullable,expected", [(True, True), (False, False), (np.bool_(True), True)]
)
def test_blob_accepts_boolean_nullable(nullable, expected):
    assert lancedb.blob("payload", nullable=nullable).nullable is expected


@pytest.mark.parametrize(
    "managed", [True, False], ids=["managed-default", "file-relative"]
)
def test_blob_thresholds_control_writes_after_reopen(tmp_path, managed):
    # Keep this in test_table.py: CI runs it without pylance or pandas installed.
    field = lancedb.blob(
        "blob",
        inline_size_threshold=4,
        dedicated_size_threshold=12,
        pack_file_size_threshold=8,
    )
    metadata = {
        b"lance-encoding:blob-inline-size-threshold": b"4",
        b"lance-encoding:blob-dedicated-size-threshold": b"12",
        b"lance-encoding:blob-pack-file-size-threshold": b"8",
    }
    assert field.metadata == metadata
    schema = pa.schema([pa.field("id", pa.int64()), field])
    if not managed:
        schema = schema.with_metadata({"lance.blob.managed": "false"})
    db = lancedb.connect(tmp_path)
    table = db.create_table("blobs", schema=schema)
    # Every payload fits in the default inline tier; custom thresholds must
    # instead send the larger values to packed and dedicated storage.
    rows = [
        {"id": 0, "blob": b"a" * 2},
        {"id": 1, "blob": b"b" * 8},
        {"id": 2, "blob": b"c" * 16},
        {"id": 3, "blob": b"d" * 8},
    ]

    def check_writes(table, expected):
        assert table.schema.metadata == {
            b"lance.blob.managed": b"true" if managed else b"false"
        }
        assert table.schema.field("blob").metadata.items() >= metadata.items()
        dedicated_kind, packed_kind = (4, 4) if managed else (2, 1)
        hits = table.search().with_row_id(True).limit(10).to_arrow()
        actual = {row["id"]: row for row in hits.to_pylist()}
        assert actual.keys() == {row["id"] for row in expected}
        for row in expected:
            size = len(row["blob"])
            descriptor = actual[row["id"]]["blob"]
            assert descriptor["size"] == size
            assert descriptor["kind"] == (
                dedicated_kind if size > 12 else packed_kind if size > 4 else 0
            )
        row_ids = [actual[row["id"]]["_rowid"] for row in expected]
        assert table.fetch_blobs("blob", row_ids).to_pylist() == [
            row["blob"] for row in expected
        ]
        # Two packed values reach the configured sidecar limit independently.
        packed = [
            actual[row["id"]]["blob"] for row in expected if len(row["blob"]) == 8
        ]
        object_key = "blob_uri" if managed else "blob_id"
        assert len({desc[object_key] for desc in packed}) == len(packed)

    table.add(rows)
    check_writes(table, rows)
    table = lancedb.connect(tmp_path).open_table("blobs")
    check_writes(table, rows)
    updates = [
        {"id": 0, "blob": b"e" * 16},
        {"id": 1, "blob": b"f" * 2},
        {"id": 2, "blob": b"g" * 8},
        {"id": 3, "blob": b"h" * 8},
        {"id": 4, "blob": b"i" * 16},
    ]
    result = (
        table.merge_insert("id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(updates)
    )
    assert result.num_updated_rows == 4
    assert result.num_inserted_rows == 1
    check_writes(lancedb.connect(tmp_path).open_table("blobs"), updates)


async def _blob_v2_table_async(db: AsyncConnection, name: str):
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("blob")])
    table = await db.create_table(name, schema=schema)
    await table.add([{"id": 1, "blob": b"hello"}, {"id": 2, "blob": b"world"}])
    return table


# Legacy v1 blob columns are only writable at file version <= 2.1.
LEGACY_BLOB_STORAGE_OPTIONS = {"new_table_data_storage_version": "2.1"}


def _blob_table(db: DBConnection, name: str, blob_schema: str):
    if blob_schema == "v1":
        return db.create_table(
            name, data=_blob_test_data(), storage_options=LEGACY_BLOB_STORAGE_OPTIONS
        )
    return _blob_v2_table(db, name)


async def _blob_table_async(db: AsyncConnection, name: str, blob_schema: str):
    if blob_schema == "v1":
        return await db.create_table(
            name, data=_blob_test_data(), storage_options=LEGACY_BLOB_STORAGE_OPTIONS
        )
    return await _blob_v2_table_async(db, name)


def _assert_lazy_blob(value, expected: bytes):
    assert hasattr(value, "readall")
    assert value.readall() == expected


def test_basic(mem_db: DBConnection):
    data = [
        {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
        {"vector": [5.9, 26.5], "item": "bar", "price": 20.0},
    ]
    table = mem_db.create_table("test", data=data)

    assert table.name == "test"
    assert "LanceTable(name='test', _conn=LanceDBConnection(" in repr(table)
    expected_schema = pa.schema(
        {
            "vector": pa.list_(pa.float32(), 2),
            "item": pa.string(),
            "price": pa.float64(),
        }
    )
    assert table.schema == expected_schema

    expected_data = pa.Table.from_pylist(data, schema=expected_schema)
    assert table.to_arrow() == expected_data


@pytest.mark.parametrize("enable_v2", [False, True])
def test_migrate_v2_manifest_paths(tmp_path, enable_v2):
    db = lancedb.connect(
        tmp_path,
        storage_options={"new_table_enable_v2_manifest_paths": str(enable_v2).lower()},
    )
    table = db.create_table("calls", [{"id": 1, "vector": [1.0, 1.0]}])
    table.add([{"id": 2, "vector": [2.0, 2.0]}])
    expected_data = table.to_arrow()
    expected_versions = table.list_versions()
    assert table.uses_v2_manifest_paths() == enable_v2

    # Migration is also safe to repeat on a table already using v2 paths.
    for _ in range(2):
        table.migrate_v2_manifest_paths()
        assert table.uses_v2_manifest_paths()
        reopened = db.open_table("calls")
        assert reopened.uses_v2_manifest_paths()
        assert reopened.to_arrow() == expected_data
        assert reopened.list_versions() == expected_versions

    manifests = list((tmp_path / "calls.lance" / "_versions").glob("*.manifest"))
    assert len(manifests) == len(expected_versions)
    assert all(len(path.stem) == 20 and path.stem.isdigit() for path in manifests)


def test_search_preserves_nulls_from_sliced_arrow_table(mem_db: DBConnection):
    data = pa.table(
        {
            "id": [0, 1, 2, 3, 4],
            "score_cn": [None, 22, None, 5, 8],
            "score_mt": [None, 42, None, 5, 8],
            "vector": [
                [20, 19, -1, -1],
                [41, 38, 22, 42],
                [10, 10, -1, -1],
                [5, 5, 5, 5],
                [8, 8, 8, 8],
            ],
        }
    ).slice(1)

    table = mem_db.create_table("sliced_nullable", data=data)
    result = table.search([41, 38, 22, 42]).limit(1).to_arrow()

    assert result["id"].to_pylist() == [1]
    assert result["score_cn"].to_pylist() == [22]
    assert result["score_mt"].to_pylist() == [42]


def test_table_to_pandas_default_matches_arrow(tmp_db: DBConnection):
    pd = pytest.importorskip("pandas")
    data = pa.table({"id": [1, 2], "text": ["one", "two"]})
    table = tmp_db.create_table("test_to_pandas_old_call", data=data)

    expected = data.to_pandas()
    pd.testing.assert_frame_equal(table.to_pandas(), expected)


def test_table_conversion_filter_and_projection(tmp_db: DBConnection):
    pd = pytest.importorskip("pandas")
    data = pa.table({"id": [1, 2], "text": ["one", "two"], "score": [100, 200]})
    table = tmp_db.create_table("test_filtered_conversion", data=data)

    assert table.to_arrow(columns=["text", "id"]).equals(data.select(["text", "id"]))
    assert table.to_arrow(filter="id = 2").equals(data.slice(1))
    assert table.to_arrow(filter=col("id") == 2, columns=["text"]).equals(
        data.slice(1).select(["text"])
    )
    expected = (
        data.slice(1).select(["text", "id"]).to_pandas(types_mapper=pd.ArrowDtype)
    )
    result = table.to_pandas(
        filter="id = 2", columns=["text", "id"], types_mapper=pd.ArrowDtype
    )
    pd.testing.assert_frame_equal(result, expected)


@pytest.mark.asyncio
async def test_async_table_conversion_filter_and_projection(tmp_db_async):
    pd = pytest.importorskip("pandas")
    data = pa.table({"id": [1, 2], "text": ["one", "two"]})
    table = await tmp_db_async.create_table("test_async_filtered_conversion", data=data)

    options = {"filter": "id = 2", "columns": ["text"]}
    expected = data.slice(1).select(["text"])
    assert (await table.to_arrow(**options)).equals(expected)
    pd.testing.assert_frame_equal(
        await table.to_pandas(**options), expected.to_pandas()
    )
    empty = await table.to_arrow(filter="id < 0", columns=["text"])
    assert empty.equals(expected.slice(0, 0))
    with pytest.raises(ValueError, match="No field named missing"):
        await table.to_arrow(columns=["missing"])


@pytest.mark.parametrize("method", ["to_arrow", "to_pandas"])
def test_table_conversion_rejects_empty_projection(tmp_db, method):
    table = tmp_db.create_table("empty_projection", [{"id": 1, "payload": "example"}])

    with pytest.raises(ValueError, match="columns must contain at least one column"):
        getattr(table, method)(filter="id = 1", columns=[])


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["to_arrow", "to_pandas"])
async def test_async_table_conversion_rejects_empty_projection(tmp_db_async, method):
    table = await tmp_db_async.create_table(
        "empty_projection", [{"id": 1, "payload": "example"}]
    )

    with pytest.raises(ValueError, match="columns must contain at least one column"):
        await getattr(table, method)(filter="id = 1", columns=[])


def test_table_to_pandas_invalid_blob_mode_non_blob_table(tmp_db: DBConnection):
    data = pa.table({"id": [1, 2], "text": ["one", "two"]})
    table = tmp_db.create_table("test_to_pandas_invalid_blob_mode", data=data)

    with pytest.raises(ValueError, match="blob_mode must be one of"):
        table.to_pandas(blob_mode="invalid")


@pytest.mark.parametrize("blob_mode", ["lazy", "bytes", "descriptions"])
def test_table_to_pandas_blob_modes(tmp_db: DBConnection, blob_mode):
    pytest.importorskip("pandas")
    pytest.importorskip("lance")
    table = tmp_db.create_table(
        f"test_to_pandas_blob_{blob_mode}",
        _blob_test_data(),
        storage_options=LEGACY_BLOB_STORAGE_OPTIONS,
    )

    df = table.to_pandas(blob_mode=blob_mode)

    if blob_mode == "lazy":
        _assert_lazy_blob(df["blob"].iloc[0], b"hello")
        _assert_lazy_blob(df["blob"].iloc[1], b"world")
    elif blob_mode == "bytes":
        assert df["blob"].tolist() == [b"hello", b"world"]
    else:
        first = df["blob"].iloc[0]
        assert first != b"hello"
        assert not hasattr(first, "readall")


@pytest.mark.parametrize("blob_schema", ["v1", "v2"])
def test_table_to_pandas_blob_bytes(tmp_db: DBConnection, blob_schema):
    pytest.importorskip("pandas")
    pytest.importorskip("lance")
    table = _blob_table(tmp_db, f"test_to_pandas_blob_{blob_schema}_bytes", blob_schema)

    df = table.to_pandas(blob_mode="bytes")

    assert list(df.columns) == ["id", "blob"]
    assert df["blob"].tolist() == [b"hello", b"world"]
    assert "_rowid" not in df.columns


def test_table_to_pandas_kwargs(tmp_db: DBConnection):
    pd = pytest.importorskip("pandas")
    data = pa.table({"id": pa.array([1, 2], pa.int64())})
    table = tmp_db.create_table("test_to_pandas_kwargs", data=data)

    df = table.to_pandas(types_mapper=pd.ArrowDtype)

    assert str(df["id"].dtype) == "int64[pyarrow]"


@pytest.mark.asyncio
@pytest.mark.parametrize("blob_schema", ["v1", "v2"])
async def test_async_table_to_pandas_blob_bytes(
    tmp_db_async: AsyncConnection, blob_schema
):
    pytest.importorskip("pandas")
    pytest.importorskip("lance")
    table = await _blob_table_async(
        tmp_db_async, f"test_async_to_pandas_blob_{blob_schema}_bytes", blob_schema
    )

    df = await table.to_pandas(blob_mode="bytes")

    assert list(df.columns) == ["id", "blob"]
    assert df["blob"].tolist() == [b"hello", b"world"]
    assert "_rowid" not in df.columns


@pytest.mark.asyncio
async def test_async_table_to_pandas_invalid_blob_mode_non_blob_table(
    tmp_db_async: AsyncConnection,
):
    table = await tmp_db_async.create_table(
        "test_async_to_pandas_invalid_blob_mode",
        data=pa.table({"id": [1, 2], "text": ["one", "two"]}),
    )

    with pytest.raises(ValueError, match="blob_mode must be one of"):
        await table.to_pandas(blob_mode="invalid")


@pytest.mark.asyncio
async def test_async_table_to_pandas_kwargs(tmp_db_async: AsyncConnection):
    pd = pytest.importorskip("pandas")
    data = pa.table({"id": pa.array([1, 2], pa.int64())})
    table = await tmp_db_async.create_table("test_async_to_pandas_kwargs", data=data)

    df = await table.to_pandas(types_mapper=pd.ArrowDtype)

    assert str(df["id"].dtype) == "int64[pyarrow]"


def test_create_table_infers_large_int_vectors(mem_db: DBConnection):
    data = [{"vector": [0, 300]}]

    table = mem_db.create_table(
        "int_vector_overflow", data=data, mode="overwrite", exist_ok=True
    )

    vector_field = table.schema.field("vector")
    assert vector_field.type == pa.list_(pa.float32(), 2)

    vector_column = table.to_arrow().column("vector")
    assert vector_column.type == pa.list_(pa.float32(), 2)
    assert vector_column.to_pylist() == [[0.0, 300.0]]


def test_create_table_all_null_vector_column(mem_db: DBConnection):
    # A vector column can legitimately arrive with every value null, e.g. when
    # the embeddings have not been computed yet. The dimension is unknowable in
    # that case, so schema inference must not crash and should leave the column
    # as a variable-length list rather than a fixed-size one.
    data = pa.table(
        {
            "id": pa.array([1, 2]),
            "vector": pa.array([None, None], type=pa.list_(pa.float32())),
        }
    )

    table = mem_db.create_table("all_null_vector", data=data)

    vector_field = table.schema.field("vector")
    assert pa.types.is_list(vector_field.type)
    assert vector_field.type.value_type == pa.float32()

    result = table.to_arrow()
    assert result.num_rows == 2
    assert result.column("vector").to_pylist() == [None, None]
    assert table.count_rows() == 2


@pytest.mark.parametrize(
    ("list_type", "values"),
    [
        (pa.list_(pa.float32()), [[], []]),
        (pa.large_list(pa.float32()), [[], []]),
        (pa.list_(pa.int64()), [[], []]),
        (pa.list_(pa.float32()), [[], None]),
    ],
)
def test_create_table_all_empty_vector_column(mem_db: DBConnection, list_type, values):
    # A vector column can arrive with only empty lists (or empty lists mixed
    # with nulls), e.g. placeholder rows before embeddings are populated.
    # Schema inference must not infer a 0-dim FixedSizeList and should keep the
    # column as a variable-length list.
    data = pa.table(
        {
            "id": pa.array([1, 2]),
            "vector": pa.array(values, type=list_type),
        }
    )

    table = mem_db.create_table("all_empty_vector", data=data, mode="overwrite")

    vector_field = table.schema.field("vector")
    assert vector_field.type == list_type

    result = table.to_arrow()
    assert result.num_rows == 2
    assert result.column("vector").to_pylist() == values
    assert table.count_rows() == 2


def test_create_table_mostly_empty_vector_column_drop_bad_vectors(
    mem_db: DBConnection,
):
    # When empty lists outnumber valid vectors, modal dimension inference
    # should ignore length-0 rows and infer the non-empty vector dimension so
    # on_bad_vectors="drop" removes the empty rows.
    data = pa.table(
        {
            "id": pa.array([1, 2, 3]),
            "vector": pa.array([[], [], [1.0, 2.0]], type=pa.list_(pa.float32())),
        }
    )

    table = mem_db.create_table("mostly_empty_vector", data=data, on_bad_vectors="drop")

    assert table.schema.field("vector").type == pa.list_(pa.float32(), 2)
    result = table.to_arrow()
    assert result.column("id").to_pylist() == [3]
    assert result.column("vector").to_pylist() == [[1.0, 2.0]]


@pytest.mark.asyncio
async def test_create_table_async_infers_large_int_vectors(
    mem_db_async: AsyncConnection,
):
    data = [{"vector": [256, 257]}]

    table = await mem_db_async.create_table(
        "int_vector_overflow_async", data=data, mode="overwrite", exist_ok=True
    )

    schema = await table.schema()
    assert schema.field("vector").type == pa.list_(pa.float32(), 2)

    vector_column = (await table.to_arrow()).column("vector")
    assert vector_column.type == pa.list_(pa.float32(), 2)
    assert vector_column.to_pylist() == [[256.0, 257.0]]


def test_input_data_type(mem_db: DBConnection, tmp_path):
    schema = pa.schema(
        {
            "id": pa.int64(),
            "name": pa.string(),
            "age": pa.int32(),
        }
    )

    data = {
        "id": [1, 2, 3, 4, 5],
        "name": ["Alice", "Bob", "Charlie", "David", "Eve"],
        "age": [25, 30, 35, 40, 45],
    }
    record_batch = pa.RecordBatch.from_pydict(data, schema=schema)
    pa_reader = pa.RecordBatchReader.from_batches(record_batch.schema, [record_batch])
    pa_table = pa.Table.from_batches([record_batch])

    def create_dataset(tmp_path):
        path = os.path.join(tmp_path, "test_source_dataset")
        pa.dataset.write_dataset(pa_table, path, format="parquet")
        return pa.dataset.dataset(path, format="parquet")

    pa_dataset = create_dataset(tmp_path)
    pa_scanner = pa_dataset.scanner()

    input_types = [
        ("RecordBatchReader", pa_reader),
        ("RecordBatch", record_batch),
        ("Table", pa_table),
        ("Dataset", pa_dataset),
        ("Scanner", pa_scanner),
    ]
    for input_type, input_data in input_types:
        table_name = f"test_{input_type.lower()}"
        table = mem_db.create_table(table_name, data=input_data)
        assert table.schema == schema
        assert table.count_rows() == 5

        assert table.schema == schema
        assert table.to_arrow() == pa_table


@pytest.mark.asyncio
async def test_close(mem_db_async: AsyncConnection):
    table = await mem_db_async.create_table("some_table", data=[{"id": 0}])
    assert table.is_open()
    table.close()
    assert not table.is_open()

    with pytest.raises(Exception, match="Table some_table is closed"):
        await table.count_rows()
    assert str(table) == "ClosedTable(some_table)"


def test_count_rows_expr_filter(mem_db: DBConnection):
    table = mem_db.create_table("t", data=[{"userId": i} for i in range(5)])
    assert table.count_rows(col("userId") > 1) == 3
    assert table.count_rows("`userId` > 2") == 2


@pytest.mark.asyncio
async def test_count_rows_expr_filter_async(mem_db_async: AsyncConnection):
    table = await mem_db_async.create_table("t", data=[{"userId": i} for i in range(5)])
    assert await table.count_rows(col("userId") > 1) == 3
    assert await table.count_rows("`userId` > 2") == 2


@pytest.mark.asyncio
async def test_update_async(mem_db_async: AsyncConnection):
    table = await mem_db_async.create_table("some_table", data=[{"id": 0}])
    assert await table.count_rows("id == 0") == 1
    assert await table.count_rows("id == 7") == 0
    update_res = await table.update({"id": 7})
    assert update_res.rows_updated == 1
    assert update_res.version == 2
    assert await table.count_rows("id == 7") == 1
    assert await table.count_rows("id == 0") == 0
    add_res = await table.add([{"id": 2}])
    assert add_res.version == 3
    update_res = await table.update(where="id % 2 == 0", updates_sql={"id": "5"})
    assert update_res.rows_updated == 1
    assert update_res.version == 4
    assert await table.count_rows("id == 7") == 1
    assert await table.count_rows("id == 2") == 0
    assert await table.count_rows("id == 5") == 1
    update_res = await table.update({"id": 10}, where="id == 5")
    assert update_res.rows_updated == 1
    assert update_res.version == 5
    assert await table.count_rows("id == 10") == 1


@pytest.mark.asyncio
async def test_update_expr_filter_literals_async(mem_db_async: AsyncConnection):
    values = ["5", "4.66e-84", "it's"]
    table = await mem_db_async.create_table(
        "update_expr_literals",
        data=[{"field": value, "result": "original"} for value in values],
    )

    for value in values:
        update_res = await table.update({"result": value}, where=col("field") == value)
        assert update_res.rows_updated == 1

    assert (await table.to_arrow())["result"].to_pylist() == values


def test_create_table(mem_db: DBConnection):
    schema = pa.schema(
        {
            "vector": pa.list_(pa.float32(), 2),
            "item": pa.string(),
            "price": pa.float64(),
        }
    )
    expected = pa.table(
        {
            "vector": [[3.1, 4.1], [5.9, 26.5]],
            "item": ["foo", "bar"],
            "price": [10.0, 20.0],
        },
        schema=schema,
    )
    rows = [
        {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
        {"vector": [5.9, 26.5], "item": "bar", "price": 20.0},
    ]
    pa_table = pa.Table.from_pylist(rows, schema=schema)
    data = [
        ("Rows", rows),
        ("pa_Table", pa_table),
    ]
    if _PANDAS_AVAILABLE:
        import pandas as pd

        df = pd.DataFrame(rows)
        data.append(("pd_DataFrame", df))

    for name, d in data:
        tbl = mem_db.create_table(name, data=d, schema=schema).to_arrow()
        assert expected == tbl


def test_create_table_rejects_single_dictionary(mem_db: DBConnection):
    data = {"vector": [3.1, 4.1], "item": "foo", "price": 10.0}
    with pytest.raises(ValueError) as excep_info:
        mem_db.create_table("test", data=data)
    assert (
        str(excep_info.value) == "Cannot create or add rows from a single dictionary. "
        "Use a list of dictionaries instead."
    )


def test_empty_table(mem_db: DBConnection):
    schema = pa.schema(
        [
            pa.field("vector", pa.list_(pa.float32(), 2)),
            pa.field("item", pa.string()),
            pa.field("price", pa.float32()),
        ]
    )
    tbl = mem_db.create_table("test", schema=schema)
    data = [
        {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
        {"vector": [5.9, 26.5], "item": "bar", "price": 20.0},
    ]
    tbl.add(data=data)


def test_add_dictionary(mem_db: DBConnection):
    schema = pa.schema(
        [
            pa.field("vector", pa.list_(pa.float32(), 2)),
            pa.field("item", pa.string()),
            pa.field("price", pa.float32()),
        ]
    )
    tbl = mem_db.create_table("test", schema=schema)
    data = {"vector": [3.1, 4.1], "item": "foo", "price": 10.0}
    with pytest.raises(ValueError) as excep_info:
        tbl.add(data=data)
    assert (
        str(excep_info.value) == "Cannot create or add rows from a single dictionary. "
        "Use a list of dictionaries instead."
    )


def test_add(mem_db: DBConnection):
    schema = pa.schema(
        [
            pa.field("vector", pa.list_(pa.float32(), 2)),
            pa.field("item", pa.string()),
            pa.field("price", pa.float64()),
        ]
    )

    def _add(table, schema):
        assert len(table) == 2

        table.add([{"vector": [6.3, 100.5], "item": "new", "price": 30.0}])
        assert len(table) == 3

        expected = pa.table(
            {
                "vector": [[3.1, 4.1], [5.9, 26.5], [6.3, 100.5]],
                "item": ["foo", "bar", "new"],
                "price": [10.0, 20.0, 30.0],
            },
            schema=schema,
        )
        assert expected == table.to_arrow()

    # Append to table created with data
    table = mem_db.create_table(
        "test",
        data=[
            {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
            {"vector": [5.9, 26.5], "item": "bar", "price": 20.0},
        ],
    )
    _add(table, schema)

    # Append to table created empty with schema
    table = mem_db.create_table("test2", schema=schema)
    table.add(
        data=[
            {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
            {"vector": [5.9, 26.5], "item": "bar", "price": 20.0},
        ],
    )
    _add(table, schema)


def test_add_recordbatch_list(mem_db: DBConnection):
    table = mem_db.create_table("test", [{"id": 0}])
    batch1 = pa.record_batch({"id": [1]})
    batch2 = pa.record_batch({"id": [2, 3]})

    table.add([batch1, batch2])

    assert table.to_arrow() == pa.table({"id": [0, 1, 2, 3]})


def test_add_arrow_table_batches(mem_db: DBConnection):
    data = pa.table({"id": [1, 2]})
    table = mem_db.create_table("test", schema=data.schema)

    table.add(data.to_batches())

    assert table.to_arrow() == data


def test_add_zero_row_recordbatch_list(mem_db: DBConnection):
    data = pa.table({"id": [1]})
    table = mem_db.create_table("test", data)
    batch = data.to_batches()[0].slice(0, 0)

    table.add([batch])

    assert table.to_arrow() == data


@pytest.mark.parametrize("list_type", [pa.list_, pa.large_list])
def test_add_preserves_sliced_vector_alignment(mem_db: DBConnection, list_type):
    vector_type = pa.list_(pa.float32(), 2)
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("vector", vector_type)])
    table = mem_db.create_table("vectors", schema=schema)
    table.add(pa.record_batch([[1], [[10.0, 11.0]]], schema=schema))

    vectors = pa.array(
        [[10.0, 11.0], [20.0, 21.0], [30.0, 31.0], [40.0, 41.0]],
        type=list_type(pa.float32()),
    )
    batch = pa.record_batch([pa.array([1, 2, 3, 4]), vectors], names=["id", "vector"])
    sliced = batch.slice(1, 2)
    assert sliced.column("vector").offsets[0].as_py() == 2
    table.add(sliced)

    result = table.to_arrow().sort_by("id")
    assert result.schema.field("vector").type == vector_type
    assert result.to_pylist() == [
        {"id": 1, "vector": [10.0, 11.0]},
        {"id": 2, "vector": [20.0, 21.0]},
        {"id": 3, "vector": [30.0, 31.0]},
    ]


@pytest.mark.parametrize("start", [0, 1])
def test_add_casts_only_visible_multivectors(mem_db: DBConnection, start):
    vector_type = pa.list_(pa.float32(), 2)
    schema = pa.schema(
        [pa.field("id", pa.int64()), pa.field("vector", pa.list_(vector_type))]
    )
    table = mem_db.create_table("vectors", schema=schema)
    first = [[10.0, 11.0]] if start == 0 else [[10.0]]
    vectors = pa.array(
        [first, [[20.0, 21.0], [22.0, 23.0]], [[30.0]]],
        type=pa.list_(pa.large_list(pa.float32())),
    )
    batch = pa.record_batch([pa.array([1, 2, 3]), vectors], names=["id", "vector"])
    table.add(batch.slice(start, 2 - start))

    assert (
        table.to_arrow().sort_by("id").to_pylist()
        == [
            {"id": 1, "vector": [[10.0, 11.0]]},
            {"id": 2, "vector": [[20.0, 21.0], [22.0, 23.0]]},
        ][start:]
    )


def test_add_ignores_hidden_entries_of_sliced_map(mem_db: DBConnection):
    keys = pa.field("key", pa.string(), nullable=False)
    target = pa.map_(keys, pa.list_(pa.float32(), 2))
    table = mem_db.create_table(
        "sliced_map", schema=pa.schema([pa.field("vectors", target)])
    )
    # Rows 0 and 3 hold vectors of the wrong length and are sliced away.
    rows = [
        [("a", [0.0])],
        [("b", [1.0, 2.0])],
        None,
        [("d", [9.0])],
    ]
    batch = pa.record_batch(
        {"vectors": pa.array(rows, pa.map_(keys, pa.list_(pa.float32())))}
    )

    table.add(batch.slice(1, 2))

    assert table.to_arrow()["vectors"].to_pylist() == rows[1:3]


@pytest.mark.parametrize("item_type", [pa.int8(), pa.dictionary(pa.int8(), pa.int64())])
def test_add_casts_only_the_rows_of_a_slice(mem_db: DBConnection, item_type):
    schema = pa.schema(
        [
            pa.field("items", pa.list_(item_type)),
            pa.field("counts", pa.map_(pa.string(), item_type)),
            pa.field("nested", pa.struct([pa.field("items", pa.list_(item_type))])),
        ]
    )
    table = mem_db.create_table("t", schema=schema)
    # int8 can hold neither the values of the first and last row nor their count.
    large = list(range(1000, 1200))
    rows = [
        {
            "items": items,
            "counts": [(str(item), item) for item in items],
            "nested": {"items": items},
        }
        for items in (large, [1, 2], large)
    ]
    data = pa.Table.from_pylist(
        rows,
        schema=pa.schema(
            [
                pa.field("items", pa.list_(pa.int64())),
                pa.field("counts", pa.map_(pa.string(), pa.int64())),
                pa.field(
                    "nested", pa.struct([pa.field("items", pa.list_(pa.int64()))])
                ),
            ]
        ),
    )
    table.add(data.slice(1, 1))
    assert table.to_arrow().to_pylist() == rows[1:2]


def test_add_rejects_wrong_sliced_vector_length_atomically(mem_db: DBConnection):
    schema = pa.schema(
        [pa.field("id", pa.int64()), pa.field("vector", pa.list_(pa.float32(), 2))]
    )
    table = mem_db.create_table("vectors", schema=schema)
    table.add(pa.record_batch([[1], [[10.0, 11.0]]], schema=schema))
    version = table.version

    vectors = pa.array([[20.0, 21.0], [30.0]], type=pa.large_list(pa.float32()))
    batch = pa.record_batch([pa.array([2, 3]), vectors], names=["id", "vector"])
    reader = pa.RecordBatchReader.from_batches(
        batch.schema, [batch.slice(0, 1), batch.slice(1, 1)]
    )
    with pytest.raises(ValueError, match="Cannot cast to FixedSizeList"):
        table.add(reader)

    assert table.version == version
    assert table.to_arrow().to_pylist() == [{"id": 1, "vector": [10.0, 11.0]}]


@pytest.mark.parametrize(
    "operation", ["create", "add", "merge_insert", "add_columns", "merge"]
)
def test_write_sliced_nested_structs(tmp_db: DBConnection, operation):
    # Arrow Rust 59 cannot import a struct that has an offset inside another
    # struct or a fixed-size list. Slices, small batches and casts make them.
    point = pa.struct(
        [
            pa.field("x", pa.int64(), metadata={"unit": "m"}),
            pa.field("tag", pa.dictionary(pa.int32(), pa.string())),
        ]
    )
    shape = pa.struct([pa.field("point", point), pa.field("size", pa.int64())])

    def make_shape(i):
        # Rows 4 and 8 are null at the outer level, 3, 6 and 9 at the inner one.
        value = None if i % 3 == 0 else {"x": i, "tag": f"t{i}"}
        return None if i % 4 == 0 else {"point": value, "size": i}

    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("shape", shape),
            pa.field("pair", pa.list_(point, 2)),
            pa.field("shapes", pa.list_(shape)),
        ]
    )
    rows = pa.Table.from_pylist(
        [
            {
                "id": i,
                "shape": make_shape(i),
                "pair": [{"x": i, "tag": "a"}, None],
                "shapes": [make_shape(i), make_shape(i + 1)],
            }
            for i in range(10)
        ],
        schema=schema,
    )
    expected = rows.slice(3)
    # Casting a sliced list to a large list gives its values an offset.
    target = schema.set(3, pa.field("shapes", pa.large_list(shape)))

    if operation == "create":
        table = tmp_db.create_table("t", expected, schema=target)
    elif operation == "add":
        table = tmp_db.create_table("t", schema=target)
        # The scan slices the rows into batches.
        table.add(pa.dataset.dataset(expected).scanner(batch_size=3))
    elif operation == "merge_insert":
        table = tmp_db.create_table("t", rows.slice(0, 4), schema=target)
        table.delete("id < 3")
        merge = table.merge_insert("id").when_matched_update_all()
        merge.when_not_matched_insert_all().execute(expected)
    elif operation == "add_columns":
        table = tmp_db.create_table("t", expected.select(["id"]))
        table.add_columns(expected.select(["shape", "pair", "shapes"]))
    else:
        pytest.importorskip("lance")
        table = tmp_db.create_table("t", expected.select(["id"]))
        table.merge(expected.cast(target), left_on="id")

    actual = table.to_arrow().sort_by("id")
    assert actual.to_pylist() == expected.to_pylist()
    x = actual.schema.field("shape").type.field("point").type.field("x")
    assert x.metadata == {b"unit": b"m"}


def test_add_from_iterator_that_queries_table(mem_db: DBConnection):
    source = mem_db.create_table("source", data=pa.table({"id": range(16)}))
    target = mem_db.create_table("target", schema=source.schema)

    def batches():
        for _ in range(5):
            yield source.search().limit(10).to_arrow()

    target.add(batches())

    assert target.count_rows() == 50


def test_merge_insert_from_iterator_that_queries_table(mem_db: DBConnection):
    source = mem_db.create_table("source", data=pa.table({"id": range(16)}))
    target = mem_db.create_table("target", data=pa.table({"id": range(10)}))

    def batches():
        for offset in (8, 12):
            yield source.to_arrow().slice(offset, 4)

    target.merge_insert("id").when_not_matched_insert_all().execute(batches())

    assert target.count_rows() == 16


def test_create_table_from_iterator_that_queries_table(mem_db: DBConnection):
    source = mem_db.create_table("source", data=pa.table({"id": range(16)}))

    def batches():
        yield source.search().limit(10).to_arrow()

    target = mem_db.create_table("target", data=batches())

    assert target.count_rows() == 10


def test_iterator_with_all_null_first_batch_uses_table_types(mem_db: DBConnection):
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("note", pa.string()),
            pa.field("tags", pa.list_(pa.string())),
            pa.field("meta", pa.struct([pa.field("a", pa.string())])),
        ]
    )

    def batches(start):
        # Every value in the first batch is null or empty, so it is inferred as
        # null types. The table schema decides the types instead.
        yield [{"id": start, "note": None, "tags": [], "meta": {"a": None}}]
        yield [{"id": start + 1, "note": "hi", "tags": ["x"], "meta": {"a": "b"}}]

    expected = [
        {"id": 2, "note": None, "tags": [], "meta": {"a": None}},
        {"id": 3, "note": "hi", "tags": ["x"], "meta": {"a": "b"}},
    ]

    table = mem_db.create_table("added", schema=schema)
    table.add(batches(2))
    assert table.to_arrow().to_pylist() == expected

    table = mem_db.create_table("created", batches(2), schema=schema)
    assert table.to_arrow().to_pylist() == expected

    table = mem_db.create_table("merged", schema=schema)
    table.merge_insert("id").when_not_matched_insert_all().execute(batches(2))
    assert table.to_arrow().sort_by("id").to_pylist() == expected


def _write_rows(db: DBConnection, operation: str, schema: pa.Schema, rows):
    if operation == "create":
        return db.create_table("t", rows, schema=schema)
    table = db.create_table("t", schema=schema)
    if operation == "add":
        table.add(rows)
    elif operation == "bad_vectors":
        table.add(rows, on_bad_vectors="null")
    elif operation == "merge":
        table.merge_insert("id").when_not_matched_insert_all().execute(rows)
    elif operation == "overwrite":
        table.add(rows, mode="overwrite")
    else:
        table.add(iter([rows[1:], rows[:1]]))
    return table


@pytest.mark.parametrize(
    "operation", ["add", "bad_vectors", "create", "merge", "overwrite", "iterator"]
)
def test_rows_keep_numpy_time_unit_multipliers(mem_db: DBConnection, operation):
    # datetime64[3ms] counts units of three milliseconds: 2 is 6 ms.
    stamp = np.array([2], dtype="datetime64[3ms]")[0]
    span = np.array([2], dtype="timedelta64[3ms]")[0]
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("at", pa.timestamp("ms")),
            ("spans", pa.list_(pa.duration("ms"))),
            ("meta", pa.struct([("took", pa.duration("ms"))])),
        ]
    )
    rows = [
        {"id": 1, "at": stamp, "spans": [span, None], "meta": {"took": span}},
        {
            "id": 2,
            "at": np.datetime64("NaT", "3ms"),
            "spans": np.array([1, 2], dtype="timedelta64[2ms]"),
            "meta": {"took": None},
        },
    ]
    table = _write_rows(mem_db, operation, schema, rows)
    result = table.to_arrow().sort_by("id")
    assert result["at"].cast(pa.int64()).to_pylist() == [6, None]
    assert result["spans"].to_pylist() == [
        [timedelta(milliseconds=6), None],
        [timedelta(milliseconds=2), timedelta(milliseconds=4)],
    ]
    assert result["meta"].to_pylist() == [
        {"took": timedelta(milliseconds=6)},
        {"took": None},
    ]


@pytest.mark.parametrize("with_schema", [False, True])
def test_numpy_time_unit_multipliers_after_empty_and_null_values(
    mem_db: DBConnection, with_schema
):
    span = np.array([2], dtype="timedelta64[3ms]")[0]
    schema = pa.schema(
        [
            ("spans", pa.list_(pa.duration("ms"))),
            ("meta", pa.struct([("took", pa.duration("ms"))])),
            ("items", pa.list_(pa.struct([("took", pa.duration("ms"))]))),
            ("at", pa.timestamp("ns")),
        ]
    )
    rows = [
        {"spans": [], "meta": {"took": None}, "items": [{"took": None}], "at": None},
        {
            "spans": [span],
            "meta": {"took": span},
            "items": [{"took": None}, {"took": span}],
            "at": np.datetime64(5, "ns"),
        },
    ]
    table = mem_db.create_table("t", rows, schema=schema if with_schema else None)
    six = timedelta(milliseconds=6)
    assert table.to_arrow().select(["spans", "meta", "items"]).to_pylist() == [
        {"spans": [], "meta": {"took": None}, "items": [{"took": None}]},
        {
            "spans": [six],
            "meta": {"took": six},
            "items": [{"took": None}, {"took": six}],
        },
    ]


def test_numpy_time_unit_multipliers_in_map_entries(mem_db: DBConnection):
    span = np.array([2], dtype="timedelta64[3ms]")[0]
    schema = pa.schema([("m", pa.map_(pa.string(), pa.duration("ms")))])
    table = mem_db.create_table("t", [{"m": [("k", span)]}], schema=schema)
    assert table.to_arrow()["m"].to_pylist() == [[("k", timedelta(milliseconds=6))]]

    stamp = np.array([2], dtype="datetime64[3ms]")[0]
    schema = pa.schema([("m", pa.map_(pa.timestamp("ms"), pa.string()))])
    table = mem_db.create_table("keys", [{"m": {stamp: "x"}}], schema=schema)
    [[(key, _)]] = table.to_arrow()["m"].to_pylist()
    assert key == datetime(1970, 1, 1, 0, 0, 0, 6000)


@pytest.mark.skipif(not _PANDAS_AVAILABLE, reason="needs pandas")
@pytest.mark.parametrize("as_frame", [False, True])
def test_overwrite_with_a_new_numpy_time_column(mem_db: DBConnection, as_frame):
    import pandas as pd

    span = np.array([2], dtype="timedelta64[3ms]")[0]
    table = mem_db.create_table("t", [{"x": 1}])
    data = [{"x": span}]
    if as_frame:
        data = pd.DataFrame({"x": pd.Series([span], dtype=object)})
    table.add(data, mode="overwrite")
    assert table.to_arrow()["x"].to_pylist() == [timedelta(milliseconds=6)]


def test_numpy_time_unit_multipliers_in_other_sequences(mem_db: DBConnection):
    Pair = namedtuple("Pair", ["start", "end"])
    stamp = np.array([2], dtype="datetime64[3ms]")[0]
    span = np.array([2], dtype="timedelta64[3ms]")[0]
    values = np.empty(1, dtype=object)
    values[0] = stamp
    rows = [{"pair": Pair(stamp, stamp), "spans": {span}}]
    table = mem_db.create_table("rows", rows)
    result = table.to_arrow()
    assert result["pair"].combine_chunks().values.cast(pa.int64()).to_pylist() == [
        6,
        6,
    ]
    assert result["spans"].to_pylist() == [[timedelta(milliseconds=6)]]
    table = mem_db.create_table("columns", {"at": values})
    assert table.to_arrow()["at"].cast(pa.int64()).to_pylist() == [6]


@pytest.mark.parametrize("cell", ["list", "tuple", "array", "big_endian"])
def test_object_column_cells_keep_numpy_time_unit_multipliers(
    mem_db: DBConnection, cell
):
    counts = [0, 2]
    stamps = list(np.array(counts, dtype="datetime64[3ms]"))
    values = {
        "list": stamps,
        "tuple": tuple(stamps),
        "array": np.array(counts, dtype="datetime64[3ms]"),
        "big_endian": np.array(counts, dtype=">M8[3ms]"),
    }[cell]
    events = np.empty(1, dtype=object)
    events[0] = values
    table = mem_db.create_table("t", {"events": events})
    result = table.to_arrow()["events"].combine_chunks()
    assert result.value_lengths().to_pylist() == [2]
    assert result.values.cast(pa.int64()).to_pylist() == [0, 6]


def test_rows_with_numpy_time_unit_multipliers_overflow(mem_db: DBConnection):
    stamp = np.array([2**62], dtype="datetime64[3ms]")[0]
    with pytest.raises(OverflowError, match="Column 'at'"):
        mem_db.create_table("t", [{"at": stamp}])


@pytest.mark.skipif(not _PANDAS_AVAILABLE, reason="needs pandas")
def test_dataframe_object_column_keeps_numpy_time_unit_multipliers(
    mem_db: DBConnection,
):
    import pandas as pd

    stamp = np.array([2], dtype="datetime64[3ms]")[0]
    frame = pd.DataFrame(
        {"at": pd.Series([np.nan, pd.NA, pd.NaT, stamp], dtype=object)}
    )
    table = mem_db.create_table("t", frame)
    assert table.to_arrow()["at"].cast(pa.int64()).to_pylist() == [None] * 3 + [6]


@pytest.mark.parametrize(
    "operation", ["add", "bad_vectors", "create", "merge", "overwrite", "iterator"]
)
@pytest.mark.parametrize(
    "data_type, small, big",
    [
        (pa.uint64(), 1, 2**63 + 1),
        (pa.list_(pa.uint64()), [1], [2, 2**64 - 1]),
        (pa.struct([("x", pa.uint64())]), {"x": 1}, {"x": 2**63 + 1}),
        (pa.map_(pa.string(), pa.uint64()), [("k", 1)], [("k", 2**63 + 1)]),
    ],
    ids=["scalar", "list", "struct", "map"],
)
def test_rows_keep_uint64_above_int64_max(
    mem_db: DBConnection, operation, data_type, small, big
):
    schema = pa.schema([("id", pa.int64()), ("hash", data_type)])
    rows = [{"id": 1, "hash": small}, {"id": 2, "hash": big}, {"id": 3, "hash": None}]
    table = _write_rows(mem_db, operation, schema, rows)
    result = table.to_arrow().sort_by("id")
    assert result["hash"].to_pylist() == [small, big, None]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "operation",
    ["add", "bad_vectors", "create", "merge", "overwrite", "async_add", "async_create"],
)
@pytest.mark.parametrize(
    "data_type, small, big",
    [
        (pa.uint64(), 1, 2**63 + 1),
        (pa.list_(pa.uint64()), [1], [2, 2**64 - 1]),
        (pa.struct([("x", pa.uint64())]), {"x": 1}, {"x": 2**63 + 1}),
        (pa.list_(pa.struct([("x", pa.uint64())])), [{"x": 1}], [{"x": 2**63 + 1}]),
    ],
    ids=["scalar", "list", "struct", "list_struct"],
)
async def test_dataframe_keeps_uint64_above_int64_max(
    tmp_path, operation, data_type, small, big
):
    pd = pytest.importorskip("pandas")
    schema = pa.schema([("id", pa.int64()), ("hash", data_type)])
    df = pd.DataFrame(
        {"id": [1, 2, 3], "hash": pd.Series([small, big, None], dtype=object)}
    )
    if operation.startswith("async_"):
        db = await lancedb.connect_async(tmp_path)
        if operation == "async_create":
            table = await db.create_table("t", df, schema=schema)
        else:
            table = await db.create_table("t", schema=schema)
            await table.add(df)
        result = (await table.to_arrow()).sort_by("id")
    else:
        table = _write_rows(lancedb.connect(tmp_path), operation, schema, df)
        result = table.to_arrow().sort_by("id")
    assert result["hash"].to_pylist() == [small, big, None]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "data_type, values",
    [
        (pa.struct([("h", pa.uint64())]), [{"h": 1}, {"h": 2**63 + 5}]),
        (
            pa.list_(pa.struct([("h", pa.uint64())])),
            [[{"h": 1}], [{"h": 2**63 + 5}], None],
        ),
    ],
    ids=["struct", "list_struct"],
)
async def test_dataframe_to_pandas_roundtrip_keeps_uint64(tmp_path, data_type, values):
    pytest.importorskip("pandas")
    schema = pa.schema([("id", pa.int64()), ("v", data_type)])
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "t",
        pa.table(
            {"id": list(range(len(values))), "v": pa.array(values, type=data_type)}
        ),
    )
    df = table.to_pandas()
    table.add(df)
    copied = db.create_table("t_copy", df, schema=schema)
    assert copied.to_arrow().sort_by("id")["v"].to_pylist() == values
    atable = await (await lancedb.connect_async(tmp_path)).open_table("t")
    await atable.add(df)
    assert await atable.count_rows() == 3 * len(values)


class Uint64Item(LanceModel):
    h: int


class Uint64Row(LanceModel):
    id: int
    u: Optional[int] = None
    many: Optional[List[int]] = None
    item: Optional[Uint64Item] = None
    items: Optional[List[Uint64Item]] = None
    m: Optional[Dict[str, int]] = None


@pytest.mark.parametrize(
    "write", ["create", "add", "add_null", "merge", "iterator", "late"]
)
def test_models_keep_uint64_above_int64_max(mem_db: DBConnection, write):
    """A model declares int as int64, but the table's column can be uint64."""
    big = 2**63 + 5
    item = pa.struct([pa.field("h", pa.uint64(), nullable=False)])
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            ("u", pa.uint64()),
            ("many", pa.list_(pa.uint64())),
            ("item", item),
            ("items", pa.list_(item)),
            ("m", pa.map_(pa.string(), pa.uint64())),
        ]
    )
    values = {"u": big, "many": [1, big], "item": {"h": big}, "items": [{"h": big}]}
    rows = [Uint64Row(id=2, **values, m={"k": big}), Uint64Row(id=1, u=1)]
    if write == "create":
        table = mem_db.create_table("t", rows, schema=schema)
    else:
        table = mem_db.create_table("t", schema=schema)
    if write == "add":
        table.add(rows)
    elif write == "add_null":
        table.add(rows, on_bad_vectors="null")
    elif write == "merge":
        table.merge_insert("id").when_not_matched_insert_all().execute(rows)
    elif write == "iterator":
        table.add(iter([rows[:1], rows[1:]]))
    elif write == "late":
        table.add(iter([rows[1:], rows[:1]]))

    assert table.schema.field("u").type == pa.uint64()
    empty = dict.fromkeys(["many", "item", "items", "m"])
    assert table.to_arrow().sort_by("id").to_pylist() == [
        {"id": 1, "u": 1, **empty},
        {"id": 2, **values, "m": [("k", big)]},
    ]

    # Values that no uint64 column can hold are still rejected.
    for invalid in (-1, 2**64):
        with pytest.raises((ValueError, RuntimeError, OverflowError)):
            table.add([Uint64Row(id=3, u=invalid)])
    assert table.count_rows() == 2


@pytest.mark.parametrize("in_iterator", [False, True])
def test_overwrite_with_models_keeps_uint64(mem_db: DBConnection, in_iterator):
    """An overwrite takes its types from the models unless a value doesn't fit."""
    big = 2**63 + 5
    schema = pa.schema([("id", pa.int64()), ("u", pa.uint64())])
    table = mem_db.create_table("t", schema=schema)

    def overwrite(rows):
        table.add(iter([rows]) if in_iterator else rows, mode="overwrite")
        return table.schema.field("u").type, table.to_arrow()["u"].to_pylist()

    rows = [Uint64Row(id=1, u=big), Uint64Row(id=2, u=1)]
    assert overwrite(rows) == (pa.uint64(), [big, 1])
    assert overwrite(rows[1:]) == (pa.int64(), [1])
    # The column is int64 now, so nothing says that it should be uint64.
    with pytest.raises(OverflowError):
        overwrite(rows)


def test_iterator_of_models_turns_dicts_into_json(mem_db: DBConnection):
    class Row(LanceModel):
        id: int
        info: str

        @field_serializer("info")
        def as_object(self, value):
            return json.loads(value)

    info = pa.field(
        "info", pa.string(), metadata={"ARROW:extension:name": "arrow.json"}
    )
    table = mem_db.create_table("t", schema=pa.schema([("id", pa.int64()), info]))
    table.add([Row(id=1, info='{"k": 1}')], on_bad_vectors="null")
    table.add(iter([[Row(id=2, info='{"k": 2}')]]), on_bad_vectors="null")
    rows = table.to_arrow().sort_by("id")["info"].to_pylist()
    assert [json.loads(row) for row in rows] == [{"k": 1}, {"k": 2}]


def test_dataframe_uint64_pandas_nulls_scalars_and_errors(mem_db: DBConnection):
    pd = pytest.importorskip("pandas")
    big, nan = 2**63 + 5, float("nan")
    u64_schema = pa.schema([("id", pa.int64()), ("u", pa.uint64())])
    for name, vals in [
        ("int64_scalar", [np.int64(1), big, nan, pd.NA, pd.NaT]),
        ("uint64_scalar", [1, np.uint64(big), nan, pd.NA, None]),
    ]:
        table = mem_db.create_table(name, schema=u64_schema)
        table.add(
            pd.DataFrame({"id": range(len(vals)), "u": pd.Series(vals, dtype=object)})
        )
        assert table.to_arrow().sort_by("id")["u"].to_pylist() == [
            1,
            big,
            None,
            None,
            None,
        ]

    st_type = pa.struct([("h", pa.uint64()), ("f", pa.float64()), ("x", pa.int64())])
    st_table = mem_db.create_table("st", schema=pa.schema([("st", st_type)]))
    st_vals = [
        {"h": big, "f": nan, "x": nan},
        {"h": nan, "f": 1.5, "x": 2},
        nan,
        pd.NA,
    ]
    st_table.add(pd.DataFrame({"st": pd.Series(st_vals, dtype=object)}))
    assert st_table.to_arrow()["st"].to_pylist() == [
        {"h": big, "f": None, "x": None},
        {"h": None, "f": 1.5, "x": 2},
        None,
        None,
    ]

    # A NaT cell of a map column is null, too.
    map_type = pa.map_(pa.string(), pa.uint64())
    map_table = mem_db.create_table("map", schema=pa.schema([("m", map_type)]))
    map_table.add(pd.DataFrame({"m": pd.Series([{"a": big}, pd.NaT], dtype=object)}))
    assert map_table.to_arrow()["m"].to_pylist() == [[("a", big)], None]

    # An overwrite orders struct fields the same way for large and small values.
    order_type = pa.struct([("z", pa.uint64()), ("a", pa.string())])
    order_schema = pa.schema([("st", order_type)])
    orders = []
    for name, value in [("small_order", 7), ("big_order", big)]:
        table = mem_db.create_table(name, schema=order_schema)
        table.add(pd.DataFrame({"st": [{"z": value, "a": "x"}]}), mode="overwrite")
        orders.append([field.name for field in table.schema.field("st").type])
    assert orders[0] == orders[1]

    err_table = mem_db.create_table("err", schema=u64_schema)
    for bad in ([-1], [big, -1], [2**64], [big, 2**64], [big, 2.5]):
        df = pd.DataFrame({"id": range(len(bad)), "u": pd.Series(bad, dtype=object)})
        with pytest.raises((OverflowError, ValueError, RuntimeError)):
            err_table.add(df)
        assert err_table.count_rows() == 0

    item = pa.struct([("x", pa.uint64()), ("s", pa.string())])
    items_table = mem_db.create_table(
        "items",
        [{"id": 1, "items": [{"x": 5, "s": "keep"}]}],
        schema=pa.schema([("id", pa.int64()), ("items", pa.list_(item))]),
    )
    partial_df = pd.DataFrame(
        {"id": [1], "items": pd.Series([[{"x": big}]], dtype=object)}
    )
    with pytest.raises(ValueError, match="partially supplies list field"):
        items_table.merge_insert("id").when_matched_update_all().execute(partial_df)


def test_dataframe_scans_uint64_only_after_overflow(mem_db: DBConnection):
    pd = pytest.importorskip("pandas")
    table = mem_db.create_table("t", schema=pa.schema([("u", pa.uint64())]))
    with patch(
        "lancedb.table._overflows_inference", wraps=lancedb.table._overflows_inference
    ) as scan:
        table.add(pd.DataFrame({"u": pd.Series([1, None], dtype=object)}))
        assert scan.call_count == 0
        table.add(pd.DataFrame({"u": pd.Series([2**63, None], dtype=object)}))
        assert scan.call_count == 1
    assert table.count_rows() == 4


def test_dataframe_uint64_retry_keeps_errors_and_values(mem_db: DBConnection):
    pd = pytest.importorskip("pandas")
    struct_type = pa.struct([("h", pa.uint64()), ("x", pa.int64())])
    schema = pa.schema([("v", struct_type)])
    table = mem_db.create_table("bytes_keys", schema=schema)
    table.add(pd.DataFrame({"v": [{b"h": 7, b"x": 1}]}))
    for row in ({b"h": 2**63, b"x": 1}, {b"h": 2**63, "x": 1}):
        for mode in ("append", "overwrite"):
            with pytest.raises(OverflowError):
                table.add(pd.DataFrame({"v": [row]}), mode=mode)
    assert table.to_arrow()["v"].to_pylist() == [{"h": 7, "x": 1}]

    # An overflow in another column is not retried.
    table = mem_db.create_table(
        "other", schema=pa.schema([("u", pa.uint64()), ("i", pa.int64())])
    )
    df = pd.DataFrame({"u": [1], "i": [2**63]}, dtype=object)
    with patch("lancedb.table._set_map_columns") as convert_again:
        with pytest.raises(OverflowError):
            table.add(df)
    convert_again.assert_not_called()


@pytest.mark.asyncio
async def test_async_add_converts_dataframe_off_loop(tmp_path):
    pd = pytest.importorskip("pandas")
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("t", schema=pa.schema([("u", pa.uint64())]))
    loop_thread = threading.get_ident()
    threads = []
    rows_to_arrow = lancedb.table._rows_to_arrow

    def record_thread(*args, **kwargs):
        threads.append(threading.get_ident())
        return rows_to_arrow(*args, **kwargs)

    with patch("lancedb.table._rows_to_arrow", side_effect=record_thread):
        await table.add(pd.DataFrame({"u": pd.Series([1, None], dtype=object)}))
    assert threads and loop_thread not in threads


@pytest.mark.parametrize("operation", ["add", "bad_vectors", "create", "merge"])
@pytest.mark.parametrize("kind", ["timestamp", "duration", "list", "struct", "map"])
def test_rows_keep_nanoseconds(mem_db: DBConnection, operation, kind):
    pd = pytest.importorskip("pandas")
    ns = pa.timestamp("ns")
    precise = pd.Timestamp("2020-01-01 01:02:03.004567891")
    plain = datetime(2020, 1, 1, 1, 2, 3, 4567)
    seconds = np.datetime64("2020-01-01T01:02:03", "s")
    data_type, precise_value, plain_value = {
        "timestamp": (ns, precise, plain),
        "duration": (pa.duration("ns"), pd.Timedelta(1001), timedelta(microseconds=1)),
        "list": (pa.list_(ns), [precise, None, plain], [plain]),
        # Arrow cannot convert the NumPy scalar to nanoseconds.
        "struct": (
            pa.struct([("x", ns), ("y", ns)]),
            {"x": precise, "y": seconds},
            {"x": plain, "y": seconds},
        ),
        "map": (pa.map_(pa.string(), ns), [("k", precise)], [("k", plain)]),
    }[kind]
    schema = pa.schema([("id", pa.int64()), ("value", data_type)])
    rows = [
        {"id": 1, "value": precise_value},
        {"id": 2, "value": plain_value},
        {"id": 3, "value": None},
    ]
    table = _write_rows(mem_db, operation, schema, rows)
    result = table.to_arrow().sort_by("id")["value"].to_pylist()
    assert result == [precise_value, plain_value, None]


@pytest.mark.parametrize("operation", ["add", "bad_vectors", "create", "merge"])
def test_models_keep_nanoseconds(mem_db: DBConnection, operation):
    pd = pytest.importorskip("pandas")

    class Inner(BaseModel):
        time: datetime

    class Row(LanceModel):
        id: int
        time: Optional[datetime] = None
        span: Optional[timedelta] = None
        times: Optional[List[datetime]] = None
        inner: Optional[Inner] = None
        by_name: Optional[Dict[str, datetime]] = None
        by_time: Optional[Dict[datetime, datetime]] = None
        by_span: Optional[Dict[timedelta, str]] = None

    ns = pa.timestamp("ns")
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("time", ns),
            ("span", pa.duration("ns")),
            ("times", pa.list_(ns)),
            ("inner", pa.struct([("time", ns)])),
            ("by_name", pa.map_(pa.string(), ns)),
            ("by_time", pa.map_(ns, ns)),
            ("by_span", pa.map_(pa.duration("ns"), pa.string())),
        ]
    )
    precise = pd.Timestamp("2020-01-01 01:02:03.004567891")
    plain = datetime(2020, 1, 1, 1, 2, 3, 4567)
    rows = [
        Row(
            id=1,
            time=precise,
            span=pd.Timedelta(1001),
            times=[precise, plain],
            inner=Inner(time=precise),
            by_name={"k": precise},
            by_time={precise: precise},
            by_span={pd.Timedelta(1001): "k"},
        ),
        Row(id=2, time=plain),
    ]
    table = _write_rows(mem_db, operation, schema, rows)
    assert table.to_arrow().sort_by("id").to_pylist() == [
        {
            "id": 1,
            "time": precise,
            "span": pd.Timedelta(1001),
            "times": [precise, plain],
            "inner": {"time": precise},
            "by_name": [("k", precise)],
            "by_time": [(precise, precise)],
            "by_span": [(pd.Timedelta(1001), "k")],
        },
        {
            "id": 2,
            "time": plain,
            "span": None,
            "times": None,
            "inner": None,
            "by_name": None,
            "by_time": None,
            "by_span": None,
        },
    ]


def test_model_struct_from_pairs_is_still_accepted(mem_db: DBConnection):
    pd = pytest.importorskip("pandas")

    class Inner(BaseModel):
        time: datetime

    class Row(LanceModel):
        id: int
        inner: Inner

    precise = pd.Timestamp("2020-01-01 01:02:03.004567891")
    inner_type = pa.struct([("time", pa.timestamp("ns"))])
    schema = pa.schema([("id", pa.int64()), ("inner", inner_type)])
    # Arrow also reads a list of pairs as a struct.
    rows = [Row.model_construct(id=1, inner=[("time", precise)])]
    table = _write_rows(mem_db, "add", schema, rows)
    assert table.count_rows("inner is not null") == 1


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="PyArrow has no JSON type")
@pytest.mark.parametrize("operation", ["add", "bad_vectors", "create", "merge"])
def test_nanosecond_column_does_not_change_model_json(tmp_path, operation):
    class Row(LanceModel):
        id: int
        time: datetime
        info: str

    def write(unit):
        schema = pa.schema(
            [("id", pa.int64()), ("time", pa.timestamp(unit)), ("info", pa.json_())]
        )
        row = Row.model_construct(id=1, time=datetime(2020, 1, 1), info={"k": 1})
        db = lancedb.connect(tmp_path / unit)
        try:
            return _write_rows(db, operation, schema, [row]).to_arrow()["info"]
        except Exception as error:
            return type(error), str(error)

    expected = write("us")
    assert isinstance(expected, tuple) == (operation == "add")
    assert write("ns") == expected


@pytest.mark.parametrize("operation", ["add", "bad_vectors", "create", "merge"])
@pytest.mark.parametrize("container", ["columnar", "masked", "frame", "frame_nat"])
def test_object_columns_keep_nanoseconds(mem_db: DBConnection, operation, container):
    pd = pytest.importorskip("pandas")
    precise = pd.Timestamp("2020-01-01 01:02:03.004567891")
    plain = datetime(2020, 1, 1, 1, 2, 3, 4567)
    schema = pa.schema([("id", pa.int64()), ("time", pa.timestamp("ns"))])
    missing = {"frame": float("nan"), "frame_nat": pd.NaT}.get(container)
    times = np.array([precise, plain, missing], dtype=object)
    if container == "masked":
        times = np.ma.masked_array([precise, plain, precise], [0, 0, 1], dtype=object)
    data = {"id": np.arange(3), "time": times}
    if container.startswith("frame"):
        data = pd.DataFrame({**data, "time": pd.Series(times, dtype=object)})
    table = _write_rows(mem_db, operation, schema, data)
    result = table.to_arrow().sort_by("id")["time"].to_pylist()
    assert result == [precise, plain, None]


@pytest.mark.parametrize("kind", ["struct", "list", "list_na", "map"])
def test_nested_object_columns_keep_nanoseconds(mem_db: DBConnection, kind):
    pd = pytest.importorskip("pandas")
    ns = pa.timestamp("ns")
    precise = pd.Timestamp("2020-01-01 01:02:03.004567891")
    nan = float("nan")
    data_type, values, expected = {
        "struct": (
            pa.struct([("x", ns)]),
            [{"x": precise}, {"x": nan}, pd.NA, pd.NaT],
            [{"x": precise}, {"x": None}, None, None],
        ),
        "list": (pa.list_(ns), [[precise, nan], nan], [[precise, None], None]),
        "list_na": (pa.list_(ns), [[precise, pd.NA]], [[precise, None]]),
        "map": (
            pa.map_(pa.string(), ns),
            [{"k": precise}, nan],
            [[("k", precise)], None],
        ),
    }[kind]
    schema = pa.schema([("id", pa.int64()), ("value", data_type)])
    column = pd.Series(values, dtype=object)
    data = pd.DataFrame({"id": range(len(values)), "value": column})
    table = _write_rows(mem_db, "add", schema, data)
    assert table.to_arrow().sort_by("id")["value"].to_pylist() == expected


def test_columnar_2d_object_array_keeps_nanoseconds(mem_db: DBConnection):
    pd = pytest.importorskip("pandas")
    precise = pd.Timestamp("2020-01-01 01:02:03.004567891")
    schema = pa.schema([("times", pa.list_(pa.timestamp("ns"), 2))])
    times = np.array([[precise, None], [None, precise]], dtype=object)
    table = _write_rows(mem_db, "add", schema, {"times": times})
    assert table.to_arrow()["times"].to_pylist() == times.tolist()


def test_nanoseconds_do_not_change_other_object_values(mem_db: DBConnection):
    pd = pytest.importorskip("pandas")
    ns = pa.timestamp("ns")
    precise = pd.Timestamp("2020-01-01 01:02:03.004567891")

    # Only a DataFrame turns NaN into null.
    struct = pa.struct([("time", ns), ("x", pa.float64())])
    values = np.array([{"time": precise, "x": float("nan")}], dtype=object)
    table = mem_db.create_table("nan", schema=pa.schema([("value", struct)]))
    table.add({"value": values})
    [value] = table.to_arrow()["value"].to_pylist()
    assert value["time"] == precise
    assert np.isnan(value["x"])

    # Arrow reads other numbers as microseconds beside a Timestamp.
    values = pd.Series([precise, 5.5, float("nan")], dtype=object)
    schema = pa.schema([("not_supplied", ns), ("time", ns)])
    table = mem_db.create_table("number", schema=schema)
    table.add(pd.DataFrame({"time": values}))
    times = table.to_arrow()["time"].cast(pa.int64()).to_pylist()
    assert times == [1577840523004567000, 5000, None]


def test_rows_keep_nanoseconds_beside_a_set(mem_db: DBConnection):
    pd = pytest.importorskip("pandas")
    ns = pa.timestamp("ns")
    precise = pd.Timestamp("2020-01-01 01:02:03.004567891")
    seconds = np.datetime64("2020-01-01T01:02:03", "s")
    data_type = pa.struct([("x", pa.list_(ns)), ("y", ns)])
    schema = pa.schema([("id", pa.int64()), ("value", data_type)])
    rows = [{"id": 1, "value": {"x": {seconds}, "y": precise}}]
    table = _write_rows(mem_db, "add", schema, rows)
    expected = [{"x": [seconds], "y": precise}]
    assert table.to_arrow()["value"].to_pylist() == expected


@pytest.mark.parametrize("operation", ["add", "create"])
@pytest.mark.parametrize("kind", ["integer", "map", "frame", "columnar", "model"])
def test_iterator_batches_keep_the_unit_of_the_first(
    mem_db: DBConnection, operation, kind
):
    # Later batches are cast to the type of the first one, so its unit decides
    # what an integer means.
    pd = pytest.importorskip("pandas")
    ns = pa.timestamp("ns")
    plain = datetime(2020, 1, 1, 1, 2, 3, 4567)
    precise = pd.Timestamp("2020-01-01 01:02:03.004567891")
    five_microseconds = datetime(1970, 1, 1, 0, 0, 0, 5)

    class Row(LanceModel):
        id: int
        value: datetime

    data_type, first, second, expected = {
        "integer": (ns, plain, 5, [plain, five_microseconds]),
        "map": (
            pa.map_(pa.string(), ns),
            {"k": np.datetime64(plain, "us")},
            {"k": precise},
            [[("k", plain)], [("k", plain)]],
        ),
    }.get(kind, (ns, precise, 5, [plain, five_microseconds]))
    schema = pa.schema([("id", pa.int64()), ("value", data_type)])
    batches = [[{"id": 1, "value": first}], [{"id": 2, "value": second}]]
    if kind == "frame":
        batches = [pd.DataFrame(rows, dtype=object) for rows in batches]
    elif kind == "columnar":
        batches = [
            {name: np.array([value], dtype=object) for name, value in row.items()}
            for [row] in batches
        ]
    elif kind == "model":
        batches[0] = [Row(**batches[0][0])]
    table = _write_rows(mem_db, operation, schema, iter(batches))
    assert table.to_arrow().sort_by("id")["value"].to_pylist() == expected


def test_overwrite_with_nanosecond_rows_infers_microseconds(mem_db: DBConnection):
    pd = pytest.importorskip("pandas")
    schema = pa.schema([("id", pa.int64()), ("time", pa.timestamp("ns"))])
    rows = [{"id": 1, "time": pd.Timestamp("2020-01-01 01:02:03.004567891")}]
    table = _write_rows(mem_db, "overwrite", schema, rows)
    assert table.schema.field("time").type == pa.timestamp("us")


@pytest.mark.parametrize("operation", ["add", "merge"])
def test_naive_nanosecond_rows_match_datetimes(mem_db: DBConnection, operation):
    # The nanoseconds must not change how a value without a time zone is read.
    pd = pytest.importorskip("pandas")
    precise = pd.Timestamp("2020-07-01 01:02:03.004567891")
    data_type = pa.timestamp("ns", "America/New_York")
    schema = pa.schema([("id", pa.int64()), ("time", data_type)])
    rows = [
        {"id": 1, "time": precise},
        {"id": 2, "time": datetime(2020, 7, 1, 1, 2, 3, 4567)},
    ]
    table = _write_rows(mem_db, operation, schema, rows)
    times = table.to_arrow().sort_by("id")["time"].cast(pa.int64()).to_pylist()
    assert times[0] - times[1] == 891


@pytest.mark.parametrize("as_models", [False, True])
def test_merge_insert_matches_nanosecond_keys_read_as_rows(
    mem_db: DBConnection, as_models
):
    pytest.importorskip("pandas")

    class Tick(LanceModel):
        time: datetime
        price: float

    times = pa.array([1577840523004567891, 1577840523004567999], pa.timestamp("ns"))
    table = mem_db.create_table("t", pa.table({"time": times, "price": [1.0, 2.0]}))
    if as_models:
        rows = table.search().to_pydantic(Tick)
        for row in rows:
            row.price *= 10
    else:
        rows = [{**row, "price": row["price"] * 10} for row in table.search().to_list()]
    result = (
        table.merge_insert("time")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(rows)
    )
    assert (result.num_updated_rows, result.num_inserted_rows) == (2, 0)
    assert sorted(table.to_arrow()["price"].to_pylist()) == [10.0, 20.0]


@pytest.mark.parametrize("value", [-1, 2**64])
def test_rows_reject_values_outside_uint64(mem_db: DBConnection, value):
    schema = pa.schema([("id", pa.int64()), ("hash", pa.uint64())])
    table = mem_db.create_table("t", schema=schema)
    for rows in (
        [{"id": 1, "hash": value}],
        [{"id": 1, "hash": 2**63 + 1}, {"id": 2, "hash": value}],
    ):
        with pytest.raises((OverflowError, ValueError, RuntimeError)):
            table.add(rows)
        assert table.count_rows() == 0


@pytest.mark.parametrize("value", [6, 2**63 + 1])
@pytest.mark.parametrize(
    "sibling_type, sibling",
    [
        (pa.string(), "keep"),
        (pa.map_(pa.string(), pa.string()), [("k", "keep")]),
    ],
    ids=["string", "map"],
)
def test_merge_rejects_partial_list_items_with_uint64(
    mem_db: DBConnection, sibling_type, sibling, value
):
    item = pa.struct([("x", pa.uint64()), ("s", sibling_type)])
    schema = pa.schema([("id", pa.int64()), ("items", pa.list_(item))])
    rows = [{"id": 1, "items": [{"x": 5, "s": sibling}]}]
    table = mem_db.create_table("t", rows, schema=schema)
    merge = table.merge_insert("id").when_matched_update_all()
    with pytest.raises(ValueError, match="partially supplies list field"):
        merge.execute([{"id": 1, "items": [{"x": value}]}])
    assert table.to_arrow().to_pylist() == rows


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
def test_merge_with_json_rejects_partial_list_items(mem_db: DBConnection):
    item = pa.struct([("x", pa.int64()), ("s", pa.string())])
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("payload", pa.json_()),
            ("items", pa.list_(item)),
        ]
    )
    rows = [
        {
            "id": 1,
            "payload": {"old": True},
            "items": [{"x": 5, "s": "keep"}],
        }
    ]
    table = mem_db.create_table("json_partial_list_merge", rows, schema=schema)
    before = table.to_arrow()

    merge = table.merge_insert("id").when_matched_update_all()
    with pytest.raises(ValueError, match="partially supplies list field"):
        merge.execute([{"id": 1, "payload": {"new": True}, "items": [{"x": 6}]}])
    assert table.to_arrow() == before


def test_add_null_struct_with_required_child(mem_db: DBConnection):
    required = pa.struct([pa.field("x", pa.int64(), nullable=False)])
    table = mem_db.create_table("t", schema=pa.schema([("meta", required)]))
    # The input marks the child as nullable and has a null under the null struct.
    meta = pa.StructArray.from_arrays(
        [pa.array([1, None])], names=["x"], mask=pa.array([False, True])
    )
    table.add(pa.table({"meta": meta}))
    assert table.to_arrow()["meta"].to_pylist() == [{"x": 1}, None]

    with pytest.raises((ValueError, RuntimeError), match="non-nullable"):
        table.add(pa.table({"meta": [{"x": None}, {"x": 1}]}))
    assert table.count_rows() == 2


def test_iterator_null_struct_child_rejects_later_children(mem_db: DBConnection):
    meta = pa.struct([pa.field("a", pa.string()), pa.field("b", pa.int64())])
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("note", pa.string()),
            pa.field("meta", meta),
        ]
    )
    second = {"id": 2, "note": "n", "meta": {"a": "x", "b": 2}}
    # Only the first batch decides the stream schema. A child that appears in a
    # later batch would be cast away, so the write fails instead.
    cases = [
        {"id": 1, "note": "n", "meta": {"a": None}},
        # The null column is outside the struct that gains a child.
        {"id": 1, "note": None, "meta": {"a": "x"}},
    ]
    for i, row in enumerate(cases):
        table = mem_db.create_table(f"added_{i}", schema=schema)
        with pytest.raises((ValueError, RuntimeError), match="not in the first batch"):
            table.add(iter([[row], [second]]))
        assert table.count_rows() == 0

        with pytest.raises((ValueError, RuntimeError), match="not in the first batch"):
            mem_db.create_table(f"created_{i}", iter([[row], [second]]), schema=schema)


@pytest.mark.parametrize("operation", ["add", "create"])
def test_iterator_rejects_child_growth_under_another_list_kind(
    mem_db: DBConnection, operation
):
    a = pa.struct([("a", pa.string())])
    ab = pa.struct([("a", pa.string()), ("b", pa.int64())])
    schema = pa.schema([("note", pa.string()), ("items", pa.list_(a))])
    first = pa.record_batch(
        {"note": [None], "items": pa.array([[{"a": "seed"}]], type=pa.list_(a))}
    )
    second = pa.record_batch(
        {
            "note": ["hi"],
            "items": pa.array([[{"a": "x", "b": 2}]], type=pa.large_list(ab)),
        }
    )
    with pytest.raises((ValueError, RuntimeError), match="not in the first batch"):
        if operation == "add":
            table = mem_db.create_table("t", schema=schema)
            table.add(iter([first, second]))
        else:
            mem_db.create_table("t", iter([first, second]), schema=schema)
    if operation == "add":
        assert table.count_rows() == 0


@pytest.mark.parametrize("operation", ["add", "create"])
def test_iterator_rejects_child_growth_in_a_map_key(mem_db: DBConnection, operation):
    a = pa.struct([("a", pa.string())])
    ab = pa.struct([("a", pa.string()), ("b", pa.int64())])
    schema = pa.schema([("note", pa.string()), ("items", pa.map_(a, pa.int64()))])
    first = pa.record_batch(
        {
            "note": [None],
            "items": pa.array([[({"a": "seed"}, 1)]], type=pa.map_(a, pa.int64())),
        }
    )
    second = pa.record_batch(
        {
            "note": ["hi"],
            "items": pa.array(
                [[({"a": "x", "b": 2}, 2)]], type=pa.map_(ab, pa.int64())
            ),
        }
    )
    with pytest.raises((ValueError, RuntimeError), match="not in the first batch"):
        if operation == "add":
            table = mem_db.create_table("t", schema=schema)
            table.add(iter([first, second]))
        else:
            mem_db.create_table("t", iter([first, second]), schema=schema)
    if operation == "add":
        assert table.count_rows() == 0


@pytest.mark.parametrize("operation", ["add", "create"])
def test_iterator_rejects_duplicate_struct_children(mem_db: DBConnection, operation):
    point = pa.struct([("x", pa.int64())])
    schema = pa.schema([("note", pa.string()), ("point", point)])
    first = pa.record_batch(
        {"note": [None], "point": pa.StructArray.from_arrays([[0]], names=["x"])}
    )
    # The cast to the stream schema would keep only the first x.
    second = pa.record_batch(
        {
            "note": ["n"],
            "point": pa.StructArray.from_arrays([[1], [2]], names=["x", "x"]),
        }
    )
    with pytest.raises((ValueError, RuntimeError), match="more than once"):
        if operation == "add":
            table = mem_db.create_table("t", schema=schema)
            table.add(iter([first, second]))
        else:
            mem_db.create_table("t", iter([first, second]), schema=schema)
    if operation == "add":
        assert table.count_rows() == 0


@pytest.mark.parametrize("as_reader", [False, True])
@pytest.mark.parametrize("view", [pa.list_view, pa.large_list_view])
def test_create_table_converts_list_views(mem_db: DBConnection, view, as_reader):
    plain = pa.list_ if view is pa.list_view else pa.large_list
    rows = [[1, 2], None, [], [3]]
    data = pa.table({"items": pa.array(rows, type=view(pa.int64()))})

    def source():
        return data.to_reader() if as_reader else data

    table = mem_db.create_table("t", source())
    assert table.schema.field("items").type == plain(pa.int64())
    assert table.to_arrow()["items"].to_pylist() == rows

    table.add(source(), mode="overwrite")
    assert table.schema.field("items").type == plain(pa.int64())
    assert table.to_arrow()["items"].to_pylist() == rows


@pytest.mark.asyncio
async def test_create_table_converts_nested_list_views_async(
    mem_db_async: AsyncConnection,
):
    item_type = pa.struct([("tags", pa.list_view(pa.string()))])
    rows = [{"tags": ["a", "b"]}, {"tags": None}]
    batch = pa.record_batch({"item": pa.array(rows, type=item_type)})
    table = await mem_db_async.create_table("t", batch)
    assert (await table.to_arrow())["item"].to_pylist() == rows


@pytest.mark.parametrize("operation", ["add", "create"])
@pytest.mark.parametrize("view", [pa.list_view, pa.large_list_view])
def test_iterator_keeps_list_view_values(mem_db: DBConnection, operation, view):
    schema = pa.schema([("note", pa.string()), ("items", pa.list_(pa.int64()))])
    first = pa.record_batch(
        {"note": [None], "items": pa.array([[1]], type=pa.list_(pa.int64()))}
    )
    second = pa.record_batch(
        {"note": ["hi"], "items": pa.array([[2, 3]], type=view(pa.int64()))}
    )
    if operation == "add":
        table = mem_db.create_table("t", schema=schema)
        table.add(iter([first, second]))
    else:
        table = mem_db.create_table("t", iter([first, second]), schema=schema)
    assert table.to_arrow()["items"].to_pylist() == [[1], [2, 3]]


@pytest.mark.parametrize("operation", ["add", "create", "create_inferred", "merge"])
@pytest.mark.parametrize("view", [pa.list_view, pa.large_list_view])
@pytest.mark.parametrize("view_first", [False, True])
def test_iterator_keeps_list_view_values_without_null_inference(
    mem_db, operation, view, view_first
):
    schema = pa.schema([("id", pa.int64()), ("items", pa.list_(pa.int64()))])
    plain = pa.record_batch({"id": [1], "items": [[1]]})
    viewed = pa.record_batch(
        {"id": [2, 3], "items": pa.array([[2, 3], [4]], type=view(pa.int64()))}
    )
    batches = iter([viewed, plain] if view_first else [plain, viewed])
    if operation == "create":
        table = mem_db.create_table("t", batches, schema=schema)
    elif operation == "create_inferred":
        table = mem_db.create_table("t", batches)
    else:
        table = mem_db.create_table("t", schema=schema)
        if operation == "add":
            table.add(batches)
        else:
            table.merge_insert("id").when_not_matched_insert_all().execute(batches)
    assert table.to_arrow().sort_by("id")["items"].to_pylist() == [[1], [2, 3], [4]]


@pytest.mark.parametrize("view", [pa.list_view, pa.large_list_view])
@pytest.mark.parametrize("operation", ["add", "create", "merge"])
@pytest.mark.parametrize("view_first", [False, True])
def test_list_view_batch_rejects_later_struct_child(
    mem_db, view, operation, view_first
):
    a = pa.struct([("a", pa.int64())])
    ab = pa.struct([("a", pa.int64()), ("b", pa.int64())])
    schema = pa.schema(
        [("id", pa.int64()), ("items", pa.list_(pa.int64())), ("point", ab)]
    )
    view_type = view(pa.int64())
    list_type = pa.list_(pa.int64())
    first = pa.record_batch(
        {
            "id": [1],
            "items": pa.array([[0]], type=view_type if view_first else list_type),
            "point": pa.array([{"a": 10}], type=a),
        }
    )
    second = pa.record_batch(
        {
            "id": [2, 3],
            "items": pa.array([[1], [2]], type=list_type if view_first else view_type),
            "point": pa.array([{"a": 20, "b": 200}, {"a": 30, "b": 300}], type=ab),
        }
    )
    with pytest.raises((ValueError, RuntimeError), match="not in the first batch"):
        if operation == "create":
            mem_db.create_table("t", iter([first, second]), schema=schema)
        else:
            table = mem_db.create_table("t", schema=schema)
            if operation == "add":
                table.add(iter([first, second]))
            else:
                table.merge_insert("id").when_not_matched_insert_all().execute(
                    iter([first, second])
                )
    if operation != "create":
        assert mem_db.open_table("t").count_rows() == 0


def test_null_struct_beside_a_nested_vector(mem_db: DBConnection):
    """PyArrow leaves an empty list under a null struct, which is no vector."""
    vector = pa.list_(pa.float32(), 2)
    chunk = pa.struct(
        [
            pa.field("text", pa.string()),
            pa.field("vector", vector),
            pa.field("inner", pa.struct([pa.field("vector", vector)])),
            pa.field("page", pa.int64(), nullable=False),
        ]
    )
    schema = pa.schema([("id", pa.int64()), ("chunk", chunk)])
    full = {"text": "a", "vector": [1.0, 2.0], "inner": {"vector": [3.0, 4.0]}}
    rows = [
        {"id": 1, "chunk": {**full, "page": 5}},
        {"id": 2, "chunk": {**full, "inner": None, "page": 6}},
        {"id": 3, "chunk": None},
    ]

    created = mem_db.create_table("created", rows, schema=schema)
    assert created.to_arrow().to_pylist() == rows

    merged = mem_db.create_table("merged", schema=schema)
    merged.merge_insert("id").when_not_matched_insert_all().execute(rows)
    assert merged.to_arrow().sort_by("id").to_pylist() == rows

    added = mem_db.create_table("added", schema=schema)
    added.add(rows, on_bad_vectors="null")
    assert added.to_arrow().to_pylist() == rows

    rows[0]["chunk"]["vector"] = [1.0]
    with pytest.raises(Exception, match="expected size"):
        mem_db.create_table("invalid", rows, schema=schema)


@pytest.mark.parametrize("write", ["create", "add", "add_null", "merge", "slice"])
def test_null_struct_in_a_list_beside_a_vector(mem_db: DBConnection, write):
    """Lists and maps can hold null structs too, next to structs with a vector."""
    chunk = pa.struct(
        [
            pa.field("vector", pa.list_(pa.float32(), 2)),
            pa.field("page", pa.int64(), nullable=False),
        ]
    )
    outer = pa.struct([pa.field("chunk", chunk)])
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("list", pa.list_(chunk)),
            pa.field("large", pa.large_list(chunk)),
            pa.field("fixed", pa.list_(chunk, 2)),
            pa.field("nested", pa.list_(pa.list_(outer))),
            pa.field("map", pa.map_(pa.string(), chunk)),
        ]
    )
    full = {"vector": [1.0, 2.0], "page": 5}
    row = {
        "list": [full, None],
        "large": [None, full],
        "fixed": [None, full],
        "nested": [[{"chunk": None}, None], None, [{"chunk": full}]],
        "map": [("a", None), ("b", full)],
    }
    rows = [{"id": 1, **row}, {"id": 2, **dict.fromkeys(row)}, {"id": 3, **row}]

    if write == "create":
        table = mem_db.create_table("t", rows, schema=schema)
    else:
        table = mem_db.create_table("t", schema=schema)
    if write == "add":
        table.add(rows)
    elif write == "add_null":
        table.add(rows, on_bad_vectors="null")
    elif write == "merge":
        table.merge_insert("id").when_not_matched_insert_all().execute(rows)
    elif write == "slice":
        # PyArrow can't infer maps from a list of dicts, so leave the column out.
        data = pa.Table.from_pylist(
            [{k: v for k, v in r.items() if k != "map"} for r in [*rows, *rows]]
        )
        table.add(data.slice(2, 3))
        rows = [{**r, "map": None} for r in [rows[2], rows[0], rows[1]]]
    assert table.to_arrow().sort_by("id").to_pylist() == sorted(
        rows, key=lambda r: r["id"]
    )

    invalid = [{**rows[0], "list": [{"vector": [1.0], "page": 5}]}]
    with pytest.raises(Exception, match="expected size|FixedSizeList"):
        mem_db.create_table("invalid", invalid, schema=schema)
    assert "invalid" not in mem_db.table_names()


@pytest.mark.parametrize("batches", [1, 2])
def test_merge_insert_null_struct_child_keeps_omitted_children(
    mem_db: DBConnection, batches
):
    meta = pa.struct([pa.field("a", pa.string()), pa.field("b", pa.int64())])
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("meta", meta)])
    table = mem_db.create_table(
        "t",
        pa.Table.from_pylist(
            [{"id": i, "meta": {"a": "old", "b": 42}} for i in range(2)],
            schema=schema,
        ),
    )
    rows = [{"id": i, "meta": {"a": None}} for i in range(2)]
    source = iter([rows]) if batches == 1 else iter([rows[:1], rows[1:]])

    table.merge_insert("id").when_matched_update_all().execute(source)

    assert table.to_arrow().sort_by("id").to_pylist() == [
        {"id": i, "meta": {"a": None, "b": 42}} for i in range(2)
    ]


def test_add_releases_arrow_buffers_without_gc(mem_db: DBConnection):
    """Regression test for https://github.com/lancedb/lancedb/issues/2512."""
    schema = pa.schema([pa.field("x", pa.int64())])
    table = mem_db.create_table("test_add_releases_arrow_buffers", schema=schema)

    class BufferOwner:
        def __init__(self, size: int):
            self.memory = ctypes.create_string_buffer(size)

    owner_refs = []
    gc_was_enabled = gc.isenabled()
    gc.disable()
    try:
        for _ in range(3):
            size = 8 * 1024
            owner = BufferOwner(size)
            arrow_buffer = pa.foreign_buffer(
                ctypes.addressof(owner.memory), size, owner
            )
            array = pa.Array.from_buffers(pa.int64(), 1024, [None, arrow_buffer])
            batch = pa.RecordBatch.from_arrays([array], schema=schema)
            owner_refs.append(weakref.ref(owner))

            table.add(batch)
            del batch, array, arrow_buffer, owner

        assert all(owner_ref() is None for owner_ref in owner_refs)
    finally:
        if gc_was_enabled:
            gc.enable()


def test_add_write_parallelism(mem_db: DBConnection):
    schema = pa.schema([pa.field("id", pa.int64())])
    table = mem_db.create_table("test", schema=schema)

    data = pa.table({"id": list(range(1000))}, schema=schema)
    table.add(data, write_parallelism=4)
    assert len(table) == 1000

    # invalid parallelism is rejected
    with pytest.raises(ValueError, match="write_parallelism"):
        table.add(data, write_parallelism=0)


@pytest.mark.asyncio
async def test_add_write_parallelism_async(mem_db_async: AsyncConnection):
    schema = pa.schema([pa.field("id", pa.int64())])
    table = await mem_db_async.create_table("test", schema=schema)

    data = pa.table({"id": list(range(1000))}, schema=schema)
    await table.add(data, write_parallelism=4)
    assert await table.count_rows() == 1000


def test_add_struct(mem_db: DBConnection):
    # https://github.com/lancedb/lancedb/issues/2114
    schema = pa.schema(
        [
            (
                "stuff",
                pa.struct(
                    [
                        ("b", pa.int64()),
                        ("a", pa.int64()),
                        # TODO: also test subset of nested.
                    ]
                ),
            )
        ]
    )

    # Create test data with fields in same order
    data = [{"stuff": {"b": 1, "a": 2}}]
    # pa.Table.from_pylist() will reorder the fields. We need to make sure
    # we fix the field order later, before casting.
    table = mem_db.create_table("test", schema=schema)
    table.add(data)

    data = [{"stuff": {"b": 4}}]
    table.add(data)

    expected = pa.table(
        {
            "stuff": [{"b": 1, "a": 2}, {"b": 4, "a": None}],
        },
        schema=schema,
    )
    assert table.to_arrow() == expected

    # Also check struct in list
    schema = pa.schema(
        {
            "s_list": pa.list_(
                pa.struct(
                    [
                        ("b", pa.int64()),
                        ("a", pa.int64()),
                    ]
                )
            )
        }
    )
    data = [{"s_list": [{"b": 1, "a": 2}, {"b": 4}]}]
    table = mem_db.create_table("test2", schema=schema)
    table.add(data)

    struct_type = pa.struct(
        [
            ("b", pa.int64()),
            ("a", pa.int64()),
        ]
    )
    expected = pa.table(
        {
            "s_list": [
                [
                    pa.scalar({"b": 1, "a": 2}, type=struct_type),
                    pa.scalar({"b": 4, "a": None}, type=struct_type),
                ]
            ],
        }
    )
    assert table.to_arrow() == expected


def test_add_list_struct_with_omitted_nullable_field(mem_db: DBConnection):
    message = pa.struct(
        [("role", pa.string()), ("content", pa.string()), ("name", pa.string())]
    )
    schema = pa.schema([("id", pa.int64()), ("messages", pa.list_(message))])
    table = mem_db.create_table("chats", schema=schema)

    table.add([{"id": 3, "messages": [{"role": "user", "content": "hi"}]}])

    assert table.to_arrow().to_pylist() == [
        {
            "id": 3,
            "messages": [{"role": "user", "content": "hi", "name": None}],
        }
    ]


def test_add_subschema(mem_db: DBConnection):
    schema = pa.schema(
        [
            pa.field("vector", pa.list_(pa.float32(), 2), nullable=True),
            pa.field("item", pa.string(), nullable=True),
            pa.field("price", pa.float64(), nullable=False),
        ]
    )
    table = mem_db.create_table("test", schema=schema)

    data = {"price": 10.0, "item": "foo"}
    table.add([data])
    data = pa.Table.from_pydict({"price": [2.0], "vector": [[3.1, 4.1]]})
    table.add(data)
    data = {"price": 3.0, "vector": [5.9, 26.5], "item": "bar"}
    table.add([data])

    expected = pa.table(
        {
            "vector": [None, [3.1, 4.1], [5.9, 26.5]],
            "item": ["foo", None, "bar"],
            "price": [10.0, 2.0, 3.0],
        },
        schema=schema,
    )
    assert table.to_arrow() == expected

    data = {"item": "foo"}
    # We can't omit a column if it's not nullable
    with pytest.raises(RuntimeError, match="Append with different schema"):
        table.add([data])

    # We can add it if we make the column nullable
    table.alter_columns(dict(path="price", nullable=True))
    table.add([data])

    expected_schema = pa.schema(
        [
            pa.field("vector", pa.list_(pa.float32(), 2), nullable=True),
            pa.field("item", pa.string(), nullable=True),
            pa.field("price", pa.float64(), nullable=True),
        ]
    )
    expected = pa.table(
        {
            "vector": [None, [3.1, 4.1], [5.9, 26.5], None],
            "item": ["foo", None, "bar", "foo"],
            "price": [10.0, 2.0, 3.0, None],
        },
        schema=expected_schema,
    )
    assert table.to_arrow() == expected


def test_add_nullability(mem_db: DBConnection):
    schema = pa.schema(
        [
            pa.field("vector", pa.list_(pa.float32(), 2), nullable=False),
            pa.field("id", pa.string(), nullable=False),
        ]
    )
    table = mem_db.create_table("test", schema=schema)
    assert table.schema.field("vector").nullable is False

    nullable_schema = pa.schema(
        [
            pa.field("vector", pa.list_(pa.float32(), 2), nullable=True),
            pa.field("id", pa.string(), nullable=True),
        ]
    )
    data = pa.table(
        {
            "vector": [[3.1, 4.1], [5.9, 26.5]],
            "id": ["foo", "bar"],
        },
        schema=nullable_schema,
    )
    # We can add nullable schema if it doesn't actually contain nulls
    table.add(data)

    expected = data.cast(schema)
    assert table.to_arrow() == expected

    data = pa.table(
        {
            "vector": [None],
            "id": ["baz"],
        },
        schema=nullable_schema,
    )
    # We can't add nullable schema if it contains nulls
    with pytest.raises(
        Exception,
        match=(
            "The field `vector` contained null values even though "
            "the field is marked non-null in the schema"
        ),
    ):
        table.add(data)

    # But we can make it nullable
    table.alter_columns(dict(path="vector", nullable=True))
    table.add(data)

    expected_schema = pa.schema(
        [
            pa.field("vector", pa.list_(pa.float32(), 2), nullable=True),
            pa.field("id", pa.string(), nullable=False),
        ]
    )
    expected = pa.table(
        {
            "vector": [[3.1, 4.1], [5.9, 26.5], None],
            "id": ["foo", "bar", "baz"],
        },
        schema=expected_schema,
    )
    assert table.to_arrow() == expected


@pytest.fixture
def pydantic_model_table(mem_db: DBConnection):
    # https://github.com/lancedb/lancedb/issues/562

    class Metadata(BaseModel):
        source: str
        timestamp: datetime

    class Document(BaseModel):
        content: str
        meta: Metadata

    class LanceSchema(LanceModel):
        id: str
        vector: Vector(2)
        li: List[int]
        payload: Document

    tbl = mem_db.create_table("mytable", schema=LanceSchema, mode="overwrite")
    expected = LanceSchema(
        id="id",
        vector=[0.0, 0.0],
        li=[1, 2, 3],
        payload=Document(
            content="foo", meta=Metadata(source="bar", timestamp=datetime.now())
        ),
    )
    add_res = tbl.add([expected])
    return tbl, LanceSchema, expected, add_res


def test_add_pydantic_model(pydantic_model_table):
    tbl, LanceSchema, expected, add_res = pydantic_model_table
    assert tbl.schema == LanceSchema.to_arrow_schema()
    assert add_res.version == 2

    result = tbl.search([0.0, 0.0]).limit(1).to_pydantic(LanceSchema)[0]
    assert result == expected


def test_add_pydantic_model_pandas(pydantic_model_table):
    pytest.importorskip("pandas")
    tbl, _, _, _ = pydantic_model_table
    flattened = tbl.search([0.0, 0.0]).limit(1).to_pandas(flatten=1)
    assert len(flattened.columns) == 6  # _distance is automatically added

    really_flattened = tbl.search([0.0, 0.0]).limit(1).to_pandas(flatten=True)
    assert len(really_flattened.columns) == 7


@pytest.mark.asyncio
async def test_add_async(mem_db_async: AsyncConnection):
    table = await mem_db_async.create_table(
        "test",
        data=[
            {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
            {"vector": [5.9, 26.5], "item": "bar", "price": 20.0},
        ],
    )
    assert await table.count_rows() == 2
    add_res = await table.add(
        data=[
            {"vector": [10.0, 11.0], "item": "baz", "price": 30.0},
        ],
    )
    assert add_res.version == 2
    assert await table.count_rows() == 3


@pytest.mark.asyncio
async def test_add_recordbatch_list_async(mem_db_async: AsyncConnection):
    table = await mem_db_async.create_table("test", [{"id": 0}])
    batch1 = pa.record_batch({"id": [1]})
    batch2 = pa.record_batch({"id": [2, 3]})

    await table.add([batch1, batch2])

    assert await table.to_arrow() == pa.table({"id": [0, 1, 2, 3]})


def test_add_overwrite_infers_vector_schema(mem_db: DBConnection):
    """Overwrite should infer vector columns the same way create_table does.

    Regression test for https://github.com/lancedb/lancedb/issues/3183
    """
    table = mem_db.create_table(
        "test_overwrite_vec",
        data=[
            {"vector": [1.0, 2.0, 3.0, 4.0], "item": "foo"},
            {"vector": [5.0, 6.0, 7.0, 8.0], "item": "bar"},
        ],
    )
    # create_table infers vector as fixed_size_list<float32, 4>
    original_type = table.schema.field("vector").type
    assert pa.types.is_fixed_size_list(original_type)

    # overwrite with plain Python lists (PyArrow infers list<double>)
    table.add(
        [
            {"vector": [10.0, 20.0, 30.0, 40.0], "item": "baz"},
        ],
        mode="overwrite",
    )
    # overwrite should infer vector column the same way as create_table
    new_type = table.schema.field("vector").type
    assert pa.types.is_fixed_size_list(new_type), (
        f"Expected fixed_size_list after overwrite, got {new_type}"
    )


def test_add_progress_callback(mem_db: DBConnection):
    table = mem_db.create_table(
        "test",
        data=[{"id": 1}, {"id": 2}],
    )

    updates = []
    table.add([{"id": 3}, {"id": 4}], progress=lambda p: updates.append(dict(p)))

    assert len(table) == 4
    # The done callback always fires, so we should always get at least one.
    assert len(updates) >= 1, "expected at least one progress callback"
    for p in updates:
        assert "output_rows" in p
        assert "output_bytes" in p
        assert "total_rows" in p
        assert "elapsed_seconds" in p
        assert "active_tasks" in p
        assert "total_tasks" in p
        assert "done" in p
    # The last callback should have done=True.
    assert updates[-1]["done"] is True


def test_add_progress_tqdm_like(mem_db: DBConnection):
    """Test that a tqdm-like object gets total set and update() called."""

    class FakeBar:
        def __init__(self):
            self.total = None
            self.n = 0
            self.postfix = None

        def update(self, n):
            self.n += n

        def set_postfix_str(self, s):
            self.postfix = s

        def refresh(self):
            pass

    table = mem_db.create_table(
        "test",
        data=[{"id": 1}, {"id": 2}],
    )

    bar = FakeBar()
    table.add([{"id": 3}, {"id": 4}], progress=bar)

    assert len(table) == 4
    # Postfix should contain throughput and worker count
    if bar.postfix is not None:
        assert "MB/s" in bar.postfix
        assert "workers" in bar.postfix


def test_add_progress_bool(mem_db: DBConnection):
    """Test that progress=True creates and closes a tqdm bar automatically."""
    table = mem_db.create_table(
        "test",
        data=[{"id": 1}, {"id": 2}],
    )

    table.add([{"id": 3}, {"id": 4}], progress=True)
    assert len(table) == 4

    # progress=False should be the same as None
    table.add([{"id": 5}], progress=False)
    assert len(table) == 5


@pytest.mark.asyncio
async def test_add_progress_callback_async(mem_db_async: AsyncConnection):
    """Progress callbacks work through the async path too."""
    table = await mem_db_async.create_table("test", data=[{"id": 1}, {"id": 2}])

    updates = []
    await table.add([{"id": 3}, {"id": 4}], progress=lambda p: updates.append(dict(p)))

    assert await table.count_rows() == 4
    assert len(updates) >= 1
    assert updates[-1]["done"] is True


def test_add_progress_callback_error(mem_db: DBConnection):
    """A failing callback must not prevent the write from succeeding."""
    table = mem_db.create_table("test", data=[{"id": 1}, {"id": 2}])

    def bad_callback(p):
        raise RuntimeError("boom")

    table.add([{"id": 3}, {"id": 4}], progress=bad_callback)
    assert len(table) == 4


def test_polars(mem_db: DBConnection):
    data = {
        "vector": [[3.1, 4.1], [5.9, 26.5]],
        "item": ["foo", "bar"],
        "price": [10.0, 20.0],
    }
    # Ingest polars dataframe
    table = mem_db.create_table("test", data=pl.DataFrame(data))
    assert len(table) == 2

    result = table.to_arrow()
    assert np.allclose(result["vector"].to_pylist(), data["vector"])
    assert result["item"].to_pylist() == data["item"]
    assert np.allclose(result["price"].to_pylist(), data["price"])

    schema = pa.schema(
        [
            pa.field("vector", pa.list_(pa.float32(), 2)),
            pa.field("item", pa.large_string()),
            pa.field("price", pa.float64()),
        ]
    )
    assert table.schema == schema

    # search results to polars dataframe
    q = [3.1, 4.1]
    result = table.search(q).limit(1).to_polars()
    assert np.allclose(result["vector"][0], q)
    assert result["item"][0] == "foo"
    assert np.allclose(result["price"][0], 10.0)

    # enter table to polars dataframe
    result = table.to_polars()
    assert isinstance(result, pl.LazyFrame)
    assert np.allclose(result.collect()["vector"].to_list(), data["vector"])

    # make sure filtering isn't broken
    filtered_result = result.filter(pl.col("item").is_in(["foo", "bar"])).collect()
    assert len(filtered_result) == 2


@pytest.mark.asyncio
async def test_list_versions_timestamp_precision():
    # 2026-10-03T01:03:49.274Z in nanoseconds. Float math turns .274000 into
    # .273999, so make sure the conversion is exact.
    ts_nanos = 1790989429274000000

    class FakeInner:
        async def list_versions(self):
            return [{"version": 1, "timestamp": ts_nanos, "metadata": {}}]

    table = table_module.AsyncTable(FakeInner())
    versions = await table.list_versions()

    expected = datetime.fromtimestamp(ts_nanos // 1_000_000_000)
    assert versions[0]["timestamp"] == expected + timedelta(microseconds=274000)
    assert versions[0]["timestamp"].microsecond == 274000


def test_list_versions_timestamp_precision_sync(mem_db: DBConnection):
    # The sync LanceTable.list_versions delegates to AsyncTable.list_versions,
    # which is the path the parity report hit.
    ts_nanos = 1790989429274000000

    class FakeInner:
        async def list_versions(self):
            return [{"version": 1, "timestamp": ts_nanos, "metadata": {}}]

    table = mem_db.create_table("ts_precision", data=[{"id": 1}])
    table._table = table_module.AsyncTable(FakeInner())
    versions = table.list_versions()

    expected = datetime.fromtimestamp(ts_nanos // 1_000_000_000)
    assert versions[0]["timestamp"] == expected + timedelta(microseconds=274000)
    assert versions[0]["timestamp"].microsecond == 274000


def test_list_versions_timestamp_precision_remote():
    # RemoteTable.list_versions also delegates to AsyncTable.list_versions.
    from lancedb.remote.table import RemoteTable

    ts_nanos = 1790989429274000000

    class FakeInner:
        def name(self):
            return "ts_precision"

        async def list_versions(self):
            return [{"version": 1, "timestamp": ts_nanos, "metadata": {}}]

    table = RemoteTable(table_module.AsyncTable(FakeInner()), "dev")
    versions = table.list_versions()

    expected = datetime.fromtimestamp(ts_nanos // 1_000_000_000)
    assert versions[0]["timestamp"] == expected + timedelta(microseconds=274000)
    assert versions[0]["timestamp"].microsecond == 274000


@pytest.mark.skipif(not hasattr(time, "tzset"), reason="requires time.tzset")
@pytest.mark.parametrize("utc_hour", [5, 6], ids=["first_0130", "second_0130"])
@pytest.mark.asyncio
async def test_list_versions_timestamp_round_trips_through_repeated_hour(
    monkeypatch, utc_hour
):
    # US Eastern clocks go back at 06:00 UTC on 2026-11-01, so 01:30 local time
    # happens twice. checkout() must get back the instant list_versions() reported.
    committed = datetime(2026, 11, 1, utc_hour, 30, 0, 274000, tzinfo=timezone.utc)
    ts_nanos = int(committed.timestamp()) * 1_000_000_000 + 274_000_000

    class FakeInner:
        checked_out = None

        async def list_versions(self):
            return [{"version": 1, "timestamp": ts_nanos, "metadata": {}}]

        async def checkout_as_of(self, timestamp):
            self.checked_out = timestamp

        async def version(self):
            return 1

    inner = FakeInner()
    table = table_module.AsyncTable(inner)
    try:
        with monkeypatch.context() as patched:
            # A POSIX rule, so the test does not depend on installed zone files.
            patched.setenv("TZ", "EST5EDT,M3.2.0,M11.1.0")
            time.tzset()
            versions = await table.list_versions()
            await table.checkout(versions[0]["timestamp"])
    finally:
        time.tzset()

    assert inner.checked_out == committed


def test_lance_table_is_picklable(tmp_db: DBConnection):
    table = tmp_db.create_table("pickle_table", pa.table({"id": [1, 2, 3]}))
    payload = pickle.dumps(table)

    # A standard-mode handle must reopen at latest, not freeze the version that
    # happened to be current when pickle.dumps ran.
    tmp_db.open_table("pickle_table").add(pa.table({"id": [4]}))

    restored = pickle.loads(payload)
    assert restored.name == "pickle_table"
    assert restored.count_rows() == 4
    assert restored.to_arrow()["id"].to_pylist() == [1, 2, 3, 4]


def test_lance_table_pickle_preserves_checkout(tmp_db: DBConnection):
    table = tmp_db.create_table("pickle_checkout", pa.table({"id": [1]}))
    table.add(pa.table({"id": [2]}))
    table.checkout(1)
    payload = pickle.dumps(table)

    tmp_db.open_table("pickle_checkout").add(pa.table({"id": [3]}))

    restored = pickle.loads(payload)
    assert restored.version == 1
    assert restored.to_arrow()["id"].to_pylist() == [1]

    restored.checkout_latest()
    assert restored.version == 3
    assert restored.to_arrow()["id"].to_pylist() == [1, 2, 3]


def test_lance_table_pickle_preserves_cross_branch_tag_checkout(tmp_path):
    db = lancedb.connect(tmp_path)
    main = db.create_table("pickle_tag_branch", pa.table({"id": [0]}))
    branch = main.branches.create("exp")
    branch.add(pa.table({"id": [1]}))
    branch.tags.create("exp_tag", branch.version)

    # Advance main independently, then resolve a tag that points into exp.
    main.add(pa.table({"id": [9]}))
    main.checkout("exp_tag")
    assert main.current_branch() == "exp"
    assert main.version == 2
    assert main.to_arrow()["id"].to_pylist() == [0, 1]

    restored = pickle.loads(pickle.dumps(main))
    assert restored.current_branch() == "exp"
    assert restored.version == 2
    assert restored.to_arrow()["id"].to_pylist() == [0, 1]

    # Pickle must preserve both the tagged snapshot and the branch to reattach.
    for handle in (main, restored):
        with pytest.raises(ValueError, match="cannot restore.*branch"):
            handle.restore()
        handle.checkout_latest()
        assert handle.current_branch() is None
        assert handle.to_arrow()["id"].to_pylist() == [0, 9]

    restored.add(pa.table({"id": [100]}))
    assert db.open_table("pickle_tag_branch").to_arrow()["id"].to_pylist() == [
        0,
        9,
        100,
    ]
    assert db.open_table("pickle_tag_branch", branch="exp").version == 2
    assert branch.to_arrow()["id"].to_pylist() == [0, 1]


@pytest.mark.parametrize("operation", ["checkout_latest", "restore"])
@pytest.mark.parametrize(
    "consistency_interval", [None, timedelta(0), timedelta(seconds=60)]
)
def test_lance_table_pickle_retains_original_branch_identity(
    tmp_path, operation, consistency_interval
):
    db = lancedb.connect(tmp_path, read_consistency_interval=consistency_interval)
    main = db.create_table("pickle_branch_identity", pa.table({"id": [0]}))
    exp = main.branches.create("exp")
    exp.add(pa.table({"id": [10]}))
    main.add(pa.table({"id": [100]}))
    main.tags.create("main_v2", 2)
    exp.checkout("main_v2")
    payload = pickle.dumps(exp)

    # Reuse the original branch name while the handle is serialized. Both
    # branches have version 2, but neither is the original exp identity.
    main.branches.delete("exp")
    replacement = main.branches.create("exp", from_version=1)
    replacement.add(pa.table({"id": [20]}))
    replacement.tags.create("replacement_v1", 1)

    restored = pickle.loads(payload)
    assert restored.current_branch() is None
    assert restored.version == 2
    assert restored.to_arrow()["id"].to_pylist() == [0, 100]
    with pytest.raises(RuntimeError, match="deleted and recreated"):
        if operation == "checkout_latest":
            restored.checkout_latest()
        else:
            restored.restore("replacement_v1")

    for branch, ids in [(None, [0, 100]), ("exp", [0, 20])]:
        fresh = db.open_table("pickle_branch_identity", branch=branch)
        assert fresh.version == 2
        assert fresh.to_arrow()["id"].to_pylist() == ids


@pytest.mark.parametrize("pinned", [False, True])
def test_lance_table_pickle_rejects_replaced_visible_branch(tmp_path, pinned):
    db = lancedb.connect(tmp_path)
    main = db.create_table("pickle_visible_identity", pa.table({"id": [0]}))
    exp = main.branches.create("exp")
    exp.add(pa.table({"id": [10]}))
    if pinned:
        exp.checkout(2)
    payload = pickle.dumps(exp)

    main.branches.delete("exp")
    replacement = main.branches.create("exp", from_version=1)
    replacement.add(pa.table({"id": [20]}))

    # A latest or same-branch pinned handle must not reopen replacement data
    # with the old identity, even when its version number still exists.
    with pytest.raises(RuntimeError, match="deleted and recreated"):
        pickle.loads(payload)
    for branch, version, ids in [(None, 1, [0]), ("exp", 2, [0, 20])]:
        fresh = db.open_table("pickle_visible_identity", branch=branch)
        assert fresh.version == version
        assert fresh.to_arrow()["id"].to_pylist() == ids


def test_restore_cross_branch_tag_does_not_write(tmp_path):
    db = lancedb.connect(tmp_path)
    main = db.create_table("restore_tag", pa.table({"id": [0]}))
    exp = main.branches.create("exp")
    main.add(pa.table({"id": [100]}))
    exp.add(pa.table({"id": [10]}))
    main.tags.create("main_v2", 2)
    exp.tags.create("exp_v2", 2)

    for handle, tag, own_branch, snapshot_branch, snapshot_ids in [
        (main, "exp_v2", None, "exp", [0, 10]),
        (exp, "main_v2", "exp", None, [0, 100]),
    ]:
        with pytest.raises(ValueError, match="cannot restore.*branch"):
            handle.restore(tag)
        assert handle.to_arrow()["id"].to_pylist() == snapshot_ids
        restored = pickle.loads(pickle.dumps(handle))
        assert restored.current_branch() == snapshot_branch
        assert restored.version == 2
        assert restored.to_arrow()["id"].to_pylist() == snapshot_ids
        with pytest.raises(ValueError, match="cannot restore.*branch"):
            restored.restore()
        restored.checkout_latest()
        assert restored.current_branch() == own_branch
        handle.checkout_latest()
        assert handle.current_branch() == own_branch

    for branch, ids in [(None, [0, 100]), ("exp", [0, 10])]:
        fresh = db.open_table("restore_tag", branch=branch)
        assert fresh.version == 2
        assert fresh.to_arrow()["id"].to_pylist() == ids


@pytest.mark.asyncio
async def test_async_cross_branch_tag_read_and_restore(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    main = await db.create_table("tag_branch", pa.table({"id": [0]}))
    exp = await main.branches.create("exp")
    await main.add(pa.table({"id": [100]}))
    await exp.add(pa.table({"id": [10]}))
    await main.tags.create("main_v2", 2)
    await exp.tags.create("exp_v2", 2)

    for handle, tag, own_branch, ids, row in [
        (main, "exp_v2", None, [0, 10], 101),
        (exp, "main_v2", "exp", [0, 100], 11),
    ]:
        await handle.checkout(tag)
        assert await handle.version() == 2
        assert (await handle.to_arrow())["id"].to_pylist() == ids
        with pytest.raises(ValueError, match="cannot restore.*branch"):
            await handle.restore(tag)
        await handle.checkout_latest()
        assert handle.current_branch() == own_branch
        await handle.add(pa.table({"id": [row]}))

    for branch, ids in [(None, [0, 100, 101]), ("exp", [0, 10, 11])]:
        fresh = await db.open_table("tag_branch", branch=branch)
        assert await fresh.version() == 3
        assert (await fresh.to_arrow())["id"].to_pylist() == ids


def test_lance_table_pickle_preserves_branch_and_version(tmp_path):
    db = lancedb.connect(tmp_path)
    main = db.create_table("pickle_branch", pa.table({"id": [0]}))
    branch = main.branches.create("exp")
    branch.add(pa.table({"id": [1]}))
    branch_version = branch.version

    branch_payload = pickle.dumps(branch)
    pinned = db.open_table("pickle_branch", branch="exp", version=branch_version)
    pinned_payload = pickle.dumps(pinned)

    db.open_table("pickle_branch", branch="exp").add(pa.table({"id": [2]}))

    restored_branch = pickle.loads(branch_payload)
    assert restored_branch.current_branch() == "exp"
    assert restored_branch.to_arrow()["id"].to_pylist() == [0, 1, 2]

    restored_pinned = pickle.loads(pinned_payload)
    assert restored_pinned.current_branch() == "exp"
    assert restored_pinned.version == branch_version
    assert restored_pinned.to_arrow()["id"].to_pylist() == [0, 1]
    assert main.count_rows() == 1


def test_lance_table_pickle_memory_uses_arrow_snapshot(mem_db: DBConnection):
    table = mem_db.create_table("pickle_memory", pa.table({"id": [1, 2]}))
    payload = pickle.dumps(table)

    table.add(pa.table({"id": [3]}))

    restored = pickle.loads(payload)
    assert restored.name == "pickle_memory"
    assert restored.to_arrow()["id"].to_pylist() == [1, 2]


@pytest.mark.parametrize("nested", [False, True])
def test_lance_table_pickle_memory_with_blobs(mem_db: DBConnection, nested):
    if nested and pa.__version__.startswith("16."):
        pytest.skip("PyArrow 16 cannot write nested extension types")
    column = lancedb.blob("image")
    values = [b"abc", None, b""]
    if nested:
        column = pa.field("parts", pa.struct([column]))
        values = [{"image": b"abc"}, {"image": None}, None]
    schema = pa.schema([pa.field("id", pa.int64()), column])
    rows = [{"id": i, column.name: value} for i, value in enumerate(values)]
    table = mem_db.create_table("pickle_memory", rows, schema=schema)

    restored = pickle.loads(pickle.dumps(pickle.loads(pickle.dumps(table))))

    assert restored.schema.equals(table.schema, check_metadata=True)
    assert restored.to_arrow(blob_mode="bytes").to_pylist() == rows


def test_memory_connection_pickle_requires_a_table_snapshot(mem_db: DBConnection):
    with pytest.raises(TypeError, match="in-memory LanceDBConnection"):
        pickle.dumps(mem_db)


def test_pickle_rejects_session_backed_connection(tmp_path):
    db = lancedb.connect(tmp_path, session=lancedb.Session())
    table = db.create_table("pickle_session", pa.table({"id": [1]}))

    with pytest.raises(TypeError, match="Session"):
        pickle.dumps(db)
    with pytest.raises(TypeError, match="Session"):
        pickle.dumps(table)


def test_pickle_rejects_custom_namespace_client(tmp_db: DBConnection):
    table = tmp_db.create_table("pickle_custom_ns", pa.table({"id": [1]}))
    table._namespace_client = threading.Lock()

    with pytest.raises(TypeError, match="namespace_client"):
        pickle.dumps(table)


def test_lance_table_pickle_preserves_namespace_path(tmp_path):
    pytest.importorskip("lance")
    db = lancedb.connect_namespace("dir", {"root": str(tmp_path)})
    db.create_namespace(["ns1"])
    table = db.create_table("pickle_ns", pa.table({"id": [1]}), namespace_path=["ns1"])

    restored = pickle.loads(pickle.dumps(table))

    assert restored.namespace == ["ns1"]
    assert restored.count_rows() == 1
    assert restored._conn._namespace_client_properties == {"root": str(tmp_path)}


def test_checkout_two_tables_as_of_the_same_timestamp(mem_db: DBConnection):
    orders = mem_db.create_table("orders", data=[{"id": 1}])
    items = mem_db.create_table("items", data=[{"id": 1}])
    items.add([{"id": 2}])
    # Python displays commit times to microseconds. Use the next representable
    # instant so the cutoff includes all nanoseconds of the last initial commit.
    cutoff = items.list_versions()[-1]["timestamp"] + timedelta(microseconds=1)

    orders.add([{"id": 2}])
    items.add([{"id": 3}])
    orders.checkout(cutoff)
    items.checkout(cutoff.astimezone(timezone.utc))

    assert (orders.version, items.version) == (1, 2)
    assert (orders.count_rows(), items.count_rows()) == (1, 2)


@pytest.mark.asyncio
async def test_checkout_timestamp_pins_latest(mem_db_async: AsyncConnection):
    table = await mem_db_async.create_table("items", data=[{"id": 1}])
    writer = await mem_db_async.open_table("items")
    await table.checkout(datetime(2100, 1, 1))
    await writer.add([{"id": 2}])
    assert await table.count_rows() == 1

    with pytest.raises(ValueError, match="No table version is available"):
        await table.checkout(datetime(2000, 1, 1, tzinfo=timezone.utc))
    assert await table.version() == 1

    await table.checkout_latest()
    assert await table.count_rows() == 2


def test_versioning(mem_db: DBConnection):
    table = mem_db.create_table(
        "test",
        data=[
            {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
            {"vector": [5.9, 26.5], "item": "bar", "price": 20.0},
        ],
    )

    assert len(table.list_versions()) == 1
    assert table.version == 1

    table.add([{"vector": [6.3, 100.5], "item": "new", "price": 30.0}])
    assert len(table.list_versions()) == 2
    assert table.version == 2
    assert len(table) == 3

    table.checkout(1)
    assert table.version == 1
    assert len(table) == 2


def test_delta_streams_and_pins_endpoints(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "delta",
        data=[
            {"id": 1, "value": 0},
            {"id": 2, "value": 0},
        ],
        storage_options={"new_table_enable_stable_row_ids": "true"},
    )

    table.add([{"id": 3, "value": 0}])
    table.tags.create("baseline", 2)
    table.update(where="id = 1", values_sql={"value": "value + 10"})
    table.delete("id = 2")
    assert table.version == 4

    delta = table.delta(1)
    assert delta.begin_version == 1
    assert delta.end_version == 4

    inserted = delta.inserted_rows().read_all()
    assert inserted["id"].to_pylist() == [3]
    assert inserted.schema.names == [
        "id",
        "value",
        "_rowid",
        "_row_created_at_version",
        "_row_last_updated_at_version",
    ]

    updated = delta.updated_rows().read_all()
    assert updated["id"].to_pylist() == [1]
    assert updated["value"].to_pylist() == [10]

    upserted = delta.upserted_rows().read_all()
    assert sorted(upserted["id"].to_pylist()) == [1, 3]

    deleted = delta.deleted_row_ids().read_all()
    assert deleted.schema.names == ["_rowid"]
    assert deleted.schema.field("_rowid").type == pa.uint64()
    assert deleted.num_rows == 1

    transactions = delta.list_transactions()
    assert [transaction["operation"] for transaction in transactions] == [
        "Append",
        "Update",
        "Delete",
    ]
    assert transactions[0]["read_version"] == 1

    # Tags are resolved on the current branch and can be either endpoint.
    from_tag = table.delta("baseline")
    assert from_tag.begin_version == 2
    assert from_tag.end_version == 4
    assert from_tag.updated_rows().read_all()["id"].to_pylist() == [1]

    to_tag = table.delta(1, "baseline")
    assert to_tag.end_version == 2
    assert to_tag.inserted_rows().read_all()["id"].to_pylist() == [3]

    # Equal valid versions keep the reader schemas even when no rows change.
    equal = table.delta(2, 2)
    empty_inserted = equal.inserted_rows().read_all()
    assert empty_inserted.num_rows == 0
    assert empty_inserted.schema == inserted.schema
    empty_deleted = equal.deleted_row_ids().read_all()
    assert empty_deleted.num_rows == 0
    assert empty_deleted.schema.names == ["_rowid"]

    # Reversed, zero, missing, and missing-tag endpoints are input errors.
    with pytest.raises(ValueError, match="newer than"):
        table.delta(4, 2)
    with pytest.raises(ValueError, match="start at 1"):
        table.delta(0)
    with pytest.raises(ValueError, match="does not exist"):
        table.delta(999)
    with pytest.raises(ValueError, match="does not exist"):
        table.delta("missing-tag")

    # An omitted target follows the visible checkout and leaves the shared
    # checkout in place.
    table.checkout(2)
    checked_out = table.delta(1)
    assert checked_out.end_version == 2
    assert checked_out.inserted_rows().read_all()["id"].to_pylist() == [3]
    assert table.version == 2

    # An explicit target works from a pinned handle without moving it.
    explicit = table.delta(1, 3)
    assert explicit.updated_rows().read_all()["id"].to_pylist() == [1]
    assert table.version == 2
    table.checkout_latest()
    assert table.version == 4


@pytest.mark.parametrize("mutation", ["update", "delete"])
def test_delta_rejects_restore_ranges(tmp_path, mutation):
    table = lancedb.connect(tmp_path).create_table(
        "restore_delta",
        [{"id": 1, "value": 0}],
        storage_options={"new_table_enable_stable_row_ids": "true"},
    )
    if mutation == "update":
        table.update(values={"value": 10})
    else:
        table.delete("id = 1")
    assert table.version == 2

    table.restore(1)
    assert table.version == 3
    assert table.to_arrow().to_pylist() == [{"id": 1, "value": 0}]

    restore_range = table.delta(2, 3)
    assert [tx["operation"] for tx in restore_range.list_transactions()] == ["Restore"]
    for reader in (
        restore_range.inserted_rows,
        restore_range.updated_rows,
        restore_range.upserted_rows,
        restore_range.deleted_row_ids,
    ):
        with pytest.raises(ValueError) as exc_info:
            reader()
        message = str(exc_info.value)
        assert "Restore" in message
        assert "full rescan" in message
        assert "reinitialize" in message

    # A restore in the middle of the range is still unverifiable.
    table.add([{"id": 2, "value": 0}])
    assert table.version == 4
    with pytest.raises(ValueError, match="Restore"):
        table.delta(2, 4).upserted_rows()

    # A restore at the exclusive boundary is the base snapshot, so later
    # changes remain usable.
    after_restore = table.delta(3, 4)
    assert after_restore.inserted_rows().read_all()["id"].to_pylist() == [2]
    assert [tx["operation"] for tx in after_restore.list_transactions()] == ["Append"]

    # Equal endpoints remain empty and do not run the restore guard.
    equal = table.delta(3, 3)
    assert equal.inserted_rows().read_all().num_rows == 0


def test_delta_rejects_restore_after_same_uri_recreate(tmp_path):
    stable = {"new_table_enable_stable_row_ids": "true"}
    old_db = lancedb.connect(tmp_path)
    old = old_db.create_table("t", [{"id": 1, "value": 0}], storage_options=stable)
    old.add([{"id": 2, "value": 0}])
    old.add([{"id": 3, "value": 0}])
    assert [tx["operation"] for tx in old.delta(2, 3).list_transactions()] == ["Append"]

    writer_db = lancedb.connect(tmp_path)
    writer_db.drop_table("t")
    schema = pa.schema(
        [("id", pa.int32()), ("value", pa.int32())],
        metadata={"padding": "x" * (256 * 1024)},
    )
    recreated = writer_db.create_table(
        "t",
        pa.Table.from_pylist([{"id": 1, "value": 0}], schema=schema),
        storage_options=stable,
    )
    recreated.update(values={"value": 10})
    recreated.restore(1)
    assert [tx["operation"] for tx in recreated.delta(2, 3).list_transactions()] == [
        "Restore"
    ]

    delta = old_db.open_table("t").delta(2, 3)
    assert [tx["operation"] for tx in delta.list_transactions()] == ["Restore"]
    with pytest.raises(ValueError, match="Restore"):
        delta.upserted_rows()


def test_delta_requires_stable_row_ids(mem_db: DBConnection):
    table = mem_db.create_table("delta_no_stable", data=[{"id": 1}])
    table.add([{"id": 2}])
    delta = table.delta(1)

    for reader in (
        delta.inserted_rows,
        delta.updated_rows,
        delta.upserted_rows,
        delta.deleted_row_ids,
    ):
        with pytest.raises(ValueError) as exc_info:
            reader()
        message = str(exc_info.value)
        assert "new_table_enable_stable_row_ids" in message
        assert "list_transactions" in message

    # Transactions remain available without stable row ids.
    transactions = delta.list_transactions()
    assert [transaction["operation"] for transaction in transactions] == ["Append"]

    # Equal endpoints need no row lineage, so they are empty rather than
    # rejected.
    version = table.version
    equal = table.delta(version, version)
    assert equal.inserted_rows().read_all().num_rows == 0
    assert equal.deleted_row_ids().read_all().num_rows == 0


def test_delta_rejects_cross_branch_tags(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(0))
    table = db.create_table(
        "delta_branches",
        data=[{"id": 0}],
        storage_options={"new_table_enable_stable_row_ids": "true"},
    )
    branch = table.branches.create("exp")
    branch.add([{"id": 1}])
    table.add([{"id": 100}, {"id": 101}, {"id": 102}])
    assert branch.version == table.version

    table.tags.create("main_tag", table.version)
    branch.tags.create("exp_tag", branch.version)

    # The same-branch tag resolves through the branch, not main's data at the
    # same version number.
    delta = branch.delta(1, "exp_tag")
    assert delta.inserted_rows().read_all()["id"].to_pylist() == [1]

    # Cross-branch tags are rejected even though the version number exists on
    # both branches.
    with pytest.raises(ValueError) as exc_info:
        branch.delta("main_tag")
    message = str(exc_info.value)
    assert "main_tag" in message
    assert "main" in message
    assert "exp" in message

    with pytest.raises(ValueError, match="exp_tag"):
        table.delta("exp_tag")


@pytest.mark.asyncio
async def test_async_delta(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table(
        "async_delta",
        data=[{"id": 1}],
        storage_options={"new_table_enable_stable_row_ids": "true"},
    )
    await table.add([{"id": 2}])

    delta = await table.delta(1)
    assert delta.begin_version == 1
    assert delta.end_version == 2

    reader = await delta.inserted_rows()
    inserted = await reader.read_all()
    assert inserted[0]["id"].to_pylist() == [2]

    transactions = await delta.list_transactions()
    assert [transaction["operation"] for transaction in transactions] == ["Append"]

    equal = await table.delta(2, 2)
    reader = await equal.inserted_rows()
    assert await reader.read_all() == []


def test_version_transaction_reads_version_one_and_survives_cleanup(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("version_transaction", [{"id": 1}])

    # Version 1 has no earlier version, so delta() cannot describe it.
    first = table.version_transaction(1)
    assert first["version"] == 1
    assert first["transaction"]["operation"] == "Overwrite"
    assert set(first["transaction"]) == {
        "read_version",
        "uuid",
        "operation",
        "tag",
        "transaction_properties",
    }
    assert first["timestamp"] == table.list_versions()[0]["timestamp"]

    table.add([{"id": 2}])
    append = table.version_transaction(2)
    assert append["transaction"]["operation"] == "Append"
    assert append["transaction"]["read_version"] == 1
    assert append["transaction"] == table.delta(1, 2).list_transactions()[0]

    table.optimize()
    latest = table.version
    by_version = {v: table.version_transaction(v) for v in range(3, latest + 1)}
    assert "Rewrite" in [r["transaction"]["operation"] for r in by_version.values()]

    with pytest.warns(UserWarning, match="concurrent"):
        table.optimize(cleanup_older_than=timedelta(0), delete_unverified=True)
    assert table.version == latest
    assert [v["version"] for v in table.list_versions()] == [latest]

    # The latest version's transaction is still readable even though delta()
    # can no longer check out the version before it.
    assert table.version_transaction(latest) == by_version[latest]
    with pytest.raises(ValueError):
        table.delta(latest - 1)
    for missing in (0, 1, latest - 1, latest + 10):
        with pytest.raises(ValueError, match=f"version {missing}"):
            table.version_transaction(missing)


def test_version_transaction_ignores_checked_out_version(mem_db: DBConnection):
    table = mem_db.create_table("version_transaction_checkout", [{"id": 1}])
    table.add([{"id": 2}])
    latest = table.version_transaction(2)

    table.checkout(1)
    assert table.version_transaction(2) == latest
    assert table.version == 1
    assert table.version_transaction(1)["transaction"]["operation"] == "Overwrite"


@pytest.mark.asyncio
async def test_async_version_transaction(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("async_version_transaction", data=[{"id": 1}])
    await table.add([{"id": 2}])

    record = await table.version_transaction(2)
    assert record["version"] == 2
    assert isinstance(record["timestamp"], datetime)
    assert record["timestamp"] == (await table.list_versions())[1]["timestamp"]
    assert record["transaction"]["operation"] == "Append"
    assert record["transaction"]["read_version"] == 1

    with pytest.raises(ValueError, match="version 0"):
        await table.version_transaction(0)


def test_tags(mem_db: DBConnection):
    table = mem_db.create_table(
        "test",
        data=[
            {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
            {"vector": [5.9, 26.5], "item": "bar", "price": 20.0},
        ],
    )

    table.tags.create("tag1", 1)
    tags = table.tags.list()
    assert "tag1" in tags
    assert tags["tag1"]["version"] == 1

    table.add(
        data=[
            {"vector": [10.0, 11.0], "item": "baz", "price": 30.0},
        ],
    )

    table.tags.create("tag2", 2)
    tags = table.tags.list()
    assert "tag1" in tags
    assert "tag2" in tags
    assert tags["tag1"]["version"] == 1
    assert tags["tag2"]["version"] == 2

    table.tags.delete("tag2")
    table.tags.update("tag1", 2)
    tags = table.tags.list()
    assert "tag1" in tags
    assert tags["tag1"]["version"] == 2

    table.tags.update("tag1", 1)
    tags = table.tags.list()
    assert "tag1" in tags
    assert tags["tag1"]["version"] == 1

    table.checkout("tag1")
    assert table.version == 1
    assert table.count_rows() == 2
    table.tags.create("tag2", 2)
    table.checkout("tag2")
    assert table.version == 2
    assert table.count_rows() == 3
    table.checkout_latest()
    table.add(
        data=[
            {"vector": [12.0, 13.0], "item": "baz", "price": 40.0},
        ],
    )


def test_tags_create_defaults_to_visible_version(mem_db: DBConnection):
    table = mem_db.create_table("test", data=[{"id": 1}])
    table.add(data=[{"id": 2}])

    table.tags.create("live")
    assert table.tags.get_version("live") == 2

    table.checkout(1)
    table.tags.create("pinned")
    assert table.tags.get_version("pinned") == 1

    # An explicit version is independent of the version this handle shows.
    table.tags.create("explicit", 2)
    assert table.tags.get_version("explicit") == 2

    # A tag checkout is still a visible version, not "latest".
    table.checkout_latest()
    table.add(data=[{"id": 3}])
    assert table.version == 3
    table.checkout("live")
    assert table.version == 2
    table.tags.create("tag-checkout")
    assert table.tags.get_version("tag-checkout") == 2


@pytest.mark.asyncio
async def test_async_tags(mem_db_async: AsyncConnection):
    table = await mem_db_async.create_table(
        "test",
        data=[
            {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
            {"vector": [5.9, 26.5], "item": "bar", "price": 20.0},
        ],
    )

    await table.tags.create("tag1", 1)
    tags = await table.tags.list()
    assert "tag1" in tags
    assert tags["tag1"]["version"] == 1

    await table.add(
        data=[
            {"vector": [10.0, 11.0], "item": "baz", "price": 30.0},
        ],
    )

    await table.tags.create("tag2", 2)
    tags = await table.tags.list()
    assert "tag1" in tags
    assert "tag2" in tags
    assert tags["tag1"]["version"] == 1
    assert tags["tag2"]["version"] == 2

    await table.tags.delete("tag2")
    await table.tags.update("tag1", 2)
    tags = await table.tags.list()
    assert "tag1" in tags
    assert tags["tag1"]["version"] == 2

    await table.tags.update("tag1", 1)
    tags = await table.tags.list()
    assert "tag1" in tags
    assert tags["tag1"]["version"] == 1

    await table.checkout("tag1")
    assert await table.version() == 1
    assert await table.count_rows() == 2
    await table.tags.create("tag2", 2)
    await table.checkout("tag2")
    assert await table.version() == 2
    assert await table.count_rows() == 3
    await table.checkout_latest()
    await table.add(
        data=[
            {"vector": [12.0, 13.0], "item": "baz", "price": 40.0},
        ],
    )


@pytest.mark.asyncio
async def test_async_tags_create_defaults_to_visible_version(
    mem_db_async: AsyncConnection,
):
    table = await mem_db_async.create_table("test", data=[{"id": 1}])
    await table.add(data=[{"id": 2}])

    await table.tags.create("live")
    assert await table.tags.get_version("live") == 2

    await table.checkout(1)
    await table.tags.create("pinned")
    assert await table.tags.get_version("pinned") == 1

    # An explicit version is independent of the version this handle shows.
    await table.tags.create("explicit", 2)
    assert await table.tags.get_version("explicit") == 2

    # A tag checkout is still a visible version, not "latest".
    await table.checkout_latest()
    await table.add(data=[{"id": 3}])
    assert await table.version() == 3
    await table.checkout("live")
    assert await table.version() == 2
    await table.tags.create("tag-checkout")
    assert await table.tags.get_version("tag-checkout") == 2


def test_branches(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(0))
    table = db.create_table(
        "test",
        data=[
            {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
            {"vector": [5.9, 26.5], "item": "bar", "price": 20.0},
        ],
    )
    assert table.count_rows() == 2

    # fork an isolated, writable branch from main
    branch = table.branches.create("exp")
    assert branch.count_rows() == 2
    branch.add(data=[{"vector": [10.0, 11.0], "item": "baz", "price": 30.0}])

    # writes on the branch do not touch main
    assert branch.count_rows() == 3
    assert table.count_rows() == 2

    # the branch is listed, with main (None) as its parent
    branches = table.branches.list()
    assert "exp" in branches
    assert branches["exp"]["parent_branch"] is None
    assert branches["exp"]["create_at"] > 0
    assert branches["exp"]["metadata"] == {}

    # No SDK writes branch metadata yet, so give the stored ref file
    # non-empty metadata and a known creation time in Unix seconds.
    ref_path = tmp_path / "test.lance" / "_refs" / "branches" / "exp.json"
    stored = json.loads(ref_path.read_text())
    stored["metadata"] = {"owner": "test", "__proto__": "kept"}
    stored["createAt"] = 1700000000
    ref_path.write_text(json.dumps(stored))

    branches = table.branches.list()
    assert branches["exp"]["create_at"] == 1700000000
    # every metadata key survives, including "__proto__"
    assert branches["exp"]["metadata"] == {"owner": "test", "__proto__": "kept"}
    assert branches["exp"]["manifest_size"] > 0

    # from_ref="main" is equivalent to the default
    table.branches.create("exp2", from_ref="main")
    assert table.branches.list()["exp2"]["parent_branch"] is None

    # checkout returns a handle scoped to the branch's latest
    checked_out = table.branches.checkout("exp")
    assert checked_out.count_rows() == 3

    # delete removes it
    table.branches.delete("exp")
    table.branches.delete("exp2")
    assert "exp" not in table.branches.list()


def test_branches_create_from_tag(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(0))
    table = db.create_table("test", data=[{"i": 0}])

    exp = table.branches.create("exp")
    exp.add([{"i": 10}])
    exp_version = exp.version
    exp.tags.create("exp-v2", exp_version)

    # main reaches the same numeric version with different rows.
    table.add([{"i": 100}])
    assert table.version == exp_version

    forked = table.branches.create("from-tag", from_tag="exp-v2")
    assert forked.current_branch() == "from-tag"
    assert forked.count_rows("i = 10") == 1
    assert forked.count_rows("i = 100") == 0


def test_branches_create_from_tag_rejects_other_sources(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("test", data=[{"i": 0}])
    table.tags.create("baseline")

    # from_ref="main" must be rejected before it is normalized to the default.
    with pytest.raises(ValueError, match="from_tag cannot be combined"):
        table.branches.create("exp", from_ref="main", from_tag="baseline")
    with pytest.raises(ValueError, match="from_tag cannot be combined"):
        table.branches.create("exp", from_version=1, from_tag="baseline")


def test_branches_create_from_missing_ref_hint_applies_only_to_branches(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("test", data=[{"i": 0}])
    base = table.branches.create("base")
    base.add([{"i": 1}])
    table.tags.create("baseline")

    # A tag passed through from_ref is not a branch. Keep the original failure
    # classification and add guidance without probing the ref a second time.
    with pytest.raises(RuntimeError) as exc_info:
        table.branches.create("exp", from_ref="baseline")

    detail = "\n".join((str(exc_info.value), *getattr(exc_info.value, "__notes__", ())))
    assert "from_tag='baseline'" in detail

    # An existing branch with an absent version is a version failure, not an
    # unresolved branch, so it must not suggest from_tag.
    with pytest.raises(RuntimeError) as exc_info:
        table.branches.create("exp", from_ref="base", from_version=9999)

    detail = "\n".join((str(exc_info.value), *getattr(exc_info.value, "__notes__", ())))
    assert "9999" in detail
    assert "from_tag=" not in detail


def test_branch_handle_tracks_concurrent_writes(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(0))
    table = db.create_table("t", [{"id": 1}])

    # two independent handles on the same branch
    writer = table.branches.create("exp")
    reader = db.open_table("t", branch="exp")
    assert reader.count_rows() == 1

    # a concurrent write on the branch is visible to the other handle
    writer.add([{"id": 2}])
    assert reader.count_rows() == 2
    # main is unaffected
    assert table.count_rows() == 1


def test_branch_name_validation(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("t", [{"id": 1}])

    with pytest.raises(ValueError, match="non-empty"):
        table.branches.create("")
    with pytest.raises(ValueError, match="non-empty"):
        table.branches.checkout("")
    with pytest.raises(ValueError, match="non-empty"):
        table.branches.delete("")


def test_branches_preserve_namespace(tmp_path):
    pytest.importorskip(
        "lance"
    )  # namespace_path routes through lance's DirectoryNamespace
    db = lancedb.connect(tmp_path)
    db.create_namespace(["ns1"])
    table = db.create_table("t", [{"id": 1}], namespace_path=["ns1"])
    assert table.namespace == ["ns1"]

    branch = table.branches.create("exp")
    assert branch.namespace == ["ns1"]
    assert branch.id == table.id

    # opening the branch directly also preserves namespace identity
    opened = db.open_table("t", namespace_path=["ns1"], branch="exp")
    assert opened.namespace == ["ns1"]


def test_open_table_with_branch(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("t", [{"i": 1}])
    table.branches.create("exp").add([{"i": 2}])

    # open_table(branch=...) returns a handle scoped to the branch
    assert db.open_table("t", branch="exp").count_rows() == 2
    # opening without branch still tracks main
    assert db.open_table("t").count_rows() == 1


def test_open_table_with_branch_version(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(0))

    # main: a single fork-point row
    t = db.create_table("t", [{"i": 0}])
    main_v1 = t.version

    # fork "exp", then advance exp AND main independently past the fork so they
    # diverge while sharing version numbers
    exp = t.branches.create("exp")
    exp.add([{"i": 1}])  # exp: {0, 1}
    exp_v2 = exp.version
    exp.add([{"i": 2}])  # exp HEAD: {0, 1, 2}
    t.add([{"i": 100}, {"i": 101}, {"i": 102}])  # main HEAD: {0, 100, 101, 102}
    assert exp_v2 == t.version, "branch and main must share the version number"

    # open exp at the shared version: the data must be exp's, not main's. count
    # alone cannot prove this (main@v2 also exists), so assert provenance by
    # content.
    pinned = db.open_table("t", branch="exp", version=exp_v2)
    assert pinned.current_branch() == "exp"
    assert pinned.count_rows() == 2  # not exp HEAD (3), not main@v2 (4)
    assert pinned.count_rows("i = 1") == 1  # exp's post-fork row is visible
    assert pinned.count_rows("i = 100") == 0  # main's divergent rows are invisible

    # the same coordinate is reachable directly via branches.checkout(name, version)
    pinned_direct = t.branches.checkout("exp", exp_v2)
    assert pinned_direct.current_branch() == "exp"
    assert pinned_direct.count_rows() == 2

    # the HEADs are unaffected
    assert db.open_table("t", branch="exp").count_rows() == 3
    assert db.open_table("t").count_rows() == 4

    # version-only (no branch) time-travels main itself: its fork-point version
    # holds only main's first row, and the shared version number resolves to
    # main's data, not the branch's ("opens main at the version")
    old_main = db.open_table("t", version=main_v1)
    assert old_main.current_branch() is None
    assert old_main.count_rows() == 1
    shared_on_main = db.open_table("t", version=exp_v2)
    assert shared_on_main.current_branch() is None
    assert shared_on_main.count_rows() == 4

    # detached head: writing to a pinned version is rejected
    with pytest.raises((ValueError, RuntimeError), match="cannot be modified"):
        pinned.add([{"i": 9}])

    # a nonexistent version is rejected -- on main, and on a branch (a distinct
    # resolution path, on the branch's manifests)
    with pytest.raises((ValueError, RuntimeError)):
        db.open_table("t", version=9999)
    with pytest.raises((ValueError, RuntimeError)):
        db.open_table("t", branch="exp", version=9999)

    # checkout_latest re-attaches the pinned handle to the BRANCH's HEAD
    # (writable again), not main's HEAD, and not staying pinned
    pinned.checkout_latest()
    assert pinned.current_branch() == "exp"
    assert pinned.count_rows() == 3  # exp HEAD, not main's 4
    pinned.add([{"i": 3}])
    assert pinned.count_rows() == 4  # writable again


@pytest.mark.asyncio
async def test_async_namespace_open_table_with_branch(tmp_path):
    pytest.importorskip("lance")  # "dir" impl is lance.namespace.DirectoryNamespace
    db = lancedb.connect_namespace_async("dir", {"root": str(tmp_path)})
    await db.create_namespace(["ns1"])
    table = await db.create_table("t", [{"id": 1}], namespace_path=["ns1"])
    branch = await table.branches.create("exp")
    await branch.add([{"id": 2}])

    # open_table(branch=...) on the async namespace connection must work
    opened = await db.open_table("t", namespace_path=["ns1"], branch="exp")
    assert await opened.count_rows() == 2


def test_namespace_open_table_with_branch_version(tmp_path):
    pytest.importorskip("lance")  # "dir" impl is lance.namespace.DirectoryNamespace
    db = lancedb.connect_namespace("dir", {"root": str(tmp_path)})
    db.create_namespace(["ns1"])
    t = db.create_table("t", [{"i": 0}], namespace_path=["ns1"])

    # fork "exp", then advance exp AND main past the fork so they diverge while
    # sharing version numbers
    exp = t.branches.create("exp")
    exp.add([{"i": 1}])
    exp_v2 = exp.version
    exp.add([{"i": 2}])
    t.add([{"i": 100}, {"i": 101}, {"i": 102}])
    assert exp_v2 == t.version, "branch and main must share the version number"

    # open_table(branch=, version=) on the namespace connection reads the
    # branch's data at that version, not main's
    pinned = db.open_table("t", namespace_path=["ns1"], branch="exp", version=exp_v2)
    assert pinned.current_branch() == "exp"
    assert pinned.count_rows() == 2  # not exp HEAD (3), not main@v2 (4)
    assert pinned.count_rows("i = 1") == 1  # exp's post-fork row is visible
    assert pinned.count_rows("i = 100") == 0  # main's divergent rows are invisible
    assert db.open_table("t", namespace_path=["ns1"], branch="exp").count_rows() == 3


def test_namespace_root_table_to_lance_uses_namespace_client(tmp_path):
    pytest.importorskip("lance")  # "dir" impl is lance.namespace.DirectoryNamespace
    db = lancedb.connect_namespace("dir", {"root": str(tmp_path)})
    table = db.create_table("t", [{"i": 0}])

    assert table._namespace_client is None
    assert table.to_lance().count_rows() == 1
    assert table._namespace_client is not None


@pytest.mark.asyncio
async def test_async_namespace_open_table_with_branch_version(tmp_path):
    pytest.importorskip("lance")  # "dir" impl is lance.namespace.DirectoryNamespace
    db = lancedb.connect_namespace_async("dir", {"root": str(tmp_path)})
    await db.create_namespace(["ns1"])
    t = await db.create_table("t", [{"i": 0}], namespace_path=["ns1"])

    # fork "exp", then advance exp AND main past the fork so they diverge while
    # sharing version numbers
    exp = await t.branches.create("exp")
    await exp.add([{"i": 1}])
    exp_v2 = await exp.version()
    await exp.add([{"i": 2}])
    await t.add([{"i": 100}, {"i": 101}, {"i": 102}])
    assert exp_v2 == await t.version(), "branch and main must share the version number"

    # open_table(branch=, version=) on the async namespace connection reads the
    # branch's data at that version, not main's
    pinned = await db.open_table(
        "t", namespace_path=["ns1"], branch="exp", version=exp_v2
    )
    assert pinned.current_branch() == "exp"
    assert await pinned.count_rows() == 2  # not exp HEAD (3), not main@v2 (4)
    assert await pinned.count_rows("i = 1") == 1  # exp's post-fork row is visible
    assert await pinned.count_rows("i = 100") == 0  # main's rows are invisible
    assert (
        await (
            await db.open_table("t", namespace_path=["ns1"], branch="exp")
        ).count_rows()
        == 3
    )


@pytest.mark.parametrize("entrypoint", ["create", "open"])
def test_to_lance_preserves_table_storage_options(tmp_path, entrypoint):
    pytest.importorskip("lance")
    db = lancedb.connect(
        tmp_path, storage_options={"block_size": "4096", "client_max_retries": "2"}
    )
    table_options = {"block_size": "8192", "download_retry_count": "3"}
    if entrypoint == "create":
        table = db.create_table("t", [{"i": 1}], storage_options=table_options)
    else:
        db.create_table("t", [{"i": 1}])
        table = db.open_table("t", storage_options=table_options)

    dataset = table.to_lance()
    options = dataset.initial_storage_options
    assert options["block_size"] == "8192"
    assert options["client_max_retries"] == "2"
    assert options["download_retry_count"] == "3"
    assert db.open_table("t").to_lance().initial_storage_options["block_size"] == "4096"


def test_to_lance_uses_location_from_manifest(tmp_path):
    pytest.importorskip("lance")
    lancedb.connect(tmp_path, manifest_enabled=True).create_table("t", [{"id": 1}])
    db = lancedb.connect(
        tmp_path,
        manifest_enabled=True,
        namespace_client_properties={"dir_listing_enabled": "false"},
    )
    db.rename_table("t", "old")
    table = db.create_table("t", [{"id": 2}])

    assert table.to_lance().to_table()["id"].to_pylist() == [2]
    branch = table.branches.create("dev")
    branch.add([{"id": 3}])
    assert branch.to_lance().to_table()["id"].to_pylist() == [2, 3]

    table.merge(pa.table({"id": [2], "label": ["new"]}), "id")
    assert table.schema.names == ["id", "label"]
    assert db.open_table("old").schema.names == ["id"]


def test_to_lance_targets_branch_and_version(tmp_path):
    pytest.importorskip("lance")
    db = lancedb.connect(tmp_path)
    table = db.create_table("t", [{"i": 1}])
    main_version = table.version
    branch = table.branches.create("exp")
    branch.add([{"i": 2}])
    branch_version = branch.version
    branch.add([{"i": 3}])
    table.add([{"i": 4}, {"i": 5}])

    assert branch.to_lance().to_table()["i"].to_pylist() == [1, 2, 3]
    assert table.to_lance().to_table()["i"].to_pylist() == [1, 4, 5]
    pinned_branch = db.open_table("t", branch="exp", version=branch_version)
    assert pinned_branch.to_lance().to_table()["i"].to_pylist() == [1, 2]
    pinned_main = db.open_table("t", version=main_version)
    assert pinned_main.to_lance().to_table()["i"].to_pylist() == [1]


@pytest.mark.asyncio
async def test_async_to_lance(tmp_path):
    pytest.importorskip("lance")
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("t", [{"i": 1}])

    dataset = await table.to_lance()

    assert dataset.count_rows() == 1


@pytest.mark.asyncio
async def test_async_branch_to_lance_targets_branch(tmp_path):
    pytest.importorskip("lance")
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("t", [{"i": 1}])
    branch = await table.branches.create("exp")
    await branch.add([{"i": 2}])

    assert (await branch.to_lance()).count_rows() == 2
    assert (await table.to_lance()).count_rows() == 1


@pytest.mark.asyncio
async def test_async_to_lance_targets_checked_out_version(tmp_path):
    pytest.importorskip("lance")
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("t", [{"i": 1}])
    version = await table.version()
    await table.add([{"i": 2}])
    checked_out = await db.open_table("t", version=version)

    assert (await checked_out.to_lance()).count_rows() == 1
    assert (await table.to_lance()).count_rows() == 2


@pytest.mark.asyncio
async def test_async_to_lance_forwards_dataset_options(tmp_path):
    pytest.importorskip("lance")
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("t", [{"i": 1}])

    dataset = await table.to_lance(default_scan_options={"with_row_id": True})

    assert "_rowid" in dataset.schema.names


@pytest.mark.asyncio
async def test_async_to_lance_runs_off_event_loop(tmp_path, monkeypatch):
    lance = pytest.importorskip("lance")
    from lancedb import table as table_module

    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("t", [{"i": 1}])
    branch = await table.branches.create("feature")

    loop_thread = threading.get_ident()
    dataset_threads = []
    branch_threads = []

    orig_dataset = lance.dataset
    orig_branch_open = table_module._open_lance_dataset_at_branch

    def recording_dataset(*args, **kwargs):
        dataset_threads.append(threading.get_ident())
        return orig_dataset(*args, **kwargs)

    def recording_branch_open(*args, **kwargs):
        branch_threads.append(threading.get_ident())
        return orig_branch_open(*args, **kwargs)

    monkeypatch.setattr(lance, "dataset", recording_dataset)
    monkeypatch.setattr(
        table_module, "_open_lance_dataset_at_branch", recording_branch_open
    )

    assert (await table.to_lance()).count_rows() == 1
    assert (await branch.to_lance()).count_rows() == 1
    assert dataset_threads and loop_thread not in dataset_threads
    assert branch_threads and loop_thread not in branch_threads


@pytest.mark.asyncio
async def test_async_branches(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table(
        "test",
        data=[
            {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
            {"vector": [5.9, 26.5], "item": "bar", "price": 20.0},
        ],
    )
    assert await table.count_rows() == 2

    branch = await table.branches.create("exp")
    assert await branch.count_rows() == 2
    await branch.add(data=[{"vector": [10.0, 11.0], "item": "baz", "price": 30.0}])

    assert await branch.count_rows() == 3
    assert await table.count_rows() == 2

    branches = await table.branches.list()
    assert "exp" in branches
    assert branches["exp"]["parent_branch"] is None

    await table.branches.create("exp2", from_ref="main")
    assert (await table.branches.list())["exp2"]["parent_branch"] is None

    checked_out = await table.branches.checkout("exp")
    assert await checked_out.count_rows() == 3

    await table.branches.delete("exp")
    await table.branches.delete("exp2")
    assert "exp" not in await table.branches.list()


@pytest.mark.asyncio
async def test_async_branches_create_from_tag(tmp_path):
    db = await lancedb.connect_async(tmp_path, read_consistency_interval=timedelta(0))
    table = await db.create_table("test", data=[{"i": 0}])

    exp = await table.branches.create("exp")
    await exp.add([{"i": 10}])
    exp_version = await exp.version()
    await exp.tags.create("exp-v2", exp_version)

    # main reaches the same numeric version with different rows.
    await table.add([{"i": 100}])
    assert await table.version() == exp_version

    forked = await table.branches.create("from-tag", from_tag="exp-v2")
    assert forked.current_branch() == "from-tag"
    assert await forked.count_rows("i = 10") == 1
    assert await forked.count_rows("i = 100") == 0


@pytest.mark.asyncio
async def test_async_branches_create_from_tag_rejects_other_sources(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("test", data=[{"i": 0}])
    await table.tags.create("baseline")

    with pytest.raises(ValueError, match="from_tag cannot be combined"):
        await table.branches.create("exp", from_ref="main", from_tag="baseline")
    with pytest.raises(ValueError, match="from_tag cannot be combined"):
        await table.branches.create("exp", from_version=1, from_tag="baseline")


@pytest.mark.asyncio
async def test_async_branches_create_from_missing_ref_hint_applies_only_to_branches(
    tmp_path,
):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("test", data=[{"i": 0}])
    base = await table.branches.create("base")
    await base.add([{"i": 1}])
    await table.tags.create("baseline")

    with pytest.raises(RuntimeError) as exc_info:
        await table.branches.create("exp", from_ref="baseline")

    detail = "\n".join((str(exc_info.value), *getattr(exc_info.value, "__notes__", ())))
    assert "from_tag='baseline'" in detail

    # An existing branch with an absent version is a version failure, not an
    # unresolved branch, so it must not suggest from_tag.
    with pytest.raises(RuntimeError) as exc_info:
        await table.branches.create("exp", from_ref="base", from_version=9999)

    detail = "\n".join((str(exc_info.value), *getattr(exc_info.value, "__notes__", ())))
    assert "9999" in detail
    assert "from_tag=" not in detail


@pytest.mark.asyncio
async def test_async_open_table_with_branch_version(tmp_path):
    db = await lancedb.connect_async(tmp_path, read_consistency_interval=timedelta(0))

    # main: a single fork-point row
    t = await db.create_table("t", [{"i": 0}])
    main_v1 = await t.version()

    # fork "exp", then advance exp AND main independently past the fork so they
    # diverge while sharing version numbers
    exp = await t.branches.create("exp")
    await exp.add([{"i": 1}])  # exp: {0, 1}
    exp_v2 = await exp.version()
    await exp.add([{"i": 2}])  # exp HEAD: {0, 1, 2}
    await t.add([{"i": 100}, {"i": 101}, {"i": 102}])  # main HEAD: {0, 100, 101, 102}
    assert exp_v2 == await t.version(), "branch and main must share the version number"

    # open exp at the shared version: the data must be exp's, not main's. count
    # alone cannot prove this (main@v2 also exists), so assert provenance by
    # content.
    pinned = await db.open_table("t", branch="exp", version=exp_v2)
    assert pinned.current_branch() == "exp"
    assert await pinned.count_rows() == 2  # not exp HEAD (3), not main@v2 (4)
    assert await pinned.count_rows("i = 1") == 1  # exp's post-fork row is visible
    assert await pinned.count_rows("i = 100") == 0  # main's rows are invisible

    # the same coordinate is reachable directly via branches.checkout(name, version)
    pinned_direct = await t.branches.checkout("exp", exp_v2)
    assert pinned_direct.current_branch() == "exp"
    assert await pinned_direct.count_rows() == 2

    # the HEADs are unaffected
    assert await (await db.open_table("t", branch="exp")).count_rows() == 3
    assert await (await db.open_table("t")).count_rows() == 4

    # version-only (no branch) time-travels main itself: its fork-point version
    # holds only main's first row, and the shared version number resolves to
    # main's data, not the branch's ("opens main at the version")
    old_main = await db.open_table("t", version=main_v1)
    assert old_main.current_branch() is None
    assert await old_main.count_rows() == 1
    shared_on_main = await db.open_table("t", version=exp_v2)
    assert shared_on_main.current_branch() is None
    assert await shared_on_main.count_rows() == 4

    # detached head: writing to a pinned version is rejected
    with pytest.raises((ValueError, RuntimeError), match="cannot be modified"):
        await pinned.add([{"i": 9}])

    # a nonexistent version is rejected -- on main, and on a branch
    with pytest.raises((ValueError, RuntimeError)):
        await db.open_table("t", version=9999)
    with pytest.raises((ValueError, RuntimeError)):
        await db.open_table("t", branch="exp", version=9999)

    # checkout_latest re-attaches the pinned handle to the BRANCH's HEAD
    # (writable again), not main's HEAD, and not staying pinned
    await pinned.checkout_latest()
    assert pinned.current_branch() == "exp"
    assert await pinned.count_rows() == 3  # exp HEAD, not main's 4
    await pinned.add([{"i": 3}])
    assert await pinned.count_rows() == 4  # writable again


def test_create_index_async_returns_done_job(mem_db: DBConnection):
    table = mem_db.create_table("job_test", [{"id": i} for i in range(10)])
    job = table.create_index_async("id", config=BTree())
    assert job.id() is None
    assert job.wait() is None
    assert len(table.list_indices()) == 1
    job.cancel()


@pytest.mark.parametrize(
    "rq_kwargs", [{}, {"num_bits": None}, {"num_bits": 1}, {"num_bits": 4}]
)
@patch("lancedb.table.LanceTable.to_lance")
def test_create_ivfrq_index_accelerator(mock_to_lance, mem_db: DBConnection, rq_kwargs):
    from lancedb.index import IvfRq

    table = mem_db.create_table("test", [{"vector": [1.0] * 8}])
    torch = MagicMock()
    torch.cuda.is_available.return_value = True
    with patch.dict(sys.modules, {"torch": torch}):
        table.create_index("vector", config=IvfRq(accelerator="cuda", **rq_kwargs))

    kwargs = mock_to_lance.return_value.create_index.call_args.kwargs
    assert kwargs["index_type"] == "IVF_RQ"
    assert kwargs["accelerator"] == "cuda"
    if rq_kwargs.get("num_bits") is None:
        assert "num_bits" not in kwargs
    else:
        assert kwargs["num_bits"] == rq_kwargs["num_bits"]


@patch("lancedb.table.LanceTable.to_lance")
def test_accelerated_index_rejected_on_checked_out_version(
    mock_to_lance, mem_db: DBConnection
):
    from lancedb.index import IvfPq

    table = mem_db.create_table("test", [{"vector": [1.0] * 8}])
    table.add([{"vector": [2.0] * 8}])
    table.checkout(1)
    torch = MagicMock()
    torch.cuda.is_available.return_value = True
    with patch.dict(sys.modules, {"torch": torch}):
        with pytest.raises(
            ValueError,
            match="table cannot be modified when a specific version is checked out",
        ):
            table.create_index("vector", config=IvfPq(accelerator="cuda"))
        with pytest.raises(
            ValueError,
            match="table cannot be modified when a specific version is checked out",
        ):
            table.create_index("l2", vector_column_name="vector", accelerator="cuda")

    mock_to_lance.return_value.create_index.assert_not_called()
    assert table.version == 1


@pytest.mark.asyncio
async def test_async_create_index_dispatches_accelerator(tmp_path):
    from unittest.mock import AsyncMock

    from lancedb.index import IvfPq

    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table(
        "test", [{"vector": [float(i), float(i + 1)]} for i in range(4)]
    )

    # 1. Unavailable CUDA raises RuntimeError instead of silently training on CPU.
    torch = MagicMock()
    torch.cuda.is_available.return_value = False
    dataset = MagicMock()
    with (
        patch.dict(sys.modules, {"torch": torch}),
        patch.object(
            table, "to_lance", new=AsyncMock(return_value=dataset)
        ) as mock_to_lance,
    ):
        with pytest.raises(RuntimeError, match="accelerator=None.*CPU"):
            await table.create_index(
                "vector",
                config=IvfPq(
                    distance_type="dot",
                    num_partitions=1,
                    num_sub_vectors=1,
                    accelerator="cuda",
                ),
            )
    mock_to_lance.assert_awaited_once()
    dataset.create_index.assert_not_called()

    # 2. Available CUDA dispatches to pylance with accelerator and refreshes handle.
    torch.cuda.is_available.return_value = True
    dataset.reset_mock()
    with (
        patch.dict(sys.modules, {"torch": torch}),
        patch.object(
            table, "to_lance", new=AsyncMock(return_value=dataset)
        ) as mock_to_lance,
        patch.object(
            table, "_refresh_if_latest", new=AsyncMock()
        ) as mock_refresh_if_latest,
    ):
        await table.create_index(
            "vector",
            config=IvfPq(
                distance_type="cosine",
                num_partitions=2,
                num_sub_vectors=1,
                accelerator="cuda",
            ),
            name="custom_async_idx",
        )
    mock_to_lance.assert_awaited_once()
    kwargs = dataset.create_index.call_args.kwargs
    assert kwargs["column"] == "vector"
    assert kwargs["index_type"] == "IVF_PQ"
    assert kwargs["metric"] == "cosine"
    assert kwargs["accelerator"] == "cuda"
    assert kwargs["name"] == "custom_async_idx"
    assert kwargs["replace"] is True
    mock_refresh_if_latest.assert_awaited_once()

    # 3. Checked-out async table rejects accelerated create_index before to_lance().
    await table.add([{"vector": [9.0, 10.0]}])
    await table.checkout(1)
    dataset.reset_mock()
    with (
        patch.dict(sys.modules, {"torch": torch}),
        patch.object(
            table, "to_lance", new=AsyncMock(return_value=dataset)
        ) as mock_to_lance,
    ):
        with pytest.raises(
            ValueError,
            match="table cannot be modified when a specific version is checked out",
        ):
            await table.create_index("vector", config=IvfPq(accelerator="cuda"))
    mock_to_lance.assert_not_awaited()
    dataset.create_index.assert_not_called()
    assert await table.version() == 1

    # 4. Async table opened pinned to a version also rejects accelerated create_index.
    pinned = await db.open_table("test", version=1)
    with (
        patch.dict(sys.modules, {"torch": torch}),
        patch.object(
            pinned, "to_lance", new=AsyncMock(return_value=dataset)
        ) as mock_pinned_to_lance,
    ):
        with pytest.raises(
            ValueError,
            match="table cannot be modified when a specific version is checked out",
        ):
            await pinned.create_index("vector", config=IvfPq(accelerator="cuda"))
    mock_pinned_to_lance.assert_not_awaited()
    dataset.create_index.assert_not_called()


@pytest.mark.asyncio
async def test_async_accelerated_index_failed_restore_keeps_read_only(tmp_path):
    from lancedb.index import IvfFlat

    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("t", [{"vector": [float(i), 1.0]} for i in range(16)])
    exp = await table.branches.create("exp")
    await exp.tags.create("exp_v1", 1)
    with pytest.raises(ValueError, match="cannot restore.*branch"):
        await table.restore("exp_v1")

    with pytest.raises(ValueError, match="specific version is checked out"):
        await table.create_index(
            "vector", config=IvfFlat(num_partitions=1, accelerator="mps")
        )
    fresh_exp = await db.open_table("t", branch="exp")
    assert await fresh_exp.version() == 1
    assert await fresh_exp.list_indices() == []


@pytest.mark.asyncio
async def test_async_accelerated_index_replaced_branch_not_modified(tmp_path):
    from lancedb.index import IvfFlat

    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("t", [{"vector": [float(i), 1.0]} for i in range(16)])
    stale = await table.branches.create("exp")
    await table.branches.delete("exp")
    await table.branches.create("exp")

    with pytest.raises(RuntimeError, match="deleted and recreated"):
        await stale.create_index(
            "vector", config=IvfFlat(num_partitions=1, accelerator="mps")
        )
    fresh = await db.open_table("t", branch="exp")
    assert await fresh.version() == 1
    assert await fresh.list_indices() == []


@pytest.mark.asyncio
async def test_async_accelerated_index_checkout_after_prepare_cannot_retarget_write(
    tmp_path,
):
    pytest.importorskip("lance")
    from lancedb.index import IvfFlat

    db = await lancedb.connect_async(tmp_path)
    main = await db.create_table(
        "t", [{"id": i, "vector": [float(i), 1.0]} for i in range(32)]
    )
    exp = await main.branches.create("exp")
    await exp.tags.create("exp_v1", 1)
    prepare = main._prepare_pylance_write

    async def prepare_then_checkout():
        snapshot = await prepare()
        await main.checkout("exp_v1")
        return snapshot

    with patch.object(main, "_prepare_pylance_write", prepare_then_checkout):
        await main.create_index(
            "vector", config=IvfFlat(num_partitions=1, accelerator="mps")
        )
    fresh_exp = await db.open_table("t", branch="exp")
    assert await fresh_exp.version() == 1
    assert await fresh_exp.list_indices() == []
    assert main.current_branch() == "exp"


@pytest.mark.asyncio
async def test_async_accelerated_index_branch_replaced_after_prepare_rejected(tmp_path):
    from contextlib import nullcontext
    import inspect

    lance = pytest.importorskip("lance")
    from lancedb.index import IvfFlat

    db = await lancedb.connect_async(tmp_path)
    main = await db.create_table(
        "t", [{"id": i, "vector": [float(i), 1.0]} for i in range(32)]
    )
    stale = await main.branches.create("exp")
    prepare = stale._prepare_pylance_write

    async def prepare_then_replace():
        snapshot = await prepare()
        await main.branches.delete("exp")
        await main.branches.create("exp")
        return snapshot

    supports_branch_root = (
        "_serialized_branch_root"
        in inspect.signature(lance.LanceDataset.__init__).parameters
    )

    async def open_replacement_branch():
        root_uri = await stale.uri()
        return lance.LanceDataset(f"{root_uri}/tree/exp", version=1)

    to_lance_ctx = (
        nullcontext()
        if supports_branch_root
        else patch.object(stale, "to_lance", open_replacement_branch)
    )

    with (
        patch.object(stale, "_prepare_pylance_write", prepare_then_replace),
        to_lance_ctx,
    ):
        with pytest.raises(RuntimeError, match="deleted and recreated"):
            await stale.create_index(
                "vector", config=IvfFlat(num_partitions=1, accelerator="mps")
            )
    fresh = await db.open_table("t", branch="exp")
    assert await fresh.version() == 1
    assert await fresh.list_indices() == []


@pytest.mark.asyncio
async def test_async_accelerated_index_preserves_concurrent_checkout(tmp_path):
    import asyncio
    from threading import Event
    from unittest.mock import AsyncMock

    from lancedb.index import IvfPq

    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("t", [{"vector": [1.0, 2.0]}])
    await table.add([{"vector": [3.0, 4.0]}])
    started, release = Event(), Event()

    def build(**kwargs):
        started.set()
        assert release.wait(10)

    dataset = MagicMock()
    dataset.schema = await table.schema()
    dataset.create_index.side_effect = build
    with patch.object(table, "to_lance", AsyncMock(return_value=dataset)):
        task = asyncio.create_task(
            table.create_index("vector", config=IvfPq(accelerator="mps"))
        )
        assert await asyncio.to_thread(started.wait, 10)
        await table.checkout(1)
        release.set()
        await task
    assert await table.version() == 1


@pytest.mark.asyncio
async def test_accelerated_pq_resolves_default_subvectors_and_validates_num_bits(
    tmp_path,
):
    from unittest.mock import AsyncMock

    from lancedb.index import IvfPq

    db = await lancedb.connect_async(tmp_path)
    table16 = await db.create_table(
        "t16",
        pa.table(
            {
                "vector": pa.FixedSizeListArray.from_arrays(
                    pa.array([float(i) for i in range(32)], type=pa.float32()), 16
                )
            }
        ),
    )
    dataset = MagicMock()
    dataset.schema = await table16.schema()

    with patch.object(table16, "to_lance", AsyncMock(return_value=dataset)):
        await table16.create_index(
            "vector", config=IvfPq(num_partitions=1, accelerator="mps")
        )
    assert dataset.create_index.call_args.kwargs["num_sub_vectors"] == 1

    # num_bits != 8 is rejected before Torch PQ training starts (but allowed for cuVS).
    dataset.reset_mock()
    with patch.object(table16, "to_lance", AsyncMock(return_value=dataset)):
        with pytest.raises(NotImplementedError, match="only supports num_bits=8"):
            await table16.create_index(
                "vector",
                config=IvfPq(
                    num_partitions=1,
                    num_sub_vectors=2,
                    num_bits=4,
                    accelerator="mps",
                ),
            )
    dataset.create_index.assert_not_called()

    dataset.reset_mock()
    with patch.object(table16, "to_lance", AsyncMock(return_value=dataset)):
        await table16.create_index(
            "vector",
            config=IvfPq(
                num_partitions=1,
                num_sub_vectors=2,
                num_bits=4,
                accelerator="cuvs",
            ),
        )
    assert dataset.create_index.call_args.kwargs["num_bits"] == 4


@pytest.mark.asyncio
async def test_async_accelerated_index_rejects_custom_session_store_provider(tmp_path):
    from unittest.mock import AsyncMock

    from lancedb import _lancedb
    from lancedb.index import IvfPq

    test_capsule = getattr(_lancedb, "_test_object_store_provider_capsule", None)
    if test_capsule is None:
        pytest.skip("test provider capsule is only compiled in debug builds")

    registry = lancedb.ObjectStoreRegistry()
    registry.register_provider(
        "shared-memory", lancedb.ObjectStoreProvider.from_capsule(test_capsule())
    )
    session = lancedb.Session(store_registry=registry)
    uri = "shared-memory" + tmp_path.as_uri()[len("file") :]
    db = await lancedb.connect_async(uri, session=session)
    table = await db.create_table("t", [{"vector": [1.0, 2.0]}])

    with patch.object(table, "to_lance", AsyncMock()) as mock_to_lance:
        with pytest.raises(
            NotImplementedError, match="custom Session ObjectStoreProvider"
        ):
            await table.create_index("vector", config=IvfPq(accelerator="mps"))
    mock_to_lance.assert_not_awaited()


@pytest.mark.asyncio
async def test_async_create_index_enterprise_warns_and_ignores_accelerator(caplog):
    import logging
    from unittest.mock import AsyncMock

    from lancedb.index import IvfPq
    from lancedb.table import AsyncTable

    inner_job = MagicMock()
    inner = MagicMock()
    inner._is_native.return_value = False
    inner.create_index = AsyncMock()
    inner.create_index_async = AsyncMock(return_value=inner_job)
    table = AsyncTable(inner)
    cfg = IvfPq(accelerator="cuda")

    with caplog.at_level(logging.WARNING):
        await table.create_index("vector", config=cfg)
        job = await table.create_index_async("vector", config=cfg)

    assert job._inner is inner_job
    inner.create_index.assert_awaited_once()
    inner.create_index_async.assert_awaited_once()
    warnings_logged = [
        rec.message
        for rec in caplog.records
        if "GPU accelerator is not supported in LanceDB Enterprise" in rec.message
    ]
    assert len(warnings_logged) == 2


@pytest.mark.asyncio
async def test_create_index_async_rejects_accelerator(tmp_path):
    from lancedb.index import IvfPq

    sync_db = lancedb.connect(tmp_path)
    sync_table = sync_db.create_table(
        "test_sync", [{"vector": [float(i), float(i + 1)]} for i in range(4)]
    )
    with pytest.raises(NotImplementedError, match="create_index_async.*accelerator"):
        sync_table.create_index_async("vector", config=IvfPq(accelerator="cuda"))

    async_db = await lancedb.connect_async(tmp_path)
    async_table = await async_db.open_table("test_sync")
    with pytest.raises(NotImplementedError, match="create_index_async.*accelerator"):
        await async_table.create_index_async("vector", config=IvfPq(accelerator="cuda"))


@pytest.mark.parametrize("method", ["create_index", "create_index_async"])
@pytest.mark.parametrize("wait_timeout", ["invalid", 1, []])
def test_create_index_invalid_wait_timeout(mem_db: DBConnection, method, wait_timeout):
    table = mem_db.create_table("invalid_timeout", [{"id": 1}])
    with pytest.raises(TypeError):
        getattr(table, method)("id", config=BTree(), wait_timeout=wait_timeout)
    assert table.list_indices() == []


@pytest.mark.parametrize("method", ["create_index", "create_index_async"])
@pytest.mark.parametrize("wait_timeout", [None, timedelta(seconds=1)])
def test_create_index_valid_wait_timeout(mem_db: DBConnection, method, wait_timeout):
    table = mem_db.create_table("valid_timeout", [{"id": 1}])
    result = getattr(table, method)("id", config=BTree(), wait_timeout=wait_timeout)
    if result is not None:
        result.wait()
    assert len(table.list_indices()) == 1


@pytest.mark.parametrize(
    "index_config",
    [
        pytest.param(
            IvfPq(distance_type="cosine", num_partitions=1, num_sub_vectors=1),
            id="IVF_PQ",
        ),
        pytest.param(IvfSq(distance_type="cosine", num_partitions=1), id="IVF_SQ"),
        pytest.param(
            HnswPq(distance_type="cosine", num_partitions=1, num_sub_vectors=1),
            id="IVF_HNSW_PQ",
        ),
        pytest.param(
            HnswSq(distance_type="cosine", num_partitions=1), id="IVF_HNSW_SQ"
        ),
    ],
)
def test_quantized_cosine_matches_pylance_on_same_snapshot(tmp_db, index_config):
    pytest.importorskip("lance")

    # The first five rows are isolated in cosine distance. The far rows fill
    # the PQ training set without making the expected top-k depend on ties.
    dim = 8
    similarity = np.concatenate(
        ([0.92, 0.75, 0.62, 0.48, 0.23], np.linspace(-0.2, -0.95, 251))
    ).astype(np.float32)
    vectors = np.zeros((len(similarity), dim), dtype=np.float32)
    vectors[:, 0] = similarity
    vectors[:, 1] = np.sqrt(1 - similarity**2)
    table = tmp_db.create_table(
        "cosine_snapshot",
        pa.table(
            {
                "id": pa.array(np.arange(len(vectors))),
                "vector": pa.FixedSizeListArray.from_arrays(
                    pa.array(vectors.ravel()), dim
                ),
            }
        ),
    )
    table.create_index("vector", config=index_config)
    query = np.eye(1, dim, dtype=np.float32)[0]
    dataset = table.to_lance()
    assert dataset.version == table.version

    for bounds, expected_ids in [(None, [0, 1, 2]), ((0.2, 0.5), [1, 2])]:
        sdk = (
            table.search(query, vector_column_name="vector")
            .distance_type("cosine")
            .nprobes(1)
            .ef(256)
            .limit(3)
            .select(["id"])
        )
        nearest = {
            "column": "vector",
            "q": query,
            "k": 3,
            "metric": "cosine",
            "nprobes": 1,
            "ef": 256,
        }
        if bounds is not None:
            sdk = sdk.distance_range(*bounds)
            nearest["distance_range"] = bounds

        sdk_result = sdk.to_arrow()
        lance_result = dataset.scanner(columns=["id"], nearest=nearest).to_table()
        assert sdk_result["id"].to_pylist() == expected_ids
        assert lance_result["id"].to_pylist() == expected_ids
        distances = sdk_result["_distance"].to_numpy()
        np.testing.assert_allclose(
            distances, lance_result["_distance"].to_numpy(), atol=1e-6
        )
        expected = 1 - similarity[expected_ids]
        np.testing.assert_allclose(distances, expected, atol=0.015, rtol=0)
        if bounds is not None:
            assert ((bounds[0] <= distances) & (distances < bounds[1])).all()


@patch("lancedb.table.AsyncTable.create_index")
def test_create_index_method(mock_create_index, mem_db: DBConnection):
    table = mem_db.create_table(
        "test",
        data=[
            {"vector": [3.1, 4.1]},
            {"vector": [5.9, 26.5]},
        ],
    )

    table.create_index(
        metric="l2",
        num_partitions=256,
        num_sub_vectors=96,
        vector_column_name="vector",
        replace=True,
        index_cache_size=256,
        num_bits=4,
    )
    expected_config = IvfPq(
        distance_type="l2",
        num_partitions=256,
        num_sub_vectors=96,
        num_bits=4,
    )
    mock_create_index.assert_called_with(
        "vector",
        replace=True,
        config=expected_config,
        wait_timeout=None,
        name=None,
        train=True,
        exist_ok=False,
        progress=None,
    )

    # Test with target_partition_size
    table.create_index(
        metric="l2",
        num_sub_vectors=96,
        vector_column_name="vector",
        replace=True,
        index_cache_size=256,
        num_bits=4,
        target_partition_size=8192,
    )
    expected_config = IvfPq(
        distance_type="l2",
        num_sub_vectors=96,
        num_bits=4,
        target_partition_size=8192,
    )
    mock_create_index.assert_called_with(
        "vector",
        replace=True,
        config=expected_config,
        wait_timeout=None,
        name=None,
        train=True,
        exist_ok=False,
        progress=None,
    )

    # target_partition_size has a default value,
    # so `num_partitions` and `target_partition_size` are not required
    table.create_index(
        metric="l2",
        num_sub_vectors=96,
        vector_column_name="vector",
        replace=True,
        index_cache_size=256,
        num_bits=4,
    )
    expected_config = IvfPq(
        distance_type="l2",
        num_sub_vectors=96,
        num_bits=4,
    )
    mock_create_index.assert_called_with(
        "vector",
        replace=True,
        config=expected_config,
        wait_timeout=None,
        name=None,
        train=True,
        exist_ok=False,
        progress=None,
    )

    table.create_index(
        vector_column_name="my_vector",
        metric="dot",
        index_type="IVF_HNSW_PQ",
        replace=False,
    )
    expected_config = HnswPq(distance_type="dot")
    mock_create_index.assert_called_with(
        "my_vector",
        replace=False,
        config=expected_config,
        wait_timeout=None,
        name=None,
        train=True,
        exist_ok=False,
        progress=None,
    )

    table.create_index(
        vector_column_name="my_vector",
        metric="cosine",
        index_type="IVF_HNSW_SQ",
        sample_rate=0.1,
        m=29,
        ef_construction=10,
    )
    expected_config = HnswSq(
        distance_type="cosine", sample_rate=0.1, m=29, ef_construction=10
    )
    mock_create_index.assert_called_with(
        "my_vector",
        replace=True,
        config=expected_config,
        wait_timeout=None,
        name=None,
        train=True,
        exist_ok=False,
        progress=None,
    )

    table.create_index(
        vector_column_name="my_vector",
        metric="cosine",
        index_type="IVF_HNSW_FLAT",
        sample_rate=0.1,
        m=29,
        ef_construction=10,
    )
    expected_config = HnswFlat(
        distance_type="cosine", sample_rate=0.1, m=29, ef_construction=10
    )
    mock_create_index.assert_called_with(
        "my_vector",
        replace=True,
        config=expected_config,
        wait_timeout=None,
        name=None,
        train=True,
        exist_ok=False,
        progress=None,
    )


@patch("lancedb.table.AsyncTable.get_table_overrides")
def test_get_table_overrides_method(mock_get_table_overrides, mem_db: DBConnection):
    expected = {"job_types": {"cleanup": {"enabled": False}}}
    mock_get_table_overrides.return_value = expected
    table = mem_db.create_table("test", data=[{"id": 1}])

    assert table.get_table_overrides() == expected
    mock_get_table_overrides.assert_called_once_with()


@patch("lancedb.table.AsyncTable.update_table_overrides")
def test_update_table_overrides_method(
    mock_update_table_overrides, mem_db: DBConnection
):
    overrides = {
        "job_types": {
            "cleanup": {"enabled": False},
            "index": {
                "scalar": {
                    "reindex": {
                        "row_threshold": 1000,
                        "ttl_millis": 300000,
                    }
                }
            },
        }
    }
    mock_update_table_overrides.return_value = overrides
    table = mem_db.create_table("test", data=[{"id": 1}])

    assert table.update_table_overrides(**overrides) == overrides
    mock_update_table_overrides.assert_called_once_with(**overrides)


@patch("lancedb.table.AsyncTable.reset_table_overrides")
def test_reset_table_overrides_method(mock_reset_table_overrides, mem_db: DBConnection):
    expected = {}
    mock_reset_table_overrides.return_value = expected
    table = mem_db.create_table("test", data=[{"id": 1}])

    assert table.reset_table_overrides() == expected
    mock_reset_table_overrides.assert_called_once_with()


@pytest.mark.asyncio
async def test_async_update_table_overrides_encodes_json():
    class MockInner:
        async def update_table_overrides(self, encoded_overrides):
            assert json.loads(encoded_overrides) == {
                "job_types": {"cleanup": {"enabled": False}}
            }
            return json.dumps({"job_types": {"cleanup": {"enabled": False}}})

    table = lancedb.table.AsyncTable(MockInner())

    assert await table.update_table_overrides(
        job_types={"cleanup": {"enabled": False}}
    ) == {"job_types": {"cleanup": {"enabled": False}}}


@pytest.mark.parametrize("api", ["legacy", "unified"])
@pytest.mark.parametrize("cuda_failure", ["unavailable", "init_error"])
def test_create_index_cuda_failure_suggests_cpu(
    api, cuda_failure, mem_db: DBConnection
):
    table = mem_db.create_table(
        f"test_cuda_unavailable_{api}",
        data=[{"vector": [3.1, 4.1]}, {"vector": [5.9, 26.5]}],
    )
    torch = MagicMock()
    torch.cuda.is_available.return_value = cuda_failure == "init_error"
    if cuda_failure == "init_error":
        torch.cuda.init.side_effect = RuntimeError("CUDA driver initialization failed")

    with (
        patch.dict(sys.modules, {"torch": torch}),
        patch.object(table, "to_lance") as to_lance,
    ):
        if api == "legacy":
            with (
                pytest.warns(DeprecationWarning, match="create_index"),
                pytest.raises(RuntimeError, match="accelerator=None.*CPU"),
            ):
                table.create_index(
                    metric="dot",
                    num_partitions=1,
                    num_sub_vectors=1,
                    vector_column_name="vector",
                    accelerator="cuda",
                )
        else:
            with pytest.raises(RuntimeError, match="accelerator=None.*CPU"):
                table.create_index(
                    "vector",
                    config=IvfPq(
                        distance_type="dot",
                        num_partitions=1,
                        num_sub_vectors=1,
                        accelerator="cuda",
                    ),
                )

    to_lance.return_value.create_index.assert_not_called()


def test_accelerated_index_progress_callback(mem_db: DBConnection, monkeypatch):
    table = mem_db.create_table("test", [{"vector": [1.0, 2.0]}])
    dataset = MagicMock()
    monkeypatch.setattr(table, "to_lance", lambda: dataset)
    monkeypatch.setattr(table_module, "_validate_index_accelerator", lambda _: None)
    events = []

    table.create_index(
        "vector", config=IvfPq(accelerator="cuda"), progress=events.append
    )
    payload = {
        "event": "progress",
        "stage": "shuffle",
        "completed": 8,
        "total": 10,
        "unit": "rows",
    }
    callback = dataset.create_index.call_args.kwargs["progress_callback"]
    callback(SimpleNamespace(**payload))
    assert events == [payload]


@pytest.mark.parametrize("api", ["new", "legacy"])
def test_accelerated_index_forwards_custom_name(
    mem_db: DBConnection, monkeypatch, api: str
):
    table = mem_db.create_table("test", [{"vector": [1.0, 2.0]}])
    dataset = MagicMock()
    monkeypatch.setattr(table, "to_lance", lambda: dataset)
    monkeypatch.setattr(table_module, "_validate_index_accelerator", lambda _: None)

    if api == "new":
        table.create_index(
            "vector",
            config=IvfPq(accelerator="cuda"),
            name="custom_vec_idx",
        )
    else:
        with pytest.warns(DeprecationWarning, match="create_index"):
            table.create_index(
                "l2",
                vector_column_name="vector",
                accelerator="cuda",
                name="custom_vec_idx",
            )

    assert dataset.create_index.call_args.kwargs["name"] == "custom_vec_idx"

    dataset.create_index.reset_mock()
    table.create_index("vector", config=IvfPq(accelerator="cuda"))
    assert "name" not in dataset.create_index.call_args.kwargs


@patch("lancedb.table.AsyncTable.create_index")
def test_create_index_name_and_train_parameters(
    mock_create_index, mem_db: DBConnection
):
    """Test that name and train parameters are passed correctly to AsyncTable"""
    table = mem_db.create_table(
        "test",
        data=[
            {"vector": [3.1, 4.1], "id": 1},
            {"vector": [5.9, 26.5], "id": 2},
        ],
    )

    # Test with custom name
    table.create_index(vector_column_name="vector", name="my_custom_index")
    expected_config = IvfPq()  # Default config
    mock_create_index.assert_called_with(
        "vector",
        replace=True,
        config=expected_config,
        wait_timeout=None,
        name="my_custom_index",
        train=True,
        exist_ok=False,
        progress=None,
    )

    # Test with train=False
    table.create_index(vector_column_name="vector", train=False)
    mock_create_index.assert_called_with(
        "vector",
        replace=True,
        config=expected_config,
        wait_timeout=None,
        name=None,
        train=False,
        exist_ok=False,
        progress=None,
    )

    # Test with both name and train
    table.create_index(vector_column_name="vector", name="my_index_name", train=True)
    mock_create_index.assert_called_with(
        "vector",
        replace=True,
        config=expected_config,
        wait_timeout=None,
        name="my_index_name",
        train=True,
        exist_ok=False,
        progress=None,
    )


@patch("lancedb.table.AsyncTable.create_index")
def test_create_index_legacy_emits_deprecation_warning(
    mock_create_index, mem_db: DBConnection
):
    table = mem_db.create_table(
        "test",
        data=[{"vector": [3.1, 4.1]}, {"vector": [5.9, 26.5]}],
    )

    with pytest.warns(DeprecationWarning, match="create_index"):
        table.create_index(metric="l2", num_partitions=8, vector_column_name="vector")


@pytest.mark.parametrize(
    "kwargs,expected_config",
    [
        (
            {"index_type": "IVF_HNSW_SQ", "m": 8, "ef_construction": 50},
            HnswSq(distance_type="l2", m=8, ef_construction=50),
        ),
        ({"num_bits": 4}, IvfPq(distance_type="l2", num_bits=4)),
        ({"max_iterations": 10}, IvfPq(distance_type="l2", max_iterations=10)),
        ({"sample_rate": 64}, IvfPq(distance_type="l2", sample_rate=64)),
        (
            {"target_partition_size": 8192},
            IvfPq(distance_type="l2", target_partition_size=8192),
        ),
        ({"num_partitions": 8}, IvfPq(distance_type="l2", num_partitions=8)),
    ],
)
@patch("lancedb.table.AsyncTable.create_index")
def test_create_index_column_first_with_legacy_params(
    mock_create_index, mem_db: DBConnection, kwargs, expected_config
):
    # create_index("<column>", index_type=..., ...) must build the requested
    # index on that column, not the default index with the parameters dropped.
    table = mem_db.create_table(
        "test",
        data=[{"vector": [3.1, 4.1], "emb": [1.0, 2.0]}],
    )

    with pytest.warns(DeprecationWarning, match="create_index"):
        table.create_index("emb", **kwargs)
    mock_create_index.assert_called_with(
        "emb",
        replace=True,
        config=expected_config,
        wait_timeout=None,
        name=None,
        train=True,
        exist_ok=False,
        progress=None,
    )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"num_partitions": 8},
        {"index_type": "IVF_HNSW_SQ"},
        {"m": 8},
        {"vector_column_name": "emb"},
        {"target_partition_size": 8192},
    ],
)
@patch("lancedb.table.AsyncTable.create_index")
def test_create_index_config_rejects_legacy_params(
    mock_create_index, mem_db: DBConnection, kwargs
):
    table = mem_db.create_table(
        "test",
        data=[{"vector": [3.1, 4.1], "emb": [1.0, 2.0]}],
    )

    with pytest.raises(ValueError, match=next(iter(kwargs))):
        table.create_index("vector", config=IvfPq(), **kwargs)
    mock_create_index.assert_not_called()


@patch("lancedb.table.AsyncTable.create_index")
def test_create_index_new_api(mock_create_index, mem_db: DBConnection):
    table = mem_db.create_table(
        "test",
        data=[
            {"vector": [3.1, 4.1], "category": "a", "text": "hello world"},
            {"vector": [5.9, 26.5], "category": "b", "text": "goodbye"},
        ],
    )

    # Vector index via new API should not warn
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        table.create_index("vector", config=IvfPq(distance_type="l2"))
    mock_create_index.assert_called_with(
        "vector",
        replace=True,
        config=IvfPq(distance_type="l2"),
        wait_timeout=None,
        name=None,
        train=True,
        exist_ok=False,
        progress=None,
    )

    # Scalar index via new API
    table.create_index("category", config=BTree())
    mock_create_index.assert_called_with(
        "category",
        replace=True,
        config=BTree(),
        wait_timeout=None,
        name=None,
        train=True,
        exist_ok=False,
        progress=None,
    )

    # FTS index via new API
    table.create_index("text", config=FTS(with_position=True))
    mock_create_index.assert_called_with(
        "text",
        replace=True,
        config=FTS(with_position=True),
        wait_timeout=None,
        name=None,
        train=True,
        exist_ok=False,
        progress=None,
    )


def test_create_with_nans(mem_db: DBConnection):
    # by default we raise an error on bad input vectors
    bad_data = [
        {"vector": [np.nan], "item": "bar", "price": 20.0},
        {"vector": [5], "item": "bar", "price": 20.0},
        {"vector": [np.nan, np.nan], "item": "bar", "price": 20.0},
        {"vector": [np.nan, 5.0], "item": "bar", "price": 20.0},
    ]
    for row in bad_data:
        with pytest.raises(ValueError):
            mem_db.create_table(
                "error_test",
                data=[{"vector": [3.1, 4.1], "item": "foo", "price": 10.0}, row],
            )

    table = mem_db.create_table(
        "drop_test",
        data=[
            {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
            {"vector": [np.nan], "item": "bar", "price": 20.0},
            {"vector": [5], "item": "bar", "price": 20.0},
            {"vector": [np.nan, np.nan], "item": "bar", "price": 20.0},
        ],
        on_bad_vectors="drop",
    )
    assert len(table) == 1

    # We can fill bad input with some value
    table = mem_db.create_table(
        "fill_test",
        data=[
            {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
            {"vector": [2.1, 4.1], "item": "foo", "price": 9.0},
            {"vector": [np.nan], "item": "bar", "price": 20.0},
            {"vector": [np.nan, 5.0], "item": "bar", "price": 21.0},
            {"vector": [5], "item": "bar", "price": 22.0},
        ],
        on_bad_vectors="fill",
        fill_value=0.0,
    )
    assert len(table) == 5
    arrow_tbl = table.search().where("item == 'bar'").to_arrow()
    filled_vectors = {
        row["price"]: row["vector"]
        for row in arrow_tbl.select(["price", "vector"]).to_pylist()
    }
    assert np.allclose(filled_vectors[20.0], np.array([0.0, 0.0]))
    assert np.allclose(filled_vectors[21.0], np.array([0.0, 5.0]))
    assert np.allclose(filled_vectors[22.0], np.array([5.0, 0.0]))


def _batches_with_bad_vectors_in_later_batch():
    # The second batch's majority dimension (3) differs from the first one's (2)
    yield pa.RecordBatch.from_pylist(
        [{"vector": [1.0, 2.0], "id": 0}, {"vector": [3.0, 4.0], "id": 1}]
    )
    yield pa.RecordBatch.from_pylist(
        [
            {"vector": [5.0, 6.0, 7.0], "id": 2},
            {"vector": [8.0, 9.0, 10.0], "id": 3},
            {"vector": [11.0, 12.0], "id": 4},
            {"vector": [13.0], "id": 5},
        ]
    )


@pytest.mark.parametrize("on_bad_vectors", ["drop", "fill", "null"])
def test_create_from_batches_with_bad_vectors_in_later_batch(
    mem_db: DBConnection, on_bad_vectors
):
    # The vector dimension guessed from the first batch must be used for
    # later batches too, even when their own majority dimension differs.
    table = mem_db.create_table(
        "test",
        data=_batches_with_bad_vectors_in_later_batch(),
        on_bad_vectors=on_bad_vectors,
        fill_value=42.0,
    )

    assert table.schema.field("vector").type == pa.list_(pa.float32(), 2)
    if on_bad_vectors == "drop":
        expected = [
            {"vector": [1.0, 2.0], "id": 0},
            {"vector": [3.0, 4.0], "id": 1},
            {"vector": [11.0, 12.0], "id": 4},
        ]
    else:
        # "fill" truncates vectors that are too long and pads short ones
        fill = on_bad_vectors == "fill"
        expected = [
            {"vector": [1.0, 2.0], "id": 0},
            {"vector": [3.0, 4.0], "id": 1},
            {"vector": [5.0, 6.0] if fill else None, "id": 2},
            {"vector": [8.0, 9.0] if fill else None, "id": 3},
            {"vector": [11.0, 12.0], "id": 4},
            {"vector": [13.0, 42.0] if fill else None, "id": 5},
        ]
    assert table.to_arrow().to_pylist() == expected


def test_create_from_batches_errors_on_bad_vectors_in_later_batch(
    mem_db: DBConnection,
):
    # Every vector in the second batch has the same, wrong, dimension
    def batches():
        yield pa.RecordBatch.from_pylist([{"vector": [1.0, 2.0], "id": 0}])
        yield pa.RecordBatch.from_pylist([{"vector": [3.0, 4.0, 5.0], "id": 1}])

    # The ValueError raised while reading the batches is wrapped in a
    # RuntimeError by the writer.
    with pytest.raises(RuntimeError, match="variable length vectors"):
        mem_db.create_table("test", data=batches(), on_bad_vectors="error")


@pytest.mark.parametrize("on_bad_vectors", ["error", "drop", "fill", "null"])
def test_bad_vector_scan_skips_parent_indices_for_clean_vectors(
    mem_db: DBConnection, monkeypatch, on_bad_vectors
):
    # The parent index array holds one int64 per vector element, so it must
    # only be built when there is a NaN or null element to locate.
    calls = []
    list_parent_indices = table_module.pc.list_parent_indices

    def counting_list_parent_indices(*args, **kwargs):
        calls.append(None)
        return list_parent_indices(*args, **kwargs)

    monkeypatch.setattr(
        table_module.pc, "list_parent_indices", counting_list_parent_indices
    )
    vector_type = pa.list_(pa.float32(), 2)

    def create(name, vectors):
        data = pa.table({"vector": pa.array(vectors, type=vector_type)})
        return mem_db.create_table(
            name, data, on_bad_vectors=on_bad_vectors, fill_value=42.0
        )

    clean = [[1.0, 2.0], None, [3.0, 4.0]]
    assert create("clean", clean).to_arrow()["vector"].to_pylist() == clean
    assert not calls

    dirty = [[1.0, float("nan")], None, [None, 3.0], [4.0, 5.0]]
    if on_bad_vectors == "error":
        # Create can wrap errors from lazy Arrow readers in RuntimeError.
        with pytest.raises((ValueError, RuntimeError), match="has NaNs or null values"):
            create("dirty", dirty)
    else:
        expected = {
            "drop": [None, [4.0, 5.0]],
            "fill": [[1.0, 42.0], None, [42.0, 3.0], [4.0, 5.0]],
            "null": [None, None, None, [4.0, 5.0]],
        }[on_bad_vectors]
        assert create("dirty", dirty).to_arrow()["vector"].to_pylist() == expected
    assert calls


@pytest.mark.parametrize("force_legacy", [False, True], ids=["installed", "fallback"])
def test_create_float16_vectors_uses_supported_nan_kernel(
    mem_db: DBConnection, monkeypatch, force_legacy
):
    is_nan = table_module.pc.is_nan
    expected_type = pa.float16()
    if force_legacy:
        monkeypatch.setattr(table_module, "_float16_is_nan_supported", lambda: False)
        expected_type = pa.float32()
    else:
        try:
            is_nan(pa.array(np.empty(0, dtype=np.float16)))
        except pa.ArrowNotImplementedError:
            expected_type = pa.float32()

    scanned_types = []

    def track_is_nan(values):
        # Skip the one-time kernel capability probe.
        if len(values):
            scanned_types.append(values.type)
        return is_nan(values)

    monkeypatch.setattr(table_module.pc, "is_nan", track_is_nan)
    values = pa.array(
        np.array([1, 2, -0.0, 4, 5, 6, np.inf, -np.inf], dtype=np.float16)
    )
    vectors = pa.FixedSizeListArray.from_arrays(values, 2).slice(1)
    data = pa.table({"vector": vectors})
    table = mem_db.create_table("fp16", data.to_reader(max_chunksize=2))

    assert table.to_arrow().equals(data)
    assert scanned_types == [expected_type, expected_type]


@pytest.mark.parametrize("force_legacy", [False, True], ids=["installed", "fallback"])
@pytest.mark.parametrize(
    "input_type",
    [pa.list_(pa.float16(), 2), pa.list_(pa.float16()), pa.large_list(pa.float16())],
    ids=["fixed_size_list", "list", "large_list"],
)
def test_fill_float16_vectors_without_half_float_kernels(
    mem_db: DBConnection, monkeypatch, input_type, force_legacy
):
    if force_legacy:
        if_else, is_nan = table_module.pc.if_else, table_module.pc.is_nan

        def without_half_floats(kernel, column):
            # PyArrow added these half-float kernels in 21.
            def call(*args):
                if pa.types.is_float16(args[column].type):
                    raise pa.ArrowNotImplementedError("no half-float kernel")
                return kernel(*args)

            return call

        monkeypatch.setattr(table_module, "_float16_is_nan_supported", lambda: False)
        monkeypatch.setattr(table_module.pc, "is_nan", without_half_floats(is_nan, 0))
        monkeypatch.setattr(table_module.pc, "if_else", without_half_floats(if_else, 2))

    def half(*values):
        # PyArrow 16 builds half floats from NumPy values only.
        return [None if value is None else np.float16(value) for value in values]

    vectors = [
        half(1, np.nan),
        half(None, -0.0),
        None,
        # The largest, smallest normal and smallest subnormal half floats.
        half(65504, 2**-14),
        half(np.inf, 2**-24),
    ]
    expected = [[1.0, 1 / 3], [1 / 3, -0.0], None, [65504.0, 2**-14], [np.inf, 2**-24]]
    if not pa.types.is_fixed_size_list(input_type):
        vectors += [half(4), half(5, 6, 7)]
        expected += [[4.0, 1 / 3], [5.0, 6.0]]
    schema = pa.schema([pa.field("vector", pa.list_(pa.float16(), 2))])

    table = mem_db.create_table(
        "fp16_fill",
        pa.table({"vector": pa.array(vectors, type=input_type)}),
        schema=schema,
        on_bad_vectors="fill",
        fill_value=1 / 3,
    )

    actual = table.to_arrow()["vector"].combine_chunks()
    assert actual.type == schema.field("vector").type
    assert actual.is_null().to_pylist() == [row is None for row in expected]
    # Compare the bits so that rounding and the sign of zero count.
    np.testing.assert_array_equal(
        actual.flatten().to_numpy(zero_copy_only=False).view(np.uint16),
        np.array([row for row in expected if row], dtype=np.float16)
        .ravel()
        .view(np.uint16),
    )


def test_add_with_nans(mem_db: DBConnection):
    schema = pa.schema(
        [
            pa.field("vector", pa.list_(pa.float32(), 2), nullable=True),
            pa.field("item", pa.string(), nullable=True),
            pa.field("price", pa.float64(), nullable=False),
        ],
    )
    table = mem_db.create_table("test", schema=schema)
    # by default we raise an error on bad input vectors
    bad_data = [
        {"vector": [np.nan], "item": "bar", "price": 20.0},
        {"vector": [5], "item": "bar", "price": 20.0},
        {"vector": [np.nan, np.nan], "item": "bar", "price": 20.0},
        {"vector": [np.nan, 5.0], "item": "bar", "price": 20.0},
    ]
    for row in bad_data:
        with pytest.raises(ValueError):
            table.add(
                data=[row],
            )

    table.add(
        [
            {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
            {"vector": [2.1, 4.1], "item": "foo", "price": 9.0},
            {"vector": [np.nan], "item": "bar", "price": 20.0},
            {"vector": [5], "item": "bar", "price": 20.0},
            {"vector": [np.nan, np.nan], "item": "bar", "price": 20.0},
        ],
        on_bad_vectors="drop",
    )
    assert len(table) == 2
    table.delete("true")

    # We can fill bad input with some value
    table.add(
        data=[
            {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
            {"vector": [np.nan], "item": "bar", "price": 20.0},
            {"vector": [np.nan, 5.0], "item": "bar", "price": 21.0},
            {"vector": [5], "item": "bar", "price": 22.0},
        ],
        on_bad_vectors="fill",
        fill_value=0.0,
    )
    assert len(table) == 4
    arrow_tbl = table.search().where("item == 'bar'").to_arrow()
    filled_vectors = {
        row["price"]: row["vector"]
        for row in arrow_tbl.select(["price", "vector"]).to_pylist()
    }
    assert np.allclose(filled_vectors[20.0], np.array([0.0, 0.0]))
    assert np.allclose(filled_vectors[21.0], np.array([0.0, 5.0]))
    assert np.allclose(filled_vectors[22.0], np.array([5.0, 0.0]))


@pytest.mark.parametrize("operation", ["create", "append", "overwrite"])
@pytest.mark.parametrize("input_type", ["pandas", "rows", "arrow"])
@pytest.mark.parametrize("on_bad_vectors", [None, "error", "drop", "fill", "null"])
def test_write_vectors_with_null_elements(
    mem_db: DBConnection, operation, input_type, on_bad_vectors
):
    schema = pa.schema({"vector": pa.list_(pa.float32(), 2), "id": pa.int64()})
    vectors = [[3.0, 4.0], [np.nan, 1.0], [np.nan, np.nan]]
    if input_type == "pandas":
        pd = pytest.importorskip("pandas")

        data = pd.DataFrame(
            {
                "vector": [np.array(v, dtype=np.float32) for v in vectors],
                "id": [0, 1, 2],
            }
        )
    else:
        # Pandas turns the NaNs above into null child elements. Explicit nulls
        # in other input formats must follow the same bad-vector policy.
        data = [
            {"vector": [3.0, 4.0], "id": 0},
            {"vector": [None, 1.0], "id": 1},
            {"vector": [None, None], "id": 2},
        ]
        if input_type == "arrow":
            data = pa.Table.from_pylist(data, schema=schema)

    options = {} if on_bad_vectors is None else {"on_bad_vectors": on_bad_vectors}
    if on_bad_vectors == "fill":
        options["fill_value"] = 42.0

    table = None
    if operation != "create":
        table = mem_db.create_table("test", schema=schema)

    def write():
        if operation == "create":
            return mem_db.create_table("test", data=data, schema=schema, **options)
        table.add(data, mode=operation, **options)
        return table

    if on_bad_vectors in (None, "error"):
        # Create/overwrite can wrap errors from lazy Arrow readers in RuntimeError.
        expected_error = (
            ValueError if operation == "append" else (ValueError, RuntimeError)
        )
        with pytest.raises(expected_error, match="NaN|null"):
            write()
        if table is not None:
            assert table.count_rows() == 0
        return

    table = write()
    if on_bad_vectors == "drop":
        expected = [{"vector": [3.0, 4.0], "id": 0}]
    else:
        expected = [
            {"vector": [3.0, 4.0], "id": 0},
            {"vector": [42.0, 1.0] if on_bad_vectors == "fill" else None, "id": 1},
            {"vector": [42.0, 42.0] if on_bad_vectors == "fill" else None, "id": 2},
        ]
    assert table.to_arrow().to_pylist() == expected


@pytest.mark.parametrize("column", ["vector", "text_embedding", "image_VECTOR"])
@pytest.mark.parametrize("operation", ["create", "append", "overwrite"])
@pytest.mark.parametrize(
    "policy, expected_vectors",
    [
        ("drop", [[1.0, 2.0], [3.0, 4.0]]),
        ("fill", [[1.0, 2.0], [3.0, 4.0], [5.0, -1.0], [-1.0, 6.0]]),
        ("null", [[1.0, 2.0], [3.0, 4.0], None, None]),
    ],
)
def test_bad_vectors_in_name_inferred_columns(
    mem_db: DBConnection, column, operation, policy, expected_vectors
):
    vectors = [[1.0, 2.0], [3.0, 4.0], [5.0], [np.nan, 6.0]]
    rows = [{"id": i, column: vector} for i, vector in enumerate(vectors)]
    options = {"on_bad_vectors": policy, "fill_value": -1.0}

    if operation == "create":
        table = mem_db.create_table("test", rows, **options)
        expected_rows = []
    else:
        initial_row = {"id": -1, column: [7.0, 8.0]}
        table = mem_db.create_table("test", [initial_row])
        table.add(rows, mode=operation, **options)
        expected_rows = [initial_row] if operation == "append" else []

    expected_rows.extend(
        {"id": i, column: vector} for i, vector in enumerate(expected_vectors)
    )
    assert table.schema.field(column).type == pa.list_(pa.float32(), 2)
    assert table.to_arrow().to_pylist() == expected_rows


def test_bad_vectors_in_name_inferred_columns_default_error(mem_db: DBConnection):
    with pytest.raises(ValueError, match="Vector column 'embedding' has NaNs"):
        mem_db.create_table(
            "test", [{"embedding": [1.0, 2.0]}, {"embedding": [np.nan, 4.0]}]
        )


@pytest.mark.parametrize("operation", ["create", "append", "overwrite"])
@pytest.mark.parametrize("input_type", ["rows", "arrow"])
@pytest.mark.parametrize("policy", ["drop", "fill"])
def test_bad_vectors_preserve_declared_nullable_parent(
    mem_db: DBConnection, operation, input_type, policy
):
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("vector", pa.list_(pa.float32(), 2), nullable=True),
            pa.field("embedding_history", pa.list_(pa.float32(), 2), nullable=True),
        ]
    )
    rows = [
        {"id": 0, "vector": [1.0, 2.0], "embedding_history": None},
        {"id": 1, "vector": [3.0, 4.0], "embedding_history": [10.0, 11.0]},
        {"id": 2, "vector": [np.nan, 6.0], "embedding_history": [12.0, 13.0]},
        {"id": 3, "vector": [7.0, 8.0], "embedding_history": [np.nan, 15.0]},
    ]
    input_schema = schema
    if operation == "overwrite":
        # The existing schema establishes nullability, not the replacement width.
        input_schema = schema.set(1, pa.field("vector", pa.list_(pa.float32(), 3)))
        rows = [{**row, "vector": [*row["vector"], 7.0]} for row in rows]

    data = (
        pa.RecordBatch.from_pylist(rows, schema=input_schema)
        if input_type == "arrow"
        else rows
    )
    options = {"on_bad_vectors": policy, "fill_value": -1.0}

    initial = {"id": -1, "vector": [9.0, 9.0], "embedding_history": None}
    if operation == "create":
        # An Arrow batch already declares its field types and nullability.
        mem_db.create_table(
            "test",
            data=data,
            schema=schema if input_type == "rows" else None,
            **options,
        )
    else:
        table = mem_db.create_table("test", data=[initial], schema=schema)
        table.add(data, mode=operation, **options)

    expected = [initial] if operation == "append" else []
    expected.extend(rows[:2])
    if policy == "fill":
        expected.extend(
            [
                {**rows[2], "vector": [-1.0, *rows[2]["vector"][1:]]},
                {**rows[3], "embedding_history": [-1.0, 15.0]},
            ]
        )

    reopened = mem_db.open_table("test")
    assert reopened.schema == input_schema
    assert reopened.to_arrow().to_pylist() == expected


@pytest.mark.parametrize("operation", ["create", "append", "overwrite"])
@pytest.mark.parametrize(
    "policy, expected_ids, expected_vectors",
    [
        ("drop", [0, 2], [[1.0, 2.0], [5.0, 6.0]]),
        ("fill", [0, 1, 2], [[1.0, 2.0], [-1.0, 4.0], [5.0, 6.0]]),
        ("null", [0, 1, 2], [[1.0, 2.0], None, [5.0, 6.0]]),
    ],
)
def test_bad_vectors_in_rank_one_tensor_column(
    mem_db: DBConnection, operation, policy, expected_ids, expected_vectors
):
    vectors = pa.FixedShapeTensorArray.from_numpy_ndarray(
        np.array([[1.0, 2.0], [np.nan, 4.0], [5.0, 6.0]], dtype=np.float32)
    )
    data = pa.table({"id": [0, 1, 2], "vector": vectors})
    options = {"on_bad_vectors": policy, "fill_value": -1.0}

    initial = pa.table(
        {
            "id": [-1],
            "vector": pa.FixedShapeTensorArray.from_numpy_ndarray(
                np.array([[9.0, 9.0]], dtype=np.float32)
            ),
        }
    )
    if operation == "create":
        table = mem_db.create_table("test", data, **options)
    else:
        table = mem_db.create_table("test", initial)
        table.add(data, mode=operation, **options)

    if operation == "append":
        expected_ids = [-1, *expected_ids]
        expected_vectors = [[9.0, 9.0], *expected_vectors]
    result = table.to_arrow()
    assert result.schema.field("vector").type == vectors.type
    assert result["id"].to_pylist() == expected_ids
    assert result["vector"].to_pylist() == expected_vectors


@pytest.mark.parametrize("tensor", [False, True])
def test_null_bad_vectors_in_non_nullable_vector_input(mem_db: DBConnection, tensor):
    vectors = pa.FixedShapeTensorArray.from_numpy_ndarray(
        np.array([[1.0, 2.0], [np.nan, 4.0], [5.0, 6.0]], dtype=np.float32)
    )
    if not tensor:
        vectors = vectors.storage
    table = mem_db.create_table(
        "test", schema=pa.schema([pa.field("vector", vectors.type, nullable=True)])
    )
    data = pa.Table.from_arrays(
        [vectors], schema=pa.schema([pa.field("vector", vectors.type, nullable=False)])
    )

    table.add(data, on_bad_vectors="null")

    assert table.to_arrow()["vector"].to_pylist() == [[1.0, 2.0], None, [5.0, 6.0]]


@pytest.mark.parametrize("tensor", [False, True])
def test_null_bad_vectors_keep_requested_non_nullable_schema(
    mem_db: DBConnection, tensor
):
    vectors = pa.FixedShapeTensorArray.from_numpy_ndarray(
        np.array([[1.0, 2.0]], dtype=np.float32)
    )
    if not tensor:
        vectors = vectors.storage
    schema = pa.schema([pa.field("vector", vectors.type, nullable=False)])
    data = pa.Table.from_arrays([vectors], schema=schema)

    table = mem_db.create_table("test", data, schema=schema, on_bad_vectors="null")

    assert not table.schema.field("vector").nullable
    null_vector = pa.array([None], type=pa.list_(pa.float32(), 2))
    if tensor:
        null_vector = pa.ExtensionArray.from_storage(vectors.type, null_vector)
    with pytest.raises(Exception, match="null"):
        table.add(pa.table({"vector": null_vector}))
    assert table.count_rows() == 1


@pytest.mark.parametrize("tensor", [False, True])
@pytest.mark.parametrize("mode", ["create", "overwrite"])
def test_null_bad_vectors_rejected_by_non_nullable_target(
    mem_db: DBConnection, tensor, mode
):
    vectors = pa.FixedShapeTensorArray.from_numpy_ndarray(
        np.array([[1.0, 2.0], [np.nan, 4.0], [5.0, 6.0]], dtype=np.float32)
    )
    if not tensor:
        vectors = vectors.storage
    # The input field is nullable (PyArrow's default), the requested one is not.
    data = pa.table({"id": [0, 1, 2], "vector": vectors})
    schema = data.schema.set(1, pa.field("vector", vectors.type, nullable=False))
    if mode == "overwrite":
        mem_db.create_table("test", data.slice(0, 1).cast(schema), schema=schema)

    # The sanitizer's error surfaces through the native writer as RuntimeError.
    with pytest.raises((ValueError, RuntimeError), match="is not nullable"):
        mem_db.create_table(
            "test", data, schema=schema, on_bad_vectors="null", mode=mode
        )

    if mode == "overwrite":
        table = mem_db.open_table("test")
        assert not table.schema.field("vector").nullable
        assert table.to_arrow()["vector"].to_pylist() == [[1.0, 2.0]]
    # Replacing the bad vector instead of nulling it still works.
    table = mem_db.create_table(
        "test", data, schema=schema, on_bad_vectors="fill", mode="overwrite"
    )
    assert table.to_arrow()["vector"].to_pylist() == [
        [1.0, 2.0],
        [0.0, 4.0],
        [5.0, 6.0],
    ]


@pytest.mark.parametrize("bad_prefix", [[np.nan, 3.0], [np.nan, 3.0, 4.0]])
def test_bad_vectors_inferred_reader_uses_surviving_rows(
    mem_db: DBConnection, bad_prefix
):
    first = pa.record_batch({"id": [0], "text_embedding": [bad_prefix]})
    second = pa.record_batch({"id": [1, 2], "text_embedding": [[1.0, 2.0], [3.0, 4.0]]})
    third = pa.record_batch(
        {
            "id": [3, 4, 5],
            "text_embedding": [[1.0, 2.0, 3.0], [4.0, 5.0, 6.0], [5.0, 6.0]],
        }
    )
    reader = pa.RecordBatchReader.from_batches(first.schema, [first, second, third])
    mem_db.create_table("test", reader, on_bad_vectors="drop")

    reopened = mem_db.open_table("test")
    assert reopened.schema.field("text_embedding").type == pa.list_(pa.float32(), 2)
    assert reopened.to_arrow().to_pylist() == [
        {"id": 1, "text_embedding": [1.0, 2.0]},
        {"id": 2, "text_embedding": [3.0, 4.0]},
        {"id": 5, "text_embedding": [5.0, 6.0]},
    ]
    result = (
        reopened.search([1.0, 2.0], vector_column_name="text_embedding")
        .limit(1)
        .to_arrow()
    )
    assert result["id"].to_pylist() == [1]


def test_add_with_empty_fixed_size_list_drops_bad_rows(mem_db: DBConnection):
    class Schema(LanceModel):
        text: str
        embedding: Vector(16)

    table = mem_db.create_table("test_empty_embeddings", schema=Schema)
    table.add(
        [
            {"text": "hello", "embedding": []},
            {"text": "bar", "embedding": [0.1] * 16},
        ],
        on_bad_vectors="drop",
    )

    data = table.to_arrow()
    assert data["text"].to_pylist() == ["bar"]
    assert np.allclose(data["embedding"].to_pylist()[0], np.array([0.1] * 16))


def test_add_nullable_fixed_size_list_with_none(mem_db: DBConnection):
    """Regression test for issue #2340."""
    table = mem_db.create_table(
        "test_nullable_fixed_size_list",
        schema=pa.schema(
            [
                pa.field("id", pa.string()),
                pa.field("feature", pa.list_(pa.float32(), 256)),
                pa.field("tags", pa.list_(pa.string())),
            ]
        ),
    )

    table.add([{"id": "1", "feature": None, "tags": ["tag1", "tag2"]}])

    result = table.to_arrow()
    assert result.to_pylist() == [
        {"id": "1", "feature": None, "tags": ["tag1", "tag2"]}
    ]


def test_add_nullable_struct_with_none(mem_db: DBConnection):
    """Regression test for issue #2654: a nullable struct column whose
    first batch contains only None values must not crash in
    _align_field_types with AttributeError: 'pyarrow.lib.DataType'
    object has no attribute 'fields'.

    PyArrow infers an all-None struct column as `null` (not `struct`),
    so the type-alignment path needs to handle the case where the
    source field type is null and use the target type directly.
    """
    # Use the v2.1 file format so that nullable structs are supported.
    table = mem_db.create_table(
        "test_nullable_struct",
        schema=pa.schema(
            [
                pa.field("id", pa.string()),
                pa.field(
                    "data",
                    pa.struct([pa.field("x", pa.float32())]),
                    nullable=True,
                ),
            ]
        ),
        storage_options=dict(new_table_data_storage_version="2.1"),
    )

    # Adding a row with a non-null struct should work.
    table.add([{"id": "1", "data": {"x": 1.0}}])

    # Adding a row with None for the nullable struct field should also
    # work — this is what used to crash.
    table.add([{"id": "2", "data": None}])

    result = table.to_arrow()
    assert result.num_rows == 2
    assert result.column("id").to_pylist() == ["1", "2"]
    assert result.column("data").to_pylist() == [{"x": 1.0}, None]


def test_read_mostly_null_list_v2_2_page_boundary(tmp_path):
    # Regression test for #3194. This row/value count crosses a v2.2 structural
    # encoding page boundary where Lance 3.0.0 sliced repetition/definition
    # levels by row offset and decoded child arrays at different lengths.
    num_rows = 64_885
    num_values = 217
    list_type = pa.list_(pa.float32())
    source = pa.table(
        {
            "id": np.arange(num_rows, dtype=np.int64),
            "coords": pa.array(
                [[1.0, 2.0, 3.0, 4.0]] * num_values + [None] * (num_rows - num_values),
                type=list_type,
            ),
        }
    )
    db = lancedb.connect(
        tmp_path,
        storage_options={"new_table_data_storage_version": "2.2"},
    )
    table = db.create_table("test_sparse_nullable_list", data=source)

    result = table.search().select(["id", "coords"]).limit(num_rows).to_arrow()

    assert result.equals(source)


def test_add_with_integer_embeddings_preserves_casting(mem_db: DBConnection):
    class Schema(LanceModel):
        text: str
        embedding: Vector(4)

    table = mem_db.create_table("test_integer_embeddings", schema=Schema)
    table.add(
        [{"text": "foo", "embedding": [1, 2, 3, 4]}],
        on_bad_vectors="drop",
    )

    assert table.to_arrow()["embedding"].to_pylist() == [[1.0, 2.0, 3.0, 4.0]]


@pytest.fixture
def count_list_rebuilds(monkeypatch):
    """Record each list-typed ``pa.array`` call that converts Python lists.

    Rebuilding a vector column with ``pa.array(column.to_pylist(), type=...)``
    creates one Python object per element, so a supported cast must make none.
    Tests build their inputs first and call ``clear()`` before the code under
    test, because inputs use ``pa.array`` too.
    """
    rebuilds = []
    real_array = pa.array

    def counting_array(obj, *args, **kwargs):
        target = kwargs.get("type", args[0] if args else None)
        if isinstance(obj, list) and target is not None and _is_list_like_type(target):
            rebuilds.append(len(obj))
        return real_array(obj, *args, **kwargs)

    monkeypatch.setattr(pa, "array", counting_array)
    return rebuilds


def _is_list_like_type(data_type: pa.DataType) -> bool:
    return (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
    )


def _vectors_with_hidden_values(fixed_size: bool) -> pa.Array:
    # The null row keeps child values that no float32 vector can hold exactly.
    values = pa.array([2**40] * 3 + [1, 2, 3], type=pa.int64())
    mask = pa.array([True, False])
    if fixed_size:
        return pa.FixedSizeListArray.from_arrays(values, 3, mask=mask)
    offsets = pa.array([0, 3, 6], type=pa.int32())
    return pa.ListArray.from_arrays(offsets, values, mask=mask)


_ROWS = [[100, 200, 300], [1, 2, 3], [4, 5, 6], [7, 8, 9], [0, 0, 0]]
_ONE_TO_NINE = [[1.0, 2.0, 3.0], [4.0, 5.0, 6.0], [7.0, 8.0, 9.0]]

# name -> (vectors, on_bad_vectors, expected stored vectors)
_INTEGER_VECTOR_CASES = {
    "list_int64": (
        lambda: pa.array(_ROWS[1:4], type=pa.list_(pa.int64())),
        "error",
        _ONE_TO_NINE,
    ),
    "list_uint8": (
        lambda: pa.array(_ROWS[1:4], type=pa.list_(pa.uint8())),
        "error",
        _ONE_TO_NINE,
    ),
    "large_list_int64": (
        lambda: pa.array(_ROWS[1:4], type=pa.large_list(pa.int64())),
        "error",
        _ONE_TO_NINE,
    ),
    "fsl_int64": (
        lambda: pa.array(_ROWS[1:4], type=pa.list_(pa.int64(), 3)),
        "error",
        _ONE_TO_NINE,
    ),
    "sliced_list_int64": (
        lambda: pa.array(_ROWS, type=pa.list_(pa.int64())).slice(1, 3),
        "error",
        _ONE_TO_NINE,
    ),
    "sliced_fsl_int64": (
        lambda: pa.array(_ROWS, type=pa.list_(pa.int64(), 3)).slice(1, 3),
        "error",
        _ONE_TO_NINE,
    ),
    "null_rows": (
        lambda: pa.array([None, [4, 5, 6], None], type=pa.list_(pa.int64())),
        "error",
        [None, [4.0, 5.0, 6.0], None],
    ),
    "null_elements_nulled": (
        lambda: pa.array([[1, None, 3], [4, 5, 6]], type=pa.list_(pa.int64())),
        "null",
        [None, [4.0, 5.0, 6.0]],
    ),
    "null_elements_dropped": (
        lambda: pa.array([[1, None, 3], [4, 5, 6]], type=pa.list_(pa.int64())),
        "drop",
        [[4.0, 5.0, 6.0]],
    ),
    "all_null_list_int64": (
        lambda: pa.array([None, None], type=pa.list_(pa.int64())),
        "error",
        [None, None],
    ),
    "all_null_list_null": (
        lambda: pa.array([None, None], type=pa.list_(pa.null())),
        "error",
        [None, None],
    ),
    "empty_list_null": (
        lambda: pa.array([[], None, []], type=pa.list_(pa.null())),
        "null",
        [None, None, None],
    ),
    "hidden_under_null_list": (
        lambda: _vectors_with_hidden_values(False),
        "error",
        [None, [1.0, 2.0, 3.0]],
    ),
    "hidden_under_null_fsl": (
        lambda: _vectors_with_hidden_values(True),
        "error",
        [None, [1.0, 2.0, 3.0]],
    ),
}


def _python_rebuild(vectors: pa.Array, value_type: pa.DataType) -> pa.Array:
    return pa.array(vectors.to_pylist(), type=pa.list_(value_type))


def _skip_unless_float16_builds(value_type: pa.DataType) -> None:
    if (
        pa.types.is_float16(value_type)
        and not table_module._python_numbers_build_float16()
    ):
        pytest.skip("this PyArrow cannot build float16 from Python numbers")


@pytest.mark.parametrize("value_type", [pa.float16(), pa.float32(), pa.float64()])
@pytest.mark.parametrize("case", _INTEGER_VECTOR_CASES)
def test_rebuild_as_list_vectors_matches_python_rebuild(case, value_type):
    _skip_unless_float16_builds(value_type)
    vectors = _INTEGER_VECTOR_CASES[case][0]()

    rebuilt = table_module._rebuild_as_list_vectors(vectors, value_type)
    expected = _python_rebuild(vectors, value_type)

    assert rebuilt.type == expected.type
    assert rebuilt.equals(expected)


def _wrong_width_vectors(value_type: pa.DataType, rows: list, mask, window):
    vectors = pa.array(rows, type=pa.list_(value_type, 3))
    if mask is not None:
        vectors = pa.FixedSizeListArray.from_arrays(
            vectors.values, 3, mask=pa.array(mask)
        )
    return vectors.slice(*window)


@pytest.mark.parametrize("window", [(0, 4), (1, 3), (0, 2), (2, 2)])
@pytest.mark.parametrize("mask", [None, [True, False, False, False]])
@pytest.mark.parametrize(
    ("value_type", "rows"),
    [
        (pa.int64(), [[1, 2, 3], [4, 5, 6], [7, 8, 9], [0, 0, 0]]),
        (pa.uint8(), [[1, 2, 3], [4, 5, 6], [7, 8, 255], [0, 0, 0]]),
        (pa.float32(), [[1.5, 2.5, 3.5], [4.5, 5.5, 6.5], [7.5, 8.5, 9.5], [0.5] * 3]),
        (pa.float16(), [[1.5, 2.5, 3.5], [4.5, 5.5, 6.5], [7.5, 8.5, 9.5], [0.5] * 3]),
        (
            pa.float64(),
            [[1.0, float("nan"), 3.0], [4.0] * 3, [float("inf")] * 3, [None, 1.0, 2.0]],
        ),
    ],
    ids=["int64", "uint8", "float32", "float16", "float64_nan_inf_null"],
)
def test_rebuild_as_list_vectors_keeps_fixed_size_list_rows(
    value_type, rows, mask, window
):
    # The wrong-width path rebuilds a fixed-size list with its own value type.
    _skip_unless_float16_builds(value_type)
    vectors = _wrong_width_vectors(value_type, rows, mask, window)

    rebuilt = table_module._rebuild_as_list_vectors(vectors, value_type)
    expected = _python_rebuild(vectors, value_type)

    assert rebuilt.type == expected.type
    # repr compares NaN values, which Array.equals treats as unequal.
    assert repr(rebuilt.to_pylist()) == repr(expected.to_pylist())


@pytest.mark.parametrize(
    ("integer_type", "value", "value_type"),
    [
        (pa.int64(), 2**24 + 1, pa.float32()),
        (pa.int64(), -(2**24) - 1, pa.float32()),
        (pa.int64(), 2**53 + 1, pa.float64()),
        (pa.uint64(), 2**64 - 1, pa.float64()),
    ],
)
@pytest.mark.parametrize("fixed_size", [False, True], ids=["list", "fsl"])
def test_rebuild_as_list_vectors_raises_the_python_rebuild_error(
    integer_type, value, value_type, fixed_size
):
    vector_type = pa.list_(integer_type, 2) if fixed_size else pa.list_(integer_type)
    vectors = pa.array([[1, 2], [value, 0]], type=vector_type)
    with pytest.raises(Exception) as expected:
        _python_rebuild(vectors, value_type)

    with pytest.raises(type(expected.value)) as raised:
        table_module._rebuild_as_list_vectors(vectors, value_type)

    assert str(raised.value) == str(expected.value)


def test_rebuild_as_list_vectors_keeps_float16_rounding():
    _skip_unless_float16_builds(pa.float16())
    # Neither path rejects integers that float16 rounds or overflows.
    vectors = pa.array([[2049, 70000], None], type=pa.list_(pa.int64()))

    rebuilt = table_module._rebuild_as_list_vectors(vectors, pa.float16())

    assert rebuilt.to_pylist() == [[2048.0, float("inf")], None]
    assert rebuilt.equals(_python_rebuild(vectors, pa.float16()))


def test_rebuild_as_list_vectors_keeps_python_rebuild_for_unbuildable_float16(
    monkeypatch,
):
    # PyArrow 16 raises when a Python rebuild targets float16, so keep that path.
    def fail_if_cast(vectors, vector_type):
        raise AssertionError("float16 must keep the Python rebuild")

    monkeypatch.setattr(table_module, "_cast_vector_array", fail_if_cast)
    monkeypatch.setattr(table_module, "_python_numbers_build_float16", lambda: False)
    vectors = pa.array([[1, 2], None], type=pa.list_(pa.int64()))

    try:
        expected = _python_rebuild(vectors, pa.float16())
    except pa.ArrowException as error:
        with pytest.raises(type(error)):
            table_module._rebuild_as_list_vectors(vectors, pa.float16())
    else:
        rebuilt = table_module._rebuild_as_list_vectors(vectors, pa.float16())
        assert rebuilt.equals(expected)


def test_rebuild_as_list_vectors_falls_back_without_a_cast_kernel(monkeypatch):
    # PyArrow 16 has no cast kernel for some of these types.
    def no_kernel(vectors, vector_type):
        raise pa.ArrowNotImplementedError("no cast kernel")

    monkeypatch.setattr(table_module, "_cast_vector_array", no_kernel)
    vectors = pa.array([[1, 2], None, [3, 4]], type=pa.list_(pa.int64()))

    rebuilt = table_module._rebuild_as_list_vectors(vectors, pa.float32())

    assert rebuilt.equals(_python_rebuild(vectors, pa.float32()))


@pytest.mark.parametrize(
    "error", [pa.ArrowMemoryError, pa.ArrowCapacityError, pa.ArrowCancelled]
)
def test_rebuild_as_list_vectors_does_not_hide_resource_errors(monkeypatch, error):
    def fail(vectors, vector_type):
        raise error("boom")

    monkeypatch.setattr(table_module, "_cast_vector_array", fail)
    vectors = pa.array([[1, 2]], type=pa.list_(pa.int64()))

    with pytest.raises(error):
        table_module._rebuild_as_list_vectors(vectors, pa.float32())


@pytest.mark.parametrize("value_type", [pa.float16(), pa.float32(), pa.float64()])
@pytest.mark.parametrize("case", _INTEGER_VECTOR_CASES)
def test_create_table_casts_integer_vectors_without_python_objects(
    mem_db: DBConnection, count_list_rebuilds, case, value_type
):
    _skip_unless_float16_builds(value_type)
    make_vectors, on_bad_vectors, expected = _INTEGER_VECTOR_CASES[case]
    vectors = make_vectors()
    schema = pa.schema(
        [pa.field("id", pa.int64()), pa.field("vector", pa.list_(value_type, 3))]
    )
    data = pa.table({"id": pa.array(range(len(vectors))), "vector": vectors})

    count_list_rebuilds.clear()
    table = mem_db.create_table(
        "vectors", data, schema=schema, on_bad_vectors=on_bad_vectors
    )

    assert table.to_arrow()["vector"].to_pylist() == expected
    assert count_list_rebuilds == []


def test_integer_vectors_that_lose_precision_still_raise(mem_db: DBConnection):
    schema = pa.schema([pa.field("vector", pa.list_(pa.float32(), 3))])
    data = pa.table(
        {"vector": pa.array([[1, 0, 0], [2**24 + 1, 0, 0]], type=pa.list_(pa.int64()))}
    )
    with pytest.raises(pa.ArrowInvalid) as expected:
        pa.array(data["vector"].to_pylist(), type=pa.list_(pa.float32()))

    # The reader raises inside Arrow's C data interface, which rewraps the error.
    with pytest.raises(RuntimeError) as raised:
        mem_db.create_table("vectors", data, schema=schema)

    assert str(expected.value) in str(raised.value)
    assert "not in range" not in str(raised.value)


@pytest.mark.parametrize("operation", ["add", "merge_insert"])
def test_integer_vectors_cast_without_python_objects_on_write(
    mem_db: DBConnection, count_list_rebuilds, operation
):
    schema = pa.schema(
        [pa.field("id", pa.int64()), pa.field("vector", pa.list_(pa.float32(), 3))]
    )
    table = mem_db.create_table("vectors", schema=schema)
    data = pa.table(
        {
            "id": [1, 2, 3],
            "vector": pa.array(_ROWS[1:4], type=pa.list_(pa.int64())),
        }
    )

    count_list_rebuilds.clear()
    if operation == "add":
        # Any policy other than "error" sanitizes the data in Python.
        table.add(data, on_bad_vectors="drop")
    else:
        table.merge_insert("id").when_not_matched_insert_all().execute(data)

    assert table.to_arrow().sort_by("id")["vector"].to_pylist() == _ONE_TO_NINE
    assert count_list_rebuilds == []


@pytest.mark.parametrize(
    ("on_bad_vectors", "expected"),
    [
        ("drop", [None]),
        ("fill", [[1.0, 2.0, 3.0], [6.0, 7.0, 8.0], None]),
        ("null", [None, None, None]),
    ],
)
def test_wrong_dimension_vectors_follow_policy_without_python_objects(
    mem_db: DBConnection, count_list_rebuilds, on_bad_vectors, expected
):
    schema = pa.schema([pa.field("vector", pa.list_(pa.float32(), 3))])
    table = mem_db.create_table("vectors", schema=schema)
    wide = pa.array(
        [[1, 2, 3, 4, 5], [6, 7, 8, 9, 10], None], type=pa.list_(pa.float32(), 5)
    )

    count_list_rebuilds.clear()
    table.add(pa.table({"vector": wide}), on_bad_vectors=on_bad_vectors)

    assert table.to_arrow()["vector"].to_pylist() == expected
    assert count_list_rebuilds == []


def test_on_bad_vectors_rejects_unknown_policy_before_writing(mem_db: DBConnection):
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
        ]
    )
    rows = [{"id": 1, "vector": [1.0, 2.0]}]
    match = "Invalid value for on_bad_vectors: unknown"

    with pytest.raises(ValueError, match=match):
        mem_db.create_table("created", rows, on_bad_vectors="unknown")
    assert "created" not in mem_db.table_names()

    table = mem_db.create_table("existing", schema=schema)
    with pytest.raises(ValueError, match=match):
        table.add(rows, on_bad_vectors="unknown")
    with pytest.raises(ValueError, match=match):
        table.merge_insert("id").when_not_matched_insert_all().execute(
            rows, on_bad_vectors="unknown"
        )
    assert table.count_rows() == 0

    table.add(rows)
    with pytest.raises(ValueError, match=match):
        mem_db.create_table(
            "existing", schema=schema, mode="overwrite", on_bad_vectors="unknown"
        )
    assert mem_db.open_table("existing").count_rows() == 1

    no_vectors = mem_db.create_table(
        "no_vectors", schema=pa.schema([("id", pa.int64())])
    )
    with pytest.raises(ValueError, match=match):
        no_vectors.add([{"id": 1}], on_bad_vectors="unknown")
    assert no_vectors.count_rows() == 0


def test_on_bad_vectors_does_not_handle_non_vector_fixed_size_lists(
    mem_db: DBConnection,
):
    schema = pa.schema(
        [
            pa.field("vector", pa.list_(pa.float32(), 4)),
            pa.field("bbox", pa.list_(pa.float32(), 4)),
        ]
    )
    table = mem_db.create_table("test_bbox_schema", schema=schema)

    with pytest.raises(RuntimeError, match="FixedSizeListType"):
        table.add(
            [{"vector": [1.0, 2.0, 3.0, 4.0], "bbox": [0.0, 1.0]}],
            on_bad_vectors="drop",
        )


def test_on_bad_vectors_does_not_handle_custom_named_fixed_size_lists(
    mem_db: DBConnection,
):
    schema = pa.schema([pa.field("features", pa.list_(pa.float32(), 16))])
    table = mem_db.create_table("test_custom_named_fixed_size_vector", schema=schema)

    with pytest.raises(RuntimeError, match="FixedSizeListType"):
        table.add(
            [
                {"features": []},
                {"features": [0.1] * 16},
            ],
            on_bad_vectors="drop",
        )


def test_on_bad_vectors_with_schema_list_vector_still_sanitizes(mem_db: DBConnection):
    schema = pa.schema([pa.field("vector", pa.list_(pa.float32()))])
    table = mem_db.create_table("test_schema_list_vector", schema=schema)
    table.add(
        [
            {"vector": [1.0, 2.0]},
            {"vector": [3.0]},
            {"vector": [4.0, 5.0]},
        ],
        on_bad_vectors="drop",
    )

    assert table.to_arrow()["vector"].to_pylist() == [[1.0, 2.0], [4.0, 5.0]]


def test_on_bad_vectors_handles_typed_custom_fixed_vectors_for_list_schema(
    mem_db: DBConnection,
):
    schema = pa.schema([pa.field("vec", pa.list_(pa.float32()))])
    table = mem_db.create_table("test_typed_custom_fixed_vector", schema=schema)
    data = pa.table(
        {
            "vec": pa.array(
                [[float("nan")] * 16, [1.0] * 16],
                type=pa.list_(pa.float32(), 16),
            )
        }
    )

    table.add(data, on_bad_vectors="drop")

    assert table.to_arrow()["vec"].to_pylist() == [[1.0] * 16]


def test_on_bad_vectors_fill_preserves_arrow_nested_vector_type(mem_db: DBConnection):
    schema = pa.schema([pa.field("vector", pa.list_(pa.float32()))])
    table = mem_db.create_table("test_fill_arrow_nested_type", schema=schema)
    data = pa.table(
        {
            "vector": pa.array(
                [[1.0, 2.0], [float("nan"), 3.0]],
                type=pa.list_(pa.float32(), 2),
            )
        }
    )

    table.add(
        data,
        on_bad_vectors="fill",
        fill_value=0.0,
    )

    vector = table.to_arrow()["vector"]
    assert vector.type == pa.list_(pa.float32())
    assert vector.to_pylist() == [[1.0, 2.0], [0.0, 3.0]]


@pytest.mark.parametrize(
    ("table_name", "batch1", "expected"),
    [
        (
            "test_schema_list_vector_empty_prefix",
            pa.record_batch({"vector": [[], []]}),
            [[], [], [1.0, 2.0], [3.0, 4.0]],
        ),
        (
            "test_schema_list_vector_all_bad_prefix",
            pa.record_batch({"vector": [[float("nan")] * 3, [float("nan")] * 3]}),
            [[1.0, 2.0], [3.0, 4.0]],
        ),
    ],
)
def test_on_bad_vectors_with_schema_list_vector_ignores_invalid_prefix_batches(
    mem_db: DBConnection,
    table_name: str,
    batch1: pa.RecordBatch,
    expected: list,
):
    schema = pa.schema([pa.field("vector", pa.list_(pa.float32()))])
    table = mem_db.create_table(table_name, schema=schema)
    batch2 = pa.record_batch({"vector": [[1.0, 2.0], [3.0, 4.0]]})
    reader = pa.RecordBatchReader.from_batches(batch1.schema, [batch1, batch2])

    table.add(reader, on_bad_vectors="drop")

    assert table.to_arrow()["vector"].to_pylist() == expected


def test_on_bad_vectors_with_multiple_vectors_locks_dim_after_final_drop(
    mem_db: DBConnection,
):
    registry = EmbeddingFunctionRegistry.get_instance()
    func = MockTextEmbeddingFunction.create()
    metadata = registry.get_table_metadata(
        [
            EmbeddingFunctionConfig(
                source_column="text1", vector_column="vec1", function=func
            ),
            EmbeddingFunctionConfig(
                source_column="text2", vector_column="vec2", function=func
            ),
        ]
    )
    schema = pa.schema(
        [
            pa.field("vec1", pa.list_(pa.float32())),
            pa.field("vec2", pa.list_(pa.float32())),
        ],
        metadata=metadata,
    )
    table = mem_db.create_table("test_multi_vector_dim_lock", schema=schema)
    batch1 = pa.record_batch(
        {
            "vec1": [[1.0, 2.0, 3.0], [10.0, 11.0]],
            "vec2": [[float("nan"), 0.0], [5.0, 6.0]],
        }
    )
    batch2 = pa.record_batch(
        {
            "vec1": [[20.0, 21.0], [30.0, 31.0]],
            "vec2": [[7.0, 8.0], [9.0, 10.0]],
        }
    )
    reader = pa.RecordBatchReader.from_batches(batch1.schema, [batch1, batch2])

    table.add(reader, on_bad_vectors="drop")

    data = table.to_arrow()
    assert data["vec1"].to_pylist() == [[10.0, 11.0], [20.0, 21.0], [30.0, 31.0]]
    assert data["vec2"].to_pylist() == [[5.0, 6.0], [7.0, 8.0], [9.0, 10.0]]


def test_on_bad_vectors_does_not_handle_non_vector_list_columns(mem_db: DBConnection):
    schema = pa.schema([pa.field("embedding_history", pa.list_(pa.float32()))])
    table = mem_db.create_table("test_non_vector_list_schema", schema=schema)
    table.add(
        [
            {"embedding_history": [1.0, 2.0]},
            {"embedding_history": [3.0]},
        ],
        on_bad_vectors="drop",
    )

    assert table.to_arrow()["embedding_history"].to_pylist() == [
        [1.0, 2.0],
        [3.0],
    ]


def test_on_bad_vectors_all_null_schema_vector_batches_do_not_crash(
    mem_db: DBConnection,
):
    schema = pa.schema([pa.field("vector", pa.list_(pa.float32(), 2), nullable=True)])
    table = mem_db.create_table("test_all_null_vector_batch", schema=schema)

    table.add([{"vector": None}], on_bad_vectors="drop")

    assert table.to_arrow()["vector"].to_pylist() == [None]


def test_restore(mem_db: DBConnection):
    table = mem_db.create_table(
        "my_table",
        data=[{"vector": [1.1, 0.9], "type": "vector"}],
    )
    table.add([{"vector": [0.5, 0.2], "type": "vector"}])
    table.restore(1)
    assert len(table.list_versions()) == 3
    assert len(table) == 1

    expected = table.to_arrow()
    table.checkout(1)
    table.restore()
    assert len(table.list_versions()) == 4
    assert table.to_arrow() == expected

    table.restore(4)  # latest version should be no-op
    assert len(table.list_versions()) == 5

    with pytest.raises(ValueError):
        table.restore(6)

    with pytest.raises(ValueError):
        table.restore(0)


def test_restore_with_tags(mem_db: DBConnection):
    table = mem_db.create_table(
        "my_table",
        data=[{"vector": [1.1, 0.9], "type": "vector"}],
    )
    tag = "tag1"
    table.tags.create(tag, 1)
    table.add([{"vector": [0.5, 0.2], "type": "vector"}])
    table.restore(tag)
    assert len(table.list_versions()) == 3
    assert len(table) == 1
    expected = table.to_arrow()

    table.add([{"vector": [0.3, 0.3], "type": "vector"}])
    table.checkout("tag1")
    table.restore()
    assert len(table.list_versions()) == 5
    assert table.to_arrow() == expected

    with pytest.raises(ValueError):
        table.restore("tag_unknown")


def test_merge(tmp_db: DBConnection, tmp_path):
    pytest.importorskip("lance")
    import lance

    table = tmp_db.create_table(
        "my_table",
        schema=pa.schema(
            {
                "vector": pa.list_(pa.float32(), 2),
                "id": pa.int64(),
            }
        ),
    )
    table.add([{"vector": [1.1, 0.9], "id": 0}, {"vector": [1.2, 1.9], "id": 1}])
    other_table = pa.table({"document": ["foo", "bar"], "id": [0, 1]})
    table.merge(other_table, left_on="id")
    assert len(table.list_versions()) == 3
    expected = pa.table(
        {"vector": [[1.1, 0.9], [1.2, 1.9]], "id": [0, 1], "document": ["foo", "bar"]},
        schema=table.schema,
    )
    assert table.to_arrow() == expected

    other_dataset = lance.write_dataset(other_table, tmp_path / "other_table.lance")
    table.restore(1)
    table.merge(other_dataset, left_on="id")


def test_merge_with_lancemodel_schema(tmp_path):
    pytest.importorskip("lance")
    from lancedb.pydantic import LanceModel, Vector

    class ExtraCols(LanceModel):
        id: int
        extra_vec: Vector(2)
        tag: str | None = None

    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "merge_model_schema",
        [{"id": 0, "name": "a"}, {"id": 1, "name": "b"}],
    )

    # 1. list[dict] with LanceModel schema applies Vector(2) fixed-size-list type.
    table.merge(
        [
            {"id": 0, "extra_vec": [1.0, 2.0], "tag": "first"},
            {"id": 1, "extra_vec": [3.0, 4.0], "tag": None},
        ],
        left_on="id",
        schema=ExtraCols,
    )
    assert table.schema.field("extra_vec").type == pa.list_(pa.float32(), 2)
    merged = table.to_arrow()
    assert merged["tag"].to_pylist() == ["first", None]
    assert merged["extra_vec"].to_pylist() == [[1.0, 2.0], [3.0, 4.0]]

    # 2. Iterator[pa.RecordBatch] with LanceModel schema also works.
    class MoreCols(LanceModel):
        id: int
        score: float

    batches = iter(
        [
            pa.record_batch(
                {"id": pa.array([0, 1], pa.int64()), "score": [0.5, 1.5]},
                schema=MoreCols.to_arrow_schema(),
            )
        ]
    )
    table.merge(batches, left_on="id", schema=MoreCols)
    assert table.to_arrow()["score"].to_pylist() == [0.5, 1.5]

    # 3. Merging another LanceTable with a LanceModel schema also works.
    class NoteCols(LanceModel):
        id: int
        note: str

    other = db.create_table(
        "other_notes",
        [{"id": 0, "note": "n0"}, {"id": 1, "note": "n1"}],
        schema=NoteCols,
    )
    table.merge(other, left_on="id", schema=NoteCols)
    assert table.to_arrow()["note"].to_pylist() == ["n0", "n1"]


@pytest.mark.parametrize("storage_version", ["legacy", "stable"])
def test_search_after_merge(tmp_path, storage_version):
    pytest.importorskip("lance")
    pd = pytest.importorskip("pandas")

    db = lancedb.connect(
        tmp_path,
        storage_options={"new_table_data_storage_version": storage_version},
    )
    rng = np.random.default_rng(42)
    row_count = 512
    vectors = rng.standard_normal((row_count, 8)).astype(np.float32)
    table = db.create_table(
        "search_after_merge",
        data=pd.DataFrame(
            {
                "id": [str(i) for i in range(row_count)],
                "vector": list(vectors),
            }
        ),
    )
    table.create_index("vector", config=IvfPq(num_partitions=1, num_sub_vectors=2))

    links = pd.DataFrame(
        {
            "id": [str(i) for i in range(row_count // 2)],
            "link": [f"https://example.com/{i}" for i in range(row_count // 2)],
        }
    )
    table.merge(links, left_on="id")

    query = table.search(vectors[-1]).refine_factor(50).limit(10)
    assert "ANN" in query.explain_plan(verbose=True)

    result = query.to_arrow()
    links_by_id = dict(zip(result["id"].to_pylist(), result["link"].to_pylist()))
    assert links_by_id[str(row_count - 1)] is None


def test_delete(mem_db: DBConnection):
    table = mem_db.create_table(
        "my_table",
        data=[{"vector": [1.1, 0.9], "id": 0}, {"vector": [1.2, 1.9], "id": 1}],
    )
    assert len(table) == 2
    assert len(table.list_versions()) == 1
    delete_res = table.delete("id=0")
    assert delete_res.version == 2
    assert len(table.list_versions()) == 2
    assert table.version == 2
    assert len(table) == 1
    assert table.to_arrow()["id"].to_pylist() == [1]


def test_concurrent_deletes_are_thread_safe(mem_db: DBConnection):
    num_workers = 8
    table = mem_db.create_table(
        "my_table", data=[{"id": row_id} for row_id in range(num_workers)]
    )
    barrier = threading.Barrier(num_workers)

    def delete(row_id: int):
        barrier.wait()
        return table.delete(f"id = {row_id}")

    with ThreadPoolExecutor(max_workers=num_workers) as pool:
        results = list(pool.map(delete, range(num_workers)))

    assert all(result.num_deleted_rows == 1 for result in results)
    assert sorted(result.version for result in results) == list(
        range(2, num_workers + 2)
    )
    assert table.count_rows() == 0


def test_delete_expr(mem_db: DBConnection):
    table = mem_db.create_table(
        "my_table",
        data=[
            {"vector": [1.1, 0.9], "id": 0},
            {"vector": [1.2, 1.9], "id": 1},
            {"vector": [1.3, 2.9], "id": 2},
        ],
    )
    assert len(table) == 3
    delete_res = table.delete(col("id") == lit(0))
    assert delete_res.version == 2
    assert len(table) == 2
    assert sorted(table.to_arrow()["id"].to_pylist()) == [1, 2]


@pytest.mark.asyncio
async def test_delete_expr_async(mem_db_async: AsyncConnection):
    table = await mem_db_async.create_table(
        "my_table",
        data=[
            {"vector": [1.1, 0.9], "id": 0},
            {"vector": [1.2, 1.9], "id": 1},
            {"vector": [1.3, 2.9], "id": 2},
        ],
    )
    assert await table.count_rows() == 3
    await table.delete(col("id") == lit(0))
    assert await table.count_rows() == 2
    assert sorted((await table.to_arrow())["id"].to_pylist()) == [1, 2]


@pytest.mark.asyncio
async def test_async_delete_keeps_indices(mem_db_async: AsyncConnection):
    table = await mem_db_async.create_table(
        "indexed_delete",
        [
            {
                "id": row_id,
                "category": "keep" if row_id < 8 else "drop",
                "text": f"row{row_id}",
                "vector": [float(row_id), 0.0, 0.0, 0.0],
            }
            for row_id in range(16)
        ],
    )
    await table.create_index(
        "vector", config=IvfFlat(num_partitions=1), name="vector_idx"
    )
    await table.create_index("category", config=BTree(), name="category_idx")
    await table.create_index("text", config=FTS(), name="text_idx")
    expected = [
        ("category_idx", "BTree"),
        ("text_idx", "FTS"),
        ("vector_idx", "IvfFlat"),
    ]

    async def names():
        indices = await table.list_indices()
        return sorted((index.name, index.index_type) for index in indices)

    async def ids_of(query):
        return sorted((await query.to_arrow())["id"].to_pylist())

    assert (await table.delete("category = 'drop'")).num_deleted_rows == 8
    assert await names() == expected
    for index in await table.list_indices():
        assert index.num_indexed_rows > 0
        stats = await table.index_stats(index.name)
        assert stats is not None and stats.num_indexed_rows > 0
    kept = table.query().where("category = 'keep'").limit(100)
    assert await ids_of(kept) == list(range(8))
    assert await ids_of(table.query().nearest_to_text("row0", columns="text")) == [0]
    assert await ids_of(table.query().nearest_to_text("row8", columns="text")) == []
    assert await ids_of(table.query().nearest_to([0.0, 0.0, 0.0, 0.0]).limit(1)) == [0]

    assert (await table.delete("true")).num_deleted_rows == 8
    assert await table.count_rows() == 0
    assert await names() == expected

    await table.add(
        [
            {
                "id": 20,
                "category": "fresh",
                "text": "row20",
                "vector": [20.0, 0.0, 0.0, 0.0],
            }
        ]
    )
    assert await names() == expected
    fresh = table.query().where("category = 'fresh'").limit(100)
    assert await ids_of(fresh) == [20]
    assert await ids_of(table.query().nearest_to_text("row20", columns="text")) == [20]
    assert await ids_of(table.query().nearest_to_text("row0", columns="text")) == []
    nearest = table.query().nearest_to([20.0, 0.0, 0.0, 0.0]).limit(1)
    assert await ids_of(nearest) == [20]


@pytest.mark.asyncio
async def test_async_delete_keeps_btree_created_before_rows(tmp_path):
    schema = pa.schema([pa.field("pk", pa.string()), pa.field("txt", pa.string())])
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("test_table", schema=schema)
    await table.create_index(column="txt", config=BTree())
    values = [str(row_id) for row_id in range(10)]
    await table.add(pa.table({"pk": values, "txt": values}))

    await table.delete(where="txt = '1'")

    async def assert_one_btree(opened):
        assert await opened.count_rows() == 9
        indices = await opened.list_indices()
        assert len(indices) == 1
        index = indices[0]
        assert index.name == "txt_idx"
        assert index.index_type == "BTree"
        assert list(index.columns) == ["txt"]

    await assert_one_btree(table)
    reopened = await (await lancedb.connect_async(tmp_path)).open_table("test_table")
    await assert_one_btree(reopened)


def test_update(mem_db: DBConnection):
    table = mem_db.create_table(
        "my_table",
        data=[{"vector": [1.1, 0.9], "id": 0}, {"vector": [1.2, 1.9], "id": 1}],
    )
    assert len(table) == 2
    assert len(table.list_versions()) == 1
    update_res = table.update(where="id=0", values={"vector": [1.1, 1.1]})
    assert update_res.version == 2
    assert update_res.rows_updated == 1
    assert len(table.list_versions()) == 2
    assert table.version == 2
    assert len(table) == 2
    v = table.to_arrow()["vector"].combine_chunks()
    v = v.values.to_numpy().reshape(2, 2)
    assert np.allclose(v, np.array([[1.2, 1.9], [1.1, 1.1]]))


@pytest.mark.asyncio
@pytest.mark.parametrize("async_api", [False, True])
@pytest.mark.parametrize("use_sql", [False, True])
@pytest.mark.parametrize("where", [None, "id = 1", col("id") == 1])
@pytest.mark.parametrize("source_target", ["text", "`text`"])
async def test_update_embedding_source_requires_vector(
    tmp_path, async_api, use_sql, where, source_target
):
    func = MockTextEmbeddingFunction.create()

    class Doc(LanceModel):
        id: int
        text: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    data = [{"id": 1, "text": "hello world"}, {"id": 2, "text": "goodbye world"}]
    if async_api:
        db = await lancedb.connect_async(tmp_path)
        table = await db.create_table("docs", data, schema=Doc)
        before = await table.to_arrow()
        version = await table.version()
    else:
        db = lancedb.connect(tmp_path)
        table = db.create_table("docs", data, schema=Doc)
        before = table.to_arrow()
        version = table.version

    # Rejection must happen before any rows or the table version change.
    updates = {source_target: "text || ' updated'" if use_sql else "updated text"}
    with pytest.raises(
        ValueError, match="source column 'text'.*vector column 'vector'"
    ):
        if async_api:
            if use_sql:
                await table.update(where=where, updates_sql=updates)
            else:
                await table.update(updates, where=where)
        elif use_sql:
            table.update(where=where, values_sql=updates)
        else:
            table.update(where=where, values=updates)

    if async_api:
        assert (await table.to_arrow()).equals(before)
        assert await table.version() == version
    else:
        assert table.to_arrow().equals(before)
        assert table.version == version


@pytest.mark.asyncio
@pytest.mark.parametrize("async_api", [False, True])
@pytest.mark.parametrize("use_sql", [False, True])
@pytest.mark.parametrize(
    "source_target,vector_target,other_vector_target",
    [
        ("text", "vector", "other_vector"),
        ("`text`", "vector", "`other_vector`"),
        ("text", "`vector`", "other_vector"),
        ("`text`", "`vector`", "`other_vector`"),
    ],
)
async def test_update_embedding_source_with_multiple_vectors(
    tmp_path,
    monkeypatch,
    async_api,
    use_sql,
    source_target,
    vector_target,
    other_vector_target,
):
    func = MockTextEmbeddingFunction.create()

    class Doc(LanceModel):
        id: int
        text: str
        vector: Vector(func.ndims())
        other_vector: Vector(func.ndims())

    configs = [
        EmbeddingFunctionConfig(
            source_column="text", vector_column=column, function=func
        )
        for column in ["vector", "other_vector"]
    ]
    data = [{"id": 1, "text": "hello world"}, {"id": 2, "text": "goodbye world"}]
    if async_api:
        db = await lancedb.connect_async(tmp_path)
        table = await db.create_table(
            "docs", data, schema=Doc, embedding_functions=configs
        )
    else:
        db = lancedb.connect(tmp_path)
        table = db.create_table("docs", data, schema=Doc, embedding_functions=configs)

    async def update(values):
        if async_api:
            if use_sql:
                return await table.update(updates_sql=values, where=col("id") == 1)
            return await table.update(values, where=col("id") == 1)
        if use_sql:
            return table.update(values_sql=values, where=col("id") == 1)
        return table.update(values=values, where=col("id") == 1)

    vector = func.compute_source_embeddings(["updated text"])[0]
    updates = {source_target: "updated text", vector_target: vector}
    if use_sql:
        updates = {
            key: table_module.value_to_sql(value) for key, value in updates.items()
        }

    # Checking column dependencies must not require loading an embedding model.
    monkeypatch.delitem(EmbeddingFunctionRegistry.get_instance()._functions, "test")
    with pytest.raises(ValueError, match="vector column 'other_vector'"):
        await update(updates)

    updates[other_vector_target] = updates[vector_target]
    result = await update(updates)
    assert result.rows_updated == 1
    actual = await table.to_arrow() if async_api else table.to_arrow()
    rows = actual.sort_by("id").to_pylist()
    assert rows[0]["text"] == "updated text"
    assert np.allclose(rows[0]["vector"], vector)
    assert np.allclose(rows[0]["other_vector"], vector)
    assert rows[1]["text"] == "goodbye world"

    # Vector-only and unrelated updates are still allowed on embedding tables.
    assert (await update({vector_target: updates[vector_target]})).rows_updated == 1
    assert (await update({"id": "3" if use_sql else 3})).rows_updated == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("async_api", [False, True])
@pytest.mark.parametrize("source_target", ["text", "`text`"])
async def test_update_embedding_source_requires_native_vector_metadata(
    tmp_path, async_api, source_target
):
    vector_type = pa.list_(pa.float32(), 2)
    column_definitions = [
        {"kind": "Physical"},
        {"kind": "Physical"},
        {
            "kind": {
                "Embedding": {
                    "source_column": "text",
                    "dest_column": "vector",
                    "embedding_name": "native-explicit",
                }
            }
        },
        {
            "kind": {
                "Embedding": {
                    "source_column": "text",
                    "dest_column": None,
                    "embedding_name": "native-default",
                }
            }
        },
    ]
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("text", pa.string()),
            pa.field("vector", vector_type),
            pa.field("text_embedding", vector_type),
        ],
        metadata={
            b"lancedb::column_definitions": json.dumps(column_definitions).encode()
        },
    )
    data = pa.Table.from_pylist(
        [
            {
                "id": 1,
                "text": "hello world",
                "vector": [1.0, 0.0],
                "text_embedding": [0.0, 1.0],
            },
            {
                "id": 2,
                "text": "goodbye world",
                "vector": [0.5, 0.5],
                "text_embedding": [0.25, 0.75],
            },
        ],
        schema=schema,
    )

    if async_api:
        db = await lancedb.connect_async(tmp_path)
        table = await db.create_table("docs", data)
        table_schema = await table.schema()
        before = await table.to_arrow()
        version = await table.version()
    else:
        db = lancedb.connect(tmp_path)
        table = db.create_table("docs", data)
        table_schema = table.schema
        before = table.to_arrow()
        version = table.version

    metadata = table_schema.metadata or {}
    assert b"lancedb::column_definitions" in metadata
    assert b"embedding_functions" not in metadata

    async def update(values):
        if async_api:
            return await table.update(values, where="id = 1")
        return table.update(values=values, where="id = 1")

    with pytest.raises(
        ValueError, match="source column 'text'.*vector column 'vector'"
    ):
        await update({source_target: "updated text"})

    if async_api:
        assert (await table.to_arrow()).equals(before)
        assert await table.version() == version
    else:
        assert table.to_arrow().equals(before)
        assert table.version == version

    with pytest.raises(
        ValueError, match="source column 'text'.*vector column 'text_embedding'"
    ):
        await update({source_target: "updated text", "vector": [2.0, 3.0]})

    if async_api:
        assert (await table.to_arrow()).equals(before)
        assert await table.version() == version
    else:
        assert table.to_arrow().equals(before)
        assert table.version == version

    result = await update(
        {
            source_target: "updated text",
            "vector": [2.0, 3.0],
            "text_embedding": [4.0, 5.0],
        }
    )
    assert result.rows_updated == 1
    assert (await update({"vector": [6.0, 7.0]})).rows_updated == 1
    assert (await update({"id": 99})).rows_updated == 1

    actual = await table.to_arrow() if async_api else table.to_arrow()
    rows = {row["id"]: row for row in actual.to_pylist()}
    assert rows[99]["text"] == "updated text"
    assert np.allclose(rows[99]["vector"], [6.0, 7.0])
    assert np.allclose(rows[99]["text_embedding"], [4.0, 5.0])
    assert rows[2]["text"] == "goodbye world"


def test_update_expr_filter_literals(mem_db: DBConnection):
    values = ["5", "4.66e-84", "it's"]
    table = mem_db.create_table(
        "update_expr_literals",
        data=[{"field": value, "result": "original"} for value in values],
    )

    for value in values:
        update_res = table.update(where=col("field") == value, values={"result": value})
        assert update_res.rows_updated == 1

    assert table.to_arrow()["result"].to_pylist() == values


def test_update_expr_filter_preserves_typed_semantics(mem_db: DBConnection):
    low = Decimal("1.234567890123456789")
    high = Decimal("1.234567890123456790")
    decimal_schema = pa.schema(
        [("val", pa.decimal128(19, 18)), ("result", pa.string())]
    )
    decimal_table = mem_db.create_table(
        "update_expr_decimal",
        pa.table(
            {"val": [low, high], "result": ["old", "old"]},
            schema=decimal_schema,
        ),
    )
    predicate = col("val") < lit(high)
    assert decimal_table.search().where(predicate).to_arrow().num_rows == 1
    result = decimal_table.update(where=predicate, values={"result": "new"})
    assert result.rows_updated == 1

    keyword_table = mem_db.create_table(
        "update_expr_keyword", [{"null": 1, "result": "old"}]
    )
    predicate = col("null") == 1
    assert keyword_table.search().where(predicate).to_arrow().num_rows == 1
    result = keyword_table.update(where=predicate, values={"result": "new"})
    assert result.rows_updated == 1

    empty_in_table = mem_db.create_table(
        "update_expr_empty_in", [{"id": 1, "result": "old"}]
    )
    predicate = col("id").isin([])
    assert empty_in_table.search().where(predicate).to_arrow().num_rows == 0
    result = empty_in_table.update(where=predicate, values={"result": "new"})
    assert result.rows_updated == 0

    marker = "__lancedb_binary_placeholder_0__"
    binary_schema = pa.schema(
        [("payload", pa.binary()), ("text", pa.string()), ("result", pa.string())]
    )
    binary_table = mem_db.create_table(
        "update_expr_binary",
        pa.table(
            {
                "payload": [b"\x01", b"\x02"],
                "text": ["other", marker],
                "result": ["old", "old"],
            },
            schema=binary_schema,
        ),
    )
    predicate = (col("payload") == lit(b"\x01")) | (col("text") == marker)
    assert binary_table.search().where(predicate).to_arrow().num_rows == 2
    result = binary_table.update(where=predicate, values={"result": "new"})
    assert result.rows_updated == 2

    nonfinite_table = mem_db.create_table(
        "update_expr_nonfinite",
        [{"x": 1.0, "result": "old"}, {"x": 2.0, "result": "old"}],
    )
    predicate = col("x") < float("inf")
    assert nonfinite_table.search().where(predicate).to_arrow().num_rows == 2
    result = nonfinite_table.update(where=predicate, values={"result": "new"})
    assert result.rows_updated == 2

    float16_table = mem_db.create_table(
        "update_expr_float16",
        [{"x": 1.0, "result": "old"}, {"x": 3.0, "result": "old"}],
    )
    predicate = col("x").cast(pa.float16()) < 2.0
    assert float16_table.search().where(predicate).to_arrow().num_rows == 1
    result = float16_table.update(where=predicate, values={"result": "new"})
    assert result.rows_updated == 1

    string_cast_table = mem_db.create_table(
        "update_expr_string_cast",
        [{"x": 1, "result": "old"}, {"x": 2, "result": "old"}],
    )
    predicate = col("x").cast("string") == "1"
    assert string_cast_table.search().where(predicate).to_arrow().num_rows == 1
    result = string_cast_table.update(where=predicate, values={"result": "new"})
    assert result.rows_updated == 1

    quoted_identifier_schema = pa.schema(
        [("payload", pa.binary()), ("odd'name", pa.int64()), ("result", pa.string())]
    )
    quoted_identifier_table = mem_db.create_table(
        "update_expr_quoted_identifier",
        pa.table(
            {"payload": [b"\x01"], "odd'name": [1], "result": ["old"]},
            schema=quoted_identifier_schema,
        ),
    )
    predicate = (col("payload") == lit(b"\x01")) & (col("odd'name") == 1)
    assert quoted_identifier_table.search().where(predicate).to_arrow().num_rows == 1
    result = quoted_identifier_table.update(where=predicate, values={"result": "new"})
    assert result.rows_updated == 1

    decimal256_schema = pa.schema(
        [("val", pa.decimal256(40, 2)), ("result", pa.string())]
    )
    decimal256_table = mem_db.create_table(
        "update_expr_decimal256",
        pa.table(
            {
                "val": [Decimal("1.00"), Decimal("3.00")],
                "result": ["old", "old"],
            },
            schema=decimal256_schema,
        ),
    )
    predicate = col("val") < lit(Decimal("2.00")).cast(pa.decimal256(40, 2))
    assert decimal256_table.search().where(predicate).to_arrow().num_rows == 1
    result = decimal256_table.update(where=predicate, values={"result": "new"})
    assert result.rows_updated == 1

    binary_empty_table = mem_db.create_table(
        "update_expr_binary_empty",
        pa.table(
            {"payload": [b"\x01", b"\x02"], "result": ["old", "old"]},
            schema=pa.schema([("payload", pa.binary()), ("result", pa.string())]),
        ),
    )
    predicate = (col("payload") == lit(b"\x01")).isin([])
    assert binary_empty_table.search().where(predicate).to_arrow().num_rows == 0
    assert predicate.to_sql() == "false"
    result = binary_empty_table.update(where=predicate, values={"result": "new"})
    assert result.rows_updated == 0


def test_update_with_arrow_scalar(mem_db: DBConnection):
    schema = pa.schema({"id": pa.int64(), "vector": pa.list_(pa.float32(), 4)})
    table = mem_db.create_table("my_table", schema=schema)
    table.add([{"id": 1, "vector": [1.0, 2.0, 3.0, 4.0]}])

    value = table.search().select(["vector"]).limit(1).to_arrow()["vector"][0]
    assert isinstance(value, pa.FixedSizeListScalar)

    result = table.update(where="id == 1", values={"vector": value})

    assert result.rows_updated == 1
    assert table.to_arrow()["vector"].to_pylist() == [[1.0, 2.0, 3.0, 4.0]]


@pytest.mark.parametrize(
    "data_type",
    [pa.list_(pa.uint64()), pa.list_(pa.uint64(), 2)],
    ids=["list", "fixed_size_list"],
)
def test_update_uint64_list_above_int64_max(mem_db: DBConnection, data_type):
    big = 2**64 - 1
    table = mem_db.create_table(
        "t",
        pa.table(
            {"id": [1, 2, 3], "hash": pa.array([[1, 2], [3, 4], [5, 6]], data_type)}
        ),
    )

    table.update(where="id = 1", values={"hash": [0, big]})
    table.update(where="id = 2", values={"hash": np.array([big, 7], dtype=np.uint64)})
    table.update(where="id = 3", values={"hash": [None, big]})

    result = table.to_arrow().sort_by("id")
    assert result["hash"].to_pylist() == [[0, big], [big, 7], [None, big]]
    assert table.count_rows(f"hash = {table_module.value_to_sql([big, 7])}") == 1

    # A value read back from the table is an Arrow list scalar.
    table.update(where="id = 1", values={"hash": result["hash"][1]})
    assert table.to_arrow().sort_by("id")["hash"][0].as_py() == [big, 7]


@pytest.mark.asyncio
@pytest.mark.parametrize("async_api", [False, True])
@pytest.mark.parametrize("entries", [[("o'brien", 4), ("nil", None)], [], None])
async def test_update_map_arrow_scalar(tmp_path, async_api, entries):
    map_type = pa.map_(pa.string(), pa.int64())
    data = pa.table(
        {
            "id": [1, 2],
            "attrs": pa.array([[("original", 1)], entries], type=map_type),
        }
    )
    if async_api:
        db = await lancedb.connect_async(tmp_path)
        table = await db.create_table("maps", data)
        source = await table.query().where("id = 2").to_arrow()
        result = await table.update({"attrs": source["attrs"][0]}, where="id = 1")
        actual = await table.query().to_arrow()
    else:
        db = lancedb.connect(tmp_path)
        table = db.create_table("maps", data)
        source = table.search().where("id = 2").to_arrow()
        result = table.update(values={"attrs": source["attrs"][0]}, where="id = 1")
        actual = table.to_arrow()
    assert result.rows_updated == 1
    assert actual.schema.field("attrs").type == map_type
    assert actual.sort_by("id")["attrs"].to_pylist() == [entries, entries]


@pytest.mark.parametrize(
    "map_type, entries",
    [
        (pa.map_(pa.int64(), pa.string()), []),
        (
            pa.map_(pa.string(), pa.map_(pa.string(), pa.int64())),
            [("outer", [("inner", 3)]), ("null", None)],
        ),
    ],
)
def test_update_typed_map_arrow_scalar(mem_db: DBConnection, map_type, entries):
    table = mem_db.create_table(
        "maps",
        pa.table({"id": [1, 2], "attrs": pa.array([None, entries], type=map_type)}),
    )
    scalar = table.search().where("id = 2").to_arrow()["attrs"][0]
    result = table.update(values={"attrs": scalar}, where="id = 1")
    actual = table.to_arrow().sort_by("id")["attrs"]
    assert result.rows_updated == 1
    assert actual.type == map_type
    assert actual.to_pylist() == [entries, entries]


@pytest.mark.parametrize("use_arrow_scalar", [False, True])
@pytest.mark.parametrize(
    "decimal_type, value",
    [
        (pa.decimal128(10, 2), "9.99"),
        (pa.decimal128(10, 2), "-9.99"),
        (pa.decimal128(10, 2), "0.00"),
        (pa.decimal128(10, 2), "1.23E+5"),
        (pa.decimal128(38, 18), "1E-18"),
        (pa.decimal128(38, 18), "12345678901234567.123456789012345678"),
        (pa.decimal128(38, 18), "12345678901234567890.123456789012345678"),
        (pa.decimal128(38, 18), "-12345678901234567890.123456789012345678"),
        (
            pa.decimal256(76, 38),
            "12345678901234567890123456789012345678."
            "12345678901234567890123456789012345678",
        ),
        (
            pa.decimal256(76, 38),
            "-12345678901234567890123456789012345678."
            "12345678901234567890123456789012345678",
        ),
    ],
)
def test_update_decimal(mem_db: DBConnection, decimal_type, value, use_arrow_scalar):
    expected = Decimal(value)
    table = mem_db.create_table(
        "my_table",
        pa.table(
            {
                "id": [1, 2],
                "price": pa.array([Decimal("1"), expected], type=decimal_type),
            }
        ),
    )
    update = table.to_arrow()["price"][1] if use_arrow_scalar else expected
    with localcontext() as context:
        context.prec = 6
        result = table.update(where="id = 1", values={"price": update})
    assert result.rows_updated == 1
    actual = table.to_arrow()
    assert actual.schema.field("price").type == decimal_type
    assert actual["price"].to_pylist() == [expected, expected]


@pytest.mark.parametrize("use_arrow_scalar", [False, True])
@pytest.mark.parametrize(
    "decimal_type, value",
    [
        (pa.decimal128(10, 2), "9.99"),
        (pa.decimal128(10, 2), "-0.50"),
        (pa.decimal128(38, 18), "-12345678901234567890.123456789012345678"),
        (
            pa.decimal256(76, 38),
            "12345678901234567890123456789012345678."
            "12345678901234567890123456789012345678",
        ),
    ],
)
def test_filter_decimal(mem_db: DBConnection, decimal_type, value, use_arrow_scalar):
    expected = Decimal(value)
    table = mem_db.create_table(
        "my_table",
        pa.table(
            {
                "id": [1, 2],
                "price": pa.array([Decimal("1"), expected], type=decimal_type),
            }
        ),
    )
    literal = table_module.value_to_sql(
        table.to_arrow()["price"][1] if use_arrow_scalar else expected
    )
    assert table.count_rows(f"price = {literal}") == 1
    assert table.count_rows(f"price < {literal}") == (0 if expected < 1 else 1)
    assert table.search().where(f"price = {literal}").to_arrow()["id"].to_pylist() == [
        2
    ]
    table.update(where=f"price = {literal}", values={"id": 3})
    table.delete(f"price != {literal}")
    assert table.to_arrow().to_pylist() == [{"id": 3, "price": expected}]


def test_filter_decimal_in_lists_and_structs(mem_db: DBConnection):
    class Price(Decimal):
        pass

    decimal = pa.decimal128(10, 2)
    table = mem_db.create_table(
        "my_table",
        pa.table(
            {
                "price": pa.array([Decimal("1.50"), Decimal("2.25")], decimal),
                "pair": pa.array(
                    [{"low": Decimal("1"), "high": None}] * 2,
                    pa.struct([("low", decimal), ("high", decimal)]),
                ),
            }
        ),
    )
    to_sql = table_module.value_to_sql
    values = ", ".join(to_sql(v) for v in [Decimal("1.5"), Price("2.250"), None])
    assert table.count_rows(f"price IN ({values})") == 2
    pair = {"low": Decimal("0.5"), "high": Price("2.25")}
    table.update(where=f"price = {to_sql(Price('2.25'))}", values={"pair": pair})
    assert table.to_arrow()["pair"].to_pylist() == [
        {"low": Decimal("1.00"), "high": None},
        {"low": Decimal("0.50"), "high": Decimal("2.25")},
    ]


@pytest.mark.parametrize(
    "list_type, value",
    [
        (
            pa.list_(pa.decimal256(76, 38)),
            [Decimal("1"), Decimal("1E-38")],
        ),
        (
            pa.list_(pa.decimal256(76, 38), 2),
            [Decimal("1"), Decimal("1E-38")],
        ),
        (
            pa.list_(pa.list_(pa.decimal256(76, 38))),
            [[Decimal("1")], [Decimal("1E-38")]],
        ),
    ],
)
def test_update_decimal_lists_of_mixed_scales(mem_db: DBConnection, list_type, value):
    table = mem_db.create_table("t", pa.table({"v": pa.array([None], list_type)}))
    table.update(values={"v": value})
    assert table.to_arrow()["v"].to_pylist() == [value]


def _write_with_create_table(db: DBConnection, schema: pa.Schema, data):
    return db.create_table("decimals", data, schema=schema)


def _write_with_merge_insert(db: DBConnection, schema: pa.Schema, data):
    table = db.create_table("decimals", schema=schema)
    table.merge_insert("id").when_not_matched_insert_all().execute(data)
    return table


def _write_with_add_drop(db: DBConnection, schema: pa.Schema, data):
    table = db.create_table("decimals", schema=schema)
    table.add(data, on_bad_vectors="drop")
    return table


@pytest.mark.parametrize(
    "write", [_write_with_create_table, _write_with_merge_insert, _write_with_add_drop]
)
def test_write_integers_to_decimal_columns(mem_db: DBConnection, write):
    price = pa.decimal128(10, 2)
    schema = pa.schema(
        {
            "id": pa.int64(),
            "price": price,
            "item": pa.struct({"count": pa.int32(), "price": price}),
            "prices": pa.list_(price),
            "range": pa.list_(price, 2),
        }
    )
    rows = [
        {
            "id": 1,
            "price": 5,
            "item": {"count": 3, "price": -7},
            "prices": [1, None],
            "range": [1, 2],
        },
        {"id": 2, "price": None, "item": None, "prices": [], "range": None},
    ]

    table = write(mem_db, schema, rows)

    assert table.schema == schema
    # Decimal("5.00") == 5
    assert table.to_arrow().sort_by("id").to_pylist() == rows


@pytest.mark.parametrize(
    "write", [_write_with_create_table, _write_with_merge_insert, _write_with_add_drop]
)
def test_write_integers_to_decimal_maps(mem_db: DBConnection, write):
    price = pa.decimal128(10, 2)
    prices = pa.map_(pa.string(), pa.field("value", price, nullable=False))
    schema = pa.schema(
        {
            "id": pa.int64(),
            "prices": prices,
            "names": pa.map_(price, pa.string()),
            "history": pa.list_(prices),
            "items": pa.map_(pa.string(), pa.struct({"price": price})),
        }
    )
    rows = [
        {
            "id": 1,
            "prices": [("a", 5), ("b", -7)],
            "names": [(3, "c"), (4, None)],
            "history": [[("a", 1)], [], None],
            "items": [("a", {"price": 2}), ("b", {"price": None}), ("c", None)],
        },
        {"id": 2, "prices": [], "names": None, "history": [], "items": None},
        {"id": 3, "prices": None, "names": [], "history": None, "items": []},
    ]

    table = write(mem_db, schema, rows)

    assert table.schema == schema
    # Decimal("5.00") == 5
    assert table.to_arrow().sort_by("id").to_pylist() == rows


def test_create_table_integer_map_too_large_for_decimal(mem_db: DBConnection):
    schema = pa.schema({"prices": pa.map_(pa.string(), pa.decimal128(5, 2))})
    integers = pa.map_(pa.string(), pa.int64())
    data = pa.table({"prices": pa.array([[("a", 1000)], [("b", 999)]], integers)})

    with pytest.raises(Exception, match="does not fit in precision"):
        mem_db.create_table("too_large", data, schema=schema)

    names = pa.schema({"names": pa.map_(pa.decimal128(5, 2), pa.string())})
    with pytest.raises(Exception, match="does not fit in precision"):
        mem_db.create_table("too_large", [{"names": {1000: "a"}}], schema=names)

    # The slice leaves out the value that does not fit.
    table = mem_db.create_table("decimals", data.slice(1), schema=schema)
    assert table.to_arrow()["prices"].to_pylist() == [[("b", 999)]]


def test_create_table_casts_map_keys():
    # PyArrow 16 aborts the process if it casts keys as part of a map, also when
    # that map is itself in a key.
    code = """
import lancedb
import pyarrow as pa

prices = pa.map_(pa.int32(), pa.int64())
data = pa.table(
    {
        "prices": pa.array([[(1, 5), (2, None)], None, []], prices),
        "history": pa.array([[[(3, 6)], None], [], None], pa.list_(prices)),
        "names": pa.array([[(4, "a")], [], None], pa.map_(pa.int32(), pa.string())),
        "map_keys": pa.array(
            [[([(1, 2), (3, None)], 5), ([], 6)], None, []],
            pa.map_(prices, pa.int64()),
        ),
        "list_keys": pa.array(
            [[([[(1, 2)], None, []], 5)], None, []],
            pa.map_(pa.list_(prices), pa.int64()),
        ),
    }
)
price = pa.decimal128(10, 2)
prices = pa.map_(pa.int64(), price)
key = pa.map_(pa.int64(), pa.int64())
schema = pa.schema(
    {
        "prices": prices,
        "history": pa.list_(prices),
        "names": pa.map_(pa.int64(), pa.string()),
        "map_keys": pa.map_(key, price),
        "list_keys": pa.map_(pa.list_(key), price),
    }
)
table = lancedb.connect("memory://").create_table("prices", data, schema=schema)
assert table.schema == schema
# Decimal("5.00") == 5
assert table.to_arrow().to_pylist() == data.to_pylist()
"""
    result = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("names", [["b", "a"], ["a", "b", "c"]])
def test_create_table_struct_map_keys(mem_db: DBConnection, names):
    """Struct keys may have their fields in another order, or lack some."""
    key = pa.struct({"a": pa.int64(), "b": pa.int64()})
    points = pa.array([[({"a": 1, "b": 2}, 5)], [], None], pa.map_(key, pa.int64()))
    key = pa.struct({name: pa.int64() for name in names})
    schema = pa.schema({"points": pa.map_(key, pa.decimal128(10, 2))})

    table = mem_db.create_table("t", pa.table({"points": points}), schema=schema)

    # Decimal("5.00") == 5
    assert table.to_arrow()["points"].to_pylist() == points.to_pylist()


@pytest.mark.parametrize("integer_type", [pa.int8(), pa.int32(), pa.uint64()])
def test_create_table_arrow_integers_to_decimal(mem_db: DBConnection, integer_type):
    data = pa.table({"price": pa.array([0, 99, None], type=integer_type)})
    schema = pa.schema({"price": pa.decimal128(4, 2)})

    table = mem_db.create_table("decimals", data, schema=schema)

    assert table.to_arrow()["price"].to_pylist() == [
        Decimal("0.00"),
        Decimal("99.00"),
        None,
    ]


@pytest.mark.parametrize("decimal_type", [pa.decimal256(60, 57), pa.decimal128(10, -2)])
def test_create_table_integers_to_decimal_scale(mem_db: DBConnection, decimal_type):
    schema = pa.schema({"price": decimal_type})
    table = mem_db.create_table("decimals", [{"price": 100}], schema=schema)
    assert table.to_arrow()["price"].to_pylist() == [Decimal(100)]


@pytest.mark.parametrize("write", ["create", "add_null", "merge", "iterator"])
def test_write_plain_numbers_to_dictionary_columns(mem_db: DBConnection, write):
    """PyArrow only casts strings and binary values to a dictionary."""
    ints = pa.dictionary(pa.int8(), pa.int64())
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("i", ints),
            ("f", pa.dictionary(pa.int32(), pa.float32())),
            ("b", pa.dictionary(pa.int8(), pa.bool_())),
            ("s", pa.struct([("i", ints), ("t", pa.string())])),
        ]
    )
    rows = [
        {"id": 1, "i": 5, "f": 1.5, "b": True, "s": {"i": 7, "t": "a"}},
        {"id": 2, "i": None, "f": None, "b": None, "s": None},
        {"id": 3, "i": 5, "f": 2.0, "b": False, "s": {"i": None, "t": "b"}},
    ]
    if write == "create":
        table = mem_db.create_table("t", rows, schema=schema)
    elif write == "iterator":
        table = mem_db.create_table("t", iter([rows[:1], rows[1:]]), schema=schema)
    else:
        table = mem_db.create_table("t", schema=schema)
    if write == "add_null":
        table.add(rows, on_bad_vectors="null")
    elif write == "merge":
        table.merge_insert("id").when_not_matched_insert_all().execute(rows)

    assert table.schema == schema
    assert table.to_arrow().sort_by("id").to_pylist() == rows

    # The values and the number of categories still have to fit.
    many = [{"id": i, "i": i} for i in range(200)]
    for invalid in ([{"id": 1, "i": 1.5}], [{"id": 1, "i": "a"}], many):
        with pytest.raises(Exception, match="1.5|'a'|not in range"):
            mem_db.create_table("t2", invalid, schema=pa.schema(list(schema)[:2]))


@pytest.mark.parametrize("write", ["create", "add_null", "merge", "iterator"])
def test_write_plain_numbers_to_nested_dictionaries(mem_db: DBConnection, write):
    ints = pa.dictionary(pa.int8(), pa.int64())
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("list", pa.list_(ints)),
            ("large", pa.large_list(pa.dictionary(pa.int32(), pa.float32()))),
            ("map", pa.map_(pa.string(), ints)),
            ("structs", pa.list_(pa.struct([("i", ints), ("t", pa.string())]))),
            ("struct", pa.struct([("list", pa.list_(ints))])),
        ]
    )
    rows = [
        {
            "id": 1,
            "list": [5, None, 5],
            "large": [1.5],
            "map": [("a", 1), ("b", None)],
            "structs": [{"i": 7, "t": "a"}, None],
            "struct": {"list": [3]},
        },
        dict.fromkeys(schema.names) | {"id": 2},
        {
            "id": 3,
            "list": [],
            "large": [2.0, None],
            "map": [],
            "structs": [{"i": None, "t": "b"}],
            "struct": {"list": None},
        },
    ]
    if write == "create":
        table = mem_db.create_table("t", rows, schema=schema)
    elif write == "iterator":
        table = mem_db.create_table("t", iter([rows[:1], rows[1:]]), schema=schema)
    else:
        table = mem_db.create_table("t", schema=schema)
    if write == "add_null":
        table.add(rows, on_bad_vectors="null")
    elif write == "merge":
        table.merge_insert("id").when_not_matched_insert_all().execute(rows)

    assert table.schema == schema
    assert table.to_arrow().sort_by("id").to_pylist() == rows


def test_create_table_dictionary_integers_to_decimal(mem_db: DBConnection):
    data = pa.table({"price": pa.array([5, 6, None]).dictionary_encode()})
    schema = pa.schema({"price": pa.decimal128(10, 2)})
    table = mem_db.create_table("decimals", data, schema=schema)
    assert table.to_arrow()["price"].to_pylist() == [Decimal(5), Decimal(6), None]


def test_create_table_sliced_integer_lists_to_decimal(mem_db: DBConnection):
    # The rows outside the slice do not fit the decimal type.
    values = [[1000, 1000], [1, 2], [3, 4], [1000, 1000]]
    data = pa.table(
        {
            "fixed": pa.array(values, type=pa.list_(pa.int64(), 2)),
            "variable": pa.array(values, type=pa.list_(pa.int64())),
        }
    ).slice(1, 2)
    price = pa.decimal128(4, 2)
    schema = pa.schema({"fixed": pa.list_(price, 2), "variable": pa.list_(price)})
    table = mem_db.create_table("decimals", data, schema=schema)
    assert table.to_arrow().to_pylist() == [
        {"fixed": [1, 2], "variable": [1, 2]},
        {"fixed": [3, 4], "variable": [3, 4]},
    ]


@pytest.mark.parametrize("operation", ["create", "merge", "add_with_policy"])
@pytest.mark.parametrize(
    "target",
    [
        pa.list_(pa.int8(), 2),
        pa.list_(pa.dictionary(pa.int8(), pa.int64())),
        pa.map_(pa.int64(), pa.dictionary(pa.int8(), pa.int64())),
        pa.struct([pa.field("x", pa.list_(pa.int8(), 2))]),
    ],
)
def test_write_casts_only_the_rows_of_a_slice(mem_db: DBConnection, operation, target):
    source, rows = {
        "fixed_size_list": (pa.list_(pa.int64(), 2), [[300, 0], [1, 2], [300, 0]]),
        # A dictionary with int8 indices holds up to 128 values.
        "list": (pa.list_(pa.int64()), [list(range(129)), [1, 2], [3]]),
        "map": (
            pa.map_(pa.int64(), pa.int64()),
            [[(i, i) for i in range(129)], [(1, 2)], [(3, 4)]],
        ),
        "struct": (
            pa.struct([pa.field("x", pa.list_(pa.int64(), 2))]),
            [{"x": [300, 0]}, {"x": [1, 2]}, {"x": [300, 0]}],
        ),
    }[str(target).split("<")[0]]
    data = pa.table({"id": [0, 1, 2], "value": pa.array(rows, source)})
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("value", target)])

    def write(name, data):
        if operation == "create":
            return mem_db.create_table(name, data, schema=schema)
        table = mem_db.create_table(name, schema=schema)
        if operation == "merge":
            table.merge_insert("id").when_not_matched_insert_all().execute(data)
        else:
            table.add(data, on_bad_vectors="drop")
        return table

    expected = [{"id": 1, "value": rows[1]}]
    assert write("slice", data.slice(1, 1)).to_arrow().to_pylist() == expected

    # A row that is written still has to fit.
    with pytest.raises(RuntimeError, match="not in range"):
        write("all", data)


def test_create_table_integer_too_large_for_decimal(mem_db: DBConnection):
    schema = pa.schema({"price": pa.decimal128(4, 2)})
    with pytest.raises(Exception, match="does not fit in precision 4"):
        mem_db.create_table("decimals", [{"price": 100}], schema=schema)


@pytest.mark.parametrize("value", [1, 12, 116000])
@pytest.mark.parametrize("scale", [58, 72, 76])
def test_create_table_integers_overflowing_decimal256(
    mem_db: DBConnection, scale, value
):
    # Scaling these can overflow 256 bits, which PyArrow does not detect.
    schema = pa.schema({"price": pa.decimal256(76, scale)})
    with pytest.raises(Exception, match="Precision is not great enough"):
        mem_db.create_table("decimals", [{"price": value}], schema=schema)


def test_update_types(mem_db: DBConnection):
    table = mem_db.create_table(
        "my_table",
        data=[
            {
                "id": 0,
                "str": "foo",
                "float": 1.1,
                "timestamp": datetime(2021, 1, 1),
                "date": date(2021, 1, 1),
                "vector1": [1.0, 0.0],
                "vector2": [1.0, 1.0],
                "binary": b"abc",
            }
        ],
    )
    # Update with SQL
    table.update(
        values_sql=dict(
            id="1",
            str="'bar'",
            float="2.2",
            timestamp="TIMESTAMP '2021-01-02 00:00:00'",
            date="DATE '2021-01-02'",
            vector1="[2.0, 2.0]",
            vector2="[3.0, 3.0]",
            binary="X'646566'",
        )
    )
    actual = table.to_arrow().to_pylist()[0]
    expected = dict(
        id=1,
        str="bar",
        float=2.2,
        timestamp=datetime(2021, 1, 2),
        date=date(2021, 1, 2),
        vector1=[2.0, 2.0],
        vector2=[3.0, 3.0],
        binary=b"def",
    )
    assert actual == expected

    # Update with values
    table.update(
        values=dict(
            id=2,
            str="baz",
            float=3.3,
            timestamp=datetime(2021, 1, 3),
            date=date(2021, 1, 3),
            vector1=[3.0, 3.0],
            vector2=np.array([4.0, 4.0]),
            binary=b"def",
        )
    )
    actual = table.to_arrow().to_pylist()[0]
    expected = dict(
        id=2,
        str="baz",
        float=3.3,
        timestamp=datetime(2021, 1, 3),
        date=date(2021, 1, 3),
        vector1=[3.0, 3.0],
        vector2=[4.0, 4.0],
        binary=b"def",
    )
    assert actual == expected


@pytest.mark.parametrize(
    "value",
    [
        bytearray(),
        bytearray(b"new"),
        memoryview(bytearray(b"xnewy"))[1:4],
    ],
)
def test_update_binary_bytes_like(mem_db: DBConnection, value):
    table = mem_db.create_table("binary_update", [{"id": 1, "payload": b"old"}])

    result = table.update(where="id = 1", values={"payload": value})

    assert result.rows_updated == 1
    assert table.to_arrow()["payload"].to_pylist() == [bytes(value)]


def _extension_batch(
    row_id, value, metadata, *, nested, storage_type=pa.large_binary()
):
    field = pa.field("value", storage_type, metadata=metadata)
    array = pa.array([value], type=storage_type)
    if nested:
        array = pa.StructArray.from_arrays([array], fields=[field])
        field = pa.field("payload", array.type)
    return pa.RecordBatch.from_arrays(
        [pa.array([row_id]), array],
        schema=pa.schema([pa.field("id", pa.int64()), field]),
    )


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize(
    "operation", ["merge", "append", "sanitized_append", "append_list", "append_reader"]
)
def test_write_rejects_conflicting_arrow_extension(mem_db, nested, operation):
    metadata = {
        b"ARROW:extension:name": b"example.geometry",
        b"ARROW:extension:metadata": b"EPSG:4326",
    }
    original = _extension_batch(1, b"original", metadata, nested=nested)
    table = mem_db.create_table("geometry", original)
    version = table.version
    conflict = _extension_batch(
        1 if operation == "merge" else 3,
        b"other CRS",
        {**metadata, b"ARROW:extension:metadata": b"EPSG:3857"},
        nested=nested,
        storage_type=pa.binary() if operation == "merge" else pa.large_binary(),
    )

    with pytest.raises(
        (ValueError, OSError, RuntimeError), match="conflicting Arrow extension"
    ):
        if operation == "merge":
            table.merge_insert("id").when_matched_update_all().execute(conflict)
        else:
            unannotated = _extension_batch(2, b"unannotated", None, nested=nested)
            if operation == "append":
                table.add(iter([unannotated, conflict]))
            elif operation == "sanitized_append":
                table.add(iter([unannotated, conflict]), on_bad_vectors="fill")
            elif operation == "append_list":
                table.add([unannotated, conflict])
            else:
                table.add(
                    pa.RecordBatchReader.from_batches(
                        unannotated.schema, [unannotated, conflict]
                    )
                )

    table = mem_db.open_table("geometry")
    assert table.version == version
    assert table.to_arrow().equals(
        pa.Table.from_batches([original]), check_metadata=True
    )


@pytest.mark.parametrize(
    "input_kind", ["iterator", "sanitized_iterator", "list", "reader", "tuple"]
)
def test_append_accepts_matching_arrow_extension_after_unmarked_batch(
    mem_db, input_kind
):
    metadata = {
        b"ARROW:extension:name": b"example.geometry",
        b"ARROW:extension:metadata": b"EPSG:4326",
    }
    unannotated = _extension_batch(1, b"first", None, nested=True)
    annotated = _extension_batch(2, b"second", metadata, nested=True)
    table = mem_db.create_table("geometry", schema=annotated.schema)

    batches = [unannotated, annotated]
    if input_kind == "list":
        table.add(batches)
    elif input_kind == "tuple":
        table.add(tuple(batches))
    elif input_kind == "reader":
        table.add(pa.RecordBatchReader.from_batches(unannotated.schema, batches))
    else:
        table.add(
            iter(batches),
            on_bad_vectors="fill" if input_kind == "sanitized_iterator" else "error",
        )

    result = table.to_arrow()
    assert result["payload"].to_pylist() == [
        {"value": b"first"},
        {"value": b"second"},
    ]
    assert result.schema.field("payload").type.field("value").metadata == metadata


def test_append_checks_serialized_arrow_extension_parameters(mem_db):
    class GeometryType(pa.ExtensionType):
        def __init__(self, crs):
            self.crs = crs
            super().__init__(pa.binary(), "example.parameterized_geometry")

        def __arrow_ext_serialize__(self):
            return self.crs

        @classmethod
        def __arrow_ext_deserialize__(cls, storage_type, serialized):
            return cls(serialized)

    def batch(crs):
        array = pa.ExtensionArray.from_storage(GeometryType(crs), pa.array([b"value"]))
        return pa.RecordBatch.from_arrays([array], names=["value"])

    first = batch(b"EPSG:4326")
    second = batch(b"EPSG:3857")
    table = mem_db.create_table("geometry", schema=first.schema)
    version = table.version

    with pytest.raises((OSError, RuntimeError), match="conflicting Arrow extension"):
        table.add(iter([first, second]))

    table = mem_db.open_table("geometry")
    assert table.version == version
    assert table.count_rows() == 0


@pytest.mark.parametrize("operation", ["add", "create", "merge"])
@pytest.mark.parametrize("nested", [False, True])
def test_reader_rejects_mismatched_batch_types(mem_db, operation, nested):
    expected = pa.list_(pa.int64()) if nested else pa.int64()
    actual = pa.list_(pa.float64()) if nested else pa.float64()
    schema = pa.schema([("id", pa.int64()), ("value", expected)])
    first = pa.RecordBatch.from_arrays(
        [pa.array([1]), pa.array([[10]] if nested else [10], type=expected)],
        schema=schema,
    )
    second = pa.record_batch(
        {
            "id": [2],
            "value": pa.array([[1.5]] if nested else [1.5], type=actual),
        }
    )
    reader = pa.RecordBatchReader.from_batches(schema, [first, second])

    with pytest.raises((ValueError, RuntimeError), match="different field types"):
        if operation == "create":
            mem_db.create_table("t", reader, schema=schema)
        else:
            table = mem_db.create_table("t", schema=schema)
            if operation == "add":
                table.add(reader)
            else:
                table.merge_insert("id").when_not_matched_insert_all().execute(reader)
    if operation != "create":
        assert mem_db.open_table("t").count_rows() == 0


def test_append_rejects_reordered_extension_fields_in_reader(mem_db):
    schema = pa.schema(
        [
            pa.field(
                name,
                pa.binary(),
                metadata={b"ARROW:extension:name": b"example." + name.encode()},
            )
            for name in ("a", "b")
        ]
    )
    table = mem_db.create_table("geometry", schema=schema)
    batch = pa.RecordBatch.from_arrays(
        [pa.array([b"b"]), pa.array([b"a"])], schema=pa.schema(list(schema)[::-1])
    )
    reader = pa.RecordBatchReader.from_batches(schema, [batch])

    with pytest.raises(RuntimeError, match="RecordBatchReader.*different field layout"):
        table.add(reader)

    assert mem_db.open_table("geometry").count_rows() == 0


@pytest.mark.parametrize("storage_order", ["xy", "yx"])
@pytest.mark.parametrize("dictionary_encoded", [False, True])
def test_append_checks_reader_extension_storage_field_order(
    mem_db, storage_order, dictionary_encoded
):
    class PointType(pa.ExtensionType):
        def __init__(self, storage_type):
            super().__init__(storage_type, "example.point")

        def __arrow_ext_serialize__(self):
            return b"xy"

        @classmethod
        def __arrow_ext_deserialize__(cls, storage_type, serialized):
            return cls(storage_type)

    xy = pa.struct([(name, pa.int64()) for name in "xy"])
    actual = pa.struct([(name, pa.int64()) for name in storage_order])
    table = mem_db.create_table("points", schema=pa.schema([("point", PointType(xy))]))
    data = [{"x": 1, "y": 2}]
    storage = pa.array(data, type=actual)
    if dictionary_encoded:
        indices = pa.array([0], type=pa.int8())
        storage = pa.DictionaryArray.from_arrays(indices, storage)
        xy = pa.dictionary(indices.type, xy)
    schema = pa.schema([("point", PointType(xy))])
    array = pa.ExtensionArray.from_storage(PointType(storage.type), storage)
    batch = pa.record_batch([array], names=["point"])
    reader = pa.RecordBatchReader.from_batches(schema, [batch])

    if storage_order == "yx":
        version = table.version
        with pytest.raises(
            RuntimeError, match="RecordBatchReader.*different field layout"
        ):
            table.add(reader)
        table = mem_db.open_table("points")
        assert table.version == version
        assert table.count_rows() == 0
    else:
        table.add(reader)
        assert table.to_arrow().to_pylist() == [{"point": data[0]}]


def test_merge_insert(mem_db: DBConnection):
    table = mem_db.create_table(
        "my_table",
        data=pa.table({"a": [1, 2, 3], "b": ["a", "b", "c"]}),
    )
    assert len(table) == 3
    version = table.version

    new_data = pa.table({"a": [2, 3, 4], "b": ["x", "y", "z"]})

    # upsert
    merge_insert_res = (
        table.merge_insert("a")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .use_index(False)
        .execute(new_data, timeout=timedelta(seconds=10), retries=0)
    )
    assert merge_insert_res.version == 2
    assert merge_insert_res.num_inserted_rows == 1
    assert merge_insert_res.num_updated_rows == 2
    assert merge_insert_res.num_deleted_rows == 0

    expected = pa.table({"a": [1, 2, 3, 4], "b": ["a", "x", "y", "z"]})
    assert table.to_arrow().sort_by("a") == expected

    table.restore(version)

    # conditional update
    merge_insert_res = (
        table.merge_insert("a")
        .when_matched_update_all(where="target.b = 'b'")
        .execute(new_data)
    )
    assert merge_insert_res.version == 4
    assert merge_insert_res.num_inserted_rows == 0
    assert merge_insert_res.num_updated_rows == 1
    assert merge_insert_res.num_deleted_rows == 0
    expected = pa.table({"a": [1, 2, 3], "b": ["a", "x", "c"]})
    assert table.to_arrow().sort_by("a") == expected

    table.restore(version)

    # insert-if-not-exists
    merge_insert_res = (
        table.merge_insert("a").when_not_matched_insert_all().execute(new_data)
    )
    assert merge_insert_res.version == 6
    assert merge_insert_res.num_inserted_rows == 1
    assert merge_insert_res.num_updated_rows == 0
    assert merge_insert_res.num_deleted_rows == 0
    expected = pa.table({"a": [1, 2, 3, 4], "b": ["a", "b", "c", "z"]})
    assert table.to_arrow().sort_by("a") == expected

    table.restore(version)

    new_data = pa.table({"a": [2, 4], "b": ["x", "z"]})

    # replace-range
    merge_insert_res = (
        table.merge_insert("a")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .when_not_matched_by_source_delete("a > 2")
        .execute(new_data)
    )
    assert merge_insert_res.version == 8
    assert merge_insert_res.num_inserted_rows == 1
    assert merge_insert_res.num_updated_rows == 1
    assert merge_insert_res.num_deleted_rows == 1

    expected = pa.table({"a": [1, 2, 4], "b": ["a", "x", "z"]})
    assert table.to_arrow().sort_by("a") == expected

    table.restore(version)

    # replace-range no condition
    merge_insert_res = (
        table.merge_insert("a")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .when_not_matched_by_source_delete()
        .execute(new_data)
    )
    assert merge_insert_res.version == 10
    assert merge_insert_res.num_inserted_rows == 1
    assert merge_insert_res.num_updated_rows == 1
    assert merge_insert_res.num_deleted_rows == 2

    expected = pa.table({"a": [2, 4], "b": ["x", "z"]})
    assert table.to_arrow().sort_by("a") == expected

    # timeout
    with pytest.raises(Exception, match="merge insert timed out"):
        table.merge_insert("a").when_matched_update_all().execute(
            new_data, timeout=timedelta(0), retries=255
        )


class _MergeInsertRecorder:
    def __init__(self, inner):
        self._inner = inner
        self.timeouts = []

    def __getattr__(self, name):
        return getattr(self._inner, name)

    async def execute_merge_insert(self, data, options, *, retries=None):
        self.timeouts.append(options["timeout"])
        return await self._inner.execute_merge_insert(data, options, retries=retries)


def test_merge_insert_timeout_reuse_sync(tmp_path, monkeypatch):
    table = lancedb.connect(tmp_path).create_table(
        "test", pa.table({"id": [1], "value": ["old"]})
    )
    recorder = _MergeInsertRecorder(table._table._inner)
    monkeypatch.setattr(table._table, "_inner", recorder)
    builder = (
        table.merge_insert("id").when_matched_update_all().when_not_matched_insert_all()
    )

    builder.execute([{"id": 1, "value": "updated"}], timeout=timedelta(seconds=30))
    builder.execute([{"id": 2, "value": "inserted"}])

    assert recorder.timeouts == [timedelta(seconds=30), None]
    assert table.to_arrow().sort_by("id").to_pylist() == [
        {"id": 1, "value": "updated"},
        {"id": 2, "value": "inserted"},
    ]


@pytest.mark.asyncio
async def test_merge_insert_timeout_reuse_async(tmp_path, monkeypatch):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("test", pa.table({"id": [1], "value": ["old"]}))
    recorder = _MergeInsertRecorder(table._inner)
    monkeypatch.setattr(table, "_inner", recorder)
    builder = (
        table.merge_insert("id").when_matched_update_all().when_not_matched_insert_all()
    )

    await builder.execute(
        [{"id": 1, "value": "updated"}], timeout=timedelta(seconds=30)
    )
    await builder.execute([{"id": 2, "value": "inserted"}])

    assert recorder.timeouts == [timedelta(seconds=30), None]
    assert (await table.to_arrow()).sort_by("id").to_pylist() == [
        {"id": 1, "value": "updated"},
        {"id": 2, "value": "inserted"},
    ]


@pytest.mark.asyncio
async def test_merge_insert_timeout_concurrent_reuse_async(tmp_path, monkeypatch):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("test", pa.table({"id": [1], "value": ["old"]}))
    recorder = _MergeInsertRecorder(table._inner)
    monkeypatch.setattr(table, "_inner", recorder)
    builder = (
        table.merge_insert("id").when_matched_update_all().when_not_matched_insert_all()
    )

    await asyncio.gather(
        builder.execute([{"id": 1, "value": "updated"}], timeout=timedelta(seconds=30)),
        builder.execute([{"id": 2, "value": "inserted"}]),
    )

    assert sorted(recorder.timeouts, key=lambda timeout: timeout is None) == [
        timedelta(seconds=30),
        None,
    ]
    assert (await table.to_arrow()).sort_by("id").to_pylist() == [
        {"id": 1, "value": "updated"},
        {"id": 2, "value": "inserted"},
    ]


def test_merge_insert_with_schema_metadata(mem_db: DBConnection):
    schema = pa.schema(
        [pa.field("id", pa.int64()), pa.field("value", pa.string())],
        metadata={b"schema_key": b"schema_value"},
    )
    table = mem_db.create_table("my_table", schema=schema)
    new_data = pa.table({"id": [1, 2], "value": ["one", "two"]})
    assert new_data.schema.metadata is None

    async def do_merge_insert():
        return await table._inner.execute_merge_insert(
            new_data.to_reader(),
            {
                "on": ["id"],
                "when_matched_update_all": True,
                "when_matched_update_all_condition": None,
                "when_not_matched_insert_all": True,
                "when_not_matched_by_source_delete": False,
                "when_not_matched_by_source_condition": None,
                "when_not_matched_by_source_condition_expr": None,
                "timeout": None,
                "use_index": True,
                "use_rte": None,
                "validate_single_shard": None,
            },
        )

    result = table_module.LOOP.run(do_merge_insert())

    assert result.num_inserted_rows == 2
    assert table.to_arrow() == new_data
    assert table.schema.metadata == schema.metadata


def test_merge_insert_composite_key(mem_db: DBConnection):
    table = mem_db.create_table(
        "my_table",
        data=pa.table(
            {
                "shard": ["a", "a", "b"],
                "id": [1, 2, 1],
                "val": ["x", "y", "z"],
            }
        ),
    )

    # ("a", 1) matches an existing row and updates it. ("b", 2) agrees with an
    # existing row on each key column separately but on neither pair, so it is
    # an insert.
    new_data = pa.table({"shard": ["a", "b"], "id": [1, 2], "val": ["X", "W"]})
    res = (
        table.merge_insert(["shard", "id"])
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(new_data)
    )
    assert res.num_updated_rows == 1
    assert res.num_inserted_rows == 1

    expected = pa.table(
        {
            "shard": ["a", "a", "b", "b"],
            "id": [1, 2, 1, 2],
            "val": ["X", "y", "z", "W"],
        }
    )
    assert table.to_arrow().sort_by([("shard", "ascending"), ("id", "ascending")]) == (
        expected
    )


def test_merge_insert_nullable_pandas_into_pydantic_schema(mem_db: DBConnection):
    # Regression test for https://github.com/lancedb/lancedb/issues/2366
    pd = pytest.importorskip("pandas")

    class Document(LanceModel):
        id: int
        title: str
        content: str

    table = mem_db.create_table("documents", schema=Document)
    table.add(
        pd.DataFrame(
            {
                "title": ["Old title", "Unchanged"],
                "id": [2, 3],
                "content": ["Old content", "Keep this"],
            }
        )
    )

    # Pandas produces nullable Arrow fields, in an order that differs from the
    # non-nullable Pydantic schema. This is valid as long as the data has no nulls.
    new_data = pd.DataFrame(
        {
            "title": ["Inserted", "Updated"],
            "id": [1, 2],
            "content": ["New row", "New content"],
        }
    )
    result = (
        table.merge_insert("id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(new_data)
    )

    assert result.num_inserted_rows == 1
    assert result.num_updated_rows == 1
    expected = pa.Table.from_pylist(
        [
            {"id": 1, "title": "Inserted", "content": "New row"},
            {"id": 2, "title": "Updated", "content": "New content"},
            {"id": 3, "title": "Unchanged", "content": "Keep this"},
        ],
        schema=Document.to_arrow_schema(),
    )
    assert table.to_arrow().sort_by("id") == expected


_PK_POSITION = {b"lance-schema:unenforced-primary-key:position": b"1"}


def _primary_key_table(db: DBConnection) -> LanceTable:
    schema = pa.schema(
        [pa.field("id", pa.string(), nullable=False), pa.field("n", pa.int64())]
    )
    table = db.create_table(
        "pk", pa.Table.from_pylist([{"id": "a", "n": 1}, {"id": "b", "n": 2}], schema)
    )
    table.set_unenforced_primary_key("id")
    return table


@pytest.mark.parametrize("source", ["pandas", "pylist", "arrow"])
@pytest.mark.parametrize("where", [None, "target.n < source.n"])
def test_merge_insert_nullable_source_into_primary_key(
    mem_db: DBConnection, source, where
):
    # Pandas, dicts and inferred Arrow give a nullable key column. Lance rejects
    # a source schema that marks a nullable field as the primary key, so the
    # table's key marker must not be copied onto it.
    table = _primary_key_table(mem_db)
    rows = [{"id": "b", "n": 20}, {"id": "c", "n": 30}]
    if source == "pandas":
        rows = pytest.importorskip("pandas").DataFrame(rows)
    elif source == "arrow":
        rows = pa.Table.from_pylist(rows)

    result = (
        table.merge_insert("id")
        .when_matched_update_all(where=where)
        .when_not_matched_insert_all()
        .execute(rows)
    )

    assert (result.num_updated_rows, result.num_inserted_rows) == (1, 1)
    assert table.to_arrow().sort_by("id").to_pylist() == [
        {"id": "a", "n": 1},
        {"id": "b", "n": 20},
        {"id": "c", "n": 30},
    ]
    assert table.schema.field("id").metadata == _PK_POSITION


def test_merge_insert_null_primary_key_rejected(mem_db: DBConnection):
    table = _primary_key_table(mem_db)
    rows = [{"id": None, "n": 9}, {"id": "c", "n": 30}]
    with pytest.raises(ValueError, match="contained null values"):
        (
            table.merge_insert("id")
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute(rows)
        )
    assert table.count_rows() == 2


def test_merge_insert_nullable_struct_source_into_nested_primary_key(
    mem_db: DBConnection,
):
    # Lance also rejects a primary key under a nullable ancestor, whatever the
    # merge key is.
    key = pa.field("s", pa.struct([pa.field("id", pa.int64(), nullable=False)]), False)
    schema = pa.schema([key, pa.field("n", pa.int64())])
    table = mem_db.create_table(
        "pk", pa.Table.from_pylist([{"s": {"id": 1}, "n": 1}], schema)
    )
    table.set_unenforced_primary_key("s.id")

    result = (
        table.merge_insert("n")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute([{"s": {"id": 5}, "n": 1}, {"s": {"id": 2}, "n": 20}])
    )

    assert (result.num_updated_rows, result.num_inserted_rows) == (1, 1)
    assert table.to_arrow().sort_by("n").to_pylist() == [
        {"s": {"id": 5}, "n": 1},
        {"s": {"id": 2}, "n": 20},
    ]


@pytest.mark.asyncio
async def test_merge_insert_nullable_source_into_primary_key_async(
    mem_db_async: AsyncConnection,
):
    pd = pytest.importorskip("pandas")
    schema = pa.schema(
        [pa.field("id", pa.string(), nullable=False), pa.field("n", pa.int64())]
    )
    table = await mem_db_async.create_table(
        "pk", pa.Table.from_pylist([{"id": "a", "n": 1}, {"id": "b", "n": 2}], schema)
    )
    await table.set_unenforced_primary_key("id")

    result = await (
        table.merge_insert("id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(pd.DataFrame({"id": ["b", "c"], "n": [20, 30]}))
    )

    assert (result.num_updated_rows, result.num_inserted_rows) == (1, 1)
    assert (await table.to_arrow()).sort_by("id").to_pylist() == [
        {"id": "a", "n": 1},
        {"id": "b", "n": 20},
        {"id": "c", "n": 30},
    ]
    assert (await table.schema()).field("id").metadata == _PK_POSITION


@pytest.mark.parametrize("source", ["pandas", "pylist", "arrow"])
def test_create_table_nullable_source_with_primary_key_schema(
    mem_db: DBConnection, source
):
    schema = _primary_key_table(mem_db).schema
    rows = [{"id": "c", "n": 3}, {"id": "d", "n": None}]
    if source == "pandas":
        data = pytest.importorskip("pandas").DataFrame(rows)
    else:
        data = pa.Table.from_pylist(rows) if source == "arrow" else rows

    table = mem_db.create_table("copy", data, schema=schema)

    assert table.to_arrow().to_pylist() == rows
    assert table.schema.field("id") == schema.field("id")
    assert table.schema.field("id").metadata == _PK_POSITION

    with pytest.raises(Exception, match="contain"):
        mem_db.create_table("nulls", [{"id": None, "n": 1}], schema=schema)


@pytest.mark.parametrize(
    "metadata",
    [
        {b"lance-schema:unenforced-primary-key": b"false"},
        {b"lance-schema:unenforced-primary-key:position": b"-1"},
    ],
)
def test_create_table_ignores_unset_primary_key_metadata(
    mem_db: DBConnection, metadata
):
    schema = pa.schema([pa.field("id", pa.int64(), nullable=False, metadata=metadata)])

    table = mem_db.create_table("no_pk", [{"id": None}], schema=schema)

    assert table.to_arrow().to_pylist() == [{"id": None}]


def test_merge_insert_by_source_delete_expr(mem_db: DBConnection):
    table = mem_db.create_table(
        "my_table",
        data=pa.table({"a": [1, 2, 3], "b": ["a", "b", "c"]}),
    )
    new_data = pa.table({"a": [2, 4], "b": ["x", "z"]})

    # replace-range, limiting the source-absent delete with an Expr condition
    merge_insert_res = (
        table.merge_insert("a")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .when_not_matched_by_source_delete(col("a") > lit(2))
        .execute(new_data)
    )
    assert merge_insert_res.num_inserted_rows == 1
    assert merge_insert_res.num_updated_rows == 1
    assert merge_insert_res.num_deleted_rows == 1

    expected = pa.table({"a": [1, 2, 4], "b": ["a", "x", "z"]})
    assert table.to_arrow().sort_by("a") == expected


def test_merge_insert_by_source_delete_reconfigure(mem_db: DBConnection):
    # Calling when_not_matched_by_source_delete() again with no condition must
    # widen the delete to unconditional, not keep the earlier condition around.
    table = mem_db.create_table(
        "my_table",
        data=pa.table({"a": [1, 2, 3], "b": ["a", "b", "c"]}),
    )
    new_data = pa.table({"a": [2, 4], "b": ["x", "z"]})

    merge_insert_res = (
        table.merge_insert("a")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .when_not_matched_by_source_delete("a > 2")
        .when_not_matched_by_source_delete()
        .execute(new_data)
    )
    assert merge_insert_res.num_deleted_rows == 2

    expected = pa.table({"a": [2, 4], "b": ["x", "z"]})
    assert table.to_arrow().sort_by("a") == expected


@pytest.mark.asyncio
async def test_merge_insert_by_source_delete_expr_async(
    mem_db_async: AsyncConnection,
):
    data = pa.table({"a": [1, 2, 3], "b": ["a", "b", "c"]})
    table = await mem_db_async.create_table("some_table", data=data)
    new_data = pa.table({"a": [2, 4], "b": ["x", "z"]})

    # replace-range, limiting the source-absent delete with an Expr condition
    await (
        table.merge_insert("a")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .when_not_matched_by_source_delete(col("a") > lit(2))
        .execute(new_data)
    )

    expected = pa.table({"a": [1, 2, 4], "b": ["a", "x", "z"]})
    assert (await table.to_arrow()).sort_by("a") == expected


# We vary the data format because there are slight differences in how
# subschemas are handled in different formats
@pytest.mark.parametrize(
    "data_format",
    [
        lambda table: table,
        lambda table: table.to_pandas(),
        lambda table: table.to_pylist(),
    ],
    ids=["pa.Table", "pd.DataFrame", "rows"],
)
def test_merge_insert_subschema(mem_db: DBConnection, data_format):
    pytest.importorskip("pandas")
    initial_data = pa.table(
        {"id": range(3), "a": [1.0, 2.0, 3.0], "c": ["x", "x", "x"]}
    )
    table = mem_db.create_table("my_table", data=initial_data)

    new_data = pa.table({"id": [2, 3], "c": ["y", "y"]})
    new_data = data_format(new_data)
    (
        table.merge_insert(on="id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(new_data)
    )

    expected = pa.table(
        {"id": [0, 1, 2, 3], "a": [1.0, 2.0, 3.0, None], "c": ["x", "x", "y", "y"]}
    )
    assert table.to_arrow().sort_by("id") == expected


@pytest.mark.parametrize(
    "source, expected",
    [
        (None, None),
        ({"nested": None}, {"nested": None}),
        ({"nested": {"a": 2}}, {"nested": {"a": 2, "b": "keep"}}),
    ],
    ids=["outer-null", "nested-null", "partial-struct"],
)
def test_merge_insert_struct_subschema(mem_db: DBConnection, source, expected):
    nested = pa.field(
        "nested",
        pa.struct([("a", pa.int64()), ("b", pa.string())]),
        metadata={b"custom": b"nested"},
    )
    schema = pa.schema(
        [
            ("id", pa.int64()),
            pa.field("info", pa.struct([nested]), metadata={b"custom": b"value"}),
            ("label", pa.string()),
        ]
    )
    initial = pa.Table.from_pylist(
        [{"id": 1, "info": {"nested": {"a": 1, "b": "keep"}}, "label": "kept"}],
        schema=schema,
    )
    table = mem_db.create_table("struct_subschema", data=initial)
    updates = pa.table({"id": [1], "info": [source]})

    if source == {"nested": {"a": 2}}:
        version = table.version
        with pytest.raises(
            ValueError, match="rewrite_rows requires the target data type"
        ):
            (
                table.merge_insert("id")
                .when_matched_update_all()
                .write_mode("rewrite_rows")
                .execute(updates)
            )
        assert table.version == version
        assert table.to_arrow().equals(initial)

    result = table.merge_insert("id").when_matched_update_all().execute(updates)

    assert result.num_updated_rows == 1
    output = table.to_arrow()
    assert output.schema.equals(schema, check_metadata=True)
    assert output.to_pylist() == [{"id": 1, "info": expected, "label": "kept"}]


@pytest.mark.parametrize("input_type", ["rows", "dataframe", "iterator"])
@pytest.mark.parametrize(
    "source, expected",
    [
        ({"tags": {"k": "new"}}, {"tags": [("k", "new")], "note": "keep"}),
        ({"note": None}, {"tags": [("k", "old")], "note": None}),
    ],
)
def test_merge_insert_partial_struct_with_map(
    mem_db: DBConnection, input_type, source, expected
):
    info = pa.struct(
        [("tags", pa.map_(pa.string(), pa.string())), ("note", pa.string())]
    )
    schema = pa.schema([("id", pa.int64()), ("info", info)])
    initial = pa.Table.from_pylist(
        [{"id": i, "info": {"tags": {"k": "old"}, "note": "keep"}} for i in range(2)],
        schema=schema,
    )
    table = mem_db.create_table(
        "partial_map",
        data=initial,
        storage_options={"new_table_data_storage_version": "2.2"},
    )
    updates = [{"id": i, "info": source} for i in range(2)]
    if input_type == "dataframe":
        updates = pytest.importorskip("pandas").DataFrame(updates)
    elif input_type == "iterator":
        updates = iter([updates[:1], updates[1:]])

    table.merge_insert("id").when_matched_update_all().execute(updates)

    assert table.to_arrow()["info"].to_pylist() == [expected, expected]


@pytest.mark.parametrize("write_mode", [None, "rewrite_columns"])
def test_repeated_partial_merge_insert_with_scalar_index(
    mem_db: DBConnection, write_mode
):
    def make_batch(start: int) -> pa.Table:
        return pa.table(
            {
                "id": [f"id-{i:04}" for i in range(start, start + 100)],
                "category": ["A"] * 100,
                "value_a": [float(i) for i in range(start, start + 100)],
                "value_b": [float(i) / 10 for i in range(100)],
            }
        )

    table = mem_db.create_table("my_table", data=make_batch(0))
    table.add(make_batch(100))
    table.add(make_batch(200))
    table.create_index("id", config=BTree())

    ids = [f"id-{i:04}" for i in range(100, 200)]
    for value in (999.0, 888.0):
        merge = table.merge_insert("id").when_matched_update_all()
        if write_mode is not None:
            merge.write_mode(write_mode)
        result = merge.execute(pa.table({"id": ids, "value_a": [value] * 100}))
        assert result.num_updated_rows == 100
        if write_mode == "rewrite_columns":
            assert table.index_stats("id_idx").num_unindexed_rows == 0

    actual = table.to_arrow().sort_by("id")
    assert actual.num_rows == 300
    assert actual["value_a"].to_pylist()[100:200] == [888.0] * 100


@pytest.mark.asyncio
async def test_merge_insert_async(mem_db_async: AsyncConnection):
    data = pa.table({"a": [1, 2, 3], "b": ["a", "b", "c"]})
    table = await mem_db_async.create_table("some_table", data=data)
    assert await table.count_rows() == 3
    version = await table.version()

    new_data = pa.table({"a": [2, 3, 4], "b": ["x", "y", "z"]})

    # upsert
    await (
        table.merge_insert("a")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(new_data)
    )
    expected = pa.table({"a": [1, 2, 3, 4], "b": ["a", "x", "y", "z"]})
    assert (await table.to_arrow()).sort_by("a") == expected

    await table.checkout(version)
    await table.restore()

    # conditional update
    await (
        table.merge_insert("a")
        .when_matched_update_all(where="target.b = 'b'")
        .execute(new_data)
    )
    expected = pa.table({"a": [1, 2, 3], "b": ["a", "x", "c"]})
    assert (await table.to_arrow()).sort_by("a") == expected

    await table.checkout(version)
    await table.restore()

    # insert-if-not-exists
    await table.merge_insert("a").when_not_matched_insert_all().execute(new_data)
    expected = pa.table({"a": [1, 2, 3, 4], "b": ["a", "b", "c", "z"]})
    assert (await table.to_arrow()).sort_by("a") == expected

    await table.checkout(version)
    await table.restore()

    # replace-range
    new_data = pa.table({"a": [2, 4], "b": ["x", "z"]})
    await (
        table.merge_insert("a")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .when_not_matched_by_source_delete("a > 2")
        .execute(new_data)
    )
    expected = pa.table({"a": [1, 2, 4], "b": ["a", "x", "z"]})
    assert (await table.to_arrow()).sort_by("a") == expected

    await table.checkout(version)
    await table.restore()

    # replace-range no condition
    await (
        table.merge_insert("a")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .when_not_matched_by_source_delete()
        .execute(new_data)
    )
    expected = pa.table({"a": [2, 4], "b": ["x", "z"]})
    assert (await table.to_arrow()).sort_by("a") == expected


def _json_arrow_table(schema, rows):
    json_type = schema.field("j").type
    json_values = pa.ExtensionArray.from_storage(
        json_type,
        pa.array([value for _, value in rows], type=json_type.storage_type),
    )
    return pa.Table.from_arrays(
        [pa.array([row_id for row_id, _ in rows]), json_values], schema=schema
    )


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
def test_overwrite_json_column_uses_arrow_input_schema(tmp_db: DBConnection):
    schema = pa.schema([pa.field("id", pa.string()), pa.field("j", pa.json_())])
    table = tmp_db.create_table("t", _json_arrow_table(schema, [("a", '{"k": 1}')]))

    plain = pa.table({"id": ["b", "c"], "j": ["plain text", '{"k": 2}']})
    table.add(plain, mode="overwrite")
    table = tmp_db.open_table("t")
    assert table.schema.field("j").equals(plain.schema.field("j"), check_metadata=True)
    assert table.search().to_arrow().sort_by("id").to_pylist() == plain.to_pylist()

    table.add(_json_arrow_table(schema, [("d", '{"k": 3}')]), mode="overwrite")
    table = tmp_db.open_table("t")
    json_field = table.schema.field("j")
    assert json_field.type == pa.large_binary()
    assert (json_field.metadata or {}).get(b"ARROW:extension:name") == b"lance.json"
    assert table.search().where("json_extract(j, '$.k') = '3'").to_list() == [
        {"id": "d", "j": '{"k":3}'}
    ]


@pytest.mark.parametrize("operation", ["merge_insert", "sanitized_append"])
def test_json_write_rejects_unmarked_binary(tmp_db: DBConnection, operation):
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("j", pa.string(), metadata={"ARROW:extension:name": "arrow.json"}),
        ]
    )
    table = tmp_db.create_table(
        "t", pa.Table.from_pylist([{"id": 1, "j": '{"k": 1}'}], schema=schema)
    )
    source = pa.table(
        {
            "id": [1, 2],
            "j": pa.array([b'{"k": 9}', b'{"k": 2}'], type=pa.large_binary()),
        }
    )

    with pytest.raises(
        ValueError, match="Column 'j' requires JSON text or an explicit JSON type"
    ):
        if operation == "merge_insert":
            (
                table.merge_insert("id")
                .when_matched_update_all()
                .when_not_matched_insert_all()
                .execute(source)
            )
        else:
            table.add(source, on_bad_vectors="fill")

    assert tmp_db.open_table("t").search().to_list() == [{"id": 1, "j": '{"k":1}'}]


@pytest.mark.parametrize("operation", ["sanitized_append", "merge_insert"])
def test_json_write_with_legacy_string_view(tmp_db: DBConnection, operation):
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("j", pa.string(), metadata={"ARROW:extension:name": "arrow.json"}),
        ]
    )
    table = tmp_db.create_table("t", schema=schema)
    if operation == "merge_insert":
        table.add([{"id": 1, "j": '{"k": 0}'}])

    source = pa.table(
        {
            "id": [1, 2, 3],
            "j": pa.array(['{"k": 9}', '{   "k": 2   }', None], type=pa.string_view()),
        }
    ).to_reader(max_chunksize=1)

    if operation == "merge_insert":
        (
            table.merge_insert("id")
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute(source)
        )
    else:
        table.add(source, on_bad_vectors="fill")

    reopened = tmp_db.open_table("t")
    assert reopened.search().to_arrow().sort_by("id").to_pylist() == [
        {"id": 1, "j": '{"k":9}'},
        {"id": 2, "j": '{"k":2}'},
        {"id": 3, "j": None},
    ]
    matches = reopened.search().where("json_extract(j, '$.k') IN ('9', '2')").to_list()
    assert sorted(row["id"] for row in matches) == [1, 2]


@pytest.mark.parametrize("operation", ["create", "add", "merge_insert"])
@pytest.mark.parametrize("rows", [slice(None), slice(1, 3), slice(0, 0)], ids=str)
def test_write_string_and_binary_views(tmp_db: DBConnection, operation, rows):
    # PyArrow 16 and 17 can't cast views, and no version can take them.
    text, raw = pa.string_view(), pa.binary_view()
    long = "longer than the 12 bytes a view holds inline"
    columns = {
        "text": (text, pa.string(), [long, None, "", "b"]),
        "large_text": (text, pa.large_string(), [long, None, "", "b"]),
        "raw": (raw, pa.binary(), [b"\xff" * 20, None, b"", b"b"]),
        "large_raw": (raw, pa.large_binary(), [b"\xff" * 20, None, b"", b"b"]),
        "nulls": (text, pa.string(), [None] * 4),
        "time": (
            text,
            pa.timestamp("us"),
            ["2024-01-01T00:00:00", None, "2024-01-02T00:00:00", None],
        ),
        "category": (
            pa.dictionary(pa.int32(), text),
            pa.string(),
            pa.DictionaryArray.from_arrays(
                pa.array([1, None, 0, 1], pa.int32()), pa.array(["a", long], text)
            ),
        ),
        "list": (
            pa.list_(text),
            pa.list_(pa.string()),
            [[long], ["a", None], None, []],
        ),
        "struct": (
            pa.struct([("n", pa.int64()), ("j", text), ("raw", pa.large_list(raw))]),
            pa.struct(
                [
                    ("n", pa.decimal128(10, 2)),
                    ("j", pa.string()),
                    ("raw", pa.large_list(pa.binary())),
                ]
            ),
            [
                {"n": 1, "j": long, "raw": [b"a"]},
                {"n": 2, "j": None, "raw": [b"b", None]},
                None,
                {"n": 3, "j": "c", "raw": None},
            ],
        ),
        "map": (
            pa.map_(text, text),
            pa.map_(pa.string(), pa.string()),
            [[("k", long)], [("a", None), ("b", "c")], None, []],
        ),
    }
    schema = pa.schema(
        [("id", pa.int64())]
        + [(name, target) for name, (_, target, _) in columns.items()]
    )
    arrays = {
        name: values if isinstance(values, pa.Array) else pa.array(values, source)
        for name, (source, _, values) in columns.items()
    }
    data = pa.table({"id": [1, 2, 3, 4], **arrays})[rows]
    expected = data.to_pylist()
    for row in expected:
        row["time"] = row["time"] and datetime.fromisoformat(row["time"])

    if operation == "create":
        table = tmp_db.create_table("t", data, schema=schema)
    else:
        table = tmp_db.create_table("t", schema=schema)
        if operation == "add":
            table.add(data.to_reader(max_chunksize=1), on_bad_vectors="drop")
        else:
            merge = table.merge_insert("id").when_matched_update_all()
            merge.when_not_matched_insert_all().execute(data)

    assert table.schema.equals(schema)
    assert table.to_arrow().sort_by("id").to_pylist() == expected


@pytest.mark.parametrize("raw", [None, b"\xff\xfe"], ids=["no-view", "invalid-view"])
def test_unsupported_cast_raises_the_first_error(tmp_db: DBConnection, raw):
    data = pa.table({"value": pa.array([1], pa.int64())})
    schema = pa.schema([("value", pa.struct([("n", pa.int64())]))])
    if raw is not None:
        text = pa.array([raw], pa.binary_view()).view(pa.string_view())
        data = data.append_column("text", text)
        schema = schema.append(pa.field("text", pa.string()))

    # There is no view to replace, so the batch must not be copied for a retry.
    with patch.object(table_module, "_drop_unused_values") as retry:
        with pytest.raises(RuntimeError, match="ArrowNotImplementedError"):
            tmp_db.create_table("t", data, schema=schema)
    retry.assert_not_called()


@pytest.mark.parametrize("operation", ["create", "add", "merge_insert"])
def test_embed_string_view_column(tmp_db: DBConnection, operation):
    func = MockTextEmbeddingFunction.create()
    config = EmbeddingFunctionConfig(
        source_column="text", vector_column="vector", function=func
    )
    schema = pa.schema(
        [("text", pa.string()), ("vector", pa.list_(pa.float32(), func.ndims()))]
    )
    data = pa.table({"text": pa.array(["hello world", "b"], pa.string_view())})
    created = data if operation == "create" else None
    table = tmp_db.create_table(
        "t", created, schema=schema, embedding_functions=[config]
    )
    if operation == "add":
        table.add(data)
    elif operation == "merge_insert":
        table.merge_insert("text").when_not_matched_insert_all().execute(data)

    rows = {row["text"]: row["vector"] for row in table.to_arrow().to_pylist()}
    assert rows.keys() == {"hello world", "b"}
    expected = func.generate_embeddings(["hello world"])[0]
    np.testing.assert_allclose(rows["hello world"], expected, rtol=1e-5)


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
@pytest.mark.asyncio
async def test_merge_insert_encodes_json(mem_db_async: AsyncConnection):
    schema = pa.schema([pa.field("id", pa.string()), pa.field("j", pa.json_())])

    table = await mem_db_async.create_table("json_merge", schema=schema)
    await table.add(_json_arrow_table(schema, [("a", '{"k": 1}'), ("b", '{"k": 9}')]))

    await (
        table.merge_insert("id")
        .when_matched_update_all()
        .execute(_json_arrow_table(schema, [("a", '{"k": 2}')]))
    )

    rows = sorted(await table.query().to_list(), key=lambda row: row["id"])
    assert rows == [
        {"id": "a", "j": '{"k":2}'},
        {"id": "b", "j": '{"k":9}'},
    ]
    filtered = await table.query().where("json_extract(j, '$.k') = '2'").to_list()
    assert filtered == [{"id": "a", "j": '{"k":2}'}]


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
@pytest.mark.asyncio
async def test_add_sanitization_encodes_json(mem_db_async: AsyncConnection):
    schema = pa.schema([pa.field("id", pa.string()), pa.field("j", pa.json_())])

    table = await mem_db_async.create_table("json_add", schema=schema)
    await table.add(
        _json_arrow_table(schema, [("c", '{"k": 3}')]), on_bad_vectors="fill"
    )

    rows = await table.query().where("json_extract(j, '$.k') = '3'").to_list()
    assert rows == [{"id": "c", "j": '{"k":3}'}]


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
@pytest.mark.parametrize(
    "input_type", ["rows", "iterator", "dataframe", "dataframe_iterator"]
)
def test_add_python_objects_to_json_column(mem_db: DBConnection, input_type):
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("payload", pa.json_()),
            pa.field("metadata", pa.struct([("label", pa.string())])),
            pa.field("tags", pa.list_(pa.string())),
        ]
    )
    table = mem_db.create_table("json_python_objects_add", schema=schema)
    if input_type == "rows":
        add = table.add
    elif input_type == "iterator":

        def add(rows):
            # Two batches, each converted on its own.
            return table.add(iter([rows[:2], rows[2:]]))

    else:
        pd = pytest.importorskip("pandas")
        if input_type == "dataframe":

            def add(rows):
                return table.add(pd.DataFrame(rows))

        else:

            def add(rows):
                return table.add(iter([pd.DataFrame(rows[:2]), pd.DataFrame(rows[2:])]))

    add(
        [
            {
                "id": 1,
                "payload": {"foo": "bar", "count": 2},
                "metadata": {"label": "dict"},
                "tags": ["a", "b"],
            },
            {
                "id": 2,
                "payload": {
                    "name": "alice",
                    "tags": ["x", "y"],
                    "nested": {"enabled": True},
                },
                "metadata": {"label": "nested"},
                "tags": ["c"],
            },
            {
                "id": 3,
                "payload": ["x", "y", "z"],
                "metadata": {"label": "list"},
                "tags": ["d", "e"],
            },
            {
                "id": 4,
                "payload": '{"foo": "bar"}',
                "metadata": {"label": "string"},
                "tags": ["f"],
            },
            {
                "id": 5,
                "payload": None,
                "metadata": {"label": "null"},
                "tags": ["g"],
            },
        ]
    )

    rows = {row["id"]: row for row in table.to_arrow().to_pylist()}
    assert json.loads(rows[1]["payload"]) == {"foo": "bar", "count": 2}
    assert json.loads(rows[2]["payload"]) == {
        "name": "alice",
        "tags": ["x", "y"],
        "nested": {"enabled": True},
    }
    assert json.loads(rows[3]["payload"]) == ["x", "y", "z"]
    assert json.loads(rows[4]["payload"]) == {"foo": "bar"}
    assert rows[5]["payload"] is None
    assert rows[1]["metadata"] == {"label": "dict"}
    assert rows[1]["tags"] == ["a", "b"]

    matched = table.search().where("json_extract(payload, '$.count') = '2'").to_list()
    assert [row["id"] for row in matched] == [1]


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
def test_dataframe_python_objects_to_json_column(mem_db: DBConnection):
    pd = pytest.importorskip("pandas")
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("payload", pa.json_())])
    table = mem_db.create_table(
        "json_python_objects_frame",
        data=pd.DataFrame([{"id": 1, "payload": {"a": 1}}, {"id": 2, "payload": [1]}]),
        schema=schema,
    )
    merge = table.merge_insert("id").when_matched_update_all()
    merge.when_not_matched_insert_all().execute(
        pd.DataFrame([{"id": 2, "payload": {"b": [2]}}, {"id": 3, "payload": None}])
    )

    rows = {row["id"]: row["payload"] for row in table.to_arrow().to_pylist()}
    assert json.loads(rows[1]) == {"a": 1}
    assert json.loads(rows[2]) == {"b": [2]}
    assert rows[3] is None


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
def test_merge_insert_python_objects_to_json_column(mem_db: DBConnection):
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("payload", pa.json_()),
            pa.field("metadata", pa.struct([("label", pa.string())])),
            pa.field("tags", pa.list_(pa.string())),
        ]
    )
    table = mem_db.create_table("json_python_objects_merge", schema=schema)
    table.add(
        [
            {
                "id": 1,
                "payload": {"old": True},
                "metadata": {"label": "old"},
                "tags": ["old"],
            }
        ]
    )

    table.merge_insert(
        "id"
    ).when_matched_update_all().when_not_matched_insert_all().execute(
        [
            {
                "id": 1,
                "payload": {"foo": "bar", "count": 2},
                "metadata": {"label": "dict"},
                "tags": ["a", "b"],
            },
            {
                "id": 2,
                "payload": {
                    "name": "alice",
                    "tags": ["x", "y"],
                    "nested": {"enabled": True},
                },
                "metadata": {"label": "nested"},
                "tags": ["c"],
            },
            {
                "id": 3,
                "payload": ["x", "y", "z"],
                "metadata": {"label": "list"},
                "tags": ["d", "e"],
            },
            {
                "id": 4,
                "payload": '{"foo": "bar"}',
                "metadata": {"label": "string"},
                "tags": ["f"],
            },
            {
                "id": 5,
                "payload": None,
                "metadata": {"label": "null"},
                "tags": ["g"],
            },
        ]
    )

    rows = {row["id"]: row for row in table.to_arrow().to_pylist()}
    assert json.loads(rows[1]["payload"]) == {"foo": "bar", "count": 2}
    assert json.loads(rows[2]["payload"]) == {
        "name": "alice",
        "tags": ["x", "y"],
        "nested": {"enabled": True},
    }
    assert json.loads(rows[3]["payload"]) == ["x", "y", "z"]
    assert json.loads(rows[4]["payload"]) == {"foo": "bar"}
    assert rows[5]["payload"] is None
    assert rows[1]["metadata"] == {"label": "dict"}
    assert rows[1]["tags"] == ["a", "b"]

    matched = table.search().where("json_extract(payload, '$.count') = '2'").to_list()
    assert [row["id"] for row in matched] == [1]


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
def test_add_python_objects_to_nested_json_fields(mem_db: DBConnection):
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field(
                "info",
                pa.struct([pa.field("payload", pa.json_())]),
            ),
            pa.field("documents", pa.list_(pa.field("item", pa.json_()))),
        ]
    )
    table = mem_db.create_table("nested_json_python_objects_add", schema=schema)

    table.add(
        [
            {
                "id": 1,
                "info": {"payload": {"kind": "struct", "value": 1}},
                "documents": [{"kind": "list", "value": 2}],
            }
        ]
    )

    row = table.to_arrow().to_pylist()[0]
    assert json.loads(row["info"]["payload"]) == {"kind": "struct", "value": 1}
    assert json.loads(row["documents"][0]) == {"kind": "list", "value": 2}
    assert [
        row["id"]
        for row in table.search()
        .where("json_extract(info.payload, '$.value') = '1'")
        .to_list()
    ] == [1]
    assert [
        row["id"]
        for row in table.search()
        .where("json_extract(documents[1], '$.value') = '2'")
        .to_list()
    ] == [1]


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
@pytest.mark.parametrize("operation", ["create", "add", "merge", "update"])
def test_write_tuples_of_json_objects(mem_db: DBConnection, operation):
    schema = pa.schema([("id", pa.int64()), ("documents", pa.list_(pa.json_()))])
    documents = ({"count": 2}, '{"count": 3}', None)
    row = {"id": 1, "documents": documents}

    if operation == "create":
        table = mem_db.create_table("json_tuple", [row], schema=schema)
    else:
        table = mem_db.create_table("json_tuple", schema=schema)
        if operation == "add":
            table.add([row])
        else:
            table.add([{"id": 1, "documents": [{"old": True}]}])
            if operation == "merge":
                table.merge_insert("id").when_matched_update_all().execute([row])
            else:
                table.update(where="id = 1", values={"documents": documents})

    assert table.search().to_list(parse_json=True) == [
        {"id": 1, "documents": [{"count": 2}, {"count": 3}, None]}
    ]


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("payload", {"name": "it's", "count": 2, "nested": {"tags": ["x", None]}}),
        ("payload", {}),
        ("payload", ["x", "y"]),
        ("payload", []),
        ("`payload`", {"count": 2}),
        ("info", {"payload": {"count": 2}, "n": 3}),
        ("documents", [{"count": 2}, ["x"]]),
    ],
)
def test_update_python_objects_to_json_fields(mem_db: DBConnection, column, value):
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("payload", pa.json_()),
            pa.field(
                "info", pa.struct([pa.field("payload", pa.json_()), ("n", pa.int64())])
            ),
            pa.field("documents", pa.list_(pa.field("item", pa.json_()))),
            pa.field("first name", pa.string()),
        ]
    )
    old = {
        "payload": {"old": True},
        "info": {"payload": {"old": True}, "n": 1},
        "documents": [{"old": True}],
        "first name": "a",
    }
    table = mem_db.create_table("json_python_objects_update", schema=schema)
    table.add([{"id": 1, **old}, {"id": 2, **old}])

    table.update(where="id = 2", values={column: value, "first name": "b"})

    rows = {row["id"]: row for row in table.search().to_list(parse_json=True)}
    assert rows[1] == {"id": 1, **old}
    assert rows[2] == {"id": 2, **old, column.strip("`"): value, "first name": "b"}


@pytest.mark.asyncio
@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
async def test_async_update_python_objects_to_json_column(
    mem_db_async: AsyncConnection,
):
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("payload", pa.json_())])
    table = await mem_db_async.create_table("json_update_async", schema=schema)
    await table.add([{"id": 1, "payload": {"count": 1}}, {"id": 2, "payload": None}])

    await table.update({"payload": {"count": 2}}, where="id = 2")

    matched = table.query().where("json_extract(payload, '$.count') = '2'")
    assert [row["id"] for row in await matched.to_list()] == [2]


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
def test_json_serialization_plan_skips_non_json_branches():
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("vector", pa.list_(pa.float32(), 3)),
            pa.field("payload", pa.json_()),
            pa.field(
                "metadata",
                pa.struct(
                    [
                        pa.field("label", pa.string()),
                        pa.field("payload", pa.json_()),
                    ]
                ),
            ),
            pa.field(
                "documents",
                pa.list_(
                    pa.struct(
                        [
                            pa.field("title", pa.string()),
                            pa.field("payload", pa.json_()),
                        ]
                    )
                ),
            ),
        ]
    )

    plans = table_module._json_serialization_plans(schema)

    assert set(plans) == {"payload", "metadata", "documents"}
    metadata_children = plans["metadata"].children
    assert metadata_children is not None
    assert set(metadata_children) == {"payload"}
    documents_item = plans["documents"].item
    assert documents_item is not None
    assert documents_item.children is not None
    assert set(documents_item.children) == {"payload"}


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
@pytest.mark.asyncio
async def test_to_list_parses_json_when_requested(mem_db_async: AsyncConnection):
    schema = pa.schema([pa.field("id", pa.string()), pa.field("j", pa.json_())])
    table = await mem_db_async.create_table("json_to_list", schema=schema)
    await table.add(
        _json_arrow_table(
            schema,
            [("a", '{"nested":{"value": 1}}'), ("b", None)],
        )
    )

    rows = sorted(await table.query().to_list(), key=lambda row: row["id"])
    assert rows == [
        {"id": "a", "j": '{"nested":{"value":1}}'},
        {"id": "b", "j": None},
    ]

    parsed = sorted(
        await table.query().to_list(parse_json=True), key=lambda row: row["id"]
    )
    assert parsed == [
        {"id": "a", "j": {"nested": {"value": 1}}},
        {"id": "b", "j": None},
    ]


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
def test_to_list_parses_json_sync(mem_db: DBConnection):
    schema = pa.schema([pa.field("id", pa.string()), pa.field("j", pa.json_())])
    table = mem_db.create_table("json_to_list_sync", schema=schema)
    table.add(_json_arrow_table(schema, [("a", '{"value": 1}')]))

    assert table.search().to_list(parse_json=True) == [{"id": "a", "j": {"value": 1}}]


def test_to_list_parse_json_only_visits_json_paths(mem_db: DBConnection, monkeypatch):
    json_meta = {"ARROW:extension:name": "arrow.json"}

    def json_field(name):
        return pa.field(name, pa.string(), metadata=json_meta)

    vector = pa.list_(pa.float32(), 8)
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("vector", vector),
            json_field("payload"),
            pa.field(
                "meta",
                pa.struct(
                    [
                        pa.field("vector", pa.list_(pa.float32())),
                        json_field("payload"),
                    ]
                ),
            ),
            pa.field(
                "docs",
                pa.list_(
                    pa.struct([pa.field("title", pa.string()), json_field("payload")])
                ),
            ),
            pa.field(
                "attrs",
                pa.map_(
                    pa.field("key", pa.string(), nullable=False), json_field("value")
                ),
            ),
        ]
    )
    floats = [0.5] * 8
    table = mem_db.create_table(
        "json_paths",
        [
            {
                "id": 1,
                "vector": floats,
                "payload": '{"a":1}',
                "meta": {"vector": floats, "payload": '{"b":2}'},
                "docs": [{"title": "x", "payload": "[1]"}, None],
                "attrs": [("k", '{"c":3}'), ("n", None)],
            },
            {
                "id": 2,
                "vector": floats,
                "payload": None,
                "meta": None,
                "docs": None,
                "attrs": None,
            },
        ],
        schema=schema,
    )
    plain = mem_db.create_table("no_json", [{"id": 1, "vector": floats}])

    calls = []
    parse = query_module._parse_json_value
    monkeypatch.setattr(
        query_module,
        "_parse_json_value",
        lambda value, field: calls.append(field.name) or parse(value, field),
    )

    assert plain.search().to_list(parse_json=True) == [{"id": 1, "vector": floats}]
    assert calls == []

    assert table.search().to_list(parse_json=True) == [
        {
            "id": 1,
            "vector": floats,
            "payload": {"a": 1},
            "meta": {"vector": floats, "payload": {"b": 2}},
            "docs": [{"title": "x", "payload": [1]}, None],
            "attrs": [("k", {"c": 3}), ("n", None)],
        },
        {
            "id": 2,
            "vector": floats,
            "payload": None,
            "meta": None,
            "docs": None,
            "attrs": None,
        },
    ]
    # Neither `id` nor either vector is visited.
    assert Counter(calls) == {
        "payload": 4,  # top level on both rows, plus meta.payload and docs[0]
        "meta": 2,
        "docs": 2,
        "item": 2,
        "attrs": 2,
        "key": 2,
        "value": 2,
    }


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
def test_parse_json_is_scoped_and_safe_for_nested_values():
    json_type = pa.json_()
    json_field = pa.field("json", json_type)
    nested_field = pa.field(
        "nested",
        pa.struct(
            [
                json_field,
                pa.field("items", pa.list_(pa.field("item", json_type))),
                pa.field("mapping", pa.map_(pa.string(), json_type)),
            ]
        ),
    )

    assert _parse_json_value('{"value": 1}', json_field) == {"value": 1}
    assert _parse_json_value("not json", json_field) == "not json"
    assert _parse_json_value('{"value": 1}', pa.field("text", pa.string())) == (
        '{"value": 1}'
    )
    assert _parse_json_value(
        {
            "json": '{"value": 1}',
            "items": ['{"value": 2}'],
            "mapping": [("key", '{"value": 3}')],
        },
        nested_field,
    ) == {
        "json": {"value": 1},
        "items": [{"value": 2}],
        "mapping": [("key", {"value": 3})],
    }


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
@pytest.mark.asyncio
async def test_add_all_null_json_batch(mem_db_async: AsyncConnection):
    """A batch of dicts whose json values are all None infers as pa.null(), which used
    to fail with a `json` vs `large_binary` schema mismatch. A row-at-a-time insert of
    an optional json column always looks like this."""
    schema = pa.schema([pa.field("id", pa.string()), pa.field("j", pa.json_())])
    table = await mem_db_async.create_table("json_nulls", schema=schema)

    await table.add([{"id": "a", "j": None}])
    assert await table.count_rows() == 1

    # ... and again once real JSON has been written.
    await table.add(_json_arrow_table(schema, [("b", '{"k": 9}')]))
    await table.add([{"id": "c", "j": None}])

    rows = sorted(await table.query().to_list(), key=lambda row: row["id"])
    assert rows == [
        {"id": "a", "j": None},
        {"id": "b", "j": '{"k":9}'},
        {"id": "c", "j": None},
    ]

    # The nulls must not disturb reads of the column.
    filtered = await table.query().where("json_extract(j, '$.k') = '9'").to_list()
    assert filtered == [{"id": "b", "j": '{"k":9}'}]
    assert len(await table.query().where("j IS NULL").to_list()) == 2


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
def test_add_all_null_json_batch_sync(mem_db: DBConnection):
    schema = pa.schema([pa.field("id", pa.string()), pa.field("j", pa.json_())])
    table = mem_db.create_table("json_nulls_sync", schema=schema)

    table.add([{"id": "a", "j": None}])

    assert table.count_rows() == 1
    assert table.to_arrow()["j"].to_pylist() == [None]


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("values", "expected"),
    [
        ([None], [None]),
        ([None, '{"k": 1}'], [None, '{"k":1}']),
        (['{"k": 2}'], ['{"k":2}']),
    ],
)
async def test_add_list_of_dicts_to_json_column(
    mem_db_async: AsyncConnection, values, expected
):
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("value", pa.json_())])
    table = await mem_db_async.create_table("json_list_add", schema=schema)

    await table.add([{"id": idx, "value": value} for idx, value in enumerate(values)])

    rows = (await table.to_arrow()).sort_by("id").to_pylist()
    assert [row["value"] for row in rows] == expected


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
@pytest.mark.asyncio
async def test_add_list_of_dicts_to_nested_json_column(
    mem_db_async: AsyncConnection,
):
    json_field = pa.field("value", pa.json_())
    info_field = pa.field("info", pa.struct([json_field]))
    info = pa.StructArray.from_arrays(
        [pa.array(['{"seed": 0}'], type=pa.json_())], fields=[json_field]
    )
    seed = pa.Table.from_arrays(
        [pa.array([0], type=pa.int64()), info],
        schema=pa.schema([pa.field("id", pa.int64()), info_field]),
    )
    table = await mem_db_async.create_table("nested_json_list_add", data=seed)

    await table.add([{"id": 1, "info": {"value": '{"k": 1}'}}])
    await table.add([{"id": 2, "info": {"value": '{"k": 2}'}}], on_bad_vectors="fill")

    rows = (await table.to_arrow()).sort_by("id").to_pylist()
    assert rows == [
        {"id": 0, "info": {"value": '{"seed":0}'}},
        {"id": 1, "info": {"value": '{"k":1}'}},
        {"id": 2, "info": {"value": '{"k":2}'}},
    ]


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
@pytest.mark.asyncio
async def test_add_list_of_dicts_to_json_list_column(mem_db_async: AsyncConnection):
    """JSON inside a list must be JSONB-encoded, not stored as the raw text.

    Storing raw text appends without error but leaves the column unreadable, so the
    round trip is checked with a filter as well as by value.
    """
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("docs", pa.list_(pa.field("item", pa.json_()))),
        ]
    )
    table = await mem_db_async.create_table("json_list_add", schema=schema)

    await table.add([{"id": 1, "docs": ['{"k": 1}', '{"k": 2}']}])
    await table.add([{"id": 2, "docs": ['{"k": 3}']}], on_bad_vectors="fill")

    rows = (await table.to_arrow()).sort_by("id").to_pylist()
    assert rows == [
        {"id": 1, "docs": ['{"k":1}', '{"k":2}']},
        {"id": 2, "docs": ['{"k":3}']},
    ]

    matched = await table.query().where("json_extract(docs[1], '$.k') = 3").to_arrow()
    assert matched.column("id").to_pylist() == [2]


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
@pytest.mark.asyncio
async def test_add_map_of_json_values(mem_db_async: AsyncConnection):
    """JSON in a map's values needs the same encoding a list's items do."""
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("m", pa.map_(pa.string(), pa.json_())),
        ]
    )
    table = await mem_db_async.create_table(
        "json_map_add",
        schema=schema,
        storage_options={"new_table_data_storage_version": "2.2"},
    )

    def batch(row_id: int, text: str) -> pa.Table:
        return pa.table(
            {
                "id": pa.array([row_id], type=pa.int64()),
                "m": pa.array([[("k", text)]], type=pa.map_(pa.string(), pa.string())),
            }
        )

    await table.add(batch(1, '{"x": 1}'))
    await table.add(batch(2, '{"x": 2}'), on_bad_vectors="fill")

    rows = (await table.to_arrow()).sort_by("id").to_pylist()
    assert rows == [
        {"id": 1, "m": [("k", '{"x":1}')]},
        {"id": 2, "m": [("k", '{"x":2}')]},
    ]

    matched = (
        await table.query()
        .where("json_extract(element_at(m, 'k')[1], '$.x') = '2'")
        .to_arrow()
    )
    assert matched.column("id").to_pylist() == [2]


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
def test_json_serialization_plan_handles_map_fields():
    json_item = pa.field(
        "item", pa.string(), metadata={b"ARROW:extension:name": b"arrow.json"}
    )
    json_key = pa.field(
        "key",
        pa.string(),
        nullable=False,
        metadata={b"ARROW:extension:name": b"arrow.json"},
    )
    schema = pa.schema(
        [
            pa.field("plain_map", pa.map_(pa.string(), pa.int64())),
            pa.field("json_map", pa.map_(pa.string(), json_item, keys_sorted=True)),
            pa.field(
                "map_of_struct",
                pa.map_(pa.string(), pa.struct([pa.field("payload", pa.json_())])),
            ),
            pa.field(
                "list_of_map",
                pa.list_(pa.map_(pa.string(), json_item)),
            ),
            pa.field(
                "map_of_list",
                pa.map_(pa.string(), pa.list_(json_item)),
            ),
            pa.field("json_key_map", pa.map_(json_key, pa.string())),
        ]
    )

    plans = table_module._json_serialization_plans(schema)

    assert set(plans) == {
        "json_map",
        "map_of_struct",
        "list_of_map",
        "map_of_list",
    }
    assert "json_key_map" not in plans
    assert plans["json_map"].map_item is not None
    rebuilt = table_module._json_text_field_from_plan(plans["json_map"])
    assert pa.types.is_map(rebuilt.type)
    assert rebuilt.type.keys_sorted is True
    assert rebuilt.type.item_field.metadata == {b"ARROW:extension:name": b"arrow.json"}

    raw_rows = [{"json_key_map": [({"k": 1}, "v")]}]
    serialized_rows = table_module._serialize_json_values(raw_rows, schema)
    assert serialized_rows[0]["json_key_map"] == [({"k": 1}, "v")]
    assert serialized_rows[0]["json_key_map"][0][0] is raw_rows[0]["json_key_map"][0][0]

    assert plans["map_of_struct"].map_item is not None
    assert plans["map_of_struct"].map_item.children is not None
    assert set(plans["map_of_struct"].map_item.children) == {"payload"}

    assert plans["list_of_map"].item is not None
    assert plans["list_of_map"].item.map_item is not None

    assert plans["map_of_list"].map_item is not None
    assert plans["map_of_list"].map_item.item is not None

    preserved = table_module._preserve_overwrite_field(
        pa.field("json_map", pa.null()),
        schema.field("json_map"),
        infer_json=True,
        resolve_nulls=True,
    )
    assert pa.types.is_map(preserved.type)
    assert preserved.type.keys_sorted is True
    assert preserved.type.item_field.metadata == {
        b"ARROW:extension:name": b"arrow.json"
    }


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
def test_serialize_json_value_map_cases():
    json_item = pa.field(
        "item", pa.string(), metadata={b"ARROW:extension:name": b"arrow.json"}
    )
    json_key = pa.field(
        "key",
        pa.string(),
        nullable=False,
        metadata={b"ARROW:extension:name": b"arrow.json"},
    )
    map_plan = table_module._json_serialization_plan(
        pa.field("m", pa.map_(pa.string(), json_item))
    )
    assert map_plan is not None

    pre_serialized = '{"already": true}'
    original_dict = {"a": {"nested": 1}, "b": None, "c": pre_serialized}
    serialized_dict = table_module._serialize_json_value(original_dict, map_plan)
    assert serialized_dict == {
        "a": '{"nested": 1}',
        "b": None,
        "c": pre_serialized,
    }
    assert serialized_dict["c"] is pre_serialized
    assert original_dict["a"] == {"nested": 1}

    unchanged_dict = {"c": pre_serialized, "b": None}
    assert (
        table_module._serialize_json_value(unchanged_dict, map_plan) is unchanged_dict
    )

    entries_list = [("a", {"nested": 1}), ("b", None), ("c", pre_serialized)]
    serialized_entries = table_module._serialize_json_value(entries_list, map_plan)
    assert serialized_entries == [
        ("a", '{"nested": 1}'),
        ("b", None),
        ("c", pre_serialized),
    ]
    assert serialized_entries[2][1] is pre_serialized
    assert entries_list[0] == ("a", {"nested": 1})

    entries_tuple = (("a", [1, 2]),)
    assert table_module._serialize_json_value(entries_tuple, map_plan) == [
        ("a", "[1, 2]")
    ]

    malformed = [("only_key",)]
    assert table_module._serialize_json_value(malformed, map_plan) is malformed
    assert table_module._serialize_json_value(None, map_plan) is None

    key_plan = table_module._json_serialization_plan(
        pa.field("mk", pa.map_(json_key, pa.string()))
    )
    assert key_plan is None


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
def test_map_json_key_rejects_python_object_keys(mem_db: DBConnection):
    schema = pa.schema(
        [
            pa.field(
                "m",
                pa.map_(
                    pa.field(
                        "key",
                        pa.string(),
                        nullable=False,
                        metadata={"ARROW:extension:name": "arrow.json"},
                    ),
                    pa.string(),
                ),
            )
        ]
    )
    t = mem_db.create_table("json_key_map_rejects_object_keys", schema=schema)
    assert (
        t.schema.field("m").type.key_field.metadata[b"ARROW:extension:name"]
        == b"lance.json"
    )

    with pytest.raises(pa.ArrowInvalid):
        t.add([{"m": [({"key": 1}, "value")]}], mode="overwrite")
    assert (
        t.schema.field("m").type.key_field.metadata[b"ARROW:extension:name"]
        == b"lance.json"
    )
    assert t.count_rows() == 0

    with pytest.raises(pa.ArrowNotImplementedError):
        t.add([{"m": [({"key": 1}, "value")]}], mode="append")
    assert t.count_rows() == 0


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
def test_create_and_add_python_objects_in_map_json(mem_db: DBConnection):
    pd = pytest.importorskip("pandas")
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field(
                "m",
                pa.map_(
                    pa.string(),
                    pa.field(
                        "item",
                        pa.string(),
                        metadata={b"ARROW:extension:name": b"arrow.json"},
                    ),
                ),
            ),
        ]
    )
    table = mem_db.create_table(
        "json_map_python_objects",
        [
            {"id": 1, "m": {"k": {"nested": 1}, "empty": None}},
            {"id": 2, "m": [("k2", '{"pre": 2}')]},
        ],
        schema=schema,
    )
    table.add(
        [
            {"id": 3, "m": {"k3": {"nested": 3}}},
            {"id": 4, "m": [("k4", [10, 20])]},
        ]
    )
    table.add(
        pd.DataFrame(
            {
                "id": [5],
                "m": [{"k5": {"from": "df"}}],
            }
        )
    )

    rows = sorted(table.search().to_list(parse_json=True), key=lambda row: row["id"])
    assert rows == [
        {"id": 1, "m": [("k", {"nested": 1}), ("empty", None)]},
        {"id": 2, "m": [("k2", {"pre": 2})]},
        {"id": 3, "m": [("k3", {"nested": 3})]},
        {"id": 4, "m": [("k4", [10, 20])]},
        {"id": 5, "m": [("k5", {"from": "df"})]},
    ]

    matched = (
        table.search()
        .where("json_extract(element_at(m, 'k5')[1], '$.from') = '\"df\"'")
        .to_list()
    )
    assert [row["id"] for row in matched] == [5]


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
@pytest.mark.asyncio
async def test_add_nested_map_json_containers(mem_db_async: AsyncConnection):
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field(
                "map_of_struct",
                pa.map_(pa.string(), pa.struct([pa.field("payload", pa.json_())])),
            ),
            pa.field(
                "list_of_map",
                pa.list_(pa.map_(pa.string(), pa.json_())),
            ),
            pa.field(
                "map_of_list",
                pa.map_(pa.string(), pa.list_(pa.json_())),
            ),
        ]
    )
    table = await mem_db_async.create_table(
        "nested_map_json_containers",
        schema=schema,
        storage_options={"new_table_data_storage_version": "2.2"},
    )
    await table.add(
        [
            {
                "id": 1,
                "map_of_struct": {"a": {"payload": {"nested": 1}}},
                "list_of_map": [{"b": {"nested": 2}}, [("c", {"nested": 3})]],
                "map_of_list": {"d": [{"nested": 4}, '{"pre": 5}']},
            }
        ]
    )

    rows = await table.query().to_list(parse_json=True)
    assert rows == [
        {
            "id": 1,
            "map_of_struct": [("a", {"payload": {"nested": 1}})],
            "list_of_map": [[("b", {"nested": 2})], [("c", {"nested": 3})]],
            "map_of_list": [("d", [{"nested": 4}, {"pre": 5}])],
        }
    ]


@pytest.mark.asyncio
async def test_empty_and_null_maps_with_non_nullable_values(
    mem_db: DBConnection, mem_db_async: AsyncConnection
):
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field(
                "m",
                pa.map_(pa.string(), pa.field("value", pa.int64(), nullable=False)),
            ),
        ]
    )

    tbl = mem_db.create_table(
        "non_null_map_sync",
        [{"id": 1, "m": {}}, {"id": 2, "m": None}],
        schema=schema,
    )
    assert tbl.schema.field("m").type.item_field.nullable is False
    tbl.add([{"id": 3, "m": {}}, {"id": 4, "m": {"a": 10}}])
    assert tbl.to_arrow().to_pylist() == [
        {"id": 1, "m": []},
        {"id": 2, "m": None},
        {"id": 3, "m": []},
        {"id": 4, "m": [("a", 10)]},
    ]

    # Actual null map value must still be rejected for non-nullable values.
    with pytest.raises((pa.ArrowInvalid, ValueError)):
        tbl.add([{"id": 5, "m": {"a": None}}])

    # Overwrite iterator whose first batch has an empty map must keep map typing
    # instead of falling back to struct<>.
    tbl.add(
        iter([[{"id": 1, "m": {}}], [{"id": 2, "m": {"k": "v"}}]]),
        mode="overwrite",
    )
    assert tbl.to_arrow().to_pylist() == [
        {"id": 1, "m": []},
        {"id": 2, "m": [("k", "v")]},
    ]

    atbl = await mem_db_async.create_table("non_null_map_async", schema=schema)
    await atbl.add([{"id": 1, "m": {}}, {"id": 2, "m": None}])
    assert (await atbl.to_arrow()).to_pylist() == [
        {"id": 1, "m": []},
        {"id": 2, "m": None},
    ]


def test_create_with_embedding_function(mem_db: DBConnection):
    class MyTable(LanceModel):
        text: str
        vector: Vector(10)

    func = MockTextEmbeddingFunction.create()
    texts = ["hello world", "goodbye world", "foo bar baz fizz buzz"]
    df = pa.table({"text": texts, "vector": func.compute_source_embeddings(texts)})

    conf = EmbeddingFunctionConfig(
        source_column="text", vector_column="vector", function=func
    )
    table = mem_db.create_table(
        "my_table",
        schema=MyTable,
        embedding_functions=[conf],
    )
    table.add(df)

    query_str = "hi how are you?"
    query_vector = func.compute_query_embeddings(query_str)[0]
    expected = table.search(query_vector).limit(2).to_arrow()

    actual = table.search(query_str).limit(2).to_arrow()
    assert actual == expected


def test_create_f16_table_from_arrow_data(mem_db: DBConnection):
    dimension = 32
    num_rows = 512
    values = pa.array(
        np.random.default_rng(42)
        .standard_normal(num_rows * dimension)
        .astype(np.float16)
    )
    df = pa.table(
        {
            "text": [f"s-{i}" for i in range(num_rows)],
            "vector": pa.FixedSizeListArray.from_arrays(values, dimension),
        }
    )
    table = mem_db.create_table("f16_tbl", data=df)
    assert table.schema.field("vector").type == pa.list_(pa.float16(), dimension)
    table.create_index(num_partitions=2, num_sub_vectors=2)

    query = df["vector"][2].as_py()
    expected = table.search(query).limit(2).to_arrow()

    assert "s-2" in expected["text"].to_pylist()


@pytest.mark.parametrize("accelerator", [None, "cuda"])
def test_create_f16_table(tmp_path, accelerator):
    if accelerator == "cuda":
        torch = pytest.importorskip("torch")
        if not torch.cuda.is_available():
            pytest.skip("CUDA not available")

    class MyTable(LanceModel):
        text: str
        vector: Vector(32, value_type=pa.float16())

    rng = np.random.default_rng(42)
    vectors = rng.standard_normal((512, 32)).astype(np.float16)
    df = pa.table(
        {
            "text": [f"s-{i}" for i in range(512)],
            "vector": list(vectors),
        }
    )
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "f16_tbl",
        schema=MyTable,
    )
    table.add(df)
    table.create_index(
        "vector",
        config=IvfPq(
            num_partitions=2,
            num_sub_vectors=2,
            accelerator=accelerator,
        ),
    )

    # Match the issue's float64 query against an explicitly typed float16 column.
    query = vectors[2].astype(np.float64)
    expected = table.search(query).limit(2).to_arrow()

    assert "s-2" in expected["text"].to_pylist()


def test_add_with_embedding_function(mem_db: DBConnection):
    emb = EmbeddingFunctionRegistry.get_instance().get("test").create()

    class MyTable(LanceModel):
        text: str = emb.SourceField()
        vector: Vector(emb.ndims()) = emb.VectorField()

    table = mem_db.create_table("my_table", schema=MyTable)

    texts = ["hello world", "goodbye world", "foo bar baz fizz buzz"]
    df = pa.table({"text": texts})
    table.add(df)

    texts = ["the quick brown fox", "jumped over the lazy dog"]
    table.add([{"text": t} for t in texts])

    query_str = "hi how are you?"
    query_vector = emb.compute_query_embeddings(query_str)[0]
    expected = table.search(query_vector).limit(2).to_arrow()

    actual = table.search(query_str).limit(2).to_arrow()
    assert actual == expected


def test_multiple_vector_columns(mem_db: DBConnection):
    class MyTable(LanceModel):
        text: str
        vector1: Vector(10)
        vector2: Vector(10)

    table = mem_db.create_table(
        "my_table",
        schema=MyTable,
    )

    v1 = np.random.randn(10)
    v2 = np.random.randn(10)
    data = [
        {"vector1": v1, "vector2": v2, "text": "foo"},
        {"vector1": v2, "vector2": v1, "text": "bar"},
    ]
    df = pa.Table.from_pylist(data)
    table.add(df)

    q = np.random.randn(10)
    result1 = table.search(q, vector_column_name="vector1").limit(1).to_arrow()
    result2 = table.search(q, vector_column_name="vector2").limit(1).to_arrow()

    assert result1["text"][0] != result2["text"][0]


@pytest.mark.parametrize(
    "query",
    [
        (0.0, 0.0),
        pa.array([0.0, 0.0]),
        pa.chunked_array([[0.0], [0.0]]),
    ],
)
@pytest.mark.parametrize("query_type", ["auto", "vector"])
def test_sync_search_accepts_supported_vector_containers(
    mem_db: DBConnection, query, query_type
):
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("small", pa.list_(pa.float32(), 2)),
            pa.field("large", pa.list_(pa.float32(), 3)),
        ]
    )
    table = mem_db.create_table(
        "supported_vector_containers",
        data=pa.table(
            {
                "id": [1, 2],
                "small": [[0.0, 0.0], [1.0, 1.0]],
                "large": [[1.0, 1.0, 1.0], [0.0, 0.0, 0.0]],
            },
            schema=schema,
        ),
    )

    result = table.search(query, query_type=query_type).limit(1).to_arrow()

    assert result["id"].to_pylist() == [1]


def test_create_scalar_index(mem_db: DBConnection):
    vec_array = pa.array(
        [[1, 1], [2, 2], [3, 3], [4, 4], [5, 5]], pa.list_(pa.float32(), 2)
    )
    test_data = pa.Table.from_pydict(
        {"x": ["c", "b", "a", "e", "b"], "y": [1, 2, 3, 4, 5], "vector": vec_array}
    )
    table = mem_db.create_table(
        "my_table",
        data=test_data,
    )
    # Test with default name; confirm DeprecationWarning fires
    with pytest.warns(DeprecationWarning, match="create_scalar_index"):
        table.create_scalar_index("x")
    indices = table.list_indices()
    assert len(indices) == 1
    scalar_index = indices[0]
    assert scalar_index.index_type == "BTree"
    assert scalar_index.name == "x_idx"  # Default name

    # Confirm that prefiltering still works with the scalar index column
    results = table.search().where("x = 'c'").to_arrow()
    assert results == test_data.slice(0, 1)
    results = table.search([5, 5]).to_arrow()
    assert results["_distance"][0].as_py() == 0
    results = table.search([5, 5]).where("x != 'b'").to_arrow()
    assert results["_distance"][0].as_py() > 0

    table.drop_index(scalar_index.name)
    indices = table.list_indices()
    assert len(indices) == 0

    # Test with custom name
    table.create_scalar_index("y", name="custom_y_index")
    indices = table.list_indices()
    assert len(indices) == 1
    scalar_index = indices[0]
    assert scalar_index.index_type == "BTree"
    assert scalar_index.name == "custom_y_index"


def test_wait_for_index_accepts_string(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("wait_for_index_string", data=[{"id": 1}])
    table.create_index("id", config=BTree(), name="id_idx")

    table.wait_for_index("id_idx", timeout=timedelta(seconds=1))


def test_wait_for_index_consumes_generator_on_caller_thread(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("wait_for_index_generator", data=[{"id": 1}])
    table.create_index("id", config=BTree(), name="id_idx")

    def index_names():
        for index in table.list_indices():
            yield index.name

    errors = []

    def wait_for_index():
        try:
            table.wait_for_index(index_names(), timeout=timedelta(seconds=1))
        except BaseException as error:
            errors.append(error)

    thread = threading.Thread(target=wait_for_index, daemon=True)
    thread.start()
    thread.join(timeout=5)

    assert not thread.is_alive(), "wait_for_index deadlocked"
    if errors:
        raise errors[0]


@pytest.mark.asyncio
async def test_async_wait_for_index_accepts_iterable(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("wait_for_index_iterable", data=[{"id": 1}])
    await table.create_index("id", config=BTree(), name="id_idx")

    await table.wait_for_index(
        (name for name in ["id_idx"]), timeout=timedelta(seconds=1)
    )


def test_create_index_nested_field_paths(mem_db: DBConnection):
    schema = pa.schema(
        [
            pa.field("rowId", pa.int32()),
            pa.field("row-id", pa.int32()),
            pa.field("userId", pa.int32()),
            pa.field("metadata", pa.struct([pa.field("user_id", pa.int32())])),
            pa.field("MetaData", pa.struct([pa.field("userId", pa.int32())])),
            pa.field(
                "image",
                pa.struct([pa.field("embedding", pa.list_(pa.float32(), 2))]),
            ),
            pa.field("payload", pa.struct([pa.field("text", pa.string())])),
            pa.field("meta-data", pa.struct([pa.field("user-id", pa.int32())])),
            pa.field("literal", pa.struct([pa.field("a.b", pa.int32())])),
        ]
    )
    data = pa.Table.from_pylist(
        [
            {
                "rowId": i,
                "row-id": i,
                "userId": i,
                "metadata": {"user_id": i},
                "MetaData": {"userId": i},
                "image": {"embedding": [float(i), float(i + 1)]},
                "payload": {"text": f"document {i}"},
                "meta-data": {"user-id": i},
                "literal": {"a.b": i},
            }
            for i in range(256)
        ],
        schema=schema,
    )
    table = mem_db.create_table("nested_index_paths", data=data)

    table.create_scalar_index("rowId", name="row_id_idx")
    table.create_scalar_index("`row-id`", name="row_dash_id_idx")
    table.create_scalar_index("userId", name="top_user_id_idx")
    table.create_scalar_index("metadata.user_id", name="metadata_user_id_idx")
    table.create_scalar_index("MetaData.userId", name="mixed_case_metadata_user_id_idx")
    table.create_scalar_index("`meta-data`.`user-id`", name="escaped_names_idx")
    table.create_scalar_index("literal.`a.b`", name="literal_dot_idx")
    table.create_index(
        vector_column_name="image.embedding",
        num_partitions=1,
        num_sub_vectors=1,
        name="image_embedding_idx",
    )
    table.create_fts_index("payload.text", with_position=False, name="payload_text_idx")

    indices = sorted(table.list_indices(), key=lambda idx: idx.name)
    assert [(idx.name, idx.index_type, idx.columns) for idx in indices] == [
        ("escaped_names_idx", "BTree", ["`meta-data`.`user-id`"]),
        ("image_embedding_idx", "IvfPq", ["image.embedding"]),
        ("literal_dot_idx", "BTree", ["literal.`a.b`"]),
        ("metadata_user_id_idx", "BTree", ["metadata.user_id"]),
        ("mixed_case_metadata_user_id_idx", "BTree", ["MetaData.userId"]),
        ("payload_text_idx", "FTS", ["payload.text"]),
        ("row_dash_id_idx", "BTree", ["`row-id`"]),
        ("row_id_idx", "BTree", ["rowId"]),
        ("top_user_id_idx", "BTree", ["userId"]),
    ]
    for index in indices:
        stats = table.index_stats(index.name)
        assert stats is not None
        assert stats.num_indexed_rows == 256

    vector_results = (
        table.search([0.0, 1.0], vector_column_name="image.embedding")
        .limit(1)
        .to_list()
    )
    assert len(vector_results) == 1
    assert vector_results[0]["metadata"]["user_id"] == 0

    default_vector_results = table.search([0.0, 1.0]).limit(1).to_list()
    assert len(default_vector_results) == 1
    assert default_vector_results[0]["metadata"]["user_id"] == 0

    filtered_results = table.search().where("metadata.user_id = 42").limit(1).to_list()
    assert len(filtered_results) == 1
    assert filtered_results[0]["metadata"]["user_id"] == 42

    escaped_results = table.search().where("`row-id` = 43").limit(1).to_list()
    assert len(escaped_results) == 1
    assert escaped_results[0]["row-id"] == 43

    fts_results = table.search("document 44", query_type="fts").limit(1).to_list()
    assert len(fts_results) == 1
    assert fts_results[0]["payload"]["text"] == "document 44"


def test_index_config_fields(mem_db: DBConnection):
    """Test that IndexConfig exposes the new rich metadata fields."""
    vec_array = pa.array(
        [[float(i), float(i + 1)] for i in range(300)], pa.list_(pa.float32(), 2)
    )
    data = pa.Table.from_pydict({"x": list(range(300)), "vector": vec_array})
    table = mem_db.create_table("index_config_fields", data=data)
    table.create_scalar_index("x", index_type="BTREE")
    table.create_index(
        vector_column_name="vector",
        num_partitions=1,
        num_sub_vectors=1,
    )

    indices = {idx.name: idx for idx in table.list_indices()}

    scalar_idx = indices["x_idx"]
    assert scalar_idx.index_uuid is not None
    assert isinstance(scalar_idx.index_uuid, str)
    assert scalar_idx.num_indexed_rows is not None
    assert scalar_idx.num_indexed_rows == 300
    assert scalar_idx.num_unindexed_rows is not None
    assert scalar_idx.num_unindexed_rows == 0
    assert scalar_idx.num_segments is not None
    assert scalar_idx.num_segments >= 1
    assert scalar_idx.size_bytes is not None
    assert scalar_idx.size_bytes > 0
    assert scalar_idx.created_at is not None
    from datetime import datetime, timezone

    assert isinstance(scalar_idx.created_at, datetime)
    assert scalar_idx.created_at.tzinfo == timezone.utc

    # __getitem__ compatibility
    assert scalar_idx["index_uuid"] == scalar_idx.index_uuid
    assert scalar_idx["num_indexed_rows"] == scalar_idx.num_indexed_rows
    assert scalar_idx["created_at"] == scalar_idx.created_at

    # index_details is parsed from JSON into a Python object
    assert scalar_idx.index_details is not None
    assert isinstance(scalar_idx.index_details, dict)
    assert scalar_idx["index_details"] == scalar_idx.index_details

    vector_idx = indices["vector_idx"]
    assert vector_idx.index_uuid is not None
    assert vector_idx.num_indexed_rows == 300
    assert isinstance(vector_idx.index_details, dict)


def test_empty_query(mem_db: DBConnection):
    table = mem_db.create_table(
        "my_table",
        data=[{"text": "foo", "id": 0}, {"text": "bar", "id": 1}],
    )
    df = table.search().select(["id"]).where("text='bar'").limit(1).to_arrow()
    val = df["id"][0].as_py()
    assert val == 1

    table = mem_db.create_table("my_table2", data=[{"id": i} for i in range(100)])
    df = table.search().select(["id"]).to_arrow()
    assert df.num_rows == 100
    # None is the same as default
    df = table.search().select(["id"]).limit(None).to_arrow()
    assert df.num_rows == 100
    # invalid limist is the same as None, which is the same as default
    df = table.search().select(["id"]).limit(-1).to_arrow()
    assert df.num_rows == 100
    # valid limit should work
    df = table.search().select(["id"]).limit(42).to_arrow()
    assert df.num_rows == 42


@pytest.mark.parametrize("query", [[], np.array([], dtype=np.float32)])
@pytest.mark.parametrize("vector_column_name", [None, "vector"])
@pytest.mark.parametrize("query_type", ["auto", "vector"])
@pytest.mark.parametrize("multiple_vector_columns", [False, True])
def test_search_empty_vector(
    mem_db, query, vector_column_name, query_type, multiple_vector_columns
):
    fields = [pa.field("vector", pa.list_(pa.float32(), 8))]
    if multiple_vector_columns:
        fields.append(pa.field("vec2", pa.list_(pa.float32(), 4)))
    table = mem_db.create_table("empty_vector_query", schema=pa.schema(fields))

    with pytest.raises(ValueError, match="^Query vector must not be empty$"):
        table.search(
            query, vector_column_name=vector_column_name, query_type=query_type
        ).limit(3).to_arrow()


def test_search_with_schema_inf_single_vector(mem_db: DBConnection):
    class MyTable(LanceModel):
        text: str
        vector_col: Vector(10)

    table = mem_db.create_table(
        "my_table",
        schema=MyTable,
    )

    v1 = np.random.randn(10)
    v2 = np.random.randn(10)
    data = [
        {"vector_col": v1, "text": "foo"},
        {"vector_col": v2, "text": "bar"},
    ]
    df = pa.Table.from_pylist(data)
    table.add(df)

    q = np.random.randn(10)
    result1 = table.search(q, vector_column_name="vector_col").limit(1).to_arrow()
    result2 = table.search(q).limit(1).to_arrow()

    assert result1["text"][0].as_py() == result2["text"][0].as_py()


def test_search_with_schema_inf_multiple_vector(mem_db: DBConnection):
    class MyTable(LanceModel):
        text: str
        vector1: Vector(10)
        vector2: Vector(10)

    table = mem_db.create_table(
        "my_table",
        schema=MyTable,
    )

    v1 = np.random.randn(10)
    v2 = np.random.randn(10)
    data = [
        {"vector1": v1, "vector2": v2, "text": "foo"},
        {"vector1": v2, "vector2": v1, "text": "bar"},
    ]
    df = pa.Table.from_pylist(data)
    table.add(df)

    q = np.random.randn(10)
    with pytest.raises(ValueError):
        table.search(q).limit(1).to_arrow()


@pytest.mark.parametrize("with_other_vector", [False, True])
def test_search_infers_rank_one_tensor_column(mem_db: DBConnection, with_other_vector):
    data = {
        "id": [0, 1],
        "embedding": pa.FixedShapeTensorArray.from_numpy_ndarray(
            np.array([[1.0, 2.0], [3.0, 4.0]], dtype=np.float32)
        ),
    }
    if with_other_vector:
        data["other"] = pa.array([[1, 2, 3], [4, 5, 6]], type=pa.list_(pa.float32(), 3))
    table = mem_db.create_table("tensor_vectors", pa.table(data))

    result = table.search([3.0, 4.0]).limit(1).to_list()
    assert result[0]["id"] == 1
    assert result[0]["_distance"] == 0.0


@pytest.mark.parametrize(
    "other_type, value",
    [(pa.int32(), 1), (pa.int8(), 1), (pa.bool_(), True), (pa.binary(2), b"ab")],
)
@pytest.mark.asyncio
async def test_async_search_skips_lists_that_are_not_vectors(
    tmp_path, other_type, value
):
    """Only the vector column can be searched, so it doesn't have to be named."""
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("text", pa.string()),
            ("bbox", pa.list_(other_type, 2)),
            ("vector", pa.list_(pa.float32(), 2)),
        ]
    )
    rows = [
        {"id": i, "text": f"word{i}", "bbox": [value] * 2, "vector": [float(i)] * 2}
        for i in range(3)
    ]
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("t", rows, schema=schema)
    await table.create_index("text", config=FTS())

    query = table.vector_search([2.0, 2.0]).limit(1)
    assert [row["id"] for row in await query.to_list()] == [2]
    query = table.query().nearest_to([2.0, 2.0]).nearest_to_text("word2").limit(1)
    assert [row["id"] for row in await query.to_list()] == [2]


def test_search_infers_single_nested_vector(mem_db: DBConnection):
    schema = pa.schema(
        [
            pa.field("id", pa.int32()),
            pa.field(
                "image",
                pa.struct([pa.field("embedding", pa.list_(pa.float32(), 2))]),
            ),
        ]
    )
    data = pa.Table.from_pylist(
        [
            {"id": 0, "image": {"embedding": [0.0, 1.0]}},
            {"id": 1, "image": {"embedding": [10.0, 11.0]}},
        ],
        schema=schema,
    )
    table = mem_db.create_table("nested_vector_default_search", data=data)

    result = table.search([0.0, 1.0]).limit(1).to_list()
    assert result[0]["id"] == 0


def test_search_nested_vector_multiple_candidates(mem_db: DBConnection):
    schema = pa.schema(
        [
            pa.field(
                "image",
                pa.struct([pa.field("embedding", pa.list_(pa.float32(), 2))]),
            ),
            pa.field(
                "text",
                pa.struct([pa.field("embedding", pa.list_(pa.float32(), 2))]),
            ),
        ]
    )
    data = pa.Table.from_pylist(
        [
            {
                "image": {"embedding": [0.0, 1.0]},
                "text": {"embedding": [2.0, 3.0]},
            }
        ],
        schema=schema,
    )
    table = mem_db.create_table("nested_vector_multiple_candidates", data=data)

    with pytest.raises(ValueError, match="image.embedding.*text.embedding"):
        table.search([0.0, 1.0]).limit(1).to_arrow()


def test_search_nested_vector_no_candidates(mem_db: DBConnection):
    schema = pa.schema(
        [
            pa.field("id", pa.int32()),
            pa.field("metadata", pa.struct([pa.field("label", pa.string())])),
        ]
    )
    data = pa.Table.from_pylist(
        [{"id": 0, "metadata": {"label": "cat"}}],
        schema=schema,
    )
    table = mem_db.create_table("nested_vector_no_candidates", data=data)

    with pytest.raises(ValueError, match="no vector column"):
        table.search([0.0, 1.0]).limit(1).to_arrow()


def test_search_single_vector_column_wrong_query_dim(mem_db: DBConnection):
    """A query vector whose dimension doesn't match the (only) vector column
    must still resolve that column, surfacing a dimension-mismatch error from
    query execution rather than a misleading "no vector column" error."""
    schema = pa.schema(
        [
            pa.field("id", pa.uint32(), False),
            pa.field("vector_col", pa.list_(pa.float32(), 32), False),
        ]
    )
    table = mem_db.create_table(
        "wrong_query_dim",
        data=[{"id": 1, "vector_col": [0.1] * 32}],
        schema=schema,
    )

    with pytest.raises(ValueError, match="dim"):
        table.search([0.01] * 120).limit(1).to_arrow()


def test_compact_cleanup(tmp_db: DBConnection):
    pytest.importorskip("lance")
    table = tmp_db.create_table(
        "my_table",
        data=[{"text": "foo", "id": 0}, {"text": "bar", "id": 1}],
    )

    table.add([{"text": "baz", "id": 2}])
    assert len(table) == 3
    assert table.version == 2

    stats = table.compact_files()
    assert len(table) == 3
    # Compact_files bump 2 versions.
    assert table.version == 4
    assert stats.fragments_removed > 0
    assert stats.fragments_added == 1

    stats = table.cleanup_old_versions()
    assert stats.bytes_removed == 0

    stats = table.cleanup_old_versions(older_than=timedelta(0), delete_unverified=True)
    assert stats.bytes_removed > 0
    assert table.version == 4

    with pytest.raises(Exception, match="Version 3 no longer exists"):
        table.checkout(3)


@pytest.mark.parametrize(
    "write",
    [
        pytest.param(lambda table: table.compact_files(), id="compact_files"),
        pytest.param(
            lambda table: table.cleanup_old_versions(), id="cleanup_old_versions"
        ),
        pytest.param(
            lambda table: table.merge(
                pa.table({"id": [0, 1, 2], "doc": ["a", "b", "c"]}), left_on="id"
            ),
            id="merge",
        ),
    ],
)
def test_pylance_writes_rejected_on_checked_out_version(tmp_db: DBConnection, write):
    pytest.importorskip("lance")
    table = tmp_db.create_table("my_table", data=[{"id": 0}])
    table.add([{"id": 1}])
    table.add([{"id": 2}])
    table.checkout(2)

    with pytest.raises(
        ValueError,
        match="table cannot be modified when a specific version is checked out",
    ):
        write(table)

    # The handle stays pinned and the latest version is untouched
    assert table.version == 2
    assert table.count_rows() == 2
    latest = tmp_db.open_table("my_table")
    assert latest.version == 3
    assert latest.schema.names == ["id"]


def test_count_rows(mem_db: DBConnection):
    table = mem_db.create_table(
        "my_table",
        data=[{"text": "foo", "id": 0}, {"text": "bar", "id": 1}],
    )
    assert len(table) == 2
    assert table.count_rows() == 2
    assert table.count_rows(filter="text='bar'") == 1


def setup_hybrid_search_table(db: DBConnection, embedding_func):
    # Create a LanceDB table schema with a vector and a text column
    emb = EmbeddingFunctionRegistry.get_instance().get(embedding_func).create()

    class MyTable(LanceModel):
        text: str = emb.SourceField()
        vector: Vector(emb.ndims()) = emb.VectorField()

    # Initialize the table using the schema
    table = db.create_table(
        "my_table",
        schema=MyTable,
    )

    # Create a list of 10 unique english phrases
    phrases = [
        "great kid don't get cocky",
        "now that's a name I haven't heard in a long time",
        "if you strike me down I shall become more powerful than you imagine",
        "I find your lack of faith disturbing",
        "I've got a bad feeling about this",
        "never tell me the odds",
        "I am your father",
        "somebody has to save our skins",
        "New strategy R2 let the wookiee win",
        "Arrrrggghhhhhhh",
    ]

    # Add the phrases and vectors to the table
    table.add([{"text": p} for p in phrases])

    # Create a fts index
    table.create_fts_index("text", with_position=True)

    return table, MyTable, emb


def test_hybrid_search(tmp_db: DBConnection):
    # This test uses an FTS index
    pytest.importorskip("lance")

    table, MyTable, emb = setup_hybrid_search_table(tmp_db, "test")

    result1 = (
        table.search("Our father who art in heaven", query_type="hybrid")
        .rerank(normalize="score")
        .to_pydantic(MyTable)
    )
    result2 = (  # noqa
        table.search("Our father who art in heaven", query_type="hybrid")
        .rerank(normalize="rank")
        .to_pydantic(MyTable)
    )
    result3 = table.search(
        "Our father who art in heaven", query_type="hybrid"
    ).to_pydantic(MyTable)

    # Test that double and single quote characters are handled with phrase_query()
    (
        table.search(
            '"Aren\'t you a little short for a stormtrooper?" -- Leia',
            query_type="hybrid",
        )
        .phrase_query(True)
        .to_pydantic(MyTable)
    )

    assert result1 == result3

    # with post filters
    result = (
        table.search("Arrrrggghhhhhhh", query_type="hybrid")
        .where("text='Arrrrggghhhhhhh'")
        .to_list()
    )
    assert len(result) == 1

    # with explicit query type
    vector_query = list(range(emb.ndims()))
    result = (
        table.search(query_type="hybrid")
        .vector(vector_query)
        .text("Arrrrggghhhhhhh")
        .to_arrow()
    )
    assert len(result) > 0
    assert "_relevance_score" in result.column_names

    # with vector_column_name
    result = (
        table.search(query_type="hybrid", vector_column_name="vector")
        .vector(vector_query)
        .text("Arrrrggghhhhhhh")
        .to_arrow()
    )
    assert len(result) > 0
    assert "_relevance_score" in result.column_names

    # fail if only text or vector is provided
    with pytest.raises(ValueError):
        table.search(query_type="hybrid").to_list()
    with pytest.raises(ValueError):
        table.search(query_type="hybrid").vector(vector_query).to_list()
    with pytest.raises(ValueError):
        table.search(query_type="hybrid").text("Arrrrggghhhhhhh").to_list()


def test_hybrid_search_metric_type(tmp_db: DBConnection):
    # This test uses an FTS index
    pytest.importorskip("lance")

    # Need to use nonnorm as the embedding function so l2 and dot results
    # are different
    table, _, _ = setup_hybrid_search_table(tmp_db, "nonnorm")

    # with custom metric
    result_dot = (
        table.search("feeling lucky", query_type="hybrid")
        .distance_type("dot")
        .to_arrow()
    )
    result_l2 = table.search("feeling lucky", query_type="hybrid").to_arrow()
    assert len(result_dot) > 0
    assert len(result_l2) > 0
    assert result_dot["_relevance_score"] != result_l2["_relevance_score"]


@pytest.mark.parametrize(
    "consistency_interval", [None, timedelta(seconds=0), timedelta(seconds=60)]
)
def test_consistency(tmp_path, consistency_interval):
    db = lancedb.connect(tmp_path)
    table = db.create_table("my_table", data=[{"id": 0}])

    db2 = lancedb.connect(tmp_path, read_consistency_interval=consistency_interval)
    table2 = db2.open_table("my_table")
    assert table2.version == table.version

    table.add([{"id": 1}])

    if consistency_interval is None:
        assert table2.version == table.version - 1
        table2.checkout_latest()
        assert table2.version == table.version
    elif consistency_interval == timedelta(seconds=0):
        assert table2.version == table.version
    else:
        # The interval cannot pass during the test, so the read stays stale.
        assert table2.version == table.version - 1


def test_consistency_interval_refreshes(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("my_table", data=[{"id": 0}])

    interval = 0.1
    db2 = lancedb.connect(
        tmp_path, read_consistency_interval=timedelta(seconds=interval)
    )
    table2 = db2.open_table("my_table")
    table.add([{"id": 1}])

    # A read inside the refresh window returns the old version while a
    # background refresh runs, and a loaded runner can delay that refresh,
    # so poll for the new version instead of sleeping once.
    deadline = monotonic() + 50 * interval
    while table2.version != table.version and monotonic() < deadline:
        sleep(interval / 2)
    assert table2.version == table.version


def test_restore_consistency(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("my_table", data=[{"id": 0}])
    assert table.version == 1

    db2 = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    table2 = db2.open_table("my_table")
    assert table2.version == table.version

    # If we call checkout, it should lose consistency
    table2.checkout(table.version)
    table.add([{"id": 2}])
    assert table2.version == 1
    # But if we call checkout_latest, it should be consistent again
    table2.checkout_latest()
    assert table2.version == table.version


# Schema evolution
@pytest.mark.parametrize("mapping_type", [dict, UserDict, MappingProxyType])
def test_add_columns_sql_mapping(mem_db, mapping_type):
    table = mem_db.create_table("mapping_columns", pa.table({"id": [0, 1]}))
    result = table.add_columns(mapping_type({"score": "id + 10"}))
    assert result.version == 2
    assert table.to_arrow().to_pydict() == {"id": [0, 1], "score": [10, 11]}


@pytest.mark.asyncio
@pytest.mark.parametrize("mapping_type", [dict, UserDict, MappingProxyType])
async def test_add_columns_sql_mapping_async(mem_db_async, mapping_type):
    table = await mem_db_async.create_table("mapping_columns", pa.table({"id": [0, 1]}))
    result = await table.add_columns(mapping_type({"score": "id + 10"}))
    assert result.version == 2
    assert (await table.to_arrow()).to_pydict() == {"id": [0, 1], "score": [10, 11]}


def test_output_group_requires_computed_columns(mem_db):
    table = mem_db.create_table("output_group", pa.table({"id": [0, 1]}))
    with pytest.raises(ValueError, match="requires computed columns"):
        table.add_columns({"score": "id + 10"}, output_group=True)
    assert table.version == 1


def test_add_columns_tuple_batches(mem_db):
    table = mem_db.create_table("tuple_columns", pa.table({"id": [0, 1]}))
    result = table.add_columns(
        (pa.record_batch({"score": [10]}), pa.record_batch({"score": [20]}))
    )
    assert result.version == 2
    assert table.to_arrow().to_pydict() == {"id": [0, 1], "score": [10, 20]}


def _add_columns_input(kind):
    values = pa.table({"score": [10, None, 30]})
    if kind == "pandas":
        pd = pytest.importorskip("pandas")
        return pd.DataFrame(
            {"score": pd.array([10, None, 30], dtype="Int64")},
            index=pd.Index([9, 7, 5], name="source_index"),
        )
    if kind == "polars":
        return pl.from_arrow(values)
    if kind == "batch":
        return values.to_batches()[0]
    if kind == "reader":
        return values.to_reader(max_chunksize=1)
    return values


@pytest.mark.parametrize("kind", ["pandas", "polars", "table", "batch", "reader"])
def test_add_columns_data(mem_db, kind):
    table = mem_db.create_table("columns_data", pa.table({"id": [2, 0, 1]}))
    result = table.add_columns(_add_columns_input(kind))
    assert result.version == 2
    assert table.to_arrow().to_pydict() == {"id": [2, 0, 1], "score": [10, None, 30]}
    assert table.schema.field("score").type == pa.int64()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["pandas", "polars", "table", "batch", "reader"])
async def test_add_columns_data_async(mem_db_async, kind):
    table = await mem_db_async.create_table("columns_data", pa.table({"id": [2, 0, 1]}))
    result = await table.add_columns(_add_columns_input(kind))
    assert result.version == 2
    data = await table.to_arrow()
    assert data.to_pydict() == {"id": [2, 0, 1], "score": [10, None, 30]}
    assert data.schema.field("score").type == pa.int64()


def test_add_columns(mem_db: DBConnection):
    data = pa.table({"id": [0, 1]})
    table = LanceTable.create(mem_db, "my_table", data=data)
    add_columns_res = table.add_columns({"new_col": "id + 2"})
    assert add_columns_res.version == 2
    assert table.to_arrow().column_names == ["id", "new_col"]
    assert table.to_arrow()["new_col"].to_pylist() == [2, 3]

    add_columns_res = table.add_columns({"null_int": "cast(null as bigint)"})
    assert add_columns_res.version == 3
    assert table.schema.field("null_int").type == pa.int64()


@pytest.mark.asyncio
async def test_add_columns_async(mem_db_async: AsyncConnection):
    data = pa.table({"id": [0, 1]})
    table = await mem_db_async.create_table("my_table", data=data)
    add_columns_res = await table.add_columns({"new_col": "id + 2"})
    assert add_columns_res.version == 2
    data = await table.to_arrow()
    assert data.column_names == ["id", "new_col"]
    assert data["new_col"].to_pylist() == [2, 3]


@pytest.mark.asyncio
async def test_add_columns_with_schema(mem_db_async: AsyncConnection):
    data = pa.table({"id": [0, 1]})
    table = await mem_db_async.create_table("my_table", data=data)
    add_columns_res = await table.add_columns(
        [pa.field("x", pa.int64()), pa.field("vector", pa.list_(pa.float32(), 8))]
    )
    assert add_columns_res.version == 2

    assert await table.schema() == pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("x", pa.int64()),
            pa.field("vector", pa.list_(pa.float32(), 8)),
        ]
    )

    table = await mem_db_async.create_table("table2", data=data)
    add_columns_res = await table.add_columns(
        pa.schema(
            [pa.field("y", pa.int64()), pa.field("emb", pa.list_(pa.float32(), 8))]
        )
    )
    assert add_columns_res.version == 2
    assert await table.schema() == pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("y", pa.int64()),
            pa.field("emb", pa.list_(pa.float32(), 8)),
        ]
    )


@pytest.mark.parametrize("rename_key", ["rename", "name"])
def test_alter_columns(mem_db: DBConnection, rename_key):
    data = pa.table({"id": [0, 1]})
    table = mem_db.create_table("my_table", data=data)
    alter_columns_res = table.alter_columns({"path": "id", rename_key: "new_id"})
    assert alter_columns_res.version == 2
    assert table.to_arrow().column_names == ["new_id"]


INVALID_COLUMN_ALTERATIONS = [
    (({"path": "id"},), "One of rename, nullable or data_type"),
    (
        ({"path": "id", "nulable": False},),  # spellchecker:disable-line
        "Unknown column alteration key 'nulable'",  # spellchecker:disable-line
    ),
    (
        (
            {
                "path": "id",
                "rename": "new_id",
                "nulable": False,  # spellchecker:disable-line
            },
        ),
        "Unknown column alteration key 'nulable'",  # spellchecker:disable-line
    ),
    (
        ({"path": "id", "rename": "new_id"}, {"path": "id"}),
        "One of rename, nullable or data_type",
    ),
]


def test_alter_columns_nullable_false(mem_db: DBConnection):
    table = mem_db.create_table("my_table", data=pa.table({"id": [0, 1]}))
    result = table.alter_columns({"path": "id", "nullable": False})
    assert result.version == 2
    assert not table.schema.field("id").nullable


@pytest.mark.asyncio
async def test_alter_columns_accepts_explicit_none_optional_keys(
    mem_db: DBConnection, mem_db_async: AsyncConnection
):
    data = pa.table(
        {
            "a": pa.array([1, 2], type=pa.int32()),
            "b": pa.array([3, 4], type=pa.int32()),
            "c": pa.array([5, 6], type=pa.int32()),
        }
    )
    table = mem_db.create_table("alter_none_sync", data=data)
    table.alter_columns(
        {"path": "a", "rename": None, "data_type": None, "nullable": False},
        {"path": "b", "rename": None, "name": "b_renamed", "nullable": None},
    )
    table.alter_columns(
        {"path": "c", "rename": "c_renamed", "data_type": pa.int64(), "nullable": None}
    )
    assert not table.schema.field("a").nullable
    assert table.schema.field("b_renamed").type == pa.int32()
    assert table.schema.field("c_renamed").type == pa.int64()

    with pytest.raises(ValueError, match="One of rename, nullable or data_type"):
        table.alter_columns(
            {"path": "a", "rename": None, "nullable": None, "data_type": None}
        )

    async_table = await mem_db_async.create_table("alter_none_async", data=data)
    await async_table.alter_columns(
        {"path": "a", "rename": None, "data_type": None, "nullable": False},
        {"path": "b", "rename": None, "name": "b_renamed", "nullable": None},
    )
    schema = await async_table.schema()
    assert not schema.field("a").nullable
    assert schema.field("b_renamed").type == pa.int32()


@pytest.mark.parametrize("alterations, match", INVALID_COLUMN_ALTERATIONS)
def test_alter_columns_rejects_invalid(mem_db: DBConnection, alterations, match):
    table = mem_db.create_table("my_table", data=pa.table({"id": [0, 1]}))
    initial_version = table.version
    initial_schema = table.schema

    with pytest.raises(ValueError, match=match):
        table.alter_columns(*alterations)

    assert table.version == initial_version
    assert table.schema == initial_schema


@pytest.mark.asyncio
@pytest.mark.parametrize("alterations, match", INVALID_COLUMN_ALTERATIONS)
async def test_alter_columns_rejects_invalid_async(
    mem_db_async: AsyncConnection, alterations, match
):
    table = await mem_db_async.create_table("my_table", data=pa.table({"id": [0, 1]}))
    initial_version = await table.version()
    initial_schema = await table.schema()

    with pytest.raises(ValueError, match=match):
        await table.alter_columns(*alterations)

    assert await table.version() == initial_version
    assert await table.schema() == initial_schema


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("list_type", [pa.list_, pa.large_list])
@pytest.mark.parametrize(
    "value_type, values, inferred_type",
    [
        (pa.float64(), [1.25, 2.5], pa.float32()),
        (pa.int32(), [0, 255], pa.uint8()),
        (pa.int32(), [-1, 256], pa.float32()),
    ],
)
async def test_inferred_vector_field_metadata(
    tmp_db: DBConnection,
    tmp_db_async: AsyncConnection,
    asynchronous,
    list_type,
    value_type,
    values,
    inferred_type,
):
    metadata = {
        "lancedb:description": "Embedding values",
        "lancedb:tag:model": "test-model",
    }
    schema = pa.schema(
        [
            pa.field(
                "vector", list_type(value_type), nullable=False, metadata=metadata
            ),
            pa.field("text", pa.string(), metadata={"description": "Source text"}),
        ],
        metadata={"description": "Source dataset"},
    )
    rows = [{"vector": values, "text": "first"}, {"vector": values, "text": "second"}]
    data = pa.Table.from_pylist(rows, schema=schema)
    if asynchronous:
        await tmp_db_async.create_table("vector_metadata", data=data)
        table = await tmp_db_async.open_table("vector_metadata")
        actual_schema = await table.schema()
        actual_data = await table.to_arrow()
    else:
        tmp_db.create_table("vector_metadata", data=data)
        table = tmp_db.open_table("vector_metadata")
        actual_schema = table.schema
        actual_data = table.to_arrow()
    expected_schema = schema.set(
        0, schema.field("vector").with_type(pa.list_(inferred_type, 2))
    )
    assert actual_schema.equals(expected_schema, check_metadata=True)
    assert actual_data.to_pylist() == rows


@pytest.mark.parametrize("operation", ["create", "append"])
@pytest.mark.parametrize(
    "policy, expected",
    [
        ("fill", [[7, 2], None]),
        ("drop", [None]),
        ("null", [None, None]),
        ("error", None),
    ],
)
def test_bad_binary_vector_components(mem_db, operation, policy, expected):
    binary_type = pa.list_(pa.uint8(), 2)
    schema = pa.schema(
        {"id": pa.int64(), "vector": binary_type, "payload": binary_type}
    )
    rows = [
        {"id": 1, "vector": [None, 2], "payload": [None, 9]},
        {"id": 2, "vector": None, "payload": [None, 9]},
    ]
    data = pa.Table.from_pylist(rows, schema=schema)

    def write():
        if operation == "create":
            return mem_db.create_table(
                "binary", data=data, schema=schema, on_bad_vectors=policy, fill_value=7
            )
        table = mem_db.create_table("binary", schema=schema)
        table.add(data, on_bad_vectors=policy, fill_value=7)
        return table

    if policy == "error":
        with pytest.raises((ValueError, RuntimeError), match="NaNs or null values"):
            write()
    else:
        result = write().to_arrow().sort_by("id")
        assert result["vector"].to_pylist() == expected
        assert result["payload"].to_pylist() == [[None, 9]] * len(expected)


@pytest.mark.parametrize(
    "policy, expected",
    [("drop", [[3, 4]]), ("fill", [[7, 2], [3, 4]]), ("null", [None, [3, 4]])],
)
def test_inferred_binary_vector_handles_null_components(mem_db, policy, expected):
    table = mem_db.create_table(
        "inferred_binary",
        [{"id": 1, "vector": [None, 2]}, {"id": 2, "vector": [3, 4]}],
        on_bad_vectors=policy,
        fill_value=7,
    )
    assert table.schema.field("vector").type == pa.list_(pa.uint8(), 2)
    assert table.to_arrow().sort_by("id")["vector"].to_pylist() == expected


def test_update_field_metadata(mem_db: DBConnection):
    data = pa.table({"id": [0, 1], "category": ["a", "b"]})
    table = mem_db.create_table("my_table", data=data)

    res = table.update_field_metadata(
        {"path": "category", "metadata": {"unit": "label", "pii": "false"}}
    )
    assert res.version == 2
    # Arrow field metadata is bytes-keyed
    assert table.schema.field("category").metadata == {
        b"unit": b"label",
        b"pii": b"false",
    }

    # merge: add a key, delete one via None, keep the rest
    table.update_field_metadata(
        {"path": "category", "metadata": {"source": "import", "pii": None}}
    )
    assert table.schema.field("category").metadata == {
        b"unit": b"label",
        b"source": b"import",
    }

    # explicit replace=None behaves like omitted (merge mode)
    table.update_field_metadata(
        {"path": "category", "metadata": {"owner": "ml"}, "replace": None}
    )
    assert table.schema.field("category").metadata == {
        b"unit": b"label",
        b"source": b"import",
        b"owner": b"ml",
    }

    # unknown keys raise ValueError instead of silently committing a no-op
    version_before = table.version
    with pytest.raises(ValueError, match="Unknown field metadata update key 'meta'"):
        table.update_field_metadata({"path": "category", "meta": {"k": "v"}})
    with pytest.raises(
        ValueError, match="Unknown field metadata update key 'overwrite'"
    ):
        table.update_field_metadata({"path": "category", "overwrite": True})
    assert table.version == version_before

    # explicit metadata=None with replace=True clears field metadata
    table.update_field_metadata({"path": "category", "metadata": None, "replace": True})
    assert table.schema.field("category").metadata in (None, {})


@pytest.mark.asyncio
@pytest.mark.parametrize("rename_key", ["rename", "name"])
async def test_alter_columns_async(mem_db_async: AsyncConnection, rename_key):
    data = pa.table({"id": [0, 1]})
    table = await mem_db_async.create_table("my_table", data=data)
    alter_columns_res = await table.alter_columns({"path": "id", rename_key: "new_id"})
    assert alter_columns_res.version == 2
    assert (await table.to_arrow()).column_names == ["new_id"]
    alter_columns_res = await table.alter_columns(
        dict(path="new_id", data_type=pa.int16(), nullable=True)
    )
    assert alter_columns_res.version == 3
    data = await table.to_arrow()
    assert data.column(0).type == pa.int16()
    assert data.schema.field(0).nullable


def test_drop_columns(mem_db: DBConnection):
    data = pa.table({"id": [0, 1], "category": ["a", "b"]})
    table = mem_db.create_table("my_table", data=data)
    drop_columns_res = table.drop_columns(["category"])
    assert drop_columns_res.version == 2
    assert table.to_arrow().column_names == ["id"]


def test_drop_columns_from_generator(mem_db: DBConnection):
    data = pa.table({"id": [0, 1], "category": ["a", "b"], "value": [2, 3]})
    table = mem_db.create_table("my_table", data=data)

    table.drop_columns(column for column in ["category"])

    remaining = table.to_arrow()
    assert remaining.column_names == ["id", "value"]
    assert remaining.to_pylist() == [{"id": 0, "value": 2}, {"id": 1, "value": 3}]


def test_drop_columns_from_reentrant_generator():
    code = """
import lancedb
import pyarrow as pa

table = lancedb.connect("memory://").create_table(
    "t", pa.table({"id": [1], "tmp": [2]})
)

def columns():
    if not table.list_indices():
        yield "tmp"

table.drop_columns(columns())
assert table.to_arrow().column_names == ["id"]
"""
    subprocess.run([sys.executable, "-c", code], check=True, timeout=10)


@pytest.mark.asyncio
async def test_drop_columns_async(mem_db_async: AsyncConnection):
    data = pa.table({"id": [0, 1], "category": ["a", "b"]})
    table = await mem_db_async.create_table("my_table", data=data)
    drop_columns_res = await table.drop_columns(["category"])
    assert drop_columns_res.version == 2
    assert (await table.to_arrow()).column_names == ["id"]


@pytest.mark.asyncio
async def test_drop_columns_from_generator_async(mem_db_async: AsyncConnection):
    data = pa.table({"id": [0, 1], "category": ["a", "b"], "value": [2, 3]})
    table = await mem_db_async.create_table("my_table", data=data)

    await table.drop_columns(column for column in ["category"])

    remaining = await table.to_arrow()
    assert remaining.column_names == ["id", "value"]
    assert remaining.to_pylist() == [{"id": 0, "value": 2}, {"id": 1, "value": 3}]


@pytest.mark.asyncio
async def test_time_travel(mem_db_async: AsyncConnection):
    # Setup
    table = await mem_db_async.create_table("some_table", data=[{"id": 0}])
    version = await table.version()
    await table.add([{"id": 1}])
    assert await table.count_rows() == 2
    # Make sure we can rewind
    await table.checkout(version)
    assert await table.count_rows() == 1
    # Can't add data in time travel mode
    with pytest.raises(
        ValueError,
        match="table cannot be modified when a specific version is checked out",
    ):
        await table.add([{"id": 2}])
    # Can go back to normal mode
    await table.checkout_latest()
    assert await table.count_rows() == 2
    # Should be able to add data again
    await table.add([{"id": 3}])
    assert await table.count_rows() == 3
    # Now checkout and restore
    await table.checkout(version)
    await table.restore()
    assert await table.count_rows() == 1
    # Should be able to add data
    await table.add([{"id": 4}])
    assert await table.count_rows() == 2
    # Can't use restore if not checked out
    with pytest.raises(ValueError, match="checkout before running restore"):
        await table.restore()


def test_sync_optimize(mem_db: DBConnection):
    table = mem_db.create_table(
        "test",
        data=[
            {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
            {"vector": [5.9, 26.5], "item": "bar", "price": 20.0},
        ],
    )

    table.create_scalar_index("price", index_type="BTREE")
    stats = table.index_stats("price_idx")
    assert stats["num_indexed_rows"] == 2

    table.add([{"vector": [2.0, 2.0], "item": "baz", "price": 30.0}])
    assert table.count_rows() == 3
    opt_stats = table.optimize()
    assert opt_stats is not None
    assert opt_stats.compaction is not None
    assert opt_stats.prune is not None
    stats = table.index_stats("price_idx")
    assert stats["num_indexed_rows"] == 3


@pytest.mark.asyncio
async def test_sync_optimize_in_async(mem_db: DBConnection):
    table = mem_db.create_table(
        "test",
        data=[
            {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
            {"vector": [5.9, 26.5], "item": "bar", "price": 20.0},
        ],
    )

    table.create_scalar_index("price", index_type="BTREE")
    stats = table.index_stats("price_idx")
    assert stats["num_indexed_rows"] == 2

    table.add([{"vector": [2.0, 2.0], "item": "baz", "price": 30.0}])
    assert table.count_rows() == 3
    opt_stats = table.optimize()
    assert opt_stats is not None
    assert opt_stats.compaction is not None
    assert opt_stats.prune is not None


def test_optimize_stats_classes_are_importable():
    from lancedb._lancedb import CompactionStats, OptimizeStats, RemovalStats

    assert all(
        isinstance(cls, type) for cls in (CompactionStats, RemovalStats, OptimizeStats)
    )


@pytest.mark.asyncio
async def test_optimize(mem_db_async: AsyncConnection):
    table = await mem_db_async.create_table(
        "test",
        data=[{"x": [1]}],
    )
    await table.add(
        data=[
            {"x": [2]},
        ],
    )
    stats = await table.optimize()
    expected = (
        "OptimizeStats(compaction=CompactionStats { fragments_removed: 2, "
        "fragments_added: 1, files_removed: 2, files_added: 1 }, "
        "prune=RemovalStats { bytes_removed: 0, old_versions_removed: 0 })"
    )
    assert str(stats) == expected
    assert stats.compaction.files_removed == 2
    assert stats.compaction.files_added == 1
    assert stats.compaction.fragments_added == 1
    assert stats.compaction.fragments_removed == 2
    assert stats.prune.bytes_removed == 0
    assert stats.prune.old_versions_removed == 0

    with pytest.warns(UserWarning, match="concurrent"):
        stats = await table.optimize(cleanup_older_than=timedelta(seconds=0))
    assert stats.prune.bytes_removed > 0
    assert stats.prune.old_versions_removed == 3

    assert await table.query().to_arrow() == pa.table({"x": [[1], [2]]})


@pytest.mark.asyncio
async def test_optimize_compaction_options(mem_db_async: AsyncConnection):
    table = await mem_db_async.create_table("test", data=[{"x": 1}])
    await table.add([{"x": 2}])

    stats = await table.optimize(
        compaction_options={
            "target_rows_per_fragment": 1,
            "batch_size": 1,
            "num_threads": 1,
        }
    )
    assert stats.compaction.fragments_removed == 0
    assert stats.compaction.fragments_added == 0

    stats = await table.optimize(compaction_options={"target_rows_per_fragment": 3})
    assert stats.compaction.fragments_removed == 2
    assert stats.compaction.fragments_added == 1

    with pytest.raises(ValueError, match="Invalid compaction option: unknown"):
        await table.optimize(compaction_options={"unknown": 1})


def test_optimize_compaction_options_sync(mem_db: DBConnection):
    table = mem_db.create_table("test", data=[{"x": 1}])
    with pytest.raises(ValueError, match="target_rows_per_fragment must be between"):
        table.optimize(compaction_options={"target_rows_per_fragment": 0})


def _make_fri_test_rows(start: int, count: int) -> pa.Table:
    return pa.table(
        {
            "id": pa.array(list(range(start, start + count)), pa.int32()),
            "text": pa.array(
                [f"doc tok{i} shared" for i in range(start, start + count)],
                pa.string(),
            ),
        }
    )


def _create_fri_btree_fts_table(tmp_path, name: str):
    db = lancedb.connect(
        tmp_path,
        storage_options={"new_table_enable_stable_row_ids": "true"},
    )
    tbl = db.create_table(name, _make_fri_test_rows(0, 60))
    tbl.add(_make_fri_test_rows(60, 60))
    tbl.create_index("id", config=BTree())
    tbl.create_index("text", config=FTS())
    return tbl


def _run_repeated_deferred_optimize_rounds(tbl, *, rounds: int = 3, after_round=None):
    for round_idx in range(rounds):
        base = 5000 + round_idx * 200
        tbl.add(_make_fri_test_rows(base, 40))
        tbl.add(_make_fri_test_rows(base + 40, 40))
        stats = tbl.optimize(
            compaction_options={
                "target_rows_per_fragment": 1000,
                "defer_index_remap": True,
            }
        )
        assert stats.compaction.fragments_removed > 0
        if after_round is not None:
            after_round(tbl)


def test_optimize_recovers_after_deferred_compaction(tmp_path):
    """Regression test for OSS-4019 / lancedb#6760 (p6.py and p5.py, pure lancedb)."""
    # p6.py: deferred compaction -> appends -> optimize_indices() -> default optimize()
    t = _create_fri_btree_fts_table(tmp_path, "p6")

    deferred = t.optimize(
        compaction_options={
            "target_rows_per_fragment": 1000,
            "defer_index_remap": True,
        }
    )
    assert deferred.compaction.fragments_removed > 0

    for s in range(3):
        t.add(_make_fri_test_rows(2000 + s * 50, 50))
    t.optimize_indices()

    eager = t.optimize()
    assert eager.compaction.fragments_removed > 0
    assert t.count_rows("id = 2010") == 1
    fts_ids = t.search("tok100", query_type="fts").limit(3).to_arrow()["id"].to_pylist()
    assert fts_ids == [100]

    # p5.py: repeated deferred optimize() keeps FRI drained so eager optimize() works
    _run_repeated_deferred_optimize_rounds(t)

    t.delete("id < 30")
    t.add(_make_fri_test_rows(7000, 40))
    final_eager = t.optimize()
    assert final_eager.compaction.fragments_removed > 0
    assert t.count_rows("id = 75") == 1
    assert t.count_rows("id = 10") == 0


def test_optimize_drains_frag_reuse_index(tmp_path):
    """Verify exact __lance_frag_reuse version count drains to 0 (requires pylance)."""
    pytest.importorskip("lance")

    def fri_versions(tbl) -> int:
        fri_stats = tbl.to_lance().stats.index_stats("__lance_frag_reuse")
        if fri_stats is None:
            return 0
        return fri_stats.get("num_versions", 0)

    def assert_fri_drained(tbl) -> None:
        assert fri_versions(tbl) == 0

    # Direct recovery from an undrained FRI created via raw Lance deferred compaction:
    t_direct = _create_fri_btree_fts_table(tmp_path, "direct_zero_new_rows")
    t_direct.to_lance().optimize.compact_files(
        target_rows_per_fragment=1000,
        defer_index_remap=True,
    )
    t_direct.checkout_latest()
    assert fri_versions(t_direct) > 0
    # Delete 30/120 rows (25% > 10% threshold) so eager compaction has real
    # deletion-materialization work with zero new rows appended.
    t_direct.delete("id < 30")
    direct = t_direct.optimize()
    assert direct.compaction.fragments_removed > 0
    assert_fri_drained(t_direct)
    assert t_direct.count_rows("id = 75") == 1
    assert t_direct.count_rows("id = 10") == 0
    direct_fts_ids = (
        t_direct.search("tok75", query_type="fts").limit(3).to_arrow()["id"].to_pylist()
    )
    assert direct_fts_ids == [75]

    # p5.py: repeated deferred optimize() must keep FRI drained (not grow 1->2->3)
    _run_repeated_deferred_optimize_rounds(t_direct, after_round=assert_fri_drained)


@pytest.mark.parametrize("option", ["max_source_rows", "max_source_bytes"])
@pytest.mark.asyncio
async def test_optimize_compaction_source_limits(
    mem_db_async: AsyncConnection, option: str
):
    table = await mem_db_async.create_table("test", data=[{"x": 1}])
    await table.add([{"x": 2}])

    stats = await table.optimize(
        compaction_options={
            "target_rows_per_fragment": 3,
            option: 1,
        }
    )
    assert stats.compaction.fragments_removed == 0
    assert stats.compaction.fragments_added == 0


@pytest.mark.asyncio
async def test_optimize_compaction_data_storage_version(
    mem_db_async: AsyncConnection,
):
    table = await mem_db_async.create_table("test", data=[{"x": 1}])
    await table.add([{"x": 2}])

    stats = await table.optimize(
        compaction_options={
            "target_rows_per_fragment": 3,
            "data_storage_version": "2.2",
        }
    )
    assert stats.compaction.fragments_removed == 2
    assert stats.compaction.fragments_added == 1

    table = await mem_db_async.create_table("cross_family", data=[{"x": 1}])
    await table.add([{"x": 2}])
    with pytest.raises(ValueError, match="V1 and V2 storage versions cannot be mixed"):
        await table.optimize(
            compaction_options={
                "target_rows_per_fragment": 3,
                "data_storage_version": "legacy",
            }
        )


@pytest.mark.asyncio
async def test_optimize_compaction_excluded_fragments(mem_db_async: AsyncConnection):
    table = await mem_db_async.create_table("test", data=[{"x": 1}])
    await table.add([{"x": 2}])

    stats = await table.optimize(
        compaction_options={
            "target_rows_per_fragment": 3,
            "excluded_fragment_ids": [0],
        }
    )
    assert stats.compaction.fragments_removed == 0
    assert stats.compaction.fragments_added == 0

    stats = await table.optimize(compaction_options={"target_rows_per_fragment": 3})
    assert stats.compaction.fragments_removed == 2
    assert stats.compaction.fragments_added == 1


@pytest.mark.parametrize(
    ("option", "value", "message"),
    [
        ("target_rows_per_fragment", 0, "must be between 1 and 4294967295"),
        ("max_rows_per_group", 0, "must be between 1 and 4294967295"),
        ("batch_size", 0, "must be between 1 and 4294967295"),
        ("num_threads", 0, "must be greater than 0"),
        ("target_rows_per_fragment", 2**32, "must be between 1 and 4294967295"),
        ("max_rows_per_group", 2**32, "must be between 1 and 4294967295"),
        ("batch_size", 2**32, "must be between 1 and 4294967295"),
        ("io_buffer_size", 2**63, "must be at most 9223372036854775807"),
        ("max_source_rows", 0, "must be greater than 0"),
        ("max_source_bytes", 0, "must be greater than 0"),
        ("data_storage_version", "invalid", "Unknown Lance storage version: invalid"),
        (
            "excluded_fragment_ids",
            [-1],
            "must contain values between 0 and 4294967295",
        ),
        (
            "excluded_fragment_ids",
            [2**32],
            "must contain values between 0 and 4294967295",
        ),
    ],
)
@pytest.mark.asyncio
async def test_optimize_compaction_options_validation(
    mem_db_async: AsyncConnection, option: str, value: Any, message: str
):
    table = await mem_db_async.create_table("test", data=[{"x": 1}])
    with pytest.raises(ValueError, match=message):
        await table.optimize(compaction_options={option: value})


@pytest.mark.asyncio
async def test_optimize_delete_unverified(tmp_db_async: AsyncConnection, tmp_path):
    table = await tmp_db_async.create_table(
        "test",
        data=[{"x": [1]}],
    )
    await table.add(
        data=[
            {"x": [2]},
        ],
    )
    version = await table.version()
    assert version == 2

    # By removing a manifest file, we make the data files we just inserted unverified
    version_name = 18446744073709551615 - (version - 1)
    path = tmp_path / "test.lance" / "_versions" / f"{version_name:020}.manifest"
    os.remove(path)

    stats = await table.optimize(delete_unverified=False)
    assert stats.prune.old_versions_removed == 0
    with pytest.warns(UserWarning, match="concurrent"):
        stats = await table.optimize(
            cleanup_older_than=timedelta(seconds=0), delete_unverified=True
        )
    assert stats.prune.old_versions_removed == 2


@pytest.mark.asyncio
async def test_optimize_warns_on_zero_cleanup(mem_db_async: AsyncConnection):
    table = await mem_db_async.create_table("test", data=[{"x": [1]}])
    with pytest.warns(UserWarning, match="concurrent"):
        await table.optimize(cleanup_older_than=timedelta(0))

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        await table.optimize(cleanup_older_than=timedelta(days=1))
        await table.optimize()


def test_optimize_warns_on_zero_cleanup_sync(mem_db: DBConnection):
    table = mem_db.create_table("test", data=[{"x": [1]}])
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("default")
        table.optimize(cleanup_older_than=timedelta(0))
        table.optimize(cleanup_older_than=timedelta(0))
    assert [w.filename for w in seen] == [__file__, __file__]
    assert all("concurrent" in str(w.message) for w in seen)


@pytest.mark.asyncio
async def test_optimize_rejects_negative_cleanup_older_than(
    mem_db: DBConnection, mem_db_async: AsyncConnection
):
    sync_table = mem_db.create_table("test_neg_sync", data=[{"x": [1]}])
    async_table = await mem_db_async.create_table("test_neg_async", data=[{"x": [1]}])

    for bad in (timedelta(microseconds=-1), timedelta(days=-1)):
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            with pytest.raises(ValueError, match="non-negative"):
                sync_table.optimize(cleanup_older_than=bad)
            with pytest.raises(ValueError, match="non-negative"):
                await async_table.optimize(cleanup_older_than=bad)


@pytest.mark.asyncio
async def test_optimize_submillisecond_cleanup_older_than_rounds_up(
    mem_db: DBConnection, mem_db_async: AsyncConnection
):
    from lancedb.table import _optimize_cleanup_since_ms

    assert _optimize_cleanup_since_ms(timedelta(microseconds=1), False) == 1
    assert _optimize_cleanup_since_ms(timedelta(microseconds=400), False) == 1
    assert _optimize_cleanup_since_ms(timedelta(microseconds=500), False) == 1
    assert _optimize_cleanup_since_ms(timedelta(milliseconds=1), False) == 1
    assert _optimize_cleanup_since_ms(timedelta(microseconds=1001), False) == 2

    sync_table = mem_db.create_table("test_subms_sync", data=[{"x": [1]}])
    async_table = await mem_db_async.create_table("test_subms_async", data=[{"x": [1]}])

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        sync_table.optimize(cleanup_older_than=timedelta(microseconds=400))
        await async_table.optimize(cleanup_older_than=timedelta(microseconds=500))


@pytest.mark.asyncio
async def test_optimize_rejects_out_of_range_cleanup_since_ms(
    mem_db_async: AsyncConnection,
):
    table = await mem_db_async.create_table("test_oor_ms", data=[{"x": [1]}])
    with pytest.raises(
        ValueError,
        match=r"cleanup_since_ms must be between 0 and 9223372036854775807",
    ):
        await table._inner.optimize(cleanup_since_ms=2**63)


def test_optimize_selected_indices(tmp_db: DBConnection):
    table = tmp_db.create_table("test", data=[{"id": 1, "category": 10}])
    table.create_index("id", config=BTree())
    table.create_index("category", config=BTree())
    prior_version = table.version
    table.add([{"id": 2, "category": 20}])
    assert table.index_stats("id_idx").num_unindexed_rows == 1
    untouched_stats = table.index_stats("category_idx")
    assert untouched_stats.num_unindexed_rows == 1

    table.optimize_indices(index_names=["id_idx"], max_rows_per_task=5)

    assert table.index_stats("id_idx").num_indexed_rows == 2
    assert table.index_stats("id_idx").num_unindexed_rows == 0
    assert table.index_stats("category_idx") == untouched_stats
    assert table.stats()["fragment_stats"]["num_fragments"] == 2
    prior = tmp_db.open_table("test")
    prior.checkout(prior_version)
    assert prior.to_arrow().to_pylist() == [{"id": 1, "category": 10}]


def test_optimize_retains_tagged_versions(tmp_db: DBConnection):
    # A tagged version older than the cleanup cutoff must be retained, not make
    # optimize() fail part-way (after compaction, before the index step).
    table = tmp_db.create_table(
        "test", data=pa.table({"id": list(range(100)), "text": ["a"] * 100})
    )
    table.create_index("id", config=BTree())
    table.tags.create("release-1", table.version)
    tagged_version = table.version
    for i in range(3):
        table.add(pa.table({"id": [1000 + i], "text": ["new"]}))
    assert table.stats()["fragment_stats"]["num_fragments"] == 4
    assert table.index_stats("id_idx").num_unindexed_rows == 3
    sleep(1.1)

    table.optimize(cleanup_older_than=timedelta(seconds=1))

    # The index step ran after the prune step
    assert table.index_stats("id_idx").num_unindexed_rows == 0
    # It stays optimizable
    table.optimize(cleanup_older_than=timedelta(seconds=1))
    assert table.stats()["fragment_stats"]["num_fragments"] == 1

    # Untagged old versions were pruned, the tagged one was retained
    versions = [v["version"] for v in table.list_versions()]
    assert tagged_version in versions
    for added in range(tagged_version + 1, tagged_version + 4):
        assert added not in versions
    assert len(table) == 103

    table.checkout("release-1")
    assert len(table) == 100
    assert table.to_arrow().num_rows == 100


@pytest.mark.asyncio
async def test_optimize_retains_tagged_versions_async(tmp_db_async: AsyncConnection):
    table = await tmp_db_async.create_table("test", data=[{"x": [1]}])
    await table.tags.create("keep", await table.version())
    await table.add(data=[{"x": [2]}])
    await table.add(data=[{"x": [3]}])
    sleep(1.1)

    stats = await table.optimize(cleanup_older_than=timedelta(seconds=1))
    assert stats.prune.old_versions_removed >= 1

    await table.checkout("keep")
    assert await table.count_rows() == 1
    assert await table.query().to_arrow() == pa.table({"x": [[1]]})


def test_replace_field_metadata(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("my_table", data=[{"x": 0}])
    table.replace_field_metadata("x", {"foo": "bar"})
    schema = table.schema
    field = schema[0].metadata
    assert field == {b"foo": b"bar"}


def test_stats(mem_db: DBConnection):
    table = mem_db.create_table(
        "my_table",
        data=[{"text": "foo", "id": 0}, {"text": "bar", "id": 1}],
    )
    table.add([{"text": "baz", "id": 1}])
    assert len(table) == 3
    stats = table.stats()
    print(f"{stats=}")
    assert stats == {
        # Full on-disk size of the data files, footer and metadata included:
        # 637 bytes for the two-row fragment plus 415 for the one-row fragment.
        "total_bytes": 1052,
        "num_rows": 3,
        "num_deleted_rows": 0,
        "num_indices": 0,
        "fragment_stats": {
            "num_fragments": 2,
            "num_small_fragments": 2,
            "lengths": {
                "min": 1,
                "max": 2,
                "mean": 1,
                "p25": 1,
                "p50": 2,
                "p75": 2,
                "p99": 2,
            },
        },
    }

    # Both rows with id = 1 are deleted, but that empties the second fragment,
    # which is dropped outright rather than kept with a deletion file, so only
    # the row marked in the surviving fragment is counted.
    table.delete("id = 1")
    # Index files count toward total_bytes too (only deletion files and
    # manifests are excluded).
    table.create_index("id", config=BTree())
    stats_with_index = table.stats()
    assert stats_with_index["num_indices"] == 1
    assert stats_with_index["total_bytes"] > stats["total_bytes"]
    assert stats_with_index["num_rows"] == 1
    assert stats_with_index["num_deleted_rows"] == 1
    assert stats_with_index["fragment_stats"]["num_fragments"] == 1


@pytest.mark.parametrize("iterable_type", [iter, tuple])
@pytest.mark.parametrize("empty", [False, True])
@pytest.mark.parametrize("with_schema", [False, True])
def test_create_table_recordbatch_iterable(
    mem_db: DBConnection, iterable_type, empty, with_schema
):
    schema = pa.schema([pa.field("id", pa.int64())])
    batches = [] if empty else [pa.RecordBatch.from_pydict({"id": [1]}, schema)]
    data = iterable_type(batches)
    if empty and not with_schema:
        with pytest.raises(ValueError, match="empty iterable without a schema"):
            mem_db.create_table("test", data=data)
        return

    table = mem_db.create_table(
        "test", data=data, schema=schema if with_schema else None
    )
    assert table.schema == schema
    assert table.to_arrow().to_pylist() == ([] if empty else [{"id": 1}])


@pytest.mark.asyncio
@pytest.mark.parametrize("iterable_type", [iter, tuple])
@pytest.mark.parametrize("empty", [False, True])
@pytest.mark.parametrize("with_schema", [False, True])
async def test_create_table_recordbatch_iterable_async(
    mem_db_async: AsyncConnection, iterable_type, empty, with_schema
):
    schema = pa.schema([pa.field("id", pa.int64())])
    batches = [] if empty else [pa.RecordBatch.from_pydict({"id": [1]}, schema)]
    data = iterable_type(batches)
    if empty and not with_schema:
        with pytest.raises(ValueError, match="empty iterable without a schema"):
            await mem_db_async.create_table("test", data=data)
        return

    table = await mem_db_async.create_table(
        "test", data=data, schema=schema if with_schema else None
    )
    assert await table.schema() == schema
    assert (await table.to_arrow()).to_pylist() == ([] if empty else [{"id": 1}])


@pytest.mark.parametrize("iterable_type", [iter, tuple])
@pytest.mark.parametrize("on_bad_vectors", ["error", "drop", "fill", "null"])
def test_add_empty_recordbatch_iterable(
    mem_db: DBConnection, iterable_type, on_bad_vectors
):
    table = mem_db.create_table("test", [{"id": 1}])
    table.add(iterable_type([]), on_bad_vectors=on_bad_vectors)
    assert table.to_arrow().to_pylist() == [{"id": 1}]


@pytest.mark.asyncio
@pytest.mark.parametrize("iterable_type", [iter, tuple])
@pytest.mark.parametrize("on_bad_vectors", ["error", "drop", "fill", "null"])
async def test_add_empty_recordbatch_iterable_async(
    mem_db_async: AsyncConnection, iterable_type, on_bad_vectors
):
    table = await mem_db_async.create_table("test", [{"id": 1}])
    await table.add(iterable_type([]), on_bad_vectors=on_bad_vectors)
    assert (await table.to_arrow()).to_pylist() == [{"id": 1}]


@pytest.mark.parametrize("on_bad_vectors", ["error", "fill"])
def test_append_iterator_with_empty_row_batches(mem_db, on_bad_vectors):
    table = mem_db.create_table("empty_batches", data=[{"id": 0}])

    table.add(
        iter([[], [{"id": 1}], [], [{"id": 2}], []]), on_bad_vectors=on_bad_vectors
    )
    table.add(iter([[], []]), on_bad_vectors=on_bad_vectors)

    assert sorted(table.to_arrow()["id"].to_pylist()) == [0, 1, 2]


@pytest.mark.parametrize("overwrite", [False, True])
@pytest.mark.parametrize(
    "batches",
    [
        [[], [{"id": 1}], [{"id": 2}]],
        [[{"id": 1}], [], [{"id": 2}], []],
    ],
    ids=["first", "later"],
)
def test_create_table_iterator_with_empty_row_batches(mem_db, batches, overwrite):
    if overwrite:
        table = mem_db.create_table("empty_batches", data=[{"id": 0}])
        table.add(iter(batches), mode="overwrite")
    else:
        table = mem_db.create_table("empty_batches", data=iter(batches))

    assert table.schema == pa.schema([("id", pa.int64())])
    assert table.to_arrow()["id"].to_pylist() == [1, 2]


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
def test_overwrite_looks_past_empty_row_batches_for_types(mem_db):
    schema = pa.schema([("j", pa.json_())])
    table = mem_db.create_table("empty_batches", schema=schema)

    table.add(iter([[{"j": None}], [], [{"j": {"a": 1}}]]), mode="overwrite")

    assert table.to_arrow()["j"].to_pylist() == [None, '{"a":1}']


@pytest.mark.asyncio
async def test_create_table_iterator_with_empty_row_batches_async(mem_db_async):
    table = await mem_db_async.create_table(
        "empty_batches", data=iter([[], [{"id": 1}], [], [{"id": 2}]])
    )
    assert (await table.to_arrow())["id"].to_pylist() == [1, 2]

    # Without any rows there are still no types to use.
    with pytest.raises(ValueError, match="empty iterable without a schema"):
        await mem_db_async.create_table("no_rows", data=iter([[], []]))


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
@pytest.mark.parametrize("on_bad_vectors", ["error", "fill"])
def test_append_reusable_row_batches_preserves_json_and_map(mem_db, on_bad_vectors):
    schema = pa.schema([("j", pa.json_()), ("m", pa.map_(pa.string(), pa.int64()))])
    table = mem_db.create_table("typed_batches", schema=schema)
    batches = ([{"j": {"a": 1}, "m": {"x": 2}}], [{"j": {"b": 3}, "m": {"y": 4}}])

    table.add(batches, on_bad_vectors=on_bad_vectors)

    assert table.to_arrow().to_pylist() == [
        {"j": '{"a":1}', "m": [("x", 2)]},
        {"j": '{"b":3}', "m": [("y", 4)]},
    ]


@pytest.mark.parametrize("empty", [list, lambda: iter([]), lambda: iter([[]])])
@pytest.mark.parametrize("with_blob", [False, True])
def test_write_no_rows_with_nested_extension_column(
    mem_db: DBConnection, empty, with_blob
):
    tensor = pa.fixed_shape_tensor(pa.float32(), [2])
    schema = pa.schema([("id", pa.int64()), ("value", pa.struct([("t", tensor)]))])
    if with_blob:
        schema = schema.append(lancedb.blob("image"))

    table = mem_db.create_table("t", empty(), schema=schema)
    table.add(empty())
    table.merge_insert("id").when_not_matched_insert_all().execute(empty())

    assert table.count_rows() == 0
    assert table.schema == schema


def test_create_table_empty_list_with_schema(mem_db: DBConnection):
    """Test creating table with empty list data and schema

    Regression test for IndexError: list index out of range
    when calling create_table(name, data=[], schema=schema)
    """
    schema = pa.schema(
        [pa.field("vector", pa.list_(pa.float32(), 2)), pa.field("id", pa.int64())]
    )
    table = mem_db.create_table("test_empty_list", data=[], schema=schema)
    assert table.count_rows() == 0
    assert table.schema == schema


def test_add_empty_list_uses_table_schema(mem_db: DBConnection):
    schema = pa.schema(
        [pa.field("vector", pa.list_(pa.float32(), 2)), pa.field("id", pa.int64())]
    )
    table = mem_db.create_table("test_add_empty_list", schema=schema)
    table.add([{"vector": [1.0, 2.0], "id": 1}])

    table.add([])
    assert table.count_rows() == 1

    table.add([], mode="overwrite")
    assert table.count_rows() == 0
    assert table.schema == schema


@pytest.mark.parametrize(
    "make_data",
    [tuple, lambda: iter([]), lambda: (row for row in []), lambda: iter([[], []])],
    ids=["tuple", "iterator", "generator", "empty-batches"],
)
def test_overwrite_with_empty_iterable_uses_table_schema(mem_db, make_data):
    schema = pa.schema(
        [pa.field("vector", pa.list_(pa.float32(), 2)), pa.field("id", pa.int64())]
    )
    table = mem_db.create_table("test_overwrite_empty", schema=schema)
    table.add([{"vector": [1.0, 2.0], "id": 1}])

    table.add(make_data(), mode="overwrite")

    assert table.count_rows() == 0
    assert table.schema == schema


@pytest.mark.asyncio
async def test_add_empty_list_async(mem_db_async: AsyncConnection):
    schema = pa.schema([pa.field("id", pa.int64())])
    table = await mem_db_async.create_table("test_add_empty_list", schema=schema)
    await table.add([{"id": 1}])

    await table.add([])
    assert await table.count_rows() == 1


def test_create_table_empty_list_no_schema_error(mem_db: DBConnection):
    """Test that creating table with empty list and no schema raises error"""
    with pytest.raises(
        ValueError, match="Cannot create table from empty list without a schema"
    ):
        mem_db.create_table("test_empty_no_schema", data=[])


def test_create_table_without_data_with_vector_schema(tmp_path):
    """Test exact scenario from issue #1968.

    Regression test for issue #1968:
    https://github.com/lancedb/lancedb/issues/1968
    """
    db = lancedb.connect(tmp_path)

    class MySchema(LanceModel):
        text: str
        embedding: Vector(16)

    table = db.create_table("test", schema=MySchema)
    assert table.count_rows() == 0
    assert table.schema == MySchema.to_arrow_schema()

    table.add(
        [{"text": "bar", "embedding": [0.1] * 16}],
        on_bad_vectors="drop",
    )
    assert table.count_rows() == 1


def test_table_uri(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("my_table", data=[{"x": 0}])
    assert table.uri == str(tmp_path / "my_table.lance")


@pytest.mark.skipif(os.name == "nt", reason="Windows disallows ? in file names")
def test_to_lance_literal_question_mark(tmp_path):
    pytest.importorskip("lance")
    db = lancedb.connect(tmp_path / "data?local")
    table = db.create_table("items", data=[{"x": 1}])
    assert table.to_lance().to_table().to_pylist() == [{"x": 1}]


def test_sanitize_data_metadata_not_stripped():
    """Regression test: dict.update() returns None, so assigning its result
    would silently replace metadata with None, causing with_metadata(None)
    to strip all schema metadata from the target schema."""
    from lancedb.table import _sanitize_data

    schema = pa.schema(
        [pa.field("x", pa.int64())],
        metadata={b"existing_key": b"existing_value"},
    )
    batch = pa.record_batch([pa.array([1, 2, 3])], schema=schema)

    # Use a different field type so the reader and target schemas differ,
    # forcing _cast_to_target_schema to rebuild the schema with the
    # target's metadata (instead of taking the fast-path).
    target_schema = pa.schema(
        [pa.field("x", pa.int32())],
        metadata={b"existing_key": b"existing_value"},
    )

    reader = pa.RecordBatchReader.from_batches(schema, [batch])
    metadata = {b"new_key": b"new_value"}
    result = _sanitize_data(reader, target_schema=target_schema, metadata=metadata)

    result_schema = result.schema
    assert result_schema.metadata is not None
    assert result_schema.metadata[b"existing_key"] == b"existing_value"
    assert result_schema.metadata[b"new_key"] == b"new_value"


@pytest.mark.asyncio
async def test_async_search_runs_embedding_on_dedicated_executor(
    mem_db_async: AsyncConnection,
):
    # Regression test for #3310: AsyncTable.search() must run the (potentially
    # blocking) query-embedding call on the dedicated embedding executor, not
    # asyncio's default executor -- which is shared with other blocking I/O and
    # can be starved by a slow embedding call under concurrent load.
    func = MockTextEmbeddingFunction.create()

    class Schema(LanceModel):
        text: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    table = await mem_db_async.create_table("embed_executor", schema=Schema)
    await table.add([{"text": "hello world"}])

    captured_threads: List[str] = []
    original = MockTextEmbeddingFunction.generate_embeddings

    def record_thread(self, texts):
        captured_threads.append(threading.current_thread().name)
        return original(self, texts)

    # Patch only around the search so we capture the query-embedding call, not
    # the add-time source-embedding call.
    with patch.object(MockTextEmbeddingFunction, "generate_embeddings", record_thread):
        await (await table.search("a query string")).limit(1).to_list()

    assert captured_threads, "search did not invoke the embedding function"
    assert all(name.startswith("lancedb-embedding") for name in captured_threads), (
        f"embedding ran off the dedicated executor: {captured_threads}"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("query_type", ["auto", "vector"])
async def test_async_search_parses_embedding_functions_off_loop(
    mem_db_async: AsyncConnection,
    monkeypatch: pytest.MonkeyPatch,
    query_type: str,
):
    from lancedb.embeddings import TextEmbeddingFunction
    from lancedb.embeddings import registry as registry_module

    registry = EmbeddingFunctionRegistry.get_instance()
    monkeypatch.setattr(registry, "_functions", dict(registry._functions))
    monkeypatch.setattr(registry, "_trusted_configs", set(registry._trusted_configs))
    monkeypatch.setattr(
        registry_module, "_inspectors", dict(registry_module._inspectors)
    )

    init_threads: List[tuple[int, str]] = []
    fail_init = False

    @registry.register("recording-async-search-init")
    class RecordingEmbeddingFunction(TextEmbeddingFunction):
        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            init_threads.append(
                (threading.get_ident(), threading.current_thread().name)
            )
            if fail_init:
                raise RuntimeError("boom during embedding init")

        def generate_embeddings(self, texts):
            return [[0.5, 0.5] for _ in texts]

        def ndims(self):
            return 2

    func = RecordingEmbeddingFunction.create()

    class Schema(LanceModel):
        text: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    table_name = f"embed_parse_executor_{query_type}"
    table = await mem_db_async.create_table(table_name, schema=Schema)
    await table.add([{"text": "hello world"}])

    inspection = await mem_db_async.open_table(table_name)
    init_threads.clear()
    functions = await inspection.embedding_functions()
    assert functions["vector"].source_column == "text"
    assert init_threads and init_threads[0][0] != threading.get_ident()

    # Open a fresh table handle so search() restores the embedding function
    # instead of reusing the instance already cached by table.add().
    reopened = await mem_db_async.open_table(table_name)
    init_threads.clear()
    loop_ident = threading.get_ident()

    rows = (
        await (await reopened.search("a query string", query_type=query_type))
        .limit(1)
        .to_list()
    )
    assert len(rows) == 1
    assert rows[0]["text"] == "hello world"
    assert len(init_threads) == 1
    ident, name = init_threads[0]
    assert ident != loop_ident
    assert name.startswith("lancedb-embedding")

    # A second search on the same handle reuses the cached function.
    init_threads.clear()
    rows = (
        await (await reopened.search("a query string", query_type=query_type))
        .limit(1)
        .to_list()
    )
    assert len(rows) == 1
    assert init_threads == []

    # Open another fresh handle to verify restoration failures propagate off-loop.
    failing = await mem_db_async.open_table(table_name)
    init_threads.clear()
    fail_init = True
    with pytest.raises(RuntimeError, match="boom during embedding init"):
        await failing.search("a query string", query_type=query_type)
    assert len(init_threads) == 1
    assert init_threads[0][0] != loop_ident
    assert init_threads[0][1].startswith("lancedb-embedding")


@pytest.mark.asyncio
async def test_async_search_and_embedding_functions_skip_executor_without_embeddings(
    tmp_path,
):
    from lancedb import background_loop

    db = None
    try:
        background_loop.reset_background_loop()
        db = await lancedb.connect_async(tmp_path)
        tbl = await db.create_table(
            "no_emb",
            pa.table(
                {
                    "id": [1],
                    "text": ["hello"],
                    "vector": pa.array([[1.0, 2.0]], type=pa.list_(pa.float32(), 2)),
                },
                schema=pa.schema(
                    [
                        pa.field("id", pa.int64()),
                        pa.field("text", pa.string()),
                        pa.field("vector", pa.list_(pa.float32(), 2)),
                    ],
                    metadata={b"custom_meta": b"yes"},
                ),
            ),
        )
        empty_emb_tbl = await db.create_table(
            "empty_emb",
            pa.table(
                {"id": [1]},
                schema=pa.schema(
                    [pa.field("id", pa.int64())],
                    metadata={b"embedding_functions": b"[]"},
                ),
            ),
        )
        assert background_loop._EMBEDDING_EXECUTOR is None

        await tbl.search("hello", query_type="auto", vector_column_name="vector")
        assert background_loop._EMBEDDING_EXECUTOR is None

        with pytest.raises(ValueError, match="no registered embedding function"):
            await tbl.search("hello", query_type="vector", vector_column_name="vector")
        assert background_loop._EMBEDDING_EXECUTOR is None

        assert await tbl.embedding_functions() == {}
        assert background_loop._EMBEDDING_EXECUTOR is None

        assert await empty_emb_tbl.embedding_functions() == {}
        assert background_loop._EMBEDDING_EXECUTOR is None
    finally:
        if db is not None:
            db.close()
        background_loop.reset_background_loop()


@pytest.mark.asyncio
async def test_async_search_prunes_embedding_cache_when_lock_busy(tmp_path):
    import threading
    from lancedb import background_loop

    db = None
    locked = threading.Event()
    release = threading.Event()
    holder = None
    try:
        background_loop.reset_background_loop()
        db = await lancedb.connect_async(tmp_path)
        tbl = await db.create_table(
            "stale_cache",
            pa.table(
                {
                    "id": [1],
                    "text": ["hello"],
                    "vector": pa.array([[1.0, 2.0]], type=pa.list_(pa.float32(), 2)),
                }
            ),
        )
        cache = tbl._embedding_function_cache

        def hold_lock():
            with cache._lock:
                cache._entries["vector"] = object()
                locked.set()
                release.wait(timeout=5.0)

        holder = threading.Thread(target=hold_lock, daemon=True)
        holder.start()
        assert locked.wait(timeout=5.0)

        search_task = asyncio.create_task(
            tbl.search("hello", query_type="auto", vector_column_name="vector")
        )
        for _ in range(200):
            if background_loop._EMBEDDING_EXECUTOR is not None:
                break
            await asyncio.sleep(0.005)
        assert background_loop._EMBEDDING_EXECUTOR is not None

        release.set()
        holder.join(timeout=5.0)
        assert not holder.is_alive()

        await search_task
        assert "vector" not in cache._entries
    finally:
        release.set()
        if holder is not None:
            holder.join(timeout=5.0)
        if db is not None:
            db.close()
        background_loop.reset_background_loop()


@pytest.mark.experimental_functions
@pytest.mark.parametrize("batch_size", [None, 8])
def test_computed_column_declare_and_refresh(tmp_path, batch_size):
    db = lancedb.connect(tmp_path)
    table = db.create_table("computed", [{"x": 1}, {"x": 2}])

    table.add_columns(computed={"doubled": "x * 2"})
    assert table.to_arrow()["doubled"].to_pylist() == [None, None]

    result = table.refresh_column("doubled", batch_size=batch_size)
    assert result.rows_filled == 2
    assert sorted(table.to_arrow()["doubled"].to_pylist()) == [2, 4]

    table.add([{"x": 5}])
    assert table.refresh_column("doubled").rows_filled == 1
    assert sorted(table.to_arrow()["doubled"].to_pylist()) == [2, 4, 10]


def test_computed_column_rejects_transforms_and_computed_together(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("computed_mixed", [{"x": 1}])
    with pytest.raises(ValueError):
        table.add_columns({"a": "x + 1"}, computed={"b": "x * 2"})


@pytest.mark.experimental_functions
def test_computed_column_blob_projection_inherits_semantics(tmp_path):
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    db = lancedb.connect(tmp_path)
    table = db.create_table("computed_column_blob", schema=schema)
    table.add(
        [
            {"id": 1, "image": b"hello"},
            {"id": 2, "image": b""},
            {"id": 3, "image": None},
        ]
    )

    table.add_columns(computed={"image_copy": "image", "second_copy": "image_copy"})
    assert table.refresh_column("image_copy").rows_filled == 2
    assert table.refresh_column("second_copy").rows_filled == 2
    assert table.blob_columns() == ["image", "image_copy", "second_copy"]

    hits = table.search().with_row_id(True).limit(10).to_arrow()
    rows = sorted(zip(hits["id"].to_pylist(), hits["_rowid"].to_pylist()))
    copied = table.fetch_blobs("second_copy", [row_id for _, row_id in rows])
    assert copied.to_pylist() == [b"hello", b"", None]


@pytest.mark.experimental_functions
@pytest.mark.asyncio
@pytest.mark.parametrize("batch_size", [None, 8])
async def test_computed_column_async(tmp_path, batch_size):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("computed_async", [{"x": 3}])

    await table.add_columns(computed={"tripled": "x * 3"})
    await table.refresh_column("tripled", batch_size=batch_size)

    assert (await table.to_arrow())["tripled"].to_pylist() == [9]


@pytest.mark.parametrize("method", ["refresh_column", "refresh_column_async"])
@pytest.mark.parametrize("batch_size", [0, -1])
def test_refresh_column_rejects_invalid_batch_size(tmp_path, method, batch_size):
    db = lancedb.connect(tmp_path)
    table = db.create_table("invalid_refresh_batch", [{"x": 1}])
    with pytest.raises(ValueError, match="batch_size must be greater than zero"):
        getattr(table, method)("x", batch_size=batch_size)


@pytest.mark.parametrize("method", ["refresh_column", "refresh_column_async"])
@pytest.mark.parametrize(
    "refresh_kwargs,option",
    [
        ({"retry_policy": lancedb.FunctionRetryPolicy(transient=True)}, "retry_policy"),
        ({"where": "x > 0"}, "where"),
        ({"error_policy": "skip"}, "error_policy"),
        ({"max_failed_fraction": 0.5}, "max_failed_fraction"),
        ({"max_failed_rows": 10}, "max_failed_rows"),
        ({"row_timeout_seconds": 30}, "row_timeout_seconds"),
        ({"init_timeout_seconds": 60}, "init_timeout_seconds"),
        ({"max_concurrency": 4}, "max_concurrency"),
        ({"publication_interval_rows": 60}, "publication_interval_rows"),
        (
            {"total_cpu_millis": 1000, "total_memory_bytes": 1024},
            "total_cpu_millis",
        ),
        (
            {
                "supervisor_resources": {
                    "cpu_millis": 1000,
                    "memory_bytes": 1024,
                    "ephemeral_storage_bytes": 2048,
                }
            },
            "supervisor_resources",
        ),
        (
            {
                "planning_workers": {
                    "resources": {
                        "cpu_millis": 1000,
                        "memory_bytes": 1024,
                        "ephemeral_storage_bytes": 2048,
                    },
                    "max_workers": 2,
                    "rows_per_worker": 100,
                    "fragments_per_worker": 1,
                }
            },
            "planning_workers",
        ),
        ({"num_workers": 2}, "num_workers"),
        ({"max_executor_processes_per_worker": 2}, "max_executor_processes_per_worker"),
    ],
)
def test_local_refresh_rejects_enterprise_options(
    tmp_path, method, refresh_kwargs, option
):
    table = lancedb.connect(tmp_path).create_table("rows", [{"x": 1}])
    with pytest.raises(
        NotImplementedError, match=f"{option} requires a LanceDB Enterprise refresh"
    ):
        getattr(table, method)("x", **refresh_kwargs)


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["refresh_column", "refresh_column_async"])
@pytest.mark.parametrize("batch_size", [0, -1])
async def test_async_refresh_column_rejects_invalid_batch_size(
    tmp_path, method, batch_size
):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("invalid_refresh_batch", [{"x": 1}])
    with pytest.raises(ValueError, match="batch_size must be greater than zero"):
        await getattr(table, method)("x", batch_size=batch_size)


def test_function_errors_are_remote_only(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("t", [{"x": 1}])
    with pytest.raises(
        NotImplementedError, match="recorded only in LanceDB Enterprise"
    ):
        table.function_errors()


def test_function_column_status_is_remote_only(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("t", [{"x": 1}])
    with pytest.raises(
        NotImplementedError,
        match="exact Function column status is supported only in LanceDB Enterprise",
    ):
        table.wait_fresh("x")


@pytest.mark.experimental_functions
@pytest.mark.parametrize("batch_size", [None, 8])
def test_refresh_column_async_returns_job(tmp_path, batch_size):
    db = lancedb.connect(tmp_path)
    table = db.create_table("computed_job", [{"x": 1}, {"x": 2}])
    table.add_columns(computed={"doubled": "x * 2"})

    job = table.refresh_column_async("doubled", batch_size=batch_size)
    assert job.id() is None  # in-process jobs have no server id
    result = job.wait()
    assert isinstance(result, lancedb.RefreshColumnResult)
    assert result.rows_assigned == 2
    assert result.rows_failed == 0
    assert result.rows_remaining == 0
    assert result.source_version == 2
    # The fill lands at 3; the stamp recording its inputs is published at 4.
    assert result.published_version == 4
    assert job.status() == "finished"
    assert sorted(table.to_arrow()["doubled"].to_pylist()) == [2, 4]

    no_op = table.refresh_column_async("doubled").wait()
    assert no_op.rows_assigned == 0
    assert no_op.source_version == 4
    assert no_op.published_version is None

    # Bad input raises at the call, not through the job.
    with pytest.raises(Exception, match="not a computed column"):
        table.refresh_column_async("x")


@pytest.mark.experimental_functions
@pytest.mark.asyncio
@pytest.mark.parametrize("batch_size", [None, 8])
async def test_refresh_column_async_job_async_table(tmp_path, batch_size):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("computed_job_async", [{"x": 3}])
    await table.add_columns(computed={"tripled": "x * 3"})

    job = await table.refresh_column_async("tripled", batch_size=batch_size)
    result = await job.wait()
    assert isinstance(result, lancedb.RefreshColumnResult)
    assert result.rows_assigned == 1
    assert result.source_version == 2
    assert result.published_version == 4
    assert await job.status() == "finished"
    assert (await table.to_arrow())["tripled"].to_pylist() == [9]


def test_add_columns_reader_deleted_rows_and_fragments(mem_db):
    table = mem_db.create_table("column_fragments", pa.table({"id": [9, 3]}))
    table.add(pa.table({"id": [7, 1, 5]}))
    table.delete("id = 3")
    before = table.to_arrow()
    values = pa.table({"score": [90, 70, 10, 50]})
    reader = values.to_reader(max_chunksize=3)
    version = table.version
    result = table.add_columns(reader)
    assert result.version == version + 1
    assert table.to_arrow().to_pydict() == {
        "id": before["id"].to_pylist(),
        "score": [90, 70, 10, 50],
    }
    assert before["id"].to_pylist() == [9, 7, 1, 5]


@pytest.mark.parametrize("count", [0, 1, 3])
def test_add_columns_reader_wrong_count_is_atomic(mem_db, count):
    table = mem_db.create_table("column_counts", pa.table({"id": [0, 1]}))
    before, version = table.to_arrow(), table.version
    reader = pa.table({"score": pa.array(range(count), type=pa.int64())}).to_reader()
    with pytest.raises(ValueError, match="Stream"):
        table.add_columns(reader)
    assert table.version == version
    assert table.to_arrow().equals(before)


def test_add_columns_reader_empty_table(mem_db):
    table = mem_db.create_table("empty_columns", schema=pa.schema([("id", pa.int64())]))
    schema = pa.schema([("score", pa.float32())])
    result = table.add_columns(pa.RecordBatchReader.from_batches(schema, []))
    assert result.version == 2
    assert table.schema.names == ["id", "score"]
    assert table.schema.field("score").type == pa.float32()
    assert table.count_rows() == 0


def test_add_columns_reader_error_is_atomic(mem_db):
    table = mem_db.create_table("column_error", pa.table({"id": [0, 1]}))
    before, version = table.to_arrow(), table.version

    def batches():
        yield pa.record_batch({"score": [10]})
        raise RuntimeError("reader failed deliberately")

    reader = pa.RecordBatchReader.from_batches(
        pa.schema([("score", pa.int64())]), batches()
    )
    with pytest.raises((RuntimeError, OSError), match="reader failed deliberately"):
        table.add_columns(reader)
    assert table.version == version
    assert table.to_arrow().equals(before)


def test_add_columns_reader_mismatched_type_is_atomic(mem_db):
    table = mem_db.create_table("t", [{"id": 0}])
    reader = pa.RecordBatchReader.from_batches(
        pa.schema([("score", pa.int64())]),
        [pa.record_batch({"score": [1.5]})],
    )
    version = table.version
    with pytest.raises((ValueError, RuntimeError), match="different field types"):
        table.add_columns(reader)
    assert table.version == version
    assert table.to_arrow().to_pylist() == [{"id": 0}]


def test_add_columns_reader_collision_is_atomic(mem_db):
    table = mem_db.create_table("column_collision", pa.table({"id": [0, 1]}))
    before, version = table.to_arrow(), table.version
    with pytest.raises(ValueError, match="id"):
        table.add_columns(pa.table({"id": [4, 5]}).to_reader())
    assert table.version == version
    assert table.to_arrow().equals(before)


def test_add_columns_preserves_arrow_types(mem_db):
    table = mem_db.create_table("column_types", pa.table({"id": [0, 1]}))
    vectors = pa.array([[1.0, 2.0], [3.0, 4.0]], type=pa.list_(pa.float64(), 2))
    values = pa.table({"vector": vectors, "score": pa.array([None, 2.5], pa.float32())})
    table.add_columns(values)
    assert table.schema.field("vector").type == pa.list_(pa.float64(), 2)
    assert table.schema.field("score").type == pa.float32()
    assert table.to_arrow().select(values.column_names).equals(values)


def test_add_columns_stores_list_views_as_lists(mem_db):
    # The rows are not in the order of their values.
    rows = ([2, 0, 1], [1, 2, 0], pa.array([1, 2, 3]))
    views = pa.ListViewArray.from_arrays(*rows)
    values = pa.table(
        {
            "items": views,
            "large": pa.LargeListViewArray.from_arrays(*rows),
            "nested": pa.StructArray.from_arrays([views], names=["items"]),
        }
    )
    table = mem_db.create_table("list_views", pa.table({"id": [0, 1, 2]}))
    table.add_columns(values)
    assert table.to_arrow().select(values.column_names).to_pylist() == [
        {"items": items, "large": items, "nested": {"items": items}}
        for items in ([3], [1, 2], [])
    ]

    table.add_columns(pa.field("empty", pa.list_view(pa.int64())))
    assert table.schema.field("items").type == pa.list_(pa.int64())
    assert table.schema.field("large").type == pa.large_list(pa.int64())
    assert table.schema.field("empty").type == pa.list_(pa.int64())


@pytest.mark.parametrize("view", [pa.list_view, pa.large_list_view])
def test_map_of_list_views_in_small_batches(mem_db, view):
    maps = pa.array(
        [[("a", [1]), ("b", None)], [], None, [("c", [])]],
        type=pa.map_(pa.string(), view(pa.int64())),
    )
    data = pa.table({"labels": maps})

    # The second batch has no keys, but starts after those of the first.
    table = mem_db.create_table("maps", data.to_reader(max_chunksize=1))
    assert table.to_arrow()["labels"].to_pylist() == maps.to_pylist()

    table = mem_db.create_table("columns", pa.table({"id": [0, 1, 2, 3]}))
    table.add_columns(data.to_reader(max_chunksize=1))
    assert table.to_arrow()["labels"].to_pylist() == maps.to_pylist()


def test_add_columns_dataframe_computed_conflict(mem_db):
    table = mem_db.create_table("column_conflict", pa.table({"id": [0, 1, 2]}))
    before, version = table.to_arrow(), table.version
    with pytest.raises(ValueError, match="cannot take both transforms and computed"):
        table.add_columns(_add_columns_input("pandas"), computed={"x": "id + 1"})
    assert table.version == version
    assert table.to_arrow().equals(before)


@pytest.mark.experimental_functions
@pytest.mark.parametrize(
    "transforms", [{}, pa.schema([]), UserDict(), MappingProxyType({})]
)
def test_add_columns_computed_with_empty_transforms(mem_db, transforms):
    table = mem_db.create_table("empty_transforms", pa.table({"id": [0, 1]}))
    result = table.add_columns(transforms, computed={"x": "id + 1"})
    assert result.version == 2
    table.refresh_column("x")
    assert table.to_arrow()["x"].to_pylist() == [1, 2]


@pytest.mark.parametrize("kind", ["batch", "reader", "leading_and_trailing"])
def test_add_columns_empty_batches(mem_db, kind):
    ids = [0] if kind == "leading_and_trailing" else []
    table = mem_db.create_table(
        "empty_batches", pa.table({"id": pa.array(ids, pa.int64())})
    )
    schema = pa.schema([("score", pa.int64())])
    empty = pa.RecordBatch.from_arrays([pa.array([], pa.int64())], schema=schema)
    if kind == "batch":
        data = empty
    elif kind == "reader":
        data = pa.RecordBatchReader.from_batches(schema, [empty])
    else:
        values = pa.RecordBatch.from_arrays([pa.array([10])], schema=schema)
        data = pa.RecordBatchReader.from_batches(schema, [empty, values, empty])
    result = table.add_columns(data)
    assert result.version == 2
    assert table.to_arrow().to_pydict() == {"id": ids, "score": [10] if ids else []}


@pytest.mark.parametrize("kind", ["table", "reader"])
def test_add_columns_data_rejects_computed_metadata(mem_db, kind):
    table = mem_db.create_table("foreign_metadata", pa.table({"id": [0]}))
    before, version = table.to_arrow(), table.version
    schema = pa.schema(
        [pa.field("score", pa.int64(), metadata={b"computed_column": b"true"})]
    )
    data = pa.Table.from_arrays([pa.array([10])], schema=schema)
    if kind == "reader":
        data = data.to_reader()
    with pytest.raises(ValueError, match="computed"):
        table.add_columns(data)
    assert table.version == version
    assert table.to_arrow().equals(before)
    table.add(pa.table({"id": [1]}))
    assert table.count_rows() == 2


@pytest.mark.experimental_functions
@pytest.mark.parametrize("interval", [None, 300])
def test_computed_auto_refresh_options(tmp_path, interval):
    db = lancedb.connect(tmp_path)
    table = db.create_table("refresh_options", [{"x": 1}])
    before = table.version
    table.add_columns(
        computed={"doubled": "x * 2", "tripled": "x * 3"},
        auto_refresh_enabled=False,
        auto_refresh_interval_seconds=interval,
    )
    assert table.version == before + 1
    for column in ("doubled", "tripled"):
        metadata = table.schema.field(column).metadata
        assert metadata[b"computed_column.auto_refresh_enabled"] == b"false"
        if interval is None:
            assert b"computed_column.auto_refresh_interval_seconds" not in metadata
        else:
            assert metadata[b"computed_column.auto_refresh_interval_seconds"] == b"300"
    table.refresh_column("doubled")
    assert table.to_arrow()["doubled"].to_pylist() == [2]


@pytest.mark.parametrize("value", [0, -1, True, 1.5, "300", 2**64])
def test_computed_auto_refresh_rejects_invalid_interval(tmp_path, value):
    table = lancedb.connect(tmp_path).create_table("invalid_options", [{"x": 1}])
    with pytest.raises(ValueError, match="auto_refresh_interval_seconds"):
        table.add_columns(
            computed={"doubled": "x * 2"}, auto_refresh_interval_seconds=value
        )
    assert table.schema.names == ["x"]


def test_auto_refresh_options_require_computed_columns(tmp_path):
    table = lancedb.connect(tmp_path).create_table("invalid_kind", [{"x": 1}])
    with pytest.raises(ValueError, match="require computed"):
        table.add_columns({"doubled": "x * 2"}, auto_refresh_enabled=True)


def test_auto_refresh_resource_budget_requires_a_function(tmp_path):
    table = lancedb.connect(tmp_path).create_table("invalid_budget", [{"x": 1}])
    before = table.version
    with pytest.raises(ValueError, match="registered Function"):
        table.add_columns(
            computed={"doubled": "x * 2"},
            total_cpu_millis=1_000,
            total_memory_bytes=1_024,
        )
    assert table.version == before
    assert table.schema.names == ["x"]


@pytest.mark.experimental_functions
@pytest.mark.asyncio
async def test_async_computed_auto_refresh_uses_server_interval(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("server_interval", [{"x": 1}])
    before = await table.version()
    await table.add_columns(computed={"doubled": "x * 2"})
    assert await table.version() == before + 1
    metadata = (await table.schema()).field("doubled").metadata
    assert metadata[b"computed_column.auto_refresh_enabled"] == b"true"
    assert b"computed_column.auto_refresh_interval_seconds" not in metadata


@pytest.mark.parametrize(
    "method",
    ["create_index", "create_index_async", "create_scalar_index", "create_fts_index"],
)
@pytest.mark.parametrize("name", [None, "kept_index"])
def test_index_exist_ok_preserves_definition_and_version(mem_db, method, name):
    table = mem_db.create_table(
        "keep_index", [{"id": i, "text": f"document {i}"} for i in range(20)]
    )
    column = "text" if method == "create_fts_index" else "id"
    config = FTS() if column == "text" else BTree()
    table.create_index(column, config=config, name=name, exist_ok=True)
    before = table.version
    original = table.list_indices()
    kwargs = dict(name=name, exist_ok=True)
    if method in ("create_index", "create_index_async"):
        kwargs["config"] = config
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        result = getattr(table, method)(column, **kwargs)
    if method == "create_index_async":
        result.wait()
    assert table.version == before
    assert [(index.name, index.index_type) for index in table.list_indices()] == [
        (index.name, index.index_type) for index in original
    ]
    with pytest.raises((ValueError, RuntimeError), match="already exists"):
        table.create_index(column, config=config, name=name, replace=False)
    table.create_index(column, config=config, name=name)
    assert table.version > before


@pytest.mark.parametrize(
    "column,name,existing",
    [
        ("vector", "kept", "kept"),
        ("`docs`.`nested.dot`", None, "docs.`nested.dot`_idx"),
    ],
)
def test_accelerated_index_exist_ok_skips_gpu_validation(column, name, existing):
    dataset = MagicMock()
    dataset.list_indices.return_value = [{"name": existing}]
    with patch("lancedb.table._validate_index_accelerator") as validate:
        table_module._create_accelerated_index(
            dataset, column=column, accelerator="cuda", name=name, exist_ok=True
        )
    validate.assert_not_called()
    dataset.create_index.assert_not_called()


def test_accelerated_index_exist_ok_preserves_concurrent_winner():
    dataset = MagicMock()
    dataset.list_indices.side_effect = [[], [{"name": "vector_idx"}]]
    dataset.create_index.side_effect = RuntimeError("concurrent create")
    with patch("lancedb.table._validate_index_accelerator"):
        table_module._create_accelerated_index(
            dataset, column="vector", accelerator="cuda", replace=True, exist_ok=True
        )
    assert dataset.create_index.call_args.kwargs["replace"] is False
    assert dataset.create_index.call_args.kwargs["name"] == "vector_idx"


@pytest.mark.asyncio
async def test_accelerated_index_forwards_max_iterations_and_sample_rate(tmp_path):
    from unittest.mock import AsyncMock

    from lancedb.index import IvfPq

    db = lancedb.connect(tmp_path)
    data = [{"vector": [float(i), float(i + 1)]} for i in range(4)]
    table = db.create_table("acc_params_sync", data)
    dataset = MagicMock()
    dataset.list_indices.return_value = []

    with (
        patch("lancedb.table._validate_index_accelerator"),
        patch.object(table, "_to_lance_at_snapshot", return_value=dataset),
    ):
        table.create_index(
            "vector",
            config=IvfPq(accelerator="cuda", max_iterations=12, sample_rate=64),
        )
        assert dataset.create_index.call_args.kwargs["max_iters"] == 12
        assert dataset.create_index.call_args.kwargs["sample_rate"] == 64

        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            table.create_index(
                "l2",
                vector_column_name="vector",
                accelerator="cuda",
                max_iterations=17,
                sample_rate=96,
            )
        assert dataset.create_index.call_args.kwargs["max_iters"] == 17
        assert dataset.create_index.call_args.kwargs["sample_rate"] == 96

        async_db = await lancedb.connect_async(tmp_path)
        async_table = await async_db.create_table("acc_params_async", data)
        with patch.object(
            async_table,
            "_to_lance_at_snapshot",
            new=AsyncMock(return_value=dataset),
        ):
            await async_table.create_index(
                "vector",
                config=IvfPq(accelerator="cuda", max_iterations=23, sample_rate=128),
            )
        assert dataset.create_index.call_args.kwargs["max_iters"] == 23
        assert dataset.create_index.call_args.kwargs["sample_rate"] == 128


@pytest.mark.parametrize("column", ["`user-id`", "`user:id`", "nested.`user-id`"])
def test_index_exist_ok_matches_lance_default_name(mem_db, column):
    table = mem_db.create_table(
        "quoted_index",
        [{"user-id": 1, "user:id": 2, "nested": {"user-id": 4}}],
    )
    table.create_index(column, config=BTree())
    before = table.version
    table.create_index(column, config=BTree(), exist_ok=True)
    assert table.version == before
    assert len(table.list_indices()) == 1


def test_fts_exist_ok_matches_quoted_default_name(mem_db):
    table = mem_db.create_table("quoted_fts", [{"body-text": "keep this document"}])
    table.create_index("`body-text`", config=FTS())
    before = table.version
    table.create_index("`body-text`", config=FTS(), exist_ok=True)
    assert table.version == before
    assert len(table.list_indices()) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize(
    "method", ["prewarm_data", "prewarm_data_async", "explain_prewarm_data"]
)
async def test_data_prewarm_job_is_unsupported_locally(tmp_path, asynchronous, method):
    if asynchronous:
        db = await lancedb.connect_async(tmp_path)
        table = await db.create_table("prewarm", [{"id": 1}])
        with pytest.raises(
            NotImplementedError, match="only supported on remote tables"
        ):
            await getattr(table, method)(filter="id > 0", concurrency=2)
    else:
        table = lancedb.connect(tmp_path).create_table("prewarm", [{"id": 1}])
        with pytest.raises(
            NotImplementedError, match="only supported on remote tables"
        ):
            getattr(table, method)(filter="id > 0", concurrency=2)


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_embedding_table_partial_merge_insert_and_add(tmp_path, asynchronous):
    registry = EmbeddingFunctionRegistry.get_instance()
    func = MockTextEmbeddingFunction.create()
    ndims = func.ndims()
    metadata = registry.get_table_metadata(
        [
            EmbeddingFunctionConfig(
                source_column="text_a", vector_column="vec_a", function=func
            ),
            EmbeddingFunctionConfig(
                source_column="text_b", vector_column="vec_b", function=func
            ),
        ]
    )
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("label", pa.string()),
            pa.field("text_a", pa.string(), nullable=True),
            pa.field("text_b", pa.string(), nullable=True),
            pa.field("vec_a", pa.list_(pa.float32(), ndims), nullable=True),
            pa.field("vec_b", pa.list_(pa.float32(), ndims), nullable=True),
        ],
        metadata=metadata,
    )
    initial_rows = [{"id": 1, "label": "v1", "text_a": "alpha", "text_b": "beta"}]
    expected_alpha = list(func.compute_source_embeddings(["alpha"])[0])
    expected_beta = list(func.compute_source_embeddings(["beta"])[0])
    expected_gamma = list(func.compute_source_embeddings(["gamma"])[0])

    if asynchronous:
        db = await lancedb.connect_async(tmp_path)
        table = await db.create_table("multi_embed", schema=schema)
        await table.add(initial_rows)

        # Metadata-only merge_insert omits both embedding source columns.
        await (
            table.merge_insert("id")
            .when_matched_update_all()
            .execute([{"id": 1, "label": "v2"}])
        )
        rows = {r["id"]: r for r in (await table.to_arrow()).to_pylist()}
        assert rows[1]["label"] == "v2"
        assert rows[1]["vec_a"] == expected_alpha
        assert rows[1]["vec_b"] == expected_beta

        # Single-source merge_insert updates only one embedding source column.
        await (
            table.merge_insert("id")
            .when_matched_update_all()
            .execute([{"id": 1, "text_a": "gamma"}])
        )
        rows = {r["id"]: r for r in (await table.to_arrow()).to_pylist()}
        assert rows[1]["vec_a"] == expected_gamma
        assert rows[1]["vec_b"] == expected_beta

        # Partial add omitting nullable source columns succeeds.
        await table.add([{"id": 2, "label": "meta_only"}])
        rows = {r["id"]: r for r in (await table.to_arrow()).to_pylist()}
        assert rows[2]["vec_a"] is None
        assert rows[2]["vec_b"] is None
    else:
        db = lancedb.connect(tmp_path)
        table = db.create_table("multi_embed", schema=schema)
        table.add(initial_rows)

        table.merge_insert("id").when_matched_update_all().execute(
            [{"id": 1, "label": "v2"}]
        )
        rows = {r["id"]: r for r in table.to_arrow().to_pylist()}
        assert rows[1]["label"] == "v2"
        assert rows[1]["vec_a"] == expected_alpha
        assert rows[1]["vec_b"] == expected_beta

        table.merge_insert("id").when_matched_update_all().execute(
            [{"id": 1, "text_a": "gamma"}]
        )
        rows = {r["id"]: r for r in table.to_arrow().to_pylist()}
        assert rows[1]["vec_a"] == expected_gamma
        assert rows[1]["vec_b"] == expected_beta

        table.add([{"id": 2, "label": "meta_only"}])
        rows = {r["id"]: r for r in table.to_arrow().to_pylist()}
        assert rows[2]["vec_a"] is None
        assert rows[2]["vec_b"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_embedding_table_null_vector_column_computes_embeddings(
    tmp_path, asynchronous
):
    registry = EmbeddingFunctionRegistry.get_instance()
    func = MockTextEmbeddingFunction.create()
    ndims = func.ndims()
    metadata = registry.get_table_metadata(
        [
            EmbeddingFunctionConfig(
                source_column="text", vector_column="vector", function=func
            )
        ]
    )
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), ndims), nullable=True),
        ],
        metadata=metadata,
    )
    expected_hello = list(func.compute_source_embeddings(["hello"])[0])
    expected_world = list(func.compute_source_embeddings(["world"])[0])
    expected_empty_batch = list(func.compute_source_embeddings(["after_empty"])[0])
    explicit_vec = [9.0] * ndims

    null_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("text", pa.string()),
            pa.field("vector", pa.null()),
        ]
    )
    empty_then_full = pa.RecordBatchReader.from_batches(
        null_schema,
        [
            pa.record_batch(
                {
                    "id": pa.array([], type=pa.int64()),
                    "text": pa.array([], type=pa.string()),
                    "vector": pa.array([], type=pa.null()),
                }
            ),
            pa.record_batch(
                {
                    "id": pa.array([3], type=pa.int64()),
                    "text": pa.array(["after_empty"], type=pa.string()),
                    "vector": pa.array([None], type=pa.null()),
                }
            ),
        ],
    )

    if asynchronous:
        db = await lancedb.connect_async(tmp_path)
        table = await db.create_table("null_vec", schema=schema)
        await table.add([{"id": 1, "text": "hello", "vector": None}])
        await (
            table.merge_insert("id")
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute([{"id": 1, "text": "world", "vector": None}])
        )
        await table.add([{"id": 2, "text": "manual", "vector": explicit_vec}])
        await table.add(empty_then_full)
        rows = {r["id"]: r for r in (await table.to_arrow()).to_pylist()}
    else:
        db = lancedb.connect(tmp_path)
        table = db.create_table("null_vec", schema=schema)
        table.add([{"id": 1, "text": "hello", "vector": None}])
        assert table.to_arrow().to_pylist()[0]["vector"] == expected_hello
        table.merge_insert(
            "id"
        ).when_matched_update_all().when_not_matched_insert_all().execute(
            [{"id": 1, "text": "world", "vector": None}]
        )
        table.add([{"id": 2, "text": "manual", "vector": explicit_vec}])
        table.add(empty_then_full)
        rows = {r["id"]: r for r in table.to_arrow().to_pylist()}

    assert rows[1]["vector"] == pytest.approx(expected_world)
    assert rows[2]["vector"] == explicit_vec
    assert rows[3]["vector"] == pytest.approx(expected_empty_batch)


def test_create_table_from_lancemodel_instances_computes_embeddings(tmp_path):
    func = MockTextEmbeddingFunction.create()
    ndims = func.ndims()

    class Doc(LanceModel):
        id: int
        text: str = func.SourceField()
        vector: Vector(ndims) = func.VectorField(default=None)  # type: ignore[valid-type]

    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "model_instances",
        [Doc(id=1, text="hello"), Doc(id=2, text="world")],
    )
    assert b"embedding_functions" in (table.schema.metadata or {})
    rows = {r["id"]: r for r in table.to_arrow().to_pylist()}
    assert rows[1]["vector"] == list(func.compute_source_embeddings(["hello"])[0])
    assert rows[2]["vector"] == list(func.compute_source_embeddings(["world"])[0])


def test_naive_datetime_timezone_consistent_across_write_paths(tmp_path):
    from zoneinfo import ZoneInfo

    ny_tz = ZoneInfo("America/New_York")
    naive_dt = datetime(2026, 1, 2, 3, 4, 5)
    expected = datetime(2026, 1, 2, 3, 4, 5, tzinfo=ny_tz)
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("ts", pa.timestamp("us", tz="America/New_York")),
            pa.field(
                "meta",
                pa.struct([pa.field("t", pa.timestamp("us", tz="America/New_York"))]),
            ),
            pa.field("history", pa.list_(pa.timestamp("us", tz="America/New_York"))),
        ]
    )
    row = {
        "id": 1,
        "ts": naive_dt,
        "meta": {"t": naive_dt},
        "history": [naive_dt],
    }

    db = lancedb.connect(tmp_path)
    created = db.create_table("created", [row], schema=schema)
    added = db.create_table("added", schema=schema)
    added.add([row])
    added_drop = db.create_table("added_drop", schema=schema)
    added_drop.add([row], on_bad_vectors="drop")
    merged = db.create_table("merged", schema=schema)
    merged.merge_insert("id").when_not_matched_insert_all().execute([row])

    for tbl in (created, added, added_drop, merged):
        got = tbl.to_arrow().to_pylist()[0]
        assert got["ts"] == expected
        assert got["meta"]["t"] == expected
        assert got["history"] == [expected]

    # Timezone-aware datetimes are still stored as their exact instant.
    aware_utc = datetime(2026, 1, 2, 8, 4, 5, tzinfo=timezone.utc)
    merged.merge_insert("id").when_matched_update_all().execute(
        [{"id": 1, "ts": aware_utc, "meta": {"t": aware_utc}, "history": [aware_utc]}]
    )
    got_aware = merged.to_arrow().to_pylist()[0]
    assert got_aware["ts"] == expected
    assert got_aware["meta"]["t"] == expected
    assert got_aware["history"] == [expected]


def test_naive_datetime_timezone_edge_cases(tmp_path):
    from zoneinfo import ZoneInfo

    db = lancedb.connect(tmp_path)

    # 1. Future DST beyond 2038 must use ZoneInfo rules, matching add().
    ny_tz = ZoneInfo("America/New_York")
    future_naive = datetime(2050, 7, 1, 12, 0, 0)
    future_expected = datetime(2050, 7, 1, 12, 0, 0, tzinfo=ny_tz)
    ny_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("ts", pa.timestamp("us", tz="America/New_York")),
        ]
    )
    t_add = db.create_table("future_add", schema=ny_schema)
    t_add.add([{"id": 1, "ts": future_naive}])
    t_create = db.create_table(
        "future_create", [{"id": 1, "ts": future_naive}], schema=ny_schema
    )
    t_drop = db.create_table("future_drop", schema=ny_schema)
    t_drop.add([{"id": 1, "ts": future_naive}], on_bad_vectors="drop")
    t_merge = db.create_table("future_merge", schema=ny_schema)
    t_merge.merge_insert("id").when_not_matched_insert_all().execute(
        [{"id": 1, "ts": future_naive}]
    )
    for tbl in (t_add, t_create, t_drop, t_merge):
        assert tbl.to_arrow().to_pylist()[0]["ts"] == future_expected

    # 2. Pre-1970 and fixed-offset timezone strings work without tzdb failures.
    offset_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("ts", pa.timestamp("us", tz="+00:00")),
        ]
    )
    naive_ts = datetime(2026, 1, 2, 3, 4, 5)
    t_offset = db.create_table("offset", schema=offset_schema)
    t_offset.merge_insert("id").when_not_matched_insert_all().execute(
        [{"id": 1, "ts": naive_ts}]
    )
    assert t_offset.to_arrow().to_pylist()[0]["ts"] == datetime(
        2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc
    )

    # 3. High timestamp in ns that fits in target us must not overflow intermediate ns.
    gmt5_us_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("ts", pa.timestamp("us", tz="Etc/GMT+5")),
        ]
    )
    high_dt = datetime(2262, 4, 11, 23, 0, 0)
    high_ns = pa.table(
        {
            "id": pa.array([1], type=pa.int64()),
            "ts": pa.array([high_dt], type=pa.timestamp("ns")),
        }
    )
    t_high_add = db.create_table("high_add", schema=gmt5_us_schema)
    t_high_add.add([{"id": 1, "ts": high_dt}])
    t_high_create = db.create_table("high_create", high_ns, schema=gmt5_us_schema)
    assert (
        t_high_create.to_arrow().to_pylist()[0]["ts"]
        == (t_high_add.to_arrow().to_pylist()[0]["ts"])
    )

    gmt5_ns_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("ts", pa.timestamp("ns", tz="Etc/GMT+5")),
        ]
    )
    t_high_ns = db.create_table("high_ns", schema=gmt5_ns_schema)
    with pytest.raises((ValueError, pa.ArrowInvalid, RuntimeError)):
        t_high_ns.add([{"id": 1, "ts": high_dt}])
    with pytest.raises((ValueError, pa.ArrowInvalid, RuntimeError)):
        t_high_ns.merge_insert("id").when_not_matched_insert_all().execute(high_ns)

    # 4. Dictionary-encoded naive timestamps preserve values and nulls cleanly.
    dict_ts = pa.array(
        [naive_ts, None, naive_ts], type=pa.timestamp("us")
    ).dictionary_encode()
    dict_tbl = pa.table({"id": pa.array([1, 2, 3], type=pa.int64()), "ts": dict_ts})
    t_dict = db.create_table("dict_ts", dict_tbl, schema=ny_schema)
    ny_expected = datetime(2026, 1, 2, 3, 4, 5, tzinfo=ny_tz)
    assert [row["ts"] for row in t_dict.to_arrow().to_pylist()] == [
        ny_expected,
        None,
        ny_expected,
    ]

    # 5. Ambiguous and nonexistent DST wall-clock times fail consistently with add().
    for bad_dt in (datetime(2026, 3, 8, 2, 30), datetime(2026, 11, 1, 1, 30)):
        t_bad = db.create_table(f"bad_{bad_dt.month}", schema=ny_schema)
        with pytest.raises((ValueError, pa.ArrowInvalid, RuntimeError)):
            t_bad.add([{"id": 1, "ts": bad_dt}])
        with pytest.raises((ValueError, pa.ArrowInvalid, RuntimeError)):
            t_bad.merge_insert("id").when_not_matched_insert_all().execute(
                [{"id": 1, "ts": bad_dt}]
            )


def test_naive_datetime_timezone_falls_back_without_tzdata(tmp_path):
    import zoneinfo

    orig_tzpath = zoneinfo.TZPATH
    zoneinfo.reset_tzpath(())
    zoneinfo.ZoneInfo.clear_cache()
    try:
        naive_dt = datetime(2026, 1, 2, 3, 4, 5)
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("ts", pa.timestamp("us", tz="Etc/UTC")),
            ]
        )
        db = lancedb.connect(tmp_path)
        created = db.create_table(
            "fallback_utc", [{"id": 1, "ts": naive_dt}], schema=schema
        )
        assert created.to_arrow()["ts"].cast(pa.int64()).to_pylist() == [
            1767323045000000
        ]
    finally:
        zoneinfo.reset_tzpath(orig_tzpath)
        zoneinfo.ZoneInfo.clear_cache()


def test_mixed_naive_and_aware_datetime_write_paths(tmp_path):
    from zoneinfo import ZoneInfo

    ny_tz = ZoneInfo("America/New_York")
    instant = datetime(2026, 1, 2, 8, 0, 0, tzinfo=timezone.utc)
    a = {"id": 1, "ts": datetime(2026, 1, 2, 3, 0, 0)}
    b = {"id": 2, "ts": instant}
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("ts", pa.timestamp("us", tz="America/New_York")),
        ]
    )
    db = lancedb.connect(tmp_path)

    for idx, (label, make_input) in enumerate(
        [
            ("list_naive_first", lambda: [a, b]),
            ("list_aware_first", lambda: [b, a]),
            ("iter_naive_first", lambda: iter([[a], [b]])),
            ("iter_aware_first", lambda: iter([[b], [a]])),
        ]
    ):
        created = db.create_table(f"create_{label}", make_input(), schema=schema)
        added = db.create_table(f"add_{label}", schema=schema)
        added.add(make_input())
        added_drop = db.create_table(f"drop_{label}", schema=schema)
        added_drop.add(make_input(), on_bad_vectors="drop")
        merged = db.create_table(f"merge_{label}", schema=schema)
        merged.merge_insert("id").when_not_matched_insert_all().execute(make_input())

        for tbl in (created, added, added_drop, merged):
            rows = sorted(tbl.to_arrow().to_pylist(), key=lambda r: r["id"])
            actual_utc = [r["ts"].astimezone(timezone.utc) for r in rows]
            assert actual_utc == [instant, instant], (idx, label, actual_utc)
            assert all(
                r["ts"].tzinfo == ny_tz or str(r["ts"].tzinfo) == "America/New_York"
                for r in rows
            )


def _assert_mixed_awareness_roundtrip(db, prefix, schema, make_input, instant):
    created = db.create_table(f"c_{prefix}", make_input(), schema=schema)
    added = db.create_table(f"a_{prefix}", schema=schema)
    added.add(make_input())
    dropped = db.create_table(f"d_{prefix}", schema=schema)
    dropped.add(make_input(), on_bad_vectors="drop")
    merged = db.create_table(f"m_{prefix}", schema=schema)
    merged.merge_insert("id").when_not_matched_insert_all().execute(make_input())

    for tbl in (created, added, dropped, merged):
        rows = sorted(tbl.to_arrow().to_pylist(), key=lambda r: r["id"])
        assert [r["ts"].astimezone(timezone.utc) for r in rows] == [
            instant,
            instant,
        ]


def test_dataframe_mapping_map_pairs_and_precision_localization(tmp_path):
    instant = datetime(2026, 1, 2, 8, 0, 0, tzinfo=timezone.utc)
    naive = datetime(2026, 1, 2, 3, 0, 0)
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("ts", pa.timestamp("us", tz="America/New_York")),
        ]
    )
    db = lancedb.connect(tmp_path)

    _assert_mixed_awareness_roundtrip(
        db,
        "columnar_ndarray",
        schema,
        lambda: {
            "id": np.array([1, 2]),
            "ts": np.array([naive, instant], dtype=object),
        },
        instant,
    )

    map_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("m", pa.map_(pa.string(), pa.timestamp("us", "America/New_York"))),
        ]
    )
    make_map_rows = lambda: [{"id": 1, "m": [("a", naive), ("b", instant)]}]  # noqa: E731
    map_created = db.create_table(
        "map_pairs_create", make_map_rows(), schema=map_schema
    )
    map_added = db.create_table("map_pairs_add", schema=map_schema)
    map_added.add(make_map_rows(), on_bad_vectors="drop")
    map_merged = db.create_table("map_pairs_merge", schema=map_schema)
    map_merged.merge_insert("id").when_not_matched_insert_all().execute(make_map_rows())
    for tbl in (map_created, map_added, map_merged):
        entries = dict(tbl.to_arrow().to_pylist()[0]["m"])
        assert entries["a"].astimezone(timezone.utc) == instant
        assert entries["b"].astimezone(timezone.utc) == instant

    multi_unit_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("ms", pa.timestamp("ms", "UTC")),
            pa.field("us", pa.timestamp("us", "UTC")),
        ]
    )
    exact_dt = datetime(2026, 1, 2, 3, 4, 5)
    multi = db.create_table(
        "multi_unit",
        [{"id": 1, "ms": exact_dt, "us": exact_dt}],
        schema=multi_unit_schema,
    )
    assert multi.to_arrow()["ms"].cast(pa.int64()).to_pylist() == [1767323045000]
    assert multi.to_arrow()["us"].cast(pa.int64()).to_pylist() == [1767323045000000]

    lossy_dt = datetime(2026, 1, 2, 3, 4, 5, 123456)
    for unit in ("ms", "s"):
        narrow_schema = pa.schema(
            [("id", pa.int64()), ("ts", pa.timestamp(unit, "UTC"))]
        )
        with pytest.raises((ValueError, RuntimeError, pa.ArrowInvalid)):
            db.create_table(
                f"lossy_create_{unit}",
                [{"id": 1, "ts": lossy_dt}],
                schema=narrow_schema,
            )
        narrow_tbl = db.create_table(f"lossy_tbl_{unit}", schema=narrow_schema)
        with pytest.raises((ValueError, RuntimeError, pa.ArrowInvalid)):
            narrow_tbl.merge_insert("id").when_not_matched_insert_all().execute(
                [{"id": 1, "ts": lossy_dt}]
            )


def test_dataframe_and_pandas_timestamp_map_key_localization(tmp_path):
    pd = pytest.importorskip("pandas")

    instant = datetime(2026, 1, 2, 8, 0, 0, tzinfo=timezone.utc)
    naive = datetime(2026, 1, 2, 3, 0, 0)
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("ts", pa.timestamp("us", tz="America/New_York")),
        ]
    )
    db = lancedb.connect(tmp_path)
    _assert_mixed_awareness_roundtrip(
        db,
        "dataframe_mixed",
        schema,
        lambda: pd.DataFrame({"id": [1, 2], "ts": [naive, instant]}),
        instant,
    )

    ns_ts = pd.Timestamp("2026-01-02T03:04:05.000000123")
    map_ns_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("m", pa.map_(pa.timestamp("ns", "UTC"), pa.string())),
        ]
    )
    created = db.create_table(
        "ns_map_create", [{"id": 1, "m": [(ns_ts, "event")]}], schema=map_ns_schema
    )
    added = db.create_table("ns_map_add", schema=map_ns_schema)
    added.add([{"id": 1, "m": [(ns_ts, "event")]}])
    dropped = db.create_table("ns_map_drop", schema=map_ns_schema)
    dropped.add([{"id": 1, "m": [(ns_ts, "event")]}], on_bad_vectors="drop")
    merged = db.create_table("ns_map_merge", schema=map_ns_schema)
    merged.merge_insert("id").when_not_matched_insert_all().execute(
        [{"id": 1, "m": [(ns_ts, "event")]}]
    )
    for tbl in (created, added, dropped, merged):
        actual = tbl.to_arrow()["m"].combine_chunks().keys.cast(pa.int64())[0].as_py()
        assert actual == ns_ts.value


def test_nullable_map_fallback_and_lancemodel_mixed_merge(tmp_path):
    from lancedb.pydantic import LanceModel
    from lancedb.scannable import _build_nullable_map_array
    import pyarrow.compute as pc

    source_map = pa.array(
        [[("event", datetime(2026, 1, 2, 3))], None],
        pa.map_(pa.string(), pa.timestamp("us")),
    )
    start = source_map.offsets[0].as_py()
    end = source_map.offsets[len(source_map)].as_py()
    offsets = pc.subtract(
        source_map.offsets.slice(0, len(source_map) + 1),
        pa.scalar(start, type=pa.int32()),
    )
    rebuilt = _build_nullable_map_array(
        source_map.type,
        source_map.keys.slice(start, end - start),
        source_map.items.slice(start, end - start),
        offsets,
        source_map.is_null(),
        len(source_map),
    )
    assert rebuilt.to_pylist() == [[("event", datetime(2026, 1, 2, 3))], None]

    db = lancedb.connect(tmp_path)
    map_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("m", pa.map_(pa.string(), pa.timestamp("us", "UTC"))),
        ]
    )
    tbl = db.create_table(
        "nullable_map_tbl",
        pa.table(
            {
                "id": pa.array([1, 2], pa.int64()),
                "m": source_map,
            }
        ),
        schema=map_schema,
    )
    stored = sorted(tbl.to_arrow().to_pylist(), key=lambda r: r["id"])
    assert stored[0]["m"] == [("event", datetime(2026, 1, 2, 3, tzinfo=timezone.utc))]
    assert stored[1]["m"] is None

    class Event(LanceModel):
        id: int
        ts: datetime

    aware = datetime(2026, 1, 2, 8, 0, 0, tzinfo=timezone.utc)
    naive = datetime(2026, 1, 2, 8, 0, 0)
    expected_naive_utc = datetime(2026, 1, 2, 13, 0, 0, tzinfo=timezone.utc)
    ev_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("ts", pa.timestamp("us", tz="America/New_York")),
        ]
    )
    ev_tbl = db.create_table("lancemodel_mixed", schema=ev_schema)
    ev_tbl.merge_insert("id").when_not_matched_insert_all().execute(
        [Event(id=1, ts=naive), Event(id=2, ts=aware)]
    )
    ev_rows = sorted(ev_tbl.to_arrow().to_pylist(), key=lambda r: r["id"])
    assert [r["ts"].astimezone(timezone.utc) for r in ev_rows] == [
        expected_naive_utc,
        aware,
    ]


def test_align_field_types_matches_by_name():
    from lancedb.table import _align_field_types

    target = [
        pa.field("a", pa.float32()),
        pa.field("b", pa.struct([("x", pa.int8()), ("y", pa.int16())])),
        pa.field("a", pa.string()),
    ]
    fields = [
        pa.field("b", pa.struct([("y", pa.int64()), ("x", pa.int64())])),
        pa.field("a", pa.float64()),
    ]
    # The source order stays, and the first of two target fields with a name wins.
    assert _align_field_types(fields, target) == [
        pa.field("b", pa.struct([("y", pa.int16()), ("x", pa.int8())])),
        pa.field("a", pa.float32()),
    ]
    with pytest.raises(ValueError, match="Field 'c' not found in target schema"):
        _align_field_types([pa.field("c", pa.int64())], target)


@pytest.mark.parametrize("target_list", [pa.large_list, lambda t: pa.list_(t, 1)])
def test_mixed_datetime_model_list_target(mem_db, target_list):
    from lancedb.pydantic import LanceModel

    class Event(LanceModel):
        times: list[datetime]

    instant = datetime(2026, 1, 2, 8, tzinfo=timezone.utc)
    schema = pa.schema({"times": target_list(pa.timestamp("us", "America/New_York"))})
    rows = [Event(times=[datetime(2026, 1, 2, 3)]), Event(times=[instant])]
    table = mem_db.create_table("events", rows, schema=schema)
    assert table.to_arrow()["times"].to_pylist() == [[instant], [instant]]


@pytest.mark.parametrize("view", [pa.list_view, pa.large_list_view])
@pytest.mark.parametrize("naive_first", [True, False])
def test_mixed_datetime_list_view_iterator(mem_db, view, naive_first):
    instant = datetime(2026, 1, 2, 8, tzinfo=timezone.utc)
    naive = datetime(2026, 1, 2, 3)
    schema = pa.schema(
        {
            "event": pa.struct(
                {"times": pa.list_(pa.timestamp("us", "America/New_York"))}
            )
        }
    )

    def batch(dt):
        timestamps = pa.array(
            [[dt]], type=view(pa.timestamp("us", "UTC" if dt.tzinfo else None))
        )
        return pa.table(
            {"event": pa.StructArray.from_arrays([timestamps], names=["times"])}
        )

    values = [naive, instant] if naive_first else [instant, naive]
    table = mem_db.create_table("events", map(batch, values), schema=schema)
    assert table.to_arrow()["event"].to_pylist() == [{"times": [instant]}] * 2


def test_localized_map_key_collision(mem_db):
    schema = pa.schema(
        {"events": pa.map_(pa.timestamp("us", "America/New_York"), pa.string())}
    )
    keys = {
        datetime(2026, 1, 2, 3): "first",
        datetime(2026, 1, 2, 8, tzinfo=timezone.utc): "second",
    }
    with pytest.raises(ValueError, match="duplicate map key"):
        mem_db.create_table("events", [{"events": keys}], schema=schema)


@pytest.mark.parametrize("nesting", ["map", "struct", "list"])
def test_arrow_map_key_wall_clock(mem_db, nesting):
    def column_type(timestamp):
        events = pa.map_(timestamp, pa.string())
        if nesting == "struct":
            return pa.struct({"events": events})
        if nesting == "list":
            return pa.list_(events)
        return events

    def wrap(key):
        events = [(key, "event")]
        if nesting == "struct":
            return {"events": events}
        if nesting == "list":
            return [events]
        return events

    wall_time = datetime(2026, 1, 2, 3)
    instant = datetime(2026, 1, 2, 8, tzinfo=timezone.utc)
    source = pa.table(
        {
            "id": [1],
            "data": pa.array([wrap(wall_time)], column_type(pa.timestamp("us"))),
        }
    )
    schema = pa.schema(
        {
            "id": pa.int64(),
            "data": column_type(pa.timestamp("us", "America/New_York")),
        }
    )

    table = mem_db.create_table("events", schema=schema)
    table.add(source)
    assert table.to_arrow()["data"].to_pylist() == [wrap(instant)]
    table.merge_insert("id").when_matched_update_all().execute(source)
    assert table.to_arrow()["data"].to_pylist() == [wrap(instant)]
    created = mem_db.create_table("created", source, schema=schema)
    assert created.to_arrow()["data"].to_pylist() == [wrap(instant)]
    table.add(source, on_bad_vectors="drop")
    assert table.to_arrow()["data"].to_pylist() == [wrap(instant)] * 2
