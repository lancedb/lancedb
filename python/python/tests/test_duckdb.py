# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json

import duckdb
import pyarrow as pa
import pytest

import lancedb
from lancedb.integrations.pyarrow import PyarrowDatasetAdapter


def test_basic_query(tmp_path):
    data = pa.table({"x": [1, 2, 3, 4], "y": [5, 6, 7, 8]})
    conn = lancedb.connect(tmp_path)
    tbl = conn.create_table("test", data)

    adapter = PyarrowDatasetAdapter(tbl)  # noqa: F841

    duck_conn = duckdb.connect()

    results = duck_conn.sql("SELECT SUM(x) FROM adapter").fetchall()
    assert results[0][0] == 10

    results = duck_conn.sql("SELECT SUM(y) FROM adapter").fetchall()
    assert results[0][0] == 26


def test_query_with_filter(tmp_path):
    data = pa.table({"x": [1, 2, 3, 4], "y": [5, 6, 7, 8]})
    conn = lancedb.connect(tmp_path)
    tbl = conn.create_table("test", data)

    adapter = PyarrowDatasetAdapter(tbl)  # noqa: F841

    duck_conn = duckdb.connect()

    results = duck_conn.sql("SELECT SUM(y) FROM adapter WHERE x > 2").fetchall()
    assert results[0][0] == 15

    results = duck_conn.sql("SELECT y FROM adapter WHERE x > 2 ORDER BY y").fetchall()
    assert results == [(7,), (8,)]


def test_query_blob_table(tmp_path):
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    tbl = lancedb.connect(tmp_path).create_table("test", schema=schema)
    tbl.add(pa.table({"id": [1, 2], "image": [b"cat", b"horse"]}))

    adapter = PyarrowDatasetAdapter(tbl)  # noqa: F841

    duck_conn = duckdb.connect()

    results = duck_conn.sql(
        "SELECT id, image['size'] FROM adapter WHERE id > 0 ORDER BY id"
    ).fetchall()
    assert results == [(1, 3), (2, 5)]


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
def test_query_json_table(tmp_path):
    documents = pa.array(['{"a": 1}', None, '{"a": 3}'], pa.json_())
    data = pa.table({"id": [1, 2, 3], "document": documents})
    tbl = lancedb.connect(tmp_path).create_table("test", data)

    adapter = PyarrowDatasetAdapter(tbl)  # noqa: F841
    assert adapter.schema.field("document").type == pa.json_()

    duck_conn = duckdb.connect()

    results = duck_conn.sql(
        "SELECT id, document FROM adapter WHERE document IS NOT NULL ORDER BY id"
    ).fetchall()
    assert [(row, json.loads(document)) for row, document in results] == [
        (1, {"a": 1}),
        (3, {"a": 3}),
    ]
