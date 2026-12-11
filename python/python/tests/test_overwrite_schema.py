# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import lancedb
import pyarrow as pa
import pytest


@pytest.fixture(params=["sync", "async"])
def overwrite_table(request, mem_db, mem_db_async):
    async def write(schema, data):
        if request.param == "async":
            table = await mem_db_async.create_table("overwrite", schema=schema)
            await table.add(data, mode="overwrite")
            return table
        table = mem_db.create_table("overwrite", schema=schema)
        table.add(data, mode="overwrite")
        return table

    return write


@pytest.fixture
def write_overwrite(overwrite_table):
    async def write(schema, data):
        table = await overwrite_table(schema, data)
        if isinstance(table, lancedb.AsyncTable):
            return await table.schema(), await table.query().to_list(parse_json=True)
        return table.schema, table.search().to_list(parse_json=True)

    return write


def _input(rows, input_type, schema=None):
    if input_type == "arrow":
        return pa.Table.from_pylist(rows, schema=schema)
    if input_type == "dataframe":
        pd = pytest.importorskip("pandas")
        return pd.DataFrame(rows)
    if input_type == "iterator":
        return ([row] for row in rows)
    return rows


def _json_field(name):
    return pa.field(name, pa.string(), metadata={"ARROW:extension:name": "arrow.json"})


@pytest.mark.asyncio
@pytest.mark.parametrize("input_type", ["rows", "dataframe", "iterator"])
async def test_overwrite_preserves_inferred_json(write_overwrite, input_type):
    schema = pa.schema([("id", pa.int64()), _json_field("value")])
    rows = [
        {"id": 1, "value": None},
        {"id": 2, "value": {"k": 2}},
        {"id": 3, "value": ["a", "b"]},
    ]

    actual_schema, actual_rows = await write_overwrite(schema, _input(rows, input_type))

    assert (actual_schema.field("value").metadata or {}).get(
        b"ARROW:extension:name"
    ) == b"lance.json"
    assert sorted(actual_rows, key=lambda row: row["id"]) == rows


@pytest.mark.asyncio
@pytest.mark.parametrize("container", ["struct", "list"])
async def test_overwrite_preserves_nested_json(write_overwrite, container):
    if container == "struct":
        value_type = pa.struct([_json_field("payload")])
        values = [None, {"payload": {"k": 2}}]
    else:
        value_type = pa.list_(_json_field("item"))
        values = [[], [{"k": 2}]]
    schema = pa.schema([("id", pa.int64()), ("value", value_type)])
    rows = [{"id": i, "value": value} for i, value in enumerate(values)]

    _, actual_rows = await write_overwrite(schema, _input(rows, "iterator"))

    assert sorted(actual_rows, key=lambda row: row["id"]) == rows


@pytest.mark.asyncio
async def test_overwrite_json_with_arrow_struct(write_overwrite):
    schema = pa.schema([("id", pa.int64()), _json_field("value")])
    rows = [{"id": 2, "value": {"k": 2}}]
    data = pa.Table.from_pylist(rows)

    actual_schema, actual_rows = await write_overwrite(schema, data)

    assert actual_schema.equals(data.schema, check_metadata=True)
    assert actual_rows == rows


@pytest.mark.asyncio
@pytest.mark.parametrize("input_type", ["rows", "dataframe", "iterator", "arrow"])
@pytest.mark.parametrize(
    "values", [[{"a": 1}, {"a": 2}], [42, 43]], ids=["struct", "int"]
)
async def test_overwrite_replaces_map(write_overwrite, input_type, values):
    schema = pa.schema(
        [("id", pa.int64()), ("value", pa.map_(pa.int64(), pa.string()))]
    )
    rows = [{"id": i, "value": value} for i, value in enumerate(values)]

    actual_schema, actual_rows = await write_overwrite(schema, _input(rows, input_type))

    assert actual_schema.equals(pa.Table.from_pylist(rows).schema, check_metadata=True)
    assert sorted(actual_rows, key=lambda row: row["id"]) == rows


@pytest.mark.asyncio
@pytest.mark.parametrize("input_type", ["rows", "dataframe", "iterator", "arrow"])
async def test_overwrite_preserves_compatible_map(write_overwrite, input_type):
    map_type = pa.map_(pa.int64(), pa.string())
    schema = pa.schema([("id", pa.int64()), ("value", map_type)])
    rows = [{"id": 1, "value": {}}, {"id": 2, "value": {8: "value"}}]

    actual_schema, actual_rows = await write_overwrite(
        schema, _input(rows, input_type, schema=schema)
    )

    assert actual_schema.field("value").type == map_type
    assert sorted(actual_rows, key=lambda row: row["id"]) == [
        {"id": 1, "value": []},
        {"id": 2, "value": [(8, "value")]},
    ]


@pytest.mark.asyncio
async def test_overwrite_replaces_map_ancestor(write_overwrite):
    map_type = pa.map_(pa.int64(), pa.string())
    schema = pa.schema([("id", pa.int64()), ("value", pa.struct([("m", map_type)]))])
    rows = [{"id": 1, "value": "replacement"}]

    actual_schema, actual_rows = await write_overwrite(schema, rows)

    assert actual_schema.field("value").type == pa.string()
    assert actual_rows == rows


@pytest.mark.asyncio
@pytest.mark.parametrize("input_type", ["rows", "dataframe", "iterator", "arrow"])
async def test_overwrite_preserves_compatible_blob(overwrite_table, input_type):
    schema = pa.schema([("id", pa.int64()), lancedb.blob("value")])
    rows = [{"id": 1, "value": None}, {"id": 2, "value": b"updated"}]

    table = await overwrite_table(schema, _input(rows, input_type))
    if isinstance(table, lancedb.AsyncTable):
        actual_schema = await table.schema()
        hits = await table.query().select(["id"]).with_row_id().to_arrow()
        blobs = await table.fetch_blobs("value", hits)
    else:
        actual_schema = table.schema
        hits = table.search().select(["id"]).with_row_id(True).to_arrow()
        blobs = table.fetch_blobs("value", hits)

    assert lancedb.schema.blob_v2_column_paths(actual_schema) == ["value"]
    actual_rows = hits.select(["id"]).append_column("value", blobs).to_pylist()
    assert sorted(actual_rows, key=lambda row: row["id"]) == rows


@pytest.mark.asyncio
@pytest.mark.parametrize("input_type", ["rows", "dataframe", "iterator", "arrow"])
@pytest.mark.parametrize("value", [42, {"data": 42}], ids=["int", "struct"])
async def test_overwrite_replaces_blob(write_overwrite, input_type, value):
    schema = pa.schema([("id", pa.int64()), lancedb.blob("value")])
    rows = [{"id": 1, "value": value}, {"id": 2, "value": value}]

    actual_schema, actual_rows = await write_overwrite(schema, _input(rows, input_type))

    assert actual_schema.equals(pa.Table.from_pylist(rows).schema, check_metadata=True)
    assert sorted(actual_rows, key=lambda row: row["id"]) == rows


@pytest.mark.asyncio
@pytest.mark.parametrize("input_type", ["rows", "dataframe", "iterator", "arrow"])
async def test_overwrite_replaces_blob_ancestor(write_overwrite, input_type):
    schema = pa.schema(
        [("id", pa.int64()), ("value", pa.struct([lancedb.blob("image")]))]
    )
    rows = [{"id": 1, "value": [42]}, {"id": 2, "value": [43]}]

    actual_schema, actual_rows = await write_overwrite(schema, _input(rows, input_type))

    assert actual_schema.equals(pa.Table.from_pylist(rows).schema, check_metadata=True)
    assert sorted(actual_rows, key=lambda row: row["id"]) == rows
