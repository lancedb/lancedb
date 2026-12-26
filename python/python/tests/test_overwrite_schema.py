# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import math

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
@pytest.mark.parametrize("container", ["struct", "list", "map"])
async def test_overwrite_preserves_nested_json(write_overwrite, container):
    if container == "struct":
        value_type = pa.struct([_json_field("payload")])
        values = [None, {"payload": {"k": 2}}]
        expected = values
    elif container == "list":
        value_type = pa.list_(_json_field("item"))
        values = [[], [{"k": 2}]]
        expected = values
    else:
        value_type = pa.map_(pa.string(), _json_field("item"))
        values = [{}, {"a": {"k": 2}}]
        expected = [[], [("a", {"k": 2})]]
    schema = pa.schema([("id", pa.int64()), ("value", value_type)])
    rows = [{"id": i, "value": value} for i, value in enumerate(values)]

    actual_schema, actual_rows = await write_overwrite(schema, _input(rows, "iterator"))

    if container == "map":
        actual_field = actual_schema.field("value")
        assert pa.types.is_map(actual_field.type)
        assert (actual_field.type.item_field.metadata or {}).get(
            b"ARROW:extension:name"
        ) == b"lance.json"
    assert sorted(actual_rows, key=lambda row: row["id"]) == [
        {"id": i, "value": value} for i, value in enumerate(expected)
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("input_type", ["rows", "dataframe", "iterator"])
async def test_overwrite_all_null_map_json_preserves_schema(
    write_overwrite, input_type
):
    map_type = pa.map_(pa.string(), _json_field("item"))
    schema = pa.schema([("id", pa.int64()), ("value", map_type)])
    data = _input([{"id": 1, "value": None}], input_type)

    actual_schema, actual_rows = await write_overwrite(schema, data)

    actual_field = actual_schema.field("value")
    assert pa.types.is_map(actual_field.type)
    assert (actual_field.type.item_field.metadata or {}).get(
        b"ARROW:extension:name"
    ) == b"lance.json"
    assert actual_rows == [{"id": 1, "value": None}]


@pytest.mark.asyncio
async def test_overwrite_provisional_null_map_item_preserves_key_metadata(
    write_overwrite,
):
    from lancedb import table as table_module

    key_field = pa.field(
        "custom_key",
        pa.string(),
        nullable=False,
        metadata={b"custom": b"meta"},
    )
    json_item = _json_field("item")
    null_item_map = pa.field(
        "value",
        pa.map_(key_field, pa.field("item", pa.null()), keys_sorted=True),
    )
    typed_item_map = pa.field(
        "value",
        pa.map_(key_field, json_item, keys_sorted=True),
    )

    unified = table_module._unify_provisional_field(null_item_map, typed_item_map)
    assert unified.type.keys_sorted is True
    assert unified.type.key_field.equals(key_field, check_metadata=True)
    assert unified.type.item_field.equals(
        json_item.with_nullable(True), check_metadata=True
    )

    finalized = table_module._finalize_overwrite_null_field(
        null_item_map, typed_item_map
    )
    assert finalized.type.keys_sorted is True
    assert finalized.type.key_field.equals(key_field, check_metadata=True)
    assert finalized.type.item_field.equals(
        json_item.with_nullable(True), check_metadata=True
    )

    # Also verify iterator overwrite across a provisional null item batch.
    schema = pa.schema([("id", pa.int64()), ("value", pa.map_(pa.string(), json_item))])
    rows = [
        {"id": 0, "value": [("a", None)]},
        {"id": 1, "value": [("b", {"k": 2})]},
    ]
    actual_schema, actual_rows = await write_overwrite(schema, _input(rows, "iterator"))
    actual_field = actual_schema.field("value")
    assert pa.types.is_map(actual_field.type)
    assert (actual_field.type.item_field.metadata or {}).get(
        b"ARROW:extension:name"
    ) == b"lance.json"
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


@pytest.mark.asyncio
@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("layout", ["top_level", "nested_struct", "list"])
@pytest.mark.parametrize("blob_mode", ["lazy", "descriptions"])
@pytest.mark.parametrize("input_type", ["rows", "dataframe", "iterator", "arrow"])
async def test_overwrite_rejects_blob_descriptors(
    tmp_path, use_async, layout, blob_mode, input_type
):
    if layout == "top_level":
        schema = pa.schema([("id", pa.int64()), lancedb.blob("payload")])
        seed = [{"id": 1, "payload": b"x" * 200_000}]
        expected_blob_cols = ["payload"]
    elif layout == "nested_struct":
        schema = pa.schema(
            [
                ("id", pa.int64()),
                pa.field("nested", pa.struct([lancedb.blob("payload")])),
            ]
        )
        seed = [{"id": 1, "nested": {"payload": b"x" * 200_000}}]
        expected_blob_cols = ["nested.payload"]
    else:
        schema = pa.schema(
            [("id", pa.int64()), pa.field("blobs", pa.list_(lancedb.blob("item")))]
        )
        seed = [{"id": 1, "blobs": [b"x" * 200_000]}]
        expected_blob_cols = ["blobs.item"]

    if use_async:
        db = await lancedb.connect_async(tmp_path)
        table = await db.create_table("t", schema=schema)
        await table.add(seed)
        version_before = await table.version()
        arrow_rows = await table.query().to_arrow(blob_mode=blob_mode)
    else:
        db = lancedb.connect(tmp_path)
        table = db.create_table("t", schema=schema)
        table.add(seed)
        version_before = table.version
        arrow_rows = table.search().to_arrow(blob_mode=blob_mode)

    if input_type == "arrow":
        data = arrow_rows
    elif input_type == "dataframe":
        pytest.importorskip("pandas")
        data = arrow_rows.to_pandas()
    elif input_type == "iterator":
        data = iter([arrow_rows.to_pylist()])
    else:
        data = arrow_rows.to_pylist()

    with pytest.raises(ValueError, match="descriptor"):
        if use_async:
            await table.add(data, mode="overwrite")
        else:
            table.add(data, mode="overwrite")

    if use_async:
        assert await table.version() == version_before
        assert (
            lancedb.schema.blob_v2_column_paths(await table.schema())
            == expected_blob_cols
        )
    else:
        assert table.version == version_before
        assert lancedb.schema.blob_v2_column_paths(table.schema) == expected_blob_cols


@pytest.mark.asyncio
@pytest.mark.parametrize("leading", [{}, None], ids=["empty", "null"])
@pytest.mark.parametrize(
    ("old_value_type", "replacement_value", "expected_type"),
    [
        (pa.float32(), 1e100, pa.float64()),
        (pa.string(), 123, pa.int64()),
    ],
    ids=["float32_to_float64", "string_to_int64"],
)
async def test_overwrite_map_iterator_provisional_leading_batch(
    write_overwrite, leading, old_value_type, replacement_value, expected_type
):
    schema = pa.schema(
        [("id", pa.int64()), ("value", pa.map_(pa.int64(), old_value_type))]
    )
    batches = iter(
        [
            [{"id": 1, "value": leading}],
            [{"id": 2, "value": {8: replacement_value}}],
        ]
    )

    actual_schema, actual_rows = await write_overwrite(schema, batches)

    assert actual_schema.field("value").type == pa.map_(pa.int64(), expected_type)
    rows_by_id = {row["id"]: row["value"] for row in actual_rows}
    assert rows_by_id[1] == ([] if leading == {} else None)
    actual_val = rows_by_id[2][0][1]
    assert type(actual_val) is type(replacement_value)
    if isinstance(actual_val, float):
        assert math.isfinite(actual_val)
    assert actual_val == replacement_value


@pytest.mark.asyncio
async def test_overwrite_map_iterator_empty_only_preserves_schema(write_overwrite):
    map_type = pa.map_(pa.int64(), pa.float32())
    schema = pa.schema([("id", pa.int64()), ("value", map_type)])
    batches = iter([[{"id": 1, "value": {}}], [{"id": 2, "value": None}]])

    actual_schema, actual_rows = await write_overwrite(schema, batches)

    assert actual_schema.field("value").type == map_type
    assert sorted(actual_rows, key=lambda row: row["id"]) == [
        {"id": 1, "value": []},
        {"id": 2, "value": None},
    ]


@pytest.mark.asyncio
async def test_overwrite_map_iterator_rejects_conflicting_empty_map(overwrite_table):
    map_type = pa.map_(pa.int64(), pa.float32())
    schema = pa.schema([("id", pa.int64()), ("value", map_type)])
    batches = iter([[{"id": 1, "value": {}}], [{"id": 2, "value": "not-a-map"}]])

    with pytest.raises((ValueError, RuntimeError)):
        await overwrite_table(schema, batches)


@pytest.mark.asyncio
@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("layout", ["top_level", "nested_struct", "list"])
@pytest.mark.parametrize("input_type", ["rows", "dataframe", "iterator", "arrow"])
async def test_overwrite_rejects_source_bearing_blob_descriptors(
    tmp_path, use_async, layout, input_type
):
    if layout == "top_level":
        schema = pa.schema([("id", pa.int64()), lancedb.blob("payload")])
        seed = [{"id": 1, "payload": b"x" * 200_000}]
        expected_blob_cols = ["payload"]
    elif layout == "nested_struct":
        schema = pa.schema(
            [
                ("id", pa.int64()),
                pa.field("nested", pa.struct([lancedb.blob("payload")])),
            ]
        )
        seed = [{"id": 1, "nested": {"payload": b"x" * 200_000}}]
        expected_blob_cols = ["nested.payload"]
    else:
        schema = pa.schema(
            [("id", pa.int64()), pa.field("blobs", pa.list_(lancedb.blob("item")))]
        )
        seed = [{"id": 1, "blobs": [b"x" * 200_000]}]
        expected_blob_cols = ["blobs.item"]

    if use_async:
        db = await lancedb.connect_async(tmp_path)
        table = await db.create_table("t", schema=schema)
        await table.add(seed)
        version_before = await table.version()
        row = (
            await table.query().with_row_id().to_arrow(blob_mode="descriptions")
        ).to_pylist()[0]
    else:
        db = lancedb.connect(tmp_path)
        table = db.create_table("t", schema=schema)
        table.add(seed)
        version_before = table.version
        row = (
            table.search()
            .with_row_id(True)
            .to_arrow(blob_mode="descriptions")
            .to_pylist()[0]
        )

    source = {
        "uri": str(tmp_path / "t.lance"),
        "version": version_before,
        "committed_at_micros": 1_700_000_000_000_000,
        "branch": None,
        "column": expected_blob_cols[0],
        "row_reference": row["_rowid"],
        "row_is_address": False,
    }
    if layout == "top_level":
        rows = [{"id": 1, "payload": {**row["payload"], "source": source}}]
    elif layout == "nested_struct":
        rows = [
            {
                "id": 1,
                "nested": {"payload": {**row["nested"]["payload"], "source": source}},
            }
        ]
    else:
        rows = [{"id": 1, "blobs": [{**row["blobs"][0], "source": source}]}]

    if input_type == "arrow":
        data = pa.Table.from_pylist(rows)
    elif input_type == "dataframe":
        pytest.importorskip("pandas")
        data = pa.Table.from_pylist(rows).to_pandas()
    elif input_type == "iterator":
        data = iter([rows])
    else:
        data = rows

    with pytest.raises(ValueError, match="descriptor"):
        if use_async:
            await table.add(data, mode="overwrite")
        else:
            table.add(data, mode="overwrite")

    if use_async:
        assert await table.version() == version_before
        assert (
            lancedb.schema.blob_v2_column_paths(await table.schema())
            == expected_blob_cols
        )
    else:
        assert table.version == version_before
        assert lancedb.schema.blob_v2_column_paths(table.schema) == expected_blob_cols


@pytest.mark.parametrize(
    ("column_field", "empty_value"),
    [
        (_json_field("optional"), None),
        (lancedb.blob("optional"), None),
        (pa.field("optional", pa.map_(pa.int64(), pa.float32())), {}),
    ],
    ids=["json_null", "blob_null", "map_empty"],
)
def test_overwrite_null_prefix_has_bounded_memory(column_field, empty_value):
    from lancedb.table import _into_pyarrow_reader

    schema = pa.schema([("id", pa.int64()), column_field, ("payload", pa.binary())])
    payload = b"x" * 65536
    batches = (
        [
            {"id": i * 32 + j, "optional": empty_value, "payload": payload}
            for j in range(32)
        ]
        for i in range(64)
    )

    before = pa.total_allocated_bytes()
    reader = _into_pyarrow_reader(batches, overwrite_schema=schema)
    retained = pa.total_allocated_bytes() - before
    assert retained < 16 * 1024 * 1024, retained
    total_rows = sum(batch.num_rows for batch in reader)
    assert total_rows == 2048


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("old_value_type", "bad_value"),
    [
        (pa.float32(), 1e100),
        (pa.string(), 123),
    ],
    ids=["float32_overflow", "string_coercion"],
)
async def test_overwrite_map_iterator_rejects_lossy_cast_past_lookahead(
    overwrite_table, old_value_type, bad_value
):
    schema = pa.schema(
        [("id", pa.int64()), ("value", pa.map_(pa.int64(), old_value_type))]
    )
    batches = iter(
        [[{"id": i, "value": {}}] for i in range(10)]
        + [[{"id": 10, "value": {8: bad_value}}]]
    )

    with pytest.raises((ValueError, RuntimeError)):
        await overwrite_table(schema, batches)


@pytest.mark.asyncio
async def test_overwrite_map_iterator_allows_lossless_cast_past_lookahead(
    write_overwrite,
):
    schema = pa.schema(
        [("id", pa.int64()), ("value", pa.map_(pa.int64(), pa.float32()))]
    )
    batches = iter(
        [[{"id": i, "value": {}}] for i in range(10)]
        + [[{"id": 10, "value": {8: 1.5}}]]
    )

    actual_schema, actual_rows = await write_overwrite(schema, batches)

    assert actual_schema.field("value").type == pa.map_(pa.int64(), pa.float32())
    rows_by_id = {row["id"]: row["value"] for row in actual_rows}
    assert rows_by_id[10] == [(8, 1.5)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("map_kind", "key_field", "item_field", "non_empty", "expected_non_empty"),
    [
        (
            "string_json",
            pa.field(
                "key", pa.string(), nullable=False, metadata={b"custom_key": b"1"}
            ),
            _json_field("value"),
            {"b": {"y": 2}},
            [("b", {"y": 2})],
        ),
        (
            "string_string",
            pa.field(
                "key", pa.string(), nullable=False, metadata={b"custom_key": b"1"}
            ),
            pa.field("value", pa.string()),
            {"b": "val"},
            [("b", "val")],
        ),
        (
            "int64_string",
            pa.field("key", pa.int64(), nullable=False, metadata={b"custom_key": b"1"}),
            pa.field("value", pa.string()),
            {8: "val"},
            [(8, "val")],
        ),
    ],
    ids=["string_json", "string_string", "int64_string"],
)
@pytest.mark.parametrize(
    "input_kind",
    ["rows", "empty_then_non_empty", "null_then_non_empty"],
)
async def test_overwrite_preserves_map_key_field_metadata(
    write_overwrite,
    map_kind,
    key_field,
    item_field,
    non_empty,
    expected_non_empty,
    input_kind,
):
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("m", pa.map_(key_field, item_field)),
        ]
    )
    if input_kind == "rows":
        data = [{"id": 2, "m": non_empty}]
        expected_rows = [{"id": 2, "m": expected_non_empty}]
    elif input_kind == "empty_then_non_empty":
        data = iter([[{"id": 1, "m": {}}], [{"id": 2, "m": non_empty}]])
        expected_rows = [
            {"id": 1, "m": []},
            {"id": 2, "m": expected_non_empty},
        ]
    else:
        data = iter([[{"id": 1, "m": None}], [{"id": 2, "m": non_empty}]])
        expected_rows = [
            {"id": 1, "m": None},
            {"id": 2, "m": expected_non_empty},
        ]

    actual_schema, actual_rows = await write_overwrite(schema, data)

    actual_type = actual_schema.field("m").type
    assert pa.types.is_map(actual_type)
    assert actual_type.key_field.equals(key_field, check_metadata=True)
    if map_kind == "string_json":
        assert (actual_type.item_field.metadata or {}).get(
            b"ARROW:extension:name"
        ) == b"lance.json"
    else:
        assert actual_type.item_field.type == item_field.type
    assert sorted(actual_rows, key=lambda row: row["id"]) == expected_rows


@pytest.mark.asyncio
@pytest.mark.parametrize("input_kind", ["rows", "iterator"])
async def test_overwrite_map_json_key_allows_binary_replacement(
    write_overwrite, input_kind
):
    json_key = pa.field(
        "key",
        pa.string(),
        nullable=False,
        metadata={"ARROW:extension:name": "arrow.json"},
    )
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("m", pa.map_(json_key, pa.field("value", pa.string()))),
        ]
    )
    if input_kind == "iterator":
        data = iter([[{"id": 1, "m": {}}], [{"id": 2, "m": [(b"\xff", "v")]}]])
        expected_rows = [
            {"id": 1, "m": []},
            {"id": 2, "m": [(b"\xff", "v")]},
        ]
    else:
        data = [{"id": 2, "m": [(b"\xff", "v")]}]
        expected_rows = [{"id": 2, "m": [(b"\xff", "v")]}]

    actual_schema, actual_rows = await write_overwrite(schema, data)

    actual_type = actual_schema.field("m").type
    assert actual_type == pa.map_(pa.large_binary(), pa.string())
    assert actual_type.key_field.metadata is None
    assert sorted(actual_rows, key=lambda row: row["id"]) == expected_rows
