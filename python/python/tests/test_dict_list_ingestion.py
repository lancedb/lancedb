# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import pandas as pd
import pyarrow as pa
import pytest

import lancedb
from lancedb.arrow import to_arrow
from lancedb.db import AsyncConnection, DBConnection


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("mode", ["append", "overwrite"])
def test_add_preserves_later_dict_fields(
    mem_db: DBConnection, reverse: bool, mode: str
):
    schema = pa.schema({"id": pa.int64(), "note": pa.string()})
    table = mem_db.create_table("example", schema=schema)
    rows = [{"id": 1}, {"id": 2, "note": "keep me"}]
    if reverse:
        rows = list(reversed(rows))
    snapshot = [dict(row) for row in rows]

    table.add(rows, mode=mode)

    assert rows == snapshot
    assert table.to_arrow().sort_by("id").to_pylist() == [
        {"id": 1, "note": None},
        {"id": 2, "note": "keep me"},
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("reverse", [False, True])
async def test_async_add_and_merge_insert_preserve_later_dict_fields(
    mem_db_async: AsyncConnection, reverse: bool
):
    schema = pa.schema({"id": pa.int64(), "note": pa.string()})
    rows = [{"id": 1}, {"id": 2, "note": "keep me"}]
    if reverse:
        rows = list(reversed(rows))

    add_table = await mem_db_async.create_table("async_add", schema=schema)
    await add_table.add(rows)
    assert (await add_table.to_arrow()).sort_by("id").to_pylist() == [
        {"id": 1, "note": None},
        {"id": 2, "note": "keep me"},
    ]

    merge_table = await mem_db_async.create_table("async_merge", schema=schema)
    await merge_table.merge_insert("id").when_not_matched_insert_all().execute(rows)
    assert (await merge_table.to_arrow()).sort_by("id").to_pylist() == [
        {"id": 1, "note": None},
        {"id": 2, "note": "keep me"},
    ]


def test_add_preserves_later_dict_fields_via_sanitize_and_iterator(
    mem_db: DBConnection,
):
    schema = pa.schema(
        {
            "id": pa.int64(),
            "vector": pa.list_(pa.float32(), 2),
            "note": pa.string(),
        }
    )
    table = mem_db.create_table("sanitized", schema=schema)
    rows = [
        {"id": 1, "vector": [1.0, 2.0]},
        {"id": 2, "vector": [3.0, 4.0], "note": "keep me"},
    ]
    table.add(rows, on_bad_vectors="drop")
    table.add(
        iter(
            [
                [
                    {"id": 3, "vector": [5.0, 6.0]},
                    {"id": 4, "vector": [7.0, 8.0], "note": "from iter"},
                ]
            ]
        )
    )

    assert table.to_arrow().sort_by("id").to_pylist() == [
        {"id": 1, "vector": [1.0, 2.0], "note": None},
        {"id": 2, "vector": [3.0, 4.0], "note": "keep me"},
        {"id": 3, "vector": [5.0, 6.0], "note": None},
        {"id": 4, "vector": [7.0, 8.0], "note": "from iter"},
    ]


@pytest.mark.parametrize("reverse", [False, True])
def test_merge_insert_preserves_later_dict_fields_and_omitted_columns(
    mem_db: DBConnection, reverse: bool
):
    schema = pa.schema({"id": pa.int64(), "note": pa.string(), "other": pa.string()})
    table = mem_db.create_table(
        "example",
        [{"id": 1, "note": "old1", "other": "keep1"}],
        schema=schema,
    )
    rows = [{"id": 1}, {"id": 2, "note": "keep me"}]
    if reverse:
        rows = list(reversed(rows))

    (
        table.merge_insert("id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(rows)
    )

    # `note` from row 2 is kept while `other` (omitted from all rows) is preserved.
    assert table.to_arrow().sort_by("id").to_pylist() == [
        {"id": 1, "note": None, "other": "keep1"},
        {"id": 2, "note": "keep me", "other": None},
    ]


@pytest.mark.parametrize("with_schema", [True, False])
@pytest.mark.parametrize("reverse", [False, True])
def test_create_table_preserves_later_dict_fields(
    mem_db: DBConnection, with_schema: bool, reverse: bool
):
    schema = pa.schema({"id": pa.int64(), "note": pa.string()}) if with_schema else None
    rows = [{"id": 1}, {"id": 2, "note": "keep me"}]
    if reverse:
        rows = list(reversed(rows))

    table = mem_db.create_table("example", rows, schema=schema)

    assert table.to_arrow().sort_by("id").to_pylist() == [
        {"id": 1, "note": None},
        {"id": 2, "note": "keep me"},
    ]


def test_create_table_with_schema_rejects_completely_omitted_column(
    mem_db: DBConnection,
):
    schema = pa.schema({"id": pa.int64(), "note": pa.string()})
    with pytest.raises(ValueError, match="different number of columns"):
        mem_db.create_table("example", [{"id": 1}, {"id": 2}], schema=schema)


def test_later_dict_fields_special_types_and_errors(mem_db: DBConnection):
    # Empty first dictionary preserves keys introduced in later rows.
    assert to_arrow([{}, {"id": 2, "note": "keep me"}]).to_pylist() == [
        {"id": None, "note": None},
        {"id": 2, "note": "keep me"},
    ]

    # uint64 overflow in a later row.
    u64_table = mem_db.create_table(
        "u64", schema=pa.schema({"id": pa.int64(), "big": pa.uint64()})
    )
    u64_table.add([{"id": 1}, {"id": 2, "big": 2**63}])
    assert u64_table.to_arrow().sort_by("id").to_pylist() == [
        {"id": 1, "big": None},
        {"id": 2, "big": 2**63},
    ]

    # Nanosecond timestamp in a later row.
    ns_ts = pd.Timestamp("2024-01-01 00:00:00.123456789")
    ts_table = mem_db.create_table(
        "ts", schema=pa.schema({"id": pa.int64(), "ts": pa.timestamp("ns")})
    )
    ts_table.add([{"id": 1}, {"id": 2, "ts": ns_ts}])
    stored = ts_table.to_arrow().sort_by("id").column("ts").cast(pa.int64()).to_pylist()
    assert stored == [None, ns_ts.value]

    # Blob in first row + non-blob field only in later row.
    blob_table = mem_db.create_table(
        "blobs",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                lancedb.blob("payload", nullable=True),
                pa.field("note", pa.string()),
            ]
        ),
    )
    blob_table.add([{"id": 1, "payload": b"abc"}, {"id": 2, "note": "keep me"}])
    notes = blob_table.to_arrow().sort_by("id").column("note").to_pylist()
    assert notes == [None, "keep me"]

    # Unexpected field in a later row is rejected rather than silently dropped.
    narrow = mem_db.create_table("narrow", schema=pa.schema({"id": pa.int64()}))
    with pytest.raises((RuntimeError, ValueError)):
        narrow.add([{"id": 1}, {"id": 2, "extra": "unexpected"}])
