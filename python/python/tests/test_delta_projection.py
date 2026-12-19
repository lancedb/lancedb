# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import inspect

import lancedb
import pyarrow as pa
import pytest


_SYSTEM_COLUMNS = [
    "_rowid",
    "_row_created_at_version",
    "_row_last_updated_at_version",
]


async def _resolve(value):
    return await value if inspect.isawaitable(value) else value


async def _read(reader):
    reader = await _resolve(reader)
    result = await _resolve(reader.read_all())
    if isinstance(result, pa.Table):
        return result
    return pa.Table.from_batches(result, schema=reader.schema)


@pytest.mark.asyncio
@pytest.mark.parametrize("async_api", [False, True], ids=["sync", "async"])
async def test_delta_projected_rows(tmp_path, async_api):
    db = (
        await lancedb.connect_async(tmp_path)
        if async_api
        else lancedb.connect(tmp_path)
    )
    table = await _resolve(
        db.create_table(
            "events",
            [{"id": i, "label": str(i), "payload": b"image"} for i in (1, 2)],
            storage_options={"new_table_enable_stable_row_ids": "true"},
        )
    )
    await _resolve(table.add([{"id": 3, "label": "3", "payload": b"image"}]))
    if async_api:
        await table.update({"label": "updated"}, where="id = 1")
    else:
        table.update(where="id = 1", values={"label": "updated"})
    await _resolve(table.delete("id = 2"))

    delta = await _resolve(table.delta(1))
    assert delta.end_version == 4
    # Later writes do not change the pinned row set or schema used by a projection.
    await _resolve(table.add([{"id": 4, "label": "4", "payload": b"image"}]))

    columns = ["label", "id"]
    for reader, expected_ids in (
        (delta.inserted_rows, [3]),
        (delta.updated_rows, [1]),
        (delta.upserted_rows, [1, 3]),
    ):
        default = (await _read(reader())).sort_by("id")
        selected = (await _read(reader(columns=tuple(columns)))).sort_by("id")
        assert selected.column_names == columns + _SYSTEM_COLUMNS
        assert selected["id"].to_pylist() == expected_ids
        assert selected.equals(default.select(columns + _SYSTEM_COLUMNS))
        assert default["payload"].to_pylist() == [b"image"] * len(expected_ids)
        assert (await _read(reader(columns=None))).schema == default.schema

        metadata_only = await _read(reader(columns=[]))
        assert metadata_only.column_names == _SYSTEM_COLUMNS
        assert metadata_only.num_rows == len(expected_ids)
        assert metadata_only.sort_by("_rowid").equals(
            default.select(_SYSTEM_COLUMNS).sort_by("_rowid")
        )

    deleted = await _read(delta.deleted_row_ids())
    assert deleted.column_names == ["_rowid"]
    assert deleted.num_rows == 1

    with pytest.raises(ValueError, match="not found"):
        await _read(delta.inserted_rows(columns=["missing"]))
    with pytest.raises(ValueError, match="Duplicate column name"):
        await _read(delta.updated_rows(columns=["id", "id"]))
    with pytest.raises(TypeError, match="sequence of column names"):
        await _read(delta.upserted_rows(columns="id"))


@pytest.mark.parametrize("stable_row_ids", [False, True], ids=["no-row-ids", "stable"])
def test_delta_projected_empty_range(tmp_path, stable_row_ids):
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "events",
        [{"id": 1, "Display score": "literal", "profile": {"score": 8, "zone": 3}}],
        storage_options={
            "new_table_enable_stable_row_ids": str(stable_row_ids).lower()
        },
    )
    begin = table.version
    table.add(
        [
            {
                "id": 2,
                "Display score": "still literal",
                "profile": {"score": 9, "zone": 4},
            }
        ]
    )
    selected = ["Display score", "profile.zone"]
    empty = table.delta(table.version, table.version)
    for reader in (empty.inserted_rows, empty.updated_rows, empty.upserted_rows):
        rows = reader(columns=selected).read_all()
        assert rows.num_rows == 0
        assert rows.column_names == selected + _SYSTEM_COLUMNS
        assert rows.schema.field("Display score").type == pa.string()
        assert rows.schema.field("profile.zone").type == pa.int64()
        assert reader(columns=[]).read_all().column_names == _SYSTEM_COLUMNS
        assert reader().read_all().num_rows == 0

    changed = table.delta(begin)
    if stable_row_ids:
        rows = changed.inserted_rows(columns=selected).read_all()
        assert rows["Display score"].to_pylist() == ["still literal"]
        assert rows["profile.zone"].to_pylist() == [4]
        assert rows.schema == empty.inserted_rows(columns=selected).schema
    else:
        with pytest.raises(ValueError, match="stable row ids"):
            changed.inserted_rows(columns=selected)

    with pytest.raises(ValueError, match="not found"):
        empty.upserted_rows(columns=["missing"])
    with pytest.raises(ValueError, match="Duplicate column name"):
        empty.upserted_rows(columns=["id", "id"])
