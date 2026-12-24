# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Tests for table editions and features."""

import lancedb
import pytest

DATA = [{"id": 1}, {"id": 2}]


def test_create_with_an_edition_and_features(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "events", DATA, edition="16", features=["stable_row_ids"]
    )
    assert table.features == "16 +stable_row_ids"
    assert table.min_lance_version == "16.0"
    assert db.open_table("events").features == "16 +stable_row_ids"


def test_update_features(tmp_path):
    table = lancedb.connect(tmp_path).create_table("events", DATA, edition="14")
    assert table.features == "14"

    assert table.update_features(enable=["stable_row_ids"]) == "14 +stable_row_ids"
    assert table.update_features(edition="16") == "16 +stable_row_ids"
    assert table.features == "16 +stable_row_ids"
    assert table.count_rows() == 2

    with pytest.raises(Exception, match="stable_row_ids"):
        table.update_features(disable=["stable_row_ids"])
    with pytest.raises(Exception, match="Unknown feature 'row_lineage_v2'"):
        table.update_features(enable=["row_lineage_v2"])
    with pytest.raises(TypeError, match="list of feature names"):
        table.update_features(enable="stable_row_ids")


def test_writes_keep_the_features(tmp_path):
    table = lancedb.connect(tmp_path).create_table("events", DATA, edition="16")
    table.add([{"id": 3}])
    table.update(where="id = 3", values={"id": 4})
    table.delete("id = 1")
    table.optimize()
    assert table.features == "16"


@pytest.mark.asyncio
async def test_async_features(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("events", DATA, edition="16")
    assert await table.features() == "16"
    assert await table.min_lance_version() == "16.0"
    updated = await table.update_features(enable=["stable_row_ids"])
    assert updated == "16 +stable_row_ids"
    assert await table.features() == updated


def test_namespace_connection(tmp_path):
    db = lancedb.connect_namespace("dir", {"root": str(tmp_path)})
    table = db.create_table("events", DATA, edition="16", features=["stable_row_ids"])
    assert table.features == "16 +stable_row_ids"
