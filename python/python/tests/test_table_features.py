# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Tests for table editions and features."""

import json
from urllib.parse import parse_qs, urlparse

import lancedb
import pyarrow as pa
import pytest

from test_remote_db import mock_lancedb_connection

DATA = [{"id": 1}, {"id": 2}]


def test_create_with_an_edition_and_features(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("events", DATA, edition="17", features=["stable_row_ids"])
    assert table.features == "17 +stable_row_ids"
    assert table.min_lance_version == "17.0"
    assert db.open_table("events").features == "17 +stable_row_ids"


def test_tables_have_no_edition_by_default(tmp_path):
    table = lancedb.connect(tmp_path).create_table("events", DATA)
    assert table.features == "no edition"
    assert table.min_lance_version == "1.0"


def test_update_features(tmp_path):
    table = lancedb.connect(tmp_path).create_table("events", DATA)

    # Scalar indexes on a table with stable row IDs need row_addr_indices.
    assert (
        table.update_features(enable=["stable_row_ids"])
        == "no edition +stable_row_ids +row_addr_indices"
    )
    assert table.update_features(edition="17") == "17 +stable_row_ids"
    assert table.features == "17 +stable_row_ids"
    assert table.count_rows() == 2

    with pytest.raises(Exception, match="stable_row_ids"):
        table.update_features(disable=["stable_row_ids"])
    with pytest.raises(Exception, match="Unknown feature 'row_lineage_v2'"):
        table.update_features(enable=["row_lineage_v2"])
    with pytest.raises(TypeError, match="list of feature names"):
        table.update_features(enable="stable_row_ids")


def test_writes_keep_the_features(tmp_path):
    table = lancedb.connect(tmp_path).create_table("events", DATA, edition="17")
    table.add([{"id": 3}])
    table.update(where="id = 3", values={"id": 4})
    table.delete("id = 1")
    table.optimize()
    assert table.features == "17"


@pytest.mark.asyncio
async def test_async_features(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("events", DATA, edition="17")
    assert await table.features() == "17"
    assert await table.min_lance_version() == "17.0"
    updated = await table.update_features(enable=["stable_row_ids"])
    assert updated == "17 +stable_row_ids"
    assert await table.features() == updated


def test_namespace_connection(tmp_path):
    db = lancedb.connect_namespace("dir", {"root": str(tmp_path)})
    table = db.create_table("events", DATA, edition="17", features=["stable_row_ids"])
    assert table.features == "17 +stable_row_ids"


def test_exist_ok_does_not_ignore_features(tmp_path):
    db = lancedb.connect(tmp_path)
    db.create_table("events", DATA)
    with pytest.raises(Exception, match="already exists, needs feature"):
        db.create_table("events", DATA, edition="17", exist_ok=True)
    assert db.create_table("events", DATA, exist_ok=True).features == "no edition"


@pytest.mark.parametrize("data", [DATA, None])
def test_remote_forwards_edition_and_features(data):
    requests = []

    def handler(request):
        length = int(request.headers.get("Content-Length") or 0)
        body = request.rfile.read(length) if length else b""
        requests.append((request.path, body))
        request.send_response(200)
        request.send_header("Content-Type", "application/json")
        request.send_header("x-lancedb-table-features", "1")
        request.end_headers()
        features = "17 +stable_row_ids"
        request.wfile.write(
            json.dumps(
                {
                    "version": 1,
                    "schema": {"fields": []},
                    "features": features,
                    "file_version": "2.2",
                    "min_lance_version": "17.0",
                }
            ).encode()
        )

    schema = pa.schema([pa.field("id", pa.int64())])
    with mock_lancedb_connection(handler) as db:
        table = db.create_table(
            "events", data, schema=schema, edition="17", features=["stable_row_ids"]
        )
        assert table.features == "17 +stable_row_ids"
        assert table.min_lance_version == "17.0"
        table.update_features(edition="17", enable=["stable_row_ids"])

    query = parse_qs(urlparse(requests[0][0]).query)
    assert query["edition"] == ["17"]
    assert query["features"] == ["stable_row_ids"]
    path, body = requests[-1]
    assert path == "/v1/table/events/features/"
    assert json.loads(body) == {
        "edition": "17",
        "enable": ["stable_row_ids"],
        "disable": [],
    }


@pytest.mark.asyncio
async def test_async_namespace_connection(tmp_path):
    db = lancedb.connect_namespace_async("dir", {"root": str(tmp_path)})
    table = await db.create_table("events", DATA, edition="17")
    assert await table.features() == "17"
