# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import hashlib
import json

import lancedb
import pyarrow as pa
import pytest
from lancedb.integrations import TableRef
from lancedb.permutation import Permutation, permutation_builder
from lancedb.schema import blob, blob_uri_array
from utils import MockPermutationServer, mock_remote_table


def test_table_ref_snapshot_digest_and_retention(tmp_db, tmp_path):
    table = tmp_db.create_table("training", [{"id": 1}])
    ref = TableRef.from_source(table)
    assert table.tags.list() == {}
    assert ref.provenance["num_rows"] == 1

    spec = {
        "kind": "table",
        "uri": str(tmp_path.resolve()),
        "namespace": [],
        "name": "training",
        "branch": "main",
        "version": 1,
    }
    canonical = json.dumps(spec, sort_keys=True, separators=(",", ":")).encode()
    assert ref.spec == spec
    assert ref.digest == hashlib.sha256(canonical).hexdigest()

    pinned = TableRef.from_source(table, pin=True)
    assert pinned.retention == {"tag": "_pin-main-v1"}
    assert TableRef.from_source(table, pin=True) == pinned
    custom = TableRef.from_source(table, pin="experiment")
    assert TableRef.from_source(table, pin="experiment") == custom
    assert custom.digest == pinned.digest == ref.digest
    assert {name: tag["version"] for name, tag in table.tags.list().items()} == {
        "_pin-main-v1": 1,
        "experiment": 1,
    }

    table.add([{"id": 2}])
    with pytest.raises(ValueError, match="different table version or branch"):
        TableRef.from_source(table, pin="experiment")
    assert table.tags.get_version("experiment") == 1
    assert TableRef.from_source(table).digest != ref.digest
    restored = TableRef.from_dict(json.loads(json.dumps(ref.to_dict())))
    assert restored.open_table(db=lancedb.connect(tmp_path)).to_arrow().to_pylist() == [
        {"id": 1}
    ]
    assert table.version == 2

    altered = ref.to_dict()
    altered["provenance"]["num_rows"] = 99
    file_path = tmp_path.as_uri().removeprefix("file://")
    altered["spec"]["uri"] = (
        f"file://demo-user@localhost{file_path}?token=sentinel#fragment"
    )
    normalized = TableRef.from_dict(altered)
    assert normalized.spec == spec
    assert normalized.digest == ref.digest
    assert normalized.provenance["num_rows"] == 99
    altered["spec"]["version"] = 2
    with pytest.raises(ValueError, match="digest does not match"):
        TableRef.from_dict(altered)
    assert ref.spec == spec


def test_table_ref_preserves_branch_and_checks_existing_tag_branch(tmp_db):
    table = tmp_db.create_table("training", [{"id": 1}])
    other = table.branches.create("experiment")
    other.add([{"id": 20}])
    table.add([{"id": 2}])
    table.tags.create("custom", table.version)
    assert other.version == table.version

    ref = TableRef.from_source(other, pin=True)
    assert ref.spec["branch"] == "experiment"
    assert ref.retention == {"tag": f"_pin-experiment-v{other.version}"}
    assert TableRef.from_source(other, pin=True) == ref
    with pytest.raises(ValueError, match="different table version or branch"):
        TableRef.from_source(other, pin="custom")

    other.add([{"id": 30}])
    restored = TableRef.from_dict(ref.to_dict()).open_table(db=tmp_db)
    assert restored.current_branch() == "experiment"
    assert restored.to_arrow().to_pylist() == [{"id": 1}, {"id": 20}]


def test_table_ref_records_published_function_provenance(tmp_db, tmp_path):
    first = {
        "name": "embed",
        "namespace_path": ["ml"],
        "object_id": "fn-first",
        "location": "objects/function-embed",
        "version": "2",
        "manifest_digest": "sha256:abcd",
    }
    second = {
        "name": "embed",
        "object_id": "fn-second",
        "location": "objects/other-function-embed",
        "version": "2",
        "manifest_digest": "sha256:ef01",
    }
    bindings = {
        "version": 2,
        "bindings": [
            {
                "binding_id": "fb-1",
                "function": second,
                "literal_inputs": [{"parameter": "token", "value": "private-value"}],
            }
        ],
    }

    def output_field(name, ordinal, producers=None):
        metadata = {
            b"computed_column.function.binding_id": b"fb-1",
            b"computed_column.function.output_ordinal": str(ordinal).encode(),
        }
        if producers is not None:
            metadata[b"computed_refresh.producer_versions"] = json.dumps(
                producers
            ).encode()
        return pa.field(name, pa.int64(), metadata=metadata)

    schema = pa.schema(
        [
            output_field("mixed", 0, [first, second]),
            output_field("legacy", 1),
            output_field("empty", 2, []),
            output_field("__assignment", 2**32 - 1, [second]),
            blob("asset"),
        ],
        metadata={b"lancedb::function_bindings": json.dumps(bindings).encode()},
    )
    asset = tmp_path / "asset.bin"
    asset.write_bytes(b"data")
    data = pa.Table.from_arrays(
        [[1], [1], [1], [1], blob_uri_array([asset.as_uri()])], schema=schema
    )
    lance = pytest.importorskip("lance")
    # Simulate the stored Arrow metadata that Function publication writes.
    lance.write_dataset(
        data,
        tmp_path / "training.lance",
        data_storage_version="2.2",
        allow_external_blob_outside_bases=True,
    )
    ref = TableRef.from_source(tmp_db.open_table("training"))

    def binding(ordinal):
        return {"binding_id": "fb-1", "output_ordinal": ordinal, "function": second}

    assert ref.provenance == {
        "num_rows": 1,
        "function_columns": {
            "mixed": {"binding": binding(0), "producer_versions": [first, second]},
            "legacy": {"binding": binding(1)},
            "empty": {"binding": binding(2), "producer_versions": []},
        },
        "may_reference_external_blobs": True,
    }
    serialized = json.dumps(ref.to_dict())
    assert "private-value" not in serialized
    assert asset.as_uri() not in serialized


def test_table_ref_distinguishes_namespace_connections(tmp_path):
    first = lancedb.connect_namespace("dir", {"root": str(tmp_path / "first")})
    second = lancedb.connect_namespace("dir", {"root": str(tmp_path / "second")})
    for db, row in ((first, 1), (second, 2)):
        db.create_namespace(["ml"])
        db.create_table("training", [{"id": row}], namespace_path=["ml"])
    ref = TableRef.from_source(first.open_table("training", namespace_path=["ml"]))
    other = TableRef.from_source(second.open_table("training", namespace_path=["ml"]))
    assert ref.spec["namespace"] == ["ml"]
    assert ref.digest != other.digest
    with pytest.raises(ValueError, match="does not match the location"):
        ref.open_table(db=second)
    assert ref.open_table(db=first).to_arrow().to_pylist() == [{"id": 1}]


def test_table_ref_permutation_round_trip(tmp_path):
    db = lancedb.connect(tmp_path / "source")
    plans = lancedb.connect(tmp_path / "plans")
    base = db.create_table("training", pa.table({"id": range(12)}))
    plan = (
        permutation_builder(base)
        .split_sequential(fixed=2)
        .persist(plans, "splits")
        .execute()
    )
    base.add([{"id": 100}])
    source = (
        Permutation.from_tables(base, plan, split=1)
        .select_columns({"z": "id + 100", "a": "id"})
        .with_skip(2)
        .with_take(2)
    )
    ref = TableRef.from_source(source, pin=True)
    assert ref.spec["version"] == 1
    assert ref.spec["permutation"]["split"] == 1
    assert ref.spec["permutation"]["version"] == 1
    assert ref.provenance["num_rows"] == 2
    assert ref.retention == {"tag": "_pin-main-v1", "permutation_tag": "_pin-main-v1"}
    assert plans.open_table("splits").tags.get_version("_pin-main-v1") == 1

    plans.open_table("splits").delete("true")
    wire = json.loads(json.dumps(ref.to_dict(), sort_keys=True))
    reopened = TableRef.from_dict(wire).open_permutation(
        db=lancedb.connect(db.uri), permutation_db=lancedb.connect(plans.uri)
    )
    assert reopened.column_names == ["z", "a"]
    assert reopened.take_offsets([0, 1]) == [{"z": 108, "a": 8}, {"z": 109, "a": 9}]


def test_table_ref_enterprise_base_and_embedded_plan(tmp_db):
    server = MockPermutationServer()
    with mock_remote_table(server) as base:
        plan = (
            permutation_builder(base)
            .split_sequential(fixed=2)
            .persist(tmp_db, "splits")
            .execute()
        )
        source = Permutation.from_tables(base, plan, 1).with_skip(1).with_take(2)
        server.publish_version(2, range(100, 108))
        ref = TableRef.from_source(source)
        assert ref.spec["version"] == 1
        assert ref.spec["uri"] == "db://dev"
        assert "api_key" not in json.dumps(ref.to_dict())
        new_db = lancedb.connect(
            "db://dev", api_key="other", host_override=ref.spec["endpoint"]
        )
        restored = TableRef.from_dict(ref.to_dict()).open_permutation(
            db=new_db, permutation_db=tmp_db
        )
        assert restored.take_offsets([1, 0]) == [{"id": 6}, {"id": 5}]
        assert server.takes[-1]["version"] == 1


def test_table_ref_rejects_unpersisted_permutation(tmp_db):
    table = tmp_db.create_table("training", [{"id": 1}, {"id": 2}])
    plan = permutation_builder(table).execute()
    with pytest.raises(ValueError, match="memory:// cannot be reopened"):
        TableRef.from_source(Permutation.from_tables(table, plan), pin=True)
    assert table.tags.list() == {}

    identity = Permutation.identity(table).with_take(1)
    ref = TableRef.from_source(identity)
    assert ref.open_permutation(db=tmp_db).take_offsets([0]) == [{"id": 1}]
