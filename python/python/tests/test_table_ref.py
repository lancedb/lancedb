# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import hashlib
import json

import lancedb
import pyarrow as pa
import pytest
from lancedb.integrations import TableRef
from lancedb.permutation import Permutation, permutation_builder
from lancedb.remote.errors import HttpError
from lancedb.schema import blob, blob_uri_array
from utils import (
    ARROW_FILE_CONTENT_TYPE,
    MockPermutationServer,
    arrow_file_bytes,
    mock_remote_table,
)


class _SnapshotServer(MockPermutationServer):
    def __init__(self, field=None):
        super().__init__()
        self.field = field if field is not None else pa.field("id", pa.int64(), False)
        self.snapshot_identities = {1: "v1:" + "a" * 64, 2: "v1:" + "b" * 64}
        self.snapshot_versions = []

    def __call__(self, request):
        if request.path.endswith("/describe/"):
            body = self._read_body(request)
            version = body.get("version") or self.latest_version
            return self._json(
                request,
                {
                    "version": version,
                    "schema": {
                        "fields": [
                            {
                                "name": self.field.name,
                                "type": {"type": str(self.field.type)},
                                "nullable": self.field.nullable,
                            }
                        ]
                    },
                },
            )
        return super().__call__(request)

    def _query(self, request, body):
        if (body.get("filter") or "").lower() != "false":
            return super()._query(request, body)
        columns = body.get("columns")
        if isinstance(columns, dict) and self.field.name not in columns.values():
            request.send_error(400, "Scans must request at least one column")
            return
        if isinstance(columns, list) and self.field.name not in columns:
            request.send_error(400, "Column not found")
            return
        version = body["version"]
        self.snapshot_versions.append(version)
        payload = arrow_file_bytes(pa.schema([self.field]).empty_table())
        request.send_response(200)
        request.send_header("Content-Type", ARROW_FILE_CONTENT_TYPE)
        request.send_header("Content-Length", str(len(payload)))
        request.send_header("x-lancedb-query-version", str(version))
        identity = self.snapshot_identities[version]
        if identity is not None:
            request.send_header("x-lancedb-query-snapshot", identity)
        request.end_headers()
        request.wfile.write(payload)


def _redigest(wire):
    canonical = json.dumps(wire["spec"], sort_keys=True, separators=(",", ":"))
    wire["digest"] = hashlib.sha256(canonical.encode()).hexdigest()


def test_table_ref_snapshot_digest_and_retention(tmp_db, tmp_path):
    table = tmp_db.create_table("training", [{"id": 1}])
    ref = TableRef.from_source(table)
    assert table.tags.list() == {}
    assert ref.provenance["num_rows"] == 1

    snapshot_identity = ref.spec["snapshot_identity"]
    assert snapshot_identity.startswith("tx:1:")
    spec = {
        "kind": "table",
        "uri": str(tmp_path.resolve()),
        "namespace": [],
        "name": "training",
        "branch": "main",
        "version": 1,
        "snapshot_identity": snapshot_identity,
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
    table.tags.update("experiment", table.version)
    restored = TableRef.from_dict(json.loads(json.dumps(custom.to_dict())))
    assert restored.digest == ref.digest
    assert restored.retention == {"tag": "experiment"}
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


def test_table_ref_rejects_recreated_base_in_same_session(tmp_path):
    db = lancedb.connect(tmp_path, session=lancedb.Session())
    old = TableRef.from_source(db.create_table("training", [{"id": 1}]), pin=True)
    db.drop_table("training")
    new = TableRef.from_source(db.create_table("training", [{"id": 999}]), pin=True)
    assert old.spec["version"] == new.spec["version"] == 1
    assert old.retention == new.retention
    assert old.digest != new.digest
    with pytest.raises(ValueError, match="snapshot identity mismatch for 'training'"):
        TableRef.from_dict(old.to_dict()).open_table(db=db)
    assert new.open_table(db=db).to_arrow().to_pylist() == [{"id": 999}]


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


def test_table_ref_pins_slash_branch_without_collision(tmp_db):
    table = tmp_db.create_table("training", [{"id": 1}])
    slash_branch = table.branches.create("feat/exp1")
    slash_branch.add([{"id": 20}])
    dash_branch = table.branches.create("feat-exp1", from_version=1)
    dash_branch.add([{"id": 21}])
    nested_branch = table.branches.create("feat/exp-1", from_version=1)
    nested_branch.add([{"id": 22}])
    alt_nested_branch = table.branches.create("feat-exp/1", from_version=1)
    alt_nested_branch.add([{"id": 23}])

    assert (
        slash_branch.version
        == dash_branch.version
        == nested_branch.version
        == alt_nested_branch.version
    )

    slash_ref = TableRef.from_source(slash_branch, pin=True)
    slash_tag = slash_ref.retention["tag"]
    assert slash_ref.spec["branch"] == "feat/exp1"
    assert slash_tag.startswith("_pin_b-feat-exp1-")
    assert slash_tag.endswith(f"-v{slash_branch.version}")
    assert TableRef.from_source(slash_branch, pin=True) == slash_ref

    dash_ref = TableRef.from_source(dash_branch, pin=True)
    dash_tag = dash_ref.retention["tag"]
    assert dash_tag == f"_pin-feat-exp1-v{dash_branch.version}"

    digest = hashlib.sha256(b"feat/exp1").hexdigest()[:12]
    digest_branch = table.branches.create(f"feat-exp1-{digest}", from_version=1)
    digest_branch.add([{"id": 24}])
    prefixed_digest_branch = table.branches.create(
        f"b-feat-exp1-{digest}", from_version=1
    )
    prefixed_digest_branch.add([{"id": 25}])
    digest_ref = TableRef.from_source(digest_branch, pin=True)
    prefixed_digest_ref = TableRef.from_source(prefixed_digest_branch, pin=True)
    digest_tag = digest_ref.retention["tag"]
    prefixed_digest_tag = prefixed_digest_ref.retention["tag"]
    assert digest_tag == f"_pin-feat-exp1-{digest}-v{digest_branch.version}"
    assert (
        prefixed_digest_tag
        == f"_pin-b-feat-exp1-{digest}-v{prefixed_digest_branch.version}"
    )

    nested_tag = TableRef.from_source(nested_branch, pin=True).retention["tag"]
    alt_nested_tag = TableRef.from_source(alt_nested_branch, pin=True).retention["tag"]
    assert (
        len(
            {
                slash_tag,
                dash_tag,
                digest_tag,
                prefixed_digest_tag,
                nested_tag,
                alt_nested_tag,
            }
        )
        == 6
    )

    tags = table.tags.list()
    assert tags[slash_tag]["version"] == slash_branch.version
    assert tags[dash_tag]["version"] == dash_branch.version
    assert tags[digest_tag]["version"] == digest_branch.version
    assert tags[prefixed_digest_tag]["version"] == prefixed_digest_branch.version
    assert tags[nested_tag]["version"] == nested_branch.version
    assert tags[alt_nested_tag]["version"] == alt_nested_branch.version

    slash_branch.add([{"id": 30}])
    restored = TableRef.from_dict(slash_ref.to_dict()).open_table(db=tmp_db)
    assert restored.current_branch() == "feat/exp1"
    assert restored.to_arrow().to_pylist() == [{"id": 1}, {"id": 20}]
    restored_digest = TableRef.from_dict(digest_ref.to_dict()).open_table(db=tmp_db)
    assert restored_digest.current_branch() == f"feat-exp1-{digest}"
    assert restored_digest.to_arrow().to_pylist() == [{"id": 1}, {"id": 24}]
    restored_prefixed = TableRef.from_dict(prefixed_digest_ref.to_dict()).open_table(
        db=tmp_db
    )
    assert restored_prefixed.current_branch() == f"b-feat-exp1-{digest}"
    assert restored_prefixed.to_arrow().to_pylist() == [{"id": 1}, {"id": 25}]


def test_table_ref_preserves_unicode_branch_pin_tag(tmp_db):
    table = tmp_db.create_table("training", [{"id": 1}])
    unicode_branch = table.branches.create("café")
    unicode_branch.add([{"id": 40}])

    ref = TableRef.from_source(unicode_branch, pin=True)
    assert ref.spec["branch"] == "café"
    assert ref.retention == {"tag": f"_pin-café-v{unicode_branch.version}"}

    unicode_branch.add([{"id": 41}])
    restored = TableRef.from_dict(ref.to_dict()).open_table(db=tmp_db)
    assert restored.current_branch() == "café"
    assert restored.to_arrow().to_pylist() == [{"id": 1}, {"id": 40}]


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

    current = TableRef.from_source(base).spec
    wire["spec"].update(
        version=current["version"], snapshot_identity=current["snapshot_identity"]
    )
    _redigest(wire)
    with pytest.raises(
        ValueError, match="base version differs from the permutation plan"
    ):
        TableRef.from_dict(wire).open_permutation(db=db, permutation_db=plans)


def test_table_ref_rejects_identity_permutation_with_stale_count(tmp_db):
    base = tmp_db.create_table("identity_snapshot", [{"id": 1}, {"id": 2}])
    source = Permutation.identity(base)
    base.add([{"id": 3}])

    assert source.num_rows == 2
    with pytest.raises(ValueError, match="identity permutation row count differs"):
        TableRef.from_source(source)

    current = Permutation.identity(base)
    ref = TableRef.from_source(current)
    assert ref.spec["version"] == 2
    assert ref.provenance["num_rows"] == current.num_rows == 3


def test_table_ref_rejects_recreated_permutation_plan(tmp_path):
    db = lancedb.connect(tmp_path / "base")
    plans = lancedb.connect(tmp_path / "plans", session=lancedb.Session())
    base = db.create_table("training", pa.table({"id": range(8)}))
    plan = (
        permutation_builder(base)
        .split_sequential(fixed=2)
        .persist(plans, "splits")
        .execute()
    )
    source = Permutation.from_tables(base, plan)
    recorded = TableRef.from_source(source)
    wire = recorded.to_dict()
    for section in ("base", "plan"):
        incomplete = recorded.to_dict()
        coords = (
            incomplete["spec"]
            if section == "base"
            else incomplete["spec"]["permutation"]
        )
        del coords["snapshot_identity"]
        _redigest(incomplete)
        with pytest.raises(ValueError, match="snapshot_identity"):
            TableRef.from_dict(incomplete)

    assert recorded.open_permutation(db=db, permutation_db=plans).take_offsets(
        [0, 1]
    ) == [{"id": 0}, {"id": 1}]
    reversed_plan = plan.to_arrow().take(pa.array(range(7, -1, -1)))
    plans.drop_table("splits")
    replacement = plans.create_table("splits", reversed_plan)
    fresh = TableRef.from_source(Permutation.from_tables(base, replacement))
    assert (
        fresh.spec["permutation"]["version"]
        == recorded.spec["permutation"]["version"]
        == 1
    )
    assert fresh.digest != recorded.digest
    with pytest.raises(ValueError, match="snapshot identity mismatch for 'splits'"):
        TableRef.from_dict(wire).open_permutation(db=db, permutation_db=plans)
    assert fresh.open_permutation(db=db, permutation_db=plans).take_offsets([0, 1]) == [
        {"id": 3},
        {"id": 2},
    ]


@pytest.mark.parametrize("persisted", [False, True])
def test_table_ref_permutation_slice_boundaries(tmp_db, persisted):
    table = tmp_db.create_table("training", pa.table({"id": range(6)}))
    if persisted:
        plan = (
            permutation_builder(table)
            .split_sequential(fixed=2)
            .persist(tmp_db, "splits")
            .execute()
        )
        perm = Permutation.from_tables(table, plan, 1)
    else:
        perm = Permutation.identity(table)
    rows = perm.num_rows

    with pytest.raises(ValueError, match="Limit is greater"):
        perm.with_take(rows + 1)
    with pytest.raises(ValueError, match="Offset is greater"):
        perm.with_skip(rows + 1)
    for limit in (2, 2**64 - 1):
        with pytest.raises(ValueError, match=r"Offset \+ limit is greater"):
            perm.with_skip(rows - 1).with_take(limit)

    for offset, limit, expected in ((rows - 1, 1, [{"id": 5}]), (rows, 0, [])):
        source = perm.with_skip(offset).with_take(limit)
        ref = TableRef.from_source(source)
        opened = TableRef.from_dict(ref.to_dict()).open_permutation(db=tmp_db)
        assert ref.spec["offset"] == offset
        assert ref.spec["limit"] == limit
        assert (
            ref.provenance["num_rows"]
            == source.num_rows
            == opened.num_rows
            == len(expected)
        )
        positions = list(range(len(expected)))
        assert (
            source.take_offsets(positions) == opened.take_offsets(positions) == expected
        )


def test_table_ref_rejects_legacy_plan_after_base_moves(tmp_path):
    db = lancedb.connect(
        tmp_path, storage_options={"new_table_enable_stable_row_ids": "true"}
    )
    base = db.create_table("training", pa.table({"id": range(4)}))
    current_plan = permutation_builder(base).execute().to_arrow()
    legacy_plan = db.create_table("splits", current_plan.replace_schema_metadata({}))
    source = Permutation.from_tables(base, legacy_plan)
    assert source.base_version is None
    assert source.take_offsets([0]) == [{"id": 0}]
    base.update(values_sql={"id": "id + 100"})
    assert base.version == 2
    assert source.take_offsets([0]) == [{"id": 100}]
    with pytest.raises(ValueError, match="does not record a base version"):
        TableRef.from_source(source, pin=True)
    assert base.tags.list() == {}
    assert legacy_plan.tags.list() == {}


@pytest.mark.parametrize(
    ("kind", "fields", "message"),
    [
        ("table", {"selection": ["id"]}, "only table coordinates"),
        ("table", {"offset": 0}, "only table coordinates"),
        ("permutation", {"filter": "id = 1"}, "cannot include filter"),
        (
            "streaming",
            {"limit": 0, "streaming": {"num_splits": 1, "shuffle": False}},
            "cannot include offset or limit",
        ),
        (
            "streaming",
            {
                "streaming": {
                    "num_splits": 1,
                    "shuffle": True,
                    "max_shuffle_distance": 5,
                }
            },
            "Block shuffle options require block_size",
        ),
        (
            "streaming",
            {
                "streaming": {
                    "num_splits": 1,
                    "shuffle": True,
                    "block_size": 2,
                    "reshuffle_splits_per_epoch": False,
                }
            },
            "cannot include reshuffle_splits_per_epoch",
        ),
        (
            "streaming",
            {
                "streaming": {
                    "num_splits": 1,
                    "shuffle": False,
                    "reshuffle_splits_per_epoch": False,
                }
            },
            "Shuffle options require shuffle=True",
        ),
    ],
)
def test_table_ref_rejects_fields_ignored_by_selected_kind(
    tmp_db, kind, fields, message
):
    base = tmp_db.create_table("training", [{"id": 1}])
    wire = TableRef.from_source(base).to_dict()
    wire["spec"].update(kind=kind, **fields)
    _redigest(wire)
    with pytest.raises(ValueError, match=message):
        TableRef.from_dict(wire)


def test_table_ref_streaming_keeps_reshuffle_splits_per_epoch(tmp_db):
    pytest.importorskip("torch")
    from lancedb.streaming import StreamingDataset

    table = tmp_db.create_table("training", pa.table({"id": range(32)}))

    def capture(**kwargs):
        source = StreamingDataset(
            table, num_splits=4, shuffle_seed=7, epoch=2, **kwargs
        )
        return source, TableRef.from_source(source)

    source, ref = capture(reshuffle_splits_per_epoch=False)
    opened = TableRef.from_dict(ref.to_dict())._open_streaming(
        db=tmp_db, permutation_db=None
    )
    assert ref.spec["streaming"]["reshuffle_splits_per_epoch"] is False
    assert list(opened) == list(source)

    # Refs of default datasets do not mention the option, so digests are stable.
    _, default_ref = capture()
    assert "reshuffle_splits_per_epoch" not in default_ref.spec["streaming"]
    assert default_ref.digest != ref.digest
    _, sequential_ref = capture(shuffle=False, reshuffle_splits_per_epoch=False)
    assert "reshuffle_splits_per_epoch" not in sequential_ref.spec["streaming"]


def test_table_ref_enterprise_capture_and_reopen_pinned_text_table():
    field = pa.field("training text", pa.string())
    server = _SnapshotServer(field)
    server.publish_version(2, range(100, 110))
    with mock_remote_table(server) as table:
        table.checkout(1)
        ref = TableRef.from_source(table)
        assert ref.spec["version"] == 1
        assert ref.spec["snapshot_identity"] == server.snapshot_identities[1]
        assert ref.provenance["num_rows"] == 8

        db = lancedb.connect(
            "db://dev", api_key="other", host_override=ref.spec["endpoint"]
        )
        reopened = TableRef.from_dict(ref.to_dict()).open_table(db=db)
        assert reopened.version == 1
        assert reopened.schema == pa.schema([field])
        assert reopened.count_rows() == 8
    assert server.snapshot_versions == [1, 1]


def test_table_ref_enterprise_base_and_embedded_plan(tmp_db):
    server = _SnapshotServer()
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
        assert server.snapshot_versions == [1, 1]

        server.publish_version(1, range(8))
        server.snapshot_identities[1] = "v1:" + "c" * 64
        new_base = new_db.open_table(server.name)
        new_source = (
            Permutation.from_tables(new_base, plan, 1).with_skip(1).with_take(2)
        )
        new_ref = TableRef.from_source(new_source)
        assert new_ref.spec == {
            **ref.spec,
            "snapshot_identity": server.snapshot_identities[1],
        }
        assert new_ref.digest != ref.digest
        with pytest.raises(
            ValueError, match="snapshot identity mismatch for 'remote_data'"
        ):
            TableRef.from_dict(ref.to_dict()).open_permutation(
                db=new_db, permutation_db=tmp_db
            )


def test_table_ref_requires_authoritative_enterprise_snapshot():
    server = _SnapshotServer()
    with mock_remote_table(server) as table:
        server.snapshot_identities[1] = None
        with pytest.raises(NotImplementedError, match="x-lancedb-query-snapshot"):
            TableRef.from_source(table, pin=True)
    assert server.snapshot_versions == [1]


def test_table_ref_enterprise_pin_reports_existing_tag_branch():
    class TaggedTable(_SnapshotServer):
        def __call__(self, request):
            if request.path.endswith("/tags/list/"):
                self._read_body(request)
                return self._json(
                    request,
                    {
                        "custom": {
                            "version": 1,
                            "branch": "experiment",
                            "manifestSize": 32,
                        }
                    },
                )
            if request.path.endswith("/tags/version/"):
                assert self._read_body(request) == {"tag": "custom"}
                return self._json(request, {"version": 1, "branch": "experiment"})
            return super().__call__(request)

    with mock_remote_table(TaggedTable()) as table:
        with pytest.raises(
            ValueError, match="belongs to branch 'experiment'.*scoped to branch 'main'"
        ):
            TableRef.from_source(table, pin="custom")


def test_table_ref_enterprise_pin_preserves_create_error():
    class ReadOnlyTable(_SnapshotServer):
        listed = False

        def __call__(self, request):
            if request.path.endswith("/tags/list/") and not self.listed:
                self._read_body(request)
                self.listed = True
                return self._json(request, {})
            if request.path.endswith(("/tags/create/", "/tags/list/")):
                self._read_body(request)
                request.send_response(403)
                request.end_headers()
                message = (
                    b"tag creation denied"
                    if request.path.endswith("/tags/create/")
                    else b"tag list denied"
                )
                request.wfile.write(message)
                return
            return super().__call__(request)

    with mock_remote_table(ReadOnlyTable()) as table:
        with pytest.raises(HttpError, match="tag creation denied"):
            TableRef.from_source(table, pin="custom")


def test_table_ref_rejects_unpersisted_permutation(tmp_db):
    table = tmp_db.create_table("training", [{"id": 1}, {"id": 2}])
    plan = permutation_builder(table).execute()
    with pytest.raises(ValueError, match="memory:// cannot be reopened"):
        TableRef.from_source(Permutation.from_tables(table, plan), pin=True)
    assert table.tags.list() == {}

    identity = Permutation.identity(table).with_take(1)
    ref = TableRef.from_source(identity)
    assert ref.open_permutation(db=tmp_db).take_offsets([0]) == [{"id": 1}]
