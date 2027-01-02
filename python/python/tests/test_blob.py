# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import asyncio
import ctypes
import io
import operator
import subprocess
import sys
import textwrap
import types
from contextlib import suppress

import pyarrow as pa
import pyarrow.compute as pc
import pytest

import lancedb
from lancedb import _blob as blob_module
from lancedb import schema as schema_module
from lancedb._blob import (
    _normalize_blob_row_ids,
    _set_blob_column,
    blob_v2_projection_sources,
    read_row_ids_from_hits,
    stash_auto_row_ids,
)
from lancedb.expr import col
from lancedb.index import FTS
from lancedb.query import AsyncQuery, Query
from lancedb.rerankers import Reranker
from lancedb.rerankers.rrf import RRFReranker
from lancedb.schema import blob_column_paths, blob_v2_column_paths
from test_eager_collector import _CountingInnerProxy


_HIDE_LANCE_BLOB = """\
import importlib.abc
import sys

class _MissingLanceBlob(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path, target=None):
        if fullname == "lance.blob" or fullname.startswith("lance.blob."):
            raise ModuleNotFoundError(fullname, name="lance.blob")

sys.modules.pop("lance.blob", None)
sys.meta_path.insert(0, _MissingLanceBlob())
"""


def _blob_table(name, rows):
    db = lancedb.connect("memory:///")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = db.create_table(name, schema=schema)
    table.add(rows)
    return table


def _blob_array(name, values):
    blob_type = lancedb.blob(name).type
    storage_type = blob_type.storage_type
    storage = pa.StructArray.from_arrays(
        [
            pa.array(values, type=pa.large_binary()),
            pa.array([None] * len(values), type=pa.string()),
            pa.array([None] * len(values), type=pa.uint64()),
            pa.array([None] * len(values), type=pa.uint64()),
        ],
        fields=list(storage_type),
    )
    return pa.ExtensionArray.from_storage(blob_type, storage)


def _blob_layout_data(rows, with_ranges, *, as_extension=True):
    field = lancedb.blob("image")
    storage_type = field.type.storage_type
    if not with_ranges or not as_extension:
        storage_type = pa.struct(list(storage_type)[: (4 if with_ranges else 2)])
        field = pa.field(
            "image",
            storage_type,
            metadata={"ARROW:extension:name": "lance.blob.v2"},
        )
    images = pa.array([row["image"] for row in rows], type=storage_type)
    if isinstance(field.type, pa.ExtensionType):
        images = pa.ExtensionArray.from_storage(field.type, images)
    return pa.Table.from_arrays(
        [pa.array([row["id"] for row in rows], type=pa.int64()), images],
        schema=pa.schema([pa.field("id", pa.int64()), field]),
    )


def _row_ids_by_id(table):
    hits = table.search().with_row_id(True).limit(1000).to_arrow()
    assert "_rowid" in hits.column_names
    return dict(zip(hits["id"].to_pylist(), hits["_rowid"].to_pylist()))


_MISSING_PHYSICAL_ROW_IDS = "row ids but some do not exist in the table"


def _assert_missing_blob_row_ids(exc_info, expected=_MISSING_PHYSICAL_ROW_IDS):
    message = str(exc_info.value)
    assert expected in message
    assert "rowaddr" not in message
    assert "fragment" not in message


def _assert_fetch_apis_reject_missing_row_ids(table, row_ids, *, expected=None):
    if expected is None:
        expected = f"{_MISSING_PHYSICAL_ROW_IDS}; first missing row ids: [{row_ids[0]}]"
    with pytest.raises(ValueError) as exc_info:
        table.fetch_blobs("image", row_ids)
    _assert_missing_blob_row_ids(exc_info, expected)
    with pytest.raises(ValueError) as exc_info:
        table.fetch_blob_files("image", row_ids)
    _assert_missing_blob_row_ids(exc_info, expected)
    with pytest.raises(ValueError) as exc_info:
        table.fetch_blob_ranges("image", [(row_id, 0, 1) for row_id in row_ids])
    _assert_missing_blob_row_ids(exc_info, expected)


def test_blob_factory_declares_v2_field():
    LanceBlobType = pytest.importorskip("lance.blob").BlobType
    field = lancedb.blob("image")
    assert isinstance(field.type, pa.ExtensionType)
    assert field.type.extension_name == "lance.blob.v2"
    assert lancedb.BlobType is LanceBlobType
    assert type(field.type) is LanceBlobType


def test_blob_thresholds_land_in_field_metadata():
    field = lancedb.blob(
        "payload",
        inline_size_threshold=8 * 1024,
        dedicated_size_threshold=1 << 20,
        pack_file_size_threshold=1 << 26,
    )
    assert field.type.extension_name == "lance.blob.v2"
    metadata = field.metadata
    assert metadata[b"lance-encoding:blob-inline-size-threshold"] == b"8192"
    assert metadata[b"lance-encoding:blob-dedicated-size-threshold"] == b"1048576"
    assert metadata[b"lance-encoding:blob-pack-file-size-threshold"] == b"67108864"


def test_blob_without_thresholds_has_no_threshold_metadata():
    field = lancedb.blob("image")
    metadata = field.metadata or {}
    assert not any(b"threshold" in key for key in metadata)


@pytest.mark.parametrize("nullable", [False, True])
@pytest.mark.parametrize(
    "thresholds",
    [
        {},
        {"inline_size_threshold": 0},
        {"inline_size_threshold": 8192},
        {"dedicated_size_threshold": 1 << 20},
        {"pack_file_size_threshold": 1 << 26},
        {
            "inline_size_threshold": 8192,
            "dedicated_size_threshold": 1 << 20,
            "pack_file_size_threshold": 1 << 26,
        },
        {
            "inline_size_threshold": ctypes.c_size_t(-1).value,
            "dedicated_size_threshold": ctypes.c_size_t(-1).value,
            "pack_file_size_threshold": ctypes.c_size_t(-1).value,
        },
    ],
)
def test_blob_thresholds_match_pylance(monkeypatch, nullable, thresholds):
    lance = pytest.importorskip("lance")
    LanceBlobType = pytest.importorskip("lance.blob").BlobType
    expected = lance.blob_field("payload", nullable=nullable, **thresholds)
    actual = lancedb.blob("payload", nullable=nullable, **thresholds)
    assert type(actual.type) is LanceBlobType
    assert actual.equals(expected, check_metadata=True)

    # Both extension classes must encode the same Arrow field on the wire.
    monkeypatch.setattr(
        schema_module, "_resolve_blob_type", lambda: schema_module._FallbackBlobType
    )
    fallback = lancedb.blob("payload", nullable=nullable, **thresholds)
    assert pa.schema([fallback]).serialize() == pa.schema([expected]).serialize()


def test_blob_thresholds_are_validated():
    with pytest.raises(ValueError, match="inline_size_threshold must be non-negative"):
        lancedb.blob("payload", inline_size_threshold=-1)
    with pytest.raises(ValueError, match="dedicated_size_threshold must be positive"):
        lancedb.blob("payload", dedicated_size_threshold=0)
    with pytest.raises(ValueError, match="pack_file_size_threshold must be positive"):
        lancedb.blob("payload", pack_file_size_threshold=0)
    with pytest.raises(TypeError, match="inline_size_threshold must be an int"):
        lancedb.blob("payload", inline_size_threshold="8192")


def test_blob_type_works_without_pylance():
    script = _HIDE_LANCE_BLOB + textwrap.dedent(
        """\
        import lancedb
        import pyarrow as pa

        field = lancedb.blob("image")
        if not isinstance(field.type, pa.ExtensionType):
            raise SystemExit("expected an extension type")
        if field.type.extension_name != "lance.blob.v2":
            raise SystemExit(field.type.extension_name)
        if lancedb.BlobType is not type(field.type):
            raise SystemExit("BlobType is not the field type class")
        if lancedb.BlobType.__module__ != "lancedb.schema":
            raise SystemExit(lancedb.BlobType.__module__)

        db = lancedb.connect("memory:///")
        table = db.create_table(
            "images",
            schema=pa.schema([pa.field("id", pa.int64()), field]),
        )
        table.add([{"id": 1, "image": b"hello"}])
        result = (
            table.merge_insert("id")
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute([{"id": 1, "image": b"updated"}, {"id": 2, "image": b"inserted"}])
        )
        if result.num_updated_rows != 1 or result.num_inserted_rows != 1:
            raise SystemExit(
                f"merge_insert rows updated={result.num_updated_rows} "
                f"inserted={result.num_inserted_rows}"
            )
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.parametrize("with_pylance", [False, True])
def test_local_schema_restores_blob_extensions(tmp_path, use_async, with_pylance):
    db = lancedb.connect(tmp_path)
    db.create_table(
        "images",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                lancedb.blob("image", nullable=False, inline_size_threshold=8192),
            ],
            metadata={"schema-key": "schema-value"},
        ),
    )

    # Reopening must restore the type before blob() or pylance registers it in
    # the reader process, including when pylance is not installed.
    script = textwrap.dedent(
        """\
        import asyncio
        import importlib.abc
        import sys
        import pyarrow as pa

        if sys.argv[3] == "False":
            class NoLance(importlib.abc.MetaPathFinder):
                def find_spec(self, fullname, path, target=None):
                    if fullname == "lance" or fullname.startswith("lance."):
                        raise ModuleNotFoundError(fullname, name="lance")
            sys.meta_path.insert(0, NoLance())
        import lancedb

        assert "lance.blob" not in sys.modules

        async def read_schema():
            db = await lancedb.connect_async(sys.argv[1])
            table = await db.open_table("images")
            return await table.schema()

        if sys.argv[2] == "True":
            schema = asyncio.run(read_schema())
        else:
            schema = lancedb.connect(sys.argv[1]).open_table("images").schema

        image = schema.field("image")
        assert isinstance(image.type, pa.ExtensionType), image
        assert image.type == lancedb.blob("x").type
        assert type(image.type) is lancedb.BlobType
        assert not image.nullable
        assert image.metadata == {
            b"lance-encoding:blob-inline-size-threshold": b"8192"
        }
        assert schema.field("id") == pa.field("id", pa.int64())
        assert schema.metadata == {
            b"schema-key": b"schema-value",
            b"lance.blob.managed": b"true",
        }
        """
    )
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            script,
            str(tmp_path),
            str(use_async),
            str(with_pylance),
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


def test_blob_resolves_pylance_type_without_eager_import():
    pytest.importorskip("lance.blob")
    script = textwrap.dedent(
        """\
        import sys
        import lancedb

        if "lance.blob" in sys.modules:
            raise SystemExit("import lancedb imported lance.blob")
        field = lancedb.blob("image")
        from lance.blob import BlobType

        if type(field.type) is not BlobType:
            raise SystemExit(f"{type(field.type)} is not {BlobType}")
        import lance

        image = lance.blob_array([b"x"])
        if type(image.type) is not BlobType:
            raise SystemExit("blob_array used a different class")
        if type(image.type) is not type(field.type):
            raise SystemExit("field and array classes differ")
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_blob_fallback_fails_if_name_already_registered():
    script = _HIDE_LANCE_BLOB + textwrap.dedent(
        """\
        import pyarrow as pa

        class OtherBlobType(pa.ExtensionType):
            def __init__(self):
                super().__init__(
                    pa.struct([pa.field("data", pa.large_binary())]),
                    "lance.blob.v2",
                )

            def __arrow_ext_serialize__(self):
                return b""

            @classmethod
            def __arrow_ext_deserialize__(cls, storage_type, serialized):
                return cls()

        pa.register_extension_type(OtherBlobType())
        import lancedb

        try:
            lancedb.blob("image")
        except ValueError as err:
            if "already registered" not in str(err):
                raise SystemExit(err)
        else:
            raise SystemExit("expected ValueError")
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_blob_type_rejects_competing_registration_with_pylance():
    pytest.importorskip("lance.blob")
    script = textwrap.dedent(
        """\
        import pyarrow as pa
        import pyarrow.ipc

        class OtherBlobType(pa.ExtensionType):
            def __init__(self):
                super().__init__(
                    pa.struct(
                        [
                            pa.field("data", pa.large_binary()),
                            pa.field("uri", pa.utf8()),
                            pa.field("position", pa.uint64()),
                            pa.field("size", pa.uint64()),
                        ]
                    ),
                    "lance.blob.v2",
                )

            def __arrow_ext_serialize__(self):
                return b""

            @classmethod
            def __arrow_ext_deserialize__(cls, storage_type, serialized):
                return cls()

        pa.register_extension_type(OtherBlobType())

        from lance.blob import BlobType

        if BlobType is OtherBlobType:
            raise SystemExit("pylance BlobType was replaced")
        schema = pa.schema([pa.field("value", BlobType())])
        restored = pa.ipc.read_schema(schema.serialize())
        if type(restored.field("value").type) is not OtherBlobType:
            raise SystemExit(type(restored.field("value").type))

        import lancedb

        try:
            lancedb.blob("image")
        except ValueError as err:
            if "__main__.OtherBlobType" not in str(err):
                raise SystemExit(err)
        else:
            raise SystemExit("expected ValueError")
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_blob_v2_column_paths_include_list_children():
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("info", pa.struct([lancedb.blob("blob")])),
            pa.field("images", pa.list_(lancedb.blob("image"))),
            pa.field("large_images", pa.large_list(lancedb.blob("large_image"))),
            pa.field(
                "fixed_images",
                pa.list_(lancedb.blob("fixed_image"), list_size=2),
            ),
        ]
    )

    assert blob_v2_column_paths(schema) == [
        "info.blob",
        "images.image",
        "large_images.large_image",
        "fixed_images.fixed_image",
    ]


def test_blob_v2_projection_sources_use_typed_column_name():
    schema = pa.schema([lancedb.blob("blob")])

    assert blob_v2_projection_sources(schema, {"blob_alias": col("blob")}) == {
        "blob_alias": "blob"
    }


def test_blob_v2_projection_sources_include_selected_struct():
    schema = pa.schema(
        [
            pa.field(
                "info", pa.struct([pa.field("name", pa.string()), lancedb.blob("blob")])
            )
        ]
    )

    assert blob_v2_projection_sources(schema, ["info"]) == {"info.blob": "info.blob"}
    assert blob_v2_projection_sources(schema, {"renamed": "info"}) == {
        "renamed.blob": "info.blob"
    }


@pytest.mark.parametrize("parent_path", ["info", "outer.info"])
def test_set_blob_column_missing_nested_field_raises(parent_path):
    row = {"name": "first"}
    for name in reversed(parent_path.split(".")):
        row = {name: row}
    table = pa.Table.from_pylist([row])
    blobs = pa.array([b"hello"], type=pa.large_binary())

    with pytest.raises(KeyError) as exc_info:
        _set_blob_column(table, f"{parent_path}.blob", blobs)

    assert parent_path in str(exc_info.value)
    assert "'blob'" in str(exc_info.value)


def test_set_blob_column_preserves_nullability_and_metadata():
    from lancedb.schema import is_blob_v2_field

    user_meta = {b"custom": b"value"}
    meta = {
        **user_meta,
        b"ARROW:extension:name": b"lance.blob.v2",
        b"ARROW:extension:metadata": b"{}",
    }
    top_schema = pa.schema(
        [pa.field("blob", pa.binary(), nullable=False, metadata=meta)]
    )
    top_table = pa.Table.from_arrays(
        [pa.array([b"desc"], type=pa.binary())], schema=top_schema
    )
    blobs = pa.array([b"hello"], type=pa.large_binary())
    updated_top = _set_blob_column(top_table, "blob", blobs)
    top_field = updated_top.schema.field("blob")
    assert top_field.type == pa.large_binary()
    assert top_field.nullable is False
    assert top_field.metadata == user_meta
    assert not is_blob_v2_field(top_field)

    nested_schema = pa.schema(
        [
            pa.field(
                "info",
                pa.struct(
                    [pa.field("blob", pa.binary(), nullable=False, metadata=meta)]
                ),
            )
        ]
    )
    nested_table = pa.Table.from_arrays(
        [
            pa.StructArray.from_arrays(
                [pa.array([b"desc"], type=pa.binary())],
                fields=[pa.field("blob", pa.binary(), nullable=False, metadata=meta)],
            )
        ],
        schema=nested_schema,
    )
    updated_nested = _set_blob_column(nested_table, "info.blob", blobs)
    nested_field = updated_nested.schema.field("info").type.field("blob")
    assert nested_field.type == pa.large_binary()
    assert nested_field.nullable is False
    assert nested_field.metadata == user_meta
    assert not is_blob_v2_field(nested_field)


def _nested_blob_table(db, name):
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field(
                "info", pa.struct([pa.field("name", pa.string()), lancedb.blob("blob")])
            ),
        ]
    )
    table = db.create_table(name, schema=schema)
    info = pa.StructArray.from_arrays(
        [
            pa.array(["first", "second", "third"]),
            pa.array([b"hello", None, b"hidden"], type=pa.large_binary()),
        ],
        names=["name", "blob"],
        mask=pa.array([False, False, True]),
    )
    table.add(pa.table({"id": pa.array([0, 1, 2]), "info": info}))
    return table


def test_nested_blob_to_pandas_bytes(tmp_path):
    pytest.importorskip("pandas")
    table = _nested_blob_table(lancedb.connect(tmp_path), "nested_pandas_bytes")
    expected = [
        {"name": "first", "blob": b"hello"},
        {"name": "second", "blob": None},
        None,
    ]

    assert table.to_pandas(blob_mode="bytes")["info"].tolist() == expected
    assert table.search().to_pandas(blob_mode="bytes")["info"].tolist() == expected
    assert (
        table.search().select(["info"]).to_pandas(blob_mode="bytes")["info"].tolist()
        == expected
    )
    assert (
        table.search()
        .select({"renamed": "info"})
        .to_pandas(blob_mode="bytes")["renamed"]
        .tolist()
        == expected
    )
    assert table.search().select({"b": "info.blob"}).to_pandas(blob_mode="bytes")[
        "b"
    ].tolist() == [b"hello", None, None]
    empty_df = table.search().select([]).to_pandas(blob_mode="bytes")
    empty_arrow = table.search().select([]).to_arrow(blob_mode="bytes")
    assert list(empty_df.columns) == []
    assert len(empty_df) == 3
    assert empty_arrow.column_names == []
    assert empty_arrow.num_rows == 3


def test_to_arrow_and_to_list_blob_mode(tmp_path):
    table = _nested_blob_table(lancedb.connect(tmp_path), "arrow_blob_mode")
    expected = [
        {"name": "first", "blob": b"hello"},
        {"name": "second", "blob": None},
        None,
    ]

    assert table.to_arrow(blob_mode="bytes")["info"].to_pylist() == expected
    assert table.search().to_arrow(blob_mode="bytes")["info"].to_pylist() == expected
    assert table.search().to_list(blob_mode="bytes") == [
        {"id": 0, "info": expected[0]},
        {"id": 1, "info": expected[1]},
        {"id": 2, "info": expected[2]},
    ]
    assert table.search().select({"b": "info.blob"}).to_list(blob_mode="bytes") == [
        {"b": b"hello"},
        {"b": None},
        {"b": None},
    ]
    assert table.search().select(["id", "info.blob"]).to_list(blob_mode="bytes") == [
        {"id": 0, "info.blob": b"hello"},
        {"id": 1, "info.blob": None},
        {"id": 2, "info.blob": None},
    ]
    assert table.search().select({"x.y": "info"}).to_list(blob_mode="bytes") == [
        {"x.y": expected[0]},
        {"x.y": expected[1]},
        {"x.y": expected[2]},
    ]
    assert table.search().select([]).to_list(blob_mode="bytes") == [{}, {}, {}]
    empty_default = table.search().select([]).to_arrow()
    assert empty_default.column_names == []
    assert empty_default.num_rows == 3
    # A flat non-blob column named like the nested blob path keeps its values.
    shadowed = table.search().select({"info": "info", "info.blob": "id"})
    assert [row["info.blob"] for row in shadowed.to_list()] == [0, 1, 2]
    assert [row["info"] for row in shadowed.to_list(blob_mode="bytes")] == expected
    with pytest.raises(ValueError, match="both produce blob column 'info.blob'"):
        table.search().select(["info", "info.blob"]).to_list(blob_mode="bytes")

    default_blob = table.search().select({"b": "info.blob"}).to_list()[0]["b"]
    assert isinstance(default_blob, dict)
    lazy = table.to_arrow(blob_mode="lazy")["info"].to_pylist()
    assert table.to_arrow()["info"].to_pylist() == lazy
    lazy_descriptor = lazy[0]["blob"]
    assert "_lance_row_id" in lazy_descriptor
    lazy_descriptor.pop("_lance_row_id")
    descriptions = table.to_arrow(blob_mode="descriptions")["info"].to_pylist()
    assert descriptions[0]["blob"] == lazy_descriptor
    assert (
        table.search().to_list(blob_mode="descriptions")[0]["info"]["blob"]
        == lazy_descriptor
    )

    with pytest.raises(ValueError, match="blob_mode must be one of"):
        table.to_arrow(blob_mode="handles")
    with pytest.raises(ValueError, match="blob_mode must be one of"):
        table.search().to_list(blob_mode="handles")


@pytest.mark.asyncio
async def test_async_to_arrow_and_to_list_blob_mode(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table(
        "async_arrow_blob_mode",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field(
                    "info",
                    pa.struct([pa.field("name", pa.string()), lancedb.blob("blob")]),
                ),
            ]
        ),
    )
    await table.add(
        pa.table(
            {
                "id": pa.array([0, 1]),
                "info": pa.StructArray.from_arrays(
                    [
                        pa.array(["first", "second"]),
                        pa.array([b"hello", None], type=pa.large_binary()),
                    ],
                    names=["name", "blob"],
                ),
            }
        )
    )
    expected = [
        {"name": "first", "blob": b"hello"},
        {"name": "second", "blob": None},
    ]

    assert (await table.to_arrow(blob_mode="bytes"))["info"].to_pylist() == expected
    assert (await table.query().to_arrow(blob_mode="bytes"))[
        "info"
    ].to_pylist() == expected
    assert await table.query().to_list(blob_mode="bytes") == [
        {"id": 0, "info": expected[0]},
        {"id": 1, "info": expected[1]},
    ]
    default_blob = (await table.query().select({"b": "info.blob"}).to_list())[0]["b"]
    assert isinstance(default_blob, dict)
    descriptions = await table.to_arrow(blob_mode="descriptions")
    assert (
        "_lance_row_id"
        not in descriptions.schema.field("info").type.field("blob").type.names
    )


def test_vector_query_to_arrow_blob_mode_bytes(tmp_path):
    db = lancedb.connect(tmp_path)
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
            lancedb.blob("blob"),
        ]
    )
    table = db.create_table("vector_arrow_blob", schema=schema)
    table.add(
        [
            {"id": 1, "vector": [1.0, 0.0], "blob": b"one"},
            {"id": 2, "vector": [0.0, 1.0], "blob": b"two"},
        ]
    )
    table.add([{"id": 3, "vector": [0.9, 0.1], "blob": b"three"}])
    table.add([{"id": 4, "vector": [0.1, 0.9], "blob": None}])

    hits = table.search([0.0, 1.0]).limit(4).to_arrow(blob_mode="bytes").to_pylist()
    assert [(hit["id"], hit["blob"]) for hit in hits] == [
        (2, b"two"),
        (4, None),
        (3, b"three"),
        (1, b"one"),
    ]
    arrow = table.search([1.0, 0.0]).limit(1).to_arrow(blob_mode="bytes")
    assert arrow["blob"].to_pylist() == [b"one"]
    assert table.search([1.0, 0.0]).limit(1).to_list(blob_mode="bytes")[0]["blob"] == (
        b"one"
    )
    assert isinstance(
        table.search([1.0, 0.0]).limit(1).to_list()[0]["blob"],
        dict,
    )


@pytest.mark.asyncio
async def test_nested_blob_to_pandas_bytes_async(tmp_path):
    pytest.importorskip("pandas")
    db = await lancedb.connect_async(tmp_path)
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field(
                "info", pa.struct([pa.field("name", pa.string()), lancedb.blob("blob")])
            ),
        ]
    )
    table = await db.create_table("nested_pandas_bytes_async", schema=schema)
    await table.add(
        pa.table(
            {
                "id": pa.array([0, 1]),
                "info": pa.StructArray.from_arrays(
                    [
                        pa.array(["first", "second"]),
                        pa.array([b"hello", None], type=pa.large_binary()),
                    ],
                    names=["name", "blob"],
                ),
            }
        )
    )
    expected = [
        {"name": "first", "blob": b"hello"},
        {"name": "second", "blob": None},
    ]

    assert (await table.to_pandas(blob_mode="bytes"))["info"].tolist() == expected
    assert (await table.query().to_pandas(blob_mode="bytes"))[
        "info"
    ].tolist() == expected


def _legacy_v1_table(name):
    # Legacy v1 blob columns are only writable at file version <= 2.1.
    db = lancedb.connect(
        "memory:///", storage_options={"new_table_data_storage_version": "2.1"}
    )
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field(
                "legacy", pa.large_binary(), metadata={"lance-encoding:blob": "true"}
            ),
        ]
    )
    table = db.create_table(name, schema=schema)
    table.add([{"id": 1, "legacy": b"old"}])
    return table


def test_blob_v2_column_paths_exclude_legacy_metadata():
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            lancedb.blob("image"),
            pa.field(
                "legacy", pa.large_binary(), metadata={"lance-encoding:blob": "true"}
            ),
        ]
    )
    assert blob_v2_column_paths(schema) == ["image"]
    assert blob_column_paths(schema) == ["image", "legacy"]


def test_blob_v2_paths_match_blob_columns():
    table = _blob_table("paths_match", [{"id": 1, "image": b"x"}])
    assert blob_v2_column_paths(table.schema) == table.blob_columns()

    db = lancedb.connect("memory:///")
    info = pa.StructArray.from_arrays(
        [
            pa.array(["first"], type=pa.string()),
            _blob_array("blob", [b"nested"]),
        ],
        names=["name", "blob"],
    )
    data = pa.Table.from_arrays(
        [pa.array([1], type=pa.int64()), info],
        names=["id", "info"],
    )
    nested = db.create_table("nested_paths", data=data)
    assert blob_v2_column_paths(nested.schema) == nested.blob_columns()


def test_auto_row_id_stash_round_trip():
    table = _blob_table(
        "stash_round_trip",
        [{"id": 1, "image": b"alpha"}, {"id": 2, "image": b"beta"}],
    )
    hits = table.search().with_row_id(True).limit(10).to_arrow()
    row_ids = hits["_rowid"].to_pylist()

    stashed = stash_auto_row_ids(hits, ["image"])

    assert "_rowid" not in stashed.column_names
    assert stashed.schema.field("image").metadata == hits.schema.field("image").metadata
    assert read_row_ids_from_hits(stashed, "image") == row_ids


def _chunked(array, chunks):
    step = len(array) // chunks
    return pa.chunked_array(
        [array.slice(i * step, step) for i in range(chunks)], type=array.type
    )


def _with_row_ids(descriptor, row_ids):
    names = [field.name for field in descriptor.type]
    children = [
        pa.array(row_ids, pa.uint64())
        if name == "_lance_row_id"
        else descriptor.field(name)
        for name in names
    ]
    return pa.StructArray.from_arrays(children, names=names)


def test_aliased_blob_row_id_lookup_skips_unrelated_columns():
    rows = 1024
    chunks = 8
    table = _blob_table(
        "alias_row_id_lookup",
        [{"id": i, "image": b"blob-%d" % i} for i in range(rows)],
    )
    hits = table.search().select({"id": "id", "pic": "image"}).limit(rows).to_arrow()
    descriptor = hits["pic"].combine_chunks()
    ids = hits["id"].to_pylist()
    wide = pa.table(
        {
            "text": _chunked(pa.array(["x" * 1024] * rows), chunks),
            "vec": _chunked(
                pa.FixedSizeListArray.from_arrays(
                    pa.array([0.5] * (rows * 128), pa.float32()), 128
                ),
                chunks,
            ),
            "plain": _chunked(
                pa.StructArray.from_arrays([pa.array(range(rows))], names=["k"]),
                chunks,
            ),
            "pic": _chunked(descriptor, chunks),
        }
    )

    pool = pa.proxy_memory_pool(pa.default_memory_pool())
    previous = pa.default_memory_pool()
    pa.set_memory_pool(pool)
    try:
        blobs = table.fetch_blobs("image", wide).to_pylist()
        peak = pool.max_memory()
    finally:
        pa.set_memory_pool(previous)

    assert blobs == [b"blob-%d" % i for i in ids]
    # Combining the text and vector columns first allocated about 1 MiB here.
    assert peak < 256 * 1024


def test_aliased_blob_row_id_lookup_keeps_first_match_order():
    table = _blob_table(
        "alias_row_id_order",
        [{"id": i, "image": b"blob-%d" % i} for i in range(4)],
    )
    hits = table.search().select({"id": "id", "pic": "image"}).limit(4).to_arrow()
    descriptor = hits["pic"].combine_chunks()
    forward = hits["id"].to_pylist()
    reverse = forward[::-1]
    first = _with_row_ids(descriptor, forward)
    second = _with_row_ids(descriptor, reverse)
    no_row_id = pa.StructArray.from_arrays([pa.array(range(4))], names=["k"])
    wrapper = pa.StructArray.from_arrays([first], names=["inner"])

    def lookup(columns):
        tbl = pa.table({name: _chunked(col, 2) for name, col in columns})
        return table.fetch_blobs("image", tbl).to_pylist()

    expected = [b"blob-%d" % i for i in forward]
    flipped = [b"blob-%d" % i for i in reverse]
    assert lookup([("a", no_row_id), ("b", first), ("c", second)]) == expected
    assert lookup([("a", second), ("b", first)]) == flipped
    assert lookup([("a", no_row_id), ("w", wrapper), ("c", second)]) == expected
    assert (
        lookup(
            [
                ("a", no_row_id),
                ("w", pa.StructArray.from_arrays([no_row_id], names=["inner"])),
                ("c", second),
            ]
        )
        == flipped
    )


def test_blob_query_omits_auto_row_id():
    table = _blob_table("rowid", [{"id": 1, "image": b"x"}])
    hits = table.search().limit(10).to_arrow()
    assert "_rowid" not in hits.column_names


def test_blob_query_explicit_row_id_opt_in():
    table = _blob_table("explicit_rowid", [{"id": 1, "image": b"x"}])
    hits = table.search().with_row_id(True).limit(10).to_arrow()
    assert "_rowid" in hits.column_names


def test_table_to_pandas_descriptions_mode_omits_row_id():
    pytest.importorskip("pandas")
    table = _blob_table("descriptions_no_leak", [{"id": 1, "image": b"x"}])
    df = table.to_pandas(blob_mode="descriptions")
    descriptor = df["image"].iloc[0]
    assert "_lance_row_id" not in descriptor
    assert set(descriptor.keys()) == {"kind", "position", "size", "blob_id", "blob_uri"}


@pytest.mark.asyncio
async def test_async_table_to_pandas_descriptions_mode_omits_row_id():
    pytest.importorskip("pandas")
    db = await lancedb.connect_async("memory:///")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = await db.create_table("descriptions_no_leak_async", schema=schema)
    await table.add([{"id": 1, "image": b"x"}])
    df = await table.to_pandas(blob_mode="descriptions")
    descriptor = df["image"].iloc[0]
    assert "_lance_row_id" not in descriptor
    assert set(descriptor.keys()) == {"kind", "position", "size", "blob_id", "blob_uri"}


@pytest.mark.asyncio
async def test_async_calculated_select_does_not_read_every_blob_column():
    db = await lancedb.connect_async("memory:///calculated_select")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = await db.create_table("calculated_select", schema=schema)
    await table.add([{"id": 1, "image": b"hello"}])

    hits = await table.query().select({"next_id": col("id") + 1}).to_arrow()

    assert hits.column_names == ["next_id"]
    assert hits["next_id"].to_pylist() == [2]


@pytest.mark.asyncio
async def test_async_typed_blob_projection_preserves_source_column():
    db = await lancedb.connect_async("memory:///typed_blob_projection")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("blob")])
    table = await db.create_table("typed_blob_projection", schema=schema)
    await table.add([{"id": 1, "blob": b"alpha"}])

    hits = await table.query().select({"blob_alias": col("blob")}).to_arrow()

    assert "_lance_row_id" in hits.schema.field("blob_alias").type.names
    blobs = await table.fetch_blobs("blob", hits)
    assert blobs.to_pylist() == [b"alpha"]


@pytest.mark.asyncio
async def test_async_mixed_and_take_expr_blob_projection_preserves_column_names():
    db = await lancedb.connect_async("memory:///typed_blob_mixed_and_take")
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            lancedb.blob("BlobData"),
            lancedb.blob("my blob"),
        ]
    )
    table = await db.create_table("mixed_and_take", schema=schema)
    await table.add([{"id": 1, "BlobData": b"alpha", "my blob": b"beta"}])

    # Mixed Expr + str dict falls back to dynamic SQL in the inner query,
    # while blob projection tracking must still recognize Expr column names
    # (including mixed-case and space-containing column names).
    mixed_lazy = (
        await table.query()
        .select({"id": "id", "a": col("BlobData"), "b": col("my blob")})
        .to_arrow()
    )
    assert "_lance_row_id" in mixed_lazy.schema.field("a").type.names
    assert "_lance_row_id" in mixed_lazy.schema.field("b").type.names
    assert (await table.fetch_blobs("BlobData", mixed_lazy)).to_pylist() == [b"alpha"]
    assert (await table.fetch_blobs("my blob", mixed_lazy)).to_pylist() == [b"beta"]

    mixed_bytes = (
        await table.query()
        .select({"id": "id", "a": col("BlobData"), "b": col("my blob")})
        .to_arrow(blob_mode="bytes")
    )
    assert mixed_bytes["a"].to_pylist() == [b"alpha"]
    assert mixed_bytes["b"].to_pylist() == [b"beta"]

    # AsyncTakeQuery has no select_expr on its inner Rust query, so even an
    # all-Expr dict takes the dynamic SQL fallback.
    take_lazy = (
        await table.take_offsets([0])
        .select({"a": col("BlobData"), "b": col("my blob")})
        .to_arrow()
    )
    assert "_lance_row_id" in take_lazy.schema.field("a").type.names
    assert "_lance_row_id" in take_lazy.schema.field("b").type.names
    assert (await table.fetch_blobs("BlobData", take_lazy)).to_pylist() == [b"alpha"]

    take_bytes = (
        await table.take_offsets([0])
        .select({"a": col("BlobData"), "b": col("my blob")})
        .to_arrow(blob_mode="bytes")
    )
    assert take_bytes["a"].to_pylist() == [b"alpha"]
    assert take_bytes["b"].to_pylist() == [b"beta"]


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", ["scan", "hybrid"])
async def test_async_bytes_mode_rejects_blob_spelling_it_cannot_match(shape):
    db = await lancedb.connect_async("memory:///")
    table = await _hybrid_blob_table_async(db)
    query = table.query()
    if shape == "hybrid":
        query = query.nearest_to([1.0, 0.0]).nearest_to_text("hello")

    with pytest.raises(ValueError, match=r"could not match result columns \['pic'\]"):
        await query.select({"id": "id", "pic": "`image`"}).to_arrow(blob_mode="bytes")


def test_bytes_mode_keeps_struct_with_blob_descriptor_field_names():
    descriptor_like = pa.struct(
        [
            pa.field("kind", pa.uint8()),
            pa.field("position", pa.uint64()),
            pa.field("size", pa.uint64()),
            pa.field("blob_id", pa.uint32()),
            pa.field("blob_uri", pa.utf8()),
        ]
    )
    meta = {"kind": 1, "position": 2, "size": 3, "blob_id": 4, "blob_uri": "u"}
    table = lancedb.connect("memory:///").create_table(
        "descriptor_like",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                lancedb.blob("image"),
                pa.field("meta", descriptor_like),
            ]
        ),
    )
    table.add([{"id": 1, "image": b"one", "meta": meta}])

    assert table.search().to_list(blob_mode="bytes") == [
        {"id": 1, "image": b"one", "meta": meta}
    ]


@pytest.mark.parametrize("source", ["`image`", "IMAGE"])
def test_bytes_mode_rejects_blob_spelling_it_cannot_match(source):
    table = _blob_table("blob_spelling", [{"id": 1, "image": b"one"}])

    with pytest.raises(ValueError, match="could not match result columns"):
        table.search().select({"id": "id", "pic": source}).to_arrow(blob_mode="bytes")


def test_to_pandas_does_not_drop_fragment_selection_on_fallback():
    table = _blob_table("blob_fragments", [{"id": 1, "image": b"one"}])
    table.add([{"id": 2, "image": b"two"}])

    query = table.search().fragment_ids([0])
    with pytest.raises(RuntimeError, match="native pandas conversion"):
        query.to_pandas(blob_mode="bytes")
    with pytest.raises(RuntimeError, match="native pandas conversion"):
        table.search().with_row_address(True).to_pandas(blob_mode="descriptions")


def test_to_pandas_reports_lance_dataset_failures(tmp_path):
    table = lancedb.connect(tmp_path).create_table(
        "dataset_failure",
        schema=pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")]),
    )
    table.add([{"id": 1, "image": b"one"}])

    def reject_credentials():
        raise PermissionError("storage credentials rejected")

    table.to_lance = reject_credentials
    with pytest.raises(PermissionError, match="storage credentials rejected"):
        table.search().to_pandas(blob_mode="lazy")


@pytest.mark.parametrize("blob_mode", ["lazy", "descriptions", "bytes"])
@pytest.mark.parametrize("with_row_id", [None, True, False])
def test_to_batches_blob_modes(tmp_path, monkeypatch, blob_mode, with_row_id):
    table = _nested_blob_table(lancedb.connect(tmp_path), "batch_blob_modes")
    query = table.search().select({"renamed": "info"})
    if with_row_id is not None:
        query.with_row_id(with_row_id)
    fetched = []
    fetch_blobs = type(table).fetch_blobs

    def fetch(handle, column, row_ids):
        fetched.append(row_ids)
        return fetch_blobs(handle, column, row_ids)

    monkeypatch.setattr(type(table), "fetch_blobs", fetch)
    reader = query.to_batches(batch_size=1, blob_mode=blob_mode)
    assert fetched == []
    first = reader.read_next_batch()
    assert first.schema == reader.schema
    assert len(fetched) == (1 if blob_mode == "bytes" else 0)
    batches = [first, *reader]
    assert all(batch.schema == reader.schema for batch in batches)
    assert all(batch.num_rows == 1 for batch in batches)
    assert len(fetched) == (3 if blob_mode == "bytes" else 0)
    if blob_mode == "bytes":
        assert [row["renamed"] for batch in batches for row in batch.to_pylist()] == [
            {"name": "first", "blob": b"hello"},
            {"name": "second", "blob": None},
            None,
        ]
    if blob_mode != "lazy":
        assert ("_rowid" in reader.schema.names) == (with_row_id is True)
        assert "_lance_row_id" not in str(reader.schema)
    else:
        assert "_rowid" in reader.schema.names


@pytest.mark.parametrize("blob_mode", ["descriptions", "bytes"])
def test_empty_to_batches_blob_schema(blob_mode):
    table = _blob_table("empty_blob_batches", [{"id": 1, "image": b"one"}])
    query = table.search().where("id < 0")
    reader = query.to_batches(blob_mode=blob_mode)
    assert reader.schema == query.to_arrow(blob_mode=blob_mode).schema
    assert reader.read_all().num_rows == 0


def test_to_batches_validates_blob_mode():
    table = _blob_table("invalid_batch_blob_mode", [{"id": 1, "image": b"one"}])
    with pytest.raises(ValueError, match="blob_mode must be one of"):
        table.search().to_batches(blob_mode="handles")


def test_to_pandas_keeps_to_arrow_overrides_without_blob_mode():
    pytest.importorskip("pandas")
    from lancedb.query import LanceEmptyQueryBuilder

    class ToArrowWithoutBlobMode(LanceEmptyQueryBuilder):
        def to_arrow(self, *, timeout=None):
            return super().to_arrow(timeout=timeout)

    table = lancedb.connect("memory:///").create_table("no_blob", data=[{"id": 1}])
    query = ToArrowWithoutBlobMode(table)
    assert query.to_list(blob_mode="bytes") == [{"id": 1}]
    assert query.to_pandas(blob_mode="descriptions")["id"].tolist() == [1]
    with pytest.raises(ValueError, match="blob_mode must be one of"):
        query.to_list(blob_mode="handles")
    with pytest.raises(ValueError, match="blob_mode must be one of"):
        table.search().to_list(blob_mode="handles")


def test_take_queries_honor_blob_mode():
    pytest.importorskip("pandas")
    table = _blob_table(
        "take_blob_mode", [{"id": 1, "image": b"one"}, {"id": 2, "image": b"two"}]
    )

    hits = table.take_offsets([1, 0]).to_arrow(blob_mode="bytes")
    assert dict(zip(hits["id"].to_pylist(), hits["image"].to_pylist())) == {
        1: b"one",
        2: b"two",
    }
    ordered = table.take_offsets([1, 0], preserve_order=True).to_arrow(
        blob_mode="bytes"
    )
    assert ordered["id"].to_pylist() == [2, 1]
    assert ordered["image"].to_pylist() == [b"two", b"one"]
    assert [
        row["image"] for row in table.take_row_ids([0]).to_list(blob_mode="bytes")
    ] == [b"one"]
    assert table.take_offsets([0]).to_pandas(blob_mode="bytes")["image"].tolist() == [
        b"one"
    ]
    description = table.take_row_ids([0]).to_list(blob_mode="descriptions")[0]["image"]
    assert "_lance_row_id" not in description
    batches = table.take_row_ids([0]).to_batches(blob_mode="bytes")
    assert batches.read_all().to_pylist() == [{"id": 1, "image": b"one"}]
    batches = table.take_row_ids([0]).to_batches(blob_mode="descriptions")
    assert "_rowid" not in batches.schema.names
    assert "_lance_row_id" not in str(batches.schema)
    assert batches.read_all().num_rows == 1


def test_bytes_mode_follows_swapped_blob_aliases():
    db = lancedb.connect("memory:///")
    table = db.create_table(
        "swapped_aliases",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("caption", pa.utf8()),
                lancedb.blob("image"),
                lancedb.blob("thumb"),
            ]
        ),
    )
    table.add([{"id": 0, "caption": "cap", "image": b"img", "thumb": b"th"}])

    swapped = table.search().select({"id": "id", "image": "thumb", "thumb": "image"})
    assert swapped.to_list(blob_mode="bytes") == [
        {"id": 0, "image": b"th", "thumb": b"img"}
    ]
    over_text = table.search().select({"id": "id", "image": "caption", "pic": "image"})
    assert over_text.to_list(blob_mode="bytes") == [
        {"id": 0, "image": "cap", "pic": b"img"}
    ]


@pytest.mark.asyncio
async def test_expression_can_reuse_a_blob_column_name():
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
            lancedb.blob("image"),
        ]
    )
    rows = [
        {"id": 0, "vector": [0.0, 0.0], "image": b"img"},
        {"id": 1, "vector": [1.0, 1.0], "image": None},
    ]
    projection = {"id": "id", "image": "image IS NOT NULL"}
    expected = {"id": [0, 1], "image": [True, False]}

    table = lancedb.connect("memory:///").create_table("reused_name", schema=schema)
    table.add(rows)
    query = table.search().select(projection)
    assert query.to_arrow().to_pydict() == expected
    assert query.to_batches().read_all().to_pydict() == expected
    assert query.to_arrow(blob_mode="descriptions").to_pydict() == expected
    assert query.to_arrow(blob_mode="bytes").to_pydict() == expected
    nearest = table.search([0.0, 0.0]).select(projection).to_arrow()
    assert nearest.select(["id", "image"]).to_pydict() == expected
    assert table.take_offsets([0, 1]).select(projection).to_arrow().to_pydict() == (
        expected
    )

    db = await lancedb.connect_async("memory:///")
    async_table = await db.create_table("reused_name", schema=schema)
    await async_table.add(rows)
    result = await async_table.query().select(projection).to_arrow()
    assert result.to_pydict() == expected


def test_bytes_mode_refused_under_namespace_query_pushdown(tmp_path):
    db = lancedb.connect_namespace(
        "dir",
        {"root": str(tmp_path)},
        namespace_client_pushdown_operations=["QueryTable"],
    )
    table = db.create_table(
        "pushdown_blob",
        schema=pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")]),
    )
    table.add([{"id": 1, "image": b"one"}])

    with pytest.raises(NotImplementedError, match="stable table snapshot") as exc:
        table.to_arrow(blob_mode="bytes")
    assert "fetch_blobs(column, row_ids)" in str(exc.value)
    assert "with_row_id(True)" in str(exc.value)
    with pytest.raises(NotImplementedError, match="stable table snapshot"):
        table.search().to_list(blob_mode="bytes")
    with pytest.raises(NotImplementedError, match="stable table snapshot"):
        table.take_row_ids([0]).to_list(blob_mode="bytes")
    with pytest.raises(NotImplementedError, match="stable table snapshot"):
        table.search().to_batches(blob_mode="bytes")
    descriptor = table.to_arrow(blob_mode="descriptions")["image"].to_pylist()[0]
    assert "_lance_row_id" not in descriptor


@pytest.mark.asyncio
async def test_async_bytes_mode_refused_under_namespace_query_pushdown(tmp_path):
    db = lancedb.connect_namespace_async(
        "dir",
        {"root": str(tmp_path)},
        namespace_client_pushdown_operations=["QueryTable"],
    )
    table = await db.create_table(
        "pushdown_blob",
        schema=pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")]),
    )
    await table.add([{"id": 1, "image": b"one"}])

    with pytest.raises(NotImplementedError, match="stable table snapshot"):
        await table.to_arrow(blob_mode="bytes")
    with pytest.raises(NotImplementedError, match="stable table snapshot"):
        await table.query().to_list(blob_mode="bytes")
    with pytest.raises(NotImplementedError, match="stable table snapshot"):
        await table.query().to_batches(blob_mode="bytes")


def test_copy_blob_subset_preserves_payloads_nulls_and_empty_values(tmp_path):
    db = lancedb.connect(tmp_path)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    rows = [
        {"id": 1, "image": b"one"},
        {"id": 2, "image": b""},
        {"id": 3, "image": None},
        {"id": 4, "image": b"excluded"},
    ]
    source = db.create_table("source", data=rows, schema=schema)
    hits = (
        source.search()
        .where("id < 4")
        .select(["id"])
        .with_row_id(True)
        .limit(100)
        .to_arrow()
    )
    payloads = source.fetch_blobs("image", hits["_rowid"]).to_pylist()
    subset = db.create_table("subset", schema=schema)
    subset.add(
        [
            {"id": image_id, "image": payload}
            for image_id, payload in zip(hits["id"].to_pylist(), payloads, strict=True)
        ]
    )
    copied = subset.search().to_list(blob_mode="bytes")
    assert sorted(copied, key=lambda row: row["id"]) == rows[:3]


def test_copy_blob_descriptor_rows_explains_payload_materialization(tmp_path):
    db = lancedb.connect(tmp_path)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    source = db.create_table("source", data=[{"id": 1, "image": b"one"}], schema=schema)
    hits = source.search().where("id = 1").to_arrow()

    with pytest.raises(ValueError, match="must contain a 'data' or 'uri' child") as exc:
        db.create_table("copy", data=hits, schema=schema)

    message = str(exc.value)
    assert "blob_mode='bytes'" in message
    assert "blob_mode='descriptions'" in message
    assert "with_row_id(True)" in message
    assert "fetch_blobs(column, row_ids)" in message
    assert "fetch_blob_files(column, row_ids)" in message
    assert not db.table_exists(["copy"])


def test_fetch_blobs_round_trip():
    table = _blob_table(
        "round_trip",
        [{"id": 1, "image": b"alpha"}, {"id": 2, "image": b"beta"}],
    )
    by_id = _row_ids_by_id(table)
    blobs = table.fetch_blobs("image", [by_id[1], by_id[2]])
    assert [blobs[0].as_py(), blobs[1].as_py()] == [b"alpha", b"beta"]


def test_add_overwrite_preserves_blob_v2(tmp_path):
    db = lancedb.connect(tmp_path)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = db.create_table("overwrite_blob", schema=schema)
    table.add([{"id": 1, "image": b"old"}])

    payload = b"x" * 200_000
    table.add([{"id": 2, "image": payload}], mode="overwrite")

    assert table.count_rows() == 1
    assert blob_v2_column_paths(table.schema) == ["image"]
    assert table.blob_columns() == ["image"]
    assert table.fetch_blobs("image", [_row_ids_by_id(table)[2]]).to_pylist() == [
        payload
    ]
    assert list(tmp_path.rglob("*.blob"))


def test_add_overwrite_with_blob_still_infers_vector_schema():
    db = lancedb.connect("memory:///overwrite_blob_vector")
    schema = pa.schema(
        [
            pa.field("vector", pa.list_(pa.float32(), 2)),
            lancedb.blob("image"),
        ]
    )
    table = db.create_table("overwrite_blob_vector", schema=schema)

    table.add([{"vector": [1.0, 2.0, 3.0], "image": b"data"}], mode="overwrite")

    assert table.schema.field("vector").type == pa.list_(pa.float32(), 3)
    assert table.blob_columns() == ["image"]


@pytest.mark.asyncio
async def test_add_overwrite_preserves_blob_v2_async():
    db = await lancedb.connect_async("memory:///overwrite_blob_async")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = await db.create_table("overwrite_blob_async", schema=schema)

    await table.add([{"id": 1, "image": b"updated"}], mode="overwrite")

    assert blob_v2_column_paths(await table.schema()) == ["image"]
    assert await table.blob_columns() == ["image"]
    hits = await table.query().with_row_id().to_arrow()
    assert (await table.fetch_blobs("image", hits)).to_pylist() == [b"updated"]


def test_add_overwrite_preserves_nested_blob_v2():
    db = lancedb.connect("memory:///overwrite_nested_blob")
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("info", pa.struct([lancedb.blob("image")])),
        ]
    )
    table = db.create_table("overwrite_nested_blob", schema=schema)

    table.add([{"id": 1, "info": {"image": b"nested"}}], mode="overwrite")

    assert blob_v2_column_paths(table.schema) == ["info.image"]
    assert table.blob_columns() == ["info.image"]
    assert table.fetch_blobs("info.image", [_row_ids_by_id(table)[1]]).to_pylist() == [
        b"nested"
    ]


def test_merge_insert_writes_python_bytes():
    table = _blob_table("merge_bytes", [{"id": 1, "image": b"before"}])
    result = (
        table.merge_insert("id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute([{"id": 1, "image": b"updated"}, {"id": 2, "image": b"inserted"}])
    )
    assert result.num_updated_rows == 1
    assert result.num_inserted_rows == 1
    by_id = _row_ids_by_id(table)
    blobs = table.fetch_blobs("image", [by_id[1], by_id[2]])
    assert blobs.to_pylist() == [b"updated", b"inserted"]


@pytest.mark.parametrize("with_ranges", [False, True], ids=["two-field", "four-field"])
@pytest.mark.parametrize(
    "source_type",
    [
        pytest.param(None, id="python-bytes"),
        pa.binary(),
        pa.large_binary(),
        pa.binary_view(),
        pa.string(),
        pa.large_string(),
        pa.string_view(),
        pytest.param(pa.struct([("data", pa.large_binary())]), id="data-struct"),
        pa.null(),
    ],
    ids=str,
)
def test_partial_merge_insert_coerces_blob_v2(tmp_path, source_type, with_ranges):
    base_dir, clip, payload = _initial_base_payloads(tmp_path)
    expected = payload
    value = payload
    if source_type in (pa.string(), pa.large_string(), pa.string_view()):
        value = clip.as_uri()
    elif source_type is not None and pa.types.is_struct(source_type):
        value = {"data": payload}
    elif source_type == pa.null():
        expected = value = None

    if source_type is None:
        updates = [{"id": 1, "image": value}, {"id": 2, "image": value}]
    else:
        images = pa.array([value, value], type=source_type)
        updates = pa.table({"id": [1, 2], "image": images})

    initial = _blob_layout_data([{"id": 1, "image": {"data": b"before"}}], with_ranges)
    initial = initial.append_column("label", pa.array(["preserved"]))
    db = lancedb.connect(tmp_path / "db")
    table = db.create_table(
        "partial_blob_merge",
        data=initial,
        initial_bases=[lancedb.BasePath(path=base_dir.as_uri(), name="source")],
    )
    original_schema = table.schema
    assert isinstance(original_schema.field("image").type, pa.ExtensionType)
    result = (
        table.merge_insert("id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(updates)
    )

    assert result.num_updated_rows == 1
    assert result.num_inserted_rows == 1
    assert table.schema.equals(original_schema, check_metadata=True)
    rows = (
        table.search()
        .select(["id", "label"])
        .with_row_id(True)
        .to_arrow()
        .sort_by("id")
    )
    assert rows["label"].to_pylist() == ["preserved", None]
    assert table.fetch_blobs("image", rows["_rowid"]).to_pylist() == [expected] * 2


@pytest.mark.asyncio
@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.parametrize("input_type", ["extension", "struct", "reader"])
@pytest.mark.parametrize("target_with_ranges", [False, True])
async def test_merge_insert_normalizes_blob_layouts(
    use_async, input_type, target_with_ranges
):
    data = _blob_layout_data(
        [{"id": 1, "image": {"data": b"before"}}], target_with_ranges
    )
    table = lancedb.connect("memory:///").create_table("merge_layouts", data=data)
    original_schema = table.schema
    updates = _blob_layout_data(
        [
            {"id": 1, "image": {"data": b"updated"}},
            {"id": 2, "image": {"data": b"inserted"}},
            {"id": 3, "image": None},
        ],
        not target_with_ranges,
        as_extension=input_type != "struct",
    )
    if input_type == "reader":
        updates = updates.to_reader(max_chunksize=1)
    writer = table._table if use_async else table
    result = (
        writer.merge_insert("id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(updates)
    )
    if use_async:
        result = await result

    assert result.num_updated_rows == 1
    assert result.num_inserted_rows == 2
    assert table.schema == original_schema
    by_id = _row_ids_by_id(table)
    assert table.fetch_blobs("image", [by_id[i] for i in (1, 2, 3)]).to_pylist() == [
        b"updated",
        b"inserted",
        None,
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.parametrize(
    "byte_range", [{"position": 0}, {"size": 6}, {"position": 4, "size": 6}]
)
async def test_merge_insert_legacy_blob_rejects_ranges_atomically(
    use_async, byte_range
):
    data = _blob_layout_data([{"id": 1, "image": {"data": b"before"}}], False)
    table = lancedb.connect("memory:///").create_table("reject_ranges", data=data)
    original_schema, original_version = table.schema, table.version
    updates = _blob_layout_data(
        [
            {"id": 1, "image": {"data": b"updated"}},
            {"id": 2, "image": {"uri": "file:///payload", **byte_range}},
        ],
        True,
    ).to_reader(max_chunksize=1)
    writer = table._table if use_async else table
    with pytest.raises(RuntimeError, match="cannot store byte ranges"):
        result = (
            writer.merge_insert("id")
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute(updates)
        )
        if use_async:
            await result

    assert table.version == original_version
    assert table.schema == original_schema
    assert table.count_rows() == 1
    assert table.fetch_blobs("image", [_row_ids_by_id(table)[1]]).to_pylist() == [
        b"before"
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.parametrize("input_type", ["extension", "struct", "reader"])
@pytest.mark.parametrize("source_with_ranges", [False, True])
async def test_add_overwrite_adopts_explicit_blob_layout(
    tmp_path, use_async, input_type, source_with_ranges
):
    data = _blob_layout_data(
        [{"id": 1, "image": {"data": b"before"}}], not source_with_ranges
    )
    db = lancedb.connect(tmp_path / "db" if source_with_ranges else "memory:///")
    table = db.create_table("overwrite_layouts", data=data)
    payload = b"0123456789abcdef"
    path = tmp_path / "payload.bin"
    path.write_bytes(payload)
    value = (
        {"uri": path.as_uri(), "position": 4, "size": 6}
        if source_with_ranges
        else {"data": b"updated"}
    )
    updates = _blob_layout_data(
        [{"id": 2, "image": value}, {"id": 3, "image": None}],
        source_with_ranges,
        as_extension=input_type != "struct",
    )
    if input_type == "reader":
        updates = updates.to_reader(max_chunksize=1)
    writer = table._table if use_async else table
    result = writer.add(
        updates, mode="overwrite", allow_external_blob_outside_bases=True
    )
    if use_async:
        await result

    blob_type = table.schema.field("image").type
    if isinstance(blob_type, pa.ExtensionType):
        blob_type = blob_type.storage_type
    assert blob_type.num_fields == (4 if source_with_ranges else 2)
    assert table.blob_columns() == ["image"]
    assert table.count_rows() == 2
    by_id = _row_ids_by_id(table)
    if source_with_ranges:
        with pytest.raises(ValueError, match="allow_external_blob_outside_bases"):
            table.fetch_blobs("image", [by_id[2], by_id[3]])
        readable = db.open_table(
            "overwrite_layouts", allow_external_blob_outside_bases=True
        )
        assert readable.fetch_blobs("image", [by_id[2], by_id[3]]).to_pylist() == [
            payload[4:10],
            None,
        ]
    else:
        assert table.fetch_blobs("image", [by_id[2], by_id[3]]).to_pylist() == [
            b"updated",
            None,
        ]


@pytest.mark.parametrize("write", ["merge_insert", "create_table"])
def test_uri_string_blob_write_reaches_external_base_validation(tmp_path, write):
    blob_path = tmp_path / "payload.bin"
    blob_path.write_bytes(b"payload")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    rows = pa.table(
        {"id": pa.array([1], pa.int64()), "image": pa.array([blob_path.as_uri()])}
    )
    db = lancedb.connect(tmp_path)

    # These APIs do not expose add's outside-base opt-in. The URI should reach
    # the blob policy check instead of failing at PyArrow's string-to-struct cast.
    with pytest.raises(ValueError, match="outside registered external bases"):
        if write == "merge_insert":
            table = db.create_table("merge_uri", schema=schema)
            table.merge_insert("id").when_not_matched_insert_all().execute(rows)
        else:
            db.create_table("create_uri", data=rows, schema=schema)


@pytest.mark.parametrize("write", ["merge_insert", "create_table"])
@pytest.mark.parametrize(
    "source_type, value",
    [
        (pa.binary(4), b"abcd"),
        (pa.list_(pa.uint8()), [1, 2]),
        (pa.int64(), 42),
    ],
)
def test_blob_write_rejects_unsupported_input(write, source_type, value):
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    rows = pa.table(
        {"id": pa.array([1], pa.int64()), "image": pa.array([value], source_type)}
    )
    db = lancedb.connect("memory:///")

    with pytest.raises(ValueError, match="cannot coerce column 'image' with type"):
        if write == "merge_insert":
            table = db.create_table("merge_invalid", schema=schema)
            table.merge_insert("id").when_not_matched_insert_all().execute(rows)
        else:
            db.create_table("create_invalid", data=rows, schema=schema)


@pytest.mark.parametrize("nested", [False, True], ids=["top-level", "nested"])
@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
def test_blob_field_without_serialized_extension_metadata(tmp_path, nested, use_async):
    script = textwrap.dedent(
        """\
        import asyncio
        import inspect
        import sys

        import lancedb
        import pyarrow as pa

        uri, nested, use_async = sys.argv[1:]
        nested = nested == "True"
        use_async = use_async == "True"
        storage = pa.struct(list(lancedb.blob("image").type.storage_type)[:2])
        field = pa.field("image", storage, metadata={
            "ARROW:extension:name": "lance.blob.v2",
        })
        if nested:
            field = pa.field("info", pa.struct([field]))

        def row(key, data):
            image = {"data": data}
            if nested:
                return {"id": key, "info": {"image": image}}
            return {"id": key, "image": image}

        async def resolve(value):
            return await value if inspect.isawaitable(value) else value

        async def main():
            schema = pa.schema([pa.field("id", pa.int64()), field])
            initial = pa.Table.from_pylist([row(1, b"before")], schema=schema)
            connect = lancedb.connect_async if use_async else lancedb.connect
            db = await resolve(connect(uri))
            table = await resolve(db.create_table("images", initial))
            actual = await resolve(table.schema() if use_async else table.schema)
            image = actual.field(field.name)
            if nested:
                image = image.type.field("image")
            assert isinstance(image.type, pa.ExtensionType)
            assert image.type.storage_type == storage
            assert (await resolve(table.to_arrow())).num_rows == 1

            await resolve(table.add([row(2, b"added")]))
            merged = await resolve(
                table.merge_insert("id")
                .when_matched_update_all()
                .execute([row(1, b"updated")])
            )
            assert merged.num_updated_rows == 1

            query = table.query() if use_async else table.search()
            rows = await resolve(query.to_list(blob_mode="bytes"))
            payloads = {
                r["id"]: (r["info"] if nested else r)["image"]
                for r in rows
            }
            assert payloads == {1: b"updated", 2: b"added"}

            if use_async:
                reader = await table.query().to_batches(max_batch_length=1)
                batches = await reader.read_all()
                assert not await reader.read_all()
            else:
                reader = table.search().to_batches(batch_size=1)
                batches = list(reader)
                assert not list(reader)
            assert len(batches) == 2
            ids = sorted(i for batch in batches for i in batch["id"].to_pylist())
            assert ids == [1, 2]
            assert all(batch.schema.equals(reader.schema, check_metadata=True)
                       for batch in batches)

        asyncio.run(main())
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path), str(nested), str(use_async)],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr


def test_unregistered_extension_without_serialized_metadata_stays_writable(tmp_path):
    tag = pa.field(
        "tag", pa.int32(), metadata={"ARROW:extension:name": "example.unregistered"}
    )
    schema = pa.schema([("id", pa.int64()), tag, ("info", pa.struct([tag]))])
    rows = [{"id": 1, "tag": 7, "info": {"tag": 7}}]
    initial = pa.Table.from_pylist(rows, schema=schema)
    table = lancedb.connect(tmp_path).create_table("items", initial)
    assert table.schema.field("tag").equals(tag, check_metadata=True)

    updated = [{"id": 1, "tag": 8, "info": {"tag": 8}}]
    table.merge_insert("id").when_matched_update_all().execute(updated)
    table.add(table.to_arrow())
    assert table.to_arrow().to_pylist() == updated * 2


def test_merge_insert_bytes_after_reopen_without_touching_blob_type(tmp_path):
    db = lancedb.connect(tmp_path)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = db.create_table("images", schema=schema)
    table.add([{"id": 1, "image": b"hello"}])

    script = textwrap.dedent(
        f"""\
        import lancedb
        import pyarrow as pa

        db = lancedb.connect({str(tmp_path)!r})
        table = db.open_table("images")
        image_type = table.schema.field("image").type
        if not isinstance(image_type, pa.ExtensionType):
            raise SystemExit(f"expected ExtensionType, got {{type(image_type)}}")
        result = (
            table.merge_insert("id")
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute(
                [{{"id": 1, "image": b"updated"}}, {{"id": 2, "image": b"inserted"}}]
            )
        )
        if result.num_updated_rows != 1 or result.num_inserted_rows != 1:
            raise SystemExit(
                f"rows updated={{result.num_updated_rows}} "
                f"inserted={{result.num_inserted_rows}}"
            )
        hits = table.search().with_row_id(True).limit(10).to_arrow()
        by_id = dict(zip(hits["id"].to_pylist(), hits["_rowid"].to_pylist()))
        blobs = table.fetch_blobs("image", [by_id[1], by_id[2]])
        if blobs.to_pylist() != [b"updated", b"inserted"]:
            raise SystemExit(blobs.to_pylist())
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_merge_insert_bytes_after_reopen_without_pylance(tmp_path):
    db = lancedb.connect(tmp_path)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = db.create_table("images", schema=schema)
    table.add([{"id": 1, "image": b"hello"}])

    script = _HIDE_LANCE_BLOB + textwrap.dedent(
        f"""\
        import lancedb
        import pyarrow as pa

        db = lancedb.connect({str(tmp_path)!r})
        table = db.open_table("images")
        image_type = table.schema.field("image").type
        if not isinstance(image_type, pa.ExtensionType):
            raise SystemExit(f"expected ExtensionType, got {{type(image_type)}}")
        result = (
            table.merge_insert("id")
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute(
                [{{"id": 1, "image": b"updated"}}, {{"id": 2, "image": b"inserted"}}]
            )
        )
        if result.num_updated_rows != 1 or result.num_inserted_rows != 1:
            raise SystemExit(
                f"rows updated={{result.num_updated_rows}} "
                f"inserted={{result.num_inserted_rows}}"
            )
        hits = table.search().with_row_id(True).limit(10).to_arrow()
        by_id = dict(zip(hits["id"].to_pylist(), hits["_rowid"].to_pylist()))
        blobs = table.fetch_blobs("image", [by_id[1], by_id[2]])
        if blobs.to_pylist() != [b"updated", b"inserted"]:
            raise SystemExit(blobs.to_pylist())
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_merge_insert_blob_array_into_reopened_table(tmp_path):
    pytest.importorskip("lance")
    db = lancedb.connect(tmp_path)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = db.create_table("images", schema=schema)
    table.add([{"id": 1, "image": b"before"}])

    script = textwrap.dedent(
        f"""\
        import pyarrow as pa
        import lancedb

        db = lancedb.connect({str(tmp_path)!r})
        table = db.open_table("images")
        image_type = table.schema.field("image").type
        if not isinstance(image_type, pa.ExtensionType):
            raise SystemExit(f"expected ExtensionType, got {{type(image_type)}}")

        import lance

        updates = pa.Table.from_arrays(
            [
                pa.array([1, 2], type=pa.int64()),
                lance.blob_array([b"updated", b"inserted"]),
            ],
            names=["id", "image"],
        )
        result = (
            table.merge_insert("id")
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute(updates)
        )
        if result.num_updated_rows != 1 or result.num_inserted_rows != 1:
            raise SystemExit(
                f"rows updated={{result.num_updated_rows}} "
                f"inserted={{result.num_inserted_rows}}"
            )
        hits = table.search().with_row_id(True).limit(10).to_arrow()
        by_id = dict(zip(hits["id"].to_pylist(), hits["_rowid"].to_pylist()))
        blobs = table.fetch_blobs("image", [by_id[1], by_id[2]])
        if blobs.to_pylist() != [b"updated", b"inserted"]:
            raise SystemExit(blobs.to_pylist())
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_add_all_null_blob_column():
    db = lancedb.connect("memory:///")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = db.create_table("all_null", schema=schema)
    table.add([{"id": 1, "image": None}, {"id": 2, "image": None}])
    by_id = _row_ids_by_id(table)
    blobs = table.fetch_blobs("image", [by_id[1], by_id[2]])
    assert blobs.to_pylist() == [None, None]


def test_create_table_nested_blob_schema_without_rows():
    db = lancedb.connect("memory:///")
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("info", pa.struct([lancedb.blob("blob")])),
            pa.field("images", pa.list_(lancedb.blob("image"))),
        ]
    )
    table = db.create_table("nested_empty", schema=schema)
    assert table.count_rows() == 0


def test_merge_insert_nested_blob_dicts():
    db = lancedb.connect("memory:///")
    info = pa.StructArray.from_arrays(
        [
            pa.array(["first"], type=pa.string()),
            _blob_array("blob", [b"before"]),
        ],
        names=["name", "blob"],
    )
    data = pa.Table.from_arrays(
        [pa.array([1], type=pa.int64()), info],
        names=["id", "info"],
    )
    table = db.create_table("nested_merge", data=data)
    result = (
        table.merge_insert("id")
        .when_matched_update_all()
        .execute([{"id": 1, "info": {"name": "first", "blob": b"after"}}])
    )
    assert result.num_updated_rows == 1
    by_id = _row_ids_by_id(table)
    blobs = table.fetch_blobs("info.blob", [by_id[1]])
    assert blobs.to_pylist() == [b"after"]


def _list_blob_table(name):
    db = lancedb.connect("memory:///")
    blob_field = lancedb.blob("image")
    images = pa.ListArray.from_arrays(
        pa.array([0, 1], type=pa.int32()), _blob_array("image", [b"before"])
    )
    data = pa.Table.from_arrays(
        [pa.array([1], type=pa.int64()), images],
        schema=pa.schema(
            [pa.field("id", pa.int64()), pa.field("images", pa.list_(blob_field))]
        ),
    )
    return db.create_table(name, data=data)


def test_merge_insert_list_blob_dicts():
    table = _list_blob_table("list_merge")
    result = (
        table.merge_insert("id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute([{"id": 1, "images": [b"one", b"two"]}, {"id": 2, "images": None}])
    )
    assert result.num_updated_rows == 1
    assert result.num_inserted_rows == 1
    hits = table.search().limit(10).to_arrow()
    sizes = {
        row["id"]: None if row["images"] is None else [d["size"] for d in row["images"]]
        for row in hits.to_pylist()
    }
    assert sizes == {1: [3, 3], 2: None}


def test_list_blob_column_queries_as_raw_descriptors():
    table = _list_blob_table("list_query")
    assert table.blob_columns() == []
    hits = table.search().limit(10).to_arrow()
    element = hits.schema.field("images").type.value_type
    assert pa.types.is_struct(element)
    assert "_lance_row_id" not in element.names
    for column in ("images", "images.image"):
        with pytest.raises(ValueError, match="blobs inside lists cannot be fetched"):
            table.fetch_blobs(column, [0])
        with pytest.raises(ValueError, match="blobs inside lists cannot be fetched"):
            table.fetch_blob_files(column, [0])
        with pytest.raises(ValueError, match="blobs inside lists cannot be fetched"):
            table.fetch_blob_ranges(column, [(0, 0, 1)])


def test_bytes_mode_rejects_blobs_inside_lists():
    table = _list_blob_table("list_blob_bytes")

    with pytest.raises(ValueError, match=r"\['images.image'\].*blobs inside lists"):
        table.to_arrow(blob_mode="bytes")
    with pytest.raises(ValueError, match="blobs inside lists"):
        table.search().select({"pics": "images"}).to_list(blob_mode="bytes")
    descriptions = table.to_arrow(blob_mode="descriptions")["images"].to_pylist()
    assert descriptions[0][0]["size"] == len(b"before")


def test_row_addressable_paths_exclude_list_children():
    from lancedb.schema import (
        row_addressable_blob_paths,
        row_addressable_blob_v2_paths,
    )

    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field(
                "info",
                pa.struct(
                    [
                        lancedb.blob("blob"),
                        pa.field(
                            "legacy",
                            pa.large_binary(),
                            metadata={"lance-encoding:blob": "true"},
                        ),
                    ]
                ),
            ),
            pa.field(
                "legacy",
                pa.large_binary(),
                metadata={"lance-encoding:blob": "true"},
            ),
            pa.field("images", pa.list_(lancedb.blob("image"))),
        ]
    )
    assert blob_v2_column_paths(schema) == ["info.blob", "images.image"]
    assert row_addressable_blob_paths(schema) == [
        "info.blob",
        "info.legacy",
        "legacy",
    ]
    assert row_addressable_blob_v2_paths(schema) == ["info.blob"]


def test_merge_insert_writes_pylance_blob_array():
    lance = pytest.importorskip("lance")
    LanceBlobType = pytest.importorskip("lance.blob").BlobType
    table = _blob_table("merge_pylance", [{"id": 1, "image": b"before"}])
    image = lance.blob_array([b"updated", b"inserted"])
    assert type(image.type) is LanceBlobType
    assert type(image.type) is type(lancedb.BlobType())
    updates = pa.Table.from_arrays(
        [pa.array([1, 2], type=pa.int64()), image], names=["id", "image"]
    )

    result = (
        table.merge_insert("id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(updates)
    )

    assert result.num_updated_rows == 1
    assert result.num_inserted_rows == 1
    by_id = _row_ids_by_id(table)
    blobs = table.fetch_blobs("image", [by_id[1], by_id[2]])
    assert blobs.to_pylist() == [b"updated", b"inserted"]


def test_fetch_blobs_accepts_query_result():
    table = _blob_table("from_result", [{"id": 1, "image": b"gamma"}])
    hits = table.search().limit(10).to_arrow()
    assert "_rowid" not in hits.column_names
    blobs = table.fetch_blobs("image", hits)
    assert {blobs[i].as_py() for i in range(len(blobs))} == {b"gamma"}


def test_fetch_blob_apis_accept_integer_arrow_row_ids():
    table = _blob_table(
        "arrow_row_ids",
        [{"id": 1, "image": b"alpha"}, {"id": 2, "image": b"beta"}],
    )
    by_id = _row_ids_by_id(table)
    ids = [by_id[2], by_id[1]]

    for row_ids in (
        pa.array(ids, type=pa.uint64()),
        pa.chunked_array([ids[:1], ids[1:]], type=pa.int64()),
    ):
        assert table.fetch_blobs("image", row_ids).to_pylist() == [b"beta", b"alpha"]
        files = table.fetch_blob_files("image", row_ids)
        assert [file.read() for file in files] == [b"beta", b"alpha"]


def test_fetch_blob_apis_validate_arrow_and_negative_row_ids():
    table = _blob_table("invalid_arrow_row_ids", [{"id": 1, "image": b"alpha"}])
    hits = table.search().with_row_id(True).to_arrow()

    for fetch in (table.fetch_blobs, table.fetch_blob_files):
        with pytest.raises(ValueError, match="non-negative"):
            fetch("image", [-1])
        with pytest.raises(ValueError, match="non-negative"):
            fetch("image", pa.array([-1], type=pa.int64()))
        with pytest.raises(ValueError, match="without nulls"):
            fetch("image", pa.array([None], type=pa.int64()))
        with pytest.raises(ValueError, match="integer type"):
            fetch("image", hits["image"])


def _count_row_id_validation(monkeypatch, row_ids):
    """Normalize ``row_ids`` and count how many values hit ``operator.index``."""
    calls = []
    real_index = operator.index

    def counting_index(value):
        calls.append(value)
        return real_index(value)

    monkeypatch.setattr(
        blob_module, "operator", types.SimpleNamespace(index=counting_index)
    )
    selection = _normalize_blob_row_ids(row_ids, "image")
    return selection.row_ids, len(calls)


@pytest.mark.parametrize(
    "arrow_type", [pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64()]
)
def test_normalize_blob_row_ids_skips_validation_for_unsigned_arrow(
    monkeypatch, arrow_type
):
    ids = [0, 7, 7, 3, 2**8 - 1]
    cases = [
        pa.array(ids, type=arrow_type),
        pa.chunked_array([ids[:2], ids[2:]], type=arrow_type),
        pa.array([], type=arrow_type),
        pa.chunked_array([], type=arrow_type),
    ]
    expected = [ids, ids, [], []]
    for row_ids, want in zip(cases, expected):
        got, validated = _count_row_id_validation(monkeypatch, row_ids)
        assert got == want
        assert all(type(value) is int for value in got)
        assert validated == 0


def test_normalize_blob_row_ids_keeps_uint64_maximum(monkeypatch):
    top = 2**64 - 1
    chunked = pa.chunked_array(
        [pa.array([top, 0], pa.uint64()), pa.array([top], pa.uint64())]
    )
    got, validated = _count_row_id_validation(monkeypatch, chunked)
    assert got == [top, 0, top]
    assert validated == 0


def test_normalize_blob_row_ids_still_validates_other_inputs(monkeypatch):
    # Signed arrays and Python sequences keep the per-value checks. Results
    # match the unsigned fast path for the same ids.
    ids = [5, 1, 1, 9]
    for row_ids in (
        pa.array(ids, pa.int64()),
        pa.chunked_array([ids[:2], ids[2:]], pa.int32()),
        ids,
        tuple(ids),
    ):
        got, validated = _count_row_id_validation(monkeypatch, row_ids)
        assert got == ids
        assert validated == len(ids)


def test_normalize_blob_row_ids_rejects_nulls_in_unsigned_arrays():
    for row_ids in (
        pa.array([1, None], type=pa.uint64()),
        pa.chunked_array([[1], [None]], type=pa.uint32()),
    ):
        with pytest.raises(ValueError, match="without nulls"):
            _normalize_blob_row_ids(row_ids, "image")


def test_fetch_blobs_after_compact_with_stable_row_ids(tmp_path):
    db = lancedb.connect(
        tmp_path, storage_options={"new_table_enable_stable_row_ids": "true"}
    )
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = db.create_table("t", schema=schema)
    table.add([{"id": 1, "image": b"frag-one"}])
    table.add([{"id": 2, "image": b"frag-two"}])
    by_id = _row_ids_by_id(table)
    ids = [by_id[1], by_id[2]]

    table.optimize()

    blobs = table.fetch_blobs("image", ids)
    assert blobs.to_pylist() == [b"frag-one", b"frag-two"]
    ranges = table.fetch_blob_ranges("image", [(ids[0], 5, 3), (ids[1], 5, 3)])
    assert ranges.to_pylist() == [b"one", b"two"]


def test_fetch_blobs_preserves_null_and_empty_values():
    table = _blob_table(
        "nulls",
        [
            {"id": 1, "image": b"present"},
            {"id": 2, "image": None},
            {"id": 3, "image": b""},
        ],
    )
    by_id = _row_ids_by_id(table)
    request = [by_id[1], by_id[2], by_id[3], by_id[1]]
    blobs = table.fetch_blobs("image", request)
    assert len(blobs) == len(request)
    assert blobs[0].as_py() == b"present"
    assert blobs[1].as_py() is None
    assert blobs[2].as_py() == b""
    assert blobs[3].as_py() == b"present"


def test_add_all_null_list_to_blob_column():
    table = _blob_table("all_null_add", [{"id": 1, "image": None}])

    hits = table.search().to_arrow()
    blobs = table.fetch_blobs("image", hits)
    assert len(blobs) == 1
    assert blobs[0].as_py() is None


def test_add_all_null_list_to_blob_column_with_sanitizer():
    db = lancedb.connect("memory:///")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = db.create_table("all_null_sanitized_add", schema=schema)

    table.add([{"id": 1, "image": None}], on_bad_vectors="fill")

    hits = table.search().to_arrow()
    blobs = table.fetch_blobs("image", hits)
    assert len(blobs) == 1
    assert blobs[0].as_py() is None


def test_add_all_null_list_to_nested_blob_column():
    db = lancedb.connect("memory:///")
    blob_field = lancedb.blob("image")
    info_field = pa.field("info", pa.struct([blob_field]))
    info = pa.StructArray.from_arrays(
        [_blob_array("image", [b"seed"])], fields=[blob_field]
    )
    seed = pa.Table.from_arrays(
        [pa.array([0], type=pa.int64()), info],
        schema=pa.schema([pa.field("id", pa.int64()), info_field]),
    )
    table = db.create_table("nested_null_add", data=seed)

    table.add([{"id": 1, "info": {"image": None}}])
    table.add([{"id": 2, "info": {"image": None}}], on_bad_vectors="fill")

    hits = table.search().where("id > 0").to_arrow()
    blobs = table.fetch_blobs("info.image", hits)
    assert len(blobs) == 2
    assert all(blob.as_py() is None for blob in blobs)


@pytest.mark.parametrize("large_list", [False, True], ids=["list", "large_list"])
def test_add_list_of_dicts_to_blob_list_column(large_list):
    db = lancedb.connect("memory:///")
    blob_field = lancedb.blob("image")
    blob_values = _blob_array("image", [b"seed"])
    if large_list:
        items_field = pa.field("items", pa.large_list(blob_field))
        items = pa.LargeListArray.from_arrays(
            pa.array([0, 1], type=pa.int64()), blob_values
        )
    else:
        items_field = pa.field("items", pa.list_(blob_field))
        items = pa.ListArray.from_arrays(pa.array([0, 1], type=pa.int32()), blob_values)
    seed = pa.Table.from_arrays(
        [pa.array([0], type=pa.int64()), items],
        schema=pa.schema([pa.field("id", pa.int64()), items_field]),
    )
    table = db.create_table(f"blob_{large_list}_list_add", data=seed)

    table.add([{"id": 1, "items": [None]}])
    table.add([{"id": 2, "items": [b"a", None, b""]}])
    table.add(
        [{"id": 3, "items": [b"b", None]}],
        on_bad_vectors="fill",
    )

    ids = table.search().select(["id"]).to_arrow()["id"].to_pylist()
    assert sorted(ids) == [0, 1, 2, 3]
    assert pa.types.is_large_list(table.schema.field("items").type) is large_list


def test_fetch_blob_ranges_aligns_repeated_ranges_and_nulls():
    table = _blob_table(
        "range_alignment",
        [{"id": 1, "image": b"abcdefghij"}, {"id": 2, "image": None}],
    )
    by_id = _row_ids_by_id(table)
    requests = [
        (by_id[1], 2, 3),
        (by_id[2], 0, 0),
        (by_id[1], 0, 2),
        (by_id[1], 2, 3),
        (by_id[1], 10, 0),
    ]

    ranges = table.fetch_blob_ranges("image", requests)

    assert ranges.to_pylist() == [b"cde", None, b"ab", b"cde", b""]


def test_fetch_blob_ranges_accepts_three_item_sequences():
    table = _blob_table("range_sequences", [{"id": 1, "image": b"abcdef"}])
    row_id = _row_ids_by_id(table)[1]

    ranges = table.fetch_blob_ranges("image", [[row_id, 1, 2], (row_id, 4, 2)])

    assert ranges.to_pylist() == [b"bc", b"ef"]


def test_fetch_blob_ranges_validates_requests():
    table = _blob_table("range_validation", [{"id": 1, "image": b"abc"}])
    row_id = _row_ids_by_id(table)[1]

    with pytest.raises(ValueError, match="exceeds blob size"):
        table.fetch_blob_ranges("image", [(row_id, 2, 2)])

    with pytest.raises(ValueError, match="offset \\+ length overflowed"):
        table.fetch_blob_ranges("image", [(row_id, 2**64 - 1, 1)])

    with pytest.raises(ValueError) as exc_info:
        table.fetch_blob_ranges("image", [(2**64 - 1, 0, 1)])
    _assert_missing_blob_row_ids(exc_info)

    for index, name in enumerate(("row id", "offset", "length")):
        request = [row_id, 0, 1]
        request[index] = -1
        with pytest.raises(
            ValueError, match=f"blob range {name} must be a non-negative"
        ):
            table.fetch_blob_ranges("image", [request])

    with pytest.raises(ValueError, match="three values"):
        table.fetch_blob_ranges("image", [[row_id, 0]])


def test_fetch_blob_apis_reject_row_past_fragment_end():
    table = _blob_table(
        "past_fragment_end",
        [
            {"id": 1, "image": b"a"},
            {"id": 2, "image": b"b"},
            {"id": 3, "image": b"c"},
        ],
    )
    _assert_fetch_apis_reject_missing_row_ids(table, [3])
    _assert_fetch_apis_reject_missing_row_ids(table, [3, 0])


def test_fetch_blob_apis_reject_missing_fragment_row_addr():
    table = _blob_table("missing_frag", [{"id": 1, "image": b"x"}])
    live = _row_ids_by_id(table)[1]
    _assert_fetch_apis_reject_missing_row_ids(table, [1 << 32, live])


def test_fetch_blobs_missing_row_ids_suggest_take_offsets():
    table = _blob_table(
        "position_hint",
        [{"id": i, "image": b"x"} for i in range(3)],
    )
    with pytest.raises(ValueError, match="take_offsets") as exc:
        table.fetch_blobs("image", [10])
    message = str(exc.value)
    assert "first missing row ids: [10]" in message
    assert "with_row_id=True" in message


def test_fetch_blob_apis_reject_deleted_row_ids():
    table = _blob_table(
        "deleted_rows",
        [{"id": 1, "image": b"one"}, {"id": 2, "image": b"two"}],
    )
    by_id = _row_ids_by_id(table)
    table.delete("id = 2")
    _assert_fetch_apis_reject_missing_row_ids(table, [by_id[2], by_id[1]])


def test_fetch_blob_apis_reject_deleted_stable_row_ids(tmp_path):
    db = lancedb.connect(
        tmp_path, storage_options={"new_table_enable_stable_row_ids": "true"}
    )
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = db.create_table("stable_deleted", schema=schema)
    table.add([{"id": 1, "image": b"one"}, {"id": 2, "image": b"two"}])
    by_id = _row_ids_by_id(table)
    table.delete("id = 2")

    _assert_fetch_apis_reject_missing_row_ids(
        table,
        [by_id[2], by_id[1]],
        expected=(
            "1 of 2 requested row IDs are deleted or unknown; "
            f"first missing: [{by_id[2]}]"
        ),
    )


def test_fetch_blob_ranges_empty_requests_returns_empty_array():
    table = _blob_table("range_empty", [{"id": 1, "image": b"x"}])
    assert table.fetch_blob_ranges("image", []).to_pylist() == []


@pytest.mark.asyncio
async def test_async_fetch_blob_ranges():
    db = await lancedb.connect_async("memory:///")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = await db.create_table("range_async", schema=schema)
    await table.add([{"id": 1, "image": b"abcdefghij"}])
    hits = await table.query().with_row_id().to_arrow()
    row_id = hits["_rowid"][0].as_py()

    ranges = await table.fetch_blob_ranges("image", [(row_id, 1, 3), (row_id, 6, 2)])

    assert ranges.to_pylist() == [b"bcd", b"gh"]


def test_fetch_blobs_nested_path():
    db = lancedb.connect("memory:///")
    info = pa.StructArray.from_arrays(
        [
            pa.array(["first", "second"], type=pa.string()),
            _blob_array("blob", [b"nested-alpha", b"nested-beta"]),
        ],
        names=["name", "blob"],
    )
    data = pa.Table.from_arrays(
        [pa.array([1, 2], type=pa.int64()), info],
        names=["id", "info"],
    )
    table = db.create_table("nested", data=data)

    by_id = _row_ids_by_id(table)
    blobs = table.fetch_blobs("info.blob", [by_id[1], by_id[2]])
    assert [blobs[0].as_py(), blobs[1].as_py()] == [b"nested-alpha", b"nested-beta"]

    # The source path's parent name now holds a string column in the hits.
    hits = table.search().select({"id": "id", "info": "info.name", "b": "info.blob"})
    blobs = table.fetch_blobs("info.blob", hits.to_arrow())
    assert blobs.to_pylist() == [b"nested-alpha", b"nested-beta"]

    # The slice gives the struct that stores a blob an offset inside its parent.
    table = db.create_table("sliced", data=data.slice(1))
    blobs = table.fetch_blobs("info.blob", [_row_ids_by_id(table)[2]])
    assert blobs.to_pylist() == [b"nested-beta"]


def test_fetch_blob_files_lazy_read():
    payload = b"lazy-read" * 100
    table = _blob_table("lazy", [{"id": 1, "image": payload}])
    by_id = _row_ids_by_id(table)
    handles = table.fetch_blob_files("image", [by_id[1]])
    assert len(handles) == 1
    assert handles[0].read() == payload
    handles[0].close()
    assert handles[0].closed
    with pytest.raises(ValueError, match="read of closed file"):
        handles[0].read()


def test_blob_file_finalizer_and_close_on_runtime_worker():
    # A tokio panic in IOBase.__del__ is printed but does not fail the add call.
    # Run in a child process so the assertion catches that panic on stderr.
    script = textwrap.dedent(
        """\
        import gc
        import threading

        import lancedb
        import pyarrow as pa

        db = lancedb.connect("memory:///")
        schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
        table = db.create_table("finalize", schema=schema)
        table.add([{"id": 1, "image": b"first"}])
        hits = table.search().with_row_id(True).limit(1).to_arrow()
        row_id = hits["_rowid"][0].as_py()
        gc_handle, explicit_handle = table.fetch_blob_files("image", [row_id, row_id])

        gc.disable()
        cycle = [gc_handle]
        cycle.append(cycle)
        del gc_handle, cycle

        observed = []
        def on_progress(_):
            if not observed:
                observed.append((
                    threading.current_thread() is not threading.main_thread(),
                    explicit_handle.closed,
                    gc.collect(),
                ))
                explicit_handle.close()

        table.add([{"id": 2, "image": b"second"}], progress=on_progress)
        gc.enable()

        assert len(observed) == 1, observed
        assert observed[0][0] is True, observed
        assert observed[0][1] is False, observed
        assert observed[0][2] > 0, observed
        assert explicit_handle.closed
        explicit_handle.close()  # Close remains idempotent after the worker call.
        try:
            explicit_handle.read()
        except ValueError as error:
            assert "read of closed file" in str(error)
        else:
            raise AssertionError("a closed blob file was readable")
        print("worker close completed")
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, check=False
    )
    assert result.returncode == 0, result.stderr
    assert "Cannot start a runtime from within a runtime" not in result.stderr
    assert "worker close completed" in result.stdout


def test_fetch_blob_files_null_alignment():
    table = _blob_table(
        "lazy_nulls",
        [{"id": 1, "image": b"here"}, {"id": 2, "image": None}],
    )
    by_id = _row_ids_by_id(table)
    handles = table.fetch_blob_files("image", [by_id[2], by_id[1]])
    assert len(handles) == 2
    assert handles[0] is None
    assert handles[1].read() == b"here"


def test_fetch_blobs_rejects_non_blob_column():
    table = _blob_table("reject", [{"id": 1, "image": b"x"}])
    with pytest.raises(ValueError, match="not a blob column"):
        table.fetch_blobs("id", [0])


def test_take_blob_files_by_live_offset():
    table = _blob_table(
        "blob_offsets",
        [
            {"id": 0, "image": b"deleted"},
            {"id": 1, "image": b"alpha"},
            {"id": 2, "image": None},
        ],
    )
    table.add([{"id": 3, "image": b""}, {"id": 4, "image": b"delta"}])
    table.delete("id = 0")

    first, null, empty, second, duplicate = table.take_blob_files(
        "image", (3, 1, 2, 0, 3), buffer_size=0
    )
    assert null is None
    with first, empty, second, duplicate:
        assert first.read(2) == b"de"
        assert duplicate.tell() == 0
        assert duplicate.read() == b"delta"
        assert first.read() == b"lta"
        assert second.read() == b"alpha"
        assert empty.size() == 0
        assert empty.read() == b""

    assert table.take_blob_files("image", []) == []
    with pytest.raises(ValueError, match="is not a blob column"):
        table.take_blob_files("id", [0])
    with pytest.raises(ValueError, match="no column named 'missing'"):
        table.take_blob_files("missing", [0])
    with pytest.raises(ValueError, match="non-negative"):
        table.take_blob_files("image", [0, -1])
    with pytest.raises(ValueError, match="row offset 4 is out of range"):
        table.take_blob_files("image", [0, 4])
    with pytest.raises(ValueError, match="buffer_size must be non-negative"):
        table.take_blob_files("image", [0], buffer_size=-1)


@pytest.mark.asyncio
async def test_async_take_blob_files_keep_the_snapshot_after_table_closes(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("video")])
    table = await db.create_table("videos", schema=schema)
    await table.add([{"id": 1, "video": b"first"}, {"id": 2, "video": b"second"}])
    original_version = await table.version()
    await table.delete("id = 1")
    [latest] = await table.take_blob_files("video", [0])
    await table.checkout(original_version)
    [historical] = await table.take_blob_files("video", [0], buffer_size=8)
    await table.checkout_latest()
    table.close()

    with latest, historical:
        assert await latest.aread() == b"second"
        assert await historical.aread() == b"first"


def test_legacy_v1_query_omits_auto_row_id():
    table = _legacy_v1_table("legacy_v1")
    hits = table.search().select(["legacy"]).limit(10).to_arrow()
    assert "_rowid" not in hits.column_names


def test_legacy_blob_batches_fetch_at_query_snapshot():
    table = _legacy_v1_table("legacy_batches")
    old_version = table.version
    table.add([{"id": 2, "legacy": b"new"}])
    reader = table.search().where("id = 2").to_batches(blob_mode="bytes")

    table.checkout(old_version)
    assert reader.read_all().to_pylist() == [{"id": 2, "legacy": b"new"}]


def test_fetch_legacy_v1_blobs():
    table = _legacy_v1_table("legacy_fetch")
    table.add(
        [
            {"id": 2, "legacy": None},
            {"id": 3, "legacy": b""},
            {"id": 4, "legacy": b"another fragment"},
        ]
    )
    hits = table.search().select(["id", "legacy"]).with_row_id(True).to_arrow()
    assert pa.types.is_struct(hits["legacy"].type)
    by_id = dict(zip(hits["id"].to_pylist(), hits["_rowid"].to_pylist()))
    row_ids = [by_id[i] for i in [4, 2, 1, 3, 4]]
    expected = [b"another fragment", None, b"old", b"", b"another fragment"]
    assert table.fetch_blobs("legacy", row_ids).to_pylist() == expected
    assert table.blob_columns() == ["legacy"]
    assert table.fetch_blobs("legacy", hits).to_pylist() == [
        b"old",
        None,
        b"",
        b"another fragment",
    ]
    assert table.fetch_blobs("legacy", []).to_pylist() == []
    assert table.fetch_blob_files("legacy", []) == []
    [positional] = table.take_blob_files("legacy", [3])
    with positional:
        assert positional.read() == b"another fragment"

    handles = table.fetch_blob_files("legacy", row_ids)
    assert len(handles) == len(expected)
    for handle, payload in zip(handles, expected):
        if payload is None:
            assert handle is None
        else:
            with handle:
                assert handle.size() == len(payload)
                assert handle.read(2) == payload[:2]
                assert handle.seek(0) == 0
                assert handle.read() == payload

    assert table.fetch_blob_ranges(
        "legacy", [(by_id[4], 8, 8), (by_id[2], 0, 1), (by_id[3], 0, 0)]
    ).to_pylist() == [b"fragment", None, b""]

    table.delete("id = 2")
    for fetch in [table.fetch_blobs, table.fetch_blob_files]:
        with pytest.raises(ValueError, match="row ids but some do not exist"):
            fetch("legacy", [by_id[1], by_id[2]])


@pytest.mark.asyncio
async def test_async_fetch_legacy_v1_blobs(tmp_path):
    lance = pytest.importorskip("lance")
    table = _legacy_v1_table("legacy_async_source")
    # Open a dataset written by Lance independently of the LanceDB connection.
    lance.write_dataset(
        pa.Table.from_pylist(
            [{"id": 1, "legacy": b"old"}, {"id": 2, "legacy": None}],
            schema=table.schema,
        ),
        tmp_path / "legacy.lance",
        data_storage_version="2.0",
    )
    db = await lancedb.connect_async(tmp_path)
    table = await db.open_table("legacy")
    assert await table.blob_columns() == ["legacy"]
    hits = await table.query().with_row_id().to_arrow()
    assert (await table.fetch_blobs("legacy", hits)).to_pylist() == [b"old", None]
    handles = await table.fetch_blob_files("legacy", hits)
    assert handles[0].read() == b"old"
    handles[0].close()
    assert handles[1] is None


@pytest.mark.asyncio
async def test_async_fetch_blob_files_lazy_read():
    db = await lancedb.connect_async("memory:///")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = await db.create_table("async_lazy", schema=schema)
    payload = b"async-lazy" * 100
    await table.add([{"id": 1, "image": payload}])
    hits = (
        await table.query().select({"image_alias": "image"}).limit(10).to_arrow()
    ).combine_chunks()
    assert "_rowid" not in hits.column_names
    handles = await table.fetch_blob_files("image", hits)
    assert len(handles) == 1
    assert await handles[0].aread() == payload
    handles[0].close()
    with pytest.raises(ValueError, match="read of closed file"):
        await handles[0].aread()


def test_fetch_blobs_from_query_result_without_row_id_raises():
    table = _blob_table("no_rowid", [{"id": 1, "image": b"x"}])
    hits = table.search().select(["id"]).to_arrow()
    assert "_rowid" not in hits.column_names
    with pytest.raises(ValueError, match="take_offsets") as exc:
        table.fetch_blobs("image", hits)
    message = str(exc.value)
    assert "with_row_id=True" in message
    assert "list of row ids" in message


_HYBRID_BLOB_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("text", pa.utf8()),
        pa.field("vector", pa.list_(pa.float32(), list_size=2)),
        lancedb.blob("image"),
    ]
)
_HYBRID_BLOB_ROWS = [
    {"id": 1, "text": "hello alpha", "vector": [1.0, 0.0], "image": b"alpha"},
    {"id": 2, "text": "hello beta", "vector": [0.9, 0.1], "image": b"beta"},
    {"id": 3, "text": "other", "vector": [0.0, 1.0], "image": b"other"},
]


def _hybrid_blob_table(db):
    table = db.create_table("hybrid_blob_fetch", schema=_HYBRID_BLOB_SCHEMA)
    table.add(_HYBRID_BLOB_ROWS)
    table.create_index("text", config=FTS(with_position=False))
    return table


async def _hybrid_blob_table_async(db):
    table = await db.create_table("hybrid_blob_fetch_async", schema=_HYBRID_BLOB_SCHEMA)
    await table.add(_HYBRID_BLOB_ROWS)
    await table.create_index("text", config=FTS(with_position=False))
    return table


def test_blob_v2_hybrid_fetch_blobs():
    table = _hybrid_blob_table(lancedb.connect("memory:///"))
    hits = (
        table.search(query_type="hybrid")
        .vector([1.0, 0.0])
        .text("hello")
        .select(["id", "image"])
        .limit(2)
        .to_arrow()
    )

    assert "_rowid" not in hits.column_names
    assert "_lance_row_id" in hits.schema.field("image").type.names
    blobs = table.fetch_blobs("image", hits)
    assert {blobs[i].as_py() for i in range(len(blobs))} == {b"alpha", b"beta"}


@pytest.mark.parametrize("blob_mode", ["lazy", "descriptions", "bytes"])
def test_hybrid_late_materialization_preserves_blob_modes(
    tmp_path, monkeypatch, blob_mode
):
    table = _hybrid_blob_table(lancedb.connect(tmp_path))
    query = (
        table.search(query_type="hybrid")
        .vector([1.0, 0.0])
        .text("hello")
        .select(["image", "id"])
        .limit(2)
    )
    with monkeypatch.context() as eager:
        eager.setattr(query, "_late_materialization_snapshot", lambda: None)
        expected = query.to_arrow(blob_mode=blob_mode)
        expected_batches = query.to_batches(1, blob_mode=blob_mode).read_all()

    assert query.to_arrow(blob_mode=blob_mode).equals(expected, check_metadata=True)
    result_batches = query.to_batches(1, blob_mode=blob_mode).read_all()
    assert result_batches.equals(expected_batches, check_metadata=True)


@pytest.mark.parametrize("blob_mode", ["lazy", "descriptions", "bytes"])
def test_hybrid_to_pandas_preserves_blob_modes(tmp_path, monkeypatch, blob_mode):
    pandas = pytest.importorskip("pandas")
    table = _hybrid_blob_table(lancedb.connect(tmp_path))
    query = (
        table.search(query_type="hybrid")
        .vector([1.0, 0.0])
        .text("hello")
        .select(["image", "id"])
        .limit(2)
    )
    with monkeypatch.context() as eager:
        eager.setattr(query, "_late_materialization_snapshot", lambda: None)
        expected = query.to_pandas(blob_mode=blob_mode)

    pandas.testing.assert_frame_equal(query.to_pandas(blob_mode=blob_mode), expected)


def _blob_query_shape(table, shape):
    if shape == "scan":
        return table.search().where("id < 3")
    if shape == "vector":
        return table.search([1.0, 0.0])
    if shape == "fts":
        return table.search("hello", query_type="fts")
    if shape == "take":
        return table.take_offsets([0, 1])
    return table.search(query_type="hybrid").vector([1.0, 0.0]).text("hello")


@pytest.mark.parametrize("kind", ["scan", "vector", "fts", "reranked_fts", "hybrid"])
def test_sync_blob_batches_fetch_at_query_snapshot(tmp_path, monkeypatch, kind):
    db = lancedb.connect(
        tmp_path, storage_options={"new_table_enable_stable_row_ids": "true"}
    )
    table = _hybrid_blob_table(db)
    old_version = table.version
    row_id = _row_ids_by_id(table)[1]
    table.merge_insert("id").when_matched_update_all().execute(
        [{**_HYBRID_BLOB_ROWS[0], "image": b"new alpha"}]
    )
    row_ids = _row_ids_by_id(table)
    assert row_ids[1] == row_id
    table.create_index("text", config=FTS(with_position=False), replace=True)
    query_version = table.version
    query = _blob_query_shape(table, "fts" if kind == "reranked_fts" else kind)
    if kind == "reranked_fts":
        query = query.rerank(RRFReranker())
    query = query.where("id < 3").select(["id", "image"]).limit(2)
    lazy = query.to_batches(1).read_all()
    assert "_rowid" in lazy.column_names
    assert dict(
        zip(lazy["id"].to_pylist(), table.fetch_blobs("image", lazy).to_pylist())
    ) == {
        1: b"new alpha",
        2: b"beta",
    }

    fetch = type(table).fetch_blobs
    calls = []

    def record_fetch(handle, column, row_ids):
        calls.append((handle.version, row_ids))
        return fetch(handle, column, row_ids)

    monkeypatch.setattr(type(table), "fetch_blobs", record_fetch)
    reader = query.to_batches(1, blob_mode="bytes")
    assert calls == []
    table.checkout(old_version)
    assert fetch(table, "image", [row_id]).to_pylist() == [b"alpha"]
    first = next(reader)
    assert calls == [(query_version, [row_ids[first["id"][0].as_py()]])]
    batches = [first, *reader]

    assert len(calls) == 2
    assert calls[1] == (query_version, [row_ids[batches[1]["id"][0].as_py()]])
    assert "_rowid" not in reader.schema.names
    assert {
        row["id"]: row["image"] for batch in batches for row in batch.to_pylist()
    } == {
        1: b"new alpha",
        2: b"beta",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["scan", "vector", "take", "fts", "hybrid"])
async def test_async_blob_reader_keeps_query_snapshot(kind):
    db = await lancedb.connect_async(
        "memory:///", storage_options={"new_table_enable_stable_row_ids": "true"}
    )
    table = await db.create_table(
        "photos",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("generation", pa.int64()),
                pa.field("caption", pa.string()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
                lancedb.blob("image"),
            ]
        ),
    )
    row = {"id": 1, "vector": [1.0, 0.0], "caption": "photo"}
    await table.add([{**row, "generation": 1, "image": b"old"}])
    if kind in ("fts", "hybrid"):
        await table.create_index("caption", config=FTS(with_position=False))
    old_version = await table.version()
    await (
        table.merge_insert("id")
        .when_matched_update_all()
        .execute([{**row, "generation": 2, "image": b"new"}])
    )
    query = table.query().where("id = 1")
    if kind == "take":
        query = table.take_offsets([0])
    if kind in ("vector", "hybrid"):
        query = query.nearest_to([1.0, 0.0])
    if kind in ("fts", "hybrid"):
        query = query.nearest_to_text("photo", columns=["caption"])
    query = query.select(["generation", "image"])
    reader = await query.to_batches(max_batch_length=1, blob_mode="bytes")
    # Stable row ids refer to different bytes after moving the original handle.
    await table.checkout(old_version)
    control = await query.to_arrow(blob_mode="bytes")
    assert list(
        zip(control["generation"].to_pylist(), control["image"].to_pylist())
    ) == [(1, b"old")]
    result = pa.Table.from_batches(await reader.read_all(), schema=reader.schema)
    assert list(zip(result["generation"].to_pylist(), result["image"].to_pylist())) == [
        (2, b"new")
    ]


@pytest.mark.asyncio
async def test_async_blob_to_pandas_reads_schema_from_query_snapshot(monkeypatch):
    pytest.importorskip("pandas")
    db = await lancedb.connect_async(
        "memory:///", storage_options={"new_table_enable_stable_row_ids": "true"}
    )
    table = await db.create_table(
        "photos", schema=pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    )
    await table.add([{"id": 1, "image": b"old"}])
    old_version = await table.version()
    await (
        table.merge_insert("id")
        .when_matched_update_all()
        .execute([{"id": 1, "image": b"new"}])
    )

    schema_calls = []
    table_type = type(table)
    original_schema = table_type.schema

    async def schema_after_checkout(handle):
        schema_calls.append(handle)
        if len(schema_calls) == 1:
            await table.checkout(old_version)
        return await original_schema(handle)

    monkeypatch.setattr(table_type, "schema", schema_after_checkout)
    result = await table.query().to_pandas(blob_mode="bytes")
    assert result["image"].tolist() == [b"new"]
    assert len(schema_calls) == 1
    assert schema_calls[0] is not table


@pytest.mark.parametrize("with_row_id", [None, True, False])
@pytest.mark.parametrize("blob_mode", ["bytes", "descriptions"])
@pytest.mark.parametrize("shape", ["scan", "vector", "fts", "hybrid"])
def test_blob_mode_for_every_query_shape(shape, blob_mode, with_row_id):
    pytest.importorskip("pandas")
    table = _hybrid_blob_table(lancedb.connect("memory:///"))
    query = _blob_query_shape(table, shape).select(["id", "image"]).limit(2)
    if with_row_id is not None:
        query = query.with_row_id(with_row_id)

    hits = query.to_arrow(blob_mode=blob_mode)

    assert ("_rowid" in hits.column_names) == (with_row_id is True)
    images = {row["id"]: row["image"] for row in hits.to_pylist()}
    if blob_mode == "bytes":
        assert images == {1: b"alpha", 2: b"beta"}
    else:
        assert sorted(images) == [1, 2]
        assert all("_lance_row_id" not in image for image in images.values())
    df = query.to_pandas(blob_mode=blob_mode)
    assert dict(zip(df["id"], df["image"])) == images
    reader = query.to_batches(batch_size=1, blob_mode=blob_mode)
    assert reader.schema == hits.schema
    assert reader.read_all().equals(hits)


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", ["scan", "vector", "fts", "hybrid"])
async def test_async_blob_bytes_for_every_query_shape(shape):
    pytest.importorskip("pandas")
    db = await lancedb.connect_async("memory:///")
    table = await _hybrid_blob_table_async(db)
    query = table.query()
    if shape in ("vector", "hybrid"):
        query = query.nearest_to([1.0, 0.0])
    if shape in ("fts", "hybrid"):
        query = query.nearest_to_text("hello")
    if shape == "scan":
        query = query.where("id < 3")
    query = query.select(["id", "image"]).limit(2)

    hits = await query.to_arrow(blob_mode="bytes")

    assert {row["id"]: row["image"] for row in hits.to_pylist()} == {
        1: b"alpha",
        2: b"beta",
    }
    df = await query.to_pandas(blob_mode="bytes")
    assert dict(zip(df["id"], df["image"])) == {1: b"alpha", 2: b"beta"}


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", ["scan", "vector", "fts", "hybrid"])
@pytest.mark.parametrize("blob_mode", ["lazy", "descriptions", "bytes"])
async def test_async_to_batches_blob_modes(shape, blob_mode, monkeypatch):
    db = await lancedb.connect_async("memory:///")
    table = await _hybrid_blob_table_async(db)
    query = table.query()
    if shape in ("vector", "hybrid"):
        query = query.nearest_to([1.0, 0.0])
    if shape in ("fts", "hybrid"):
        query = query.nearest_to_text("hello")
    if shape == "scan":
        query = query.where("id < 3")
    query = query.select({"id": "id", "payload": "image"}).limit(2)
    fetched = []
    fetch_blobs = table.fetch_blobs

    async def fetch(column, row_ids):
        fetched.append(row_ids)
        return await fetch_blobs(column, row_ids)

    monkeypatch.setattr(table, "fetch_blobs", fetch)
    reader = await query.to_batches(max_batch_length=1, blob_mode=blob_mode)
    assert fetched == []
    first = await reader.__anext__()
    assert len(fetched) == (1 if blob_mode == "bytes" else 0)
    batches = [first, *[batch async for batch in reader]]
    assert all(batch.num_rows == 1 for batch in batches)
    assert all(batch.schema == reader.schema for batch in batches)
    if blob_mode == "bytes":
        assert len(fetched) == 2
        assert {
            row["id"]: row["payload"] for b in batches for row in b.to_pylist()
        } == {
            1: b"alpha",
            2: b"beta",
        }
    if blob_mode != "lazy":
        assert "_rowid" not in reader.schema.names
        assert "_lance_row_id" not in str(reader.schema)
    else:
        assert "_rowid" in reader.schema.names


class _KeepAllScoresReranker(Reranker):
    """Rebuilds the merged table like model rerankers with return_score="all"."""

    def __init__(self):
        super().__init__(return_score="all")

    def rerank_hybrid(self, query, vector_results, fts_results):
        combined = self._merge_and_keep_scores(vector_results, fts_results)
        scores = pa.array([1.0] * len(combined), type=pa.float32())
        return combined.append_column("_relevance_score", scores)


class _RecordingVectorReranker(Reranker):
    def __init__(self):
        super().__init__(return_score="all")
        self.calls = []

    def rerank_hybrid(self, query, vector_results, fts_results):
        raise AssertionError("vector queries must not call rerank_hybrid")

    def rerank_vector(self, query, vector_results):
        self.calls.append((query, vector_results))
        return vector_results.append_column(
            "_relevance_score",
            pa.array([1.0] * len(vector_results), type=pa.float32()),
        )


@pytest.mark.parametrize("blob_mode", ["descriptions", "bytes"])
def test_vector_to_arrow_reranks_before_blob_conversion(blob_mode, monkeypatch):
    db = lancedb.connect("memory:///")
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("vector", pa.list_(pa.float32(), list_size=2)),
            lancedb.blob("image"),
        ]
    )
    table = db.create_table(f"vector_rerank_{blob_mode}", schema=schema)
    rows = 1100
    table.add(
        [
            {
                "id": row_id,
                "vector": [1.0, float(row_id % 2)],
                "image": f"image-{row_id}".encode(),
            }
            for row_id in range(rows)
        ]
    )
    fetched = []
    fetch_blobs = table.fetch_blobs

    def fetch(column, row_ids):
        fetched.append((column, len(row_ids)))
        return fetch_blobs(column, row_ids)

    monkeypatch.setattr(table, "fetch_blobs", fetch)
    reranker = _RecordingVectorReranker()
    hits = (
        table.search([1.0, 0.0])
        .limit(rows)
        .select(["id", "image"])
        .rerank(reranker, "hello")
        .to_arrow(blob_mode=blob_mode)
    )

    assert len(reranker.calls) == 1
    query, source = reranker.calls[0]
    assert query == "hello"
    # The reranker sees descriptors, not already-converted payload bytes.
    assert not pa.types.is_large_binary(source.schema.field("image").type)
    assert "_relevance_score" in hits.column_names
    assert len(hits) == rows
    if blob_mode == "bytes":
        # The whole lazy result is materialized before one aggregate conversion.
        assert fetched == [("image", rows)]
        assert pa.types.is_large_binary(hits.schema.field("image").type)
    else:
        assert fetched == []
        assert not pa.types.is_large_binary(hits.schema.field("image").type)


def test_bytes_mode_rejects_legacy_blob_after_reranker_drops_metadata(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "legacy_rerank",
        pa.table(
            {
                "id": pa.array([1, 2], pa.int64()),
                "text": ["hello alpha", "hello beta"],
                "vector": pa.array(
                    [[1.0, 0.0], [0.9, 0.1]], type=pa.list_(pa.float32(), 2)
                ),
                "blob": pa.array([b"one", b"two"], pa.large_binary()),
            },
            schema=_HYBRID_BLOB_SCHEMA.remove(3).append(
                pa.field(
                    "blob", pa.large_binary(), metadata={"lance-encoding:blob": "true"}
                )
            ),
        ),
        storage_options={"new_table_data_storage_version": "2.1"},
    )
    table.create_index("text", config=FTS(with_position=False))
    query = (
        table.search(query_type="hybrid")
        .vector([1.0, 0.0])
        .text("hello")
        .rerank(_KeepAllScoresReranker())
    )

    with pytest.raises(ValueError, match=r"\['blob'\].*local plain scans"):
        query.to_arrow(blob_mode="bytes")


@pytest.mark.parametrize("source", ["`image`", "IMAGE"])
def test_bytes_mode_rejects_blob_spelling_after_reranker_drops_metadata(source):
    table = _hybrid_blob_table(lancedb.connect("memory:///"))
    query = (
        table.search(query_type="hybrid")
        .vector([1.0, 0.0])
        .text("hello")
        .select({"id": "id", "pic": source})
        .rerank(_KeepAllScoresReranker())
    )

    with pytest.raises(ValueError, match=r"could not match result columns \['pic'\]"):
        query.to_arrow(blob_mode="bytes")


@pytest.mark.asyncio
async def test_blob_v2_hybrid_fetch_blobs_async():
    db = await lancedb.connect_async("memory:///hybrid_blob_fetch_async")
    table = await _hybrid_blob_table_async(db)
    hits = await (
        table.query()
        .nearest_to([1.0, 0.0])
        .nearest_to_text("hello")
        .select(["id", "image"])
        .limit(2)
        .to_arrow()
    )

    assert "_rowid" not in hits.column_names
    assert "_lance_row_id" in hits.schema.field("image").type.names
    blobs = await table.fetch_blobs("image", hits)
    assert {blobs[i].as_py() for i in range(len(blobs))} == {b"alpha", b"beta"}


@pytest.mark.asyncio
async def test_async_hybrid_typed_blob_projection_preserves_source_column():
    db = await lancedb.connect_async("memory:///hybrid_typed_blob")
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("text", pa.utf8()),
            pa.field("vector", pa.list_(pa.float32(), list_size=2)),
            lancedb.blob("blob"),
        ]
    )
    table = await db.create_table("hybrid_typed_blob", schema=schema)
    await table.add(
        [
            {
                "id": 1,
                "text": "hello alpha",
                "vector": [1.0, 0.0],
                "blob": b"alpha",
            },
            {
                "id": 2,
                "text": "hello beta",
                "vector": [0.9, 0.1],
                "blob": b"beta",
            },
        ]
    )
    await table.create_index("text", config=FTS(with_position=False))

    hits = await (
        table.query()
        .nearest_to([1.0, 0.0])
        .nearest_to_text("hello")
        .select({"blob_alias": col("blob")})
        .limit(2)
        .to_arrow()
    )

    assert "_lance_row_id" in hits.schema.field("blob_alias").type.names
    blobs = await table.fetch_blobs("blob", hits)
    assert {blobs[i].as_py() for i in range(len(blobs))} == {b"alpha", b"beta"}


def test_blob_file_seek_read_and_read_range():
    payload = _identifiable_payload(1024)
    table = _blob_table("seek_read", [{"id": 1, "image": payload}])
    by_id = _row_ids_by_id(table)
    handle = table.fetch_blob_files("image", [by_id[1]])[0]

    assert handle.seek(100) == 100
    assert handle.read(16) == payload[100:116]
    handle.seek(100)
    assert handle.read_range(500, 8) == payload[500:508]
    assert handle.tell() == 100

    with pytest.raises(ValueError, match="whence"):
        handle.seek(0, 99)


@pytest.mark.parametrize("target", [b"xx", memoryview(b"xx")])
def test_blob_file_readinto_rejects_readonly_buffer_without_advancing(target):
    table = _blob_table("readinto_readonly", [{"id": 1, "image": b"abcdef"}])
    row_id = _row_ids_by_id(table)[1]
    with table.fetch_blob_files("image", [row_id])[0] as handle:
        handle.seek(1)
        with pytest.raises(TypeError):
            handle.readinto(target)
        assert handle.tell() == 1

        writable = bytearray(2)
        assert handle.readinto(writable) == 2
        assert writable == b"bc"
        assert handle.read() == b"def"


def test_blob_file_matches_file_error_and_range_contract():
    payload = b"abcdef"
    table = _blob_table("file_contract", [{"id": 1, "image": payload}])
    row_id = _row_ids_by_id(table)[1]
    handle = table.fetch_blob_files("image", [row_id])[0]

    handle.seek(2)
    for offset, whence in [(-1, io.SEEK_SET), (-3, io.SEEK_CUR), (-7, io.SEEK_END)]:
        with pytest.raises(ValueError, match="negative seek value -1"):
            handle.seek(offset, whence)
        assert handle.tell() == 2

    assert handle.read(None) == payload[2:]
    handle.seek(2)
    assert handle.read1(2) == payload[2:4]
    assert handle.read1() == payload[4:]
    handle.seek(2)
    assert handle.read_ranges([(0, 2), (4, 2), (2, 0)]) == [b"ab", b"ef", b""]
    assert handle.tell() == 2

    with pytest.raises(ValueError):
        handle.read_range(5, 2)
    with pytest.raises(ValueError):
        handle.read_ranges([(0, 1), (5, 2)])
    assert handle.tell() == 2

    handle.close()
    assert repr(handle) == f"<BlobFile size={len(payload)}>"
    with pytest.raises(ValueError, match="read of closed file"):
        handle.read(1)
    with pytest.raises(ValueError, match="read of closed file"):
        handle.read(None)
    with pytest.raises(ValueError, match="read of closed file"):
        handle.read1(1)
    with pytest.raises(ValueError, match="read of closed file"):
        handle.readall()
    with pytest.raises(ValueError, match="readinto of closed file"):
        handle.readinto(bytearray(1))
    with pytest.raises(ValueError, match="seek of closed file"):
        handle.seek(0)
    with pytest.raises(ValueError, match="seek of closed file"):
        handle.seek(0, io.SEEK_CUR)
    with pytest.raises(ValueError, match="seek of closed file"):
        handle.seek(0, io.SEEK_END)
    with pytest.raises(ValueError, match="tell of closed file"):
        handle.tell()
    with pytest.raises(ValueError, match="closed"):
        handle.readable()
    with pytest.raises(ValueError, match="closed"):
        handle.seekable()
    with pytest.raises(ValueError):
        handle.read_range(0, 1)
    with pytest.raises(ValueError):
        handle.read_ranges([])
    with pytest.raises(RuntimeError, match="blob file is already closed"):
        handle._inner.read_ranges([(0, 1)])


def test_fetch_blob_files_from_query_partial_read():
    payload = _identifiable_payload(65536)
    table = _blob_table("query_partial", [{"id": 1, "image": payload}])
    hits = table.search().select(["id", "image"]).limit(1).to_arrow()
    assert "_rowid" not in hits.column_names

    handle = table.fetch_blob_files("image", hits)[0]
    assert handle.size() == 65536
    assert handle.read_range(0, 128) == payload[:128]
    assert handle.tell() == 0
    assert handle.seek(40000) == 40000
    assert handle.read(16) == payload[40000:40016]


def test_blob_file_buffered_reader():
    payload = _identifiable_payload(4096)
    table = _blob_table("buffered_reader", [{"id": 1, "image": payload}])
    hits = table.search().select(["id", "image"]).limit(1).to_arrow()
    handle = table.fetch_blob_files("image", hits)[0]
    reader = io.BufferedReader(handle)
    assert reader.read(8) == payload[:8]
    assert reader.read(8) == payload[8:16]
    assert reader.read() == payload[16:]
    reader.close()
    with pytest.raises(ValueError, match="closed"):
        reader.tell()
    with pytest.raises(ValueError, match="closed"):
        reader.seek(0)


def test_blob_file_large_read_does_not_overallocate():
    import tracemalloc

    payload = b"hello world"
    table = _blob_table("large_read", [{"id": 1, "image": payload}])
    handle = table.take_blob_files("image", [0])[0]

    # Reading with a requested size far larger than the blob must not pre-allocate
    # a bytearray of the requested size or overflow usize.
    tracemalloc.start()
    try:
        assert handle.read(50_000_000) == payload
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 1_000_000

    handle.seek(0)
    assert handle.read(10**15) == payload
    handle.seek(0)
    assert handle.read(10**30) == payload
    handle.seek(0)
    assert handle.read1(10**30) == payload
    handle.seek(0)
    assert handle.read(0) == b""
    assert handle.tell() == 0

    with pytest.raises(TypeError):
        handle.read(1.5)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        handle.read1(1.5)  # type: ignore[arg-type]

    # readinto must release its memoryview even if the underlying read fails.
    from lancedb._blob import BlobFile

    class _FailingInner:
        def is_closed(self) -> bool:
            return False

        def read_up_to(self, _n: int) -> bytes:
            raise RuntimeError("boom")

        def close(self) -> None:
            pass

    failing = BlobFile(_FailingInner())
    buf = bytearray(8)
    with pytest.raises(RuntimeError, match="boom"):
        failing.readinto(buf)
    buf.clear()
    assert buf == bytearray()


def test_fetch_blob_files_cross_fragment_nulls_and_dups():
    db = lancedb.connect("memory:///")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = db.create_table("cross_fragment", schema=schema)
    table.add([{"id": 1, "image": b"alpha"}])
    table.add([{"id": 2, "image": None}, {"id": 3, "image": b"beta"}])

    by_id = _row_ids_by_id(table)
    request = [by_id[3], by_id[2], by_id[1], by_id[3]]
    handles = table.fetch_blob_files("image", request)
    assert len(handles) == 4
    assert handles[1] is None
    assert handles[0].read() == b"beta"
    assert handles[2].read() == b"alpha"
    assert handles[3].seek(1) == 1
    assert handles[3].read() == b"eta"


def test_blob_file_pyav_decode_seek(tmp_path):
    av = pytest.importorskip("av")
    import fractions

    clip = tmp_path / "clip.mp4"
    with av.open(str(clip), mode="w") as container:
        stream = container.add_stream("mpeg4", rate=5)
        stream.width, stream.height, stream.pix_fmt = 32, 32, "yuv420p"
        stream.time_base = fractions.Fraction(1, 5)
        for pts in range(5):
            frame = av.VideoFrame(32, 32, "yuv420p")
            frame.pts = pts
            container.mux(stream.encode(frame))
        container.mux(stream.encode(None))

    table = _blob_table("pyav", [{"id": 1, "image": clip.read_bytes()}])
    hits = table.search().select(["image"]).limit(1).to_arrow()
    handle = table.fetch_blob_files("image", hits)[0]

    with av.open(handle) as container:
        stream = container.streams.video[0]
        container.seek(0)
        assert next(container.decode(stream)) is not None


def test_blob_v2_hybrid_fetch_blob_files_seek():
    table = _hybrid_blob_table(lancedb.connect("memory:///"))
    hits = (
        table.search(query_type="hybrid")
        .vector([1.0, 0.0])
        .text("hello")
        .select(["id", "image"])
        .limit(2)
        .to_arrow()
    )
    assert "_rowid" not in hits.column_names

    handles = table.fetch_blob_files("image", hits)
    assert len(handles) == 2
    assert {handle.read_range(0, 2) for handle in handles} == {b"al", b"be"}
    first = handles[0]
    assert first.seek(1) == 1
    assert first.read(2) in {b"lp", b"et"}


def test_blob_file_header_sniff_from_search():
    payload = b"%PDF-1.7\n" + bytes(4096)
    table = _blob_table("header_sniff", [{"id": 1, "image": payload}])
    hits = table.search().select(["id", "image"]).limit(1).to_arrow()
    handle = table.fetch_blob_files("image", hits)[0]
    assert handle.read_range(0, 4) == b"%PDF"
    assert handle.tell() == 0


def test_blob_file_multiple_handles_independent_cursors():
    table = _blob_table(
        "multi_handle",
        [{"id": 1, "image": b"first-payload"}, {"id": 2, "image": b"second-payload"}],
    )
    by_id = _row_ids_by_id(table)
    first, second = table.fetch_blob_files("image", [by_id[1], by_id[2]])
    assert first.seek(6) == 6
    assert second.tell() == 0
    assert first.read(7) == b"payload"
    assert second.read(6) == b"second"


def test_fetch_blob_files_nested_path_seek():
    db = lancedb.connect("memory:///")
    info = pa.StructArray.from_arrays(
        [
            pa.array(["first", "second"], type=pa.string()),
            _blob_array("blob", [b"nested-alpha", b"nested-beta"]),
        ],
        names=["name", "blob"],
    )
    data = pa.Table.from_arrays(
        [pa.array([1, 2], type=pa.int64()), info],
        names=["id", "info"],
    )
    table = db.create_table("nested_seek", data=data)
    by_id = _row_ids_by_id(table)
    handle = table.fetch_blob_files("info.blob", [by_id[2]])[0]
    assert handle.seek(7) == 7
    assert handle.read() == b"beta"


def test_fetch_blobs_survives_sort_after_query():
    table = _blob_table(
        "sort_survives",
        [{"id": i, "image": f"payload-{i}".encode()} for i in range(5)],
    )
    hits = table.search().select(["id", "image"]).to_arrow()
    sort_idx = pc.sort_indices(hits["id"], sort_keys=[("id", "descending")])
    sorted_hits = hits.take(sort_idx)

    blobs = table.fetch_blobs("image", sorted_hits)
    expected = [f"payload-{i}".encode() for i in sorted_hits["id"].to_pylist()]
    assert [blobs[i].as_py() for i in range(len(blobs))] == expected


def test_fetch_blobs_survives_filter_and_sort_after_query():
    table = _blob_table(
        "filter_sort_survives",
        [{"id": i, "image": f"payload-{i}".encode()} for i in range(5)],
    )
    hits = table.search().select(["id", "image"]).to_arrow()
    filtered = hits.filter(pc.field("id") >= 2)
    sort_idx = pc.sort_indices(filtered["id"], sort_keys=[("id", "descending")])
    filtered_sorted = filtered.take(sort_idx)

    blobs = table.fetch_blobs("image", filtered_sorted)
    expected = [f"payload-{i}".encode() for i in filtered_sorted["id"].to_pylist()]
    assert [blobs[i].as_py() for i in range(len(blobs))] == expected


def test_fetch_blob_files_survives_sort_after_query():
    table = _blob_table(
        "lazy_sort_survives",
        [{"id": i, "image": f"payload-{i}".encode()} for i in range(5)],
    )
    hits = table.search().select(["id", "image"]).to_arrow()
    sort_idx = pc.sort_indices(hits["id"], sort_keys=[("id", "descending")])
    sorted_hits = hits.take(sort_idx)

    handles = table.fetch_blob_files("image", sorted_hits)
    expected = [f"payload-{i}".encode() for i in sorted_hits["id"].to_pylist()]
    assert [handle.read() for handle in handles] == expected


def test_fetch_blobs_nested_path_survives_sort_after_query():
    db = lancedb.connect("memory:///")
    values = [f"payload-{i}".encode() for i in range(4)]
    info = pa.StructArray.from_arrays(
        [pa.array(["row"] * 4, type=pa.string()), _blob_array("blob", values)],
        names=["name", "blob"],
    )
    data = pa.Table.from_arrays(
        [pa.array(range(4), type=pa.int64()), info],
        names=["id", "info"],
    )
    table = db.create_table("nested_sort_survives", data=data)

    hits = table.search().to_arrow()
    sort_idx = pc.sort_indices(hits["id"], sort_keys=[("id", "descending")])
    sorted_hits = hits.take(sort_idx)

    blobs = table.fetch_blobs("info.blob", sorted_hits)
    expected = [f"payload-{i}".encode() for i in sorted_hits["id"].to_pylist()]
    assert [blobs[i].as_py() for i in range(len(blobs))] == expected


def _identifiable_payload(size: int) -> bytes:
    block = 256
    return b"".join(bytes([i % 256]) * block for i in range(size // block))


def _external_uri_blob_array(uris):
    blob_type = lancedb.blob("image").type
    storage_type = blob_type.storage_type
    child_names = [field.name for field in storage_type]
    assert "uri" in child_names, "blob layout no longer has a uri child"
    children = [
        pa.array(uris if field.name == "uri" else [None] * len(uris), type=field.type)
        for field in storage_type
    ]
    storage = pa.StructArray.from_arrays(children, fields=list(storage_type))
    return pa.ExtensionArray.from_storage(blob_type, storage)


def _external_uri_table_and_rows(name, uris, db_uri="memory:///"):
    db = lancedb.connect(db_uri)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = db.create_table(name, schema=schema)
    rows = pa.Table.from_arrays(
        [
            pa.array(range(len(uris)), type=pa.int64()),
            _external_uri_blob_array(uris),
        ],
        schema=schema,
    )
    return db, table, rows


def test_add_external_uri_struct_round_trips_with_flag(tmp_path):
    payload = b"external-uri-bytes"
    blob_path = tmp_path / "payload.bin"
    blob_path.write_bytes(payload)

    db, table, rows = _external_uri_table_and_rows(
        "external_struct", [blob_path.as_uri()], db_uri=tmp_path / "db"
    )
    table.add(rows, allow_external_blob_outside_bases=True)

    hits = table.search().with_row_id(True).to_arrow()
    with pytest.raises(ValueError, match="allow_external_blob_outside_bases"):
        table.fetch_blobs("image", hits)

    readable = db.open_table("external_struct", allow_external_blob_outside_bases=True)
    blobs = readable.fetch_blobs("image", hits)
    assert blobs[0].as_py() == payload


def test_add_external_uri_without_flag_raises(tmp_path):
    blob_path = tmp_path / "payload.bin"
    blob_path.write_bytes(b"unreachable")

    _, table, rows = _external_uri_table_and_rows(
        "external_no_flag", [blob_path.as_uri()]
    )
    with pytest.raises(ValueError, match="allow_external_blob_outside_bases"):
        table.add(rows)
    assert table.count_rows() == 0


def test_add_external_uri_string_round_trips_with_flag(tmp_path):
    payload = b"external-uri-bytes"
    blob_path = tmp_path / "payload.bin"
    blob_path.write_bytes(payload)

    db = lancedb.connect(tmp_path / "db")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = db.create_table("external_string", schema=schema)
    table.add(
        [{"id": 1, "image": blob_path.as_uri()}],
        allow_external_blob_outside_bases=True,
    )

    hits = table.search().with_row_id(True).to_arrow()
    with pytest.raises(ValueError, match="allow_external_blob_outside_bases"):
        table.fetch_blobs("image", hits)

    readable = db.open_table("external_string", allow_external_blob_outside_bases=True)
    blobs = readable.fetch_blobs("image", hits)
    assert blobs[0].as_py() == payload


@pytest.mark.parametrize("as_pandas", [False, True])
@pytest.mark.parametrize("as_blob", [False, True])
@pytest.mark.parametrize("minimal_schema", [False, True])
@pytest.mark.parametrize("position", [0, 4])
def test_add_external_blob_range_matches_storage_schema(
    tmp_path, as_pandas, as_blob, minimal_schema, position
):
    payload = b"0123456789abcdef"
    blob_path = tmp_path / "payload.bin"
    blob_path.write_bytes(payload)
    field = (
        pa.field("image", pa.large_binary(), metadata={"lance-encoding:blob": "true"})
        if minimal_schema
        else lancedb.blob("image")
    )
    db = lancedb.connect(tmp_path / "db")
    table = db.create_table(
        "ranges", schema=pa.schema([pa.field("id", pa.int64()), field])
    )
    if as_blob:
        Blob = pytest.importorskip("lance.blob").Blob
        value = Blob.from_uri(blob_path.as_uri(), position=position, size=6)
    else:
        value = {"uri": blob_path.as_uri(), "position": position, "size": 6}
    rows = [{"id": 1, "image": b"inline"}, {"id": 2, "image": value}]
    data = rows
    if as_pandas:
        data = pytest.importorskip("pandas").DataFrame(rows)

    if minimal_schema:
        with pytest.raises(ValueError, match="Blob column 'image'.*storage schema"):
            table.add(data, allow_external_blob_outside_bases=True)
        assert table.count_rows() == 0
    else:
        table.add(data, allow_external_blob_outside_bases=True)
        readable = db.open_table("ranges", allow_external_blob_outside_bases=True)
        by_id = _row_ids_by_id(readable)
        assert readable.fetch_blobs("image", [by_id[1], by_id[2]]).to_pylist() == [
            b"inline",
            payload[position : position + 6],
        ]


@pytest.mark.parametrize("as_pandas", [False, True])
def test_add_minimal_blob_schema_preserves_whole_file_and_inline_values(
    tmp_path, as_pandas
):
    Blob = pytest.importorskip("lance.blob").Blob
    payload = b"whole-file"
    blob_path = tmp_path / "payload.bin"
    blob_path.write_bytes(payload)
    uri = blob_path.as_uri()
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field(
                "image", pa.large_binary(), metadata={"lance-encoding:blob": "true"}
            ),
        ]
    )
    db = lancedb.connect(tmp_path / "db")
    table = db.create_table("minimal", schema=schema)
    values = [
        None,
        b"inline",
        Blob.from_bytes(b"from-blob"),
        uri,
        Blob.from_uri(uri),
        {"uri": uri, "position": None, "size": None},
    ]
    rows = [{"id": i, "image": value} for i, value in enumerate(values)]
    data = rows
    if as_pandas:
        data = pytest.importorskip("pandas").DataFrame(rows)
    table.add(data, allow_external_blob_outside_bases=True)

    readable = db.open_table("minimal", allow_external_blob_outside_bases=True)
    by_id = _row_ids_by_id(readable)
    assert readable.fetch_blobs(
        "image", [by_id[i] for i in range(len(values))]
    ).to_pylist() == [
        None,
        b"inline",
        b"from-blob",
        payload,
        payload,
        payload,
    ]


@pytest.mark.parametrize("nested", [False, True])
def test_two_field_blob_schema_never_drops_ranges(tmp_path, nested):
    """The input may have range fields that the requested schema lacks."""
    blob_path = tmp_path / "payload.bin"
    blob_path.write_bytes(b"0123456789")
    column = "doc.image" if nested else "image"
    two_fields = pa.struct([("data", pa.large_binary()), ("uri", pa.string())])
    four_fields = pa.struct(
        [*two_fields, ("position", pa.uint64()), ("size", pa.uint64())]
    )

    def table_of(storage, values, metadata=None):
        field = pa.field("image", storage, metadata=metadata)
        rows = [{"id": i, "image": value} for i, value in enumerate(values)]
        if nested:
            field = pa.field("doc", pa.struct([field]))
            rows = [{"id": row.pop("id"), "doc": row} for row in rows]
        schema = pa.schema([pa.field("id", pa.int64()), field])
        return pa.Table.from_pylist(rows, schema=schema)

    schema = table_of(
        two_fields, [], metadata={"ARROW:extension:name": "lance.blob.v2"}
    ).schema
    inline = {"data": b"inline"}
    ranged = {"uri": blob_path.as_uri(), "position": 4, "size": 6}
    db = lancedb.connect(tmp_path / "db")

    for name, values, expected in (
        ("no_ranges", [inline, None], [b"inline", None]),
        ("ranges", [inline, ranged, None], [b"inline", b"456789", None]),
    ):
        data = table_of(four_fields, values)
        db.create_table(
            name, data, schema=schema, allow_external_blob_outside_bases=True
        )
        table = db.open_table(name, allow_external_blob_outside_bases=True)
        by_id = _row_ids_by_id(table)
        blobs = table.fetch_blobs(column, [by_id[i] for i in range(len(values))])
        assert blobs.to_pylist() == expected

    invalid = table_of(four_fields, [{**inline, "position": 1, "size": 2}])
    with pytest.raises(ValueError, match="sets `position` and `size` but `uri`"):
        db.create_table("invalid", invalid, schema=schema)

    table = db.create_table("two_fields", schema=schema)
    with pytest.raises(RuntimeError, match="cannot store byte ranges"):
        table.add(
            table_of(four_fields, [ranged]), allow_external_blob_outside_bases=True
        )
    assert table.count_rows() == 0


@pytest.mark.parametrize("as_pandas", [False, True])
def test_add_bytes_and_uri_in_one_batch_preserves_external_uri(tmp_path, as_pandas):
    payload = b"external-payload"
    blob_path = tmp_path / "payload.bin"
    blob_path.write_bytes(payload)
    rows = [
        {"id": 1, "image": b"inline"},
        {"id": 2, "image": blob_path.as_uri()},
    ]
    db = lancedb.connect(tmp_path / "db")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = db.create_table("mixed", schema=schema)

    data = rows
    if as_pandas:
        data = pytest.importorskip("pandas").DataFrame(rows)
    table.add(data, allow_external_blob_outside_bases=True)

    readable = db.open_table("mixed", allow_external_blob_outside_bases=True)
    by_id = _row_ids_by_id(readable)
    assert readable.fetch_blobs("image", [by_id[1], by_id[2]]).to_pylist() == [
        b"inline",
        payload,
    ]


@pytest.mark.parametrize("as_pandas", [False, True])
def test_add_mixed_python_blob_values_preserves_external_uris(tmp_path, as_pandas):
    Blob = pytest.importorskip("lance.blob").Blob
    payload = b"external-payload"
    blob_path = tmp_path / "payload.bin"
    blob_path.write_bytes(payload)
    uri = blob_path.as_uri()
    rows = [
        {"id": 1, "image": b"inline"},
        {"id": 2, "image": uri},
        {"id": 3, "image": {"data": b"from-dict"}},
        {"id": 4, "image": Blob.from_bytes(b"from-blob")},
        {"id": 5, "image": Blob.from_uri(uri)},
        {"id": 6, "image": {"uri": uri}},
        {"id": 7, "image": None},
    ]
    db = lancedb.connect(tmp_path / "db")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = db.create_table("mixed", schema=schema)

    data = rows
    if as_pandas:
        data = pytest.importorskip("pandas").DataFrame(rows)
    table.add(data, allow_external_blob_outside_bases=True)

    readable = db.open_table("mixed", allow_external_blob_outside_bases=True)
    by_id = _row_ids_by_id(readable)
    assert readable.fetch_blobs(
        "image", [by_id[i] for i in range(1, 8)]
    ).to_pylist() == [
        b"inline",
        payload,
        b"from-dict",
        b"from-blob",
        payload,
        payload,
        None,
    ]


@pytest.mark.parametrize("as_pandas", [False, True])
def test_merge_insert_mixed_python_blobs_validates_external_uri(tmp_path, as_pandas):
    blob_path = tmp_path / "payload.bin"
    blob_path.write_bytes(b"external-payload")
    table = _blob_table("merge_mixed_uri", [{"id": 1, "image": b"before"}])
    rows = [
        {"id": 1, "image": b"updated"},
        {"id": 2, "image": blob_path.as_uri()},
    ]

    data = rows
    if as_pandas:
        data = pytest.importorskip("pandas").DataFrame(rows)
    with pytest.raises(ValueError, match="outside registered external bases"):
        (
            table.merge_insert("id")
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute(data)
        )
    assert table.count_rows() == 1


def test_merge_insert_external_uri_round_trips_with_flag(tmp_path):
    uris = []
    for name in ["updated", "inserted"]:
        blob_path = tmp_path / f"{name}.bin"
        blob_path.write_bytes(name.encode())
        uris.append(blob_path.as_uri())
    db, table, rows = _external_uri_table_and_rows(
        "merge_external", uris, db_uri=tmp_path / "db"
    )
    table.add([{"id": 0, "image": b"before"}])
    merge = (
        table.merge_insert("id").when_matched_update_all().when_not_matched_insert_all()
    )

    with pytest.raises(ValueError, match="outside registered external bases"):
        merge.execute(rows)
    assert table.count_rows() == 1

    result = merge.execute(rows, allow_external_blob_outside_bases=True)
    assert result.num_updated_rows == 1
    assert result.num_inserted_rows == 1

    readable = db.open_table("merge_external", allow_external_blob_outside_bases=True)
    hits = readable.search().with_row_id(True).to_arrow().sort_by("id")
    blobs = readable.fetch_blobs("image", hits)
    assert blobs.to_pylist() == [b"updated", b"inserted"]

    # The opt-in covers one execution, even when the builder is reused.
    with pytest.raises(ValueError, match="outside registered external bases"):
        merge.execute(rows)


@pytest.mark.asyncio
async def test_merge_insert_external_uri_round_trips_with_flag_async(tmp_path):
    blob_path = tmp_path / "payload.bin"
    blob_path.write_bytes(b"external-uri-bytes")
    _, _, rows = _external_uri_table_and_rows(
        "merge_external", [blob_path.as_uri()], db_uri=tmp_path / "db"
    )
    db = await lancedb.connect_async(tmp_path / "db")
    table = await db.open_table("merge_external")
    merge = table.merge_insert("id").when_not_matched_insert_all()

    with pytest.raises(ValueError, match="outside registered external bases"):
        await merge.execute(rows)
    assert await table.count_rows() == 0

    await merge.execute(rows, allow_external_blob_outside_bases=True)

    readable = await db.open_table(
        "merge_external", allow_external_blob_outside_bases=True
    )
    hits = await readable.query().with_row_id().to_arrow()
    blobs = await readable.fetch_blobs("image", hits)
    assert blobs.to_pylist() == [b"external-uri-bytes"]


@pytest.mark.parametrize("as_pandas", [False, True])
def test_merge_insert_python_blob_dicts_and_objects(as_pandas):
    Blob = pytest.importorskip("lance.blob").Blob
    table = _blob_table("merge_python_blobs", [{"id": 1, "image": b"before"}])
    rows = [
        {"id": 1, "image": b"updated"},
        {"id": 2, "image": {"data": b"from-dict"}},
        {"id": 3, "image": Blob.from_bytes(b"from-blob")},
    ]

    data = rows
    if as_pandas:
        data = pytest.importorskip("pandas").DataFrame(rows)
    result = (
        table.merge_insert("id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(data)
    )

    assert result.num_updated_rows == 1
    assert result.num_inserted_rows == 2
    by_id = _row_ids_by_id(table)
    assert table.fetch_blobs("image", [by_id[i] for i in range(1, 4)]).to_pylist() == [
        b"updated",
        b"from-dict",
        b"from-blob",
    ]


def test_create_table_with_python_blob_dict_and_object():
    Blob = pytest.importorskip("lance.blob").Blob
    db = lancedb.connect("memory:///")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = db.create_table(
        "create_python_blobs",
        data=[
            {"id": 1, "image": {"data": b"from-dict"}},
            {"id": 2, "image": Blob.from_bytes(b"from-blob")},
        ],
        schema=schema,
    )

    by_id = _row_ids_by_id(table)
    assert table.fetch_blobs("image", [by_id[1], by_id[2]]).to_pylist() == [
        b"from-dict",
        b"from-blob",
    ]


def _openable_descriptors(table, *, by_address):
    hits = (
        table.search()
        .select(["id", "image", "_rowaddr"])
        .with_row_id(True)
        .limit(100)
        .to_arrow(blob_mode="descriptions")
    )
    version = table.version
    committed_at = next(
        item["timestamp"]
        for item in table.list_versions()
        if item["version"] == version
    )
    descriptors = {}
    for row in hits.to_pylist():
        descriptor = row["image"]
        if descriptor is not None and descriptor.get("kind") is not None:
            descriptor = dict(descriptor)
            descriptor["source"] = {
                "uri": table.to_lance().uri,
                "version": version,
                "committed_at_micros": round(committed_at.timestamp() * 1_000_000),
                "branch": None,
                "column": "image",
                "row_reference": row["_rowaddr" if by_address else "_rowid"],
                "row_is_address": by_address,
            }
        else:
            descriptor = None
        descriptors[row["id"]] = descriptor
    return descriptors


@pytest.mark.parametrize("by_address", [False, True])
def test_open_blob_files_preserve_snapshot_order_nulls_and_empty_values(
    tmp_path, by_address
):
    pytest.importorskip("lance")
    db = lancedb.connect(str(tmp_path))
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = db.create_table("videos", schema=schema)
    table.add(
        [
            {"id": 1, "image": b"alpha"},
            {"id": 2, "image": None},
            {"id": 3, "image": b"beta"},
            {"id": 4, "image": b""},
        ]
    )
    descriptors = _openable_descriptors(table, by_address=by_address)
    table.add([{"id": 1, "image": b"replacement"}], mode="overwrite")
    latest_version = table.version
    values = pa.array(
        [descriptors[3], descriptors[2], descriptors[1], descriptors[3], descriptors[4]]
    )
    files = table.open_blob_files(
        pa.chunked_array([values.slice(0, 2), values.slice(2)])
    )
    assert iter(files) is files
    actual = []
    for file in files:
        if file is None:
            actual.append(None)
        else:
            with file:
                actual.append(file.read())
            assert file.closed
    assert actual == [b"beta", None, b"alpha", b"beta", b""]
    with table.open_blob_file(descriptors[1]) as file:
        file.seek(2)
        assert file.read_range(0, 2) == b"al"
        assert file.tell() == 2
        assert file.read(2) == b"ph"
    assert table.version == latest_version
    assert table.open_blob_file(pa.scalar(None, type=values.type)) is None
    other = db.create_table("other", schema=schema)
    with pytest.raises(ValueError, match="different table"):
        other.open_blob_file(descriptors[1])
    stale = dict(descriptors[1], source=dict(descriptors[1]["source"]))
    stale["source"]["committed_at_micros"] += 1
    with pytest.raises(ValueError, match="snapshot has been replaced"):
        table.open_blob_file(stale)
    raw = {key: value for key, value in descriptors[1].items() if key != "source"}
    with pytest.raises(ValueError, match="source"):
        table.open_blob_file(raw)
    with pytest.raises(TypeError, match="descriptor"):
        table.open_blob_file("not a descriptor")


def test_open_blob_files_does_not_open_ahead(monkeypatch):
    table = _blob_table("lazy_descriptor_iteration", [{"id": 1, "image": b"x"}])
    opened = []

    def open_file(descriptor):
        opened.append(descriptor)
        return descriptor

    monkeypatch.setattr(table, "open_blob_file", open_file)
    files = table.open_blob_files(iter([1, None, 2]))
    assert opened == []
    assert next(files) == 1
    assert opened == [1]
    assert list(files) == [None, 2]
    assert opened == [1, None, 2]


@pytest.mark.asyncio
async def test_open_blob_files_async_iterates_snapshot_handles(tmp_path):
    pytest.importorskip("lance")
    db = lancedb.connect(str(tmp_path))
    table = db.create_table(
        "videos",
        schema=pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")]),
    )
    table.add([{"id": 1, "image": b"alpha"}, {"id": 2, "image": None}])
    descriptors = _openable_descriptors(table, by_address=True)
    async_db = await lancedb.connect_async(str(tmp_path))
    videos = await async_db.open_table("videos")
    file = await videos.open_blob_file(pa.scalar(descriptors[1]))
    with file:
        assert file.read(2) == b"al"
    actual = []
    async for file in videos.open_blob_files(
        [descriptors[2], descriptors[1], descriptors[1]]
    ):
        if file is None:
            actual.append(None)
        else:
            with file:
                actual.append(await file.aread())
    assert actual == [None, b"alpha", b"alpha"]


def _initial_base_payloads(tmp_path):
    base_dir = tmp_path / "videos"
    base_dir.mkdir(exist_ok=True)
    payload = b"0123456789abcdef"
    clip = base_dir / "clip.mp4"
    clip.write_bytes(payload)
    return base_dir, clip, payload


@pytest.mark.parametrize("base_spec", ["lightweight", "dict", "dataset_base_path"])
@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.asyncio
async def test_create_table_initial_bases_store_relative_blob_ranges(
    tmp_path, base_spec, use_async
):
    lance = None
    if base_spec == "dataset_base_path":
        lance = pytest.importorskip("lance")
    base_dir, clip, payload = _initial_base_payloads(tmp_path)
    field = lancedb.blob("video").with_metadata({"lancedb:logical_type": "mp4"})
    schema = pa.schema([pa.field("id", pa.int64()), field])
    videos = lancedb.blob_uri_array([clip.as_uri()], positions=[0], sizes=[6])
    batch = pa.RecordBatch.from_arrays(
        [pa.array([1], pa.int64()), videos], schema=schema
    )
    base_kwargs = {"path": base_dir.as_uri(), "name": "source", "id": 1}
    if base_spec == "lightweight":
        bases = [lancedb.BasePath(**base_kwargs)]
    elif base_spec == "dict":
        bases = [base_kwargs]
    else:
        bases = [lance.DatasetBasePath(**base_kwargs)]

    if use_async:
        db = await lancedb.connect_async(tmp_path / "db")
        table = await db.create_table("videos", data=batch, initial_bases=bases)
        assert await table.version() == 1
        created_schema = await table.schema()
        reopened = await db.open_table("videos")
        hits = await reopened.query().with_row_id().to_arrow()
        row_id = hits["_rowid"][0].as_py()
        assert (await reopened.fetch_blobs("video", hits)).to_pylist() == [payload[:6]]
        assert (
            await reopened.fetch_blob_ranges("video", [(row_id, 1, 3)])
        ).to_pylist() == [payload[1:4]]
    else:
        db = lancedb.connect(tmp_path / "db")
        table = db.create_table("videos", data=batch, initial_bases=bases)
        assert table.version == 1
        created_schema = table.schema
        # Manifest introspection needs pylance; the lightweight and dict
        # variants must still prove registration through the reopen and bytes.
        if lance is not None:
            registered = table.to_lance().base_paths()[1]
            assert registered.path == base_dir.as_uri()
            assert registered.is_dataset_root is False
        reopened = db.open_table("videos")
        hits = reopened.search().with_row_id(True).to_arrow()
        row_id = hits["_rowid"][0].as_py()
        assert reopened.fetch_blobs("video", hits).to_pylist() == [payload[:6]]
        assert reopened.fetch_blob_ranges("video", [(row_id, 1, 3)]).to_pylist() == [
            payload[1:4]
        ]
    assert created_schema.field("video").metadata[b"lancedb:logical_type"] == b"mp4"


def test_create_table_initial_bases_bootstrap_empty_table_with_auto_id(tmp_path):
    pytest.importorskip("lance")
    base_dir, clip, payload = _initial_base_payloads(tmp_path)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("video")])
    db = lancedb.connect(tmp_path / "db")

    table = db.create_table(
        "videos",
        schema=schema,
        initial_bases=[lancedb.BasePath(path=base_dir.as_uri(), name="source")],
    )
    assert table.version == 1
    registered = list(table.to_lance().base_paths().values())
    assert len(registered) == 1
    assert registered[0].id > 0
    assert registered[0].path == base_dir.as_uri()
    assert registered[0].is_dataset_root is False

    videos = lancedb.blob_uri_array([clip.as_uri()])
    rows = pa.RecordBatch.from_arrays(
        [pa.array([1], pa.int64()), videos], schema=schema
    )
    table.add(rows)
    reopened = db.open_table("videos")
    by_id = _row_ids_by_id(reopened)
    assert reopened.fetch_blobs("video", [by_id[1]]).to_pylist() == [payload]


def test_create_table_initial_bases_reject_bad_input(tmp_path):
    base_dir, _, _ = _initial_base_payloads(tmp_path)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("video")])
    db = lancedb.connect("memory:///")
    path = base_dir.as_uri()

    with pytest.raises(ValueError, match="id=0"):
        lancedb.BasePath(path=path, id=0)
    with pytest.raises(ValueError, match="id=0"):
        db.create_table("zero", schema=schema, initial_bases=[{"path": path, "id": 0}])
    with pytest.raises(ValueError, match="unique"):
        db.create_table(
            "duplicates",
            schema=schema,
            initial_bases=[
                lancedb.BasePath(path=path, id=1),
                lancedb.BasePath(path=f"{path}/other", id=1),
            ],
        )
    with pytest.raises(ValueError, match="missing 'path'"):
        db.create_table("missing_path", schema=schema, initial_bases=[{"id": 1}])
    with pytest.raises(TypeError, match="must be a BasePath, dict, or DatasetBasePath"):
        db.create_table("not_a_base", schema=schema, initial_bases=[object()])


def test_create_table_allow_external_blob_outside_bases_is_atomic(tmp_path):
    payload = b"0123456789abcdef"
    clip = tmp_path / "clip.mp4"
    clip.write_bytes(payload)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("video")])
    videos = lancedb.blob_uri_array([clip.as_uri()], positions=[0], sizes=[6])
    rows = pa.RecordBatch.from_arrays(
        [pa.array([1], pa.int64()), videos], schema=schema
    )
    db = lancedb.connect(tmp_path / "db")

    with pytest.raises(ValueError, match="allow_external_blob_outside_bases"):
        db.create_table("rejected", data=rows, schema=schema)
    with pytest.raises(ValueError, match="requires initial data"):
        db.create_table(
            "empty_opt_in", schema=schema, allow_external_blob_outside_bases=True
        )

    table = db.create_table(
        "videos", data=rows, schema=schema, allow_external_blob_outside_bases=True
    )
    assert table.version == 1
    default_reopened = db.open_table("videos")
    hits = default_reopened.search().with_row_id(True).to_arrow()
    with pytest.raises(ValueError, match="allow_external_blob_outside_bases"):
        default_reopened.fetch_blobs("video", hits)

    reopened = db.open_table("videos", allow_external_blob_outside_bases=True)
    hits = reopened.search().with_row_id(True).to_arrow()
    assert reopened.fetch_blobs("video", hits).to_pylist() == [payload[:6]]
    row_id = hits["_rowid"][0].as_py()
    assert reopened.fetch_blob_ranges("video", [(row_id, 0, 6)]).to_pylist() == [
        payload[:6]
    ]


def test_create_table_initial_bases_keep_scoped_options_on_reopen(tmp_path):
    pytest.importorskip("lance")
    payload = b"scoped-payload"
    dir_a = tmp_path / "base-a"
    dir_b = tmp_path / "base-b"
    dir_a.mkdir()
    dir_b.mkdir()
    clip_a = dir_a / "clip.mp4"
    clip_b = dir_b / "clip.mp4"
    clip_a.write_bytes(payload)
    clip_b.write_bytes(payload)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("video")])
    videos = lancedb.blob_uri_array([clip_a.as_uri(), clip_b.as_uri()])
    rows = pa.RecordBatch.from_arrays(
        [pa.array([1, 2], pa.int64()), videos], schema=schema
    )
    storage_options = {
        "timeout": "7s",
        "base_1.region": "base-one",
        "base_2.region": "base-two",
    }
    db = lancedb.connect(tmp_path / "db")

    table = db.create_table(
        "videos",
        data=rows,
        schema=schema,
        initial_bases=[
            lancedb.BasePath(path=dir_a.as_uri(), name="a", id=1),
            lancedb.BasePath(path=dir_b.as_uri(), name="b", id=2),
        ],
        storage_options=storage_options,
    )
    assert table.version == 1
    assert {base.id for base in table.to_lance().base_paths().values()} == {1, 2}

    reopened_scoped = db.open_table("videos", storage_options=storage_options)
    by_id = _row_ids_by_id(reopened_scoped)
    assert reopened_scoped.fetch_blobs("video", [by_id[1], by_id[2]]).to_pylist() == [
        payload,
        payload,
    ]

    reopened = db.open_table(
        "videos",
        storage_options={"timeout": "7s"},
        base_store_params={
            dir_a.as_uri(): {"region": "base-one"},
            dir_b.as_uri(): {"region": "base-two"},
        },
    )
    by_id = _row_ids_by_id(reopened)
    assert reopened.fetch_blobs("video", [by_id[1], by_id[2]]).to_pylist() == [
        payload,
        payload,
    ]


def test_create_table_initial_bases_through_namespace(tmp_path):
    pytest.importorskip("lance")
    base_dir, clip, payload = _initial_base_payloads(tmp_path)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("video")])
    videos = lancedb.blob_uri_array([clip.as_uri()], positions=[0], sizes=[6])
    rows = pa.RecordBatch.from_arrays(
        [pa.array([1], pa.int64()), videos], schema=schema
    )
    db = lancedb.connect_namespace("dir", {"root": str(tmp_path / "ns")})

    table = db.create_table(
        "videos",
        data=rows,
        schema=schema,
        initial_bases=[lancedb.BasePath(path=base_dir.as_uri(), name="source", id=1)],
    )
    assert table.version == 1
    reopened = db.open_table("videos")
    hits = reopened.search().with_row_id(True).to_arrow()
    row_id = hits["_rowid"][0].as_py()
    assert reopened.fetch_blobs("video", hits).to_pylist() == [payload[:6]]
    assert reopened.fetch_blob_ranges("video", [(row_id, 1, 3)]).to_pylist() == [
        payload[1:4]
    ]


def test_namespace_create_keeps_scoped_options_over_connection_defaults(tmp_path):
    pytest.importorskip("lance")
    base_dir, clip, _ = _initial_base_payloads(tmp_path)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("video")])
    videos = lancedb.blob_uri_array([clip.as_uri()])
    rows = pa.RecordBatch.from_arrays(
        [pa.array([1], pa.int64()), videos], schema=schema
    )
    db = lancedb.connect_namespace(
        "dir",
        {"root": str(tmp_path / "ns")},
        storage_options={"timeout": "7s"},
    )

    # The invalid scoped option belongs to base 1. It must survive the merge
    # with connection defaults instead of being replaced by them.
    with pytest.raises(ValueError, match="scheduler_error_mode"):
        db.create_table(
            "videos",
            data=rows,
            schema=schema,
            initial_bases=[
                lancedb.BasePath(path=base_dir.as_uri(), name="source", id=1)
            ],
            storage_options={"base_1.scheduler_error_mode": "invalid"},
        )


def test_namespace_reopen_applies_scoped_options_per_base(tmp_path):
    pytest.importorskip("lance")
    payload_a = b"namespace-base-a"
    payload_b = b"namespace-base-b"
    dir_a = tmp_path / "base-a"
    dir_b = tmp_path / "base-b"
    dir_a.mkdir()
    dir_b.mkdir()
    clip_a = dir_a / "clip.mp4"
    clip_b = dir_b / "clip.mp4"
    clip_a.write_bytes(payload_a)
    clip_b.write_bytes(payload_b)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("video")])
    videos = lancedb.blob_uri_array([clip_a.as_uri(), clip_b.as_uri()])
    rows = pa.RecordBatch.from_arrays(
        [pa.array([1, 2], pa.int64()), videos], schema=schema
    )
    db = lancedb.connect_namespace(
        "dir",
        {"root": str(tmp_path / "ns")},
        storage_options={"timeout": "7s"},
    )

    table = db.create_table(
        "videos",
        data=rows,
        schema=schema,
        initial_bases=[
            lancedb.BasePath(path=dir_a.as_uri(), name="a", id=1),
            lancedb.BasePath(path=dir_b.as_uri(), name="b", id=2),
        ],
    )
    assert table.version == 1

    reopened_default = db.open_table("videos")
    default_by_id = _row_ids_by_id(reopened_default)
    assert reopened_default.fetch_blobs(
        "video", [default_by_id[1], default_by_id[2]]
    ).to_pylist() == [payload_a, payload_b]

    reopened = db.open_table(
        "videos",
        base_store_params={
            dir_a.as_uri(): {"scheduler_error_mode": "invalid"},
            dir_b.as_uri(): {},
        },
    )
    by_id = _row_ids_by_id(reopened)
    with pytest.raises(ValueError, match="scheduler_error_mode"):
        reopened.fetch_blobs("video", [by_id[1]])
    assert reopened.fetch_blobs("video", [by_id[2]]).to_pylist() == [payload_b]


@pytest.mark.asyncio
async def test_create_table_initial_bases_through_async_namespace(tmp_path):
    pytest.importorskip("lance")
    base_dir, clip, payload = _initial_base_payloads(tmp_path)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("video")])
    videos = lancedb.blob_uri_array([clip.as_uri()])
    rows = pa.RecordBatch.from_arrays(
        [pa.array([1], pa.int64()), videos], schema=schema
    )
    db = lancedb.connect_namespace_async("dir", {"root": str(tmp_path / "ns")})

    table = await db.create_table(
        "videos",
        data=rows,
        schema=schema,
        initial_bases=[lancedb.BasePath(path=base_dir.as_uri(), name="source", id=1)],
    )
    assert await table.version() == 1
    reopened = await db.open_table("videos")
    hits = await reopened.query().with_row_id().to_arrow()
    assert (await reopened.fetch_blobs("video", hits)).to_pylist() == [payload]


def test_namespace_refresh_layers_caller_scoped_options(tmp_path):
    from lance_namespace import (
        DeclareTableResponse,
        DescribeTableResponse,
        LanceNamespace,
    )
    from lancedb.namespace import LanceNamespaceDBConnection

    class RefreshingNamespace(LanceNamespace):
        def __init__(self, location):
            self.location = location
            self.refreshes = 0

        def namespace_id(self):
            return self.location

        def declare_table(self, request):
            return DeclareTableResponse(
                location=self.location,
                storage_options={
                    "timeout": "7s",
                    # Expired immediately so the next read must refresh.
                    "expires_at_millis": "1",
                },
            )

        def describe_table(self, request):
            self.refreshes += 1
            return DescribeTableResponse(
                location=self.location,
                storage_options={"timeout": "8s", "namespace_vended": "fresh"},
            )

    payload = b"0123456789abcdef"
    base_dir = tmp_path / "base"
    base_dir.mkdir()
    clip = base_dir / "clip.mp4"
    clip.write_bytes(payload)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("video")])
    videos = lancedb.blob_uri_array([clip.as_uri()])
    rows = pa.RecordBatch.from_arrays(
        [pa.array([1], pa.int64()), videos], schema=schema
    )
    namespace = RefreshingNamespace((tmp_path / "table.lance").as_uri())
    db = LanceNamespaceDBConnection(namespace)

    table = db.create_table(
        "videos",
        data=rows,
        schema=schema,
        initial_bases=[lancedb.BasePath(base_dir.as_uri(), name="base", id=1)],
        storage_options={"base_1.caller_scoped": "keep-me"},
    )
    initial = table.initial_storage_options()
    assert initial["base_1.caller_scoped"] == "keep-me"
    assert initial["timeout"] == "7s"

    latest = table.latest_storage_options()
    assert namespace.refreshes > 0, "expired seed did not trigger a refresh"
    assert latest["base_1.caller_scoped"] == "keep-me"
    assert latest["timeout"] == "8s"
    assert latest["namespace_vended"] == "fresh"
    assert table.version == 1

    reopened = db.open_table(
        "videos",
        storage_options={"base_1.caller_scoped": "keep-me"},
        base_store_params={base_dir.as_uri(): {}},
    )
    assert reopened.latest_storage_options()["base_1.caller_scoped"] == "keep-me"
    hits = reopened.search().with_row_id(True).to_arrow()
    row_id = hits["_rowid"][0].as_py()
    assert reopened.fetch_blobs("video", [row_id]).to_pylist() == [payload]
    assert reopened.fetch_blob_ranges("video", [(row_id, 4, 6)]).to_pylist() == [
        payload[4:10]
    ]


@pytest.mark.parametrize("use_namespace", [False, True])
def test_create_table_initial_bases_exist_ok_reuses_authority(tmp_path, use_namespace):
    base_dir, clip, payload = _initial_base_payloads(tmp_path)
    schema = pa.schema(
        [pa.field("id", pa.int64()), lancedb.blob("video")],
        metadata={"owner": "media"},
    )
    videos = lancedb.blob_uri_array([clip.as_uri()], positions=[0], sizes=[6])
    rows = pa.RecordBatch.from_arrays(
        [pa.array([1], pa.int64()), videos], schema=schema
    )
    other_rows = pa.RecordBatch.from_arrays(
        [pa.array([2], pa.int64()), videos], schema=schema
    )
    bases = [lancedb.BasePath(path=base_dir.as_uri(), name="source", id=1)]
    if use_namespace:
        db = lancedb.connect_namespace("dir", {"root": str(tmp_path / "ns")})
    else:
        db = lancedb.connect(tmp_path / "db")

    first = db.create_table("videos", data=rows, schema=schema, initial_bases=bases)
    assert first.version == 1

    retried = db.create_table(
        "videos",
        data=other_rows,
        schema=schema,
        initial_bases=bases,
        exist_ok=True,
    )
    assert retried.version == 1
    hits = retried.search().with_row_id(True).to_arrow()
    assert hits["id"].to_pylist() == [1]
    assert retried.fetch_blobs("video", hits).to_pylist() == [payload[:6]]
    assert retried.schema.metadata == {
        b"owner": b"media",
        b"lance.blob.managed": b"true",
    }

    for metadata in [
        {b"owner": b"other"},
        {b"owner": b"media", b"lance.blob.managed": b"false"},
    ]:
        with pytest.raises(ValueError, match="schema"):
            db.create_table(
                "videos",
                schema=schema.with_metadata(metadata),
                initial_bases=bases,
                exist_ok=True,
            )

    bad_schema = pa.schema([pa.field("different", pa.int64())])
    with pytest.raises(ValueError, match="schema"):
        db.create_table(
            "videos",
            data=pa.RecordBatch.from_arrays(
                [pa.array([3], pa.int64())], schema=bad_schema
            ),
            schema=bad_schema,
            initial_bases=bases,
            exist_ok=True,
        )


def test_initial_bases_auto_id_and_nested_keep_independent_options(tmp_path):
    parent = tmp_path / "parent"
    child = parent / "child"
    child.mkdir(parents=True)
    clip_p = parent / "p.mp4"
    clip_c = child / "c.mp4"
    clip_p.write_bytes(b"parent-bytes")
    clip_c.write_bytes(b"child-bytes")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("video")])
    db = lancedb.connect(tmp_path / "db")

    # Auto-assigned base ID gets ID 1; base_1.* must still be honored by Lance.
    auto_rows = pa.RecordBatch.from_arrays(
        [pa.array([1], pa.int64()), lancedb.blob_uri_array([clip_p.as_uri()])],
        schema=schema,
    )
    with pytest.raises(ValueError, match="scheduler_error_mode"):
        db.create_table(
            "auto_id",
            data=auto_rows,
            schema=schema,
            initial_bases=[lancedb.BasePath(path=parent.as_uri(), name="p")],
            storage_options={"base_1.scheduler_error_mode": "invalid"},
        )

    # Nested [parent(id=1), child(id=2)] in one create must keep base_2.*
    # independent of parent's generated binding.
    nested_rows = pa.RecordBatch.from_arrays(
        [
            pa.array([1, 2], pa.int64()),
            lancedb.blob_uri_array([clip_p.as_uri(), clip_c.as_uri()]),
        ],
        schema=schema,
    )
    with pytest.raises(ValueError, match="scheduler_error_mode"):
        db.create_table(
            "nested",
            data=nested_rows,
            schema=schema,
            initial_bases=[
                lancedb.BasePath(path=parent.as_uri(), name="p", id=1),
                lancedb.BasePath(path=child.as_uri(), name="c", id=2),
            ],
            storage_options={
                "base_1.region": "parent-region",
                "base_2.scheduler_error_mode": "invalid",
            },
        )


@pytest.mark.asyncio
async def test_branch_to_lance_and_pickle_ignore_later_main_external_base(tmp_path):
    import pickle

    pytest.importorskip("lance")
    later_base = "s3://later-external-bucket/base"

    db = lancedb.connect(tmp_path / "db")
    main_tbl = db.create_table("items", data=[{"id": 1}])
    branch_tbl = main_tbl.branches.create("exp")
    branch_tbl.add([{"id": 2}])

    # Adding a cross-authority external base to `main` after `exp` forked must
    # block ungranted opens of `main` without breaking `to_lance()` or `pickle`
    # reopen of `exp`.
    main_tbl.add_bases(later_base)
    with pytest.raises(ValueError, match="base_store_params"):
        db.open_table("items")

    assert branch_tbl.to_lance().to_table()["id"].to_pylist() == [1, 2]
    restored = pickle.loads(pickle.dumps(branch_tbl))
    assert restored.current_branch() == "exp"
    assert restored.to_arrow()["id"].to_pylist() == [1, 2]

    async_db = await lancedb.connect_async(tmp_path / "db")
    async_branch = await async_db.open_table("items", branch="exp")
    assert (await async_branch.to_lance()).to_table()["id"].to_pylist() == [1, 2]

    # Async namespace connection must also open named branches via the
    # catalog-resolved table root and preserve namespace_client/table_id
    # instead of double-appending `/tree/<branch>`.
    ns_root = str(tmp_path / "ns")
    async_ns_db = lancedb.connect_namespace_async("dir", {"root": ns_root})
    ns_main = await async_ns_db.create_table("ns_items", data=[{"id": 1}])
    ns_branch = await ns_main.branches.create("exp")
    await ns_branch.add([{"id": 2}])
    # Mutate `main` with a cross-authority external base after `exp` forked.
    sync_ns_db = lancedb.connect_namespace("dir", {"root": ns_root})
    sync_ns_db.open_table("ns_items").add_bases(later_base)
    with pytest.raises(ValueError, match="base_store_params"):
        sync_ns_db.open_table("ns_items")

    # Convert both the handle returned by branches.create() and a handle opened
    # directly at branch="exp" through the async namespace connection.
    for handle in (
        ns_branch,
        await async_ns_db.open_table("ns_items", branch="exp"),
    ):
        ds = await handle.to_lance()
        assert ds.to_table()["id"].to_pylist() == [1, 2]
        assert ds._namespace_client is not None
        assert ds._table_id == ["ns_items"]
        assert "/tree/exp/tree/exp" not in ds.uri


def test_namespace_reopen_state_omits_vended_base_credentials(tmp_path):
    from lance_namespace import (
        DeclareTableResponse,
        DescribeTableResponse,
        LanceNamespace,
    )
    from lancedb.namespace import LanceNamespaceDBConnection

    pytest.importorskip("lance")

    class BaseVendingNamespace(LanceNamespace):
        def __init__(self, location):
            self.location = location

        def namespace_id(self):
            return self.location

        def declare_table(self, request):
            return DeclareTableResponse(
                location=self.location,
                storage_options={
                    "base_1.vended_opt": "ephemeral-b1-v1",
                    "base_2.vended_opt": "ephemeral-b2-v1",
                },
            )

        def describe_table(self, request):
            opts = (
                None
                if getattr(request, "vend_credentials", None) is False
                else {
                    "base_1.vended_opt": "ephemeral-b1-v2",
                    "base_2.vended_opt": "ephemeral-b2-v2",
                }
            )
            return DescribeTableResponse(
                location=self.location,
                storage_options=opts,
            )

    base1 = tmp_path / "base1"
    base2 = tmp_path / "base2"
    base1.mkdir()
    base2.mkdir()
    clip1 = base1 / "clip1.bin"
    clip2 = base2 / "clip2.bin"
    clip1.write_bytes(b"first-payload")
    clip2.write_bytes(b"second-payload")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("video")])
    rows = pa.RecordBatch.from_arrays(
        [
            pa.array([1, 2], pa.int64()),
            lancedb.blob_uri_array([clip1.as_uri(), clip2.as_uri()]),
        ],
        schema=schema,
    )
    ns = BaseVendingNamespace((tmp_path / "table.lance").as_uri())
    db = LanceNamespaceDBConnection(ns)

    table = db.create_table(
        "videos",
        data=rows,
        schema=schema,
        initial_bases=[
            lancedb.BasePath(base1.as_uri(), name="b1"),
            lancedb.BasePath(base2.as_uri(), name="b2"),
        ],
        storage_options={"base_1.caller_only": "keep-caller"},
    )
    reopen_state = table._reopen_state()
    assert reopen_state["base_store_params"] is None
    assert reopen_state["storage_options"] == {"base_1.caller_only": "keep-caller"}
    assert "ephemeral-b1" not in repr(reopen_state)
    assert "ephemeral-b2" not in repr(reopen_state)

    # Explicit caller parent-prefix grant must remain authoritative and travel
    # through pickle state and to_lance() without leaking vended credentials.
    parent_open = db.open_table(
        "videos",
        base_store_params={tmp_path.as_uri(): {"custom_parent_opt": "from-parent"}},
    )
    assert parent_open._reopen_state()["base_store_params"] == {
        tmp_path.as_uri(): {"custom_parent_opt": "from-parent"}
    }
    parent_ds = parent_open.to_lance()
    assert parent_ds._base_store_params == {
        tmp_path.as_uri(): {"custom_parent_opt": "from-parent"}
    }
    assert [
        blob.readall() for blob in parent_ds.take_blobs("video", indices=[0, 1])
    ] == [
        b"first-payload",
        b"second-payload",
    ]
    # Prove the parent grant is actually applied to child base reads.
    hits = parent_open.search().with_row_id(True).to_arrow()
    bad_parent_open = db.open_table(
        "videos",
        base_store_params={tmp_path.as_uri(): {"scheduler_error_mode": "invalid"}},
    )
    with pytest.raises(ValueError, match="scheduler_error_mode"):
        bad_parent_open.fetch_blobs("video", hits)
    with pytest.raises(ValueError, match="scheduler_error_mode"):
        bad_parent_open.to_lance().take_blobs("video", indices=[0, 1])


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", ["vector", "fts", "hybrid", "take"])
@pytest.mark.parametrize("blob_mode", ["lazy", "descriptions", "bytes"])
@pytest.mark.parametrize("terminal", ["to_arrow", "to_pandas", "to_batches"])
async def test_async_non_plain_blob_queries_avoid_to_query_request(
    shape, blob_mode, terminal
):
    if terminal == "to_pandas":
        pytest.importorskip("pandas")

    db = await lancedb.connect_async("memory:///")
    table = await _hybrid_blob_table_async(db)

    if shape == "take":
        query = table.take_offsets([0, 1]).select(["id", "image"])
    else:
        query = table.query()
        if shape in ("vector", "hybrid"):
            query = query.nearest_to([1.0, 0.0])
        if shape in ("fts", "hybrid"):
            query = query.nearest_to_text("hello")
        query = query.select(["id", "image"]).limit(2)

    proxy = _CountingInnerProxy(query._inner, wrap_children=(shape == "hybrid"))
    query._inner = proxy

    if terminal == "to_arrow":
        tbl = await query.to_arrow(blob_mode=blob_mode)
        assert "_rowid" not in tbl.column_names
        if blob_mode == "lazy":
            assert "_lance_row_id" in tbl.schema.field("image").type.names
            assert sorted(tbl["id"].to_pylist()) == [1, 2]
        elif blob_mode == "descriptions":
            assert "_lance_row_id" not in tbl.schema.field("image").type.names
            assert sorted(tbl["id"].to_pylist()) == [1, 2]
        else:
            assert {row["id"]: row["image"] for row in tbl.to_pylist()} == {
                1: b"alpha",
                2: b"beta",
            }
    elif terminal == "to_batches":
        reader = await query.to_batches(max_batch_length=1, blob_mode=blob_mode)
        batches = await reader.read_all()
        tbl = pa.Table.from_batches(batches, schema=reader.schema)
        if blob_mode == "lazy":
            assert "_rowid" in reader.schema.names
            assert "_lance_row_id" not in str(reader.schema)
            assert sorted(tbl["id"].to_pylist()) == [1, 2]
        elif blob_mode == "descriptions":
            assert "_rowid" not in reader.schema.names
            assert "_lance_row_id" not in str(reader.schema)
            assert sorted(tbl["id"].to_pylist()) == [1, 2]
        else:
            assert "_rowid" not in reader.schema.names
            assert {row["id"]: row["image"] for row in tbl.to_pylist()} == {
                1: b"alpha",
                2: b"beta",
            }
    else:
        df = await query.to_pandas(blob_mode=blob_mode)
        assert "_rowid" not in df.columns
        images = dict(zip(df["id"], df["image"]))
        if blob_mode == "bytes":
            assert images == {1: b"alpha", 2: b"beta"}
        else:
            assert sorted(images) == [1, 2]
            assert all(
                isinstance(img, dict) and "_lance_row_id" not in img
                for img in images.values()
            )

    assert proxy.to_query_request_calls == 0


@pytest.mark.asyncio
async def test_async_plain_blob_scan_avoids_to_query_request_and_reuses_builder():
    db = await lancedb.connect_async("memory:///")
    table = await _hybrid_blob_table_async(db)

    for blob_mode in ("lazy", "descriptions"):
        for terminal in ("to_arrow", "to_batches"):
            query = table.query().where("id < 3").select(["id", "image"])
            proxy = _CountingInnerProxy(query._inner)
            query._inner = proxy
            if terminal == "to_arrow":
                tbl = await query.to_arrow(blob_mode=blob_mode)
                assert "_rowid" not in tbl.column_names
                assert sorted(tbl["id"].to_pylist()) == [1, 2]
                assert ("_lance_row_id" in tbl.schema.field("image").type.names) == (
                    blob_mode == "lazy"
                )
            else:
                reader = await query.to_batches(blob_mode=blob_mode)
                tbl = pa.Table.from_batches(
                    await reader.read_all(), schema=reader.schema
                )
                assert sorted(tbl["id"].to_pylist()) == [1, 2]
                assert ("_rowid" in reader.schema.names) == (blob_mode == "lazy")
                assert "_lance_row_id" not in str(reader.schema)
            assert proxy.to_query_request_calls == 0

    # Transition 1: descriptions -> select(["id"]) -> lazy (no "_rowid" leak).
    q1 = table.query().where("id < 3").select(["id", "image"])
    p1 = _CountingInnerProxy(q1._inner)
    q1._inner = p1
    r1 = await q1.to_batches(blob_mode="descriptions")
    await r1.read_all()
    assert "_rowid" not in r1.schema.names
    q1.select(["id"])
    r1_next = await q1.to_batches(blob_mode="lazy")
    await r1_next.read_all()
    assert r1_next.schema.names == ["id"]
    assert p1.to_query_request_calls == 0

    # Transition 2: descriptions -> lazy to_batches (keeps auto "_rowid").
    q2 = table.query().where("id < 3").select(["id", "image"])
    p2 = _CountingInnerProxy(q2._inner)
    q2._inner = p2
    r2 = await q2.to_batches(blob_mode="descriptions")
    await r2.read_all()
    assert "_rowid" not in r2.schema.names
    r2_next = await q2.to_batches(blob_mode="lazy")
    await r2_next.read_all()
    assert "_rowid" in r2_next.schema.names
    assert p2.to_query_request_calls == 0

    # Transition 3: descriptions -> lazy to_arrow
    # (stashes "_lance_row_id", drops "_rowid").
    q3 = table.query().where("id < 3").select(["id", "image"])
    p3 = _CountingInnerProxy(q3._inner)
    q3._inner = p3
    r3 = await q3.to_batches(blob_mode="descriptions")
    await r3.read_all()
    assert "_rowid" not in r3.schema.names
    t3 = await q3.to_arrow(blob_mode="lazy")
    assert "_lance_row_id" in t3.schema.field("image").type.names
    assert "_rowid" not in t3.column_names
    assert p3.to_query_request_calls == 0

    # _needs_lance_scanner honors built-in fast path AND instance/class overrides.
    q_default = table.query()
    p_default = _CountingInnerProxy(q_default._inner)
    q_default._inner = p_default
    assert q_default._needs_lance_scanner() is False
    q_default.with_row_address(True)
    assert q_default._needs_lance_scanner() is True
    assert p_default.to_query_request_calls == 0

    q_inst = table.query()
    inst_calls = 0

    def inst_to_query_object():
        nonlocal inst_calls
        inst_calls += 1
        return Query(with_row_address=True)

    q_inst.to_query_object = inst_to_query_object
    assert q_inst._needs_lance_scanner() is True
    assert inst_calls == 1

    class _CustomQuery(AsyncQuery):
        class_calls = 0

        def to_query_object(self) -> Query:
            type(self).class_calls += 1
            return Query(fragment_ids=[0])

    q_cls = _CustomQuery(table.query()._inner, table)
    assert q_cls._needs_lance_scanner() is True
    assert _CustomQuery.class_calls == 1


async def _wait_for_gate(event: asyncio.Event, task: asyncio.Task) -> None:
    waiter = asyncio.create_task(event.wait())
    try:
        done, _ = await asyncio.wait(
            {waiter, task}, return_when=asyncio.FIRST_COMPLETED
        )
    finally:
        waiter.cancel()
        with suppress(asyncio.CancelledError):
            await waiter
    if task in done and not event.is_set():
        task.result()
        raise AssertionError("task finished before reaching gate")


class _GatedExecuteProxy(_CountingInnerProxy):
    def __init__(
        self,
        inner,
        gates: list[tuple[asyncio.Event, asyncio.Event]],
        **kwargs,
    ):
        super().__init__(inner, **kwargs)
        self._gates = gates
        self._gate_calls = 0

    async def execute(self, *args, **kwargs):
        call_idx = self._gate_calls
        self._gate_calls += 1
        if call_idx < len(self._gates):
            entered, release = self._gates[call_idx]
            entered.set()
            await release.wait()
        return await super().execute(*args, **kwargs)


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", ["scan", "vector", "fts", "take"])
async def test_async_blob_overlapping_descriptions_and_lazy_preserve_row_id(shape):
    db = await lancedb.connect_async("memory:///")
    table = await _hybrid_blob_table_async(db)

    if shape == "scan":
        query = table.query().where("id < 3").select(["id", "image"])
    elif shape == "take":
        query = table.take_offsets([0, 1]).select(["id", "image"])
    elif shape == "vector":
        query = table.query().nearest_to([1.0, 0.0]).select(["id", "image"]).limit(2)
    else:
        query = table.query().nearest_to_text("hello").select(["id", "image"]).limit(2)

    desc_entered = asyncio.Event()
    release_desc = asyncio.Event()
    lazy_entered = asyncio.Event()
    release_lazy = asyncio.Event()
    proxy = _GatedExecuteProxy(
        query._inner,
        gates=[(desc_entered, release_desc), (lazy_entered, release_lazy)],
    )
    query._inner = proxy

    task1: asyncio.Task | None = None
    task2: asyncio.Task | None = None
    try:
        task1 = asyncio.create_task(query.to_batches(blob_mode="descriptions"))
        await _wait_for_gate(desc_entered, task1)

        task2 = asyncio.create_task(query.to_batches(blob_mode="lazy"))
        await _wait_for_gate(lazy_entered, task2)

        release_desc.set()
        desc_reader = await task1
        release_lazy.set()
        lazy_reader = await task2
    finally:
        release_desc.set()
        release_lazy.set()
        pending = [t for t in (task1, task2) if t is not None and not t.done()]
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    desc_tbl = pa.Table.from_batches(
        await desc_reader.read_all(), schema=desc_reader.schema
    )
    assert "_rowid" not in desc_reader.schema.names
    assert "_lance_row_id" not in str(desc_reader.schema)
    assert sorted(desc_tbl["id"].to_pylist()) == [1, 2]

    lazy_tbl = pa.Table.from_batches(
        await lazy_reader.read_all(), schema=lazy_reader.schema
    )
    assert "_rowid" in lazy_reader.schema.names
    assert "_lance_row_id" not in str(lazy_reader.schema)
    lazy_ids = lazy_tbl["id"].to_pylist()
    assert sorted(lazy_ids) == [1, 2]
    fetched = await table.fetch_blobs("image", lazy_tbl["_rowid"].to_pylist())
    assert dict(zip(lazy_ids, fetched.to_pylist(), strict=True)) == {
        1: b"alpha",
        2: b"beta",
    }

    assert query._blob_row_id_prepared is False

    next_reader = await query.to_batches(blob_mode="lazy")
    await next_reader.read_all()
    assert "_rowid" in next_reader.schema.names

    next_tbl = await query.to_arrow(blob_mode="lazy")
    assert "_lance_row_id" in next_tbl.schema.field("image").type.names
    assert "_rowid" not in next_tbl.column_names
    assert proxy.to_query_request_calls == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("overlap", ["to_arrow", "to_result"])
async def test_async_blob_overlapping_descriptions_with_eager_and_result(overlap):
    db = await lancedb.connect_async("memory:///")
    table = await _hybrid_blob_table_async(db)
    query = table.query().where("id < 3").select(["id", "image"])

    desc_entered = asyncio.Event()
    release_desc = asyncio.Event()
    proxy = _GatedExecuteProxy(
        query._inner,
        gates=[(desc_entered, release_desc)],
    )
    query._inner = proxy

    task1: asyncio.Task | None = None
    try:
        task1 = asyncio.create_task(query.to_batches(blob_mode="descriptions"))
        await _wait_for_gate(desc_entered, task1)

        if overlap == "to_arrow":
            tbl = await query.to_arrow(blob_mode="lazy")
            assert "_lance_row_id" in tbl.schema.field("image").type.names
            assert "_rowid" not in tbl.column_names
            assert sorted(tbl["id"].to_pylist()) == [1, 2]
        else:
            async with await query.to_result() as res:
                result_batches = [b async for b in res.batches]
            assert result_batches
            assert "_rowid" in result_batches[0].schema.names
            assert sorted(pa.Table.from_batches(result_batches)["id"].to_pylist()) == [
                1,
                2,
            ]

        release_desc.set()
        desc_reader = await task1
    finally:
        release_desc.set()
        if task1 is not None and not task1.done():
            task1.cancel()
            await asyncio.gather(task1, return_exceptions=True)

    desc_tbl = pa.Table.from_batches(
        await desc_reader.read_all(), schema=desc_reader.schema
    )
    assert "_rowid" not in desc_reader.schema.names
    assert "_lance_row_id" not in str(desc_reader.schema)
    assert sorted(desc_tbl["id"].to_pylist()) == [1, 2]
    assert query._blob_row_id_prepared is False
    assert proxy.to_query_request_calls == 0


@pytest.mark.asyncio
async def test_async_hybrid_blob_overlapping_descriptions_and_lazy_preserve_row_id():
    db = await lancedb.connect_async("memory:///")
    table = await _hybrid_blob_table_async(db)
    query = (
        table.query()
        .nearest_to([1.0, 0.0])
        .nearest_to_text("hello")
        .select(["id", "image"])
        .limit(2)
    )

    proxy = _CountingInnerProxy(query._inner, wrap_children=True)
    query._inner = proxy

    desc_entered = asyncio.Event()
    release_desc = asyncio.Event()
    lazy_entered = asyncio.Event()
    release_lazy = asyncio.Event()
    orig_run_hybrid = query._run_hybrid
    gate_calls = 0

    async def gated_run_hybrid(*args, **kwargs):
        nonlocal gate_calls
        call_idx = gate_calls
        gate_calls += 1
        if call_idx == 0:
            desc_entered.set()
            await release_desc.wait()
        elif call_idx == 1:
            lazy_entered.set()
            await release_lazy.wait()
        return await orig_run_hybrid(*args, **kwargs)

    query._run_hybrid = gated_run_hybrid

    task1: asyncio.Task | None = None
    task2: asyncio.Task | None = None
    try:
        task1 = asyncio.create_task(query.to_batches(blob_mode="descriptions"))
        await _wait_for_gate(desc_entered, task1)

        task2 = asyncio.create_task(query.to_batches(blob_mode="lazy"))
        await _wait_for_gate(lazy_entered, task2)

        release_desc.set()
        desc_reader = await task1
        release_lazy.set()
        lazy_reader = await task2
    finally:
        release_desc.set()
        release_lazy.set()
        pending = [t for t in (task1, task2) if t is not None and not t.done()]
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    desc_tbl = pa.Table.from_batches(
        await desc_reader.read_all(), schema=desc_reader.schema
    )
    assert "_rowid" not in desc_reader.schema.names
    assert "_lance_row_id" not in str(desc_reader.schema)
    assert sorted(desc_tbl["id"].to_pylist()) == [1, 2]

    lazy_tbl = pa.Table.from_batches(
        await lazy_reader.read_all(), schema=lazy_reader.schema
    )
    assert "_rowid" in lazy_reader.schema.names
    assert "_lance_row_id" not in str(lazy_reader.schema)
    lazy_ids = lazy_tbl["id"].to_pylist()
    assert sorted(lazy_ids) == [1, 2]
    fetched = await table.fetch_blobs("image", lazy_tbl["_rowid"].to_pylist())
    assert dict(zip(lazy_ids, fetched.to_pylist(), strict=True)) == {
        1: b"alpha",
        2: b"beta",
    }

    assert query._blob_row_id_prepared is False

    next_reader = await query.to_batches(blob_mode="lazy")
    await next_reader.read_all()
    assert "_rowid" in next_reader.schema.names

    next_tbl = await query.to_arrow(blob_mode="lazy")
    assert "_lance_row_id" in next_tbl.schema.field("image").type.names
    assert "_rowid" not in next_tbl.column_names
    assert proxy.to_query_request_calls == 0


class _VendedBaseOptionsNamespace:
    """Module-level namespace fixture whose describe_table vends base_<id>.* options."""

    _registry: dict[str, dict[str, str]] = {}

    def __init__(self, location: str):
        self.location = location

    def namespace_id(self) -> str:
        return f"vending:{self.location}"

    def declare_table(self, request):
        from lance_namespace import DeclareTableResponse

        return DeclareTableResponse(location=self.location)

    def describe_table(self, request):
        from lance_namespace import DescribeTableResponse

        return DescribeTableResponse(
            location=self.location,
            storage_options=dict(self._registry[self.location]),
        )


def test_namespace_to_lance_omits_vended_base_options_from_pickle(tmp_path):
    """Namespace-vended base_<id>.* options stay out of LanceDataset pickle state."""
    pytest.importorskip("lance")
    import pickle
    from lance_namespace import LanceNamespace
    from lancedb.namespace import LanceNamespaceDBConnection

    class _PickleableVendingNamespace(_VendedBaseOptionsNamespace, LanceNamespace):
        pass

    _PickleableVendingNamespace.__name__ = "_PickleableVendingNamespace"
    _PickleableVendingNamespace.__qualname__ = "_PickleableVendingNamespace"
    globals()["_PickleableVendingNamespace"] = _PickleableVendingNamespace

    location = (tmp_path / "t.lance").as_uri()
    media = (tmp_path / "media").as_uri()
    _VendedBaseOptionsNamespace._registry[location] = {
        "base_1.region": "vended-base-marker",
        "region": "main",
    }
    try:
        ns = _PickleableVendingNamespace(location)
        db = LanceNamespaceDBConnection(ns)
        table = db.create_table(
            "t", [{"id": 1}], initial_bases=[lancedb.BasePath(media)]
        )
        exp = table.branches.create("exp")
        exp.add([{"id": 2}])

        for current, expected in [(table, [1]), (exp, [1, 2])]:
            ds = current.to_lance()
            assert ds.to_table()["id"].to_pylist() == expected
            state_opts = ds.__getstate__()[1] or {}
            assert "base_1.region" not in state_opts
            assert state_opts.get("region") == "main"
            payload = pickle.dumps(ds)
            assert b"vended-base-marker" not in payload
            restored = pickle.loads(payload)
            assert restored.to_table()["id"].to_pylist() == expected
    finally:
        _VendedBaseOptionsNamespace._registry.pop(location, None)
        globals().pop("_PickleableVendingNamespace", None)


def test_direct_branch_open_rejects_malformed_branch_names(tmp_path):
    """Direct branch dataset helpers reject path traversal and invalid names."""
    lance = pytest.importorskip("lance")
    from lancedb.table import _open_lance_dataset_at_branch

    db = lancedb.connect(tmp_path)
    table = db.create_table("target", [{"id": 1}])
    db.create_table("sibling", [{"id": 99}])

    for bad_branch in [
        "../../sibling.lance",
        "/leading",
        "trailing/",
        "a//b",
        "a/./b",
        "x.lock",
        "",
    ]:
        with pytest.raises(ValueError):
            _open_lance_dataset_at_branch(lance, table.uri, bad_branch, 1)


def _reference_blob_paths(schema, is_blob):
    # The per-predicate walk that the single cached pass must reproduce.
    paths = []

    def walk(fields, prefix, has_list_ancestor):
        for field in fields:
            path = f"{prefix}.{field.name}" if prefix else field.name
            if is_blob(field):
                paths.append((path, has_list_ancestor))
            elif pa.types.is_struct(field.type):
                walk(field.type, path, has_list_ancestor)
            elif (
                pa.types.is_list(field.type)
                or pa.types.is_large_list(field.type)
                or pa.types.is_fixed_size_list(field.type)
            ):
                walk([field.type.value_field], path, True)

    walk(schema, "", False)
    return paths


def test_blob_paths_single_walk_matches_per_predicate_walks():
    from lancedb.schema import (
        row_addressable_blob_paths,
        row_addressable_blob_v2_paths,
    )

    v2_metadata = {"ARROW:extension:name": "lance.blob.v2"}
    legacy = {"lance-encoding:blob": "true"}
    storage = schema_module._BLOB_V2_STORAGE_TYPE
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            schema_module.blob("ext"),
            pa.field("meta", storage, metadata=v2_metadata),
            pa.field("legacy", pa.large_binary(), metadata=legacy),
            pa.field(
                "info", pa.struct([schema_module.blob("b"), pa.field("x", pa.int32())])
            ),
            pa.field(
                "items", pa.list_(pa.field("item", storage, metadata=v2_metadata))
            ),
            pa.field(
                "fixed",
                pa.list_(pa.field("item", pa.large_binary(), metadata=legacy), 2),
            ),
            # A legacy-marked struct ends the blob-like walk but not the v2 walk.
            pa.field(
                "legacy_struct",
                pa.struct([pa.field("inner", storage, metadata=v2_metadata)]),
                metadata=legacy,
            ),
        ]
    )

    like = _reference_blob_paths(schema, schema_module.is_blob_like_field)
    v2 = _reference_blob_paths(schema, schema_module.is_blob_v2_field)
    unrestored = _reference_blob_paths(
        schema,
        lambda field: (
            not isinstance(field.type, pa.ExtensionType)
            and schema_module._metadata_marks_blob_v2(field.metadata or {})
        ),
    )
    assert ("legacy_struct", False) in like
    assert ("legacy_struct.inner", False) in v2

    assert blob_column_paths(schema) == [path for path, _ in like]
    assert blob_v2_column_paths(schema) == [path for path, _ in v2]
    assert row_addressable_blob_paths(schema) == [
        path for path, in_list in like if not in_list
    ]
    assert row_addressable_blob_v2_paths(schema) == [
        path for path, in_list in v2 if not in_list
    ]
    assert list(schema_module._walk_blob_paths(schema).unrestored_v2) == unrestored
    assert schema_module.schema_has_blob_field(schema)


def test_blob_paths_cache_is_keyed_by_schema_object():
    plain = pa.schema([pa.field("payload", pa.large_binary())])
    marked = pa.schema(
        [
            pa.field(
                "payload", pa.large_binary(), metadata={"lance-encoding:blob": "true"}
            )
        ]
    )
    # Schema equality ignores field metadata, so a cache keyed by value would
    # answer for the wrong schema.
    assert plain.equals(marked)
    assert not schema_module.schema_has_blob_field(plain)
    assert schema_module.schema_has_blob_field(marked)
    assert not schema_module.schema_has_blob_field(plain)
    assert blob_column_paths(marked) == ["payload"]

    for i in range(schema_module._BLOB_PATHS_CACHE_SIZE * 2):
        schema_module.schema_has_blob_field(pa.schema([pa.field(f"c{i}", pa.int32())]))
    assert len(schema_module._BLOB_PATHS_CACHE) <= schema_module._BLOB_PATHS_CACHE_SIZE


def test_restore_blob_extensions_caches_blob_paths_of_unchanged_schema():
    schema = pa.schema([pa.field("id", pa.int64())])
    assert schema_module._restore_blob_extensions(schema) is schema
    cached = schema_module._BLOB_PATHS_CACHE.get(id(schema))
    assert cached is not None and cached[0] is schema
    assert not schema_module.schema_has_blob_field(schema)


def test_blob_paths_reused_only_for_schema_with_same_nested_metadata():
    def make(metadata):
        return pa.schema(
            [
                pa.field(
                    "info",
                    pa.struct(
                        [pa.field("payload", pa.large_binary(), metadata=metadata)]
                    ),
                )
            ]
        )

    assert not schema_module.schema_has_blob_field(make(None))
    # A new but equal schema object reuses the walk of the previous one.
    assert not schema_module.schema_has_blob_field(make(None))
    marked = make({"lance-encoding:blob": "true"})
    # Only nested field metadata differs, and that is part of the comparison.
    assert schema_module.schema_has_blob_field(marked)
    assert blob_column_paths(marked) == ["info.payload"]
    assert blob_column_paths(make({"lance-encoding:blob": "true"})) == ["info.payload"]
    assert not schema_module.schema_has_blob_field(make(None))


def _make_async_blob_query(table, shape: str):
    if shape == "scan":
        return table.query().where("id < 3").select(["id", "image"])
    if shape == "take":
        return table.take_offsets([0, 1]).select(["id", "image"])
    if shape == "vector":
        return table.query().nearest_to([1.0, 0.0]).select(["id", "image"]).limit(2)
    return table.query().nearest_to_text("hello").select(["id", "image"]).limit(2)


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", ["scan", "vector", "fts", "take"])
@pytest.mark.parametrize("terminal", ["to_arrow", "to_batches", "to_result"])
async def test_async_query_blob_auto_row_id_does_not_leak_on_reuse(shape, terminal):
    db = await lancedb.connect_async("memory:///")
    table = await _hybrid_blob_table_async(db)
    query = _make_async_blob_query(table, shape)

    before_cols = (await query.output_schema()).names
    assert "_rowid" not in before_cols

    if terminal == "to_arrow":
        tbl = await query.to_arrow()
        assert "_rowid" not in tbl.column_names
        assert "_lance_row_id" in tbl.schema.field("image").type.names
        assert sorted(tbl["id"].to_pylist()) == [1, 2]
    elif terminal == "to_batches":
        reader = await query.to_batches()
        assert "_rowid" in reader.schema.names
        tbl = pa.Table.from_batches(await reader.read_all(), schema=reader.schema)
        ids = tbl["id"].to_pylist()
        assert sorted(ids) == [1, 2]
        fetched = await table.fetch_blobs("image", tbl["_rowid"].to_pylist())
        assert dict(zip(ids, fetched.to_pylist(), strict=True)) == {
            1: b"alpha",
            2: b"beta",
        }
    else:
        async with await query.to_result() as result:
            batches = [batch async for batch in result]
        assert batches
        assert "_rowid" in batches[0].schema.names
        tbl = pa.Table.from_batches(batches)
        assert sorted(tbl["id"].to_pylist()) == [1, 2]

    assert (await query.output_schema()).names == before_cols

    query.select(["id"])
    assert "_rowid" not in (await query.output_schema()).names

    projected_tbl = await query.to_arrow()
    assert "_rowid" not in projected_tbl.column_names
    assert sorted(projected_tbl["id"].to_pylist()) == [1, 2]

    projected_reader = await query.to_batches()
    await projected_reader.read_all()
    assert "_rowid" not in projected_reader.schema.names

    async with await query.to_result() as projected_result:
        projected_batches = [batch async for batch in projected_result]
    assert projected_batches
    assert "_rowid" not in projected_batches[0].schema.names


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", ["scan", "vector", "fts", "take"])
async def test_async_query_blob_auto_row_id_preserves_explicit_and_modes(shape):
    db = await lancedb.connect_async("memory:///")
    table = await _hybrid_blob_table_async(db)

    explicit = _make_async_blob_query(table, shape).with_row_id()
    explicit_tbl = await explicit.to_arrow()
    assert "_rowid" in explicit_tbl.column_names
    assert "_rowid" in (await explicit.output_schema()).names
    explicit.select(["id"])
    assert "_rowid" in (await explicit.to_arrow()).column_names

    bytes_q = _make_async_blob_query(table, shape)
    bytes_tbl = await bytes_q.to_arrow(blob_mode="bytes")
    assert "_rowid" not in bytes_tbl.column_names
    assert dict(
        zip(bytes_tbl["id"].to_pylist(), bytes_tbl["image"].to_pylist(), strict=True)
    ) == {1: b"alpha", 2: b"beta"}
    assert "_rowid" not in (await bytes_q.output_schema()).names
    bytes_q.select(["id"])
    assert "_rowid" not in (await bytes_q.to_arrow()).column_names

    reuse_q = _make_async_blob_query(table, shape)
    lazy_tbl = await reuse_q.to_arrow(blob_mode="lazy")
    assert "_rowid" not in lazy_tbl.column_names
    assert "_lance_row_id" in lazy_tbl.schema.field("image").type.names
    desc_reader = await reuse_q.to_batches(blob_mode="descriptions")
    await desc_reader.read_all()
    assert "_rowid" not in desc_reader.schema.names
    assert "_lance_row_id" not in str(desc_reader.schema)
    rows = await reuse_q.to_list(blob_mode="lazy")
    assert all("_rowid" not in row for row in rows)
    assert "_rowid" not in (await reuse_q.output_schema()).names

    opt_out = _make_async_blob_query(table, shape)
    opt_out._with_row_id = False
    opt_out_tbl = await opt_out.to_arrow()
    assert "_rowid" not in opt_out_tbl.column_names
    assert "_lance_row_id" not in str(opt_out_tbl.schema)
    assert "_rowid" not in (await opt_out.output_schema()).names


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", ["scan", "vector", "fts", "take"])
async def test_async_query_blob_auto_row_id_to_pandas_reuse(shape):
    pytest.importorskip("pandas")
    db = await lancedb.connect_async("memory:///")
    table = await _hybrid_blob_table_async(db)

    reuse_q = _make_async_blob_query(table, shape)
    lazy_tbl = await reuse_q.to_arrow(blob_mode="lazy")
    assert "_rowid" not in lazy_tbl.column_names
    df = await reuse_q.to_pandas(blob_mode="descriptions")
    assert "_rowid" not in df.columns
    assert "_rowid" not in (await reuse_q.output_schema()).names


class _FailingInnerProxy(_CountingInnerProxy):
    def __init__(self, inner, *, fail_method: str):
        super().__init__(inner)
        self._fail_method = fail_method
        self._armed = True

    def _should_fail(self, method: str) -> bool:
        if self._armed and self._fail_method == method:
            self._armed = False
            return True
        return False

    async def execute_to_reader(self, max_batch_length, timeout):
        if self._should_fail("execute_to_reader"):
            raise RuntimeError("boom")
        return await super().execute_to_reader(max_batch_length, timeout)

    def execute_to_reader_sync(self, max_batch_length, timeout):
        if self._should_fail("execute_to_reader_sync"):
            raise RuntimeError("boom")
        return self._inner.execute_to_reader_sync(max_batch_length, timeout)

    async def execute(self, *args, **kwargs):
        if self._should_fail("execute"):
            raise RuntimeError("boom")
        return await super().execute(*args, **kwargs)

    async def execute_with_metadata(self, *args, **kwargs):
        if self._should_fail("execute_with_metadata"):
            raise RuntimeError("boom")
        return await self._inner.execute_with_metadata(*args, **kwargs)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "terminal,fail_method",
    [
        ("to_arrow", "execute_to_reader"),
        ("to_batches", "execute"),
        ("to_result", "execute_with_metadata"),
        ("eager_sync", "execute_to_reader_sync"),
    ],
)
async def test_async_query_blob_auto_row_id_restored_on_error(terminal, fail_method):
    db = await lancedb.connect_async("memory:///")
    table = await _hybrid_blob_table_async(db)
    query = table.query().where("id < 3").select(["id", "image"])
    query._inner = _FailingInnerProxy(query._inner, fail_method=fail_method)

    with pytest.raises(RuntimeError, match="boom"):
        if terminal == "to_arrow":
            await query.to_arrow()
        elif terminal == "to_batches":
            await query.to_batches()
        elif terminal == "to_result":
            await query.to_result()
        else:
            query._execute_eager_sync()

    assert "_rowid" not in (await query.output_schema()).names
    query.select(["id"])
    assert "_rowid" not in (await query.to_arrow()).column_names


@pytest.mark.asyncio
async def test_async_query_blob_execute_eager_sync_restores_inner():
    db = await lancedb.connect_async("memory:///")
    table = await _hybrid_blob_table_async(db)
    query = table.query().where("id < 3").select(["id", "image"])

    raw = query._execute_eager_sync()
    assert "_rowid" in raw.column_names
    assert "_rowid" not in (await query.output_schema()).names
    query.select(["id"])
    assert "_rowid" not in (await query.to_arrow()).column_names


@pytest.mark.asyncio
async def test_async_query_blob_concurrent_lazy_refcount_on_error():
    db = await lancedb.connect_async("memory:///")
    table = await _hybrid_blob_table_async(db)
    query = table.query().where("id < 3").select(["id", "image"])

    first_entered = asyncio.Event()
    release_first = asyncio.Event()
    second_entered = asyncio.Event()
    release_second = asyncio.Event()

    class _GatedErrorReaderProxy(_CountingInnerProxy):
        def __init__(self, inner):
            super().__init__(inner)
            self._calls = 0

        async def execute_to_reader(self, max_batch_length, timeout):
            call_idx = self._calls
            self._calls += 1
            if call_idx == 0:
                first_entered.set()
                await release_first.wait()
                raise RuntimeError("first failed")
            second_entered.set()
            await release_second.wait()
            return await super().execute_to_reader(max_batch_length, timeout)

    query._inner = _GatedErrorReaderProxy(query._inner)

    task1 = asyncio.create_task(query.to_arrow(blob_mode="lazy"))
    task2 = None
    try:
        await _wait_for_gate(first_entered, task1)
        task2 = asyncio.create_task(query.to_arrow(blob_mode="lazy"))
        await _wait_for_gate(second_entered, task2)

        release_first.set()
        with pytest.raises(RuntimeError, match="first failed"):
            await task1

        release_second.set()
        tbl = await task2
    finally:
        release_first.set()
        release_second.set()
        pending = [t for t in (task1, task2) if t is not None and not t.done()]
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    assert "_rowid" not in tbl.column_names
    assert "_lance_row_id" in tbl.schema.field("image").type.names
    assert sorted(tbl["id"].to_pylist()) == [1, 2]
    assert "_rowid" not in (await query.output_schema()).names
    query.select(["id"])
    assert "_rowid" not in (await query.to_arrow()).column_names


@pytest.mark.asyncio
async def test_async_hybrid_blob_prepared_children_and_modes():
    db = await lancedb.connect_async("memory:///")
    table = await _hybrid_blob_table_async(db)
    query = (
        table.query()
        .nearest_to([1.0, 0.0])
        .nearest_to_text("hello")
        .select(["id", "image"])
        .limit(2)
    )

    lazy_tbl = await query.to_arrow(blob_mode="lazy")
    assert "_rowid" not in lazy_tbl.column_names
    assert "_lance_row_id" in lazy_tbl.schema.field("image").type.names

    bytes_tbl = await query.to_arrow(blob_mode="bytes")
    assert "_rowid" not in bytes_tbl.column_names
    assert {
        bytes_tbl["id"][i].as_py(): bytes_tbl["image"][i].as_py()
        for i in range(bytes_tbl.num_rows)
    } == {1: b"alpha", 2: b"beta"}

    desc_reader = await query.to_batches(blob_mode="descriptions")
    await desc_reader.read_all()
    assert "_rowid" not in desc_reader.schema.names
    assert "_lance_row_id" not in str(desc_reader.schema)


@pytest.mark.asyncio
async def test_async_query_blob_snapshot_does_not_leak_active_row_id():
    db = await lancedb.connect_async("memory:///")
    table = await _hybrid_blob_table_async(db)
    query = table.query().where("id < 3")

    lazy_entered = asyncio.Event()
    release_lazy = asyncio.Event()

    class _GatedReaderProxy(_CountingInnerProxy):
        def __init__(self, inner):
            super().__init__(inner)
            self._calls = 0

        async def execute_to_reader(self, max_batch_length, timeout):
            call_idx = self._calls
            self._calls += 1
            if call_idx == 0:
                reader = await super().execute_to_reader(max_batch_length, timeout)
                lazy_entered.set()
                await release_lazy.wait()
                return reader
            return await super().execute_to_reader(max_batch_length, timeout)

    query._inner = _GatedReaderProxy(query._inner)

    lazy_task = asyncio.create_task(query.to_arrow(blob_mode="lazy"))
    try:
        await _wait_for_gate(lazy_entered, lazy_task)
        # Drop the blob column while lazy_task holds with_row_id=True on query._inner.
        await table.drop_columns(["image"])
        bytes_tbl = await query.to_arrow(blob_mode="bytes")
        release_lazy.set()
        lazy_tbl = await lazy_task
    finally:
        release_lazy.set()
        if not lazy_task.done():
            lazy_task.cancel()
            await asyncio.gather(lazy_task, return_exceptions=True)

    assert "image" not in bytes_tbl.column_names
    assert "_rowid" not in bytes_tbl.column_names
    assert sorted(bytes_tbl["id"].to_pylist()) == [1, 2]

    assert "_rowid" not in lazy_tbl.column_names
    assert "_lance_row_id" in lazy_tbl.schema.field("image").type.names
    assert sorted(lazy_tbl["id"].to_pylist()) == [1, 2]
    assert "_rowid" not in (await query.output_schema()).names


@pytest.mark.parametrize("projection", [[], {}])
def test_empty_projection_with_unselected_blob_column(tmp_path, projection):
    from lancedb.integrations.pyarrow import PyarrowDatasetAdapter

    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
            lancedb.blob("image"),
        ]
    )
    table = lancedb.connect(tmp_path).create_table("items", schema=schema)
    table.add(
        [
            {"id": 1, "text": "hello world", "vector": [1.0, 0.0], "image": b"alpha"},
            {"id": 2, "text": "goodbye world", "vector": [0.0, 1.0], "image": b"beta"},
        ]
    )
    table.create_index("text", config=FTS(with_position=False))

    # Plain scan: eager and batch reads return zero columns with no leaked _rowid.
    plain = table.search().select(projection)
    eager_plain = plain.to_arrow()
    assert eager_plain.column_names == []
    assert eager_plain.num_rows == 2
    with plain.to_batches() as reader:
        batched_plain = reader.read_all()
    assert batched_plain.column_names == []
    assert batched_plain.num_rows == 2

    # Vector, FTS, and hybrid queries also keep only generated score columns.
    vec = table.search([1.0, 0.0]).select(projection)
    assert vec.to_arrow().column_names == ["_distance"]
    with vec.to_batches() as reader:
        assert reader.read_all().column_names == ["_distance"]

    fts = table.search("world", query_type="fts").select(projection)
    assert fts.to_arrow().column_names == ["_score"]
    with fts.to_batches() as reader:
        assert reader.read_all().column_names == ["_score"]

    hybrid = (
        table.search(query_type="hybrid")
        .vector([1.0, 0.0])
        .text("world")
        .select(projection)
    )
    assert hybrid.to_arrow().column_names == ["_relevance_score"]

    # PyarrowDatasetAdapter must not leak _rowid on empty column projections.
    if isinstance(projection, list):
        adapter = PyarrowDatasetAdapter(table)
        adapter_tbl = adapter.to_table(columns=projection)
        assert adapter_tbl.column_names == []
        assert adapter_tbl.num_rows == 2
        assert adapter.scanner(columns=projection).projected_schema == pa.schema([])


@pytest.mark.asyncio
@pytest.mark.parametrize("projection", [[], {}])
async def test_async_empty_projection_with_unselected_blob_column(tmp_path, projection):
    db = await lancedb.connect_async(tmp_path)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = await db.create_table("items", schema=schema)
    await table.add([{"id": 1, "image": b"hello"}])

    query = table.query().select(projection)
    eager = await query.to_arrow()
    assert eager.column_names == []
    assert eager.num_rows == 1

    reader = await query.to_batches()
    batches = await reader.read_all()
    assert reader.schema == pa.schema([])
    batched = pa.Table.from_batches(batches, schema=reader.schema)
    assert batched.column_names == []
    assert batched.num_rows == 1


_SELECTED_ROW_ID_COLUMNS = [["id", "_rowid"], ["id", "image", "_rowid"]]


@pytest.mark.parametrize("columns", _SELECTED_ROW_ID_COLUMNS, ids=["id", "blob"])
@pytest.mark.parametrize("shape", ["scan", "vector", "fts", "take"])
def test_blob_table_returns_selected_row_id(shape, columns):
    table = _hybrid_blob_table(lancedb.connect("memory:///"))
    row_ids = _row_ids_by_id(table)

    query = _blob_query_shape(table, shape).select(columns)
    for blob_mode in ("lazy", "descriptions", "bytes"):
        hits = query.to_arrow(blob_mode=blob_mode)
        assert hits.num_rows >= 2
        assert hits["_rowid"].to_pylist() == [
            row_ids[i] for i in hits["id"].to_pylist()
        ]
        batches = query.to_batches(blob_mode=blob_mode).read_all()
        assert batches.select(["id", "_rowid"]).equals(hits.select(["id", "_rowid"]))


@pytest.mark.asyncio
@pytest.mark.parametrize("columns", _SELECTED_ROW_ID_COLUMNS, ids=["id", "blob"])
@pytest.mark.parametrize("shape", ["scan", "vector", "fts", "take"])
async def test_async_blob_table_returns_selected_row_id(shape, columns):
    db = await lancedb.connect_async("memory:///")
    table = await _hybrid_blob_table_async(db)
    flagged = _make_async_blob_query(table, shape).select(columns[:-1]).with_row_id()
    expected = (await flagged.to_arrow()).select(["id", "_rowid"]).to_pylist()
    assert expected

    query = _make_async_blob_query(table, shape).select(columns)
    for blob_mode in ("lazy", "descriptions", "bytes"):
        hits = await query.to_arrow(blob_mode=blob_mode)
        assert hits.select(["id", "_rowid"]).to_pylist() == expected
        reader = await query.to_batches(blob_mode=blob_mode)
        batches = pa.Table.from_batches(await reader.read_all(), schema=reader.schema)
        assert batches.select(["id", "_rowid"]).to_pylist() == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("columns", _SELECTED_ROW_ID_COLUMNS, ids=["id", "blob"])
@pytest.mark.parametrize("use_async", [False, True])
async def test_blob_table_to_pandas_returns_selected_row_id(use_async, columns):
    pytest.importorskip("pandas")
    if use_async:
        db = await lancedb.connect_async("memory:///")
        table = await _hybrid_blob_table_async(db)
        flagged = await table.query().with_row_id().to_arrow()
        df = await table.query().select(columns).to_pandas()
    else:
        table = _hybrid_blob_table(lancedb.connect("memory:///"))
        flagged = table.search().with_row_id(True).to_arrow()
        df = table.search().select(columns).to_pandas()

    assert df["id"].tolist() == flagged["id"].to_pylist()
    assert df["_rowid"].tolist() == flagged["_rowid"].to_pylist()


def test_blob_table_hides_unselected_row_id():
    pytest.importorskip("pandas")
    table = _hybrid_blob_table(lancedb.connect("memory:///"))
    for columns in (["id"], ["id", "image"]):
        query = table.search().select(columns)
        assert query.to_arrow().column_names == columns
        assert query.to_pandas().columns.tolist() == columns

    # In lazy results an expression aliased to `_rowid` keeps its own values.
    aliased = table.search().select({"id": "id", "_rowid": "id * 7"}).to_arrow()
    assert aliased["_rowid"].to_pylist() == [7, 14, 21]


@pytest.mark.asyncio
@pytest.mark.parametrize("blob_mode", ["lazy", "descriptions", "bytes"])
async def test_async_blob_reader_keeps_selected_row_id_after_reselect(blob_mode):
    db = await lancedb.connect_async("memory:///")
    table = await _hybrid_blob_table_async(db)
    query = table.query().select(["id", "_rowid"])
    reader = await query.to_batches(blob_mode=blob_mode)
    query.select(["id"])
    batches = await reader.read_all()
    assert "_rowid" in reader.schema.names
    assert all(batch.schema.equals(reader.schema) for batch in batches)


@pytest.mark.asyncio
@pytest.mark.parametrize("blob_mode", ["lazy", "descriptions", "bytes"])
async def test_table_without_blobs_returns_selected_row_id_in_order(
    tmp_path, blob_mode
):
    data = pa.table(
        {
            "id": pa.array([1, 2]),
            "vector": pa.array([[1.0, 0.0], [0.0, 1.0]], pa.list_(pa.float32(), 2)),
        }
    )
    table = lancedb.connect(tmp_path).create_table("plain", data)
    query = table.search([1.0, 0.0]).select(["_rowid", "id"])
    expected = ["_rowid", "id", "_distance"]
    assert query.to_arrow(blob_mode=blob_mode).column_names == expected

    db = await lancedb.connect_async(tmp_path)
    async_table = await db.open_table("plain")
    async_query = async_table.query().nearest_to([1.0, 0.0]).select(["_rowid", "id"])
    hits = await async_query.to_arrow(blob_mode=blob_mode)
    assert hits.column_names == expected


@pytest.mark.asyncio
async def test_blob_validation_rejects_bool_and_bytes_inputs():
    import numpy as np
    from lancedb._blob import _normalize_blob_row_ids, _validate_blob_buffer_size

    # buffer_size rejects Python bool and numpy.bool_, accepts int / np.integer
    for bad_size in (True, False, np.bool_(True), np.bool_(False)):
        with pytest.raises(TypeError, match="buffer_size"):
            _validate_blob_buffer_size(bad_size)
    assert _validate_blob_buffer_size(np.int64(4096)) == 4096

    # row_ids rejects bool / np.bool_ elements and bytes-like / str containers
    for bad_ids in ([True], [False], [0, np.bool_(True)]):
        with pytest.raises(ValueError, match="integers without nulls"):
            _normalize_blob_row_ids(bad_ids, "image")
    for bad_container in (b"\x00\x01", bytearray(b"ab"), memoryview(b"ab"), "", "01"):
        with pytest.raises(TypeError, match="row_ids"):
            _normalize_blob_row_ids(bad_container, "image")
    assert _normalize_blob_row_ids([np.uint64(0), np.int64(2)], "image").row_ids == [
        0,
        2,
    ]

    # open_blob_files validates buffer_size even when descriptors is empty
    table = _blob_table("open_blob_files_validation", [{"id": 1, "image": b"abc"}])
    with pytest.raises(ValueError, match="non-negative"):
        table.open_blob_files([], buffer_size=-1)
    with pytest.raises(TypeError, match="buffer_size"):
        table.open_blob_files([], buffer_size=True)

    db = await lancedb.connect_async("memory:///open_blob_files_validation_async")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    async_table = await db.create_table(
        "open_blob_files_validation_async",
        data=[{"id": 1, "image": b"abc"}],
        schema=schema,
    )
    with pytest.raises(ValueError, match="non-negative"):
        _ = [f async for f in async_table.open_blob_files([], buffer_size=-1)]
    with pytest.raises(TypeError, match="buffer_size"):
        _ = [f async for f in async_table.open_blob_files([], buffer_size=False)]


@pytest.mark.parametrize("mode", ["create", "overwrite"])
@pytest.mark.parametrize("nested", [False, True])
def test_new_table_keeps_blob_type_for_struct_values(tmp_path, mode, nested):
    if nested and pa.__version__.startswith("16."):
        pytest.skip("PyArrow 16 cannot cast a struct to a nested extension type")
    path = tmp_path / "ext.bin"
    path.write_bytes(b"0123456789")
    bases = [lancedb.BasePath(path=tmp_path.as_uri(), name="ext")]
    values = [{"data": b"inline"}, {"uri": path.as_uri(), "position": 2, "size": 3}]
    blob = lancedb.blob("b", inline_size_threshold=0)
    if nested:
        schema = pa.schema(
            [pa.field("doc", pa.struct([blob])), pa.field("docs", pa.list_(blob))]
        )
        data = [{"doc": {"b": value}, "docs": [value]} for value in [*values, None]]
    else:
        schema = pa.schema([blob])
        data = pa.table({"b": [*values, None]})

    db = lancedb.connect(tmp_path / "db")
    if mode == "create":
        table = db.create_table("t", data, schema=schema, initial_bases=bases)
    else:
        table = db.create_table("t", schema=schema, initial_bases=bases)
        table.add(data, mode="overwrite")

    assert table.schema.remove_metadata().equals(schema, check_metadata=True)
    query = table.search().select(["doc" if nested else "b"])
    rows = query.to_arrow(blob_mode="bytes").to_pylist()
    got = [row["doc"]["b"] if nested else row["b"] for row in rows]
    assert got == [b"inline", b"234", None]


@pytest.mark.parametrize("mode", ["create", "overwrite"])
def test_new_table_fills_missing_blob_struct_fields(mode):
    db = lancedb.connect("memory:///")
    schema = pa.schema([lancedb.blob("b")])
    data = pa.table({"b": [{"data": b"only data"}, None]})
    if mode == "create":
        table = db.create_table("t", data, schema=schema)
    else:
        table = db.create_table("t", schema=schema)
        table.add(data, mode="overwrite")

    assert table.schema.remove_metadata().equals(schema, check_metadata=True)
    rows = table.search().to_arrow(blob_mode="bytes")["b"].to_pylist()
    assert rows == [b"only data", None]


@pytest.mark.asyncio
async def test_take_blob_files_and_blob_ranges_reject_bool_and_bytes_inputs():
    import numpy as np

    table = _blob_table(
        "take_blob_bool_bytes",
        [{"id": 0, "image": b"abcdef"}, {"id": 1, "image": b"ghijkl"}],
    )
    row_ids = _row_ids_by_id(table)

    # take_blob_files rejects bytes-like/str containers and bool elements
    for bad in (
        b"",
        b"\x00\x01",
        bytearray(b"\x00"),
        memoryview(b"\x00"),
        "",
        "0",
        [True],
        [False],
        [np.bool_(True)],
        np.array([True, False]),
    ):
        with pytest.raises(TypeError):
            table.take_blob_files("image", bad)

    # Positive regression: numpy ints, 1D integer ndarray, range, generator
    for valid in (
        [np.int64(0), np.uint64(1)],
        np.array([0, 1], dtype=np.int64),
        range(2),
        (i for i in range(2)),
    ):
        handles = table.take_blob_files("image", valid)
        assert [h.read() for h in handles] == [b"abcdef", b"ghijkl"]

    # fetch_blob_ranges rejects bytes-like/str outer and inner containers and bools
    for bad_requests in (
        b"",
        b"\x00\x01\x02",
        bytearray(b"\x00\x01\x02"),
        memoryview(b"\x00\x01\x02"),
        "",
        "012",
        [b"\x00\x01\x03"],
        [bytearray(b"\x00\x01\x03")],
        [memoryview(b"\x00\x01\x03")],
        ["013"],
        [(True, 0, 1)],
        [(row_ids[0], False, 1)],
        [(row_ids[0], 0, True)],
        [(np.bool_(False), 0, 1)],
    ):
        with pytest.raises(TypeError):
            table.fetch_blob_ranges("image", bad_requests)

    # Positive regression for fetch_blob_ranges with numpy ints and generator
    got = table.fetch_blob_ranges(
        "image", ((np.uint64(row_ids[0]), np.int64(1), np.int64(3)),)
    )
    assert got.to_pylist() == [b"bcd"]

    # BlobFile.read_range and read_ranges reject bool and bytes-like inputs
    handle = table.take_blob_files("image", [0])[0]
    assert handle is not None
    for bad_offset, bad_len in (
        (True, 1),
        (0, True),
        (np.bool_(False), 1),
        (0, np.bool_(True)),
    ):
        with pytest.raises(TypeError):
            handle.read_range(bad_offset, bad_len)
    for bad_ranges in (
        b"",
        b"\x00\x02",
        bytearray(b"\x00\x02"),
        memoryview(b"\x00\x02"),
        "",
        [b"\x00\x02"],
        [bytearray(b"\x00\x02")],
        [memoryview(b"\x00\x02")],
        ["02"],
        [(True, 2)],
        [(0, False)],
        [(np.bool_(True), 2)],
    ):
        with pytest.raises(TypeError):
            handle.read_ranges(bad_ranges)
    assert handle.read_range(np.int64(1), np.int64(3)) == b"bcd"
    assert handle.read_ranges(((np.int64(0), np.int64(2)),)) == [b"ab"]

    # Async table parity
    db = await lancedb.connect_async("memory:///take_blob_bool_bytes_async")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    async_table = await db.create_table(
        "take_blob_bool_bytes_async",
        data=[{"id": 0, "image": b"abcdef"}, {"id": 1, "image": b"ghijkl"}],
        schema=schema,
    )
    with pytest.raises(TypeError):
        await async_table.take_blob_files("image", b"\x00\x01")
    with pytest.raises(TypeError):
        await async_table.take_blob_files("image", [True])
    with pytest.raises(TypeError):
        await async_table.fetch_blob_ranges("image", b"")
    with pytest.raises(TypeError):
        await async_table.fetch_blob_ranges("image", [b"\x00\x01\x03"])
    with pytest.raises(TypeError):
        await async_table.fetch_blob_ranges("image", [(True, 0, 1)])
    handles = await async_table.take_blob_files("image", range(1))
    assert await handles[0].aread() == b"abcdef"
