# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import pyarrow as pa
import pytest

import lancedb


def test_add_bases_accepts_named_and_dataset_root(tmp_path):
    media = tmp_path / "media"
    parent = tmp_path / "parent"
    media.mkdir()
    parent.mkdir()
    payload = b"sample blob"
    photo = media / "photo.bin"
    photo.write_bytes(payload)
    db = lancedb.connect(tmp_path / "db")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = db.create_table("photos", schema=schema)
    table.add_bases(
        [
            lancedb.BasePath(path=media.as_uri(), name="media"),
            lancedb.BasePath(path=parent.as_uri(), name="parent", is_dataset_root=True),
        ]
    )
    table.add(
        pa.RecordBatch.from_arrays(
            [pa.array([1], pa.int64()), lancedb.blob_uri_array([photo.as_uri()])],
            schema=schema,
        )
    )

    # Local file:// registered bases share the table's storage authority and
    # reopen directly without explicit base_store_params.
    reopened = db.open_table("photos")
    hits = reopened.search().with_row_id(True).to_arrow()
    assert reopened.fetch_blobs("image", hits).to_pylist() == [payload]

    reopened_explicit = db.open_table(
        "photos",
        base_store_params={media.as_uri(): {}, parent.as_uri(): {}},
    )
    hits = reopened_explicit.search().with_row_id(True).to_arrow()
    assert reopened_explicit.fetch_blobs("image", hits).to_pylist() == [payload]

    # Cross-authority registered bases still fail closed until granted.
    table.add_bases("s3://other-bucket/media/")
    with pytest.raises(ValueError, match="base_store_params"):
        db.open_table("photos")
    reopened_cross = db.open_table(
        "photos",
        base_store_params={"s3://other-bucket/media/": {}},
    )
    hits = reopened_cross.search().with_row_id(True).to_arrow()
    assert reopened_cross.fetch_blobs("image", hits).to_pylist() == [payload]


def test_add_bases_accepts_two_unnamed_paths(tmp_path):
    media = tmp_path / "media"
    other = tmp_path / "other"
    media.mkdir()
    other.mkdir()
    db = lancedb.connect(tmp_path / "db")
    schema = pa.schema([pa.field("id", pa.int64())])
    table = db.create_table("photos", schema=schema)
    table.add_bases([media.as_uri(), other.as_uri()])
    bases = table.list_bases()
    assert {base.path for base in bases} == {media.as_uri(), other.as_uri()}
    assert len({base.id for base in bases}) == 2
    assert all(base.id and base.name is None for base in bases)


def test_add_bases_accepts_a_mapping(tmp_path):
    db = lancedb.connect(tmp_path / "db")
    schema = pa.schema([pa.field("id", pa.int64())])
    table = db.create_table("photos", schema=schema)
    table.add_bases({"path": "s3://bucket/media/", "name": "media"})


@pytest.mark.asyncio
async def test_async_add_bases_accepts_file_uri(tmp_path):
    media = tmp_path / "media"
    media.mkdir()
    db = await lancedb.connect_async(tmp_path / "db")
    schema = pa.schema([pa.field("id", pa.int64())])
    table = await db.create_table("photos", schema=schema)
    await table.add_bases(media.as_uri())
    (base,) = await table.list_bases()
    assert base.path == media.as_uri()
    assert base.id is not None and base.id > 0


def test_memory_add_bases_accepts_file_uri(tmp_path):
    media = tmp_path / "media"
    media.mkdir()
    db = lancedb.connect("memory:///")
    schema = pa.schema([pa.field("id", pa.int64())])
    table = db.create_table("photos", schema=schema)
    table.add_bases(media.as_uri())


def test_namespace_add_bases_accepts_file_uri(tmp_path):
    media = tmp_path / "media"
    media.mkdir()
    db = lancedb.connect_namespace("dir", {"root": str(tmp_path / "ns")})
    schema = pa.schema([pa.field("id", pa.int64())])
    table = db.create_table("photos", schema=schema)
    table.add_bases(media.as_uri())


def test_add_bases_preserves_parent_grant_on_to_lance_and_pickle(tmp_path):
    import pickle

    pytest.importorskip("lance")
    parent = tmp_path / "parent"
    child = parent / "child"
    child.mkdir(parents=True)
    payload = b"child-payload"
    photo = child / "photo.bin"
    photo.write_bytes(payload)

    db = lancedb.connect(tmp_path / "db")
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    db.create_table("photos", schema=schema)

    # Open a handle with an explicit parent-prefix grant, add a child base
    # under that parent, then write data through a normal handle so write-time
    # store validation does not short-circuit before the read assertions.
    table = db.open_table(
        "photos",
        base_store_params={parent.as_uri(): {"custom_parent_opt": "from-parent"}},
    )
    table.add_bases(child.as_uri())

    normal_writer = db.open_table("photos", base_store_params={child.as_uri(): {}})
    normal_writer.add(
        pa.RecordBatch.from_arrays(
            [pa.array([1], pa.int64()), lancedb.blob_uri_array([photo.as_uri()])],
            schema=schema,
        )
    )
    table.checkout_latest()
    hits = table.search().with_row_id(True).to_arrow()
    row_id = hits["_rowid"][0].as_py()

    # The child base must inherit the parent's grant rather than shadowing it
    # with empty options across live reads, to_lance(), and pickle round-trips.
    assert table.fetch_blobs("image", hits).to_pylist() == [payload]
    assert table._reopen_state()["base_store_params"] == {
        parent.as_uri(): {"custom_parent_opt": "from-parent"}
    }
    ds = table.to_lance()
    assert ds.take_blobs("image", ids=[row_id])[0].readall() == payload

    restored = pickle.loads(pickle.dumps(table))
    assert restored._reopen_state()["base_store_params"] == {
        parent.as_uri(): {"custom_parent_opt": "from-parent"}
    }
    assert restored.fetch_blobs("image", hits).to_pylist() == [payload]

    # Also prove the parent option is actually applied to reads (not ignored).
    bad_parent = db.open_table(
        "photos",
        base_store_params={parent.as_uri(): {"scheduler_error_mode": "invalid"}},
    )
    with pytest.raises(ValueError, match="scheduler_error_mode"):
        bad_parent.fetch_blobs("image", hits)
    with pytest.raises(ValueError, match="scheduler_error_mode"):
        bad_parent.to_lance().take_blobs("image", ids=[row_id])
    restored_bad = pickle.loads(pickle.dumps(bad_parent))
    with pytest.raises(ValueError, match="scheduler_error_mode"):
        restored_bad.fetch_blobs("image", hits)
