# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import pytest

import lancedb


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("is_shallow", [True, False])
async def test_clone_exist_ok_preserves_target(tmp_path, asynchronous, is_shallow):
    source_uri = str(tmp_path / "source.lance")
    if asynchronous:
        db = await lancedb.connect_async(tmp_path)
        await db.create_table("source", [{"id": 1}])
        table = await db.clone_table(
            "target", source_uri, is_shallow=is_shallow, exist_ok=True
        )
        assert (await table.to_arrow()).to_pylist() == [{"id": 1}]
        await table.add([{"id": 2}])
        version = await table.version()
        with pytest.raises(ValueError, match="already exists"):
            await db.clone_table("target", source_uri, is_shallow=is_shallow)
        kept = await db.clone_table(
            "target", "missing.lance", is_shallow=is_shallow, exist_ok=True
        )
        assert await kept.version() == version
        assert (await kept.to_arrow()).to_pylist() == [{"id": 1}, {"id": 2}]
    else:
        db = lancedb.connect(tmp_path)
        db.create_table("source", [{"id": 1}])
        table = db.clone_table(
            "target", source_uri, is_shallow=is_shallow, exist_ok=True
        )
        assert table.to_arrow().to_pylist() == [{"id": 1}]
        table.add([{"id": 2}])
        version = table.version
        with pytest.raises(ValueError, match="already exists"):
            db.clone_table("target", source_uri, is_shallow=is_shallow)
        kept = db.clone_table(
            "target", "missing.lance", is_shallow=is_shallow, exist_ok=True
        )
        assert kept.version == version
        assert kept.to_arrow().to_pylist() == [{"id": 1}, {"id": 2}]


@pytest.mark.parametrize(
    "namespace,shallow", [(False, False), (True, True), (True, False)]
)
def test_clone_checks_rte_before_reserving_target(tmp_path, namespace, shallow):
    import pyarrow as pa

    source_db = lancedb.connect(tmp_path / "source_db")
    schema = pa.schema([pa.field("id", pa.int64(), nullable=False)])
    source = source_db.create_table("source", pa.table({"id": [1]}, schema=schema))
    version = source.version
    source.set_unenforced_primary_key("id")
    source.enable_rte(lancedb.RTEWriteSpec.unsharded())
    uri = str(tmp_path / "source_db" / "source.lance")
    db = source_db
    if namespace:
        db = lancedb.connect_namespace(
            "dir", {"root": str(tmp_path / "target_db"), "manifest_enabled": "true"}
        )
    with pytest.raises(NotImplementedError, match="RTE-enabled"):
        db.clone_table("target", uri, is_shallow=shallow)
    assert "target" not in db.list_tables().tables
    clone = db.clone_table("target", uri, source_version=version, is_shallow=shallow)
    assert clone.to_arrow().to_pylist() == [{"id": 1}]
