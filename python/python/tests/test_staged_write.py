# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import multiprocessing
from concurrent.futures import ProcessPoolExecutor

import pyarrow as pa
import pytest

import lancedb


def _stage(uri, write_id, row_id):
    worker = lancedb.connect(uri).open_table("items").open_write(write_id)
    return worker.add([{"id": row_id}], idempotency_key=f"task-{row_id}")


def _commit(uri, write_id):
    table = lancedb.connect(uri).open_table("items")
    return table.open_write(write_id).commit().version


def test_staged_write_resumes_in_spawned_processes(tmp_path):
    uri = str(tmp_path)
    table = lancedb.connect(uri).create_table(
        "items", schema=pa.schema([("id", pa.int64())])
    )
    write = table.begin_write()
    assert isinstance(write, lancedb.StagedWrite)
    write_id = write.id
    assert isinstance(write_id, str)
    del write

    context = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(max_workers=2, mp_context=context) as workers:
        chunks = [workers.submit(_stage, uri, write_id, row_id) for row_id in (1, 2)]
        assert [chunk.result(timeout=60) for chunk in chunks] == [None, None]
        assert workers.submit(_stage, uri, write_id, 2).result(timeout=60) is None
    reader = lancedb.connect(uri).open_table("items")
    assert reader.version == 1
    assert reader.count_rows() == 0
    with ProcessPoolExecutor(max_workers=1, mp_context=context) as coordinator:
        assert coordinator.submit(_commit, uri, write_id).result(timeout=60) == 2
    reader.checkout_latest()
    assert reader.version == 2
    assert sorted(reader.to_arrow()["id"].to_pylist()) == [1, 2]


@pytest.mark.parametrize("mode", ["append", "overwrite"])
def test_staged_write_reusable_partitions(tmp_path, mode):
    class Partition:
        def __init__(self, *ids):
            self.ids = ids

        def __iter__(self):
            return (pa.record_batch({"id": [i]}) for i in self.ids)

    table = lancedb.connect(str(tmp_path)).create_table("items", [{"id": 0}])
    write = table.begin_write(mode=mode)
    write.add(Partition(), idempotency_key="empty")
    write.add(Partition(1, 2), idempotency_key="rows")
    write.commit()

    expected = [0, 1, 2] if mode == "append" else [1, 2]
    assert sorted(table.to_arrow()["id"].to_pylist()) == expected


@pytest.mark.asyncio
async def test_async_staged_overwrite_uses_add_preprocessing(tmp_path):
    con = await lancedb.connect_async(tmp_path)
    table = await con.create_table("items", [{"id": 1}])
    with pytest.raises(ValueError, match="Invalid mode"):
        await table.begin_write("replace")
    write = await table.begin_write(mode="overwrite")
    assert isinstance(write, lancedb.AsyncStagedWrite)
    worker = await (await con.open_table("items")).open_write(write.id)

    assert await worker.add([]) is None
    assert await worker.add(iter([])) is None
    assert (
        await worker.add(pa.RecordBatchReader.from_batches(await table.schema(), []))
        is None
    )
    with pytest.raises(ValueError, match="no staged rows"):
        await write.commit()
    with pytest.raises(ValueError, match="idempotency_key must be nonempty"):
        await worker.add([{"vector": [1.0, 2.0]}], idempotency_key="")

    assert (
        await worker.add([{"vector": [1.0, 2.0]}], idempotency_key="worker-a") is None
    )
    assert (await table.schema()).names == ["id"]
    result = await write.commit()
    assert result.version == 2
    assert (await table.schema()).field("vector").type == pa.list_(pa.float32(), 2)
    assert (await table.query().to_arrow())["vector"].to_pylist() == [[1.0, 2.0]]

    discarded = await table.begin_write()
    await discarded.add([{"vector": [3.0, 4.0]}])
    await discarded.abort()
    assert await discarded.abort() is None
    assert await table.version() == 2
