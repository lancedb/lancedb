# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from datetime import timedelta

import pyarrow as pa
import pytest

import lancedb
from lancedb import query as query_module
from lancedb.index import FTS
from lancedb.query import AsyncQueryBase
from lancedb.table import AsyncTable


@pytest.mark.asyncio
async def test_execute_to_reader_collects_without_default_slicing(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    rows = 5000
    data = pa.table(
        {
            "id": pa.array(range(rows), type=pa.int64()),
            "text": pa.array([f"row-{i}" for i in range(rows)]),
        }
    )
    table = await db.create_table("test", data)

    reader = await table._inner.query().execute_to_reader(None, None)
    batches = list(reader)

    assert sum(batch.num_rows for batch in batches) == rows
    assert max(batch.num_rows for batch in batches) > 1024


@pytest.mark.asyncio
async def test_execute_to_reader_preserves_empty_schema(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    data = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int64()),
            "text": pa.array(["a", "b"]),
        }
    )
    table = await db.create_table("test", data)

    query = table._inner.query()
    query.where("id < 0")
    reader = await query.execute_to_reader(None, None)
    result = pa.Table.from_batches(reader, schema=reader.schema)

    assert result.num_rows == 0
    assert result.schema == await table.query().where("id < 0").output_schema()


@pytest.mark.asyncio
async def test_execute_to_reader_propagates_timeout(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("test", data=[{"id": 1}, {"id": 2}])

    with pytest.raises(Exception, match="Query timeout"):
        await table._inner.query().execute_to_reader(None, timedelta(0))


async def _async_multi_modal_table(path, rows: int = 5000):
    db = await lancedb.connect_async(path)
    data = pa.table(
        {
            "id": pa.array(range(rows), type=pa.int64()),
            "text": pa.array([f"row {i}" for i in range(rows)], type=pa.utf8()),
            "vector": pa.array(
                [[float((i % 4) == j) for j in range(4)] for i in range(rows)],
                type=pa.list_(pa.float32(), 4),
            ),
        }
    )
    table = await db.create_table("multi_modal", data)
    await table.create_index("text", config=FTS(with_position=True))
    return table


class _CountingInnerProxy:
    def __init__(self, inner):
        self._inner = inner
        self.to_query_request_calls = 0
        self.output_schema_calls = 0
        self.execute_calls = 0
        self.batch_sizes: list[int] = []

    def to_query_request(self):
        self.to_query_request_calls += 1
        return self._inner.to_query_request()

    async def output_schema(self):
        self.output_schema_calls += 1
        return await self._inner.output_schema()

    async def execute(self, *args, **kwargs):
        self.execute_calls += 1
        return await self._inner.execute(*args, **kwargs)

    async def execute_to_reader(self, max_batch_length, timeout):
        reader = await self._inner.execute_to_reader(max_batch_length, timeout)
        batches = list(reader)
        self.batch_sizes.extend(batch.num_rows for batch in batches)
        return pa.RecordBatchReader.from_batches(reader.schema, batches)

    def __getattr__(self, name):
        return getattr(self._inner, name)


@pytest.mark.asyncio
async def test_async_non_blob_to_arrow_and_batches_skip_blob_overhead(
    tmp_path, monkeypatch
):
    table = await _async_multi_modal_table(tmp_path, rows=64)

    counts = {
        "output_schema": 0,
        "to_batches_prepared": 0,
        "execute_batches": 0,
        "execute_eager": 0,
        "schema": 0,
        "projection": 0,
    }

    orig_output_schema = AsyncQueryBase.output_schema
    orig_to_batches_prepared = AsyncQueryBase._to_batches_prepared
    orig_execute_batches = AsyncQueryBase._execute_batches
    orig_execute_eager = AsyncQueryBase._execute_eager
    orig_schema = AsyncTable.schema
    orig_projection = query_module._query_request_projection

    async def counted_output_schema(self):
        counts["output_schema"] += 1
        return await orig_output_schema(self)

    async def counted_to_batches_prepared(self, *args, **kwargs):
        counts["to_batches_prepared"] += 1
        return await orig_to_batches_prepared(self, *args, **kwargs)

    async def counted_execute_batches(self, *args, **kwargs):
        counts["execute_batches"] += 1
        return await orig_execute_batches(self, *args, **kwargs)

    async def counted_execute_eager(self, *args, **kwargs):
        counts["execute_eager"] += 1
        return await orig_execute_eager(self, *args, **kwargs)

    async def counted_schema(self):
        counts["schema"] += 1
        return await orig_schema(self)

    def counted_projection(req):
        counts["projection"] += 1
        return orig_projection(req)

    monkeypatch.setattr(AsyncQueryBase, "output_schema", counted_output_schema)
    monkeypatch.setattr(
        AsyncQueryBase, "_to_batches_prepared", counted_to_batches_prepared
    )
    monkeypatch.setattr(AsyncQueryBase, "_execute_batches", counted_execute_batches)
    monkeypatch.setattr(AsyncQueryBase, "_execute_eager", counted_execute_eager)
    monkeypatch.setattr(AsyncTable, "schema", counted_schema)
    monkeypatch.setattr(query_module, "_query_request_projection", counted_projection)

    async def make_queries():
        return [
            table.query().limit(5),
            table.vector_search([1.0, 0.0, 0.0, 0.0]).limit(5),
            (await table.search("row", query_type="fts")).limit(5),
            table.take_offsets([0, 1, 2]),
        ]

    for blob_mode in ("descriptions", "bytes"):
        for query in await make_queries():
            for key in counts:
                counts[key] = 0
            proxy = _CountingInnerProxy(query._inner)
            query._inner = proxy

            tbl = await query.to_arrow(blob_mode=blob_mode)
            assert tbl.num_rows > 0
            assert counts["output_schema"] == 0
            assert proxy.output_schema_calls == 0
            assert counts["to_batches_prepared"] == 0
            assert counts["execute_batches"] == 0
            assert proxy.execute_calls == 0
            assert counts["execute_eager"] == 1
            assert proxy.to_query_request_calls == 0
            assert counts["projection"] == 0
            assert counts["schema"] == 1

    for key in counts:
        counts[key] = 0
    batch_query = table.query().limit(5)
    proxy = _CountingInnerProxy(batch_query._inner)
    batch_query._inner = proxy
    reader = await batch_query.to_batches(blob_mode="descriptions")
    batches = await reader.read_all()
    assert sum(b.num_rows for b in batches) == 5
    assert counts["to_batches_prepared"] == 1
    assert counts["execute_batches"] == 1
    assert proxy.execute_calls == 1
    assert counts["schema"] == 1
    assert proxy.to_query_request_calls == 0
    assert counts["projection"] == 0


@pytest.mark.asyncio
async def test_async_to_pandas_uses_eager_collector_and_skips_output_schema(
    tmp_path, monkeypatch
):
    pytest.importorskip("pandas")
    table = await _async_multi_modal_table(tmp_path, rows=5000)

    counts = {
        "output_schema": 0,
        "to_batches_prepared": 0,
        "execute_batches": 0,
        "execute_eager": 0,
        "schema": 0,
        "projection": 0,
    }

    orig_output_schema = AsyncQueryBase.output_schema
    orig_to_batches_prepared = AsyncQueryBase._to_batches_prepared
    orig_execute_batches = AsyncQueryBase._execute_batches
    orig_execute_eager = AsyncQueryBase._execute_eager
    orig_schema = AsyncTable.schema
    orig_projection = query_module._query_request_projection

    async def counted_output_schema(self):
        counts["output_schema"] += 1
        return await orig_output_schema(self)

    async def counted_to_batches_prepared(self, *args, **kwargs):
        counts["to_batches_prepared"] += 1
        return await orig_to_batches_prepared(self, *args, **kwargs)

    async def counted_execute_batches(self, *args, **kwargs):
        counts["execute_batches"] += 1
        return await orig_execute_batches(self, *args, **kwargs)

    async def counted_execute_eager(self, *args, **kwargs):
        counts["execute_eager"] += 1
        return await orig_execute_eager(self, *args, **kwargs)

    async def counted_schema(self):
        counts["schema"] += 1
        return await orig_schema(self)

    def counted_projection(req):
        counts["projection"] += 1
        return orig_projection(req)

    monkeypatch.setattr(AsyncQueryBase, "output_schema", counted_output_schema)
    monkeypatch.setattr(
        AsyncQueryBase, "_to_batches_prepared", counted_to_batches_prepared
    )
    monkeypatch.setattr(AsyncQueryBase, "_execute_batches", counted_execute_batches)
    monkeypatch.setattr(AsyncQueryBase, "_execute_eager", counted_execute_eager)
    monkeypatch.setattr(AsyncTable, "schema", counted_schema)
    monkeypatch.setattr(query_module, "_query_request_projection", counted_projection)

    for blob_mode in ("lazy", "descriptions", "bytes"):
        for key in counts:
            counts[key] = 0
        scan_query = table.query()
        proxy = _CountingInnerProxy(scan_query._inner)
        scan_query._inner = proxy

        df = await scan_query.to_pandas(blob_mode=blob_mode)
        assert len(df) == 5000
        assert counts["output_schema"] == 0
        assert proxy.output_schema_calls == 0
        assert counts["to_batches_prepared"] == 0
        assert counts["execute_batches"] == 0
        assert proxy.execute_calls == 0
        assert counts["execute_eager"] == 1
        assert max(proxy.batch_sizes) > 1024
        assert proxy.to_query_request_calls == 0
        assert counts["projection"] == 0
        assert counts["schema"] == 1

    queries = [
        table.vector_search([1.0, 0.0, 0.0, 0.0]).limit(5),
        (await table.search("row", query_type="fts")).limit(5),
        table.take_offsets([0, 1, 2]),
    ]
    for query in queries:
        for key in counts:
            counts[key] = 0
        proxy = _CountingInnerProxy(query._inner)
        query._inner = proxy

        df = await query.to_pandas()
        assert len(df) > 0
        assert counts["output_schema"] == 0
        assert proxy.output_schema_calls == 0
        assert counts["to_batches_prepared"] == 0
        assert counts["execute_batches"] == 0
        assert proxy.execute_calls == 0
        assert counts["execute_eager"] == 1
        assert proxy.to_query_request_calls == 0
        assert counts["projection"] == 0
        assert counts["schema"] == 1


@pytest.mark.asyncio
async def test_sync_take_and_async_hybrid_to_pandas_fast_paths(tmp_path, monkeypatch):
    pytest.importorskip("pandas")

    counts = {
        "output_schema": 0,
        "to_batches_prepared": 0,
        "execute_batches": 0,
        "schema": 0,
        "projection": 0,
    }
    orig_output_schema = AsyncQueryBase.output_schema
    orig_to_batches_prepared = AsyncQueryBase._to_batches_prepared
    orig_execute_batches = AsyncQueryBase._execute_batches
    orig_schema = AsyncTable.schema
    orig_projection = query_module._query_request_projection

    async def counted_output_schema(self):
        counts["output_schema"] += 1
        return await orig_output_schema(self)

    async def counted_to_batches_prepared(self, *args, **kwargs):
        counts["to_batches_prepared"] += 1
        return await orig_to_batches_prepared(self, *args, **kwargs)

    async def counted_execute_batches(self, *args, **kwargs):
        counts["execute_batches"] += 1
        return await orig_execute_batches(self, *args, **kwargs)

    async def counted_schema(self):
        counts["schema"] += 1
        return await orig_schema(self)

    def counted_projection(req):
        counts["projection"] += 1
        return orig_projection(req)

    monkeypatch.setattr(AsyncQueryBase, "output_schema", counted_output_schema)
    monkeypatch.setattr(
        AsyncQueryBase, "_to_batches_prepared", counted_to_batches_prepared
    )
    monkeypatch.setattr(AsyncQueryBase, "_execute_batches", counted_execute_batches)
    monkeypatch.setattr(AsyncTable, "schema", counted_schema)
    monkeypatch.setattr(query_module, "_query_request_projection", counted_projection)

    sync_db = lancedb.connect(tmp_path / "sync_take")
    sync_table = sync_db.create_table(
        "take_tbl",
        pa.table({"id": pa.array([10, 20, 30], type=pa.int64())}),
    )
    take_query = sync_table.take_offsets([0, 1])
    proxy = _CountingInnerProxy(take_query._inner._inner)
    take_query._inner._inner = proxy

    for key in counts:
        counts[key] = 0
    take_df = take_query.to_pandas()
    assert sorted(take_df["id"].tolist()) == [10, 20]
    assert counts["output_schema"] == 0
    assert proxy.output_schema_calls == 0
    assert counts["to_batches_prepared"] == 0
    assert counts["execute_batches"] == 0
    assert proxy.execute_calls == 0
    assert proxy.to_query_request_calls == 0
    assert counts["projection"] == 0
    assert counts["schema"] == 1

    async_table = await _async_multi_modal_table(tmp_path / "async_hybrid", rows=16)
    hybrid_query = (
        async_table.vector_search([1.0, 0.0, 0.0, 0.0]).nearest_to_text("row").limit(5)
    )
    for key in counts:
        counts[key] = 0
    hybrid_df = await hybrid_query.to_pandas()
    assert len(hybrid_df) == 5
    assert counts["to_batches_prepared"] == 0
    assert counts["execute_batches"] == 0
    assert counts["schema"] == 1
