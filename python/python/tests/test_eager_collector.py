# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from datetime import timedelta
from typing import Optional

import pyarrow as pa
import pytest

import lancedb
from lancedb import query as query_module
from lancedb.expr import col, lit
from lancedb.index import FTS
from lancedb.query import (
    AsyncQueryBase,
    BooleanQuery,
    MatchQuery,
    Occur,
    PhraseQuery,
)
from lancedb.rerankers import RRFReranker, Reranker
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

    with pytest.raises(TimeoutError, match="Query timeout"):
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
    def __init__(
        self,
        inner,
        *,
        totals: Optional[dict[str, int]] = None,
        wrap_children: bool = False,
    ):
        self._inner = inner
        self._wrap_children = wrap_children
        self.totals = (
            totals
            if totals is not None
            else {
                "to_query_request": 0,
                "projection": 0,
                "output_schema": 0,
                "execute": 0,
            }
        )
        self.batch_sizes: list[int] = []

    @property
    def to_query_request_calls(self) -> int:
        return self.totals["to_query_request"]

    @property
    def projection_calls(self) -> int:
        return self.totals["projection"]

    @property
    def output_schema_calls(self) -> int:
        return self.totals["output_schema"]

    @property
    def execute_calls(self) -> int:
        return self.totals["execute"]

    def to_query_request(self):
        self.totals["to_query_request"] += 1
        return self._inner.to_query_request()

    async def execute(self, *args, **kwargs):
        self.totals["execute"] += 1
        return await self._inner.execute(*args, **kwargs)

    def _on_query_snapshot(self, snapshot):
        proxy = _CountingInnerProxy(
            self._inner._on_query_snapshot(snapshot),
            totals=self.totals,
            wrap_children=self._wrap_children,
        )
        proxy.batch_sizes = self.batch_sizes
        return proxy

    async def execute_to_reader(self, max_batch_length, timeout):
        reader = await self._inner.execute_to_reader(max_batch_length, timeout)
        batches = list(reader)
        self.batch_sizes.extend(batch.num_rows for batch in batches)
        return pa.RecordBatchReader.from_batches(reader.schema, batches)

    def __getattr__(self, name):
        attr = getattr(self._inner, name)
        if name == "_projection":

            def wrapped_projection():
                self.totals["projection"] += 1
                return attr()

            return wrapped_projection
        if name == "output_schema":

            async def wrapped_output_schema():
                self.totals["output_schema"] += 1
                return await attr()

            return wrapped_output_schema
        if self._wrap_children and name in ("to_fts_query", "to_vector_query"):

            def wrapped_child(*args, **kwargs):
                return _CountingInnerProxy(
                    attr(*args, **kwargs),
                    totals=self.totals,
                    wrap_children=True,
                )

            return wrapped_child
        return attr


@pytest.mark.asyncio
async def test_pin_hybrid_snapshot_through_counting_proxy(monkeypatch):
    """Pinning unwraps proxies for the native call, then rewraps them.

    The native pin requires concrete query objects; the counting
    proxy must survive pinning so its ``to_query_request`` observation
    of the legs stays active instead of being discarded.
    """

    class NativeLeg:
        def __init__(self, name):
            self.name = name

        def to_query_request(self):
            return f"request:{self.name}"

    async def concrete_only_pin(fts, vector):
        assert isinstance(fts, NativeLeg), f"fts not unwrapped: {fts!r}"
        assert isinstance(vector, NativeLeg), f"vector not unwrapped: {vector!r}"
        return NativeLeg(f"{fts.name}:pinned"), NativeLeg(f"{vector.name}:pinned")

    monkeypatch.setattr(query_module, "_pin_hybrid_snapshot", concrete_only_pin)

    fts_proxy = _CountingInnerProxy(NativeLeg("fts"), wrap_children=True)
    vector_proxy = _CountingInnerProxy(
        NativeLeg("vector"), totals=fts_proxy.totals, wrap_children=True
    )

    (
        pinned_fts,
        pinned_vector,
    ) = await query_module._pin_hybrid_snapshot_through_wrappers(
        fts_proxy, vector_proxy
    )

    assert pinned_fts is fts_proxy
    assert pinned_vector is vector_proxy
    assert fts_proxy._inner.name == "fts:pinned"
    assert vector_proxy._inner.name == "vector:pinned"
    # The proxy still observes the legs: counting stays live, and
    # pinning itself made no to_query_request calls.
    assert fts_proxy.totals["to_query_request"] == 0
    assert pinned_fts.to_query_request() == "request:fts:pinned"
    assert fts_proxy.totals["to_query_request"] == 1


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
    orig_projection = query_module._inner_query_projection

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
    monkeypatch.setattr(query_module, "_inner_query_projection", counted_projection)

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
    orig_projection = query_module._inner_query_projection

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
    monkeypatch.setattr(query_module, "_inner_query_projection", counted_projection)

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
    orig_projection = query_module._inner_query_projection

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
    monkeypatch.setattr(query_module, "_inner_query_projection", counted_projection)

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
    hybrid_proxy = _CountingInnerProxy(hybrid_query._inner, wrap_children=True)
    hybrid_query._inner = hybrid_proxy

    for key in counts:
        counts[key] = 0
    hybrid_df = await hybrid_query.to_pandas()
    assert len(hybrid_df) == 5
    assert counts["to_batches_prepared"] == 0
    assert counts["execute_batches"] == 0
    assert counts["schema"] == 1
    assert counts["projection"] == 0
    assert hybrid_proxy.totals["to_query_request"] == 0
    assert hybrid_proxy.totals["projection"] == 0

    hybrid_arrow = await hybrid_query.to_arrow()
    assert hybrid_arrow.num_rows == 5
    assert await hybrid_query.explain_plan()
    assert await hybrid_query.analyze_plan()
    assert hybrid_proxy.totals["to_query_request"] == 0
    assert hybrid_proxy.totals["projection"] == 0


class _RecordingFtsReranker(Reranker):
    def __init__(self):
        super().__init__(return_score="relevance")
        self.queries: list[str] = []

    def rerank_hybrid(self, query, vector_results, fts_results):
        raise AssertionError("FTS query must not call rerank_hybrid")

    def rerank_fts(self, query: str, fts_results: pa.Table):
        self.queries.append(query)
        return fts_results.append_column(
            "_relevance_score",
            pa.array([1.0] * len(fts_results), type=pa.float32()),
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("build_order", ["vec_then_fts", "fts_then_vec"])
@pytest.mark.parametrize(
    "fts_input",
    [
        "row",
        MatchQuery("row", "text"),
        BooleanQuery(
            [
                (Occur.MUST, MatchQuery("row", "text")),
                (Occur.SHOULD, PhraseQuery("row 0", "text")),
                (Occur.MUST_NOT, MatchQuery("missing", "text")),
            ]
        ),
    ],
    ids=["str", "match", "boolean"],
)
async def test_async_hybrid_avoids_to_query_request_across_orders_and_fts_queries(
    tmp_path, build_order, fts_input
):
    table = await _async_multi_modal_table(tmp_path, rows=16)
    if build_order == "vec_then_fts":
        query = (
            table.vector_search([1.0, 0.0, 0.0, 0.0])
            .nearest_to_text(fts_input)
            .limit(4)
            .offset(1)
        )
        zero_query = (
            table.vector_search([1.0, 0.0, 0.0, 0.0])
            .nearest_to_text(fts_input)
            .limit(0)
        )
    else:
        query = (
            table.query()
            .nearest_to_text(fts_input)
            .nearest_to([1.0, 0.0, 0.0, 0.0])
            .limit(4)
            .offset(1)
        )
        zero_query = (
            table.query()
            .nearest_to_text(fts_input)
            .nearest_to([1.0, 0.0, 0.0, 0.0])
            .limit(0)
        )

    proxy = _CountingInnerProxy(query._inner, wrap_children=True)
    query._inner = proxy
    result = await query.to_arrow()
    assert result.num_rows == 4
    assert await query.explain_plan()
    assert await query.analyze_plan()
    assert proxy.totals["to_query_request"] == 0
    assert proxy.totals["projection"] == 0

    zero_proxy = _CountingInnerProxy(zero_query._inner, wrap_children=True)
    zero_query._inner = zero_proxy
    with pytest.raises(ValueError, match="k must be positive"):
        await zero_query.to_arrow()
    with pytest.raises(ValueError, match="k must be positive"):
        await zero_query.analyze_plan()
    assert zero_proxy.totals["to_query_request"] == 0


@pytest.mark.asyncio
async def test_async_hybrid_sql_subquery_filter_avoids_to_query_request(
    tmp_path, monkeypatch
):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table(
        "items",
        pa.table(
            {
                "id": pa.array([1, 2, 3, 4], type=pa.int64()),
                "text": pa.array(
                    ["row one", "row two", "row three", "row four"], type=pa.utf8()
                ),
                "vector": pa.array(
                    [
                        [1.0, 0.0, 0.0, 0.0],
                        [0.9, 0.1, 0.0, 0.0],
                        [0.0, 1.0, 0.0, 0.0],
                        [0.0, 0.0, 1.0, 0.0],
                    ],
                    type=pa.list_(pa.float32(), 4),
                ),
            }
        ),
    )
    await table.create_index("text", config=FTS(with_position=True))
    await db.create_table(
        "allowed", pa.table({"id": pa.array([2, 3], type=pa.int64())})
    )

    orig_share = query_module._share_hybrid_subquery_filter
    shared_calls = 0

    async def wrapped_share(fts_inner, vec_inner):
        nonlocal shared_calls
        shared_calls += 1
        totals = (
            fts_inner.totals if isinstance(fts_inner, _CountingInnerProxy) else None
        )
        raw_fts = (
            fts_inner._inner
            if isinstance(fts_inner, _CountingInnerProxy)
            else fts_inner
        )
        raw_vec = (
            vec_inner._inner
            if isinstance(vec_inner, _CountingInnerProxy)
            else vec_inner
        )
        new_fts, new_vec = await orig_share(raw_fts, raw_vec)
        if totals is not None:
            return (
                _CountingInnerProxy(new_fts, totals=totals, wrap_children=True),
                _CountingInnerProxy(new_vec, totals=totals, wrap_children=True),
            )
        return new_fts, new_vec

    monkeypatch.setattr(query_module, "_share_hybrid_subquery_filter", wrapped_share)

    query = (
        table.vector_search([1.0, 0.0, 0.0, 0.0])
        .nearest_to_text("row")
        .where("id IN (SELECT id FROM allowed)")
        .limit(4)
    )
    proxy = _CountingInnerProxy(query._inner, wrap_children=True)
    query._inner = proxy

    result = await query.to_arrow()
    assert shared_calls == 1
    assert set(result["id"].to_pylist()) == {2, 3}
    assert proxy.totals["to_query_request"] == 0
    assert proxy.totals["projection"] == 0


@pytest.mark.asyncio
async def test_async_vector_rrf_avoids_to_query_request(tmp_path):
    table = await _async_multi_modal_table(tmp_path / "fsl", rows=8)

    single_query = (
        table.vector_search([1.0, 0.0, 0.0, 0.0])
        .rerank(RRFReranker(), query_string="query")
        .limit(3)
    )
    single_proxy = _CountingInnerProxy(single_query._inner)
    single_query._inner = single_proxy
    single_res = await single_query.to_arrow()
    assert single_res.num_rows == 3
    assert "_relevance_score" in single_res.column_names
    assert single_proxy.to_query_request_calls == 0

    bad_multi_query = (
        table.vector_search([[1.0, 0.0, 0.0, 0.0], [0.0, 1.0, 0.0, 0.0]])
        .rerank(RRFReranker(), query_string="query")
        .limit(3)
    )
    bad_proxy = _CountingInnerProxy(bad_multi_query._inner)
    bad_multi_query._inner = bad_proxy
    with pytest.raises(NotImplementedError):
        await bad_multi_query.to_arrow()
    assert bad_proxy.to_query_request_calls == 0

    colbert_db = await lancedb.connect_async(tmp_path / "colbert")
    tokens = pa.FixedSizeListArray.from_arrays(
        pa.array([1.0, 0.0, 0.0, 1.0, 0.5, 0.5, 0.0, 1.0], type=pa.float32()), 2
    )
    colbert_table = await colbert_db.create_table(
        "docs",
        pa.table(
            {
                "id": pa.array([1, 2], type=pa.int64()),
                "vector": pa.ListArray.from_arrays([0, 2, 4], tokens),
            }
        ),
    )
    colbert_query = (
        colbert_table.query()
        .nearest_to([[1.0, 0.0], [0.0, 1.0]])
        .column("vector")
        .distance_type("cosine")
        .rerank(RRFReranker(), query_string="query")
        .limit(2)
    )
    colbert_proxy = _CountingInnerProxy(colbert_query._inner)
    colbert_query._inner = colbert_proxy
    colbert_res = await colbert_query.to_arrow()
    assert colbert_res.num_rows == 2
    assert "_relevance_score" in colbert_res.column_names
    assert colbert_proxy.to_query_request_calls == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("fts_input", "expected_text"),
    [
        ("row", "row"),
        (MatchQuery("row", "text"), "row"),
        (PhraseQuery("row 0", "text"), '"row 0"'),
        (
            BooleanQuery(
                [
                    (Occur.SHOULD, PhraseQuery("row 0", "text")),
                    (Occur.MUST, MatchQuery("row", "text")),
                    (Occur.MUST_NOT, MatchQuery("missing", "text")),
                ]
            ),
            'row "row 0"',
        ),
    ],
    ids=["str", "match", "phrase", "boolean"],
)
async def test_async_fts_rerank_avoids_to_query_request(
    tmp_path, fts_input, expected_text
):
    table = await _async_multi_modal_table(tmp_path, rows=8)

    recorder = _RecordingFtsReranker()
    query = table.query().nearest_to_text(fts_input).rerank(recorder).limit(4)
    proxy = _CountingInnerProxy(query._inner)
    query._inner = proxy
    res = await query.to_arrow()
    assert res.num_rows > 0
    assert recorder.queries == [expected_text]
    assert proxy.to_query_request_calls == 0

    rrf_query = table.query().nearest_to_text(fts_input).rerank(RRFReranker()).limit(4)
    rrf_proxy = _CountingInnerProxy(rrf_query._inner)
    rrf_query._inner = rrf_proxy
    rrf_res = await rrf_query.to_arrow()
    assert rrf_res.num_rows > 0
    assert "_relevance_score" in rrf_res.column_names
    assert rrf_proxy.to_query_request_calls == 0


@pytest.mark.asyncio
async def test_rust_query_metadata_getter_parity(tmp_path):
    table = await _async_multi_modal_table(tmp_path, rows=4)

    def make_queries():
        return [
            ("query", table.query(), True),
            ("take", table.take_offsets([0, 1]), False),
            ("fts", table.query().nearest_to_text("row"), True),
            ("vector", table.vector_search([1.0, 0.0, 0.0, 0.0]), True),
            (
                "hybrid",
                table.vector_search([1.0, 0.0, 0.0, 0.0]).nearest_to_text("row"),
                True,
            ),
        ]

    projections = [
        ("all", None, False),
        ("columns", ["id", "text"], False),
        ("dynamic", {"id": "id", "label": "text"}, False),
        ("expr_alias", {"id_alias": col("id"), "txt": col("text")}, True),
        ("expr_calc", {"id_plus_one": col("id") + lit(1)}, True),
    ]

    for _, selection, needs_expr in projections:
        for _, query, supports_expr in make_queries():
            if needs_expr and not supports_expr:
                continue
            if selection is not None:
                query = query.select(selection)
            expected = query_module._query_request_projection(
                query._inner.to_query_request()
            )
            assert query._inner._projection() == expected

    filter_cases = [
        None,
        "id > 1",
        "id IN (SELECT id FROM other)",
        col("id") > lit(1),
    ]
    for flt in filter_cases:
        fts_query = table.query().nearest_to_text("row")
        if flt is not None:
            fts_query = fts_query.where(flt)
        req = fts_query._inner.to_query_request()
        expected_subquery = isinstance(
            req.filter, str
        ) and query_module._uses_sql_subquery_filter(req.filter)
        assert fts_query._inner._has_sql_subquery_filter() == expected_subquery
