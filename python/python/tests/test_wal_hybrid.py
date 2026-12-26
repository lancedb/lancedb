# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""WAL-PK-FUSION: delete this file with `lancedb/_wal_hybrid.py`."""

from unittest import mock

import lancedb
import pyarrow as pa
import pytest
from lancedb._wal_hybrid import (
    _PK_MARKER,
    _PK_POSITION_MARKER,
    WAL_ROW_ID_UNSUPPORTED,
    PkFusion,
    _pk_columns,
    with_pk_fallback,
)
from lancedb.expr import col
from lancedb.index import FTS, IvfFlat
from lancedb.query import AsyncQueryBase, LanceHybridQueryBuilder, LanceQueryBuilder
from lancedb.rerankers import RRFReranker
from lancedb.table import AsyncTable
from test_eager_collector import _CountingInnerProxy


def _wal_table(schema: pa.Schema) -> mock.Mock:
    """An RTE-backed table a previous query has already been refused
    `_rowid` on, so the fusion goes straight to the primary key."""
    table = mock.Mock()
    table._hybrid_pk_fusion_learned.return_value = True
    table.schema = schema
    return table


_PK_SCHEMA = pa.schema(
    [
        pa.field(
            "id",
            pa.string(),
            metadata={b"lance-schema:unenforced-primary-key:position": b"1"},
        ),
        pa.field("text", pa.string()),
    ]
)


def _wal_hybrid(**select):
    builder = (
        LanceHybridQueryBuilder(_wal_table(_PK_SCHEMA)).vector([0.1, 0.2]).text("puppy")
    )
    if "columns" in select:
        builder = builder.select(select["columns"])
    return builder


def test_wal_hybrid_projects_the_key_instead_of_asking_for_row_ids():
    builder = _wal_hybrid(columns=["text"])
    builder._create_query_builders()

    assert builder._pk_fusion.pk_columns == ["id"]
    assert builder._pk_fusion.injected == ["id"]
    for leg in (builder._vector_query, builder._fts_query):
        assert leg._columns == ["text", "id"]
        # An RTE table rejects with_row_id before it plans.
        assert leg._with_row_id is not True


def test_wal_hybrid_selecting_the_key_injects_nothing():
    builder = _wal_hybrid(columns=["text", "id"])
    builder._create_query_builders()
    assert builder._pk_fusion.injected == []


def test_wal_hybrid_without_a_projection_leaves_it_alone():
    builder = _wal_hybrid()
    builder._create_query_builders()
    # Select-all already returns the key.
    assert builder._pk_fusion.injected == []
    assert builder._vector_query._columns is None


def test_base_table_hybrid_still_joins_on_row_ids():
    table = mock.Mock()
    table._hybrid_pk_fusion_learned.return_value = False
    builder = LanceHybridQueryBuilder(table).vector([0.1, 0.2]).text("puppy")
    builder._create_query_builders()

    # `to_arrow` is what turns row ids on for this path; all that matters here
    # is that no key was resolved and no projection was touched.
    assert builder._pk_fusion is None
    assert builder._vector_query._columns is None


def test_wal_hybrid_with_use_rte_false_joins_on_row_ids():
    builder = _wal_hybrid().use_rte(False)
    builder._create_query_builders()
    assert builder._pk_fusion is None


def test_wal_hybrid_refuses_an_explicit_with_row_id():
    builder = _wal_hybrid().with_row_id(True)
    with pytest.raises(NotImplementedError, match="use_rte"):
        builder._create_query_builders()


def test_wal_hybrid_return_score_all_is_not_refused():
    """`return_score="all"` turns row ids on for the reranker, not the caller."""
    builder = _wal_hybrid().rerank(RRFReranker(return_score="all"))
    builder._create_query_builders()
    assert builder._pk_fusion.pk_columns == ["id"]


def test_wal_hybrid_fuses_on_the_key_and_drops_it_again():
    builder = _wal_hybrid(columns=["text"])
    builder._create_query_builders()

    vector_results = pa.table(
        {"text": ["a", "b"], "id": ["a", "b"], "_distance": [0.1, 0.2]}
    )
    fts_results = pa.table({"text": ["b", "c"], "id": ["b", "c"], "_score": [1.0, 2.0]})
    vector_results, fts_results = builder._pk_fusion.stamp(vector_results, fts_results)

    combined = LanceHybridQueryBuilder._combine_hybrid_results(
        fts_results=fts_results,
        vector_results=vector_results,
        norm="score",
        fts_query="puppy",
        reranker=RRFReranker(),
        limit=10,
        with_row_ids=True,
    )
    results = builder._finish_hybrid_results(
        combined, blob_mode="lazy", blob_sources={}, schema=None
    )

    assert "_rowid" not in results.column_names, "the surrogate is internal"
    assert "id" not in results.column_names, "the caller selected only `text`"
    assert sorted(results.column("text").to_pylist()) == ["a", "b", "c"]


@pytest.mark.parametrize(
    "row_id_first", [True, False], ids=["row_id_first", "rerank_first"]
)
def test_wal_hybrid_refuses_row_id_even_with_return_score_all(row_id_first: bool):
    """`return_score="all"` sets the same flag the caller's request does, so
    asking for both must still be refused — in either call order."""
    builder = _wal_hybrid()
    reranker = RRFReranker(return_score="all")
    if row_id_first:
        builder = builder.with_row_id(True).rerank(reranker)
    else:
        builder = builder.rerank(reranker).with_row_id(True)

    with pytest.raises(NotImplementedError, match="use_rte"):
        builder._create_query_builders()


def test_wal_hybrid_refuses_a_blob_projection_with_return_score_all():
    """A projected blob needs a real row id to fetch through, which the
    reranker turning `_with_row_id` on does not provide."""
    schema = pa.schema(
        [
            pa.field(
                "id",
                pa.string(),
                metadata={b"lance-schema:unenforced-primary-key:position": b"1"},
            ),
            pa.field("text", pa.string()),
            lancedb.blob("blob"),
        ]
    )
    builder = (
        LanceHybridQueryBuilder(_wal_table(schema))
        .vector([0.1, 0.2])
        .text("puppy")
        .select(["blob"])
        .rerank(RRFReranker(return_score="all"))
    )

    with pytest.raises(NotImplementedError, match="blob"):
        builder._create_query_builders()


_REFUSAL = RuntimeError(
    "Bad request: the MemWAL LSM scanner does not support with_row_id"
)


def test_fallback_retries_on_the_key_and_remembers_it():
    table = mock.Mock()
    attempts = []

    def run(force_pk_fusion):
        attempts.append(force_pk_fusion)
        if not force_pk_fusion:
            raise _REFUSAL
        return "fused"

    result = with_pk_fallback(
        run, table, fused=lambda: False, caller_requested_row_id=False
    )

    assert result == "fused"
    assert attempts == [False, True]
    table._note_hybrid_pk_fusion.assert_called_once()


def test_fallback_explains_the_refusal_to_a_caller_who_asked_for_row_ids():
    def run(force_pk_fusion):
        assert not force_pk_fusion
        raise _REFUSAL

    with pytest.raises(NotImplementedError, match="use_rte") as info:
        with_pk_fallback(
            run, mock.Mock(), fused=lambda: False, caller_requested_row_id=True
        )
    assert str(info.value) == WAL_ROW_ID_UNSUPPORTED


@pytest.mark.parametrize(
    "error, fused",
    [(ValueError("unrelated"), False), (_REFUSAL, True)],
    ids=["other_error", "already_fused"],
)
def test_fallback_reraises_what_it_cannot_retry(error, fused):
    def run(force_pk_fusion):
        assert not force_pk_fusion
        raise error

    table = mock.Mock()
    with pytest.raises(type(error)) as info:
        with_pk_fallback(run, table, fused=lambda: fused, caller_requested_row_id=False)
    assert info.value is error
    table._note_hybrid_pk_fusion.assert_not_called()


def test_wal_hybrid_without_primary_key_refuses_to_fuse():
    rows = pa.table({"text": ["alpha"]})
    fusion = PkFusion.for_query(rows.schema, None, caller_requested_row_id=False)

    with pytest.raises(ValueError, match="needs an unenforced primary key"):
        fusion.stamp(rows, rows)


def _pk_hybrid_data() -> pa.Table:
    return pa.table(
        {
            "id": pa.array(["a", "b", "c"], type=pa.string()),
            "text": pa.array(["alpha beta", "alpha gamma", "delta epsilon"]),
            "vector": pa.array(
                [[1.0, 0.0], [0.5, 0.5], [0.0, 1.0]],
                type=pa.list_(pa.float32(), 2),
            ),
        },
        schema=pa.schema(
            [
                pa.field(
                    "id",
                    pa.string(),
                    nullable=False,
                    metadata={b"lance-schema:unenforced-primary-key:position": b"1"},
                ),
                pa.field("text", pa.string()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
            ]
        ),
    )


def _install_learned_hooks(monkeypatch, table):
    learned = [False]
    monkeypatch.setattr(table, "_hybrid_pk_fusion_learned", lambda: learned[0])
    monkeypatch.setattr(
        table, "_note_hybrid_pk_fusion", lambda: learned.__setitem__(0, True)
    )
    return learned


def test_sync_wal_hybrid_batches_omit_internal_ids(tmp_path, monkeypatch):
    table = lancedb.connect(tmp_path).create_table("wal", _pk_hybrid_data())
    table.create_index("text", config=FTS())
    learned = _install_learned_hooks(monkeypatch, table)
    execute_arrow = LanceQueryBuilder._execute_arrow_prepared

    def refuse_row_id(self, query, *args, **kwargs):
        if query.with_row_id:
            raise _REFUSAL
        return execute_arrow(self, query, *args, **kwargs)

    monkeypatch.setattr(LanceQueryBuilder, "_execute_arrow_prepared", refuse_row_id)
    query = (
        table.search(query_type="hybrid", vector_column_name="vector")
        .vector([1.0, 0.0])
        .text("alpha")
        .select(["text"])
        .limit(2)
    )

    reader = query.to_batches(1)

    assert learned[0]
    assert reader.schema.names == ["text", "_relevance_score"]
    assert reader.read_all().equals(query.to_arrow())


def test_sync_native_wal_hybrid_uses_eager_path_unless_bypassed(tmp_path, monkeypatch):
    table = lancedb.connect(tmp_path).create_table("native_wal", _pk_hybrid_data())
    table.create_index("text", config=FTS())
    table.enable_rte(lancedb.RTEWriteSpec.unsharded())
    query = (
        table.search(query_type="hybrid")
        .vector([1.0, 0.0])
        .text("alpha")
        .select(["text"])
        .limit(2)
    )

    handles = []
    execute_arrow = LanceQueryBuilder._execute_arrow_prepared

    def record_handle(builder, *args, **kwargs):
        handles.append(builder._table)
        return execute_arrow(builder, *args, **kwargs)

    monkeypatch.setattr(LanceQueryBuilder, "_execute_arrow_prepared", record_handle)
    with mock.patch.object(type(table), "take_row_ids") as take:
        with pytest.raises(NotImplementedError, match="fresh tier"):
            query.with_row_id(True).to_arrow()
    assert handles and all(handle is table for handle in handles)
    take.assert_not_called()

    take_row_ids = type(table).take_row_ids
    with mock.patch.object(type(table), "take_row_ids", autospec=True) as take:
        take.side_effect = take_row_ids
        result = query.use_rte(False).to_arrow()
    assert take.call_args.args[0] is not table
    assert result.num_rows > 0
    assert result["_rowid"].to_pylist() == take.call_args.args[1]


def _native_rte_hybrid_table(path):
    table = lancedb.connect(path).create_table("native_wal", _pk_hybrid_data())
    table.create_index("text", config=FTS(with_position=True), name="text_idx")
    table.create_index("vector", config=IvfFlat(num_partitions=1), name="vector_idx")
    table.enable_rte(
        lancedb.RTEWriteSpec.unsharded().with_maintained_indexes(
            ["text_idx", "vector_idx"]
        )
    )
    return table


def _native_rte_hybrid_fresh_data():
    # Write into the fresh tier, not the base table, so bypassing the RTE
    # can't accidentally satisfy the hybrid query.
    return pa.table(
        {"id": ["d"], "text": ["alpha delta"], "vector": [[0.75, 0.25]]},
        schema=_pk_hybrid_data().schema,
    )


def _native_rte_hybrid_upsert(table):
    return (
        table.merge_insert([]).when_matched_update_all().when_not_matched_insert_all()
    )


@pytest.mark.parametrize("use_rte", [None, True])
def test_sync_native_wal_hybrid_retries_without_learned_hint(tmp_path, use_rte):
    table = _native_rte_hybrid_table(tmp_path)
    _native_rte_hybrid_upsert(table).execute(_native_rte_hybrid_fresh_data())

    def query():
        return (
            table.search(query_type="hybrid", fts_columns=["text"])
            .vector([1.0, 0.0])
            .text("alpha")
            .select(["text"])
            .limit(4)
        )

    hybrid = query()
    if use_rte is not None:
        hybrid.use_rte(use_rte)
    result = hybrid.to_arrow()
    assert set(result.column_names) == {"text", "_relevance_score"}
    assert set(result["text"].to_pylist()) == {
        "alpha beta",
        "alpha gamma",
        "delta epsilon",
        "alpha delta",
    }
    assert result.num_rows == 4
    assert hybrid.to_batches(1).read_all().equals(result)

    base = query().use_rte(False).with_row_id(True).to_arrow()
    assert "_rowid" in base.column_names
    assert "alpha delta" not in base["text"].to_pylist()
    with pytest.raises(NotImplementedError, match="fresh tier"):
        hybrid.with_row_id(True).to_arrow()


@pytest.mark.asyncio
@pytest.mark.parametrize("use_rte", [None, True])
async def test_async_native_wal_hybrid_retries_without_learned_hint(tmp_path, use_rte):
    table = _native_rte_hybrid_table(tmp_path)
    db = await lancedb.connect_async(tmp_path)
    async_table = await db.open_table(table.name)
    await _native_rte_hybrid_upsert(async_table).execute(
        _native_rte_hybrid_fresh_data()
    )

    def query():
        return (
            async_table.vector_search([1.0, 0.0])
            .nearest_to_text("alpha", columns=["text"])
            .select(["text"])
            .limit(4)
        )

    hybrid = query()
    if use_rte is not None:
        hybrid.use_rte(use_rte)
    result = await hybrid.to_arrow()
    assert set(result.column_names) == {"text", "_relevance_score"}
    assert set(result["text"].to_pylist()) == {
        "alpha beta",
        "alpha gamma",
        "delta epsilon",
        "alpha delta",
    }
    assert result.num_rows == 4
    reader = await hybrid.to_batches(max_batch_length=1)
    assert pa.Table.from_batches(await reader.read_all(), schema=reader.schema).equals(
        result
    )

    base = await query().use_rte(False).with_row_id().to_arrow()
    assert "_rowid" in base.column_names
    assert "alpha delta" not in base["text"].to_pylist()
    with pytest.raises(NotImplementedError, match="fresh tier"):
        await hybrid.with_row_id().to_arrow()


@pytest.mark.asyncio
async def test_native_wal_hybrid_keeps_a_key_selected_in_backticks(tmp_path):
    table = _native_rte_hybrid_table(tmp_path)
    async_table = await (await lancedb.connect_async(tmp_path)).open_table(table.name)
    for columns, names in [(["`id`", "text"], ["id", "text"]), (["text"], ["text"])]:
        vector = table.search([1.0, 0.0]).select(columns).to_arrow()
        assert vector.column_names == [*names, "_distance"]
        hybrid = table.search(query_type="hybrid", fts_columns=["text"])
        hybrid = hybrid.vector([1.0, 0.0]).text("alpha").select(columns)
        async_hybrid = async_table.vector_search([1.0, 0.0])
        async_hybrid = async_hybrid.nearest_to_text("alpha", columns=["text"])
        async_result = await async_hybrid.select(columns).to_arrow()
        for result in [hybrid.to_arrow(), async_result]:
            assert result.column_names == [*names, "_relevance_score"]
            expected = vector.select(names).sort_by("text")
            assert result.select(names).sort_by("text").equals(expected)


def test_wal_hybrid_drops_the_injected_key_next_to_a_quoted_one():
    """A server can return "`id`" under that name, as a base table does."""
    fusion = PkFusion(["id"])
    assert fusion.inject(["`id`", "text"]) == ["`id`", "text", "id"]
    leg = pa.table({"`id`": ["a"], "text": ["x"], "id": ["a"]})
    results, _ = fusion.stamp(leg, leg)
    assert fusion.strip(results).column_names == ["`id`", "text"]


@pytest.mark.parametrize("use_rte", [None, True, False])
@pytest.mark.parametrize("terminal", ["explain_plan", "analyze_plan"])
def test_sync_native_wal_hybrid_plans_keep_rte_routing(tmp_path, use_rte, terminal):
    table = _native_rte_hybrid_table(tmp_path)
    query = (
        table.search(query_type="hybrid", fts_columns=["text"])
        .vector([1.0, 0.0])
        .text("alpha")
        .select(["text"])
        .limit(2)
    )
    if use_rte is not None:
        query.use_rte(use_rte)

    plan = getattr(query, terminal)()
    assert ("Final ordered take" in plan) == (use_rte is False)


@pytest.mark.asyncio
async def test_async_wal_hybrid_to_arrow_schema_count_learned_and_retry(
    tmp_path, monkeypatch
):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("wal_async_arrow", _pk_hybrid_data())
    await table.create_index("text", config=FTS(with_position=True))
    _install_learned_hooks(monkeypatch, table)

    orig_execute_eager = AsyncQueryBase._execute_eager

    async def refusing_execute_eager(self, *args, **kwargs):
        if self._with_row_id is True:
            raise _REFUSAL
        return await orig_execute_eager(self, *args, **kwargs)

    monkeypatch.setattr(AsyncQueryBase, "_execute_eager", refusing_execute_eager)

    schema_calls = 0
    orig_schema = AsyncTable.schema

    async def counted_schema(self):
        nonlocal schema_calls
        schema_calls += 1
        return await orig_schema(self)

    monkeypatch.setattr(AsyncTable, "schema", counted_schema)

    first = (
        await table.vector_search([1.0, 0.0])
        .nearest_to_text("alpha")
        .select(["text"])
        .limit(2)
        .to_arrow()
    )
    assert first.num_rows == 2
    assert "id" not in first.column_names
    assert "_rowid" not in first.column_names
    assert table._hybrid_pk_fusion_learned() is True
    assert schema_calls == 2

    schema_calls = 0
    second = (
        await table.vector_search([1.0, 0.0])
        .nearest_to_text("alpha")
        .select(["text"])
        .limit(2)
        .to_arrow()
    )
    assert second.num_rows == 2
    assert "id" not in second.column_names
    assert "_rowid" not in second.column_names
    assert schema_calls == 1


@pytest.mark.asyncio
async def test_wal_hybrid_to_pandas_schema_count_learned_and_retry(
    tmp_path, monkeypatch
):
    pytest.importorskip("pandas")

    # Sync LanceTable path
    sync_table = _native_rte_hybrid_table(tmp_path / "sync_wal")
    _install_learned_hooks(monkeypatch, sync_table)

    orig_exec_arrow = LanceQueryBuilder._execute_arrow_prepared

    def refusing_exec_arrow(self, query, *args, **kwargs):
        if query.with_row_id is True:
            raise _REFUSAL
        return orig_exec_arrow(self, query, *args, **kwargs)

    monkeypatch.setattr(
        LanceQueryBuilder, "_execute_arrow_prepared", refusing_exec_arrow
    )

    sync_schema_calls = 0
    orig_schema_sync = AsyncTable._schema_sync

    def counted_schema_sync(self):
        nonlocal sync_schema_calls
        sync_schema_calls += 1
        return orig_schema_sync(self)

    monkeypatch.setattr(AsyncTable, "_schema_sync", counted_schema_sync)

    sync_first = (
        sync_table.search(
            query_type="hybrid", vector_column_name="vector", fts_columns=["text"]
        )
        .vector([1.0, 0.0])
        .text("alpha")
        .select(["text"])
        .limit(2)
        .to_pandas()
    )
    assert len(sync_first) == 2
    assert "id" not in sync_first.columns
    assert "_rowid" not in sync_first.columns
    assert sync_table._hybrid_pk_fusion_learned() is True
    assert sync_schema_calls == 1

    sync_schema_calls = 0
    sync_second = (
        sync_table.search(
            query_type="hybrid", vector_column_name="vector", fts_columns=["text"]
        )
        .vector([1.0, 0.0])
        .text("alpha")
        .select(["text"])
        .limit(2)
        .to_pandas()
    )
    assert len(sync_second) == 2
    assert sync_schema_calls == 1

    # Async AsyncTable path
    async_db = await lancedb.connect_async(tmp_path / "async_wal")
    async_table = await async_db.create_table("wal_async_pandas", _pk_hybrid_data())
    await async_table.create_index("text", config=FTS(with_position=True))
    _install_learned_hooks(monkeypatch, async_table)

    orig_execute_eager = AsyncQueryBase._execute_eager

    async def refusing_execute_eager(self, *args, **kwargs):
        if self._with_row_id is True:
            raise _REFUSAL
        return await orig_execute_eager(self, *args, **kwargs)

    monkeypatch.setattr(AsyncQueryBase, "_execute_eager", refusing_execute_eager)

    async_schema_calls = 0
    orig_schema = AsyncTable.schema

    async def counted_schema(self):
        nonlocal async_schema_calls
        async_schema_calls += 1
        return await orig_schema(self)

    monkeypatch.setattr(AsyncTable, "schema", counted_schema)

    async_first = (
        await async_table.vector_search([1.0, 0.0])
        .nearest_to_text("alpha")
        .select(["text"])
        .limit(2)
        .to_pandas()
    )
    assert len(async_first) == 2
    assert "id" not in async_first.columns
    assert "_rowid" not in async_first.columns
    assert async_table._hybrid_pk_fusion_learned() is True
    assert async_schema_calls == 1

    async_schema_calls = 0
    async_second = (
        await async_table.vector_search([1.0, 0.0])
        .nearest_to_text("alpha")
        .select(["text"])
        .limit(2)
        .to_pandas()
    )
    assert len(async_second) == 2
    assert async_schema_calls == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("projection", "expected_col"),
    [
        (["text"], "text"),
        ({"t": "text"}, "t"),
        ({"t": col("text")}, "t"),
    ],
    ids=["columns", "dynamic", "expr"],
)
async def test_async_wal_hybrid_avoids_to_query_request_across_projections(
    tmp_path, monkeypatch, projection, expected_col
):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("wal_async_no_tqr", _pk_hybrid_data())
    await table.create_index("text", config=FTS(with_position=True))
    _install_learned_hooks(monkeypatch, table)

    orig_execute_eager = AsyncQueryBase._execute_eager

    async def refusing_execute_eager(self, *args, **kwargs):
        if self._with_row_id is True:
            raise _REFUSAL
        return await orig_execute_eager(self, *args, **kwargs)

    monkeypatch.setattr(AsyncQueryBase, "_execute_eager", refusing_execute_eager)

    # First call: initial refusal attempt + learned PK-fusion retry.
    first_query = (
        table.vector_search([1.0, 0.0])
        .nearest_to_text("alpha")
        .select(projection)
        .limit(2)
    )
    first_proxy = _CountingInnerProxy(first_query._inner, wrap_children=True)
    first_query._inner = first_proxy
    first = await first_query.to_arrow()
    assert first.num_rows == 2
    assert expected_col in first.column_names
    assert "id" not in first.column_names
    assert "_rowid" not in first.column_names
    assert table._hybrid_pk_fusion_learned() is True
    assert first_proxy.to_query_request_calls == 0

    # Second call: learned PK-fusion path directly.
    second_query = (
        table.vector_search([1.0, 0.0])
        .nearest_to_text("alpha")
        .select(projection)
        .limit(2)
    )
    second_proxy = _CountingInnerProxy(second_query._inner, wrap_children=True)
    second_query._inner = second_proxy
    second = await second_query.to_arrow()
    assert second.num_rows == 2
    assert expected_col in second.column_names
    assert "id" not in second.column_names
    assert "_rowid" not in second.column_names
    assert second_proxy.to_query_request_calls == 0


@pytest.mark.asyncio
async def test_async_wal_hybrid_blob_table_avoids_to_query_request(
    tmp_path, monkeypatch
):
    db = await lancedb.connect_async(tmp_path)
    schema = pa.schema(
        [
            pa.field(
                "id",
                pa.string(),
                nullable=False,
                metadata={b"lance-schema:unenforced-primary-key:position": b"1"},
            ),
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
            lancedb.blob("image"),
        ]
    )
    table = await db.create_table("wal_async_blob", schema=schema)
    await table.add(
        [
            {
                "id": "a",
                "text": "alpha beta",
                "vector": [1.0, 0.0],
                "image": b"alpha",
            },
            {
                "id": "b",
                "text": "alpha gamma",
                "vector": [0.5, 0.5],
                "image": b"beta",
            },
        ]
    )
    await table.create_index("text", config=FTS(with_position=True))
    _install_learned_hooks(monkeypatch, table)

    orig_execute_eager = AsyncQueryBase._execute_eager

    async def refusing_execute_eager(self, *args, **kwargs):
        if self._with_row_id is True:
            raise _REFUSAL
        return await orig_execute_eager(self, *args, **kwargs)

    monkeypatch.setattr(AsyncQueryBase, "_execute_eager", refusing_execute_eager)

    # Projected blob column on an RTE table must still raise NotImplementedError.
    projected_blob_query = (
        table.vector_search([1.0, 0.0])
        .nearest_to_text("alpha")
        .select(["text", "image"])
        .limit(2)
    )
    projected_proxy = _CountingInnerProxy(
        projected_blob_query._inner, wrap_children=True
    )
    projected_blob_query._inner = projected_proxy
    with pytest.raises(NotImplementedError, match="blob"):
        await projected_blob_query.to_arrow()
    assert table._hybrid_pk_fusion_learned() is True
    assert projected_proxy.to_query_request_calls == 0

    # Unprojected blob column on an RTE table must succeed with 0
    # to_query_request calls.
    unprojected_blob_query = (
        table.vector_search([1.0, 0.0])
        .nearest_to_text("alpha")
        .select(["text"])
        .limit(2)
    )
    unprojected_proxy = _CountingInnerProxy(
        unprojected_blob_query._inner, wrap_children=True
    )
    unprojected_blob_query._inner = unprojected_proxy
    result = await unprojected_blob_query.to_arrow()
    assert result.num_rows == 2
    assert "text" in result.column_names
    assert "image" not in result.column_names
    assert "id" not in result.column_names
    assert "_rowid" not in result.column_names
    assert unprojected_proxy.to_query_request_calls == 0


@pytest.mark.parametrize(
    "raw_position",
    [
        b"-1",
        b"4294967296",
        b"9" * 5000,
        b" 1 ",
        b"+",
        b"++1",
        b"1_0",
        b"\xc2\xb2",
        b"\xd9\xa2",
        b"",
        b"\xff",
    ],
    ids=[
        "negative",
        "u32_overflow",
        "long_overflow",
        "whitespace",
        "bare_plus",
        "double_plus",
        "underscore",
        "superscript_digit",
        "unicode_digit",
        "empty",
        "invalid_utf8",
    ],
)
def test_pk_columns_rejects_invalid_positions_and_falls_back(raw_position: bytes):
    without_legacy = pa.schema(
        [pa.field("id", pa.string(), metadata={_PK_POSITION_MARKER: raw_position})]
    )
    assert _pk_columns(without_legacy) == []

    false_legacy = pa.schema(
        [
            pa.field(
                "id",
                pa.string(),
                metadata={
                    _PK_POSITION_MARKER: raw_position,
                    _PK_MARKER: b"false",
                },
            )
        ]
    )
    assert _pk_columns(false_legacy) == []

    with_legacy = pa.schema(
        [
            pa.field(
                "fallback",
                pa.string(),
                metadata={
                    _PK_POSITION_MARKER: raw_position,
                    _PK_MARKER: b"true",
                },
            ),
            pa.field(
                "second",
                pa.string(),
                metadata={_PK_POSITION_MARKER: b"2"},
            ),
            pa.field(
                "first",
                pa.string(),
                metadata={_PK_POSITION_MARKER: b"1"},
            ),
        ]
    )
    assert _pk_columns(with_legacy) == ["first", "second", "fallback"]


def test_pk_columns_accepts_u32_bounds():
    schema = pa.schema(
        [
            pa.field(
                "zero",
                pa.string(),
                metadata={_PK_POSITION_MARKER: b"0"},
            ),
            pa.field(
                "max_u32",
                pa.string(),
                metadata={_PK_POSITION_MARKER: b"4294967295"},
            ),
        ]
    )
    assert _pk_columns(schema) == ["max_u32", "zero"]


def test_pk_columns_matches_rust_u32_plus_and_long_leading_zeros():
    schema = pa.schema(
        [
            pa.field(
                "legacy",
                pa.string(),
                metadata={_PK_MARKER: b"true"},
            ),
            pa.field(
                "plus_zero",
                pa.string(),
                metadata={_PK_POSITION_MARKER: b"+0"},
            ),
            pa.field(
                "long_zero",
                pa.string(),
                metadata={_PK_POSITION_MARKER: b"0" * 5000},
            ),
            pa.field(
                "second",
                pa.string(),
                metadata={_PK_POSITION_MARKER: b"2"},
            ),
            pa.field(
                "plus_one",
                pa.string(),
                metadata={_PK_POSITION_MARKER: b"+1"},
            ),
            pa.field(
                "long_zero_one",
                pa.string(),
                metadata={_PK_POSITION_MARKER: b"0" * 5000 + b"1"},
            ),
            pa.field(
                "plus_long_zero_one",
                pa.string(),
                metadata={_PK_POSITION_MARKER: b"+" + b"0" * 5000 + b"1"},
            ),
        ]
    )
    assert _pk_columns(schema) == [
        "plus_one",
        "long_zero_one",
        "plus_long_zero_one",
        "second",
        "legacy",
        "plus_zero",
        "long_zero",
    ]


def test_pk_columns_ignores_invalid_utf8_legacy_marker():
    schema = pa.schema(
        [
            pa.field("bad_legacy", pa.string(), metadata={_PK_MARKER: b"\xff"}),
            pa.field("good_legacy", pa.string(), metadata={_PK_MARKER: b"true"}),
        ]
    )
    assert _pk_columns(schema) == ["good_legacy"]
