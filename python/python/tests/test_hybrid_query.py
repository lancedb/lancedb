# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import asyncio
from datetime import timedelta
import importlib.util
import math
import random
from unittest import mock

import lancedb

from lancedb.query import (
    AsyncFTSQuery,
    AsyncTakeQuery,
    AsyncVectorQuery,
    LanceHybridQueryBuilder,
    LanceQueryBuilder,
    MatchQuery,
    PhraseQuery,
    _hybrid_sub_query_limit,
    _hybrid_vector_ef,
    _partition_by_query_index,
)
from lancedb.embeddings import get_registry
from lancedb.embeddings.base import TextEmbeddingFunction
from lancedb.embeddings.registry import EmbeddingFunctionConfig
from lancedb.expr import col
from lancedb.rerankers import LinearCombinationReranker, MRRReranker
from lancedb.rerankers.base import Reranker
from lancedb.rerankers.rrf import RRFReranker
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pytest
import pytest_asyncio

from lancedb.arrow import AsyncRecordBatchReader
from lancedb.index import BTree, FTS, HnswSq, IvfFlat, IvfPq
from lancedb.table import AsyncTable, LanceTable, Table


@pytest.fixture
def sync_table(tmpdir_factory) -> Table:
    tmp_path = str(tmpdir_factory.mktemp("data"))
    db = lancedb.connect(tmp_path)
    data = pa.table(
        {
            "text": pa.array(["a", "b", "cat", "dog"]),
            "vector": pa.array(
                [[0.1, 0.1], [2, 2], [-0.1, -0.1], [0.5, -0.5]],
                type=pa.list_(pa.float32(), list_size=2),
            ),
        }
    )
    table = db.create_table("test", data)
    table.create_fts_index("text", with_position=False)
    return table


@pytest_asyncio.fixture
async def table(tmpdir_factory) -> AsyncTable:
    tmp_path = str(tmpdir_factory.mktemp("data"))
    db = await lancedb.connect_async(tmp_path)
    data = pa.table(
        {
            "text": pa.array(["a", "b", "cat", "dog"]),
            "vector": pa.array(
                [[0.1, 0.1], [2, 2], [-0.1, -0.1], [0.5, -0.5]],
                type=pa.list_(pa.float32(), list_size=2),
            ),
        }
    )
    table = await db.create_table("test", data)
    await table.create_index("text", config=FTS(with_position=False))
    return table


@pytest.mark.asyncio
async def test_async_hybrid_query(table: AsyncTable):
    result = await (
        table.query().nearest_to([0.0, 0.4]).nearest_to_text("dog").limit(2).to_arrow()
    )
    assert len(result) == 2
    # ensure we get results that would match well for text and vector.
    # 'dog' matches both the text query and the vector query, so rank fusion
    # over the full candidate window (#4758) puts it first.
    assert result["text"].to_pylist() == ["dog", "a"]

    # ensure there is no rowid by default
    assert "_rowid" not in result


@pytest.mark.asyncio
@pytest.mark.parametrize("query_type", ["hybrid", "reranked_fts"])
async def test_async_to_batches_without_row_cap(table: AsyncTable, query_type: str):
    if query_type == "hybrid":
        query = table.query().nearest_to([0.0, 0.4]).nearest_to_text("dog")
    else:
        query = table.query().nearest_to_text("dog").rerank(RRFReranker())
    query = query.limit(4)
    expected = (await query.to_arrow()).num_rows

    reader = await query.to_batches(max_batch_length=0)
    batches = [batch async for batch in reader]

    assert expected > 0
    assert sum(batch.num_rows for batch in batches) == expected


@pytest.mark.asyncio
async def test_async_record_batch_reader_without_row_cap():
    reader = AsyncRecordBatchReader(pa.table({"id": [1, 2, 3]}), max_batch_length=0)

    batches = [batch async for batch in reader]

    assert len(batches) == 1
    assert batches[0]["id"].to_pylist() == [1, 2, 3]


@pytest.mark.parametrize("reranker", [None, LinearCombinationReranker()])
@pytest.mark.parametrize(
    ("limit", "offset", "expected"),
    [
        (2**32 - 1, 1, ["a", "cat", "b"]),
        (10, 2**32 - 1, []),
    ],
)
@pytest.mark.asyncio
async def test_async_hybrid_query_large_limit_with_offset(
    table: AsyncTable, reranker, limit, offset, expected
):
    query = (
        table.query()
        .nearest_to([0.0, 0.4])
        .nearest_to_text("dog")
        .limit(limit)
        .offset(offset)
    )
    if reranker is not None:
        query = query.rerank(reranker)

    result = await query.to_arrow()

    assert result["text"].to_pylist() == expected


@pytest.mark.asyncio
async def test_async_hybrid_query_with_row_ids(table: AsyncTable):
    result = await (
        table.query()
        .nearest_to([0.0, 0.4])
        .nearest_to_text("dog")
        .limit(2)
        .with_row_id()
        .to_arrow()
    )
    assert len(result) == 2
    # ensure we get results that would match well for text and vector.
    # 'dog' matches both the text query and the vector query, so rank fusion
    # over the full candidate window (#4758) puts it first.
    assert result["text"].to_pylist() == ["dog", "a"]
    assert result["_rowid"].to_pylist() == [3, 0]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build_query",
    [
        pytest.param(
            lambda table, vector, text: (
                table.query().with_row_id().nearest_to(vector).nearest_to_text(text)
            ),
            id="row-id-before-vector",
        ),
        pytest.param(
            lambda table, vector, text: (
                table.vector_search(vector).with_row_id().nearest_to_text(text)
            ),
            id="row-id-after-vector-search",
        ),
        pytest.param(
            lambda table, vector, text: (
                table.query().nearest_to_text(text).with_row_id().nearest_to(vector)
            ),
            id="row-id-after-text-search",
        ),
    ],
)
async def test_async_hybrid_query_preserves_row_id_request(
    table: AsyncTable, build_query
):
    vector = [0.0, 0.4]
    text = "dog"
    expected = await (
        table.query()
        .nearest_to(vector)
        .nearest_to_text(text)
        .limit(2)
        .with_row_id()
        .to_arrow()
    )
    result = await build_query(table, vector, text).limit(2).to_arrow()

    assert "_rowid" in result.column_names
    assert result["_rowid"].equals(expected["_rowid"])
    assert result["text"].equals(expected["text"])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build_query",
    [
        pytest.param(
            lambda table, vector, text, reranker: (
                table.query().nearest_to_text(text).rerank(reranker).nearest_to(vector)
            ),
            id="rerank-on-fts-before-nearest-to",
        ),
        pytest.param(
            lambda table, vector, text, reranker: (
                table.vector_search(vector)
                .rerank(reranker, query_string=text)
                .nearest_to_text(text)
            ),
            id="rerank-on-vector-before-nearest-to-text-str",
        ),
        pytest.param(
            lambda table, vector, text, reranker: (
                table.vector_search(vector)
                .rerank(reranker, query_string=text)
                .nearest_to_text(MatchQuery(text, "text"))
            ),
            id="rerank-on-vector-before-nearest-to-text-fts-query",
        ),
    ],
)
async def test_async_hybrid_query_preserves_reranker(table: AsyncTable, build_query):
    vector = [0.0, 0.4]
    text = "dog"
    reranker = LinearCombinationReranker(weight=0.9, return_score="all")

    expected = await (
        table.query()
        .nearest_to(vector)
        .nearest_to_text(text)
        .rerank(reranker)
        .limit(2)
        .to_arrow()
    )
    query = build_query(table, vector, text, reranker).limit(2)
    assert query._reranker is reranker

    result = await query.to_arrow()
    assert result.column_names == expected.column_names
    assert "_distance" in result.column_names
    assert "_score" in result.column_names
    assert result.equals(expected)


@pytest.mark.asyncio
async def test_async_hybrid_query_defaults_to_rrf_when_reranker_cleared(
    table: AsyncTable,
):
    q_from_fts = (
        table.query().nearest_to_text("dog").rerank(None).nearest_to([0.0, 0.4])
    )
    assert isinstance(q_from_fts._reranker, RRFReranker)

    q_from_vec = table.vector_search([0.0, 0.4]).rerank(None).nearest_to_text("dog")
    assert isinstance(q_from_vec._reranker, RRFReranker)


def test_hybrid_rerank_return_score_all_omits_unrequested_rowid(sync_table: Table):
    reranker = RRFReranker(return_score="all")

    def hybrid():
        return sync_table.search(query_type="hybrid").vector([0.0, 0.4]).text("dog")

    default_cols = hybrid().rerank(reranker).to_arrow().column_names
    assert "_rowid" not in default_cols
    assert "_distance" in default_cols
    assert "_score" in default_cols
    assert "_relevance_score" in default_cols

    explicit_false = (
        hybrid().with_row_id(False).rerank(reranker).to_arrow().column_names
    )
    assert "_rowid" not in explicit_false
    assert "_distance" in explicit_false
    assert "_score" in explicit_false
    assert "_relevance_score" in explicit_false

    requested = hybrid().with_row_id(True).rerank(reranker).to_arrow().column_names
    assert "_rowid" in requested
    assert "_distance" in requested
    assert "_score" in requested
    assert "_relevance_score" in requested


ROW_ID_PROJECTIONS = [
    ["text", "_rowid"],
    {"text": "text", "_rowid": "_rowid"},
    {"text": col("text"), "_rowid": col("_rowid")},
]


@pytest.mark.parametrize("columns", ROW_ID_PROJECTIONS, ids=["list", "sql", "expr"])
def test_hybrid_returns_selected_rowid(sync_table: Table, columns):
    def hybrid():
        return sync_table.search(query_type="hybrid").vector([0.0, 0.4]).text("dog")

    result = hybrid().select(columns).to_arrow()
    taken = sync_table.take_row_ids(result["_rowid"].to_pylist()).to_arrow()
    assert taken["text"].to_pylist() == result["text"].to_pylist()

    batches = hybrid().select(columns).to_batches().read_all()
    assert batches["_rowid"].to_pylist() == result["_rowid"].to_pylist()

    assert "_rowid" not in hybrid().select(["text"]).to_arrow().column_names


@pytest.mark.asyncio
@pytest.mark.parametrize("columns", ROW_ID_PROJECTIONS, ids=["list", "sql", "expr"])
async def test_async_hybrid_returns_selected_rowid(table: AsyncTable, columns):
    def hybrid():
        return table.query().nearest_to([0.0, 0.4]).nearest_to_text("dog")

    result = await hybrid().select(columns).to_arrow()
    taken = await table.take_row_ids(result["_rowid"].to_pylist()).to_arrow()
    assert taken["text"].to_pylist() == result["text"].to_pylist()

    without = await hybrid().select(["text"]).to_arrow()
    assert "_rowid" not in without.column_names


@pytest.mark.parametrize("method", ["distance_type", "metric"])
@pytest.mark.parametrize("value", [None, 5])
def test_sync_hybrid_distance_type_requires_string(sync_table: Table, method, value):
    query = sync_table.search(query_type="hybrid")

    with pytest.raises(
        TypeError, match=rf"distance_type must be a str, got {type(value).__name__}"
    ):
        getattr(query, method)(value)


@pytest.mark.asyncio
async def test_async_hybrid_rerank_return_score_all_omits_unrequested_rowid(
    table: AsyncTable,
):
    reranker = RRFReranker(return_score="all")

    def hybrid():
        return table.query().nearest_to([0.0, 0.4]).nearest_to_text("dog")

    result = await hybrid().rerank(reranker).to_arrow()
    assert "_rowid" not in result.column_names
    assert "_distance" in result.column_names
    assert "_score" in result.column_names
    assert "_relevance_score" in result.column_names

    requested = await hybrid().with_row_id().rerank(reranker).to_arrow()
    assert "_rowid" in requested.column_names
    assert "_distance" in requested.column_names
    assert "_score" in requested.column_names
    assert "_relevance_score" in requested.column_names


def test_hybrid_fragment_constraints_fail_loud(sync_table: Table):
    query = (
        sync_table.search("dog", query_type="hybrid")
        .vector([0.5, -0.5])
        .fragment_ids([0])
    )

    with pytest.raises(NotImplementedError, match="fragment selection"):
        query.to_arrow()
    with pytest.raises(NotImplementedError, match="fragment selection"):
        query.explain_plan()


@pytest.mark.asyncio
async def test_async_hybrid_fragment_constraints_fail_loud(table: AsyncTable):
    query = (
        table.query().nearest_to([0.5, -0.5]).nearest_to_text("dog").fragment_ids([0])
    )

    with pytest.raises(NotImplementedError, match="fragment selection"):
        await query.to_arrow()
    with pytest.raises(NotImplementedError, match="fragment selection"):
        await query.analyze_plan()


@pytest.mark.asyncio
async def test_async_hybrid_query_filters(table: AsyncTable):
    # test that query params are passed down from the regular builder to
    # child vector/fts builders
    result = await (
        table.query()
        .where("text not in ('a', 'dog')")
        .nearest_to([0.3, 0.3])
        .nearest_to_text("*a*")
        .distance_type("l2")
        .limit(2)
        .to_arrow()
    )
    assert len(result) == 2
    # ensure we get results that would match well for text and vector
    assert result["text"].to_pylist() == ["cat", "b"]


@pytest.mark.asyncio
async def test_hybrid_query_with_stale_fixed_size_binary_prefilter(
    tmpdir_factory,
):
    pytest.importorskip("lance")
    tmp_path = str(tmpdir_factory.mktemp("stale_scalar_prefilter"))
    db = await lancedb.connect_async(tmp_path)

    def fixed_size_binary(value: int) -> bytes:
        return value.to_bytes(16, byteorder="big")

    num_rows = 1000
    data = pa.table(
        {
            "space_id": pa.array(
                [fixed_size_binary(i) for i in range(num_rows)],
                type=pa.binary(16),
            ),
            "text": ["book"] * num_rows,
            "vector": pa.array(
                [[float(i), float(i)] for i in range(num_rows)],
                type=pa.list_(pa.float32(), 2),
            ),
        }
    )
    table = await db.create_table("test", data)
    await table.create_index(
        "vector", config=IvfPq(num_partitions=4, num_sub_vectors=2)
    )
    await table.create_index("space_id", config=BTree())
    await table.create_index("text", config=FTS(with_position=False))

    # Advance the search indices without advancing the scalar index. This is the
    # state that previously let hybrid search use an incomplete scalar prefilter.
    await table.add(data)
    lance_dataset = await table.to_lance()
    lance_dataset.optimize.optimize_indices(index_names=["vector_idx", "text_idx"])
    await table.checkout_latest()

    scalar_stats = await table.index_stats("space_id_idx")
    assert scalar_stats is not None
    assert scalar_stats.num_indexed_rows == num_rows
    assert scalar_stats.num_unindexed_rows == num_rows

    for index_name in ["vector_idx", "text_idx"]:
        search_stats = await table.index_stats(index_name)
        assert search_stats is not None
        assert search_stats.num_indexed_rows == num_rows * 2
        assert search_stats.num_unindexed_rows == 0

    matching_ids = [5, 10, 15, 20, 25, 30]
    literals = [
        f"arrow_cast(0x{fixed_size_binary(i).hex()}, 'FixedSizeBinary(16)')"
        for i in matching_ids
    ]
    predicate = f"space_id IN ({', '.join(literals)})"
    expected_ids = sorted(fixed_size_binary(i) for i in matching_ids for _ in range(2))

    vector_query = (
        table.query().where(predicate).nearest_to([5.0, 5.0]).limit(num_rows * 2)
    )
    vector_results = await vector_query.to_arrow()
    assert sorted(vector_results["space_id"].to_pylist()) == expected_ids

    fts_query = (
        table.query().where(predicate).nearest_to_text("book").limit(num_rows * 2)
    )
    fts_results = await fts_query.to_arrow()
    assert sorted(fts_results["space_id"].to_pylist()) == expected_ids

    hybrid_results = await (
        table.query()
        .where(predicate)
        .nearest_to([5.0, 5.0])
        .nearest_to_text("book")
        .limit(num_rows * 2)
        .to_arrow()
    )
    assert sorted(hybrid_results["space_id"].to_pylist()) == expected_ids


@pytest.mark.asyncio
async def test_async_hybrid_query_default_limit(table: AsyncTable):
    # add 10 new rows
    new_rows = []
    for i in range(100):
        if i < 2:
            new_rows.append({"text": "close_vec", "vector": [0.1, 0.1]})
        else:
            new_rows.append({"text": "far_vec", "vector": [5 * i, 5 * i]})
    await table.add(new_rows)
    result = await (
        table.query().nearest_to_text("dog").nearest_to([0.1, 0.1]).to_arrow()
    )

    # assert we got the default limit of 10
    assert len(result) == 10

    # assert we got the closest vectors and the text searched for
    texts = result["text"].to_pylist()
    assert texts.count("close_vec") == 2
    assert texts.count("dog") == 1
    assert texts.count("a") == 1


@pytest.mark.asyncio
async def test_async_hybrid_query_offset(table: AsyncTable):
    # The offset window of a hybrid query must be a suffix of the same query
    # run without an offset. Skipping the first rows of each sub-query instead
    # of the first rows of the fused result silently changes which rows land in
    # the window.
    full = await (
        table.query()
        .nearest_to([0.0, 0.4])
        .nearest_to_text("dog")
        .limit(4)
        .with_row_id()
        .to_arrow()
    )
    assert len(full) == 4

    second_page = await (
        table.query()
        .nearest_to([0.0, 0.4])
        .nearest_to_text("dog")
        .offset(2)
        .limit(2)
        .with_row_id()
        .to_arrow()
    )
    assert second_page["_rowid"].to_pylist() == full["_rowid"].to_pylist()[2:]

    first_page = await (
        table.query()
        .nearest_to([0.0, 0.4])
        .nearest_to_text("dog")
        .limit(2)
        .with_row_id()
        .to_arrow()
    )
    # Paging through the result must visit every row exactly once: no row
    # repeated from the previous page and none dropped between the two.
    paged = first_page["_rowid"].to_pylist() + second_page["_rowid"].to_pylist()
    assert sorted(paged) == sorted(full["_rowid"].to_pylist())


@pytest.mark.asyncio
async def test_async_hybrid_query_fts_first_default_limit(table: AsyncTable):
    # nearest_to() and nearest_to_text() build their new sibling sub-query from
    # scratch, and that is the sub-query the default limit ends up on. So the
    # side that carries the limit depends on the order the hybrid query was
    # built in, and looking at only one side loses the limit for half the ways
    # a hybrid query can be written. Without a limit the combined results are
    # not truncated at all and the whole union of both candidate lists is
    # returned.
    await table.add([{"text": "dog", "vector": [50.0 + i, 50.0]} for i in range(10)])

    result = await (
        table.query().nearest_to_text("dog").nearest_to([0.1, 0.1]).to_arrow()
    )
    assert len(result) == 10

    offset_result = await (
        table.query().nearest_to_text("dog").nearest_to([0.1, 0.1]).offset(2).to_arrow()
    )
    assert len(offset_result) == 10


@pytest.mark.asyncio
async def test_async_hybrid_query_explain_plan_matches_execution(table: AsyncTable):
    # Paging rewrites the sub-queries: each one fetches enough rows to cover
    # limit + offset, and never fewer than the rank-fusion window (#4758),
    # with no offset of its own, and the window is sliced out after fusion.
    # The plans have to be built from those rewritten sub-queries, otherwise
    # explain_plan and analyze_plan describe a query that is never run.
    query = (
        table.query().nearest_to([0.0, 0.4]).nearest_to_text("dog").offset(2).limit(2)
    )
    await query.to_arrow()

    plan = await query.explain_plan()
    assert [
        line.strip() for line in plan.splitlines() if "GlobalLimitExec" in line
    ] == [
        "GlobalLimitExec: skip=0, fetch=50",
        "GlobalLimitExec: skip=0, fetch=50",
    ]

    analyzed = await query.analyze_plan()
    assert analyzed.count("skip=0, fetch=50") == 2
    assert "skip=2" not in analyzed


def test_hybrid_query_offset(sync_table: Table):
    # The offset window of a hybrid query must be a suffix of the same query
    # run without an offset -- it must not be silently ignored.
    full = (
        sync_table.search(query_type="hybrid")
        .vector([0.0, 0.4])
        .text("dog")
        .limit(4)
        .with_row_id(True)
        .to_arrow()
    )
    assert len(full) == 4

    offset_result = (
        sync_table.search(query_type="hybrid")
        .vector([0.0, 0.4])
        .text("dog")
        .offset(2)
        .limit(2)
        .with_row_id(True)
        .to_arrow()
    )
    assert offset_result["_rowid"].to_pylist() == full["_rowid"].to_pylist()[2:]


@pytest.fixture
def wide_hybrid_table(tmp_path):
    ids = list(range(240))
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
            pa.field("payload", pa.binary(), metadata={b"role": b"document"}),
        ],
        metadata={b"fixture": b"wide"},
    )
    data = pa.Table.from_arrays(
        [
            ids,
            ["alpha" if row % 2 == 0 else "beta" for row in ids],
            [[float(row), 0.0] for row in ids],
            [None if row % 5 == 0 else bytes([row]) * 8192 for row in ids],
        ],
        schema=schema,
    )
    table = lancedb.connect(tmp_path).create_table("wide_hybrid", data)
    table.create_index("text", config=FTS())
    return table


final_page_cases = pytest.mark.parametrize(
    "offset, predicate, prefilter, all_scores, projection",
    [
        (0, None, True, False, None),
        (200, None, True, True, ["payload", "id"]),
        (0, "id > 30", True, True, None),
        (0, "id > 30", False, False, None),
        (0, "id < 0", True, True, None),
        (300, None, True, False, None),
    ],
)


@final_page_cases
def test_hybrid_rrf_fetches_only_the_final_page(
    wide_hybrid_table, monkeypatch, offset, predicate, prefilter, all_scores, projection
):
    query = (
        wide_hybrid_table.search(query_type="hybrid")
        .vector([0.0, 0.0])
        .text("alpha")
        .limit(10)
        .offset(offset)
        .with_row_id(True)
    )
    if all_scores:
        query.rerank(RRFReranker(K=31, return_score="all"), normalize="rank")
    if predicate is not None:
        query.where(predicate, prefilter=prefilter)
    if projection is not None:
        query.select(projection)
    with monkeypatch.context() as eager:
        eager.setattr(query, "_late_materialization_snapshot", lambda: None)
        expected = query.to_arrow()

    takes = []
    candidate_columns = []
    take_row_ids = LanceTable.take_row_ids
    execute_candidates = LanceQueryBuilder._execute_arrow_prepared

    def record_take(table, row_ids, **kwargs):
        takes.append(row_ids)
        return take_row_ids(table, row_ids, **kwargs)

    def record_candidates(builder, query, **kwargs):
        assert query.with_row_id
        candidate_columns.append(tuple(query.columns))
        return execute_candidates(builder, query, **kwargs)

    monkeypatch.setattr(LanceTable, "take_row_ids", record_take)
    monkeypatch.setattr(LanceQueryBuilder, "_execute_arrow_prepared", record_candidates)
    result = query.to_arrow()
    assert result.equals(expected, check_metadata=True)
    assert takes == [expected["_rowid"].to_pylist()]
    assert sorted(candidate_columns) == [("_distance",), ("_score",)]


def test_hybrid_rrf_tied_scores_keep_row_id_order(tmp_path):
    data = pa.table(
        {
            "text": ["keyword", "different"],
            "vector": pa.array(
                [[10.0, 0.0], [1.0, 0.0]], type=pa.list_(pa.float32(), 2)
            ),
            "payload": ["fts", "vector"],
        }
    )
    table = lancedb.connect(tmp_path).create_table("tied_hybrid", data)
    table.create_index("text", config=FTS())
    result = (
        table.search(query_type="hybrid")
        .vector([1.0, 0.0])
        .text("keyword")
        .distance_range(0.0, 0.5)
        .limit(2)
        .to_arrow()
    )
    assert result["payload"].to_pylist() == ["fts", "vector"]
    assert result["_relevance_score"].to_pylist() == pytest.approx([1 / 61, 1 / 61])


def test_hybrid_rrf_late_take_rejects_different_row_order():
    table = mock.Mock()
    ranked = pa.table({"_rowid": [2, 1], "_relevance_score": [1.0, 0.5]})
    take = table.take_row_ids.return_value
    take.to_arrow.return_value = pa.table(
        {"_rowid": [1, 2], "text": ["first", "second"]}
    )

    with pytest.raises(RuntimeError, match="could not fetch the ranked rows"):
        LanceHybridQueryBuilder(table)._materialize_hybrid_page(ranked, None)


@pytest.mark.parametrize(
    ("terminal", "table_method"),
    [("explain_plan", "_explain_plan"), ("analyze_plan", "_analyze_plan")],
)
def test_hybrid_rrf_plan_uses_execution_projection(
    wide_hybrid_table, monkeypatch, terminal, table_method
):
    table_query = (
        wide_hybrid_table.search(query_type="hybrid")
        .vector([0.0, 0.0])
        .text("alpha")
        .select(["payload", "id"])
        .where("id > 20", prefilter=False)
        .limit(3)
    )
    planned_columns = []
    plan_leg = getattr(LanceTable, table_method)

    def record_leg(table, query, **kwargs):
        planned_columns.append(tuple(query.columns))
        assert query.with_row_id
        return plan_leg(table, query, **kwargs)

    monkeypatch.setattr(LanceTable, table_method, record_leg)
    plan = getattr(table_query, terminal)()
    assert planned_columns == [("_distance",), ("_score",)]
    assert "Final ordered take after RRF offset and limit" in plan
    if terminal == "analyze_plan":
        assert "(unprofiled)" in plan


def test_hybrid_rrf_retains_the_ranked_snapshot(wide_hybrid_table, monkeypatch):
    table = wide_hybrid_table
    query = table.search(query_type="hybrid").vector([1.0, 0.0]).text("alpha").limit(3)
    with monkeypatch.context() as eager:
        eager.setattr(query, "_late_materialization_snapshot", lambda: None)
        expected = query.to_arrow()
    version = table.version
    take_row_ids = LanceTable.take_row_ids
    calls = []

    def advance_table(pinned, row_ids, **kwargs):
        calls.append(row_ids)
        table.update(
            where=f"id = {expected['id'][0].as_py()}", values={"text": "changed"}
        )
        assert table.version > version
        assert pinned.version == version
        return take_row_ids(pinned, row_ids, **kwargs)

    monkeypatch.setattr(LanceTable, "take_row_ids", advance_table)
    result = query.to_arrow()
    assert result.equals(expected, check_metadata=True)
    assert len(calls) == 1


async def _no_snapshot(schema=None):
    return None


@pytest.mark.asyncio
@final_page_cases
async def test_async_hybrid_rrf_fetches_only_the_final_page(
    wide_hybrid_table,
    tmp_path,
    monkeypatch,
    offset,
    predicate,
    prefilter,
    all_scores,
    projection,
):
    table = await (await lancedb.connect_async(tmp_path)).open_table("wide_hybrid")
    query = (
        table.query()
        .nearest_to([0.0, 0.0])
        .nearest_to_text("alpha")
        .limit(10)
        .offset(offset)
        .with_row_id()
    )
    if all_scores:
        query.rerank(RRFReranker(K=31, return_score="all"), normalize="rank")
    if predicate is not None:
        query.where(predicate)
        if not prefilter:
            query.postfilter()
    if projection is not None:
        query.select(projection)
    with monkeypatch.context() as eager:
        eager.setattr(query, "_late_materialization_snapshot", _no_snapshot)
        expected = await query.to_arrow()

    takes = []
    take_row_ids = AsyncTable.take_row_ids

    def record_take(table, row_ids, **kwargs):
        takes.append(row_ids)
        return take_row_ids(table, row_ids, **kwargs)

    monkeypatch.setattr(AsyncTable, "take_row_ids", record_take)
    result = await query.to_arrow()
    assert result.equals(expected, check_metadata=True)
    assert takes == [expected["_rowid"].to_pylist()]

    batches = await query.to_batches(max_batch_length=3)
    batches = pa.Table.from_batches(await batches.read_all(), schema=batches.schema)
    assert batches.equals(expected, check_metadata=True)

    explained = await query.explain_plan()
    analyzed = await query.analyze_plan()
    for plan in (explained, analyzed):
        assert "Final ordered take after RRF offset and limit" in plan
        assert "payload" not in plan
    assert "(unprofiled)" in analyzed


@pytest.mark.asyncio
async def test_async_hybrid_rrf_retains_the_ranked_snapshot(
    wide_hybrid_table, tmp_path, monkeypatch
):
    table = await (await lancedb.connect_async(tmp_path)).open_table("wide_hybrid")
    query = table.query().nearest_to([1.0, 0.0]).nearest_to_text("alpha").limit(3)
    expected = await query.to_arrow()
    assert "_rowid" not in expected.column_names
    execute_legs = lancedb.query._execute_hybrid_legs

    async def advance_table(*args):
        results = await execute_legs(*args)
        first = expected["id"][0].as_py()
        await table.update(where=f"id = {first}", updates={"text": "changed"})
        return results

    monkeypatch.setattr(lancedb.query, "_execute_hybrid_legs", advance_table)
    assert (await query.to_arrow()).equals(expected, check_metadata=True)
    assert await table.count_rows("text = 'changed'") == 1


@pytest.mark.asyncio
async def test_async_hybrid_rrf_fetches_within_the_remaining_timeout(
    wide_hybrid_table, tmp_path, monkeypatch
):
    table = await (await lancedb.connect_async(tmp_path)).open_table("wide_hybrid")
    query = table.query().nearest_to([1.0, 0.0]).nearest_to_text("alpha").limit(3)
    now = 0.0
    monkeypatch.setattr(lancedb.query, "monotonic", lambda: now)
    execute_legs = lancedb.query._execute_hybrid_legs

    async def spend_time(*args):
        nonlocal now
        now += 40.0
        return await execute_legs(*args)

    monkeypatch.setattr(lancedb.query, "_execute_hybrid_legs", spend_time)
    to_arrow = AsyncTakeQuery.to_arrow
    with mock.patch.object(AsyncTakeQuery, "to_arrow", autospec=True) as fetch:
        fetch.side_effect = to_arrow
        await query.to_arrow(timeout=timedelta(seconds=60))
    assert fetch.call_args.kwargs["timeout"] == timedelta(seconds=20)


class _OwnRRFReranker(RRFReranker):
    """May read any column, unlike its parent."""


def _with_pushdown(query):
    query._table._pushdown_operations = {"QueryTable"}
    return query


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "vector, adapt",
    [
        ([1.0, 0.0], lambda query: query.select({"id": "id * 2"})),
        ([1.0, 0.0], lambda query: query.select(["id", "_rowid"])),
        ([1.0, 0.0], lambda query: query.batch_size_bytes(4096)),
        ([1.0, 0.0], lambda query: query.rerank(LinearCombinationReranker())),
        ([1.0, 0.0], lambda query: query.rerank(_OwnRRFReranker())),
        ([1.0, 0.0], _with_pushdown),
        ([[1.0, 0.0], [2.0, 0.0]], lambda query: query),
    ],
    ids=[
        "expression",
        "row_id",
        "memory_bounds",
        "other_reranker",
        "own_reranker",
        "namespace_pushdown",
        "several_vectors",
    ],
)
async def test_async_hybrid_keeps_columns_in_both_searches(
    wide_hybrid_table, tmp_path, vector, adapt
):
    table = await (await lancedb.connect_async(tmp_path)).open_table("wide_hybrid")
    query = adapt(table.query().nearest_to(vector).nearest_to_text("alpha").limit(5))
    with mock.patch.object(AsyncTable, "take_row_ids") as take:
        assert len(await query.to_arrow()) >= 5
    take.assert_not_called()
    assert "Final ordered take" not in await query.explain_plan()


def test_hybrid_rrf_subclass_keeps_payload_candidates(wide_hybrid_table, monkeypatch):
    class PayloadReranker(RRFReranker):
        def rerank_hybrid(self, query, vector_results, fts_results):
            assert vector_results["payload"].null_count < len(vector_results)
            assert fts_results["payload"].null_count < len(fts_results)
            return super().rerank_hybrid(query, vector_results, fts_results)

    with mock.patch.object(LanceTable, "take_row_ids") as take:
        result = (
            wide_hybrid_table.search(query_type="hybrid")
            .vector([1.0, 0.0])
            .text("alpha")
            .limit(5)
            .rerank(PayloadReranker())
            .to_arrow()
        )
    assert len(result) == 5
    take.assert_not_called()


def test_hybrid_rrf_reuses_embedding_cache_for_pinned_metadata(tmp_path, monkeypatch):
    registry = get_registry()

    @registry.register("test-hybrid-rrf-cache")
    class CountingEmbedding(TextEmbeddingFunction):
        coordinate: float

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [[self.coordinate, 0.0] for _ in texts]

    def embedding_metadata(coordinate):
        return registry.get_table_metadata(
            [
                EmbeddingFunctionConfig(
                    source_column="text",
                    vector_column="vector",
                    function=CountingEmbedding.create(coordinate=coordinate),
                )
            ]
        )

    data = pa.table(
        {
            "text": ["alpha", "beta"],
            "vector": pa.array([[0.0, 0.0], [10.0, 0.0]], pa.list_(pa.float32(), 2)),
        }
    )
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "hybrid_model", data.replace_schema_metadata(embedding_metadata(0))
    )
    table.create_index("text", config=FTS())
    query = table.search("unmatched", query_type="hybrid").limit(1)
    explicit = (
        table.search(query_type="hybrid").vector("unmatched").text("unmatched").limit(1)
    )
    original = registry._restore
    loaded = []

    def restore(name, args):
        loaded.append(args["coordinate"])
        return original(name, args)

    monkeypatch.setattr(registry, "_restore", restore)
    assert query.to_arrow()["text"].to_pylist() == ["alpha"]
    assert explicit.to_arrow()["text"].to_pylist() == ["alpha"]
    assert explicit.to_batches().read_all()["text"].to_pylist() == ["alpha"]
    assert loaded == [0]

    pin = table._pin_current_snapshot

    def pin_before_metadata_change():
        pinned = pin()
        updated = db.create_table(
            "hybrid_model",
            data.replace_schema_metadata(embedding_metadata(10)),
            mode="overwrite",
        )
        updated.create_index("text", config=FTS())
        table.checkout_latest()
        return pinned

    with monkeypatch.context() as concurrent_update:
        concurrent_update.setattr(
            table, "_pin_current_snapshot", pin_before_metadata_change
        )
        assert explicit.to_arrow()["text"].to_pylist() == ["alpha"]
    assert query.to_arrow()["text"].to_pylist() == ["beta"]
    assert loaded == [0, 10]


@pytest.mark.parametrize("reranker", [None, LinearCombinationReranker()])
@pytest.mark.parametrize(
    ("limit", "offset", "expected"),
    [
        (2**32 - 1, 1, ["a", "cat", "b"]),
        (10, 2**32 - 1, []),
    ],
)
def test_hybrid_query_large_limit_with_offset(
    sync_table: Table, reranker, limit, offset, expected
):
    query = (
        sync_table.search(query_type="hybrid")
        .vector([0.0, 0.4])
        .text("dog")
        .limit(limit)
        .offset(offset)
    )
    if reranker is not None:
        query = query.rerank(reranker)

    result = query.to_arrow()

    assert result["text"].to_pylist() == expected


@pytest.mark.parametrize("kind", ["fts", "reranked_fts", "hybrid"])
@pytest.mark.parametrize("empty", [False, True])
def test_sync_ranked_to_batches(tmp_path, kind, empty):
    table = lancedb.connect(tmp_path).create_table(
        "docs",
        pa.table(
            {
                "id": [0, 1, 2, 3],
                "text": [
                    "dog dog dog",
                    "dog dog walker",
                    "dog walker",
                    "dog walker park town",
                ],
                "vector": pa.array(
                    [[0.0, 0.0], [0.1, 0.0], [0.2, 0.0], [0.3, 0.0]],
                    type=pa.list_(pa.float32(), 2),
                ),
            }
        ),
    )
    table.create_index("text", config=FTS())
    if kind == "hybrid":
        query = table.search(query_type="hybrid").vector([0.0, 0.0]).text("dog")
    else:
        query = table.search("dog", query_type="fts", fts_columns="text")
        if kind == "reranked_fts":
            query = query.rerank(RRFReranker())
    query = query.where("id >= 4" if empty else "id > 0").select(["id"])
    query = query.offset(1).limit(2)
    expected = query.to_arrow()

    reader = query.to_batches(1)

    assert isinstance(reader, pa.RecordBatchReader)
    batches = list(reader)
    assert sum(batch.num_rows for batch in batches) == (0 if empty else 2)
    assert all(batch.num_rows <= 1 for batch in batches)
    assert pa.Table.from_batches(batches, schema=reader.schema).equals(expected)


def test_hybrid_query_top_result_stable_across_limits(tmpdir_factory):
    # Regression test for #4758: the top result of a hybrid search must not
    # depend on `limit`. Each side used to fetch only `limit + offset` rows
    # before fusion, so asking for fewer results could return a different
    # first result instead of just a shorter list.
    rng = np.random.default_rng(0)
    random.seed(0)
    words = "alpha beta gamma delta epsilon zeta eta theta iota kappa".split()
    rows = [
        {
            "id": i,
            "text": " ".join(random.choice(words) for _ in range(12)),
            "vector": rng.random(16).astype("float32"),
        }
        for i in range(300)
    ]
    tmp_path = str(tmpdir_factory.mktemp("data"))
    table = lancedb.connect(tmp_path).create_table("t", data=rows)
    table.create_fts_index("text", with_position=False)

    query_vec = rng.random(16).astype("float32")

    def top_id(limit):
        result = (
            table.search(query_type="hybrid")
            .vector(query_vec)
            .text("alpha beta gamma")
            .limit(limit)
            .to_list()
        )
        assert len(result) == limit
        return result[0]["id"]

    assert top_id(1) == top_id(3) == top_id(10)


@pytest.mark.asyncio
async def test_async_hybrid_query_top_result_stable_across_limits(tmpdir_factory):
    # Async mirror of test_hybrid_query_top_result_stable_across_limits:
    # regression test for #4758. The top result of a hybrid search must not
    # depend on `limit`. The async path previously had no behavioral
    # assertion for this — only the explain-plan fetch=50 check — so a
    # regression on this side would have slipped through.
    rng = np.random.default_rng(0)
    random.seed(0)
    words = "alpha beta gamma delta epsilon zeta eta theta iota kappa".split()
    rows = [
        {
            "id": i,
            "text": " ".join(random.choice(words) for _ in range(12)),
            "vector": rng.random(16).astype("float32"),
        }
        for i in range(300)
    ]
    tmp_path = str(tmpdir_factory.mktemp("data"))
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("t", data=rows)
    await table.create_index("text", config=FTS(with_position=False))

    query_vec = rng.random(16).astype("float32")

    async def top_id(limit):
        result = await (
            table.query()
            .nearest_to(query_vec)
            .nearest_to_text("alpha beta gamma")
            .limit(limit)
            .to_list()
        )
        assert len(result) == limit
        return result[0]["id"]

    assert await top_id(1) == await top_id(3) == await top_id(10)


@pytest.mark.parametrize(
    "query_vector",
    [
        pytest.param((0.0, 0.4), id="tuple"),
        pytest.param(pa.array([0.0, 0.4], type=pa.float32()), id="pa-array"),
        pytest.param(
            pa.chunked_array([[0.0], [0.4]], type=pa.float32()), id="pa-chunked-array"
        ),
    ],
)
def test_hybrid_query_accepts_every_vector_container(sync_table: Table, query_vector):
    # Vector search and the async hybrid API both accept tuples and pyarrow
    # arrays for the query vector (``VEC`` in ``lancedb/common.py``), so the
    # sync hybrid builder must accept them too.
    expected = (
        sync_table.search(query_type="hybrid")
        .vector([0.0, 0.4])
        .text("dog")
        .limit(2)
        .with_row_id(True)
        .to_arrow()
    )

    result = (
        sync_table.search(query_type="hybrid")
        .vector(query_vector)
        .text("dog")
        .limit(2)
        .with_row_id(True)
        .to_arrow()
    )

    assert result["_rowid"].to_pylist() == expected["_rowid"].to_pylist()


def test_hybrid_query_default_limit(sync_table: Table):
    # The vector and FTS legs match disjoint rows, so fusing their results
    # yields more rows than the default limit.
    new_rows = []
    # Distinct distances and document lengths avoid ties in either leg,
    # so comparing offset windows does not depend on tie ordering.
    for i in range(20):
        coordinate = 0.11 + i * 0.001
        new_rows.append({"text": "close_vec", "vector": [coordinate, coordinate]})
        new_rows.append(
            {"text": "dog " + "padding " * (i + 1), "vector": [50.0 + i, 50.0 + i]}
        )
    sync_table.add(new_rows)

    def query():
        return (
            sync_table.search(query_type="hybrid")
            .vector([0.1, 0.1])
            .text("dog")
            .with_row_id(True)
        )

    # Like the async hybrid query, the default limit is 10.
    result = query().to_arrow()
    assert len(result) == 10

    # The offset window is taken after the default limit is applied.
    full = query().limit(15).to_arrow()
    offset_result = query().offset(5).to_arrow()
    assert offset_result["_rowid"].to_pylist() == full["_rowid"].to_pylist()[5:]


def test_hybrid_query_minimum_nprobes_zero_raises(sync_table: Table):
    # minimum_nprobes(0) must raise the same validation error a plain vector
    # query raises, not silently no-op because 0 is falsy.
    with pytest.raises(ValueError, match="minimum_nprobes must be greater than 0"):
        (
            sync_table.search(query_type="hybrid")
            .vector([0.0, 0.4])
            .text("dog")
            .minimum_nprobes(0)
            .to_arrow()
        )


def test_hybrid_query_nprobes_remains_independent(sync_table: Table):
    query = sync_table.search(query_type="hybrid").nprobes(20)

    assert query._nprobes == 20
    assert query._minimum_nprobes is None
    assert query._maximum_nprobes is None

    query = query.minimum_nprobes(5).nprobes(20)

    assert query._nprobes == 20
    assert query._minimum_nprobes == 5
    assert query._maximum_nprobes is None


def test_hybrid_query_distance_range(sync_table: Table):
    reranker = RRFReranker(return_score="all")
    result = (
        sync_table.search(query_type="hybrid")
        .vector([0.0, 0.4])
        .text("cat and dog")
        .distance_range(lower_bound=0.2, upper_bound=0.5)
        .rerank(reranker)
        .limit(2)
        .to_arrow()
    )
    assert len(result) == 2
    print(result)
    for dist in result["_distance"]:
        if dist.is_valid:
            assert 0.2 <= dist.as_py() <= 0.5


def test_hybrid_query_applies_zero_upper_distance_bound(sync_table: Table):
    result = (
        sync_table.search(query_type="hybrid")
        .vector([0.0, 0.4])
        .text("elephant")
        .distance_range(upper_bound=0.0)
        .rerank(RRFReranker(return_score="all"))
        .limit(4)
        .to_arrow()
    )

    assert len(result) == 0


@pytest.mark.asyncio
async def test_hybrid_query_distance_range_async(table: AsyncTable):
    reranker = RRFReranker(return_score="all")
    result = await (
        table.query()
        .nearest_to([0.0, 0.4])
        .nearest_to_text("cat and dog")
        .distance_range(lower_bound=0.2, upper_bound=0.5)
        .rerank(reranker)
        .limit(2)
        .to_arrow()
    )
    assert len(result) == 2
    for dist in result["_distance"]:
        if dist.is_valid:
            assert 0.2 <= dist.as_py() <= 0.5


@pytest.mark.asyncio
async def test_explain_plan(table: AsyncTable):
    plan = await (
        table.query().nearest_to_text("dog").nearest_to([0.1, 0.1]).explain_plan(True)
    )

    assert "KNNVectorDistance" in plan
    assert "LanceRead" in plan


@pytest.mark.asyncio
async def test_analyze_plan(table: AsyncTable):
    res = await (
        table.query().nearest_to_text("dog").nearest_to([0.1, 0.1]).analyze_plan()
    )

    assert "AnalyzeExec" in res
    assert "metrics=" in res


def test_hybrid_phrase_query_is_preserved_in_analyze_plan():
    table = mock.Mock()
    analyzed_queries = []
    distributed_metric_modes = []

    def capture_query(query, *, distributed_metrics="aggregate"):
        analyzed_queries.append(query)
        distributed_metric_modes.append(distributed_metrics)
        return ""

    table._analyze_plan.side_effect = capture_query

    (
        LanceHybridQueryBuilder(table)
        .vector([0.1, 0.2])
        .text("puppy runs")
        .phrase_query()
        .analyze_plan(distributed_metrics="full")
    )

    assert len(analyzed_queries) == 2
    assert analyzed_queries[1].full_text_query.query == PhraseQuery("puppy runs")
    assert distributed_metric_modes == ["full", "full"]


@pytest.fixture
def table_with_id(tmpdir_factory) -> Table:
    tmp_path = str(tmpdir_factory.mktemp("data"))
    db = lancedb.connect(tmp_path)
    data = pa.table(
        {
            "id": pa.array([1, 2, 3, 4], type=pa.int64()),
            "text": pa.array(["a", "b", "cat", "dog"]),
            "vector": pa.array(
                [[0.1, 0.1], [2, 2], [-0.1, -0.1], [0.5, -0.5]],
                type=pa.list_(pa.float32(), list_size=2),
            ),
        }
    )
    table = db.create_table("test_with_id", data)
    table.create_fts_index("text", with_position=False)
    return table


def test_hybrid_prefilter_explain_plan(table_with_id: Table):
    """
    Verify that the prefilter logic is not inverted in LanceHybridQueryBuilder.
    """
    plan_prefilter = (
        table_with_id.search(query_type="hybrid")
        .vector([0.0, 0.0])
        .text("dog")
        .where("id = 1", prefilter=True)
        .limit(2)
        .explain_plan(verbose=True)
    )

    plan_postfilter = (
        table_with_id.search(query_type="hybrid")
        .vector([0.0, 0.0])
        .text("dog")
        .where("id = 1", prefilter=False)
        .limit(2)
        .explain_plan(verbose=True)
    )

    # prefilter=True: filter is pushed into the LanceRead scan.
    # The FTS sub-plan exposes this as "full_filter=id = Int64(1)" inside LanceRead.
    assert "full_filter=id = Int64(1)" in plan_prefilter, (
        f"Should push the filter into the scan.\nPlan:\n{plan_prefilter}"
    )

    # prefilter=False: filter is applied as a separate FilterExec after the search.
    # The filter must NOT be embedded in the scan.
    assert "full_filter=id = Int64(1)" not in plan_postfilter, (
        f"Should NOT push the filter into the scan.\nPlan:\n{plan_postfilter}"
    )


def test_normalize_scores():
    cases = [
        (pa.array([0.1, 0.4]), pa.array([0.0, 1.0])),
        (pa.array([2.0, 10.0, 20.0]), pa.array([0.0, 8.0 / 18.0, 1.0])),
        (pa.array([0.0, 0.0, 0.0]), pa.array([0.0, 0.0, 0.0])),
        (pa.array([10.0, 9.9999999999999]), pa.array([0.0, 0.0])),
    ]

    for input, expected in cases:
        for invert in [True, False]:
            result = LanceHybridQueryBuilder._normalize_scores(input, invert)

            if invert:
                expected = pc.subtract(1.0, expected)

            assert pc.equal(result, expected), (
                f"Expected {expected} but got {result} for invert={invert}"
            )


@pytest.mark.parametrize(
    "scores, tie_value, expected",
    [
        ([0.0, 0.25, 1.0, math.inf], 0.0, [0.0, 0.125, 0.5, 1.0]),
        ([-math.inf, 0.0, 1.0], 0.0, [0.0, 0.5, 1.0]),
        ([-math.inf, 1e20, math.inf], 0.0, [0.0, 0.5, 1.0]),
        ([math.inf, math.inf], 0.0, [0.0, 0.0]),
        ([-math.inf, -math.inf], 1.0, [1.0, 1.0]),
        ([None, math.nan, 0.0, math.inf], 0.0, [None, math.nan, 0.0, 1.0]),
        # The range of these finite scores overflows
        ([-2.56e38, 0.0, 2.56e38], 0.0, [0.0, 0.5, 1.0]),
    ],
)
def test_normalize_infinite_scores(scores, tie_value, expected):
    scores = pa.array(scores, pa.float32())
    for scores in [scores, pa.chunked_array([scores[:1], scores[1:]])]:
        result = LanceHybridQueryBuilder._normalize_scores(scores, tie_value=tie_value)
        assert result.type == pa.float32()
        assert result.to_pylist() == pytest.approx(expected, nan_ok=True)


@pytest.mark.parametrize("normalize", ["score", "rank"])
@pytest.mark.parametrize("container", ["list", "numpy", "arrow"])
def test_hybrid_batch_restores_distances_per_query(mem_db, normalize, container):
    from lancedb.rerankers import LinearCombinationReranker

    table = mem_db.create_table(
        "docs",
        [
            {"text": "apple", "vector": [0.0, 0.0]},
            {"text": "pear", "vector": [3.0, 0.0]},
        ],
    )
    table.create_index("text", config=FTS())

    vectors = [[3.0, 4.0], [0.0, 0.0]]
    if container == "numpy":
        vectors = np.array(vectors, dtype=np.float32)
    elif container == "arrow":
        vectors = pa.array(vectors, type=pa.list_(pa.float32(), 2))

    # With no text matches the reranker keeps both hits for each document.
    hits = (
        table.search(query_type="hybrid")
        .vector(vectors)
        .text("banana")
        .rerank(LinearCombinationReranker(return_score="all"), normalize=normalize)
        .limit(4)
        .to_list()
    )

    assert {(h["query_index"], h["text"]): h["_distance"] for h in hits} == {
        (0, "apple"): 25.0,
        (0, "pear"): 16.0,
        (1, "apple"): 0.0,
        (1, "pear"): 9.0,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("normalize", ["score", "rank"])
@pytest.mark.parametrize("container", ["list", "numpy", "arrow"])
async def test_async_hybrid_batch_restores_distances_per_query(normalize, container):
    from lancedb.rerankers import LinearCombinationReranker

    conn = await lancedb.connect_async("memory://")
    table = await conn.create_table(
        "async_docs_batch",
        [
            {"text": "apple", "vector": [0.0, 0.0]},
            {"text": "pear", "vector": [3.0, 0.0]},
        ],
    )
    await table.create_index("text", config=FTS())

    vectors = [[3.0, 4.0], [0.0, 0.0]]
    if container == "numpy":
        vectors = np.array(vectors, dtype=np.float32)
    elif container == "arrow":
        vectors = pa.array(vectors, type=pa.list_(pa.float32(), 2))

    hits = await (
        table.vector_search(vectors)
        .nearest_to_text("banana")
        .rerank(LinearCombinationReranker(return_score="all"), normalize=normalize)
        .limit(4)
        .to_list()
    )

    assert {(h["query_index"], h["text"]): h["_distance"] for h in hits} == {
        (0, "apple"): 25.0,
        (0, "pear"): 16.0,
        (1, "apple"): 0.0,
        (1, "pear"): 9.0,
    }


BATCHED_HYBRID_DOCS = [
    {"id": 0, "text": "red apple", "vector": [0.0, 0.0]},
    {"id": 1, "text": "green apple", "vector": [10.0, 10.0]},
    {"id": 2, "text": "banana", "vector": [10.0, 10.1]},
]
BATCHED_HYBRID_RERANKERS = [
    pytest.param(RRFReranker, id="rrf"),
    pytest.param(LinearCombinationReranker, id="linear"),
    pytest.param(MRRReranker, id="mrr"),
]


def _hits_per_query(hits):
    per_query = {}
    for hit in hits:
        per_query.setdefault(hit["query_index"], []).append(hit["id"])
    return per_query


@pytest.mark.parametrize("reranker", BATCHED_HYBRID_RERANKERS)
def test_hybrid_batch_fuses_each_query_vector(mem_db, reranker):
    # Both text matches are fused with every query vector, not only the first.
    table = mem_db.create_table("docs", BATCHED_HYBRID_DOCS)
    table.create_index("text", config=FTS())

    query = (
        table.search(query_type="hybrid")
        .vector([[0.0, 0.0], [10.0, 10.0]])
        .text("apple")
        .rerank(reranker())
        .select(["id"])
    )

    per_query = _hits_per_query(query.limit(10).to_list())
    assert sorted(per_query) == [0, 1]
    assert per_query[0][0] == 0
    assert per_query[1][0] == 1
    assert sorted(per_query[0]) == sorted(per_query[1]) == [0, 1, 2]

    # Like a batched vector search, the limit applies to each query.
    per_query = _hits_per_query(query.limit(2).to_list())
    assert {index: len(ids) for index, ids in per_query.items()} == {0: 2, 1: 2}


@pytest.mark.asyncio
@pytest.mark.parametrize("reranker", BATCHED_HYBRID_RERANKERS)
async def test_async_hybrid_batch_fuses_each_query_vector(reranker):
    conn = await lancedb.connect_async("memory://")
    table = await conn.create_table("async_docs_batch_fused", BATCHED_HYBRID_DOCS)
    await table.create_index("text", config=FTS())

    hits = await (
        table.vector_search([[0.0, 0.0], [10.0, 10.0]])
        .nearest_to_text("apple")
        .rerank(reranker())
        .select(["id"])
        .limit(10)
        .to_list()
    )

    per_query = _hits_per_query(hits)
    assert sorted(per_query) == [0, 1]
    assert per_query[0][0] == 0
    assert per_query[1][0] == 1


EMPTY_VECTOR_LEG_DOCS = [
    {"id": 0, "text": "apple", "vector": [0.0, 0.0]},
    {"id": 1, "text": "apple", "vector": [10.0, 10.0]},
]
EMPTY_VECTOR_LEG_BATCHES = [
    # The second query vector finds nothing within the distance range.
    pytest.param([[0.0, 0.0], [100.0, 100.0]], {0: [0, 1], 1: [0, 1]}, id="partial"),
    # No query vector finds anything, so only the text matches remain.
    pytest.param([[100.0, 100.0], [200.0, 200.0]], {0: [0, 1], 1: [0, 1]}, id="all"),
]


@pytest.mark.parametrize("vectors,expected", EMPTY_VECTOR_LEG_BATCHES)
@pytest.mark.parametrize("reranker", BATCHED_HYBRID_RERANKERS)
def test_hybrid_batch_keeps_queries_without_vector_hits(
    mem_db, reranker, vectors, expected
):
    table = mem_db.create_table("docs", EMPTY_VECTOR_LEG_DOCS)
    table.create_index("text", config=FTS())

    hits = (
        table.search(query_type="hybrid")
        .vector(vectors)
        .text("apple")
        .distance_range(upper_bound=1.0)
        .rerank(reranker())
        .select(["id"])
        .limit(10)
        .to_list()
    )

    per_query = _hits_per_query(hits)
    assert {index: sorted(ids) for index, ids in per_query.items()} == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("vectors,expected", EMPTY_VECTOR_LEG_BATCHES)
@pytest.mark.parametrize("reranker", BATCHED_HYBRID_RERANKERS)
async def test_async_hybrid_batch_keeps_queries_without_vector_hits(
    reranker, vectors, expected
):
    conn = await lancedb.connect_async("memory://")
    table = await conn.create_table("async_docs_empty_leg", EMPTY_VECTOR_LEG_DOCS)
    await table.create_index("text", config=FTS())

    hits = await (
        table.vector_search(vectors)
        .nearest_to_text("apple")
        .distance_range(upper_bound=1.0)
        .rerank(reranker())
        .select(["id"])
        .limit(10)
        .to_list()
    )

    per_query = _hits_per_query(hits)
    assert {index: sorted(ids) for index, ids in per_query.items()} == expected


class _DropVectorReranker(Reranker):
    """Returns float64 scores and leaves out the vector column."""

    def rerank_hybrid(self, query, vector_results, fts_results):
        merged = self.merge_results(vector_results, fts_results)
        merged = merged.drop_columns(["vector", "_distance"])
        return merged.append_column("_relevance_score", pa.array([1.0] * len(merged)))


def test_hybrid_batch_ignores_columns_of_empty_queries(mem_db):
    table = mem_db.create_table("docs", EMPTY_VECTOR_LEG_DOCS)
    table.create_index("text", config=FTS())

    query = (
        table.search(query_type="hybrid")
        # The second query vector finds nothing, and neither does the text.
        .vector([[0.0, 0.0], [100.0, 100.0]])
        .text("cherry")
        .distance_range(upper_bound=1.0)
        .rerank(_DropVectorReranker())
    )
    result = query.to_arrow()

    assert _hits_per_query(result.to_pylist()) == {0: [0]}
    assert result["_relevance_score"].to_pylist() == [1.0]
    assert "vector" not in result.column_names

    # The offset skips the only hit.
    assert query.offset(1).to_arrow().schema == result.schema


def test_hybrid_without_hits_with_nested_extension_column(mem_db):
    tensor = pa.fixed_shape_tensor(pa.float32(), [2])
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("text", pa.string()),
            ("vector", pa.list_(pa.float32(), 2)),
            ("nested", pa.struct([("t", tensor)])),
        ]
    )
    table = mem_db.create_table("docs", schema=schema)
    table.add(EMPTY_VECTOR_LEG_DOCS)
    table.create_index("text", config=FTS())

    query = (
        table.search(query_type="hybrid", vector_column_name="vector")
        .vector([0.0, 0.0])
        .text("cherry")
    )

    assert query.where("id < 0").to_arrow().num_rows == 0
    query = table.search(query_type="hybrid", vector_column_name="vector")
    query = query.vector([0.0, 0.0]).text("apple").offset(50)
    assert query.to_arrow().num_rows == 0


def test_partition_by_query_index_edge_cases():
    # Empty table returns empty dict.
    empty = pa.table(
        {
            "query_index": pa.array([], type=pa.int32()),
            "id": pa.array([], type=pa.int64()),
        }
    )
    assert _partition_by_query_index(empty) == {}

    # All-null query_index drops every row and returns empty dict.
    all_null = pa.table(
        {
            "query_index": pa.array([None, None], type=pa.int32()),
            "id": pa.array([1, 2], type=pa.int64()),
        }
    )
    assert _partition_by_query_index(all_null) == {}

    # Contiguous descending runs stay grouped without query_index.
    contig = pa.table(
        {
            "query_index": pa.array([2, 2, 0, 0], type=pa.int32()),
            "id": pa.array([10, 11, 20, 21], type=pa.int64()),
        }
    )
    parts = _partition_by_query_index(contig)
    assert list(parts.keys()) == [2, 0]
    assert parts[2].column_names == ["id"]
    assert parts[2]["id"].to_pylist() == [10, 11]
    assert parts[0]["id"].to_pylist() == [20, 21]

    # Interleaved rows with nulls and multiple chunks preserve intra-query order.
    interleaved = pa.concat_tables(
        [
            pa.table(
                {
                    "query_index": pa.array([1, None, 0, 1], type=pa.int32()),
                    "id": pa.array([10, 99, 20, 11], type=pa.int64()),
                }
            ),
            pa.table(
                {
                    "query_index": pa.array([0, 1], type=pa.int32()),
                    "id": pa.array([21, 12], type=pa.int64()),
                }
            ),
        ]
    )
    parts = _partition_by_query_index(interleaved)
    assert sorted(parts.keys()) == [0, 1]
    assert parts[0]["id"].to_pylist() == [20, 21]
    assert parts[1]["id"].to_pylist() == [10, 11, 12]

    # Non-integer query_index fallback preserves intra-query order and drops nulls.
    non_int = pa.table(
        {
            "query_index": pa.array(["b", None, "a", "b"], type=pa.string()),
            "id": pa.array([1, 2, 3, 4], type=pa.int64()),
        }
    )
    parts = _partition_by_query_index(non_int)
    assert parts["a"]["id"].to_pylist() == [3]
    assert parts["b"]["id"].to_pylist() == [1, 4]

    # Single-row input hits the n == 1 fast path.
    single_row = pa.table(
        {
            "query_index": pa.array([7], type=pa.uint32()),
            "id": pa.array([42], type=pa.int64()),
        }
    )
    parts = _partition_by_query_index(single_row)
    assert list(parts.keys()) == [7]
    assert parts[7].column_names == ["id"]
    assert parts[7]["id"].to_pylist() == [42]

    # Unsigned uint32 interleaved runs preserve intra-query order and exact keys.
    u32 = pa.table(
        {
            "query_index": pa.array([2, 0, 2, 0], type=pa.uint32()),
            "id": pa.array([10, 20, 11, 21], type=pa.int64()),
        }
    )
    parts = _partition_by_query_index(u32)
    assert sorted(parts.keys()) == [0, 2]
    assert parts[0]["id"].to_pylist() == [20, 21]
    assert parts[2]["id"].to_pylist() == [10, 11]

    # Unsigned uint64 keys above 2**63 - 1 keep exact Python int values.
    big_a = 2**63 + 5
    big_b = 2**64 - 1
    u64 = pa.table(
        {
            "query_index": pa.array([big_b, big_a, big_b], type=pa.uint64()),
            "id": pa.array([1, 2, 3], type=pa.int64()),
        }
    )
    parts = _partition_by_query_index(u64)
    assert sorted(parts.keys()) == [big_a, big_b]
    assert parts[big_a]["id"].to_pylist() == [2]
    assert parts[big_b]["id"].to_pylist() == [1, 3]

    # Dictionary-encoded query_index uses fallback, drops nulls, preserves order.
    dict_keys = pa.array(["b", None, "a", "b"], type=pa.string()).dictionary_encode()
    dict_table = pa.table(
        {
            "query_index": dict_keys,
            "id": pa.array([10, 20, 30, 40], type=pa.int64()),
        }
    )
    parts = _partition_by_query_index(dict_table)
    assert sorted(parts.keys()) == ["a", "b"]
    assert parts["a"].column_names == ["id"]
    assert parts["a"]["id"].to_pylist() == [30]
    assert parts["b"]["id"].to_pylist() == [10, 40]


@pytest.mark.parametrize("normalize", ["score", "rank"])
@pytest.mark.parametrize("return_score", ["all", "relevance"])
def test_combine_hybrid_batched_contiguous_interleaved_missing_and_null(
    normalize, return_score
):
    fts_results = pa.table(
        {
            "id": pa.array([0, 1, 2], type=pa.int64()),
            "_rowid": pa.array([0, 1, 2], type=pa.uint64()),
            "_score": pa.array([3.0, 2.0, 1.0], type=pa.float32()),
        }
    )
    # Query 1 is missing from vector_results; one row has null query_index.
    contiguous_vec = pa.table(
        {
            "query_index": pa.array([0, 0, 2, 2, None], type=pa.int32()),
            "id": pa.array([0, 1, 2, 1, 0], type=pa.int64()),
            "_rowid": pa.array([0, 1, 2, 1, 0], type=pa.uint64()),
            "_distance": pa.array([0.1, 0.5, 0.2, 0.4, 0.0], type=pa.float32()),
        }
    )
    interleaved_vec = pa.table(
        {
            "query_index": pa.array([2, None, 0, 2, 0], type=pa.int32()),
            "id": pa.array([2, 0, 0, 1, 1], type=pa.int64()),
            "_rowid": pa.array([2, 0, 0, 1, 1], type=pa.uint64()),
            "_distance": pa.array([0.2, 0.0, 0.1, 0.4, 0.5], type=pa.float32()),
        }
    )
    reranker = LinearCombinationReranker(return_score=return_score)

    contig_out = LanceHybridQueryBuilder._combine_hybrid_results(
        fts_results=fts_results,
        vector_results=contiguous_vec,
        norm=normalize,
        fts_query="apple",
        reranker=reranker,
        limit=10,
        with_row_ids=True,
        batched_vector_query=True,
        num_query_vectors=3,
    )
    inter_out = LanceHybridQueryBuilder._combine_hybrid_results(
        fts_results=fts_results,
        vector_results=interleaved_vec,
        norm=normalize,
        fts_query="apple",
        reranker=reranker,
        limit=10,
        with_row_ids=True,
        batched_vector_query=True,
        num_query_vectors=3,
    )

    assert contig_out.equals(inter_out)
    assert sorted(set(contig_out["query_index"].to_pylist())) == [0, 1, 2]
    if return_score == "all":
        assert "_score" in contig_out.column_names
        assert "_distance" in contig_out.column_names
    else:
        assert "_score" not in contig_out.column_names
        assert "_distance" not in contig_out.column_names

    # Missing slot with num_query_vectors=None omits missing/null queries.
    inferred_out = LanceHybridQueryBuilder._combine_hybrid_results(
        fts_results=fts_results,
        vector_results=interleaved_vec,
        norm=normalize,
        fts_query="apple",
        reranker=reranker,
        limit=10,
        with_row_ids=True,
        batched_vector_query=True,
        num_query_vectors=None,
    )
    assert sorted(set(inferred_out["query_index"].to_pylist())) == [0, 2]

    # Empty batch keeps the existing concat_tables ValueError.
    with pytest.raises(ValueError, match="at least one table"):
        LanceHybridQueryBuilder._combine_hybrid_results(
            fts_results=fts_results,
            vector_results=contiguous_vec,
            norm=normalize,
            fts_query="apple",
            reranker=reranker,
            limit=10,
            with_row_ids=True,
            batched_vector_query=True,
            num_query_vectors=0,
        )


def test_combine_hybrid_interleaved_preserves_intra_query_order():
    class _RecordingReranker(Reranker):
        def __init__(self):
            super().__init__()
            self.seen_vector_ids = []

        def rerank_hybrid(self, query, vector_results, fts_results):
            self.seen_vector_ids.append(vector_results["id"].to_pylist())
            return vector_results.append_column(
                "_relevance_score",
                pa.array([1.0] * vector_results.num_rows, type=pa.float32()),
            )

    fts_results = pa.table(
        {
            "id": pa.array([100], type=pa.int64()),
            "_rowid": pa.array([100], type=pa.uint64()),
            "_score": pa.array([1.0], type=pa.float32()),
        }
    )
    # Tied distances ensure ordering comes strictly from input row order.
    interleaved = pa.table(
        {
            "query_index": pa.array([1, 0, 1, 0, 1], type=pa.int32()),
            "id": pa.array([10, 20, 11, 21, 12], type=pa.int64()),
            "_rowid": pa.array([10, 20, 11, 21, 12], type=pa.uint64()),
            "_distance": pa.array([0.5, 0.5, 0.5, 0.5, 0.5], type=pa.float32()),
        }
    )
    reranker = _RecordingReranker()
    LanceHybridQueryBuilder._combine_hybrid_results(
        fts_results=fts_results,
        vector_results=interleaved,
        norm="score",
        fts_query="apple",
        reranker=reranker,
        limit=10,
        with_row_ids=True,
        batched_vector_query=True,
        num_query_vectors=2,
    )
    assert reranker.seen_vector_ids == [[20, 21], [10, 11, 12]]


@pytest.mark.parametrize("normalize", ["score", "rank"])
def test_combine_hybrid_normalizes_fts_once_per_batch(monkeypatch, normalize):
    num_queries = 6
    fts_rows = 4
    fts_results = pa.table(
        {
            "id": pa.array(range(fts_rows), type=pa.int64()),
            "_rowid": pa.array(range(fts_rows), type=pa.uint64()),
            "_score": pa.array([4.0, 3.0, 2.0, 1.0], type=pa.float32()),
        }
    )
    vec_rows = [
        (qi, qi * 10 + offset, float(offset))
        for qi in range(num_queries)
        for offset in range(3)
    ]
    vector_results = pa.table(
        {
            "query_index": pa.array([r[0] for r in vec_rows], type=pa.int32()),
            "id": pa.array([r[1] for r in vec_rows], type=pa.int64()),
            "_rowid": pa.array([r[1] for r in vec_rows], type=pa.uint64()),
            "_distance": pa.array([r[2] for r in vec_rows], type=pa.float32()),
        }
    )

    orig_norm = LanceHybridQueryBuilder._normalize_scores
    orig_rank = LanceHybridQueryBuilder._rank
    fts_norm_calls = 0
    fts_rank_calls = 0

    def spy_normalize(scores, invert=False, tie_value=0.0):
        nonlocal fts_norm_calls
        if tie_value == 1.0:
            fts_norm_calls += 1
        return orig_norm(scores, invert=invert, tie_value=tie_value)

    def spy_rank(results, column, ascending=True):
        nonlocal fts_rank_calls
        if column == "_score":
            fts_rank_calls += 1
        return orig_rank(results, column, ascending=ascending)

    monkeypatch.setattr(LanceHybridQueryBuilder, "_normalize_scores", spy_normalize)
    monkeypatch.setattr(LanceHybridQueryBuilder, "_rank", spy_rank)

    LanceHybridQueryBuilder._combine_hybrid_results(
        fts_results=fts_results,
        vector_results=vector_results,
        norm=normalize,
        fts_query="apple",
        reranker=LinearCombinationReranker(return_score="all"),
        limit=5,
        with_row_ids=True,
        batched_vector_query=True,
        num_query_vectors=num_queries,
    )

    assert fts_norm_calls == 1
    assert fts_rank_calls == (1 if normalize == "rank" else 0)


@pytest.mark.parametrize("normalize", ["score", "rank"])
@pytest.mark.parametrize("return_score", ["all", "relevance"])
def test_hybrid_batch_matches_single_queries_sync(mem_db, normalize, return_score):
    table = mem_db.create_table("docs_batch_parity", BATCHED_HYBRID_DOCS)
    table.create_index("text", config=FTS())
    vectors = [[0.0, 0.0], [10.0, 10.0], [10.0, 10.1]]
    reranker = LinearCombinationReranker(return_score=return_score)

    batched = (
        table.search(query_type="hybrid")
        .vector(vectors)
        .text("apple")
        .rerank(reranker, normalize=normalize)
        .select(["id"])
        .limit(3)
        .to_arrow()
    )

    for qi, vec in enumerate(vectors):
        single = (
            table.search(query_type="hybrid")
            .vector(vec)
            .text("apple")
            .rerank(reranker, normalize=normalize)
            .select(["id"])
            .limit(3)
            .to_arrow()
        )
        got = batched.filter(pc.equal(batched["query_index"], qi)).drop(["query_index"])
        assert got.equals(single)


@pytest.mark.asyncio
@pytest.mark.parametrize("normalize", ["score", "rank"])
@pytest.mark.parametrize("return_score", ["all", "relevance"])
async def test_hybrid_batch_matches_single_queries_async(normalize, return_score):
    conn = await lancedb.connect_async("memory://")
    table = await conn.create_table("async_docs_batch_parity", BATCHED_HYBRID_DOCS)
    await table.create_index("text", config=FTS())
    vectors = [[0.0, 0.0], [10.0, 10.0], [10.0, 10.1]]
    reranker = LinearCombinationReranker(return_score=return_score)

    batched = await (
        table.vector_search(vectors)
        .nearest_to_text("apple")
        .rerank(reranker, normalize=normalize)
        .select(["id"])
        .limit(3)
        .to_arrow()
    )

    for qi, vec in enumerate(vectors):
        single = await (
            table.vector_search(vec)
            .nearest_to_text("apple")
            .rerank(reranker, normalize=normalize)
            .select(["id"])
            .limit(3)
            .to_arrow()
        )
        got = batched.filter(pc.equal(batched["query_index"], qi)).drop(["query_index"])
        assert got.equals(single)


@pytest.mark.parametrize("payload", [[7], None])
def test_hybrid_single_vector_ignores_user_query_index_column(mem_db, payload):
    from lancedb.rerankers import LinearCombinationReranker

    schema = pa.schema(
        [
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
            pa.field(
                "query_index",
                pa.list_(pa.int64()) if isinstance(payload, list) else pa.int64(),
            ),
        ]
    )
    table = mem_db.create_table(
        "docs_user_query_index",
        pa.table(
            {"text": ["apple"], "vector": [[0.0, 0.0]], "query_index": [payload]},
            schema=schema,
        ),
    )
    table.create_index("text", config=FTS())

    result = (
        table.search(query_type="hybrid", vector_column_name="vector")
        .vector([1.0, 0.0])
        .text("banana")
        .rerank(LinearCombinationReranker(return_score="all"))
        .to_arrow()
    )

    assert result["_distance"].to_pylist() == [1.0]
    assert result["query_index"].to_pylist() == [payload]


@pytest.mark.asyncio
async def test_async_hybrid_single_vector_ignores_user_query_index_column():
    from lancedb.rerankers import LinearCombinationReranker

    conn = await lancedb.connect_async("memory://")
    table = await conn.create_table(
        "async_docs_user_query_index",
        [{"text": "apple", "vector": [0.0, 0.0], "query_index": [7]}],
    )
    await table.create_index("text", config=FTS())

    result = await (
        table.vector_search([1.0, 0.0])
        .nearest_to_text("banana")
        .rerank(LinearCombinationReranker(return_score="all"))
        .to_arrow()
    )

    assert result["_distance"].to_pylist() == [1.0]
    assert result["query_index"].to_pylist() == [[7]]


@pytest.mark.parametrize("normalize", ["score", "rank"])
def test_hybrid_single_fts_match_keeps_fts_weight(tmp_path, normalize):
    from lancedb.rerankers import LinearCombinationReranker

    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "test",
        [
            {"text": "apple banana", "vector": [0.0, 0.0]},
            {"text": "zebra unicorn", "vector": [0.1, 0.0]},
            {"text": "cherry grape", "vector": [5.0, 5.0]},
        ],
    )
    table.create_fts_index("text")

    results = (
        table.search(query_type="hybrid")
        .vector([0.0, 0.0])
        .text("zebra")
        .rerank(LinearCombinationReranker(weight=0.3), normalize=normalize)
        .limit(3)
        .to_arrow()
    )

    assert results["text"].to_pylist() == [
        "zebra unicorn",
        "apple banana",
        "cherry grape",
    ]


@pytest.mark.parametrize("normalize", ["score", "rank"])
def test_hybrid_tied_fts_matches_share_fts_weight(tmp_path, normalize):
    from lancedb.rerankers import LinearCombinationReranker

    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "test",
        [
            {"text": "zebra apple", "vector": [5.0, 5.0]},
            {"text": "zebra grape", "vector": [5.0, 5.1]},
            {"text": "cherry plum", "vector": [0.0, 0.0]},
        ],
    )
    table.create_fts_index("text")

    results = (
        table.search(query_type="hybrid")
        .vector([0.0, 0.0])
        .text("zebra")
        .rerank(LinearCombinationReranker(weight=0.3), normalize=normalize)
        .limit(3)
        .to_arrow()
    )

    # Both FTS matches have the same BM25 score, so both rank above the
    # document without the keyword.
    assert results["text"].to_pylist()[-1] == "cherry plum"


@pytest.mark.parametrize(
    "query, metric, expected",
    [
        ([1.0, 0.0], "l2", [2, 3, 0, 1]),
        ([-1e20, 0.0], "l2", [0, 1, 2, 3]),
        ([1e20, 0.0], "dot", [1, 2, 3, 0]),
    ],
)
@pytest.mark.asyncio
async def test_hybrid_search_with_infinite_distances(tmp_path, query, metric, expected):
    table = lancedb.connect(tmp_path).create_table(
        "t",
        pa.table(
            {
                "id": range(4),
                "text": ["apple a", "apple b", "apple c", "apple d"],
                "vector": pa.array(
                    [[0.0, 0.0], [1e20, 0.0], [1.0, 0.0], [1.0, 0.1]],
                    pa.list_(pa.float32(), 2),
                ),
            }
        ),
    )
    table.create_index("text", config=FTS())
    reranker = LinearCombinationReranker(return_score="all")
    results = (
        table.search(query_type="hybrid")
        .vector(query)
        .text("apple")
        .distance_type(metric)
        .rerank(reranker)
        .to_arrow()
    )
    async_table = await (await lancedb.connect_async(tmp_path)).open_table("t")
    async_results = await (
        async_table.query()
        .nearest_to(query)
        .nearest_to_text("apple")
        .distance_type(metric)
        .rerank(reranker)
        .to_arrow()
    )
    for result in [results, async_results]:
        assert result["id"].to_pylist() == expected
        assert all(map(math.isfinite, result["_relevance_score"].to_pylist()))


@pytest.mark.parametrize("column", ["_score", "_distance"])
@pytest.mark.parametrize("ascending", [True, False])
def test_rank_excludes_null_scores(column, ascending):
    scores = pa.chunked_array([[None, 2.0], [1.0, None, 2.0]])
    table = pa.table({column: scores})
    ranked = LanceHybridQueryBuilder._rank(table, column, ascending=ascending)
    expected = [None, 2.5, 1.0, None, 2.5] if ascending else [None, 1.5, 3.0, None, 1.5]
    assert ranked[column].to_pylist() == expected


def test_rank_preserves_all_null_scores():
    table = pa.table({"_score": pa.nulls(2, type=pa.float32())})
    ranked = LanceHybridQueryBuilder._rank(table, "_score")
    assert ranked["_score"].null_count == 2


def test_rank_gives_tied_scores_the_same_rank():
    table = pa.table({"_score": pa.array([0.5, 0.9, 0.5, 0.1], pa.float32())})
    ranked = LanceHybridQueryBuilder._rank(table, "_score")
    assert ranked["_score"].to_pylist() == [2.5, 4.0, 2.5, 1.0]
    ranked = LanceHybridQueryBuilder._rank(table, "_score", ascending=False)
    assert ranked["_score"].to_pylist() == [2.5, 1.0, 2.5, 4.0]


def _reference_rank(results: pa.Table, column: str, ascending: bool = True):
    """The argsort plus unique implementation that `_rank` replaced."""
    if len(results) == 0:
        return results
    values = results.column(column)
    scores = values.drop_null().to_numpy() if values.null_count else values.to_numpy()
    sort_indices = np.argsort(scores)
    if not ascending:
        sort_indices = sort_indices[::-1]
    ranks = np.empty(len(scores))
    ranks[sort_indices] = np.arange(len(scores)) + 1
    _, groups, counts = np.unique(scores, return_inverse=True, return_counts=True)
    ranks = (np.bincount(groups, weights=ranks) / counts)[groups]
    ranked = pa.array(ranks, type=pa.float32())
    if values.null_count:
        ranked = pc.replace_with_mask(
            pa.nulls(len(values), pa.float32()),
            values.is_valid().combine_chunks(),
            ranked,
        )
    return results.set_column(results.column_names.index(column), column, ranked)


def _rank_parity_inputs():
    rng = np.random.default_rng(7)
    nan = float("nan")
    yield "unique", pa.array([0.3, 0.1, 0.9, 0.5], pa.float32())
    yield "single", pa.array([0.4], pa.float32())
    yield "tied", pa.array([0.5, 0.9, 0.5, 0.1, 0.5, 0.9], pa.float32())
    yield "all_equal", pa.array([1.0] * 5, pa.float32())
    yield "nulls", pa.array([None, 2.0, 1.0, None, 2.0], pa.float32())
    yield "all_null", pa.nulls(3, pa.float32())
    yield "nan", pa.array([0.2, nan, 0.1, nan, 0.2], pa.float32())
    yield "nan_and_null", pa.array([nan, None, 0.5, nan, 0.5], pa.float32())
    yield "negative_zero", pa.array([0.0, -0.0, 1.0, -1.0], pa.float32())
    yield "float64", pa.array([0.25, 0.75, 0.25, 0.5], pa.float64())
    yield "chunked", pa.chunked_array([[None, 2.0], [1.0, None, 2.0]], pa.float32())
    yield "random_unique", pa.array(rng.random(500), pa.float32())
    yield "random_ties", pa.array(np.round(rng.random(500), 1), pa.float32())
    # Many ties across a large input.
    yield "large", pa.array(rng.integers(0, 3, 20_000).astype(np.float32))


@pytest.mark.parametrize("ascending", [True, False])
@pytest.mark.parametrize(
    "values", [pytest.param(v, id=name) for name, v in _rank_parity_inputs()]
)
def test_rank_matches_reference_implementation(values, ascending):
    table = pa.table({"_score": values})
    ranked = LanceHybridQueryBuilder._rank(table, "_score", ascending=ascending)
    expected = _reference_rank(table, "_score", ascending=ascending)
    assert ranked["_score"].type == pa.float32()
    assert ranked["_score"].to_pylist() == expected["_score"].to_pylist()


@pytest.mark.parametrize("ascending", [True, False])
def test_rank_leaves_empty_results_untouched(ascending):
    table = pa.table({"_score": pa.array([], pa.float32())})
    ranked = LanceHybridQueryBuilder._rank(table, "_score", ascending=ascending)
    assert ranked is table


@pytest.mark.parametrize("ascending", [True, False])
def test_rank_sorts_scores_once(ascending):
    table = pa.table({"_score": pa.array([0.5, 0.9, 0.5, 0.1], pa.float32())})
    with (
        mock.patch.object(np, "argsort", wraps=np.argsort) as argsort,
        mock.patch.object(np, "unique", wraps=np.unique) as unique,
    ):
        LanceHybridQueryBuilder._rank(table, "_score", ascending=ascending)
    assert argsort.call_count == 0
    assert unique.call_count == 1


def test_hybrid_query_rejects_query_with_vector(sync_table: Table):
    # Pins the full message: the space between "hybrid search." and "But" is
    # load-bearing (see the _validate_query literal concatenation).
    with pytest.raises(ValueError) as excinfo:
        sync_table.search("dog", query_type="hybrid").vector([0.5, -0.5]).to_arrow()
    assert str(excinfo.value) == (
        "You can either provide a string query in search() method "
        "or set `vector()` and `text()` explicitly for hybrid search. "
        "But not both."
    )


class _RecordingReranker(Reranker):
    """Records how many candidates each side of a hybrid query hands over."""

    def __init__(self):
        super().__init__()
        self.calls = []

    def rerank_hybrid(self, query, vector_results, fts_results):
        self.calls.append((len(vector_results), len(fts_results)))
        combined = self.merge_results(vector_results, fts_results)
        scores = pa.array([1.0] * len(combined), type=pa.float32())
        return combined.append_column("_relevance_score", scores)


@pytest.mark.parametrize("reranker", [None, RRFReranker(), _RecordingReranker()])
def test_hybrid_sub_query_limit_caps_window_at_uint32_max(reranker):
    assert _hybrid_sub_query_limit(2**32 - 2, 1, reranker) == 2**32 - 1
    assert _hybrid_sub_query_limit(2**32 - 1, 1, reranker) == 2**32 - 1
    assert _hybrid_sub_query_limit(10, 2**32 - 1, reranker) == 2**32 - 1
    assert _hybrid_sub_query_limit(2**32 - 1, 2**32 - 1, reranker) == 2**32 - 1

    assert _hybrid_sub_query_limit(1, 2**32 - 1, RRFReranker()) == 2**32 - 1


def _candidate_rows():
    rng = np.random.default_rng(0)
    return pa.table(
        {
            "id": pa.array(range(100), type=pa.int64()),
            "text": pa.array(["match"] * 100),
            "vector": pa.array(
                rng.random((100, 2)).astype("float32").tolist(),
                type=pa.list_(pa.float32(), list_size=2),
            ),
        }
    )


# The default RRF window (50 rows per side) must not turn a query that fits an
# explicit `ef` into an HNSW "ef must be greater than or equal to k" error. The
# vector side raises `ef` to cover the window; the caller's own page must still
# fit in `ef`, otherwise the query fails as it always did.
_EF_CASES = [
    pytest.param(5, 10, None, id="limit5-ef10"),
    pytest.param(10, 10, None, id="limit10-ef10"),
    pytest.param(5, 10, 2, id="limit5-ef10-refine2"),
]
_EF_TOO_SMALL = "ef must be greater than or equal to k"


@pytest.mark.parametrize(
    "limit,offset,reranker,ef,refine_factor,expected",
    [
        # Window is 50: ef is raised to window * refine_factor.
        (5, 0, None, 10, None, 50),
        (10, 0, None, 10, 0, 50),
        (5, 0, None, 10, 2, 100),
        (5, 5, RRFReranker(), 10, 1, 50),
        # ef already covers the window: unchanged.
        (5, 0, None, 50, None, 50),
        (5, 0, None, 200, 2, 200),
        # The caller's own page does not fit in ef: unchanged, so it still fails.
        (20, 0, None, 10, None, 10),
        (6, 0, None, 10, 2, 10),
        (5, 6, None, 10, None, 10),
        # No ef, an empty page, or a reranker that gets no floor: nothing to do.
        (5, 0, None, None, None, None),
        (0, 0, None, 10, None, 10),
        (5, 0, _RecordingReranker(), 10, None, 10),
    ],
)
def test_hybrid_vector_ef(limit, offset, reranker, ef, refine_factor, expected):
    assert _hybrid_vector_ef(limit, offset, reranker, ef, refine_factor) == expected


@pytest.mark.parametrize("limit,ef,refine_factor", _EF_CASES)
def test_hybrid_query_explicit_ef_with_hnsw(tmpdir_factory, limit, ef, refine_factor):
    table = lancedb.connect(str(tmpdir_factory.mktemp("data"))).create_table(
        "t", _candidate_rows()
    )
    table.create_index(
        metric="l2",
        vector_column_name="vector",
        index_type="IVF_HNSW_SQ",
        num_partitions=1,
    )
    table.create_fts_index("text", with_position=False)

    def query(limit):
        builder = (
            table.search(query_type="hybrid")
            .vector([0.5, 0.5])
            .text("match")
            .limit(limit)
            .ef(ef)
        )
        if refine_factor is not None:
            builder = builder.refine_factor(refine_factor)
        return builder

    assert len(query(limit).to_list()) == limit
    # The native KNN layer can wrap the error in a RuntimeError.
    with pytest.raises((ValueError, RuntimeError), match=_EF_TOO_SMALL):
        query(20).to_list()


@pytest.mark.asyncio
@pytest.mark.parametrize("limit,ef,refine_factor", _EF_CASES)
async def test_async_hybrid_query_explicit_ef_with_hnsw(
    tmpdir_factory, limit, ef, refine_factor
):
    db = await lancedb.connect_async(str(tmpdir_factory.mktemp("data")))
    table = await db.create_table("t", _candidate_rows())
    await table.create_index("vector", config=HnswSq(num_partitions=1))
    await table.create_index("text", config=FTS(with_position=False))

    def query(limit):
        builder = (
            table.query()
            .nearest_to([0.5, 0.5])
            .nearest_to_text("match")
            .limit(limit)
            .ef(ef)
        )
        if refine_factor is not None:
            builder = builder.refine_factor(refine_factor)
        return builder

    assert len(await query(limit).to_list()) == limit
    # The native KNN layer can wrap the error in a RuntimeError.
    with pytest.raises((ValueError, RuntimeError), match=_EF_TOO_SMALL):
        await query(20).to_list()

    # `ef` and `refine_factor` set on the vector query before it becomes a
    # hybrid query are honored too.
    builder = table.query().nearest_to([0.5, 0.5]).limit(limit).ef(ef)
    if refine_factor is not None:
        builder = builder.refine_factor(refine_factor)
    assert len(await builder.nearest_to_text("match").to_list()) == limit


def _stable_top_rows():
    rng = np.random.default_rng(0)
    random.seed(0)
    words = "alpha beta gamma delta epsilon zeta eta theta iota kappa".split()
    rows = [
        {
            "id": i,
            "text": " ".join(random.choice(words) for _ in range(12)),
            "vector": rng.random(16).astype("float32"),
        }
        for i in range(300)
    ]
    return rows, rng.random(16).astype("float32")


def test_hybrid_query_ef_ignored_without_hnsw_index(tmpdir_factory):
    # Without an HNSW index `ef` has no effect, so it must not shrink the
    # rank-fusion window: the top result stays the same across limits.
    rows, query_vec = _stable_top_rows()
    table = lancedb.connect(str(tmpdir_factory.mktemp("data"))).create_table(
        "t", data=rows
    )
    table.create_fts_index("text", with_position=False)

    def top_id(limit):
        result = (
            table.search(query_type="hybrid")
            .vector(query_vec)
            .text("alpha beta gamma")
            .limit(limit)
            .ef(1)
            .to_list()
        )
        assert len(result) == limit
        return result[0]["id"]

    assert top_id(1) == top_id(3) == top_id(10)


@pytest.mark.asyncio
async def test_async_hybrid_query_ef_ignored_without_hnsw_index(tmpdir_factory):
    rows, query_vec = _stable_top_rows()
    db = await lancedb.connect_async(str(tmpdir_factory.mktemp("data")))
    table = await db.create_table("t", data=rows)
    await table.create_index("text", config=FTS(with_position=False))

    async def top_id(limit):
        result = await (
            table.query()
            .nearest_to(query_vec)
            .nearest_to_text("alpha beta gamma")
            .limit(limit)
            .ef(1)
            .to_list()
        )
        assert len(result) == limit
        return result[0]["id"]

    assert await top_id(1) == await top_id(3) == await top_id(10)


def test_hybrid_query_custom_reranker_keeps_candidate_budget(tmpdir_factory):
    # The #4758 candidate floor only applies to the default RRF reranker.
    # Custom and model rerankers get every candidate, so they must keep
    # receiving `limit + offset` rows per side.
    db = lancedb.connect(str(tmpdir_factory.mktemp("data")))
    table = db.create_table("t", _candidate_rows())
    table.create_fts_index("text", with_position=False)

    reranker = _RecordingReranker()
    result = (
        table.search(query_type="hybrid")
        .vector([0.5, 0.5])
        .text("match")
        .rerank(reranker)
        .limit(1)
        .to_list()
    )
    assert len(result) == 1
    assert reranker.calls == [(1, 1)]

    reranker = _RecordingReranker()
    result = (
        table.search(query_type="hybrid")
        .vector([0.5, 0.5])
        .text("match")
        .rerank(reranker)
        .offset(2)
        .limit(3)
        .to_list()
    )
    assert len(result) == 3
    assert reranker.calls == [(5, 5)]


@pytest.mark.asyncio
async def test_async_hybrid_query_custom_reranker_keeps_candidate_budget(
    tmpdir_factory,
):
    # Async mirror of test_hybrid_query_custom_reranker_keeps_candidate_budget.
    db = await lancedb.connect_async(str(tmpdir_factory.mktemp("data")))
    table = await db.create_table("t", _candidate_rows())
    await table.create_index("text", config=FTS(with_position=False))

    reranker = _RecordingReranker()
    result = await (
        table.query()
        .nearest_to([0.5, 0.5])
        .nearest_to_text("match")
        .rerank(reranker)
        .limit(1)
        .to_arrow()
    )
    assert len(result) == 1
    assert reranker.calls == [(1, 1)]

    reranker = _RecordingReranker()
    result = await (
        table.query()
        .nearest_to([0.5, 0.5])
        .nearest_to_text("match")
        .rerank(reranker)
        .offset(2)
        .limit(3)
        .to_arrow()
    )
    assert len(result) == 3
    assert reranker.calls == [(5, 5)]


@pytest.mark.asyncio
async def test_hybrid_failure_drains_other_leg(table: AsyncTable, monkeypatch):
    started = asyncio.Event()
    release = asyncio.Event()
    cleaned_up = asyncio.Event()

    async def vector(self, **kwargs):
        started.set()
        try:
            await release.wait()
        except asyncio.CancelledError:
            await asyncio.sleep(0)
            cleaned_up.set()
            raise RuntimeError("vector cleanup failed")

    async def fts(self, **kwargs):
        await started.wait()
        raise ValueError("FTS failed")

    monkeypatch.setattr(AsyncVectorQuery, "to_arrow", vector)
    monkeypatch.setattr(AsyncFTSQuery, "to_arrow", fts)
    query = table.query().nearest_to([0.0, 0.4]).nearest_to_text("dog")
    try:
        with pytest.raises(ValueError, match="FTS failed"):
            await asyncio.wait_for(query.to_arrow(), timeout=5)
        assert cleaned_up.is_set()
    finally:
        release.set()


def _counting_child_queries():
    # Count executions of the two hybrid sub-queries: a limit(0) page must
    # run neither retrieval, so both counters have to stay at zero.
    executions = []
    original_fts = AsyncFTSQuery.to_arrow
    original_vec = AsyncVectorQuery.to_arrow

    async def counting_fts(self, *args, **kwargs):
        executions.append("fts")
        return await original_fts(self, *args, **kwargs)

    async def counting_vec(self, *args, **kwargs):
        executions.append("vec")
        return await original_vec(self, *args, **kwargs)

    patchers = (
        mock.patch.object(AsyncFTSQuery, "to_arrow", counting_fts),
        mock.patch.object(AsyncVectorQuery, "to_arrow", counting_vec),
    )
    return executions, patchers


@pytest.mark.asyncio
@pytest.mark.parametrize("offset", [0, 2])
async def test_async_hybrid_query_empty_page_does_not_fetch_candidates(
    tmpdir_factory, offset
):
    # An empty page must not get the #4758 candidate floor, and must not
    # fetch or score anything at all: limit(0) is rejected before either
    # sub-query runs, whatever the offset. With offset(2) the sub-queries
    # would otherwise carry k=2 and fetch two rows per side for nothing.
    db = await lancedb.connect_async(str(tmpdir_factory.mktemp("data")))
    table = await db.create_table("t", _candidate_rows())
    await table.create_index("text", config=FTS(with_position=False))

    reranker = _RecordingReranker()
    executions, patchers = _counting_child_queries()
    query = (
        table.query()
        .nearest_to([0.5, 0.5])
        .nearest_to_text("match")
        .rerank(reranker)
        .offset(offset)
        .limit(0)
    )
    with patchers[0], patchers[1]:
        with pytest.raises(ValueError, match="k must be positive"):
            await query.to_arrow()
    assert reranker.calls == []
    assert executions == []


def _counting_leg_plans():
    # Count plan executions of the two hybrid legs: analyze_plan runs both
    # legs, so a limit(0) page must leave both counters at zero.
    executions = []
    original_fts = AsyncFTSQuery.analyze_plan
    original_vec = AsyncVectorQuery.analyze_plan

    async def counting_fts(self, *args, **kwargs):
        executions.append("fts")
        return await original_fts(self, *args, **kwargs)

    async def counting_vec(self, *args, **kwargs):
        executions.append("vec")
        return await original_vec(self, *args, **kwargs)

    patchers = (
        mock.patch.object(AsyncFTSQuery, "analyze_plan", counting_fts),
        mock.patch.object(AsyncVectorQuery, "analyze_plan", counting_vec),
    )
    return executions, patchers


@pytest.mark.asyncio
@pytest.mark.parametrize("offset", [0, 2])
async def test_async_hybrid_query_empty_page_analyze_plan_does_not_execute(
    tmpdir_factory, offset
):
    # analyze_plan does not go through _run_hybrid: it executes both legs
    # itself, so it has to reject an explicit zero limit before either leg
    # runs, whatever the offset.
    db = await lancedb.connect_async(str(tmpdir_factory.mktemp("data")))
    table = await db.create_table("t", _candidate_rows())
    await table.create_index("text", config=FTS(with_position=False))

    executions, patchers = _counting_leg_plans()
    query = (
        table.query()
        .nearest_to([0.5, 0.5])
        .nearest_to_text("match")
        .offset(offset)
        .limit(0)
    )
    with patchers[0], patchers[1]:
        with pytest.raises(ValueError, match="k must be positive"):
            await query.analyze_plan()
    assert executions == []


def _counting_leg_explain_plans():
    # Count explain_plan calls on the two hybrid legs: a limit(0) page must
    # be rejected before either leg builds or sends a plan.
    executions = []
    original_fts = AsyncFTSQuery.explain_plan
    original_vec = AsyncVectorQuery.explain_plan

    async def counting_fts(self, *args, **kwargs):
        executions.append("fts")
        return await original_fts(self, *args, **kwargs)

    async def counting_vec(self, *args, **kwargs):
        executions.append("vec")
        return await original_vec(self, *args, **kwargs)

    patchers = (
        mock.patch.object(AsyncFTSQuery, "explain_plan", counting_fts),
        mock.patch.object(AsyncVectorQuery, "explain_plan", counting_vec),
    )
    return executions, patchers


@pytest.mark.asyncio
@pytest.mark.parametrize("offset", [0, 2])
async def test_async_hybrid_query_empty_page_explain_plan_does_not_execute(
    tmpdir_factory, offset
):
    # explain_plan does not go through _run_hybrid: it plans both legs
    # itself, so it has to reject an explicit zero limit before either leg
    # runs, whatever the offset.
    db = await lancedb.connect_async(str(tmpdir_factory.mktemp("data")))
    table = await db.create_table("t", _candidate_rows())
    await table.create_index("text", config=FTS(with_position=False))

    executions, patchers = _counting_leg_explain_plans()
    query = (
        table.query()
        .nearest_to([0.5, 0.5])
        .nearest_to_text("match")
        .offset(offset)
        .limit(0)
    )
    with patchers[0], patchers[1]:
        with pytest.raises(ValueError, match="k must be positive") as excinfo:
            await query.explain_plan()
    assert str(excinfo.value) == (
        "k must be positive: a hybrid query needs limit(1) or more"
    )
    assert executions == []


def _candidate_rows_with_blob():
    # _candidate_rows plus a blob v2 column, built from the storage struct
    # the way test_blob.py builds blob arrays.
    rows = _candidate_rows()
    field = lancedb.blob("payload")
    storage_type = field.type.storage_type
    storage = pa.StructArray.from_arrays(
        [
            pa.array(
                [b"blob-%d" % i for i in range(rows.num_rows)],
                type=pa.large_binary(),
            ),
            pa.array([None] * rows.num_rows, type=pa.string()),
            pa.array([None] * rows.num_rows, type=pa.uint64()),
            pa.array([None] * rows.num_rows, type=pa.uint64()),
        ],
        fields=list(storage_type),
    )
    payload = pa.ExtensionArray.from_storage(field.type, storage)
    return rows.append_column(field, payload)


def _counting_vector_output_schema():
    # Count Blob schema discovery calls: _blob_output_schema asks the
    # vector leg for its output schema, which on a remote table sends the
    # query itself, so a limit(0) page must leave this counter at zero.
    calls = []
    original = AsyncVectorQuery.output_schema

    async def counting(self, *args, **kwargs):
        calls.append(1)
        return await original(self, *args, **kwargs)

    patcher = mock.patch.object(AsyncVectorQuery, "output_schema", counting)
    return calls, patcher


@pytest.mark.asyncio
async def test_async_hybrid_query_empty_page_blob_bytes_skips_discovery(
    tmpdir_factory,
):
    # to_arrow(blob_mode="bytes") discovers the Blob output schema before
    # the query runs, and on a remote table that discovery sends the
    # vector query itself. An explicit zero limit has to be rejected
    # before discovery runs, not by it.
    db = await lancedb.connect_async(str(tmpdir_factory.mktemp("data")))
    table = await db.create_table("t", _candidate_rows_with_blob())
    await table.create_index("text", config=FTS(with_position=False))

    reranker = _RecordingReranker()
    executions, exec_patchers = _counting_child_queries()
    schema_calls, schema_patcher = _counting_vector_output_schema()
    query = (
        table.query()
        .nearest_to([0.5, 0.5])
        .nearest_to_text("match")
        .rerank(reranker)
        .limit(0)
    )
    with exec_patchers[0], exec_patchers[1], schema_patcher:
        with pytest.raises(ValueError, match="k must be positive") as excinfo:
            await query.to_arrow(blob_mode="bytes")
    # The rejection is the query builder's, not the native "Invalid input"
    # error the undiscovered schema call would have raised instead.
    assert str(excinfo.value) == (
        "k must be positive: a hybrid query needs limit(1) or more"
    )
    assert schema_calls == []
    assert executions == []
    assert reranker.calls == []

    # A positive limit still discovers the schema and returns the rows.
    result = await (
        table.query()
        .nearest_to([0.5, 0.5])
        .nearest_to_text("match")
        .limit(2)
        .to_arrow(blob_mode="bytes")
    )
    assert len(result) == 2


@pytest.mark.asyncio
async def test_async_hybrid_query_default_rrf_candidate_window(tmpdir_factory):
    # The default RRF reranker gets the #4758 floor: 50 candidates per side
    # even when a single row is requested.
    db = await lancedb.connect_async(str(tmpdir_factory.mktemp("data")))
    table = await db.create_table("t", _candidate_rows())
    await table.create_index("text", config=FTS(with_position=False))

    seen = []
    original = RRFReranker.rerank_hybrid

    def recording_rerank_hybrid(self, query, vector_results, fts_results, *a, **kw):
        seen.append((len(vector_results), len(fts_results)))
        return original(self, query, vector_results, fts_results, *a, **kw)

    with mock.patch.object(RRFReranker, "rerank_hybrid", recording_rerank_hybrid):
        result = await (
            table.query()
            .nearest_to([0.5, 0.5])
            .nearest_to_text("match")
            .limit(1)
            .to_arrow()
        )
    assert len(result) == 1
    assert seen == [(50, 50)]


@pytest.fixture
def table_with_unindexed_rows(tmpdir_factory) -> Table:
    tmp_path = str(tmpdir_factory.mktemp("data"))
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "test",
        [{"id": i, "text": "dog", "vector": [0.1 * i, 0.1 * i]} for i in range(1, 11)],
    )
    table.create_index("vector", config=IvfFlat(num_partitions=1))
    table.create_index("text", config=FTS(with_position=False))
    # Rows added after indexing are unindexed, and match both legs best.
    table.add(
        [{"id": 100 + i, "text": "dog dog", "vector": [0.0, 0.0]} for i in range(3)]
    )
    return table


@pytest.mark.parametrize("use_kwarg", [True, False])
def test_hybrid_query_fast_search(table_with_unindexed_rows: Table, use_kwarg: bool):
    table = table_with_unindexed_rows

    def query(**kwargs):
        return (
            table.search(query_type="hybrid", **kwargs)
            .vector([0.0, 0.0])
            .text("dog")
            .limit(20)
        )

    ids = query().to_arrow()["id"].to_pylist()
    assert {100, 101, 102} <= set(ids)

    if use_kwarg:
        fast = query(fast_search=True)
    else:
        fast = query().fast_search()
    ids = fast.to_arrow()["id"].to_pylist()
    assert sorted(ids) == list(range(1, 11))


def test_hybrid_query_blob_mode_bytes_embeds_once(tmp_path, monkeypatch):
    registry = get_registry()
    calls = []
    state = {"x": 0.0}

    @registry.register("test-hybrid-blob-bytes-single-embed")
    class CountingEmbedding(TextEmbeddingFunction):
        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            calls.append(list(texts))
            return [[state["x"], 0.0] for _ in texts]

    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("text", pa.utf8()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
            lancedb.blob("b"),
        ],
        metadata=registry.get_table_metadata(
            [
                EmbeddingFunctionConfig(
                    source_column="text",
                    vector_column="vector",
                    function=CountingEmbedding.create(),
                )
            ]
        ),
    )
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "hybrid_blob",
        [
            {"id": 1, "text": "hello", "vector": [0.0, 0.0], "b": b"one"},
            {"id": 2, "text": "hello", "vector": [10.0, 0.0], "b": b"two"},
        ],
        schema=schema,
    )
    table.create_index("text", config=FTS())

    builder_calls = 0
    orig_create = LanceHybridQueryBuilder._create_query_builders

    def counting_create(self, *args, **kwargs):
        nonlocal builder_calls
        builder_calls += 1
        return orig_create(self, *args, **kwargs)

    schema_calls = 0
    orig_blob_schema = LanceHybridQueryBuilder._blob_output_schema

    def counting_blob_schema(self):
        nonlocal schema_calls
        schema_calls += 1
        return orig_blob_schema(self)

    run_hybrid_calls = 0
    orig_run_hybrid = LanceHybridQueryBuilder._run_hybrid

    def counting_run_hybrid(self, *args, **kwargs):
        nonlocal run_hybrid_calls
        run_hybrid_calls += 1
        return orig_run_hybrid(self, *args, **kwargs)

    monkeypatch.setattr(
        LanceHybridQueryBuilder, "_create_query_builders", counting_create
    )
    monkeypatch.setattr(
        LanceHybridQueryBuilder, "_blob_output_schema", counting_blob_schema
    )
    monkeypatch.setattr(LanceHybridQueryBuilder, "_run_hybrid", counting_run_hybrid)

    def reset_counts():
        nonlocal builder_calls, schema_calls, run_hybrid_calls
        calls.clear()
        builder_calls = 0
        schema_calls = 0
        run_hybrid_calls = 0

    # All four terminals with blob_mode="bytes" embed and build once.
    reset_counts()
    arrow_result = (
        table.search("hello", query_type="hybrid").limit(2).to_arrow(blob_mode="bytes")
    )
    assert arrow_result["b"].to_pylist() == [b"one", b"two"]
    assert calls == [["hello"]]
    assert builder_calls == 1

    if importlib.util.find_spec("pandas") is not None:
        reset_counts()
        df_result = (
            table.search("hello", query_type="hybrid")
            .limit(2)
            .to_pandas(blob_mode="bytes")
        )
        assert df_result["b"].tolist() == [b"one", b"two"]
        assert calls == [["hello"]]
        assert builder_calls == 1

    reset_counts()
    list_result = (
        table.search("hello", query_type="hybrid").limit(2).to_list(blob_mode="bytes")
    )
    assert [row["b"] for row in list_result] == [b"one", b"two"]
    assert calls == [["hello"]]
    assert builder_calls == 1

    reset_counts()
    batch_result = (
        table.search("hello", query_type="hybrid")
        .limit(2)
        .to_batches(blob_mode="bytes")
        .read_all()
    )
    assert batch_result["b"].to_pylist() == [b"one", b"two"]
    assert calls == [["hello"]]
    assert builder_calls == 1

    # Plain list projection without a blob column skips _blob_output_schema.
    reset_counts()
    no_blob = (
        table.search("hello", query_type="hybrid")
        .select(["id", "text"])
        .limit(2)
        .to_arrow(blob_mode="bytes")
    )
    assert "b" not in no_blob.column_names
    assert calls == [["hello"]]
    assert builder_calls == 1
    assert schema_calls == 0

    # Valid dict projection embeds and builds once on both arrow and batch paths.
    reset_counts()
    dict_arrow = (
        table.search("hello", query_type="hybrid")
        .select({"id": "id", "b2": "b"})
        .limit(2)
        .to_arrow(blob_mode="bytes")
    )
    assert dict_arrow["b2"].to_pylist() == [b"one", b"two"]
    assert calls == [["hello"]]
    assert builder_calls == 1

    reset_counts()
    dict_batch = (
        table.search("hello", query_type="hybrid")
        .select({"id": "id", "b2": "b"})
        .limit(2)
        .to_batches(blob_mode="bytes")
        .read_all()
    )
    assert dict_batch["b2"].to_pylist() == [b"one", b"two"]
    assert calls == [["hello"]]
    assert builder_calls == 1

    # Invalid unmatched blob outputs are still rejected before query execution.
    class _DropMetadataReranker(Reranker):
        def __init__(self):
            super().__init__(return_score="all")

        def rerank_hybrid(self, query, vector_results, fts_results):
            combined = self._merge_and_keep_scores(vector_results, fts_results)
            scores = pa.array([1.0] * len(combined), type=pa.float32())
            return combined.append_column("_relevance_score", scores)

    for projection, pattern, reranker in (
        ({"id": "id", "pic": "`b`"}, r"could not match result columns \['pic'\]", None),
        (["id", "`b`"], r"could not match result columns \['`b`'\]", None),
        (["*"], r"could not match result columns \['b'\]", None),
        (
            ["*"],
            r"could not match result columns \['b'\]",
            _DropMetadataReranker(),
        ),
    ):
        reset_counts()
        bad_query = (
            table.search("hello", query_type="hybrid").select(projection).limit(2)
        )
        if reranker is not None:
            bad_query = bad_query.rerank(reranker)
        with pytest.raises(ValueError, match=pattern):
            bad_query.to_arrow(blob_mode="bytes")
        assert schema_calls == 1
        assert run_hybrid_calls == 0
        assert bad_query._hybrid_exec_cache is None

    # Lazy and descriptions modes remain single-call.
    for mode in ("lazy", "descriptions"):
        reset_counts()
        res = (
            table.search("hello", query_type="hybrid").limit(2).to_arrow(blob_mode=mode)
        )
        assert len(res) == 2
        assert calls == [["hello"]]
        assert builder_calls == 1

    # Re-executing the same builder re-runs a stateful embedding function once per call.
    reusable = table.search("unmatched", query_type="hybrid").limit(2)
    reset_counts()
    state["x"] = 0.0
    first = reusable.to_arrow(blob_mode="bytes")
    assert calls == [["unmatched"]]
    assert builder_calls == 1
    assert first["id"].to_pylist()[0] == 1
    assert reusable._hybrid_exec_cache is None

    state["x"] = 10.0
    second = reusable.to_arrow(blob_mode="bytes")
    assert calls == [["unmatched"], ["unmatched"]]
    assert builder_calls == 2
    assert second["b"].to_pylist()[0] == b"two"
    assert reusable._hybrid_exec_cache is None


def test_hybrid_query_wal_pk_fusion_reuses_cached_vector(tmp_path, monkeypatch):
    registry = get_registry()
    calls = []

    @registry.register("test-hybrid-blob-wal-pk-single-embed")
    class CountingEmbedding(TextEmbeddingFunction):
        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            calls.append(list(texts))
            return [[0.0, 0.0] for _ in texts]

    schema = pa.schema(
        [
            pa.field(
                "id",
                pa.int64(),
                nullable=False,
                metadata={b"lance-schema:unenforced-primary-key:position": b"1"},
            ),
            pa.field("text", pa.utf8()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
            lancedb.blob("b"),
        ],
        metadata=registry.get_table_metadata(
            [
                EmbeddingFunctionConfig(
                    source_column="text",
                    vector_column="vector",
                    function=CountingEmbedding.create(),
                )
            ]
        ),
    )
    db = lancedb.connect(tmp_path)
    table = db.create_table("hybrid_blob_wal_pk", schema=schema)
    table.add(
        [
            {"id": 1, "text": "hello", "vector": [0.0, 0.0], "b": b"one"},
            {"id": 2, "text": "hello", "vector": [10.0, 0.0], "b": b"two"},
        ]
    )
    table.create_index("text", config=FTS())

    builder_calls = 0
    orig_create = LanceHybridQueryBuilder._create_query_builders

    def counting_create(self, *args, **kwargs):
        nonlocal builder_calls
        builder_calls += 1
        return orig_create(self, *args, **kwargs)

    force_pk_flags = []
    orig_run_hybrid = LanceHybridQueryBuilder._run_hybrid

    def refusing_once_run_hybrid(self, *args, **kwargs):
        force_pk = kwargs.get("force_pk_fusion", False)
        force_pk_flags.append(force_pk)
        if not force_pk:
            raise RuntimeError("does not support with_row_id")
        return orig_run_hybrid(self, *args, **kwargs)

    monkeypatch.setattr(
        LanceHybridQueryBuilder, "_create_query_builders", counting_create
    )
    monkeypatch.setattr(
        LanceHybridQueryBuilder, "_run_hybrid", refusing_once_run_hybrid
    )

    query = (
        table.search("hello", query_type="hybrid")
        .select({"id": "id", "text_copy": "text"})
        .limit(2)
    )
    result = query.to_arrow(blob_mode="bytes")
    assert force_pk_flags == [False, True]
    assert builder_calls == 2
    assert calls == [["hello"]]
    assert sorted(result["id"].to_pylist()) == [1, 2]
    assert query._hybrid_exec_cache is None


def test_hybrid_query_remote_scan_memory_bounds_before_schema():
    schema_reads = 0

    class _RemoteInner:
        def _is_native(self):
            return False

    class _RemoteTable:
        _inner = _RemoteInner()

        @property
        def schema(self):
            nonlocal schema_reads
            schema_reads += 1
            raise AssertionError("schema must not be read before memory bounds check")

    query = (
        LanceHybridQueryBuilder(_RemoteTable())
        .vector([0.0, 0.0])
        .text("hello")
        .batch_readahead(1)
    )
    query._hybrid_exec_cache = {}
    with pytest.raises(NotImplementedError):
        query._prepare_blob_execution("bytes")
    assert schema_reads == 0
    assert "schema" not in query._hybrid_exec_cache
