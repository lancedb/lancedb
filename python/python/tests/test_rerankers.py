# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json
import os
import sys
from enum import IntEnum
from functools import cached_property
from unittest.mock import MagicMock
import random

import lancedb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pytest
from lancedb.conftest import MockTextEmbeddingFunction  # noqa
from lancedb.dependencies import _PANDAS_AVAILABLE
from lancedb.embeddings import EmbeddingFunctionRegistry
from lancedb.index import FTS
from lancedb.pydantic import LanceModel, Vector
from lancedb.rerankers import (
    AssetFeedReranker,
    LinearCombinationReranker,
    RRFReranker,
    CohereReranker,
    ColbertReranker,
    CrossEncoderReranker,
    OpenaiReranker,
    JinaReranker,
    AnswerdotaiRerankers,
    TypeSafeReranker,
    VoyageAIReranker,
    MRRReranker,
    WatsonxReranker,
)
from lancedb.query import (
    AsyncVectorQuery,
    BooleanQuery,
    BoostQuery,
    CombinedFieldsQuery,
    MatchQuery,
    MultiMatchQuery,
    Occur,
    PhraseQuery,
)
from lancedb.table import LanceTable
from lancedb.rerankers.base import Reranker


def get_test_table(tmp_path):
    db = lancedb.connect(tmp_path)
    # Create a LanceDB table schema with a vector and a text column
    emb = EmbeddingFunctionRegistry.get_instance().get("test").create()
    meta_emb = EmbeddingFunctionRegistry.get_instance().get("test").create()

    class MyTable(LanceModel):
        text: str = emb.SourceField()
        vector: Vector(emb.ndims()) = emb.VectorField()
        meta: str = meta_emb.SourceField()
        meta_vector: Vector(meta_emb.ndims()) = meta_emb.VectorField()

    # Initialize the table using the schema
    table = LanceTable.create(
        db,
        "my_table",
        schema=MyTable,
        mode="overwrite",
    )

    # Need to test with a bunch of phrases to make sure sorting is consistent
    phrases = [
        "great kid don't get cocky",
        "now that's a name I haven't heard in a long time",
        "if you strike me down I shall become more powerful than you imagine",
        "I find your lack of faith disturbing",
        "I've got a bad feeling about this",
        "never tell me the odds",
        "I am your father",
        "somebody has to save our skins",
        "New strategy R2 let the wookiee win",
        "Arrrrggghhhhhhh",
        "I see a mansard roof through the trees",
        "I see a salty message written in the eves",
        "the ground beneath my feet",
        "the hot garbage and concrete",
        "and now the tops of buildings",
        "everybody with a worried mind could never forgive the sight",
        "of wicked snakes inside a place you thought was dignified",
        "I don't wanna live like this",
        "but I don't wanna die",
        "The templars want control",
        "the brotherhood of assassins want freedom",
        "if only they could both see the world as it really is",
        "there would be peace",
        "but the war goes on",
        "altair's legacy was a warning",
        "Kratos had a son",
        "he was a god",
        "the god of war",
        "but his son was mortal",
        "there hasn't been a good battlefield game since 2142",
        "I wish they would make another one",
        "campaigns are not as good as they used to be",
        "Multiplayer and open world games have destroyed the single player experience",
        "Maybe the future is console games",
        "I don't know",
    ]

    # Add the phrases and vectors to the table
    table.add(
        [
            {"text": p, "meta": phrases[random.randint(0, len(phrases) - 1)]}
            for p in phrases
        ]
    )

    # Create a fts index
    table.create_fts_index("text", replace=True)

    return table, MyTable


def _run_test_reranker(
    reranker, table, query, query_vector, schema, deterministic=True
):
    """Exercise a reranker across search types.

    Set ``deterministic=False`` for rerankers whose scores can vary between
    identical calls, such as remote model APIs; repeated searches are then not
    expected to return the same order.
    """
    # Hybrid search setting
    result1 = (
        table.search(query, query_type="hybrid", vector_column_name="vector")
        .rerank(normalize="score", reranker=reranker)
        .to_pydantic(schema)
    )
    result2 = (
        table.search(query, query_type="hybrid", vector_column_name="vector")
        .rerank(reranker=reranker)
        .to_pydantic(schema)
    )
    if deterministic:
        assert result1 == result2

    query_vector = table.to_arrow()["vector"][0].as_py()
    result = (
        table.search(query_type="hybrid", vector_column_name="vector")
        .vector(query_vector)
        .text(query)
        .limit(30)
        .rerank(reranker=reranker)
        .to_arrow()
    )

    assert len(result) == 30
    ascending_relevance_err = (
        "The _relevance_score column of the results returned by the reranker "
        "represents the relevance of the result to the query & should "
        "be descending."
    )
    assert np.all(np.diff(result.column("_relevance_score").to_numpy()) <= 0), (
        ascending_relevance_err
    )

    # Vector search setting
    result = (
        table.search(query, vector_column_name="vector")
        .rerank(reranker=reranker)
        .limit(30)
        .to_arrow()
    )
    assert len(result) == 30
    assert np.all(np.diff(result.column("_relevance_score").to_numpy()) <= 0), (
        ascending_relevance_err
    )
    result_explicit = (
        table.search(query_vector, vector_column_name="vector")
        .rerank(reranker=reranker, query_string=query)
        .limit(30)
        .to_arrow()
    )
    assert len(result_explicit) == 30
    with pytest.raises(
        ValueError
    ):  # This raises an error because vector query is provided without reanking query
        table.search(query_vector, vector_column_name="vector").rerank(
            reranker=reranker
        ).limit(30).to_arrow()

    # FTS search setting
    result = (
        table.search(query, query_type="fts", vector_column_name="vector")
        .rerank(reranker=reranker)
        .limit(30)
        .to_arrow()
    )
    assert len(result) > 0
    assert np.all(np.diff(result.column("_relevance_score").to_numpy()) <= 0), (
        ascending_relevance_err
    )

    # empty FTS results
    query = "abcxyz" * 100
    result = (
        table.search(query_type="hybrid", vector_column_name="vector")
        .vector(query_vector)
        .text(query)
        .limit(30)
        .rerank(reranker=reranker)
        .to_arrow()
    )

    # should return _relevance_score column
    assert "_relevance_score" in result.column_names
    assert np.all(np.diff(result.column("_relevance_score").to_numpy()) <= 0), (
        ascending_relevance_err
    )

    # Multi-vector search setting
    rs1 = table.search(query, vector_column_name="vector").limit(10).with_row_id(True)
    rs2 = (
        table.search(query, vector_column_name="meta_vector")
        .limit(10)
        .with_row_id(True)
    )
    result = reranker.rerank_multivector([rs1, rs2], query)
    assert len(result) == 20
    result_deduped = reranker.rerank_multivector(
        [rs1, rs2, rs1], query, deduplicate=True
    )
    assert len(result_deduped) <= 20
    result_arrow = reranker.rerank_multivector([rs1.to_arrow(), rs2.to_arrow()], query)
    assert len(result) == 20 and len(result_arrow) == 20
    if deterministic:
        assert result == result_arrow


def _run_test_hybrid_reranker(reranker, tmp_path):
    table, schema = get_test_table(tmp_path)
    # The default reranker
    result1 = (
        table.search(
            "Our father who art in heaven",
            query_type="hybrid",
            vector_column_name="vector",
        )
        .rerank(normalize="score")
        .to_pydantic(schema)
    )
    result2 = (  # noqa
        table.search(
            "Our father who art in heaven.",
            query_type="hybrid",
            vector_column_name="vector",
        )
        .rerank(normalize="rank")
        .to_pydantic(schema)
    )
    result3 = table.search(
        "Our father who art in heaven..",
        query_type="hybrid",
        vector_column_name="vector",
    ).to_pydantic(schema)

    assert result1 == result3  # 2 & 3 should be the same as they use score as score

    query = "Our father who art in heaven"
    query_vector = table.to_arrow()["vector"][0].as_py()
    result = (
        table.search(query_type="hybrid", vector_column_name="vector")
        .vector(query_vector)
        .text(query)
        .limit(30)
        .rerank(reranker, normalize="score")
        .to_arrow()
    )
    assert len(result) == 30

    # Fail if both query and (vector or text) are provided
    with pytest.raises(ValueError):
        table.search(query, query_type="hybrid", vector_column_name="vector").vector(
            query_vector
        ).to_arrow()

    with pytest.raises(ValueError):
        table.search(query, query_type="hybrid", vector_column_name="vector").text(
            query
        ).to_arrow()
    ascending_relevance_err = (
        "The _relevance_score column of the results returned by the reranker "
        "represents the relevance of the result to the query & should "
        "be descending."
    )
    assert np.all(np.diff(result.column("_relevance_score").to_numpy()) <= 0), (
        ascending_relevance_err
    )

    # Test with empty FTS results
    query = "abcxyz" * 100
    result = (
        table.search(query_type="hybrid", vector_column_name="vector")
        .vector(query_vector)
        .text(query)
        .limit(30)
        .rerank(reranker=reranker)
        .to_arrow()
    )
    # should return _relevance_score column
    assert "_relevance_score" in result.column_names
    assert np.all(np.diff(result.column("_relevance_score").to_numpy()) <= 0), (
        ascending_relevance_err
    )


def test_linear_combination(tmp_path):
    reranker = LinearCombinationReranker()

    vector_results = pa.Table.from_pydict(
        {
            "_rowid": [0, 1, 2, 3, 4],
            "_distance": [0.1, 0.2, 0.3, 0.4, 0.5],
            "_text": ["a", "b", "c", "d", "e"],
        }
    )

    fts_results = pa.Table.from_pydict(
        {
            "_rowid": [1, 2, 3, 4, 5],
            "_score": [0.1, 0.2, 0.3, 0.4, 0.5],
            "_text": ["b", "c", "d", "e", "f"],
        }
    )

    combined_results = reranker.merge_results(vector_results, fts_results, 1.0)
    assert len(combined_results) == 6
    assert "_rowid" in combined_results.column_names
    assert "_text" in combined_results.column_names
    assert "_distance" not in combined_results.column_names
    assert "_score" not in combined_results.column_names
    assert "_relevance_score" in combined_results.column_names

    _run_test_hybrid_reranker(reranker, tmp_path)


@pytest.mark.parametrize("weight", [float("nan"), -0.1, 1.1])
def test_linear_combination_rejects_invalid_weight(weight):
    with pytest.raises(ValueError, match="weight must be between 0 and 1"):
        LinearCombinationReranker(weight=weight)


@pytest.mark.parametrize("weight", [0.0, 1.0])
def test_linear_combination_accepts_boundary_weight(weight):
    assert LinearCombinationReranker(weight=weight).weight == weight


@pytest.mark.parametrize(
    "fill", [float("nan"), float("inf"), float("-inf"), 1e40, -1e40, 10**400]
)
def test_linear_combination_rejects_invalid_fill(fill):
    with pytest.raises(ValueError, match="fill must be finite"):
        LinearCombinationReranker(fill=fill)


@pytest.mark.parametrize("weight", [float("nan"), -0.1, 1.1])
def test_linear_combination_rejects_invalid_weight_assignment(weight):
    reranker = LinearCombinationReranker(weight=0.7)

    with pytest.raises(ValueError, match="weight must be between 0 and 1"):
        reranker.weight = weight

    assert reranker.weight == 0.7


@pytest.mark.parametrize(
    "fill", [float("nan"), float("inf"), float("-inf"), 1e40, -1e40]
)
def test_linear_combination_rejects_invalid_fill_assignment(fill):
    reranker = LinearCombinationReranker(fill=1.0)

    with pytest.raises(ValueError, match="fill must be finite"):
        reranker.fill = fill

    assert reranker.fill == 1.0


def test_linear_combination_merge_rejects_out_of_range_fill():
    vector_results = pa.table({"_rowid": [1], "_distance": [0.2]})
    fts_results = pa.table({"_rowid": [2], "_score": [0.8]})
    reranker = LinearCombinationReranker()

    with pytest.raises(ValueError, match="fill must be finite"):
        reranker.merge_results(vector_results, fts_results, fill=1e40)


def test_linear_combination_accepts_float32_boundary_fill():
    fill = np.finfo(np.float32).max
    vector_results = pa.table({"_rowid": [1], "_distance": [0.2]})
    fts_results = pa.table({"_rowid": [2], "_score": [0.8]})
    result = LinearCombinationReranker(fill=fill).rerank_hybrid(
        "query", vector_results, fts_results
    )

    assert np.isfinite(result["_relevance_score"].to_numpy()).all()


def test_linear_combination_accepts_valid_assignment_for_next_rerank():
    vector_results = pa.table(
        {
            "_rowid": pa.array([1], pa.uint64()),
            "_distance": pa.array([0.1], pa.float32()),
            "text": ["vector hit"],
        }
    )
    fts_results = pa.table(
        {
            "_rowid": pa.array([2], pa.uint64()),
            "_score": pa.array([0.8], pa.float32()),
            "text": ["fts hit"],
        }
    )
    reranker = LinearCombinationReranker(weight=0.7, fill=1.0)

    reranker.weight = 0.0
    reranker.fill = 0.5
    result = reranker.rerank_hybrid("query", vector_results, fts_results)

    assert reranker.weight == 0.0
    assert reranker.fill == 0.5
    assert result["_rowid"].to_pylist() == [2, 1]
    assert result["_relevance_score"].to_pylist() == pytest.approx([0.8, 0.5])


@pytest.mark.parametrize("k", [float("nan"), float("inf"), float("-inf"), 0, -1])
def test_rrf_rejects_invalid_k(k):
    with pytest.raises(ValueError, match="K must be finite and greater than 0"):
        RRFReranker(K=k)


def test_rrf_accepts_finite_k():
    results = pa.table({"id": [1, 2, 3]})

    reranked = RRFReranker(K=1).rerank_vector("query", results)

    assert reranked["id"].to_pylist() == [1, 2, 3]
    assert reranked["_relevance_score"].to_pylist() == pytest.approx(
        [1 / 2, 1 / 3, 1 / 4]
    )


def test_rrf_reranker(tmp_path):
    reranker = RRFReranker()
    _run_test_hybrid_reranker(reranker, tmp_path)


def test_openai_reranker_aligns_scores_with_result_row_indices():
    response = {
        "documents": [
            {"index": 1, "content": "Same content.", "relevance_score": 0.9},
            {"index": 0, "content": "Same content.", "relevance_score": 0.2},
        ]
    }
    client = MagicMock()
    create = client.chat.completions.create
    create.return_value.choices = [
        MagicMock(message=MagicMock(content=json.dumps(response)))
    ]
    rows = pa.table(
        {
            "id": [10, 20],
            "text": ["Same content.", "Same content."],
            "_distance": [0.1, 0.2],
        }
    )
    reranker = OpenaiReranker()
    reranker.__dict__["_client"] = client
    result = reranker.rerank_vector("question", rows)
    assert result["id"].to_pylist() == [20, 10]
    assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.2])
    submitted = json.loads(create.call_args.kwargs["messages"][1]["content"])
    assert submitted["documents"] == [
        {"index": 0, "content": "Same content."},
        {"index": 1, "content": "Same content."},
    ]


def test_mrr_reranker(tmp_path):
    reranker = MRRReranker()
    _run_test_hybrid_reranker(reranker, tmp_path)

    # Test multi-vector part
    table, schema = get_test_table(tmp_path)
    query = "single player experience"
    rs1 = table.search(query, vector_column_name="vector").limit(10).with_row_id(True)
    rs2 = (
        table.search(query, vector_column_name="meta_vector")
        .limit(10)
        .with_row_id(True)
    )
    result = reranker.rerank_multivector([rs1, rs2])
    assert "_relevance_score" in result.column_names
    assert len(result) <= 20

    if len(result) > 1:
        assert np.all(np.diff(result.column("_relevance_score").to_numpy()) <= 0), (
            "The _relevance_score should be descending."
        )

    # Test with duplicate results
    result_deduped = reranker.rerank_multivector([rs1, rs2, rs1])
    assert len(result_deduped) == len(result)


@pytest.mark.parametrize("deduplicate", [False, True])
def test_base_reranker_multivector_empty_input(deduplicate):
    class VectorReranker(Reranker):
        def rerank_hybrid(self, query, vector_results, fts_results):
            raise AssertionError("should not rerank")

        def rerank_vector(self, query, vector_results):
            raise AssertionError("should not rerank")

    with pytest.raises(ValueError, match="vector_results must not be empty"):
        VectorReranker().rerank_multivector([], None, deduplicate=deduplicate)


@pytest.mark.parametrize("kind", ["base", "rrf", "mrr"])
def test_multivector_accepts_query_builder_subclasses(kind):
    from lancedb.query import LanceVectorQueryBuilder

    class CustomBuilder(LanceVectorQueryBuilder):
        pass

    class VectorReranker(Reranker):
        def rerank_hybrid(self, query, vector_results, fts_results):
            raise AssertionError("should not rerank a hybrid query")

        def rerank_vector(self, query, vector_results):
            return vector_results

    db = lancedb.connect("memory://")
    table = db.create_table("vectors", [{"vector": [0.0, 1.0]}])
    standard = table.search([0.0, 1.0]).with_row_id(True)
    custom = CustomBuilder(table, [0.0, 1.0], "vector").with_row_id(True)
    reranker = {"base": VectorReranker, "rrf": RRFReranker, "mrr": MRRReranker}[kind]()
    for builders in ([custom], [custom, standard], [standard, custom]):
        expected = reranker.rerank_multivector([q.to_arrow() for q in builders], "q")
        assert reranker.rerank_multivector(builders, "q").equals(expected)

    with pytest.raises(ValueError, match="must contain only"):
        reranker.rerank_multivector([custom, standard.to_arrow()], "q")


@pytest.mark.parametrize(
    "results, message",
    [
        ([pa.table({"text": ["a"]})], "'_rowid' is required"),
        (
            [pa.table({"_rowid": [1], "text": ["a"]}), pa.table({"text": ["b", "c"]})],
            "'_rowid' is required",
        ),
        (
            [pa.table({"_rowid": [1, None], "text": ["a", "b"]})],
            "must not contain nulls",
        ),
    ],
)
def test_base_reranker_multivector_invalid_row_ids(results, message):
    class VectorReranker(Reranker):
        def rerank_hybrid(self, query, vector_results, fts_results):
            raise AssertionError("should not rerank")

        def rerank_vector(self, query, vector_results):
            raise AssertionError("should not rerank")

    with pytest.raises(ValueError, match=message):
        VectorReranker().rerank_multivector(results, None, deduplicate=True)


@pytest.mark.parametrize("deduplicate", [False, True])
def test_base_reranker_multivector_row_ids(deduplicate):
    class VectorReranker(Reranker):
        def rerank_hybrid(self, query, vector_results, fts_results):
            raise NotImplementedError

        def rerank_vector(self, query, vector_results):
            return vector_results

    results = [pa.table({"_rowid": [1, 2]}), pa.table({"_rowid": [2, 3]})]
    reranked = VectorReranker().rerank_multivector(results, None, deduplicate)
    assert reranked["_rowid"].to_pylist() == (
        [1, 2, 3] if deduplicate else [1, 2, 2, 3]
    )


def test_base_reranker_multivector_without_row_ids():
    class VectorReranker(Reranker):
        def rerank_hybrid(self, query, vector_results, fts_results):
            raise NotImplementedError

        def rerank_vector(self, query, vector_results):
            return vector_results

    results = [pa.table({"text": ["a", "b"]})]
    assert VectorReranker().rerank_multivector(results, None).equals(results[0])


def test_mrr_reranker_empty_input():
    reranker = MRRReranker()
    with pytest.raises(ValueError, match="must not be empty"):
        reranker.rerank_multivector([])


def test_mrr_multivector_rewards_consensus():
    # Reciprocal ranks must be averaged across *all* ranking systems, treating a
    # missing system as 0. A document ranked first by every system must outrank a
    # document ranked first by only one of them.
    reranker = MRRReranker()

    def ranking(row_ids):
        return pa.table({"_rowid": pa.array(row_ids, type=pa.int64())})

    # Doc 1 is rank 1 in only the first system; doc 2 is rank 1 in two systems
    # and rank 2 in the third (strong cross-system consensus).
    rs1 = ranking([1, 2, 3])
    rs2 = ranking([2, 3, 4])
    rs3 = ranking([2, 5, 6])

    result = reranker.rerank_multivector([rs1, rs2, rs3])
    scores = {
        row_id: score
        for row_id, score in zip(
            result["_rowid"].to_pylist(),
            result["_relevance_score"].to_pylist(),
        )
    }

    # sum of reciprocal ranks / number of systems
    assert scores[1] == pytest.approx(1.0 / 3)
    assert scores[2] == pytest.approx((0.5 + 1.0 + 1.0) / 3)
    assert scores[2] > scores[1]
    # The consensus document ranks first overall.
    assert result["_rowid"].to_pylist()[0] == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("query_type", ["vector", "fts"])
@pytest.mark.parametrize(
    "return_score,with_row_id,empty",
    [
        ("relevance", False, False),
        ("all", False, False),
        ("relevance", True, True),
        ("all", True, True),
    ],
)
async def test_rrf_single_mode_query(
    tmp_path, asynchronous, query_type, return_score, with_row_id, empty
):
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "docs",
        [
            {"id": 1, "text": "dog dog", "vector": [0.0, 0.0]},
            {"id": 2, "text": "cat", "vector": [1.0, 1.0]},
            {"id": 3, "text": "dog in a garden", "vector": [2.0, 2.0]},
        ],
    )
    table.create_index("text", config=FTS())
    term = "absent" if empty else "dog"
    reranker = RRFReranker(return_score=return_score)

    if asynchronous:
        async_db = await lancedb.connect_async(tmp_path)
        async_table = await async_db.open_table("docs")
        if query_type == "vector":
            query = async_table.query().nearest_to([0.0, 0.0])
        else:
            query = async_table.query().nearest_to_text(term)
    elif query_type == "vector":
        query = table.search([0.0, 0.0])
    else:
        query = table.search(term, query_type="fts")

    query = query.select(["id"]).limit(2)
    if with_row_id:
        query = query.with_row_id() if asynchronous else query.with_row_id(True)
    if empty and query_type == "vector":
        query = query.where("id < 0")
    if query_type == "vector":
        query = query.rerank(reranker, query_string="dog")
    else:
        query = query.rerank(reranker)
    result = await query.to_arrow() if asynchronous else query.to_arrow()

    expected_ids = [] if empty else [1, 2 if query_type == "vector" else 3]
    assert result["id"].to_pylist() == expected_ids
    assert result.column_names.count("_relevance_score") == 1
    assert result["_relevance_score"].type == pa.float32()
    assert result["_relevance_score"].to_pylist() == pytest.approx(
        [1 / (61 + index) for index in range(len(expected_ids))]
    )
    source_score = "_distance" if query_type == "vector" else "_score"
    assert (source_score in result.column_names) == (return_score == "all")
    assert ("_rowid" in result.column_names) == with_row_id


@pytest.mark.parametrize("query_type", ["vector", "fts"])
@pytest.mark.parametrize("with_row_id", [None, False, True])
def test_single_mode_return_score_all_keeps_rowid_only_when_requested(
    mem_db, query_type, with_row_id
):
    table = mem_db.create_table(
        "docs",
        [
            {"id": 1, "text": "dog dog", "vector": [0.0, 0.0]},
            {"id": 2, "text": "cat", "vector": [1.0, 1.0]},
            {"id": 3, "text": "dog in a garden", "vector": [2.0, 2.0]},
        ],
    )
    table.create_index("text", config=FTS())
    if query_type == "vector":
        query = table.search([0.0, 0.0])
    else:
        query = table.search("dog", query_type="fts")
    if with_row_id is not None:
        query = query.with_row_id(with_row_id)
    reranker = RRFReranker(return_score="all")
    if query_type == "vector":
        query = query.rerank(reranker, query_string="dog")
    else:
        query = query.rerank(reranker)

    score = "_distance" if query_type == "vector" else "_score"
    expected = ["id", "text", "vector", score, "_relevance_score"]
    if with_row_id:
        expected.insert(4, "_rowid")
    assert query.to_arrow().column_names == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_rrf_rejects_independent_vector_batches(tmp_path, asynchronous):
    rows = [
        {"id": index, "vector": [x, 0.0]}
        for index, x in enumerate([0.0, 1.0, 3.0, 4.0])
    ]
    vectors = [[0.0, 0.0], [4.0, 0.0]]
    if asynchronous:
        db = await lancedb.connect_async(tmp_path)
        table = await db.create_table("docs", rows)
        query = table.query().nearest_to(vectors)
    else:
        db = lancedb.connect(tmp_path)
        table = db.create_table("docs", rows)
        query = table.search(vectors)

    query = query.select(["id"]).limit(2)
    raw = await query.to_arrow() if asynchronous else query.to_arrow()
    assert sorted(zip(raw["query_index"].to_pylist(), raw["id"].to_pylist())) == [
        (0, 0),
        (0, 1),
        (1, 2),
        (1, 3),
    ]

    reranked = query.rerank(RRFReranker(), query_string="dog")
    with pytest.raises(NotImplementedError, match="RRF does not support batched"):
        if asynchronous:
            await reranked.to_arrow()
        else:
            reranked.to_arrow()
    with pytest.raises(NotImplementedError, match="RRF does not support batched"):
        if asynchronous:
            await reranked.to_batches()
        else:
            reranked.to_batches()

    reranked_rows = []

    class CustomReranker(RRFReranker):
        def rerank_vector(self, query, results):
            reranked_rows.append(len(results))
            return results.append_column(
                "_relevance_score", pa.array([1.0] * len(results), type=pa.float32())
            )

    custom = query.rerank(CustomReranker(), query_string="dog")
    result = await custom.to_arrow() if asynchronous else custom.to_arrow()
    assert result["_relevance_score"].to_pylist() == [1.0] * 4

    class DroppingReranker(RRFReranker):
        # The reranker contract allows returning rows without query_index.
        def rerank_vector(self, query, results):
            reranked_rows.append(len(results))
            results = results.sort_by([("_distance", "ascending")])
            return results.drop_columns(["query_index"]).append_column(
                "_relevance_score", pa.array([1.0] * len(results), type=pa.float32())
            )

    # With an offset, each independent search skips its first row before
    # reranking, so both keep rows 1 and 2 of their own list, also when the
    # reranker drops query_index, and the reranker gets only those four rows.
    custom.offset(1)
    for reranker in [CustomReranker(), DroppingReranker()]:
        custom.rerank(reranker, query_string="dog")
        for method in ["to_arrow", "to_batches"]:
            reranked_rows.clear()
            result = getattr(custom, method)()
            if asynchronous:
                result = await result
            if method == "to_batches":
                batches = await result.read_all() if asynchronous else list(result)
                result = pa.Table.from_batches(batches)
            assert sorted(result["id"].to_pylist()) == [1, 1, 2, 2], method
            assert reranked_rows == [4], method
            if isinstance(reranker, CustomReranker):
                hits = zip(result["query_index"].to_pylist(), result["id"].to_pylist())
                assert sorted(hits) == [(0, 1), (0, 2), (1, 1), (1, 2)], method


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_reranked_vector_batch_offset_shares_flat_scan(
    tmp_path, asynchronous, monkeypatch
):
    rows = [{"id": index, "vector": [float(index), 0.0]} for index in range(4)]
    vectors = [[0.0, 0.0], [3.0, 0.0]]
    if asynchronous:
        db = await lancedb.connect_async(tmp_path)
        query = (await db.create_table("docs", rows)).query().nearest_to(vectors)
    else:
        query = lancedb.connect(tmp_path).create_table("docs", rows).search(vectors)
    query = query.limit(1).offset(1)
    query = query.rerank(_RecordingVectorReranker(), query_string="dog")

    executed = []
    execution_inner = AsyncVectorQuery._execution_inner

    def capture(self, *args):
        executed.append(execution_inner(self, *args))
        return executed[-1]

    monkeypatch.setattr(AsyncVectorQuery, "_execution_inner", capture)

    # An Embedded batch fetches limit + offset rows of each search with no
    # offset, so its query vectors keep sharing one flat scan.
    for method in ["to_arrow", "to_batches"]:
        executed.clear()
        result = getattr(query, method)()
        if asynchronous:
            result = await result
        if method == "to_batches":
            batches = await result.read_all() if asynchronous else list(result)
            result = pa.Table.from_batches(batches)
        assert sorted(result["id"].to_pylist()) == [1, 2], method
        plan = await executed[-1].explain_plan(True)
        assert "KNNVectorDistance: queries=2" in plan, method
        assert "UnionExec" not in plan, method


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_reranked_vector_batch_offset_rejects_mixed_dimensions(
    tmp_path, asynchronous
):
    data = pa.table(
        {
            "id": [0, 1],
            "v2": pa.array([[0.0, 0.0], [1.0, 0.0]], pa.list_(pa.float32(), 2)),
            "v3": pa.array(
                [[0.0, 0.0, 0.0], [1.0, 0.0, 0.0]], pa.list_(pa.float32(), 3)
            ),
        }
    )
    vectors = [[0.0, 0.0], [0.0, 0.0, 0.0]]
    if asynchronous:
        db = await lancedb.connect_async(tmp_path)
        query = (await db.create_table("docs", data)).query().nearest_to(vectors)
    else:
        query = lancedb.connect(tmp_path).create_table("docs", data).search(vectors)
    query = query.limit(2).offset(1)
    query = query.rerank(_RecordingVectorReranker(), query_string="dog")

    for method in ["to_arrow", "to_batches"]:
        with pytest.raises(ValueError, match="query vector at index 1 has dimension"):
            result = getattr(query, method)()
            if asynchronous:
                await result


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_rrf_multivector_projected_query_index(tmp_path, asynchronous):
    tokens = pa.FixedSizeListArray.from_arrays(
        pa.array([1.0, 0.0, 0.0, 1.0], type=pa.float32()), 2
    )
    data = pa.table(
        {
            "vector": pa.ListArray.from_arrays([0, 2], tokens),
            "query_index": ["user data"],
        }
    )
    vectors = [[1.0, 0.0], [0.0, 1.0]]
    if asynchronous:
        db = await lancedb.connect_async(tmp_path)
        table = await db.create_table("docs", data)
        query = table.query().nearest_to(vectors).column("vector")
    else:
        db = lancedb.connect(tmp_path)
        table = db.create_table("docs", data)
        query = table.search(vectors, vector_column_name="vector")

    query = (
        query.distance_type("cosine")
        .select(["query_index"])
        .rerank(RRFReranker(), query_string="dog")
    )
    result = await query.to_arrow() if asynchronous else query.to_arrow()
    assert result["query_index"].to_pylist() == ["user data"]
    assert result["_relevance_score"].to_pylist() == pytest.approx([1 / 61])


def test_rrf_multivector_ranks_each_result_list():
    # RRF scores a document by its rank *within each* result list. The top hit
    # of the second list must score the same as the top hit of the first list,
    # not as if it were ranked after every row of the first list.
    reranker = RRFReranker(K=60)

    def ranking(row_ids):
        return pa.table({"_rowid": pa.array(row_ids, type=pa.int64())})

    rs1 = ranking([1, 2, 3])
    rs2 = ranking([4, 5, 6])

    result = reranker.rerank_multivector([rs1, rs2])
    scores = dict(
        zip(result["_rowid"].to_pylist(), result["_relevance_score"].to_pylist())
    )

    assert scores[1] == pytest.approx(1 / 61)
    assert scores[4] == pytest.approx(1 / 61)
    assert scores[5] == pytest.approx(1 / 62)
    # the second-ranked hit of the second list beats the third hit of the first
    assert scores[5] > scores[3]

    # A document found by both lists sums its reciprocal ranks from each list.
    result = reranker.rerank_multivector([ranking([1, 2]), ranking([2, 3])])
    scores = dict(
        zip(result["_rowid"].to_pylist(), result["_relevance_score"].to_pylist())
    )
    assert scores[2] == pytest.approx(1 / 62 + 1 / 61)
    assert result["_rowid"].to_pylist() == [2, 1, 3]


def test_rank_fusion_replaces_previous_score(mem_db):
    table = mem_db.create_table(
        "ranked", [{"vector": [1.0, 0.0]}, {"vector": [0.0, 1.0]}]
    )
    results = table.search([1.0, 0.0]).with_row_id(True).to_arrow()
    rrf = RRFReranker(K=60)
    first = rrf.rerank_vector("", results)
    # Feed already reranked Arrow tables back into rank fusion.
    for reranker, expected in ((rrf, 2 / 61), (MRRReranker(), 1.0)):
        fused = reranker.rerank_multivector([first, first])
        assert fused.column_names.count("_relevance_score") == 1
        assert fused["_relevance_score"][0].as_py() == pytest.approx(expected)
    assert first["_relevance_score"][0].as_py() == pytest.approx(1 / 61)


def _hybrid_rank_fusion_tables():
    vector_results = pa.table(
        {
            "payload": ["vector-a", "vector-b", "vector-c"],
            "_rowid": pa.array([1, 2, 3], type=pa.uint64()),
            "_distance": pa.array([0.1, 0.4, 0.2], type=pa.float32()),
        }
    )
    fts_results = pa.table(
        {
            "payload": ["fts-b", "fts-c", "fts-d"],
            "_rowid": pa.array([2, 3, 4], type=pa.uint64()),
            "_score": pa.array([0.8, 0.5, 0.9], type=pa.float32()),
        }
    )
    return vector_results, fts_results


@pytest.mark.parametrize(
    "reranker_cls", [RRFReranker, MRRReranker, LinearCombinationReranker]
)
@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize(
    "stale_mode", ["mismatched_types", "duplicate_vector", "duplicate_fts"]
)
def test_hybrid_rank_fusion_replaces_stale_relevance_scores(
    reranker_cls, return_score, stale_mode
):
    vector_results, fts_results = _hybrid_rank_fusion_tables()
    expected = reranker_cls(return_score=return_score).rerank_hybrid(
        "query", vector_results, fts_results
    )

    if stale_mode == "mismatched_types":
        vector_results = vector_results.append_column(
            "_relevance_score", pa.array([9.0, 8.0, 7.0], type=pa.float32())
        )
        fts_results = fts_results.append_column(
            "_relevance_score", pa.array([6.0, 5.0, 4.0], type=pa.float64())
        )
    elif stale_mode == "duplicate_vector":
        vector_results = vector_results.append_column(
            "_relevance_score", pa.array([9.0, 8.0, 7.0], type=pa.float32())
        ).append_column(
            "_relevance_score", pa.array([3.0, 2.0, 1.0], type=pa.float32())
        )
        fts_results = fts_results.append_column(
            "_relevance_score", pa.array([6.0, 5.0, 4.0], type=pa.float32())
        )
    else:
        vector_results = vector_results.append_column(
            "_relevance_score", pa.array([9.0, 8.0, 7.0], type=pa.float32())
        )
        fts_results = fts_results.append_column(
            "_relevance_score", pa.array([6.0, 5.0, 4.0], type=pa.float32())
        ).append_column(
            "_relevance_score", pa.array([3.0, 2.0, 1.0], type=pa.float32())
        )

    result = reranker_cls(return_score=return_score).rerank_hybrid(
        "query", vector_results, fts_results
    )

    assert result.column_names.count("_relevance_score") == 1
    assert result.schema.field("_relevance_score").type == pa.float32()
    assert result.equals(expected)


@pytest.mark.parametrize("reranker_cls", [RRFReranker, MRRReranker])
@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize("deduplicate", [True, False])
@pytest.mark.parametrize("stale_mode", ["mismatched_types", "duplicate_first"])
def test_rank_fusion_multivector_replaces_stale_relevance_scores(
    reranker_cls, return_score, deduplicate, stale_mode
):
    first = pa.table(
        {
            "_rowid": pa.array([1, 2], type=pa.uint64()),
            "_distance": pa.array([0.1, 0.4], type=pa.float32()),
        }
    )
    second = pa.table(
        {
            "_rowid": pa.array([2, 3], type=pa.uint64()),
            "_distance": pa.array([0.2, 0.3], type=pa.float32()),
        }
    )
    expected = reranker_cls(return_score=return_score).rerank_multivector(
        [first, second], deduplicate=deduplicate
    )

    if stale_mode == "mismatched_types":
        first = first.append_column(
            "_relevance_score", pa.array([9.0, 8.0], type=pa.float32())
        )
        second = second.append_column(
            "_relevance_score", pa.array([7.0, 6.0], type=pa.float64())
        )
    else:
        first = first.append_column(
            "_relevance_score", pa.array([9.0, 8.0], type=pa.float32())
        ).append_column("_relevance_score", pa.array([3.0, 2.0], type=pa.float32()))
        second = second.append_column(
            "_relevance_score", pa.array([7.0, 6.0], type=pa.float32())
        )

    result = reranker_cls(return_score=return_score).rerank_multivector(
        [first, second], deduplicate=deduplicate
    )

    assert result.column_names.count("_relevance_score") == 1
    assert result.schema.field("_relevance_score").type == pa.float32()
    assert result.equals(expected)


@pytest.mark.parametrize("deduplicate", [True, False])
@pytest.mark.parametrize("stale_mode", ["mismatched_types", "duplicate_first"])
def test_base_reranker_multivector_drops_stale_relevance_scores(
    deduplicate, stale_mode
):
    class ScoringReranker(Reranker):
        def rerank_hybrid(self, query, vector_results, fts_results):
            return self.rerank_vector(query, vector_results)

        def rerank_vector(self, query, vector_results):
            scores = pa.array(
                [float(i + 1) for i in range(vector_results.num_rows)],
                type=pa.float32(),
            )
            return vector_results.append_column("_relevance_score", scores)

    first = pa.table(
        {
            "_rowid": pa.array([1, 2], type=pa.uint64()),
            "_distance": pa.array([0.1, 0.4], type=pa.float32()),
        }
    )
    second = pa.table(
        {
            "_rowid": pa.array([2, 3], type=pa.uint64()),
            "_distance": pa.array([0.2, 0.3], type=pa.float32()),
        }
    )
    reranker = ScoringReranker()
    expected = reranker.rerank_multivector(
        [first, second], query="q", deduplicate=deduplicate
    )

    if stale_mode == "mismatched_types":
        first = first.append_column(
            "_relevance_score", pa.array([9.0, 8.0], type=pa.float32())
        )
        second = second.append_column(
            "_relevance_score", pa.array([7.0, 6.0], type=pa.float64())
        )
    else:
        first = first.append_column(
            "_relevance_score", pa.array([9.0, 8.0], type=pa.float32())
        ).append_column("_relevance_score", pa.array([3.0, 2.0], type=pa.float32()))
        second = second.append_column(
            "_relevance_score", pa.array([7.0, 6.0], type=pa.float32())
        )

    result = reranker.rerank_multivector(
        [first, second], query="q", deduplicate=deduplicate
    )

    assert result.column_names.count("_relevance_score") == 1
    assert result.schema.field("_relevance_score").type == pa.float32()
    assert result.equals(expected)


@pytest.mark.parametrize(
    "reranker, expected",
    [
        (RRFReranker(), [2 / 61, 1 / 63]),
        (MRRReranker(), [1.0, 1 / 6]),
    ],
)
@pytest.mark.parametrize("method", ["hybrid", "multivector"])
def test_rank_fusion_counts_only_the_first_hit_per_ranking(reranker, expected, method):
    # Row 10 gets one vote from each list. Row 20 remains at rank three.
    first = pa.table({"_rowid": [10, 10, 20]})
    second = pa.table({"_rowid": [10]})

    if method == "hybrid":
        result = reranker.rerank_hybrid("query", first, second)
    else:
        result = reranker.rerank_multivector([first, second])
        kept = reranker.rerank_multivector([first, second], deduplicate=False)
        assert kept["_rowid"].to_pylist() == [10, 10, 10, 20]
        assert kept["_relevance_score"].to_pylist() == pytest.approx(
            [expected[0]] * 3 + [expected[1]]
        )

    assert result["_rowid"].to_pylist() == [10, 20]
    assert result["_relevance_score"].to_pylist() == pytest.approx(expected)


@pytest.mark.parametrize("reranker_cls", [RRFReranker, MRRReranker])
@pytest.mark.parametrize("deduplicate", [True, False])
def test_rank_fusion_multivector_rejects_null_row_ids(reranker_cls, deduplicate):
    first = pa.table({"_rowid": [1, 2], "text": ["a", "b"]})
    second = pa.table({"_rowid": [2, None, None], "text": ["b", "c", "d"]})

    with pytest.raises(ValueError, match="'_rowid' must not contain nulls"):
        reranker_cls().rerank_multivector([first, second], deduplicate=deduplicate)


@pytest.mark.parametrize("reranker_cls", [RRFReranker, MRRReranker])
def test_rank_fusion_multivector_can_keep_duplicate_rows(reranker_cls):
    first = pa.table({"_rowid": [10, 20], "_distance": [0.125, 0.25]})
    second = pa.table({"_rowid": [20, 30], "_distance": [0.0625, 0.5]})
    reranker = reranker_cls(return_score="all")

    default = reranker.rerank_multivector([first, second])
    assert default["_rowid"].to_pylist() == [20, 10, 30]
    assert default["_distance"].to_pylist()[0] == 0.25

    duplicates = reranker.rerank_multivector([first, second], deduplicate=False)
    assert duplicates["_rowid"].to_pylist() == [20, 20, 10, 30]
    assert sorted(duplicates["_distance"].to_pylist()[:2]) == [0.0625, 0.25]
    default_scores = default["_relevance_score"].to_pylist()
    assert duplicates["_relevance_score"].to_pylist() == [
        default_scores[0],
        *default_scores,
    ]


@pytest.mark.parametrize(
    "reranker_cls", [RRFReranker, MRRReranker, LinearCombinationReranker]
)
@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize("vector_id, fts_id", [(None, None), (None, 1), (1, None)])
def test_hybrid_rejects_null_row_ids(reranker_cls, return_score, vector_id, fts_id):
    vector = pa.table(
        {"_rowid": pa.array([vector_id], pa.uint64()), "_distance": [0.1]}
    )
    fts = pa.table({"_rowid": pa.array([fts_id], pa.uint64()), "_score": [1.0]})

    with pytest.raises(ValueError, match="'_rowid' must not contain nulls"):
        reranker_cls(return_score=return_score).rerank_hybrid("query", vector, fts)


@pytest.mark.parametrize("reranker_cls", [RRFReranker, MRRReranker])
def test_rank_fusion_return_score_all_keeps_both_scores(reranker_cls):
    # A row found by both searches must keep its vector `_distance` and its FTS
    # `_score` when the reranker is asked to return all scores.
    vector_results = pa.table(
        {
            "_rowid": pa.array([1, 2], type=pa.uint64()),
            "text": ["a", "b"],
            "_distance": pa.array([0.1, 0.2], type=pa.float32()),
        }
    )
    fts_results = pa.table(
        {
            "_rowid": pa.array([2, 3], type=pa.uint64()),
            "text": ["b", "c"],
            "_score": pa.array([5.0, 4.0], type=pa.float32()),
        }
    )

    result = reranker_cls(return_score="all").rerank_hybrid(
        "query", vector_results, fts_results
    )
    rows = {row["_rowid"]: row for row in result.to_pylist()}

    assert rows[1]["_distance"] == pytest.approx(0.1)
    assert rows[1]["_score"] is None
    assert rows[2]["_distance"] == pytest.approx(0.2)
    assert rows[2]["_score"] == pytest.approx(5.0)
    assert rows[3]["_distance"] is None
    assert rows[3]["_score"] == pytest.approx(4.0)


@pytest.mark.parametrize(
    "payload",
    [
        pa.array([1001, 2002, 3003], type=pa.time64("ns")),
        pa.FixedShapeTensorArray.from_numpy_ndarray(
            np.arange(12, dtype=np.float32).reshape(3, 2, 2)
        ),
    ],
    ids=["nanosecond-time", "tensor"],
)
def test_hybrid_all_scores_preserves_arrow_payload(mem_db, payload):
    from lancedb.index import FTS

    table = mem_db.create_table(
        "documents",
        pa.table(
            {
                "id": [0, 1, 2],
                "text": ["apple", "apple tart", "orange"],
                "vector": pa.array([[1, 2], [3, 4], [5, 6]], pa.list_(pa.float32(), 2)),
                "payload": payload,
            }
        ),
    )
    table.create_index("text", config=FTS())
    result = (
        table.search(query_type="hybrid")
        .text("apple")
        .vector([1, 2])
        .rerank(RRFReranker(return_score="all"))
        .limit(3)
        .to_arrow()
        .sort_by("id")
    )
    assert result["payload"].combine_chunks().equals(payload)


class _MergeResultsReranker(Reranker):
    def rerank_hybrid(self, query, vector_results, fts_results):
        merged = self.merge_results(vector_results, fts_results)
        scores = pa.array([1.0] * len(merged), type=pa.float32())
        return self._keep_relevance_score(self._set_relevance_scores(merged, scores))


USER_SCORE_RERANKERS = [
    RRFReranker(),
    RRFReranker(return_score="all"),
    MRRReranker(return_score="all"),
    LinearCombinationReranker(return_score="all"),
    _MergeResultsReranker(),
]


@pytest.mark.parametrize("column", ["_distance", "_score"])
@pytest.mark.parametrize("reranker", USER_SCORE_RERANKERS)
def test_hybrid_search_with_user_score_column(mem_db, reranker, column):
    # A table can have its own column with the name of a search score.
    table = mem_db.create_table(
        "docs",
        [
            {"id": 0, "text": "apple", "vector": [0.0, 0.0], column: "a"},
            {"id": 1, "text": "banana", "vector": [1.0, 0.0], column: "b"},
            {"id": 2, "text": "apple", "vector": [9.0, 0.0], column: "c"},
        ],
    )
    table.create_index("text", config=FTS())

    def search(vectors, text):
        query = table.search(query_type="hybrid").vector(vectors).text(text)
        result = query.distance_range(upper_bound=5.0).rerank(reranker).to_arrow()
        if reranker.score == "all":
            assert result.schema.field("_distance").type == pa.float32()
            assert result.schema.field("_score").type == pa.float32()
        return sorted(result["id"].to_pylist())

    near, far = [0.0, 0.0], [100.0, 100.0]
    assert search(near, "apple") == [0, 1, 2]
    assert search(far, "apple") == [0, 2]
    assert search(near, "cherry") == [0, 1]
    assert search(far, "cherry") == []
    assert search([near, far], "apple") == [0, 0, 1, 2, 2]


@pytest.mark.parametrize("user_type", [pa.float32(), pa.float64(), pa.string()])
@pytest.mark.parametrize("reranker", USER_SCORE_RERANKERS)
def test_rerank_hybrid_ignores_user_score_columns(reranker, user_type):
    vector = pa.table(
        {
            "_rowid": pa.array([0, 1], pa.uint64()),
            "_distance": pa.array([0.25, 0.5], pa.float32()),
        }
    )
    fts = pa.table(
        {
            "_rowid": pa.array([1, 2], pa.uint64()),
            "_score": pa.array([0.75, 1.0], pa.float32()),
        }
    )
    user = pa.array([7, 8]).cast(user_type)
    vector_with_user = vector.append_column("_score", user)
    fts_with_user = fts.append_column("_distance", user)

    for rows in [slice(0, 2), slice(0, 0)]:
        expected = reranker.rerank_hybrid("q", vector, fts[rows])
        result = reranker.rerank_hybrid("q", vector_with_user, fts_with_user[rows])
        assert result.select(expected.column_names).equals(expected)


@pytest.mark.parametrize("user_type", [pa.float32(), pa.string()])
@pytest.mark.parametrize(
    "reranker",
    [
        RRFReranker(return_score="all"),
        MRRReranker(return_score="all"),
        LinearCombinationReranker(return_score="all"),
    ],
)
def test_rerank_hybrid_clears_opposite_user_score_when_other_side_omits_it(
    reranker, user_type
):
    user_vals = (
        pa.array([99.0], pa.float32())
        if user_type == pa.float32()
        else pa.array(["user"])
    )
    vec = pa.table(
        {
            "_rowid": pa.array([1], pa.uint64()),
            "_distance": pa.array([0.1], pa.float32()),
            "_score": user_vals,
            "text": ["a"],
        }
    )
    fts_no_score = pa.table({"_rowid": pa.array([2], pa.uint64()), "text": ["b"]})

    res_no_score = reranker.rerank_hybrid("q", vec, fts_no_score)
    assert res_no_score["_score"].to_pylist() == [None, None]
    assert res_no_score.schema.field("_score").type == pa.float32()

    vec_no_dist = pa.table({"_rowid": pa.array([1], pa.uint64()), "text": ["a"]})
    fts = pa.table(
        {
            "_rowid": pa.array([2], pa.uint64()),
            "_score": pa.array([0.8], pa.float32()),
            "_distance": user_vals,
            "text": ["b"],
        }
    )

    res_no_dist = reranker.rerank_hybrid("q", vec_no_dist, fts)
    assert res_no_dist["_distance"].to_pylist() == [None, None]
    assert res_no_dist.schema.field("_distance").type == pa.float32()


@pytest.mark.parametrize("return_score", ["all", "relevance"])
def test_rrf_rerank_hybrid_handles_duplicate_score_columns(return_score):
    reranker = RRFReranker(return_score=return_score)

    vec = pa.table(
        {
            "_rowid": pa.array([1, 2], pa.uint64()),
            "_distance": pa.array([0.2, 0.4], pa.float32()),
            "_score": pa.array([99.0, 88.0], pa.float32()),
        }
    )
    dup_fts = pa.Table.from_arrays(
        [
            pa.array([2, 3], pa.uint64()),
            pa.array([77.0, 66.0], pa.float32()),
            pa.array([1.5, 0.5], pa.float32()),
        ],
        names=["_rowid", "_score", "_score"],
    )
    res_dup_fts = reranker.rerank_hybrid("q", vec, dup_fts)
    assert res_dup_fts["_rowid"].to_pylist() == [2, 1, 3]
    if return_score == "all":
        assert res_dup_fts.column_names.count("_score") == 1
        assert res_dup_fts.column_names.count("_distance") == 1
        by_id = {row["_rowid"]: row for row in res_dup_fts.to_pylist()}
        assert by_id[1]["_distance"] == pytest.approx(0.2)
        assert by_id[1]["_score"] is None
        assert by_id[2]["_distance"] == pytest.approx(0.4)
        assert by_id[2]["_score"] == pytest.approx(1.5)
        assert by_id[3]["_distance"] is None
        assert by_id[3]["_score"] == pytest.approx(0.5)
    else:
        assert res_dup_fts.column_names == ["_rowid", "_relevance_score"]

    dup_vec = pa.Table.from_arrays(
        [
            pa.array([1], pa.uint64()),
            pa.array([9.0], pa.float32()),
            pa.array([0.2], pa.float32()),
            pa.array([99.0], pa.float32()),
            pa.array([88.0], pa.float32()),
        ],
        names=["_rowid", "_distance", "_distance", "_score", "_score"],
    )
    dup_fts_dist = pa.Table.from_arrays(
        [
            pa.array([2], pa.uint64()),
            pa.array([1.0], pa.float32()),
            pa.array([7.0], pa.float32()),
            pa.array([6.0], pa.float32()),
        ],
        names=["_rowid", "_score", "_distance", "_distance"],
    )
    res_dup_both = reranker.rerank_hybrid("q", dup_vec, dup_fts_dist)
    assert res_dup_both["_rowid"].to_pylist() == [1, 2]
    if return_score == "all":
        assert res_dup_both.column_names.count("_score") == 1
        assert res_dup_both.column_names.count("_distance") == 1
        assert res_dup_both["_distance"].to_pylist() == pytest.approx([0.2, None])
        assert res_dup_both["_score"].to_pylist() == pytest.approx([None, 1.0])
    else:
        assert res_dup_both.column_names == ["_rowid", "_relevance_score"]


@pytest.mark.parametrize("single_row", [False, True], ids=["multi-row", "single-row"])
@pytest.mark.parametrize("reranker_cls", [RRFReranker, MRRReranker, CohereReranker])
def test_hybrid_return_all_keeps_first_duplicate_vector_rowid(
    reranker_cls, single_row, monkeypatch
):
    if single_row:
        vec = pa.table(
            {
                "_rowid": pa.array([1, 1], pa.uint64()),
                "_distance": pa.array([0.1, 0.9], pa.float32()),
                "text": ["best_vec", "worst_vec"],
            }
        )
        fts = pa.table(
            {
                "_rowid": pa.array([1], pa.uint64()),
                "_score": pa.array([5.0], pa.float32()),
                "text": ["fts_1"],
            }
        )
    else:
        vec = pa.table(
            {
                "_rowid": pa.array([1, 1, 2, 2], pa.uint64()),
                "_distance": pa.array([0.1, 0.9, 0.2, 0.8], pa.float32()),
                "text": ["best_vec", "worst_vec", "best_vec_2", "worst_vec_2"],
            }
        )
        fts = pa.table(
            {
                "_rowid": pa.array([1, 2], pa.uint64()),
                "_score": pa.array([5.0, 4.0], pa.float32()),
                "text": ["fts_1", "fts_2"],
            }
        )

    def make_reranker(return_score: str):
        r = reranker_cls(return_score=return_score)
        if reranker_cls is CohereReranker:
            monkeypatch.setattr(
                r,
                "_rerank",
                lambda tbl, q: r._set_relevance_scores(
                    tbl,
                    pa.array(
                        [float(len(tbl) - i) for i in range(len(tbl))],
                        type=pa.float32(),
                    ),
                ),
            )
        return r

    rel = make_reranker("relevance").rerank_hybrid("q", vec, fts)
    all_scores = make_reranker("all").rerank_hybrid("q", vec, fts)

    assert all_scores["_rowid"].to_pylist() == rel["_rowid"].to_pylist()
    assert all_scores["text"].to_pylist() == rel["text"].to_pylist()
    by_id = {row["_rowid"]: row for row in all_scores.to_pylist()}
    assert by_id[1]["text"] == "best_vec"
    assert by_id[1]["_distance"] == pytest.approx(0.1)
    assert by_id[1]["_score"] == pytest.approx(5.0)
    if not single_row:
        assert by_id[2]["text"] == "best_vec_2"
        assert by_id[2]["_distance"] == pytest.approx(0.2)
        assert by_id[2]["_score"] == pytest.approx(4.0)


def test_rrf_reranker_distance():
    data = pa.table(
        {
            "vector": pa.FixedSizeListArray.from_arrays(
                pc.random(32 * 1024).cast(pa.float32()), 32
            ),
            "text": pa.array(["hello"] * 1024),
        }
    )
    db = lancedb.connect("memory://")
    table = db.create_table("test", data)

    table.create_index(num_partitions=1, num_sub_vectors=2)
    table.create_fts_index("text")

    reranker = RRFReranker(return_score="all")

    hybrid_results = (
        table.search(query_type="hybrid")
        .vector([0.0] * 32)
        .text("hello")
        .with_row_id(True)
        .rerank(reranker)
        .to_list()
    )
    hybrid_distances = {row["_rowid"]: row["_distance"] for row in hybrid_results}
    hybrid_scores = {row["_rowid"]: row["_score"] for row in hybrid_results}

    vector_results = table.search([0.0] * 32).with_row_id(True).to_list()
    vector_distances = {row["_rowid"]: row["_distance"] for row in vector_results}

    fts_results = table.search("hello", query_type="fts").with_row_id(True).to_list()
    fts_scores = {row["_rowid"]: row["_score"] for row in fts_results}

    found_match = False
    for rowid, distance in hybrid_distances.items():
        if rowid in vector_distances:
            found_match = True
            assert distance == vector_distances[rowid], "Distance mismatch"
    assert found_match, "No results matched between hybrid and vector search"

    found_match = False
    for rowid, score in hybrid_scores.items():
        if rowid in fts_scores and fts_scores[rowid] is not None:
            found_match = True
            assert score == fts_scores[rowid], "Score mismatch"
    assert found_match, "No results matched between hybrid and fts search"

    # Test for empty fts results
    fts_results = (
        table.search("abcxyz" * 100, query_type="fts").with_row_id(True).to_list()
    )
    hybrid_results = (
        table.search(query_type="hybrid")
        .vector([0.0] * 32)
        .text("abcxyz" * 100)
        .with_row_id(True)
        .rerank(reranker)
        .to_list()
    )
    assert len(fts_results) == 0
    # confirm if _rowid, _score, _distance & _relevance_score are present in hybrid
    assert len(hybrid_results) > 0
    assert "_rowid" in hybrid_results[0]
    assert "_score" in hybrid_results[0]
    assert "_distance" in hybrid_results[0]
    assert "_relevance_score" in hybrid_results[0]


@pytest.mark.skipif(
    os.environ.get("COHERE_API_KEY") is None, reason="COHERE_API_KEY not set"
)
def test_cohere_reranker(tmp_path):
    pytest.importorskip("cohere")
    reranker = CohereReranker()
    table, schema = get_test_table(tmp_path)
    _run_test_reranker(reranker, table, "single player experience", None, schema)


def test_cross_encoder_reranker(tmp_path):
    pytest.importorskip("sentence_transformers")
    reranker = CrossEncoderReranker()
    table, schema = get_test_table(tmp_path)
    _run_test_reranker(reranker, table, "single player experience", None, schema)


def test_cross_encoder_reranker_kwargs(tmp_path):
    pytest.importorskip("sentence_transformers")
    reranker = CrossEncoderReranker(batch_size=4, max_length=64)
    assert reranker.model.max_length == 64
    table, schema = get_test_table(tmp_path)
    _run_test_reranker(reranker, table, "single player experience", None, schema)


def test_colbert_reranker(tmp_path):
    pytest.importorskip("rerankers")
    reranker = ColbertReranker()
    table, schema = get_test_table(tmp_path)
    _run_test_reranker(reranker, table, "single player experience", None, schema)


def test_answerdotai_reranker(tmp_path):
    pytest.importorskip("rerankers")
    reranker = AnswerdotaiRerankers()
    table, schema = get_test_table(tmp_path)
    _run_test_reranker(reranker, table, "single player experience", None, schema)


@pytest.mark.skipif(
    os.environ.get("OPENAI_API_KEY") is None
    or os.environ.get("OPENAI_BASE_URL") is not None,
    reason="OPENAI_API_KEY not set",
)
def test_openai_reranker(tmp_path):
    pytest.importorskip("openai")
    table, schema = get_test_table(tmp_path)
    reranker = OpenaiReranker()
    _run_test_reranker(reranker, table, "single player experience", None, schema)


def test_openai_reranker_does_not_send_temperature():
    reranker = OpenaiReranker(api_key="test-key")
    create = MagicMock()
    create.return_value.choices = [
        MagicMock(
            message=MagicMock(
                content='{"documents": [{"index": 0, "relevance_score": 0.5}]}'
            )
        )
    ]
    reranker.__dict__["_client"] = MagicMock()
    reranker.__dict__["_client"].chat.completions.create = create

    reranker._rerank(pa.table({"text": ["a"]}), "query")

    assert "temperature" not in create.call_args.kwargs


@pytest.mark.parametrize(
    ("environment_variable", "dependency", "make_reranker", "message"),
    [
        (
            "OPENAI_API_KEY",
            "openai",
            lambda: OpenaiReranker(api_key=None),
            "OPENAI_API_KEY not set. Either set it in your environment or "
            "pass it as `api_key` argument to the OpenaiReranker.",
        ),
        (
            "COHERE_API_KEY",
            "cohere",
            lambda: CohereReranker(api_key=None),
            "COHERE_API_KEY not set. Either set it in your environment or "
            "pass it as `api_key` argument to the CohereReranker.",
        ),
        (
            "VOYAGE_API_KEY",
            "voyageai",
            lambda: VoyageAIReranker(model_name="rerank-2.5", api_key=None),
            "VOYAGE_API_KEY not set. Either set it in your environment or "
            "pass it as `api_key` argument to the VoyageAIReranker.",
        ),
        (
            "JINA_API_KEY",
            "requests",
            lambda: JinaReranker(api_key=None),
            "JINA_API_KEY not set. Either set it in your environment or "
            "pass it as `api_key` argument to the JinaReranker.",
        ),
    ],
    ids=["openai", "cohere", "voyageai", "jina"],
)
def test_reranker_missing_api_key_message(
    monkeypatch, environment_variable, dependency, make_reranker, message
):
    monkeypatch.delenv(environment_variable, raising=False)
    # The SDK is imported before the key check; a stub keeps the test offline.
    monkeypatch.setitem(sys.modules, dependency, MagicMock(spec=[]))
    reranker = make_reranker()

    with pytest.raises(ValueError) as exc_info:
        reranker._client

    assert str(exc_info.value) == message


@pytest.mark.parametrize("reranker", [MRRReranker(), RRFReranker()], ids=["mrr", "rrf"])
def test_rerank_multivector_missing_rowid_message(reranker):
    results = [pa.table({"id": [1]}), pa.table({"id": [2]})]

    with pytest.raises(ValueError) as exc_info:
        reranker.rerank_multivector(results)

    assert str(exc_info.value) == (
        "'_rowid' is required for deduplication. "
        "add _rowid to search results like this: "
        "`search().with_row_id(True)`"
    )


@pytest.mark.skipif(
    os.environ.get("JINA_API_KEY") is None, reason="JINA_API_KEY not set"
)
def test_jina_reranker(tmp_path):
    pytest.importorskip("jina")
    table, schema = get_test_table(tmp_path)
    reranker = JinaReranker()
    _run_test_reranker(reranker, table, "single player experience", None, schema)


@pytest.mark.skipif(
    os.environ.get("VOYAGE_API_KEY") is None, reason="VOYAGE_API_KEY not set"
)
def test_voyageai_reranker(tmp_path):
    pytest.importorskip("voyageai")
    reranker = VoyageAIReranker(model_name="rerank-2.5")
    table, schema = get_test_table(tmp_path)
    _run_test_reranker(reranker, table, "single player experience", None, schema)


class _FakeTypeSafeClient:
    """Stands in for ``typesafe_sdk.TypeSafeClient``; scores by word overlap."""

    def __init__(self):
        self.requests = []

    def system_one(self, state, questions, model):
        self.requests.append((state, questions, model))
        query_words = set(state["query"].lower().split())
        answers = {}
        for key, question in questions.items():
            document = (
                state["document"]
                if "document" in state
                else question["instructions"]["document"]
            )
            doc_words = set(document.lower().split())
            noul = len(query_words & doc_words) / len(query_words)
            answers[key] = type("NoulAnswer", (), {"noul": noul})()
        return type("SystemOneResponse", (), {"answers": answers})()


@pytest.mark.parametrize("batch_size", [1, 40])
@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_typesafe_reranker_with_fake_client(tmp_path, batch_size, return_score):
    reranker = TypeSafeReranker(
        max_concurrency=4, batch_size=batch_size, return_score=return_score
    )
    reranker._client = _FakeTypeSafeClient()
    table, schema = get_test_table(tmp_path)
    _run_test_reranker(reranker, table, "single player experience", None, schema)

    state, questions, model = reranker._client.requests[0]
    assert model == "jev-latest"
    if batch_size == 1:
        assert set(state) == {"query", "document"}
        assert questions == {
            "relevance": {
                "type": "noul",
                "instructions": reranker.instructions,
                "criteria": reranker.criteria,
            }
        }
    else:
        assert set(state) == {"query"}
        assert 1 <= len(questions) <= batch_size


def test_reranked_vector_query_respects_batch_size(mem_db):
    table = mem_db.create_table("docs", _query_text_table_data())
    reranker = TypeSafeReranker()
    reranker._client = _FakeTypeSafeClient()
    query = table.search([0.1, 0.2]).rerank(reranker, query_string="goodbye world")

    # Sorting by relevance can combine the original batches into one Arrow chunk.
    batches = list(query.to_batches(batch_size=2))

    assert max(batch.num_rows for batch in batches) <= 2
    result = pa.Table.from_batches(batches)
    assert result["text"].to_pylist() == ["goodbye world", "hello world", "hello there"]
    assert result["_relevance_score"].to_pylist() == [1.0, 0.5, 0.0]


@pytest.mark.parametrize("batch_size", [-1, 2**32])
def test_reranked_vector_query_validates_batch_size_before_execution(
    mem_db, monkeypatch, batch_size
):
    table = mem_db.create_table("docs", _query_text_table_data())
    vector_results = table.search([0.1, 0.2]).to_arrow()
    reranker = TypeSafeReranker()
    reranker._client = _FakeTypeSafeClient()
    query = table.search([0.1, 0.2]).rerank(reranker, query_string="goodbye world")

    executed = False

    def fake_execute_query(*args, **kwargs):
        nonlocal executed
        executed = True
        return vector_results.to_reader()

    monkeypatch.setattr(table, "_execute_query", fake_execute_query)

    with pytest.raises(OverflowError, match="unsigned 32-bit"):
        query.to_batches(batch_size=batch_size)

    assert not executed


def test_typesafe_reranker_scores_each_row():
    reranker = TypeSafeReranker(
        column="body",
        instructions="Is this about cats?",
        criteria={},
        return_score="all",
    )
    reranker._client = _FakeTypeSafeClient()
    results = pa.table(
        {
            "body": ["dogs bark", "cats purr and cats nap", None, "cats"],
            "_distance": [0.1, 0.2, 0.3, 0.4],
        }
    )

    reranked = reranker.rerank_vector("cats nap", results)

    assert reranked["body"].to_pylist() == [
        "cats purr and cats nap",
        "cats",
        "dogs bark",
        None,
    ]
    assert reranked["_relevance_score"].to_pylist() == [1.0, 0.5, 0.0, 0.0]
    assert reranked["_distance"].to_pylist() == [0.2, 0.4, 0.1, 0.3]
    # Null documents are scored 0 without a request.
    assert len(reranker._client.requests) == 3
    assert reranker._client.requests[0][1] == {
        "relevance": {"type": "noul", "instructions": "Is this about cats?"}
    }


def test_typesafe_reranker_rejects_invalid_arguments():
    with pytest.raises(ValueError, match="criteria keys"):
        TypeSafeReranker(criteria={"yes": "relevant"})
    with pytest.raises(ValueError, match="max_concurrency"):
        TypeSafeReranker(max_concurrency=0)


@pytest.mark.skipif(
    os.environ.get("TYPESAFE_API_KEY") is None, reason="TYPESAFE_API_KEY not set"
)
def test_typesafe_reranker(tmp_path):
    pytest.importorskip("typesafe_sdk")
    reranker = TypeSafeReranker()
    table, schema = get_test_table(tmp_path)
    _run_test_reranker(
        reranker,
        table,
        "single player experience",
        None,
        schema,
        deterministic=False,
    )


def test_empty_result_reranker():
    pytest.importorskip("sentence_transformers")
    db = lancedb.connect("memory://")

    # Define schema
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("text", pa.string()),
            ("vector", pa.list_(pa.float32(), 128)),  # 128-dimensional vector
        ]
    )

    # Create empty table with schema
    empty_table = db.create_table("empty_table", schema=schema, mode="overwrite")
    empty_table.create_fts_index("text", replace=True)
    for reranker in [
        CrossEncoderReranker(),
        # ColbertReranker(),
        # AnswerdotaiRerankers(),
        # OpenaiReranker(),
        # JinaReranker(),
        # VoyageAIReranker(model_name="rerank-2"),
    ]:
        results = (
            empty_table.search(list(range(128)))
            .limit(3)
            .rerank(reranker, "query")
            .to_arrow()
        )
        # check if empty set contains _relevance_score column
        assert "_relevance_score" in results.column_names
        assert len(results) == 0

        results = (
            empty_table.search("query", query_type="fts")
            .limit(3)
            .rerank(reranker)
            .to_arrow()
        )


@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_empty_hybrid_result_preserves_payload_schema(tmp_path, return_score):
    schema = pa.schema(
        [
            pa.field("text", pa.string(), nullable=False, metadata={"lang": "en"}),
            pa.field("vector", pa.list_(pa.float32(), 2)),
        ],
        metadata={"source": "documents"},
    )
    data = pa.Table.from_pylist([{"text": "red fox", "vector": [1.0, 2.0]}], schema)
    table = lancedb.connect(tmp_path).create_table("t", data)
    table.create_index("text", config=FTS())

    def search(where):
        query = table.search(query_type="hybrid").vector([1.0, 2.0]).text("fox")
        query = query.where(where, prefilter=True).rerank(
            RRFReranker(return_score=return_score)
        )
        return query.to_arrow().select(["text", "vector"])

    empty = search("text = 'none'")
    assert empty.num_rows == 0
    assert empty.schema.equals(search("text = 'red fox'").schema, check_metadata=True)


def test_empty_hybrid_result_reranker():
    """Test that hybrid search with empty results after filtering doesn't crash.

    Regression test for https://github.com/lancedb/lancedb/issues/2425
    """
    from lancedb.query import LanceHybridQueryBuilder

    # Simulate empty vector and FTS results with the expected schema
    vector_schema = pa.schema(
        [
            ("text", pa.string()),
            ("vector", pa.list_(pa.float32(), 4)),
            ("_rowid", pa.uint64()),
            ("_distance", pa.float32()),
        ]
    )
    fts_schema = pa.schema(
        [
            ("text", pa.string()),
            ("vector", pa.list_(pa.float32(), 4)),
            ("_rowid", pa.uint64()),
            ("_score", pa.float32()),
        ]
    )
    empty_vector = pa.table(
        {
            "text": pa.array([], type=pa.string()),
            "vector": pa.array([], type=pa.list_(pa.float32(), 4)),
            "_rowid": pa.array([], type=pa.uint64()),
            "_distance": pa.array([], type=pa.float32()),
        },
        schema=vector_schema,
    )
    empty_fts = pa.table(
        {
            "text": pa.array([], type=pa.string()),
            "vector": pa.array([], type=pa.list_(pa.float32(), 4)),
            "_rowid": pa.array([], type=pa.uint64()),
            "_score": pa.array([], type=pa.float32()),
        },
        schema=fts_schema,
    )

    for reranker in [LinearCombinationReranker(), RRFReranker()]:
        result = LanceHybridQueryBuilder._combine_hybrid_results(
            fts_results=empty_fts,
            vector_results=empty_vector,
            norm="score",
            fts_query="nonexistent query",
            reranker=reranker,
            limit=10,
            with_row_ids=False,
        )
        assert len(result) == 0
        assert "_relevance_score" in result.column_names
        assert "_rowid" not in result.column_names

    # Also test with with_row_ids=True
    result = LanceHybridQueryBuilder._combine_hybrid_results(
        fts_results=empty_fts,
        vector_results=empty_vector,
        norm="score",
        fts_query="nonexistent query",
        reranker=LinearCombinationReranker(),
        limit=10,
        with_row_ids=True,
    )
    assert len(result) == 0
    assert "_relevance_score" in result.column_names
    assert "_rowid" in result.column_names


@pytest.mark.parametrize("reranker_cls", [LinearCombinationReranker, RRFReranker])
@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_empty_hybrid_result_keeps_reranker_columns(
    tmp_path, reranker_cls, return_score
):
    # A filter that matches nothing must not change which columns come back.
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "t",
        pa.table(
            {
                "text": ["red fox", "blue fox"],
                "vector": pa.array([[1.0, 2.0], [3.0, 4.0]], pa.list_(pa.float32(), 2)),
            }
        ),
    )
    table.create_fts_index("text")
    reranker = reranker_cls(return_score=return_score)

    def columns(where):
        query = table.search(query_type="hybrid").vector([1.0, 2.0]).text("fox")
        query = query.where(where, prefilter=True).rerank(reranker)
        return query.to_arrow().column_names

    assert columns("text = 'none'") == columns("text != 'none'")


def test_empty_hybrid_result_skips_keep_relevance_score_override(tmp_path):
    # An override written for non-empty results must not run on the empty path.
    class FirstRowReranker(LinearCombinationReranker):
        def _keep_relevance_score(self, combined_results):
            combined_results["_relevance_score"][0]
            return super()._keep_relevance_score(combined_results)

    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "t",
        pa.table(
            {
                "text": ["red fox", "blue fox"],
                "vector": pa.array([[1.0, 2.0], [3.0, 4.0]], pa.list_(pa.float32(), 2)),
            }
        ),
    )
    table.create_fts_index("text")
    query = table.search(query_type="hybrid").vector([1.0, 2.0]).text("fox")
    query = query.where("text = 'none'", prefilter=True).rerank(FirstRowReranker())
    assert query.to_arrow().num_rows == 0


@pytest.mark.asyncio
async def test_empty_hybrid_result_deduplicates_existing_relevance_score(tmp_path):
    data = pa.table(
        {
            "id": [1, 2],
            "text": ["red fox", "blue fox"],
            "vector": pa.array([[1.0, 2.0], [3.0, 4.0]], pa.list_(pa.float32(), 2)),
            "_relevance_score": pa.array([0.5, 0.25], type=pa.float64()),
        }
    )
    sync_db = lancedb.connect(tmp_path / "sync")
    sync_table = sync_db.create_table("t", data)
    sync_table.create_fts_index("text")

    sync_empty = (
        sync_table.search(query_type="hybrid")
        .vector([1.0, 2.0])
        .text("fox")
        .where("text = 'none'", prefilter=True)
        .to_arrow()
    )
    assert sync_empty.num_rows == 0
    assert sync_empty.column_names.count("_relevance_score") == 1
    assert sync_empty.schema.field("_relevance_score").type == pa.float32()

    async_db = await lancedb.connect_async(tmp_path / "async")
    async_table = await async_db.create_table("t", data)
    await async_table.create_index("text", config=lancedb.index.FTS())

    async_empty = await (
        async_table.query()
        .nearest_to([1.0, 2.0])
        .nearest_to_text("fox")
        .where("text = 'none'")
        .to_arrow()
    )
    assert async_empty.num_rows == 0
    assert async_empty.column_names.count("_relevance_score") == 1
    assert async_empty.schema.field("_relevance_score").type == pa.float32()


@pytest.mark.parametrize("norm", ["score", "rank"])
def test_hybrid_return_all_restores_original_scores(norm):
    from lancedb.query import LanceHybridQueryBuilder

    vector_results = pa.table(
        {
            "text": ["a", "b", "c"],
            "_rowid": pa.array([0, 1, 2], type=pa.uint64()),
            "_distance": pa.array([0.5, 2.5, 10.0], type=pa.float32()),
        }
    )
    fts_results = pa.table(
        {
            "text": ["b", "a"],
            "_rowid": pa.array([1, 0], type=pa.uint64()),
            "_score": pa.array([3.25, 1.75], type=pa.float32()),
        }
    )

    result = LanceHybridQueryBuilder._combine_hybrid_results(
        fts_results=fts_results,
        vector_results=vector_results,
        norm=norm,
        fts_query="query",
        reranker=RRFReranker(return_score="all"),
        limit=10,
        with_row_ids=True,
    )

    # The raw distances and scores are returned, not the normalized values
    # or ranks used for reranking.
    rows = {row["_rowid"]: row for row in result.to_pylist()}
    assert rows[0]["_distance"] == 0.5
    assert rows[1]["_distance"] == 2.5
    assert rows[2]["_distance"] == 10.0
    assert rows[0]["_score"] == 1.75
    assert rows[1]["_score"] == 3.25
    assert rows[2]["_score"] is None


@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize("first_row_id", [1, 2**63])
@pytest.mark.parametrize("score_type", [pa.float32(), pa.float64()])
def test_model_reranker_preserves_arrow_schema(
    mocker, return_score, first_row_id, score_type
):
    common_schema = pa.schema(
        [
            pa.field("_rowid", pa.uint64()),
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
        ],
        metadata={b"source": b"reranker-test"},
    )
    vector_results = pa.Table.from_pylist(
        [
            {
                "_rowid": first_row_id,
                "text": "vector",
                "vector": [1, 0],
                "_distance": 0.1,
            },
            {
                "_rowid": first_row_id + 1,
                "text": "both",
                "vector": [0, 1],
                "_distance": 0.2,
            },
        ],
        schema=common_schema.append(pa.field("_distance", score_type)),
    )
    fts_results = pa.Table.from_pylist(
        [
            {
                "_rowid": first_row_id + 1,
                "text": "both",
                "vector": [0, 1],
                "_score": 0.9,
            },
            {
                "_rowid": first_row_id + 2,
                "text": "fts",
                "vector": [1, 1],
                "_score": 0.8,
            },
        ],
        schema=common_schema.append(pa.field("_score", score_type)),
    )
    reranker = CohereReranker(return_score=return_score)
    reranker._client = mocker.Mock()
    reranker._client.rerank.return_value.results = [
        mocker.Mock(index=index, relevance_score=score)
        for index, score in [(2, 0.9), (1, 0.8), (0, 0.7)]
    ]

    result = reranker.rerank_hybrid("query", vector_results, fts_results)

    assert result.select(common_schema.names).schema.equals(
        common_schema, check_metadata=True
    )
    assert result["_rowid"].to_pylist() == [
        first_row_id + 2,
        first_row_id + 1,
        first_row_id,
    ]
    assert result["text"].to_pylist() == ["fts", "both", "vector"]
    if return_score == "all":
        assert (
            result["_distance"]
            .combine_chunks()
            .equals(pa.array([None, 0.2, 0.1], type=score_type))
        )
        assert (
            result["_score"]
            .combine_chunks()
            .equals(pa.array([0.8, 0.9, None], type=score_type))
        )


def _dictionary_results(start: int, stop: int) -> pa.Table:
    text = pa.array([f"document {i}" for i in range(start, stop)])
    return pa.table(
        {
            "_rowid": pa.array(range(start, stop), type=pa.uint64()),
            "text": text.dictionary_encode().cast(
                pa.dictionary(pa.int8(), pa.string())
            ),
        },
        metadata={b"test": b"dictionary-results"},
    )


def test_cohere_reranker_preserves_disjoint_dictionaries(mocker):
    table = lancedb.connect("memory://").create_table(
        "documents", _dictionary_results(0, 80).rename_columns(["id", "text"])
    )
    table.add(_dictionary_results(80, 160).rename_columns(["id", "text"]))
    rows = table.search().limit(160).to_arrow()
    ids = rows["id"].to_pylist()
    indices = [i for pair in zip(range(80), range(80, 160)) for i in pair]
    reranker = CohereReranker()
    reranker._client = mocker.Mock()
    reranker._client.rerank.return_value.results = [
        mocker.Mock(index=index, relevance_score=(160 - rank) / 160)
        for rank, index in enumerate(indices)
    ]

    ranked = reranker.rerank_vector("query", rows)

    assert ranked.select(rows.column_names).schema.equals(
        rows.schema, check_metadata=True
    )
    expected = [ids[index] for index in indices]
    assert ranked["id"].to_pylist() == expected
    assert ranked["text"].to_pylist() == [f"document {i}" for i in expected]


@pytest.mark.parametrize(
    "reranker_type", [RRFReranker, MRRReranker, LinearCombinationReranker]
)
@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_hybrid_rerankers_preserve_disjoint_dictionaries(reranker_type, return_score):
    vector = _dictionary_results(0, 80).append_column(
        "_distance", pa.array([0.1] * 80, type=pa.float32())
    )
    fts = _dictionary_results(80, 160).append_column(
        "_score", pa.array([0.9] * 80, type=pa.float32())
    )
    reranker = reranker_type(return_score=return_score)

    ranked = reranker.rerank_hybrid("query", vector, fts)

    payload = ["_rowid", "text"]
    assert ranked.select(payload).schema.equals(
        vector.select(payload).schema, check_metadata=True
    )
    ids = ranked["_rowid"].to_pylist()
    assert sorted(ids) == list(range(160))
    assert ranked["text"].to_pylist() == [f"document {i}" for i in ids]
    scores = ranked["_relevance_score"].to_pylist()
    assert scores == sorted(scores, reverse=True)


@pytest.mark.parametrize(
    "reranker_type", [RRFReranker, MRRReranker, LinearCombinationReranker]
)
@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_hybrid_rerankers_preserve_nested_dictionary(reranker_type, return_score):
    def tags(values):
        return pa.DictionaryArray.from_arrays([0, 0], [values])

    vector = pa.table(
        {"_rowid": [1, 2], "tags": tags(["art", "design"]), "_distance": [0.25, 0.9]}
    )
    fts = pa.table({"_rowid": [3, 4], "tags": tags(["news"]), "_score": [0.75, 0.1]})

    ranked = reranker_type(return_score=return_score).rerank_hybrid("q", vector, fts)

    assert ranked["_rowid"].to_pylist() == [1, 3, 2, 4]
    assert ranked["tags"].type == vector["tags"].type
    assert ranked["tags"].to_pylist() == [["art", "design"], ["news"]] * 2


@pytest.mark.parametrize(
    "reranker_type", [RRFReranker, MRRReranker, LinearCombinationReranker]
)
@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_hybrid_rerankers_preserve_float16_dictionary_values(
    reranker_type, return_score
):
    def discounts(values):
        return pa.DictionaryArray.from_arrays(
            pa.array(range(len(values)), type=pa.int32()),
            pa.array(np.array(values, dtype=np.float16)),
        )

    vector = pa.table(
        {"_rowid": [1, 2], "discount": discounts([0.25, 0.5]), "_distance": [0.1, 0.9]}
    )
    fts = pa.table(
        {"_rowid": [3, 4], "discount": discounts([0.75, 0.125]), "_score": [0.8, 0.1]}
    )

    ranked = reranker_type(return_score=return_score).rerank_hybrid("q", vector, fts)

    assert ranked["discount"].type == vector["discount"].type
    assert ranked["_rowid"].to_pylist() == [1, 3, 2, 4]
    assert ranked["discount"].to_pylist() == [0.25, 0.75, 0.5, 0.125]


def test_cohere_reranker_filters_nulls_from_oversized_dictionary(mocker):
    values = [None, *[f"document {i}" for i in range(130)]]
    dtype = pa.dictionary(pa.int8(), pa.string())
    text = pa.DictionaryArray.from_arrays(
        pa.array([1, 0, 3], pa.int8()), pa.array(values)
    )
    rows = pa.table({"_rowid": [0, 1, 2], "text": text})
    rows.validate(full=True)
    reranker = CohereReranker()
    reranker._client = mocker.Mock()
    reranker._client.rerank.return_value.results = [
        mocker.Mock(index=1, relevance_score=0.9),
        mocker.Mock(index=0, relevance_score=0.5),
    ]

    ranked = reranker.rerank_vector("query", rows)

    assert reranker._client.rerank.call_args.kwargs["documents"] == [
        "document 0",
        "document 2",
    ]
    assert ranked["text"].type == dtype
    assert ranked["_rowid"].to_pylist() == [2, 0]


@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_model_reranker_empty_results_preserve_schema(mocker, return_score):
    common_schema = pa.schema(
        [
            ("_rowid", pa.uint64()),
            ("text", pa.string()),
            ("vector", pa.list_(pa.float32(), 2)),
        ],
        metadata={b"source": b"reranker-test"},
    )
    vector_results = pa.Table.from_pylist(
        [], schema=common_schema.append(pa.field("_distance", pa.float32()))
    )
    fts_results = pa.Table.from_pylist(
        [], schema=common_schema.append(pa.field("_score", pa.float32()))
    )
    reranker = CohereReranker(return_score=return_score)
    reranker._client = mocker.Mock()

    result = reranker.rerank_hybrid("query", vector_results, fts_results)

    assert len(result) == 0
    assert result.select(common_schema.names).schema.equals(
        common_schema, check_metadata=True
    )
    assert result.schema.field("_relevance_score").type == pa.float32()
    reranker._client.rerank.assert_not_called()


@pytest.mark.parametrize(
    ("texts", "expected_ids"),
    [
        (["first document", None, "last document"], [2, 0]),
        ([None, None, None], []),
    ],
)
def test_cohere_reranker_nullable_documents(tmp_path, mocker, texts, expected_ids):
    table = lancedb.connect(tmp_path).create_table(
        "documents",
        pa.table(
            {
                "id": [0, 1, 2],
                "text": pa.array(texts, type=pa.string()),
                "vector": pa.array(
                    [[0.0, 0.0], [0.5, 0.0], [1.0, 0.0]],
                    type=pa.list_(pa.float32(), 2),
                ),
            }
        ),
    )
    reranker = CohereReranker(top_n=2, return_score="all")
    reranker._client = mocker.Mock()

    def rerank(*, documents, **kwargs):
        assert documents == ["first document", "last document"]
        return mocker.Mock(
            results=[
                mocker.Mock(index=1, relevance_score=0.9),
                mocker.Mock(index=0, relevance_score=0.7),
            ]
        )

    reranker._client.rerank.side_effect = rerank
    result = (
        table.search([0.0, 0.0])
        .limit(3)
        .rerank(reranker, query_string="Which document is last?")
        .to_arrow()
    )

    assert result["id"].to_pylist() == expected_ids
    assert result.schema.field("_relevance_score").type == pa.float32()
    assert "_distance" in result.column_names
    if expected_ids:
        assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.7])
        reranker._client.rerank.assert_called_once_with(
            query="Which document is last?",
            documents=["first document", "last document"],
            top_n=2,
            model=reranker.model_name,
        )
    else:
        reranker._client.rerank.assert_not_called()


@pytest.mark.parametrize(
    ("texts", "expected_ids"),
    [
        (["first document", None, "last document"], [2, 0]),
        ([None, None, None], []),
    ],
)
def test_voyageai_reranker_nullable_documents(tmp_path, mocker, texts, expected_ids):
    table = lancedb.connect(tmp_path).create_table(
        "documents",
        pa.table(
            {
                "id": [0, 1, 2],
                "text": pa.array(texts, type=pa.string()),
                "vector": pa.array(
                    [[0.0, 0.0], [0.5, 0.0], [1.0, 0.0]],
                    type=pa.list_(pa.float32(), 2),
                ),
            }
        ),
    )
    reranker = VoyageAIReranker(
        model_name="rerank-2.5", top_n=2, return_score="all", api_key="test"
    )
    reranker._client = mocker.Mock()

    def rerank(*, documents, **kwargs):
        assert documents == ["first document", "last document"]
        return mocker.Mock(
            results=[
                mocker.Mock(index=1, relevance_score=0.9),
                mocker.Mock(index=0, relevance_score=0.7),
            ]
        )

    reranker._client.rerank.side_effect = rerank
    result = (
        table.search([0.0, 0.0])
        .limit(3)
        .rerank(reranker, query_string="Which document is last?")
        .to_arrow()
    )

    assert result["id"].to_pylist() == expected_ids
    assert result.schema.field("_relevance_score").type == pa.float32()
    assert "_distance" in result.column_names
    if expected_ids:
        assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.7])
        reranker._client.rerank.assert_called_once_with(
            query="Which document is last?",
            documents=["first document", "last document"],
            top_k=2,
            model="rerank-2.5",
            truncation=reranker.truncation,
        )
    else:
        reranker._client.rerank.assert_not_called()


def test_cross_encoder_reranker_return_all(tmp_path):
    pytest.importorskip("sentence_transformers")
    reranker = CrossEncoderReranker(return_score="all")
    table, schema = get_test_table(tmp_path)
    query = "single player experience"
    result = (
        table.search(query, query_type="hybrid", vector_column_name="vector")
        .rerank(reranker=reranker)
        .to_arrow()
    )
    assert "_relevance_score" in result.column_names
    assert "_score" in result.column_names
    assert "_distance" in result.column_names


def test_answerdotai_reranker_return_all(tmp_path):
    pytest.importorskip("rerankers")
    reranker = AnswerdotaiRerankers(return_score="all")
    table, schema = get_test_table(tmp_path)
    query = "single player experience"
    result = (
        table.search(query, query_type="hybrid", vector_column_name="vector")
        .rerank(reranker=reranker)
        .to_arrow()
    )
    assert "_relevance_score" in result.column_names
    assert "_score" in result.column_names
    assert "_distance" in result.column_names


# ---------------------------------------------------------------------------
# Regression tests for LinearCombinationReranker scoring bugs (issue #3154)
# ---------------------------------------------------------------------------


def test_linear_combination_best_match_ranks_first():
    """
    The document that is BOTH the closest vector match AND the only FTS match
    must rank first.  Previously _combine_score subtracted from 1, inverting
    the ranking so the worst document ranked highest.
    """
    reranker = LinearCombinationReranker(weight=0.7, return_score="all")

    # rowid 0: perfect vector match, sole FTS match  → should rank 1st
    # rowid 1: mediocre vector, no FTS match
    # rowid 2: bad vector, no FTS match
    vector_results = pa.Table.from_pydict(
        {
            "_rowid": [0, 1, 2],
            "_distance": [0.0, 0.5, 0.9],
        }
    )
    fts_results = pa.Table.from_pydict(
        {
            "_rowid": [0],
            "_score": [1.0],
        }
    )

    combined = reranker.merge_results(vector_results, fts_results, fill=1.0)
    scores = dict(
        zip(
            combined["_rowid"].to_pylist(),
            combined["_relevance_score"].to_pylist(),
        )
    )

    # rowid 0 must have the highest relevance score
    assert scores[0] > scores[1], (
        f"Best match (rowid 0, score={scores[0]:.4f}) should beat "
        f"mid match (rowid 1, score={scores[1]:.4f})"
    )
    assert scores[1] > scores[2], (
        f"Mid match (rowid 1, score={scores[1]:.4f}) should beat "
        f"bad match (rowid 2, score={scores[2]:.4f})"
    )


def test_linear_combination_missing_fts_is_penalised():
    """
    A document with no FTS match must score *lower* than a document that
    has a mediocre FTS match, everything else being equal.  Previously
    missing-FTS entries used fill=1.0 directly, which gave them a reward
    (via the 1-(...) inversion) instead of a penalty.
    """
    reranker = LinearCombinationReranker(weight=0.5, return_score="all")

    vector_results = pa.Table.from_pydict(
        {
            "_rowid": [0, 1],
            "_distance": [0.2, 0.2],  # identical vector scores
        }
    )
    fts_results = pa.Table.from_pydict(
        {
            "_rowid": [0],  # rowid 1 has no FTS match
            "_score": [0.3],  # small FTS score
        }
    )

    combined = reranker.merge_results(vector_results, fts_results, fill=1.0)
    scores = dict(
        zip(
            combined["_rowid"].to_pylist(),
            combined["_relevance_score"].to_pylist(),
        )
    )

    # rowid 0 has a small FTS score; rowid 1 has none.
    # Even a small FTS contribution should beat having none at all.
    assert scores[0] > scores[1], (
        f"Document with FTS score (rowid 0, {scores[0]:.4f}) should beat "
        f"document with no FTS match (rowid 1, {scores[1]:.4f})"
    )


@pytest.mark.parametrize("empty_side", ["vector", "fts"])
def test_linear_combination_empty_side_keeps_weighted_scores(empty_side):
    reranker = LinearCombinationReranker(weight=0.25, fill=0.4, return_score="all")
    vector_results = pa.table(
        {
            "_rowid": pa.array([1], pa.uint64()),
            "_distance": pa.array([0.2], pa.float32()),
        }
    )
    fts_results = pa.table(
        {"_rowid": pa.array([2], pa.uint64()), "_score": pa.array([0.9], pa.float32())}
    )
    both = reranker.rerank_hybrid("query", vector_results, fts_results)
    scores = dict(zip(both["_rowid"].to_pylist(), both["_relevance_score"].to_pylist()))
    if empty_side == "vector":
        result = reranker.rerank_hybrid(
            "query", vector_results.slice(0, 0), fts_results
        )
        row_id, expected, missing_column = 2, 0.825, "_distance"
    else:
        result = reranker.rerank_hybrid(
            "query", vector_results, fts_results.slice(0, 0)
        )
        row_id, expected, missing_column = 1, 0.65, "_score"

    assert result["_rowid"].to_pylist() == [row_id]
    assert result["_relevance_score"].to_pylist() == pytest.approx([expected])
    assert result["_relevance_score"].to_pylist() == [scores[row_id]]
    assert result[missing_column].to_pylist() == [None]


@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize("empty_side, expected", [("vector", 0.15), ("fts", 0.7)])
def test_linear_combination_single_side_preserves_null_scores(
    return_score, empty_side, expected
):
    reranker = LinearCombinationReranker(
        weight=0.25, fill=0.4, return_score=return_score
    )
    row_ids = pa.array([22, 23], pa.uint64())
    scores = pa.array([0.0, None], pa.float32())
    vector_results = pa.table({"_rowid": row_ids, "_distance": scores})
    fts_results = pa.table({"_rowid": row_ids, "_score": scores})
    if empty_side == "vector":
        vector_results = vector_results.slice(0, 0)
        present, missing = "_score", "_distance"
    else:
        fts_results = fts_results.slice(0, 0)
        present, missing = "_distance", "_score"

    result = reranker.rerank_hybrid("query", vector_results, fts_results)

    assert result["_rowid"].to_pylist() == [22, 23]
    relevance = result["_relevance_score"]
    assert relevance.type == pa.float32()
    assert relevance[0].as_py() == pytest.approx(expected)
    assert relevance[1].as_py() is None
    if return_score == "all":
        assert result[present].combine_chunks().equals(scores)
        assert result[missing].combine_chunks().equals(pa.nulls(2, pa.float32()))
    else:
        assert result.column_names == ["_rowid", "_relevance_score"]


@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize("distance, score", [(None, 0.5), (0.5, None)])
def test_linear_combination_preserves_null_scores_with_both_sides(
    return_score, distance, score
):
    reranker = LinearCombinationReranker(
        weight=0.25, fill=0.4, return_score=return_score
    )
    vector = pa.table(
        {
            "_rowid": [1, 2, 3, 4],
            "_distance": pa.array([0.0, distance, 0.2, None], pa.float32()),
        }
    )
    fts = pa.table(
        {
            "_rowid": [1, 2, 5, 6],
            "_score": pa.array([0.0, score, 0.9, None], pa.float32()),
        }
    )

    result = reranker.rerank_hybrid("query", vector, fts)

    # A missing match gets the fill penalty, but an explicit null stays null.
    assert result["_rowid"].to_pylist() == [5, 3, 1, 2, 4, 6]
    relevance = result["_relevance_score"]
    assert relevance.type == pa.float32()
    assert relevance.to_pylist()[:3] == pytest.approx([0.825, 0.65, 0.25])
    assert relevance.to_pylist()[3:] == [None, None, None]
    if return_score == "all":
        assert result["_distance"].to_pylist()[3:] == [distance, None, None]
        assert result["_score"].to_pylist()[3:] == [score, None, None]
    else:
        assert result.column_names == ["_rowid", "_relevance_score"]


@pytest.mark.parametrize("empty_side", ["vector", "fts"])
def test_linear_combination_empty_side_scores_are_null(empty_side):
    """With return_score="all", the missing side's score column is null, not NaN."""
    from lancedb.query import LanceHybridQueryBuilder

    vector_results = pa.table(
        {
            "_rowid": pa.array([1, 2], pa.uint64()),
            "_distance": pa.array([0.1, 0.2], pa.float32()),
        }
    )
    fts_results = pa.table(
        {
            "_rowid": pa.array([1, 2], pa.uint64()),
            "_score": pa.array([5.0, 4.0], pa.float32()),
        }
    )
    if empty_side == "vector":
        expected_present = fts_results["_score"].to_pylist()
        vector_results = vector_results.slice(0, 0)
        missing = "_distance"
        present = "_score"
    else:
        expected_present = vector_results["_distance"].to_pylist()
        fts_results = fts_results.slice(0, 0)
        missing = "_score"
        present = "_distance"

    result = LanceHybridQueryBuilder._combine_hybrid_results(
        fts_results=fts_results,
        vector_results=vector_results,
        norm="score",
        fts_query="query",
        reranker=LinearCombinationReranker(return_score="all"),
        limit=10,
        with_row_ids=True,
    )

    assert result[missing].type == pa.float32()
    assert result[missing].null_count == len(result) == 2
    assert result[present].to_pylist() == expected_present
    assert result["_relevance_score"].to_pylist() == sorted(
        result["_relevance_score"].to_pylist(), reverse=True
    )


@pytest.mark.skipif(
    os.environ.get("WATSONX_API_KEY") is None
    or (
        os.environ.get("WATSONX_PROJECT_ID") is None
        and os.environ.get("WATSONX_SPACE_ID") is None
    ),
    reason="WATSONX_API_KEY and one of WATSONX_PROJECT_ID / "
    "WATSONX_SPACE_ID must be set",
)
def test_watsonx_reranker(tmp_path):
    pytest.importorskip("ibm_watsonx_ai")
    table, schema = get_test_table(tmp_path)
    reranker = WatsonxReranker()
    _run_test_reranker(reranker, table, "single player experience", None, schema)


@pytest.mark.parametrize(
    ("texts", "expected_ids"),
    [
        (["first document", None, "last document"], [2, 0]),
        ([None, None, None], []),
    ],
)
def test_watsonx_reranker_nullable_documents(tmp_path, mocker, texts, expected_ids):
    table = lancedb.connect(tmp_path).create_table(
        "documents",
        pa.table(
            {
                "id": [0, 1, 2],
                "text": pa.array(texts, type=pa.string()),
                "vector": pa.array(
                    [[0.0, 0.0], [0.5, 0.0], [1.0, 0.0]],
                    type=pa.list_(pa.float32(), 2),
                ),
            }
        ),
    )
    reranker = WatsonxReranker(top_n=2, return_score="all")
    reranker._client = mocker.Mock()

    def generate(*, inputs, **kwargs):
        assert inputs == ["first document", "last document"]
        return {"results": [{"index": 1, "score": 0.9}, {"index": 0, "score": 0.7}]}

    reranker._client.generate.side_effect = generate
    result = (
        table.search([0.0, 0.0])
        .limit(3)
        .rerank(reranker, query_string="Which document is last?")
        .to_arrow()
    )

    assert result["id"].to_pylist() == expected_ids
    assert result.schema.field("_relevance_score").type == pa.float32()
    assert "_distance" in result.column_names
    if expected_ids:
        assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.7])
        reranker._client.generate.assert_called_once_with(
            query="Which document is last?",
            inputs=["first document", "last document"],
            params=reranker._build_params(),
        )
    else:
        reranker._client.generate.assert_not_called()


@pytest.mark.parametrize(
    ("texts", "expected_ids"),
    [
        (["first document", None, "last document"], [2, 0]),
        ([None, None, None], []),
    ],
)
def test_cross_encoder_reranker_nullable_documents(
    tmp_path, mocker, texts, expected_ids
):
    pytest.importorskip("torch")
    table = lancedb.connect(tmp_path).create_table(
        "documents",
        pa.table(
            {
                "id": [0, 1, 2],
                "text": pa.array(texts, type=pa.string()),
                "vector": pa.array(
                    [[0.0, 0.0], [0.5, 0.0], [1.0, 0.0]],
                    type=pa.list_(pa.float32(), 2),
                ),
            }
        ),
    )
    reranker = CrossEncoderReranker(device="cpu", return_score="all")
    reranker.model = mocker.Mock()

    def predict(pairs, **kwargs):
        assert pairs == [
            ["Which document is last?", "first document"],
            ["Which document is last?", "last document"],
        ]
        return [0.7, 0.9]

    reranker.model.predict.side_effect = predict
    result = (
        table.search([0.0, 0.0])
        .limit(3)
        .rerank(reranker, query_string="Which document is last?")
        .to_arrow()
    )

    assert result["id"].to_pylist() == expected_ids
    assert result.schema.field("_relevance_score").type == pa.float32()
    assert "_distance" in result.column_names
    if expected_ids:
        assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.7])
        reranker.model.predict.assert_called_once()
    else:
        reranker.model.predict.assert_not_called()


@pytest.mark.parametrize("reranker_cls", [AnswerdotaiRerankers, ColbertReranker])
@pytest.mark.parametrize(
    ("texts", "expected_ids"),
    [
        (["first document", None, "last document"], [2, 0]),
        ([None, None, None], []),
    ],
)
def test_answerdotai_reranker_nullable_documents(
    tmp_path, mocker, reranker_cls, texts, expected_ids
):
    pytest.importorskip("rerankers")
    mocker.patch("rerankers.Reranker")
    table = lancedb.connect(tmp_path).create_table(
        "documents",
        pa.table(
            {
                "id": [0, 1, 2],
                "text": pa.array(texts, type=pa.string()),
                "vector": pa.array(
                    [[0.0, 0.0], [0.5, 0.0], [1.0, 0.0]],
                    type=pa.list_(pa.float32(), 2),
                ),
            }
        ),
    )
    reranker = reranker_cls(return_score="all")
    scores = {"first document": 0.7, "last document": 0.9}

    def rank(query, docs, doc_ids):
        # rerankers raises on a None document, so only text may get here
        assert query == "Which document is last?"
        assert docs == ["first document", "last document"]
        results = mocker.Mock()
        results.get_result_by_docid.side_effect = lambda i: mocker.Mock(
            score=scores[docs[i]]
        )
        return results

    reranker.reranker.rank.side_effect = rank
    result = (
        table.search([0.0, 0.0])
        .limit(3)
        .rerank(reranker, query_string="Which document is last?")
        .to_arrow()
    )

    assert result["id"].to_pylist() == expected_ids
    assert result.schema.field("_relevance_score").type == pa.float32()
    assert "_distance" in result.column_names
    if expected_ids:
        assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.7])
        reranker.reranker.rank.assert_called_once()
    else:
        reranker.reranker.rank.assert_not_called()


class _QueryRecordingReranker(RRFReranker):
    def __init__(self):
        super().__init__()
        self.queries = []

    def rerank_fts(self, query, fts_results):
        self.queries.append(query)
        scores = pa.array([1.0] * len(fts_results), type=pa.float32())
        return fts_results.append_column("_relevance_score", scores)

    def rerank_hybrid(self, query, vector_results, fts_results):
        self.queries.append(query)
        return super().rerank_hybrid(query, vector_results, fts_results)


_FTS_QUERY_TEXTS = [
    pytest.param("hello", "hello", id="str"),
    pytest.param(MatchQuery("hello", "text"), "hello", id="match"),
    pytest.param(PhraseQuery("hello world", "text"), '"hello world"', id="phrase"),
    pytest.param(MultiMatchQuery("hello", ["text"]), "hello", id="multi-match"),
    pytest.param(
        CombinedFieldsQuery("hello world", ["text"]),
        "hello world",
        id="combined-fields",
    ),
    pytest.param(
        BoostQuery(MatchQuery("hello", "text"), MatchQuery("bye", "text")),
        "hello",
        id="boost",
    ),
    pytest.param(
        BooleanQuery(
            [
                (Occur.SHOULD, MatchQuery("world", "text")),
                (Occur.MUST, MatchQuery("hello", "text")),
                (Occur.MUST_NOT, MatchQuery("bye", "text")),
            ]
        ),
        "hello world",
        id="boolean",
    ),
    pytest.param(
        MatchQuery("hello", "text") & MatchQuery("world", "text"),
        "hello world",
        id="and",
    ),
]


def _query_text_table_data():
    return pa.table(
        {
            "text": ["hello world", "hello there", "goodbye world"],
            "vector": pa.array(
                [[0.1, 0.2], [0.3, 0.4], [0.5, 0.6]],
                type=pa.list_(pa.float32(), 2),
            ),
        }
    )


@pytest.mark.parametrize("query,expected", _FTS_QUERY_TEXTS)
def test_rerankers_receive_query_text_sync(tmp_path, query, expected):
    db = lancedb.connect(tmp_path)
    table = db.create_table("test", _query_text_table_data())
    table.create_index("text", config=FTS(with_position=True))

    reranker = _QueryRecordingReranker()
    table.search(query, query_type="fts").rerank(reranker).to_arrow()
    (
        table.search(query_type="hybrid")
        .vector([0.1, 0.2])
        .text(query)
        .rerank(reranker)
        .to_arrow()
    )
    assert reranker.queries == [expected, expected]


@pytest.mark.asyncio
@pytest.mark.parametrize("query,expected", _FTS_QUERY_TEXTS)
async def test_rerankers_receive_query_text_async(tmp_path, query, expected):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("test", _query_text_table_data())
    await table.create_index("text", config=FTS(with_position=True))

    reranker = _QueryRecordingReranker()
    await table.query().nearest_to_text(query).rerank(reranker).to_arrow()
    await (
        table.query()
        .nearest_to([0.1, 0.2])
        .nearest_to_text(query)
        .rerank(reranker)
        .to_arrow()
    )
    assert reranker.queries == [expected, expected]


def test_rerankers_tie_break_by_rowid_ascending():
    # Equal-score ties across RRF, MRR, and LinearCombination (merged & empty-leg)
    # must always break deterministically by `_rowid` ascending.
    vec_tbl = pa.table(
        {
            "_rowid": pa.array([30, 10], pa.uint64()),
            "_distance": pa.array([0.2, 0.2], pa.float32()),
        }
    )
    fts_tbl = pa.table(
        {
            "_rowid": pa.array([20, 5], pa.uint64()),
            "_score": pa.array([0.8, 0.8], pa.float32()),
        }
    )

    # RRF hybrid: rank 1 ties (30, 20) -> [20, 30]; rank 2 ties (10, 5) -> [5, 10]
    rrf = RRFReranker(K=60)
    rrf_out = rrf.rerank_hybrid("q", vec_tbl, fts_tbl)
    assert rrf_out["_rowid"].to_pylist() == [20, 30, 5, 10]
    rrf_mv = rrf.rerank_multivector([vec_tbl, fts_tbl])
    assert rrf_mv["_rowid"].to_pylist() == [20, 30, 5, 10]

    # MRR hybrid & multivector with equal weights: same deterministic tie break
    mrr = MRRReranker(weight_vector=0.5, weight_fts=0.5)
    mrr_out = mrr.rerank_hybrid("q", vec_tbl, fts_tbl)
    assert mrr_out["_rowid"].to_pylist() == [20, 30, 5, 10]
    mrr_mv = mrr.rerank_multivector([vec_tbl, fts_tbl])
    assert mrr_mv["_rowid"].to_pylist() == [20, 30, 5, 10]

    # LinearCombination: merged path + both empty-leg early-return paths
    lin = LinearCombinationReranker(weight=0.5, fill=1.0)
    lin_merged = lin.rerank_hybrid(
        "q",
        pa.table(
            {
                "_rowid": pa.array([30, 10], pa.uint64()),
                "_distance": pa.array([0.2, 0.2], pa.float32()),
            }
        ),
        pa.table(
            {
                "_rowid": pa.array([20], pa.uint64()),
                "_score": pa.array([0.8], pa.float32()),
            }
        ),
    )
    # Row 20 scores 0.5*0.0 + 0.5*0.8 = 0.4; rows 30 & 10 tie at 0.5*0.8 + 0.5*0.0 = 0.4
    assert lin_merged["_rowid"].to_pylist() == [10, 20, 30]

    empty_vec = pa.table(
        {"_rowid": pa.array([], pa.uint64()), "_distance": pa.array([], pa.float32())}
    )
    empty_fts = pa.table(
        {"_rowid": pa.array([], pa.uint64()), "_score": pa.array([], pa.float32())}
    )
    lin_fts_only = lin.rerank_hybrid("q", empty_vec, fts_tbl)
    assert lin_fts_only["_rowid"].to_pylist() == [5, 20]
    lin_vec_only = lin.rerank_hybrid("q", vec_tbl, empty_fts)
    assert lin_vec_only["_rowid"].to_pylist() == [10, 30]


def test_provider_rerankers_tie_break_by_rowid_ascending(mocker):
    from types import SimpleNamespace
    from lancedb.rerankers import (
        AssetFeedReranker,
        CohereReranker,
        JinaReranker,
        VoyageAIReranker,
        WatsonxReranker,
    )

    # 3 rows with reversed _rowid; provider returns top_n=2 with equal scores.
    tbl = pa.table(
        {
            "_rowid": pa.array([30, 10, 20], pa.uint64()),
            "text": ["doc30", "doc10", "doc20"],
            "_distance": pa.array([0.1, 0.2, 0.3], pa.float32()),
        }
    )

    # Cohere
    cohere = CohereReranker(api_key="test", top_n=2)
    cohere_client = mocker.Mock()
    cohere_client.rerank.return_value = SimpleNamespace(
        results=[
            SimpleNamespace(index=0, relevance_score=0.75),  # _rowid 30
            SimpleNamespace(index=1, relevance_score=0.75),  # _rowid 10
        ]
    )
    cohere.__dict__["_client"] = cohere_client
    assert cohere.rerank_vector("q", tbl)["_rowid"].to_pylist() == [10, 30]

    # JinaAI
    jina = JinaReranker(api_key="test", top_n=2)
    jina_client = mocker.Mock()
    jina_resp = mocker.Mock()
    jina_resp.json.return_value = {
        "results": [
            {"index": 0, "relevance_score": 0.75},
            {"index": 1, "relevance_score": 0.75},
        ]
    }
    jina_client.post.return_value = jina_resp
    jina.__dict__["_client"] = jina_client
    assert jina.rerank_vector("q", tbl)["_rowid"].to_pylist() == [10, 30]

    # VoyageAI
    voyage = VoyageAIReranker(model_name="rerank-2", api_key="test", top_n=2)
    voyage_client = mocker.Mock()
    voyage_client.rerank.return_value = SimpleNamespace(
        results=[
            SimpleNamespace(index=0, relevance_score=0.75),
            SimpleNamespace(index=1, relevance_score=0.75),
        ]
    )
    voyage.__dict__["_client"] = voyage_client
    assert voyage.rerank_vector("q", tbl)["_rowid"].to_pylist() == [10, 30]

    # Watsonx
    watsonx = WatsonxReranker(
        model_name="test-model",
        url="https://example.com",
        api_key="test",
        project_id="proj",
        top_n=2,
    )
    watsonx_client = mocker.Mock()
    watsonx_client.generate.return_value = {
        "results": [
            {"index": 0, "score": 0.75},
            {"index": 1, "score": 0.75},
        ]
    }
    watsonx.__dict__["_client"] = watsonx_client
    assert watsonx.rerank_vector("q", tbl)["_rowid"].to_pylist() == [10, 30]

    # AssetFeed
    assetfeed = AssetFeedReranker(api_key="test", top_n=2)
    af_client = mocker.Mock()
    af_resp = mocker.Mock()
    af_resp.raise_for_status.return_value = None
    af_resp.json.return_value = {
        "results": [
            {"index": 0, "relevance_score": 0.75},
            {"index": 1, "relevance_score": 0.75},
        ]
    }
    af_client.post.return_value = af_resp
    assetfeed.__dict__["_client"] = af_client
    assert assetfeed.rerank_vector("q", tbl)["_rowid"].to_pylist() == [10, 30]


def test_sort_by_relevance_score_without_rowid():
    from lancedb.rerankers.base import Reranker

    tbl = pa.table(
        {
            "text": ["low", "high", "mid"],
            "_relevance_score": pa.array([0.1, 0.9, 0.5], pa.float32()),
        }
    )
    sorted_tbl = Reranker._sort_by_relevance_score(tbl)
    assert sorted_tbl["text"].to_pylist() == ["high", "mid", "low"]


@pytest.mark.parametrize("reranker_cls", [RRFReranker, MRRReranker])
@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize("shared_rows", [0, 50, 100])
def test_rank_fusion_copies_payloads_once(reranker_cls, return_score, shared_rows):
    pool = pa.default_memory_pool()
    if not hasattr(pool, "total_bytes_allocated"):
        pytest.skip("needs the cumulative Arrow allocation counter")

    def results(first_id, score):
        ids = list(range(first_id, first_id + 100))
        return pa.table(
            {
                "_rowid": pa.array(ids, pa.uint64()),
                "payload": pa.array([b"x" * 4096] * 100, pa.binary(4096)),
                score: pa.array([1.0] * 100, pa.float32()),
            }
        )

    vector_results = results(0, "_distance")
    fts_results = results(100 - shared_rows, "_score")
    reranker = reranker_cls(return_score=return_score)

    before = pool.total_bytes_allocated()
    result = reranker.rerank_hybrid("query", vector_results, fts_results)
    allocated = pool.total_bytes_allocated() - before

    assert result.num_rows == 200 - shared_rows
    # Arrow's take joins the chunks it is given, then gathers the output rows.
    joined = vector_results.nbytes + fts_results.nbytes
    if shared_rows == 100 and return_score == "relevance":
        joined = 0  # No full-text row is kept, so there is nothing to join.
    assert allocated < (joined + result.nbytes) * 1.1


@pytest.mark.asyncio
async def test_hybrid_query_rank_fusion_copies_payloads_once():
    pool = pa.default_memory_pool()
    if not hasattr(pool, "total_bytes_allocated"):
        pytest.skip("needs the cumulative Arrow allocation counter")

    class Counting(RRFReranker):
        def rerank_hybrid(self, query, vector_results, fts_results):
            before = pool.total_bytes_allocated()
            result = super().rerank_hybrid(query, vector_results, fts_results)
            self.allocated = pool.total_bytes_allocated() - before
            self.result_bytes = result.nbytes
            return result

    db = await lancedb.connect_async("memory://")
    table = await db.create_table(
        "docs",
        [
            {
                "vector": [float(i), 0.0],
                "text": "apple" if i >= 100 else "pear",
                "payload": "x" * 1000,
            }
            for i in range(200)
        ],
    )
    await table.create_index("text", config=FTS())
    reranker = Counting()

    result = await (
        table.query()
        .nearest_to([0.0, 0.0])
        .nearest_to_text("apple")
        .rerank(reranker)
        .limit(100)
        .to_arrow()
    )

    assert result.num_rows == 100
    # About 3x when the merge and the sort each copy the payloads.
    assert reranker.allocated < 2.5 * reranker.result_bytes


@pytest.mark.parametrize("reranker_cls", [RRFReranker, MRRReranker])
@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_rank_fusion_honors_merge_override(reranker_cls, return_score):
    class MergeThenSort(reranker_cls):
        def merge_results(self, vector_results, fts_results):
            self.merged = True
            return super().merge_results(vector_results, fts_results)

        def _merge_and_keep_scores(self, vector_results, fts_results):
            self.merged = True
            return super()._merge_and_keep_scores(vector_results, fts_results)

    def results(ids, score):
        # Every row has its own payload and score, so picking another
        # occurrence of a repeated ID changes the result.
        return pa.table(
            {
                "_rowid": pa.array(ids, pa.uint64()),
                "payload": [f"{score}{i}" for i in range(len(ids))],
                score: pa.array(range(len(ids)), pa.float32()),
            }
        )

    # IDs repeat within and across the lists, and 1 and 4 tie.
    vector_results = results([4, 3, 4, 2, 3], "_distance")
    # A score left by an earlier reranker is replaced, not repeated.
    vector_results = vector_results.append_column(
        "_relevance_score", pa.array([9.0] * 5, pa.float32())
    )
    fts_results = results([1, 3, 5, 3, 2, 5], "_score")
    override = MergeThenSort(return_score=return_score)

    expected = override.rerank_hybrid("query", vector_results, fts_results)
    result = reranker_cls(return_score=return_score).rerank_hybrid(
        "query", vector_results, fts_results
    )

    assert override.merged
    assert result.column_names.count("_relevance_score") == 1
    assert result.schema.equals(expected.schema, check_metadata=True)
    assert result.equals(expected)
    scores = dict(
        zip(result["_rowid"].to_pylist(), result["_relevance_score"].to_pylist())
    )
    assert scores[1] == scores[4]
    assert result["_rowid"].to_pylist().index(1) < result["_rowid"].to_pylist().index(4)


def test_chained_rerankers_with_duplicate_relevance_score(mocker):
    from types import SimpleNamespace

    from lancedb.rerankers import (
        CohereReranker,
        LinearCombinationReranker,
        RRFReranker,
    )

    vec_tbl = pa.table(
        {
            "text": ["doc a", "doc b", "doc c"],
            "_rowid": pa.array([30, 10, 20], pa.uint64()),
            "_distance": pa.array([0.1, 0.2, 0.3], pa.float32()),
        }
    )
    stage1 = RRFReranker(return_score="all").rerank_vector("q", vec_tbl)
    assert "_relevance_score" in stage1.column_names

    # Cohere replaces all previous scores and sorts by the new score.
    stage1_with_duplicates = stage1.append_column(
        "_relevance_score", pa.array([9.0] * 3, pa.float32())
    )
    cohere = CohereReranker(api_key="test", top_n=3, return_score="all")
    cohere_client = mocker.Mock()
    cohere_client.rerank.return_value = SimpleNamespace(
        results=[
            SimpleNamespace(index=0, relevance_score=0.5),
            SimpleNamespace(index=1, relevance_score=0.5),
            SimpleNamespace(index=2, relevance_score=0.9),
        ]
    )
    cohere.__dict__["_client"] = cohere_client
    stage2 = cohere.rerank_vector("q", stage1_with_duplicates)
    # Row 20 has highest stage-2 score (0.9); rows 30 & 10 tie at 0.5 -> [10, 30].
    assert stage2["_rowid"].to_pylist() == [20, 10, 30]
    assert stage2.column_names.count("_relevance_score") == 1
    assert stage2["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.5, 0.5])

    stage3 = RRFReranker(return_score="all").rerank_vector("q", stage2)
    assert stage3.column_names.count("_relevance_score") == 1
    assert stage3["_rowid"].to_pylist() == [20, 10, 30]
    assert stage3["_relevance_score"].to_pylist() == pytest.approx(
        [1 / 61, 1 / 62, 1 / 63]
    )

    # Empty-leg LinearCombinationReranker with a pre-existing `_relevance_score`.
    empty_fts = pa.table(
        {
            "text": pa.array([], pa.string()),
            "_rowid": pa.array([], pa.uint64()),
            "_score": pa.array([], pa.float32()),
        }
    )
    lc = LinearCombinationReranker(weight=0.5, return_score="all")
    lc_out = lc.rerank_hybrid("q", stage1, empty_fts)
    assert lc_out.num_rows == 3
    assert lc_out.column_names.count("_relevance_score") == 1


class _RecordingVectorReranker(Reranker):
    def __init__(self):
        super().__init__()
        self.seen_queries: list[str | None] = []

    def rerank_hybrid(
        self, query: str, vector_results: pa.Table, fts_results: pa.Table
    ) -> pa.Table:
        raise NotImplementedError

    def rerank_vector(self, query: str, vector_results: pa.Table) -> pa.Table:
        self.seen_queries.append(query)
        return vector_results.append_column(
            "_relevance_score",
            pa.array([1.0] * len(vector_results), type=pa.float32()),
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("query_type", ["auto", "vector"])
async def test_async_table_search_string_preserves_query_for_rerank(
    tmp_path, query_type
):
    emb = EmbeddingFunctionRegistry.get_instance().get("test").create()

    class Doc(LanceModel):
        text: str = emb.SourceField()
        vector: Vector(emb.ndims()) = emb.VectorField()  # type: ignore[valid-type]

    async_db = await lancedb.connect_async(tmp_path)
    async_table = await async_db.create_table("docs", schema=Doc)
    await async_table.add([{"text": "hello world"}, {"text": "goodbye"}])

    reranker = _RecordingVectorReranker()
    query = (await async_table.search("hello", query_type=query_type)).rerank(reranker)
    result = await query.to_arrow()
    assert reranker.seen_queries == ["hello"]
    assert "_relevance_score" in result.column_names

    # Streaming batches path also receives the preserved query string.
    batch_reranker = _RecordingVectorReranker()
    batches = await (
        (await async_table.search("hello", query_type=query_type))
        .rerank(batch_reranker)
        .to_batches()
    )
    collected = [batch async for batch in batches]
    assert batch_reranker.seen_queries == ["hello"]
    assert sum(b.num_rows for b in collected) == 2

    # Explicit query_string overrides the preserved search string.
    override_reranker = _RecordingVectorReranker()
    await (
        (await async_table.search("hello", query_type=query_type))
        .rerank(override_reranker, query_string="override")
        .to_arrow()
    )
    assert override_reranker.seen_queries == ["override"]


@pytest.mark.asyncio
async def test_async_vector_query_rerank_preserves_query_and_validation_is_atomic(
    tmp_path,
):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table(
        "docs",
        [{"id": 1, "vector": [0.0, 1.0]}, {"id": 2, "vector": [1.0, 0.0]}],
    )

    # Chaining a second reranker with query_string=None preserves the existing string.
    r1 = _RecordingVectorReranker()
    r2 = _RecordingVectorReranker()
    q = table.vector_search([0.0, 1.0]).rerank(r1, query_string="dog").rerank(r2)
    await q.to_arrow()
    assert r1.seen_queries == []
    assert r2.seen_queries == ["dog"]

    # Non-string query_string raises and does not mutate the query builder.
    r3 = _RecordingVectorReranker()
    q_bad_type = table.vector_search([0.0, 1.0])
    with pytest.raises(ValueError, match="string queries"):
        q_bad_type.rerank(r3, query_string=123)  # type: ignore[arg-type]
    plain = await q_bad_type.to_arrow()
    assert r3.seen_queries == []
    assert "_relevance_score" not in plain.column_names

    # Missing query_string raises and does not attach the reranker to the builder.
    r4 = _RecordingVectorReranker()
    q_missing = table.vector_search([0.0, 1.0])
    with pytest.raises(ValueError, match="query_string must be provided"):
        q_missing.rerank(r4)
    plain_missing = await q_missing.to_arrow()
    assert r4.seen_queries == []
    assert "_relevance_score" not in plain_missing.column_names


@pytest.mark.asyncio
async def test_async_vector_query_rerank_none_clears_reranker_without_query_string(
    tmp_path,
):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table(
        "docs",
        [{"id": 1, "vector": [0.0, 1.0]}, {"id": 2, "vector": [1.0, 0.0]}],
    )

    # Disabling reranking with reranker=None must not require query_string.
    plain = await table.vector_search([0.0, 1.0]).rerank(None).to_arrow()
    assert "_relevance_score" not in plain.column_names
    assert plain.column("id").to_pylist() == [1, 2]

    # Calling rerank(None) after configuring a reranker disables reranking cleanly.
    recorder = _RecordingVectorReranker()
    cleared = (
        await table.vector_search([0.0, 1.0])
        .rerank(recorder, query_string="hello")
        .rerank(None)
        .to_arrow()
    )
    assert recorder.seen_queries == []
    assert "_relevance_score" not in cleared.column_names
    assert cleared.column("id").to_pylist() == [1, 2]

    # Non-string query_string is still rejected even when reranker=None.
    with pytest.raises(ValueError, match="string queries"):
        table.vector_search([0.0, 1.0]).rerank(None, query_string=123)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_async_rerank_default_creates_fresh_rrf_reranker(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table(
        "docs",
        [
            {"id": 1, "text": "hello world", "vector": [0.0, 1.0]},
            {"id": 2, "text": "world hello", "vector": [1.0, 0.0]},
        ],
    )

    f1 = (await table.search("hello", query_type="fts")).rerank()
    assert isinstance(f1._reranker, RRFReranker)
    f1._reranker.K = 1
    f2 = (await table.search("world", query_type="fts")).rerank()
    assert isinstance(f2._reranker, RRFReranker)
    assert f2._reranker is not f1._reranker
    assert f2._reranker.K == 60

    f_none = (await table.search("hello", query_type="fts")).rerank(None)
    assert f_none._reranker is None

    v1 = table.vector_search([0.0, 1.0]).rerank(query_string="hello")
    assert isinstance(v1._reranker, RRFReranker)
    v1._reranker.K = 2
    v2 = table.vector_search([0.0, 1.0]).rerank(query_string="world")
    assert isinstance(v2._reranker, RRFReranker)
    assert v2._reranker is not v1._reranker
    assert v2._reranker.K == 60
    assert v2._reranker is not f2._reranker

    v_missing = table.vector_search([0.0, 1.0])
    with pytest.raises(ValueError, match="query_string must be provided"):
        v_missing.rerank()
    assert v_missing._reranker is None

    with pytest.raises(ValueError, match="instance of Reranker"):
        table.vector_search([0.0, 1.0]).rerank("bad", query_string="hello")  # type: ignore[arg-type]


def test_sync_vector_query_rerank_validation_is_atomic(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "docs",
        [{"id": 1, "vector": [0.0, 1.0]}, {"id": 2, "vector": [1.0, 0.0]}],
    )
    r = _RecordingVectorReranker()
    q = table.search([0.0, 1.0])
    with pytest.raises(ValueError, match="not a string"):
        q.rerank(r)
    plain = q.to_arrow()
    assert r.seen_queries == []
    assert "_relevance_score" not in plain.column_names


@pytest.mark.asyncio
async def test_async_hybrid_rerank_none_falls_back_to_default_rrf(tmp_path):
    sync_db = lancedb.connect(tmp_path)
    sync_table = sync_db.create_table(
        "docs",
        [
            {"id": 1, "text": "alpha dog", "vector": [1.0, 0.0]},
            {"id": 2, "text": "beta cat", "vector": [0.0, 1.0]},
        ],
    )
    sync_table.create_index("text", config=lancedb.index.FTS())

    async_db = await lancedb.connect_async(tmp_path)
    async_table = await async_db.open_table("docs")

    sync_res = (
        sync_table.search(query_type="hybrid")
        .vector([1.0, 0.0])
        .text("alpha")
        .rerank(reranker=None, normalize="rank")
        .to_arrow()
    )
    async_query = (
        async_table.query()
        .nearest_to([1.0, 0.0])
        .nearest_to_text("alpha")
        .rerank(reranker=None, normalize="rank")
    )
    async_res = await async_query.to_arrow()
    assert async_res["id"].to_pylist() == sync_res["id"].to_pylist()
    assert "_relevance_score" in async_res.column_names
    plan = await async_query.explain_plan()
    assert plan.startswith("RRFReranker(")

    # Replacing an earlier custom reranker with None also restores default RRF.
    reset_query = (
        async_table.query()
        .nearest_to([1.0, 0.0])
        .nearest_to_text("alpha")
        .rerank(LinearCombinationReranker())
        .rerank(None, normalize="rank")
    )
    reset_res = await reset_query.to_arrow()
    assert reset_res["id"].to_pylist() == sync_res["id"].to_pylist()
    assert (await reset_query.explain_plan()).startswith("RRFReranker(")

    # Empty result path must also work cleanly with reranker=None.
    empty_res = (
        await async_table.query()
        .nearest_to([1.0, 0.0])
        .nearest_to_text("alpha")
        .where("id < 0")
        .rerank(reranker=None, normalize="score")
        .to_arrow()
    )
    assert empty_res.num_rows == 0
    assert "_relevance_score" in empty_res.column_names


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_reranker", [False, 0, "", [], {}])
async def test_rerank_rejects_falsy_non_reranker_values(tmp_path, bad_reranker):
    sync_db = lancedb.connect(tmp_path)
    sync_table = sync_db.create_table(
        "docs",
        [
            {"id": 1, "text": "alpha dog", "vector": [1.0, 0.0]},
            {"id": 2, "text": "beta cat", "vector": [0.0, 1.0]},
        ],
    )
    sync_table.create_index("text", config=lancedb.index.FTS())

    with pytest.raises(ValueError, match="instance of Reranker"):
        sync_table.search(query_type="hybrid").vector([1.0, 0.0]).text("alpha").rerank(
            bad_reranker
        )

    async_db = await lancedb.connect_async(tmp_path)
    async_table = await async_db.open_table("docs")

    with pytest.raises(ValueError, match="instance of Reranker"):
        async_table.query().nearest_to([1.0, 0.0]).nearest_to_text("alpha").rerank(
            bad_reranker
        )

    with pytest.raises(ValueError, match="instance of Reranker"):
        async_table.query().nearest_to_text("alpha").rerank(bad_reranker)

    with pytest.raises(ValueError, match="instance of Reranker"):
        async_table.vector_search([1.0, 0.0]).rerank(bad_reranker, query_string="alpha")


@pytest.mark.asyncio
async def test_async_rerank_executes_falsy_reranker_subclass(tmp_path):
    class _FalsyReranker(Reranker):
        def __init__(self):
            super().__init__()
            self.calls = []

        def __len__(self) -> int:
            return 0

        def rerank_hybrid(self, query, vector_results, fts_results):
            raise NotImplementedError

        def rerank_fts(self, query: str, fts_results: pa.Table) -> pa.Table:
            self.calls.append(("fts", query))
            return fts_results.append_column(
                "_relevance_score",
                pa.array([1.0] * len(fts_results), type=pa.float32()),
            )

        def rerank_vector(self, query: str, vector_results: pa.Table) -> pa.Table:
            self.calls.append(("vector", query))
            return vector_results.append_column(
                "_relevance_score",
                pa.array([1.0] * len(vector_results), type=pa.float32()),
            )

    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table(
        "docs",
        [{"id": 1, "text": "alpha dog", "vector": [1.0, 0.0]}],
    )
    await table.create_index("text", config=lancedb.index.FTS())

    fts_reranker = _FalsyReranker()
    fts_res = (
        await table.query().nearest_to_text("alpha").rerank(fts_reranker).to_arrow()
    )
    assert fts_reranker.calls == [("fts", "alpha")]
    assert "_relevance_score" in fts_res.column_names

    fts_batch_reranker = _FalsyReranker()
    fts_batches = await (
        await table.query()
        .nearest_to_text("alpha")
        .rerank(fts_batch_reranker)
        .to_batches()
    ).read_all()
    assert fts_batch_reranker.calls == [("fts", "alpha")]
    assert "_relevance_score" in pa.Table.from_batches(fts_batches).column_names

    vec_reranker = _FalsyReranker()
    vec_res = (
        await table.vector_search([1.0, 0.0])
        .rerank(vec_reranker, query_string="alpha")
        .to_arrow()
    )
    assert vec_reranker.calls == [("vector", "alpha")]
    assert "_relevance_score" in vec_res.column_names

    vec_batch_reranker = _FalsyReranker()
    vec_batches = await (
        await table.vector_search([1.0, 0.0])
        .rerank(vec_batch_reranker, query_string="alpha")
        .to_batches()
    ).read_all()
    assert vec_batch_reranker.calls == [("vector", "alpha")]
    assert "_relevance_score" in pa.Table.from_batches(vec_batches).column_names


class _TopNChoice(IntEnum):
    NEG = -1
    ZERO = 0
    ONE = 1


@pytest.mark.parametrize(
    "provider", [AssetFeedReranker, JinaReranker, VoyageAIReranker]
)
@pytest.mark.parametrize(
    "top_n",
    [0, -1, _TopNChoice.ZERO, _TopNChoice.NEG, True, False, 1.5, "2"],
)
def test_reject_invalid_top_n_before_request(provider, top_n):
    with pytest.raises(ValueError, match="top_n must be a positive integer"):
        provider(model_name="test", top_n=top_n)


@pytest.mark.parametrize(
    "provider", [AssetFeedReranker, JinaReranker, VoyageAIReranker]
)
@pytest.mark.parametrize("top_n", [None, 1, 5, _TopNChoice.ONE])
def test_accept_valid_top_n(provider, top_n):
    reranker = provider(model_name="test", top_n=top_n)
    assert reranker.top_n == top_n


@pytest.mark.parametrize(
    "scores, message",
    [
        ([[0.1, 0.9], [0.5, 0.5]], "one score per document"),
        ([0.1, float("nan")], "finite float32"),
        ([0.1, 1e100], "finite float32"),
        (["0.1", "0.9"], "finite float32"),
        ([[0.1], [0.9]], None),
    ],
)
def test_cross_encoder_requires_one_finite_score_per_document(
    monkeypatch, scores, message
):
    monkeypatch.setattr(
        "lancedb.rerankers.cross_encoder.attempt_import_or_raise",
        lambda *_: MagicMock(),
    )
    reranker = CrossEncoderReranker(device="cpu")
    reranker.__dict__["model"] = MagicMock(predict=MagicMock(return_value=scores))
    candidates = pa.table({"text": ["a", None, "b"]})
    if message is None:
        result = reranker.rerank_vector("query", candidates)
        assert result["text"].to_pylist() == ["b", "a"]
        assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.1])
    else:
        with pytest.raises(ValueError, match=message):
            reranker.rerank_vector("query", candidates)


class _IdDescendingReranker(Reranker):
    """Ranks candidates by descending id and records how many it saw."""

    def __init__(self):
        super().__init__()
        self.seen = []

    def _rerank(self, results: pa.Table) -> pa.Table:
        self.seen.append(results.num_rows)
        results = results.sort_by([("id", "descending")])
        return results.append_column(
            "_relevance_score", pc.cast(results["id"], pa.float32())
        )

    def rerank_hybrid(self, query, vector_results, fts_results):
        raise NotImplementedError

    def rerank_vector(self, query: str, vector_results: pa.Table) -> pa.Table:
        return self._rerank(vector_results)

    def rerank_fts(self, query: str, fts_results: pa.Table) -> pa.Table:
        return self._rerank(fts_results)


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("query_type", ["vector", "fts"])
async def test_single_mode_rerank_applies_offset_after_rerank(
    tmp_path, asynchronous, query_type
):
    # Retrieval ranks rows by id (nearest vector, most matching terms first);
    # the reranker reverses that order.
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "docs",
        [
            {"id": i, "text": " ".join(["apple"] * (10 - i)), "vector": [i, 0.0]}
            for i in range(10)
        ],
    )
    table.create_index("text", config=FTS())
    if asynchronous:
        table = await (await lancedb.connect_async(tmp_path)).open_table("docs")

    def build(limit=None, offset=None):
        reranker = _IdDescendingReranker()
        if asynchronous and query_type == "vector":
            query = table.query().nearest_to([0.0, 0.0])
        elif asynchronous:
            query = table.query().nearest_to_text("apple")
        elif query_type == "vector":
            query = table.search([0.0, 0.0])
        else:
            query = table.search("apple", query_type="fts")
        query = query.select(["id"])
        if limit is not None:
            query = query.limit(limit)
        if offset is not None:
            query = query.offset(offset)
        if query_type == "vector":
            query = query.rerank(reranker, query_string="apple")
        else:
            query = query.rerank(reranker)
        return query, reranker

    async def ids(query, method="to_arrow"):
        result = getattr(query, method)()
        if asynchronous:
            result = await result
        if method == "to_pandas":
            return result["id"].tolist()
        if method == "to_batches":
            batches = await result.read_all() if asynchronous else list(result)
            result = pa.Table.from_batches(batches)
        return result["id"].to_pylist()

    full, _ = build(limit=6)
    assert await ids(full) == [5, 4, 3, 2, 1, 0]

    # The reranker sees the skipped rows, and the page comes from its order.
    page, reranker = build(limit=3, offset=3)
    methods = ["to_arrow", "to_batches", "to_arrow"]
    if _PANDAS_AVAILABLE:
        methods.append("to_pandas")
    for method in methods:
        assert await ids(page, method) == [2, 1, 0], method
    assert reranker.seen == [6] * len(methods)
    request = page.to_query_object()
    assert (request.limit, request.offset) == (3, 3)

    # Without a limit, the default of 10 rows applies before the offset.
    default_limit, reranker = build(offset=2)
    assert await ids(default_limit) == [7, 6, 5, 4, 3, 2, 1, 0]
    assert reranker.seen == [10]

    # Without an offset the scan is unchanged.
    first_page, reranker = build(limit=3, offset=0)
    assert await ids(first_page) == [2, 1, 0]
    assert reranker.seen == [3]

    if asynchronous:
        empty, reranker = build(limit=0, offset=3)
        assert await ids(empty) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_rerank_offset_pages_multivector_search_as_one_list(
    tmp_path, asynchronous
):
    # Several query vectors on a multivector column are one search with one
    # result list, so the page applies to that list, even when the table has
    # its own column named query_index.
    values = [1, 0, 0, 1, 1, 0, 1, 0, 0, 1, 0, 1, 0.6, 0.8, 0.8, 0.6]
    tokens = pa.FixedSizeListArray.from_arrays(pa.array(values, pa.float32()), 2)
    data = pa.table(
        {
            "id": [0, 1, 2, 3],
            "vector": pa.ListArray.from_arrays([0, 2, 4, 6, 8], tokens),
            "query_index": ["a", "b", "c", "d"],
        }
    )
    vectors = [[1.0, 0.0], [0.0, 1.0]]
    if asynchronous:
        db = await lancedb.connect_async(tmp_path)
        table = await db.create_table("docs", data)
    else:
        db = lancedb.connect(tmp_path)
        table = db.create_table("docs", data)

    async def ids(limit, offset=None):
        if asynchronous:
            query = table.query().nearest_to(vectors).column("vector")
        else:
            query = table.search(vectors, vector_column_name="vector")
        query = query.distance_type("cosine").select(["id", "query_index"])
        query = query.limit(limit)
        if offset is not None:
            query = query.offset(offset)
        query = query.rerank(_IdDescendingReranker(), query_string="dog")
        result = await query.to_arrow() if asynchronous else query.to_arrow()
        return result["id"].to_pylist()

    full = await ids(3)
    assert len(full) == 3
    assert await ids(2, offset=1) == full[1:]


@pytest.mark.parametrize("reranker_cls", [RRFReranker, MRRReranker])
@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_rank_fusion_honors_set_relevance_scores_override(reranker_cls, return_score):
    class InvertScores(reranker_cls):
        def _set_relevance_scores(self, table, scores):
            assert isinstance(scores, pa.Array)
            return super()._set_relevance_scores(table, pc.negate(scores))

    vector = pa.table(
        {
            "_rowid": pa.array([1, 2], pa.uint64()),
            "_distance": pa.array([0.1, 0.2], pa.float32()),
        }
    )
    fts = pa.table(
        {
            "_rowid": pa.array([2, 3], pa.uint64()),
            "_score": pa.array([0.9, 0.8], pa.float32()),
        }
    )
    reranker = InvertScores(return_score=return_score)
    ranked = reranker.rerank_hybrid("q", vector, fts)
    scores = ranked["_relevance_score"].to_pylist()
    # The override runs before sorting, so rows follow the negated scores.
    assert all(score < 0 for score in scores)
    assert scores == sorted(scores, reverse=True)


@pytest.mark.parametrize(
    ("module_path", "class_name", "kwargs", "cache_attr"),
    [
        ("lancedb.rerankers.assetfeed", "AssetFeedReranker", {}, "_client"),
        (
            "lancedb.rerankers.bedrock",
            "BedrockReranker",
            {
                "model_name": (
                    "bedrock/arn:aws:bedrock:us-east-1::foundation-model/"
                    "cohere.rerank-v3-5:0"
                )
            },
            "_client",
        ),
        ("lancedb.rerankers.cohere", "CohereReranker", {}, "_client"),
        (
            "lancedb.rerankers.cross_encoder",
            "CrossEncoderReranker",
            {},
            "model",
        ),
        ("lancedb.rerankers.jinaai", "JinaReranker", {}, "_client"),
        ("lancedb.rerankers.nvidia", "NvidiaReranker", {}, "_client"),
        ("lancedb.rerankers.openai", "OpenaiReranker", {}, "_client"),
        ("lancedb.rerankers.typesafe", "TypeSafeReranker", {}, "_client"),
        ("lancedb.rerankers.typesafe", "TypeSafeReranker", {}, "_client_lock"),
        (
            "lancedb.rerankers.voyageai",
            "VoyageAIReranker",
            {"model_name": "rerank-2.5"},
            "_client",
        ),
        ("lancedb.rerankers.watsonx", "WatsonxReranker", {}, "_client"),
    ],
)
def test_reranker_cached_property_deepcopy_and_pickle(
    monkeypatch, module_path, class_name, kwargs, cache_attr
):
    import copy
    import importlib
    import pickle
    import threading
    from types import SimpleNamespace

    class _LockedClient:
        def __init__(self):
            self.lock = threading.RLock()

    mod = importlib.import_module(module_path)
    if class_name == "CrossEncoderReranker":
        monkeypatch.setattr(
            mod,
            "attempt_import_or_raise",
            lambda name: SimpleNamespace(
                cuda=SimpleNamespace(is_available=lambda: False),
            ),
        )
    cls = getattr(mod, class_name)
    assert isinstance(getattr(cls, cache_attr), cached_property)
    reranker = cls(**kwargs)
    locked = _LockedClient()
    reranker.__dict__[cache_attr] = locked

    # copy.copy must drop cached properties without mutating the source instance.
    shallow = copy.copy(reranker)
    assert cache_attr not in shallow.__dict__
    assert reranker.__dict__[cache_attr] is locked

    # copy.deepcopy must drop cached properties and preserve DAG memo identity.
    pair = copy.deepcopy([reranker, reranker])
    assert pair[0] is pair[1]
    assert cache_attr not in pair[0].__dict__
    assert reranker.__dict__[cache_attr] is locked

    # pickle must omit cached properties without mutating the source instance.
    restored = pickle.loads(pickle.dumps(reranker))
    assert cache_attr not in restored.__dict__
    assert reranker.__dict__[cache_attr] is locked


def test_jina_reranker_does_not_store_session_on_instance(monkeypatch):
    import copy
    import pickle
    import threading
    from types import SimpleNamespace
    from lancedb.rerankers.jinaai import JinaReranker

    class FakeSession:
        def __init__(self):
            self.headers = {}
            self._lock = threading.RLock()

    monkeypatch.setitem(sys.modules, "requests", SimpleNamespace(Session=FakeSession))
    reranker = JinaReranker(api_key="test-jina-key")
    session = reranker._client
    assert "_session" not in reranker.__dict__
    assert session.headers["Authorization"] == "Bearer test-jina-key"

    shallow = copy.copy(reranker)
    assert "_client" not in shallow.__dict__
    assert "_session" not in shallow.__dict__
    assert reranker._client is session

    deep_copied = copy.deepcopy(reranker)
    assert "_client" not in deep_copied.__dict__
    assert "_session" not in deep_copied.__dict__
    assert reranker._client is session

    restored = pickle.loads(pickle.dumps(reranker))
    assert "_client" not in restored.__dict__
    assert "_session" not in restored.__dict__
    assert reranker._client is session


class _SlottedCachedReranker(Reranker):
    __slots__ = ("weight",)

    def __init__(self, weight: float, return_score: str = "relevance"):
        super().__init__(return_score=return_score)
        self.weight = weight

    @cached_property
    def _client(self):
        return object()

    def rerank_hybrid(self, query, vector_results, fts_results):
        return vector_results


class _CustomStateReranker(Reranker):
    def __init__(self, label: str, return_score: str = "relevance"):
        super().__init__(return_score=return_score)
        self.label = label
        self._lock = None

    @cached_property
    def _client(self):
        return object()

    def __getstate__(self):
        state = super().__getstate__().copy()
        state.pop("_lock", None)
        return state

    def __setstate__(self, state):
        self.__dict__.update(state)
        self._lock = "recreated"

    def rerank_hybrid(self, query, vector_results, fts_results):
        return vector_results


class _ShadowingReranker(_CustomStateReranker):
    _client = "plain-default"


def test_reranker_slots_cycle_custom_state_and_shadowing():
    import copy
    import pickle
    import threading

    class _LockedClient:
        def __init__(self):
            self.lock = threading.RLock()

    slotted = _SlottedCachedReranker(weight=2.5)
    locked = _LockedClient()
    slotted.__dict__["_client"] = locked
    slotted.self_ref = slotted

    shallow = copy.copy(slotted)
    assert shallow.weight == 2.5
    assert "_client" not in shallow.__dict__
    assert slotted.__dict__["_client"] is locked

    deep = copy.deepcopy(slotted)
    assert deep.weight == 2.5
    assert deep.self_ref is deep
    assert "_client" not in deep.__dict__
    assert slotted.__dict__["_client"] is locked

    restored = pickle.loads(pickle.dumps(slotted))
    assert restored.weight == 2.5
    assert restored.self_ref is restored
    assert "_client" not in restored.__dict__
    assert slotted.__dict__["_client"] is locked

    custom = _CustomStateReranker(label="ok")
    custom._lock = threading.RLock()
    custom.__dict__["_client"] = locked

    shallow_custom = copy.copy(custom)
    assert shallow_custom.label == "ok"
    assert shallow_custom._lock == "recreated"
    assert "_client" not in shallow_custom.__dict__
    assert custom.__dict__["_client"] is locked

    deep_custom = copy.deepcopy(custom)
    assert deep_custom.label == "ok"
    assert deep_custom._lock == "recreated"
    assert "_client" not in deep_custom.__dict__
    assert custom.__dict__["_client"] is locked

    restored_custom = pickle.loads(pickle.dumps(custom))
    assert restored_custom.label == "ok"
    assert restored_custom._lock == "recreated"
    assert "_client" not in restored_custom.__dict__
    assert custom.__dict__["_client"] is locked

    shadowed = _ShadowingReranker(label="shadow")
    shadowed.__dict__["_client"] = "instance-value"
    assert copy.copy(shadowed).__dict__["_client"] == "instance-value"
    assert copy.deepcopy(shadowed).__dict__["_client"] == "instance-value"
    assert pickle.loads(pickle.dumps(shadowed)).__dict__["_client"] == "instance-value"
    assert "_lock" in shadowed.__dict__


@pytest.mark.parametrize(
    "reranker_type", [RRFReranker, MRRReranker, LinearCombinationReranker]
)
def test_rank_null_dictionary_payload(reranker_type):
    def side(start, label, score):
        payload = pa.DictionaryArray.from_arrays(
            pa.array([0, 1], type=pa.int8()), [label, None]
        )
        return pa.table(
            {"_rowid": [start, start + 1], "category": payload, score: [0.3, 0.2]}
        )

    vector = side(0, "a", "_distance")
    fts = side(2, "b", "_score")
    result = reranker_type().rerank_hybrid("q", vector, fts)
    assert result["category"].type == vector["category"].type
    assert dict(zip(result["_rowid"].to_pylist(), result["category"].to_pylist())) == {
        0: "a",
        1: None,
        2: "b",
        3: None,
    }


@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_linear_combination_single_side_without_score_column(return_score):
    empty_vec = pa.table({"_rowid": pa.array([], type=pa.uint64())})
    fts_no_score = pa.table({"_rowid": pa.array([1], type=pa.uint64())})
    res_fts = LinearCombinationReranker(return_score=return_score).merge_results(
        empty_vec, fts_no_score, 1.0
    )
    assert res_fts["_rowid"].to_pylist() == [1]
    assert res_fts["_relevance_score"].to_pylist() == pytest.approx([0.0])

    empty_fts = pa.table({"_rowid": pa.array([], type=pa.uint64())})
    vec_no_distance = pa.table({"_rowid": pa.array([2], type=pa.uint64())})
    res_vec = LinearCombinationReranker(return_score=return_score).merge_results(
        vec_no_distance, empty_fts, 1.0
    )
    assert res_vec["_rowid"].to_pylist() == [2]
    assert res_vec["_relevance_score"].to_pylist() == pytest.approx([0.0])

    res_both_empty = LinearCombinationReranker(return_score=return_score).merge_results(
        empty_vec, empty_fts, 1.0
    )
    assert len(res_both_empty) == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("query_type", ["vector", "fts", "hybrid"])
async def test_invalid_reranker_result_names_the_method(
    tmp_path, asynchronous, query_type
):
    class ScorelessReranker(Reranker):
        # Returns its input unchanged, so `_relevance_score` is missing.
        def rerank_vector(self, query, vector_results):
            return vector_results

        def rerank_fts(self, query, fts_results):
            return fts_results

        def rerank_hybrid(self, query, vector_results, fts_results):
            return vector_results

    rows = [
        {"id": 1, "text": "a dog", "vector": [1.0, 0.0]},
        {"id": 2, "text": "a cat", "vector": [0.0, 1.0]},
    ]
    kwargs = {"query_string": "dog"} if query_type == "vector" else {}
    if asynchronous:
        db = await lancedb.connect_async(tmp_path)
        table = await db.create_table("t", rows)
        await table.create_index("text", config=FTS())
        if query_type == "vector":
            query = table.vector_search([1.0, 0.0])
        else:
            query = await table.search("dog", query_type="fts")
            if query_type == "hybrid":
                query = query.nearest_to([1.0, 0.0])
    else:
        db = lancedb.connect(tmp_path)
        table = db.create_table("t", rows)
        table.create_fts_index("text")
        if query_type == "hybrid":
            query = table.search(query_type="hybrid").vector([1.0, 0.0]).text("dog")
        else:
            query = table.search([1.0, 0.0] if query_type == "vector" else "dog")
    query = query.rerank(ScorelessReranker(), **kwargs)

    with pytest.raises(ValueError) as exc_info:
        await query.to_arrow() if asynchronous else query.to_arrow()
    assert str(exc_info.value) == (
        f"rerank_{query_type} must return a pyarrow.Table with a column "
        "named `_relevance_score`"
    )
