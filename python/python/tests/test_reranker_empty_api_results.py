# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from types import SimpleNamespace
from unittest.mock import Mock

import pyarrow as pa
import pytest

import lancedb
from lancedb.index import FTS
from lancedb.rerankers import (
    AnswerdotaiRerankers,
    AssetFeedReranker,
    CrossEncoderReranker,
    TypeSafeReranker,
    CohereReranker,
    JinaReranker,
    VoyageAIReranker,
    WatsonxReranker,
)


def _make_reranker(provider: str, return_score: str):
    if provider == "cohere":
        reranker = CohereReranker(return_score=return_score)
        client = Mock()
        client.rerank.return_value = SimpleNamespace(results=[])
        reranker._client = client
        return reranker
    if provider == "jina":
        reranker = JinaReranker(return_score=return_score)
        client = Mock()
        client.post.return_value.json.return_value = {"results": []}
        reranker._client = client
        return reranker
    if provider == "voyageai":
        reranker = VoyageAIReranker(model_name="rerank-2.5", return_score=return_score)
        client = Mock()
        client.rerank.return_value = SimpleNamespace(results=[])
        reranker._client = client
        return reranker
    if provider == "watsonx":
        reranker = WatsonxReranker(return_score=return_score)
        client = Mock()
        client.generate.return_value = {"results": []}
        reranker._client = client
        return reranker
    raise ValueError(f"Unknown provider: {provider}")


def _vector_candidates() -> pa.Table:
    return pa.table(
        {
            "_rowid": pa.array([10, 11], type=pa.uint64()),
            "id": pa.array([1, 2], type=pa.int64()),
            "text": pa.array(["first doc", "second doc"], type=pa.string()),
            "_distance": pa.array([0.1, 0.2], type=pa.float32()),
        }
    )


def _fts_candidates() -> pa.Table:
    return pa.table(
        {
            "_rowid": pa.array([10, 12], type=pa.uint64()),
            "id": pa.array([1, 3], type=pa.int64()),
            "text": pa.array(["first doc", "third doc"], type=pa.string()),
            "_score": pa.array([2.0, 1.0], type=pa.float32()),
        }
    )


PROVIDERS = ["cohere", "jina", "voyageai", "watsonx"]


def _with_previous_scores(candidates, count):
    for _ in range(count):
        candidates = candidates.append_column(
            "_relevance_score", pa.array([0.5] * len(candidates), pa.float64())
        )
    return candidates


@pytest.mark.parametrize("provider", PROVIDERS)
@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize("previous_scores", [1, 2])
def test_rerank_vector_replaces_previous_scores(
    provider, return_score, previous_scores
):
    candidates = _with_previous_scores(_vector_candidates(), previous_scores)
    reranker = _make_reranker(provider, return_score)
    hits = [
        {"index": 0, "relevance_score": 0.1},
        {"index": 1, "relevance_score": 0.9},
    ]
    if provider in ("cohere", "voyageai"):
        reranker._client.rerank.return_value = SimpleNamespace(
            results=[SimpleNamespace(**hit) for hit in hits]
        )
    elif provider == "jina":
        reranker._client.post.return_value.json.return_value = {"results": hits}
    else:
        reranker._client.generate.return_value = {
            "results": [
                {"index": hit["index"], "score": hit["relevance_score"]} for hit in hits
            ]
        }

    result = reranker.rerank_vector("query", candidates)
    assert result["_rowid"].to_pylist() == [11, 10]
    assert result.column_names.count("_relevance_score") == 1
    assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.1])
    assert ("_distance" in result.column_names) == (return_score == "all")


@pytest.mark.parametrize("provider", PROVIDERS)
@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize("previous_scores", [0, 1, 2])
def test_rerank_vector_empty_api_results(
    provider: str, return_score: str, previous_scores: int
):
    candidates = _with_previous_scores(_vector_candidates(), previous_scores)
    reranker = _make_reranker(provider, return_score=return_score)

    result = reranker.rerank_vector("query", candidates)

    assert len(result) == 0
    assert result.schema.field("_relevance_score").type == pa.float32()
    assert ("_distance" in result.column_names) == (return_score == "all")
    assert (
        result.select(["_rowid", "id", "text"]).schema
        == candidates.select(["_rowid", "id", "text"]).schema
    )


@pytest.mark.parametrize("provider", PROVIDERS)
@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize("previous_scores", [0, 1, 2])
def test_rerank_fts_empty_api_results(
    provider: str, return_score: str, previous_scores: int
):
    candidates = _with_previous_scores(_fts_candidates(), previous_scores)
    reranker = _make_reranker(provider, return_score=return_score)

    result = reranker.rerank_fts("query", candidates)

    assert len(result) == 0
    assert result.schema.field("_relevance_score").type == pa.float32()
    assert ("_score" in result.column_names) == (return_score == "all")
    assert (
        result.select(["_rowid", "id", "text"]).schema
        == candidates.select(["_rowid", "id", "text"]).schema
    )


@pytest.mark.parametrize("provider", PROVIDERS)
@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize("previous_scores", [0, 1])
def test_rerank_hybrid_empty_api_results(
    provider: str, return_score: str, previous_scores: int
):
    vector = _with_previous_scores(_vector_candidates(), previous_scores)
    fts = _with_previous_scores(_fts_candidates(), previous_scores)
    reranker = _make_reranker(provider, return_score=return_score)

    result = reranker.rerank_hybrid("query", vector, fts)

    assert len(result) == 0
    assert result.schema.field("_relevance_score").type == pa.float32()
    assert ("_distance" in result.column_names) == (return_score == "all")
    assert ("_score" in result.column_names) == (return_score == "all")
    assert (
        result.select(["_rowid", "id", "text"]).schema
        == vector.select(["_rowid", "id", "text"]).schema
    )


@pytest.mark.parametrize("provider", PROVIDERS)
@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize("previous_scores", [1, 2])
@pytest.mark.parametrize("empty_input", ["empty", "null-texts"])
def test_empty_input_with_previous_relevance_scores(
    provider, return_score, previous_scores, empty_input
):
    candidates = _vector_candidates()
    if empty_input == "empty":
        candidates = candidates.slice(0, 0)
    else:
        candidates = candidates.set_column(
            candidates.schema.get_field_index("text"),
            candidates.schema.field("text"),
            pa.nulls(len(candidates), type=pa.string()),
        )
    candidates = _with_previous_scores(candidates, previous_scores)
    reranker = _make_reranker(provider, return_score)

    result = reranker.rerank_vector("query", candidates)

    assert len(result) == 0
    assert result.column_names.count("_relevance_score") == 1
    assert result["_relevance_score"].type == pa.float32()
    assert ("_distance" in result.column_names) == (return_score == "all")
    assert not reranker._client.mock_calls


@pytest.mark.parametrize("provider", PROVIDERS)
def test_table_search_with_empty_reranker_api_results(tmp_path, provider: str):
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "docs",
        [
            {"id": 1, "text": "alpha beta", "vector": [1.0, 0.0]},
            {"id": 2, "text": "alpha gamma", "vector": [0.0, 1.0]},
        ],
    )
    table.create_index("text", config=FTS())

    vector_result = (
        table.search([1.0, 0.0], query_type="vector")
        .rerank(
            reranker=_make_reranker(provider, return_score="relevance"),
            query_string="alpha",
        )
        .to_arrow()
    )
    assert len(vector_result) == 0
    assert vector_result.schema.field("_relevance_score").type == pa.float32()

    fts_result = (
        table.search("alpha", query_type="fts")
        .rerank(
            reranker=_make_reranker(provider, return_score="relevance"),
        )
        .to_arrow()
    )
    assert len(fts_result) == 0
    assert fts_result.schema.field("_relevance_score").type == pa.float32()

    hybrid_result = (
        table.search(query_type="hybrid")
        .vector([1.0, 0.0])
        .text("alpha")
        .rerank(
            reranker=_make_reranker(provider, return_score="all"),
        )
        .to_arrow()
    )
    assert len(hybrid_result) == 0
    assert hybrid_result.schema.field("_relevance_score").type == pa.float32()
    assert "_distance" in hybrid_result.column_names
    assert "_score" in hybrid_result.column_names


@pytest.mark.parametrize("provider", PROVIDERS)
@pytest.mark.parametrize("indices", [[0, 0], [None], [True], [1.5], [-1], [2]])
def test_rejects_invalid_document_indices(provider, indices):
    reranker = _make_reranker(provider, return_score="all")
    client = reranker._client
    if provider == "jina":
        client.post.return_value.json.return_value = {
            "results": [{"index": i, "relevance_score": 0.8} for i in indices]
        }
    elif provider == "watsonx":
        client.generate.return_value = {
            "results": [{"index": i, "score": 0.8} for i in indices]
        }
    else:
        client.rerank.return_value.results = [
            SimpleNamespace(index=i, relevance_score=0.8) for i in indices
        ]

    with pytest.raises(ValueError, match="document index"):
        reranker.rerank_vector("query", _vector_candidates())


@pytest.mark.parametrize(
    "provider",
    [AnswerdotaiRerankers, AssetFeedReranker, CrossEncoderReranker, TypeSafeReranker],
)
@pytest.mark.parametrize("method", ["rerank_vector", "rerank_fts"])
def test_projected_candidates_without_search_scores(provider, method, monkeypatch):
    monkeypatch.setattr(
        "lancedb.rerankers.answerdotai.attempt_import_or_raise", lambda *args: Mock()
    )
    monkeypatch.setattr(
        "lancedb.rerankers.cross_encoder.attempt_import_or_raise", lambda *args: Mock()
    )
    reranker = provider()
    candidates = _vector_candidates().select(["text", "_rowid"])
    scored = candidates.append_column("_relevance_score", pa.array([0.9, 0.1]))
    monkeypatch.setattr(reranker, "_rerank", lambda rows, query: scored)
    result = getattr(reranker, method)("query", candidates)
    assert result.equals(scored)


@pytest.mark.parametrize(
    "provider",
    [AnswerdotaiRerankers, AssetFeedReranker, CrossEncoderReranker, TypeSafeReranker],
)
@pytest.mark.parametrize(
    ("method", "generated_col", "preserved_col"),
    [
        ("rerank_vector", "_distance", "_score"),
        ("rerank_fts", "_score", "_distance"),
    ],
)
def test_projected_rerank_preserves_other_score_column(
    provider, method, generated_col, preserved_col, monkeypatch
):
    monkeypatch.setattr(
        "lancedb.rerankers.answerdotai.attempt_import_or_raise", lambda *args: Mock()
    )
    monkeypatch.setattr(
        "lancedb.rerankers.cross_encoder.attempt_import_or_raise", lambda *args: Mock()
    )
    reranker = provider(return_score="relevance")
    candidates = pa.table(
        {
            "_rowid": pa.array([10, 11], type=pa.uint64()),
            "text": pa.array(["first doc", "second doc"], type=pa.string()),
            generated_col: pa.array([0.1, 0.2], type=pa.float32()),
            preserved_col: pa.array([10.0, 20.0], type=pa.float32()),
        }
    )
    scored = candidates.append_column(
        "_relevance_score", pa.array([0.9, 0.1], type=pa.float32())
    )
    monkeypatch.setattr(reranker, "_rerank", lambda rows, query: scored)
    result = getattr(reranker, method)("query", candidates)
    assert generated_col not in result.column_names
    assert preserved_col in result.column_names
    assert result[preserved_col].to_pylist() == pytest.approx([10.0, 20.0])
    assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.1])
