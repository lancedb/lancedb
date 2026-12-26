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
    BedrockReranker,
    CohereReranker,
    ColbertReranker,
    CrossEncoderReranker,
    JinaReranker,
    LinearCombinationReranker,
    MRRReranker,
    NvidiaReranker,
    OpenaiReranker,
    RRFReranker,
    TypeSafeReranker,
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


_SINGLE_MODE_RERANKERS = (
    AnswerdotaiRerankers,
    AssetFeedReranker,
    BedrockReranker,
    CohereReranker,
    ColbertReranker,
    CrossEncoderReranker,
    JinaReranker,
    NvidiaReranker,
    OpenaiReranker,
    RRFReranker,
    TypeSafeReranker,
    VoyageAIReranker,
    WatsonxReranker,
)
_SCORE_COLUMN_CASES = [
    (p, m, gen, kept)
    for p in _SINGLE_MODE_RERANKERS
    for m, gen, kept in (
        ("rerank_vector", "_distance", "_score"),
        ("rerank_fts", "_score", "_distance"),
        ("rerank_multivector", "_distance", "_score"),
    )
] + [(MRRReranker, "rerank_multivector", "_distance", "_score")]
_REQUIRED_MODELS = {
    VoyageAIReranker: "rerank-2.5",
    BedrockReranker: "bedrock/arn:aws:bedrock:us-west-2::foundation-model/a",
}


@pytest.mark.parametrize(
    ("provider", "method", "generated_col", "preserved_col"), _SCORE_COLUMN_CASES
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
    model = _REQUIRED_MODELS.get(provider)
    reranker = provider(
        return_score="relevance", **({"model_name": model} if model else {})
    )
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
    if hasattr(reranker, "_rerank"):
        monkeypatch.setattr(reranker, "_rerank", lambda rows, query: scored)
    result = (
        reranker.rerank_multivector([candidates], "query")
        if method == "rerank_multivector"
        else getattr(reranker, method)("query", candidates)
    )
    assert generated_col not in result.column_names
    assert preserved_col in result.column_names
    assert result[preserved_col].to_pylist() == pytest.approx([10.0, 20.0])
    if hasattr(reranker, "_rerank"):
        assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.1])
    else:
        assert "_relevance_score" in result.column_names


@pytest.mark.parametrize("provider", _SINGLE_MODE_RERANKERS)
@pytest.mark.parametrize(
    ("method", "generated_col", "preserved_col"),
    [("rerank_vector", "_distance", "_score"), ("rerank_fts", "_score", "_distance")],
)
def test_single_mode_rerank_drops_duplicate_search_score_columns(
    provider, method, generated_col, preserved_col, monkeypatch
):
    monkeypatch.setattr(
        "lancedb.rerankers.answerdotai.attempt_import_or_raise", lambda *args: Mock()
    )
    monkeypatch.setattr(
        "lancedb.rerankers.cross_encoder.attempt_import_or_raise", lambda *args: Mock()
    )
    model = _REQUIRED_MODELS.get(provider)
    reranker = provider(
        return_score="relevance", **({"model_name": model} if model else {})
    )
    gen = pa.array([0.1, 0.2], type=pa.float32())
    candidates = pa.Table.from_arrays(
        [
            pa.array([10, 11], type=pa.uint64()),
            pa.array(["first doc", "second doc"], type=pa.string()),
            gen,
            gen,
            pa.array([10.0, 20.0], type=pa.float32()),
        ],
        names=["_rowid", "text", generated_col, generated_col, preserved_col],
    )
    scored = candidates.append_column(
        "_relevance_score", pa.array([0.9, 0.1], type=pa.float32())
    )
    if hasattr(reranker, "_rerank"):
        monkeypatch.setattr(reranker, "_rerank", lambda rows, query: scored)

    result = getattr(reranker, method)("query", candidates)

    assert generated_col not in result.column_names
    assert preserved_col in result.column_names
    assert result[preserved_col].to_pylist() == pytest.approx([10.0, 20.0])
    assert "_relevance_score" in result.column_names


def test_keep_relevance_score_drops_duplicate_score_columns():
    score = pa.array([1.5, 0.5], type=pa.float32())
    dist = pa.array([0.1, 0.4], type=pa.float32())
    vec_dup_score = pa.Table.from_arrays(
        [pa.array([1, 2], type=pa.uint64()), dist, score, score],
        names=["_rowid", "_distance", "_score", "_score"],
    )
    empty_fts = pa.table(
        {"_rowid": pa.array([], type=pa.uint64()), "_score": pa.array([], pa.float32())}
    )
    res_vec = LinearCombinationReranker(return_score="relevance").rerank_hybrid(
        "query", vec_dup_score, empty_fts
    )
    assert res_vec.column_names == ["_rowid", "_relevance_score"]

    empty_vec = pa.table(
        {
            "_rowid": pa.array([], type=pa.uint64()),
            "_distance": pa.array([], pa.float32()),
        }
    )
    fts_dup_dist = pa.Table.from_arrays(
        [pa.array([1, 2], type=pa.uint64()), score, dist, dist],
        names=["_rowid", "_score", "_distance", "_distance"],
    )
    res_fts = LinearCombinationReranker(return_score="relevance").rerank_hybrid(
        "query", empty_vec, fts_dup_dist
    )
    assert res_fts.column_names == ["_rowid", "_relevance_score"]

    dup_both = pa.Table.from_arrays(
        [
            pa.array([1, 2], type=pa.uint64()),
            dist,
            dist,
            score,
            score,
            pa.array([0.9, 0.2], type=pa.float32()),
        ],
        names=[
            "_rowid",
            "_distance",
            "_distance",
            "_score",
            "_score",
            "_relevance_score",
        ],
    )
    kept = RRFReranker(return_score="relevance")._keep_relevance_score(dup_both)
    assert kept.column_names == ["_rowid", "_relevance_score"]


@pytest.mark.asyncio
async def test_rrf_table_search_preserves_user_score_columns(tmp_path):
    db, adb = lancedb.connect(tmp_path), await lancedb.connect_async(tmp_path)
    rrf, v1, v2 = RRFReranker(), [1.0, 0.0], [0.0, 1.0]
    t_vec = db.create_table(
        "t_vec",
        [
            {"id": 1, "text": "hello world", "_score": 95, "vector": v1},
            {"id": 2, "text": "hello moon", "_score": 80, "vector": v2},
        ],
    )
    at_vec = await adb.open_table("t_vec")
    for out in (
        t_vec.search(v1).rerank(rrf, query_string="hello").to_arrow(),
        await at_vec.query().nearest_to(v1).rerank(rrf, "hello").to_arrow(),
    ):
        assert "_distance" not in out.column_names
        assert out["_score"].to_pylist() == [95, 80]
    v_empty = (
        t_vec.search(v1)
        .where("id = 999", prefilter=True)
        .rerank(rrf, "hello")
        .to_arrow()
    )
    assert len(v_empty) == 0 and "_score" in v_empty.column_names
    assert "_distance" not in v_empty.column_names
    v_all = t_vec.search(v1).rerank(RRFReranker(return_score="all"), "hello").to_arrow()
    assert {"_distance", "_score", "_relevance_score"}.issubset(v_all.column_names)
    qs = [t_vec.search(v1).with_row_id(True), t_vec.search(v2).with_row_id(True)]
    for mv in (rrf.rerank_multivector(qs), MRRReranker().rerank_multivector(qs)):
        assert "_distance" not in mv.column_names
        assert sorted(mv["_score"].to_pylist()) == [80, 95]

    t_fts = db.create_table(
        "t_fts",
        [
            {"id": 1, "text": "hello world", "_distance": "near", "vector": v1},
            {"id": 2, "text": "hello moon", "_distance": "far", "vector": v2},
        ],
    )
    t_fts.create_index("text", config=FTS())
    at_fts = await adb.open_table("t_fts")
    for out in (
        t_fts.search("hello", query_type="fts").rerank(rrf).to_arrow(),
        await at_fts.query().nearest_to_text("hello").rerank(rrf).to_arrow(),
    ):
        assert "_score" not in out.column_names
        assert set(out["_distance"].to_pylist()) == {"near", "far"}
    f_empty = t_fts.search("missing", query_type="fts").rerank(rrf).to_arrow()
    assert len(f_empty) == 0 and "_distance" in f_empty.column_names
    assert "_score" not in f_empty.column_names
    d = pa.array([0.1, 0.2], pa.float32())
    dup = pa.Table.from_arrays(
        [pa.array([10, 11], pa.uint64()), d, d, pa.array([95, 80]), pa.array([1, 2])],
        names=["_rowid", "_distance", "_distance", "_score", "_score"],
    )
    want = ["_rowid", "_score", "_score", "_relevance_score"]
    assert rrf.rerank_vector("q", dup).column_names == want
